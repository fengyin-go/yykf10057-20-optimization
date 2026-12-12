"""异常明细领域服务：字段、状态和动作来自业务配置，数据处理骨架由基类复用；
管道路由：anomaly(异常明细) ← 校验失败行记录。

一条失败行如果同时违反多条规则，会生成多条异常明细（行号相同、规则不同）。
异常明细与校验报告在同一事务中落库，未完整发布的报告不会暴露半份明细。
"""
from __future__ import annotations

from typing import Any

from app.services.base import BaseModuleService
from app.store import store

REVIEW_FLAG = "可复核"


class AnomalyService(BaseModuleService):
    MODULE = "anomaly"
    ENTITY = "异常明细"
    OPERATION_TERM = "确认异常"
    ACTION_HOLD = None
    LIST_FIELDS = ["报告编号", "行号", "字段名", "异常原因", "登记编号", "负责人", "生效版本", "附注"]
    REQUIRED_FIELDS = ["报告编号", "行号", "字段名"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"确认异常": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    def visible_rows(
        self, rows: list[dict[str, Any]], *, for_export: bool = False
    ) -> list[dict[str, Any]]:
        """只有报告完整发布后的明细才对外可见（导出也遵循同一规则）。

        报告尚在“发布中”时，即使明细已经写入（例如上次只写了一条就被中断），
        按报告编号查询和导出都拿不到半份结果。撤销后的明细保留可回查。
        """
        report_status = {
            str(row.get("id")): row.get("status")
            for row in store.rows("report")
        }
        visible = []
        for row in rows:
            status = report_status.get(str(row.get("报告编号", "")))
            if status == "发布中":
                continue
            if for_export and status == "已撤回":
                continue
            visible.append(row)
        return visible

    def visible_anomalies_for_report(
        self, report_ref: Any, *, for_export: bool = False
    ) -> list[dict[str, Any]]:
        """复核查询：未完整发布的报告不返回任何明细；撤销后仍可回查。"""
        return self.visible_rows(
            self.anomalies_for_report(self.resolve_report_key(report_ref)),
            for_export=for_export,
        )

    def get_entry(self, entry_id: int) -> dict[str, Any] | None:
        entry = store.find(self.MODULE, entry_id)
        if entry is None:
            return None
        return next((row for row in self.visible_rows([entry]) if row is not None), None)

    def resolve_report_key(self, report_ref: Any) -> str:
        """把报告 id、报告登记编号或发布回执编号统一解析成报告 id。

        复核员手里的“报告编号”可能是报告主键，也可能是报告登记编号
        （RPT-...）；两者都应能定位到同一份报告的异常明细。
        """
        text = str(report_ref or "").strip()
        if not text:
            return text
        reports = store.rows("report")
        if text.isdigit():
            match = next((r for r in reports if int(r.get("id", 0)) == int(text)), None)
        else:
            match = next(
                (r for r in reports
                 if text in (str(r.get("登记编号", "")), str(r.get("发布回执编号", "")))),
                None,
            )
            if match is None:
                receipt = next(
                    (r for r in store.rows("receipt")
                     if text in (str(r.get("回执编号", "")), str(r.get("发布请求编号", "")))),
                    None,
                )
                if receipt is not None:
                    match = next(
                        (r for r in reports
                         if str(r.get("发布回执编号", "")) == str(receipt.get("id"))),
                        None,
                    )
        return str(match.get("id")) if match is not None else text

    def list_entries(self, **kwargs):
        filters = dict(kwargs.get("filters") or {})
        if "报告编号" in filters:
            filters["报告编号"] = self.resolve_report_key(filters["报告编号"])
            kwargs["filters"] = filters
        return super().list_entries(**kwargs)

    def anomalies_for_report(self, report_ref: Any) -> list[dict[str, Any]]:
        """内部使用：不做可见性过滤，返回报告下的全部明细。"""
        return [
            row for row in store.rows(self.MODULE)
            if str(row.get("报告编号", "")) == str(report_ref)
        ]

    def visible_anomalies_for_report(self, report_ref: Any) -> list[dict[str, Any]]:
        """复核查询：未完整发布的报告不返回任何明细；撤销后仍可回查。"""
        return self.visible_rows(
            self.anomalies_for_report(self.resolve_report_key(report_ref))
        )

    @staticmethod
    def detail_key(report_ref: Any, result: dict[str, Any], issue: dict[str, Any]) -> tuple:
        """幂等键：同一报告、同一行、同一条规则只应有一条明细。"""
        return (
            str(report_ref),
            str(result.get("row_index", "")),
            str(issue.get("rule_id", issue.get("rule_name", ""))),
            str(issue.get("field", "")),
        )

    def expected_details(
        self, report_ref: Any, rule_results: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        """按规则执行结果推导应写入的异常明细（每个失败行 × 每条失败规则一条）。"""
        expected: list[dict[str, Any]] = []
        for result in rule_results:
            if result.get("passed"):
                continue
            for issue in result.get("issues") or []:
                expected.append(
                    {
                        "key": self.detail_key(report_ref, result, issue),
                        "row_index": result.get("row_index"),
                        "issue": issue,
                    }
                )
        return expected

    def record_pipeline_anomalies(
        self,
        report_ref: Any,
        rule_results: list[dict[str, Any]],
        *,
        receipt_ref: Any = "",
        operator: str = "pipeline",
        reviewable: bool = True,
    ) -> dict[str, Any]:
        """将管道执行失败行记录为异常明细（幂等）。

        调用方应把本方法与报告写入放在同一个事务里；重复恢复发布时，
        已存在的同键明细直接复用，不会重复入账。
        """
        rows = store.rows(self.MODULE)
        existing = {
            self.detail_key(
                row.get("报告编号"),
                {"row_index": row.get("行号")},
                {
                    "rule_id": row.get("规则编号", ""),
                    "rule_name": row.get("规则名称", ""),
                    "field": row.get("字段名", ""),
                },
            ): row
            for row in rows
            if str(row.get("报告编号", "")) == str(report_ref)
        }
        anomalies: list[dict[str, Any]] = []
        next_id = max((int(row.get("id", 0)) for row in rows), default=0) + 1
        for expected in self.expected_details(report_ref, rule_results):
            key = expected["key"]
            if key in existing:
                row = existing[key]
                row[REVIEW_FLAG] = reviewable
                row["发布回执编号"] = str(receipt_ref or row.get("发布回执编号", ""))
                anomalies.append(row)
                continue
            issue = expected["issue"]
            anomaly = {
                "id": next_id,
                "报告编号": str(report_ref),
                "行号": str(expected.get("row_index", "")),
                "字段名": issue.get("field", ""),
                "异常原因": f"规则[{issue.get('rule_name','')}]校验失败: {issue.get('check_type','')}",
                "规则编号": str(issue.get("rule_id", "")),
                "规则名称": issue.get("rule_name", ""),
                "校验类型": issue.get("check_type", ""),
                "发布回执编号": str(receipt_ref or ""),
                "登记编号": f"ANOM-{report_ref}-{next_id}",
                "负责人": operator,
                "生效版本": "1.0",
                "附注": "",
                "status": "已确认",
                "pending": False,
                "abnormal": True,
                REVIEW_FLAG: reviewable,
            }
            rows.append(anomaly)
            existing[key] = anomaly
            anomalies.append(anomaly)
            next_id += 1
        # 恢复过程中如果历史重试留下了同键重复行，只保留第一条，避免重复入账。
        keep_ids = {row.get("id") for row in anomalies}
        duplicates = {
            row.get("id"): row
            for row in rows
            if str(row.get("报告编号", "")) == str(report_ref)
            and row.get("id") not in keep_ids
        }
        if duplicates:
            rows[:] = [row for row in rows if row.get("id") not in duplicates]
        return {"ok": True, "count": len(anomalies), "anomalies": anomalies}

    def mark_report_anomalies(self, report_ref: Any, *, reviewable: bool, status: str = "") -> int:
        """随报告一起切换明细的可复核状态（撤销后仍保留，但不再作为有效结果导出）。"""
        count = 0
        for row in store.rows(self.MODULE):
            if str(row.get("报告编号", "")) != str(report_ref):
                continue
            row[REVIEW_FLAG] = reviewable
            if status:
                row["status"] = status
                row["pending"] = False
                row["abnormal"] = status != "已撤回"
            count += 1
        return count
