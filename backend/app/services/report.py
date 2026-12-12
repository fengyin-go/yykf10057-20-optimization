"""校验报告领域服务：字段、状态和动作来自业务配置，数据处理骨架由基类复用；
管道路由：report(生成校验报告) → 汇总规则执行结果。

发布语义：
- 报告、异常明细、发布回执、任务进度在同一个事务里落库（见 store.edit_many）。
- 报告先以“发布中”暂存，等明细全部写完、三处计数核对一致后才转为“已确认”并可复核。
- 撤销后的报告仍可按原报告编号回查，但不再出现在导出入口，也不再计入有效质量统计。
"""
from __future__ import annotations

import time
from typing import Any

from app.services.base import BaseModuleService
from app.store import store


class ReportService(BaseModuleService):
    MODULE = "report"
    ENTITY = "校验报告"
    OPERATION_TERM = "签收报告"
    ACTION_HOLD = None
    LIST_FIELDS = ["任务编号", "校验行数", "通过行数", "异常行数", "登记编号", "负责人", "生效版本", "附注"]
    REQUIRED_FIELDS = ["任务编号", "校验行数", "通过行数"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"签收报告": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    # 管道发布中的报告使用附加状态，不进入人工登记的 ACTION_RULES。
    PUBLISHING = "发布中"

    def visible_rows(
        self, rows: list[dict[str, Any]], *, for_export: bool = False
    ) -> list[dict[str, Any]]:
        """发布中的报告对外不可见；撤销的报告只在按编号回查时可见。"""
        visible = []
        for row in rows:
            status = row.get("status")
            if status == self.PUBLISHING:
                continue
            if for_export and (status == "已撤回" or row.get("当前有效") is False):
                continue
            visible.append(row)
        return visible

    def get_entry(self, entry_id: int) -> dict[str, Any] | None:
        """按报告编号回查：撤销后仍可查，发布中的半成品不可查。"""
        entry = store.find(self.MODULE, entry_id)
        if entry is None or entry.get("status") == self.PUBLISHING:
            return None
        return entry

    def _next_id(self, rows: list[dict[str, Any]]) -> int:
        return max((int(row.get("id", 0)) for row in rows), default=0) + 1

    def stage_pipeline_report(
        self,
        task_ref: str,
        rule_results: list[dict[str, Any]],
        *,
        receipt_ref: Any = "",
        operator: str = "pipeline",
        replaces_report_ref: Any = "",
        replaces_receipt_ref: Any = "",
        original_task_ref: str = "",
    ) -> dict[str, Any]:
        """在事务内创建“发布中”报告；此时还不可查询、不可导出。"""
        rows = store.rows(self.MODULE)
        total = len(rule_results)
        passed = sum(1 for result in rule_results if result.get("passed"))
        failed = total - passed
        issue_count = sum(
            len(result.get("issues") or [])
            for result in rule_results
            if not result.get("passed")
        )
        report_id = self._next_id(rows)
        report = {
            "id": report_id,
            "任务编号": str(task_ref),
            "校验行数": str(total),
            "通过行数": str(passed),
            "异常行数": str(failed),
            "失败行数": str(failed),
            "异常明细数": str(issue_count),
            "登记编号": f"RPT-{task_ref}-{report_id}",
            "发布回执编号": str(receipt_ref or ""),
            "替代报告编号": str(replaces_report_ref or ""),
            "被替代回执编号": str(replaces_receipt_ref or ""),
            "原任务编号": str(original_task_ref or ""),
            "负责人": operator,
            "生效版本": "1.0",
            "附注": f"管道生成: 通过{passed}/{total}",
            "status": self.PUBLISHING,
            "pending": True,
            "abnormal": failed > 0,
            "可复核": False,
            "当前有效": False,
            "发布时间": "",
        }
        rows.append(report)
        return {"ok": True, "report": report, "passed": passed, "failed": failed,
                "issue_count": issue_count}

    def finalize_pipeline_report(self, report_id: int) -> dict[str, Any] | None:
        """三处记录（报告/明细/进度）已核对一致后，把报告转为可复核。"""
        report = store.find(self.MODULE, report_id)
        if report is None:
            return None
        report["status"] = "已确认"
        report["pending"] = False
        report["可复核"] = True
        report["当前有效"] = True
        report["发布时间"] = time.strftime("%Y-%m-%d %H:%M:%S")
        return report

    def generate_pipeline_report(
        self, task_ref: str, rule_results: list[dict[str, Any]]
    ) -> dict[str, Any]:
        """兼容旧调用方：生成并直接确认报告。

        该入口不写异常明细，新代码请使用 publish 服务，报告与明细会在
        同一事务里落库并相互核对。
        """
        with store.edit(self.MODULE):
            staged = self.stage_pipeline_report(task_ref, rule_results)
            report = self.finalize_pipeline_report(staged["report"]["id"])
            return {
                "ok": True,
                "report": report,
                "passed": staged["passed"],
                "failed": staged["failed"],
            }

    def revoke_for_replacement(self, report_id: int, remark: str = "") -> dict[str, Any] | None:
        report = store.find(self.MODULE, report_id)
        if report is None:
            return None
        report["status"] = "已撤回"
        report["pending"] = False
        report["abnormal"] = True
        report["可复核"] = False
        report["当前有效"] = False
        report["撤回原因"] = remark
        report["撤回时间"] = time.strftime("%Y-%m-%d %H:%M:%S")
        return report

    def find_by_receipt(self, receipt_ref: Any) -> dict[str, Any] | None:
        return next(
            (row for row in store.rows(self.MODULE)
             if str(row.get("发布回执编号", "")) == str(receipt_ref)),
            None,
        )
