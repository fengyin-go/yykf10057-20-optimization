"""校验报告发布回执领域服务。

回执是发布动作的持久凭据：一次发布请求对应一条回执，记录请求编号、
冻结的规则执行结果、报告编号、失败行数与异常明细数。中断后凭原回执
继续发布，重复提交同一请求取回原回执，撤销与替代发布也以回执为锚点。
"""
from __future__ import annotations

import json
import time
from typing import Any

from app.services.base import BaseModuleService
from app.store import store


def _now() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S")


class ReceiptService(BaseModuleService):
    MODULE = "receipt"
    ENTITY = "发布回执"
    OPERATION_TERM = "确认回执"
    ACTION_HOLD = None
    LIST_FIELDS = [
        "回执编号", "发布请求编号", "任务编号", "数据集编号", "规则集编号",
        "报告编号", "失败行数", "异常明细数", "登记编号", "负责人", "生效版本", "附注",
    ]
    REQUIRED_FIELDS = ["发布请求编号", "任务编号"]
    STATUS_ORDER = ["发布中", "已发布", "已撤销", "已替代"]
    ACTION_RULES = {"确认回执": "已发布", "撤回记录": "已撤销", "撤销发布": "已撤销"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    # ------------------------------------------------------------------ 查询
    def find_by_request(self, request_key: str) -> dict[str, Any] | None:
        """按发布请求编号查找回执；这是重复提交时的幂等锚点。"""
        key = str(request_key or "")
        if not key:
            return None
        return next(
            (row for row in store.rows(self.MODULE)
             if str(row.get("发布请求编号", "")) == key),
            None,
        )

    def resolve(self, ref: Any) -> dict[str, Any] | None:
        """回执引用可以是数字 id、回执编号（PUB-...）或发布请求编号。"""
        text = str(ref or "").strip()
        if not text:
            return None
        rows = store.rows(self.MODULE)
        if text.isdigit():
            match = next((row for row in rows if int(row.get("id", 0)) == int(text)), None)
            if match is not None:
                return match
        return next(
            (row for row in rows
             if text in (str(row.get("回执编号", "")), str(row.get("发布请求编号", "")))),
            None,
        )

    # ------------------------------------------------------------------ 写入
    def prepare(
        self,
        *,
        task_ref: str,
        dataset_ref: str,
        ruleset_id: int,
        request_key: str,
        rule_results: list[dict[str, Any]],
        operator: str = "pipeline",
        replaces_receipt_ref: str = "",
        original_report_ref: str = "",
        original_task_ref: str = "",
    ) -> dict[str, Any]:
        """在发布事务内登记一条“发布中”回执，并冻结本轮执行结果。

        冻结结果的意义：恢复时只依据回执里的结果继续写报告，而不是重新执行
        规则。这样即使中断期间管理员调整了 R7 阈值，原先算出的 R7 失败依据
        仍然保留在本次报告中。
        """
        rows = store.rows(self.MODULE)
        existing = next(
            (row for row in rows if str(row.get("发布请求编号", "")) == request_key),
            None,
        )
        if existing is not None:
            return existing
        receipt_id = max((int(row.get("id", 0)) for row in rows), default=0) + 1
        total = len(rule_results)
        passed = sum(1 for result in rule_results if result.get("passed"))
        failed = total - passed
        issue_count = sum(
            len(result.get("issues") or [])
            for result in rule_results
            if not result.get("passed")
        )
        row = {
            "id": receipt_id,
            "回执编号": f"PUB-{receipt_id:06d}",
            "发布请求编号": request_key,
            "任务编号": str(task_ref),
            "数据集编号": dataset_ref,
            "规则集编号": str(ruleset_id),
            "报告编号": "",
            "校验行数": str(total),
            "通过行数": str(passed),
            "失败行数": str(failed),
            "异常明细数": str(issue_count),
            # 冻结的规则执行结果，恢复发布时直接复用。
            "执行结果": json.dumps(rule_results, ensure_ascii=False),
            "恢复次数": "0",
            "替代回执编号": "",
            "被替代回执编号": replaces_receipt_ref,
            "原报告编号": original_report_ref,
            "原任务编号": original_task_ref,
            "撤销时间": "",
            "撤销原因": "",
            "创建时间": _now(),
            "更新时间": _now(),
            "登记编号": f"PUB-{receipt_id:06d}",
            "负责人": operator,
            "生效版本": "1.0",
            "附注": "替代发布" if replaces_receipt_ref else "管道发布",
            "status": self.STATUS_ORDER[0],
            "pending": True,
            "abnormal": False,
            "当前有效": False,
            "可复核": False,
        }
        rows.append(row)
        return row

    def frozen_results(self, receipt: dict[str, Any]) -> list[dict[str, Any]]:
        raw = receipt.get("执行结果") or "[]"
        try:
            results = json.loads(raw)
        except (TypeError, ValueError):
            return []
        return results if isinstance(results, list) else []

    def mark_published(
        self, receipt_id: int, report: dict[str, Any], *, recovery_count: int = 0
    ) -> dict[str, Any] | None:
        receipt = store.find(self.MODULE, receipt_id)
        if receipt is None:
            return None
        receipt["报告编号"] = str(report.get("id", ""))
        receipt["校验行数"] = str(report.get("校验行数", receipt.get("校验行数", "")))
        receipt["通过行数"] = str(report.get("通过行数", receipt.get("通过行数", "")))
        receipt["失败行数"] = str(report.get("失败行数", receipt.get("失败行数", "")))
        receipt["异常明细数"] = str(report.get("异常明细数", receipt.get("异常明细数", "")))
        receipt["恢复次数"] = str(recovery_count or receipt.get("恢复次数", "0"))
        receipt["状态"] = "已发布"
        receipt["status"] = "已发布"
        receipt["pending"] = False
        receipt["abnormal"] = int(receipt.get("失败行数") or 0) > 0
        receipt["当前有效"] = True
        receipt["可复核"] = True
        receipt["更新时间"] = _now()
        return receipt

    def note_recovery(self, receipt_id: int) -> int:
        receipt = store.find(self.MODULE, receipt_id)
        if receipt is None:
            return 0
        count = int(receipt.get("恢复次数", "0") or 0) + 1
        receipt["恢复次数"] = str(count)
        receipt["更新时间"] = _now()
        return count

    def mark_revoked(self, receipt_id: int, remark: str = "") -> dict[str, Any] | None:
        receipt = store.find(self.MODULE, receipt_id)
        if receipt is None:
            return None
        receipt["状态"] = "已撤销"
        receipt["status"] = "已撤销"
        receipt["pending"] = False
        receipt["abnormal"] = True
        receipt["当前有效"] = False
        receipt["可复核"] = False
        receipt["撤销时间"] = _now()
        receipt["撤销原因"] = remark
        receipt["更新时间"] = _now()
        return receipt

    def link_replacement(self, receipt_id: int, replacement_ref: str) -> dict[str, Any] | None:
        receipt = store.find(self.MODULE, receipt_id)
        if receipt is None:
            return None
        receipt["替代回执编号"] = str(replacement_ref)
        receipt["更新时间"] = _now()
        return receipt

    def run_action(self, entry_id: int, action: str) -> tuple[dict[str, Any] | None, str]:
        """通用资源路由的动作入口：只允许撤销已发布的回执。"""
        if action in ("撤回记录", "撤销发布", "撤销"):
            from app.services import publish as publish_flow

            receipt = store.find(self.MODULE, entry_id)
            if receipt is None:
                return None, f"{self.ENTITY} {entry_id} 不存在或已归档"
            try:
                publish_flow.revoke(entry_id, "通过资源动作撤销")
            except publish_flow.PublishError as error:
                return None, str(error)
            return store.find(self.MODULE, entry_id), "发布回执已撤销"
        return super().run_action(entry_id, action)
