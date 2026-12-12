"""执行进度领域服务：字段、状态和动作来自业务配置，数据处理骨架由基类复用；
管道路由：progress(执行进度) 实时反映任务状态。"""
from __future__ import annotations

from typing import Any

from app.services.base import BaseModuleService
from app.store import store


class ProgressService(BaseModuleService):
    MODULE = "progress"
    ENTITY = "执行进度"
    OPERATION_TERM = "登记进度"
    ACTION_HOLD = None
    LIST_FIELDS = ["任务编号", "已处理行", "当前阶段", "完成率", "登记编号", "负责人", "生效版本", "附注"]
    REQUIRED_FIELDS = ["任务编号", "已处理行", "当前阶段"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"登记进度": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    STAGES = ["task_submitted", "claim_acquired", "rules_executing", "report_generating", "completed", "failed"]
    TERMINAL_STAGES = ("completed", "failed")

    def update_pipeline_progress(
        self, task_ref: str, stage: str, processed: int, total: int,
        *, released: bool | None = None,
    ) -> dict[str, Any]:
        """更新管道执行进度。

        同一任务只保留一条进度记录，但“已释放给复核”的进度可以开始新一轮
        （替代发布），此时新建一条，旧记录保留审计痕迹。
        """
        percentage = round(processed / total * 100, 1) if total > 0 else 0
        candidates = [
            p for p in store.rows(self.MODULE) if str(p.get("任务编号")) == task_ref
        ]
        existing = None
        for row in reversed(candidates):
            if released is None or bool(row.get("已释放")) == released:
                existing = row
                break
        if existing:
            with store.edit(self.MODULE):
                for row in store.rows(self.MODULE):
                    if row.get("id") == existing.get("id"):
                        row["已处理行"] = str(processed)
                        row["当前阶段"] = stage
                        row["完成率"] = f"{percentage}%"
                        row["status"] = "已确认"
                        row["pending"] = False
                        return {"ok": True, "progress": row}
        with store.edit(self.MODULE):
            rows = store.rows(self.MODULE)
            entry = {
                "id": max((int(r.get("id", 0)) for r in rows), default=0) + 1,
                "任务编号": task_ref,
                "已处理行": str(processed),
                "当前阶段": stage,
                "完成率": f"{percentage}%",
                "失败行数": "0",
                "已释放": False,
                "登记编号": f"PROG-{task_ref}",
                "负责人": "pipeline",
                "生效版本": "1.0",
                "附注": "",
                "status": "已确认",
                "pending": False,
                "abnormal": False,
            }
            rows.append(entry)
            return {"ok": True, "progress": entry}

    def record_run_result(
        self, task_ref: str, stage: str, processed: int, total: int,
        failed_rows: int, *, released: bool = True,
    ) -> dict[str, Any]:
        """发布结束时写入本轮真实失败行数；只有真正收尾才进入终态。"""
        result = self.update_pipeline_progress(task_ref, stage, processed, total)
        row = result.get("progress") if result.get("ok") else None
        if row is not None:
            row["失败行数"] = str(failed_rows)
            row["已释放"] = released
            row["abnormal"] = failed_rows > 0
        return result

    def release_for_successor(self, task_ref: str) -> dict[str, Any] | None:
        """撤销后把旧一轮进度标记为已释放，便于替代发布开启新一轮。"""
        current = self.get_task_stage(task_ref)
        if not current.get("found"):
            return None
        entry = store.find(self.MODULE, current.get("id"))
        if entry is None:
            return None
        entry["已释放"] = True
        return entry

    def current_progress(self, task_ref: Any) -> dict[str, Any] | None:
        candidates = [
            p for p in store.rows(self.MODULE) if str(p.get("任务编号")) == str(task_ref)
        ]
        return candidates[-1] if candidates else None

    def get_task_stage(self, task_ref: str) -> dict[str, Any]:
        """获取任务当前执行阶段。"""
        entry = self.current_progress(task_ref)
        if entry is None:
            return {"task_ref": task_ref, "stage": "unknown", "found": False}
        return {
            "task_ref": task_ref,
            "id": entry.get("id"),
            "stage": entry.get("当前阶段"),
            "processed": entry.get("已处理行"),
            "rate": entry.get("完成率"),
            "failed_rows": entry.get("失败行数", "0"),
            "released": bool(entry.get("已释放")),
            "found": True,
        }
