"""质量统计领域服务：字段、状态和动作来自业务配置，数据处理骨架由基类复用；
管道路由：quality(质量统计) 汇总通过率/异常率。"""
from __future__ import annotations

from typing import Any

from app.services.base import BaseModuleService
from app.store import store


class QualityService(BaseModuleService):
    MODULE = "quality"
    ENTITY = "质量统计"
    OPERATION_TERM = "确认统计"
    ACTION_HOLD = None
    LIST_FIELDS = ["统计周期", "总校验量", "通过率", "异常率", "登记编号", "负责人", "生效版本", "附注"]
    REQUIRED_FIELDS = ["统计周期", "总校验量", "通过率"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"确认统计": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    def aggregate_pipeline_stats(self) -> dict[str, Any]:
        """汇总全部管道执行的质量统计：通过率、异常率、隔离率。

        只统计当前有效的报告：发布中的半成品和已撤销的报告都不计入。
        """
        all_reports = [
            r for r in store.rows("report")
            if r.get("status") not in ("发布中", "已撤回")
        ]
        total_checked = sum(
            int(r.get("校验行数", "0")) for r in all_reports
            if str(r.get("校验行数", "0")).isdigit()
        )
        total_passed = sum(
            int(r.get("通过行数", "0")) for r in all_reports
            if str(r.get("通过行数", "0")).isdigit()
        )
        total_failed = sum(
            int(r.get("异常行数", "0")) for r in all_reports
            if str(r.get("异常行数", "0")).isdigit()
        )
        pass_rate = round(total_passed / total_checked * 100, 2) if total_checked > 0 else 0
        anomaly_rate = round(total_failed / total_checked * 100, 2) if total_checked > 0 else 0

        all_tasks = store.rows("task")
        anomaly_records = [
            a for a in store.rows("anomaly")
            if a.get("报告编号") in {str(r.get("id")) for r in all_reports}
        ]
        quarantine_records = [
            r for r in store.rows("quarantine") if r.get("status") == "已确认"
        ]

        return {
            "total_tasks": len(all_tasks),
            "total_reports": len(all_reports),
            "total_checked_rows": total_checked,
            "total_passed_rows": total_passed,
            "total_failed_rows": total_failed,
            "pass_rate_percent": pass_rate,
            "anomaly_rate_percent": anomaly_rate,
            "total_anomalies": len(anomaly_records),
            "quarantined_tasks": len(quarantine_records),
        }

    def compute_report_quality(self, report_id: int) -> dict[str, Any]:
        """计算单个报告的通过率和异常率。"""
        report = store.find("report", report_id)
        if report is None or report.get("status") == "发布中":
            return {"report_id": report_id, "found": False}
        total = int(report.get("校验行数", "0"))
        passed = int(report.get("通过行数", "0"))
        failed = int(report.get("异常行数", "0"))
        pass_rate = round(passed / total * 100, 2) if total > 0 else 0
        anomaly_rate = round(failed / total * 100, 2) if total > 0 else 0
        anomalies = [
            a for a in store.rows("anomaly")
            if str(a.get("报告编号")) == str(report_id)
        ]
        return {
            "report": report,
            "valid": report.get("status") != "已撤回",
            "total": total,
            "passed": passed,
            "failed": failed,
            "pass_rate": pass_rate,
            "anomaly_rate": anomaly_rate,
            "anomaly_count": len(anomalies),
            "found": True,
        }
