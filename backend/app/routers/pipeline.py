"""校验管道端点：跨模块调度 task→claim→rule→report→anomaly，
失败经 retry→quarantine，进度实时跟踪，质量汇总统计。

报告发布以“发布回执”为锚点：报告、异常明细、任务进度在同一事务里落库，
回执单独持久化，中断后可用原回执继续发布，重复提交同一发布请求取回原回执。
"""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Query

from app.schemas import ActionResult, PublishPayload, RevokePayload
from app.services import service_for
from app.services import publish as publish_flow

router = APIRouter(prefix="/api/pipeline", tags=["校验管道"])


def _publish_failure(error: publish_flow.PublishError) -> ActionResult:
    return ActionResult(ok=False, message=str(error), entry=error.entry)


@router.post("/run-task")
def run_task(
    dataset_ref: str = Query(..., description="数据集编号"),
    ruleset_id: int = Query(..., ge=1, description="规则集ID"),
    node: str = Query(default="pipeline-worker", description="执行节点"),
    request_key: str | None = Query(
        default=None, description="发布请求编号；重复提交同一编号幂等返回原回执"
    ),
) -> ActionResult:
    """
    提交校验任务并执行完整管道：
    task(提交) → claim(租约) → rule(逐条执行) → report(报告) → anomaly(异常记录)
    → 发布回执。report 与 anomaly 在同一事务中落库，三处计数核对一致才可复核。
    失败任务记录后可在 /retry-task 重试；中断后可用 /publish/resume 原回执续办。
    """
    try:
        result = publish_flow.publish(
            dataset_ref=dataset_ref,
            ruleset_id=ruleset_id,
            request_key=request_key,
            node=node,
        )
    except publish_flow.PublishError as error:
        return _publish_failure(error)

    failed = result.get("failed_rows", 0)
    total = int(result["receipt"].get("校验行数", "0") or 0)
    passed = total - failed
    retry_hint = None
    if failed:
        retry_info = service_for("retry").assess_retry_viability(str(result.get("task_ref")))
        retry_hint = {
            "should_retry": not retry_info.get("exceeded"),
            "retry_count": retry_info.get("retry_count"),
            "max_retry": retry_info.get("max_retry"),
        }
    consistency = result.get("consistency") or {}
    claim_rows = [
        c for c in service_for("claim").list_entries(size=200)[0]
        if str(c.get("任务编号")) == str(result.get("task_ref"))
    ]
    return ActionResult(
        ok=True,
        message=(
            f"发布完成: {passed}/{total} 通过，{failed} 行失败、"
            f"{result.get('anomaly_count', 0)} 条明细"
        ),
        entry={
            "task_id": int(result["task_ref"]) if str(result.get("task_ref", "")).isdigit() else result.get("task_ref"),
            "task_ref": result.get("task_ref"),
            "receipt": result.get("receipt"),
            "receipt_ref": result.get("receipt_ref"),
            "request_key": result.get("request_key"),
            "reused": result.get("reused"),
            "report": result.get("report"),
            # 旧调用方按数量读取；明细列表放在 anomaly_details。
            "anomalies": result.get("anomaly_count"),
            "anomaly_details": result.get("anomalies"),
            "anomaly_count": result.get("anomaly_count"),
            "progress": result.get("progress"),
            "consistency": consistency,
            "reviewable": consistency.get("reviewable", False),
            "retry_hint": retry_hint,
            "lease": claim_rows[-1] if claim_rows else None,
        },
    )


@router.get("/task-status")
def task_status(task_id: int = Query(..., ge=1, description="任务ID")) -> ActionResult:
    """查询任务完整管道状态：进度、报告、回执、异常、重试、隔离情况。"""
    task_svc = service_for("task")
    snapshot = task_svc.pipeline_snapshot(task_id)
    if not snapshot.get("found"):
        return ActionResult(ok=False, message=f"任务 {task_id} 不存在")
    return ActionResult(ok=True, message="查询成功", entry=snapshot)


@router.post("/retry-task")
def retry_task(
    task_id: int = Query(..., ge=1, description="任务ID"),
    node: str = Query(default="pipeline-worker"),
) -> ActionResult:
    """对失败任务执行重试；超限则自动移入隔离队列。"""
    task_svc = service_for("task")
    retry_svc = service_for("retry")
    quarantine_svc = service_for("quarantine")
    claim_svc = service_for("claim")
    progress_svc = service_for("progress")

    task_ref = str(task_id)
    task_entry = task_svc.get_entry(task_id)
    if task_entry is None:
        return ActionResult(ok=False, message=f"任务 {task_id} 不存在")

    retry_info = retry_svc.assess_retry_viability(task_ref)
    if retry_info.get("exceeded"):
        # 移入隔离队列
        iso = quarantine_svc.isolate_task(
            task_ref,
            f"重试 {retry_info.get('retry_count')}/{retry_info.get('max_retry')} 超限",
        )
        progress_svc.update_pipeline_progress(task_ref, "quarantined", 5, 5)
        return ActionResult(
            ok=True,
            message="重试超限，已隔离",
            entry={"quarantine": iso, "retry_info": retry_info},
        )

    # 重新分配租约
    lease = claim_svc.acquire_lease(task_ref, node)
    progress_svc.update_pipeline_progress(
        task_ref, "retrying", retry_info.get("retry_count", 0) + 1, 5,
    )
    return ActionResult(
        ok=True,
        message=f"重试已启动，当前第 {retry_info.get('retry_count', 0) + 1} 次",
        entry={"lease": lease, "retry_info": retry_info},
    )


@router.get("/quality-stats")
def quality_stats(
    task_id: int | None = Query(default=None, description="可选，指定任务ID获取单任务质量"),
) -> ActionResult:
    """质量统计：通过率、异常率、隔离率汇总；支持指定任务ID查看单任务统计。"""
    quality_svc = service_for("quality")
    if task_id is not None:
        reports = [
            r for r in service_for("report").list_entries()[0]
            if str(r.get("任务编号")) == str(task_id)
        ]
        if not reports:
            return ActionResult(ok=False, message=f"任务 {task_id} 无关联报告")
        result = quality_svc.compute_report_quality(reports[0].get("id", 0))
        return ActionResult(ok=True, message="单任务质量统计", entry=result)

    stats = quality_svc.aggregate_pipeline_stats()
    return ActionResult(ok=True, message="全局质量统计", entry=stats)


@router.get("/pipeline-overview")
def pipeline_overview() -> ActionResult:
    """管道全貌：所有模块的概览状态，包括任务、报告、异常、隔离的汇总。"""
    tasks = service_for("task").list_entries(size=200)[0]
    reports = service_for("report").list_entries(size=200)[0]
    anomalies = service_for("anomaly").list_entries(size=200)[0]
    receipts = service_for("receipt").list_entries(size=200)[0]
    quarantines = service_for("quarantine").list_quarantined()
    retries = service_for("retry").list_entries(size=200)[0]
    rulesets = service_for("ruleset").list_entries(size=200)[0]

    overview = {
        "pipeline_stages": [
            {"stage": "task", "entity": "校验任务", "count": len(tasks)},
            {"stage": "claim", "entity": "执行租约", "count": len(service_for("claim").list_entries(size=200)[0])},
            {"stage": "rule", "entity": "校验规则", "count": len(service_for("rule").list_entries(size=200)[0])},
            {"stage": "report", "entity": "校验报告", "count": len(reports)},
            {"stage": "anomaly", "entity": "异常明细", "count": len(anomalies)},
            {"stage": "receipt", "entity": "发布回执", "count": len(receipts)},
            {"stage": "retry", "entity": "重试策略", "count": len(retries)},
            {"stage": "quarantine", "entity": "隔离队列", "count": len(quarantines)},
            {"stage": "progress", "entity": "执行进度", "count": len(service_for("progress").list_entries(size=200)[0])},
            {"stage": "quality", "entity": "质量统计", "count": len(service_for("quality").list_entries(size=200)[0])},
        ],
        "task_count": len(tasks),
        "report_count": len(reports),
        "anomaly_count": len(anomalies),
        "receipt_count": len(receipts),
        "quarantine_count": len(quarantines),
        "ruleset_count": len(rulesets),
    }
    return ActionResult(ok=True, message="管道全貌", entry=overview)


@router.post("/publish")
def publish_report(payload: PublishPayload) -> ActionResult:
    """按规则执行结果发布校验报告。

    发布请求编号（request_key）是幂等键：重复提交同一编号取回原回执，
    未完成的发布在原回执上续办，不会重新执行规则或重复写入异常明细。
    """
    try:
        result = publish_flow.publish(
            dataset_ref=payload.dataset_ref,
            ruleset_id=payload.ruleset_id,
            request_key=payload.request_key,
            node=payload.node,
            rule_results=payload.rule_results,
            replaces_receipt_ref=payload.replaces_receipt_ref,
            original_report_ref=payload.original_report_ref,
            original_task_ref=payload.original_task_ref,
        )
    except publish_flow.PublishError as error:
        return _publish_failure(error)
    return ActionResult(
        ok=True,
        message="发布完成" if result.get("consistency", {}).get("consistent") else "发布未完成",
        entry=result,
    )


@router.post("/publish/resume")
def resume_publish(
    receipt_ref: str = Query(..., description="发布回执编号（回执 id 或 发布请求编号）"),
) -> ActionResult:
    """用原发布回执继续未完成的发布。

    只读取回执中冻结的执行结果，不重新执行规则；恢复结束后报告、明细与
    任务进度逐项一致，回执保持原编号。
    """
    try:
        result = publish_flow.resume(receipt_ref)
    except publish_flow.PublishError as error:
        return _publish_failure(error)
    return ActionResult(ok=True, message="发布已恢复", entry=result)


@router.post("/publish/revoke")
def revoke_publish(payload: RevokePayload) -> ActionResult:
    """用同一发布回执撤销原发布。

    原报告及其明细仍按原报告编号回查，但不再进入导出入口、不再计入有效统计。
    撤销后的回执可用于发起替代发布。
    """
    try:
        result = publish_flow.revoke(payload.receipt_ref, payload.remark or "")
    except publish_flow.PublishError as error:
        return _publish_failure(error)
    return ActionResult(ok=True, message="原发布已撤销", entry=result)


@router.post("/publish/replace")
def replace_publish(payload: PublishPayload) -> ActionResult:
    """对已撤销的回执发起替代发布；报告中记录被替代的回执。"""
    if not payload.replaces_receipt_ref:
        return ActionResult(ok=False, message="替代发布必须提供 replaces_receipt_ref")
    try:
        result = publish_flow.publish(
            dataset_ref=payload.dataset_ref,
            ruleset_id=payload.ruleset_id,
            request_key=payload.request_key,
            node=payload.node,
            rule_results=payload.rule_results,
            replaces_receipt_ref=payload.replaces_receipt_ref,
            original_report_ref=payload.original_report_ref,
            original_task_ref=payload.original_task_ref,
        )
    except publish_flow.PublishError as error:
        return _publish_failure(error)
    return ActionResult(ok=True, message="替代发布完成", entry=result)


@router.get("/publish/receipt")
def receipt_detail(
    receipt_ref: str = Query(..., description="回执编号、id 或发布请求编号"),
) -> ActionResult:
    """查询原发布回执（持久可查），并给出报告/明细/进度的逐项核对。"""
    receipt_svc = service_for("receipt")
    receipt = receipt_svc.resolve(receipt_ref)
    if receipt is None:
        return ActionResult(ok=False, message=f"发布回执 {receipt_ref} 不存在")
    return ActionResult(
        ok=True,
        message="查询成功",
        entry={
            "receipt": receipt,
            "consistency": publish_flow.consistency(receipt),
        },
    )


@router.get("/report-check")
def report_check(
    report_ref: int = Query(..., ge=1, description="报告编号"),
) -> ActionResult:
    """复核视图：报告、异常明细、任务进度逐项核对；未完整发布时明细为空。"""
    report_svc = service_for("report")
    anomaly_svc = service_for("anomaly")
    receipt_svc = service_for("receipt")
    progress_svc = service_for("progress")

    report = report_svc.get_entry(report_ref)
    if report is None:
        return ActionResult(ok=False, message=f"报告 {report_ref} 不存在或尚未完整发布")
    details = anomaly_svc.visible_anomalies_for_report(report_ref)
    receipt = receipt_svc.resolve(report.get("发布回执编号")) if report.get("发布回执编号") else None
    progress = progress_svc.current_progress(report.get("任务编号"))
    failed_rows = int(report.get("失败行数", "0") or 0)
    checks = {
        "report_finalized": report.get("status") in ("已确认", "已撤回"),
        "detail_count_match": len(details) == int(report.get("异常明细数", "0") or 0),
        "failed_rows_match": (
            failed_rows == 0
            or len({str(d.get("行号")) for d in details}) == failed_rows
        ),
        "progress_terminal": bool(
            progress and progress.get("当前阶段") in ("completed", "failed")
        ),
        "receipt_found": receipt is not None,
    }
    return ActionResult(
        ok=True,
        message="复核视图",
        entry={
            "report": report,
            "anomalies": details,
            "receipt": receipt,
            "progress": progress,
            "checks": checks,
            "reviewable": report.get("可复核", False) and all(checks.values()),
        },
    )
