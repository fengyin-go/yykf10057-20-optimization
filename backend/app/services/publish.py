"""校验报告发布编排。

发布分成两个提交点，保证“中断后凭原发布回执接着处理”：

1. 先单独提交发布回执（含任务、租约、初始进度）：回执里冻结本次规则
   执行结果。此后的恢复只读回执里的冻结结果，不会重新执行规则，因此
   中断期间调整 R7 阈值不会抹掉这次已经算出的失败依据。
2. 再在同一事务内写报告、异常明细、任务进度，并逐项核对：
   报告失败行数 == 冻结结果中的失败行数；
   异常明细数 == 冻结结果中的失败规则条数；
   明细行号集合 == 冻结结果的失败行集合。
   核对通过才把报告转为“已确认 / 可复核”，回执转为“已发布”。核对失败
   整体回滚，报告仍停留在“发布中”，既不会被查询到，也不会被导出。

同一发布请求编号重复提交时直接取回原回执；未完成的发布在原回执上续办。
"""
from __future__ import annotations

import json
import time
import uuid
from typing import Any

from app.services import service_for
from app.store import store


class PublishError(RuntimeError):
    """发布无法继续（回执已撤销、请求参数冲突、完整性核对失败等）。"""

    def __init__(self, message: str, *, status: int = 409, entry: dict | None = None):
        super().__init__(message)
        self.status = status
        self.entry = entry


def _now() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S")


def _clean_results(raw: Any) -> list[dict[str, Any]] | None:
    """接受外部传入的规则执行结果（替代发布可从“有效执行结果”发起）。"""
    if raw is None:
        return None
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError as error:
            raise PublishError(f"执行结果不是合法 JSON：{error}", status=422) from error
    if not isinstance(raw, list):
        raise PublishError("执行结果必须是数组", status=422)
    results: list[dict[str, Any]] = []
    for item in raw:
        if not isinstance(item, dict):
            raise PublishError("执行结果条目必须是对象", status=422)
        issues = item.get("issues") or []
        results.append(
            {
                "row_index": item.get("row_index"),
                "passed": bool(item.get("passed")),
                "issues": [issue for issue in issues if isinstance(issue, dict)],
            }
        )
    return results


def _task_entry_number(request_key: str) -> str:
    return f"TASK-{request_key}"


def _ensure_task(task_svc, dataset_ref: str, ruleset_id: int, node: str,
                 request_key: str) -> str:
    """发布任务按发布请求编号唯一；重复提交复用原任务。"""
    marker = _task_entry_number(request_key)
    for row in store.rows("task"):
        if str(row.get("登记编号", "")) == marker:
            return str(row.get("id"))
    entry, missing = task_svc.create_entry({
        "数据集编号": dataset_ref,
        "规则集编号": str(ruleset_id),
        "提交时间": _now(),
        "优先级": "normal",
        "登记编号": marker,
        "负责人": node,
        "生效版本": "1.0",
    })
    if missing or entry is None:
        raise PublishError(f"缺少必填字段：{'、'.join(missing or [])}", status=422)
    task_svc.run_action(entry["id"], "提交任务")
    return str(entry["id"])


def _execute_rules(ruleset_id: int, dataset_ref: str) -> list[dict[str, Any]]:
    rule_svc = service_for("rule")
    ruleset_svc = service_for("ruleset")
    rs_info = ruleset_svc.get_ruleset_pipeline(ruleset_id)
    if not rs_info.get("found"):
        raise PublishError(f"规则集 {ruleset_id} 不存在", status=404)
    rule_ids = [int(r.get("id", 0)) for r in rs_info.get("rules", []) if r.get("id")]
    if not rule_ids:
        raise PublishError("规则集中无有效规则", status=422)
    return rule_svc.execute_rule_batch(rule_ids, dataset_ref)


def open_receipt(
    *,
    request_key: str,
    dataset_ref: str,
    ruleset_id: int,
    node: str,
    rule_results: list[dict[str, Any]] | None = None,
    replaces_receipt_ref: Any = "",
    original_report_ref: Any = "",
    original_task_ref: Any = "",
) -> tuple[dict[str, Any], bool]:
    """阶段 1：登记/取回发布回执（独立提交），返回 (回执, 是否新建)。"""
    receipt_svc = service_for("receipt")
    task_svc = service_for("task")
    claim_svc = service_for("claim")
    progress_svc = service_for("progress")

    results = _clean_results(rule_results)
    existing = receipt_svc.find_by_request(request_key)
    if existing is not None:
        if (
            str(existing.get("数据集编号", "")) != str(dataset_ref)
            or str(existing.get("规则集编号", "")) != str(ruleset_id)
        ):
            raise PublishError(
                f"发布请求编号 {request_key} 已用于另一组数据集/规则集",
                entry={"receipt": existing},
            )
        if existing.get("status") != "发布中":
            return existing, False
        if results is None:
            # 恢复时绝不重新执行规则：只认回执里的冻结结果。
            return existing, False

    if results is None:
        results = _execute_rules(ruleset_id, dataset_ref)

    with store.edit_many("receipt", "task", "claim", "progress"):
        existing = receipt_svc.find_by_request(request_key)
        if existing is not None:
            return existing, False

        if replaces_receipt_ref:
            old = receipt_svc.resolve(replaces_receipt_ref)
            if old is None:
                raise PublishError(
                    f"被替代的发布回执 {replaces_receipt_ref} 不存在", status=404
                )
            if old.get("status") != "已撤销":
                raise PublishError("只能对已撤销的回执发起替代发布", status=409)
            replaces_receipt_ref = str(old.get("回执编号") or old.get("id"))
            original_report_ref = original_report_ref or str(old.get("报告编号", ""))
            original_task_ref = original_task_ref or str(old.get("任务编号", ""))

        task_ref = _ensure_task(task_svc, dataset_ref, ruleset_id, node, request_key)
        claim_svc.acquire_lease(task_ref, node)
        progress_svc.update_pipeline_progress(task_ref, "task_submitted", 1, 5)
        progress_svc.update_pipeline_progress(task_ref, "claim_acquired", 2, 5)
        progress_svc.update_pipeline_progress(task_ref, "rules_executing", 3, 5)
        receipt = receipt_svc.prepare(
            task_ref=task_ref,
            dataset_ref=dataset_ref,
            ruleset_id=ruleset_id,
            request_key=request_key,
            rule_results=results,
            operator=node,
            replaces_receipt_ref=str(replaces_receipt_ref or ""),
            original_report_ref=str(original_report_ref or ""),
            original_task_ref=str(original_task_ref or ""),
        )
        return receipt, True


def write_publish(receipt: dict[str, Any]) -> dict[str, Any]:
    """阶段 2：报告 + 明细 + 进度 + 回执同一事务写入并核对。"""
    receipt_svc = service_for("receipt")
    report_svc = service_for("report")
    anomaly_svc = service_for("anomaly")
    progress_svc = service_for("progress")
    task_svc = service_for("task")

    modules = ("receipt", "report", "anomaly", "progress", "task")
    with store.edit_many(*modules):
        current = store.find("receipt", receipt["id"])
        if current is None:
            raise PublishError("发布回执丢失，无法恢复发布", status=500)
        if current.get("status") == "已发布":
            return current
        if current.get("status") != "发布中":
            raise PublishError(f"回执已{current.get('status')}，不能继续发布")

        receipt_id = current["id"]
        task_ref = str(current.get("任务编号", ""))
        results = receipt_svc.frozen_results(current)
        progress_svc.update_pipeline_progress(task_ref, "report_generating", 4, 5)

        report = report_svc.find_by_receipt(receipt_id)
        if report is None:
            staged = report_svc.stage_pipeline_report(
                task_ref,
                results,
                receipt_ref=receipt_id,
                operator=str(current.get("负责人") or "pipeline"),
                replaces_report_ref=current.get("原报告编号", ""),
                replaces_receipt_ref=current.get("被替代回执编号", ""),
                original_task_ref=current.get("原任务编号", ""),
            )
            report = staged["report"]

        # 幂等写明细：已写入的同键明细复用，只补缺失的。恢复时即便上次
        # 只写入了两条明细中的一条，这里也会把剩下的补齐。
        anomaly_svc.record_pipeline_anomalies(
            report["id"],
            results,
            receipt_ref=receipt_id,
            operator=str(current.get("负责人") or "pipeline"),
            reviewable=False,
        )
        details = anomaly_svc.anomalies_for_report(report["id"])
        expected = anomaly_svc.expected_details(report["id"], results)
        actual_keys = sorted(
            anomaly_svc.detail_key(
                row.get("报告编号"),
                {"row_index": row.get("行号")},
                {"rule_id": row.get("规则编号", ""), "field": row.get("字段名", "")},
            )
            for row in details
        )
        expected_keys = sorted(item["key"] for item in expected)
        failed_rows = sum(1 for result in results if not result.get("passed"))
        if actual_keys != expected_keys:
            raise PublishError(
                f"发布未完成：报告 {report['id']} 应有 {len(expected_keys)} 条明细，"
                f"实际 {len(actual_keys)} 条",
                status=500,
            )
        if int(report.get("失败行数", "0") or 0) != failed_rows:
            raise PublishError(
                f"发布未完成：报告失败行数 {report.get('失败行数')} 与执行结果 "
                f"{failed_rows} 不一致",
                status=500,
            )

        # 明细齐全后才允许复核。
        anomaly_svc.mark_report_anomalies(report["id"], reviewable=True)
        report_svc.finalize_pipeline_report(report["id"])

        # 任务进度只在本轮真正收尾时进入终态，并写入实际失败行数。
        stage = "failed" if failed_rows > 0 else "completed"
        progress_svc.record_run_result(task_ref, stage, 5, 5, failed_rows, released=True)
        progress_row = progress_svc.current_progress(task_ref)
        if progress_row is not None:
            progress_row["异常明细数"] = str(len(details))

        if task_ref.isdigit() and task_svc.get_entry(int(task_ref)) is not None:
            task_svc.mark_executed(int(task_ref))

        published = report_svc.find_by_receipt(receipt_id) or report
        recovery = int(current.get("恢复次数", "0") or 0)
        receipt_svc.mark_published(receipt_id, published, recovery_count=recovery)

        # 替代发布成功后，把被撤销回执的替代关系补全。
        replaced = current.get("被替代回执编号", "")
        if replaced:
            old = receipt_svc.resolve(replaced)
            if old is not None:
                receipt_svc.link_replacement(old["id"], str(current.get("回执编号", receipt_id)))
        return store.find("receipt", receipt_id)


def consistency(receipt: dict[str, Any]) -> dict[str, Any]:
    """报告 / 异常明细 / 任务进度逐项核对，三处一致才可复核。"""
    report_svc = service_for("report")
    anomaly_svc = service_for("anomaly")
    progress_svc = service_for("progress")
    report = report_svc.find_by_receipt(receipt.get("id"))
    details = anomaly_svc.anomalies_for_report(report["id"]) if report else []
    progress = progress_svc.current_progress(receipt.get("任务编号"))
    failed_rows = int(receipt.get("失败行数", "0") or 0)
    expected_details = int(receipt.get("异常明细数", "0") or 0)
    checks = {
        "receipt_published": receipt.get("status") in ("已发布", "已撤销"),
        "report_finalized": bool(report and report.get("status") in ("已确认", "已撤回")),
        "report_linked": bool(
            report and str(report.get("发布回执编号")) == str(receipt.get("id"))
        ),
        "failed_rows_match": bool(
            report and int(report.get("失败行数", "0") or 0) == failed_rows
        ),
        "detail_count_match": len(details) == expected_details,
        "details_reviewable": all(bool(d.get("可复核")) for d in details),
        "progress_terminal": bool(
            progress and progress.get("当前阶段") in ("completed", "failed")
        ),
        "progress_failed_rows_match": bool(
            progress and int(progress.get("失败行数", "0") or 0) == failed_rows
        ),
    }
    return {
        "receipt_ref": receipt.get("回执编号"),
        "report_ref": report.get("id") if report else None,
        "detail_count": len(details),
        "failed_rows": failed_rows,
        "checks": checks,
        "consistent": all(checks.values()),
        "current_valid": bool(
            receipt.get("status") == "已发布"
            and receipt.get("当前有效")
            and report
            and report.get("当前有效")
        ),
        "reviewable": bool(
            all(checks.values())
            and receipt.get("status") == "已发布"
            and report
            and report.get("可复核")
            and report.get("当前有效")
        ),
    }


def publish_result(receipt: dict[str, Any], *, reused: bool) -> dict[str, Any]:
    """组装发布结果：报告、明细、进度逐项对得上。"""
    report_svc = service_for("report")
    anomaly_svc = service_for("anomaly")
    progress_svc = service_for("progress")
    report = report_svc.find_by_receipt(receipt.get("id"))
    details = (
        anomaly_svc.anomalies_for_report(report["id"])
        if report and report.get("status") != "发布中"
        else []
    )
    progress = progress_svc.current_progress(receipt.get("任务编号"))
    return {
        "ok": True,
        "reused": reused,
        "receipt": receipt,
        "receipt_id": receipt.get("id"),
        "receipt_ref": receipt.get("回执编号"),
        "request_key": receipt.get("发布请求编号"),
        "task_ref": receipt.get("任务编号"),
        "report": report,
        "anomalies": details,
        "anomaly_count": len(details),
        "failed_rows": int(receipt.get("失败行数", "0") or 0),
        "progress": progress,
        "consistency": consistency(receipt),
    }


def publish(
    *,
    dataset_ref: str,
    ruleset_id: int,
    request_key: str | None = None,
    node: str = "pipeline-worker",
    rule_results: Any = None,
    replaces_receipt_ref: Any = "",
    original_report_ref: Any = "",
    original_task_ref: Any = "",
) -> dict[str, Any]:
    """提交一次发布请求；同一 request_key 幂等并支持中断续办。"""
    request_key = str(request_key or "").strip() or f"PUBREQ-{uuid.uuid4().hex}"
    receipt_svc = service_for("receipt")
    receipt, created = open_receipt(
        request_key=request_key,
        dataset_ref=dataset_ref,
        ruleset_id=ruleset_id,
        node=node,
        rule_results=rule_results,
        replaces_receipt_ref=replaces_receipt_ref,
        original_report_ref=original_report_ref,
        original_task_ref=original_task_ref,
    )
    if receipt.get("status") == "已发布":
        # 重复提交：原样取回原回执，不重复入账。
        return publish_result(receipt, reused=True)
    if receipt.get("status") != "发布中":
        raise PublishError(
            f"回执 {receipt.get('回执编号')} 已{receipt.get('status')}，不能发布",
            entry={"receipt": receipt},
        )
    if not created:
        # 续办：记录一次恢复，但仍使用回执里冻结的结果。
        with store.edit("receipt"):
            current = store.find("receipt", receipt["id"])
            if current is not None:
                receipt_svc.note_recovery(current["id"])
        receipt = receipt_svc.find_by_request(request_key) or receipt
    published = write_publish(receipt)
    return publish_result(published, reused=not created)


def resume(receipt_ref: Any) -> dict[str, Any]:
    """凭回执（编号、id 或发布请求编号）继续一次未完成的发布。"""
    receipt_svc = service_for("receipt")
    receipt = receipt_svc.resolve(receipt_ref)
    if receipt is None:
        raise PublishError(f"发布回执 {receipt_ref} 不存在", status=404)
    if receipt.get("status") == "已发布":
        return publish_result(receipt, reused=True)
    if receipt.get("status") != "发布中":
        raise PublishError(
            f"回执 {receipt.get('回执编号')} 已{receipt.get('status')}，不能恢复发布",
            entry={"receipt": receipt},
        )
    with store.edit("receipt"):
        current = store.find("receipt", receipt["id"])
        if current is not None:
            receipt_svc.note_recovery(current["id"])
    published = write_publish(receipt_svc.resolve(receipt["id"]))
    return publish_result(published, reused=False)


def revoke(receipt_ref: Any, remark: str = "") -> dict[str, Any]:
    """用同一发布回执撤销原发布。

    原报告及其明细保留，可按原报告编号回查；报告不再进入导出入口，
    也不再计入有效质量统计。回执保留，供发起替代发布时关联。
    """
    receipt_svc = service_for("receipt")
    report_svc = service_for("report")
    anomaly_svc = service_for("anomaly")
    progress_svc = service_for("progress")
    receipt = receipt_svc.resolve(receipt_ref)
    if receipt is None:
        raise PublishError(f"发布回执 {receipt_ref} 不存在", status=404)
    if receipt.get("status") != "已发布":
        raise PublishError(
            f"回执 {receipt.get('回执编号')} 当前为{receipt.get('status')}，不能撤销",
            entry={"receipt": receipt},
        )
    with store.edit_many("receipt", "report", "anomaly", "progress"):
        current = receipt_svc.resolve(receipt["id"])
        report = report_svc.find_by_receipt(current["id"])
        if report is None:
            raise PublishError("找不到回执关联的报告", status=500)
        report_svc.revoke_for_replacement(report["id"], remark)
        # 明细保留且仍可按报告编号回查，但不再作为有效结果导出。
        anomaly_svc.mark_report_anomalies(report["id"], reviewable=True, status="已撤回")
        receipt_svc.mark_revoked(current["id"], remark)
        progress_svc.release_for_successor(str(current.get("任务编号", "")))
        return {
            "ok": True,
            "receipt": current,
            "report": report,
            "report_ref": report["id"],
            "anomaly_count": len(anomaly_svc.anomalies_for_report(report["id"])),
        }
