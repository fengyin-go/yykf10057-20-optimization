"""发布回执、报告/明细/进度一致性与撤销-替代流程的契约测试。

用独立临时库，直接驱动领域服务，覆盖：
- 一行违反两条规则时失败行数为 1、明细为 2；
- 只写入一条明细即中断时，按报告编号查不到半份结果，导出也拿不到；
- 恢复后 R7 失败依据仍保留（中断期间放宽阈值不影响已冻结结果）；
- 重复提交同一发布请求取回原回执，明细不重复入账；
- 撤销后原报告与明细可回查、导出排除；替代报告关联被撤销回执。
"""
import os
from pathlib import Path
import tempfile
import unittest

from app.services import service_for
from app.services import publish as publish_flow
from app.store import Store, store


def _reset(module, rows):
    with store.edit(module):
        current = store.rows(module)
        current.clear()
        current.extend(rows)


class PublishFlowTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.previous_db = os.environ.get("WORKBENCH_DB")
        os.environ["WORKBENCH_DB"] = str(Path(temp) / "workbench.sqlite3")
        self.enterContext(self._restore_store())
        _reset("dataset", [
            {"id": 101, "status": "已确认", "数据集编号": "A-17", "样本量": "5",
             "抽样标识": "登记有误"},
            {"id": 102, "status": "已确认", "数据集编号": "A-17", "样本量": "20",
             "抽样标识": "正常"},
        ])
        _reset("rule", [
            {"id": 4, "status": "已确认", "规则名称": "R4", "校验类型": "range",
             "阈值参数": "10", "适用字段": "样本量"},
            {"id": 7, "status": "已确认", "规则名称": "R7", "校验类型": "range",
             "阈值参数": "10", "适用字段": "样本量"},
        ])
        _reset("ruleset", [
            {"id": 1, "status": "已确认", "规则集名称": "A17",
             "包含规则": "R4,R7", "执行顺序": "sequential", "阻断策略": "fail-fast"},
        ])
        for module in ("receipt", "report", "anomaly", "progress", "task", "claim"):
            _reset(module, [])

    def _restore_store(self):
        class Restore:
            def __enter__(inner):
                return inner

            def __exit__(inner, *exc):
                if self.previous_db is None:
                    os.environ.pop("WORKBENCH_DB", None)
                else:
                    os.environ["WORKBENCH_DB"] = self.previous_db
                store.__init__()
                return False

        return Restore()

    def test_one_failed_row_keeps_two_details(self):
        result = publish_flow.publish(
            dataset_ref="A-17", ruleset_id=1, request_key="REQ-1"
        )
        report = result["report"]
        self.assertEqual(report["失败行数"], "1")
        self.assertEqual(report["校验行数"], "2")
        self.assertEqual(result["anomaly_count"], 2)
        details = service_for("anomaly").anomalies_for_report(report["id"])
        self.assertEqual({d["行号"] for d in details}, {"1"})
        self.assertEqual({d["规则名称"] for d in details}, {"R4", "R7"})
        self.assertTrue(result["consistency"]["consistent"])
        self.assertEqual(result["progress"]["当前阶段"], "failed")
        self.assertEqual(result["progress"]["失败行数"], "1")

    def test_duplicate_request_returns_original_receipt(self):
        first = publish_flow.publish(
            dataset_ref="A-17", ruleset_id=1, request_key="REQ-1"
        )
        second = publish_flow.publish(
            dataset_ref="A-17", ruleset_id=1, request_key="REQ-1"
        )
        self.assertTrue(second["reused"])
        self.assertEqual(first["receipt_id"], second["receipt_id"])
        self.assertEqual(
            len(service_for("anomaly").anomalies_for_report(first["report"]["id"])), 2
        )
        self.assertEqual(len(service_for("receipt").list_entries()[0]), 1)

    def test_partial_details_are_invisible_until_resume(self):
        receipt, _ = publish_flow.open_receipt(
            request_key="REQ-CRASH", dataset_ref="A-17", ruleset_id=1, node="w1"
        )
        receipt_svc = service_for("receipt")
        report_svc = service_for("report")
        anomaly_svc = service_for("anomaly")
        frozen = receipt_svc.frozen_results(receipt)
        with store.edit_many("report", "anomaly", "receipt", "progress"):
            staged = report_svc.stage_pipeline_report(
                receipt["任务编号"], frozen, receipt_ref=receipt["id"]
            )
            # 只写两条明细中的一条，模拟进程中断。
            anomaly_svc.record_pipeline_anomalies(
                staged["report"]["id"],
                [{"row_index": 1, "passed": False,
                  "issues": [frozen[0]["issues"][0]]}],
                receipt_ref=receipt["id"],
                reviewable=False,
            )
        report_id = staged["report"]["id"]

        # 报告完整以前：按编号查不到报告，也拿不到任何明细（含导出入口）。
        self.assertIsNone(report_svc.get_entry(report_id))
        self.assertEqual(anomaly_svc.visible_anomalies_for_report(report_id), [])
        listed, total = anomaly_svc.list_entries(
            filters={"报告编号": str(report_id)}, size=100
        )
        self.assertEqual((listed, total), ([], 0))
        exported, _ = anomaly_svc.list_entries(for_export=True, size=1000)
        self.assertFalse(any(row.get("报告编号") == str(report_id) for row in exported))
        # 进度仍停留在续办状态，不能是已完成。
        self.assertNotIn(
            service_for("progress").current_progress(receipt["任务编号"])["当前阶段"],
            ("completed", "failed"),
        )

        # 中断期间管理员放宽 R7 阈值；恢复只认冻结结果。
        with store.edit("rule"):
            for row in store.rows("rule"):
                if row["规则名称"] == "R7":
                    row["阈值参数"] = "0"

        restored = publish_flow.resume(receipt["回执编号"])
        details = service_for("anomaly").anomalies_for_report(report_id)
        self.assertEqual(len(details), 2)
        self.assertIn("R7", {d["规则名称"] for d in details})
        self.assertEqual(restored["report"]["status"], "已确认")
        self.assertEqual(restored["progress"]["当前阶段"], "failed")
        self.assertEqual(restored["progress"]["失败行数"], "1")
        self.assertEqual(restored["receipt"]["恢复次数"], "1")
        self.assertTrue(restored["consistency"]["consistent"])

    def test_revoke_and_replace_keeps_original_history(self):
        first = publish_flow.publish(
            dataset_ref="A-17", ruleset_id=1, request_key="REQ-1"
        )
        original_report = first["report"]["id"]
        receipt_ref = first["receipt_id"]

        revoked = publish_flow.revoke(receipt_ref, "抽样标识登记有误")
        self.assertEqual(revoked["report"]["status"], "已撤回")
        self.assertEqual(revoked["receipt"]["status"], "已撤销")
        # 原报告及其 R4/R7 明细仍按原报告编号回查。
        self.assertIsNotNone(service_for("report").get_entry(original_report))
        self.assertEqual(
            len(service_for("anomaly").anomalies_for_report(original_report)), 2
        )
        # 但导出不作为当前有效结果。
        exported, _ = service_for("report").list_entries(for_export=True, size=1000)
        self.assertFalse(any(row["id"] == original_report for row in exported))

        replacement_results = [
            {"row_index": 1, "passed": False,
             "issues": [{"rule_id": 4, "rule_name": "R4",
                         "check_type": "range", "field": "样本量"}]},
            {"row_index": 2, "passed": True, "issues": []},
        ]
        replaced = publish_flow.publish(
            dataset_ref="A-17",
            ruleset_id=1,
            request_key="REQ-2",
            rule_results=replacement_results,
            replaces_receipt_ref=receipt_ref,
        )
        self.assertEqual(replaced["receipt"]["被替代回执编号"], "PUB-000001")
        self.assertEqual(replaced["report"]["被替代回执编号"], "PUB-000001")
        # 被撤销回执仍在，并关联替代回执。
        old = service_for("receipt").resolve(receipt_ref)
        self.assertEqual(old["status"], "已撤销")
        self.assertEqual(old["替代回执编号"], "PUB-000002")
        # 原报告历史不变。
        self.assertEqual(
            sorted(d["规则名称"] for d in service_for("anomaly").anomalies_for_report(
                original_report)),
            ["R4", "R7"],
        )

        with self.assertRaises(publish_flow.PublishError):
            # 同一回执只能被替代一次；再次替代应被回执状态挡住。
            publish_flow.revoke(receipt_ref, "重复撤销")


if __name__ == "__main__":
    unittest.main()
