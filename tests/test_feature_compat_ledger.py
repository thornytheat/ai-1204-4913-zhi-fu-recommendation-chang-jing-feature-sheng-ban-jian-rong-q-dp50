"""Unit tests for M7 feature_compat_ledger (WAL reconciliation & atomic JSON export)."""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest

from pay_risk_features.checkout_frame_builder import ModelFeatureFrame
from pay_risk_features.core import SchemaWalDatabase
from pay_risk_features.feature_compat_ledger import (
    BatchReconciliationRecord,
    FeatureCompatLedgerService,
    ReconciliationIntegrityError,
)
from pay_risk_features.psi_shift_detector import DriftStatusFlag


class TestFeatureCompatLedger(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "ledger.sqlite3"
        self.db = SchemaWalDatabase(self.db_path)
        self.service = FeatureCompatLedgerService(self.db)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _frame(
        self,
        event_id: str,
        source_version: str = "v2.0",
        used_fallback: bool = False,
        ood_rejected: bool = False,
        leak_quarantined: bool = False,
        tiers: dict[str, str] | None = None,
    ) -> ModelFeatureFrame:
        return ModelFeatureFrame(
            event_id=event_id,
            source_schema_version=source_version,
            target_schema_version="v2.0",
            contract_digest="digest_v2",
            feature_names=("order_amount_yuan", "coupon_discount_yuan"),
            raw_values=(100.0, 10.0),
            dense_vector=(0.5, -0.5),
            tier_codes=(0, 0),
            feature_tiers=tiers or {"order_amount_yuan": "RAW", "coupon_discount_yuan": "RAW"},
            used_fallback=used_fallback,
            drift_forced_fallback=ood_rejected,
            ood_rejected=ood_rejected,
            leak_quarantined=leak_quarantined,
            propensity_logit=0.25,
            propensity_score=0.562,
        )

    def test_record_batch_conservation_and_lineage(self) -> None:
        frames = [
            self._frame("e1", source_version="v1.0", used_fallback=False),
            self._frame(
                "e2",
                source_version="v1.0",
                used_fallback=True,
                tiers={"order_amount_yuan": "RAW", "coupon_discount_yuan": "MERCHANT"},
            ),
            self._frame(
                "e3",
                source_version="v2.0",
                used_fallback=True,
                ood_rejected=True,
                tiers={"order_amount_yuan": "GLOBAL", "coupon_discount_yuan": "GLOBAL"},
            ),
        ]
        flag = DriftStatusFlag(
            schema_version="v2.0",
            contract_digest="digest_v2",
            max_psi=0.31,
            mean_psi=0.14,
            drift_level="SEVERE",
            drift_degraded=True,
            ood_rate=1 / 3,
        )
        rec = self.service.record_batch("b_001", frames, "v2.0", "digest_v2", drift_flag=flag)
        self.assertEqual(rec.total_events, 3)
        self.assertEqual(rec.clean_events, 1)
        self.assertEqual(rec.imputed_events, 1)
        self.assertEqual(rec.ood_rejected_events, 1)
        self.assertAlmostEqual(rec.fallback_rate, 2 / 3, places=5)
        self.assertEqual(rec.lineage["source_version_counts"], {"v1.0": 2, "v2.0": 1})
        self.assertEqual(rec.tier_counts["MERCHANT"], 1)
        self.assertEqual(rec.tier_counts["GLOBAL"], 2)

    def test_get_and_list_persisted_batches_across_reopen(self) -> None:
        self.service.record_batch("b_persist_1", [self._frame("e1")], "v2.0", "d1")
        self.service.record_batch("b_persist_2", [self._frame("e2", used_fallback=True)], "v2.0", "d1")
        reopened = FeatureCompatLedgerService(SchemaWalDatabase(self.db_path))
        fetched = reopened.get_batch("b_persist_1")
        self.assertEqual(fetched.batch_id, "b_persist_1")
        listed = reopened.list_batches(limit=10)
        self.assertEqual(len(listed), 2)

    def test_aggregate_overview_across_multiple_batches(self) -> None:
        self.service.record_batch("b_ov_1", [self._frame("e1"), self._frame("e2")], "v2.0", "d1")
        self.service.record_batch(
            "b_ov_2",
            [self._frame("e3", used_fallback=True, leak_quarantined=True)],
            "v2.0",
            "d1",
        )
        overview = self.service.aggregate_overview()
        self.assertEqual(overview["batch_count"], 2)
        self.assertEqual(overview["total_events"], 3)
        self.assertEqual(overview["clean_events"], 2)
        self.assertEqual(overview["imputed_events"], 1)
        self.assertEqual(overview["leak_quarantined_events"], 1)
        self.assertAlmostEqual(overview["overall_fallback_rate"], 1 / 3, places=5)

    def test_atomic_json_export_writes_valid_payload_and_digest(self) -> None:
        self.service.record_batch("b_exp_1", [self._frame("e1"), self._frame("e2", used_fallback=True)], "v2.0", "d1")
        export_path = Path(self._tmp.name) / "exports" / "ledger_atomic.json"
        report = self.service.export_ledger_json(export_path)
        self.assertTrue(export_path.is_file())
        self.assertEqual(report.batch_count, 1)
        self.assertEqual(report.total_events_across_batches, 2)
        with export_path.open("r", encoding="utf-8") as handle:
            data = json.load(handle)
        self.assertEqual(data["export_digest"], report.export_digest)
        self.assertEqual(len(data["batches"]), 1)
        # Ensure no leftover temporary files in export directory
        tmp_leftovers = list(export_path.parent.glob("*.tmp"))
        self.assertEqual(tmp_leftovers, [])

    def test_upsert_same_batch_id_is_idempotent(self) -> None:
        self.service.record_batch("b_dup", [self._frame("e1")], "v2.0", "d1")
        self.service.record_batch("b_dup", [self._frame("e1"), self._frame("e2")], "v2.0", "d2")
        rec = self.service.get_batch("b_dup")
        self.assertEqual(rec.total_events, 2)
        self.assertEqual(rec.contract_digest, "d2")

    def test_reconciliation_integrity_error_blocks_corrupted_counts(self) -> None:
        bad = BatchReconciliationRecord(
            batch_id="b_bad",
            active_schema_version="v2.0",
            contract_digest="d1",
            total_events=5,
            clean_events=2,
            imputed_events=1,
            ood_rejected_events=1,
            leak_quarantined_events=0,
            drift_degraded=False,
            fallback_rate=0.4,
        )
        with self.assertRaises(ReconciliationIntegrityError):
            self.service._store.save_record(bad)


if __name__ == "__main__":
    unittest.main()
