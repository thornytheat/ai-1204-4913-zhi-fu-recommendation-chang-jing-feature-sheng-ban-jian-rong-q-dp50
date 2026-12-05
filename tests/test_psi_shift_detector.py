"""Unit tests for M4 psi_shift_detector (PSI smoothing, calibration,  OOD gate)."""

from __future__ import annotations

import json
import math
from pathlib import Path
import tempfile
import unittest

from pay_risk_features.contract_version_store import ContractVersionStoreService
from pay_risk_features.core import SchemaWalDatabase, default_sample_dir, load_policy_config
from pay_risk_features.feature_schema_adapter import FeatureSchemaAdapterService
from pay_risk_features.psi_shift_detector import PsiShiftDetectorService
from pay_risk_features.sentinel_value_cleaner import SentinelValueCleanerService


class TestPsiShiftDetector(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = SchemaWalDatabase(Path(self._tmp.name) / "drift.sqlite3")
        self.policy = load_policy_config()
        self.contracts = ContractVersionStoreService(self.db)
        with (default_sample_dir() / "schema_contracts_v1_v2.json").open("r", encoding="utf-8") as handle:
            self.contracts.bootstrap_contracts(json.load(handle)["contracts"])
        self.adapter = FeatureSchemaAdapterService(self.contracts, self.policy)
        self.cleaner = SentinelValueCleanerService(self.policy)
        self.drift = PsiShiftDetectorService.from_baseline_file(
            self.db,
            default_sample_dir() / "psi_baseline_buckets.json",
            self.policy,
        )
        with (default_sample_dir() / "checkout_events_normal.json").open("r", encoding="utf-8") as handle:
            self.normal_events = json.load(handle)["events"]
        with (default_sample_dir() / "checkout_events_degraded.json").open("r", encoding="utf-8") as handle:
            self.degraded_events = json.load(handle)["events"]

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_normal_batch_low_ood_and_finite_psi(self) -> None:
        adapted = self.adapter.adapt_batch(self.normal_events)
        cleaned, _ = self.cleaner.clean_batch(adapted)
        flag, psi_map, ood_map = self.drift.evaluate_batch(cleaned, "v2.0", "digest_norm")
        self.assertTrue(all(math.isfinite(m.psi) and m.psi >= 0.0 for m in psi_map.values()))
        self.assertEqual(flag.ood_rate, 0.0)
        self.assertFalse(any(a.ood_rejected for a in ood_map.values()))

    def test_severe_psi_shift_triggers_ood_rejection_and_wal_flag(self) -> None:
        """severe distribution shift rejects OOD frames and persists drift_degraded flag."""
        adapted = self.adapter.adapt_batch(self.degraded_events)
        cleaned, _ = self.cleaner.clean_batch(adapted)
        flag, _, ood_map = self.drift.evaluate_batch(cleaned, "v2.0", "digest_deg")
        self.assertTrue(flag.drift_degraded)
        self.assertEqual(flag.drift_level, "SEVERE")
        self.assertTrue(ood_map["evt_d002_severe_drift"].ood_rejected)
        self.assertTrue(ood_map["evt_d003_severe_drift"].ood_rejected)
        self.assertLess(ood_map["evt_d002_severe_drift"].calibrated_confidence, 0.58)
        self.assertTrue(self.drift.is_drift_degraded("v2.0"))

    def test_in_distribution_anchor_has_higher_confidence_than_ood(self) -> None:
        """temperature-calibrated confidence separates in-distribution from OOD."""
        adapted = self.adapter.adapt_batch(self.degraded_events)
        cleaned, _ = self.cleaner.clean_batch(adapted)
        _, _, ood_map = self.drift.evaluate_batch(cleaned, "v2.0", "digest_sep")
        anchor_conf = ood_map["evt_d006_invariance_anchor"].calibrated_confidence
        ood_conf = ood_map["evt_d002_severe_drift"].calibrated_confidence
        self.assertGreater(anchor_conf, ood_conf)

    def test_persisted_drift_flag_survives_service_restart(self) -> None:
        self.drift.set_manual_drift_flag("v2.0", "digest_persist", True, ("order_amount_yuan",))
        reloaded = PsiShiftDetectorService.from_baseline_file(
            self.db,
            default_sample_dir() / "psi_baseline_buckets.json",
            self.policy,
        )
        flag = reloaded.get_drift_flag("v2.0")
        self.assertIsNotNone(flag)
        assert flag is not None
        self.assertTrue(flag.drift_degraded)
        self.assertEqual(flag.triggered_features, ("order_amount_yuan",))

    def test_empty_batch_evaluates_safely_without_div_zero(self) -> None:
        flag, psi_map, ood_map = self.drift.evaluate_batch([], "v2.0", "digest_empty")
        self.assertFalse(flag.drift_degraded)
        self.assertEqual(flag.max_psi, 0.0)
        self.assertEqual(ood_map, {})
        self.assertTrue(all(m.sample_count == 0 for m in psi_map.values()))

    def test_manual_clear_drift_flag_updates_sqlite_wal(self) -> None:
        self.drift.set_manual_drift_flag("v2.0", "digest_a", True)
        self.assertTrue(self.drift.is_drift_degraded("v2.0"))
        self.drift.set_manual_drift_flag("v2.0", "digest_b", False)
        self.assertFalse(self.drift.is_drift_degraded("v2.0"))


if __name__ == "__main__":
    unittest.main()
