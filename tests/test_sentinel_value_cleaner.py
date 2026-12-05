"""Unit tests for M3 sentinel_value_cleaner ( anti-leak,  Welford stability)."""

from __future__ import annotations

import json
import math
from pathlib import Path
import tempfile
import unittest

from pay_risk_features.contract_version_store import ContractVersionStoreService
from pay_risk_features.core import SchemaWalDatabase, default_sample_dir, load_policy_config
from pay_risk_features.feature_schema_adapter import FeatureSchemaAdapterService
from pay_risk_features.sentinel_value_cleaner import SentinelValueCleanerService


class TestSentinelValueCleaner(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = SchemaWalDatabase(Path(self._tmp.name) / "cleaner.sqlite3")
        self.contracts = ContractVersionStoreService(self.db)
        self.policy = load_policy_config()
        with (default_sample_dir() / "schema_contracts_v1_v2.json").open("r", encoding="utf-8") as handle:
            self.contracts.bootstrap_contracts(json.load(handle)["contracts"])
        with (default_sample_dir() / "checkout_events_normal.json").open("r", encoding="utf-8") as handle:
            self.normal_events = json.load(handle)["events"]
        with (default_sample_dir() / "checkout_events_degraded.json").open("r", encoding="utf-8") as handle:
            self.degraded_bundle = json.load(handle)
        self.adapter = FeatureSchemaAdapterService(self.contracts, self.policy)
        self.cleaner = SentinelValueCleanerService(self.policy)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_sentinel_numeric_and_string_tokens_detected(self) -> None:
        adapted = self.adapter.adapt_batch(self.normal_events)
        cleaned, _ = self.cleaner.clean_batch(adapted)
        evt3 = cleaned[2]
        self.assertIsNone(evt3.cleaned_features["user_30d_pay_amount_yuan"])
        self.assertIn("sentinel_numeric", evt3.missing_reasons["user_30d_pay_amount_yuan"])
        self.assertIsNone(evt3.cleaned_features["user_coupon_redeem_ratio"])
        self.assertIn("sentinel_token", evt3.missing_reasons["user_coupon_redeem_ratio"])

    def test_negative_domain_violation_scrubbed_to_none(self) -> None:
        adapted = self.adapter.adapt_batch(self.normal_events)
        cleaned, _ = self.cleaner.clean_batch(adapted)
        evt4 = cleaned[3]
        self.assertIsNone(evt4.cleaned_features["merchant_refund_rate_7d"])
        self.assertIn("sentinel_numeric", evt4.missing_reasons["merchant_refund_rate_7d"])

    def test_future_bill_and_feature_timestamp_quarantined(self) -> None:
        """future feature_as_of_ts or bill_settle_ts must be quarantined."""
        adapted = self.adapter.adapt_event(self.degraded_bundle["events"][0])
        cleaned = self.cleaner.clean_single(adapted, fit_stats=False)
        self.assertTrue(cleaned.leak_quarantined)
        self.assertEqual(len(cleaned.leak_violations), 2)
        self.assertIsNone(cleaned.cleaned_features["user_30d_pay_amount_yuan"])
        self.assertEqual(
            cleaned.missing_reasons["user_30d_pay_amount_yuan"],
            "future_timestamp_quarantined",
        )

    def test_valid_past_timestamps_not_quarantined(self) -> None:
        """point-in-time valid timestamps pass without quarantine."""
        adapted = self.adapter.adapt_event(self.normal_events[0])
        cleaned = self.cleaner.clean_single(adapted, fit_stats=True)
        self.assertFalse(cleaned.leak_quarantined)
        self.assertEqual(len(cleaned.leak_violations), 0)

    def test_welford_large_offset_near_constant_stability(self) -> None:
        """1e5 + eps series must produce exact non-negative variance without NaN."""
        values = [float(x) for x in self.degraded_bundle["constant_offset_probe_values"]]
        probe = self.cleaner.probe_welford_series("offset_probe", values)
        stats = probe["stats"]
        self.assertGreaterEqual(stats["variance"], 0.0)
        self.assertTrue(math.isfinite(stats["mean"]))
        self.assertAlmostEqual(stats["mean"], 100000.00000008, places=6)
        for z_val in probe["standardized_values"]:
            self.assertTrue(math.isfinite(z_val))

    def test_welford_zero_variance_protection(self) -> None:
        """constant feature must guard division by zero and standardize to 0.0."""
        probe = self.cleaner.probe_welford_series("constant_col", [42.0, 42.0, 42.0, 42.0])
        self.assertTrue(probe["stats"]["zero_variance_guarded"])
        self.assertEqual(probe["stats"]["std"], 0.0)
        self.assertEqual(probe["standardized_values"], [0.0, 0.0, 0.0, 0.0])


if __name__ == "__main__":
    unittest.main()
