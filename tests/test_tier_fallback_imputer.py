"""Unit tests for M5 tier_fallback_imputer (3-tier fallback &  empty-positive metrics)."""

from __future__ import annotations

import json
import math
from pathlib import Path
import tempfile
import unittest

from pay_risk_features.core import SchemaWalDatabase, default_sample_dir, load_policy_config
from pay_risk_features.psi_shift_detector import FrameOodAssessment, PsiShiftDetectorService
from pay_risk_features.sentinel_value_cleaner import CleanedFeatureRecord
from pay_risk_features.tier_fallback_imputer import TierFallbackImputerService


class TestTierFallbackImputer(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = SchemaWalDatabase(Path(self._tmp.name) / "imputer.sqlite3")
        self.policy = load_policy_config()
        self.drift = PsiShiftDetectorService.from_baseline_file(
            self.db,
            default_sample_dir() / "psi_baseline_buckets.json",
            self.policy,
        )
        self.imputer = TierFallbackImputerService.from_profiles_file(
            default_sample_dir() / "tier_fallback_profiles.json",
            self.policy,
            drift_service=self.drift,
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _make_cleaned(
        self,
        event_id: str,
        merchant_id: str,
        category_id: str,
        cleaned_features: dict[str, float | None],
        missing_reasons: dict[str, str] | None = None,
    ) -> CleanedFeatureRecord:
        return CleanedFeatureRecord(
            event_id=event_id,
            request_ts="2026-12-04T09:30:00Z",
            source_schema_version="v1.0",
            target_schema_version="v2.0",
            contract_digest="digest_v2",
            merchant_id=merchant_id,
            category_id=category_id,
            cleaned_features=cleaned_features,
            standardized_features={k: (0.0 if v is not None else None) for k, v in cleaned_features.items()},
            missing_reasons=missing_reasons or {},
        )

    def test_merchant_tier_used_when_merchant_has_sufficient_samples(self) -> None:
        rec = self._make_cleaned(
            "evt_m1",
            "MCH_COFFEE_01",
            "CAT_BEVERAGE",
            {
                "order_amount_yuan": 40.0,
                "coupon_discount_yuan": 5.0,
                "discount_rate": 0.125,
                "user_30d_pay_amount_yuan": None,
                "merchant_refund_rate_7d": 0.012,
                "user_coupon_redeem_ratio": None,
                "device_risk_score": 0.14,
                "log_order_amount": 3.71,
            },
            {"user_30d_pay_amount_yuan": "sentinel_numeric:-999.0"},
        )
        imputed = self.imputer.impute_batch([rec], schema_version="v2.0")[0]
        self.assertTrue(imputed.used_fallback)
        self.assertEqual(imputed.feature_tiers["user_30d_pay_amount_yuan"], "MERCHANT")
        self.assertAlmostEqual(imputed.imputed_features["user_30d_pay_amount_yuan"], 510.0, places=4)

    def test_category_tier_used_when_merchant_is_cold_start(self) -> None:
        rec = self._make_cleaned(
            "evt_c1",
            "MCH_NEW_09",
            "CAT_DINING",
            {
                "order_amount_yuan": 86.0,
                "coupon_discount_yuan": 10.0,
                "discount_rate": 0.116,
                "user_30d_pay_amount_yuan": None,
                "merchant_refund_rate_7d": None,
                "user_coupon_redeem_ratio": 0.28,
                "device_risk_score": 0.16,
                "log_order_amount": 4.46,
            },
        )
        imputed = self.imputer.impute_batch([rec], schema_version="v2.0")[0]
        self.assertEqual(imputed.feature_tiers["merchant_refund_rate_7d"], "CATEGORY")
        self.assertAlmostEqual(imputed.imputed_features["merchant_refund_rate_7d"], 0.029, places=6)

    def test_global_tier_used_when_merchant_and_category_unknown(self) -> None:
        rec = self._make_cleaned(
            "evt_g1",
            "MCH_UNKNOWN",
            "CAT_UNKNOWN",
            {
                "order_amount_yuan": 100.0,
                "coupon_discount_yuan": None,
                "discount_rate": None,
                "user_30d_pay_amount_yuan": None,
                "merchant_refund_rate_7d": None,
                "user_coupon_redeem_ratio": None,
                "device_risk_score": None,
                "log_order_amount": 4.61,
            },
        )
        imputed = self.imputer.impute_batch([rec], schema_version="v2.0")[0]
        self.assertEqual(imputed.feature_tiers["coupon_discount_yuan"], "GLOBAL")
        self.assertAlmostEqual(imputed.imputed_features["coupon_discount_yuan"], 14.5, places=6)

    def test_drift_flag_forces_coarse_fallback_for_ood_frame(self) -> None:
        self.drift.set_manual_drift_flag("v2.0", "digest_v2", True, ("order_amount_yuan",))
        rec = self._make_cleaned(
            "evt_ood",
            "MCH_COFFEE_01",
            "CAT_BEVERAGE",
            {
                "order_amount_yuan": 6800.0,
                "coupon_discount_yuan": 390.0,
                "discount_rate": 0.057,
                "user_30d_pay_amount_yuan": 500.0,
                "merchant_refund_rate_7d": 0.02,
                "user_coupon_redeem_ratio": 0.35,
                "device_risk_score": 0.92,
                "log_order_amount": 8.82,
            },
        )
        ood = FrameOodAssessment(
            event_id="evt_ood",
            raw_margin=-3.2,
            calibrated_confidence=0.11,
            max_abs_zscore=12.4,
            ood_rejected=True,
            triggered_features=("order_amount_yuan", "device_risk_score"),
            rejection_reason="zscore_exceeds_6.0",
        )
        imputed = self.imputer.impute_batch(
            [rec],
            ood_assessments={"evt_ood": ood},
            schema_version="v2.0",
        )[0]
        self.assertTrue(imputed.drift_forced_fallback)
        self.assertEqual(imputed.feature_tiers["order_amount_yuan"], "CATEGORY")
        self.assertAlmostEqual(imputed.imputed_features["order_amount_yuan"], 45.0, places=4)

    def test_empty_positive_sample_bucket_metrics_safe(self) -> None:
        """bucket with zero positive labels returns finite safe metrics without ZeroDivisionError."""
        report = self.imputer.evaluate_bucket("MCH_EMPTY_POS_BUCKET")
        self.assertEqual(report.status, "insufficient_positives")
        self.assertEqual(report.total_samples, 3)
        self.assertEqual(report.positive_samples, 0)
        self.assertEqual(report.precision, 0.0)
        self.assertEqual(report.recall, 0.0)
        self.assertEqual(report.pr_auc, 0.0)
        self.assertTrue(math.isfinite(report.f1_score))

    def test_normal_and_empty_bucket_metric_evaluation(self) -> None:
        """verify both populated positive bucket and completely empty bucket."""
        normal_rep = self.imputer.evaluate_bucket("MCH_COFFEE_01")
        self.assertEqual(normal_rep.status, "ok")
        self.assertGreater(normal_rep.pr_auc, 0.9)
        self.assertAlmostEqual(normal_rep.precision, 1.0, places=6)
        self.assertAlmostEqual(normal_rep.recall, 1.0, places=6)

        empty_rep = self.imputer.evaluate_bucket("NON_EXISTENT", samples=[])
        self.assertEqual(empty_rep.status, "empty_bucket")
        self.assertEqual(empty_rep.pr_auc, 0.0)


if __name__ == "__main__":
    unittest.main()
