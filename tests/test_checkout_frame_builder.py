"""Unit tests for M6 checkout_frame_builder (fixed frame order &  Batch Invariance)."""

from __future__ import annotations

import math
from pathlib import Path
import tempfile
import unittest

from pay_risk_features.checkout_frame_builder import CheckoutFrameBuilderService
from pay_risk_features.core import SchemaWalDatabase, default_sample_dir, load_policy_config
from pay_risk_features.psi_shift_detector import PsiShiftDetectorService
from pay_risk_features.tier_fallback_imputer import ImputedFeatureRecord


class TestCheckoutFrameBuilder(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = SchemaWalDatabase(Path(self._tmp.name) / "frames.sqlite3")
        self.policy = load_policy_config()
        self.drift = PsiShiftDetectorService.from_baseline_file(
            self.db,
            default_sample_dir() / "psi_baseline_buckets.json",
            self.policy,
        )
        self.builder = CheckoutFrameBuilderService.from_baseline_file(
            self.policy,
            default_sample_dir() / "psi_baseline_buckets.json",
            drift_service=self.drift,
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _make_imputed(
        self,
        event_id: str,
        order_amount: float = 120.0,
        discount: float = 15.0,
        device_risk: float = 0.12,
        ood_rejected: bool = False,
        drift_forced: bool = False,
    ) -> ImputedFeatureRecord:
        features = {
            "order_amount_yuan": order_amount,
            "coupon_discount_yuan": discount,
            "discount_rate": discount / max(order_amount, 1.0),
            "user_30d_pay_amount_yuan": 900.0,
            "merchant_refund_rate_7d": 0.02,
            "user_coupon_redeem_ratio": 0.42,
            "device_risk_score": device_risk,
            "log_order_amount": math.log1p(order_amount),
        }
        return ImputedFeatureRecord(
            event_id=event_id,
            request_ts="2026-12-04T09:40:00Z",
            source_schema_version="v2.0",
            target_schema_version="v2.0",
            contract_digest="digest_v2",
            merchant_id="MCH_FRESH_02",
            category_id="CAT_GROCERY",
            imputed_features=features,
            feature_tiers={k: "RAW" for k in features},
            used_fallback=drift_forced,
            drift_forced_fallback=drift_forced,
            ood_rejected=ood_rejected,
            leak_quarantined=False,
        )

    def test_frame_feature_order_and_finite_dense_vector(self) -> None:
        rec = self._make_imputed("evt_f1")
        frame = self.builder.assemble_frames([rec], schema_version="v2.0")[0]
        self.assertEqual(list(frame.feature_names), self.policy["frame_feature_order"])
        self.assertEqual(len(frame.dense_vector), len(self.policy["frame_feature_order"]))
        self.assertTrue(all(math.isfinite(x) for x in frame.dense_vector))
        self.assertGreater(frame.propensity_score, 0.0)
        self.assertLess(frame.propensity_score, 1.0)

    def test_batch_1_vs_padded_batch_6_invariance(self) -> None:
        """batch=1 dense vector and propensity score must exactly match padded batch=6."""
        anchor = self._make_imputed("evt_anchor", order_amount=142.0, discount=18.0, device_risk=0.11)
        peers = [
            self._make_imputed("evt_p1", order_amount=25.0, discount=2.0, device_risk=0.05),
            self._make_imputed("evt_p2", order_amount=980.0, discount=90.0, device_risk=0.72),
            self._make_imputed("evt_p3", order_amount=55.0, discount=12.0, device_risk=0.31),
        ]
        check = self.builder.verify_batch_invariance(
            anchor_record=anchor,
            peer_records=peers,
            pad_to_batch_size=6,
            schema_version="v2.0",
            tolerance=1e-12,
        )
        self.assertTrue(check.invariant)
        self.assertEqual(check.padded_batch_size, 6)
        self.assertLessEqual(check.max_vector_abs_diff, 1e-12)
        self.assertLessEqual(check.score_abs_diff, 1e-12)
        self.assertLessEqual(check.logit_abs_diff, 1e-12)

    def test_invariance_holds_across_different_padding_sizes(self) -> None:
        """varying padding lengths (1, 4, 8, 16) cannot alter valid row scores."""
        anchor = self._make_imputed("evt_pad_inv", order_amount=88.0, discount=11.0, device_risk=0.18)
        frame = self.builder.assemble_frames([anchor], schema_version="v2.0")[0]
        scores = []
        for size in (1, 4, 8, 16):
            padded = self.builder.build_padded_batch([frame], pad_to_batch_size=size, schema_version="v2.0")
            self.assertEqual(padded.batch_size, size)
            self.assertEqual(sum(padded.attention_mask), 1)
            scores.append(padded.row_scores[0])
        for score in scores[1:]:
            self.assertAlmostEqual(scores[0], score, places=12)

    def test_padding_slots_carry_zero_mask_and_excluded_from_mean(self) -> None:
        rec = self._make_imputed("evt_mask")
        frame = self.builder.assemble_frames([rec], schema_version="v2.0")[0]
        padded = self.builder.build_padded_batch([frame], pad_to_batch_size=5, schema_version="v2.0")
        self.assertEqual(padded.attention_mask, (1, 0, 0, 0, 0))
        self.assertAlmostEqual(padded.masked_mean_score, padded.row_scores[0], places=12)
        self.assertEqual(padded.row_scores[1:], (0.0, 0.0, 0.0, 0.0))

    def test_drift_flag_dampens_propensity_logit_conservatively(self) -> None:
        rec = self._make_imputed("evt_drift_cmp", order_amount=220.0, discount=35.0, device_risk=0.05)
        normal_frame = self.builder.assemble_frames([rec], drift_degraded=False)[0]
        degraded_frame = self.builder.assemble_frames([rec], drift_degraded=True)[0]
        self.assertLess(abs(degraded_frame.propensity_logit), abs(normal_frame.propensity_logit))

    def test_ood_rejected_frame_stronger_dampening_than_drift_only(self) -> None:
        rec_norm = self._make_imputed("evt_cmp_a", order_amount=220.0, discount=35.0, device_risk=0.05, ood_rejected=False)
        rec_ood = self._make_imputed("evt_cmp_b", order_amount=220.0, discount=35.0, device_risk=0.05, ood_rejected=True)
        frame_norm = self.builder.assemble_frames([rec_norm], drift_degraded=False)[0]
        frame_ood = self.builder.assemble_frames([rec_ood], drift_degraded=False)[0]
        self.assertLess(abs(frame_ood.propensity_logit), abs(frame_norm.propensity_logit))


if __name__ == "__main__":
    unittest.main()
