"""Hierarchical merchant->category->global fallback imputer and  safe metrics."""

from __future__ import annotations

import math
from typing import Any

from pay_risk_features.psi_shift_detector.contracts import FrameOodAssessment
from pay_risk_features.sentinel_value_cleaner.contracts import CleanedFeatureRecord

from .contracts import (
    BucketMetricReport,
    FallbackDecision,
    ImputedFeatureRecord,
    TierProfile,
)


def evaluate_bucket_metrics(
    bucket_id: str,
    samples: list[dict[str, Any]],
    score_threshold: float = 0.5,
) -> BucketMetricReport:
    """evaluate precision/recall/F1/PR-AUC safely on empty-positive buckets."""
    total = len(samples)
    if total == 0:
        return BucketMetricReport(
            bucket_id=bucket_id,
            total_samples=0,
            positive_samples=0,
            predicted_positives=0,
            positive_rate=0.0,
            precision=0.0,
            recall=0.0,
            f1_score=0.0,
            pr_auc=0.0,
            status="empty_bucket",
        )

    pairs: list[tuple[float, int]] = []
    pos_total = 0
    tp = 0
    fp = 0
    for row in samples:
        y_true = 1 if int(row.get("y_true", 0)) > 0 else 0
        y_score = float(row.get("y_score", 0.0))
        if not math.isfinite(y_score):
            y_score = 0.0
        pairs.append((y_score, y_true))
        pos_total += y_true
        if y_score >= score_threshold:
            if y_true == 1:
                tp += 1
            else:
                fp += 1

    pred_pos = tp + fp
    pos_rate = pos_total / total
    if pos_total == 0:
        return BucketMetricReport(
            bucket_id=bucket_id,
            total_samples=total,
            positive_samples=0,
            predicted_positives=pred_pos,
            positive_rate=0.0,
            precision=0.0,
            recall=0.0,
            f1_score=0.0,
            pr_auc=0.0,
            status="insufficient_positives",
        )

    precision = (tp / pred_pos) if pred_pos > 0 else 0.0
    recall = tp / pos_total
    f1 = (2.0 * precision * recall / (precision + recall)) if (precision + recall) > 0.0 else 0.0

    # Trapezoidal Precision-Recall AUC sorted by descending score
    pairs.sort(key=lambda item: item[0], reverse=True)
    cum_tp = 0
    prev_recall = 0.0
    pr_auc = 0.0
    for idx, (_, label) in enumerate(pairs, start=1):
        if label == 1:
            cum_tp += 1
            cur_recall = cum_tp / pos_total
            cur_prec = cum_tp / idx
            pr_auc += (cur_recall - prev_recall) * cur_prec
            prev_recall = cur_recall

    return BucketMetricReport(
        bucket_id=bucket_id,
        total_samples=total,
        positive_samples=pos_total,
        predicted_positives=pred_pos,
        positive_rate=pos_rate,
        precision=precision,
        recall=recall,
        f1_score=f1,
        pr_auc=min(max(pr_auc, 0.0), 1.0),
        status="ok",
    )


class HierarchicalFallbackImputer:
    """Resolves missing, quarantined, or drift-degraded features across 3 fallback tiers."""

    def __init__(
        self,
        merchant_profiles: dict[str, TierProfile],
        category_profiles: dict[str, TierProfile],
        global_profile: TierProfile,
        min_bucket_samples: int = 15,
    ) -> None:
        self._merchants = dict(merchant_profiles)
        self._categories = dict(category_profiles)
        self._global = global_profile
        self._min_samples = max(int(min_bucket_samples), 1)

    def resolve_fallback_value(
        self,
        feature_name: str,
        merchant_id: str,
        category_id: str,
        allow_merchant_tier: bool = True,
    ) -> tuple[float, str]:
        """Traverse MERCHANT -> CATEGORY -> GLOBAL tiers respecting minimum bucket support."""
        if allow_merchant_tier:
            mch = self._merchants.get(merchant_id)
            if (
                mch is not None
                and mch.sample_count >= self._min_samples
                and feature_name in mch.means
            ):
                return mch.means[feature_name], "MERCHANT"

        cat = self._categories.get(category_id)
        if (
            cat is not None
            and cat.sample_count >= self._min_samples
            and feature_name in cat.means
        ):
            return cat.means[feature_name], "CATEGORY"

        if feature_name in self._global.means:
            return self._global.means[feature_name], "GLOBAL"
        return 0.0, "GLOBAL"

    def impute_record(
        self,
        record: CleanedFeatureRecord,
        feature_order: tuple[str, ...],
        ood_assessment: FrameOodAssessment | None = None,
        contract_drift_degraded: bool = False,
    ) -> ImputedFeatureRecord:
        ood_rejected = bool(ood_assessment.ood_rejected) if ood_assessment is not None else False
        ood_triggered = (
            set(ood_assessment.triggered_features) if ood_assessment is not None else set()
        )
        imputed: dict[str, float] = {}
        tiers: dict[str, str] = {}
        decisions: list[FallbackDecision] = []
        used_fallback = False
        drift_forced = False

        for fname in feature_order:
            raw_val = record.cleaned_features.get(fname)
            missing_reason = record.missing_reasons.get(fname)

            # Force coarse fallback tier when OOD rejected or severe contract drift hits this feature
            force_for_ood = ood_rejected and (fname in ood_triggered or contract_drift_degraded)
            if raw_val is None or not math.isfinite(raw_val):
                val, tier = self.resolve_fallback_value(
                    feature_name=fname,
                    merchant_id=record.merchant_id,
                    category_id=record.category_id,
                    allow_merchant_tier=not contract_drift_degraded,
                )
                imputed[fname] = val
                tiers[fname] = tier
                used_fallback = True
                decisions.append(
                    FallbackDecision(
                        feature_name=fname,
                        source_tier=tier,
                        value=val,
                        reason=missing_reason or "missing_value",
                    )
                )
            elif force_for_ood:
                # Bypass noisy merchant tier under severe drift or OOD shift
                val, tier = self.resolve_fallback_value(
                    feature_name=fname,
                    merchant_id=record.merchant_id,
                    category_id=record.category_id,
                    allow_merchant_tier=False,
                )
                imputed[fname] = val
                tiers[fname] = tier
                used_fallback = True
                drift_forced = True
                decisions.append(
                    FallbackDecision(
                        feature_name=fname,
                        source_tier=tier,
                        value=val,
                        reason="ood_or_drift_forced_fallback",
                    )
                )
            else:
                imputed[fname] = float(raw_val)
                tiers[fname] = "RAW"

        # Keep derived discount_rate consistent if order_amount_yuan and coupon_discount_yuan exist
        if "discount_rate" in imputed and tiers.get("discount_rate") != "RAW":
            amt = imputed.get("order_amount_yuan", 0.0)
            disc = imputed.get("coupon_discount_yuan", 0.0)
            if amt > 0.0 and disc >= 0.0:
                imputed["discount_rate"] = round(min(max(disc / amt, 0.0), 0.95), 6)

        return ImputedFeatureRecord(
            event_id=record.event_id,
            request_ts=record.request_ts,
            source_schema_version=record.source_schema_version,
            target_schema_version=record.target_schema_version,
            contract_digest=record.contract_digest,
            merchant_id=record.merchant_id,
            category_id=record.category_id,
            imputed_features=imputed,
            feature_tiers=tiers,
            decisions=tuple(decisions),
            used_fallback=used_fallback,
            drift_forced_fallback=drift_forced,
            ood_rejected=ood_rejected,
            leak_quarantined=record.leak_quarantined,
        )
