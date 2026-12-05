"""Service facade linking persisted drift flags with hierarchical fallback imputation."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from pay_risk_features.psi_shift_detector.contracts import FrameOodAssessment
from pay_risk_features.psi_shift_detector.service import PsiShiftDetectorService
from pay_risk_features.sentinel_value_cleaner.contracts import CleanedFeatureRecord

from .contracts import BucketMetricReport, ImputedFeatureRecord, TierProfile
from .hierarchical_imputer import HierarchicalFallbackImputer, evaluate_bucket_metrics


class TierFallbackImputerService:
    """Applies merchant->category->global imputation governed by contract drift state."""

    def __init__(
        self,
        profiles_payload: dict[str, Any],
        policy: dict[str, Any],
        drift_service: PsiShiftDetectorService | None = None,
    ) -> None:
        merchants = {
            mid: TierProfile.from_dict("MERCHANT", mid, raw)
            for mid, raw in profiles_payload.get("merchant_profiles", {}).items()
        }
        categories = {
            cid: TierProfile.from_dict("CATEGORY", cid, raw)
            for cid, raw in profiles_payload.get("category_profiles", {}).items()
        }
        global_profile = TierProfile.from_dict(
            "GLOBAL",
            "GLOBAL_BASELINE",
            profiles_payload.get("global_baseline", {}),
        )
        self._bucket_eval_samples: dict[str, list[dict[str, Any]]] = {
            str(k): list(v)
            for k, v in profiles_payload.get("bucket_eval_samples", {}).items()
        }
        self._feature_order = tuple(
            str(name) for name in policy.get("frame_feature_order", [])
        )
        self._drift_service = drift_service
        self._imputer = HierarchicalFallbackImputer(
            merchant_profiles=merchants,
            category_profiles=categories,
            global_profile=global_profile,
            min_bucket_samples=int(policy.get("fallback_min_bucket_samples", 15)),
        )

    @classmethod
    def from_profiles_file(
        cls,
        profiles_path: Path | str,
        policy: dict[str, Any],
        drift_service: PsiShiftDetectorService | None = None,
    ) -> "TierFallbackImputerService":
        with Path(profiles_path).open("r", encoding="utf-8") as handle:
            payload = json.load(handle)
        return cls(profiles_payload=payload, policy=policy, drift_service=drift_service)

    def impute_batch(
        self,
        cleaned_records: list[CleanedFeatureRecord],
        ood_assessments: dict[str, FrameOodAssessment] | None = None,
        schema_version: str | None = None,
        force_drift_degraded: bool | None = None,
    ) -> list[ImputedFeatureRecord]:
        drift_active = False
        if force_drift_degraded is not None:
            drift_active = bool(force_drift_degraded)
        elif self._drift_service is not None and schema_version:
            drift_active = self._drift_service.is_drift_degraded(schema_version)

        results: list[ImputedFeatureRecord] = []
        for record in cleaned_records:
            ood = ood_assessments.get(record.event_id) if ood_assessments else None
            results.append(
                self._imputer.impute_record(
                    record=record,
                    feature_order=self._feature_order,
                    ood_assessment=ood,
                    contract_drift_degraded=drift_active,
                )
            )
        return results

    def evaluate_bucket(
        self,
        bucket_id: str,
        samples: list[dict[str, Any]] | None = None,
        score_threshold: float = 0.5,
    ) -> BucketMetricReport:
        resolved = samples if samples is not None else self._bucket_eval_samples.get(bucket_id, [])
        return evaluate_bucket_metrics(
            bucket_id=bucket_id,
            samples=resolved,
            score_threshold=score_threshold,
        )

    def evaluate_all_configured_buckets(
        self,
        score_threshold: float = 0.5,
    ) -> dict[str, BucketMetricReport]:
        return {
            bid: evaluate_bucket_metrics(bid, rows, score_threshold=score_threshold)
            for bid, rows in sorted(self._bucket_eval_samples.items())
        }
