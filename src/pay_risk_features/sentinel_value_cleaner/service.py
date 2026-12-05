"""Service facade for sentinel scrubbing, anti-future-leak checks, and Welford scaling."""

from __future__ import annotations

from typing import Any

from pay_risk_features.feature_schema_adapter.contracts import AdaptedFeatureRecord

from .contracts import (
    CleanedFeatureRecord,
    CleaningPolicy,
    WelfordRunningStats,
)
from .welford_cleaner import WelfordFeatureCleaner


class SentinelValueCleanerService:
    """Public entry point for M3 feature cleaning and online Welford standardization."""

    def __init__(self, policy: dict[str, Any]) -> None:
        self._policy_dict = dict(policy)
        self._cleaning_policy = CleaningPolicy.from_policy_dict(self._policy_dict)
        self._feature_order = tuple(
            str(name) for name in self._policy_dict.get("frame_feature_order", [])
        )
        self._cleaner = WelfordFeatureCleaner(self._cleaning_policy)

    @property
    def feature_order(self) -> tuple[str, ...]:
        return self._feature_order

    def clean_batch(
        self,
        adapted_records: list[AdaptedFeatureRecord],
        feature_order: tuple[str, ...] | None = None,
        fit_stats: bool = True,
    ) -> tuple[list[CleanedFeatureRecord], dict[str, WelfordRunningStats]]:
        resolved_order = feature_order or self._feature_order
        if not resolved_order and adapted_records:
            resolved_order = tuple(sorted(adapted_records[0].mapped_features.keys()))
        return self._cleaner.clean_batch(
            records=adapted_records,
            feature_order=resolved_order,
            fit_stats=fit_stats,
        )

    def clean_single(
        self,
        adapted_record: AdaptedFeatureRecord,
        feature_order: tuple[str, ...] | None = None,
        fit_stats: bool = False,
    ) -> CleanedFeatureRecord:
        cleaned_list, _ = self.clean_batch(
            [adapted_record],
            feature_order=feature_order,
            fit_stats=fit_stats,
        )
        return cleaned_list[0]

    def probe_welford_series(
        self,
        feature_name: str,
        values: list[float],
    ) -> dict[str, Any]:
        z_scores, stats = self._cleaner.standardize_series(feature_name, values)
        return {
            "feature_name": feature_name,
            "stats": stats.to_dict(),
            "standardized_values": z_scores,
        }

    def stats_snapshot(self) -> dict[str, dict[str, Any]]:
        return {name: snap.to_dict() for name, snap in self._cleaner.current_stats().items()}
