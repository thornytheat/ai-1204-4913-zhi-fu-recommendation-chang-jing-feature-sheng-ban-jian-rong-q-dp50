"""Data contracts for multi-tier fallback imputation and bucket metric evaluation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class TierProfile:
    """Aggregated statistical baseline for a merchant, category, or global tier."""

    tier_level: str
    bucket_id: str
    sample_count: int
    positive_count: int
    means: dict[str, float]

    @classmethod
    def from_dict(cls, tier_level: str, bucket_id: str, raw: dict[str, Any]) -> "TierProfile":
        return cls(
            tier_level=tier_level,
            bucket_id=bucket_id,
            sample_count=int(raw.get("sample_count", 0)),
            positive_count=int(raw.get("positive_count", 0)),
            means={str(k): float(v) for k, v in raw.get("means", {}).items()},
        )


@dataclass(frozen=True)
class FallbackDecision:
    """Single-feature imputation provenance record."""

    feature_name: str
    source_tier: str
    value: float
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "feature_name": self.feature_name,
            "source_tier": self.source_tier,
            "value": round(self.value, 6),
            "reason": self.reason,
        }


@dataclass(frozen=True)
class BucketMetricReport:
    """Safe evaluation metrics for a merchant or category bucket."""

    bucket_id: str
    total_samples: int
    positive_samples: int
    predicted_positives: int
    positive_rate: float
    precision: float
    recall: float
    f1_score: float
    pr_auc: float
    status: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "bucket_id": self.bucket_id,
            "total_samples": self.total_samples,
            "positive_samples": self.positive_samples,
            "predicted_positives": self.predicted_positives,
            "positive_rate": round(self.positive_rate, 6),
            "precision": round(self.precision, 6),
            "recall": round(self.recall, 6),
            "f1_score": round(self.f1_score, 6),
            "pr_auc": round(self.pr_auc, 6),
            "status": self.status,
        }


@dataclass(frozen=True)
class ImputedFeatureRecord:
    """Complete finite feature record after hierarchical merchant->category->global fallback."""

    event_id: str
    request_ts: str
    source_schema_version: str
    target_schema_version: str
    contract_digest: str
    merchant_id: str
    category_id: str
    imputed_features: dict[str, float]
    feature_tiers: dict[str, str]
    decisions: tuple[FallbackDecision, ...] = field(default_factory=tuple)
    used_fallback: bool = False
    drift_forced_fallback: bool = False
    ood_rejected: bool = False
    leak_quarantined: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "request_ts": self.request_ts,
            "source_schema_version": self.source_schema_version,
            "target_schema_version": self.target_schema_version,
            "contract_digest": self.contract_digest,
            "merchant_id": self.merchant_id,
            "category_id": self.category_id,
            "imputed_features": {k: round(v, 6) for k, v in self.imputed_features.items()},
            "feature_tiers": dict(self.feature_tiers),
            "decisions": [d.to_dict() for d in self.decisions],
            "used_fallback": self.used_fallback,
            "drift_forced_fallback": self.drift_forced_fallback,
            "ood_rejected": self.ood_rejected,
            "leak_quarantined": self.leak_quarantined,
        }
