"""Data contracts for sentinel cleaning, temporal leakage checks, and Welford scaling."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class CleaningPolicy:
    """Configuration contract for sentinel recognition, skew bounds, and variance floor."""

    sentinel_numeric_values: tuple[float, ...]
    sentinel_string_tokens: tuple[str, ...]
    non_negative_features: tuple[str, ...]
    welford_variance_eps: float = 1e-9
    max_clock_skew_seconds: int = 5
    leak_sensitive_features: tuple[str, ...] = (
        "user_30d_pay_amount_yuan",
        "merchant_refund_rate_7d",
        "user_coupon_redeem_ratio",
    )

    @classmethod
    def from_policy_dict(cls, policy: dict[str, Any]) -> "CleaningPolicy":
        return cls(
            sentinel_numeric_values=tuple(
                float(x) for x in policy.get("sentinel_numeric_values", [-999.0, -9999.0, -1.0])
            ),
            sentinel_string_tokens=tuple(
                str(x) for x in policy.get("sentinel_string_tokens", ["", "NULL", "null", "NaN", "N/A"])
            ),
            non_negative_features=tuple(
                str(x) for x in policy.get("non_negative_features", [])
            ),
            welford_variance_eps=float(policy.get("welford_variance_eps", 1e-9)),
            max_clock_skew_seconds=int(policy.get("max_clock_skew_seconds", 5)),
        )


@dataclass(frozen=True)
class TemporalLeakViolation:
    """Details of a future-timestamp leakage violation detected in an event."""

    field_name: str
    observed_ts: str
    request_ts: str
    skew_seconds: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "field_name": self.field_name,
            "observed_ts": self.observed_ts,
            "request_ts": self.request_ts,
            "skew_seconds": round(self.skew_seconds, 3),
        }


@dataclass(frozen=True)
class WelfordRunningStats:
    """Immutable snapshot of shift-invariant single-pass Welford online statistics."""

    feature_name: str
    count: int
    anchor: float
    mean: float
    variance: float
    std: float
    zero_variance_guarded: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "feature_name": self.feature_name,
            "count": self.count,
            "anchor": self.anchor,
            "mean": self.mean,
            "variance": self.variance,
            "std": self.std,
            "zero_variance_guarded": self.zero_variance_guarded,
        }


@dataclass(frozen=True)
class CleanedFeatureRecord:
    """Feature record after sentinel scrubbing, anti-future-leak quarantine, and scaling."""

    event_id: str
    request_ts: str
    source_schema_version: str
    target_schema_version: str
    contract_digest: str
    merchant_id: str
    category_id: str
    cleaned_features: dict[str, float | None]
    standardized_features: dict[str, float | None]
    missing_reasons: dict[str, str] = field(default_factory=dict)
    leak_quarantined: bool = False
    leak_violations: tuple[TemporalLeakViolation, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "request_ts": self.request_ts,
            "source_schema_version": self.source_schema_version,
            "target_schema_version": self.target_schema_version,
            "contract_digest": self.contract_digest,
            "merchant_id": self.merchant_id,
            "category_id": self.category_id,
            "cleaned_features": dict(self.cleaned_features),
            "standardized_features": dict(self.standardized_features),
            "missing_reasons": dict(self.missing_reasons),
            "leak_quarantined": self.leak_quarantined,
            "leak_violations": [item.to_dict() for item in self.leak_violations],
        }
