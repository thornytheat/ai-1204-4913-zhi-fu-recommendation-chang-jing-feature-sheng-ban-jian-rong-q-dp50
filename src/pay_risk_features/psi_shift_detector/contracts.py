"""Data contracts for online PSI distribution drift and OOD confidence gating."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class FeatureBaselineBucket:
    """Reference distribution bins and moments for one canonical feature."""

    feature_name: str
    edges: tuple[float, ...]
    expected_ratios: tuple[float, ...]
    mean: float
    std: float

    @classmethod
    def from_dict(cls, feature_name: str, raw: dict[str, Any]) -> "FeatureBaselineBucket":
        edges = tuple(float(v) for v in raw["edges"])
        ratios = tuple(float(v) for v in raw["expected_ratios"])
        if len(edges) != len(ratios) + 1:
            raise ValueError(
                f"Baseline for {feature_name} requires len(edges) == len(expected_ratios) + 1"
            )
        return cls(
            feature_name=feature_name,
            edges=edges,
            expected_ratios=ratios,
            mean=float(raw["mean"]),
            std=max(float(raw["std"]), 1e-9),
        )


@dataclass(frozen=True)
class FeaturePsiMetric:
    """Computed Population Stability Index for a single feature over an online batch."""

    feature_name: str
    sample_count: int
    psi: float
    severity: str
    actual_ratios: tuple[float, ...]
    expected_ratios: tuple[float, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "feature_name": self.feature_name,
            "sample_count": self.sample_count,
            "psi": round(self.psi, 6),
            "severity": self.severity,
            "actual_ratios": [round(x, 6) for x in self.actual_ratios],
            "expected_ratios": [round(x, 6) for x in self.expected_ratios],
        }


@dataclass(frozen=True)
class FrameOodAssessment:
    """Per-event temperature-calibrated confidence score and OOD rejection decision."""

    event_id: str
    raw_margin: float
    calibrated_confidence: float
    max_abs_zscore: float
    ood_rejected: bool
    triggered_features: tuple[str, ...] = field(default_factory=tuple)
    rejection_reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "raw_margin": round(self.raw_margin, 6),
            "calibrated_confidence": round(self.calibrated_confidence, 6),
            "max_abs_zscore": round(self.max_abs_zscore, 6),
            "ood_rejected": self.ood_rejected,
            "triggered_features": list(self.triggered_features),
            "rejection_reason": self.rejection_reason,
        }


@dataclass(frozen=True)
class DriftStatusFlag:
    """Persisted contract-version drift flag stored in SQLite WAL."""

    schema_version: str
    contract_digest: str
    max_psi: float
    mean_psi: float
    drift_level: str
    drift_degraded: bool
    ood_rate: float
    triggered_features: tuple[str, ...] = field(default_factory=tuple)
    evaluated_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "contract_digest": self.contract_digest,
            "max_psi": round(self.max_psi, 6),
            "mean_psi": round(self.mean_psi, 6),
            "drift_level": self.drift_level,
            "drift_degraded": self.drift_degraded,
            "ood_rate": round(self.ood_rate, 6),
            "triggered_features": list(self.triggered_features),
            "evaluated_at": self.evaluated_at,
        }
