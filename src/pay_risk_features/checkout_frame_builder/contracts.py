"""Data contracts for checkout recommendation model feature frames and padded batches."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

TIER_CODE_MAP: dict[str, int] = {
    "RAW": 0,
    "MERCHANT": 1,
    "CATEGORY": 2,
    "GLOBAL": 3,
}


@dataclass(frozen=True)
class ModelFeatureFrame:
    """Final fixed-order model input frame for a single checkout recommendation request."""

    event_id: str
    source_schema_version: str
    target_schema_version: str
    contract_digest: str
    feature_names: tuple[str, ...]
    raw_values: tuple[float, ...]
    dense_vector: tuple[float, ...]
    tier_codes: tuple[int, ...]
    feature_tiers: dict[str, str]
    used_fallback: bool
    drift_forced_fallback: bool
    ood_rejected: bool
    leak_quarantined: bool
    propensity_logit: float
    propensity_score: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "source_schema_version": self.source_schema_version,
            "target_schema_version": self.target_schema_version,
            "contract_digest": self.contract_digest,
            "feature_names": list(self.feature_names),
            "raw_values": [round(x, 6) for x in self.raw_values],
            "dense_vector": [round(x, 10) for x in self.dense_vector],
            "tier_codes": list(self.tier_codes),
            "feature_tiers": dict(self.feature_tiers),
            "used_fallback": self.used_fallback,
            "drift_forced_fallback": self.drift_forced_fallback,
            "ood_rejected": self.ood_rejected,
            "leak_quarantined": self.leak_quarantined,
            "propensity_logit": round(self.propensity_logit, 10),
            "propensity_score": round(self.propensity_score, 10),
        }


@dataclass(frozen=True)
class PaddedBatchTensor:
    """Dynamically padded mini-batch preserving strict row-wise mask isolation."""

    batch_size: int
    valid_count: int
    feature_dim: int
    event_ids: tuple[str, ...]
    dense_matrix: tuple[tuple[float, ...], ...]
    attention_mask: tuple[int, ...]
    row_logits: tuple[float, ...]
    row_scores: tuple[float, ...]
    masked_mean_score: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_size": self.batch_size,
            "valid_count": self.valid_count,
            "feature_dim": self.feature_dim,
            "event_ids": list(self.event_ids),
            "attention_mask": list(self.attention_mask),
            "row_logits": [round(x, 10) for x in self.row_logits],
            "row_scores": [round(x, 10) for x in self.row_scores],
            "masked_mean_score": round(self.masked_mean_score, 10),
        }


@dataclass(frozen=True)
class BatchInvarianceCheck:
    """Comparison proof between batch=1 inference and dynamically padded batch=K inference."""

    anchor_event_id: str
    padded_batch_size: int
    max_vector_abs_diff: float
    score_abs_diff: float
    logit_abs_diff: float
    tolerance: float
    invariant: bool
    notes: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "anchor_event_id": self.anchor_event_id,
            "padded_batch_size": self.padded_batch_size,
            "max_vector_abs_diff": self.max_vector_abs_diff,
            "score_abs_diff": self.score_abs_diff,
            "logit_abs_diff": self.logit_abs_diff,
            "tolerance": self.tolerance,
            "invariant": self.invariant,
            "notes": list(self.notes),
        }
