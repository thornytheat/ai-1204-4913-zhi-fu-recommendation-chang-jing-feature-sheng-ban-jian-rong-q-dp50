"""Batch-invariant checkout feature frame assembler and masked padding scorer."""

from __future__ import annotations

import math
from typing import Any

from pay_risk_features.tier_fallback_imputer.contracts import ImputedFeatureRecord

from .contracts import (
    TIER_CODE_MAP,
    BatchInvarianceCheck,
    ModelFeatureFrame,
    PaddedBatchTensor,
)


def _stable_sigmoid(logit: float) -> float:
    if logit >= 0.0:
        z = math.exp(-min(logit, 60.0))
        return 1.0 / (1.0 + z)
    z = math.exp(max(logit, -60.0))
    return z / (1.0 + z)


def _row_layer_norm(values: list[float], eps: float = 1e-8) -> list[float]:
    """Row-local RMS/LayerNorm strictly independent of other rows or padding slots."""
    dim = len(values)
    if dim == 0:
        return []
    mean = sum(values) / dim
    var = sum((x - mean) * (x - mean) for x in values) / dim
    denom = math.sqrt(var + eps)
    return [(x - mean) / denom for x in values]


class CheckoutFrameAssembler:
    """Assembles dense checkout feature frames with guaranteed batch=1 vs padded batch=K parity."""

    def __init__(
        self,
        policy: dict[str, Any],
        baseline_stats: dict[str, tuple[float, float]],
    ) -> None:
        self._feature_order = tuple(str(x) for x in policy.get("frame_feature_order", []))
        if not self._feature_order:
            raise ValueError("Policy must specify non-empty frame_feature_order")
        self._weights = tuple(
            float(policy.get("scoring_weights", {}).get(fname, 0.0))
            for fname in self._feature_order
        )
        self._bias = float(policy.get("scoring_bias", 0.0))
        self._baseline_stats = {
            fname: (float(mean), max(float(std), 1e-9))
            for fname, (mean, std) in baseline_stats.items()
        }

    @property
    def feature_order(self) -> tuple[str, ...]:
        return self._feature_order

    def _normalize_row(self, raw_values: list[float]) -> tuple[float, ...]:
        """Static baseline z-score + row-local LayerNorm: zero cross-row batch leakage."""
        scaled: list[float] = []
        for fname, val in zip(self._feature_order, raw_values):
            mean, std = self._baseline_stats.get(fname, (0.0, 1.0))
            z_val = (val - mean) / std
            # Bound extreme residuals deterministically before row normalization
            z_clamped = min(max(z_val, -8.0), 8.0)
            scaled.append(z_clamped)
        normed = _row_layer_norm(scaled)
        return tuple(normed)

    def _score_dense_row(
        self,
        dense_vector: tuple[float, ...],
        drift_degraded: bool,
        ood_rejected: bool,
    ) -> tuple[float, float]:
        """Compute deterministic propensity logit and probability strictly from a single row."""
        logit = self._bias
        for w, x in zip(self._weights, dense_vector):
            logit += w * x
        if ood_rejected:
            # Conservative downward dampener for OOD-rejected frames
            logit *= 0.35
        elif drift_degraded:
            logit *= 0.70
        score = _stable_sigmoid(logit)
        return logit, score

    def build_frame(
        self,
        record: ImputedFeatureRecord,
        contract_drift_degraded: bool = False,
    ) -> ModelFeatureFrame:
        raw_vals = [float(record.imputed_features.get(fname, 0.0)) for fname in self._feature_order]
        dense_vec = self._normalize_row(raw_vals)
        tier_codes = tuple(
            TIER_CODE_MAP.get(record.feature_tiers.get(fname, "GLOBAL"), 3)
            for fname in self._feature_order
        )
        effective_drift = contract_drift_degraded or record.drift_forced_fallback
        logit, score = self._score_dense_row(
            dense_vec,
            drift_degraded=effective_drift,
            ood_rejected=record.ood_rejected,
        )
        return ModelFeatureFrame(
            event_id=record.event_id,
            source_schema_version=record.source_schema_version,
            target_schema_version=record.target_schema_version,
            contract_digest=record.contract_digest,
            feature_names=self._feature_order,
            raw_values=tuple(raw_vals),
            dense_vector=dense_vec,
            tier_codes=tier_codes,
            feature_tiers=dict(record.feature_tiers),
            used_fallback=record.used_fallback,
            drift_forced_fallback=record.drift_forced_fallback,
            ood_rejected=record.ood_rejected,
            leak_quarantined=record.leak_quarantined,
            propensity_logit=logit,
            propensity_score=score,
        )

    def build_padded_batch(
        self,
        frames: list[ModelFeatureFrame],
        pad_to_batch_size: int | None = None,
        contract_drift_degraded: bool = False,
    ) -> PaddedBatchTensor:
        """dynamically pad mini-batch while masking padded rows out of all math."""
        valid_count = len(frames)
        target_size = max(valid_count, int(pad_to_batch_size or valid_count))
        dim = len(self._feature_order)

        event_ids: list[str] = []
        dense_matrix: list[tuple[float, ...]] = []
        attention_mask: list[int] = []
        row_logits: list[float] = []
        row_scores: list[float] = []

        for frame in frames:
            event_ids.append(frame.event_id)
            dense_matrix.append(frame.dense_vector)
            attention_mask.append(1)
            eff_drift = contract_drift_degraded or frame.drift_forced_fallback
            logit, score = self._score_dense_row(
                frame.dense_vector,
                drift_degraded=eff_drift,
                ood_rejected=frame.ood_rejected,
            )
            row_logits.append(logit)
            row_scores.append(score)

        pad_zero_row = tuple(0.0 for _ in range(dim))
        for pad_idx in range(target_size - valid_count):
            event_ids.append(f"__PAD_{pad_idx}__")
            dense_matrix.append(pad_zero_row)
            attention_mask.append(0)
            row_logits.append(0.0)
            row_scores.append(0.0)

        valid_score_sum = sum(
            score for score, mask in zip(row_scores, attention_mask) if mask == 1
        )
        masked_mean = (valid_score_sum / valid_count) if valid_count > 0 else 0.0

        return PaddedBatchTensor(
            batch_size=target_size,
            valid_count=valid_count,
            feature_dim=dim,
            event_ids=tuple(event_ids),
            dense_matrix=tuple(dense_matrix),
            attention_mask=tuple(attention_mask),
            row_logits=tuple(row_logits),
            row_scores=tuple(row_scores),
            masked_mean_score=masked_mean,
        )

    def verify_batch_invariance(
        self,
        anchor_record: ImputedFeatureRecord,
        peer_records: list[ImputedFeatureRecord],
        pad_to_batch_size: int = 6,
        contract_drift_degraded: bool = False,
        tolerance: float = 1e-12,
    ) -> BatchInvarianceCheck:
        """Prove batch=1 inference matches anchor inside padded batch=K within tolerance."""
        single_frame = self.build_frame(
            anchor_record,
            contract_drift_degraded=contract_drift_degraded,
        )
        single_tensor = self.build_padded_batch(
            [single_frame],
            pad_to_batch_size=1,
            contract_drift_degraded=contract_drift_degraded,
        )

        combined_records = [anchor_record] + list(peer_records)
        combined_frames = [
            self.build_frame(rec, contract_drift_degraded=contract_drift_degraded)
            for rec in combined_records
        ]
        padded_size = max(pad_to_batch_size, len(combined_frames) + 1)
        padded_tensor = self.build_padded_batch(
            combined_frames,
            pad_to_batch_size=padded_size,
            contract_drift_degraded=contract_drift_degraded,
        )

        vec_diffs = [
            abs(a - b)
            for a, b in zip(single_tensor.dense_matrix[0], padded_tensor.dense_matrix[0])
        ]
        max_vec_diff = max(vec_diffs) if vec_diffs else 0.0
        logit_diff = abs(single_tensor.row_logits[0] - padded_tensor.row_logits[0])
        score_diff = abs(single_tensor.row_scores[0] - padded_tensor.row_scores[0])
        invariant = (
            max_vec_diff <= tolerance
            and logit_diff <= tolerance
            and score_diff <= tolerance
        )
        notes = (
            f"single_batch=1 vs padded_batch={padded_size}",
            f"valid_peers={len(peer_records)}, padding_slots={padded_size - len(combined_frames)}",
        )
        return BatchInvarianceCheck(
            anchor_event_id=anchor_record.event_id,
            padded_batch_size=padded_size,
            max_vector_abs_diff=max_vec_diff,
            score_abs_diff=score_diff,
            logit_abs_diff=logit_diff,
            tolerance=tolerance,
            invariant=invariant,
            notes=notes,
        )
