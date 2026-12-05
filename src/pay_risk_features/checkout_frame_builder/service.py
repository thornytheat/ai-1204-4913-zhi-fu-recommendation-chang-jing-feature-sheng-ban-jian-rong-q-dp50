"""Service facade assembling checkout feature frames and validating Batch Invariance."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from pay_risk_features.psi_shift_detector.service import PsiShiftDetectorService
from pay_risk_features.tier_fallback_imputer.contracts import ImputedFeatureRecord

from .contracts import (
    BatchInvarianceCheck,
    ModelFeatureFrame,
    PaddedBatchTensor,
)
from .frame_assembler import CheckoutFrameAssembler


class CheckoutFrameBuilderService:
    """Public service assembling model input frames under active drift state."""

    def __init__(
        self,
        policy: dict[str, Any],
        baseline_payload: dict[str, Any],
        drift_service: PsiShiftDetectorService | None = None,
    ) -> None:
        features_raw = baseline_payload.get("features", baseline_payload)
        baseline_stats = {
            fname: (float(spec["mean"]), float(spec["std"]))
            for fname, spec in features_raw.items()
        }
        self._drift_service = drift_service
        self._assembler = CheckoutFrameAssembler(policy=policy, baseline_stats=baseline_stats)

    @classmethod
    def from_baseline_file(
        cls,
        policy: dict[str, Any],
        baseline_path: Path | str,
        drift_service: PsiShiftDetectorService | None = None,
    ) -> "CheckoutFrameBuilderService":
        with Path(baseline_path).open("r", encoding="utf-8") as handle:
            payload = json.load(handle)
        return cls(policy=policy, baseline_payload=payload, drift_service=drift_service)

    def _resolve_drift_state(
        self,
        schema_version: str | None,
        explicit_drift: bool | None,
    ) -> bool:
        if explicit_drift is not None:
            return bool(explicit_drift)
        if self._drift_service is not None and schema_version:
            return self._drift_service.is_drift_degraded(schema_version)
        return False

    def assemble_frames(
        self,
        imputed_records: list[ImputedFeatureRecord],
        schema_version: str | None = None,
        drift_degraded: bool | None = None,
    ) -> list[ModelFeatureFrame]:
        active_drift = self._resolve_drift_state(schema_version, drift_degraded)
        return [
            self._assembler.build_frame(record, contract_drift_degraded=active_drift)
            for record in imputed_records
        ]

    def build_padded_batch(
        self,
        frames: list[ModelFeatureFrame],
        pad_to_batch_size: int | None = None,
        schema_version: str | None = None,
        drift_degraded: bool | None = None,
    ) -> PaddedBatchTensor:
        active_drift = self._resolve_drift_state(schema_version, drift_degraded)
        return self._assembler.build_padded_batch(
            frames=frames,
            pad_to_batch_size=pad_to_batch_size,
            contract_drift_degraded=active_drift,
        )

    def verify_batch_invariance(
        self,
        anchor_record: ImputedFeatureRecord,
        peer_records: list[ImputedFeatureRecord],
        pad_to_batch_size: int = 6,
        schema_version: str | None = None,
        drift_degraded: bool | None = None,
        tolerance: float = 1e-12,
    ) -> BatchInvarianceCheck:
        active_drift = self._resolve_drift_state(schema_version, drift_degraded)
        return self._assembler.verify_batch_invariance(
            anchor_record=anchor_record,
            peer_records=peer_records,
            pad_to_batch_size=pad_to_batch_size,
            contract_drift_degraded=active_drift,
            tolerance=tolerance,
        )
