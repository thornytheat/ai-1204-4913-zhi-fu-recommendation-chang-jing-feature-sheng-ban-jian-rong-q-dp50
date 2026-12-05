"""Service facade for online PSI drift monitoring and SQLite WAL flag persistence."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from pay_risk_features.core import SchemaWalDatabase, utc_now_iso
from pay_risk_features.sentinel_value_cleaner.contracts import CleanedFeatureRecord

from .contracts import (
    DriftStatusFlag,
    FeatureBaselineBucket,
    FeaturePsiMetric,
    FrameOodAssessment,
)
from .drift_monitor import PsiDriftMonitor


class PsiShiftDetectorService:
    """Evaluates online distribution shift and shares persisted drift flags downstream."""

    def __init__(
        self,
        db: SchemaWalDatabase,
        baseline_payload: dict[str, Any],
        policy: dict[str, Any],
    ) -> None:
        features_raw = baseline_payload.get("features", baseline_payload)
        baselines = {
            fname: FeatureBaselineBucket.from_dict(fname, spec)
            for fname, spec in features_raw.items()
        }
        self._monitor = PsiDriftMonitor(db=db, baselines=baselines, policy=policy)

    @classmethod
    def from_baseline_file(
        cls,
        db: SchemaWalDatabase,
        baseline_path: Path | str,
        policy: dict[str, Any],
    ) -> "PsiShiftDetectorService":
        with Path(baseline_path).open("r", encoding="utf-8") as handle:
            payload = json.load(handle)
        return cls(db=db, baseline_payload=payload, policy=policy)

    def evaluate_batch(
        self,
        cleaned_records: list[CleanedFeatureRecord],
        schema_version: str,
        contract_digest: str,
    ) -> tuple[DriftStatusFlag, dict[str, FeaturePsiMetric], dict[str, FrameOodAssessment]]:
        return self._monitor.evaluate_batch(
            records=cleaned_records,
            schema_version=schema_version,
            contract_digest=contract_digest,
        )

    def get_drift_flag(self, schema_version: str) -> DriftStatusFlag | None:
        return self._monitor.load_drift_flag(schema_version)

    def is_drift_degraded(self, schema_version: str) -> bool:
        flag = self._monitor.load_drift_flag(schema_version)
        return bool(flag.drift_degraded) if flag is not None else False

    def set_manual_drift_flag(
        self,
        schema_version: str,
        contract_digest: str,
        drift_degraded: bool,
        reason_features: tuple[str, ...] = (),
    ) -> DriftStatusFlag:
        flag = DriftStatusFlag(
            schema_version=schema_version,
            contract_digest=contract_digest,
            max_psi=0.35 if drift_degraded else 0.02,
            mean_psi=0.20 if drift_degraded else 0.01,
            drift_level="SEVERE" if drift_degraded else "STABLE",
            drift_degraded=drift_degraded,
            ood_rate=0.5 if drift_degraded else 0.0,
            triggered_features=reason_features,
            evaluated_at=utc_now_iso(),
        )
        return self._monitor.persist_drift_flag(flag)
