"""Online PSI drift computation, temperature calibration, and  OOD rejection."""

from __future__ import annotations

import json
import math
from typing import Any

from pay_risk_features.core import SchemaWalDatabase, utc_now_iso
from pay_risk_features.sentinel_value_cleaner.contracts import CleanedFeatureRecord

from .contracts import (
    DriftStatusFlag,
    FeatureBaselineBucket,
    FeaturePsiMetric,
    FrameOodAssessment,
)


def _sigmoid(x: float) -> float:
    if x >= 0.0:
        z = math.exp(-min(x, 60.0))
        return 1.0 / (1.0 + z)
    z = math.exp(max(x, -60.0))
    return z / (1.0 + z)


def _bucket_index(value: float, edges: tuple[float, ...]) -> int:
    num_bins = len(edges) - 1
    if value <= edges[0]:
        return 0
    for idx in range(num_bins):
        if edges[idx] <= value < edges[idx + 1]:
            return idx
    return num_bins - 1


class PsiDriftMonitor:
    """Computes online feature PSI, temperature-calibrated OOD confidence, and WAL flags."""

    def __init__(
        self,
        db: SchemaWalDatabase,
        baselines: dict[str, FeatureBaselineBucket],
        policy: dict[str, Any],
    ) -> None:
        self._db = db
        self._baselines = dict(baselines)
        self._psi_warn = float(policy.get("psi_warn_threshold", 0.15))
        self._psi_severe = float(policy.get("psi_severe_threshold", 0.25))
        self._laplace_eps = max(float(policy.get("psi_laplace_eps", 1e-4)), 1e-9)
        self._temperature = max(float(policy.get("calibration_temperature", 1.35)), 1e-3)
        self._ood_gate = float(policy.get("ood_confidence_gate", 0.58))
        self._ood_z_cap = float(policy.get("ood_zscore_cap", 6.0))

    def compute_feature_psi(
        self,
        feature_name: str,
        values: list[float],
    ) -> FeaturePsiMetric:
        baseline = self._baselines.get(feature_name)
        if baseline is None:
            raise KeyError(f"Missing PSI baseline bucket definition for {feature_name}")
        num_bins = len(baseline.expected_ratios)
        if not values:
            return FeaturePsiMetric(
                feature_name=feature_name,
                sample_count=0,
                psi=0.0,
                severity="STABLE",
                actual_ratios=baseline.expected_ratios,
                expected_ratios=baseline.expected_ratios,
            )

        counts = [0] * num_bins
        for val in values:
            counts[_bucket_index(val, baseline.edges)] += 1

        total = float(len(values))
        actual_raw = [c / total for c in counts]
        eps = self._laplace_eps
        # Dirichlet shrinkage stabilizes small online mini-batches (effective N >= 20)
        prior_strength = max(0.0, 20.0 - total) if total < 20.0 else 0.0

        smoothed_actual = [
            ((c + prior_strength * exp) / (total + prior_strength)) + eps
            for c, exp in zip(counts, baseline.expected_ratios)
        ]
        sa_sum = sum(smoothed_actual)
        norm_actual = [a / sa_sum for a in smoothed_actual]

        smoothed_expected = [(e + eps) for e in baseline.expected_ratios]
        se_sum = sum(smoothed_expected)
        norm_expected = [e / se_sum for e in smoothed_expected]

        psi_val = 0.0
        for act, exp in zip(norm_actual, norm_expected):
            psi_val += (act - exp) * math.log(act / exp)
        psi_val = max(0.0, psi_val)

        if psi_val >= self._psi_severe:
            severity = "SEVERE"
        elif psi_val >= self._psi_warn:
            severity = "WARN"
        else:
            severity = "STABLE"

        return FeaturePsiMetric(
            feature_name=feature_name,
            sample_count=len(values),
            psi=psi_val,
            severity=severity,
            actual_ratios=tuple(actual_raw),
            expected_ratios=baseline.expected_ratios,
        )

    def assess_frame_ood(
        self,
        record: CleanedFeatureRecord,
        batch_max_psi: float,
    ) -> FrameOodAssessment:
        """temperature-calibrated confidence gate rejecting severe OOD frames."""
        z_scores: list[float] = []
        triggered: list[str] = []

        for fname, baseline in self._baselines.items():
            val = record.cleaned_features.get(fname)
            if val is None:
                continue
            z_abs = abs(val - baseline.mean) / baseline.std
            z_scores.append(z_abs)
            if z_abs > self._ood_z_cap:
                triggered.append(fname)

        if not z_scores:
            raw_margin = -1.5
            max_z = 0.0
        else:
            rms_z = math.sqrt(sum(z * z for z in z_scores) / len(z_scores))
            max_z = max(z_scores)
            # Positive margin means in-distribution; high RMS distance or severe PSI pulls negative.
            psi_excess = max(0.0, batch_max_psi - self._psi_severe)
            psi_penalty = min(1.5, psi_excess * 1.5) * min(1.0, rms_z / 2.0)
            raw_margin = 2.6 - 0.65 * rms_z - 0.18 * max(0.0, max_z - 2.5) - psi_penalty

        calibrated_conf = _sigmoid(raw_margin / self._temperature)
        reasons: list[str] = []
        if max_z > self._ood_z_cap:
            reasons.append(f"zscore_exceeds_{self._ood_z_cap:.1f}")
        if calibrated_conf < self._ood_gate:
            reasons.append(f"calibrated_conf_below_{self._ood_gate:.2f}")
        if batch_max_psi >= self._psi_severe and max_z > 3.5:
            reasons.append("severe_batch_psi_shift")

        ood_rejected = bool(reasons)
        return FrameOodAssessment(
            event_id=record.event_id,
            raw_margin=raw_margin,
            calibrated_confidence=calibrated_conf,
            max_abs_zscore=max_z,
            ood_rejected=ood_rejected,
            triggered_features=tuple(sorted(set(triggered))),
            rejection_reason=";".join(reasons),
        )

    def persist_drift_flag(self, flag: DriftStatusFlag) -> DriftStatusFlag:
        with self._db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO psi_drift_flags (
                    schema_version, contract_digest, max_psi, mean_psi,
                    drift_level, drift_degraded, ood_rate,
                    triggered_features_json, evaluated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(schema_version) DO UPDATE SET
                    contract_digest = excluded.contract_digest,
                    max_psi = excluded.max_psi,
                    mean_psi = excluded.mean_psi,
                    drift_level = excluded.drift_level,
                    drift_degraded = excluded.drift_degraded,
                    ood_rate = excluded.ood_rate,
                    triggered_features_json = excluded.triggered_features_json,
                    evaluated_at = excluded.evaluated_at
                """,
                (
                    flag.schema_version,
                    flag.contract_digest,
                    float(flag.max_psi),
                    float(flag.mean_psi),
                    flag.drift_level,
                    1 if flag.drift_degraded else 0,
                    float(flag.ood_rate),
                    json.dumps(list(flag.triggered_features), ensure_ascii=False),
                    flag.evaluated_at or utc_now_iso(),
                ),
            )
        return flag

    def load_drift_flag(self, schema_version: str) -> DriftStatusFlag | None:
        with self._db.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM psi_drift_flags WHERE schema_version = ?",
                (schema_version,),
            ).fetchone()
        if row is None:
            return None
        return DriftStatusFlag(
            schema_version=str(row["schema_version"]),
            contract_digest=str(row["contract_digest"]),
            max_psi=float(row["max_psi"]),
            mean_psi=float(row["mean_psi"]),
            drift_level=str(row["drift_level"]),
            drift_degraded=bool(int(row["drift_degraded"])),
            ood_rate=float(row["ood_rate"]),
            triggered_features=tuple(json.loads(row["triggered_features_json"])),
            evaluated_at=str(row["evaluated_at"]),
        )

    def evaluate_batch(
        self,
        records: list[CleanedFeatureRecord],
        schema_version: str,
        contract_digest: str,
    ) -> tuple[DriftStatusFlag, dict[str, FeaturePsiMetric], dict[str, FrameOodAssessment]]:
        psi_by_feature: dict[str, FeaturePsiMetric] = {}
        triggered_psi_features: list[str] = []

        for fname in sorted(self._baselines.keys()):
            observed = [
                float(rec.cleaned_features[fname])
                for rec in records
                if rec.cleaned_features.get(fname) is not None
            ]
            metric = self.compute_feature_psi(fname, observed)
            psi_by_feature[fname] = metric
            if metric.severity in {"WARN", "SEVERE"}:
                triggered_psi_features.append(fname)

        psi_values = [m.psi for m in psi_by_feature.values()]
        max_psi = max(psi_values) if psi_values else 0.0
        mean_psi = (sum(psi_values) / len(psi_values)) if psi_values else 0.0

        ood_by_event: dict[str, FrameOodAssessment] = {}
        ood_count = 0
        for rec in records:
            assessment = self.assess_frame_ood(rec, batch_max_psi=max_psi)
            ood_by_event[rec.event_id] = assessment
            if assessment.ood_rejected:
                ood_count += 1

        ood_rate = (ood_count / len(records)) if records else 0.0
        if max_psi >= self._psi_severe or ood_rate >= 0.30:
            drift_level = "SEVERE"
            drift_degraded = True
        elif max_psi >= self._psi_warn or ood_rate > 0.0:
            drift_level = "WARN"
            drift_degraded = False
        else:
            drift_level = "STABLE"
            drift_degraded = False

        flag = DriftStatusFlag(
            schema_version=schema_version,
            contract_digest=contract_digest,
            max_psi=max_psi,
            mean_psi=mean_psi,
            drift_level=drift_level,
            drift_degraded=drift_degraded,
            ood_rate=ood_rate,
            triggered_features=tuple(sorted(set(triggered_psi_features))),
            evaluated_at=utc_now_iso(),
        )
        self.persist_drift_flag(flag)
        return flag, psi_by_feature, ood_by_event
