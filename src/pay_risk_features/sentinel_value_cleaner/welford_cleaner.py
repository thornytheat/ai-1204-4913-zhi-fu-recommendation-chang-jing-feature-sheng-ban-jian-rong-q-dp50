"""Sentinel recognizer, future-bill leakage guard, and Welford scaler."""

from __future__ import annotations

import math
from typing import Any

from pay_risk_features.core import parse_iso_timestamp
from pay_risk_features.feature_schema_adapter.contracts import AdaptedFeatureRecord

from .contracts import (
    CleanedFeatureRecord,
    CleaningPolicy,
    TemporalLeakViolation,
    WelfordRunningStats,
)


class ShiftInvariantWelfordAccumulator:
    """shift-invariant single-pass Welford variance protecting 1e5+eps & zero-var."""

    def __init__(self, feature_name: str, variance_eps: float = 1e-9) -> None:
        self.feature_name = feature_name
        self._variance_eps = max(float(variance_eps), 1e-18)
        self._count = 0
        self._anchor = 0.0
        self._shifted_mean = 0.0
        self._m2 = 0.0

    def update(self, value: float) -> None:
        if not math.isfinite(value):
            raise ValueError(f"Welford update requires finite float for {self.feature_name}")
        if self._count == 0:
            self._anchor = value
            self._count = 1
            self._shifted_mean = 0.0
            self._m2 = 0.0
            return
        shifted = value - self._anchor
        self._count += 1
        delta = shifted - self._shifted_mean
        self._shifted_mean += delta / self._count
        delta2 = shifted - self._shifted_mean
        self._m2 += delta * delta2

    def update_many(self, values: list[float]) -> WelfordRunningStats:
        for val in values:
            self.update(val)
        return self.snapshot()

    def snapshot(self) -> WelfordRunningStats:
        if self._count == 0:
            return WelfordRunningStats(
                feature_name=self.feature_name,
                count=0,
                anchor=0.0,
                mean=0.0,
                variance=0.0,
                std=0.0,
                zero_variance_guarded=True,
            )
        mean_val = self._anchor + self._shifted_mean
        variance = max(0.0, self._m2 / self._count) if self._count > 1 else 0.0
        std_val = math.sqrt(variance)
        guarded = std_val < math.sqrt(self._variance_eps)
        return WelfordRunningStats(
            feature_name=self.feature_name,
            count=self._count,
            anchor=self._anchor,
            mean=mean_val,
            variance=variance,
            std=0.0 if guarded else std_val,
            zero_variance_guarded=guarded,
        )

    def standardize(self, value: float) -> float:
        """Compute finite z-score without catastrophic cancellation or division by zero."""
        snap = self.snapshot()
        if snap.count < 2 or snap.zero_variance_guarded or snap.std <= 0.0:
            return 0.0
        shifted_delta = (value - self._anchor) - self._shifted_mean
        z_val = shifted_delta / snap.std
        return z_val if math.isfinite(z_val) else 0.0


class WelfordFeatureCleaner:
    """Scrubs sentinel tokens, enforces point-in-time ordering, and standardizes features."""

    def __init__(self, policy: CleaningPolicy) -> None:
        self._policy = policy
        self._sentinel_nums = frozenset(policy.sentinel_numeric_values)
        self._sentinel_strs = frozenset(policy.sentinel_string_tokens)
        self._non_negative = frozenset(policy.non_negative_features)
        self._accumulators: dict[str, ShiftInvariantWelfordAccumulator] = {}

    def _get_accumulator(self, feature_name: str) -> ShiftInvariantWelfordAccumulator:
        acc = self._accumulators.get(feature_name)
        if acc is None:
            acc = ShiftInvariantWelfordAccumulator(
                feature_name=feature_name,
                variance_eps=self._policy.welford_variance_eps,
            )
            self._accumulators[feature_name] = acc
        return acc

    def detect_temporal_leaks(
        self,
        request_ts: str,
        feature_as_of_ts: str,
        bill_settle_ts: str | None,
    ) -> tuple[TemporalLeakViolation, ...]:
        """reject future feature snapshots or future bill settlement timestamps."""
        req_dt = parse_iso_timestamp(request_ts)
        max_skew = float(self._policy.max_clock_skew_seconds)
        violations: list[TemporalLeakViolation] = []

        as_of_dt = parse_iso_timestamp(feature_as_of_ts)
        as_of_skew = (as_of_dt - req_dt).total_seconds()
        if as_of_skew > max_skew:
            violations.append(
                TemporalLeakViolation(
                    field_name="feature_as_of_ts",
                    observed_ts=feature_as_of_ts,
                    request_ts=request_ts,
                    skew_seconds=as_of_skew,
                )
            )

        if bill_settle_ts:
            settle_dt = parse_iso_timestamp(bill_settle_ts)
            settle_skew = (settle_dt - req_dt).total_seconds()
            if settle_skew > max_skew:
                violations.append(
                    TemporalLeakViolation(
                        field_name="bill_settle_ts",
                        observed_ts=bill_settle_ts,
                        request_ts=request_ts,
                        skew_seconds=settle_skew,
                    )
                )

        return tuple(violations)

    def inspect_value(self, feature_name: str, raw_value: Any) -> tuple[float | None, str | None]:
        if raw_value is None:
            return None, "missing_null"
        if isinstance(raw_value, bool):
            return None, "invalid_bool_type"
        if isinstance(raw_value, str):
            stripped = raw_value.strip()
            if stripped in self._sentinel_strs:
                return None, f"sentinel_token:{stripped or 'EMPTY'}"
            try:
                numeric = float(stripped)
            except ValueError:
                return None, "unparseable_string"
        elif isinstance(raw_value, (int, float)):
            numeric = float(raw_value)
        else:
            return None, "unsupported_type"

        if not math.isfinite(numeric):
            return None, "non_finite_value"
        if numeric in self._sentinel_nums:
            return None, f"sentinel_numeric:{numeric}"
        if feature_name in self._non_negative and numeric < 0.0:
            return None, "negative_domain_violation"
        return numeric, None

    def clean_batch(
        self,
        records: list[AdaptedFeatureRecord],
        feature_order: tuple[str, ...],
        fit_stats: bool = True,
    ) -> tuple[list[CleanedFeatureRecord], dict[str, WelfordRunningStats]]:
        """Clean sentinel values, quarantine future-leak fields, and Welford-standardize."""
        preliminary: list[
            tuple[
                AdaptedFeatureRecord,
                dict[str, float | None],
                dict[str, str],
                tuple[TemporalLeakViolation, ...],
            ]
        ] = []

        for record in records:
            leaks = self.detect_temporal_leaks(
                request_ts=record.request_ts,
                feature_as_of_ts=record.feature_as_of_ts,
                bill_settle_ts=record.bill_settle_ts,
            )
            cleaned: dict[str, float | None] = {}
            reasons: dict[str, str] = {}

            for fname in feature_order:
                if leaks and fname in self._policy.leak_sensitive_features:
                    cleaned[fname] = None
                    reasons[fname] = "future_timestamp_quarantined"
                    continue
                val, reason = self.inspect_value(fname, record.mapped_features.get(fname))
                cleaned[fname] = val
                if reason is not None:
                    reasons[fname] = reason
                elif fit_stats and val is not None:
                    self._get_accumulator(fname).update(val)

            preliminary.append((record, cleaned, reasons, leaks))

        results: list[CleanedFeatureRecord] = []
        for record, cleaned, reasons, leaks in preliminary:
            standardized: dict[str, float | None] = {}
            for fname in feature_order:
                val = cleaned[fname]
                if val is None:
                    standardized[fname] = None
                else:
                    standardized[fname] = round(self._get_accumulator(fname).standardize(val), 10)
            results.append(
                CleanedFeatureRecord(
                    event_id=record.event_id,
                    request_ts=record.request_ts,
                    source_schema_version=record.source_schema_version,
                    target_schema_version=record.target_schema_version,
                    contract_digest=record.contract_digest,
                    merchant_id=record.merchant_id,
                    category_id=record.category_id,
                    cleaned_features=cleaned,
                    standardized_features=standardized,
                    missing_reasons=reasons,
                    leak_quarantined=bool(leaks),
                    leak_violations=leaks,
                )
            )

        stats = {fname: self._get_accumulator(fname).snapshot() for fname in feature_order}
        return results, stats

    def standardize_series(self, feature_name: str, values: list[float]) -> tuple[list[float], WelfordRunningStats]:
        """Dedicated single-pass Welford series standardization for numerical stability checks."""
        acc = ShiftInvariantWelfordAccumulator(
            feature_name=feature_name,
            variance_eps=self._policy.welford_variance_eps,
        )
        snap = acc.update_many(values)
        z_scores = [round(acc.standardize(v), 10) for v in values]
        return z_scores, snap

    def current_stats(self) -> dict[str, WelfordRunningStats]:
        return {name: acc.snapshot() for name, acc in self._accumulators.items()}
