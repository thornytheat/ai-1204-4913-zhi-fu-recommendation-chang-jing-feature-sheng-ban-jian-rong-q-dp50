"""Cross-version feature operator mapping with digest-based cache invalidation."""

from __future__ import annotations

import math
from typing import Any

from pay_risk_features.contract_version_store.contracts import ContractRecord
from pay_risk_features.core import canonical_digest

from .contracts import (
    AdaptedFeatureRecord,
    AdapterCacheStats,
    CompiledMappingPlan,
    RawCheckoutEvent,
)

SUPPORTED_OPS: frozenset[str] = frozenset(
    {"identity", "rename_scale", "derive_ratio", "derive_log1p", "clip"}
)


def _try_parse_numeric(
    raw_value: Any,
    sentinel_numbers: frozenset[float],
    sentinel_tokens: frozenset[str],
) -> tuple[float | None, bool]:
    """Parse raw value into float unless it matches a known sentinel or missing token."""
    if raw_value is None or isinstance(raw_value, bool):
        return None, True
    if isinstance(raw_value, str):
        stripped = raw_value.strip()
        if stripped in sentinel_tokens:
            return None, True
        try:
            numeric = float(stripped)
        except ValueError:
            return None, True
    elif isinstance(raw_value, (int, float)):
        numeric = float(raw_value)
    else:
        return None, True
    if not math.isfinite(numeric):
        return None, True
    if numeric in sentinel_numbers:
        return None, True
    return numeric, False


def _validate_operator_rule(rule: dict[str, Any]) -> dict[str, Any]:
    op = str(rule.get("op", "")).strip()
    if op not in SUPPORTED_OPS:
        raise ValueError(f"Unsupported feature mapping operator: {op}")
    target = str(rule.get("target", "")).strip()
    if not target:
        raise ValueError(f"Mapping operator {op} requires a non-empty target field")
    return dict(rule)


class FeatureOperatorMapper:
    """Compiles and executes cross-version feature mapping plans with  cache hygiene."""

    def __init__(self, policy: dict[str, Any]) -> None:
        self._policy = dict(policy)
        self._sentinel_numbers = frozenset(
            float(v) for v in self._policy.get("sentinel_numeric_values", [-999.0, -9999.0, -1.0])
        )
        self._sentinel_tokens = frozenset(
            str(v) for v in self._policy.get("sentinel_string_tokens", ["", "NULL", "null", "NaN", "N/A"])
        )
        self._plans_by_version: dict[str, CompiledMappingPlan] = {}
        self._hits = 0
        self._misses = 0
        self._invalidations = 0

    def update_policy(self, new_policy: dict[str, Any]) -> None:
        """Update runtime policy so subsequent fingerprint checks invalidate stale plans."""
        self._policy = dict(new_policy)
        self._sentinel_numbers = frozenset(
            float(v) for v in self._policy.get("sentinel_numeric_values", [-999.0, -9999.0, -1.0])
        )
        self._sentinel_tokens = frozenset(
            str(v) for v in self._policy.get("sentinel_string_tokens", ["", "NULL", "null", "NaN", "N/A"])
        )

    def build_cache_fingerprint(
        self,
        source_contract: ContractRecord,
        target_version: str,
    ) -> str:
        """derive cache key from schema digest, revision, rules, and policy parameters."""
        return canonical_digest(
            {
                "source_version": source_contract.schema_version,
                "source_revision": source_contract.revision,
                "source_digest": source_contract.schema_digest,
                "target_version": target_version,
                "policy_version": self._policy.get("policy_version", ""),
                "sentinel_numeric_values": sorted(self._sentinel_numbers),
                "sentinel_string_tokens": sorted(self._sentinel_tokens),
                "frame_feature_order": self._policy.get("frame_feature_order", []),
            }
        )

    def get_or_compile_plan(
        self,
        source_contract: ContractRecord,
        target_version: str,
    ) -> CompiledMappingPlan:
        """Return cached compiled plan only when fingerprint matches; invalidate on drift."""
        fingerprint = self.build_cache_fingerprint(source_contract, target_version)
        cached = self._plans_by_version.get(source_contract.schema_version)
        if cached is not None:
            if cached.cache_fingerprint == fingerprint:
                self._hits += 1
                return cached
            self._invalidations += 1
            self._plans_by_version.pop(source_contract.schema_version, None)

        self._misses += 1
        validated_ops = tuple(_validate_operator_rule(rule) for rule in source_contract.mapping_rules)
        plan = CompiledMappingPlan(
            source_version=source_contract.schema_version,
            target_version=target_version,
            contract_revision=source_contract.revision,
            cache_fingerprint=fingerprint,
            operators=validated_ops,
        )
        self._plans_by_version[source_contract.schema_version] = plan
        return plan

    def cache_stats(self) -> AdapterCacheStats:
        return AdapterCacheStats(
            hits=self._hits,
            misses=self._misses,
            invalidations=self._invalidations,
            active_entries=len(self._plans_by_version),
        )

    def apply_plan(
        self,
        event: RawCheckoutEvent,
        source_contract: ContractRecord,
        plan: CompiledMappingPlan,
    ) -> AdaptedFeatureRecord:
        mapped: dict[str, Any] = {}
        applied_ops: list[str] = []
        consumed_sources: set[str] = set()

        for rule in plan.operators:
            op = str(rule["op"])
            target = str(rule["target"])

            if op == "identity":
                src = str(rule["source"])
                consumed_sources.add(src)
                mapped[target] = event.payload.get(src)
                applied_ops.append(f"identity:{src}->{target}")

            elif op == "rename_scale":
                src = str(rule["source"])
                consumed_sources.add(src)
                raw_val = event.payload.get(src)
                parsed, is_sentinel = _try_parse_numeric(
                    raw_val, self._sentinel_numbers, self._sentinel_tokens
                )
                if is_sentinel or parsed is None:
                    mapped[target] = raw_val
                else:
                    scale = float(rule.get("scale", 1.0))
                    offset = float(rule.get("offset", 0.0))
                    mapped[target] = round(parsed * scale + offset, 10)
                applied_ops.append(f"rename_scale:{src}->{target}")

            elif op == "derive_ratio":
                num_key = str(rule["numerator"])
                den_key = str(rule["denominator"])
                num_val, num_bad = _try_parse_numeric(
                    mapped.get(num_key, event.payload.get(num_key)),
                    self._sentinel_numbers,
                    self._sentinel_tokens,
                )
                den_val, den_bad = _try_parse_numeric(
                    mapped.get(den_key, event.payload.get(den_key)),
                    self._sentinel_numbers,
                    self._sentinel_tokens,
                )
                if num_bad or den_bad or num_val is None or den_val is None or den_val <= 0.0:
                    mapped[target] = None
                else:
                    ratio = num_val / den_val
                    clip_min = float(rule.get("clip_min", 0.0))
                    clip_max = float(rule.get("clip_max", 1.0))
                    mapped[target] = round(min(max(ratio, clip_min), clip_max), 10)
                applied_ops.append(f"derive_ratio:{num_key}/{den_key}->{target}")

            elif op == "derive_log1p":
                src = str(rule["source"])
                val, bad = _try_parse_numeric(
                    mapped.get(src, event.payload.get(src)),
                    self._sentinel_numbers,
                    self._sentinel_tokens,
                )
                if bad or val is None or val < 0.0:
                    mapped[target] = None
                else:
                    mapped[target] = round(math.log1p(val), 10)
                applied_ops.append(f"derive_log1p:{src}->{target}")

            elif op == "clip":
                src = str(rule["source"])
                val, bad = _try_parse_numeric(
                    mapped.get(src, event.payload.get(src)),
                    self._sentinel_numbers,
                    self._sentinel_tokens,
                )
                if bad or val is None:
                    mapped[target] = None
                else:
                    lo = float(rule.get("clip_min", -1e9))
                    hi = float(rule.get("clip_max", 1e9))
                    mapped[target] = round(min(max(val, lo), hi), 10)
                applied_ops.append(f"clip:{src}->{target}")

        unmapped = tuple(sorted(k for k in event.payload.keys() if k not in consumed_sources))
        return AdaptedFeatureRecord(
            event_id=event.event_id,
            request_ts=event.request_ts,
            feature_as_of_ts=event.feature_as_of_ts,
            bill_settle_ts=event.bill_settle_ts,
            source_schema_version=source_contract.schema_version,
            target_schema_version=plan.target_version,
            contract_digest=source_contract.schema_digest,
            cache_fingerprint=plan.cache_fingerprint,
            merchant_id=event.merchant_id,
            category_id=event.category_id,
            mapped_features=mapped,
            applied_operators=tuple(applied_ops),
            unmapped_fields=unmapped,
        )
