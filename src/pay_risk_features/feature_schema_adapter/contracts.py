"""Data contracts for cross-version feature schema mapping and cache digests."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class RawCheckoutEvent:
    """Raw checkout coupon recommendation request event prior to schema adaptation."""

    event_id: str
    request_ts: str
    feature_as_of_ts: str
    schema_version: str
    merchant_id: str
    category_id: str
    payload: dict[str, Any]
    bill_settle_ts: str | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "RawCheckoutEvent":
        payload = raw.get("payload")
        if not isinstance(payload, dict):
            raise ValueError(f"Event {raw.get('event_id')} payload must be a JSON object")
        return cls(
            event_id=str(raw["event_id"]).strip(),
            request_ts=str(raw["request_ts"]).strip(),
            feature_as_of_ts=str(raw.get("feature_as_of_ts") or raw["request_ts"]).strip(),
            bill_settle_ts=str(raw["bill_settle_ts"]).strip() if raw.get("bill_settle_ts") else None,
            schema_version=str(raw["schema_version"]).strip(),
            merchant_id=str(raw.get("merchant_id", "UNKNOWN_MCH")).strip(),
            category_id=str(raw.get("category_id", "UNKNOWN_CAT")).strip(),
            payload=dict(payload),
        )


@dataclass(frozen=True)
class CompiledMappingPlan:
    """Compiled cross-version mapping operator plan bound to a config fingerprint."""

    source_version: str
    target_version: str
    contract_revision: int
    cache_fingerprint: str
    operators: tuple[dict[str, Any], ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class AdaptedFeatureRecord:
    """Checkout feature payload adapted to target canonical feature names and units."""

    event_id: str
    request_ts: str
    feature_as_of_ts: str
    bill_settle_ts: str | None
    source_schema_version: str
    target_schema_version: str
    contract_digest: str
    cache_fingerprint: str
    merchant_id: str
    category_id: str
    mapped_features: dict[str, Any]
    applied_operators: tuple[str, ...] = field(default_factory=tuple)
    unmapped_fields: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "request_ts": self.request_ts,
            "feature_as_of_ts": self.feature_as_of_ts,
            "bill_settle_ts": self.bill_settle_ts,
            "source_schema_version": self.source_schema_version,
            "target_schema_version": self.target_schema_version,
            "contract_digest": self.contract_digest,
            "cache_fingerprint": self.cache_fingerprint,
            "merchant_id": self.merchant_id,
            "category_id": self.category_id,
            "mapped_features": dict(self.mapped_features),
            "applied_operators": list(self.applied_operators),
            "unmapped_fields": list(self.unmapped_fields),
        }


@dataclass(frozen=True)
class AdapterCacheStats:
    """Observability counters for digest-keyed operator plan caching."""

    hits: int
    misses: int
    invalidations: int
    active_entries: int

    def to_dict(self) -> dict[str, int]:
        return {
            "hits": self.hits,
            "misses": self.misses,
            "invalidations": self.invalidations,
            "active_entries": self.active_entries,
        }
