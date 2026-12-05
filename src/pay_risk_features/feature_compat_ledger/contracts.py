"""Data contracts for cross-module feature upgrade and fallback reconciliation ledger."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class ReconciliationIntegrityError(ValueError):
    """Raised when ledger event counts fail conservation invariants."""


@dataclass(frozen=True)
class BatchReconciliationRecord:
    """Persisted reconciliation summary for one processed checkout feature batch."""

    batch_id: str
    active_schema_version: str
    contract_digest: str
    total_events: int
    clean_events: int
    imputed_events: int
    ood_rejected_events: int
    leak_quarantined_events: int
    drift_degraded: bool
    fallback_rate: float
    tier_counts: dict[str, int] = field(default_factory=dict)
    lineage: dict[str, Any] = field(default_factory=dict)
    recorded_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "active_schema_version": self.active_schema_version,
            "contract_digest": self.contract_digest,
            "total_events": self.total_events,
            "clean_events": self.clean_events,
            "imputed_events": self.imputed_events,
            "ood_rejected_events": self.ood_rejected_events,
            "leak_quarantined_events": self.leak_quarantined_events,
            "drift_degraded": self.drift_degraded,
            "fallback_rate": round(self.fallback_rate, 6),
            "tier_counts": dict(self.tier_counts),
            "lineage": dict(self.lineage),
            "recorded_at": self.recorded_at,
        }


@dataclass(frozen=True)
class LedgerExportReport:
    """Metadata returned after atomic JSON export of the reconciliation ledger."""

    export_path: str
    batch_count: int
    total_events_across_batches: int
    overall_fallback_rate: float
    export_digest: str
    exported_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "export_path": self.export_path,
            "batch_count": self.batch_count,
            "total_events_across_batches": self.total_events_across_batches,
            "overall_fallback_rate": round(self.overall_fallback_rate, 6),
            "export_digest": self.export_digest,
            "exported_at": self.exported_at,
        }
