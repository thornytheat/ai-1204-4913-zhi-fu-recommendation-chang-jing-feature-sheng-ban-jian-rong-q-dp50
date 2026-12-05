"""Service facade for feature compatibility reconciliation and atomic JSON export."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from pay_risk_features.checkout_frame_builder.contracts import ModelFeatureFrame
from pay_risk_features.core import SchemaWalDatabase
from pay_risk_features.psi_shift_detector.contracts import DriftStatusFlag

from .contracts import BatchReconciliationRecord, LedgerExportReport
from .reconciliation_ledger import FeatureCompatLedgerStore, summarize_frames


class FeatureCompatLedgerService:
    """Persists cross-module feature upgrade reconciliation metrics and exports JSON."""

    def __init__(self, db: SchemaWalDatabase) -> None:
        self._store = FeatureCompatLedgerStore(db)

    def record_batch(
        self,
        batch_id: str,
        frames: list[ModelFeatureFrame],
        active_schema_version: str,
        contract_digest: str,
        drift_flag: DriftStatusFlag | None = None,
        extra_lineage: dict[str, Any] | None = None,
    ) -> BatchReconciliationRecord:
        summary = summarize_frames(
            batch_id=batch_id,
            frames=frames,
            active_schema_version=active_schema_version,
            contract_digest=contract_digest,
            drift_flag=drift_flag,
            extra_lineage=extra_lineage,
        )
        return self._store.save_record(summary)

    def get_batch(self, batch_id: str) -> BatchReconciliationRecord:
        record = self._store.get_batch(batch_id)
        if record is None:
            raise KeyError(f"Reconciliation ledger batch not found: {batch_id}")
        return record

    def list_batches(self, limit: int = 100) -> list[BatchReconciliationRecord]:
        return self._store.list_batches(limit=limit)

    def aggregate_overview(self) -> dict[str, Any]:
        batches = self._store.list_batches(limit=1000)
        total_events = sum(b.total_events for b in batches)
        clean_events = sum(b.clean_events for b in batches)
        imputed_events = sum(b.imputed_events for b in batches)
        ood_events = sum(b.ood_rejected_events for b in batches)
        leak_events = sum(b.leak_quarantined_events for b in batches)
        degraded_batches = sum(1 for b in batches if b.drift_degraded)
        weighted_fb = sum(b.fallback_rate * b.total_events for b in batches)
        overall_fb_rate = (weighted_fb / total_events) if total_events > 0 else 0.0
        return {
            "batch_count": len(batches),
            "degraded_batch_count": degraded_batches,
            "total_events": total_events,
            "clean_events": clean_events,
            "imputed_events": imputed_events,
            "ood_rejected_events": ood_events,
            "leak_quarantined_events": leak_events,
            "overall_fallback_rate": round(overall_fb_rate, 6),
        }

    def export_ledger_json(self, output_path: Path | str) -> LedgerExportReport:
        return self._store.export_atomic_json(output_path)
