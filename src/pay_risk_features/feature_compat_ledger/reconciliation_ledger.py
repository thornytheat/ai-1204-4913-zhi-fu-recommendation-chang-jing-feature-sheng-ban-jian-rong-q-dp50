"""SQLite WAL reconciliation ledger persistence and atomic JSON export engine."""

from __future__ import annotations

import json
from pathlib import Path
import sqlite3
from typing import Any

from pay_risk_features.checkout_frame_builder.contracts import ModelFeatureFrame
from pay_risk_features.core import (
    SchemaWalDatabase,
    atomic_write_json,
    canonical_digest,
    utc_now_iso,
)
from pay_risk_features.psi_shift_detector.contracts import DriftStatusFlag

from .contracts import (
    BatchReconciliationRecord,
    LedgerExportReport,
    ReconciliationIntegrityError,
)


def _row_to_record(row: sqlite3.Row) -> BatchReconciliationRecord:
    return BatchReconciliationRecord(
        batch_id=str(row["batch_id"]),
        active_schema_version=str(row["active_schema_version"]),
        contract_digest=str(row["contract_digest"]),
        total_events=int(row["total_events"]),
        clean_events=int(row["clean_events"]),
        imputed_events=int(row["imputed_events"]),
        ood_rejected_events=int(row["ood_rejected_events"]),
        leak_quarantined_events=int(row["leak_quarantined_events"]),
        drift_degraded=bool(int(row["drift_degraded"])),
        fallback_rate=float(row["fallback_rate"]),
        tier_counts=json.loads(row["tier_counts_json"]),
        lineage=json.loads(row["lineage_json"]),
        recorded_at=str(row["recorded_at"]),
    )


def summarize_frames(
    batch_id: str,
    frames: list[ModelFeatureFrame],
    active_schema_version: str,
    contract_digest: str,
    drift_flag: DriftStatusFlag | None = None,
    extra_lineage: dict[str, Any] | None = None,
) -> BatchReconciliationRecord:
    """Aggregate frame lineage and verify strict mutually-exclusive count conservation."""
    total_events = len(frames)
    clean_events = 0
    imputed_events = 0
    ood_rejected_events = 0
    leak_quarantined_events = 0
    tier_counts: dict[str, int] = {"RAW": 0, "MERCHANT": 0, "CATEGORY": 0, "GLOBAL": 0}
    source_version_counts: dict[str, int] = {}

    for frame in frames:
        source_version_counts[frame.source_schema_version] = (
            source_version_counts.get(frame.source_schema_version, 0) + 1
        )
        if frame.leak_quarantined:
            leak_quarantined_events += 1
        if frame.ood_rejected:
            ood_rejected_events += 1
        elif frame.used_fallback:
            imputed_events += 1
        else:
            clean_events += 1

        for tier in frame.feature_tiers.values():
            tier_counts[tier] = tier_counts.get(tier, 0) + 1

    if clean_events + imputed_events + ood_rejected_events != total_events:
        raise ReconciliationIntegrityError(
            f"Event conservation mismatch for {batch_id}: "
            f"{clean_events}+{imputed_events}+{ood_rejected_events} != {total_events}"
        )

    fallback_events = sum(1 for frame in frames if frame.used_fallback)
    fallback_rate = (fallback_events / total_events) if total_events > 0 else 0.0
    drift_degraded = bool(drift_flag.drift_degraded) if drift_flag is not None else False

    lineage: dict[str, Any] = {
        "source_version_counts": dict(sorted(source_version_counts.items())),
        "active_schema_version": active_schema_version,
        "contract_digest": contract_digest,
        "drift_level": drift_flag.drift_level if drift_flag is not None else "UNKNOWN",
        "max_psi": round(drift_flag.max_psi, 6) if drift_flag is not None else 0.0,
        "ood_rate": round(drift_flag.ood_rate, 6) if drift_flag is not None else 0.0,
    }
    if extra_lineage:
        lineage.update(extra_lineage)

    return BatchReconciliationRecord(
        batch_id=batch_id,
        active_schema_version=active_schema_version,
        contract_digest=contract_digest,
        total_events=total_events,
        clean_events=clean_events,
        imputed_events=imputed_events,
        ood_rejected_events=ood_rejected_events,
        leak_quarantined_events=leak_quarantined_events,
        drift_degraded=drift_degraded,
        fallback_rate=fallback_rate,
        tier_counts=tier_counts,
        lineage=lineage,
        recorded_at=utc_now_iso(),
    )


class FeatureCompatLedgerStore:
    """SQLite WAL store for feature upgrade compatibility reconciliation records."""

    def __init__(self, db: SchemaWalDatabase) -> None:
        self._db = db

    def save_record(self, record: BatchReconciliationRecord) -> BatchReconciliationRecord:
        if record.clean_events + record.imputed_events + record.ood_rejected_events != record.total_events:
            raise ReconciliationIntegrityError(
                f"Cannot persist inconsistent ledger batch {record.batch_id}"
            )
        recorded_at = record.recorded_at or utc_now_iso()
        with self._db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO compat_ledger_batches (
                    batch_id, active_schema_version, contract_digest,
                    total_events, clean_events, imputed_events,
                    ood_rejected_events, leak_quarantined_events,
                    drift_degraded, fallback_rate,
                    tier_counts_json, lineage_json, recorded_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(batch_id) DO UPDATE SET
                    active_schema_version = excluded.active_schema_version,
                    contract_digest = excluded.contract_digest,
                    total_events = excluded.total_events,
                    clean_events = excluded.clean_events,
                    imputed_events = excluded.imputed_events,
                    ood_rejected_events = excluded.ood_rejected_events,
                    leak_quarantined_events = excluded.leak_quarantined_events,
                    drift_degraded = excluded.drift_degraded,
                    fallback_rate = excluded.fallback_rate,
                    tier_counts_json = excluded.tier_counts_json,
                    lineage_json = excluded.lineage_json,
                    recorded_at = excluded.recorded_at
                """,
                (
                    record.batch_id,
                    record.active_schema_version,
                    record.contract_digest,
                    record.total_events,
                    record.clean_events,
                    record.imputed_events,
                    record.ood_rejected_events,
                    record.leak_quarantined_events,
                    1 if record.drift_degraded else 0,
                    float(record.fallback_rate),
                    json.dumps(record.tier_counts, sort_keys=True),
                    json.dumps(record.lineage, sort_keys=True, ensure_ascii=False),
                    recorded_at,
                ),
            )
        return self.get_batch(record.batch_id) or record

    def get_batch(self, batch_id: str) -> BatchReconciliationRecord | None:
        with self._db.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM compat_ledger_batches WHERE batch_id = ?",
                (batch_id,),
            ).fetchone()
        return _row_to_record(row) if row else None

    def list_batches(self, limit: int = 100) -> list[BatchReconciliationRecord]:
        with self._db.transaction() as conn:
            rows = conn.execute(
                """
                SELECT * FROM compat_ledger_batches
                ORDER BY recorded_at DESC, batch_id ASC
                LIMIT ?
                """,
                (max(int(limit), 1),),
            ).fetchall()
        return [_row_to_record(row) for row in rows]

    def export_atomic_json(self, output_path: Path | str) -> LedgerExportReport:
        batches = self.list_batches(limit=1000)
        total_events = sum(b.total_events for b in batches)
        weighted_fallback = sum(b.fallback_rate * b.total_events for b in batches)
        overall_rate = (weighted_fallback / total_events) if total_events > 0 else 0.0
        exported_at = utc_now_iso()

        payload = {
            "exported_at": exported_at,
            "batch_count": len(batches),
            "total_events_across_batches": total_events,
            "overall_fallback_rate": round(overall_rate, 6),
            "batches": [b.to_dict() for b in batches],
        }
        digest = canonical_digest(payload["batches"])
        payload["export_digest"] = digest
        written_path = atomic_write_json(output_path, payload)

        return LedgerExportReport(
            export_path=str(written_path),
            batch_count=len(batches),
            total_events_across_batches=total_events,
            overall_fallback_rate=overall_rate,
            export_digest=digest,
            exported_at=exported_at,
        )
