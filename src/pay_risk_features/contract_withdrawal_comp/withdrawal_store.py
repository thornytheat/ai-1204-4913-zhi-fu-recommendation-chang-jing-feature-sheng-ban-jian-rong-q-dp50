"""SQLite WAL persistence and workflow engine for withdrawal events and compensation ledger."""

from __future__ import annotations

import json
import sqlite3
from typing import Any

from pay_risk_features.contract_version_store.contracts import WithdrawnContractError
from pay_risk_features.contract_version_store.version_registry import ContractVersionRegistry
from pay_risk_features.core import (
    SchemaWalDatabase,
    canonical_digest,
    utc_now_iso,
)

from .contracts import (
    COMPENSATION_DISPOSITIONS,
    BatchEventSnapshot,
    CompensationBatchReport,
    CompensationEntry,
    InvalidFallbackContractError,
    WithdrawalCompensationError,
    WithdrawalEvent,
    WithdrawalNotFoundError,
    WithdrawalRequest,
)


def _row_to_withdrawal(row: sqlite3.Row) -> WithdrawalEvent:
    return WithdrawalEvent(
        withdrawal_id=str(row["withdrawal_id"]),
        request_id=str(row["request_id"]),
        contract_id=str(row["contract_id"]),
        schema_version=str(row["schema_version"]),
        prior_revision=int(row["prior_revision"]),
        withdrawn_revision=int(row["withdrawn_revision"]),
        tainted_contract_digest=str(row["tainted_contract_digest"]),
        fallback_schema_version=str(row["fallback_schema_version"]),
        fallback_contract_digest=str(row["fallback_contract_digest"]),
        reason=str(row["reason"]),
        status=str(row["status"]),
        created_at=str(row["created_at"]),
    )


def _row_to_entry(row: sqlite3.Row) -> CompensationEntry:
    return CompensationEntry(
        idempotency_key=str(row["idempotency_key"]),
        withdrawal_id=str(row["withdrawal_id"]),
        withdrawal_revision=int(row["withdrawal_revision"]),
        original_batch_id=str(row["original_batch_id"]),
        source_frame_event_id=str(row["source_frame_event_id"]),
        tainted_contract_digest=str(row["tainted_contract_digest"]),
        fallback_contract_digest=str(row["fallback_contract_digest"]),
        fallback_schema_version=str(row["fallback_schema_version"]),
        disposition=str(row["disposition"]),
        entry_status=str(row["entry_status"]),
        replacement_batch_id=str(row["replacement_batch_id"] or ""),
        recorded_at=str(row["recorded_at"]),
    )


def compensation_idempotency_key(withdrawal_id: str, batch_id: str, event_id: str) -> str:
    """Deterministic key so the same withdrawal + source frame is booked at most once."""
    return canonical_digest(
        {
            "withdrawal_id": withdrawal_id,
            "original_batch_id": batch_id,
            "source_frame_event_id": event_id,
        }
    )


class WithdrawalCompensationStore:
    """Transactional store owning withdrawal events, batch snapshots, acks, and compensation."""

    def __init__(self, db: SchemaWalDatabase) -> None:
        self._db = db
        self._registry = ContractVersionRegistry(db)

    # ------------------------------------------------------------------ snapshots
    def save_batch_snapshot(
        self,
        batch_id: str,
        contract_digest: str,
        target_schema_version: str,
        events: list[dict[str, Any]],
    ) -> None:
        """Retain the original raw events of a batch for later whole-batch reprocessing."""
        with self._db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO batch_event_snapshots (
                    batch_id, contract_digest, target_schema_version, events_json, recorded_at
                ) VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(batch_id) DO UPDATE SET
                    contract_digest = excluded.contract_digest,
                    target_schema_version = excluded.target_schema_version,
                    events_json = excluded.events_json,
                    recorded_at = excluded.recorded_at
                """,
                (
                    batch_id,
                    contract_digest,
                    target_schema_version,
                    json.dumps(events, ensure_ascii=False),
                    utc_now_iso(),
                ),
            )

    def get_batch_snapshot(self, batch_id: str) -> BatchEventSnapshot | None:
        with self._db.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM batch_event_snapshots WHERE batch_id = ?",
                (batch_id,),
            ).fetchone()
        if row is None:
            return None
        return BatchEventSnapshot(
            batch_id=str(row["batch_id"]),
            contract_digest=str(row["contract_digest"]),
            target_schema_version=str(row["target_schema_version"]),
            events=tuple(json.loads(row["events_json"])),
            recorded_at=str(row["recorded_at"]),
        )

    def list_tainted_snapshot_batches(self, tainted_contract_digest: str) -> list[str]:
        """All batches whose frames were assembled under the now-tainted contract digest."""
        with self._db.transaction() as conn:
            rows = conn.execute(
                """
                SELECT batch_id FROM batch_event_snapshots
                WHERE contract_digest = ?
                ORDER BY batch_id ASC
                """,
                (tainted_contract_digest,),
            ).fetchall()
        return [str(row["batch_id"]) for row in rows]

    # ------------------------------------------------------------- delivery acks
    def mark_frame_delivered(self, batch_id: str, event_id: str) -> None:
        """Acknowledge that one frame's recommendation result has already been sent out."""
        with self._db.transaction() as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO frame_delivery_acks (batch_id, event_id, acknowledged_at)
                VALUES (?, ?, ?)
                """,
                (batch_id, event_id, utc_now_iso()),
            )

    def get_delivered_event_ids(self, batch_id: str) -> set[str]:
        with self._db.transaction() as conn:
            rows = conn.execute(
                "SELECT event_id FROM frame_delivery_acks WHERE batch_id = ?",
                (batch_id,),
            ).fetchall()
        return {str(row["event_id"]) for row in rows}

    # ------------------------------------------------------------- withdrawal row
    def get_withdrawal(self, withdrawal_id: str) -> WithdrawalEvent | None:
        with self._db.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM withdrawal_events WHERE withdrawal_id = ?",
                (withdrawal_id,),
            ).fetchone()
        return _row_to_withdrawal(row) if row else None

    def get_withdrawal_for_contract(self, contract_id: str) -> WithdrawalEvent | None:
        with self._db.transaction() as conn:
            row = conn.execute(
                """
                SELECT * FROM withdrawal_events
                WHERE contract_id = ? AND status = 'EFFECTIVE'
                ORDER BY created_at DESC, withdrawal_id ASC
                """,
                (contract_id,),
            ).fetchone()
        return _row_to_withdrawal(row) if row else None

    def list_withdrawals(self) -> list[WithdrawalEvent]:
        with self._db.transaction() as conn:
            rows = conn.execute(
                "SELECT * FROM withdrawal_events ORDER BY created_at DESC, withdrawal_id ASC"
            ).fetchall()
        return [_row_to_withdrawal(row) for row in rows]

    def create_withdrawal(self, request: WithdrawalRequest) -> WithdrawalEvent:
        """Atomically flip ACTIVE -> WITHDRAWN and persist the effective withdrawal event.

        Re-driving the same request_id / withdrawal_id returns the stored event without
        mutating contract state again (idempotent emergency retries).
        """
        if not request.contract_id or not request.withdrawal_id or not request.request_id:
            raise ValueError("contract_id, withdrawal_id and request_id must be non-empty")
        if not request.fallback_schema_version:
            raise ValueError("fallback_schema_version must be non-empty")

        with self._db.transaction() as conn:
            conn.execute("BEGIN IMMEDIATE")

            existing_by_request = conn.execute(
                "SELECT * FROM withdrawal_events WHERE request_id = ?",
                (request.request_id,),
            ).fetchone()
            if existing_by_request is not None:
                return _row_to_withdrawal(existing_by_request)
            existing_by_id = conn.execute(
                "SELECT * FROM withdrawal_events WHERE withdrawal_id = ?",
                (request.withdrawal_id,),
            ).fetchone()
            if existing_by_id is not None:
                return _row_to_withdrawal(existing_by_id)

            tainted_row = conn.execute(
                "SELECT * FROM schema_contracts WHERE contract_id = ?",
                (request.contract_id,),
            ).fetchone()
            if tainted_row is None:
                raise KeyError(f"Contract not found: {request.contract_id}")
            tainted_version = str(tainted_row["schema_version"])
            tainted_digest = str(tainted_row["schema_digest"])
            prior_revision = int(tainted_row["revision"])
            if str(tainted_row["status"]) == "WITHDRAWN":
                raise WithdrawnContractError(
                    request.contract_id,
                    tainted_version,
                    withdrawal_id=request.withdrawal_id,
                )
            if str(tainted_row["status"]) != "ACTIVE":
                raise InvalidFallbackContractError(
                    f"Only ACTIVE contracts can be emergency-withdrawn; "
                    f"{tainted_version} is {tainted_row['status']}"
                )

            fallback_row = conn.execute(
                "SELECT * FROM schema_contracts WHERE schema_version = ?",
                (request.fallback_schema_version,),
            ).fetchone()
            if fallback_row is None:
                raise InvalidFallbackContractError(
                    f"Fallback contract version not registered: {request.fallback_schema_version}"
                )
            if str(fallback_row["status"]) != "ACTIVE":
                raise InvalidFallbackContractError(
                    f"Fallback contract {request.fallback_schema_version} must be ACTIVE, "
                    f"got {fallback_row['status']}"
                )
            if str(fallback_row["contract_id"]) == request.contract_id:
                raise InvalidFallbackContractError(
                    "Fallback contract must be a different contract from the withdrawn one"
                )
            fallback_digest = str(fallback_row["schema_digest"])

            withdrawn = self._registry.flip_withdrawn_with_connection(
                conn,
                request.contract_id,
                request.expected_revision,
            )
            created_at = utc_now_iso()
            conn.execute(
                """
                INSERT INTO withdrawal_events (
                    withdrawal_id, request_id, contract_id, schema_version,
                    prior_revision, withdrawn_revision, tainted_contract_digest,
                    fallback_schema_version, fallback_contract_digest,
                    reason, status, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'EFFECTIVE', ?)
                """,
                (
                    request.withdrawal_id,
                    request.request_id,
                    request.contract_id,
                    tainted_version,
                    prior_revision,
                    withdrawn.revision,
                    tainted_digest,
                    request.fallback_schema_version,
                    fallback_digest,
                    request.reason,
                    created_at,
                ),
            )
            stored = conn.execute(
                "SELECT * FROM withdrawal_events WHERE withdrawal_id = ?",
                (request.withdrawal_id,),
            ).fetchone()
        assert stored is not None
        return _row_to_withdrawal(stored)

    # ------------------------------------------------------------- compensation
    def list_compensation_entries(
        self,
        withdrawal_id: str | None = None,
        batch_id: str | None = None,
    ) -> list[CompensationEntry]:
        clauses: list[str] = []
        params: list[Any] = []
        if withdrawal_id:
            clauses.append("withdrawal_id = ?")
            params.append(withdrawal_id)
        if batch_id:
            clauses.append("original_batch_id = ?")
            params.append(batch_id)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._db.transaction() as conn:
            rows = conn.execute(
                f"""
                SELECT * FROM compensation_entries
                {where}
                ORDER BY original_batch_id ASC, source_frame_event_id ASC, idempotency_key ASC
                """,
                params,
            ).fetchall()
        return [_row_to_entry(row) for row in rows]

    def _existing_entries(
        self,
        conn: sqlite3.Connection,
        withdrawal_id: str,
        batch_id: str,
    ) -> list[sqlite3.Row]:
        return conn.execute(
            """
            SELECT * FROM compensation_entries
            WHERE withdrawal_id = ? AND original_batch_id = ?
            """,
            (withdrawal_id, batch_id),
        ).fetchall()

    def compensate_batch(
        self,
        withdrawal_id: str,
        batch_id: str,
        reprocess_runner: Any,
    ) -> CompensationBatchReport:
        """Compensate one tainted batch; idempotent across retries of the same withdrawal."""
        withdrawal = self.get_withdrawal(withdrawal_id)
        if withdrawal is None:
            raise WithdrawalNotFoundError(f"Withdrawal not found: {withdrawal_id}")
        snapshot = self.get_batch_snapshot(batch_id)
        if snapshot is None:
            raise WithdrawalNotFoundError(f"Batch snapshot not found: {batch_id}")
        if snapshot.contract_digest != withdrawal.tainted_contract_digest:
            raise InvalidFallbackContractError(
                f"Batch {batch_id} digest {snapshot.contract_digest} does not match tainted "
                f"digest {withdrawal.tainted_contract_digest} of withdrawal {withdrawal_id}"
            )

        frame_event_ids = sorted(
            str(event.get("event_id", "")) for event in snapshot.events if event.get("event_id")
        )
        if not frame_event_ids:
            raise ValueError(f"Batch {batch_id} snapshot contains no identifiable event_id frames")

        with self._db.transaction() as conn:
            conn.execute("BEGIN IMMEDIATE")
            existing_rows = self._existing_entries(conn, withdrawal_id, batch_id)
            settled = all(
                str(row["entry_status"]) != "REPROCESS_FAILED" for row in existing_rows
            )
            if existing_rows and settled:
                entries = [_row_to_entry(row) for row in existing_rows]
                return CompensationBatchReport(
                    withdrawal_id=withdrawal_id,
                    original_batch_id=batch_id,
                    disposition=str(existing_rows[0]["disposition"]),
                    fallback_schema_version=withdrawal.fallback_schema_version,
                    tainted_contract_digest=withdrawal.tainted_contract_digest,
                    fallback_contract_digest=withdrawal.fallback_contract_digest,
                    frame_event_ids=tuple(str(r["source_frame_event_id"]) for r in existing_rows),
                    entries=tuple(entries),
                    replacement_batch_id=str(existing_rows[0]["replacement_batch_id"] or ""),
                    already_compensated=True,
                )
            # Re-drive after a runner failure: clear the failed booking before retrying.
            if existing_rows:
                conn.execute(
                    """
                    DELETE FROM compensation_entries
                    WHERE withdrawal_id = ?
                        AND original_batch_id = ?
                        AND entry_status = 'REPROCESS_FAILED'
                    """,
                    (withdrawal_id, batch_id),
                )

        delivered = self.get_delivered_event_ids(batch_id)
        fully_delivered = all(event_id in delivered for event_id in frame_event_ids)
        if fully_delivered:
            disposition = "ADVISORY_RECALL_ONLY"
            entry_status = "RECALL_ADVISED"
            replacement_batch_id = ""
        else:
            disposition = "REPROCESS_WHOLE_BATCH"
            entry_status = "REPROCESSED"
            try:
                replacement_batch_id = reprocess_runner(
                    original_batch_id=batch_id,
                    events=list(snapshot.events),
                    fallback_schema_version=withdrawal.fallback_schema_version,
                    withdrawal=withdrawal,
                )
            except Exception as exc:  # noqa: BLE001 - surface as domain error after booking failure
                self._book_entries(
                    withdrawal=withdrawal,
                    batch_id=batch_id,
                    frame_event_ids=frame_event_ids,
                    disposition="REPROCESS_WHOLE_BATCH",
                    entry_status="REPROCESS_FAILED",
                    replacement_batch_id="",
                )
                raise WithdrawalCompensationError(
                    f"Whole-batch reprocess failed for {batch_id} under {withdrawal_id}: {exc}"
                ) from exc

        self._book_entries(
            withdrawal=withdrawal,
            batch_id=batch_id,
            frame_event_ids=frame_event_ids,
            disposition=disposition,
            entry_status=entry_status,
            replacement_batch_id=replacement_batch_id,
        )
        entries = self.list_compensation_entries(withdrawal_id=withdrawal_id, batch_id=batch_id)
        return CompensationBatchReport(
            withdrawal_id=withdrawal_id,
            original_batch_id=batch_id,
            disposition=disposition,
            fallback_schema_version=withdrawal.fallback_schema_version,
            tainted_contract_digest=withdrawal.tainted_contract_digest,
            fallback_contract_digest=withdrawal.fallback_contract_digest,
            frame_event_ids=tuple(frame_event_ids),
            entries=tuple(entries),
            replacement_batch_id=replacement_batch_id,
            already_compensated=False,
        )

    def _book_entries(
        self,
        *,
        withdrawal: WithdrawalEvent,
        batch_id: str,
        frame_event_ids: list[str],
        disposition: str,
        entry_status: str,
        replacement_batch_id: str,
    ) -> None:
        if disposition not in COMPENSATION_DISPOSITIONS:
            raise ValueError(f"Unsupported compensation disposition: {disposition}")
        recorded_at = utc_now_iso()
        with self._db.transaction() as conn:
            conn.execute("BEGIN IMMEDIATE")
            for event_id in frame_event_ids:
                key = compensation_idempotency_key(withdrawal.withdrawal_id, batch_id, event_id)
                conn.execute(
                    """
                    INSERT OR IGNORE INTO compensation_entries (
                        idempotency_key, withdrawal_id, withdrawal_revision,
                        original_batch_id, source_frame_event_id,
                        tainted_contract_digest, fallback_contract_digest,
                        fallback_schema_version, disposition, entry_status,
                        replacement_batch_id, recorded_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        key,
                        withdrawal.withdrawal_id,
                        withdrawal.withdrawn_revision,
                        batch_id,
                        event_id,
                        withdrawal.tainted_contract_digest,
                        withdrawal.fallback_contract_digest,
                        withdrawal.fallback_schema_version,
                        disposition,
                        entry_status,
                        replacement_batch_id or None,
                        recorded_at,
                    ),
                )

    def compensate_all_tainted(
        self,
        withdrawal_id: str,
        reprocess_runner: Any,
    ) -> list[CompensationBatchReport]:
        """Compensate every batch still tied to the withdrawn contract's tainted digest."""
        withdrawal = self.get_withdrawal(withdrawal_id)
        if withdrawal is None:
            raise WithdrawalNotFoundError(f"Withdrawal not found: {withdrawal_id}")
        tainted_batches = self.list_tainted_snapshot_batches(withdrawal.tainted_contract_digest)
        return [
            self.compensate_batch(withdrawal_id, batch_id, reprocess_runner)
            for batch_id in tainted_batches
        ]
