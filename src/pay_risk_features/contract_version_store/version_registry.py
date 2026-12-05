"""SQLite WAL contract registry with half-open effective windows and CAS locking."""

from __future__ import annotations

import json
import sqlite3
from typing import Any

from pay_risk_features.core import (
    SchemaWalDatabase,
    canonical_digest,
    parse_iso_timestamp,
    utc_now_iso,
)

from .contracts import (
    VALID_CONTRACT_STATUSES,
    ContractRecord,
    ContractRegistrationRequest,
    ContractUpdateRequest,
    OptimisticLockConflictError,
    SchemaWindowOverlapError,
)


def compute_contract_digest(
    schema_version: str,
    feature_specs: tuple[dict[str, Any], ...],
    mapping_rules: tuple[dict[str, Any], ...],
) -> str:
    """Compute a deterministic SHA-256 fingerprint for schema and mapping operators."""
    return canonical_digest(
        {
            "schema_version": schema_version,
            "feature_specs": list(feature_specs),
            "mapping_rules": list(mapping_rules),
        }
    )


def windows_overlap(start_a: str, end_a: str, start_b: str, end_b: str) -> bool:
    """Check strict half-open interval overlap [start_a, end_a) vs [start_b, end_b)."""
    a_s, a_e = parse_iso_timestamp(start_a), parse_iso_timestamp(end_a)
    b_s, b_e = parse_iso_timestamp(start_b), parse_iso_timestamp(end_b)
    if a_s >= a_e:
        raise ValueError(f"Invalid effective window: start {start_a} >= end {end_a}")
    if b_s >= b_e:
        raise ValueError(f"Invalid effective window: start {start_b} >= end {end_b}")
    return a_s < b_e and b_s < a_e


def validate_window_bounds(start_ts: str, end_ts: str) -> None:
    start_dt = parse_iso_timestamp(start_ts)
    end_dt = parse_iso_timestamp(end_ts)
    if start_dt >= end_dt:
        raise ValueError(
            f"Effective start timestamp {start_ts} must precede end timestamp {end_ts}"
        )


def _row_to_contract(row: sqlite3.Row) -> ContractRecord:
    return ContractRecord(
        contract_id=str(row["contract_id"]),
        schema_version=str(row["schema_version"]),
        effective_start_ts=str(row["effective_start_ts"]),
        effective_end_ts=str(row["effective_end_ts"]),
        status=str(row["status"]),
        revision=int(row["revision"]),
        feature_specs=tuple(json.loads(row["feature_specs_json"])),
        mapping_rules=tuple(json.loads(row["mapping_rules_json"])),
        schema_digest=str(row["schema_digest"]),
        updated_at=str(row["updated_at"]),
    )


class ContractVersionRegistry:
    """Transactional SQLite WAL registry enforcing  window isolation and  CAS."""

    def __init__(self, db: SchemaWalDatabase) -> None:
        self._db = db

    def _assert_no_active_overlap(
        self,
        conn: sqlite3.Connection,
        effective_start_ts: str,
        effective_end_ts: str,
        exclude_contract_id: str | None = None,
    ) -> None:
        """reject overlapping ACTIVE effective windows using [start, end) semantics."""
        validate_window_bounds(effective_start_ts, effective_end_ts)
        rows = conn.execute(
            """
            SELECT contract_id, schema_version, effective_start_ts, effective_end_ts
            FROM schema_contracts
            WHERE status = 'ACTIVE'
            """
        ).fetchall()
        for row in rows:
            if exclude_contract_id and str(row["contract_id"]) == exclude_contract_id:
                continue
            if windows_overlap(
                effective_start_ts,
                effective_end_ts,
                str(row["effective_start_ts"]),
                str(row["effective_end_ts"]),
            ):
                raise SchemaWindowOverlapError(
                    f"Active window [{effective_start_ts}, {effective_end_ts}) overlaps "
                    f"contract {row['schema_version']} [{row['effective_start_ts']}, {row['effective_end_ts']})",
                    conflicting_version=str(row["schema_version"]),
                )

    def register(self, request: ContractRegistrationRequest) -> ContractRecord:
        if not request.contract_id or not request.schema_version:
            raise ValueError("contract_id and schema_version must be non-empty")
        if request.status not in VALID_CONTRACT_STATUSES:
            raise ValueError(f"Unsupported status: {request.status}")
        validate_window_bounds(request.effective_start_ts, request.effective_end_ts)
        digest = compute_contract_digest(
            request.schema_version,
            request.feature_specs,
            request.mapping_rules,
        )
        now_iso = utc_now_iso()
        with self._db.transaction() as conn:
            conn.execute("BEGIN IMMEDIATE")
            if request.status == "ACTIVE":
                self._assert_no_active_overlap(
                    conn,
                    request.effective_start_ts,
                    request.effective_end_ts,
                )
            conn.execute(
                """
                INSERT INTO schema_contracts (
                    contract_id, schema_version, effective_start_ts, effective_end_ts,
                    status, revision, feature_specs_json, mapping_rules_json,
                    schema_digest, updated_at
                ) VALUES (?, ?, ?, ?, ?, 1, ?, ?, ?, ?)
                """,
                (
                    request.contract_id,
                    request.schema_version,
                    request.effective_start_ts,
                    request.effective_end_ts,
                    request.status,
                    json.dumps(list(request.feature_specs), ensure_ascii=False),
                    json.dumps(list(request.mapping_rules), ensure_ascii=False),
                    digest,
                    now_iso,
                ),
            )
            row = conn.execute(
                "SELECT * FROM schema_contracts WHERE contract_id = ?",
                (request.contract_id,),
            ).fetchone()
        assert row is not None
        return _row_to_contract(row)

    def update_with_lock(self, request: ContractUpdateRequest) -> ContractRecord:
        """compare-and-swap update protected by revision optimistic lock."""
        with self._db.transaction() as conn:
            conn.execute("BEGIN IMMEDIATE")
            existing = conn.execute(
                "SELECT * FROM schema_contracts WHERE contract_id = ?",
                (request.contract_id,),
            ).fetchone()
            if existing is None:
                raise KeyError(f"Contract not found: {request.contract_id}")
            current = _row_to_contract(existing)
            if current.revision != request.expected_revision:
                raise OptimisticLockConflictError(
                    contract_id=request.contract_id,
                    expected_revision=request.expected_revision,
                    actual_revision=current.revision,
                )
            new_start = request.effective_start_ts or current.effective_start_ts
            new_end = request.effective_end_ts or current.effective_end_ts
            new_status = (request.status or current.status).upper()
            if new_status not in VALID_CONTRACT_STATUSES:
                raise ValueError(f"Unsupported status: {new_status}")
            validate_window_bounds(new_start, new_end)
            if new_status == "ACTIVE":
                self._assert_no_active_overlap(
                    conn,
                    new_start,
                    new_end,
                    exclude_contract_id=request.contract_id,
                )
            new_specs = request.feature_specs if request.feature_specs is not None else current.feature_specs
            new_rules = request.mapping_rules if request.mapping_rules is not None else current.mapping_rules
            new_digest = compute_contract_digest(current.schema_version, new_specs, new_rules)
            now_iso = utc_now_iso()
            cursor = conn.execute(
                """
                UPDATE schema_contracts
                SET effective_start_ts = ?,
                    effective_end_ts = ?,
                    status = ?,
                    revision = revision + 1,
                    feature_specs_json = ?,
                    mapping_rules_json = ?,
                    schema_digest = ?,
                    updated_at = ?
                WHERE contract_id = ? AND revision = ?
                """,
                (
                    new_start,
                    new_end,
                    new_status,
                    json.dumps(list(new_specs), ensure_ascii=False),
                    json.dumps(list(new_rules), ensure_ascii=False),
                    new_digest,
                    now_iso,
                    request.contract_id,
                    request.expected_revision,
                ),
            )
            if cursor.rowcount != 1:
                raise OptimisticLockConflictError(
                    contract_id=request.contract_id,
                    expected_revision=request.expected_revision,
                    actual_revision=current.revision,
                )
            updated = conn.execute(
                "SELECT * FROM schema_contracts WHERE contract_id = ?",
                (request.contract_id,),
            ).fetchone()
        assert updated is not None
        return _row_to_contract(updated)

    def mark_withdrawn(
        self,
        contract_id: str,
        expected_revision: int,
    ) -> ContractRecord:
        """Emergency-takedown CAS flip ACTIVE -> WITHDRAWN inside its own transaction."""
        with self._db.transaction() as conn:
            conn.execute("BEGIN IMMEDIATE")
            return self.flip_withdrawn_with_connection(conn, contract_id, expected_revision)

    def flip_withdrawn_with_connection(
        self,
        conn: sqlite3.Connection,
        contract_id: str,
        expected_revision: int,
    ) -> ContractRecord:
        """Flip status on a caller-owned IMMEDIATE transaction (shared-atomic variant)."""
        existing = conn.execute(
            "SELECT * FROM schema_contracts WHERE contract_id = ?",
            (contract_id,),
        ).fetchone()
        if existing is None:
            raise KeyError(f"Contract not found: {contract_id}")
        current = _row_to_contract(existing)
        if current.status == "WITHDRAWN":
            # Idempotent re-drive: a withdrawn contract never flips back through this path.
            return current
        if current.revision != expected_revision:
            raise OptimisticLockConflictError(
                contract_id=contract_id,
                expected_revision=expected_revision,
                actual_revision=current.revision,
            )
        now_iso = utc_now_iso()
        cursor = conn.execute(
            """
            UPDATE schema_contracts
            SET status = 'WITHDRAWN',
                revision = revision + 1,
                updated_at = ?
            WHERE contract_id = ? AND revision = ?
            """,
            (now_iso, contract_id, expected_revision),
        )
        if cursor.rowcount != 1:
            raise OptimisticLockConflictError(
                contract_id=contract_id,
                expected_revision=expected_revision,
                actual_revision=current.revision,
            )
        updated = conn.execute(
            "SELECT * FROM schema_contracts WHERE contract_id = ?",
            (contract_id,),
        ).fetchone()
        assert updated is not None
        return _row_to_contract(updated)

    def get_by_version(self, schema_version: str) -> ContractRecord | None:
        with self._db.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM schema_contracts WHERE schema_version = ?",
                (schema_version,),
            ).fetchone()
        return _row_to_contract(row) if row else None

    def get_by_id(self, contract_id: str) -> ContractRecord | None:
        with self._db.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM schema_contracts WHERE contract_id = ?",
                (contract_id,),
            ).fetchone()
        return _row_to_contract(row) if row else None

    def list_contracts(self, status: str | None = None) -> list[ContractRecord]:
        with self._db.transaction() as conn:
            if status:
                rows = conn.execute(
                    """
                    SELECT * FROM schema_contracts
                    WHERE status = ?
                    ORDER BY effective_start_ts ASC, schema_version ASC
                    """,
                    (status.upper(),),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT * FROM schema_contracts
                    ORDER BY effective_start_ts ASC, schema_version ASC
                    """
                ).fetchall()
        return [_row_to_contract(row) for row in rows]

    def resolve_active_for_timestamp(self, event_ts: str) -> ContractRecord | None:
        target = parse_iso_timestamp(event_ts)
        active = self.list_contracts(status="ACTIVE")
        for record in active:
            start_dt = parse_iso_timestamp(record.effective_start_ts)
            end_dt = parse_iso_timestamp(record.effective_end_ts)
            if start_dt <= target < end_dt:
                return record
        return None
