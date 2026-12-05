"""SQLite WAL database bootstrap, canonical hashing, and atomic JSON export."""

from __future__ import annotations

import contextlib
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
from typing import Any, Iterator

DDL_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS schema_contracts (
        contract_id TEXT PRIMARY KEY,
        schema_version TEXT NOT NULL UNIQUE,
        effective_start_ts TEXT NOT NULL,
        effective_end_ts TEXT NOT NULL,
        status TEXT NOT NULL,
        revision INTEGER NOT NULL DEFAULT 1,
        feature_specs_json TEXT NOT NULL,
        mapping_rules_json TEXT NOT NULL,
        schema_digest TEXT NOT NULL,
        updated_at TEXT NOT NULL
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_schema_contracts_window
    ON schema_contracts (status, effective_start_ts, effective_end_ts)
    """,
    """
    CREATE TABLE IF NOT EXISTS psi_drift_flags (
        schema_version TEXT PRIMARY KEY,
        contract_digest TEXT NOT NULL,
        max_psi REAL NOT NULL,
        mean_psi REAL NOT NULL,
        drift_level TEXT NOT NULL,
        drift_degraded INTEGER NOT NULL,
        ood_rate REAL NOT NULL,
        triggered_features_json TEXT NOT NULL,
        evaluated_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS compat_ledger_batches (
        batch_id TEXT PRIMARY KEY,
        active_schema_version TEXT NOT NULL,
        contract_digest TEXT NOT NULL,
        total_events INTEGER NOT NULL,
        clean_events INTEGER NOT NULL,
        imputed_events INTEGER NOT NULL,
        ood_rejected_events INTEGER NOT NULL,
        leak_quarantined_events INTEGER NOT NULL,
        drift_degraded INTEGER NOT NULL,
        fallback_rate REAL NOT NULL,
        tier_counts_json TEXT NOT NULL,
        lineage_json TEXT NOT NULL,
        recorded_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS withdrawal_events (
        withdrawal_id TEXT PRIMARY KEY,
        request_id TEXT NOT NULL UNIQUE,
        contract_id TEXT NOT NULL,
        schema_version TEXT NOT NULL,
        prior_revision INTEGER NOT NULL,
        withdrawn_revision INTEGER NOT NULL,
        tainted_contract_digest TEXT NOT NULL,
        fallback_schema_version TEXT NOT NULL,
        fallback_contract_digest TEXT NOT NULL,
        reason TEXT NOT NULL,
        status TEXT NOT NULL,
        created_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS batch_event_snapshots (
        batch_id TEXT PRIMARY KEY,
        contract_digest TEXT NOT NULL,
        target_schema_version TEXT NOT NULL,
        events_json TEXT NOT NULL,
        recorded_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS frame_delivery_acks (
        batch_id TEXT NOT NULL,
        event_id TEXT NOT NULL,
        acknowledged_at TEXT NOT NULL,
        PRIMARY KEY (batch_id, event_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS compensation_entries (
        idempotency_key TEXT PRIMARY KEY,
        withdrawal_id TEXT NOT NULL,
        withdrawal_revision INTEGER NOT NULL,
        original_batch_id TEXT NOT NULL,
        source_frame_event_id TEXT NOT NULL,
        tainted_contract_digest TEXT NOT NULL,
        fallback_contract_digest TEXT NOT NULL,
        fallback_schema_version TEXT NOT NULL,
        disposition TEXT NOT NULL,
        entry_status TEXT NOT NULL,
        replacement_batch_id TEXT,
        recorded_at TEXT NOT NULL,
        UNIQUE (withdrawal_id, original_batch_id, source_frame_event_id)
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_compensation_withdrawal
    ON compensation_entries (withdrawal_id, original_batch_id)
    """,
)


def project_root() -> Path:
    """Resolve repository root from src/pay_risk_features/core/schema_wal_db.py."""
    return Path(__file__).resolve().parents[3]


def default_policy_path() -> Path:
    env_path = os.environ.get("PAY_RISK_POLICY_PATH")
    if env_path:
        return Path(env_path)
    return project_root() / "configs" / "feature_compat_policy.json"


def default_sample_dir() -> Path:
    return project_root() / "sample_data"


def load_policy_config(policy_path: Path | str | None = None) -> dict[str, Any]:
    path = Path(policy_path) if policy_path is not None else default_policy_path()
    with path.open("r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise ValueError(f"Policy configuration must be a JSON object: {path}")
    return data


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso_timestamp(value: str) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("Timestamp must be a non-empty ISO-8601 string")
    normalized = value.strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    parsed = datetime.fromisoformat(normalized)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def canonical_digest(payload: Any) -> str:
    encoded = json.dumps(payload, sort_keys=True, ensure_ascii=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def atomic_write_json(target_path: Path | str, data: Any) -> Path:
    """Write JSON atomically via same-directory temp file, fsync, and os.replace."""
    dest = Path(target_path).resolve()
    dest.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(data, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    fd, tmp_name = tempfile.mkstemp(prefix=f".{dest.name}.", suffix=".tmp", dir=str(dest.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as tmp_file:
            tmp_file.write(serialized)
            tmp_file.flush()
            os.fsync(tmp_file.fileno())
        os.replace(tmp_path, dest)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise
    return dest


class SchemaWalDatabase:
    """SQLite WAL storage engine shared across stateful domain stores."""

    def __init__(self, db_path: Path | str) -> None:
        self.db_path = Path(db_path)
        if str(db_path) != ":memory:":
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=10.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA busy_timeout=5000")
        return conn

    @contextlib.contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        conn = self.connect()
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self.transaction() as conn:
            for ddl in DDL_STATEMENTS:
                conn.execute(ddl)

    def journal_mode(self) -> str:
        with self.transaction() as conn:
            row = conn.execute("PRAGMA journal_mode").fetchone()
            return str(row[0]).lower() if row else ""
