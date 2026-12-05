"""Data contracts and domain exceptions for feature schema version storage."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

VALID_CONTRACT_STATUSES: frozenset[str] = frozenset({"DRAFT", "ACTIVE", "RETIRED", "WITHDRAWN"})


class SchemaWindowOverlapError(ValueError):
    """Raised when an ACTIVE contract effective window overlaps an existing ACTIVE window."""

    def __init__(self, message: str, conflicting_version: str = "") -> None:
        super().__init__(message)
        self.conflicting_version = conflicting_version


class WithdrawnContractError(RuntimeError):
    """Raised when a new request resolves to a contract that has been emergency-withdrawn."""

    def __init__(self, contract_id: str, schema_version: str, withdrawal_id: str = "") -> None:
        super().__init__(
            f"Contract {schema_version} ({contract_id}) has been withdrawn"
            + (f" by withdrawal {withdrawal_id}" if withdrawal_id else "")
        )
        self.contract_id = contract_id
        self.schema_version = schema_version
        self.withdrawal_id = withdrawal_id


class OptimisticLockConflictError(RuntimeError):
    """Raised when a contract mutation presents a stale revision token."""

    def __init__(self, contract_id: str, expected_revision: int, actual_revision: int) -> None:
        super().__init__(
            f"Optimistic lock conflict on {contract_id}: "
            f"expected revision {expected_revision}, current revision {actual_revision}"
        )
        self.contract_id = contract_id
        self.expected_revision = expected_revision
        self.actual_revision = actual_revision


@dataclass(frozen=True)
class ContractRegistrationRequest:
    """Registration payload for a checkout recommendation feature schema contract."""

    contract_id: str
    schema_version: str
    effective_start_ts: str
    effective_end_ts: str
    feature_specs: tuple[dict[str, Any], ...]
    mapping_rules: tuple[dict[str, Any], ...]
    status: str = "ACTIVE"

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "ContractRegistrationRequest":
        status = str(raw.get("status", "ACTIVE")).upper()
        if status not in VALID_CONTRACT_STATUSES:
            raise ValueError(f"Unsupported contract status: {status}")
        return cls(
            contract_id=str(raw["contract_id"]).strip(),
            schema_version=str(raw["schema_version"]).strip(),
            effective_start_ts=str(raw["effective_start_ts"]).strip(),
            effective_end_ts=str(raw["effective_end_ts"]).strip(),
            feature_specs=tuple(dict(item) for item in raw.get("feature_specs", [])),
            mapping_rules=tuple(dict(item) for item in raw.get("mapping_rules", [])),
            status=status,
        )


@dataclass(frozen=True)
class ContractUpdateRequest:
    """Optimistic-locked mutation payload for an existing schema contract."""

    contract_id: str
    expected_revision: int
    effective_start_ts: str | None = None
    effective_end_ts: str | None = None
    status: str | None = None
    feature_specs: tuple[dict[str, Any], ...] | None = None
    mapping_rules: tuple[dict[str, Any], ...] | None = None


@dataclass(frozen=True)
class ContractRecord:
    """Persisted immutable snapshot of a registered feature contract."""

    contract_id: str
    schema_version: str
    effective_start_ts: str
    effective_end_ts: str
    status: str
    revision: int
    feature_specs: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    mapping_rules: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    schema_digest: str = ""
    updated_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "contract_id": self.contract_id,
            "schema_version": self.schema_version,
            "effective_start_ts": self.effective_start_ts,
            "effective_end_ts": self.effective_end_ts,
            "status": self.status,
            "revision": self.revision,
            "feature_specs": [dict(item) for item in self.feature_specs],
            "mapping_rules": [dict(item) for item in self.mapping_rules],
            "schema_digest": self.schema_digest,
            "updated_at": self.updated_at,
        }
