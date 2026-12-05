"""Data contracts and domain exceptions for emergency contract withdrawal and compensation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Protocol

# Lifecycle of a withdrawal event itself.
WITHDRAWAL_STATUSES: frozenset[str] = frozenset({"EFFECTIVE", "REVERTED"})

# How a tainted frame/batch is compensated, decided by the delivery boundary.
COMPENSATION_DISPOSITIONS: frozenset[str] = frozenset(
    {"REPROCESS_WHOLE_BATCH", "ADVISORY_RECALL_ONLY"}
)

# Lifecycle of an individual compensation ledger entry.
COMPENSATION_ENTRY_STATUSES: frozenset[str] = frozenset(
    {"REPROCESSED", "RECALL_ADVISED", "REPROCESS_FAILED"}
)


class WithdrawalCompensationError(ValueError):
    """Base error for withdrawal / compensation workflow violations."""


class WithdrawalNotFoundError(KeyError):
    """Raised when a withdrawal id cannot be located."""


class InvalidFallbackContractError(WithdrawalCompensationError):
    """Raised when the requested fallback contract is not a usable ACTIVE replacement."""


@dataclass(frozen=True)
class WithdrawalRequest:
    """Emergency takedown command for one already-effective contract."""

    contract_id: str
    expected_revision: int
    fallback_schema_version: str
    reason: str
    withdrawal_id: str
    request_id: str

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "WithdrawalRequest":
        return cls(
            contract_id=str(raw["contract_id"]).strip(),
            expected_revision=int(raw["expected_revision"]),
            fallback_schema_version=str(raw["fallback_schema_version"]).strip(),
            reason=str(raw.get("reason", "emergency withdrawal")).strip(),
            withdrawal_id=str(raw["withdrawal_id"]).strip(),
            request_id=str(raw["request_id"]).strip(),
        )


@dataclass(frozen=True)
class WithdrawalEvent:
    """Durable record of one effective emergency withdrawal (one row per contract takedown)."""

    withdrawal_id: str
    request_id: str
    contract_id: str
    schema_version: str
    prior_revision: int
    withdrawn_revision: int
    tainted_contract_digest: str
    fallback_schema_version: str
    fallback_contract_digest: str
    reason: str
    status: str
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "withdrawal_id": self.withdrawal_id,
            "request_id": self.request_id,
            "contract_id": self.contract_id,
            "schema_version": self.schema_version,
            "prior_revision": self.prior_revision,
            "withdrawn_revision": self.withdrawn_revision,
            "tainted_contract_digest": self.tainted_contract_digest,
            "fallback_schema_version": self.fallback_schema_version,
            "fallback_contract_digest": self.fallback_contract_digest,
            "reason": self.reason,
            "status": self.status,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class BatchEventSnapshot:
    """Original raw events of a processed batch, retained for whole-batch reprocessing."""

    batch_id: str
    contract_digest: str
    target_schema_version: str
    events: tuple[dict[str, Any], ...]
    recorded_at: str


@dataclass(frozen=True)
class CompensationEntry:
    """Idempotent, fully traceable compensation ledger line for one tainted source frame."""

    idempotency_key: str
    withdrawal_id: str
    withdrawal_revision: int
    original_batch_id: str
    source_frame_event_id: str
    tainted_contract_digest: str
    fallback_contract_digest: str
    fallback_schema_version: str
    disposition: str
    entry_status: str
    replacement_batch_id: str
    recorded_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "idempotency_key": self.idempotency_key,
            "withdrawal_id": self.withdrawal_id,
            "withdrawal_revision": self.withdrawal_revision,
            "original_batch_id": self.original_batch_id,
            "source_frame_event_id": self.source_frame_event_id,
            "tainted_contract_digest": self.tainted_contract_digest,
            "fallback_contract_digest": self.fallback_contract_digest,
            "fallback_schema_version": self.fallback_schema_version,
            "disposition": self.disposition,
            "entry_status": self.entry_status,
            "replacement_batch_id": self.replacement_batch_id,
            "recorded_at": self.recorded_at,
        }


@dataclass(frozen=True)
class CompensationBatchReport:
    """Outcome of compensating one tainted batch under one withdrawal."""

    withdrawal_id: str
    original_batch_id: str
    disposition: str
    fallback_schema_version: str
    tainted_contract_digest: str
    fallback_contract_digest: str
    frame_event_ids: tuple[str, ...]
    entries: tuple[CompensationEntry, ...] = field(default_factory=tuple)
    replacement_batch_id: str = ""
    already_compensated: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "withdrawal_id": self.withdrawal_id,
            "original_batch_id": self.original_batch_id,
            "disposition": self.disposition,
            "fallback_schema_version": self.fallback_schema_version,
            "tainted_contract_digest": self.tainted_contract_digest,
            "fallback_contract_digest": self.fallback_contract_digest,
            "frame_event_ids": list(self.frame_event_ids),
            "entries": [entry.to_dict() for entry in self.entries],
            "replacement_batch_id": self.replacement_batch_id,
            "already_compensated": self.already_compensated,
        }


class ReprocessRunner(Protocol):
    """Pipeline-injected callback that re-runs an entire batch pinned to one fallback contract."""

    def __call__(
        self,
        *,
        original_batch_id: str,
        events: list[dict[str, Any]],
        fallback_schema_version: str,
        withdrawal: WithdrawalEvent,
    ) -> str:
        """Return the replacement batch id produced by the whole-batch reprocess."""
        ...
