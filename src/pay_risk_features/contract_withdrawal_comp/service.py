"""Service facade coordinating emergency withdrawal, delivery acks, and compensation."""

from __future__ import annotations

from typing import Any

from pay_risk_features.core import SchemaWalDatabase

from .contracts import (
    CompensationBatchReport,
    CompensationEntry,
    WithdrawalEvent,
    WithdrawalRequest,
)
from .withdrawal_store import WithdrawalCompensationStore


class ContractWithdrawalCompService:
    """High-level coordinator for the emergency contract takedown / compensation workflow."""

    def __init__(self, db: SchemaWalDatabase) -> None:
        self._store = WithdrawalCompensationStore(db)

    # ------------------------------------------------------------ withdrawal
    def emergency_withdraw(
        self,
        payload: dict[str, Any] | WithdrawalRequest,
    ) -> WithdrawalEvent:
        request = (
            payload
            if isinstance(payload, WithdrawalRequest)
            else WithdrawalRequest.from_dict(payload)
        )
        return self._store.create_withdrawal(request)

    def get_withdrawal(self, withdrawal_id: str) -> WithdrawalEvent:
        event = self._store.get_withdrawal(withdrawal_id)
        if event is None:
            raise KeyError(f"Withdrawal event not found: {withdrawal_id}")
        return event

    def list_withdrawals(self) -> list[WithdrawalEvent]:
        return self._store.list_withdrawals()

    def get_active_withdrawal_for_contract(self, contract_id: str) -> WithdrawalEvent | None:
        return self._store.get_withdrawal_for_contract(contract_id)

    # ------------------------------------------------------------ snapshots
    def record_batch_snapshot(
        self,
        batch_id: str,
        contract_digest: str,
        target_schema_version: str,
        events: list[dict[str, Any]],
    ) -> None:
        self._store.save_batch_snapshot(
            batch_id=batch_id,
            contract_digest=contract_digest,
            target_schema_version=target_schema_version,
            events=events,
        )

    # ------------------------------------------------------------ delivery
    def acknowledge_frame_delivery(self, batch_id: str, event_id: str) -> None:
        self._store.mark_frame_delivered(batch_id, event_id)

    def acknowledge_batch_delivery(self, batch_id: str, event_ids: list[str]) -> None:
        for event_id in event_ids:
            self._store.mark_frame_delivered(batch_id, event_id)

    # ------------------------------------------------------------ compensation
    def compensate_batch(
        self,
        withdrawal_id: str,
        batch_id: str,
        reprocess_runner: Any,
    ) -> CompensationBatchReport:
        return self._store.compensate_batch(withdrawal_id, batch_id, reprocess_runner)

    def compensate_all_tainted(
        self,
        withdrawal_id: str,
        reprocess_runner: Any,
    ) -> list[CompensationBatchReport]:
        return self._store.compensate_all_tainted(withdrawal_id, reprocess_runner)

    def list_compensation_entries(
        self,
        withdrawal_id: str | None = None,
        batch_id: str | None = None,
    ) -> list[CompensationEntry]:
        return self._store.list_compensation_entries(withdrawal_id=withdrawal_id, batch_id=batch_id)
