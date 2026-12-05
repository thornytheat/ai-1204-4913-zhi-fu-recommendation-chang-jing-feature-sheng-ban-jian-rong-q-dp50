"""Service facade for feature schema contract lifecycle and version resolution."""

from __future__ import annotations

from typing import Any

from pay_risk_features.core import SchemaWalDatabase

from .contracts import (
    ContractRecord,
    ContractRegistrationRequest,
    ContractUpdateRequest,
)
from .version_registry import ContractVersionRegistry


class ContractVersionStoreService:
    """High-level coordinator for contract registration, activation, and lookup."""

    def __init__(self, db: SchemaWalDatabase) -> None:
        self._registry = ContractVersionRegistry(db)

    def register_contract(self, payload: dict[str, Any] | ContractRegistrationRequest) -> ContractRecord:
        request = (
            payload
            if isinstance(payload, ContractRegistrationRequest)
            else ContractRegistrationRequest.from_dict(payload)
        )
        return self._registry.register(request)

    def bootstrap_contracts(self, payloads: list[dict[str, Any]]) -> list[ContractRecord]:
        """Idempotently load initial contract definitions when not already stored."""
        records: list[ContractRecord] = []
        for item in payloads:
            existing = self._registry.get_by_version(str(item["schema_version"]))
            if existing is not None:
                records.append(existing)
            else:
                records.append(self.register_contract(item))
        return records

    def update_contract(
        self,
        contract_id: str,
        expected_revision: int,
        *,
        effective_start_ts: str | None = None,
        effective_end_ts: str | None = None,
        status: str | None = None,
        feature_specs: list[dict[str, Any]] | None = None,
        mapping_rules: list[dict[str, Any]] | None = None,
    ) -> ContractRecord:
        req = ContractUpdateRequest(
            contract_id=contract_id,
            expected_revision=expected_revision,
            effective_start_ts=effective_start_ts,
            effective_end_ts=effective_end_ts,
            status=status,
            feature_specs=tuple(dict(item) for item in feature_specs) if feature_specs is not None else None,
            mapping_rules=tuple(dict(item) for item in mapping_rules) if mapping_rules is not None else None,
        )
        return self._registry.update_with_lock(req)

    def activate_contract(
        self,
        contract_id: str,
        expected_revision: int,
        effective_start_ts: str | None = None,
        effective_end_ts: str | None = None,
    ) -> ContractRecord:
        return self.update_contract(
            contract_id=contract_id,
            expected_revision=expected_revision,
            effective_start_ts=effective_start_ts,
            effective_end_ts=effective_end_ts,
            status="ACTIVE",
        )

    def retire_contract(self, contract_id: str, expected_revision: int) -> ContractRecord:
        return self.update_contract(
            contract_id=contract_id,
            expected_revision=expected_revision,
            status="RETIRED",
        )

    def get_contract_by_version(self, schema_version: str) -> ContractRecord:
        record = self._registry.get_by_version(schema_version)
        if record is None:
            raise KeyError(f"Schema contract version not found: {schema_version}")
        return record

    def get_contract_by_id(self, contract_id: str) -> ContractRecord:
        record = self._registry.get_by_id(contract_id)
        if record is None:
            raise KeyError(f"Schema contract id not found: {contract_id}")
        return record

    def resolve_active_contract(self, event_ts: str) -> ContractRecord:
        record = self._registry.resolve_active_for_timestamp(event_ts)
        if record is None:
            raise LookupError(f"No ACTIVE schema contract covers timestamp: {event_ts}")
        return record

    def list_contracts(self, status: str | None = None) -> list[ContractRecord]:
        return self._registry.list_contracts(status=status)

    def latest_active_contract(self) -> ContractRecord:
        active = self._registry.list_contracts(status="ACTIVE")
        if not active:
            raise LookupError("No ACTIVE schema contracts registered")
        return active[-1]
