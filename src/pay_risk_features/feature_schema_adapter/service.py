"""Service facade coordinating contract lookup and cross-version feature adaptation."""

from __future__ import annotations

from typing import Any

from pay_risk_features.contract_version_store.contracts import ContractRecord
from pay_risk_features.contract_version_store.service import ContractVersionStoreService

from .contracts import AdaptedFeatureRecord, AdapterCacheStats, RawCheckoutEvent
from .operator_mapper import FeatureOperatorMapper


class FeatureSchemaAdapterService:
    """Adapts heterogeneous schema version checkout events to the active target schema."""

    def __init__(
        self,
        contract_service: ContractVersionStoreService,
        policy: dict[str, Any],
    ) -> None:
        self._contract_service = contract_service
        self._policy = dict(policy)
        self._mapper = FeatureOperatorMapper(self._policy)

    def refresh_policy(self, new_policy: dict[str, Any]) -> None:
        """Apply updated policy parameters and trigger digest-driven cache invalidation."""
        self._policy = dict(new_policy)
        self._mapper.update_policy(self._policy)

    def target_schema_version(self) -> str:
        return str(self._policy.get("target_schema_version", "v2.0"))

    def resolve_source_contract(self, event: RawCheckoutEvent) -> ContractRecord:
        try:
            return self._contract_service.get_contract_by_version(event.schema_version)
        except KeyError:
            return self._contract_service.resolve_active_contract(event.request_ts)

    def adapt_event(
        self,
        raw_event: dict[str, Any] | RawCheckoutEvent,
        target_version: str | None = None,
    ) -> AdaptedFeatureRecord:
        event = (
            raw_event
            if isinstance(raw_event, RawCheckoutEvent)
            else RawCheckoutEvent.from_dict(raw_event)
        )
        source_contract = self.resolve_source_contract(event)
        resolved_target = target_version or self.target_schema_version()
        plan = self._mapper.get_or_compile_plan(source_contract, resolved_target)
        return self._mapper.apply_plan(event, source_contract, plan)

    def adapt_batch(
        self,
        raw_events: list[dict[str, Any] | RawCheckoutEvent],
        target_version: str | None = None,
    ) -> list[AdaptedFeatureRecord]:
        return [self.adapt_event(item, target_version=target_version) for item in raw_events]

    def cache_stats(self) -> AdapterCacheStats:
        return self._mapper.cache_stats()
