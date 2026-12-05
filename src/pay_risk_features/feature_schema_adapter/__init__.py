"""Cross-version feature schema adapter public facade."""

from .contracts import (
    AdaptedFeatureRecord,
    AdapterCacheStats,
    CompiledMappingPlan,
    RawCheckoutEvent,
)
from .service import FeatureSchemaAdapterService

__all__ = [
    "AdaptedFeatureRecord",
    "AdapterCacheStats",
    "CompiledMappingPlan",
    "FeatureSchemaAdapterService",
    "RawCheckoutEvent",
]
