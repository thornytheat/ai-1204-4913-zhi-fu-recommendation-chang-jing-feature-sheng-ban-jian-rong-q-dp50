"""Hierarchical fallback imputer and empty-positive bucket metric facade."""

from .contracts import (
    BucketMetricReport,
    FallbackDecision,
    ImputedFeatureRecord,
    TierProfile,
)
from .service import TierFallbackImputerService

__all__ = [
    "BucketMetricReport",
    "FallbackDecision",
    "ImputedFeatureRecord",
    "TierFallbackImputerService",
    "TierProfile",
]
