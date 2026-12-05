"""Public facade for M5 stale reading shard freshness fence and degradation flag injector."""

from __future__ import annotations

from book_rec_features.stale_shard_fence.contracts import (
    ShardFreshnessReport,
    ShardFreshnessStatus,
    StaleFenceConfig,
)
from book_rec_features.stale_shard_fence.service import StaleShardFenceService

__all__ = [
    "ShardFreshnessReport",
    "ShardFreshnessStatus",
    "StaleFenceConfig",
    "StaleShardFenceService",
]
