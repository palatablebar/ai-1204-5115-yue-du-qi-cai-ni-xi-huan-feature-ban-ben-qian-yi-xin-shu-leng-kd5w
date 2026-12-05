"""Public facade for M6 view-version and encoder-digest keyed feature cache."""

from __future__ import annotations

from book_rec_features.feature_digest_cache.contracts import (
    CacheDisposition,
    CacheLookupResult,
    DigestCacheConfig,
    EvictionReport,
    FeatureCacheKeySpec,
    FeatureGraphCycleError,
)
from book_rec_features.feature_digest_cache.service import FeatureDigestCacheService

__all__ = [
    "CacheDisposition",
    "CacheLookupResult",
    "DigestCacheConfig",
    "EvictionReport",
    "FeatureCacheKeySpec",
    "FeatureDigestCacheService",
    "FeatureGraphCycleError",
]
