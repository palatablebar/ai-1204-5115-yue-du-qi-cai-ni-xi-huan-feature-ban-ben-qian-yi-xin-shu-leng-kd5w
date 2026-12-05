"""Public service facade for digest-keyed feature caching and version eviction."""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from book_rec_features.catalog_version_shim.contracts import ActiveViewState
from book_rec_features.core.reading_wal_db import ReadingWalDB
from book_rec_features.feature_digest_cache.contracts import (
    CacheLookupResult,
    DigestCacheConfig,
    EvictionReport,
    FeatureCacheKeySpec,
)
from book_rec_features.feature_digest_cache.digest_store import (
    FeatureDigestCacheEngine,
    validate_derivation_dag,
)
from book_rec_features.genre_oof_encoder.contracts import OofFitSummary


class FeatureDigestCacheService:
    """Manages version-aware feature caching, stale eviction, and derivation DAG checks."""

    def __init__(self, db: ReadingWalDB, config: DigestCacheConfig | None = None) -> None:
        self.config = config or DigestCacheConfig()
        self._engine = FeatureDigestCacheEngine(db, self.config)

    def verify_feature_dag(self, dependency_graph: Mapping[str, Sequence[str]]) -> list[str]:
        """Validate derivation DAG and return deterministic topological execution order."""
        return validate_derivation_dag(dependency_graph)

    def build_key_spec(
        self,
        reader_id: str,
        book_id: str,
        active_view: ActiveViewState,
        encoder_summary: OofFitSummary,
        policy_digest: str,
        upstream_digest: str,
    ) -> FeatureCacheKeySpec:
        """Build a composite cache key from active view, encoder, policy, and slice digests."""
        return FeatureCacheKeySpec(
            reader_id=reader_id,
            book_id=book_id,
            view_id=active_view.active_view_id,
            schema_digest=active_view.schema_digest,
            encoder_digest=encoder_summary.encoder_digest,
            policy_digest=policy_digest,
            upstream_digest=upstream_digest,
        )

    def lookup(self, key_spec: FeatureCacheKeySpec, now_ts: float | None = None) -> CacheLookupResult:
        """Look up a feature package with automatic stale version/config invalidation."""
        return self._engine.lookup(key_spec, now_ts=now_ts)

    def store(
        self,
        key_spec: FeatureCacheKeySpec,
        payload: dict[str, Any],
        now_ts: float | None = None,
    ) -> str:
        """Persist a computed feature package into memory + SQLite WAL."""
        return self._engine.store(key_spec, payload, now_ts=now_ts)

    def synchronize_with_view(
        self,
        active_view: ActiveViewState,
        encoder_digest: str = "",
    ) -> EvictionReport:
        """Evict cached feature packages not aligned to the active view and encoder digest."""
        effective_enc = encoder_digest or active_view.encoder_digest
        return self._engine.evict_for_active_state(
            active_view_id=active_view.active_view_id,
            active_schema_digest=active_view.schema_digest,
            active_encoder_digest=effective_enc,
        )

    def reconcile_request_view(
        self,
        request_view: ActiveViewState,
        encoder_digest: str = "",
    ) -> EvictionReport:
        """Reconcile cache for a request-scoped view without touching other views' entries."""
        effective_enc = encoder_digest or request_view.encoder_digest
        return self._engine.evict_for_view_scope(
            view_id=request_view.active_view_id,
            schema_digest=request_view.schema_digest,
            encoder_digest=effective_enc,
        )

    def count_entries_by_view(self) -> dict[str, int]:
        """Return persisted cache entry counts grouped by view_id."""
        return self._engine.count_entries_by_view()
