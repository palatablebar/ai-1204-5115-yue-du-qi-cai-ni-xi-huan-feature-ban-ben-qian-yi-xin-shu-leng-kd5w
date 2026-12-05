"""Data contracts for ranking feature packages, provenance ledger, and conservation audits."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from book_rec_features.cold_title_fallback.contracts import FallbackTier
from book_rec_features.feature_digest_cache.contracts import CacheDisposition
from book_rec_features.reader_slice_loader.contracts import ShelfStatus


@dataclass(frozen=True)
class RankingFeaturePackage:
    """Final version-verified, cold-fallback-aware feature package ready for ranking."""

    batch_id: str
    reader_id: str
    book_id: str
    view_id: str
    schema_version: int
    schema_digest: str
    encoder_digest: str
    cache_disposition: CacheDisposition
    fallback_tier: FallbackTier
    ood_rejected: bool
    stale_flags: tuple[str, ...]
    shelf_status: ShelfStatus
    feature_names: tuple[str, ...]
    feature_vector: tuple[float, ...]
    feature_map: dict[str, float]
    feature_vector_digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "reader_id": self.reader_id,
            "book_id": self.book_id,
            "view_id": self.view_id,
            "schema_version": self.schema_version,
            "schema_digest": self.schema_digest,
            "encoder_digest": self.encoder_digest,
            "cache_disposition": self.cache_disposition.value,
            "fallback_tier": self.fallback_tier.value,
            "ood_rejected": self.ood_rejected,
            "stale_flags": list(self.stale_flags),
            "shelf_status": self.shelf_status.value,
            "feature_names": list(self.feature_names),
            "feature_vector": list(self.feature_vector),
            "feature_map": dict(self.feature_map),
            "feature_vector_digest": self.feature_vector_digest,
        }


@dataclass(frozen=True)
class ConservationAudit:
    """Accounting and numerical integrity check over a batch of feature packages."""

    batch_id: str
    passed: bool
    total_packages: int
    cache_hits: int
    cache_recomputed: int
    warm_served: int
    cold_fallback: int
    ood_rejected: int
    degraded_shard_count: int
    empty_or_zero_pos_count: int
    non_finite_values_found: int
    dim_mismatch_count: int
    anomalies: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "passed": self.passed,
            "total_packages": self.total_packages,
            "cache_hits": self.cache_hits,
            "cache_recomputed": self.cache_recomputed,
            "warm_served": self.warm_served,
            "cold_fallback": self.cold_fallback,
            "ood_rejected": self.ood_rejected,
            "degraded_shard_count": self.degraded_shard_count,
            "empty_or_zero_pos_count": self.empty_or_zero_pos_count,
            "non_finite_values_found": self.non_finite_values_found,
            "dim_mismatch_count": self.dim_mismatch_count,
            "anomalies": list(self.anomalies),
        }


@dataclass(frozen=True)
class LedgerExportSummary:
    """Summary returned after persisting provenance rows and writing atomic JSON report."""

    batch_id: str
    active_view_id: str
    schema_version: int
    schema_digest: str
    encoder_digest: str
    persisted_rows: int
    report_path: str | None
    conservation_audit: ConservationAudit

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "active_view_id": self.active_view_id,
            "schema_version": self.schema_version,
            "schema_digest": self.schema_digest,
            "encoder_digest": self.encoder_digest,
            "persisted_rows": self.persisted_rows,
            "report_path": self.report_path,
            "conservation_audit": self.conservation_audit.to_dict(),
        }
