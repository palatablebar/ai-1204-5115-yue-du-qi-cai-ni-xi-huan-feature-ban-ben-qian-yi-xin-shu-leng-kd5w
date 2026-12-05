"""Public service facade for building ranking feature packages and writing provenance ledgers."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Sequence

from book_rec_features.catalog_version_shim.contracts import ActiveViewState, MigrationOutcome
from book_rec_features.cold_title_fallback.contracts import FallbackDecision
from book_rec_features.core.reading_wal_db import ReadingWalDB, canonical_digest
from book_rec_features.feature_digest_cache.contracts import CacheDisposition
from book_rec_features.reader_slice_loader.contracts import ShelfStatus
from book_rec_features.reading_feat_ledger.contracts import (
    ConservationAudit,
    LedgerExportSummary,
    RankingFeaturePackage,
)
from book_rec_features.reading_feat_ledger.provenance_audit import (
    ProvenanceLedgerEngine,
    audit_package_conservation,
)
from book_rec_features.stale_shard_fence.contracts import ShardFreshnessReport


class ReadingFeatLedgerService:
    """Assembles final feature packages, validates conservation, and writes WAL audit trails."""

    def __init__(self, db: ReadingWalDB) -> None:
        self._engine = ProvenanceLedgerEngine(db)

    def build_package(
        self,
        batch_id: str,
        reader_id: str,
        book_id: str,
        active_view: ActiveViewState,
        encoder_digest: str,
        cache_disposition: CacheDisposition,
        fallback_decision: FallbackDecision,
        freshness_report: ShardFreshnessReport,
        shelf_status: ShelfStatus,
        migrated: MigrationOutcome,
    ) -> RankingFeaturePackage:
        """Assemble an immutable RankingFeaturePackage with deterministic vector digest."""
        vector_digest = canonical_digest(list(migrated.ordered_vector))
        return RankingFeaturePackage(
            batch_id=batch_id,
            reader_id=reader_id,
            book_id=book_id,
            view_id=active_view.active_view_id,
            schema_version=active_view.schema_version,
            schema_digest=active_view.schema_digest,
            encoder_digest=encoder_digest,
            cache_disposition=cache_disposition,
            fallback_tier=fallback_decision.fallback_tier,
            ood_rejected=fallback_decision.ood_rejected,
            stale_flags=freshness_report.fallback_flags,
            shelf_status=shelf_status,
            feature_names=active_view.feature_names,
            feature_vector=migrated.ordered_vector,
            feature_map=migrated.migrated_features,
            feature_vector_digest=vector_digest,
        )

    def audit_batch(
        self,
        batch_id: str,
        packages: Sequence[RankingFeaturePackage],
        active_view: ActiveViewState,
    ) -> ConservationAudit:
        """Run dry-run conservation audit without persisting rows."""
        return audit_package_conservation(batch_id, packages, active_view)

    def record_and_export(
        self,
        batch_id: str,
        packages: Sequence[RankingFeaturePackage],
        active_view: ActiveViewState,
        encoder_digest: str,
        report_path: str | Path | None = None,
    ) -> LedgerExportSummary:
        """Persist provenance rows into SQLite WAL and optionally export atomic JSON report."""
        return self._engine.record_batch(
            batch_id=batch_id,
            packages=packages,
            active_view=active_view,
            encoder_digest=encoder_digest,
            report_path=report_path,
        )

    def query_batch(self, batch_id: str) -> list[dict[str, Any]]:
        """Retrieve persisted provenance records for a given batch_id."""
        return self._engine.fetch_batch_rows(batch_id)
