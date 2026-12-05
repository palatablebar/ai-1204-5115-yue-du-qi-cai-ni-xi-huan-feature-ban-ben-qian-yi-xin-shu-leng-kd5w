"""Provenance ledger WAL persistence, conservation audit, and atomic JSON report export."""

from __future__ import annotations

import json
import math
from pathlib import Path
import time
from typing import Any, Sequence

from book_rec_features.catalog_version_shim.contracts import ActiveViewState
from book_rec_features.cold_title_fallback.contracts import FallbackTier
from book_rec_features.core.reading_wal_db import ReadingWalDB, atomic_write_json, canonical_digest
from book_rec_features.feature_digest_cache.contracts import CacheDisposition
from book_rec_features.reader_slice_loader.contracts import ShelfStatus
from book_rec_features.reading_feat_ledger.contracts import (
    ConservationAudit,
    LedgerExportSummary,
    RankingFeaturePackage,
)


def audit_package_conservation(
    batch_id: str,
    packages: Sequence[RankingFeaturePackage],
    active_view: ActiveViewState,
) -> ConservationAudit:
    """Verify count conservation, vector dimension alignment, digest integrity, and finiteness."""
    expected_dim = len(active_view.feature_names)
    total = len(packages)
    cache_hits = 0
    cache_recomputed = 0
    warm_served = 0
    cold_fallback = 0
    ood_rejected = 0
    degraded_shards = 0
    empty_or_zero_pos = 0
    non_finite_count = 0
    dim_mismatch = 0
    anomalies: list[str] = []

    for pkg in packages:
        if pkg.cache_disposition == CacheDisposition.HIT:
            cache_hits += 1
        else:
            cache_recomputed += 1

        if pkg.ood_rejected or pkg.fallback_tier == FallbackTier.OOD_REJECTED:
            ood_rejected += 1
        elif pkg.fallback_tier == FallbackTier.WARM_OBSERVED:
            warm_served += 1
        else:
            cold_fallback += 1

        if pkg.stale_flags:
            degraded_shards += 1
        if pkg.shelf_status in (ShelfStatus.EMPTY_SHELF, ShelfStatus.ZERO_POSITIVE_READS):
            empty_or_zero_pos += 1

        if expected_dim > 0 and len(pkg.feature_vector) != expected_dim:
            dim_mismatch += 1
            anomalies.append(
                f"dim_mismatch:{pkg.reader_id}:{pkg.book_id}:{len(pkg.feature_vector)}!={expected_dim}"
            )
        if pkg.view_id != active_view.active_view_id or pkg.schema_digest != active_view.schema_digest:
            anomalies.append(f"view_drift:{pkg.reader_id}:{pkg.book_id}:{pkg.view_id}")

        for val in pkg.feature_vector:
            if not math.isfinite(val):
                non_finite_count += 1
                anomalies.append(f"non_finite:{pkg.reader_id}:{pkg.book_id}")

        recomputed_digest = canonical_digest(list(pkg.feature_vector))
        if recomputed_digest != pkg.feature_vector_digest:
            anomalies.append(f"digest_mismatch:{pkg.reader_id}:{pkg.book_id}")

    if cache_hits + cache_recomputed != total:
        anomalies.append("cache_partition_conservation_failed")
    if warm_served + cold_fallback + ood_rejected != total:
        anomalies.append("fallback_partition_conservation_failed")

    passed = (
        non_finite_count == 0
        and dim_mismatch == 0
        and not anomalies
    )
    return ConservationAudit(
        batch_id=batch_id,
        passed=passed,
        total_packages=total,
        cache_hits=cache_hits,
        cache_recomputed=cache_recomputed,
        warm_served=warm_served,
        cold_fallback=cold_fallback,
        ood_rejected=ood_rejected,
        degraded_shard_count=degraded_shards,
        empty_or_zero_pos_count=empty_or_zero_pos,
        non_finite_values_found=non_finite_count,
        dim_mismatch_count=dim_mismatch,
        anomalies=tuple(anomalies),
    )


class ProvenanceLedgerEngine:
    """Persists feature package provenance to SQLite WAL and writes atomic JSON reports."""

    def __init__(self, db: ReadingWalDB) -> None:
        self.db = db

    def record_batch(
        self,
        batch_id: str,
        packages: Sequence[RankingFeaturePackage],
        active_view: ActiveViewState,
        encoder_digest: str,
        report_path: str | Path | None = None,
        now_ts: float | None = None,
    ) -> LedgerExportSummary:
        """Audit conservation, write provenance ledger rows in one WAL txn, and optionally export JSON."""
        now = float(now_ts) if now_ts is not None else time.time()
        audit = audit_package_conservation(batch_id, packages, active_view)

        with self.db.transaction() as conn:
            for idx, pkg in enumerate(packages):
                ledger_id = canonical_digest(
                    {
                        "batch_id": batch_id,
                        "idx": idx,
                        "reader_id": pkg.reader_id,
                        "book_id": pkg.book_id,
                        "view_id": pkg.view_id,
                        "vector_digest": pkg.feature_vector_digest,
                    },
                    length=28,
                )
                conn.execute(
                    """
                    INSERT OR REPLACE INTO provenance_ledger (
                        ledger_id, batch_id, reader_id, book_id, view_id,
                        schema_version, schema_digest, encoder_digest,
                        cache_disposition, fallback_tier, ood_rejected,
                        stale_flags_json, feature_dim, feature_vector_digest, recorded_at_ts
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        ledger_id,
                        batch_id,
                        pkg.reader_id,
                        pkg.book_id,
                        pkg.view_id,
                        pkg.schema_version,
                        pkg.schema_digest,
                        pkg.encoder_digest,
                        pkg.cache_disposition.value,
                        pkg.fallback_tier.value,
                        1 if pkg.ood_rejected else 0,
                        json.dumps(list(pkg.stale_flags), ensure_ascii=False),
                        len(pkg.feature_vector),
                        pkg.feature_vector_digest,
                        now,
                    ),
                )

        exported_path_str: str | None = None
        if report_path is not None:
            payload = {
                "batch_id": batch_id,
                "recorded_at_ts": now,
                "active_view": active_view.to_dict(),
                "encoder_digest": encoder_digest,
                "conservation_audit": audit.to_dict(),
                "packages": [pkg.to_dict() for pkg in packages],
            }
            written = atomic_write_json(report_path, payload)
            exported_path_str = str(written)

        return LedgerExportSummary(
            batch_id=batch_id,
            active_view_id=active_view.active_view_id,
            schema_version=active_view.schema_version,
            schema_digest=active_view.schema_digest,
            encoder_digest=encoder_digest,
            persisted_rows=len(packages),
            report_path=exported_path_str,
            conservation_audit=audit,
        )

    def fetch_batch_rows(self, batch_id: str) -> list[dict[str, Any]]:
        """Query persisted provenance ledger rows for a batch_id."""
        with self.db.readonly() as conn:
            rows = conn.execute(
                """
                SELECT ledger_id, batch_id, reader_id, book_id, view_id, schema_version,
                       schema_digest, encoder_digest, cache_disposition, fallback_tier,
                       ood_rejected, stale_flags_json, feature_dim, feature_vector_digest,
                       recorded_at_ts
                FROM provenance_ledger
                WHERE batch_id = ?
                ORDER BY reader_id ASC, book_id ASC;
                """,
                (batch_id,),
            ).fetchall()
        result: list[dict[str, Any]] = []
        for row in rows:
            result.append(
                {
                    "ledger_id": str(row["ledger_id"]),
                    "batch_id": str(row["batch_id"]),
                    "reader_id": str(row["reader_id"]),
                    "book_id": str(row["book_id"]),
                    "view_id": str(row["view_id"]),
                    "schema_version": int(row["schema_version"]),
                    "schema_digest": str(row["schema_digest"]),
                    "encoder_digest": str(row["encoder_digest"]),
                    "cache_disposition": str(row["cache_disposition"]),
                    "fallback_tier": str(row["fallback_tier"]),
                    "ood_rejected": bool(row["ood_rejected"]),
                    "stale_flags": json.loads(row["stale_flags_json"]),
                    "feature_dim": int(row["feature_dim"]),
                    "feature_vector_digest": str(row["feature_vector_digest"]),
                    "recorded_at_ts": float(row["recorded_at_ts"]),
                }
            )
        return result
