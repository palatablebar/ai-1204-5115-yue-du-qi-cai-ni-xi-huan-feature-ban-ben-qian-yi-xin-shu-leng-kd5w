"""Unit tests for M7 reading_feat_ledger provenance persistence and conservation audits."""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest

from book_rec_features.catalog_version_shim.contracts import ActiveViewState, MigrationOutcome
from book_rec_features.cold_title_fallback.contracts import FallbackDecision, FallbackTier
from book_rec_features.core.reading_wal_db import ReadingWalDB
from book_rec_features.feature_digest_cache.contracts import CacheDisposition
from book_rec_features.reader_slice_loader.contracts import ShelfStatus
from book_rec_features.reading_feat_ledger import (
    RankingFeaturePackage,
    ReadingFeatLedgerService,
)
from book_rec_features.stale_shard_fence.contracts import (
    ShardFreshnessReport,
    ShardFreshnessStatus,
)


def _view_v2() -> ActiveViewState:
    return ActiveViewState(
        active_view_id="fv_reader_rank_v2",
        schema_version=2,
        revision_no=2,
        schema_digest="sch_v2_dig",
        encoder_digest="enc_v2_dig",
        committed_at_ts=1776686400.0,
        feature_names=("short_decay_minutes", "long_decay_minutes", "cold_prior_score"),
    )


def _build_sample_pkg(
    svc: ReadingFeatLedgerService,
    batch_id: str,
    reader_id: str,
    book_id: str,
    cache_disp: CacheDisposition = CacheDisposition.MISS_COLD,
    tier: FallbackTier = FallbackTier.WARM_OBSERVED,
    ood: bool = False,
    stale_flags: tuple[str, ...] = (),
    shelf_status: ShelfStatus = ShelfStatus.ACTIVE_HISTORY,
) -> RankingFeaturePackage:
    view = _view_v2()
    migrated = MigrationOutcome(
        target_view_id=view.active_view_id,
        target_schema_digest=view.schema_digest,
        migrated_features={
            "short_decay_minutes": 18.5,
            "long_decay_minutes": 72.0,
            "cold_prior_score": 0.35,
        },
        ordered_vector=(18.5, 72.0, 0.35),
        applied_renames={},
        defaulted_fields=(),
        dropped_fields=(),
        warnings=(),
    )
    decision = FallbackDecision(
        reader_id=reader_id,
        book_id=book_id,
        view_id=view.active_view_id,
        schema_digest=view.schema_digest,
        fallback_tier=tier,
        cold_prior_score=0.35,
        raw_prob=0.55,
        calibrated_finish_prob=0.45,
        ood_rejected=ood,
        ood_energy_score=0.8 if not ood else 6.4,
        rejection_reasons=("OOD_DURATION_SPIKE",) if ood else (),
    )
    freshness = ShardFreshnessReport(
        reader_id=reader_id,
        view_id=view.active_view_id,
        status=ShardFreshnessStatus.DEGRADED_SHORT if stale_flags else ShardFreshnessStatus.FRESH,
        short_lag_sec=120.0,
        long_lag_sec=3600.0,
        freshness_weight=0.5 if stale_flags else 1.0,
        shard_degraded_flag=1.0 if stale_flags else 0.0,
        watermark_inverted=False,
        fallback_flags=stale_flags,
    )
    return svc.build_package(
        batch_id=batch_id,
        reader_id=reader_id,
        book_id=book_id,
        active_view=view,
        encoder_digest=view.encoder_digest,
        cache_disposition=cache_disp,
        fallback_decision=decision,
        freshness_report=freshness,
        shelf_status=shelf_status,
        migrated=migrated,
    )


class TestReadingFeatLedger(unittest.TestCase):
    """Verify WAL provenance persistence, conservation audits, and atomic JSON export."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test_feat_ledger_")
        self.db = ReadingWalDB(Path(self._tmp.name) / "ledger.db")
        self.svc = ReadingFeatLedgerService(self.db)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_record_and_query_provenance_rows_in_wal(self) -> None:
        """Persisted provenance rows round-trip faithfully from SQLite WAL."""
        pkgs = [
            _build_sample_pkg(self.svc, "b_01", "rd_1", "bk_1", CacheDisposition.HIT, FallbackTier.WARM_OBSERVED),
            _build_sample_pkg(self.svc, "b_01", "rd_2", "bk_2", CacheDisposition.MISS_COLD, FallbackTier.TIER2_GENRE_PRIOR),
        ]
        summary = self.svc.record_and_export("b_01", pkgs, _view_v2(), "enc_v2_dig")
        self.assertTrue(summary.conservation_audit.passed)
        self.assertEqual(summary.persisted_rows, 2)

        rows = self.svc.query_batch("b_01")
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["reader_id"], "rd_1")
        self.assertEqual(rows[1]["fallback_tier"], "TIER2_GENRE_PRIOR")

    def test_conservation_partition_invariants_exact(self) -> None:
        """Conservation audit verifies total == hits + recomputed == warm + cold + ood."""
        pkgs = [
            _build_sample_pkg(self.svc, "b_02", "r1", "k1", CacheDisposition.HIT, FallbackTier.WARM_OBSERVED),
            _build_sample_pkg(self.svc, "b_02", "r2", "k2", CacheDisposition.MISS_COLD, FallbackTier.TIER1_AUTHOR_GENRE_PRIOR),
            _build_sample_pkg(self.svc, "b_02", "r3", "k3", CacheDisposition.EVICTED_VERSION_DRIFT, FallbackTier.OOD_REJECTED, ood=True),
        ]
        audit = self.svc.audit_batch("b_02", pkgs, _view_v2())
        self.assertTrue(audit.passed)
        self.assertEqual(audit.total_packages, 3)
        self.assertEqual(audit.cache_hits + audit.cache_recomputed, 3)
        self.assertEqual(audit.warm_served + audit.cold_fallback + audit.ood_rejected, 3)

    def test_atomic_json_report_export(self) -> None:
        """Atomic JSON report writes valid UTF-8 JSON with no leftover .tmp files."""
        report_file = Path(self._tmp.name) / "reports" / "audit_b03.json"
        pkgs = [_build_sample_pkg(self.svc, "b_03", "r1", "k1")]
        summary = self.svc.record_and_export(
            "b_03", pkgs, _view_v2(), "enc_v2_dig", report_path=report_file
        )
        self.assertEqual(summary.report_path, str(report_file))
        self.assertTrue(report_file.is_file())
        parsed = json.loads(report_file.read_text(encoding="utf-8"))
        self.assertEqual(parsed["batch_id"], "b_03")
        self.assertTrue(parsed["conservation_audit"]["passed"])
        leftovers = list(report_file.parent.glob("*.tmp"))
        self.assertEqual(leftovers, [])

    def test_audit_detects_non_finite_feature_value(self) -> None:
        """Injecting NaN into a feature vector fails conservation audit."""
        base = _build_sample_pkg(self.svc, "b_04", "r1", "k1")
        bad = RankingFeaturePackage(
            **{**base.__dict__, "feature_vector": (18.5, float("nan"), 0.35)}
        )
        audit = self.svc.audit_batch("b_04", [bad], _view_v2())
        self.assertFalse(audit.passed)
        self.assertEqual(audit.non_finite_values_found, 1)

    def test_audit_detects_dimension_mismatch(self) -> None:
        """Vector dimension disagreeing with active_view fails conservation audit."""
        base = _build_sample_pkg(self.svc, "b_05", "r1", "k1")
        bad = RankingFeaturePackage(
            **{**base.__dict__, "feature_vector": (18.5, 72.0)}
        )
        audit = self.svc.audit_batch("b_05", [bad], _view_v2())
        self.assertFalse(audit.passed)
        self.assertEqual(audit.dim_mismatch_count, 1)

    def test_audit_detects_tampered_vector_digest(self) -> None:
        """Tampering with feature_vector_digest triggers digest_mismatch anomaly."""
        base = _build_sample_pkg(self.svc, "b_06", "r1", "k1")
        bad = RankingFeaturePackage(**{**base.__dict__, "feature_vector_digest": "deadbeef"})
        audit = self.svc.audit_batch("b_06", [bad], _view_v2())
        self.assertFalse(audit.passed)
        self.assertTrue(any("digest_mismatch" in a for a in audit.anomalies))

    def test_audit_counts_degraded_shards_and_empty_shelves(self) -> None:
        """Audit tracks degraded_shard_count and empty_or_zero_pos_count accurately."""
        pkgs = [
            _build_sample_pkg(
                self.svc,
                "b_07",
                "r1",
                "k1",
                stale_flags=("STALE_SHORT_SHARD",),
                shelf_status=ShelfStatus.EMPTY_SHELF,
            ),
        ]
        audit = self.svc.audit_batch("b_07", pkgs, _view_v2())
        self.assertTrue(audit.passed)
        self.assertEqual(audit.degraded_shard_count, 1)
        self.assertEqual(audit.empty_or_zero_pos_count, 1)


if __name__ == "__main__":
    unittest.main()
