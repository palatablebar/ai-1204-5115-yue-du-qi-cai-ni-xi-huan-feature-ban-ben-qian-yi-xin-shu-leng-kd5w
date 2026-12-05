"""Unit tests for M6 feature_digest_cache covering ."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from book_rec_features.catalog_version_shim.contracts import ActiveViewState
from book_rec_features.core.reading_wal_db import ReadingWalDB
from book_rec_features.feature_digest_cache import (
    CacheDisposition,
    DigestCacheConfig,
    FeatureCacheKeySpec,
    FeatureDigestCacheService,
    FeatureGraphCycleError,
)
from book_rec_features.genre_oof_encoder.contracts import OofFitSummary


def _make_view(view_id: str, schema_digest: str, encoder_digest: str = "enc_a") -> ActiveViewState:
    return ActiveViewState(
        active_view_id=view_id,
        schema_version=2 if view_id.endswith("v2") else 3,
        revision_no=1,
        schema_digest=schema_digest,
        encoder_digest=encoder_digest,
        committed_at_ts=1776686400.0,
        feature_names=("short_decay_minutes", "genre_oof_ctr"),
    )


def _make_summary(view_id: str, schema_digest: str, encoder_digest: str) -> OofFitSummary:
    return OofFitSummary(
        view_id=view_id,
        schema_digest=schema_digest,
        encoder_digest=encoder_digest,
        train_count=10,
        excluded_future_count=0,
        cutoff_ts=None,
        global_prior=0.2,
    )


class TestFeatureDigestCache(unittest.TestCase):
    """Verify DAG cycle detection and version/config digest cache invalidation."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test_digest_cache_")
        self.db = ReadingWalDB(Path(self._tmp.name) / "cache.db")
        self.svc = FeatureDigestCacheService(self.db, DigestCacheConfig(ttl_seconds=600.0))

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_dag_cycle_detection_rejects_cycle_with_path(self) -> None:
        """Cyclic feature derivation graph raises FeatureGraphCycleError with cycle path."""
        cyclic = {
            "slice_loader": ["oof_encoder"],
            "oof_encoder": ["cold_fallback"],
            "cold_fallback": ["slice_loader"],
        }
        with self.assertRaises(FeatureGraphCycleError) as ctx:
            self.svc.verify_feature_dag(cyclic)
        self.assertGreaterEqual(len(ctx.exception.cycle_path), 4)
        self.assertEqual(ctx.exception.cycle_path[0], ctx.exception.cycle_path[-1])

    def test_valid_dag_returns_topological_order(self) -> None:
        """Acyclic derivation graph returns deterministic dependency-first topological order."""
        dag = {
            "ledger": ["cache", "fallback"],
            "cache": ["encoder", "catalog"],
            "fallback": ["catalog"],
            "encoder": ["catalog"],
            "catalog": [],
        }
        order = self.svc.verify_feature_dag(dag)
        self.assertLess(order.index("catalog"), order.index("encoder"))
        self.assertLess(order.index("encoder"), order.index("cache"))
        self.assertLess(order.index("cache"), order.index("ledger"))

    def test_cache_hit_when_all_digests_match(self) -> None:
        """Exact match across view, schema, encoder, policy, and upstream digests yields HIT."""
        view = _make_view("fv_v2", "sch_v2", "enc_1")
        summary = _make_summary("fv_v2", "sch_v2", "enc_1")
        key = self.svc.build_key_spec("rd_1", "bk_1", view, summary, "pol_1", "up_1")

        miss = self.svc.lookup(key, now_ts=1000.0)
        self.assertEqual(miss.disposition, CacheDisposition.MISS_COLD)
        self.assertTrue(miss.recompute_required)

        self.svc.store(key, {"raw_features": {"short_decay_minutes": 12.5}}, now_ts=1000.0)
        hit = self.svc.lookup(key, now_ts=1050.0)
        self.assertEqual(hit.disposition, CacheDisposition.HIT)
        self.assertFalse(hit.recompute_required)
        self.assertIsNotNone(hit.payload)

    def test_cross_view_lookup_keeps_other_views_cache(self) -> None:
        """A specified-view lookup never sweeps entries belonging to another coexisting view."""
        k_v2 = FeatureCacheKeySpec("rd_1", "bk_1", "fv_v2", "sch_v2", "enc_1", "pol_1", "up_1")
        self.svc.store(k_v2, {"raw_features": {"v": 2}}, now_ts=1000.0)

        k_v3 = FeatureCacheKeySpec("rd_1", "bk_1", "fv_v3", "sch_v3", "enc_1", "pol_1", "up_1")
        res = self.svc.lookup(k_v3, now_ts=1010.0)
        # v3 has no own lineage entry yet -> cold miss; the v2 row must survive.
        self.assertEqual(res.disposition, CacheDisposition.MISS_COLD)
        self.assertTrue(res.recompute_required)
        self.assertIsNone(res.payload)

        v2_hit = self.svc.lookup(k_v2, now_ts=1011.0)
        self.assertEqual(v2_hit.disposition, CacheDisposition.HIT)
        self.assertEqual(v2_hit.payload, {"raw_features": {"v": 2}})
        self.assertEqual(self.svc.count_entries_by_view(), {"fv_v2": 1})

    def test_same_view_schema_drift_evicts_and_forces_recompute(self) -> None:
        """Schema digest drift WITHIN one view lineage returns EVICTED_VERSION_DRIFT."""
        k_old = FeatureCacheKeySpec("rd_1", "bk_1", "fv_v2", "sch_v2", "enc_1", "pol_1", "up_1")
        self.svc.store(k_old, {"raw_features": {"v": 2}}, now_ts=1000.0)

        k_new = FeatureCacheKeySpec("rd_1", "bk_1", "fv_v2", "sch_v2_rev2", "enc_1", "pol_1", "up_1")
        res = self.svc.lookup(k_new, now_ts=1010.0)
        self.assertEqual(res.disposition, CacheDisposition.EVICTED_VERSION_DRIFT)
        self.assertTrue(res.recompute_required)
        self.assertIsNone(res.payload)
        self.assertEqual(self.svc.count_entries_by_view(), {})

    def test_view_scoped_reconcile_never_touches_other_views(self) -> None:
        """reconcile_request_view purges only drifted rows of the selected view."""
        k_v2_ok = FeatureCacheKeySpec("rd_1", "bk_1", "fv_v2", "sch_v2", "enc_v2", "pol", "up")
        k_v2_stale = FeatureCacheKeySpec("rd_2", "bk_1", "fv_v2", "sch_old", "enc_v2", "pol", "up")
        k_v3 = FeatureCacheKeySpec("rd_3", "bk_1", "fv_v3", "sch_v3", "enc_v3", "pol", "up")
        self.svc.store(k_v2_ok, {"i": 1}, now_ts=1000.0)
        self.svc.store(k_v2_stale, {"i": 2}, now_ts=1000.0)
        self.svc.store(k_v3, {"i": 3}, now_ts=1000.0)

        report = self.svc.reconcile_request_view(
            _make_view("fv_v2", "sch_v2", "enc_v2"), encoder_digest="enc_v2"
        )
        self.assertEqual(report.evicted_count, 1)
        self.assertEqual(report.remaining_entries, 2)
        self.assertEqual(self.svc.count_entries_by_view(), {"fv_v2": 1, "fv_v3": 1})

    def test_encoder_config_change_evicts_stale_cache(self) -> None:
        """Changing encoder hyperparameter digest triggers EVICTED_CONFIG_DRIFT."""
        k_old = FeatureCacheKeySpec("rd_2", "bk_9", "fv_v2", "sch_v2", "enc_old", "pol_1", "up_1")
        self.svc.store(k_old, {"raw_features": {"genre_oof_ctr": 0.31}}, now_ts=1000.0)

        k_new = FeatureCacheKeySpec("rd_2", "bk_9", "fv_v2", "sch_v2", "enc_new", "pol_1", "up_1")
        res = self.svc.lookup(k_new, now_ts=1005.0)
        self.assertEqual(res.disposition, CacheDisposition.EVICTED_CONFIG_DRIFT)
        self.assertTrue(res.recompute_required)

    def test_ttl_expiration_evicts_entry(self) -> None:
        """Expired cache entry returns EVICTED_TTL_EXPIRED and requires recomputation."""
        key = FeatureCacheKeySpec("rd_3", "bk_7", "fv_v2", "sch_v2", "enc_1", "pol_1", "up_1")
        self.svc.store(key, {"raw_features": {"x": 1.0}}, now_ts=1000.0)
        expired = self.svc.lookup(key, now_ts=2000.0)
        self.assertEqual(expired.disposition, CacheDisposition.EVICTED_TTL_EXPIRED)
        self.assertTrue(expired.recompute_required)

    def test_synchronize_with_view_purges_all_stale_entries(self) -> None:
        """Bulk synchronize_with_view evicts every SQLite WAL row from previous view."""
        for idx in range(3):
            k = FeatureCacheKeySpec(f"rd_{idx}", "bk_1", "fv_v2", "sch_v2", "enc_v2", "pol", "up")
            self.svc.store(k, {"raw_features": {"i": idx}}, now_ts=1000.0)

        new_view = _make_view("fv_v3", "sch_v3", "enc_v3")
        eviction = self.svc.synchronize_with_view(new_view, encoder_digest="enc_v3")
        self.assertEqual(eviction.evicted_count, 3)
        self.assertEqual(eviction.remaining_entries, 0)


if __name__ == "__main__":
    unittest.main()
