"""Unit tests for M5 stale_shard_fence freshness evaluation and degradation injection."""

from __future__ import annotations

import unittest

from book_rec_features.catalog_version_shim.contracts import ActiveViewState
from book_rec_features.reader_slice_loader.contracts import ReaderShelfSlice
from book_rec_features.stale_shard_fence import (
    ShardFreshnessStatus,
    StaleFenceConfig,
    StaleShardFenceService,
)


def _active_view() -> ActiveViewState:
    return ActiveViewState(
        active_view_id="fv_reader_rank_v2",
        schema_version=2,
        revision_no=1,
        schema_digest="dig_v2",
        encoder_digest="enc_v2",
        committed_at_ts=1776686400.0,
        feature_names=("short_decay_minutes", "long_decay_minutes", "freshness_weight"),
    )


class TestStaleShardFence(unittest.TestCase):
    """Verify freshness fences, clock skew anomalies, watermark inversion, and damping."""

    def setUp(self) -> None:
        self.req_ts = "2026-04-20T12:00:00Z"
        self.svc = StaleShardFenceService(StaleFenceConfig())

    def test_fresh_shards_have_weight_one_and_no_flags(self) -> None:
        """Within-SLA short and long shards report FRESH with weight 1.0 and empty flags."""
        shelf = ReaderShelfSlice(
            reader_id="rd_fresh",
            short_events=(),
            long_events=(),
            short_shard_ts="2026-04-20T11:50:00Z",
            long_shard_ts="2026-04-20T04:00:00Z",
        )
        rep = self.svc.inspect_reader(shelf, self.req_ts, _active_view())
        self.assertEqual(rep.status, ShardFreshnessStatus.FRESH)
        self.assertFalse(rep.is_degraded)
        self.assertEqual(rep.freshness_weight, 1.0)
        self.assertEqual(rep.shard_degraded_flag, 0.0)
        self.assertEqual(rep.fallback_flags, ())

    def test_stale_short_shard_degrades_short_weight_and_flags(self) -> None:
        """Expired short-term shard injects STALE_SHORT_SHARD and damps short_decay_minutes."""
        shelf = ReaderShelfSlice(
            reader_id="rd_stale_short",
            short_events=(),
            long_events=(),
            short_shard_ts="2026-04-20T08:00:00Z",
            long_shard_ts="2026-04-20T04:00:00Z",
        )
        rep = self.svc.inspect_reader(shelf, self.req_ts, _active_view())
        self.assertEqual(rep.status, ShardFreshnessStatus.DEGRADED_SHORT)
        self.assertIn("STALE_SHORT_SHARD", rep.fallback_flags)
        self.assertIn("TTL_EXPIRED_FALLBACK", rep.fallback_flags)
        self.assertLess(rep.freshness_weight, 1.0)
        self.assertEqual(rep.shard_degraded_flag, 1.0)

        damped = self.svc.apply_degradation(
            {"short_decay_minutes": 40.0, "long_decay_minutes": 100.0},
            rep,
        )
        self.assertAlmostEqual(damped["short_decay_minutes"], 10.0)
        self.assertAlmostEqual(damped["long_decay_minutes"], 100.0)

    def test_stale_both_shards_detected(self) -> None:
        """Both short and long shards past SLA trigger DEGRADED_BOTH and damp both features."""
        shelf = ReaderShelfSlice(
            reader_id="rd_stale_both",
            short_events=(),
            long_events=(),
            short_shard_ts="2026-04-19T12:00:00Z",
            long_shard_ts="2026-04-17T00:00:00Z",
        )
        rep = self.svc.inspect_reader(shelf, self.req_ts, _active_view())
        self.assertEqual(rep.status, ShardFreshnessStatus.DEGRADED_BOTH)
        self.assertIn("STALE_SHORT_SHARD", rep.fallback_flags)
        self.assertIn("STALE_LONG_SHARD", rep.fallback_flags)
        damped = self.svc.apply_degradation(
            {"short_decay_minutes": 40.0, "long_decay_minutes": 100.0},
            rep,
        )
        self.assertAlmostEqual(damped["short_decay_minutes"], 10.0)
        self.assertAlmostEqual(damped["long_decay_minutes"], 55.0)

    def test_watermark_inversion_short_older_than_long(self) -> None:
        """Short shard older than long snapshot triggers SHARD_WATERMARK_INVERSION."""
        shelf = ReaderShelfSlice(
            reader_id="rd_inv",
            short_events=(),
            long_events=(),
            short_shard_ts="2026-04-20T09:00:00Z",
            long_shard_ts="2026-04-20T11:30:00Z",
        )
        rep = self.svc.inspect_reader(shelf, self.req_ts, _active_view())
        self.assertTrue(rep.watermark_inverted)
        self.assertIn("SHARD_WATERMARK_INVERSION", rep.fallback_flags)
        self.assertEqual(rep.shard_degraded_flag, 1.0)

    def test_future_clock_skew_anomaly_flagged(self) -> None:
        """Shard timestamp far ahead of request_ts triggers CLOCK_SKEW_ANOMALY."""
        shelf = ReaderShelfSlice(
            reader_id="rd_skew",
            short_events=(),
            long_events=(),
            short_shard_ts="2026-04-20T12:25:00Z",
            long_shard_ts="2026-04-20T06:00:00Z",
        )
        rep = self.svc.inspect_reader(shelf, self.req_ts, _active_view())
        self.assertEqual(rep.status, ShardFreshnessStatus.CLOCK_SKEW_ANOMALY)
        self.assertIn("SHORT_CLOCK_SKEW_FUTURE", rep.fallback_flags)

    def test_missing_watermark_handled_gracefully(self) -> None:
        """Missing or blank watermark timestamps degrade safely to MISSING_WATERMARK."""
        shelf = ReaderShelfSlice(
            reader_id="rd_missing",
            short_events=(),
            long_events=(),
            short_shard_ts="",
            long_shard_ts="not-a-timestamp",
        )
        rep = self.svc.inspect_reader(shelf, self.req_ts, _active_view())
        self.assertEqual(rep.status, ShardFreshnessStatus.MISSING_WATERMARK)
        self.assertIn("MISSING_SHORT_WATERMARK", rep.fallback_flags)
        self.assertIn("MISSING_LONG_WATERMARK", rep.fallback_flags)
        self.assertIsNone(rep.short_lag_sec)
        self.assertIsNone(rep.long_lag_sec)

    def test_batch_summary_counts_match(self) -> None:
        """summarize_batch returns exact fresh/degraded/inversion totals."""
        shelves = [
            ReaderShelfSlice("r1", (), (), "2026-04-20T11:55:00Z", "2026-04-20T03:00:00Z"),
            ReaderShelfSlice("r2", (), (), "2026-04-20T09:00:00Z", "2026-04-20T11:40:00Z"),
        ]
        reports = self.svc.inspect_batch(shelves, self.req_ts, _active_view())
        summary = self.svc.summarize_batch(reports)
        self.assertEqual(summary["total_readers"], 2)
        self.assertEqual(summary["fresh_readers"], 1)
        self.assertEqual(summary["degraded_readers"], 1)
        self.assertEqual(summary["watermark_inversions"], 1)


if __name__ == "__main__":
    unittest.main()
