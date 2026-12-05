"""Unit tests for M1 reader_slice_loader covering  and ."""

from __future__ import annotations

import math
import unittest

from book_rec_features.reader_slice_loader import (
    ReaderShelfSlice,
    ReaderSliceService,
    ReadingEvent,
    ShelfStatus,
    SliceAssemblyConfig,
)


def _make_event(
    book_id: str,
    genre: str,
    author_id: str,
    read_sec: float,
    completion: float,
    event_ts: str,
) -> ReadingEvent:
    return ReadingEvent(
        book_id=book_id,
        genre=genre,
        subgenre="general",
        author_id=author_id,
        read_sec=read_sec,
        pages_read=max(0, int(read_sec // 60)) if math.isfinite(read_sec) else 0,
        completion_ratio=completion,
        event_ts=event_ts,
    )


class TestReaderSliceLoader(unittest.TestCase):
    """Verify mixed-length batch invariance and empty/zero-positive semantics."""

    def setUp(self) -> None:
        self.ref_ts = "2026-04-20T12:00:00Z"
        self.svc = ReaderSliceService(SliceAssemblyConfig())

    def test_empty_shelf_safe_semantics(self) -> None:
        """Empty bookshelf returns EMPTY_SHELF with zero-safe finite ratios."""
        shelf = ReaderShelfSlice(
            reader_id="rd_empty",
            short_events=(),
            long_events=(),
            short_shard_ts=self.ref_ts,
            long_shard_ts=self.ref_ts,
        )
        feat = self.svc.assemble_one(shelf, self.ref_ts)
        self.assertEqual(feat.shelf_status, ShelfStatus.EMPTY_SHELF)
        self.assertTrue(feat.empty_bucket_flag)
        self.assertEqual(feat.short_decay_minutes, 0.0)
        self.assertEqual(feat.long_decay_minutes, 0.0)
        self.assertEqual(feat.completion_rate, 0.0)
        self.assertEqual(feat.short_to_long_ratio, 0.0)
        self.assertEqual(feat.positive_engagement_score, 0.0)
        self.assertEqual(feat.total_valid_events, 0)

    def test_zero_positive_reads_no_div_zero(self) -> None:
        """All-negative completion bucket returns ZERO_POSITIVE_READS without 0/0 crash."""
        shelf = ReaderShelfSlice(
            reader_id="rd_all_neg",
            short_events=(
                _make_event("b1", "mystery", "au1", 240.0, 0.05, "2026-04-20T10:00:00Z"),
                _make_event("b2", "scifi", "au2", 300.0, 0.12, "2026-04-19T14:00:00Z"),
            ),
            long_events=(
                _make_event("b3", "history", "au3", 600.0, 0.18, "2026-03-15T10:00:00Z"),
            ),
            short_shard_ts=self.ref_ts,
            long_shard_ts=self.ref_ts,
        )
        feat = self.svc.assemble_one(shelf, self.ref_ts)
        self.assertEqual(feat.shelf_status, ShelfStatus.ZERO_POSITIVE_READS)
        self.assertTrue(feat.empty_bucket_flag)
        self.assertEqual(feat.positive_read_count, 0)
        self.assertEqual(feat.total_valid_events, 3)
        self.assertEqual(feat.positive_engagement_score, 0.0)
        self.assertGreater(feat.completion_rate, 0.0)

    def test_batch_invariance_mixed_length_padding(self) -> None:
        """Mixed-length batch (0, 1, 8 events) strictly matches batch=1 single assembly."""
        s_empty = ReaderShelfSlice("u0", (), (), self.ref_ts, self.ref_ts)
        s_short = ReaderShelfSlice(
            "u1",
            short_events=(_make_event("b1", "scifi", "au1", 1800.0, 0.75, "2026-04-20T09:00:00Z"),),
            long_events=(),
            short_shard_ts=self.ref_ts,
            long_shard_ts=self.ref_ts,
        )
        s_long = ReaderShelfSlice(
            "u8",
            short_events=tuple(
                _make_event(f"bs_{i}", "fantasy", f"au_{i % 3}", 900.0 + i * 120.0, 0.5 + 0.05 * i, f"2026-04-{19 - i // 2:02d}T10:00:00Z")
                for i in range(4)
            ),
            long_events=tuple(
                _make_event(f"bl_{i}", "history", f"au_{i % 2}", 2400.0 + i * 300.0, 0.65, f"2026-03-{10 + i:02d}T12:00:00Z")
                for i in range(4)
            ),
            short_shard_ts=self.ref_ts,
            long_shard_ts=self.ref_ts,
        )
        check = self.svc.verify_batch_invariance([s_empty, s_short, s_long], self.ref_ts, atol=1e-9)
        self.assertTrue(check["invariant"])
        self.assertLessEqual(check["max_abs_diff"], 1e-9)
        self.assertEqual(check["batch_max_seq_len"], 8)

    def test_batch_report_empty_and_zero_positive_counters(self) -> None:
        """Batch report tracks empty_shelf_count and zero_positive_count accurately."""
        shelves = [
            ReaderShelfSlice("e1", (), (), self.ref_ts, self.ref_ts),
            ReaderShelfSlice(
                "z1",
                (_make_event("b1", "scifi", "a1", 180.0, 0.1, "2026-04-20T11:00:00Z"),),
                (),
                self.ref_ts,
                self.ref_ts,
            ),
            ReaderShelfSlice(
                "a1",
                (_make_event("b2", "scifi", "a1", 1200.0, 0.85, "2026-04-20T11:00:00Z"),),
                (),
                self.ref_ts,
                self.ref_ts,
            ),
        ]
        report = self.svc.assemble_batch(shelves, self.ref_ts)
        self.assertEqual(report.total_readers, 3)
        self.assertEqual(report.empty_shelf_count, 1)
        self.assertEqual(report.zero_positive_count, 1)

    def test_non_finite_and_out_of_window_events_clipped_safely(self) -> None:
        """Corrupted NaN durations, too-short events, and expired events are filtered cleanly."""
        shelf = ReaderShelfSlice(
            reader_id="rd_dirty",
            short_events=(
                _make_event("b_nan", "scifi", "a1", float("nan"), 0.8, "2026-04-20T11:00:00Z"),
                _make_event("b_tiny", "scifi", "a1", 2.0, 0.9, "2026-04-20T11:00:00Z"),
                _make_event("b_old", "scifi", "a1", 1200.0, 0.9, "2025-12-01T11:00:00Z"),
                _make_event("b_ok", "scifi", "a1", 1200.0, 0.8, "2026-04-20T11:00:00Z"),
            ),
            long_events=(),
            short_shard_ts=self.ref_ts,
            long_shard_ts=self.ref_ts,
        )
        feat = self.svc.assemble_one(shelf, self.ref_ts)
        self.assertEqual(feat.total_valid_events, 1)
        self.assertEqual(feat.clipped_event_count, 3)
        self.assertTrue(math.isfinite(feat.short_decay_minutes))
        self.assertEqual(feat.shelf_status, ShelfStatus.ACTIVE_HISTORY)

    def test_time_decay_monotone_ordering(self) -> None:
        """More recent reading events yield strictly larger decayed minutes than older events."""
        recent = ReaderShelfSlice(
            "r_new",
            (_make_event("b1", "scifi", "a1", 1800.0, 0.8, "2026-04-20T11:00:00Z"),),
            (),
            self.ref_ts,
            self.ref_ts,
        )
        older = ReaderShelfSlice(
            "r_old",
            (_make_event("b1", "scifi", "a1", 1800.0, 0.8, "2026-04-16T11:00:00Z"),),
            (),
            self.ref_ts,
            self.ref_ts,
        )
        f_new = self.svc.assemble_one(recent, self.ref_ts)
        f_old = self.svc.assemble_one(older, self.ref_ts)
        self.assertGreater(f_new.short_decay_minutes, f_old.short_decay_minutes)

    def test_genre_affinity_sums_to_one(self) -> None:
        """Normalized genre affinity distribution sums to 1.0 for active readers."""
        shelf = ReaderShelfSlice(
            "r_mix",
            (
                _make_event("b1", "scifi", "a1", 1800.0, 0.7, "2026-04-20T10:00:00Z"),
                _make_event("b2", "mystery", "a2", 1800.0, 0.8, "2026-04-20T10:00:00Z"),
            ),
            (_make_event("b3", "history", "a3", 1800.0, 0.9, "2026-04-01T10:00:00Z"),),
            self.ref_ts,
            self.ref_ts,
        )
        feat = self.svc.assemble_one(shelf, self.ref_ts)
        self.assertAlmostEqual(sum(feat.genre_affinity.values()), 1.0, places=6)
        self.assertAlmostEqual(sum(feat.author_affinity.values()), 1.0, places=6)


if __name__ == "__main__":
    unittest.main()
