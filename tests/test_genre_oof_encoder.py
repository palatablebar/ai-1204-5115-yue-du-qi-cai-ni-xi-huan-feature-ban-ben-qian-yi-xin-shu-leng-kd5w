"""Unit tests for M3 genre_oof_encoder covering  and ."""

from __future__ import annotations

import math
import unittest

from book_rec_features.catalog_version_shim.contracts import ActiveViewState
from book_rec_features.genre_oof_encoder import (
    GenreOofEncoderService,
    OofEncoderConfig,
    TrainingInteraction,
)


def _sample_active_view(view_id: str = "fv_v2", digest: str = "abc123") -> ActiveViewState:
    return ActiveViewState(
        active_view_id=view_id,
        schema_version=2,
        revision_no=1,
        schema_digest=digest,
        encoder_digest="",
        committed_at_ts=1776686400.0,
        feature_names=("genre_oof_ctr", "author_oof_ctr"),
    )


def _make_interactions(offset: float = 0.0, constant_minutes: bool = False) -> list[TrainingInteraction]:
    rows: list[TrainingInteraction] = []
    genres = ("scifi", "mystery", "history", "fantasy")
    for idx in range(16):
        g = genres[idx % len(genres)]
        rows.append(
            TrainingInteraction(
                interaction_id=f"int_{idx:02d}",
                reader_id=f"u_{idx}",
                book_id=f"bk_{idx}",
                genre=g,
                subgenre=f"{g}_sub",
                author_id=f"au_{idx % 4}",
                event_ts=f"2026-04-{idx + 1:02d}T10:00:00Z",
                label=1 if idx % 2 == 0 else 0,
                chapter_velocity=offset + 0.001 * (idx + 1),
                session_minutes=30.0 if constant_minutes else 20.0 + idx * 3.0,
            )
        )
    return rows


class TestGenreOofEncoder(unittest.TestCase):
    """Verify Welford numerical stability and causal OOF anti-leakage."""

    def test_welford_huge_offset_resists_catastrophic_cancellation(self) -> None:
        """Huge constant offset 1e6 + small delta produces exact positive variance, no NaN."""
        svc = GenreOofEncoderService(OofEncoderConfig(n_folds=4, welford_eps=1e-8))
        rows = _make_interactions(offset=1_000_000.0)
        oof_rows, summary = svc.fit_for_view(rows, _sample_active_view())

        vel_stat = summary.numeric_stats["chapter_velocity"]
        # True variance of 0.001 * {1..16} is 21.25 * 1e-6 = 2.125e-5
        self.assertGreater(vel_stat.variance, 0.0)
        self.assertAlmostEqual(vel_stat.variance, 2.125e-5, places=8)
        self.assertFalse(vel_stat.zero_variance_flag)
        for enc in oof_rows.values():
            self.assertTrue(math.isfinite(enc.norm_chapter_velocity))

    def test_welford_zero_variance_column_no_div_zero(self) -> None:
        """All-constant numeric column sets zero_variance_flag and outputs 0.0 safely."""
        svc = GenreOofEncoderService(OofEncoderConfig(n_folds=4, welford_eps=1e-8))
        rows = _make_interactions(offset=0.0, constant_minutes=True)
        oof_rows, summary = svc.fit_for_view(rows, _sample_active_view())

        self.assertIn("session_minutes", summary.zero_variance_columns)
        self.assertTrue(summary.numeric_stats["session_minutes"].zero_variance_flag)
        for enc in oof_rows.values():
            self.assertEqual(enc.norm_session_minutes, 0.0)
        cand = svc.encode_candidate("scifi", "scifi_sub", "au_0", 0.01, 30.0)
        self.assertEqual(cand.norm_session_minutes, 0.0)

    def test_future_interactions_never_leak_past_cutoff(self) -> None:
        """Mutating labels/values of events after cutoff_ts never alters training OOF features."""
        cutoff = "2026-04-10T23:59:59Z"
        base_rows = _make_interactions()
        mutated_rows = [
            TrainingInteraction(
                interaction_id=r.interaction_id,
                reader_id=r.reader_id,
                book_id=r.book_id,
                genre=r.genre,
                subgenre=r.subgenre,
                author_id=r.author_id,
                event_ts=r.event_ts,
                label=1 - r.label if r.event_ts > cutoff else r.label,
                chapter_velocity=999.0 if r.event_ts > cutoff else r.chapter_velocity,
                session_minutes=999.0 if r.event_ts > cutoff else r.session_minutes,
            )
            for r in base_rows
        ]
        svc_a = GenreOofEncoderService(OofEncoderConfig(n_folds=4))
        svc_b = GenreOofEncoderService(OofEncoderConfig(n_folds=4))
        oof_a, sum_a = svc_a.fit_for_view(base_rows, _sample_active_view(), cutoff_ts=cutoff)
        oof_b, sum_b = svc_b.fit_for_view(mutated_rows, _sample_active_view(), cutoff_ts=cutoff)

        self.assertEqual(sum_a.excluded_future_count, 6)
        self.assertEqual(sum_b.excluded_future_count, 6)
        self.assertEqual(sum_a.encoder_digest, sum_b.encoder_digest)
        self.assertEqual(oof_a, oof_b)

    def test_strict_out_of_fold_isolation_per_sample(self) -> None:
        """Flipping one sample's label does NOT change its own Out-of-Fold encoded CTR."""
        rows_a = _make_interactions()
        target_id = rows_a[0].interaction_id
        rows_b = [
            TrainingInteraction(
                interaction_id=r.interaction_id,
                reader_id=r.reader_id,
                book_id=r.book_id,
                genre=r.genre,
                subgenre=r.subgenre,
                author_id=r.author_id,
                event_ts=r.event_ts,
                label=(1 - r.label) if r.interaction_id == target_id else r.label,
                chapter_velocity=r.chapter_velocity,
                session_minutes=r.session_minutes,
            )
            for r in rows_a
        ]
        svc_a = GenreOofEncoderService(OofEncoderConfig(n_folds=4))
        svc_b = GenreOofEncoderService(OofEncoderConfig(n_folds=4))
        oof_a, _ = svc_a.fit_for_view(rows_a, _sample_active_view())
        oof_b, _ = svc_b.fit_for_view(rows_b, _sample_active_view())

        # Target sample's own OOF target encoding must be strictly identical!
        self.assertEqual(oof_a[target_id].genre_oof_ctr, oof_b[target_id].genre_oof_ctr)
        self.assertEqual(oof_a[target_id].author_oof_ctr, oof_b[target_id].author_oof_ctr)
        self.assertEqual(oof_a[target_id].genre_sub_oof_ctr, oof_b[target_id].genre_sub_oof_ctr)

    def test_encoder_digest_changes_on_view_or_hyperparam_change(self) -> None:
        """Changing active view digest or smoothing weight produces a distinct encoder_digest."""
        rows = _make_interactions()
        svc1 = GenreOofEncoderService(OofEncoderConfig(n_folds=4, smoothing_prior_weight=10.0))
        svc2 = GenreOofEncoderService(OofEncoderConfig(n_folds=4, smoothing_prior_weight=25.0))
        _, sum1 = svc1.fit_for_view(rows, _sample_active_view("fv_v2", "dig_v2"))
        _, sum2 = svc2.fit_for_view(rows, _sample_active_view("fv_v2", "dig_v2"))
        _, sum3 = svc1.fit_for_view(rows, _sample_active_view("fv_v3", "dig_v3"))

        self.assertNotEqual(sum1.encoder_digest, sum2.encoder_digest)
        self.assertNotEqual(sum1.encoder_digest, sum3.encoder_digest)

    def test_unseen_category_falls_back_to_global_prior(self) -> None:
        """Unseen genre or author during online encoding receives the exact historical global prior."""
        svc = GenreOofEncoderService(OofEncoderConfig(n_folds=4, min_category_support=2))
        _, summary = svc.fit_for_view(_make_interactions(), _sample_active_view())
        row = svc.encode_candidate("poetry", "classical", "au_unseen", 0.008, 35.0)
        self.assertAlmostEqual(row.genre_oof_ctr, summary.global_prior, places=6)
        self.assertAlmostEqual(row.author_oof_ctr, summary.global_prior, places=6)

    def test_transform_before_fit_raises(self) -> None:
        """Calling encode_candidate before fit_for_view raises RuntimeError."""
        svc = GenreOofEncoderService()
        with self.assertRaises(RuntimeError):
            svc.encode_candidate("scifi", "hard", "au_1", 1.5, 30.0)


if __name__ == "__main__":
    unittest.main()
