"""Unit tests for M4 cold_title_fallback covering ."""

from __future__ import annotations

import unittest

from book_rec_features.catalog_version_shim.contracts import ActiveViewState
from book_rec_features.cold_title_fallback import (
    CalibrationPair,
    ColdFallbackConfig,
    ColdTitleCandidate,
    ColdTitleFallbackService,
    FallbackTier,
)


def _active_view(schema_version: int = 2) -> ActiveViewState:
    return ActiveViewState(
        active_view_id=f"fv_reader_rank_v{schema_version}",
        schema_version=schema_version,
        revision_no=1,
        schema_digest=f"schema_dig_v{schema_version}",
        encoder_digest="enc_dig",
        committed_at_ts=1776686400.0,
        feature_names=("cold_prior_score", "calibrated_finish_prob"),
    )


class TestColdTitleFallback(unittest.TestCase):
    """Verify temperature-scaled ECE calibration, OOD rejection, and prior tiers."""

    def setUp(self) -> None:
        self.svc = ColdTitleFallbackService(ColdFallbackConfig())
        self.svc.bind_priors(
            genre_counts={"scifi": (14, 20), "history": (8, 12)},
            author_counts={"au_star": (12, 15)},
            global_prior=0.20,
        )

    def test_temperature_scaling_reduces_overconfident_ece(self) -> None:
        """Temperature scaling reduces Expected Calibration Error and NLL on overconfident logits."""
        overconfident_pairs = [
            CalibrationPair(raw_logit=5.0, label=1),
            CalibrationPair(raw_logit=4.5, label=0),
            CalibrationPair(raw_logit=4.2, label=1),
            CalibrationPair(raw_logit=3.8, label=0),
            CalibrationPair(raw_logit=3.2, label=1),
            CalibrationPair(raw_logit=2.5, label=0),
            CalibrationPair(raw_logit=-3.5, label=0),
            CalibrationPair(raw_logit=-4.0, label=1),
            CalibrationPair(raw_logit=-4.5, label=0),
            CalibrationPair(raw_logit=-5.0, label=0),
        ]
        summary = self.svc.calibrate(overconfident_pairs)
        self.assertGreater(summary.optimal_temperature, 1.0)
        self.assertLess(summary.calibrated_nll, summary.raw_nll)
        self.assertLess(summary.calibrated_ece, summary.raw_ece)

    def test_ood_extreme_duration_and_speed_rejected_and_capped(self) -> None:
        """Synthetic OOD reading duration & bot speed trigger explicit rejection and cap confidence."""
        cand = ColdTitleCandidate(
            reader_id="rd_bot",
            book_id="bk_201",
            genre="scifi",
            subgenre="hard",
            author_id="au_star",
            book_age_days=60,
            exposure_count=200,
            observed_ctr=0.6,
            raw_logit=5.5,
            recent_read_sec=95000.0,
            recent_pages=45000,
            reader_has_history=True,
        )
        decision = self.svc.evaluate_candidate(cand, _active_view())
        self.assertTrue(decision.ood_rejected)
        self.assertEqual(decision.fallback_tier, FallbackTier.OOD_REJECTED)
        self.assertIn("OOD_DURATION_SPIKE", decision.rejection_reasons)
        self.assertIn("OOD_SPEED_IMPOSSIBLE", decision.rejection_reasons)
        self.assertLessEqual(decision.calibrated_finish_prob, self.svc.config.ood_confidence_cap)
        self.assertGreater(decision.raw_prob, 0.99)

    def test_ood_negative_duration_rejected(self) -> None:
        """Negative reading duration triggers OOD_DURATION_NEGATIVE rejection."""
        cand = ColdTitleCandidate(
            reader_id="rd_neg",
            book_id="bk_202",
            genre="scifi",
            subgenre="hard",
            author_id="au_star",
            book_age_days=40,
            exposure_count=100,
            observed_ctr=0.35,
            raw_logit=1.0,
            recent_read_sec=-120.0,
            recent_pages=5,
        )
        decision = self.svc.evaluate_candidate(cand, _active_view())
        self.assertTrue(decision.ood_rejected)
        self.assertIn("OOD_DURATION_NEGATIVE", decision.rejection_reasons)

    def test_warm_book_uses_warm_observed_tier(self) -> None:
        """Established book with active reader resolves to WARM_OBSERVED empirical Bayes blend."""
        cand = ColdTitleCandidate(
            reader_id="rd_warm",
            book_id="bk_warm",
            genre="scifi",
            subgenre="hard",
            author_id="au_star",
            book_age_days=45,
            exposure_count=120,
            observed_ctr=0.55,
            raw_logit=0.8,
            recent_read_sec=1800.0,
            recent_pages=30,
            reader_has_history=True,
        )
        decision = self.svc.evaluate_candidate(cand, _active_view())
        self.assertFalse(decision.ood_rejected)
        self.assertEqual(decision.fallback_tier, FallbackTier.WARM_OBSERVED)
        self.assertGreater(decision.cold_prior_score, 0.4)

    def test_new_book_known_author_uses_tier1_prior(self) -> None:
        """New book (age <= 14d) by established author uses TIER1_AUTHOR_GENRE_PRIOR."""
        cand = ColdTitleCandidate(
            reader_id="rd_1",
            book_id="bk_new_1",
            genre="scifi",
            subgenre="hard",
            author_id="au_star",
            book_age_days=2,
            exposure_count=3,
            observed_ctr=0.0,
            raw_logit=0.3,
            recent_read_sec=900.0,
            recent_pages=15,
            reader_has_history=True,
        )
        decision = self.svc.evaluate_candidate(cand, _active_view())
        self.assertEqual(decision.fallback_tier, FallbackTier.TIER1_AUTHOR_GENRE_PRIOR)
        self.assertGreater(decision.cold_prior_score, 0.25)

    def test_new_book_unseen_author_uses_tier2_genre_prior(self) -> None:
        """New book by unseen author in known genre falls back to TIER2_GENRE_PRIOR."""
        cand = ColdTitleCandidate(
            reader_id="rd_2",
            book_id="bk_new_2",
            genre="history",
            subgenre="tang",
            author_id="au_brand_new",
            book_age_days=1,
            exposure_count=0,
            observed_ctr=0.0,
            raw_logit=0.2,
            recent_read_sec=600.0,
            recent_pages=12,
            reader_has_history=True,
        )
        decision = self.svc.evaluate_candidate(cand, _active_view())
        self.assertEqual(decision.fallback_tier, FallbackTier.TIER2_GENRE_PRIOR)

    def test_cold_reader_unseen_genre_uses_tier3_view_aligned_prior(self) -> None:
        """Zero-history reader + unseen genre/author falls back to TIER3_GLOBAL_VIEW_PRIOR aligned to view."""
        cand = ColdTitleCandidate(
            reader_id="rd_new",
            book_id="bk_new_3",
            genre="unseen_niche",
            subgenre="other",
            author_id="au_unknown",
            book_age_days=1,
            exposure_count=0,
            observed_ctr=0.0,
            raw_logit=0.0,
            recent_read_sec=0.0,
            recent_pages=0,
            reader_has_history=False,
        )
        dec_v2 = self.svc.evaluate_candidate(cand, _active_view(schema_version=2))
        dec_v3 = self.svc.evaluate_candidate(cand, _active_view(schema_version=3))
        self.assertEqual(dec_v2.fallback_tier, FallbackTier.TIER3_GLOBAL_VIEW_PRIOR)
        self.assertEqual(dec_v3.view_id, "fv_reader_rank_v3")
        self.assertNotEqual(dec_v2.schema_digest, dec_v3.schema_digest)


if __name__ == "__main__":
    unittest.main()
