"""Public service facade for cold-title prior fallback and OOD rejection."""

from __future__ import annotations

from typing import Any, Sequence

from book_rec_features.catalog_version_shim.contracts import ActiveViewState
from book_rec_features.cold_title_fallback.contracts import (
    CalibrationPair,
    CalibrationSummary,
    ColdFallbackConfig,
    ColdTitleCandidate,
    FallbackDecision,
)
from book_rec_features.cold_title_fallback.prior_calibrator import ColdTitlePriorEngine


class ColdTitleFallbackService:
    """Aligns cold-book priors and OOD anomaly rejection to the active feature view."""

    def __init__(self, config: ColdFallbackConfig | None = None) -> None:
        self.config = config or ColdFallbackConfig()
        self._engine = ColdTitlePriorEngine(self.config)

    def calibrate(self, raw_pairs: Sequence[CalibrationPair | dict[str, Any]]) -> CalibrationSummary:
        """Fit temperature scaling on held-out logit/label pairs."""
        typed = [
            item if isinstance(item, CalibrationPair) else CalibrationPair.from_dict(item)
            for item in raw_pairs
        ]
        return self._engine.fit_calibration(typed)

    def bind_priors(
        self,
        genre_counts: dict[str, tuple[int, int]],
        author_counts: dict[str, tuple[int, int]],
        global_prior: float,
    ) -> None:
        """Load historical empirical-Bayes prior counts for author and genre fallback tiers."""
        self._engine.load_priors(
            genre_counts=genre_counts,
            author_counts=author_counts,
            global_prior=global_prior,
        )

    def evaluate_candidate(
        self,
        candidate: ColdTitleCandidate | dict[str, Any],
        active_view: ActiveViewState,
        reader_has_history: bool = True,
    ) -> FallbackDecision:
        """Evaluate cold-start fallback tier and OOD gating aligned to active_view."""
        typed = (
            candidate
            if isinstance(candidate, ColdTitleCandidate)
            else ColdTitleCandidate.from_dict(candidate, reader_has_history=reader_has_history)
        )
        return self._engine.evaluate(
            candidate=typed,
            view_id=active_view.active_view_id,
            schema_digest=active_view.schema_digest,
            schema_version=active_view.schema_version,
        )

    @property
    def temperature(self) -> float:
        return self._engine.temperature

    @property
    def calibration_summary(self) -> CalibrationSummary | None:
        return self._engine.calibration_summary
