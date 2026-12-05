"""Public service facade for causal OOF target encoding and Welford scaling."""

from __future__ import annotations

from typing import Any, Sequence

from book_rec_features.catalog_version_shim.contracts import ActiveViewState
from book_rec_features.genre_oof_encoder.contracts import (
    EncodedFeatureRow,
    OofEncoderConfig,
    OofFitSummary,
    TrainingInteraction,
)
from book_rec_features.genre_oof_encoder.oof_welford import GenreOofEncoderEngine


class GenreOofEncoderService:
    """Coordinates leak-free OOF target encoding bound to an active feature-view contract."""

    def __init__(self, config: OofEncoderConfig | None = None) -> None:
        self.config = config or OofEncoderConfig()
        self._engine = GenreOofEncoderEngine(self.config)
        self._last_summary: OofFitSummary | None = None

    def fit_for_view(
        self,
        raw_interactions: Sequence[TrainingInteraction | dict[str, Any]],
        active_view: ActiveViewState,
        cutoff_ts: str | float | None = None,
    ) -> tuple[dict[str, EncodedFeatureRow], OofFitSummary]:
        """Fit OOF encoders bound to active_view.active_view_id and schema_digest."""
        typed = [
            item if isinstance(item, TrainingInteraction) else TrainingInteraction.from_dict(item)
            for item in raw_interactions
        ]
        oof_rows, summary = self._engine.fit_oof(
            interactions=typed,
            view_id=active_view.active_view_id,
            schema_digest=active_view.schema_digest,
            cutoff_ts=cutoff_ts,
        )
        self._last_summary = summary
        return oof_rows, summary

    def encode_candidate(
        self,
        genre: str,
        subgenre: str,
        author_id: str,
        chapter_velocity: float,
        session_minutes: float,
    ) -> EncodedFeatureRow:
        """Encode one candidate book using the fitted causal tables and Welford scalers."""
        return self._engine.transform_candidate(
            genre=genre,
            subgenre=subgenre,
            author_id=author_id,
            chapter_velocity=chapter_velocity,
            session_minutes=session_minutes,
        )

    @property
    def encoder_digest(self) -> str:
        return self._engine.encoder_digest

    @property
    def last_summary(self) -> OofFitSummary | None:
        return self._last_summary

    def export_prior_counts(self) -> dict[str, dict[str, tuple[int, int]]]:
        """Return historical positive/total counts per genre and author."""
        return self._engine.category_priors()
