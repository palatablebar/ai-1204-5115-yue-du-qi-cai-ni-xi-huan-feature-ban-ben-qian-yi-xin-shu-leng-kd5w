"""Public facade for M3 genre/author Out-of-Fold encoder and Welford standardizer."""

from __future__ import annotations

from book_rec_features.genre_oof_encoder.contracts import (
    EncodedFeatureRow,
    OofEncoderConfig,
    OofFitSummary,
    TrainingInteraction,
    WelfordStat,
)
from book_rec_features.genre_oof_encoder.service import GenreOofEncoderService

__all__ = [
    "EncodedFeatureRow",
    "GenreOofEncoderService",
    "OofEncoderConfig",
    "OofFitSummary",
    "TrainingInteraction",
    "WelfordStat",
]
