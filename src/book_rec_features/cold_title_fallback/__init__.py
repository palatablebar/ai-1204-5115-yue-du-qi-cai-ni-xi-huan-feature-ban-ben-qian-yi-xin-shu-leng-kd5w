"""Public facade for M4 cold-title multi-tier fallback, calibration, and OOD rejection."""

from __future__ import annotations

from book_rec_features.cold_title_fallback.contracts import (
    CalibrationPair,
    CalibrationSummary,
    ColdFallbackConfig,
    ColdTitleCandidate,
    FallbackDecision,
    FallbackTier,
)
from book_rec_features.cold_title_fallback.service import ColdTitleFallbackService

__all__ = [
    "CalibrationPair",
    "CalibrationSummary",
    "ColdFallbackConfig",
    "ColdTitleCandidate",
    "ColdTitleFallbackService",
    "FallbackDecision",
    "FallbackTier",
]
