"""Contracts for cold-start prior fallback, probability calibration, and OOD rejection."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class FallbackTier(str, Enum):
    """Multi-tier prior fallback disposition for candidate books and readers."""

    WARM_OBSERVED = "WARM_OBSERVED"
    TIER1_AUTHOR_GENRE_PRIOR = "TIER1_AUTHOR_GENRE_PRIOR"
    TIER2_GENRE_PRIOR = "TIER2_GENRE_PRIOR"
    TIER3_GLOBAL_VIEW_PRIOR = "TIER3_GLOBAL_VIEW_PRIOR"
    OOD_REJECTED = "OOD_REJECTED"


@dataclass(frozen=True)
class ColdFallbackConfig:
    """Thresholds and parameters for cold-book priors, temperature scaling, and OOD gating."""

    new_book_age_days: int = 14
    min_book_exposures: int = 25
    min_author_exposures: int = 10
    empirical_bayes_strength: float = 15.0
    calibration_initial_temperature: float = 1.35
    calibration_bins: int = 8
    ood_max_duration_sec: float = 21600.0
    ood_max_pages_per_min: float = 18.0
    ood_energy_threshold: float = 4.2
    ood_confidence_cap: float = 0.32

    @classmethod
    def from_policy(cls, policy: dict[str, Any]) -> ColdFallbackConfig:
        section = policy.get("cold_fallback", policy)
        return cls(
            new_book_age_days=int(section.get("new_book_age_days", 14)),
            min_book_exposures=int(section.get("min_book_exposures", 25)),
            min_author_exposures=int(section.get("min_author_exposures", 10)),
            empirical_bayes_strength=float(section.get("empirical_bayes_strength", 15.0)),
            calibration_initial_temperature=float(section.get("calibration_initial_temperature", 1.35)),
            calibration_bins=max(2, int(section.get("calibration_bins", 8))),
            ood_max_duration_sec=float(section.get("ood_max_duration_sec", 21600.0)),
            ood_max_pages_per_min=float(section.get("ood_max_pages_per_min", 18.0)),
            ood_energy_threshold=float(section.get("ood_energy_threshold", 4.2)),
            ood_confidence_cap=float(section.get("ood_confidence_cap", 0.32)),
        )


@dataclass(frozen=True)
class CalibrationPair:
    """Held-out raw logit and binary completion outcome for temperature calibration."""

    raw_logit: float
    label: int

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> CalibrationPair:
        return cls(
            raw_logit=float(raw["raw_logit"]),
            label=1 if int(raw["label"]) > 0 else 0,
        )


@dataclass(frozen=True)
class CalibrationSummary:
    """Diagnostic summary comparing pre-calibration and post-calibration ECE and NLL."""

    optimal_temperature: float
    raw_ece: float
    calibrated_ece: float
    raw_nll: float
    calibrated_nll: float
    pair_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "optimal_temperature": round(self.optimal_temperature, 6),
            "raw_ece": round(self.raw_ece, 8),
            "calibrated_ece": round(self.calibrated_ece, 8),
            "raw_nll": round(self.raw_nll, 8),
            "calibrated_nll": round(self.calibrated_nll, 8),
            "pair_count": self.pair_count,
        }


@dataclass(frozen=True)
class ColdTitleCandidate:
    """Candidate reader-book pair evaluated for cold-start priors and OOD anomalies."""

    reader_id: str
    book_id: str
    genre: str
    subgenre: str
    author_id: str
    book_age_days: int
    exposure_count: int
    observed_ctr: float
    raw_logit: float
    recent_read_sec: float
    recent_pages: int
    reader_has_history: bool = True

    @classmethod
    def from_dict(cls, raw: dict[str, Any], reader_has_history: bool = True) -> ColdTitleCandidate:
        return cls(
            reader_id=str(raw["reader_id"]),
            book_id=str(raw["book_id"]),
            genre=str(raw.get("genre", "unknown")).strip().lower() or "unknown",
            subgenre=str(raw.get("subgenre", "general")).strip().lower() or "general",
            author_id=str(raw.get("author_id", "unknown")).strip() or "unknown",
            book_age_days=int(raw.get("book_age_days", 0)),
            exposure_count=int(raw.get("exposure_count", 0)),
            observed_ctr=float(raw.get("observed_ctr", 0.0)),
            raw_logit=float(raw.get("raw_logit", 0.0)),
            recent_read_sec=float(raw.get("recent_read_sec", 0.0)),
            recent_pages=int(raw.get("recent_pages", 0)),
            reader_has_history=reader_has_history,
        )


@dataclass(frozen=True)
class FallbackDecision:
    """Calibrated fallback output and OOD rejection audit for one candidate book."""

    reader_id: str
    book_id: str
    view_id: str
    schema_digest: str
    fallback_tier: FallbackTier
    cold_prior_score: float
    raw_prob: float
    calibrated_finish_prob: float
    ood_rejected: bool
    ood_energy_score: float
    rejection_reasons: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "reader_id": self.reader_id,
            "book_id": self.book_id,
            "view_id": self.view_id,
            "schema_digest": self.schema_digest,
            "fallback_tier": self.fallback_tier.value,
            "cold_prior_score": self.cold_prior_score,
            "raw_prob": self.raw_prob,
            "calibrated_finish_prob": self.calibrated_finish_prob,
            "ood_rejected": self.ood_rejected,
            "ood_energy_score": self.ood_energy_score,
            "rejection_reasons": list(self.rejection_reasons),
        }
