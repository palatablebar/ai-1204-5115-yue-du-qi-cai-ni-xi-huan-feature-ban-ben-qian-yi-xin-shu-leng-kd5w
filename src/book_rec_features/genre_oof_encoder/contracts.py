"""Data contracts for leak-free Out-of-Fold target encoding and Welford scaling."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class TrainingInteraction:
    """Historical reader-book training sample with timestamp and binary completion label."""

    interaction_id: str
    reader_id: str
    book_id: str
    genre: str
    subgenre: str
    author_id: str
    event_ts: str
    label: int
    chapter_velocity: float
    session_minutes: float

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> TrainingInteraction:
        return cls(
            interaction_id=str(raw["interaction_id"]),
            reader_id=str(raw.get("reader_id", "")),
            book_id=str(raw.get("book_id", "")),
            genre=str(raw.get("genre", "unknown")).strip().lower() or "unknown",
            subgenre=str(raw.get("subgenre", "general")).strip().lower() or "general",
            author_id=str(raw.get("author_id", "unknown")).strip() or "unknown",
            event_ts=str(raw["event_ts"]),
            label=1 if int(raw.get("label", 0)) > 0 else 0,
            chapter_velocity=float(raw.get("chapter_velocity", 0.0)),
            session_minutes=float(raw.get("session_minutes", 0.0)),
        )


@dataclass(frozen=True)
class OofEncoderConfig:
    """Configuration parameters for k-fold OOF target encoding and Welford standardization."""

    n_folds: int = 5
    smoothing_prior_weight: float = 12.0
    welford_eps: float = 1e-8
    min_category_support: int = 2
    default_global_ctr: float = 0.18
    random_seed: int = 20260417

    @classmethod
    def from_policy(cls, policy: dict[str, Any]) -> OofEncoderConfig:
        section = policy.get("oof_encoder", policy)
        return cls(
            n_folds=max(2, int(section.get("n_folds", 5))),
            smoothing_prior_weight=float(section.get("smoothing_prior_weight", 12.0)),
            welford_eps=float(section.get("welford_eps", 1e-8)),
            min_category_support=int(section.get("min_category_support", 2)),
            default_global_ctr=float(section.get("default_global_ctr", 0.18)),
            random_seed=int(section.get("random_seed", 20260417)),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "n_folds": self.n_folds,
            "smoothing_prior_weight": self.smoothing_prior_weight,
            "welford_eps": self.welford_eps,
            "min_category_support": self.min_category_support,
            "default_global_ctr": self.default_global_ctr,
            "random_seed": self.random_seed,
        }


@dataclass(frozen=True)
class WelfordStat:
    """Numerically stable online mean and variance summary."""

    count: int
    mean: float
    m2: float
    variance: float
    stddev: float
    zero_variance_flag: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "count": self.count,
            "mean": round(self.mean, 10),
            "variance": round(self.variance, 12),
            "stddev": round(self.stddev, 10),
            "zero_variance_flag": self.zero_variance_flag,
        }


@dataclass(frozen=True)
class EncodedFeatureRow:
    """Encoded categorical target rates and Welford-standardized numeric features."""

    genre_oof_ctr: float
    author_oof_ctr: float
    genre_sub_oof_ctr: float
    norm_chapter_velocity: float
    norm_session_minutes: float
    view_id: str
    schema_digest: str
    encoder_digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "genre_oof_ctr": self.genre_oof_ctr,
            "author_oof_ctr": self.author_oof_ctr,
            "genre_sub_oof_ctr": self.genre_sub_oof_ctr,
            "norm_chapter_velocity": self.norm_chapter_velocity,
            "norm_session_minutes": self.norm_session_minutes,
            "view_id": self.view_id,
            "schema_digest": self.schema_digest,
            "encoder_digest": self.encoder_digest,
        }


@dataclass(frozen=True)
class OofFitSummary:
    """Summary artifact emitted after fitting causal OOF target encoders."""

    view_id: str
    schema_digest: str
    encoder_digest: str
    train_count: int
    excluded_future_count: int
    cutoff_ts: float | None
    global_prior: float
    fold_counts: dict[int, int] = field(default_factory=dict)
    numeric_stats: dict[str, WelfordStat] = field(default_factory=dict)
    zero_variance_columns: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "view_id": self.view_id,
            "schema_digest": self.schema_digest,
            "encoder_digest": self.encoder_digest,
            "train_count": self.train_count,
            "excluded_future_count": self.excluded_future_count,
            "cutoff_ts": self.cutoff_ts,
            "global_prior": round(self.global_prior, 8),
            "fold_counts": {str(k): v for k, v in sorted(self.fold_counts.items())},
            "numeric_stats": {k: v.to_dict() for k, v in sorted(self.numeric_stats.items())},
            "zero_variance_columns": list(self.zero_variance_columns),
        }
