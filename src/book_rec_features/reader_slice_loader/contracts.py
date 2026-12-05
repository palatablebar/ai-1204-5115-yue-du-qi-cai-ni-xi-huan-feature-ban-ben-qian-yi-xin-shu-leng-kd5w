"""Explicit data contracts for reader long/short bookshelf reading slices."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class ShelfStatus(str, Enum):
    """Tri-state semantic status for reader bookshelf engagement history."""

    ACTIVE_HISTORY = "ACTIVE_HISTORY"
    EMPTY_SHELF = "EMPTY_SHELF"
    ZERO_POSITIVE_READS = "ZERO_POSITIVE_READS"


@dataclass(frozen=True)
class ReadingEvent:
    """Single reading interaction captured in a short-term or long-term shard."""

    book_id: str
    genre: str
    subgenre: str
    author_id: str
    read_sec: float
    pages_read: int
    completion_ratio: float
    event_ts: str

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> ReadingEvent:
        return cls(
            book_id=str(raw.get("book_id", "")),
            genre=str(raw.get("genre", "unknown")),
            subgenre=str(raw.get("subgenre", "general")),
            author_id=str(raw.get("author_id", "unknown")),
            read_sec=float(raw.get("read_sec", 0.0)),
            pages_read=int(raw.get("pages_read", 0)),
            completion_ratio=float(raw.get("completion_ratio", 0.0)),
            event_ts=str(raw.get("event_ts", "")),
        )


@dataclass(frozen=True)
class ReaderShelfSlice:
    """Paired short-term (7d) and long-term (90d) reading slices for one reader."""

    reader_id: str
    short_events: tuple[ReadingEvent, ...]
    long_events: tuple[ReadingEvent, ...]
    short_shard_ts: str
    long_shard_ts: str

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> ReaderShelfSlice:
        short_raw = raw.get("short_events") or []
        long_raw = raw.get("long_events") or []
        return cls(
            reader_id=str(raw["reader_id"]),
            short_events=tuple(ReadingEvent.from_dict(item) for item in short_raw),
            long_events=tuple(ReadingEvent.from_dict(item) for item in long_raw),
            short_shard_ts=str(raw.get("short_shard_ts", "")),
            long_shard_ts=str(raw.get("long_shard_ts", "")),
        )


@dataclass(frozen=True)
class SliceAssemblyConfig:
    """Hyperparameters controlling time decay, clipping, and sequence padding."""

    short_window_days: int = 7
    long_window_days: int = 90
    half_life_short_hours: float = 36.0
    half_life_long_hours: float = 360.0
    max_sequence_len: int = 32
    completion_positive_threshold: float = 0.35
    min_valid_duration_sec: float = 10.0
    max_valid_duration_sec: float = 28800.0

    @classmethod
    def from_policy(cls, policy: dict[str, Any]) -> SliceAssemblyConfig:
        section = policy.get("slice_assembly", policy)
        return cls(
            short_window_days=int(section.get("short_window_days", 7)),
            long_window_days=int(section.get("long_window_days", 90)),
            half_life_short_hours=float(section.get("half_life_short_hours", 36.0)),
            half_life_long_hours=float(section.get("half_life_long_hours", 360.0)),
            max_sequence_len=int(section.get("max_sequence_len", 32)),
            completion_positive_threshold=float(section.get("completion_positive_threshold", 0.35)),
            min_valid_duration_sec=float(section.get("min_valid_duration_sec", 10.0)),
            max_valid_duration_sec=float(section.get("max_valid_duration_sec", 28800.0)),
        )


@dataclass(frozen=True)
class AssembledReaderFeatures:
    """Batch-invariant assembled feature summary for one reader."""

    reader_id: str
    shelf_status: ShelfStatus
    short_decay_minutes: float
    long_decay_minutes: float
    completion_rate: float
    short_to_long_ratio: float
    positive_engagement_score: float
    genre_affinity: dict[str, float] = field(default_factory=dict)
    author_affinity: dict[str, float] = field(default_factory=dict)
    positive_read_count: int = 0
    total_valid_events: int = 0
    clipped_event_count: int = 0
    empty_bucket_flag: bool = False
    slice_digest: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "reader_id": self.reader_id,
            "shelf_status": self.shelf_status.value,
            "short_decay_minutes": self.short_decay_minutes,
            "long_decay_minutes": self.long_decay_minutes,
            "completion_rate": self.completion_rate,
            "short_to_long_ratio": self.short_to_long_ratio,
            "positive_engagement_score": self.positive_engagement_score,
            "genre_affinity": dict(self.genre_affinity),
            "author_affinity": dict(self.author_affinity),
            "positive_read_count": self.positive_read_count,
            "total_valid_events": self.total_valid_events,
            "clipped_event_count": self.clipped_event_count,
            "empty_bucket_flag": self.empty_bucket_flag,
            "slice_digest": self.slice_digest,
        }


@dataclass(frozen=True)
class BatchSliceReport:
    """Aggregated report over a padded batch of reader bookshelf slices."""

    features: dict[str, AssembledReaderFeatures]
    empty_shelf_count: int
    zero_positive_count: int
    total_readers: int
    batch_max_seq_len: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_readers": self.total_readers,
            "empty_shelf_count": self.empty_shelf_count,
            "zero_positive_count": self.zero_positive_count,
            "batch_max_seq_len": self.batch_max_seq_len,
            "features": {rid: feat.to_dict() for rid, feat in self.features.items()},
        }
