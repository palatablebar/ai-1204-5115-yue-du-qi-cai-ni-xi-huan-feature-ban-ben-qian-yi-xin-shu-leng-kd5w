"""Data contracts for reading shard freshness watermarks and degradation flags."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class ShardFreshnessStatus(str, Enum):
    """Classification of short-term and long-term shard watermark freshness."""

    FRESH = "FRESH"
    DEGRADED_SHORT = "DEGRADED_SHORT"
    DEGRADED_LONG = "DEGRADED_LONG"
    DEGRADED_BOTH = "DEGRADED_BOTH"
    CLOCK_SKEW_ANOMALY = "CLOCK_SKEW_ANOMALY"
    MISSING_WATERMARK = "MISSING_WATERMARK"


@dataclass(frozen=True)
class StaleFenceConfig:
    """SLA thresholds for short/long reading shard lag and future clock skew."""

    short_shard_max_lag_sec: float = 1800.0
    long_shard_max_lag_sec: float = 86400.0
    max_future_skew_sec: float = 120.0
    degraded_short_weight: float = 0.25
    degraded_long_weight: float = 0.55

    @classmethod
    def from_policy(cls, policy: dict[str, Any]) -> StaleFenceConfig:
        section = policy.get("stale_fence", policy)
        return cls(
            short_shard_max_lag_sec=float(section.get("short_shard_max_lag_sec", 1800.0)),
            long_shard_max_lag_sec=float(section.get("long_shard_max_lag_sec", 86400.0)),
            max_future_skew_sec=float(section.get("max_future_skew_sec", 120.0)),
            degraded_short_weight=float(section.get("degraded_short_weight", 0.25)),
            degraded_long_weight=float(section.get("degraded_long_weight", 0.55)),
        )


@dataclass(frozen=True)
class ShardFreshnessReport:
    """Freshness evaluation outcome and injected degradation metadata for one reader."""

    reader_id: str
    view_id: str
    status: ShardFreshnessStatus
    short_lag_sec: float | None
    long_lag_sec: float | None
    freshness_weight: float
    shard_degraded_flag: float
    watermark_inverted: bool
    fallback_flags: tuple[str, ...]

    @property
    def is_degraded(self) -> bool:
        return self.status != ShardFreshnessStatus.FRESH or bool(self.fallback_flags)

    def to_dict(self) -> dict[str, Any]:
        return {
            "reader_id": self.reader_id,
            "view_id": self.view_id,
            "status": self.status.value,
            "short_lag_sec": None if self.short_lag_sec is None else round(self.short_lag_sec, 3),
            "long_lag_sec": None if self.long_lag_sec is None else round(self.long_lag_sec, 3),
            "freshness_weight": self.freshness_weight,
            "shard_degraded_flag": self.shard_degraded_flag,
            "watermark_inverted": self.watermark_inverted,
            "fallback_flags": list(self.fallback_flags),
        }
