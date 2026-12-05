"""Freshness watermark fence evaluation and deterministic degradation flag injection."""

from __future__ import annotations

import math
from typing import Any

from book_rec_features.core.reading_wal_db import parse_utc_timestamp
from book_rec_features.reader_slice_loader.contracts import ReaderShelfSlice
from book_rec_features.stale_shard_fence.contracts import (
    ShardFreshnessReport,
    ShardFreshnessStatus,
    StaleFenceConfig,
)


def _safe_parse_epoch(ts_value: str) -> float | None:
    text = str(ts_value or "").strip()
    if not text:
        return None
    try:
        epoch = parse_utc_timestamp(text)
    except ValueError:
        return None
    return epoch if math.isfinite(epoch) else None


def _compute_decay_penalty(lag_sec: float, max_lag_sec: float, floor_weight: float) -> float:
    """Compute smooth freshness weight decaying smoothly past SLA max_lag_sec."""
    if lag_sec <= max_lag_sec:
        return 1.0
    excess_ratio = (lag_sec - max_lag_sec) / max(max_lag_sec, 1.0)
    decayed = math.exp(-0.75 * excess_ratio)
    return max(floor_weight, min(1.0, decayed))


def evaluate_shard_freshness(
    shelf: ReaderShelfSlice,
    request_ts: str | float,
    view_id: str,
    config: StaleFenceConfig,
) -> ShardFreshnessReport:
    """Evaluate short-term and long-term shard watermarks against SLA fences."""
    req_epoch = parse_utc_timestamp(request_ts)
    short_epoch = _safe_parse_epoch(shelf.short_shard_ts)
    long_epoch = _safe_parse_epoch(shelf.long_shard_ts)

    flags: list[str] = []
    short_lag: float | None = None
    long_lag: float | None = None
    short_stale = False
    long_stale = False
    skew_anomaly = False
    missing_wm = False
    watermark_inverted = False

    if short_epoch is None:
        missing_wm = True
        flags.append("MISSING_SHORT_WATERMARK")
    else:
        short_lag = req_epoch - short_epoch
        if short_lag < -config.max_future_skew_sec:
            skew_anomaly = True
            flags.append("SHORT_CLOCK_SKEW_FUTURE")
        elif short_lag > config.short_shard_max_lag_sec:
            short_stale = True
            flags.append("STALE_SHORT_SHARD")

    if long_epoch is None:
        missing_wm = True
        flags.append("MISSING_LONG_WATERMARK")
    else:
        long_lag = req_epoch - long_epoch
        if long_lag < -config.max_future_skew_sec:
            skew_anomaly = True
            flags.append("LONG_CLOCK_SKEW_FUTURE")
        elif long_lag > config.long_shard_max_lag_sec:
            long_stale = True
            flags.append("STALE_LONG_SHARD")

    if short_epoch is not None and long_epoch is not None:
        # Short-term realtime shard should not trail the daily long-term snapshot by > 5 min
        if short_epoch + 300.0 < long_epoch:
            watermark_inverted = True
            short_stale = True
            flags.append("SHARD_WATERMARK_INVERSION")

    if short_stale or long_stale or missing_wm or skew_anomaly:
        flags.append("TTL_EXPIRED_FALLBACK")

    short_weight = 1.0
    if short_epoch is None or skew_anomaly:
        short_weight = config.degraded_short_weight
    elif short_lag is not None and short_stale:
        short_weight = _compute_decay_penalty(
            max(0.0, short_lag), config.short_shard_max_lag_sec, config.degraded_short_weight
        )

    long_weight = 1.0
    if long_epoch is None or skew_anomaly:
        long_weight = config.degraded_long_weight
    elif long_lag is not None and long_stale:
        long_weight = _compute_decay_penalty(
            max(0.0, long_lag), config.long_shard_max_lag_sec, config.degraded_long_weight
        )

    freshness_weight = round(max(0.05, min(1.0, 0.6 * short_weight + 0.4 * long_weight)), 8)

    if missing_wm:
        status = ShardFreshnessStatus.MISSING_WATERMARK
    elif skew_anomaly:
        status = ShardFreshnessStatus.CLOCK_SKEW_ANOMALY
    elif short_stale and long_stale:
        status = ShardFreshnessStatus.DEGRADED_BOTH
    elif short_stale:
        status = ShardFreshnessStatus.DEGRADED_SHORT
    elif long_stale:
        status = ShardFreshnessStatus.DEGRADED_LONG
    else:
        status = ShardFreshnessStatus.FRESH

    degraded_flag = 0.0 if status == ShardFreshnessStatus.FRESH and not flags else 1.0
    unique_flags = tuple(sorted(set(flags)))

    return ShardFreshnessReport(
        reader_id=shelf.reader_id,
        view_id=view_id,
        status=status,
        short_lag_sec=short_lag,
        long_lag_sec=long_lag,
        freshness_weight=freshness_weight,
        shard_degraded_flag=degraded_flag,
        watermark_inverted=watermark_inverted,
        fallback_flags=unique_flags,
    )


def inject_freshness_degradation(
    raw_features: dict[str, Any],
    report: ShardFreshnessReport,
    config: StaleFenceConfig,
) -> dict[str, Any]:
    """Return a copy of raw_features with freshness weight and degradation damping applied."""
    updated = dict(raw_features)
    short_val = float(updated.get("short_decay_minutes", 0.0))
    long_val = float(updated.get("long_decay_minutes", 0.0))

    if "STALE_SHORT_SHARD" in report.fallback_flags or "SHARD_WATERMARK_INVERSION" in report.fallback_flags:
        short_val = round(short_val * config.degraded_short_weight, 8)
    if "STALE_LONG_SHARD" in report.fallback_flags or "MISSING_LONG_WATERMARK" in report.fallback_flags:
        long_val = round(long_val * config.degraded_long_weight, 8)

    updated["short_decay_minutes"] = short_val
    updated["long_decay_minutes"] = long_val
    updated["freshness_weight"] = report.freshness_weight
    updated["shard_degraded_flag"] = report.shard_degraded_flag
    return updated
