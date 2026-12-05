"""Batch-invariant masked sequence assembly and empty-shelf safe semantics."""

from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Sequence

from book_rec_features.core.reading_wal_db import canonical_digest, parse_utc_timestamp
from book_rec_features.reader_slice_loader.contracts import (
    AssembledReaderFeatures,
    BatchSliceReport,
    ReaderShelfSlice,
    ReadingEvent,
    ShelfStatus,
    SliceAssemblyConfig,
)


@dataclass(frozen=True)
class _PaddedSlot:
    """Fixed-schema slot inside a padded batch tensor with explicit validity bit."""

    valid: bool
    is_short: bool
    decayed_minutes: float
    completion_ratio: float
    positive_hit: bool
    genre: str
    author_id: str


_PAD_SLOT = _PaddedSlot(
    valid=False,
    is_short=False,
    decayed_minutes=0.0,
    completion_ratio=0.0,
    positive_hit=False,
    genre="__PAD__",
    author_id="__PAD__",
)


def _decay_weight(age_hours: float, half_life_hours: float) -> float:
    """Compute bounded exponential time-decay weight with half-life protection."""
    safe_half_life = max(half_life_hours, 1e-6)
    clamped_age = max(0.0, age_hours)
    exponent = -math.log(2.0) * (clamped_age / safe_half_life)
    if exponent < -700.0:
        return 0.0
    return math.exp(exponent)


def _sanitize_event(
    event: ReadingEvent,
    is_short: bool,
    reference_epoch: float,
    config: SliceAssemblyConfig,
) -> tuple[_PaddedSlot | None, bool]:
    """Validate and convert one raw event into a masked sequence slot.

    Returns (slot_or_none, was_clipped). Invalid/non-finite events return None.
    """
    if not math.isfinite(event.read_sec) or not math.isfinite(event.completion_ratio):
        return None, True
    if event.read_sec < config.min_valid_duration_sec:
        return None, True

    clipped = False
    sec = event.read_sec
    if sec > config.max_valid_duration_sec:
        sec = config.max_valid_duration_sec
        clipped = True

    comp = event.completion_ratio
    if comp < 0.0 or comp > 1.0:
        comp = min(1.0, max(0.0, comp))
        clipped = True

    try:
        event_epoch = parse_utc_timestamp(event.event_ts)
    except ValueError:
        return None, True

    age_sec = reference_epoch - event_epoch
    max_window_sec = (
        config.short_window_days if is_short else config.long_window_days
    ) * 86400.0
    if age_sec < -300.0 or age_sec > max_window_sec:
        return None, True

    age_hours = max(0.0, age_sec) / 3600.0
    half_life = config.half_life_short_hours if is_short else config.half_life_long_hours
    decayed_minutes = (sec / 60.0) * _decay_weight(age_hours, half_life)
    positive_hit = comp >= config.completion_positive_threshold
    slot = _PaddedSlot(
        valid=True,
        is_short=is_short,
        decayed_minutes=decayed_minutes,
        completion_ratio=comp,
        positive_hit=positive_hit,
        genre=event.genre.strip().lower() or "unknown",
        author_id=event.author_id.strip() or "unknown",
    )
    return slot, clipped


def _build_reader_slots(
    shelf: ReaderShelfSlice,
    reference_epoch: float,
    config: SliceAssemblyConfig,
) -> tuple[list[_PaddedSlot], int]:
    """Build deterministically ordered valid slots for a single reader."""
    slots: list[_PaddedSlot] = []
    clipped_count = 0

    ordered_short = sorted(shelf.short_events, key=lambda e: (e.event_ts, e.book_id), reverse=True)
    ordered_long = sorted(shelf.long_events, key=lambda e: (e.event_ts, e.book_id), reverse=True)

    for ev in ordered_short:
        if len(slots) >= config.max_sequence_len:
            break
        slot, was_clipped = _sanitize_event(ev, True, reference_epoch, config)
        if was_clipped:
            clipped_count += 1
        if slot is not None:
            slots.append(slot)

    for ev in ordered_long:
        if len(slots) >= config.max_sequence_len:
            break
        slot, was_clipped = _sanitize_event(ev, False, reference_epoch, config)
        if was_clipped:
            clipped_count += 1
        if slot is not None:
            slots.append(slot)

    return slots, clipped_count


def _pool_masked_row(
    reader_id: str,
    padded_row: Sequence[_PaddedSlot],
    mask_row: Sequence[bool],
    clipped_count: int,
    short_shard_ts: str,
    long_shard_ts: str,
) -> AssembledReaderFeatures:
    """Pool one padded sequence row using strict elementwise mask propagation.

    Guarantees  batch invariance (padding slots contribute exactly zero and
    are never included in denominators) and  zero-safe empty/all-negative semantics.
    """
    short_sum = 0.0
    long_sum = 0.0
    completion_sum = 0.0
    positive_weighted_sum = 0.0
    total_weight = 0.0
    valid_count = 0
    positive_count = 0
    genre_weights: dict[str, float] = {}
    author_weights: dict[str, float] = {}

    for slot, is_valid in zip(padded_row, mask_row):
        if not is_valid or not slot.valid:
            continue
        valid_count += 1
        if slot.is_short:
            short_sum += slot.decayed_minutes
        else:
            long_sum += slot.decayed_minutes
        completion_sum += slot.completion_ratio
        weight = slot.decayed_minutes
        total_weight += weight
        if slot.positive_hit:
            positive_count += 1
            positive_weighted_sum += weight
        genre_weights[slot.genre] = genre_weights.get(slot.genre, 0.0) + weight
        author_weights[slot.author_id] = author_weights.get(slot.author_id, 0.0) + weight

    if valid_count == 0:
        status = ShelfStatus.EMPTY_SHELF
        completion_rate = 0.0
        positive_engagement = 0.0
        empty_bucket = True
    elif positive_count == 0:
        status = ShelfStatus.ZERO_POSITIVE_READS
        completion_rate = completion_sum / float(valid_count)
        positive_engagement = 0.0
        empty_bucket = True
    else:
        status = ShelfStatus.ACTIVE_HISTORY
        completion_rate = completion_sum / float(valid_count)
        positive_engagement = (
            positive_weighted_sum / total_weight if total_weight > 0.0 else 0.0
        )
        empty_bucket = False

    denom = long_sum + short_sum
    short_to_long_ratio = short_sum / denom if denom > 0.0 else 0.0

    genre_affinity = (
        {k: round(v / total_weight, 8) for k, v in sorted(genre_weights.items())}
        if total_weight > 0.0
        else {}
    )
    author_affinity = (
        {k: round(v / total_weight, 8) for k, v in sorted(author_weights.items())}
        if total_weight > 0.0
        else {}
    )

    digest_payload = {
        "reader_id": reader_id,
        "status": status.value,
        "short_decay_minutes": round(short_sum, 8),
        "long_decay_minutes": round(long_sum, 8),
        "completion_rate": round(completion_rate, 8),
        "positive_read_count": positive_count,
        "total_valid_events": valid_count,
        "short_shard_ts": short_shard_ts,
        "long_shard_ts": long_shard_ts,
    }
    return AssembledReaderFeatures(
        reader_id=reader_id,
        shelf_status=status,
        short_decay_minutes=round(short_sum, 8),
        long_decay_minutes=round(long_sum, 8),
        completion_rate=round(completion_rate, 8),
        short_to_long_ratio=round(short_to_long_ratio, 8),
        positive_engagement_score=round(positive_engagement, 8),
        genre_affinity=genre_affinity,
        author_affinity=author_affinity,
        positive_read_count=positive_count,
        total_valid_events=valid_count,
        clipped_event_count=clipped_count,
        empty_bucket_flag=empty_bucket,
        slice_digest=canonical_digest(digest_payload),
    )


def assemble_single_reader(
    shelf: ReaderShelfSlice,
    reference_ts: str | float,
    config: SliceAssemblyConfig,
) -> AssembledReaderFeatures:
    """Assemble features for a single reader without batch padding (batch=1 baseline)."""
    ref_epoch = parse_utc_timestamp(reference_ts)
    slots, clipped_count = _build_reader_slots(shelf, ref_epoch, config)
    mask = [True] * len(slots)
    return _pool_masked_row(
        reader_id=shelf.reader_id,
        padded_row=slots,
        mask_row=mask,
        clipped_count=clipped_count,
        short_shard_ts=shelf.short_shard_ts,
        long_shard_ts=shelf.long_shard_ts,
    )


def assemble_padded_batch(
    shelves: Sequence[ReaderShelfSlice],
    reference_ts: str | float,
    config: SliceAssemblyConfig,
) -> BatchSliceReport:
    """Pack mixed-length reader slices into a padded 2D batch and pool with explicit masks."""
    if not shelves:
        return BatchSliceReport(
            features={},
            empty_shelf_count=0,
            zero_positive_count=0,
            total_readers=0,
            batch_max_seq_len=0,
        )

    ref_epoch = parse_utc_timestamp(reference_ts)
    raw_rows: list[tuple[ReaderShelfSlice, list[_PaddedSlot], int]] = []
    max_len = 0
    for shelf in shelves:
        slots, clipped = _build_reader_slots(shelf, ref_epoch, config)
        raw_rows.append((shelf, slots, clipped))
        if len(slots) > max_len:
            max_len = len(slots)

    padded_matrix: list[list[_PaddedSlot]] = []
    mask_matrix: list[list[bool]] = []
    for _, slots, _ in raw_rows:
        pad_needed = max_len - len(slots)
        padded_matrix.append(slots + [_PAD_SLOT] * pad_needed)
        mask_matrix.append([True] * len(slots) + [False] * pad_needed)

    assembled: dict[str, AssembledReaderFeatures] = {}
    empty_shelf_count = 0
    zero_positive_count = 0
    for (shelf, _, clipped), padded_row, mask_row in zip(raw_rows, padded_matrix, mask_matrix):
        feat = _pool_masked_row(
            reader_id=shelf.reader_id,
            padded_row=padded_row,
            mask_row=mask_row,
            clipped_count=clipped,
            short_shard_ts=shelf.short_shard_ts,
            long_shard_ts=shelf.long_shard_ts,
        )
        assembled[shelf.reader_id] = feat
        if feat.shelf_status == ShelfStatus.EMPTY_SHELF:
            empty_shelf_count += 1
        elif feat.shelf_status == ShelfStatus.ZERO_POSITIVE_READS:
            zero_positive_count += 1

    return BatchSliceReport(
        features=assembled,
        empty_shelf_count=empty_shelf_count,
        zero_positive_count=zero_positive_count,
        total_readers=len(shelves),
        batch_max_seq_len=max_len,
    )
