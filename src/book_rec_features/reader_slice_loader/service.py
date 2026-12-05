"""Service facade for reader bookshelf slice loading and batch invariance verification."""

from __future__ import annotations

from typing import Any, Sequence

from book_rec_features.reader_slice_loader.contracts import (
    AssembledReaderFeatures,
    BatchSliceReport,
    ReaderShelfSlice,
    SliceAssemblyConfig,
)
from book_rec_features.reader_slice_loader.slice_assembler import (
    assemble_padded_batch,
    assemble_single_reader,
)


class ReaderSliceService:
    """High-level coordinator for M1 single-reader and mixed-length batch slice assembly."""

    def __init__(self, config: SliceAssemblyConfig | None = None) -> None:
        self.config = config or SliceAssemblyConfig()

    def parse_slices(self, raw_readers: Sequence[dict[str, Any]]) -> list[ReaderShelfSlice]:
        """Parse raw JSON reader payloads into typed ReaderShelfSlice contracts."""
        return [ReaderShelfSlice.from_dict(item) for item in raw_readers]

    def assemble_one(
        self,
        shelf: ReaderShelfSlice | dict[str, Any],
        reference_ts: str | float,
    ) -> AssembledReaderFeatures:
        """Assemble features for a single reader."""
        typed = shelf if isinstance(shelf, ReaderShelfSlice) else ReaderShelfSlice.from_dict(shelf)
        return assemble_single_reader(typed, reference_ts, self.config)

    def assemble_batch(
        self,
        shelves: Sequence[ReaderShelfSlice | dict[str, Any]],
        reference_ts: str | float,
    ) -> BatchSliceReport:
        """Assemble features for a mixed-length padded batch of readers."""
        typed_list = [
            item if isinstance(item, ReaderShelfSlice) else ReaderShelfSlice.from_dict(item)
            for item in shelves
        ]
        return assemble_padded_batch(typed_list, reference_ts, self.config)

    def verify_batch_invariance(
        self,
        shelves: Sequence[ReaderShelfSlice],
        reference_ts: str | float,
        atol: float = 1e-9,
    ) -> dict[str, Any]:
        """Compare batch=1 outputs against mixed-length batch=N outputs for every reader."""
        batch_report = assemble_padded_batch(shelves, reference_ts, self.config)
        max_diff = 0.0
        mismatches: list[str] = []
        numeric_fields = (
            "short_decay_minutes",
            "long_decay_minutes",
            "completion_rate",
            "short_to_long_ratio",
            "positive_engagement_score",
        )
        for shelf in shelves:
            single = assemble_single_reader(shelf, reference_ts, self.config)
            batched = batch_report.features[shelf.reader_id]
            if single.shelf_status != batched.shelf_status:
                mismatches.append(f"{shelf.reader_id}:status")
            for fname in numeric_fields:
                diff = abs(getattr(single, fname) - getattr(batched, fname))
                if diff > max_diff:
                    max_diff = diff
                if diff > atol:
                    mismatches.append(f"{shelf.reader_id}:{fname}={diff:.3e}")
        return {
            "invariant": not mismatches,
            "max_abs_diff": max_diff,
            "checked_readers": len(shelves),
            "batch_max_seq_len": batch_report.batch_max_seq_len,
            "mismatches": mismatches,
        }
