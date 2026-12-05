"""Public facade for M1 reader long/short bookshelf slice loader."""

from __future__ import annotations

from book_rec_features.reader_slice_loader.contracts import (
    AssembledReaderFeatures,
    BatchSliceReport,
    ReaderShelfSlice,
    ReadingEvent,
    ShelfStatus,
    SliceAssemblyConfig,
)
from book_rec_features.reader_slice_loader.service import ReaderSliceService

__all__ = [
    "AssembledReaderFeatures",
    "BatchSliceReport",
    "ReaderShelfSlice",
    "ReaderSliceService",
    "ReadingEvent",
    "ShelfStatus",
    "SliceAssemblyConfig",
]
