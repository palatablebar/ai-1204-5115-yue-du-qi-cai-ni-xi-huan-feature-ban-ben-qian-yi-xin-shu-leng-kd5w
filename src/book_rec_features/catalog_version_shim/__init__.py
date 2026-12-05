"""Public facade for M2 feature-view catalog version shim and WAL migrator."""

from __future__ import annotations

from book_rec_features.catalog_version_shim.contracts import (
    ActiveViewState,
    IntervalConflict,
    IntervalOverlapError,
    MigrationOutcome,
    StaleRevisionError,
    ViewVersionSpec,
)
from book_rec_features.catalog_version_shim.service import CatalogVersionService

__all__ = [
    "ActiveViewState",
    "CatalogVersionService",
    "IntervalConflict",
    "IntervalOverlapError",
    "MigrationOutcome",
    "StaleRevisionError",
    "ViewVersionSpec",
]
