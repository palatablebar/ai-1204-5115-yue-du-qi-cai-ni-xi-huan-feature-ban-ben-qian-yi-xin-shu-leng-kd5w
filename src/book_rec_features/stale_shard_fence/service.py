"""Public service facade for reading shard freshness evaluation and flag injection."""

from __future__ import annotations

from typing import Any, Sequence

from book_rec_features.catalog_version_shim.contracts import ActiveViewState
from book_rec_features.reader_slice_loader.contracts import ReaderShelfSlice
from book_rec_features.stale_shard_fence.contracts import (
    ShardFreshnessReport,
    StaleFenceConfig,
)
from book_rec_features.stale_shard_fence.freshness_guard import (
    evaluate_shard_freshness,
    inject_freshness_degradation,
)


class StaleShardFenceService:
    """Evaluates shard lag watermarks and injects degradation flags into ranking features."""

    def __init__(self, config: StaleFenceConfig | None = None) -> None:
        self.config = config or StaleFenceConfig()

    def inspect_reader(
        self,
        shelf: ReaderShelfSlice,
        request_ts: str | float,
        active_view: ActiveViewState,
    ) -> ShardFreshnessReport:
        """Evaluate freshness for one reader shelf under the active feature view."""
        return evaluate_shard_freshness(
            shelf=shelf,
            request_ts=request_ts,
            view_id=active_view.active_view_id,
            config=self.config,
        )

    def inspect_batch(
        self,
        shelves: Sequence[ReaderShelfSlice],
        request_ts: str | float,
        active_view: ActiveViewState,
    ) -> dict[str, ShardFreshnessReport]:
        """Evaluate freshness watermarks for a batch of reader slices."""
        return {
            shelf.reader_id: self.inspect_reader(shelf, request_ts, active_view)
            for shelf in shelves
        }

    def apply_degradation(
        self,
        raw_features: dict[str, Any],
        report: ShardFreshnessReport,
    ) -> dict[str, Any]:
        """Apply freshness decay and degradation flag fields onto a feature dict."""
        return inject_freshness_degradation(raw_features, report, self.config)

    def summarize_batch(self, reports: dict[str, ShardFreshnessReport]) -> dict[str, Any]:
        """Aggregate degraded shard counts and inversion counts for observability."""
        total = len(reports)
        degraded = sum(1 for item in reports.values() if item.is_degraded)
        inverted = sum(1 for item in reports.values() if item.watermark_inverted)
        return {
            "total_readers": total,
            "fresh_readers": total - degraded,
            "degraded_readers": degraded,
            "watermark_inversions": inverted,
        }
