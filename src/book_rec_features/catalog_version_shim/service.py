"""Public service facade for feature-view version registration and WAL migration."""

from __future__ import annotations

from typing import Any, Sequence

from book_rec_features.catalog_version_shim.contracts import (
    ActiveViewState,
    IntervalConflict,
    MigrationOutcome,
    ViewVersionSpec,
)
from book_rec_features.catalog_version_shim.version_migrator import (
    WalCatalogStore,
    detect_interval_conflicts,
    migrate_feature_payload,
)
from book_rec_features.core.reading_wal_db import ReadingWalDB


class CatalogVersionService:
    """Manages feature-view schemas, interval validation, and optimistic WAL migration."""

    def __init__(self, db: ReadingWalDB) -> None:
        self._store = WalCatalogStore(db)

    def register_catalog(self, raw_views: Sequence[dict[str, Any]]) -> list[ViewVersionSpec]:
        """Idempotently register a list of view specs if not already present."""
        registered: list[ViewVersionSpec] = []
        for item in raw_views:
            spec = ViewVersionSpec.from_dict(item)
            existing = self._store.get_view(spec.view_id)
            if existing is not None:
                registered.append(existing)
                continue
            registered.append(self._store.register_view(spec, expected_revision=0))
        return registered

    def register_view(
        self,
        spec: ViewVersionSpec | dict[str, Any],
        expected_revision: int | None = None,
    ) -> ViewVersionSpec:
        """Register a new view or update an existing view under optimistic lock."""
        typed = spec if isinstance(spec, ViewVersionSpec) else ViewVersionSpec.from_dict(spec)
        return self._store.register_view(typed, expected_revision=expected_revision)

    def check_overlap(self, candidate: ViewVersionSpec | dict[str, Any]) -> list[IntervalConflict]:
        """Dry-run half-open effective interval conflict check against persisted views."""
        typed = candidate if isinstance(candidate, ViewVersionSpec) else ViewVersionSpec.from_dict(candidate)
        return detect_interval_conflicts(typed, self._store.list_views())

    def activate_view(
        self,
        view_id: str,
        expected_revision: int,
        encoder_digest: str = "",
    ) -> ActiveViewState:
        """Commit active feature view pointer in SQLite WAL using optimistic lock."""
        return self._store.commit_active_view(
            view_id=view_id,
            expected_revision=expected_revision,
            encoder_digest=encoder_digest,
        )

    def ensure_active_view(self, default_view_id: str, encoder_digest: str = "") -> ActiveViewState:
        """Return active view pointer or initialize it to default_view_id if unset."""
        current = self._store.get_active_view()
        if current is not None:
            return current
        return self._store.commit_active_view(
            view_id=default_view_id,
            expected_revision=0,
            encoder_digest=encoder_digest,
        )

    def get_active_view(self) -> ActiveViewState | None:
        """Return currently committed active feature view state."""
        return self._store.get_active_view()

    def get_view(self, view_id: str) -> ViewVersionSpec | None:
        """Return registered ViewVersionSpec by view_id."""
        return self._store.get_view(view_id)

    def list_views(self) -> list[ViewVersionSpec]:
        """List all registered feature views."""
        return self._store.list_views()

    def resolve_for_timestamp(self, query_ts: str | float) -> ViewVersionSpec | None:
        """Resolve which view is active at query_ts under half-open [start, end) semantics."""
        return self._store.resolve_view_for_timestamp(query_ts)

    def migrate_payload(
        self,
        raw_features: dict[str, Any],
        target_view_id: str | None = None,
    ) -> MigrationOutcome:
        """Migrate raw feature payload to target_view_id or currently active view."""
        if target_view_id is None:
            active = self._store.get_active_view()
            if active is None:
                raise RuntimeError("No active feature view committed in WAL catalog")
            target_view_id = active.active_view_id
        spec = self._store.get_view(target_view_id)
        if spec is None:
            raise KeyError(f"Unknown target view_id: {target_view_id}")
        return migrate_feature_payload(raw_features, spec)
