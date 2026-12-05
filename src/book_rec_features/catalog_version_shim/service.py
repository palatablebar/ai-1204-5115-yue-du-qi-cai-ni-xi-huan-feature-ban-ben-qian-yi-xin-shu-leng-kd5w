"""Public service facade for feature-view version registration and WAL migration."""

from __future__ import annotations

from typing import Any, Sequence

from book_rec_features.catalog_version_shim.contracts import (
    ActiveViewState,
    IntervalConflict,
    MigrationOutcome,
    ViewMigrationLineage,
    ViewVersionSpec,
)
from book_rec_features.catalog_version_shim.version_migrator import (
    WalCatalogStore,
    detect_interval_conflicts,
    evaluate_view_window,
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

    def evaluate_window(
        self,
        view: ViewVersionSpec | dict[str, Any],
        query_ts: str | float,
        *,
        raise_on_violation: bool = True,
    ) -> dict[str, Any]:
        """Check query_ts against a view's effective half-open window."""
        typed = view if isinstance(view, ViewVersionSpec) else ViewVersionSpec.from_dict(view)
        return evaluate_view_window(typed, query_ts, raise_on_violation=raise_on_violation)

    def assert_request_window(self, view_id: str, request_ts: str | float) -> dict[str, Any]:
        """Load a registered view and hard-verify the request timestamp sits in its window."""
        spec = self._store.get_view(view_id)
        if spec is None:
            raise KeyError(f"Unknown target view_id: {view_id}")
        return evaluate_view_window(spec, request_ts, raise_on_violation=True)

    def build_request_binding(
        self,
        spec: ViewVersionSpec,
        global_active: ActiveViewState | None,
        encoder_digest: str = "",
    ) -> ActiveViewState:
        """Build a transient per-request view binding WITHOUT touching the global pointer.

        The binding carries the selected view's immutable schema contract. Its
        revision mirrors the committed pointer revision only when the request
        selects the very view currently pointed at; for a coexisting non-active
        view it carries the registered spec revision so callers never mistake a
        read-time binding for an optimistic-lock migration revision.
        """
        if global_active is not None and global_active.active_view_id == spec.view_id:
            revision_no = global_active.revision_no
            committed_at_ts = global_active.committed_at_ts
        else:
            revision_no = spec.revision_no
            committed_at_ts = 0.0
        return ActiveViewState(
            active_view_id=spec.view_id,
            schema_version=spec.schema_version,
            revision_no=revision_no,
            schema_digest=spec.schema_digest,
            encoder_digest=encoder_digest,
            committed_at_ts=committed_at_ts,
            feature_names=spec.feature_names,
        )

    def record_committed_migration(
        self,
        *,
        before: ActiveViewState | None,
        committed: ActiveViewState,
        expected_revision: int,
        encoder_digest: str,
        evicted_cache_count: int,
        remaining_cache_entries: int,
    ) -> ViewMigrationLineage:
        """Persist the blood-lineage record of a committed optimistic migration."""
        return self._store.record_committed_migration(
            before=before,
            committed=committed,
            expected_revision=expected_revision,
            encoder_digest=encoder_digest,
            evicted_cache_count=evicted_cache_count,
            remaining_cache_entries=remaining_cache_entries,
        )

    def list_migration_lineage(self, limit: int = 50) -> list[ViewMigrationLineage]:
        """List persisted view-migration lineage records, newest first."""
        return self._store.list_migration_lineage(limit=limit)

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
