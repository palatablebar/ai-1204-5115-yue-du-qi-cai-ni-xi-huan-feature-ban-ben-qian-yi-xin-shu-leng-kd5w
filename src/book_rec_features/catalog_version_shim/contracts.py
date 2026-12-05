"""Data contracts and exceptions for feature-view versioning and schema migration."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from book_rec_features.core.reading_wal_db import canonical_digest, parse_utc_timestamp


class IntervalOverlapError(ValueError):
    """Raised when a feature view effective interval [start, end) overlaps another view."""

    def __init__(self, message: str, conflicts: list[IntervalConflict]) -> None:
        super().__init__(message)
        self.conflicts = conflicts


class StaleRevisionError(RuntimeError):
    """Raised when an optimistic-lock commit uses an outdated revision number."""

    def __init__(self, target_id: str, expected_revision: int, current_revision: int) -> None:
        super().__init__(
            f"Stale revision for {target_id}: expected={expected_revision}, current={current_revision}"
        )
        self.target_id = target_id
        self.expected_revision = expected_revision
        self.current_revision = current_revision


class ViewEffectiveWindowError(ValueError):
    """Raised when a pack/query request timestamp is outside a view's half-open effective window."""

    reason_code = "VIEW_OUTSIDE_EFFECTIVE_WINDOW"

    def __init__(
        self,
        view_id: str,
        request_ts: str | float,
        effective_from: str,
        effective_to: str,
        request_epoch_ts: float | None = None,
    ) -> None:
        super().__init__(
            f"View {view_id} is not effective at request_ts={request_ts}: "
            f"request time must fall in the half-open window [{effective_from}, {effective_to})"
        )
        self.view_id = view_id
        self.request_ts = request_ts
        self.effective_from = effective_from
        self.effective_to = effective_to
        self.request_epoch_ts = request_epoch_ts
        self.code = self.reason_code

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.reason_code,
            "view_id": self.view_id,
            "request_ts": self.request_ts,
            "request_epoch_ts": self.request_epoch_ts,
            "effective_from": self.effective_from,
            "effective_to": self.effective_to,
        }


@dataclass(frozen=True)
class IntervalConflict:
    """Describes an overlapping half-open effective time interval between two views."""

    existing_view_id: str
    candidate_view_id: str
    overlap_start_ts: float
    overlap_end_ts: float
    reason_code: str = "EFFECTIVE_INTERVAL_OVERLAP"

    def to_dict(self) -> dict[str, Any]:
        return {
            "existing_view_id": self.existing_view_id,
            "candidate_view_id": self.candidate_view_id,
            "overlap_start_ts": self.overlap_start_ts,
            "overlap_end_ts": self.overlap_end_ts,
            "reason_code": self.reason_code,
        }


@dataclass(frozen=True)
class ViewVersionSpec:
    """Immutable specification of a ranking feature view version and migration map."""

    view_id: str
    schema_version: int
    effective_from: str
    effective_to: str
    feature_names: tuple[str, ...]
    field_renames: dict[str, str] = field(default_factory=dict)
    required_types: dict[str, str] = field(default_factory=dict)
    default_fills: dict[str, float] = field(default_factory=dict)
    revision_no: int = 1

    @property
    def effective_from_ts(self) -> float:
        return parse_utc_timestamp(self.effective_from)

    @property
    def effective_to_ts(self) -> float:
        return parse_utc_timestamp(self.effective_to)

    @property
    def schema_digest(self) -> str:
        payload = {
            "view_id": self.view_id,
            "schema_version": self.schema_version,
            "effective_from": self.effective_from,
            "effective_to": self.effective_to,
            "feature_names": list(self.feature_names),
            "field_renames": dict(sorted(self.field_renames.items())),
            "required_types": dict(sorted(self.required_types.items())),
            "default_fills": dict(sorted(self.default_fills.items())),
        }
        return canonical_digest(payload)

    def to_dict(self) -> dict[str, Any]:
        return {
            "view_id": self.view_id,
            "schema_version": self.schema_version,
            "effective_from": self.effective_from,
            "effective_to": self.effective_to,
            "feature_names": list(self.feature_names),
            "field_renames": dict(self.field_renames),
            "required_types": dict(self.required_types),
            "default_fills": dict(self.default_fills),
            "revision_no": self.revision_no,
            "schema_digest": self.schema_digest,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> ViewVersionSpec:
        return cls(
            view_id=str(raw["view_id"]),
            schema_version=int(raw["schema_version"]),
            effective_from=str(raw["effective_from"]),
            effective_to=str(raw["effective_to"]),
            feature_names=tuple(str(x) for x in raw.get("feature_names", ())),
            field_renames={str(k): str(v) for k, v in (raw.get("field_renames") or {}).items()},
            required_types={str(k): str(v) for k, v in (raw.get("required_types") or {}).items()},
            default_fills={str(k): float(v) for k, v in (raw.get("default_fills") or {}).items()},
            revision_no=int(raw.get("revision_no", 1)),
        )


@dataclass(frozen=True)
class ActiveViewState:
    """Committed active feature-view pointer persisted in SQLite WAL."""

    active_view_id: str
    schema_version: int
    revision_no: int
    schema_digest: str
    encoder_digest: str
    committed_at_ts: float
    feature_names: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "active_view_id": self.active_view_id,
            "schema_version": self.schema_version,
            "revision_no": self.revision_no,
            "schema_digest": self.schema_digest,
            "encoder_digest": self.encoder_digest,
            "committed_at_ts": self.committed_at_ts,
            "feature_names": list(self.feature_names),
        }


@dataclass(frozen=True)
class MigrationOutcome:
    """Result of adapting a raw feature mapping to a target view schema contract."""

    target_view_id: str
    target_schema_digest: str
    migrated_features: dict[str, float]
    ordered_vector: tuple[float, ...]
    applied_renames: dict[str, str]
    defaulted_fields: tuple[str, ...]
    dropped_fields: tuple[str, ...]
    warnings: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "target_view_id": self.target_view_id,
            "target_schema_digest": self.target_schema_digest,
            "migrated_features": dict(self.migrated_features),
            "ordered_vector": list(self.ordered_vector),
            "applied_renames": dict(self.applied_renames),
            "defaulted_fields": list(self.defaulted_fields),
            "dropped_fields": list(self.dropped_fields),
            "warnings": list(self.warnings),
        }


@dataclass(frozen=True)
class ViewMigrationLineage:
    """Immutable blood-lineage record for one committed active-view migration.

    A row is written only after the optimistic-lock pointer commit succeeds and
    the aligned cache eviction finishes, so a failed migration never produces a
    lineage transition and never disturbs the previous active version.
    """

    lineage_id: str
    from_view_id: str
    from_revision_no: int
    to_view_id: str
    expected_revision: int
    committed_revision_no: int
    from_schema_digest: str
    to_schema_digest: str
    encoder_digest: str
    status: str
    reason_code: str
    error_message: str
    evicted_cache_count: int
    remaining_cache_entries: int
    created_at_ts: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "lineage_id": self.lineage_id,
            "from_view_id": self.from_view_id,
            "from_revision_no": self.from_revision_no,
            "to_view_id": self.to_view_id,
            "expected_revision": self.expected_revision,
            "committed_revision_no": self.committed_revision_no,
            "from_schema_digest": self.from_schema_digest,
            "to_schema_digest": self.to_schema_digest,
            "encoder_digest": self.encoder_digest,
            "status": self.status,
            "reason_code": self.reason_code,
            "error_message": self.error_message,
            "evicted_cache_count": self.evicted_cache_count,
            "remaining_cache_entries": self.remaining_cache_entries,
            "created_at_ts": self.created_at_ts,
        }
