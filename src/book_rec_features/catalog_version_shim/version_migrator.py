"""Half-open interval overlap verification, SQLite WAL optimistic locking, and payload migration."""

from __future__ import annotations

import json
import math
import time
from typing import Any, Sequence

from book_rec_features.catalog_version_shim.contracts import (
    ActiveViewState,
    IntervalConflict,
    IntervalOverlapError,
    MigrationOutcome,
    StaleRevisionError,
    ViewVersionSpec,
)
from book_rec_features.core.reading_wal_db import ReadingWalDB, parse_utc_timestamp


def detect_interval_conflicts(
    candidate: ViewVersionSpec,
    existing_views: Sequence[ViewVersionSpec],
) -> list[IntervalConflict]:
    """Check half-open [effective_from, effective_to) interval overlap against existing views.

    adjacent intervals [t0, t1) and [t1, t2) are disjoint and valid,
    whereas any strictly positive intersection max(s1, s2) < min(e1, e2) is flagged.
    """
    cand_start = candidate.effective_from_ts
    cand_end = candidate.effective_to_ts
    if cand_end <= cand_start:
        raise ValueError(
            f"Invalid half-open interval for {candidate.view_id}: "
            f"effective_to ({candidate.effective_to}) must exceed effective_from ({candidate.effective_from})"
        )

    conflicts: list[IntervalConflict] = []
    for other in existing_views:
        if other.view_id == candidate.view_id:
            continue
        other_start = other.effective_from_ts
        other_end = other.effective_to_ts
        overlap_start = max(cand_start, other_start)
        overlap_end = min(cand_end, other_end)
        if overlap_start < overlap_end:
            conflicts.append(
                IntervalConflict(
                    existing_view_id=other.view_id,
                    candidate_view_id=candidate.view_id,
                    overlap_start_ts=overlap_start,
                    overlap_end_ts=overlap_end,
                )
            )
    return conflicts


class WalCatalogStore:
    """SQLite WAL repository for feature-view versions with optimistic concurrency control."""

    def __init__(self, db: ReadingWalDB) -> None:
        self.db = db

    def list_views(self) -> list[ViewVersionSpec]:
        """Return all registered feature view specs ordered by effective_from."""
        with self.db.readonly() as conn:
            rows = conn.execute(
                "SELECT spec_json, revision_no FROM feature_view_versions ORDER BY effective_from_ts ASC;"
            ).fetchall()
        specs: list[ViewVersionSpec] = []
        for row in rows:
            parsed = json.loads(row["spec_json"])
            parsed["revision_no"] = int(row["revision_no"])
            specs.append(ViewVersionSpec.from_dict(parsed))
        return specs

    def get_view(self, view_id: str) -> ViewVersionSpec | None:
        """Fetch a single feature view specification by view_id."""
        with self.db.readonly() as conn:
            row = conn.execute(
                "SELECT spec_json, revision_no FROM feature_view_versions WHERE view_id = ?;",
                (view_id,),
            ).fetchone()
        if row is None:
            return None
        parsed = json.loads(row["spec_json"])
        parsed["revision_no"] = int(row["revision_no"])
        return ViewVersionSpec.from_dict(parsed)

    def register_view(
        self,
        spec: ViewVersionSpec,
        expected_revision: int | None = None,
        now_ts: float | None = None,
    ) -> ViewVersionSpec:
        """Register or update a view spec with  interval check and  optimistic lock."""
        now = float(now_ts) if now_ts is not None else time.time()
        with self.db.transaction() as conn:
            existing_rows = conn.execute(
                "SELECT view_id, spec_json, revision_no FROM feature_view_versions;"
            ).fetchall()
            existing_specs: list[ViewVersionSpec] = []
            current_rev: int | None = None
            for row in existing_rows:
                data = json.loads(row["spec_json"])
                data["revision_no"] = int(row["revision_no"])
                loaded = ViewVersionSpec.from_dict(data)
                existing_specs.append(loaded)
                if loaded.view_id == spec.view_id:
                    current_rev = int(row["revision_no"])

            conflicts = detect_interval_conflicts(spec, existing_specs)
            if conflicts:
                raise IntervalOverlapError(
                    f"View {spec.view_id} overlaps with {[c.existing_view_id for c in conflicts]}",
                    conflicts=conflicts,
                )

            if current_rev is None:
                if expected_revision is not None and expected_revision != 0:
                    raise StaleRevisionError(spec.view_id, expected_revision, 0)
                new_rev = 1
                updated_spec = ViewVersionSpec.from_dict({**spec.to_dict(), "revision_no": new_rev})
                conn.execute(
                    """
                    INSERT INTO feature_view_versions (
                        view_id, schema_version, revision_no, effective_from_ts,
                        effective_to_ts, schema_digest, spec_json, status, updated_at_ts
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 'REGISTERED', ?);
                    """,
                    (
                        updated_spec.view_id,
                        updated_spec.schema_version,
                        new_rev,
                        updated_spec.effective_from_ts,
                        updated_spec.effective_to_ts,
                        updated_spec.schema_digest,
                        json.dumps(updated_spec.to_dict(), ensure_ascii=False, sort_keys=True),
                        now,
                    ),
                )
                return updated_spec

            if expected_revision is None or expected_revision != current_rev:
                raise StaleRevisionError(
                    spec.view_id,
                    -1 if expected_revision is None else expected_revision,
                    current_rev,
                )
            new_rev = current_rev + 1
            updated_spec = ViewVersionSpec.from_dict({**spec.to_dict(), "revision_no": new_rev})
            cursor = conn.execute(
                """
                UPDATE feature_view_versions
                SET schema_version = ?, revision_no = ?, effective_from_ts = ?,
                    effective_to_ts = ?, schema_digest = ?, spec_json = ?, updated_at_ts = ?
                WHERE view_id = ? AND revision_no = ?;
                """,
                (
                    updated_spec.schema_version,
                    new_rev,
                    updated_spec.effective_from_ts,
                    updated_spec.effective_to_ts,
                    updated_spec.schema_digest,
                    json.dumps(updated_spec.to_dict(), ensure_ascii=False, sort_keys=True),
                    now,
                    updated_spec.view_id,
                    expected_revision,
                ),
            )
            if cursor.rowcount != 1:
                raise StaleRevisionError(spec.view_id, expected_revision, current_rev)
            return updated_spec

    def resolve_view_for_timestamp(self, query_ts: str | float) -> ViewVersionSpec | None:
        """Select the unique view whose half-open interval [start, end) contains query_ts."""
        ts = parse_utc_timestamp(query_ts)
        with self.db.readonly() as conn:
            row = conn.execute(
                """
                SELECT spec_json, revision_no FROM feature_view_versions
                WHERE effective_from_ts <= ? AND ? < effective_to_ts
                ORDER BY effective_from_ts ASC LIMIT 1;
                """,
                (ts, ts),
            ).fetchone()
        if row is None:
            return None
        parsed = json.loads(row["spec_json"])
        parsed["revision_no"] = int(row["revision_no"])
        return ViewVersionSpec.from_dict(parsed)

    def get_active_view(self) -> ActiveViewState | None:
        """Read the current committed active view pointer from SQLite WAL."""
        with self.db.readonly() as conn:
            ptr = conn.execute(
                "SELECT * FROM active_view_pointer WHERE singleton_id = 1;"
            ).fetchone()
            if ptr is None:
                return None
            view_row = conn.execute(
                "SELECT spec_json FROM feature_view_versions WHERE view_id = ?;",
                (ptr["active_view_id"],),
            ).fetchone()
        feature_names: tuple[str, ...] = ()
        if view_row is not None:
            spec_data = json.loads(view_row["spec_json"])
            feature_names = tuple(str(x) for x in spec_data.get("feature_names", ()))
        return ActiveViewState(
            active_view_id=str(ptr["active_view_id"]),
            schema_version=int(ptr["schema_version"]),
            revision_no=int(ptr["revision_no"]),
            schema_digest=str(ptr["schema_digest"]),
            encoder_digest=str(ptr["encoder_digest"]),
            committed_at_ts=float(ptr["committed_at_ts"]),
            feature_names=feature_names,
        )

    def commit_active_view(
        self,
        view_id: str,
        expected_revision: int,
        encoder_digest: str = "",
        now_ts: float | None = None,
    ) -> ActiveViewState:
        """Switch the active feature view using  optimistic revision locking."""
        now = float(now_ts) if now_ts is not None else time.time()
        with self.db.transaction() as conn:
            view_row = conn.execute(
                "SELECT spec_json, schema_version, schema_digest FROM feature_view_versions WHERE view_id = ?;",
                (view_id,),
            ).fetchone()
            if view_row is None:
                raise KeyError(f"Feature view not registered: {view_id}")

            spec_data = json.loads(view_row["spec_json"])
            feature_names = tuple(str(x) for x in spec_data.get("feature_names", ()))
            ptr = conn.execute(
                "SELECT revision_no, encoder_digest FROM active_view_pointer WHERE singleton_id = 1;"
            ).fetchone()

            if ptr is None:
                if expected_revision != 0:
                    raise StaleRevisionError("active_view_pointer", expected_revision, 0)
                new_rev = 1
                conn.execute(
                    """
                    INSERT INTO active_view_pointer (
                        singleton_id, active_view_id, schema_version, revision_no,
                        schema_digest, encoder_digest, committed_at_ts
                    ) VALUES (1, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        view_id,
                        int(view_row["schema_version"]),
                        new_rev,
                        str(view_row["schema_digest"]),
                        encoder_digest,
                        now,
                    ),
                )
            else:
                current_rev = int(ptr["revision_no"])
                if expected_revision != current_rev:
                    raise StaleRevisionError("active_view_pointer", expected_revision, current_rev)
                new_rev = current_rev + 1
                effective_enc = encoder_digest if encoder_digest else str(ptr["encoder_digest"])
                cursor = conn.execute(
                    """
                    UPDATE active_view_pointer
                    SET active_view_id = ?, schema_version = ?, revision_no = ?,
                        schema_digest = ?, encoder_digest = ?, committed_at_ts = ?
                    WHERE singleton_id = 1 AND revision_no = ?;
                    """,
                    (
                        view_id,
                        int(view_row["schema_version"]),
                        new_rev,
                        str(view_row["schema_digest"]),
                        effective_enc,
                        now,
                        expected_revision,
                    ),
                )
                if cursor.rowcount != 1:
                    raise StaleRevisionError("active_view_pointer", expected_revision, current_rev)
                encoder_digest = effective_enc

        return ActiveViewState(
            active_view_id=view_id,
            schema_version=int(view_row["schema_version"]),
            revision_no=new_rev,
            schema_digest=str(view_row["schema_digest"]),
            encoder_digest=encoder_digest,
            committed_at_ts=now,
            feature_names=feature_names,
        )


def migrate_feature_payload(
    raw_features: dict[str, Any],
    target_spec: ViewVersionSpec,
) -> MigrationOutcome:
    """Adapt an arbitrary raw feature dictionary to match target_spec exactly."""
    working: dict[str, Any] = {}
    applied_renames: dict[str, str] = {}
    warnings: list[str] = []

    for key, val in raw_features.items():
        mapped_key = target_spec.field_renames.get(key, key)
        if mapped_key != key:
            applied_renames[key] = mapped_key
            if mapped_key in raw_features:
                warnings.append(f"rename_shadowed:{key}->{mapped_key}")
                continue
        working[mapped_key] = val

    allowed = set(target_spec.feature_names)
    dropped = tuple(sorted(k for k in working if k not in allowed))
    migrated: dict[str, float] = {}
    defaulted: list[str] = []

    for fname in target_spec.feature_names:
        if fname not in working or working[fname] is None:
            fill_val = float(target_spec.default_fills.get(fname, 0.0))
            migrated[fname] = fill_val
            defaulted.append(fname)
            continue
        raw_val = working[fname]
        try:
            num = float(raw_val)
            if not math.isfinite(num):
                raise ValueError("non_finite")
            migrated[fname] = round(num, 8)
        except (TypeError, ValueError):
            fill_val = float(target_spec.default_fills.get(fname, 0.0))
            migrated[fname] = fill_val
            defaulted.append(fname)
            warnings.append(f"coerced_default:{fname}")

    ordered_vector = tuple(migrated[fname] for fname in target_spec.feature_names)
    return MigrationOutcome(
        target_view_id=target_spec.view_id,
        target_schema_digest=target_spec.schema_digest,
        migrated_features=migrated,
        ordered_vector=ordered_vector,
        applied_renames=applied_renames,
        defaulted_fields=tuple(defaulted),
        dropped_fields=dropped,
        warnings=tuple(warnings),
    )
