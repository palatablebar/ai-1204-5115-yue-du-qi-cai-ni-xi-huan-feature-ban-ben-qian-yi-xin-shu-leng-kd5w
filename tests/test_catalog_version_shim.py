"""Unit tests for M2 catalog_version_shim covering  and ."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from book_rec_features.catalog_version_shim import (
    CatalogVersionService,
    IntervalOverlapError,
    StaleRevisionError,
    ViewVersionSpec,
)
from book_rec_features.core.reading_wal_db import ReadingWalDB


class TestCatalogVersionShim(unittest.TestCase):
    """Verify half-open effective intervals and WAL optimistic locking."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test_catalog_shim_")
        self.db = ReadingWalDB(Path(self._tmp.name) / "catalog.db")
        self.svc = CatalogVersionService(self.db)
        self.v1 = ViewVersionSpec(
            view_id="fv_v1",
            schema_version=1,
            effective_from="2026-01-01T00:00:00Z",
            effective_to="2026-04-01T00:00:00Z",
            feature_names=("short_decay_minutes", "long_decay_minutes", "cold_prior_score"),
            default_fills={"cold_prior_score": 0.18},
        )
        self.v2 = ViewVersionSpec(
            view_id="fv_v2",
            schema_version=2,
            effective_from="2026-04-01T00:00:00Z",
            effective_to="2026-07-01T00:00:00Z",
            feature_names=(
                "short_decay_minutes",
                "long_decay_minutes",
                "cold_prior_score",
                "calibrated_finish_prob",
            ),
            field_renames={"short_minutes_7d": "short_decay_minutes"},
            default_fills={"cold_prior_score": 0.18, "calibrated_finish_prob": 0.22},
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_adjacent_half_open_intervals_accepted(self) -> None:
        """Adjacent [t0, t1) and [t1, t2) intervals do not conflict and resolve cleanly."""
        self.svc.register_view(self.v1, expected_revision=0)
        self.svc.register_view(self.v2, expected_revision=0)
        resolved_before = self.svc.resolve_for_timestamp("2026-03-31T23:59:59Z")
        resolved_boundary = self.svc.resolve_for_timestamp("2026-04-01T00:00:00Z")
        self.assertIsNotNone(resolved_before)
        self.assertIsNotNone(resolved_boundary)
        assert resolved_before is not None and resolved_boundary is not None
        self.assertEqual(resolved_before.view_id, "fv_v1")
        self.assertEqual(resolved_boundary.view_id, "fv_v2")

    def test_overlapping_effective_intervals_rejected(self) -> None:
        """Overlapping view effective intervals raise IntervalOverlapError with details."""
        self.svc.register_view(self.v1, expected_revision=0)
        overlapping = ViewVersionSpec(
            view_id="fv_overlap",
            schema_version=2,
            effective_from="2026-03-15T00:00:00Z",
            effective_to="2026-05-01T00:00:00Z",
            feature_names=("short_decay_minutes",),
        )
        with self.assertRaises(IntervalOverlapError) as ctx:
            self.svc.register_view(overlapping, expected_revision=0)
        self.assertEqual(len(ctx.exception.conflicts), 1)
        self.assertEqual(ctx.exception.conflicts[0].existing_view_id, "fv_v1")

    def test_optimistic_lock_rejects_stale_active_view_commit(self) -> None:
        """Stale revision commit to active_view_pointer raises StaleRevisionError."""
        self.svc.register_view(self.v1, expected_revision=0)
        self.svc.register_view(self.v2, expected_revision=0)
        state1 = self.svc.activate_view("fv_v1", expected_revision=0)
        self.assertEqual(state1.revision_no, 1)

        state2 = self.svc.activate_view("fv_v2", expected_revision=1)
        self.assertEqual(state2.revision_no, 2)

        with self.assertRaises(StaleRevisionError) as ctx:
            self.svc.activate_view("fv_v1", expected_revision=1)
        self.assertEqual(ctx.exception.expected_revision, 1)
        self.assertEqual(ctx.exception.current_revision, 2)

        persisted = self.svc.get_active_view()
        self.assertIsNotNone(persisted)
        assert persisted is not None
        self.assertEqual(persisted.active_view_id, "fv_v2")
        self.assertEqual(persisted.revision_no, 2)

    def test_optimistic_lock_rejects_stale_spec_update(self) -> None:
        """Updating an existing view spec requires matching current revision_no."""
        reg = self.svc.register_view(self.v1, expected_revision=0)
        self.assertEqual(reg.revision_no, 1)

        updated_v1 = ViewVersionSpec(
            view_id="fv_v1",
            schema_version=1,
            effective_from="2026-01-01T00:00:00Z",
            effective_to="2026-04-01T00:00:00Z",
            feature_names=("short_decay_minutes", "long_decay_minutes", "cold_prior_score"),
            default_fills={"cold_prior_score": 0.21},
        )
        reg2 = self.svc.register_view(updated_v1, expected_revision=1)
        self.assertEqual(reg2.revision_no, 2)

        with self.assertRaises(StaleRevisionError):
            self.svc.register_view(updated_v1, expected_revision=1)

    def test_migrate_payload_renames_defaults_and_drops_extra(self) -> None:
        """Payload shim applies field renames, fills new columns, and drops deprecated fields."""
        self.svc.register_view(self.v2, expected_revision=0)
        self.svc.activate_view("fv_v2", expected_revision=0)
        outcome = self.svc.migrate_payload(
            {
                "short_minutes_7d": 24.5,
                "long_decay_minutes": 110.2,
                "legacy_unused_col": 99.0,
            }
        )
        self.assertEqual(outcome.applied_renames, {"short_minutes_7d": "short_decay_minutes"})
        self.assertIn("calibrated_finish_prob", outcome.defaulted_fields)
        self.assertEqual(outcome.dropped_fields, ("legacy_unused_col",))
        self.assertEqual(len(outcome.ordered_vector), 4)
        self.assertAlmostEqual(outcome.migrated_features["short_decay_minutes"], 24.5)
        self.assertAlmostEqual(outcome.migrated_features["calibrated_finish_prob"], 0.22)

    def test_migrate_payload_coerces_non_finite_to_default(self) -> None:
        """Non-finite feature values are safely coerced to schema defaults with warning."""
        self.svc.register_view(self.v2, expected_revision=0)
        outcome = self.svc.migrate_payload(
            {
                "short_decay_minutes": float("nan"),
                "long_decay_minutes": 50.0,
                "cold_prior_score": float("inf"),
            },
            target_view_id="fv_v2",
        )
        self.assertEqual(outcome.migrated_features["short_decay_minutes"], 0.0)
        self.assertEqual(outcome.migrated_features["cold_prior_score"], 0.18)
        self.assertGreaterEqual(len(outcome.warnings), 2)

    def test_wal_journal_mode_enabled_on_db(self) -> None:
        """Catalog store runs on SQLite WAL mode."""
        self.assertEqual(self.db.journal_mode(), "wal")


if __name__ == "__main__":
    unittest.main()
