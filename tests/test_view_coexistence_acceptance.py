"""Acceptance tests for view-pack isolation, effective-window fencing, coexistence cache,
and optimistic-lock migration with blood-lineage recording.

These tests exercise the EXISTING entry points (ReaderFeaturePipeline, the
``book-rec-features`` CLI main, and the stdlib HTTP API) and verify the
requirements of the view-coexistence fix end to end:

* packing with an explicit view never rewrites the global active pointer;
* a specified-view pack never deletes other views' cached features;
* request timestamp must lie inside the selected view's half-open window;
* migration goes through the optimistic-lock entry and persists lineage;
* a failed (stale) migration leaves the previous active view and its cache intact.
"""

from __future__ import annotations

import io
import json
import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch
import urllib.error
import urllib.request

from book_rec_features.catalog_version_shim import (
    StaleRevisionError,
    ViewEffectiveWindowError,
)
from book_rec_features.cli import (
    DEFAULT_CATALOG_PATH,
    DEFAULT_NORMAL_DATA_PATH,
    ReaderFeaturePipeline,
    main as cli_main,
)
from book_rec_features.server import create_server


def _load_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


class TestViewCoexistenceAcceptance(unittest.TestCase):
    """End-to-end acceptance via the current bookshelf pack and migration entries."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test_view_coex_")
        self.tmp_dir = Path(self._tmp.name)
        self.catalog_data = _load_json(DEFAULT_CATALOG_PATH)
        self.normal_data = _load_json(DEFAULT_NORMAL_DATA_PATH)

        # 2026-02-15 lies inside fv_reader_rank_v1 window [2026-01-01, 2026-04-01).
        self.v1_payload = dict(self.normal_data)
        self.v1_payload["request_ts"] = "2026-02-15T12:00:00Z"
        self.v1_payload["active_view_id"] = "fv_reader_rank_v1"

        # 2026-08-15 lies inside fv_reader_rank_v3 window [2026-07-01, 2026-12-31).
        self.v3_payload = dict(self.normal_data)
        self.v3_payload["request_ts"] = "2026-08-15T12:00:00Z"
        self.v3_payload["active_view_id"] = "fv_reader_rank_v3"

        self.candidate_count = len(self.normal_data["candidates"])

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _pipeline(self, db_name: str = "accept.db", default_view: str = "fv_reader_rank_v2") -> ReaderFeaturePipeline:
        pipe = ReaderFeaturePipeline(self.tmp_dir / db_name)
        pipe.bootstrap_catalog(self.catalog_data, default_view_id=default_view)
        return pipe

    @staticmethod
    def _raw_pointer(db_path: Path) -> tuple[str, int] | None:
        conn = sqlite3.connect(str(db_path))
        try:
            row = conn.execute(
                "SELECT active_view_id, revision_no FROM active_view_pointer WHERE singleton_id = 1;"
            ).fetchone()
        finally:
            conn.close()
        return (str(row[0]), int(row[1])) if row is not None else None

    @staticmethod
    def _cache_view_counts(db_path: Path) -> dict[str, int]:
        conn = sqlite3.connect(str(db_path))
        try:
            rows = conn.execute(
                "SELECT view_id, COUNT(*) FROM feature_digest_entries GROUP BY view_id;"
            ).fetchall()
        finally:
            conn.close()
        return {str(view_id): int(cnt) for view_id, cnt in rows}

    def test_explicit_view_pack_preserves_global_pointer_and_coexists_cache(self) -> None:
        """Specified-view packs bind locally; v1/v2 caches coexist and both stay warm."""
        pipe = self._pipeline()
        db_path = pipe.db.db_path

        r_v2_a = pipe.pack_features(self.normal_data, batch_id="coex_v2_a")
        self.assertEqual(r_v2_a["active_view"]["active_view_id"], "fv_reader_rank_v2")
        self.assertEqual(self._raw_pointer(db_path), ("fv_reader_rank_v2", 1))

        r_v1 = pipe.pack_features(
            self.v1_payload, batch_id="coex_v1_a", target_view_id="fv_reader_rank_v1"
        )
        self.assertEqual(r_v1["active_view"]["active_view_id"], "fv_reader_rank_v1")
        self.assertEqual(len(r_v1["packages"][0]["feature_vector"]), 10)
        self.assertEqual(r_v1["view_binding"]["scope"], "explicit_view")
        self.assertTrue(r_v1["view_binding"]["window"]["within_window"])
        self.assertTrue(r_v1["view_binding"]["global_pointer_preserved"])

        # The global singleton pointer is still v2 at its original revision.
        self.assertEqual(self._raw_pointer(db_path), ("fv_reader_rank_v2", 1))
        self.assertEqual(pipe.catalog_svc.get_active_view().revision_no, 1)

        # Both view lineages hold their own composite-key cache entries.
        counts = self._cache_view_counts(db_path)
        self.assertEqual(counts.get("fv_reader_rank_v2"), self.candidate_count)
        self.assertEqual(counts.get("fv_reader_rank_v1"), self.candidate_count)

        # Re-packing each view is served from its own cache (no cross-view sweep).
        r_v1_b = pipe.pack_features(
            self.v1_payload, batch_id="coex_v1_b", target_view_id="fv_reader_rank_v1"
        )
        self.assertEqual(
            r_v1_b["ledger_summary"]["conservation_audit"]["cache_hits"], self.candidate_count
        )
        r_v2_b = pipe.pack_features(self.normal_data, batch_id="coex_v2_b")
        self.assertEqual(
            r_v2_b["ledger_summary"]["conservation_audit"]["cache_hits"], self.candidate_count
        )

        # A v1 pack did not rewrite the pointer or evict the v2 cache.
        self.assertEqual(self._raw_pointer(db_path), ("fv_reader_rank_v2", 1))
        self.assertEqual(self._cache_view_counts(db_path).get("fv_reader_rank_v2"), self.candidate_count)

    def test_pack_hard_verifies_effective_window_with_half_open_boundaries(self) -> None:
        """Out-of-window selected views are rejected with a structured error and no side effects."""
        pipe = self._pipeline()
        db_path = pipe.db.db_path

        with self.assertRaises(ViewEffectiveWindowError) as ctx_v1:
            pipe.pack_features(self.normal_data, batch_id="bad_v1", target_view_id="fv_reader_rank_v1")
        self.assertEqual(ctx_v1.exception.view_id, "fv_reader_rank_v1")
        self.assertEqual(ctx_v1.exception.code, "VIEW_OUTSIDE_EFFECTIVE_WINDOW")

        with self.assertRaises(ViewEffectiveWindowError) as ctx_v3:
            pipe.pack_features(self.normal_data, batch_id="bad_v3", target_view_id="fv_reader_rank_v3")
        self.assertEqual(ctx_v3.exception.view_id, "fv_reader_rank_v3")

        # Rejected packs write neither ledger rows nor cache entries.
        self.assertEqual(pipe.ledger_svc.query_batch("bad_v1"), [])
        self.assertEqual(pipe.ledger_svc.query_batch("bad_v3"), [])
        self.assertEqual(self._cache_view_counts(db_path), {})
        self.assertEqual(self._raw_pointer(db_path), ("fv_reader_rank_v2", 1))

        # Half-open boundaries: [from, to) -> start inclusive, end exclusive.
        at_v2_start = dict(self.normal_data)
        at_v2_start["request_ts"] = "2026-04-01T00:00:00Z"
        ok_start = pipe.pack_features(at_v2_start, batch_id="boundary_v2_start")
        self.assertTrue(ok_start["view_binding"]["window"]["within_window"])

        at_v2_end = dict(self.normal_data)
        at_v2_end["request_ts"] = "2026-07-01T00:00:00Z"
        with self.assertRaises(ViewEffectiveWindowError):
            pipe.pack_features(at_v2_end, batch_id="boundary_v2_end", target_view_id="fv_reader_rank_v2")

        ok_v3_start = pipe.pack_features(
            at_v2_end, batch_id="boundary_v3_start", target_view_id="fv_reader_rank_v3"
        )
        self.assertEqual(ok_v3_start["active_view"]["active_view_id"], "fv_reader_rank_v3")
        self.assertTrue(ok_v3_start["view_binding"]["window"]["within_window"])

    def test_migration_uses_optimistic_lock_records_lineage_and_failure_keeps_old(self) -> None:
        """Successful migration writes lineage; stale failure keeps pointer and current cache."""
        pipe = self._pipeline()
        db_path = pipe.db.db_path

        r_v2 = pipe.pack_features(self.normal_data, batch_id="mig_v2")
        rev = int(r_v2["active_view"]["revision_no"])
        self.assertEqual(rev, 1)

        # A request-scoped v3 pack BEFORE migration populates v3 cache while the
        # global pointer remains v2.
        r_v3_pre = pipe.pack_features(
            self.v3_payload, batch_id="mig_v3_pre", target_view_id="fv_reader_rank_v3"
        )
        self.assertEqual(len(r_v3_pre["packages"][0]["feature_vector"]), 14)
        self.assertEqual(self._raw_pointer(db_path), ("fv_reader_rank_v2", rev))
        self.assertEqual(self._cache_view_counts(db_path).get("fv_reader_rank_v3"), self.candidate_count)

        mig = pipe.migrate_active_view("fv_reader_rank_v3", expected_revision=rev)
        self.assertEqual(mig["active_view"]["active_view_id"], "fv_reader_rank_v3")
        self.assertEqual(mig["active_view"]["revision_no"], rev + 1)

        lineage = mig["lineage"]
        self.assertEqual(lineage["status"], "COMMITTED")
        self.assertEqual(lineage["from_view_id"], "fv_reader_rank_v2")
        self.assertEqual(lineage["to_view_id"], "fv_reader_rank_v3")
        self.assertEqual(lineage["from_revision_no"], rev)
        self.assertEqual(lineage["expected_revision"], rev)
        self.assertEqual(lineage["committed_revision_no"], rev + 1)
        self.assertTrue(lineage["lineage_id"])

        persisted = pipe.catalog_svc.list_migration_lineage(limit=10)
        self.assertEqual(len(persisted), 1)
        self.assertEqual(persisted[0].lineage_id, lineage["lineage_id"])
        self.assertEqual(persisted[0].to_view_id, "fv_reader_rank_v3")

        # The newly active v3 lineage cache is aligned and survives the cutover.
        self.assertEqual(self._cache_view_counts(db_path).get("fv_reader_rank_v3"), self.candidate_count)

        # Stale optimistic-lock commit MUST fail and retain the old (current v3) state.
        with self.assertRaises(StaleRevisionError):
            pipe.migrate_active_view("fv_reader_rank_v1", expected_revision=rev)

        self.assertEqual(self._raw_pointer(db_path), ("fv_reader_rank_v3", rev + 1))
        self.assertEqual(self._cache_view_counts(db_path).get("fv_reader_rank_v3"), self.candidate_count)
        # A failed attempt records no committed lineage transition.
        self.assertEqual(len(pipe.catalog_svc.list_migration_lineage(limit=10)), 1)
        # Existing v3 feature packages remain queryable in the provenance ledger.
        self.assertEqual(len(pipe.ledger_svc.query_batch("mig_v3_pre")), self.candidate_count)

    def test_cli_pack_and_migrate_entries_acceptance_flow(self) -> None:
        """Black-box-style acceptance through ``cli_main`` pack-features / migrate-view."""
        db_path = self.tmp_dir / "cli_accept.db"
        v1_input = self.tmp_dir / "books_v1_window.json"
        v1_input.write_text(json.dumps(self.v1_payload, ensure_ascii=False), encoding="utf-8")
        april_input = self.tmp_dir / "books_april.json"
        april_input.write_text(json.dumps(self.normal_data, ensure_ascii=False), encoding="utf-8")

        stdout = io.StringIO()
        with patch("sys.stdout", stdout):
            code = cli_main(["demo", "--db", str(db_path)])
        self.assertEqual(code, 0)
        demo_out = json.loads(stdout.getvalue())
        rev = int(demo_out["active_view"]["revision_no"])
        self.assertEqual(demo_out["active_view"]["active_view_id"], "fv_reader_rank_v2")

        # Existing pack entry with an explicit in-window view succeeds and stays scoped.
        pack_out, pack_err = io.StringIO(), io.StringIO()
        with patch("sys.stdout", pack_out), patch("sys.stderr", pack_err):
            code_pack = cli_main(
                [
                    "pack-features",
                    "--input", str(v1_input),
                    "--db", str(db_path),
                    "--view", "fv_reader_rank_v1",
                    "--run-id", "cli_accept_v1",
                ]
            )
        self.assertEqual(code_pack, 0, msg=pack_err.getvalue())
        packed = json.loads(pack_out.getvalue())
        self.assertEqual(packed["active_view"]["active_view_id"], "fv_reader_rank_v1")
        self.assertEqual(len(packed["packages"][0]["feature_vector"]), 10)
        self.assertEqual(self._raw_pointer(db_path), ("fv_reader_rank_v2", rev))

        # Existing pack entry with an out-of-window view fails with structured code.
        bad_out, bad_err = io.StringIO(), io.StringIO()
        with patch("sys.stdout", bad_out), patch("sys.stderr", bad_err):
            code_bad = cli_main(
                [
                    "pack-features",
                    "--input", str(april_input),
                    "--db", str(db_path),
                    "--view", "fv_reader_rank_v3",
                    "--run-id", "cli_accept_bad_window",
                ]
            )
        self.assertEqual(code_bad, 2)
        self.assertIn("VIEW_OUTSIDE_EFFECTIVE_WINDOW", bad_err.getvalue())
        self.assertEqual(self._raw_pointer(db_path), ("fv_reader_rank_v2", rev))

        # Existing migration entry under the optimistic lock succeeds and emits lineage.
        mig_out = io.StringIO()
        with patch("sys.stdout", mig_out):
            code_mig = cli_main(
                [
                    "migrate-view",
                    "--db", str(db_path),
                    "--to-view", "fv_reader_rank_v3",
                    "--expected-revision", str(rev),
                ]
            )
        self.assertEqual(code_mig, 0)
        migrated = json.loads(mig_out.getvalue())
        self.assertEqual(migrated["active_view"]["active_view_id"], "fv_reader_rank_v3")
        self.assertEqual(migrated["active_view"]["revision_no"], rev + 1)
        self.assertEqual(migrated["lineage"]["from_view_id"], "fv_reader_rank_v2")
        self.assertEqual(migrated["lineage"]["to_view_id"], "fv_reader_rank_v3")

        # Stale migration via the same entry exits non-zero with STALE_REVISION and
        # leaves the committed v3 pointer in place.
        stale_out, stale_err = io.StringIO(), io.StringIO()
        with patch("sys.stdout", stale_out), patch("sys.stderr", stale_err):
            code_stale = cli_main(
                [
                    "migrate-view",
                    "--db", str(db_path),
                    "--to-view", "fv_reader_rank_v1",
                    "--expected-revision", str(rev),
                ]
            )
        self.assertEqual(code_stale, 2)
        self.assertIn("STALE_REVISION", stale_err.getvalue())
        self.assertEqual(self._raw_pointer(db_path), ("fv_reader_rank_v3", rev + 1))

    def test_http_entries_window_conflict_and_lineage_visible(self) -> None:
        """HTTP pack maps window violations to 409; views endpoint exposes pointer + lineage."""
        db_path = self.tmp_dir / "http_accept.db"
        server = create_server(
            host="127.0.0.1", port=0, db_path=db_path, catalog_path=DEFAULT_CATALOG_PATH
        )
        port = int(server.server_address[1])
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{port}"
        try:
            bad_request = urllib.request.Request(
                f"{base}/api/features/pack",
                data=json.dumps(
                    {
                        **self.normal_data,
                        "active_view_id": "fv_reader_rank_v3",
                        "request_ts": "2026-04-20T12:00:00Z",
                        "batch_id": "http_bad_window",
                    }
                ).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(bad_request, timeout=5)
            self.assertEqual(ctx.exception.code, 409)
            error_body = json.loads(ctx.exception.read().decode("utf-8"))
            self.assertEqual(error_body["code"], "VIEW_OUTSIDE_EFFECTIVE_WINDOW")
            self.assertEqual(error_body["window"]["view_id"], "fv_reader_rank_v3")

            ok_request = urllib.request.Request(
                f"{base}/api/features/pack",
                data=json.dumps({**self.v1_payload, "batch_id": "http_accept_v1"}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(ok_request, timeout=5) as resp:
                packed = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(packed["active_view"]["active_view_id"], "fv_reader_rank_v1")
            self.assertEqual(len(packed["packages"][0]["feature_vector"]), 10)

            with urllib.request.urlopen(f"{base}/api/catalog/views", timeout=5) as resp:
                views_payload = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(views_payload["active_view"]["active_view_id"], "fv_reader_rank_v2")
            self.assertEqual(views_payload["migration_lineage"], [])
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)


if __name__ == "__main__":
    unittest.main()
