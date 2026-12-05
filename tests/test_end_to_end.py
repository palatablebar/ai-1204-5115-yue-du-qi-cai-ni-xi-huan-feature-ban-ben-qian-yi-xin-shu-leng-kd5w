"""End-to-end integration tests: CLI, HTTP server (port 0), WAL propagation, and anti-naive proofs."""

from __future__ import annotations

import io
import json
import math
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch
import urllib.error
import urllib.request

from book_rec_features.catalog_version_shim import StaleRevisionError
from book_rec_features.cli import (
    DEFAULT_CATALOG_PATH,
    DEFAULT_DEGRADED_DATA_PATH,
    DEFAULT_NORMAL_DATA_PATH,
    ReaderFeaturePipeline,
    main as cli_main,
)
from book_rec_features.server import create_server


class TestEndToEndPipeline(unittest.TestCase):
    """End-to-end verification across CLI, stdlib HTTP server, WAL migration, and dirty data."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test_e2e_book_rec_")
        self.tmp_dir = Path(self._tmp.name)
        self.catalog_data = json.loads(DEFAULT_CATALOG_PATH.read_text(encoding="utf-8"))
        self.normal_data = json.loads(DEFAULT_NORMAL_DATA_PATH.read_text(encoding="utf-8"))
        self.degraded_data = json.loads(DEFAULT_DEGRADED_DATA_PATH.read_text(encoding="utf-8"))

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_cli_demo_and_degraded_emit_valid_json(self) -> None:
        """CLI demo and degraded commands emit valid JSON passing conservation and invariance."""
        for cmd in ("demo", "degraded"):
            buf = io.StringIO()
            with patch("sys.stdout", buf):
                exit_code = cli_main([cmd])
            self.assertEqual(exit_code, 0)
            payload = json.loads(buf.getvalue())
            self.assertEqual(payload["journal_mode"], "wal")
            self.assertTrue(payload["batch_invariance"]["invariant"])
            self.assertTrue(payload["ledger_summary"]["conservation_audit"]["passed"])

    def test_wal_view_migration_propagates_to_encoder_cache_fallback_and_ledger(self) -> None:
        """M2 WAL view migration propagates to M3 encoder, evicts M6 cache, aligns M4 fallback, and records M7."""
        db_path = self.tmp_dir / "prop.db"
        report_v2 = self.tmp_dir / "report_v2.json"
        report_v3 = self.tmp_dir / "report_v3.json"

        pipe = ReaderFeaturePipeline(db_path=db_path)
        pipe.bootstrap_catalog(self.catalog_data, default_view_id="fv_reader_rank_v2")

        # Run 1 on v2 -> cold misses then populated
        r1 = pipe.pack_features(self.normal_data, batch_id="run_v2_a", report_path=report_v2)
        self.assertEqual(r1["active_view"]["active_view_id"], "fv_reader_rank_v2")
        self.assertEqual(r1["ledger_summary"]["conservation_audit"]["cache_hits"], 0)
        self.assertEqual(len(r1["packages"][0]["feature_vector"]), 12)

        # Run 2 on same v2 -> 100% cache hits
        r2 = pipe.pack_features(self.normal_data, batch_id="run_v2_b")
        self.assertEqual(
            r2["ledger_summary"]["conservation_audit"]["cache_hits"],
            len(self.normal_data["candidates"]),
        )

        # Migrate active view in SQLite WAL from v2 -> v3 under optimistic lock
        rev_now = r2["active_view"]["revision_no"]
        mig = pipe.migrate_active_view("fv_reader_rank_v3", expected_revision=rev_now)
        self.assertEqual(mig["active_view"]["active_view_id"], "fv_reader_rank_v3")
        self.assertEqual(mig["cache_eviction"]["evicted_count"], len(self.normal_data["candidates"]))

        # Stale revision commit MUST be rejected
        with self.assertRaises(StaleRevisionError):
            pipe.migrate_active_view("fv_reader_rank_v1", expected_revision=rev_now)

        # Run 3 on v3 -> recomputed with 14-dim schema & provenance linked to v3.
        # The request timestamp must fall inside v3's half-open window [2026-07-01, 2026-12-31).
        r3_payload = dict(self.normal_data)
        r3_payload["active_view_id"] = "fv_reader_rank_v3"
        r3_payload["request_ts"] = "2026-08-01T12:00:00Z"
        r3 = pipe.pack_features(r3_payload, batch_id="run_v3", report_path=report_v3)
        self.assertEqual(r3["active_view"]["active_view_id"], "fv_reader_rank_v3")
        self.assertEqual(len(r3["packages"][0]["feature_vector"]), 14)
        self.assertEqual(r3["ledger_summary"]["conservation_audit"]["cache_hits"], 0)
        self.assertNotEqual(r1["oof_summary"]["encoder_digest"], r3["oof_summary"]["encoder_digest"])
        self.assertTrue(report_v2.is_file())
        self.assertTrue(report_v3.is_file())

        rows_v3 = pipe.ledger_svc.query_batch("run_v3")
        self.assertEqual(len(rows_v3), len(self.normal_data["candidates"]))
        self.assertTrue(all(r["view_id"] == "fv_reader_rank_v3" for r in rows_v3))

    def test_degraded_dirty_dataset_handles_all_edge_cases(self) -> None:
        """Dirty sample exercises empty shelf, zero-pos, stale inversion, OOD rejection, and huge offset."""
        db_path = self.tmp_dir / "degraded.db"
        pipe = ReaderFeaturePipeline(db_path=db_path)
        pipe.bootstrap_catalog(self.catalog_data, default_view_id="fv_reader_rank_v2")
        res = pipe.pack_features(self.degraded_data, batch_id="deg_01")

        audit = res["ledger_summary"]["conservation_audit"]
        self.assertTrue(audit["passed"])
        self.assertEqual(audit["non_finite_values_found"], 0)
        self.assertGreaterEqual(audit["ood_rejected"], 1)
        self.assertGreaterEqual(audit["degraded_shard_count"], 1)
        self.assertGreaterEqual(audit["empty_or_zero_pos_count"], 1)
        self.assertIn("session_minutes", res["oof_summary"]["zero_variance_columns"])
        self.assertGreater(res["freshness_summary"]["watermark_inversions"], 0)

    def test_http_server_ephemeral_port_routes_and_conflict(self) -> None:
        """Stdlib ThreadingHTTPServer on port 0 serves healthz, routes, pack, migrate, and 409 conflict."""
        db_path = self.tmp_dir / "http.db"
        server = create_server(
            host="127.0.0.1",
            port=0,
            db_path=db_path,
            catalog_path=DEFAULT_CATALOG_PATH,
        )
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{port}"
        try:
            with urllib.request.urlopen(f"{base}/healthz", timeout=5) as resp:
                health = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(health["status"], "ok")
            self.assertEqual(health["journal_mode"], "wal")

            with urllib.request.urlopen(f"{base}/routes", timeout=5) as resp:
                routes = json.loads(resp.read().decode("utf-8"))
            self.assertGreaterEqual(len(routes["routes"]), 8)

            req_pack = urllib.request.Request(
                f"{base}/api/features/pack",
                data=json.dumps({**self.normal_data, "batch_id": "http_b1"}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req_pack, timeout=5) as resp:
                packed = json.loads(resp.read().decode("utf-8"))
            self.assertTrue(packed["ledger_summary"]["conservation_audit"]["passed"])

            with urllib.request.urlopen(f"{base}/api/ledger/batch?batch_id=http_b1", timeout=5) as resp:
                ledger = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(ledger["count"], len(self.normal_data["candidates"]))

            # Migrate with stale revision 0 must return HTTP 409 Conflict
            req_stale = urllib.request.Request(
                f"{base}/api/catalog/migrate",
                data=json.dumps({"target_view_id": "fv_reader_rank_v3", "expected_revision": 0}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(req_stale, timeout=5)
            self.assertEqual(ctx.exception.code, 409)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

    def test_cli_migrate_view_subcommand(self) -> None:
        """CLI migrate-view updates WAL active view and reports eviction JSON."""
        db_path = self.tmp_dir / "cli_mig.db"
        buf1 = io.StringIO()
        with patch("sys.stdout", buf1):
            code1 = cli_main(["demo", "--db", str(db_path)])
        self.assertEqual(code1, 0)
        demo_out = json.loads(buf1.getvalue())
        rev = demo_out["active_view"]["revision_no"]

        buf2 = io.StringIO()
        with patch("sys.stdout", buf2):
            code2 = cli_main(
                [
                    "migrate-view",
                    "--db",
                    str(db_path),
                    "--to-view",
                    "fv_reader_rank_v3",
                    "--expected-revision",
                    str(rev),
                ]
            )
        self.assertEqual(code2, 0)
        mig_out = json.loads(buf2.getvalue())
        self.assertEqual(mig_out["active_view"]["active_view_id"], "fv_reader_rank_v3")
        self.assertGreaterEqual(mig_out["cache_eviction"]["evicted_count"], 1)

    def test_anti_naive_counterexample_welford_vs_naive_variance(self) -> None:
        """Anti-naive proof: Naive E[x^2]-E[x]^2 loses digits on 1e8 + delta while Welford stays exact."""
        values = [1e8 + 0.001 * i for i in range(1, 9)]
        naive_mean = sum(values) / len(values)
        naive_var = (sum(x * x for x in values) / len(values)) - (naive_mean * naive_mean)
        true_var = 5.25e-6  # exact population variance of 0.001 * {1..8}

        db_path = self.tmp_dir / "naive_check.db"
        pipe = ReaderFeaturePipeline(db_path=db_path)
        pipe.bootstrap_catalog(self.catalog_data)
        active = pipe.catalog_svc.get_active_view()
        assert active is not None
        interactions = [
            {
                "interaction_id": f"n_{idx}",
                "reader_id": f"r_{idx}",
                "book_id": f"b_{idx}",
                "genre": "scifi",
                "subgenre": "hard",
                "author_id": "au_1",
                "event_ts": f"2026-04-{idx + 1:02d}T00:00:00Z",
                "label": idx % 2,
                "chapter_velocity": val,
                "session_minutes": 30.0,
            }
            for idx, val in enumerate(values)
        ]
        _, summary = pipe.encoder_svc.fit_for_view(interactions, active)
        welford_var = summary.numeric_stats["chapter_velocity"].variance

        self.assertLess(abs(welford_var - true_var), 1e-9)
        self.assertGreaterEqual(abs(naive_var - true_var), 0.5 * true_var)
        self.assertGreater(abs(naive_var - true_var), abs(welford_var - true_var) * 1e4)
        self.assertTrue(math.isfinite(welford_var))

    def test_cli_pack_features_with_atomic_report(self) -> None:
        """CLI pack-features subcommand writes atomic JSON report and persists WAL rows."""
        db_path = self.tmp_dir / "cli_pack.db"
        report_path = self.tmp_dir / "out" / "pack_report.json"
        buf = io.StringIO()
        with patch("sys.stdout", buf):
            code = cli_main(
                [
                    "pack-features",
                    "--input",
                    str(DEFAULT_NORMAL_DATA_PATH),
                    "--db",
                    str(db_path),
                    "--view",
                    "fv_reader_rank_v2",
                    "--run-id",
                    "cli_pack_01",
                    "--report",
                    str(report_path),
                ]
            )
        self.assertEqual(code, 0)
        out = json.loads(buf.getvalue())
        self.assertEqual(out["batch_id"], "cli_pack_01")
        self.assertTrue(report_path.is_file())

    def test_idempotent_rebootstrap_does_not_reset_active_view(self) -> None:
        """Re-running bootstrap_catalog preserves an already migrated active feature view."""
        db_path = self.tmp_dir / "idem.db"
        pipe = ReaderFeaturePipeline(db_path=db_path)
        pipe.bootstrap_catalog(self.catalog_data, default_view_id="fv_reader_rank_v2")
        pipe.migrate_active_view("fv_reader_rank_v3", expected_revision=1)

        pipe2 = ReaderFeaturePipeline(db_path=db_path)
        boot = pipe2.bootstrap_catalog(self.catalog_data, default_view_id="fv_reader_rank_v2")
        self.assertEqual(boot["active_view"]["active_view_id"], "fv_reader_rank_v3")
        self.assertEqual(boot["active_view"]["revision_no"], 2)


if __name__ == "__main__":
    unittest.main()
