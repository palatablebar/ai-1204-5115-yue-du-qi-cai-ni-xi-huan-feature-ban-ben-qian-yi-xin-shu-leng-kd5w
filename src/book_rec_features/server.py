"""Stdlib ThreadingHTTPServer API for reader feature migration and cold-title fallback."""

from __future__ import annotations

import argparse
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import sys
from typing import Any
from urllib.parse import parse_qs, urlparse

from book_rec_features.catalog_version_shim import (
    IntervalOverlapError,
    StaleRevisionError,
    ViewEffectiveWindowError,
)
from book_rec_features.cli import DEFAULT_CATALOG_PATH, ReaderFeaturePipeline
from book_rec_features.feature_digest_cache import FeatureGraphCycleError


ROUTE_CATALOG: list[dict[str, str]] = [
    {"method": "GET", "path": "/healthz", "description": "Service and SQLite WAL liveness probe"},
    {"method": "GET", "path": "/routes", "description": "List all available API endpoints"},
    {"method": "GET", "path": "/api/catalog/views", "description": "M2: List registered views, active pointer, and migration lineage"},
    {"method": "POST", "path": "/api/catalog/migrate", "description": "M2+M6: Optimistic-lock view migration with lineage record and cache eviction"},
    {"method": "POST", "path": "/api/slices/assemble", "description": "M1: Mixed-length batch invariant slice assembly"},
    {"method": "POST", "path": "/api/encoder/fit", "description": "M3: Causal Out-of-Fold target encoding and Welford stats"},
    {"method": "POST", "path": "/api/fallback/evaluate", "description": "M4: Cold-title fallback and OOD anomaly rejection"},
    {"method": "POST", "path": "/api/fence/inspect", "description": "M5: Stale reading shard watermark fence check"},
    {"method": "POST", "path": "/api/cache/sync", "description": "M6: Evict stale feature digest cache entries"},
    {"method": "POST", "path": "/api/features/pack", "description": "M1-M7: End-to-end feature packing and WAL ledger write"},
    {"method": "GET", "path": "/api/ledger/batch", "description": "M7: Query persisted provenance rows by batch_id"},
]


class FeatureHttpServer(ThreadingHTTPServer):
    """ThreadingHTTPServer carrying a shared ReaderFeaturePipeline instance."""

    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        pipeline: ReaderFeaturePipeline,
    ) -> None:
        self.pipeline = pipeline
        super().__init__(server_address, FeatureRequestHandler)


class FeatureRequestHandler(BaseHTTPRequestHandler):
    """JSON request handler exposing M1..M7 services over Python stdlib HTTP."""

    server: FeatureHttpServer

    def log_message(self, format: str, *args: Any) -> None:
        return

    def _send_json(self, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0:
            return {}
        raw = self.rfile.read(length).decode("utf-8")
        parsed = json.loads(raw)
        if not isinstance(parsed, dict):
            raise ValueError("Request body must be a JSON object")
        return parsed

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        query = parse_qs(parsed.query)
        pipeline = self.server.pipeline

        if path == "/healthz":
            active = pipeline.catalog_svc.get_active_view()
            self._send_json(
                HTTPStatus.OK,
                {
                    "status": "ok",
                    "journal_mode": pipeline.db.journal_mode(),
                    "active_view": active.to_dict() if active else None,
                    "table_counts": pipeline.db.table_counts(),
                },
            )
            return

        if path == "/routes":
            self._send_json(HTTPStatus.OK, {"routes": ROUTE_CATALOG})
            return

        if path == "/api/catalog/views":
            active = pipeline.catalog_svc.get_active_view()
            views = [v.to_dict() for v in pipeline.catalog_svc.list_views()]
            lineage = [
                record.to_dict() for record in pipeline.catalog_svc.list_migration_lineage(limit=20)
            ]
            self._send_json(
                HTTPStatus.OK,
                {
                    "active_view": active.to_dict() if active else None,
                    "views": views,
                    "migration_lineage": lineage,
                },
            )
            return

        if path == "/api/ledger/batch":
            batch_id = (query.get("batch_id") or [""])[0]
            if not batch_id:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "batch_id query parameter is required"})
                return
            rows = pipeline.ledger_svc.query_batch(batch_id)
            self._send_json(HTTPStatus.OK, {"batch_id": batch_id, "count": len(rows), "rows": rows})
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown route: {path}"})

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        pipeline = self.server.pipeline

        try:
            body = self._read_json_body()
        except Exception as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Invalid JSON payload: {exc}"})
            return

        try:
            if path == "/api/catalog/migrate":
                target_view = str(body["target_view_id"])
                expected_rev = int(body["expected_revision"])
                encoder_digest = str(body.get("encoder_digest", ""))
                outcome = pipeline.migrate_active_view(
                    target_view_id=target_view,
                    expected_revision=expected_rev,
                    encoder_digest=encoder_digest,
                )
                self._send_json(HTTPStatus.OK, outcome)
                return

            if path == "/api/slices/assemble":
                req_ts = str(body.get("request_ts", "2026-04-20T12:00:00Z"))
                shelves = pipeline.slice_svc.parse_slices(body.get("readers", []))
                report = pipeline.slice_svc.assemble_batch(shelves, req_ts)
                invariance = pipeline.slice_svc.verify_batch_invariance(shelves, req_ts)
                self._send_json(
                    HTTPStatus.OK,
                    {"batch_report": report.to_dict(), "invariance": invariance},
                )
                return

            if path == "/api/encoder/fit":
                active = pipeline.catalog_svc.get_active_view()
                if active is None:
                    raise RuntimeError("No active feature view configured")
                oof_rows, summary = pipeline.encoder_svc.fit_for_view(
                    raw_interactions=body.get("training_interactions", []),
                    active_view=active,
                    cutoff_ts=body.get("cutoff_ts"),
                )
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "summary": summary.to_dict(),
                        "oof_count": len(oof_rows),
                    },
                )
                return

            if path == "/api/fallback/evaluate":
                active = pipeline.catalog_svc.get_active_view()
                if active is None:
                    raise RuntimeError("No active feature view configured")
                if body.get("calibration_pairs"):
                    pipeline.fallback_svc.calibrate(body["calibration_pairs"])
                decisions = [
                    pipeline.fallback_svc.evaluate_candidate(
                        cand,
                        active_view=active,
                        reader_has_history=bool(cand.get("reader_has_history", True)),
                    ).to_dict()
                    for cand in body.get("candidates", [])
                ]
                self._send_json(HTTPStatus.OK, {"decisions": decisions})
                return

            if path == "/api/fence/inspect":
                active = pipeline.catalog_svc.get_active_view()
                if active is None:
                    raise RuntimeError("No active feature view configured")
                req_ts = str(body.get("request_ts", "2026-04-20T12:00:00Z"))
                shelves = pipeline.slice_svc.parse_slices(body.get("readers", []))
                reports = pipeline.fence_svc.inspect_batch(shelves, req_ts, active)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "summary": pipeline.fence_svc.summarize_batch(reports),
                        "reports": {rid: rep.to_dict() for rid, rep in reports.items()},
                    },
                )
                return

            if path == "/api/cache/sync":
                active = pipeline.catalog_svc.get_active_view()
                if active is None:
                    raise RuntimeError("No active feature view configured")
                eviction = pipeline.cache_svc.synchronize_with_view(
                    active, encoder_digest=str(body.get("encoder_digest", ""))
                )
                self._send_json(HTTPStatus.OK, eviction.to_dict())
                return

            if path == "/api/features/pack":
                result = pipeline.pack_features(
                    payload=body,
                    batch_id=body.get("batch_id"),
                    target_view_id=body.get("active_view_id"),
                    report_path=body.get("report_path"),
                )
                self._send_json(HTTPStatus.OK, result)
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown route: {path}"})
        except StaleRevisionError as exc:
            self._send_json(
                HTTPStatus.CONFLICT,
                {
                    "error": str(exc),
                    "code": "STALE_REVISION",
                    "expected_revision": exc.expected_revision,
                    "current_revision": exc.current_revision,
                },
            )
        except IntervalOverlapError as exc:
            self._send_json(
                HTTPStatus.CONFLICT,
                {
                    "error": str(exc),
                    "code": "INTERVAL_OVERLAP",
                    "conflicts": [c.to_dict() for c in exc.conflicts],
                },
            )
        except ViewEffectiveWindowError as exc:
            self._send_json(
                HTTPStatus.CONFLICT,
                {
                    "error": str(exc),
                    "code": exc.code,
                    "window": exc.to_dict(),
                },
            )
        except (FeatureGraphCycleError, KeyError, ValueError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
        except Exception as exc:
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})


def create_server(
    host: str = "127.0.0.1",
    port: int = 8000,
    db_path: str | Path = "/tmp/book_rec_features_state.db",
    policy_path: str | Path | None = None,
    catalog_path: str | Path | None = DEFAULT_CATALOG_PATH,
) -> FeatureHttpServer:
    """Instantiate a configured FeatureHttpServer with bootstrapped catalog views."""
    pipeline = ReaderFeaturePipeline(db_path=db_path, policy_path=policy_path)
    if catalog_path is not None and Path(catalog_path).is_file():
        catalog_data = json.loads(Path(catalog_path).read_text(encoding="utf-8"))
        pipeline.bootstrap_catalog(catalog_data)
    return FeatureHttpServer((host, port), pipeline)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Book recommendation feature service HTTP server.")
    parser.add_argument("--host", default=os.environ.get("BOOK_REC_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("BOOK_REC_PORT", "8000")))
    parser.add_argument(
        "--db",
        default=os.environ.get("BOOK_REC_DB_PATH", "/tmp/book_rec_features_state.db"),
    )
    parser.add_argument(
        "--policy",
        default=os.environ.get("BOOK_REC_POLICY_PATH"),
    )
    parser.add_argument("--catalog", default=str(DEFAULT_CATALOG_PATH))
    args = parser.parse_args(argv)

    server = create_server(
        host=args.host,
        port=args.port,
        db_path=args.db,
        policy_path=args.policy,
        catalog_path=args.catalog,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
