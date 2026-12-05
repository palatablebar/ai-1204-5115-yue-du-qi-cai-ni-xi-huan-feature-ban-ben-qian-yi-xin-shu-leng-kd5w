#!/usr/bin/env python3
"""Black-box acceptance for the view-coexistence fix through the EXISTING CLI entries.

Drives ``python -m book_rec_features.cli`` (``demo`` / ``pack-features`` /
``migrate-view``) against a fresh temporary SQLite WAL database and verifies:

1. packing an explicit in-window view (v1) does not move the global active pointer
   and leaves the v2 cache intact (dual-version coexistence);
2. re-packing both views is served from their own caches;
3. out-of-window selected views are rejected with VIEW_OUTSIDE_EFFECTIVE_WINDOW;
4. a scoped v3 pack coexists before migration;
5. ``migrate-view`` under the optimistic lock succeeds and emits blood-lineage;
6. a stale migration fails with STALE_REVISION and keeps the current v3 features.

Stdlib only. Run from the repository root:  python3 scripts/accept_view_flow.py
"""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
CATALOG = ROOT / "sample_data" / "catalog_views_registry.json"
NORMAL_INPUT = ROOT / "sample_data" / "bookshelf_events_normal.json"

failures: list[str] = []
checks = 0


def check(condition: bool, label: str, detail: str = "") -> None:
    global checks
    checks += 1
    status = "PASS" if condition else "FAIL"
    print(f"[{status}] {label}" + (f" -- {detail}" if detail and not condition else ""))
    if not condition:
        failures.append(f"{label} {detail}".strip())


def run_cli(args: list[str]) -> tuple[int, dict[str, Any] | None, str]:
    env = dict(os.environ)
    env["PYTHONPATH"] = str(ROOT / "src")
    proc = subprocess.run(
        [sys.executable, "-m", "book_rec_features.cli", *args],
        cwd=str(ROOT),
        env=env,
        text=True,
        capture_output=True,
        timeout=180,
    )
    parsed: dict[str, Any] | None = None
    if proc.stdout.strip():
        try:
            parsed = json.loads(proc.stdout)
        except json.JSONDecodeError:
            parsed = None
    return proc.returncode, parsed, proc.stderr.strip()


def raw_pointer(db_path: Path) -> tuple[str, int] | None:
    conn = sqlite3.connect(str(db_path))
    try:
        row = conn.execute(
            "SELECT active_view_id, revision_no FROM active_view_pointer WHERE singleton_id = 1;"
        ).fetchone()
    finally:
        conn.close()
    return (str(row[0]), int(row[1])) if row else None


def cache_counts(db_path: Path) -> dict[str, int]:
    conn = sqlite3.connect(str(db_path))
    try:
        rows = conn.execute(
            "SELECT view_id, COUNT(*) FROM feature_digest_entries GROUP BY view_id;"
        ).fetchall()
    finally:
        conn.close()
    return {str(v): int(c) for v, c in rows}


def lineage_count(db_path: Path) -> int:
    conn = sqlite3.connect(str(db_path))
    try:
        row = conn.execute("SELECT COUNT(*) FROM view_migration_lineage;").fetchone()
    finally:
        conn.close()
    return int(row[0]) if row else 0


def main() -> int:
    workdir = Path(tempfile.mkdtemp(prefix="book_rec_accept_"))
    db_path = workdir / "acceptance.db"
    normal = json.loads(NORMAL_INPUT.read_text(encoding="utf-8"))
    candidate_count = len(normal["candidates"])

    v1_input = workdir / "books_v1_window.json"
    v1_payload = dict(normal)
    v1_payload["request_ts"] = "2026-02-15T12:00:00Z"  # inside v1 [2026-01-01, 2026-04-01)
    v1_payload["active_view_id"] = "fv_reader_rank_v1"
    v1_input.write_text(json.dumps(v1_payload, ensure_ascii=False), encoding="utf-8")

    v3_input = workdir / "books_v3_window.json"
    v3_payload = dict(normal)
    v3_payload["request_ts"] = "2026-08-15T12:00:00Z"  # inside v3 [2026-07-01, 2026-12-31)
    v3_payload["active_view_id"] = "fv_reader_rank_v3"
    v3_input.write_text(json.dumps(v3_payload, ensure_ascii=False), encoding="utf-8")

    print(f"workdir: {workdir}")
    print(f"db:      {db_path}\n")

    # Step 1: existing demo entry bootstraps catalog and packs the normal v2 shelf.
    code, demo, err = run_cli(["demo", "--db", str(db_path)])
    check(code == 0 and demo is not None, "demo pack exits 0", err[-500:])
    assert demo is not None
    rev = int(demo["active_view"]["revision_no"])
    check(demo["active_view"]["active_view_id"] == "fv_reader_rank_v2",
          "demo binds global default v2", demo["active_view"].get("active_view_id", ""))
    check(demo["ledger_summary"]["conservation_audit"]["passed"] is True,
          "demo conservation audit passed")
    check(raw_pointer(db_path) == ("fv_reader_rank_v2", rev),
          "global pointer initialized to v2 at reported revision", str(raw_pointer(db_path)))

    # Step 2: explicit in-window v1 pack via the existing pack-features entry.
    report_v1 = workdir / "report_v1.json"
    code, out_v1, err = run_cli(
        ["pack-features", "--input", str(v1_input), "--catalog", str(CATALOG),
         "--db", str(db_path), "--view", "fv_reader_rank_v1",
         "--run-id", "accept_v1", "--report", str(report_v1)],
    )
    check(code == 0 and out_v1 is not None, "pack-features --view v1 exits 0", err[-500:])
    assert out_v1 is not None
    check(out_v1["active_view"]["active_view_id"] == "fv_reader_rank_v1",
          "v1 pack output binds v1")
    check(len(out_v1["packages"][0]["feature_vector"]) == 10,
          "v1 pack emits 10-dim vector", str(len(out_v1["packages"][0]["feature_vector"])))
    check(out_v1["view_binding"]["scope"] == "explicit_view",
          "pack reports request-scoped binding")
    check(out_v1["view_binding"]["window"]["within_window"] is True,
          "v1 request timestamp passes window gate")
    check(report_v1.is_file(), "atomic v1 audit report written")
    check(raw_pointer(db_path) == ("fv_reader_rank_v2", rev),
          "explicit v1 pack does NOT rewrite global pointer", str(raw_pointer(db_path)))

    counts = cache_counts(db_path)
    check(counts.get("fv_reader_rank_v2") == candidate_count,
          "v2 cache entries survived the v1 pack", str(counts))
    check(counts.get("fv_reader_rank_v1") == candidate_count,
          "v1 cache entries coexist with v2", str(counts))

    # Step 3: re-pack v1 -> cache hits; re-run demo(v2) -> v2 cache still warm.
    code, out_v1_hit, err = run_cli(
        ["pack-features", "--input", str(v1_input), "--catalog", str(CATALOG),
         "--db", str(db_path), "--view", "fv_reader_rank_v1", "--run-id", "accept_v1_hit"],
    )
    check(code == 0, "v1 re-pack exits 0", err[-500:])
    assert out_v1_hit is not None
    check(out_v1_hit["ledger_summary"]["conservation_audit"]["cache_hits"] == candidate_count,
          "v1 re-pack served entirely from v1 cache",
          str(out_v1_hit["ledger_summary"]["conservation_audit"]["cache_hits"]))

    code, demo2, err = run_cli(["demo", "--db", str(db_path)])
    check(code == 0 and demo2 is not None, "second demo(v2) exits 0", err[-500:])
    assert demo2 is not None
    check(demo2["ledger_summary"]["conservation_audit"]["cache_hits"] == candidate_count,
          "v2 cache remained warm after interleaved v1 packs",
          str(demo2["ledger_summary"]["conservation_audit"]["cache_hits"]))
    check(raw_pointer(db_path) == ("fv_reader_rank_v2", rev),
          "global pointer still v2 after coexistence packs", str(raw_pointer(db_path)))

    # Step 4: window fence rejects out-of-window selections through the same entry.
    code_bad_v3, _, err_bad_v3 = run_cli(
        ["pack-features", "--input", str(NORMAL_INPUT), "--catalog", str(CATALOG),
         "--db", str(db_path), "--view", "fv_reader_rank_v3", "--run-id", "accept_bad_v3"],
    )
    check(code_bad_v3 == 2 and "VIEW_OUTSIDE_EFFECTIVE_WINDOW" in err_bad_v3,
          "April request against v3 rejected with window code (exit 2)", err_bad_v3[-300:])

    code_bad_v1, _, err_bad_v1 = run_cli(
        ["pack-features", "--input", str(NORMAL_INPUT), "--catalog", str(CATALOG),
         "--db", str(db_path), "--view", "fv_reader_rank_v1", "--run-id", "accept_bad_v1"],
    )
    check(code_bad_v1 == 2 and "VIEW_OUTSIDE_EFFECTIVE_WINDOW" in err_bad_v1,
          "April request against expired v1 rejected with window code", err_bad_v1[-300:])
    check(raw_pointer(db_path) == ("fv_reader_rank_v2", rev),
          "rejected packs leave global pointer unchanged", str(raw_pointer(db_path)))

    # Step 5: request-scoped v3 pack at an in-window timestamp coexists pre-migration.
    code, out_v3, err = run_cli(
        ["pack-features", "--input", str(v3_input), "--catalog", str(CATALOG),
         "--db", str(db_path), "--view", "fv_reader_rank_v3", "--run-id", "accept_v3_pre"],
    )
    check(code == 0 and out_v3 is not None, "in-window v3 pack exits 0", err[-500:])
    assert out_v3 is not None
    check(len(out_v3["packages"][0]["feature_vector"]) == 14,
          "v3 pack emits 14-dim vector", str(len(out_v3["packages"][0]["feature_vector"])))
    counts = cache_counts(db_path)
    check(counts.get("fv_reader_rank_v3") == candidate_count,
          "v3 cache populated while global pointer stays v2", str(counts))
    check(raw_pointer(db_path) == ("fv_reader_rank_v2", rev),
          "v3 scoped pack does not move pointer before migration", str(raw_pointer(db_path)))

    # Step 6: migration through the existing migrate-view entry with optimistic revision.
    code, mig, err = run_cli(
        ["migrate-view", "--catalog", str(CATALOG), "--db", str(db_path),
         "--to-view", "fv_reader_rank_v3", "--expected-revision", str(rev)],
    )
    check(code == 0 and mig is not None, "migrate-view v2->v3 exits 0", err[-500:])
    assert mig is not None
    check(mig["active_view"]["active_view_id"] == "fv_reader_rank_v3",
          "migration commits v3 pointer", mig["active_view"].get("active_view_id", ""))
    check(int(mig["active_view"]["revision_no"]) == rev + 1,
          "migration bumps pointer revision under optimistic lock",
          str(mig["active_view"].get("revision_no")))
    lineage = mig.get("lineage", {})
    check(lineage.get("status") == "COMMITTED"
          and lineage.get("from_view_id") == "fv_reader_rank_v2"
          and lineage.get("to_view_id") == "fv_reader_rank_v3"
          and lineage.get("committed_revision_no") == rev + 1,
          "migration response carries committed blood-lineage", json.dumps(lineage, ensure_ascii=False)[:400])
    check(lineage_count(db_path) == 1, "one lineage row persisted in WAL table",
          str(lineage_count(db_path)))
    check(raw_pointer(db_path) == ("fv_reader_rank_v3", rev + 1),
          "persisted pointer is v3 at rev+1", str(raw_pointer(db_path)))
    counts = cache_counts(db_path)
    check(counts.get("fv_reader_rank_v3") == candidate_count,
          "aligned v3 cache survives migration cutover", str(counts))
    check(sum(counts.values()) == candidate_count,
          "migration eviction purged non-v3 (v1/v2) cache rows", str(counts))

    # Step 7: stale migration must fail and retain the current v3 features.
    code_stale, _, err_stale = run_cli(
        ["migrate-view", "--catalog", str(CATALOG), "--db", str(db_path),
         "--to-view", "fv_reader_rank_v1", "--expected-revision", str(rev)],
    )
    check(code_stale == 2 and "STALE_REVISION" in err_stale,
          "stale migration rejected with STALE_REVISION (exit 2)", err_stale[-300:])
    check(raw_pointer(db_path) == ("fv_reader_rank_v3", rev + 1),
          "failed migration keeps v3 pointer at rev+1", str(raw_pointer(db_path)))
    check(cache_counts(db_path).get("fv_reader_rank_v3") == candidate_count,
          "failed migration retains old (current v3) feature cache", str(cache_counts(db_path)))
    check(lineage_count(db_path) == 1, "failed migration writes no extra lineage transition",
          str(lineage_count(db_path)))

    print(f"\n{checks - len(failures)}/{checks} acceptance checks passed.")
    if failures:
        print("ACCEPTANCE FAILED:")
        for item in failures:
            print(f"  - {item}")
        return 1
    print("ACCEPTANCE PASSED: pack/migrate entries satisfy view isolation, window fence, "
          "coexistence cache, optimistic lineage, and failure retention.")
    print(f"artifacts kept under: {workdir}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
