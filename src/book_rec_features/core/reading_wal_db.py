"""SQLite WAL state store, canonical digesting, UTC parsing, and atomic JSON export."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
from typing import Any, Iterator


DEFAULT_POLICY_PATH = Path(__file__).resolve().parents[3] / "configs" / "reader_feature_policy.json"


def parse_utc_timestamp(value: str | float | int | datetime) -> float:
    """Normalize ISO-8601 strings (Z or offset) or numeric epochs to UTC epoch seconds."""
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).timestamp()
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip()
    if not text:
        raise ValueError("Empty timestamp string is not allowed")
    normalized = text[:-1] + "+00:00" if text.endswith(("Z", "z")) else text
    dt = datetime.fromisoformat(normalized)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).timestamp()


def canonical_digest(payload: Any, length: int = 24) -> str:
    """Compute a deterministic SHA-256 hex digest over a JSON-serializable structure."""
    encoded = json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()[:length]


def atomic_write_json(target_path: str | Path, payload: Any) -> Path:
    """Write JSON via temporary sibling file + fsync + atomic os.replace."""
    destination = Path(target_path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{destination.name}.",
        suffix=".tmp",
        dir=str(destination.parent),
    )
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(str(tmp_path), str(destination))
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise
    return destination


def load_policy_config(policy_path: str | Path | None = None) -> dict[str, Any]:
    """Load the JSON policy file with fallback to the bundled default configuration."""
    candidate = Path(policy_path) if policy_path is not None else DEFAULT_POLICY_PATH
    if not candidate.is_file():
        raise FileNotFoundError(f"Policy configuration file not found: {candidate}")
    raw = candidate.read_text(encoding="utf-8")
    parsed = json.loads(raw)
    if not isinstance(parsed, dict):
        raise ValueError("Policy configuration root must be a JSON object")
    return parsed


class ReadingWalDB:
    """SQLite WAL backing store shared across catalog migration, digest cache, and ledger."""

    SCHEMA_SQL = """
    CREATE TABLE IF NOT EXISTS feature_view_versions (
        view_id TEXT PRIMARY KEY,
        schema_version INTEGER NOT NULL,
        revision_no INTEGER NOT NULL DEFAULT 1,
        effective_from_ts REAL NOT NULL,
        effective_to_ts REAL NOT NULL,
        schema_digest TEXT NOT NULL,
        spec_json TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'REGISTERED',
        updated_at_ts REAL NOT NULL
    );

    CREATE TABLE IF NOT EXISTS active_view_pointer (
        singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
        active_view_id TEXT NOT NULL,
        schema_version INTEGER NOT NULL,
        revision_no INTEGER NOT NULL,
        schema_digest TEXT NOT NULL,
        encoder_digest TEXT NOT NULL DEFAULT '',
        committed_at_ts REAL NOT NULL
    );

    CREATE TABLE IF NOT EXISTS feature_digest_entries (
        cache_key TEXT PRIMARY KEY,
        reader_id TEXT NOT NULL,
        book_id TEXT NOT NULL,
        view_id TEXT NOT NULL,
        schema_digest TEXT NOT NULL,
        encoder_digest TEXT NOT NULL,
        policy_digest TEXT NOT NULL,
        upstream_digest TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        created_at_ts REAL NOT NULL,
        expires_at_ts REAL NOT NULL
    );

    CREATE INDEX IF NOT EXISTS idx_digest_view
        ON feature_digest_entries (view_id, schema_digest, encoder_digest);

    CREATE TABLE IF NOT EXISTS provenance_ledger (
        ledger_id TEXT PRIMARY KEY,
        batch_id TEXT NOT NULL,
        reader_id TEXT NOT NULL,
        book_id TEXT NOT NULL,
        view_id TEXT NOT NULL,
        schema_version INTEGER NOT NULL,
        schema_digest TEXT NOT NULL,
        encoder_digest TEXT NOT NULL,
        cache_disposition TEXT NOT NULL,
        fallback_tier TEXT NOT NULL,
        ood_rejected INTEGER NOT NULL,
        stale_flags_json TEXT NOT NULL,
        feature_dim INTEGER NOT NULL,
        feature_vector_digest TEXT NOT NULL,
        recorded_at_ts REAL NOT NULL
    );

    CREATE INDEX IF NOT EXISTS idx_ledger_batch
        ON provenance_ledger (batch_id);

    CREATE TABLE IF NOT EXISTS view_migration_lineage (
        lineage_id TEXT PRIMARY KEY,
        from_view_id TEXT NOT NULL DEFAULT '',
        from_revision_no INTEGER NOT NULL DEFAULT 0,
        to_view_id TEXT NOT NULL,
        expected_revision INTEGER NOT NULL,
        committed_revision_no INTEGER NOT NULL,
        from_schema_digest TEXT NOT NULL DEFAULT '',
        to_schema_digest TEXT NOT NULL DEFAULT '',
        encoder_digest TEXT NOT NULL DEFAULT '',
        status TEXT NOT NULL DEFAULT 'COMMITTED',
        reason_code TEXT NOT NULL DEFAULT '',
        error_message TEXT NOT NULL DEFAULT '',
        evicted_cache_count INTEGER NOT NULL DEFAULT 0,
        remaining_cache_entries INTEGER NOT NULL DEFAULT 0,
        created_at_ts REAL NOT NULL
    );

    CREATE INDEX IF NOT EXISTS idx_migration_lineage_time
        ON view_migration_lineage (created_at_ts DESC);
    """

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._initialize_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=15.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute("PRAGMA busy_timeout=5000;")
        return conn

    def _initialize_schema(self) -> None:
        conn = self._connect()
        try:
            conn.executescript(self.SCHEMA_SQL)
        finally:
            conn.close()

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Yield a WAL SQLite connection inside an IMMEDIATE transaction."""
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            yield conn
            conn.execute("COMMIT;")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    @contextmanager
    def readonly(self) -> Iterator[sqlite3.Connection]:
        """Yield a WAL SQLite connection for consistent snapshot reads."""
        conn = self._connect()
        try:
            yield conn
        finally:
            conn.close()

    def journal_mode(self) -> str:
        """Return the active SQLite journal mode (expected 'wal')."""
        with self.readonly() as conn:
            row = conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row is not None else ""

    def table_counts(self) -> dict[str, int]:
        """Return row counts for core persisted state tables."""
        tables = (
            "feature_view_versions",
            "active_view_pointer",
            "feature_digest_entries",
            "provenance_ledger",
            "view_migration_lineage",
        )
        counts: dict[str, int] = {}
        with self.readonly() as conn:
            for tbl in tables:
                row = conn.execute(f"SELECT COUNT(*) AS cnt FROM {tbl};").fetchone()
                counts[tbl] = int(row["cnt"]) if row is not None else 0
        return counts
