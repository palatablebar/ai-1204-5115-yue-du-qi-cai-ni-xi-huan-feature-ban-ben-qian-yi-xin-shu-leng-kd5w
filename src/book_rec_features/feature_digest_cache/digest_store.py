"""DAG cycle verification and SQLite WAL digest-keyed feature cache engine."""

from __future__ import annotations

from collections import OrderedDict
import json
import time
from typing import Any, Mapping, Sequence

from book_rec_features.core.reading_wal_db import ReadingWalDB
from book_rec_features.feature_digest_cache.contracts import (
    CacheDisposition,
    CacheLookupResult,
    DigestCacheConfig,
    EvictionReport,
    FeatureCacheKeySpec,
    FeatureGraphCycleError,
)


def validate_derivation_dag(dependency_graph: Mapping[str, Sequence[str]]) -> list[str]:
    """Validate that a feature derivation graph is acyclic and return topological order.

    graph cycle protection: rejects self-loops and multi-hop cycles
    with the explicit cycle path.
    """
    nodes = sorted(set(dependency_graph.keys()) | {dep for deps in dependency_graph.values() for dep in deps})
    state: dict[str, int] = {node: 0 for node in nodes}
    stack: list[str] = []
    topo: list[str] = []

    def dfs(node: str) -> None:
        state[node] = 1
        stack.append(node)
        for dep in sorted(dependency_graph.get(node, ())):
            dep_state = state.get(dep, 0)
            if dep_state == 1:
                idx = stack.index(dep)
                raise FeatureGraphCycleError(stack[idx:] + [dep])
            if dep_state == 0:
                dfs(dep)
        stack.pop()
        state[node] = 2
        topo.append(node)

    for node in nodes:
        if state[node] == 0:
            dfs(node)
    return topo


class FeatureDigestCacheEngine:
    """Two-level (memory LRU + SQLite WAL) cache keyed by view/encoder/policy digests."""

    def __init__(self, db: ReadingWalDB, config: DigestCacheConfig | None = None) -> None:
        self.db = db
        self.config = config or DigestCacheConfig()
        self._memory: OrderedDict[str, tuple[float, dict[str, Any]]] = OrderedDict()

    def _put_memory(self, cache_key: str, expires_at: float, payload: dict[str, Any]) -> None:
        self._memory[cache_key] = (expires_at, dict(payload))
        self._memory.move_to_end(cache_key)
        while len(self._memory) > self.config.max_memory_entries:
            self._memory.popitem(last=False)

    def lookup(
        self,
        key_spec: FeatureCacheKeySpec,
        now_ts: float | None = None,
    ) -> CacheLookupResult:
        """Look up a cached feature package, rejecting any version/config/TTL drift."""
        now = float(now_ts) if now_ts is not None else time.time()
        cache_key = key_spec.compute_key()

        mem_entry = self._memory.get(cache_key)
        if mem_entry is not None:
            expires_at, payload = mem_entry
            if now <= expires_at:
                self._memory.move_to_end(cache_key)
                return CacheLookupResult(
                    cache_key=cache_key,
                    disposition=CacheDisposition.HIT,
                    payload=dict(payload),
                    recompute_required=False,
                )
            self._memory.pop(cache_key, None)

        with self.db.transaction() as conn:
            row = conn.execute(
                "SELECT payload_json, expires_at_ts FROM feature_digest_entries WHERE cache_key = ?;",
                (cache_key,),
            ).fetchone()
            if row is not None:
                expires_at = float(row["expires_at_ts"])
                if now <= expires_at:
                    payload = json.loads(row["payload_json"])
                    self._put_memory(cache_key, expires_at, payload)
                    return CacheLookupResult(
                        cache_key=cache_key,
                        disposition=CacheDisposition.HIT,
                        payload=payload,
                        recompute_required=False,
                    )
                conn.execute("DELETE FROM feature_digest_entries WHERE cache_key = ?;", (cache_key,))
                return CacheLookupResult(
                    cache_key=cache_key,
                    disposition=CacheDisposition.EVICTED_TTL_EXPIRED,
                    payload=None,
                    recompute_required=True,
                    stale_reason="cache_entry_ttl_expired",
                )

            # Same (reader_id, book_id) rows under the SAME view lineage are stale
            # versions of this request's composite key (schema/encoder/policy/upstream
            # drift). Entries belonging to OTHER view_ids are coexisting recommendation
            # versions (dual-view gray release / historical re-scoring) and must never
            # be swept by a single specified-view lookup.
            stale_rows = conn.execute(
                """
                SELECT cache_key, view_id, schema_digest, encoder_digest, policy_digest, upstream_digest
                FROM feature_digest_entries
                WHERE reader_id = ? AND book_id = ? AND view_id = ?;
                """,
                (key_spec.reader_id, key_spec.book_id, key_spec.view_id),
            ).fetchall()
            if stale_rows:
                version_drifted = any(
                    str(r["view_id"]) != key_spec.view_id
                    or str(r["schema_digest"]) != key_spec.schema_digest
                    for r in stale_rows
                )
                for r in stale_rows:
                    stale_key = str(r["cache_key"])
                    self._memory.pop(stale_key, None)
                    conn.execute("DELETE FROM feature_digest_entries WHERE cache_key = ?;", (stale_key,))
                if version_drifted:
                    return CacheLookupResult(
                        cache_key=cache_key,
                        disposition=CacheDisposition.EVICTED_VERSION_DRIFT,
                        payload=None,
                        recompute_required=True,
                        stale_reason="view_or_schema_digest_changed",
                    )
                return CacheLookupResult(
                    cache_key=cache_key,
                    disposition=CacheDisposition.EVICTED_CONFIG_DRIFT,
                    payload=None,
                    recompute_required=True,
                    stale_reason="encoder_policy_or_upstream_digest_changed",
                )

        return CacheLookupResult(
            cache_key=cache_key,
            disposition=CacheDisposition.MISS_COLD,
            payload=None,
            recompute_required=True,
            stale_reason="cache_cold_miss",
        )

    def store(
        self,
        key_spec: FeatureCacheKeySpec,
        payload: dict[str, Any],
        now_ts: float | None = None,
    ) -> str:
        """Persist a computed feature package keyed by its composite version/config digest."""
        now = float(now_ts) if now_ts is not None else time.time()
        expires_at = now + max(1.0, self.config.ttl_seconds)
        cache_key = key_spec.compute_key()
        serialized = json.dumps(payload, ensure_ascii=False, sort_keys=True)

        with self.db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO feature_digest_entries (
                    cache_key, reader_id, book_id, view_id, schema_digest,
                    encoder_digest, policy_digest, upstream_digest,
                    payload_json, created_at_ts, expires_at_ts
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(cache_key) DO UPDATE SET
                    payload_json = excluded.payload_json,
                    created_at_ts = excluded.created_at_ts,
                    expires_at_ts = excluded.expires_at_ts;
                """,
                (
                    cache_key,
                    key_spec.reader_id,
                    key_spec.book_id,
                    key_spec.view_id,
                    key_spec.schema_digest,
                    key_spec.encoder_digest,
                    key_spec.policy_digest,
                    key_spec.upstream_digest,
                    serialized,
                    now,
                    expires_at,
                ),
            )
        self._put_memory(cache_key, expires_at, payload)
        return cache_key

    def evict_for_active_state(
        self,
        active_view_id: str,
        active_schema_digest: str,
        active_encoder_digest: str,
    ) -> EvictionReport:
        """Purge all cached entries whose view or encoder digest disagrees with active state."""
        with self.db.transaction() as conn:
            stale = conn.execute(
                """
                SELECT cache_key FROM feature_digest_entries
                WHERE view_id != ? OR schema_digest != ?
                   OR (? != '' AND encoder_digest != ?);
                """,
                (active_view_id, active_schema_digest, active_encoder_digest, active_encoder_digest),
            ).fetchall()
            stale_keys = [str(row["cache_key"]) for row in stale]
            for key in stale_keys:
                self._memory.pop(key, None)
            if stale_keys:
                conn.execute(
                    """
                    DELETE FROM feature_digest_entries
                    WHERE view_id != ? OR schema_digest != ?
                       OR (? != '' AND encoder_digest != ?);
                    """,
                    (active_view_id, active_schema_digest, active_encoder_digest, active_encoder_digest),
                )
            rem = conn.execute("SELECT COUNT(*) AS cnt FROM feature_digest_entries;").fetchone()
            remaining = int(rem["cnt"]) if rem is not None else 0

        return EvictionReport(
            evicted_count=len(stale_keys),
            active_view_id=active_view_id,
            active_schema_digest=active_schema_digest,
            active_encoder_digest=active_encoder_digest,
            remaining_entries=remaining,
        )

    def evict_for_view_scope(
        self,
        view_id: str,
        schema_digest: str,
        encoder_digest: str = "",
    ) -> EvictionReport:
        """Evict drifted entries confined to ONE view lineage.

        Used by request-scoped feature packing (an explicit ``--view`` / payload
        view). Unlike :meth:`evict_for_active_state` this never deletes rows of
        other coexisting views: the SQL predicate pins ``view_id`` exactly.
        """
        with self.db.transaction() as conn:
            stale = conn.execute(
                """
                SELECT cache_key FROM feature_digest_entries
                WHERE view_id = ?
                  AND (schema_digest != ? OR (? != '' AND encoder_digest != ?));
                """,
                (view_id, schema_digest, encoder_digest, encoder_digest),
            ).fetchall()
            stale_keys = [str(row["cache_key"]) for row in stale]
            for key in stale_keys:
                self._memory.pop(key, None)
            if stale_keys:
                conn.execute(
                    """
                    DELETE FROM feature_digest_entries
                    WHERE view_id = ?
                      AND (schema_digest != ? OR (? != '' AND encoder_digest != ?));
                    """,
                    (view_id, schema_digest, encoder_digest, encoder_digest),
                )
            rem = conn.execute("SELECT COUNT(*) AS cnt FROM feature_digest_entries;").fetchone()
            remaining = int(rem["cnt"]) if rem is not None else 0

        return EvictionReport(
            evicted_count=len(stale_keys),
            active_view_id=view_id,
            active_schema_digest=schema_digest,
            active_encoder_digest=encoder_digest,
            remaining_entries=remaining,
        )

    def count_entries_by_view(self) -> dict[str, int]:
        """Return persisted cache entry counts grouped by view_id (coexistence observability)."""
        with self.db.readonly() as conn:
            rows = conn.execute(
                "SELECT view_id, COUNT(*) AS cnt FROM feature_digest_entries GROUP BY view_id;"
            ).fetchall()
        return {str(row["view_id"]): int(row["cnt"]) for row in rows}
