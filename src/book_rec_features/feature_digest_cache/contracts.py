"""Contracts and exceptions for digest-keyed feature caching and DAG validation."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any

from book_rec_features.core.reading_wal_db import canonical_digest


class FeatureGraphCycleError(ValueError):
    """Raised when a multi-stage feature derivation dependency graph contains a cycle."""

    def __init__(self, cycle_path: list[str]) -> None:
        super().__init__(f"Cyclic feature derivation graph detected: {' -> '.join(cycle_path)}")
        self.cycle_path = cycle_path


class CacheDisposition(str, Enum):
    """Outcome of a feature digest cache lookup."""

    HIT = "HIT"
    MISS_COLD = "MISS_COLD"
    EVICTED_VERSION_DRIFT = "EVICTED_VERSION_DRIFT"
    EVICTED_CONFIG_DRIFT = "EVICTED_CONFIG_DRIFT"
    EVICTED_TTL_EXPIRED = "EVICTED_TTL_EXPIRED"


@dataclass(frozen=True)
class DigestCacheConfig:
    """Cache sizing and invalidation policy parameters."""

    max_memory_entries: int = 2048
    ttl_seconds: float = 3600.0
    evict_on_version_change: bool = True

    @classmethod
    def from_policy(cls, policy: dict[str, Any]) -> DigestCacheConfig:
        section = policy.get("digest_cache", policy)
        return cls(
            max_memory_entries=max(16, int(section.get("max_memory_entries", 2048))),
            ttl_seconds=float(section.get("ttl_seconds", 3600.0)),
            evict_on_version_change=bool(section.get("evict_on_version_change", True)),
        )


@dataclass(frozen=True)
class FeatureCacheKeySpec:
    """Composite key binding a cached feature package to view, encoder, policy, and slice."""

    reader_id: str
    book_id: str
    view_id: str
    schema_digest: str
    encoder_digest: str
    policy_digest: str
    upstream_digest: str

    def compute_key(self) -> str:
        return canonical_digest(
            {
                "reader_id": self.reader_id,
                "book_id": self.book_id,
                "view_id": self.view_id,
                "schema_digest": self.schema_digest,
                "encoder_digest": self.encoder_digest,
                "policy_digest": self.policy_digest,
                "upstream_digest": self.upstream_digest,
            },
            length=32,
        )


@dataclass(frozen=True)
class CacheLookupResult:
    """Result returned by cache lookup including invalidation diagnostics."""

    cache_key: str
    disposition: CacheDisposition
    payload: dict[str, Any] | None
    recompute_required: bool
    stale_reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "cache_key": self.cache_key,
            "disposition": self.disposition.value,
            "recompute_required": self.recompute_required,
            "stale_reason": self.stale_reason,
            "has_payload": self.payload is not None,
        }


@dataclass(frozen=True)
class EvictionReport:
    """Summary emitted after purging stale feature packages upon view or encoder change."""

    evicted_count: int
    active_view_id: str
    active_schema_digest: str
    active_encoder_digest: str
    remaining_entries: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "evicted_count": self.evicted_count,
            "active_view_id": self.active_view_id,
            "active_schema_digest": self.active_schema_digest,
            "active_encoder_digest": self.active_encoder_digest,
            "remaining_entries": self.remaining_entries,
        }
