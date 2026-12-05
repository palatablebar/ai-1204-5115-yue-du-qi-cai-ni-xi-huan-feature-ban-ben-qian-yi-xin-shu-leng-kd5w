"""CLI entrypoint and end-to-end orchestration pipeline for reader ranking features."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
import tempfile
from typing import Any

from book_rec_features.catalog_version_shim import (
    CatalogVersionService,
    StaleRevisionError,
    ViewEffectiveWindowError,
)
from book_rec_features.cold_title_fallback import (
    ColdFallbackConfig,
    ColdTitleFallbackService,
)
from book_rec_features.core.reading_wal_db import (
    ReadingWalDB,
    canonical_digest,
    load_policy_config,
)
from book_rec_features.feature_digest_cache import (
    CacheDisposition,
    DigestCacheConfig,
    FeatureDigestCacheService,
)
from book_rec_features.genre_oof_encoder import (
    GenreOofEncoderService,
    OofEncoderConfig,
)
from book_rec_features.reader_slice_loader import (
    ReaderSliceService,
    ShelfStatus,
    SliceAssemblyConfig,
)
from book_rec_features.reading_feat_ledger import (
    RankingFeaturePackage,
    ReadingFeatLedgerService,
)
from book_rec_features.stale_shard_fence import (
    StaleFenceConfig,
    StaleShardFenceService,
)


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CATALOG_PATH = PROJECT_ROOT / "sample_data" / "catalog_views_registry.json"
DEFAULT_NORMAL_DATA_PATH = PROJECT_ROOT / "sample_data" / "bookshelf_events_normal.json"
DEFAULT_DEGRADED_DATA_PATH = PROJECT_ROOT / "sample_data" / "bookshelf_events_degraded.json"

FEATURE_PIPELINE_DAG: dict[str, list[str]] = {
    "catalog_version_shim": [],
    "reader_slice_loader": [],
    "genre_oof_encoder": ["catalog_version_shim"],
    "cold_title_fallback": ["catalog_version_shim"],
    "stale_shard_fence": ["catalog_version_shim", "reader_slice_loader"],
    "feature_digest_cache": ["catalog_version_shim", "genre_oof_encoder"],
    "reading_feat_ledger": [
        "catalog_version_shim",
        "reader_slice_loader",
        "cold_title_fallback",
        "stale_shard_fence",
        "feature_digest_cache",
    ],
}


class ReaderFeaturePipeline:
    """Orchestrates M1..M7 across SQLite WAL state propagation and provenance auditing."""

    def __init__(
        self,
        db_path: str | Path,
        policy_path: str | Path | None = None,
    ) -> None:
        self.db = ReadingWalDB(db_path)
        self.policy = load_policy_config(policy_path)
        self.policy_digest = canonical_digest(self.policy)
        self.catalog_svc = CatalogVersionService(self.db)
        self.slice_svc = ReaderSliceService(SliceAssemblyConfig.from_policy(self.policy))
        self.encoder_svc = GenreOofEncoderService(OofEncoderConfig.from_policy(self.policy))
        self.fallback_svc = ColdTitleFallbackService(ColdFallbackConfig.from_policy(self.policy))
        self.fence_svc = StaleShardFenceService(StaleFenceConfig.from_policy(self.policy))
        self.cache_svc = FeatureDigestCacheService(
            self.db, DigestCacheConfig.from_policy(self.policy)
        )
        self.ledger_svc = ReadingFeatLedgerService(self.db)

    def bootstrap_catalog(
        self,
        catalog_payload: dict[str, Any],
        default_view_id: str | None = None,
    ) -> dict[str, Any]:
        """Register view specs from catalog payload and ensure an active view exists."""
        views = self.catalog_svc.register_catalog(catalog_payload.get("views", []))
        target_view = default_view_id or str(self.policy.get("active_view_default", "fv_reader_rank_v2"))
        active = self.catalog_svc.ensure_active_view(target_view)
        return {
            "registered_views": [v.view_id for v in views],
            "active_view": active.to_dict(),
        }

    def migrate_active_view(
        self,
        target_view_id: str,
        expected_revision: int,
        encoder_digest: str = "",
    ) -> dict[str, Any]:
        """Switch the GLOBAL active view through the optimistic-lock entry and record lineage.

        Ordering guarantees failure retention:

        1. ``catalog_svc.activate_view`` is the only entry that moves the singleton
           pointer and it commits under ``WHERE revision_no = expected_revision``.
           A stale/unknown target raises before any cache or lineage write, so the
           previous active view pointer and its feature cache stay intact.
        2. Only after the commit succeeds does the global cutover eviction run,
           purging cache entries not aligned to the newly committed view.
        3. A durable ``view_migration_lineage`` row records from/to revisions,
           digests and eviction counts for blood-lineage auditing.
        """
        before = self.catalog_svc.get_active_view()
        active = self.catalog_svc.activate_view(
            view_id=target_view_id,
            expected_revision=expected_revision,
            encoder_digest=encoder_digest,
        )
        eviction = self.cache_svc.synchronize_with_view(active, encoder_digest=encoder_digest)
        lineage = self.catalog_svc.record_committed_migration(
            before=before,
            committed=active,
            expected_revision=expected_revision,
            encoder_digest=encoder_digest or active.encoder_digest,
            evicted_cache_count=eviction.evicted_count,
            remaining_cache_entries=eviction.remaining_entries,
        )
        return {
            "active_view": active.to_dict(),
            "cache_eviction": eviction.to_dict(),
            "lineage": lineage.to_dict(),
        }

    def _resolve_pack_binding(
        self,
        payload: dict[str, Any],
        target_view_id: str | None,
    ) -> tuple[Any, dict[str, Any]]:
        """Resolve the per-request feature-view binding for one pack call.

        A view explicitly selected by the caller (``--view`` / request body
        ``active_view_id``) is bound REQUEST-LOCALLY: the singleton global active
        pointer is never rewritten and no global cache purge is triggered. The
        request timestamp is hard-verified against the selected view's half-open
        effective window. When no view is selected the committed global pointer
        is used (initializing it once to the policy default if absent).
        """
        request_ts = str(payload.get("request_ts", "2026-04-20T12:00:00Z"))
        requested_view_id = target_view_id or payload.get("active_view_id")
        global_active = self.catalog_svc.get_active_view()

        if requested_view_id:
            requested_id = str(requested_view_id)
            spec = self.catalog_svc.get_view(requested_id)
            if spec is None:
                raise KeyError(f"Unknown target view_id: {requested_id}")
            # Hard window fence: raises ViewEffectiveWindowError outside [from, to).
            window_report = self.catalog_svc.evaluate_window(spec, request_ts)
            binding = self.catalog_svc.build_request_binding(spec, global_active)
            scope = "explicit_view"
            pointer_matches = bool(
                global_active is not None and global_active.active_view_id == requested_id
            )
        else:
            if global_active is None:
                default_view_id = str(
                    self.policy.get("active_view_default", "fv_reader_rank_v2")
                )
                global_active = self.catalog_svc.ensure_active_view(default_view_id)
            spec = self.catalog_svc.get_view(global_active.active_view_id)
            if spec is None:
                raise KeyError(
                    f"Committed active view is not registered: {global_active.active_view_id}"
                )
            window_report = self.catalog_svc.evaluate_window(spec, request_ts)
            binding = global_active
            scope = "active_pointer"
            pointer_matches = True

        binding_report = {
            "scope": scope,
            "requested_view_id": str(requested_view_id) if requested_view_id else None,
            "request_ts": request_ts,
            "window": window_report,
            "pointer_matches_requested_view": pointer_matches,
            "global_pointer_preserved": True,
            "global_active_view": global_active.to_dict() if global_active is not None else None,
        }
        return binding, binding_report

    def pack_features(
        self,
        payload: dict[str, Any],
        batch_id: str | None = None,
        target_view_id: str | None = None,
        report_path: str | Path | None = None,
    ) -> dict[str, Any]:
        """Execute full feature derivation DAG and persist provenance ledger rows.

        The packing view is a per-request binding: an explicit ``target_view_id``
        never mutates the global active pointer and cache reconciliation is
        scoped to that one view lineage, so multiple recommendation versions can
        coexist in the digest cache. The request timestamp must lie inside the
        selected view's effective window.
        """
        dag_order = self.cache_svc.verify_feature_dag(FEATURE_PIPELINE_DAG)
        request_ts = str(payload.get("request_ts", "2026-04-20T12:00:00Z"))

        # Resolve the request-scoped view contract and enforce the effective window.
        pack_view, view_binding = self._resolve_pack_binding(payload, target_view_id)
        selected_spec = self.catalog_svc.get_view(pack_view.active_view_id)
        assert selected_spec is not None  # guaranteed by _resolve_pack_binding

        # M3: Causal leak-free OOF target encoding + Welford scaling bound to the
        # REQUEST binding. The fitted encoder digest is attached to the local
        # binding only; it is never written back to the global pointer here.
        _, fit_summary = self.encoder_svc.fit_for_view(
            raw_interactions=payload.get("training_interactions", []),
            active_view=pack_view,
            cutoff_ts=request_ts,
        )
        pack_view = self.catalog_svc.build_request_binding(
            selected_spec,
            self.catalog_svc.get_active_view(),
            encoder_digest=fit_summary.encoder_digest,
        )

        # M6: Reconcile cache within the selected view lineage only. Entries of
        # other coexisting views (and the untouched global pointer's version) are
        # never purged by a single specified-view pack.
        eviction_report = self.cache_svc.reconcile_request_view(
            pack_view, encoder_digest=fit_summary.encoder_digest
        )

        # M4: Calibrate temperature and load historical priors
        cal_summary = self.fallback_svc.calibrate(payload.get("calibration_pairs", []))
        prior_counts = self.encoder_svc.export_prior_counts()
        self.fallback_svc.bind_priors(
            genre_counts=prior_counts["genre"],
            author_counts=prior_counts["author"],
            global_prior=fit_summary.global_prior,
        )

        # M1: Assemble mixed-length padded reader slices with batch invariance
        shelves = self.slice_svc.parse_slices(payload.get("readers", []))
        slice_report = self.slice_svc.assemble_batch(shelves, request_ts)
        invariance_check = self.slice_svc.verify_batch_invariance(shelves, request_ts)

        # M5: Evaluate stale shard fences against the request-bound view
        freshness_by_reader = self.fence_svc.inspect_batch(shelves, request_ts, pack_view)
        freshness_summary = self.fence_svc.summarize_batch(freshness_by_reader)

        resolved_batch_id = batch_id or f"batch_{canonical_digest({'ts': request_ts, 'view': pack_view.active_view_id, 'rev': pack_view.revision_no}, 12)}"
        packages: list[RankingFeaturePackage] = []

        for cand in payload.get("candidates", []):
            reader_id = str(cand["reader_id"])
            book_id = str(cand["book_id"])
            reader_feat = slice_report.features.get(reader_id)
            if reader_feat is None:
                reader_feat = self.slice_svc.assemble_one(
                    {
                        "reader_id": reader_id,
                        "short_events": [],
                        "long_events": [],
                        "short_shard_ts": "",
                        "long_shard_ts": "",
                    },
                    request_ts,
                )
            freshness = freshness_by_reader.get(reader_id)
            if freshness is None:
                empty_shelf = self.slice_svc.parse_slices([{"reader_id": reader_id}])[0]
                freshness = self.fence_svc.inspect_reader(empty_shelf, request_ts, pack_view)

            reader_has_history = reader_feat.shelf_status == ShelfStatus.ACTIVE_HISTORY
            fallback_decision = self.fallback_svc.evaluate_candidate(
                cand, active_view=pack_view, reader_has_history=reader_has_history
            )

            upstream_digest = canonical_digest(
                {
                    "slice_digest": reader_feat.slice_digest,
                    "freshness": freshness.to_dict(),
                    "cand": cand,
                }
            )
            key_spec = self.cache_svc.build_key_spec(
                reader_id=reader_id,
                book_id=book_id,
                active_view=pack_view,
                encoder_summary=fit_summary,
                policy_digest=self.policy_digest,
                upstream_digest=upstream_digest,
            )
            lookup = self.cache_svc.lookup(key_spec)
            if lookup.disposition == CacheDisposition.HIT and lookup.payload is not None:
                raw_migrated_source = dict(lookup.payload["raw_features"])
            else:
                encoded = self.encoder_svc.encode_candidate(
                    genre=str(cand.get("genre", "unknown")),
                    subgenre=str(cand.get("subgenre", "general")),
                    author_id=str(cand.get("author_id", "unknown")),
                    chapter_velocity=float(cand.get("chapter_velocity", 0.0)),
                    session_minutes=float(cand.get("session_minutes", 0.0)),
                )
                raw_combined: dict[str, Any] = {
                    "short_decay_minutes": reader_feat.short_decay_minutes,
                    "long_decay_minutes": reader_feat.long_decay_minutes,
                    "completion_rate": reader_feat.completion_rate,
                    "short_to_long_ratio": reader_feat.short_to_long_ratio,
                    "genre_oof_ctr": encoded.genre_oof_ctr,
                    "author_oof_ctr": encoded.author_oof_ctr,
                    "genre_sub_oof_ctr": encoded.genre_sub_oof_ctr,
                    "norm_chapter_velocity": encoded.norm_chapter_velocity,
                    "norm_session_minutes": encoded.norm_session_minutes,
                    "cold_prior_score": fallback_decision.cold_prior_score,
                    "calibrated_finish_prob": fallback_decision.calibrated_finish_prob,
                    "ood_energy_score": fallback_decision.ood_energy_score,
                    "freshness_weight": freshness.freshness_weight,
                    "shard_degraded_flag": freshness.shard_degraded_flag,
                }
                raw_migrated_source = self.fence_svc.apply_degradation(raw_combined, freshness)
                self.cache_svc.store(key_spec, {"raw_features": raw_migrated_source})

            migrated = self.catalog_svc.migrate_payload(
                raw_migrated_source, target_view_id=pack_view.active_view_id
            )
            pkg = self.ledger_svc.build_package(
                batch_id=resolved_batch_id,
                reader_id=reader_id,
                book_id=book_id,
                active_view=pack_view,
                encoder_digest=fit_summary.encoder_digest,
                cache_disposition=lookup.disposition,
                fallback_decision=fallback_decision,
                freshness_report=freshness,
                shelf_status=reader_feat.shelf_status,
                migrated=migrated,
            )
            packages.append(pkg)

        ledger_summary = self.ledger_svc.record_and_export(
            batch_id=resolved_batch_id,
            packages=packages,
            active_view=pack_view,
            encoder_digest=fit_summary.encoder_digest,
            report_path=report_path,
        )

        return {
            "batch_id": resolved_batch_id,
            "dag_order": dag_order,
            "journal_mode": self.db.journal_mode(),
            "active_view": pack_view.to_dict(),
            "view_binding": view_binding,
            "cache_entries_by_view": self.cache_svc.count_entries_by_view(),
            "oof_summary": fit_summary.to_dict(),
            "calibration_summary": cal_summary.to_dict(),
            "batch_invariance": invariance_check,
            "freshness_summary": freshness_summary,
            "cache_eviction": eviction_report.to_dict(),
            "ledger_summary": ledger_summary.to_dict(),
            "packages": [pkg.to_dict() for pkg in packages],
        }


def _load_json(path: str | Path) -> dict[str, Any]:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def _run_sample_scenario(
    data_path: Path,
    catalog_path: Path,
    db_path: str | None,
    report_path: str | None,
) -> dict[str, Any]:
    catalog = _load_json(catalog_path)
    payload = _load_json(data_path)
    if db_path is not None:
        pipeline = ReaderFeaturePipeline(db_path=db_path)
        pipeline.bootstrap_catalog(catalog, default_view_id=payload.get("active_view_id"))
        return pipeline.pack_features(payload, report_path=report_path)

    with tempfile.TemporaryDirectory(prefix="book_rec_cli_") as tmp_dir:
        tmp_db = Path(tmp_dir) / "runtime_state.db"
        pipeline = ReaderFeaturePipeline(db_path=tmp_db)
        pipeline.bootstrap_catalog(catalog, default_view_id=payload.get("active_view_id"))
        return pipeline.pack_features(payload, report_path=report_path)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="book-rec-features",
        description="Reader recommendation feature-view migration and cold-title fallback CLI.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="Run normal bookshelf feature packing demo.")
    p_demo.add_argument("--db", default=None, help="Optional SQLite WAL path.")
    p_demo.add_argument("--report", default=None, help="Optional atomic JSON audit output path.")

    p_deg = sub.add_parser("degraded", help="Run degraded/dirty bookshelf edge-case scenario.")
    p_deg.add_argument("--db", default=None, help="Optional SQLite WAL path.")
    p_deg.add_argument("--report", default=None, help="Optional atomic JSON audit output path.")

    p_pack = sub.add_parser("pack-features", help="Pack ranking features from custom JSON input.")
    p_pack.add_argument("--input", required=True, help="Input events/candidates JSON path.")
    p_pack.add_argument("--catalog", default=str(DEFAULT_CATALOG_PATH), help="Catalog views JSON path.")
    p_pack.add_argument("--db", required=True, help="SQLite WAL state database path.")
    p_pack.add_argument("--view", default=None, help="Target active feature view ID.")
    p_pack.add_argument("--run-id", dest="batch_id", default=None, help="Optional explicit run batch identifier.")
    p_pack.add_argument("--report", default=None, help="Optional atomic JSON audit output path.")

    p_mig = sub.add_parser("migrate-view", help="Migrate active feature view with optimistic lock.")
    p_mig.add_argument("--catalog", default=str(DEFAULT_CATALOG_PATH), help="Catalog views JSON path.")
    p_mig.add_argument("--db", required=True, help="SQLite WAL state database path.")
    p_mig.add_argument("--to-view", required=True, help="Target view ID to activate.")
    p_mig.add_argument("--expected-revision", type=int, required=True, help="Expected current WAL revision.")
    return parser


def _emit_cli_error(exc: Exception, code: str, details: dict[str, Any] | None = None) -> None:
    payload: dict[str, Any] = {"error": str(exc), "code": code}
    if details:
        payload.update(details)
    print(json.dumps(payload, ensure_ascii=False), file=sys.stderr)


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        if args.command == "demo":
            result = _run_sample_scenario(
                DEFAULT_NORMAL_DATA_PATH, DEFAULT_CATALOG_PATH, args.db, args.report
            )
        elif args.command == "degraded":
            result = _run_sample_scenario(
                DEFAULT_DEGRADED_DATA_PATH, DEFAULT_CATALOG_PATH, args.db, args.report
            )
        elif args.command == "pack-features":
            pipeline = ReaderFeaturePipeline(db_path=args.db)
            pipeline.bootstrap_catalog(_load_json(args.catalog), default_view_id=args.view)
            result = pipeline.pack_features(
                _load_json(args.input),
                batch_id=args.batch_id,
                target_view_id=args.view,
                report_path=args.report,
            )
        elif args.command == "migrate-view":
            pipeline = ReaderFeaturePipeline(db_path=args.db)
            pipeline.bootstrap_catalog(_load_json(args.catalog))
            result = pipeline.migrate_active_view(
                target_view_id=args.to_view,
                expected_revision=args.expected_revision,
            )
        else:
            parser.error(f"Unsupported command: {args.command}")
            return 2
    except ViewEffectiveWindowError as exc:
        _emit_cli_error(exc, exc.code, {"window": exc.to_dict()})
        return 2
    except StaleRevisionError as exc:
        _emit_cli_error(
            exc,
            "STALE_REVISION",
            {
                "target_id": exc.target_id,
                "expected_revision": exc.expected_revision,
                "current_revision": exc.current_revision,
            },
        )
        return 2

    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
