"""Orchestrates extract -> filter -> transform -> load for every object mapping, in load order.

Source and target systems are resolved per mapping through the :class:`ConnectionHub`, so the same
pipeline moves data between any pair of connectors."""
from __future__ import annotations

import json
import logging
import os
import time
from datetime import datetime
from pathlib import Path
from typing import Callable, Optional

from .config import ConfigError, ObjectMapping, Settings
from .connectors import SourceReader, TargetConnector
from .hub import ConnectionHub, load_plugins
from .ids import normalize_key
from .loader import BatchLoader, LoadAborted, LoadCancelled
from .loader_export import export_loader_files
from .ratelimit import RateLimiter
from .reporting import CsvSink, ObjectStats, format_summary, write_summary
from .reports import export_target_errors, export_target_success
from .transformer import RecordTransformer, passes_filters
from .xref import XrefStore

log = logging.getLogger(__name__)


def select_objects(mappings: list[ObjectMapping], only: Optional[list[str]]) -> list[ObjectMapping]:
    if not only:
        return [m for m in mappings if m.enabled]
    known = {m.name for m in mappings}
    unknown = [n for n in only if n not in known]
    if unknown:
        raise ConfigError(f"Unknown object mapping(s): {unknown}. Known: {sorted(known)}")
    return [m for m in mappings if m.name in only]  # keeps load order


def check_headers(obj: ObjectMapping, source: SourceReader) -> None:
    missing = sorted(c for c in obj.referenced_columns() if c.lower() not in source.lower_headers)
    if missing:
        raise ConfigError(f"{source.name} is missing columns used by mapping "
                          f"'{obj.name}' ({obj.mapping_file}): {missing}")


class MigrationPipeline:
    def __init__(self, settings: Settings, mappings: list[ObjectMapping], *, dry_run: bool = False,
                 only: Optional[list[str]] = None, resume: bool = False,
                 client: Optional[TargetConnector] = None, run_id: Optional[str] = None,
                 hub: Optional[ConnectionHub] = None, results_connection: Optional[str] = None,
                 progress: Optional[Callable[[dict], None]] = None,
                 cancelled: Optional[Callable[[], bool]] = None):
        """``client`` forces one target connector for every mapping (tests, embedding).
        ``progress(info)`` is called after every batch; ``cancelled()`` is polled before each one."""
        self.progress_cb = progress
        self.cancelled = cancelled
        self.settings = settings
        self.run = settings.run
        self.dry_run = dry_run
        self.resume = resume
        self.results_connection = results_connection or self.run.results_connection
        self.objects = select_objects(mappings, only)
        self.run_id = run_id or datetime.now().strftime("%Y%m%d_%H%M%S") + ("_dryrun" if dry_run else "")
        self.out_dir = Path(self.run.output_dir) / self.run_id
        self.out_dir.mkdir(parents=True, exist_ok=True)
        self.stats: list[ObjectStats] = []

        load_plugins(settings)
        self._owns_hub = hub is None
        self.hub = hub or ConnectionHub(settings, target_override=client)
        self._targets: dict[str, TargetConnector] = {}   # mapping name -> target (live runs)
        self._limiters: dict[int, RateLimiter] = {}      # one per target, shared by every mapping loading into it

        if dry_run:
            self.xref = XrefStore.in_memory_copy(self.run.xref_db)
        else:
            self.xref = XrefStore(self.run.xref_db)
            authed: set[int] = set()
            for obj in self.objects:   # fail fast on bad credentials / unsupported operations
                target = self.hub.target_for(obj)
                self._targets[obj.name] = target
                if id(target) not in authed:
                    target.authenticate()
                    authed.add(id(target))

    # ------------------------------------------------------------------ public
    def execute(self) -> list[ObjectStats]:
        mode = "DRY RUN (nothing written to the target)" if self.dry_run else \
            "LIVE -> " + ", ".join(sorted({t.name for t in self._targets.values()}))
        log.info("Run %s | %s | objects: %s", self.run_id, mode, [o.name for o in self.objects])
        try:
            for obj in self.objects:
                stats = ObjectStats(object=obj.name, target_object=obj.target_object)
                self.stats.append(stats)
                started = time.time()
                try:
                    self._primary_pass(obj, stats)
                    if obj.deferred_fields:
                        self._deferred_pass(obj, stats)
                    stats.status = "COMPLETED_WITH_ERRORS" if stats.has_errors else "OK"
                except LoadAborted as exc:
                    stats.status = "CANCELLED" if isinstance(exc, LoadCancelled) else "ABORTED"
                    raise
                finally:
                    stats.seconds = round(time.time() - started, 1)
                if not stats.balanced:
                    log.error("[%s] row counts do not reconcile: %s", obj.name, stats)
        finally:
            self._finish()
        return self.stats

    # ------------------------------------------------------------------ passes
    def _source(self, obj: ObjectMapping) -> SourceReader:
        try:
            src = self.hub.source_for(obj).open(obj.source_object)
        except FileNotFoundError as exc:
            raise ConfigError(str(exc)) from None
        check_headers(obj, src)
        return src

    def _loader(self, obj: ObjectMapping, operation: str, id_param: Optional[str], suffix: str,
                record_xref: bool) -> BatchLoader:
        target = self._targets[obj.name]
        limit = int(getattr(target, "max_batch_size", 500))
        # a bulk target takes thousands of rows per job, so its own size is the default, not run.batch_size
        default_size = limit if getattr(target, "bulk_mode", False) else self.run.batch_size
        if target.is_file_object(obj.target_object):     # one upload per record: small batches keep progress and retries sharp
            default_size = min(default_size, 10)
        return BatchLoader(
            target, self.xref, object_name=obj.name, target_object=obj.target_object,
            operation=operation, id_param=id_param, run_id=self.run_id,
            batch_size=min(int(obj.batch_size or default_size), limit),
            max_batch_bytes=self.run.max_batch_bytes,
            max_consecutive_failed_batches=self.run.max_consecutive_failed_batches,
            results_path=self.out_dir / f"{obj.name}{suffix}_results.json",
            record_xref=record_xref,
            max_error_percent=self.run.max_error_percent, max_errors=self.run.max_errors,
            error_check_min_rows=self.run.error_check_min_rows, retry_attempts=self.run.retry_attempts,
            workers=self.run.workers, limiter=self._limiter(target),
            progress=self._on_progress, cancelled=self.cancelled)

    def _limiter(self, target: TargetConnector) -> Optional[RateLimiter]:
        if not self.run.max_requests_per_sec:
            return None
        return self._limiters.setdefault(id(target), RateLimiter(self.run.max_requests_per_sec))

    def _on_progress(self, info: dict) -> None:
        """Checkpoint for monitoring: output/<run>/progress.json is replaced atomically after every batch."""
        info = {**info, "run_id": self.run_id, "updated": datetime.now().isoformat(timespec="seconds")}
        tmp = self.out_dir / "progress.json.tmp"
        try:
            tmp.write_text(json.dumps(info), encoding="utf-8")
            os.replace(tmp, self.out_dir / "progress.json")
        except OSError:
            pass
        if self.progress_cb:
            self.progress_cb(info)

    def _primary_pass(self, obj: ObjectMapping, stats: ObjectStats) -> None:
        log.info("[%s] %s -> %s (%s)", obj.name, obj.source_object, obj.target_object, obj.operation)
        src = self._source(obj)
        transformer = RecordTransformer(obj, self.xref, self.run, phase="primary",
                                        normalize_ids=src.normalize_ids)
        targets = [f.target for f in obj.primary_fields]
        rejected = CsvSink(self.out_dir / f"{obj.name}_rejected.csv", ["_row", "_errors"] + src.headers)
        transformed = CsvSink(self.out_dir / f"{obj.name}_transformed.csv", ["_source_id"] + targets)
        loader = None if self.dry_run else self._loader(
            obj, obj.operation, obj.external_id_field if obj.operation != "create" else None,
            "", True)

        key_col = obj.source_key.lower()
        seen: set[str] = set()
        dry_run_ids: list[tuple[str, str]] = []
        try:
            for row_no, row, parse_error in src.rows():
                stats.source_rows += 1
                if parse_error:
                    stats.rejected += 1
                    rejected.write({"_row": row_no, "_errors": parse_error})
                    continue
                if not passes_filters(row, obj.filters):
                    stats.filtered_out += 1
                    continue
                try:
                    source_id = normalize_key(row.get(key_col), src.normalize_ids)
                except ValueError as exc:
                    source_id, key_error = None, str(exc)
                else:
                    key_error = f"source key {obj.source_key} is blank"
                if not source_id:
                    stats.rejected += 1
                    rejected.write({"_row": row_no, "_errors": key_error, **src.original_row(row)})
                    continue
                if source_id in seen:  # duplicates would fail the whole upsert batch
                    stats.duplicates += 1
                    rejected.write({"_row": row_no, "_errors": f"duplicate source key {source_id}",
                                    **src.original_row(row)})
                    continue
                seen.add(source_id)
                if self.resume and self.xref.get(obj.name, source_id):
                    stats.skipped_already_loaded += 1
                    continue

                record, errors = transformer.transform(row)
                if errors:
                    stats.rejected += 1
                    rejected.write({"_row": row_no, "_errors": "; ".join(errors), **src.original_row(row)})
                    continue
                stats.ready_to_load += 1
                transformed.write({"_source_id": source_id, **record})
                if loader:
                    loader.add(row_no, source_id, record)
                else:
                    dry_run_ids.append((source_id, f"DRYRUN-{source_id}"))
            if loader:
                loader.flush()
                loader.drain()   # wait for batches still in flight
        finally:
            stats.lookups_blanked += transformer.lookup_nulled
            if loader:
                loader.close()  # records anything still in flight and finishes the raw responses file
                stats.loaded, stats.load_failed = loader.succeeded, loader.failed
            rejected.close()
            transformed.close()

        if self.dry_run:  # placeholder IDs let child objects validate their lookups
            self.xref.put_many(obj.name, dry_run_ids, self.run_id)
            stats.loaded = len(dry_run_ids)
        log.info("[%s] primary pass: %d rows, %d ready, %d loaded, %d rejected, %d failed",
                 obj.name, stats.source_rows, stats.ready_to_load, stats.loaded,
                 stats.rejected + stats.duplicates, stats.load_failed)

    def _deferred_pass(self, obj: ObjectMapping, stats: ObjectStats) -> None:
        """Second pass for self/forward lookups (e.g. Account.ParentId) once all IDs exist."""
        fields = [f.target for f in obj.deferred_fields]
        log.info("[%s] deferred lookup pass for %s", obj.name, fields)
        src = self._source(obj)
        transformer = RecordTransformer(obj, self.xref, self.run, phase="deferred",
                                        normalize_ids=src.normalize_ids)
        rejected = CsvSink(self.out_dir / f"{obj.name}_deferred_rejected.csv",
                           ["_row", "_errors"] + src.headers)
        transformed = CsvSink(self.out_dir / f"{obj.name}_deferred_transformed.csv",
                              ["_source_id"] + fields)
        loader = None if self.dry_run else self._loader(obj, "update", None, "_deferred", False)
        key_col = obj.source_key.lower()
        seen: set[str] = set()
        try:
            for row_no, row, parse_error in src.rows():
                if parse_error or not passes_filters(row, obj.filters):
                    continue
                try:
                    source_id = normalize_key(row.get(key_col), src.normalize_ids)
                except ValueError:
                    continue
                if not source_id or source_id in seen:
                    continue  # duplicates were already reported in the primary pass
                seen.add(source_id)
                target_id = self.xref.get(obj.name, source_id)
                if not target_id:
                    continue  # record was not loaded in the primary pass
                record, errors = transformer.transform(row)
                if errors:
                    stats.deferred_failed += 1
                    rejected.write({"_row": row_no, "_errors": "; ".join(errors), **src.original_row(row)})
                    continue
                if not record:
                    continue  # nothing to update (e.g. no parent)
                transformed.write({"_source_id": source_id, **record})
                record = {"id": target_id, **record}
                if loader:
                    loader.add(row_no, source_id, record)
                else:
                    stats.deferred_updated += 1
            if loader:
                loader.flush()
                loader.drain()
        finally:
            stats.lookups_blanked += transformer.lookup_nulled
            if loader:
                loader.close()
                stats.deferred_updated += loader.succeeded
                stats.deferred_failed += loader.failed
            rejected.close()
            transformed.close()

    # ------------------------------------------------------------------ wrap-up
    def _finish(self) -> None:
        if not self.dry_run:
            from .reports import write_results_csv
            for obj in self.objects:
                try:
                    write_results_csv(obj.name, self.out_dir)
                except Exception as exc:  # the CSV is a convenience copy of the loader's results
                    log.warning("[%s] Could not write the results CSV: %s", obj.name, exc)
            if self.run.loader_files:
                try:
                    export_loader_files(self.settings, self.objects, self.out_dir, self.xref)
                except Exception as exc:  # never mask the real run result
                    log.warning("Could not write load-ready CSV files: %s", exc)
            if self.run.target_reports:
                for obj in self.objects:
                    try:
                        export_target_success(self._targets[obj.name], [obj], self.out_dir, self.run.readback_max)
                    except Exception as exc:  # read-back failures must not abort the run
                        log.warning("[%s] Could not write target success report: %s", obj.name, exc)
                try:
                    export_target_errors(self.objects, self.out_dir)
                except Exception as exc:  # error-report failures must not abort the run
                    log.warning("Could not write target error report: %s", exc)
        if not self.dry_run:      # record each row's outcome on the Load table it was read from
            from .staging import write_back_status
            for obj in self.objects:
                try:
                    n = write_back_status(self.hub.get(self.hub.source_name(obj)), obj, self.out_dir, self.run_id)
                    if n:
                        log.info("[%s] Load status and target id written back to %s (%d row(s))", obj.name, obj.source_object, n)
                except Exception as exc:  # the load itself already happened; report and carry on
                    log.warning("[%s] Could not write load status back to the source table: %s", obj.name, exc)
        if self.results_connection:
            try:
                from .staging import publish_results
                publish_results(self.hub.get(self.results_connection), self.objects, self.out_dir,
                                self.run_id, self.run.results_prefix)
            except Exception as exc:  # the run itself already finished; report and carry on
                log.error("Could not write results to database connection '%s': %s", self.results_connection, exc)
        unique = {id(t): t for t in self._targets.values()}.values()
        extra = {"source": sorted({self.hub.source_name(o) for o in self.objects}),
                 "target": sorted({t.name for t in unique}),
                 "api_calls": sum(getattr(t, "calls_made", 0) for t in unique)}
        write_summary(self.out_dir / "run_summary.json", self.run_id, self.dry_run, self.stats, extra)
        if self.stats:
            log.info("Run summary (%s):\n%s", self.run_id, format_summary(self.stats))
        log.info("Output files: %s", self.out_dir.resolve())
        self.xref.close()
        if self._owns_hub:
            self.hub.close()
