"""Background jobs for the web UI: validate / plan / run, with the log captured live.

One job runs at a time - migrations share the xref store and the target's API limits.
"""
from __future__ import annotations

import importlib
import inspect
import json
import logging
import threading
import time
import traceback
import uuid
from dataclasses import asdict
from datetime import datetime
from pathlib import Path
from typing import Optional

from ..config import load_mappings, load_settings
from ..errors import ConfigError, ConnectorError
from ..hub import ConnectionHub, load_plugins
from ..loader import LoadAborted
from ..pipeline import MigrationPipeline, select_objects

log = logging.getLogger("sigcom.web")
FORMAT = "%(asctime)s %(levelname)-7s %(name)s: %(message)s"


class _Capture(logging.Handler):
    """Collects log lines emitted by the job's own thread only."""

    def __init__(self, job: "Job", thread_id: int):
        super().__init__(logging.INFO)
        self.job, self.thread_id = job, thread_id
        self.setFormatter(logging.Formatter(FORMAT, "%H:%M:%S"))

    def emit(self, record: logging.LogRecord) -> None:
        if record.thread == self.thread_id:
            self.job.add_line(self.format(record))


class Job:
    def __init__(self, action: str, params: dict):
        self.id = uuid.uuid4().hex[:10]
        self.action, self.params = action, params
        self.status = "queued"          # queued | running | done | failed | aborted
        self.lines: list[str] = []
        self.result: dict = {}
        self.exit_code: Optional[int] = None
        self.started = time.time()
        self.finished: Optional[float] = None
        self._lock = threading.Lock()

    def add_line(self, line: str) -> None:
        with self._lock:
            self.lines.append(line)

    def snapshot(self, since: int = 0) -> dict:
        with self._lock:
            lines = self.lines[since:]
        return {"id": self.id, "action": self.action, "status": self.status, "exit_code": self.exit_code,
                "lines": lines, "next": since + len(lines), "result": self.result,
                "params": self.params, "started": self.started, "finished": self.finished}


class JobManager:
    def __init__(self, settings_path: str):
        self.settings_path = settings_path
        self.jobs: dict[str, Job] = {}
        self._lock = threading.Lock()
        self._running: Optional[Job] = None

    def current(self) -> Optional[Job]:
        return self._running if self._running and self._running.status in ("queued", "running") else None

    def start(self, action: str, params: dict) -> Job:
        if action not in ("validate", "plan", "run", "extract", "transform"):
            raise ConfigError(f"unknown job action '{action}'")
        with self._lock:
            if self.current():
                raise ConfigError(f"job {self._running.id} ({self._running.action}) is still running")
            job = Job(action, params)
            self.jobs[job.id] = job
            self._running = job
        threading.Thread(target=self._work, args=(job,), daemon=True, name=f"job-{job.id}").start()
        return job

    # ------------------------------------------------------------------ worker
    def _work(self, job: Job) -> None:
        handler = _Capture(job, threading.get_ident())
        root = logging.getLogger()
        root.addHandler(handler)
        job.status = "running"
        try:
            job.exit_code = getattr(self, f"_{job.action}")(job, job.params)
            job.status = "done" if job.exit_code in (0, 1) else "failed"
        except LoadAborted as exc:
            job.add_line(f"ABORTED: {exc}")
            job.exit_code, job.status = 3, "aborted"
        except (ConfigError, ConnectorError) as exc:
            job.add_line(f"ERROR: {exc}")
            job.exit_code, job.status = (2 if isinstance(exc, ConfigError) else 3), "failed"
        except Exception as exc:  # unexpected - show the traceback in the UI log
            job.add_line(f"UNEXPECTED ERROR: {exc}")
            job.add_line(traceback.format_exc())
            job.exit_code, job.status = 3, "failed"
        finally:
            root.removeHandler(handler)
            job.finished = time.time()

    def _project(self):
        settings = load_settings(self.settings_path)
        for module in settings.run.custom_transform_modules:
            importlib.import_module(module)
        load_plugins(settings)
        return settings, load_mappings(settings.run.mapping_dir)

    def _validate(self, job: Job, p: dict) -> int:
        from ..validation import validate_local, validate_remote

        settings, mappings = self._project()
        hub = ConnectionHub(settings)
        try:
            objects = select_objects(mappings, p.get("objects"))
            errors, warnings = validate_local(settings, hub, objects)
            if p.get("remote"):
                r_errors, r_warnings = validate_remote(hub.target_for, objects)
                errors += r_errors
                warnings += r_warnings
        finally:
            hub.close()
        for w in warnings:
            job.add_line(f"WARNING  {w}")
        for e in errors:
            job.add_line(f"ERROR    {e}")
        job.add_line(f"Validation finished: {len(objects)} object(s), {len(errors)} error(s), "
                     f"{len(warnings)} warning(s)")
        job.result = {"errors": errors, "warnings": warnings, "objects": len(objects)}
        return 2 if errors else 0

    def _plan(self, job: Job, p: dict) -> int:
        settings, mappings = self._project()
        hub = ConnectionHub(settings)
        rows = []
        for i, obj in enumerate(select_objects(mappings, p.get("objects")), 1):
            deps = sorted({f"{f.lookup.object}{' (deferred)' if f.lookup.deferred else ''}"
                           for f in obj.fields if f.lookup})
            rows.append({"#": i, "mapping": obj.name, "order": obj.load_order, "operation": obj.operation,
                         "source": f"{hub.source_name(obj)}:{obj.source_object}",
                         "target": f"{hub.target_name(obj) or '?'}:{obj.target_object}",
                         "depends_on": ", ".join(deps) or "-"})
            job.add_line(f"{i}. {obj.name} (order {obj.load_order}): {rows[-1]['source']} -> "
                         f"{rows[-1]['target']} [{obj.operation}] depends on {rows[-1]['depends_on']}")
        job.result = {"plan": rows}
        return 0

    def _extract(self, job: Job, p: dict) -> int:
        from ..staging import extract_to_table

        x = p.get("extract") or {}
        settings = load_settings(self.settings_path)     # no mappings needed: extract comes before them
        for module in settings.run.custom_transform_modules:
            importlib.import_module(module)
        load_plugins(settings)
        hub = ConnectionHub(settings)
        try:
            src = hub.get(str(x.get("source_connection") or ""))
            if "source" not in src.kinds:
                raise ConfigError(f"'{src.name}' ({src.type}) cannot be used as a source")
            if not x.get("source_object"):
                raise ConfigError("choose the object (table, file or query) to extract")
            cols = x.get("columns") or None
            if cols and "columns" in inspect.signature(src.open).parameters:
                reader = src.open(str(x["source_object"]), columns=list(cols))   # e.g. Salesforce: query only these
            else:
                reader = src.open(str(x["source_object"]))
            entry = {"ts": datetime.now().isoformat(timespec="seconds"), "source": src.name,
                     "object": str(x["source_object"]), "target": str(x.get("target_connection") or ""),
                     "table": str(x.get("table") or ""), "mode": str(x.get("mode") or "replace")}
            try:
                job.result = {"extract": extract_to_table(
                    reader, hub.get(str(x.get("target_connection") or "")), str(x.get("table") or ""),
                    columns=cols, mode=str(x.get("mode") or "replace"),
                    limit=int(x["limit"]) if x.get("limit") else None)}
            except Exception as exc:
                self._record_extract(settings, {**entry, "status": "failed", "rows": 0, "error": str(exc)[:300]})
                raise
            r = job.result["extract"]
            self._record_extract(settings, {**entry, "status": "ok", "rows": r["rows"], "columns": len(r["columns"]),
                                            "seconds": r["seconds"]})
        finally:
            hub.close()
        return 0

    @staticmethod
    def _record_extract(settings, entry: dict) -> None:
        """Append one line per extract so the Results page can report on them later."""
        try:
            root = Path(settings.run.output_dir)
            root.mkdir(parents=True, exist_ok=True)
            with (root / "extract_history.jsonl").open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(entry) + "\n")
        except OSError:
            pass

    def _transform(self, job: Job, p: dict) -> int:
        from ..config import _parse_object
        from ..staging import transform_to_table

        x = p.get("transform") or {}
        settings = load_settings(self.settings_path)     # no saved mapping needed: the rules come from the page
        for module in settings.run.custom_transform_modules:
            importlib.import_module(module)
        load_plugins(settings)
        raw = dict(x.get("mapping") or {})
        raw.setdefault("name", "transform")
        raw["operation"] = "create"
        obj = _parse_object(raw, "transform")
        hub = ConnectionHub(settings)
        try:
            db = hub.get(str(x.get("db_connection") or obj.source_connection or ""))
            job.result = {"transform": transform_to_table(settings, hub, obj, db, str(x.get("load_table") or ""),
                                                          limit=int(x["limit"]) if x.get("limit") else None)}
        finally:
            hub.close()
        return 0

    def _run(self, job: Job, p: dict) -> int:
        settings, mappings = self._project()
        dry = bool(p.get("dry_run", True))
        if not dry and not p.get("confirm"):
            raise ConfigError("live loads must be confirmed")
        run_id = datetime.now().strftime("%Y%m%d_%H%M%S") + ("_dryrun" if dry else "")
        objects = [o.name for o in select_objects(mappings, p.get("objects"))]
        pipeline = MigrationPipeline(settings, mappings, dry_run=dry, only=objects,
                                     resume=bool(p.get("resume")), run_id=run_id,
                                     results_connection=p.get("results_connection") or None)
        file_handler = logging.FileHandler(pipeline.out_dir / "migration.log", encoding="utf-8")
        file_handler.setFormatter(logging.Formatter(FORMAT))
        capture_thread = threading.get_ident()
        file_handler.addFilter(lambda record: record.thread == capture_thread)
        logging.getLogger().addHandler(file_handler)
        try:
            stats = pipeline.execute()
        finally:
            logging.getLogger().removeHandler(file_handler)
            file_handler.close()
        job.result = {"run_id": run_id, "dry_run": dry,
                      "stats": [dict(asdict(s), balanced=s.balanced) for s in stats]}
        return 1 if any(s.has_errors for s in stats) else 0
