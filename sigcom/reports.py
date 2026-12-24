"""Target-generated success and error reports.

Both reports are derived from the target system itself, never from the local payload:

* ``<object>_target_success.csv`` - every loaded record is read back from the target
  (``get_record``). The columns are the values the target actually stored.
* ``<object>_target_errors.csv``  - the ``errors`` arrays the target returned for rejected
  records (type, field, message). Nothing is re-validated locally.

The raw responses are captured by :class:`sigcom.loader.BatchLoader` in
``<object>[_deferred]_results.json``.
"""
from __future__ import annotations

import csv
import json
import logging
from pathlib import Path
from typing import Any, Iterable, Iterator

from .config import ObjectMapping
from .connectors import TargetConnector
from .reporting import csv_value

log = logging.getLogger(__name__)

SUCCESS_STATUSES = {"SUCCESS", "WARNING"}  # WARNING = upsert no-op, record unchanged


def iter_results(path: Path) -> Iterator[dict]:
    """Stream the target's raw responses saved by BatchLoader, one row at a time (nothing when absent).

    ``path`` may name either ``<object>_results.jsonl`` or the legacy ``<object>_results.json``;
    the ``.jsonl`` beside it wins, and a legacy single-document ``.json`` is still understood."""
    path = Path(path)
    jsonl = path.with_suffix(".jsonl")
    if jsonl.exists():
        with jsonl.open(encoding="utf-8") as fh:
            for n, line in enumerate(fh, 1):
                line = line.strip()
                if not line:
                    continue
                try:
                    yield json.loads(line)
                except json.JSONDecodeError:   # a torn last line from a killed run
                    log.warning("Skipping unreadable line %d of %s", n, jsonl)
        return
    if not path.exists():
        return
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        log.warning("Could not read target results %s: %s", path, exc)
        return
    yield from (payload if isinstance(payload, list) else payload.get("results") or [])


def read_results(path: Path) -> list[dict]:
    """All raw responses as a list - fine for small runs; prefer :func:`iter_results` for big ones."""
    return list(iter_results(path))


def success_map(run_dir: Path, name: str, suffix: str = "") -> dict[str, str]:
    """source_id -> target id for records the target accepted."""
    return {r["_source_id"]: r["data"]["id"] for r in iter_results(run_dir / f"{name}{suffix}_results.json")
            if r.get("responseStatus") in SUCCESS_STATUSES and r.get("_source_id")
            and (r.get("data") or {}).get("id")}


def _cell(value: Any) -> Any:
    """Targets return picklists/multiselects as lists; flatten them for CSV."""
    if isinstance(value, list):
        return ",".join(str(v) for v in value)
    if isinstance(value, dict):
        return json.dumps(value, default=str)
    return value


def _write(path: Path, fieldnames: list[str], rows: Iterable[dict]) -> int:
    """Stream rows to a CSV; returns how many were written."""
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({k: csv_value(_cell(row.get(k))) for k in fieldnames})
            count += 1
    return count


def _loaded_refs(obj: ObjectMapping, run_dir: Path) -> list[tuple[str, str]]:
    return list(success_map(run_dir, obj.name).items())


READBACK_CHUNK = 100     # records read back per call (connectors with a bulk query use one call per chunk)


def export_target_success(client: TargetConnector, objects: list[ObjectMapping],
                          run_dir: Path, max_rows: int = 0) -> list[Path]:
    """Write ``<object>_target_success.csv`` from records the target accepted.

    Reading back costs one API call per record (one per 100 on targets that can query by id), so ``max_rows`` (0 = all) caps it per object; the full
    source-id -> target-id list is always available from the load results / ``*_load_success`` table."""
    run_dir = Path(run_dir)
    written: list[Path] = []
    if not getattr(client, "supports_readback", True):
        log.info("%s cannot read records back - skipping success report", getattr(client, "name", "target"))
        return written
    system_fields = list(getattr(client, "readback_fields", ()))

    for obj in objects:
        loaded = _loaded_refs(obj, run_dir)
        if not loaded:
            continue

        mapped = list(dict.fromkeys([f.target for f in obj.primary_fields]
                                    + [f.target for f in obj.deferred_fields]))
        columns = (["_source_id", "id"] + [c for c in mapped if c != "id"]
                   + [c for c in system_fields if c not in mapped])

        if max_rows and len(loaded) > max_rows:
            log.info("[%s] Success read-back limited to the first %d of %d loaded record(s) "
                     "(run.readback_max)", obj.name, max_rows, len(loaded))
            loaded = loaded[:max_rows]
        failures = 0

        def rows():
            nonlocal failures
            fields = [c for c in columns if c not in ("_source_id", "id")]
            for i in range(0, len(loaded), READBACK_CHUNK):
                part = loaded[i:i + READBACK_CHUNK]
                try:
                    found = client.get_records(obj.target_object, [t for _, t in part], fields)
                except Exception as exc:  # a read failure must not lose the rest of the report
                    failures += len(part)
                    log.warning("[%s] read-back failed for %d record(s): %s", obj.name, len(part), exc)
                    continue
                for source_id, target_id in part:
                    data = found.get(str(target_id))
                    if data is None:
                        failures += 1
                        log.warning("[%s] read-back found no record %s", obj.name, target_id)
                        continue
                    yield {"_source_id": source_id, "id": target_id, **{k: data.get(k) for k in fields}}

        path = run_dir / f"{obj.name}_target_success.csv"
        count = _write(path, columns, rows())
        if count:
            written.append(path)
            log.info("[%s] Target success report: %d record(s)%s", obj.name, count,
                     f", {failures} read error(s)" if failures else "")
        else:
            path.unlink(missing_ok=True)

    return written


def _flat_errors(errors: list[dict]) -> tuple[str, str, str]:
    """Collapse the target's error objects into (type, field, message) cells."""
    types = [str(e.get("type", "")) for e in errors if e.get("type")]
    fields = [str(e.get("field", "")) for e in errors if e.get("field")]
    messages = [str(e.get("message", "")) for e in errors if e.get("message")]
    return ";".join(dict.fromkeys(types)), ";".join(dict.fromkeys(fields)), " | ".join(messages)


def write_results_csv(obj_name: str, run_dir: Path) -> list[Path]:
    """One readable CSV per pass with the target's answer for every row sent: ``<object>_results.csv`` (and
    ``<object>_deferred_results.csv``). The ``.jsonl`` beside it is the loader's own working file."""
    written = []
    for suffix in ("", "_deferred"):
        raw = Path(run_dir) / f"{obj_name}{suffix}_results.json"
        if not (raw.with_suffix(".jsonl").exists() or raw.exists()):
            continue
        path = Path(run_dir) / f"{obj_name}{suffix}_results.csv"
        with path.open("w", encoding="utf-8-sig", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(["row", "source_id", "status", "target_id", "error_type", "error_field", "error_message"])
            for r in iter_results(raw):
                etype, efield, emsg = _flat_errors(r.get("errors") or [])
                w.writerow([r.get("_row", ""), r.get("_source_id", ""), r.get("responseStatus", ""),
                            (r.get("data") or {}).get("id", ""), etype, efield, emsg])
        written.append(path)
    return written


def _error_rows(obj: ObjectMapping, run_dir: Path) -> Iterator[dict]:
    # Primary pass and the deferred (self-lookup) pass each have their own raw file.
    for suffix, operation in (("", obj.operation), ("_deferred", "update")):
        for r in iter_results(run_dir / f"{obj.name}{suffix}_results.json"):
            if r.get("responseStatus") in SUCCESS_STATUSES:
                continue
            error_type, error_field, error_message = _flat_errors(r.get("errors") or [])
            yield {"_row": r.get("_row"), "_source_id": r.get("_source_id"),
                   "_target_object": obj.target_object, "_operation": operation,
                   "_response_status": r.get("responseStatus"),
                   "_error_type": error_type, "_error_field": error_field,
                   "_error_message": error_message}


def export_target_errors(objects: list[ObjectMapping], run_dir: Path) -> list[Path]:
    """Write ``<object>_target_errors.csv`` from the target's own error responses."""
    run_dir = Path(run_dir)
    written: list[Path] = []
    columns = ["_row", "_source_id", "_target_object", "_operation", "_response_status",
               "_error_type", "_error_field", "_error_message"]

    for obj in objects:
        path = run_dir / f"{obj.name}_target_errors.csv"
        count = _write(path, columns, _error_rows(obj, run_dir))
        if not count:
            path.unlink(missing_ok=True)
            log.info("[%s] Target error report: 0 error(s)", obj.name)
            continue
        written.append(path)
        log.info("[%s] Target error report: %d error(s)", obj.name, count)

    return written
