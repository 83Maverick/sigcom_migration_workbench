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
from typing import Any

from .config import ObjectMapping
from .connectors import TargetConnector
from .reporting import csv_value

log = logging.getLogger(__name__)

SUCCESS_STATUSES = {"SUCCESS", "WARNING"}  # WARNING = upsert no-op, record unchanged


def read_results(path: Path) -> list[dict]:
    """Read the target's raw responses saved by BatchLoader (empty when absent)."""
    if not path.exists():
        return []
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        log.warning("Could not read target results %s: %s", path, exc)
        return []
    return payload if isinstance(payload, list) else payload.get("results") or []


def success_map(run_dir: Path, name: str, suffix: str = "") -> dict[str, str]:
    """source_id -> target id for records the target accepted."""
    return {r["_source_id"]: r["data"]["id"] for r in read_results(run_dir / f"{name}{suffix}_results.json")
            if r.get("responseStatus") in SUCCESS_STATUSES and r.get("_source_id")
            and (r.get("data") or {}).get("id")}


def _cell(value: Any) -> Any:
    """Targets return picklists/multiselects as lists; flatten them for CSV."""
    if isinstance(value, list):
        return ",".join(str(v) for v in value)
    if isinstance(value, dict):
        return json.dumps(value, default=str)
    return value


def _write(path: Path, fieldnames: list[str], rows: list[dict]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({k: csv_value(_cell(row.get(k))) for k in fieldnames})
    return len(rows)


def _loaded_refs(obj: ObjectMapping, run_dir: Path) -> list[tuple[str, str]]:
    return list(success_map(run_dir, obj.name).items())


def export_target_success(client: TargetConnector, objects: list[ObjectMapping],
                          run_dir: Path) -> list[Path]:
    """Write ``<object>_target_success.csv`` from records the target accepted."""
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

        rows, failures = [], 0
        for source_id, target_id in loaded:
            try:
                data = client.get_record(obj.target_object, target_id)
            except Exception as exc:  # a read failure must not lose the rest of the report
                failures += 1
                log.warning("[%s] read-back failed for %s: %s", obj.name, target_id, exc)
                continue
            rows.append({"_source_id": source_id, "id": target_id,
                         **{k: data.get(k) for k in columns if k not in ("_source_id", "id")}})

        if rows:
            path = run_dir / f"{obj.name}_target_success.csv"
            count = _write(path, columns, rows)
            written.append(path)
            log.info("[%s] Target success report: %d record(s)%s", obj.name, count,
                     f", {failures} read error(s)" if failures else "")

    return written


def _flat_errors(errors: list[dict]) -> tuple[str, str, str]:
    """Collapse the target's error objects into (type, field, message) cells."""
    types = [str(e.get("type", "")) for e in errors if e.get("type")]
    fields = [str(e.get("field", "")) for e in errors if e.get("field")]
    messages = [str(e.get("message", "")) for e in errors if e.get("message")]
    return ";".join(dict.fromkeys(types)), ";".join(dict.fromkeys(fields)), " | ".join(messages)


def _error_rows(obj: ObjectMapping, run_dir: Path) -> list[dict]:
    rows: list[dict] = []
    # Primary pass and the deferred (self-lookup) pass each have their own raw file.
    for suffix, operation in (("", obj.operation), ("_deferred", "update")):
        for r in read_results(run_dir / f"{obj.name}{suffix}_results.json"):
            if r.get("responseStatus") in SUCCESS_STATUSES:
                continue
            error_type, error_field, error_message = _flat_errors(r.get("errors") or [])
            rows.append({"_row": r.get("_row"), "_source_id": r.get("_source_id"),
                         "_target_object": obj.target_object, "_operation": operation,
                         "_response_status": r.get("responseStatus"),
                         "_error_type": error_type, "_error_field": error_field,
                         "_error_message": error_message})
    return rows


def export_target_errors(objects: list[ObjectMapping], run_dir: Path) -> list[Path]:
    """Write ``<object>_target_errors.csv`` from the target's own error responses."""
    run_dir = Path(run_dir)
    written: list[Path] = []
    columns = ["_row", "_source_id", "_target_object", "_operation", "_response_status",
               "_error_type", "_error_field", "_error_message"]

    for obj in objects:
        rows = _error_rows(obj, run_dir)
        if not rows:
            log.info("[%s] Target error report: 0 error(s)", obj.name)
            continue
        path = run_dir / f"{obj.name}_target_errors.csv"
        count = _write(path, columns, rows)
        written.append(path)
        log.info("[%s] Target error report: %d error(s)", obj.name, count)

    return written
