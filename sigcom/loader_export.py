"""Writes load-ready CSV files from a migration run.

The tool writes to the target through its API/driver, but many teams also want the same rows as
plain CSV files for the target's bulk-import tool. Files go to ``<run_dir>/loaders/``:

    <object>_upsert_loader.csv / <object>_create_loader.csv   the primary load
    <object>_deferred_update_loader.csv                       self-lookup updates by target id

Only rows the target actually accepted are exported (from the raw ``*_results.json``
responses), so a partially failed run still produces a clean loader file.
"""
from __future__ import annotations

import csv
import logging
from pathlib import Path
from typing import Iterable, Iterator, Optional

from .config import ObjectMapping, Settings  # noqa: F401
from .reporting import csv_value
from .reports import success_map
from .xref import XrefStore

log = logging.getLogger(__name__)

_README = """Load-ready CSV files for run {run_id}
=====================================

CSV copies of everything the target accepted, in the target's own field names, for teams that
prefer a bulk-import tool (a CRM's data loader, a database COPY ...).
Encoding: UTF-8, delimiter: comma, header row: target field names.

{files}

Notes
-----
* <object>_upsert_loader.csv is an UPSERT keyed on the mapping's external_id_field.
* <object>_create_loader.csv is a CREATE - re-importing it creates duplicates.
* <object>_deferred_update_loader.csv must run AFTER the primary load, because it updates
  self-referencing lookups using the target's record ids.
* Blank cells leave the existing/omitted value untouched (send_nulls is off).
"""


def _read_rows(path: Path) -> Iterator[dict]:
    """Stream a CSV's rows (nothing when the file is absent)."""
    if not path.exists():
        return
    with path.open("r", encoding="utf-8", newline="") as fh:
        yield from csv.DictReader(fh)


def _write(path: Path, fieldnames: list[str], rows: Iterable[dict]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({k: csv_value(row.get(k)) for k in fieldnames})
            count += 1
    return count


def _primary_loader(obj: ObjectMapping, run_dir: Path) -> tuple[list[str], Iterator[dict]]:
    path = run_dir / f"{obj.name}_transformed.csv"
    if not path.exists():
        return [], iter(())
    loaded = set(success_map(run_dir, obj.name))
    rows = _read_rows(path)
    if loaded:  # live run: keep only rows the target accepted
        rows = (r for r in rows if r.get("_source_id") in loaded)

    fields = [f.target for f in obj.primary_fields]
    if obj.operation == "upsert" and obj.external_id_field:
        columns = [obj.external_id_field] + [f for f in fields if f != obj.external_id_field]
    else:
        columns = fields
    return columns, rows


def _deferred_loader(obj: ObjectMapping, run_dir: Path) -> tuple[list[str], Iterator[dict]]:
    fields = [f.target for f in obj.deferred_fields]
    success = success_map(run_dir, obj.name, "_deferred")
    path = run_dir / f"{obj.name}_deferred_transformed.csv"
    if not success or not path.exists():
        return [], iter(())
    rows = ({"id": success.get(r.get("_source_id")), **r}
            for r in _read_rows(path) if r.get("_source_id") in success)
    return ["id"] + fields, rows


def export_loader_files(settings: Settings, objects: list[ObjectMapping], run_dir: Path,
                        xref: Optional[XrefStore] = None) -> list[Path]:
    """Write load-ready CSVs for ``objects`` into ``<run_dir>/loaders``."""
    run_dir = Path(run_dir)
    out_dir = run_dir / "loaders"
    written: list[tuple[Path, int]] = []

    for obj in objects:
        columns, rows = _primary_loader(obj, run_dir)
        if columns:
            path = out_dir / f"{obj.name}_{obj.operation}_loader.csv"
            count = _write(path, columns, rows)
            if count:
                written.append((path, count))
            else:
                path.unlink(missing_ok=True)

        if obj.deferred_fields:
            columns, rows = _deferred_loader(obj, run_dir)
            if columns:
                path = out_dir / f"{obj.name}_deferred_update_loader.csv"
                count = _write(path, columns, rows)
                if count:
                    written.append((path, count))
                else:
                    path.unlink(missing_ok=True)

    if not written:
        return []

    descriptions = "\n".join(f"* {path.name:<40} {count} row(s)" for path, count in written)
    readme = _README.format(run_id=run_dir.name, files=descriptions)
    (out_dir / "README.txt").write_text(readme, encoding="utf-8")
    for path, count in written:
        log.info("Loader file %s: %d row(s)", path, count)
    return [path for path, _ in written]
