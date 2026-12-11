"""Output files (transformed / rejected CSVs) and the run summary."""
from __future__ import annotations

import csv
import json
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any


def csv_value(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


class CsvSink:
    """CSV writer that only creates its file when the first row arrives."""

    def __init__(self, path: Path, fieldnames: list[str]):
        self.path = Path(path)
        self.fieldnames = list(dict.fromkeys(fieldnames))
        self.count = 0
        self._fh = None
        self._writer = None

    def write(self, row: dict) -> None:
        if self._writer is None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self._fh = self.path.open("w", newline="", encoding="utf-8")
            self._writer = csv.DictWriter(self._fh, fieldnames=self.fieldnames, extrasaction="ignore")
            self._writer.writeheader()
        self._writer.writerow({k: csv_value(v) for k, v in row.items()})
        self.count += 1

    def close(self) -> None:
        if self._fh:
            self._fh.close()
            self._fh = None


@dataclass
class ObjectStats:
    object: str
    target_object: str
    status: str = "PENDING"
    source_rows: int = 0
    filtered_out: int = 0
    duplicates: int = 0
    rejected: int = 0
    skipped_already_loaded: int = 0
    ready_to_load: int = 0
    loaded: int = 0
    load_failed: int = 0
    lookups_blanked: int = 0
    deferred_updated: int = 0
    deferred_failed: int = 0
    seconds: float = 0.0

    @property
    def balanced(self) -> bool:
        """Every source row must be accounted for exactly once."""
        return self.source_rows == (self.filtered_out + self.duplicates + self.rejected
                                    + self.skipped_already_loaded + self.ready_to_load)

    @property
    def has_errors(self) -> bool:
        return bool(self.rejected or self.duplicates or self.load_failed or self.deferred_failed)


_COLUMNS = [("object", "Object"), ("target_object", "Target object"), ("source_rows", "Source"),
            ("filtered_out", "Filtered"), ("duplicates", "Dupes"), ("rejected", "Rejected"),
            ("skipped_already_loaded", "Skipped"), ("ready_to_load", "Ready"),
            ("loaded", "Loaded"), ("load_failed", "Failed"), ("deferred_updated", "Deferred OK"),
            ("deferred_failed", "Deferred fail"), ("status", "Status")]


def format_summary(stats: list[ObjectStats]) -> str:
    rows = [[h for _, h in _COLUMNS]] + [[csv_value(getattr(s, k)) for k, _ in _COLUMNS] for s in stats]
    widths = [max(len(r[i]) for r in rows) for i in range(len(_COLUMNS))]
    line = "+".join("-" * (w + 2) for w in widths)
    out = [line]
    for i, row in enumerate(rows):
        out.append("|".join(f" {cell.ljust(widths[j])} " for j, cell in enumerate(row)))
        if i == 0:
            out.append(line)
    out.append(line)
    return "\n".join(out)


def write_summary(path: Path, run_id: str, dry_run: bool, stats: list[ObjectStats],
                  extra: dict | None = None) -> None:
    payload = {"run_id": run_id, "dry_run": dry_run,
               "objects": [dict(asdict(s), balanced=s.balanced) for s in stats], **(extra or {})}
    Path(path).write_text(json.dumps(payload, indent=2), encoding="utf-8")
