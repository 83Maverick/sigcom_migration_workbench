"""CSV connector: a folder of CSV files (or one file) as a source, or as a target."""
from __future__ import annotations

import csv
import sys
from pathlib import Path
from typing import Iterator, Optional

from ..errors import ConnectorError
from . import register_connector
from ..files import copy_file, safe_join
from .base import (FILES_HEADERS, FILES_OBJECT, FilesReader, SourceConnector, SourceReader, TargetConnector, as_bool,
                   failure, param)


def _raise_csv_field_limit() -> None:
    """Long text fields can hold 131k chars; the csv default is 128k."""
    limit = sys.maxsize
    while True:
        try:
            csv.field_size_limit(limit)
            return
        except OverflowError:  # Windows: C long is 32-bit
            limit //= 10


_raise_csv_field_limit()

_PARAMS = [
    param("path", "Folder or File Path", required=True, help="Folder holding the CSV files, or a single .csv file"),
    param("encoding", "Encoding", default="utf-8-sig", help="utf-8-sig also reads files saved with a byte-order mark (Excel)"),
    param("delimiter", "Delimiter", default=","),
    param("overwrite", "Overwrite Existing Files", "bool", default=True,
          help="Target only. Off = append to existing files"),
]


class SourceCSV(SourceReader):
    """Streams a CSV file row by row. Column names are matched case-insensitively because
    different tools export headers in different cases (ID, Id, id)."""

    def __init__(self, path: Path, encoding: str = "utf-8-sig", delimiter: str = ",",
                 normalize_ids: bool = False):
        self.path = Path(path)
        self.encoding = encoding
        self.delimiter = delimiter
        self.normalize_ids = normalize_ids
        self.label = self.path.name
        if not self.path.is_file():
            raise FileNotFoundError(f"Source file not found: {self.path}")
        with self.path.open("r", encoding=self.encoding, newline="") as fh:
            reader = csv.reader(fh, delimiter=self.delimiter)
            try:
                self.headers = [h.strip() for h in next(reader)]
            except StopIteration:
                self.headers = []

    def rows(self) -> Iterator[tuple[int, dict, Optional[str]]]:
        with self.path.open("r", encoding=self.encoding, newline="") as fh:
            reader = csv.DictReader(fh, delimiter=self.delimiter)
            reader.fieldnames = [h.strip() for h in (reader.fieldnames or [])]
            for row_no, raw in enumerate(reader, start=1):
                if None in raw:  # more values than header columns
                    yield row_no, {}, "Malformed CSV row: more values than header columns"
                    continue
                yield row_no, {k.lower(): v for k, v in raw.items()}, None


@register_connector
class CsvConnector(SourceConnector, TargetConnector):
    type = "csv"
    label = "CSV Files"
    description = "Read from or write to a folder of CSV files (exports, spreadsheets)."
    kinds = ("source", "target")
    category = "files"
    hidden = True          # superseded by "Files (CSV, TXT, fixed-width)"; kept so saved CSV connections still work
    params = _PARAMS
    default_id_field = "id"

    def __init__(self, name: str, config: dict):
        TargetConnector.__init__(self, name, config)
        self._tables: dict[str, dict[str, dict]] = {}   # object -> {id: row} (target mode)
        self._columns: dict[str, list[str]] = {}

    # ------------------------------------------------------------------ common
    @property
    def root(self) -> Path:
        # Windows "Copy as path" wraps the path in quotes; accept that and a leading ~ as well
        text = str(self.get("path") or "").strip()
        if len(text) >= 2 and text[0] == text[-1] and text[0] in "\"'":
            text = text[1:-1].strip()
        return Path(text).expanduser()

    def _file(self, object_name: str, must_exist: bool = True) -> Path:
        if self.root.suffix.lower() == ".csv":
            return self.root
        name = object_name if object_name.lower().endswith(".csv") else f"{object_name}.csv"
        path = self.root / name
        if must_exist and not path.is_file():
            raise FileNotFoundError(f"Source file not found: {path}")
        return path

    def test(self) -> str:
        if not self.root.exists():
            raise ConnectorError(f"Path not found: {self.root}")
        return f"{len(self.list_objects())} CSV file(s) found in {self.root}"

    def list_objects(self) -> list[str]:
        if self.root.is_file():
            return [self.root.name]
        if not self.root.is_dir():
            return []
        return [FILES_OBJECT] + sorted(p.name for p in self.root.glob("*.csv"))

    # ------------------------------------------------------------------ documents / attachments
    def list_files(self) -> list[tuple[str, int]]:
        base = self.root if self.root.is_dir() else self.root.parent
        return [(p.relative_to(base).as_posix(), p.stat().st_size) for p in base.rglob("*") if p.is_file()]

    def fetch_file(self, key: str, dest) -> None:
        base = self.root if self.root.is_dir() else self.root.parent
        copy_file(safe_join(base, key), dest)

    def describe_object(self, object_name: str) -> list[dict]:
        if object_name == FILES_OBJECT:
            return [{"name": h, "type": "text", "required": False, "label": ""} for h in FILES_HEADERS]
        try:
            reader = self.open(object_name)
        except FileNotFoundError:
            return []
        return [{"name": h, "type": "text", "required": False, "label": ""} for h in reader.headers]

    # ------------------------------------------------------------------ source
    def open(self, object_name: str):
        if object_name == FILES_OBJECT:
            return FilesReader(self.list_files(), f"files in {self.root}")
        return SourceCSV(self._file(object_name), str(self.get("encoding", "utf-8-sig")),
                         str(self.get("delimiter", ",")))

    # ------------------------------------------------------------------ target
    def _load(self, object_name: str) -> dict[str, dict]:
        if object_name in self._tables:
            return self._tables[object_name]
        rows: dict[str, dict] = {}
        path = self._file(object_name, must_exist=False)
        if path.is_file() and not as_bool(self.get("overwrite", True)):
            with path.open("r", encoding="utf-8", newline="") as fh:
                for i, row in enumerate(csv.DictReader(fh), start=1):
                    rows[row.get("id") or f"row-{i}"] = row
            self._columns[object_name] = list(next(iter(rows.values()), {}).keys())
        self._tables[object_name] = rows
        self._columns.setdefault(object_name, ["id"])
        return rows

    def _flush(self, object_name: str) -> None:
        path = self._file(object_name, must_exist=False)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=self._columns[object_name], extrasaction="ignore")
            writer.writeheader()
            for row in self._tables[object_name].values():
                writer.writerow({k: "" if v is None else v for k, v in row.items()})

    def write_records(self, object_name: str, records: list[dict], operation: str,
                      id_param: Optional[str] = None) -> list[dict]:
        table = self._load(object_name)
        columns = self._columns[object_name]
        results = []
        for rec in records:
            self.calls_made += 1
            if operation == "update":
                rid = str(rec.get("id", ""))
                if rid not in table:
                    results.append(failure(f"no row with id {rid} to update", "NOT_FOUND"))
                    continue
                table[rid].update({k: v for k, v in rec.items() if k != "id"})
            else:
                rid = None
                if operation == "upsert" and id_param and rec.get(id_param) not in (None, ""):
                    rid = next((i for i, row in table.items() if row.get(id_param) == str(rec[id_param])), None)
                if rid is not None:
                    table[rid].update(rec)
                else:
                    rid = str(rec.get("id") or f"row-{len(table) + 1}")
                    table[rid] = {"id": rid, **{k: v for k, v in rec.items() if k != "id"}}
            for key in table[rid]:
                if key not in columns:
                    columns.append(key)
            results.append({"responseStatus": "SUCCESS", "data": {"id": rid}})
        self._flush(object_name)
        return results

    def get_record(self, object_name: str, record_id: str) -> dict:
        return dict(self._load(object_name).get(record_id, {"id": record_id}))

    def count_records(self, object_name: str) -> Optional[int]:
        path = self._file(object_name, must_exist=False)
        if object_name in self._tables:
            return len(self._tables[object_name])
        return max(sum(1 for _ in path.open("r", encoding="utf-8")) - 1, 0) if path.is_file() else 0
