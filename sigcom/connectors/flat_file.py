"""Files connector: delimited text and fixed-width files in a folder, as a source, and CSV files as a target.

Reads what legacy systems and mainframes actually produce: CSV, TSV, pipe / semicolon separated text, ``.txt`` /
``.dat`` extracts with or without a header row, banner lines to skip, comment lines, and fixed-width layouts - each
optionally gzip-compressed (``.gz``). The delimiter can be detected automatically.

Everything it returns is text, like every other source, so the same extract, transform and load steps apply.
"""
from __future__ import annotations

import csv
import gzip
import io
import re
from pathlib import Path
from typing import Iterator, Optional

from ..errors import ConfigError, ConnectorError
from ..files import copy_file, safe_join
from . import register_connector
from .base import FILES_HEADERS, FILES_OBJECT, FilesReader, SourceConnector, SourceReader, as_bool, param
from .csv_files import CsvConnector, _raise_csv_field_limit

_raise_csv_field_limit()

DELIMITERS = {"comma": ",", "tab": "\t", "pipe": "|", "semicolon": ";", "space": " ", "caret": "^", "tilde": "~"}
DEFAULT_TYPES = "csv,tsv,txt,dat,psv,tab,asc"
AUTO = "auto-detect"
_CANDIDATES = [",", "\t", "|", ";"]

_PARAMS = [
    param("path", "Folder or File Path", required=True, help="A folder of flat files, or one file"),
    param("file_types", "File Extensions", default=DEFAULT_TYPES,
          help="Comma separated; .gz is added automatically (orders.txt.gz)"),
    param("delimiter", "Delimiter", "select", default=AUTO, options=[AUTO, *DELIMITERS, "custom"],
          help="auto-detect looks at the first lines of each file"),
    param("custom_delimiter", "Custom Delimiter", help="Used when Delimiter = custom (one or more characters, e.g. ||)"),
    param("fixed_width", "Fixed-Width Columns", "textarea",
          help="Instead of a delimiter. One per item: name:start-end (1-based, e.g. id:1-6, name:7-30) or just "
               "name:width (e.g. id:6, name:24). Leave empty for delimited files"),
    param("has_header", "Header Row", "bool", default=True, help="The first line holds the column names"),
    param("column_names", "Column Names (no header)", help="Comma separated, used when there is no header row. Empty = col1, col2, ..."),
    param("skip_rows", "Lines to Skip", "number", default=0, help="Banner / title lines before the header"),
    param("comment_prefix", "Comment Prefix", help="Lines starting with this are ignored, e.g. # or --"),
    param("quote_char", "Quote Character", default='"', help="Empty = values are never quoted"),
    param("encoding", "Encoding", default="utf-8-sig", help="utf-8-sig, utf-8, latin-1, cp1252, utf-16 ..."),
    param("trim_values", "Trim Values", "bool", default=False, help="Always on for fixed-width files"),
    param("overwrite", "Overwrite Existing Files", "bool", default=True,
          help="Target only (result files are written as CSV). Off = append to existing files"),
]


def parse_fixed_width(spec: str) -> list[tuple[str, int, int]]:
    """'id:1-6, name:7-30' or 'id:6, name:24' -> [(name, start0, end0_exclusive)]."""
    items = [t.strip() for t in re.split(r"[,\n;]+", spec or "") if t.strip()]
    if not items:
        return []
    cols, pos = [], 0
    for item in items:
        m = re.fullmatch(r"([^:\s]+)\s*:\s*(\d+)(?:\s*-\s*(\d+))?", item)
        if not m:
            raise ConfigError(f"Fixed-width column '{item}' is not valid: use name:start-end (id:1-6) or name:width (id:6)")
        name, a, b = m.group(1), int(m.group(2)), m.group(3)
        if b is None:                              # name:width, laid out one after the other
            cols.append((name, pos, pos + a))
            pos += a
        else:
            if a < 1 or int(b) < a:
                raise ConfigError(f"Fixed-width column '{item}': start must be >= 1 and end >= start")
            cols.append((name, a - 1, int(b)))
            pos = int(b)
    return cols


def _open_text(path: Path, encoding: str):
    if path.suffix.lower() == ".gz":
        return io.TextIOWrapper(gzip.open(path, "rb"), encoding=encoding, newline="")
    return path.open("r", encoding=encoding, newline="")


def detect_delimiter(sample_lines: list[str], quote: str) -> str:
    """The candidate that splits every sampled line into the same number (> 1) of fields; comma when unsure."""
    lines = [ln for ln in sample_lines if ln.strip()][:25]
    best, best_cols = ",", 1
    for cand in _CANDIDATES:
        try:
            counts = [len(r) for r in csv.reader(lines, delimiter=cand, quotechar=quote or '"',
                                                 quoting=csv.QUOTE_MINIMAL if quote else csv.QUOTE_NONE)]
        except csv.Error:
            continue
        if counts and len(set(counts)) == 1 and counts[0] > best_cols:
            best, best_cols = cand, counts[0]
    if best_cols == 1 and lines:            # ragged files: fall back to the most frequent candidate in the first line
        freq = {c: lines[0].count(c) for c in _CANDIDATES}
        top = max(freq, key=freq.get)
        if freq[top]:
            return top
    return best


class FlatFileReader(SourceReader):
    def __init__(self, path: Path, cfg: dict):
        self.path = Path(path)
        self.label = self.path.name
        if not self.path.is_file():
            raise FileNotFoundError(f"Source file not found: {self.path}")
        self.cfg = cfg
        self.encoding = cfg["encoding"]
        self.fixed = parse_fixed_width(cfg["fixed_width"])
        self.trim = cfg["trim_values"] or bool(self.fixed)
        self.skip = max(0, int(cfg["skip_rows"] or 0))
        self.comment = cfg["comment_prefix"]
        self.quote = cfg["quote_char"]
        try:
            head = self._peek(40)
        except UnicodeDecodeError as exc:
            raise ConnectorError(f"{self.path.name} is not {self.encoding}: {exc.reason}. Change the Encoding setting "
                                 f"(try cp1252 or latin-1).") from None
        self.delimiter = self._delimiter(head)
        first = self._split(head[0]) if head else []
        if cfg["has_header"]:
            self.headers = self._names(first)
            self._has_header_line = True
        else:
            given = [c.strip() for c in cfg["column_names"].split(",") if c.strip()] if cfg["column_names"] else []
            n = len(self.fixed) if self.fixed else max(len(first), len(given))
            self.headers = self._names(given + [""] * (n - len(given)))
            self._has_header_line = False

    # -- line handling
    def _lines(self) -> Iterator[str]:
        with _open_text(self.path, self.encoding) as fh:
            for i, line in enumerate(fh):
                if i < self.skip:
                    continue
                text = line.rstrip("\r\n")
                if self.comment and text.startswith(self.comment):
                    continue
                if text.strip() == "":
                    continue
                yield text

    def _peek(self, n: int) -> list[str]:
        out = []
        for line in self._lines():
            out.append(line)
            if len(out) >= n:
                break
        return out

    def _delimiter(self, sample: list[str]) -> str:
        if self.fixed:
            return ""
        choice = self.cfg["delimiter"]
        if choice == "custom":
            if not self.cfg["custom_delimiter"]:
                raise ConfigError("Delimiter is 'custom' but no custom delimiter is set")
            return self.cfg["custom_delimiter"]
        if choice in DELIMITERS:
            return DELIMITERS[choice]
        return detect_delimiter(sample, self.quote)

    def _split(self, line: str) -> list[str]:
        if self.fixed:
            return [line[a:b] for _, a, b in self.fixed]
        if len(self.delimiter) > 1:                       # multi-character delimiter: csv cannot do it
            return line.split(self.delimiter)
        reader = csv.reader([line], delimiter=self.delimiter, quotechar=self.quote or '"',
                            quoting=csv.QUOTE_MINIMAL if self.quote else csv.QUOTE_NONE)
        try:
            return next(reader, [])
        except csv.Error:
            return line.split(self.delimiter)

    def _names(self, raw: list[str]) -> list[str]:
        """Column names: the fixed-width layout names them; otherwise the header (blanks and repeats made unique)."""
        if self.fixed:
            return [n for n, _, _ in self.fixed]
        names, seen = [], set()
        for i, h in enumerate(raw, start=1):
            base = (h or "").strip() or f"col{i}"
            name, k = base, 2
            while name.lower() in seen:
                name, k = f"{base}_{k}", k + 1
            seen.add(name.lower())
            names.append(name)
        return names

    def rows(self) -> Iterator[tuple[int, dict, Optional[str]]]:
        keys = [h.lower() for h in self.headers]
        row_no = 0
        lines = self._lines()
        if self._has_header_line:
            next(lines, None)
        for line in lines:
            row_no += 1
            parts = self._split(line)
            if self.trim:
                parts = [p.strip() for p in parts]
            if len(parts) > len(keys):
                yield row_no, {}, f"Row has {len(parts)} values but there are {len(keys)} columns"
                continue
            parts += [None] * (len(keys) - len(parts))
            yield row_no, dict(zip(keys, parts)), None


@register_connector
class FlatFileConnector(CsvConnector):
    """Read: any delimited or fixed-width text file. Write: CSV files (the write side is the CSV connector's)."""
    type = "flatfile"
    label = "Files (CSV, TXT, fixed-width)"
    description = ("A folder of CSV, TSV, pipe / semicolon separated .txt / .dat or fixed-width files, with or without "
                   "a header, optionally gzipped. Read from it, or write result files to it.")
    category = "files"
    hidden = False
    kinds = ("source", "target")
    params = _PARAMS

    @property
    def root(self) -> Path:
        text = str(self.get("path") or "").strip()
        if len(text) >= 2 and text[0] == text[-1] and text[0] in "\"'":
            text = text[1:-1].strip()
        return Path(text).expanduser()

    def _cfg(self) -> dict:
        return {"encoding": str(self.get("encoding", "utf-8-sig")), "delimiter": str(self.get("delimiter", AUTO)),
                "custom_delimiter": str(self.get("custom_delimiter", "")), "fixed_width": str(self.get("fixed_width", "")),
                "has_header": as_bool(self.get("has_header", True)), "column_names": str(self.get("column_names", "")),
                "skip_rows": int(self.get("skip_rows", 0) or 0), "comment_prefix": str(self.get("comment_prefix", "")),
                "quote_char": str(self.config.get("quote_char", '"')),     # empty = never quoted
                "trim_values": as_bool(self.get("trim_values", False))}

    def check_config(self) -> None:
        super().check_config()
        parse_fixed_width(str(self.config.get("fixed_width") or ""))        # fail at save time, not mid-extract
        if str(self.config.get("delimiter")) == "custom" and not self.config.get("custom_delimiter"):
            raise ConfigError(f"connection '{self.name}': Delimiter is 'custom' - fill in the custom delimiter")

    def _types(self) -> set[str]:
        return {t.strip().lower().lstrip(".") for t in str(self.get("file_types", DEFAULT_TYPES)).split(",") if t.strip()}

    def _matches(self, p: Path) -> bool:
        name = p.name.lower()
        if name.endswith(".gz"):
            name = name[:-3]
        return p.is_file() and name.rsplit(".", 1)[-1] in self._types()

    def _file(self, object_name: str, must_exist: bool = True) -> Path:
        if self.root.is_file():
            return self.root
        if not must_exist and "." not in Path(object_name).name:       # target: 'account' -> account.csv
            object_name = f"{object_name}.csv"
        path = safe_join(self.root, object_name)
        if must_exist and not path.is_file():
            raise FileNotFoundError(f"Source file not found: {path}")
        return path

    def test(self) -> str:
        if not self.root.exists():
            raise ConnectorError(f"Path not found: {self.root}")
        n = len(self.list_objects()) - (0 if self.root.is_file() else 1)
        return f"{n} flat file(s) found in {self.root}"

    def list_objects(self) -> list[str]:
        if self.root.is_file():
            return [self.root.name]
        if not self.root.is_dir():
            return []
        return [FILES_OBJECT] + sorted(p.name for p in self.root.iterdir() if self._matches(p))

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

    def open(self, object_name: str):
        if object_name == FILES_OBJECT:
            return FilesReader(self.list_files(), f"files in {self.root}")
        return FlatFileReader(self._file(object_name), self._cfg())
