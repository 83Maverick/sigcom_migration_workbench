"""Connector interfaces.

A *connector* is a configured connection to one system (a CSV folder, a SQL database,
a CRM, a generic REST API ...). A connector can act as a **source**
(read rows) and/or a **target** (write records). The pipeline only talks to these
interfaces, so supporting a new system means adding one class and ``@register_connector``.

Canonical write result (one per input record, same order) - every target returns this shape:

    {"responseStatus": "SUCCESS" | "WARNING" | "FAILURE",
     "data":   {"id": "<target record id>"},
     "errors": [{"type": "...", "message": "...", "field": "..."}]}
"""
from __future__ import annotations

import posixpath
from typing import Any, Iterator, Optional

from ..errors import ConfigError, ConnectorError

# --------------------------------------------------------------------------- param schema


def param(name: str, label: str, type: str = "text", required: bool = False, default: Any = None,
          help: str = "", options: Optional[list] = None) -> dict:
    """One connection setting. type: text | password | number | bool | select | textarea.
    The web UI renders its connection form from these definitions."""
    return {"name": name, "label": label, "type": type, "required": required,
            "default": default, "help": help, "options": options or []}


def as_bool(value: Any) -> bool:
    return value if isinstance(value, bool) else str(value).strip().lower() in {"true", "1", "yes"}


# --------------------------------------------------------------------------- readers


class SourceReader:
    """One readable object (table, file, endpoint, query) of a source connector."""

    headers: list[str]
    normalize_ids: bool = False  # True only for sources whose keys need ID normalisation (see ids.py)

    @property
    def lower_headers(self) -> set[str]:
        return {h.lower() for h in self.headers}

    def rows(self) -> Iterator[tuple[int, dict, Optional[str]]]:
        """Yield (row_number, row_with_lowercase_keys_and_string_values, parse_error)."""
        raise NotImplementedError

    def filter_since(self, column: str, since: str) -> bool:
        """Ask the source itself to return only rows where ``column`` is after ``since``.
        Return True when it can; False makes the caller filter the rows as they are read."""
        return False

    def restrict_columns(self, columns: list[str]) -> bool:
        """Ask the source to return only these columns. True when it does; False = read all, the caller keeps
        only the chosen ones."""
        return False

    def apply_filters(self, filters: list[dict]) -> list[dict]:
        """Ask the source to apply row filters itself. Return the filters it could NOT take (the caller applies
        those while reading); the default takes none."""
        return list(filters)

    def original_row(self, row: dict) -> dict:
        """Map a lower-cased row back to the source's original column names."""
        return {h: row.get(h.lower()) for h in self.headers}

    @property
    def name(self) -> str:
        return getattr(self, "label", "source")


FILES_OBJECT = "@files"       # pseudo-object: one row per file, to build a document manifest without a CSV
FILES_HEADERS = ["path", "name", "extension", "folder", "size_bytes"]


class FilesReader(SourceReader):
    """The ``@files`` listing: one row per file under the connection's folder / prefix."""

    label = "file list"

    def __init__(self, files: list[tuple[str, int]], label: str = "file list"):
        self.headers, self.label, self._files = list(FILES_HEADERS), label, files

    def rows(self) -> Iterator[tuple[int, dict, Optional[str]]]:
        for n, (key, size) in enumerate(sorted(self._files), start=1):
            name = posixpath.basename(key)
            ext = posixpath.splitext(name)[1].lstrip(".").lower()
            yield n, {"path": key, "name": name, "extension": ext,
                      "folder": posixpath.dirname(key), "size_bytes": str(size)}, None


# --------------------------------------------------------------------------- connectors


class Connector:
    type: str = ""
    label: str = ""
    description: str = ""
    kinds: tuple[str, ...] = ()        # subset of ("source", "target")
    category: str = "other"            # groups the connection types in the UI: apps | databases | files | apis | other
    hidden: bool = False               # True: still works for saved connections, but not offered for new ones
    params: list[dict] = []

    def __init__(self, name: str, config: dict):
        self.name = name
        self.config = self.apply_defaults(config or {})
        self.check_config()

    @classmethod
    def apply_defaults(cls, config: dict) -> dict:
        merged = {p["name"]: p["default"] for p in cls.params if p["default"] is not None}
        merged.update({k: v for k, v in config.items() if v is not None})
        return merged

    def check_config(self) -> None:
        missing = [p["label"] for p in self.params
                   if p["required"] and self.config.get(p["name"]) in (None, "")]
        if missing:
            raise ConfigError(f"connection '{self.name}' ({self.type}): missing {', '.join(missing)}")

    def get(self, key: str, default: Any = None) -> Any:
        value = self.config.get(key, default)
        return default if value in (None, "") else value

    # -- discovery / health (used by the UI and `sigcom.py connections`)
    def test(self) -> str:
        """Verify connectivity and credentials. Return a short status message or raise."""
        raise NotImplementedError

    def list_objects(self) -> list[str]:
        """Names of tables / files / endpoints that can be read or written."""
        return []

    def describe_object(self, object_name: str) -> list[dict]:
        """Fields of an object: [{name, type, required, label}]. Empty when unknown."""
        return []

    def close(self) -> None:
        pass


class SourceConnector(Connector):
    def open(self, object_name: str) -> SourceReader:
        raise NotImplementedError


class TargetConnector(Connector):
    max_batch_size: int = 500
    operations: tuple[str, ...] = ("create", "upsert", "update")
    readback_fields: tuple[str, ...] = ()    # extra columns for the target success report
    system_fields: frozenset = frozenset()   # server-managed fields ignored by "unmapped required"
    default_id_field: str = "id"

    def __init__(self, name: str, config: dict):
        super().__init__(name, config)
        self.calls_made = 0
        self.file_hub = None      # set by the pipeline: lets a file load read documents from another connection

    # -- documents / attachments (see sigcom/files.py)
    file_objects: frozenset = frozenset()    # target objects whose records carry a file reference

    def is_file_object(self, object_name: str) -> bool:
        return object_name in self.file_objects

    def file_source(self):
        """The connection the files are read from (the ``file_source`` setting)."""
        name = self.get("file_source")
        if not name:
            raise ConnectorError(f"connection '{self.name}': set 'Files are read from' to the connection that holds the files")
        if self.file_hub is None:
            raise ConnectorError("file loads need a connection hub")
        return self.file_hub.get(str(name))

    def authenticate(self) -> None:
        """Fail fast on bad credentials. Default: run the connection test."""
        self.test()

    def write_records(self, object_name: str, records: list[dict], operation: str,
                      id_param: Optional[str] = None) -> list[dict]:
        raise NotImplementedError

    # -- optional capabilities (return empty / raise NotImplementedError when unsupported)
    def get_record(self, object_name: str, record_id: str) -> dict:
        raise NotImplementedError(f"{self.type} connector cannot read records back")

    def get_records(self, object_name: str, record_ids: list[str], fields: Optional[list[str]] = None) -> dict[str, dict]:
        """Read several records back. Default: one ``get_record`` per id; connectors with a bulk query override it."""
        out: dict[str, dict] = {}
        for rid in record_ids:
            try:
                out[str(rid)] = self.get_record(object_name, rid)
            except Exception:
                continue
        return out

    def count_records(self, object_name: str) -> Optional[int]:
        return None

    def get_object_metadata(self, object_name: str) -> dict:
        """{"fields": [{name, type, required, editable, unique, max_length, picklist}]}"""
        return {}

    def get_picklist_values(self, picklist_name: str) -> list[str]:
        return []

    def describe_object(self, object_name: str) -> list[dict]:
        fields = self.get_object_metadata(object_name).get("fields", [])
        return [{"name": f.get("name"), "type": f.get("type", ""), "required": bool(f.get("required")),
                 "label": f.get("label", "")} for f in fields if f.get("name")]

    @property
    def supports_readback(self) -> bool:
        return type(self).get_record is not TargetConnector.get_record


def failure(message: str, kind: str = "ERROR", field: Optional[str] = None) -> dict:
    err = {"type": kind, "message": message}
    if field:
        err["field"] = field
    return {"responseStatus": "FAILURE", "errors": [err]}


__all__ = ["Connector", "SourceConnector", "TargetConnector", "SourceReader", "param", "as_bool",
           "failure", "ConnectorError", "ConfigError"]
