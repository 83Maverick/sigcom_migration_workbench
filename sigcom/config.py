"""Loads config/sigcom.yaml (connections + run options) and the per-object mapping files."""
from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

import yaml

from .errors import ConfigError  # noqa: F401  (re-exported for callers)
from .transforms import TransformError, compile_chain, parse_spec, template_columns

_ENV_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")
VALID_OPERATIONS = {"create", "upsert", "update"}
VALID_ON_MISSING = {"error", "null"}
VALID_FILTER_OPS = {"equals", "not_equals", "in", "not_in", "is_blank", "not_blank", "regex", "contains", "not_contains",
                    "starts_with", "ends_with", "gt", "gte", "lt", "lte"}
_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")


def interpolate_env(value: Any) -> Any:
    """Replace ${VAR} / ${VAR:-default} with environment values (keeps secrets out of YAML)."""
    if isinstance(value, str):
        return _ENV_PATTERN.sub(lambda m: os.environ.get(m.group(1), m.group(2) or ""), value)
    if isinstance(value, dict):
        return {k: interpolate_env(v) for k, v in value.items()}
    if isinstance(value, list):
        return [interpolate_env(v) for v in value]
    return value


def _as_bool(value: Any) -> bool:
    return value if isinstance(value, bool) else str(value).strip().lower() in {"true", "1", "yes"}


def valid_name(name: str) -> bool:
    return bool(_NAME.match(name or ""))


# --------------------------------------------------------------------------- settings

@dataclass
class ConnectionConfig:
    name: str
    type: str
    params: dict          # values with ${ENV} resolved - used to build the connector
    raw: dict             # values exactly as written in the YAML - used when the UI saves
    origin: str = "settings"   # "settings" (sigcom.yaml) | "ui" (config/connections/NAME.yaml) | "override"


@dataclass
class RunSettings:
    mapping_dir: Path
    output_dir: Path
    xref_db: Path
    batch_size: int = 500
    max_batch_bytes: int = 40_000_000
    null_values: list[str] = field(default_factory=lambda: ["", "NULL", "null", "#N/A"])
    send_nulls: bool = False
    max_consecutive_failed_batches: int = 3
    max_error_percent: float = 0.0    # stop a load when failures exceed this % of rows sent (0 = off)
    max_errors: int = 0               # ... or this many failed rows (0 = off)
    error_check_min_rows: int = 100   # the percent check only applies after this many rows were sent
    workers: int = 1                  # batches sent to the target at the same time (1 = one at a time)
    max_requests_per_sec: float = 0.0 # cap on API calls per second per target across all workers (0 = no cap)
    retry_attempts: int = 3           # extra tries for a failed batch (idempotent operations only)
    readback_max: int = 5000          # cap on records read back per object for the success report (0 = all)
    date_input_formats: list[str] = field(default_factory=list)
    custom_transform_modules: list[str] = field(default_factory=list)
    custom_connector_modules: list[str] = field(default_factory=list)
    target_reports: bool = True       # success read-back + target error reports
    loader_files: bool = True         # bulk-import-ready CSVs of everything the target accepted
    results_connection: str = ""      # SQL connection that receives load-ready / success / error tables
    results_prefix: str = ""          # optional table-name prefix for those tables


@dataclass
class Settings:
    connections: dict[str, ConnectionConfig]
    run: RunSettings
    default_source: str = ""
    default_target: str = ""
    path: Optional[Path] = None


def connections_dir(settings_path: Path) -> Path:
    return Path(settings_path).parent / "connections"


def load_settings(path: str | Path) -> Settings:
    path = Path(path)
    if not path.is_file():
        raise ConfigError(f"Settings file not found: {path}")
    load_dotenv_file(path)
    raw_doc = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    doc = interpolate_env(raw_doc)
    p, r, d = doc.get("paths", {}), doc.get("run", {}), doc.get("defaults", {})

    connections: dict[str, ConnectionConfig] = {}

    def add_connection(name: str, spec: Any, raw_spec: Any, origin: str) -> None:
        if not isinstance(spec, dict) or not spec.get("type"):
            raise ConfigError(f"connection '{name}' needs a 'type'")
        if not valid_name(str(name)):
            raise ConfigError(f"connection name '{name}' may only use letters, digits, '_', '-' and '.'")
        if str(name) in connections:
            origin = "override"   # a config/connections/ file replaces the same name in sigcom.yaml
        connections[str(name)] = ConnectionConfig(
            str(name), str(spec["type"]), {k: v for k, v in spec.items() if k != "type"},
            {k: v for k, v in (raw_spec or {}).items() if k != "type"}, origin)

    for name, spec in (doc.get("connections") or {}).items():
        add_connection(name, spec, (raw_doc.get("connections") or {}).get(name), "settings")
    for conn_file in sorted(connections_dir(path).glob("*.yaml")):   # connections saved by the web UI
        try:
            raw_spec = yaml.safe_load(conn_file.read_text(encoding="utf-8")) or {}
        except yaml.YAMLError as exc:
            raise ConfigError(f"{conn_file.name}: invalid YAML: {exc}") from None
        add_connection(conn_file.stem, interpolate_env(raw_spec), raw_spec, "ui")

    run = RunSettings(
        mapping_dir=Path(p.get("mapping_dir", "./config/mappings")),
        output_dir=Path(p.get("output_dir", "./output")),
        xref_db=Path(p.get("xref_db", "./output/xref.db")),
        batch_size=int(r.get("batch_size", 500)),
        max_batch_bytes=int(r.get("max_batch_bytes", 40_000_000)),
        null_values=[str(x) for x in r.get("null_values", ["", "NULL", "null", "#N/A"])],
        send_nulls=_as_bool(r.get("send_nulls", False)),
        max_consecutive_failed_batches=int(r.get("max_consecutive_failed_batches", 3)),
        max_error_percent=float(r.get("max_error_percent", 0) or 0),
        max_errors=int(r.get("max_errors", 0) or 0),
        error_check_min_rows=int(r.get("error_check_min_rows", 100) or 0),
        workers=int(r.get("workers", 1) or 1),
        max_requests_per_sec=float(r.get("max_requests_per_sec", 0) or 0),
        retry_attempts=int(r.get("retry_attempts", 3)),
        readback_max=int(r.get("readback_max", 5000) or 0),
        date_input_formats=list(r.get("date_input_formats") or []),
        custom_transform_modules=list(r.get("custom_transform_modules") or []),
        custom_connector_modules=list(r.get("custom_connector_modules") or []),
        target_reports=_as_bool(r.get("target_reports", True)),
        loader_files=_as_bool(r.get("loader_files", True)),
        results_connection=str(r.get("results_connection", "") or ""),
        results_prefix=str(r.get("results_prefix", "") or ""),
    )
    if not 1 <= run.workers <= 32:
        raise ConfigError("run.workers must be between 1 and 32")
    if run.batch_size < 1:
        raise ConfigError("run.batch_size must be at least 1 (each target caps it at its own API limit)")
    settings = Settings(connections=connections, run=run, path=path,
                        default_source=str(d.get("source", "") or ""),
                        default_target=str(d.get("target", "") or ""))
    for label, name in (("source", settings.default_source), ("target", settings.default_target)):
        if name and name not in connections:
            raise ConfigError(f"defaults.{label} refers to unknown connection '{name}'")
    return settings


def load_dotenv_file(settings_path: Path) -> None:
    """Optional .env support (python-dotenv) for local credentials."""
    try:
        from dotenv import load_dotenv
    except ImportError:
        return
    for candidate in (Path.cwd() / ".env", settings_path.parent.parent / ".env"):
        if candidate.is_file():
            load_dotenv(candidate, override=False)
            return


# --------------------------------------------------------------------------- mappings

@dataclass
class LookupSpec:
    object: str
    on_missing: str = "error"
    deferred: bool = False


@dataclass
class FieldMapping:
    target: str
    sources: list[str] = field(default_factory=list)
    constant: Any = None
    has_constant: bool = False
    transforms: list = field(default_factory=list)
    default: Any = None
    required: bool = False
    lookup: Optional[LookupSpec] = None
    validate: dict = field(default_factory=dict)

    @property
    def is_deferred(self) -> bool:
        return self.lookup is not None and self.lookup.deferred

    @property
    def label(self) -> str:
        return "+".join(self.sources) if self.sources else "constant"


@dataclass
class ObjectMapping:
    name: str
    source_object: str
    source_key: str
    target_object: str
    operation: str = "upsert"
    source_connection: Optional[str] = None    # None = defaults.source
    target_connection: Optional[str] = None    # None = defaults.target
    external_id_field: Optional[str] = None
    load_order: int = 100
    batch_size: Optional[int] = None
    enabled: bool = True
    filters: list[dict] = field(default_factory=list)
    fields: list[FieldMapping] = field(default_factory=list)
    mapping_file: str = ""

    @property
    def source_file(self) -> str:  # backwards-compatible name
        return self.source_object

    @property
    def primary_fields(self) -> list[FieldMapping]:
        return [f for f in self.fields if not f.is_deferred]

    @property
    def deferred_fields(self) -> list[FieldMapping]:
        return [f for f in self.fields if f.is_deferred]

    def referenced_columns(self) -> set[str]:
        cols = {self.source_key} | {f["field"] for f in self.filters}
        for fm in self.fields:
            cols.update(fm.sources)
            for spec in fm.transforms:
                name, arg = parse_spec(spec)
                if name == "template":
                    cols.update(template_columns(str(arg)))
        return cols


def _parse_field(obj_name: str, raw: dict, idx: int) -> FieldMapping:
    where = f"[{obj_name}] field #{idx + 1}"
    if not isinstance(raw, dict) or not raw.get("target"):
        raise ConfigError(f"{where}: every field needs a 'target'")
    has_source, has_const = "source" in raw, "constant" in raw
    if has_source == has_const:
        raise ConfigError(f"{where} ({raw['target']}): set exactly one of 'source' or 'constant'")
    sources = raw.get("source") or []
    sources = [sources] if isinstance(sources, str) else [str(s) for s in sources]
    if has_source and not sources:
        raise ConfigError(f"{where} ({raw['target']}): 'source' is empty")

    lookup = None
    if raw.get("lookup"):
        lk = raw["lookup"]
        lk = {"object": lk} if isinstance(lk, str) else lk
        lookup = LookupSpec(object=str(lk.get("object", "")),
                            on_missing=str(lk.get("on_missing", "error")),
                            deferred=_as_bool(lk.get("deferred", False)))
        if not lookup.object:
            raise ConfigError(f"{where} ({raw['target']}): lookup.object is required")
        if lookup.on_missing not in VALID_ON_MISSING:
            raise ConfigError(f"{where}: lookup.on_missing must be one of {sorted(VALID_ON_MISSING)}")

    fm = FieldMapping(
        target=str(raw["target"]), sources=sources, constant=raw.get("constant"),
        has_constant=has_const, transforms=list(raw.get("transforms") or []),
        default=raw.get("default"), required=_as_bool(raw.get("required", False)),
        lookup=lookup, validate=dict(raw.get("validate") or {}),
    )
    try:
        compile_chain(fm.transforms)
    except TransformError as exc:
        raise ConfigError(f"{where} ({fm.target}): {exc}") from None
    return fm


def _parse_object(raw: dict, file_name: str) -> ObjectMapping:
    raw = dict(raw)
    if "source_object" not in raw and "source_file" in raw:   # CSV-era key
        raw["source_object"] = raw["source_file"]
    missing = [k for k in ("name", "source_object", "source_key", "target_object") if not raw.get(k)]
    if missing:
        raise ConfigError(f"{file_name}: missing required keys {missing}")
    name = str(raw["name"])
    obj = ObjectMapping(
        name=name, source_object=str(raw["source_object"]), source_key=str(raw["source_key"]),
        target_object=str(raw["target_object"]), operation=str(raw.get("operation", "upsert")),
        source_connection=raw.get("source_connection") or None,
        target_connection=raw.get("target_connection") or None,
        external_id_field=raw.get("external_id_field"), load_order=int(raw.get("load_order", 100)),
        batch_size=raw.get("batch_size"), enabled=_as_bool(raw.get("enabled", True)),
        filters=list(raw.get("filters") or []), mapping_file=file_name,
        fields=[_parse_field(name, f, i) for i, f in enumerate(raw.get("fields") or [])],
    )
    if obj.operation not in VALID_OPERATIONS:
        raise ConfigError(f"[{name}] operation must be one of {sorted(VALID_OPERATIONS)}")
    if not obj.fields:
        raise ConfigError(f"[{name}] has no fields mapped")
    targets = [f.target for f in obj.fields]
    dupes = {t for t in targets if targets.count(t) > 1}
    if dupes:
        raise ConfigError(f"[{name}] target fields mapped more than once: {sorted(dupes)}")
    if obj.operation in ("upsert", "update"):
        if not obj.external_id_field:
            raise ConfigError(f"[{name}] operation '{obj.operation}' needs external_id_field")
        if obj.external_id_field not in targets:
            raise ConfigError(f"[{name}] no field maps to external_id_field '{obj.external_id_field}'")
    for flt in obj.filters:
        if "field" not in flt or flt.get("op", "equals") not in VALID_FILTER_OPS:
            raise ConfigError(f"[{name}] invalid filter {flt}; ops: {sorted(VALID_FILTER_OPS)}")
    return obj


def load_mappings(mapping_dir: str | Path) -> list[ObjectMapping]:
    """Load every *.yaml / *.yml in the mapping directory (one object or an 'objects' list per file)."""
    mapping_dir = Path(mapping_dir)
    files = sorted(list(mapping_dir.glob("*.yaml")) + list(mapping_dir.glob("*.yml")))
    if not files:
        raise ConfigError(f"No mapping files found in {mapping_dir}")
    objects: list[ObjectMapping] = []
    for path in files:
        try:
            raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        except yaml.YAMLError as exc:
            raise ConfigError(f"{path.name}: invalid YAML: {exc}") from None
        for item in raw.get("objects", [raw]) if isinstance(raw, dict) else []:
            objects.append(_parse_object(item, path.name))

    names = [o.name for o in objects]
    dupes = {n for n in names if names.count(n) > 1}
    if dupes:
        raise ConfigError(f"Duplicate object mapping names: {sorted(dupes)}")
    ordered = sort_by_load_order(objects)
    _check_dependencies(ordered)
    return ordered


def sort_by_load_order(objects: list[ObjectMapping]) -> list[ObjectMapping]:
    return sorted(objects, key=lambda o: (o.load_order, o.name))


def _check_dependencies(ordered: list[ObjectMapping]) -> None:
    """Parents must load before children; self-references must be deferred."""
    position = {o.name: i for i, o in enumerate(ordered)}
    for obj in ordered:
        for fm in obj.fields:
            if not fm.lookup:
                continue
            ref = fm.lookup.object
            if ref not in position:
                raise ConfigError(f"[{obj.name}] {fm.target}: lookup to unknown object mapping '{ref}'")
            if ref == obj.name and not fm.lookup.deferred:
                raise ConfigError(f"[{obj.name}] {fm.target}: self-lookup must set 'deferred: true'")
            if position[ref] > position[obj.name]:
                raise ConfigError(
                    f"[{obj.name}] {fm.target}: looks up '{ref}' which loads later - "
                    f"give '{ref}' a lower load_order")
