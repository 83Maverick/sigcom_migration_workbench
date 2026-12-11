"""Draft a mapping between any source object and any target object, and read/write mapping YAML.

``draft_mapping`` pairs source columns with target fields by normalised name (``Billing_City`` ==
``billing_city__c`` == ``BillingCity``), suggests type-based transforms and flags what still needs a
human decision. It never guesses picklist values - those are left to the analyst.
"""
from __future__ import annotations

import difflib
import re
from typing import Optional

import yaml

from .config import _parse_object
from .errors import ConfigError

_SUFFIX = re.compile(r"__[a-z]+$", re.I)   # strip any "__xyz" API suffix before comparing names
_NUMBER_TYPES = {"number", "double", "currency", "percent", "decimal", "numeric", "float", "real"}
_INT_TYPES = {"int", "integer", "bigint", "smallint", "long"}


def normalize_name(name: str) -> str:
    return re.sub(r"[^a-z0-9]", "", _SUFFIX.sub("", str(name).strip().lower()))


def _suggest_transforms(target: dict) -> list:
    ttype = str(target.get("type", "")).lower().split("(")[0].strip()
    name = target["name"].lower()
    if "datetime" in ttype or "timestamp" in ttype:
        return ["datetime"]
    if ttype in ("date",):
        return ["date"]
    if ttype in ("boolean", "bool", "bit"):
        return ["boolean"]
    if ttype in _INT_TYPES:
        return ["integer"]
    if ttype in _NUMBER_TYPES:
        return ["number"]
    if "email" in name:
        return ["email"]
    if "phone" in name or "mobile" in name or "telephone" in name:
        return [{"phone": {"on_invalid": "null"}}]
    if ttype in ("string", "text", "textarea", "varchar", "char", "nvarchar", "email", "phone", "url"):
        return ["trim"]
    return []


def _guess_key(columns: list[str]) -> str:
    lowered = {c.lower(): c for c in columns}
    if "id" in lowered:
        return lowered["id"]
    for c in columns:
        if c.lower().endswith("id") or c.lower().endswith("_id"):
            return c
    return columns[0] if columns else "Id"


def _guess_external_id(target_fields: list[dict]) -> Optional[str]:
    for f in target_fields:
        n = f["name"].lower()
        if "external" in n and "id" in n:
            return f["name"]
    return None


def draft_mapping(*, name: str, source_connection: str, source_object: str, source_columns: list[str],
                  target_connection: str, target_object: str, target_fields: list[dict],
                  target_operations: tuple[str, ...] = ("create", "upsert", "update"),
                  system_fields: frozenset = frozenset(), salesforce_ids: bool = False) -> dict:
    notes: list[str] = []
    key = _guess_key(source_columns)
    ext = _guess_external_id(target_fields)
    operation = "upsert" if ext and "upsert" in target_operations else "create"

    by_norm: dict[str, str] = {}
    for col in source_columns:
        by_norm.setdefault(normalize_name(col), col)
    used: set[str] = set()
    fields: list[dict] = []

    def add(source: str, target: dict, extra: Optional[dict] = None) -> None:
        entry: dict = {"source": source, "target": target["name"]}
        transforms = _suggest_transforms(target)
        if transforms:
            entry["transforms"] = transforms
        if target.get("required"):
            entry["required"] = True
        if target.get("max_length") and str(target.get("type", "")).lower() in ("string", "text", "varchar", "char", "nvarchar"):
            entry["validate"] = {"max_length": int(target["max_length"])}
        entry.update(extra or {})
        fields.append(entry)

    if ext:
        ext_field = next(f for f in target_fields if f["name"] == ext)
        add(key, {**ext_field, "required": True}, {"transforms": ["sf_id_18"] if salesforce_ids else ["trim"],
                                                   "required": True})
        used.add(key)

    for tf in target_fields:
        if tf["name"] == ext or tf["name"].lower() in {s.lower() for s in system_fields} \
                or tf["name"].lower() == "id":
            continue
        match = by_norm.get(normalize_name(tf["name"]))
        if match is None:
            close = difflib.get_close_matches(normalize_name(tf["name"]), list(by_norm), n=1, cutoff=0.86)
            match = by_norm[close[0]] if close else None
        if match is None or match in used and match != key:
            continue
        used.add(match)
        add(match, tf)
        if str(tf.get("type", "")).lower() in ("picklist", "multipicklist"):
            notes.append(f"{tf['name']}: picklist - add a picklist map so values match the target's options")

    mapped_targets = {f["target"] for f in fields}
    missing_required = [tf["name"] for tf in target_fields
                        if tf.get("required") and tf["name"] not in mapped_targets
                        and tf["name"].lower() not in {s.lower() for s in system_fields} and tf["name"].lower() != "id"]
    unmatched = [c for c in source_columns if c not in used]
    if missing_required:
        notes.append(f"Required target fields with no source match (map or give a constant): {missing_required}")
    if operation == "create":
        notes.append("No external-ID field found on the target: operation 'create' re-creates records on every "
                     "run (use --resume), unless you add a unique field for upsert.")

    mapping = {
        "name": name, "source_connection": source_connection, "source_object": source_object,
        "source_key": key, "target_connection": target_connection, "target_object": target_object,
        "operation": operation, "load_order": 100, "enabled": True, "filters": [], "fields": fields,
    }
    if ext:
        mapping["external_id_field"] = ext
    return {"mapping": mapping, "notes": notes, "unmatched_source": unmatched,
            "missing_required": missing_required, "matched": len(fields)}


# --------------------------------------------------------------------------- YAML round trip

_ORDER = ["name", "source_connection", "source_object", "source_key", "target_connection", "target_object",
          "operation", "external_id_field", "load_order", "batch_size", "enabled", "filters", "fields"]


def render_yaml(mapping: dict) -> str:
    ordered = {k: mapping[k] for k in _ORDER if k in mapping and mapping[k] not in (None, "", [])
               or k in ("filters", "fields") and k in mapping}
    ordered.update({k: v for k, v in mapping.items() if k not in ordered})
    header = (f"# Mapping '{mapping.get('name', '')}' - edit in the Sigcom web UI or by hand.\n"
              f"# {mapping.get('source_connection') or 'default source'}:{mapping.get('source_object', '')} -> "
              f"{mapping.get('target_connection') or 'default target'}:{mapping.get('target_object', '')}\n")
    return header + yaml.safe_dump(ordered, sort_keys=False, allow_unicode=True, default_flow_style=None, width=100)


def parse_yaml(text: str, file_name: str = "mapping.yaml") -> dict:
    """Parse and fully validate one mapping document. Raises ConfigError with a readable reason."""
    try:
        raw = yaml.safe_load(text) or {}
    except yaml.YAMLError as exc:
        raise ConfigError(f"invalid YAML: {exc}") from None
    if not isinstance(raw, dict) or "objects" in raw:
        raise ConfigError("the UI edits one mapping per file (no top-level 'objects:' list)")
    _parse_object(raw, file_name)
    return raw
