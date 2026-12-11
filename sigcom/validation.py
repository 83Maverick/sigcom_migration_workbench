"""Pre-flight checks: run ``sigcom.py validate [--remote]`` before every load."""
from __future__ import annotations

import logging
from typing import Callable

from .config import ObjectMapping, Settings
from .connectors import TargetConnector
from .errors import ConfigError, ConnectorError
from .hub import ConnectionHub
from .pipeline import check_headers
from .transforms import parse_spec

log = logging.getLogger(__name__)


def validate_local(settings: Settings, hub: ConnectionHub,
                   mappings: list[ObjectMapping]) -> tuple[list[str], list[str]]:
    """Mapping vs. the real source columns, and operation support of the target."""
    errors, warnings = [], []
    for obj in mappings:
        try:
            hub.target_for(obj)  # raises on unknown connection / unsupported operation
        except ConfigError as exc:
            errors.append(str(exc))
        except Exception as exc:  # missing driver, bad credentials format ...
            errors.append(f"[{obj.name}] target connection: {exc}")
        try:
            src = hub.source_for(obj).open(obj.source_object)
            check_headers(obj, src)
        except Exception as exc:  # missing file/table, missing columns, unreadable source
            errors.append(f"[{obj.name}] {exc}")
            continue
        mapped = {c.lower() for c in obj.referenced_columns()}
        unmapped = [h for h in src.headers if h.lower() not in mapped]
        if unmapped:
            warnings.append(f"[{obj.name}] {len(unmapped)} source columns not mapped "
                            f"(confirm with business owner): {', '.join(unmapped[:15])}"
                            + (" ..." if len(unmapped) > 15 else ""))
        if not obj.enabled:
            warnings.append(f"[{obj.name}] is disabled and will be skipped")
    return errors, warnings


def _picklist_outputs(fm) -> set[str]:
    values: set[str] = set()
    for spec in fm.transforms:
        name, arg = parse_spec(spec)
        if name in ("picklist", "multi_picklist") and isinstance(arg, dict):
            values.update(str(v) for v in (arg.get("map") or {}).values() if v)
            if arg.get("default"):
                values.add(str(arg["default"]))
    if fm.has_constant and fm.constant is not None:
        values.add(str(fm.constant))
    return values


def validate_remote(target_for: Callable[[ObjectMapping], TargetConnector],
                    mappings: list[ObjectMapping]) -> tuple[list[str], list[str]]:
    """Compare mappings with the target system's object metadata and picklists."""
    errors, warnings = [], []
    for obj in mappings:
        try:
            client = target_for(obj)
            meta = client.get_object_metadata(obj.target_object)
        except (ConnectorError, ConfigError) as exc:
            errors.append(f"[{obj.name}] {exc}")
            continue
        system_fields = set(getattr(client, "system_fields", ()))
        fields = {f.get("name"): f for f in meta.get("fields", [])}
        if not fields:
            warnings.append(f"[{obj.name}] no field metadata returned for {obj.target_object}")
            continue
        mapped = {fm.target for fm in obj.fields}
        for fm in obj.fields:
            vf = fields.get(fm.target)
            if vf is None:
                errors.append(f"[{obj.name}] field '{fm.target}' does not exist on {obj.target_object}")
                continue
            if vf.get("editable") is False:
                errors.append(f"[{obj.name}] field '{fm.target}' is not editable")
            if vf.get("type", "").lower() in ("string", "text", "varchar") and vf.get("max_length") \
                    and "max_length" not in fm.validate:
                warnings.append(f"[{obj.name}] {fm.target}: target max_length is {vf['max_length']} - "
                                f"consider validate.max_length or a truncate transform")
            outputs = _picklist_outputs(fm) if vf.get("type", "").lower() in ("picklist", "multipicklist") else set()
            if outputs:
                allowed = vf.get("picklist_values")
                if allowed is None and vf.get("picklist"):
                    try:
                        allowed = client.get_picklist_values(vf["picklist"])
                    except ConnectorError as exc:
                        warnings.append(f"[{obj.name}] cannot read picklist {vf['picklist']}: {exc}")
                        continue
                bad = sorted(outputs - set(allowed or [])) if allowed is not None else []
                if bad:
                    errors.append(f"[{obj.name}] {fm.target}: values not in the target picklist "
                                  f"{vf.get('picklist') or ''}: {bad}")
        if obj.external_id_field and fields.get(obj.external_id_field, {}).get("unique") is False:
            errors.append(f"[{obj.name}] {obj.external_id_field} is not unique in the target - "
                          f"it cannot be used to match records for upsert")
        missing_required = sorted(n for n, f in fields.items() if f.get("required")
                                  and f.get("editable", True) and n not in mapped
                                  and n not in system_fields)
        if missing_required:
            warnings.append(f"[{obj.name}] required target fields not mapped "
                            f"(OK only if they have defaults): {missing_required}")
    return errors, warnings
