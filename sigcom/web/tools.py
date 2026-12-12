"""Field explorer, field-map check, value-list (LOV) helper, transform preview and mapping templates.

These are mixed into the web ``App``; they only need ``self._connector``, ``self.settings``,
``self.settings_path`` and ``self._write_lock``.
"""
from __future__ import annotations

import datetime as _dt
import json
from pathlib import Path
from typing import Any, Optional

import yaml

from ..config import valid_name
from ..errors import ConfigError, ConnectorError
from ..mapping_builder import render_yaml
from ..transforms import TransformError, compile_chain, parse_spec, run_chain

_NUMBER = ("int", "double", "decimal", "number", "currency", "percent", "float", "numeric", "real", "long")
_SOFT_ERRORS = (ConnectorError, ConfigError, FileNotFoundError, NotImplementedError)
MAX_SCAN_ROWS = 100_000
MAX_DISTINCT = 1_000


class ToolError(Exception):
    def __init__(self, message: str, status: int = 400):
        super().__init__(message)
        self.status = status


def kind_of(type_name: str) -> str:
    """Coarse data type used to spot likely mismatches between source and target."""
    t = (type_name or "").lower()
    if "multi" in t and "pick" in t:
        return "multipicklist"
    if "pick" in t:
        return "picklist"
    if "bool" in t or "checkbox" in t:
        return "boolean"
    if "datetime" in t or "timestamp" in t:
        return "datetime"
    if "date" in t:
        return "date"
    if any(x in t for x in _NUMBER):
        return "number"
    return "text"


# which transforms make a value suitable for which kind of target field
_ANY = {"expression", "conditional", "lookup_file"}      # general-purpose steps can produce any kind of value
_FIXES = {
    "number": {"number", "integer", "math", "round"} | _ANY,
    "date": {"date", "datetime", "date_add", "now"} | _ANY, "datetime": {"datetime", "date", "date_add", "now"} | _ANY,
    "boolean": {"boolean"} | _ANY, "picklist": {"picklist", "value_map"} | _ANY, "multipicklist": {"multi_picklist", "picklist"} | _ANY,
}
_HINT = {"number": "number", "date": "date", "datetime": "datetime", "boolean": "boolean",
         "picklist": "picklist (value map)", "multipicklist": "multi_picklist"}


def _norm_field(f: dict) -> dict:
    return {"name": f.get("name"), "label": f.get("label") or "", "type": f.get("type") or "",
            "required": bool(f.get("required")), "max_length": f.get("max_length") or f.get("length") or None,
            "editable": f.get("editable"), "unique": bool(f.get("unique")),
            "picklist": bool(f.get("picklist") or f.get("picklist_values"))}


class ToolsMixin:
    # ------------------------------------------------------------------ fields
    def _details(self, conn, object_name: str) -> list[dict]:
        """Field list with API name, label, type, required, length ... (as much as the system tells us)."""
        getter = getattr(conn, "get_object_metadata", None)
        if getter:
            try:
                fields = getter(object_name).get("fields", [])
                if fields:
                    return [_norm_field(f) for f in fields if f.get("name")]
            except _SOFT_ERRORS:
                pass
        return [_norm_field(f) for f in conn.describe_object(object_name) if f.get("name")]

    def field_details(self, name: str, object_name: str) -> dict:
        conn = self._connector(name)
        try:
            return {"fields": self._details(conn, object_name)}
        except _SOFT_ERRORS as exc:
            raise ToolError(str(exc), 502) from None
        finally:
            conn.close()

    def _resolve(self, body: dict, side: str) -> tuple[str, str]:
        settings = self.settings()
        name = body.get(f"{side}_connection") or getattr(settings, f"default_{side}")
        obj = body.get(f"{side}_object") or ""
        if not name or not obj:
            raise ToolError(f"choose the {side} connection and object first")
        return name, obj

    def field_map(self, body: dict) -> dict:
        """Check a mapping field by field against the live source and target field lists."""
        s_name, s_obj = self._resolve(body, "source")
        t_name, t_obj = self._resolve(body, "target")
        s_conn, t_conn = self._connector(s_name), self._connector(t_name)
        try:
            try:
                src = {f["name"].lower(): f for f in self._details(s_conn, s_obj)}
                tgt = {f["name"].lower(): f for f in self._details(t_conn, t_obj)}
            except _SOFT_ERRORS as exc:
                raise ToolError(str(exc), 502) from None
        finally:
            s_conn.close()
            t_conn.close()
        rows, used_src, used_tgt = [], set(), set()
        for fm in body.get("fields") or []:
            target = str(fm.get("target") or "").strip()
            cols = fm.get("source")
            cols = [] if cols in (None, "") else ([cols] if isinstance(cols, str) else list(cols))
            transforms = set()
            for spec in fm.get("transforms") or []:
                try:
                    transforms.add(parse_spec(spec)[0])
                except TransformError:
                    pass
            issues: list[dict] = []
            tf = tgt.get(target.lower())
            used_tgt.add(target.lower())
            used_src.update(c.lower() for c in cols)
            if tf is None:
                issues.append({"level": "error", "text": f"target field '{target}' does not exist on {t_obj}"})
            elif tf.get("editable") is False:
                issues.append({"level": "error", "text": "target field is read-only"})
            src_types = []
            for c in cols:
                sf = src.get(c.lower())
                if sf is None:
                    issues.append({"level": "error", "text": f"source column '{c}' not found on {s_obj}"})
                else:
                    src_types.append(sf["type"] or "text")
            if tf is not None:
                tk = kind_of(tf["type"])
                sk = kind_of(src_types[0]) if src_types else "text"
                if tk in _FIXES and not (transforms & _FIXES[tk]) and not fm.get("constant") and sk != tk:
                    issues.append({"level": "warn", "text": f"target is {tf['type'] or tk}; add a {_HINT[tk]} transform"
                                   + (" so values match the target list" if "pick" in tk else "")})
                limit = tf.get("max_length")
                if limit and tk == "text" and not (transforms & {"truncate"}) and not (fm.get("validate") or {}).get("max_length"):
                    issues.append({"level": "info", "text": f"target holds at most {limit} characters; long values will be rejected"})
                if tf.get("required") and not (cols or fm.get("constant") is not None or fm.get("default") is not None):
                    issues.append({"level": "error", "text": "required target field has no source"})
            level = "error" if any(i["level"] == "error" for i in issues) else "warn" if any(i["level"] == "warn" for i in issues) else "ok"
            rows.append({"source": cols, "constant": fm.get("constant"), "target": target, "status": level, "issues": issues,
                         "source_type": ", ".join(dict.fromkeys(src_types)), "target_type": (tf or {}).get("type", ""),
                         "target_label": (tf or {}).get("label", ""), "target_length": (tf or {}).get("max_length"),
                         "target_required": bool((tf or {}).get("required")), "transforms": sorted(transforms)})
        skip = {body.get("external_id_field") or "", "id"}
        unmapped_required = [f["name"] for k, f in tgt.items()
                             if f.get("required") and f.get("editable") is not False and k not in used_tgt and k not in skip]
        unmapped_source = [f["name"] for k, f in src.items() if k not in used_src]
        return {"rows": rows, "unmapped_required": unmapped_required, "unmapped_source": unmapped_source,
                "counts": {"fields": len(rows), "errors": sum(r["status"] == "error" for r in rows),
                           "warnings": sum(r["status"] == "warn" for r in rows)},
                "source_fields": len(src), "target_fields": len(tgt)}

    # ------------------------------------------------------------------ value lists (LOV)
    def lov(self, body: dict) -> dict:
        """Distinct source values (with counts) and the target picklist values to map them onto."""
        s_name, s_obj = self._resolve(body, "source")
        column = str(body.get("column") or "").strip()
        if not column:
            raise ToolError("choose the source column whose values you want to map")
        s_conn = self._connector(s_name)
        counts: dict[str, int] = {}
        folded: dict[str, str] = {}
        truncated = False
        try:
            reader = s_conn.open(s_obj)
            if column.lower() not in reader.lower_headers:
                raise ToolError(f"source column '{column}' not found on {s_obj}")
            for n, (_, row, _err) in enumerate(reader.rows()):
                if n >= MAX_SCAN_ROWS:
                    truncated = True
                    break
                value = (row.get(column.lower()) or "").strip()
                if value:
                    key = folded.setdefault(value.lower(), value)   # 'Active' and 'active' are one value
                    if key not in counts and len(counts) >= MAX_DISTINCT:
                        truncated = True
                        continue
                    counts[key] = counts.get(key, 0) + 1
        except ToolError:
            raise
        except _SOFT_ERRORS as exc:
            raise ToolError(str(exc), 502) from None
        finally:
            s_conn.close()
        target_values, note = [], None
        t_name = body.get("target_connection") or self.settings().default_target
        field = str(body.get("target_field") or "").strip()
        if t_name and body.get("target_object") and field:
            t_conn = self._connector(t_name)
            try:
                meta = {f["name"].lower(): f for f in t_conn.get_object_metadata(body["target_object"]).get("fields", []) if f.get("name")}
                f = meta.get(field.lower())
                if f is None:
                    note = f"target field '{field}' was not found on {body['target_object']}"
                elif f.get("picklist_values"):
                    target_values = [str(v) for v in f["picklist_values"]]
                elif f.get("picklist"):
                    target_values = [str(v) for v in t_conn.get_picklist_values(f["picklist"]) if v]
                else:
                    note = f"'{field}' is not a picklist on the target - type the target values yourself"
            except (_SOFT_ERRORS + (AttributeError,)) as exc:
                note = f"could not read the target's list of values ({exc}); type them yourself"
            finally:
                t_conn.close()
        else:
            note = "choose a target field to see its allowed values"
        values = sorted(counts.items(), key=lambda kv: (-kv[1], kv[0].lower()))
        return {"source": [{"value": v, "count": c} for v, c in values], "target": target_values,
                "note": note, "truncated": truncated}

    # ------------------------------------------------------------------ transform preview
    def preview_transform(self, body: dict) -> dict:
        specs = body.get("transforms") or []
        value: Any = body.get("value")
        try:
            chain = compile_chain(specs)
        except TransformError as exc:
            return {"steps": [], "error": str(exc)}
        row = {str(k).lower(): ("" if v is None else str(v)) for k, v in (body.get("row") or {}).items()} if isinstance(body.get("row"), dict) else {}
        ctx = {"row": row, "object": "preview", "date_input_formats": self.settings().run.date_input_formats}
        steps, current = [], value
        for item in chain:
            try:
                current = run_chain(current, [item], ctx)
            except TransformError as exc:
                steps.append({"transform": item[0], "error": str(exc)})
                return {"steps": steps, "error": str(exc), "output": None}
            steps.append({"transform": item[0], "output": current})
        return {"steps": steps, "output": current, "error": None}

    # ------------------------------------------------------------------ saved transformations
    # A saved setup of the Transform page: tables, target, field mapping with its conversions, SQL / procedure text.
    def _setups_dir(self) -> Path:
        return Path(self.settings_path).parent / "transformations"

    def _setup_path(self, name: str) -> Path:
        if not valid_name(name):
            raise ToolError("name may only use letters, digits, '_', '-' and '.'")
        return self._setups_dir() / f"{name}.json"

    def list_setups(self) -> dict:
        out = []
        for path in sorted(self._setups_dir().glob("*.json"), key=lambda p: p.stem.lower()):
            try:
                doc = json.loads(path.read_text(encoding="utf-8"))
                st = doc.get("state") or {}
                out.append({"name": path.stem, "description": doc.get("description", ""), "saved": doc.get("saved", ""),
                            "saved_by": doc.get("saved_by", ""), "extract_table": st.get("extract_table", ""),
                            "target_object": st.get("target_object", ""), "method": st.get("method", ""),
                            "fields": len([r for r in st.get("rows") or [] if r.get("source") or r.get("constant") not in (None, "")])})
            except (OSError, ValueError, AttributeError):
                out.append({"name": path.stem, "description": "(unreadable file)"})
        return {"setups": out}

    def get_setup(self, name: str) -> dict:
        path = self._setup_path(name)
        if not path.is_file():
            raise ToolError(f"saved setup '{name}' not found", 404)
        try:
            return {"name": name, **json.loads(path.read_text(encoding="utf-8"))}
        except (OSError, ValueError):
            raise ToolError(f"saved setup '{name}' is unreadable", 500) from None

    def save_setup(self, name: str, body: dict) -> dict:
        from . import auth as authmod
        path = self._setup_path(name)
        state = body.get("state")
        if not isinstance(state, dict) or not (state.get("rows") or state.get("sql") or state.get("proc")):
            raise ToolError("nothing to save yet - match the fields or write some SQL first")
        doc = {"description": str(body.get("description") or "")[:500], "saved": _dt.datetime.now().isoformat(timespec="seconds"),
               "saved_by": authmod.current_name(), "state": state}
        text = json.dumps(doc, indent=2, ensure_ascii=False)
        if len(text) > 2_000_000:
            raise ToolError("this setup is too large to save")
        with self._write_lock:
            existed = path.is_file()
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_suffix(".tmp")
            tmp.write_text(text, encoding="utf-8")
            tmp.replace(path)
        self.audit("transformation_saved", f"{name}{' (overwritten)' if existed else ''}")
        return {"saved": name, "overwritten": existed}

    def delete_setup(self, name: str) -> dict:
        path = self._setup_path(name)
        if not path.is_file():
            raise ToolError(f"saved setup '{name}' not found", 404)
        path.unlink()
        self.audit("transformation_deleted", name)
        return {"deleted": name}

    # ------------------------------------------------------------------ templates
    def _templates_dir(self) -> Path:
        return Path(self.settings_path).parent / "templates"

    def _template_path(self, name: str) -> Path:
        if not valid_name(name):
            raise ToolError("template name may only use letters, digits, '_', '-' and '.'")
        return self._templates_dir() / f"{name}.yaml"

    def list_templates(self) -> dict:
        out = []
        for path in sorted(self._templates_dir().glob("*.yaml")):
            try:
                doc = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
                m = doc.get("mapping") or {}
                out.append({"name": path.stem, "description": doc.get("description", ""), "saved": doc.get("saved", ""),
                            "source_object": m.get("source_object") or m.get("source_file"), "target_object": m.get("target_object"),
                            "source_connection": m.get("source_connection"), "target_connection": m.get("target_connection"),
                            "fields": len(m.get("fields") or [])})
            except (OSError, yaml.YAMLError, AttributeError):
                out.append({"name": path.stem, "description": "(unreadable file)", "fields": 0})
        return {"templates": out}

    def get_template(self, name: str) -> dict:
        path = self._template_path(name)
        if not path.is_file():
            raise ToolError(f"template '{name}' not found", 404)
        doc = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        return {"name": name, "description": doc.get("description", ""), "mapping": doc.get("mapping") or {},
                "text": render_yaml({"name": name, **(doc.get("mapping") or {})})}

    def save_template(self, name: str, body: dict) -> dict:
        path = self._template_path(name)
        mapping = dict(body.get("mapping") or {})
        if not mapping.get("fields"):
            raise ToolError("a template needs at least one field mapping")
        mapping.pop("name", None)
        doc = {"description": str(body.get("description") or ""), "saved": _dt.datetime.now().isoformat(timespec="seconds"),
               "mapping": mapping}
        with self._write_lock:
            existed = path.is_file()
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("# Reusable Sigcom mapping template. Use it from New Mapping > Start from template.\n"
                            + yaml.safe_dump(doc, sort_keys=False, allow_unicode=True), encoding="utf-8")
        return {"saved": name, "overwritten": existed}

    def delete_template(self, name: str) -> dict:
        path = self._template_path(name)
        if not path.is_file():
            raise ToolError(f"template '{name}' not found", 404)
        with self._write_lock:
            path.unlink()
        return {"deleted": name}
