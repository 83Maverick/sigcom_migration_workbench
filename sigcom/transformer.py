"""Turns one source row into one target record according to an ObjectMapping."""
from __future__ import annotations

import re
from typing import Any

from .config import FieldMapping, ObjectMapping, RunSettings
from .ids import normalize_key
from .transforms import TransformError, compile_chain, run_chain
from .xref import XrefStore


def _compare(value: str, raw_values: list, test) -> bool:
    """Numbers compare as numbers, everything else (ISO dates, codes) as text."""
    if not raw_values or value == "":
        return False
    other = str(raw_values[0]).strip()
    try:
        return test(float(value), float(other))
    except ValueError:
        return test(value, other)


FILTER_OPS = ("equals", "not_equals", "in", "not_in", "is_blank", "not_blank", "contains", "not_contains",
              "starts_with", "ends_with", "gt", "gte", "lt", "lte", "regex")


def passes_filters(row: dict, filters: list[dict]) -> bool:
    """Row-level include filters, e.g. {field: IsDeleted, op: not_in, values: ['true', '1']}."""
    for flt in filters:
        value = (row.get(flt["field"].lower()) or "").strip()
        op = flt.get("op", "equals")
        raw_values = flt.get("values", [flt["value"]] if "value" in flt else [])
        values = {str(x).strip().lower() for x in raw_values}
        low = value.lower()
        ok = {
            "equals": lambda: low in values,
            "not_equals": lambda: low not in values,
            "in": lambda: low in values,
            "not_in": lambda: low not in values,
            "is_blank": lambda: value == "",
            "not_blank": lambda: value != "",
            "regex": lambda: any(re.search(str(p), value) for p in raw_values),
            "contains": lambda: any(v in low for v in values),
            "not_contains": lambda: not any(v in low for v in values),
            "starts_with": lambda: any(low.startswith(v) for v in values),
            "ends_with": lambda: any(low.endswith(v) for v in values),
            "gt": lambda: _compare(value, raw_values, lambda a, b: a > b),
            "gte": lambda: _compare(value, raw_values, lambda a, b: a >= b),
            "lt": lambda: _compare(value, raw_values, lambda a, b: a < b),
            "lte": lambda: _compare(value, raw_values, lambda a, b: a <= b),
        }[op]()
        if not ok:
            return False
    return True


def _blank(value: Any) -> bool:
    return value is None or (isinstance(value, str) and value == "")


class RecordTransformer:
    """phase='primary' maps every non-deferred field; phase='deferred' maps only
    deferred lookups (e.g. Account.ParentId) for the second, update-only pass."""

    def __init__(self, obj: ObjectMapping, xref: XrefStore, run: RunSettings, phase: str = "primary",
                 normalize_ids: bool = False):
        self.obj = obj
        self.normalize_ids = normalize_ids
        self.xref = xref
        self.fields = obj.primary_fields if phase == "primary" else obj.deferred_fields
        self.chains = {f.target: compile_chain(f.transforms) for f in self.fields}
        self.null_values = {v.strip().lower() for v in run.null_values}
        self.send_nulls = run.send_nulls
        self.ctx_base = {"object": obj.name, "date_input_formats": run.date_input_formats}
        self.lookup_nulled = 0  # lookups blanked because of on_missing: null

    def _clean(self, value: Any) -> Any:
        if value is None:
            return None
        return None if str(value).strip().lower() in self.null_values else value

    def _raw_value(self, fm: FieldMapping, row: dict) -> Any:
        if fm.has_constant:
            return fm.constant
        values = [self._clean(row.get(col.lower())) for col in fm.sources]
        return values[0] if len(values) == 1 else values

    def _resolve_lookup(self, fm: FieldMapping, value: Any) -> Any:
        source_id = normalize_key(str(value), self.normalize_ids)
        target_id = self.xref.get(fm.lookup.object, source_id)
        if target_id:
            return target_id
        if fm.lookup.on_missing == "null":
            self.lookup_nulled += 1
            return None
        raise TransformError(f"no migrated '{fm.lookup.object}' record for source id {source_id}")

    @staticmethod
    def _validate(fm: FieldMapping, value: Any) -> None:
        rules, text = fm.validate, str(value)
        if "max_length" in rules and len(text) > int(rules["max_length"]):
            raise TransformError(f"length {len(text)} exceeds max_length {rules['max_length']}")
        if "pattern" in rules and not re.fullmatch(str(rules["pattern"]), text):
            raise TransformError(f"value {text!r} does not match pattern {rules['pattern']}")
        if "allowed_values" in rules and value not in rules["allowed_values"]:
            raise TransformError(f"value {value!r} not in allowed_values")

    def transform(self, row: dict) -> tuple[dict, list[str]]:
        """Return (target_record, errors). Any error means the row is rejected."""
        record: dict[str, Any] = {}
        errors: list[str] = []
        ctx = dict(self.ctx_base, row=row)
        for fm in self.fields:
            try:
                value = run_chain(self._raw_value(fm, row), self.chains[fm.target], ctx)
                if isinstance(value, list):
                    raise TransformError("several source columns must be combined "
                                         "(use concat, coalesce or template)")
                if _blank(value) and fm.default is not None:
                    value = fm.default
                if fm.lookup and not _blank(value):
                    value = self._resolve_lookup(fm, value)
                if _blank(value):
                    if fm.required:
                        raise TransformError("required value is blank")
                else:
                    self._validate(fm, value)
            except TransformError as exc:
                errors.append(f"{fm.target} <- {fm.label}: {exc}")
                continue
            if _blank(value):
                if self.send_nulls:
                    record[fm.target] = ""  # explicit blank clears the value in the target
                continue
            record[fm.target] = value
        return record, errors
