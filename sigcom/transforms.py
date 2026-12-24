"""Field transform library.

A transform has the signature ``fn(value, arg, ctx) -> value`` where
  value : the current value (str, None, or a list when a field maps several source columns)
  arg   : whatever is written after the transform name in the mapping YAML
  ctx   : {"row": <source row, lower-case keys>, "object": <mapping name>, ...}

In YAML a transform is either a bare name or a one-key dict:
    transforms: [trim, upper, {truncate: 80}, {picklist: {map: {...}, default: other}}]

Add project-specific transforms with the ``@register`` decorator (see the README, 'Custom transforms').
"""
from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from string import Formatter
from typing import Any, Callable

try:
    from zoneinfo import ZoneInfo
except ImportError:  # pragma: no cover - Python < 3.9
    ZoneInfo = None



class TransformError(ValueError):
    """A value could not be transformed; the record is rejected with this message."""


TransformFn = Callable[[Any, Any, dict], Any]
REGISTRY: dict[str, TransformFn] = {}


def register(name: str, elementwise: bool = False):
    """Register a transform. ``elementwise`` functions are applied to each list item
    and are never called with None (None passes straight through)."""

    def decorator(fn: TransformFn) -> TransformFn:
        if elementwise:
            def wrapper(value, arg, ctx):
                if isinstance(value, list):
                    return [None if v is None else fn(v, arg, ctx) for v in value]
                return None if value is None else fn(value, arg, ctx)

            wrapper.__doc__ = fn.__doc__
            REGISTRY[name] = wrapper
        else:
            REGISTRY[name] = fn
        return fn

    return decorator


# --------------------------------------------------------------------------- chain handling

def parse_spec(spec: Any) -> tuple[str, Any]:
    if isinstance(spec, str):
        return spec, None
    if isinstance(spec, dict) and len(spec) == 1:
        name, arg = next(iter(spec.items()))
        return str(name), arg
    raise TransformError(f"Invalid transform spec {spec!r}: use a name or a single-key mapping")


def compile_chain(specs: list | None) -> list[tuple[str, TransformFn, Any]]:
    """Resolve transform names up front so typos fail at validation, not mid-load."""
    chain = []
    for spec in specs or []:
        name, arg = parse_spec(spec)
        if name not in REGISTRY:
            raise TransformError(
                f"Unknown transform '{name}'. Available: {', '.join(sorted(REGISTRY))}")
        if name in ("picklist", "value_map"):
            arg = _ValueList(_opt(arg))              # build the look-up tables once, not per row
        elif name == "multi_picklist":
            arg = _PreparedMulti(_opt(arg))
        chain.append((name, REGISTRY[name], arg))
    return chain


def run_chain(value: Any, chain: list[tuple[str, TransformFn, Any]], ctx: dict) -> Any:
    for name, fn, arg in chain:
        try:
            value = fn(value, arg, ctx)
        except TransformError as exc:
            raise TransformError(f"{name}: {exc}") from exc
        except Exception as exc:  # bad arguments, bugs in custom transforms, ...
            raise TransformError(f"{name}: {type(exc).__name__}: {exc}") from exc
    return value


def template_columns(template: str) -> set[str]:
    return {f for _, f, _, _ in Formatter().parse(template) if f}


def _opt(arg: Any) -> dict:
    return arg if isinstance(arg, dict) else {}


# --------------------------------------------------------------------------- text

@register("trim", elementwise=True)
def _trim(v, arg, ctx):
    """Strip leading/trailing whitespace."""
    return v.strip() if isinstance(v, str) else v


@register("collapse_spaces", elementwise=True)
def _collapse_spaces(v, arg, ctx):
    """Replace runs of whitespace (incl. line breaks) with a single space."""
    return re.sub(r"\s+", " ", str(v)).strip()


@register("upper", elementwise=True)
def _upper(v, arg, ctx):
    return str(v).upper()


@register("lower", elementwise=True)
def _lower(v, arg, ctx):
    return str(v).lower()


@register("title", elementwise=True)
def _title(v, arg, ctx):
    return str(v).title()


@register("truncate", elementwise=True)
def _truncate(v, arg, ctx):
    """{truncate: 128} - cut to N characters (use validate.max_length to reject instead)."""
    return str(v)[: int(arg)]


@register("prefix", elementwise=True)
def _prefix(v, arg, ctx):
    return f"{arg}{v}"


@register("suffix", elementwise=True)
def _suffix(v, arg, ctx):
    return f"{v}{arg}"


@register("replace", elementwise=True)
def _replace(v, arg, ctx):
    """{replace: {old: '&', new: 'and'}}"""
    return str(v).replace(str(arg["old"]), str(arg.get("new", "")))


@register("regex_replace", elementwise=True)
def _regex_replace(v, arg, ctx):
    """{regex_replace: {pattern: '\\s+', repl: ' '}}"""
    flags = re.IGNORECASE if arg.get("ignore_case") else 0
    return re.sub(arg["pattern"], arg.get("repl", ""), str(v), flags=flags)


@register("strip_html", elementwise=True)
def _strip_html(v, arg, ctx):
    """Remove HTML tags from rich-text fields."""
    text = re.sub(r"<br\s*/?>", "\n", str(v), flags=re.IGNORECASE)
    text = re.sub(r"<[^>]+>", "", text)
    return (text.replace("&nbsp;", " ").replace("&amp;", "&")
            .replace("&lt;", "<").replace("&gt;", ">").replace("&quot;", '"').strip())


@register("null_if", elementwise=True)
def _null_if(v, arg, ctx):
    """{null_if: ['N/A', 'Unknown']} - treat placeholder values as blank."""
    values = arg if isinstance(arg, list) else [arg]
    return None if str(v).strip().lower() in {str(x).lower() for x in values} else v


@register("default")
def _default(v, arg, ctx):
    """{default: 'x'} - use the value when blank (applied mid-chain, unlike field-level default)."""
    return arg if v is None or v == "" else v


# --------------------------------------------------------------------------- combining columns

@register("concat")
def _concat(v, arg, ctx):
    """{concat: {separator: ', '}} - join several source columns, skipping blanks."""
    sep = arg if isinstance(arg, str) else _opt(arg).get("separator", " ")
    values = v if isinstance(v, list) else [v]
    parts = [str(x).strip() for x in values if x is not None and str(x).strip()]
    return sep.join(parts) if parts else None


@register("coalesce")
def _coalesce(v, arg, ctx):
    """First non-blank value among the source columns."""
    values = v if isinstance(v, list) else [v]
    for x in values:
        if x is not None and str(x).strip():
            return x
    return None


class _RowView(dict):
    def __missing__(self, key):
        return dict.get(self, key.lower()) or ""


@register("template")
def _template(v, arg, ctx):
    """{template: '{FirstName} {LastName}'} - build a value from any source columns."""
    result = re.sub(r"\s+", " ", str(arg).format_map(_RowView(ctx["row"]))).strip()
    return result or None


# --------------------------------------------------------------------------- ids, booleans, numbers

_TRUE = {"true", "1", "yes", "y", "t", "x", "checked", "on"}
_FALSE = {"false", "0", "no", "n", "f", "unchecked", "off"}


@register("boolean", elementwise=True)
def _boolean(v, arg, ctx):
    """Yes/No, Y/N, 1/0, checked ... -> true/false."""
    opts = _opt(arg)
    true_vals = {str(x).lower() for x in opts.get("true_values", _TRUE)}
    false_vals = {str(x).lower() for x in opts.get("false_values", _FALSE)}
    s = str(v).strip().lower()
    if s in true_vals:
        return True
    if s in false_vals:
        return False
    raise TransformError(f"cannot interpret {v!r} as boolean")


@register("number", elementwise=True)
def _number(v, arg, ctx):
    """{number: {decimals: 2, decimal_separator: '.'}} - strips currency symbols/thousand separators."""
    opts = {"decimals": arg} if isinstance(arg, int) else _opt(arg)
    s = str(v).strip()
    if opts.get("decimal_separator") == ",":
        s = s.replace(".", "").replace(",", ".")
    negative = s.startswith("(") and s.endswith(")")  # accounting format (1,234.00)
    s = re.sub(r"[^\d.+-]", "", s)
    try:
        d = Decimal(s)
    except InvalidOperation:
        raise TransformError(f"{v!r} is not a number") from None
    if negative:
        d = -d
    decimals = opts.get("decimals")
    if decimals is not None:
        d = d.quantize(Decimal(1).scaleb(-int(decimals)), rounding=ROUND_HALF_UP)
    if d == d.to_integral_value() and not decimals:
        return int(d)
    return float(d)


@register("integer", elementwise=True)
def _integer(v, arg, ctx):
    return int(_number(v, {"decimals": 0}, ctx))


# --------------------------------------------------------------------------- dates

DEFAULT_DATE_FORMATS = ["%Y-%m-%d", "%m/%d/%Y", "%Y-%m-%d %H:%M:%S", "%m/%d/%Y %H:%M"]


def _parse_dt(value: str, formats: list[str]) -> datetime:
    s = str(value).strip()
    iso = re.sub(r"([+-]\d{2})(\d{2})$", r"\1:\2", s.replace("Z", "+00:00"))
    try:
        return datetime.fromisoformat(iso)
    except ValueError:
        pass
    for fmt in formats:
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            continue
    raise TransformError(f"cannot parse date {value!r} (formats tried: ISO-8601, {formats})")


@register("date", elementwise=True)
def _date(v, arg, ctx):
    """Reformat a date or date-time as a date. Default output is YYYY-MM-DD."""
    opts = _opt(arg)
    formats = opts.get("input_formats") or ctx.get("date_input_formats") or DEFAULT_DATE_FORMATS
    return _parse_dt(v, formats).strftime(opts.get("output_format", "%Y-%m-%d"))


@register("datetime", elementwise=True)
def _datetime(v, arg, ctx):
    """Convert a date-time between formats and time zones. Default output is UTC ISO-8601
    (YYYY-MM-DDTHH:MM:SS.000Z).
    {datetime: {input_formats: ['%d/%m/%Y %H:%M'], assume_timezone: 'America/New_York',
                output_timezone: 'UTC', output_format: '%Y-%m-%d %H:%M:%S'}}
    assume_timezone applies to values that carry no offset; output_timezone defaults to UTC."""
    opts = _opt(arg)
    formats = opts.get("input_formats") or ctx.get("date_input_formats") or DEFAULT_DATE_FORMATS
    dt = _parse_dt(v, formats)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=_zone(opts.get("assume_timezone", "UTC")))
    dt = dt.astimezone(_zone(opts.get("output_timezone", "UTC")))
    fmt = opts.get("output_format")
    if fmt:
        return dt.strftime(fmt)
    if dt.utcoffset() == timedelta(0):
        return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"
    return dt.isoformat(timespec="milliseconds")


def _zone(name: str):
    if not name or str(name).upper() == "UTC" or ZoneInfo is None:
        return timezone.utc
    try:
        return ZoneInfo(str(name))
    except Exception:
        raise TransformError(f"unknown time zone {name!r} (use names like 'Europe/Berlin' or 'America/New_York')") from None


# --------------------------------------------------------------------------- split / substring

@register("split", elementwise=True)
def _split(v, arg, ctx):
    """Take one part of a delimited value, e.g. 'Smith, John' -> 'John'.
    {split: {delimiter: ',', part: 2}}   part is 1-based; negative counts from the end (-1 = last).
    Options: max_parts (split at most N-1 times), trim (default true), on_missing: null | error | keep."""
    opts = _opt(arg)
    delim = opts.get("delimiter", " ")
    if delim == "":
        raise TransformError("delimiter must not be empty")
    part = int(opts.get("part", 1))
    if part == 0:
        raise TransformError("part is 1-based (1 = first part, -1 = last part)")
    maxsplit = int(opts["max_parts"]) - 1 if opts.get("max_parts") else -1
    pieces = str(v).split(delim, maxsplit)
    if opts.get("trim", True):
        pieces = [p.strip() for p in pieces]
    index = part - 1 if part > 0 else part
    try:
        return pieces[index] or None
    except IndexError:
        mode = opts.get("on_missing", "null")
        if mode == "error":
            raise TransformError(f"{v!r} has no part {part} when split on {delim!r}") from None
        return str(v) if mode == "keep" else None


@register("substring", elementwise=True)
def _substring(v, arg, ctx):
    """Cut characters by position. {substring: {start: 1, length: 3}}  start is 1-based
    (negative counts from the end); omit length to keep everything after start."""
    opts = _opt(arg)
    text = str(v)
    start = int(opts.get("start", 1))
    begin = start - 1 if start > 0 else max(len(text) + start, 0)
    length = opts.get("length")
    out = text[begin:] if length in (None, "") else text[begin:begin + int(length)]
    return out or None


# --------------------------------------------------------------------------- picklists

class _ValueList:
    """A value-list (LOV) mapping prepared once, so each row costs one or two dict look-ups.

    Resolution order (unchanged): exact key -> case-insensitive key -> ``default`` -> ``passthrough`` -> reject.
    The lower-cased copy of the map is built when the transform chain is compiled, never per row.
    """
    __slots__ = ("exact", "folded", "has_default", "default", "passthrough")

    def __init__(self, opts: dict):
        mapping = opts.get("map") or {}
        self.exact = dict(mapping)
        # later keys win on a case clash, exactly as the old per-call dict comprehension did
        self.folded = ({str(k).lower(): val for k, val in mapping.items()}
                       if opts.get("case_insensitive", True) else {})
        self.has_default = "default" in opts
        self.default = opts.get("default")
        self.passthrough = bool(opts.get("passthrough"))

    def lookup(self, key: str) -> Any:
        try:
            return self.exact[key]
        except KeyError:
            pass
        if self.folded:
            try:
                return self.folded[key.lower()]
            except KeyError:
                pass
        if self.has_default:
            return self.default
        if self.passthrough:
            return key
        raise TransformError(f"value {key!r} has no mapping (add it to the map or set a default)")


def _value_list(arg: Any) -> "_ValueList":
    """The prepared list for a transform argument. ``compile_chain`` swaps the argument for a prepared
    list up front; direct calls with a plain dict (tests, custom code) still work."""
    return arg if isinstance(arg, _ValueList) else _ValueList(_opt(arg))


def _map_value(key: str, opts: dict) -> Any:       # kept for custom transforms that imported it
    return _ValueList(opts).lookup(key)


@register("picklist", elementwise=True)
def _picklist(v, arg, ctx):
    """{picklist: {map: {'Source Label': 'target_value'}, default: 'other'}}
    Without default/passthrough, unmapped values reject the record - usually what you want."""
    return _value_list(arg).lookup(str(v).strip())


REGISTRY["value_map"] = REGISTRY["picklist"]  # same behaviour for non-picklist lookups


class _PreparedMulti:
    """multi_picklist options plus their prepared value list (built once per chain)."""
    __slots__ = ("opts", "lov")

    def __init__(self, opts: dict):
        self.opts = opts
        self.lov = _ValueList(opts) if opts.get("map") or "default" in opts else None


@register("multi_picklist")
def _multi_picklist(v, arg, ctx):
    """Multi-select text ('A;B;C') -> multi-value list ('a,b,c'), mapping each part. Separators are configurable."""
    if v is None:
        return None
    opts = arg.opts if isinstance(arg, _PreparedMulti) else _opt(arg)
    lov = arg.lov if isinstance(arg, _PreparedMulti) else (_ValueList(opts) if opts.get("map") or "default" in opts else None)
    parts = [p.strip() for p in str(v).split(opts.get("separator", ";")) if p.strip()]
    mapped: list[str] = []
    for part in parts:
        value = lov.lookup(part) if lov is not None else part
        if value and value not in mapped:
            mapped.append(value)
    return opts.get("output_separator", ",").join(mapped) or None


# --------------------------------------------------------------------------- contact data

_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]{2,}$")


@register("email", elementwise=True)
def _email(v, arg, ctx):
    """Lower-case and validate. {email: {on_invalid: 'null'}} blanks bad values instead of rejecting."""
    s = str(v).strip().lower()
    if _EMAIL_RE.match(s):
        return s
    if _opt(arg).get("on_invalid") == "null":
        return None
    raise TransformError(f"invalid email address {v!r}")


@register("phone", elementwise=True)
def _phone(v, arg, ctx):
    """Keep digits and a leading '+'; strips extensions like 'x123' unless keep_extension."""
    opts = _opt(arg)
    s = str(v).strip()
    ext = ""
    match = re.search(r"\s*(?:x|ext\.?)\s*(\d+)$", s, flags=re.IGNORECASE)
    if match:
        ext = f" x{match.group(1)}" if opts.get("keep_extension") else ""
        s = s[: match.start()]
    digits = ("+" if s.startswith("+") else "") + re.sub(r"\D", "", s)
    if len(digits.lstrip("+")) < int(opts.get("min_digits", 7)):
        if opts.get("on_invalid") == "null":
            return None
        raise TransformError(f"phone number {v!r} has too few digits")
    return digits + ext


# Additional transforms (text clean-up, maths, date maths, conditions, file look-ups, formulas)
from . import transforms_extra  # noqa: E402,F401
