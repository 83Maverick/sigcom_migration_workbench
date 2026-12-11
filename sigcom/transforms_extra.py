"""More transforms: text clean-up, arithmetic, date maths, conditional rules, file look-ups and a
small, safe formula language.

Everything here is registered into the same registry as the core transforms (see transforms.py),
so it works in YAML, in the transform builder and in ``custom_transform_modules`` alike.
Several transforms (``now``, ``uuid``) generate a value; use them on a field whose ``constant`` is
an empty string.
"""
from __future__ import annotations

import ast
import calendar
import csv
import hashlib
import json
import math
import re
import unicodedata
import uuid
from datetime import datetime, timedelta, timezone
from decimal import ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_UP, Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Callable

from .transforms import DEFAULT_DATE_FORMATS, REGISTRY, TransformError, _opt, _parse_dt, _zone, register

_MAX_TEXT = 100_000


def _blank(v: Any) -> bool:
    return v is None or (isinstance(v, str) and not v.strip())


def _decimal(v: Any) -> Decimal:
    """Tolerant number parsing (currency symbols, thousands separators, accounting negatives)."""
    if isinstance(v, bool):
        raise TransformError(f"{v!r} is not a number")
    if isinstance(v, (int, float, Decimal)):
        return Decimal(str(v))
    parsed = REGISTRY["number"](v, None, {})
    return Decimal(str(parsed))


def _shape(d: Decimal, decimals: Any = None) -> Any:
    """Decimal -> int when whole, otherwise a plain decimal string (no exponent, no float noise)."""
    if decimals not in (None, ""):
        d = d.quantize(Decimal(1).scaleb(-int(decimals)), rounding=ROUND_HALF_UP)
        return format(d, "f")
    if d == d.to_integral_value():
        return int(d)
    return format(d.normalize(), "f")


# =========================================================================== text

@register("pad", elementwise=True)
def _pad(v, arg, ctx):
    """Pad to a fixed width. {pad: {width: 8, char: '0', side: left}} -> '00001234'."""
    o = _opt(arg)
    width, char = int(o.get("width", 0)), (str(o.get("char", " ")) or " ")[:1]
    text = str(v)
    return text.rjust(width, char) if o.get("side", "left") == "left" else text.ljust(width, char)


@register("regex_extract", elementwise=True)
def _regex_extract(v, arg, ctx):
    """Pull out part of the text with a regular expression group.
    {regex_extract: {pattern: 'ORD-(\\d+)', group: 1, on_nomatch: null|error|keep}}"""
    o = _opt(arg)
    if not o.get("pattern"):
        raise TransformError("pattern is required")
    m = re.search(str(o["pattern"]), str(v), re.IGNORECASE if o.get("ignore_case") else 0)
    if not m:
        mode = o.get("on_nomatch", "null")
        if mode == "error":
            raise TransformError(f"{v!r} does not match {o['pattern']!r}")
        return str(v) if mode == "keep" else None
    group = o.get("group", 1 if m.re.groups else 0)
    try:
        return m.group(group) or None
    except (IndexError, re.error):
        raise TransformError(f"the pattern has no group {group!r}") from None


_SETS = {"digits": "0-9", "letters": "A-Za-zÀ-ɏ", "letters_digits": "A-Za-z0-9À-ɏ"}


@register("keep_only", elementwise=True)
def _keep_only(v, arg, ctx):
    """Drop every character that is not in the chosen set.
    {keep_only: {set: digits|letters|letters_digits, also: ' -'}}"""
    o = _opt(arg)
    cls = _SETS.get(o.get("set", "digits"))
    if cls is None:
        raise TransformError(f"unknown set {o.get('set')!r}; use digits, letters or letters_digits")
    out = re.sub(f"[^{cls}{re.escape(str(o.get('also', '')))}]", "", str(v))
    return out or None


@register("remove_chars", elementwise=True)
def _remove_chars(v, arg, ctx):
    """Delete the listed characters. {remove_chars: '-()/ '} (or {chars: '...'})."""
    chars = arg.get("chars", "") if isinstance(arg, dict) else str(arg or "")
    return str(v).translate({ord(c): None for c in chars}) or None


@register("ascii_fold", elementwise=True)
def _ascii_fold(v, arg, ctx):
    """Remove accents: 'Müller José' -> 'Muller Jose'."""
    text = unicodedata.normalize("NFKD", str(v))
    return "".join(c for c in text if not unicodedata.combining(c))


@register("slug", elementwise=True)
def _slug(v, arg, ctx):
    """'Hello, Wörld!' -> 'hello-world' (lower case, accents removed, separators joined by '-')."""
    folded = _ascii_fold(v, None, ctx)
    sep = str(_opt(arg).get("separator", "-"))
    return re.sub(r"[^a-z0-9]+", sep, folded.lower()).strip(sep) or None


@register("mask", elementwise=True)
def _mask(v, arg, ctx):
    """Hide the middle of a value (PII). {mask: {keep_last: 4, keep_first: 0, char: '*'}}"""
    o = _opt(arg)
    text, last, first = str(v), int(o.get("keep_last", 4)), int(o.get("keep_first", 0))
    ch = (str(o.get("char", "*")) or "*")[:1]
    if len(text) <= first + last:
        return ch * len(text)
    return text[:first] + ch * (len(text) - first - last) + (text[-last:] if last else "")


@register("hash", elementwise=True)
def _hash(v, arg, ctx):
    """One-way fingerprint of a value (pseudonymise). {hash: {algorithm: sha256, salt: '..', length: 16}}"""
    o = _opt(arg)
    algo = str(o.get("algorithm", "sha256")).lower()
    if algo not in ("md5", "sha1", "sha256", "sha512"):
        raise TransformError("algorithm must be md5, sha1, sha256 or sha512")
    digest = hashlib.new(algo, (str(o.get("salt", "")) + str(v)).encode("utf-8")).hexdigest()
    return digest[: int(o["length"])] if o.get("length") else digest


@register("json_get", elementwise=True)
def _json_get(v, arg, ctx):
    """Read one value out of JSON text. {json_get: {path: 'address.geo[0].lat', on_missing: null|error}}"""
    o = _opt(arg)
    try:
        cur = json.loads(str(v))
    except ValueError:
        raise TransformError(f"{str(v)[:40]!r} is not valid JSON") from None
    for index, key in re.findall(r"\[(\d+)\]|([^.\[\]]+)", str(o.get("path", ""))):
        if index:
            cur = cur[int(index)] if isinstance(cur, list) and int(index) < len(cur) else None
        else:
            cur = cur.get(key) if isinstance(cur, dict) else None
        if cur is None:
            break
    if cur is None:
        if o.get("on_missing") == "error":
            raise TransformError(f"path {o.get('path')!r} not found in the JSON")
        return None
    if isinstance(cur, bool):
        return "true" if cur else "false"
    return json.dumps(cur) if isinstance(cur, (dict, list)) else str(cur)


# =========================================================================== numbers

_OPS: dict[str, Callable[[Decimal, Decimal], Decimal]] = {
    "add": lambda a, b: a + b, "subtract": lambda a, b: a - b, "multiply": lambda a, b: a * b,
    "divide": lambda a, b: a / b, "modulo": lambda a, b: a % b,
}


@register("math", elementwise=True)
def _math(v, arg, ctx):
    """Arithmetic with a constant or another column.
    {math: {op: add|subtract|multiply|divide|modulo, by: 100}}  or  {by_column: 'quantity'}
    Options: decimals (round result), swap (compute <by> op <value> instead)."""
    o = _opt(arg)
    op = _OPS.get(str(o.get("op", "add")))
    if op is None:
        raise TransformError(f"op must be one of {', '.join(_OPS)}")
    if o.get("by_column"):
        raw = (ctx.get("row") or {}).get(str(o["by_column"]).lower())
        if _blank(raw):
            raise TransformError(f"column {o['by_column']!r} is blank")
    else:
        raw = o.get("by")
        if raw in (None, ""):
            raise TransformError("set 'by' (a number) or 'by_column'")
    a, b = _decimal(v), _decimal(raw)
    if o.get("swap"):
        a, b = b, a
    try:
        return _shape(op(a, b), o.get("decimals"))
    except (InvalidOperation, ZeroDivisionError):
        raise TransformError("division by zero") from None


@register("round", elementwise=True)
def _round(v, arg, ctx):
    """{round: {decimals: 2, mode: half_up|floor|ceil}} (a bare number means decimals)."""
    o = {"decimals": arg} if isinstance(arg, int) else _opt(arg)
    rounding = {"half_up": ROUND_HALF_UP, "floor": ROUND_FLOOR, "ceil": ROUND_CEILING}.get(o.get("mode", "half_up"))
    if rounding is None:
        raise TransformError("mode must be half_up, floor or ceil")
    decimals = int(o.get("decimals", 0))
    d = _decimal(v).quantize(Decimal(1).scaleb(-decimals), rounding=rounding)
    return int(d) if decimals <= 0 else format(d, "f")


# =========================================================================== dates

def _when(v: Any, o: dict, ctx: dict) -> datetime:
    return _parse_dt(v, o.get("input_formats") or ctx.get("date_input_formats") or DEFAULT_DATE_FORMATS)


def _add_months(dt: datetime, n: int) -> datetime:
    total = dt.year * 12 + (dt.month - 1) + n
    year, month = divmod(total, 12)
    return dt.replace(year=year, month=month + 1, day=min(dt.day, calendar.monthrange(year, month + 1)[1]))


@register("date_add", elementwise=True)
def _date_add(v, arg, ctx):
    """Shift a date: {date_add: {days: 30}} / {months: -1} / {years: 1, hours: 2} (negative = earlier)."""
    o = _opt(arg)
    dt = _when(v, o, ctx)
    dt = _add_months(dt, int(o.get("years", 0)) * 12 + int(o.get("months", 0)))
    delta = timedelta(days=float(o.get("days", 0)), hours=float(o.get("hours", 0)),
                      minutes=float(o.get("minutes", 0)), seconds=float(o.get("seconds", 0)))
    dt = dt + delta
    if o.get("output_format"):
        return dt.strftime(o["output_format"])
    timed = dt.hour or dt.minute or dt.second or any(o.get(k) for k in ("hours", "minutes", "seconds"))
    return dt.strftime("%Y-%m-%dT%H:%M:%S" if timed else "%Y-%m-%d")


_PARTS = {
    "year": lambda d: d.year, "month": lambda d: d.month, "day": lambda d: d.day, "hour": lambda d: d.hour,
    "minute": lambda d: d.minute, "quarter": lambda d: (d.month - 1) // 3 + 1, "week": lambda d: d.isocalendar()[1],
    "day_of_year": lambda d: d.timetuple().tm_yday, "weekday_number": lambda d: d.isoweekday(),
    "weekday": lambda d: d.strftime("%A"), "month_name": lambda d: d.strftime("%B"),
}


@register("date_part", elementwise=True)
def _date_part(v, arg, ctx):
    """Take one piece of a date: {date_part: {part: year|month|day|quarter|week|weekday|month_name|...}}"""
    o = arg if isinstance(arg, dict) else {"part": arg}
    fn = _PARTS.get(str(o.get("part", "year")))
    if fn is None:
        raise TransformError(f"part must be one of {', '.join(_PARTS)}")
    return str(fn(_when(v, o, ctx)))


def _naive(dt: datetime) -> datetime:
    return dt.astimezone(timezone.utc).replace(tzinfo=None) if dt.tzinfo else dt


@register("date_diff")
def _date_diff(v, arg, ctx):
    """Whole units between two dates (two source columns: start, end) - or between one date and today
    (an age). {date_diff: {unit: days|hours|minutes|months|years}}. Negative when end is earlier."""
    o = _opt(arg)
    values = v if isinstance(v, list) else [v]
    if len(values) not in (1, 2):
        raise TransformError("use one source column (compared with today) or two (start, end)")
    if _blank(values[0]) or (len(values) == 2 and _blank(values[1])):
        return None
    start = _naive(_when(values[0], o, ctx))
    end = _naive(_when(values[1], o, ctx)) if len(values) == 2 else datetime.now()
    sign = 1
    if end < start:
        start, end, sign = end, start, -1
    unit = str(o.get("unit", "days"))
    seconds = (end - start).total_seconds()
    if unit in ("months", "years"):
        months = (end.year - start.year) * 12 + end.month - start.month
        if (end.day, end.time()) < (start.day, start.time()):
            months -= 1
        return sign * (months // 12 if unit == "years" else months)
    size = {"days": 86400, "hours": 3600, "minutes": 60}.get(unit)
    if size is None:
        raise TransformError("unit must be days, hours, minutes, months or years")
    return sign * int(seconds // size)


@register("now")
def _now(v, arg, ctx):
    """Current date/time (generator - put it on a field with an empty constant).
    {now: {format: '%Y-%m-%d %H:%M:%S', timezone: 'Europe/Berlin'}}"""
    o = _opt(arg)
    return datetime.now(_zone(o.get("timezone", "UTC"))).strftime(o.get("format", "%Y-%m-%dT%H:%M:%S"))


@register("uuid")
def _uuid(v, arg, ctx):
    """A new random identifier per record (generator - use with an empty constant)."""
    return str(uuid.uuid4())


# =========================================================================== conditions

def _num_or_text(x: Any) -> Any:
    try:
        return float(str(x).replace(",", "").strip())
    except ValueError:
        return str(x).strip().lower()


def _test(cond: dict, value: Any, row: dict) -> bool:
    if "all" in cond:
        return all(_test(c, value, row) for c in cond["all"])
    if "any" in cond:
        return any(_test(c, value, row) for c in cond["any"])
    col = cond.get("column") or cond.get("field")
    subject = row.get(str(col).lower()) if col else value
    op, operand = str(cond.get("op", "equals")), cond.get("value")
    blank = _blank(subject)
    if op == "is_blank":
        return blank
    if op == "not_blank":
        return not blank
    text = "" if subject is None else str(subject).strip()
    cs = bool(cond.get("case_sensitive"))
    norm = (lambda s: str(s).strip()) if cs else (lambda s: str(s).strip().lower())
    left = norm(text)
    if op in ("in", "not_in"):
        items = operand if isinstance(operand, list) else [operand]
        return (left in {norm(i) for i in items}) == (op == "in")
    if op == "regex":
        return re.search(str(operand), text, 0 if cs else re.IGNORECASE) is not None
    if op in ("gt", "gte", "lt", "lte"):
        a, b = _num_or_text(text), _num_or_text(operand)
        if type(a) is not type(b):
            return False
        return {"gt": a > b, "gte": a >= b, "lt": a < b, "lte": a <= b}[op]
    right = norm(operand if operand is not None else "")
    checks = {"equals": left == right, "not_equals": left != right, "contains": right in left, "not_contains": right not in left,
              "starts_with": left.startswith(right), "ends_with": left.endswith(right)}
    if op not in checks:
        raise TransformError(f"unknown condition operator {op!r}")
    return checks[op]


_KEEP = object()


def _branch(spec: dict, key: str, value: Any, row: dict, default: Any = _KEEP) -> Any:
    if f"{key}_column" in spec:
        out = row.get(str(spec[f"{key}_column"]).lower())
        return None if _blank(out) else out
    if key in spec:
        return spec[key]
    return value if default is _KEEP else default


@register("conditional")
def _conditional(v, arg, ctx):
    """First matching rule wins. If nothing matches the value is kept unless 'else' is given.
    {conditional: {rules: [{when: {column: country, op: equals, value: DE}, then: 'Germany'},
                           {when: {op: in, value: [US, USA]}, then: 'United States'}],
                   else: 'Other'}}
    A 'when' tests the current value unless it names a column; combine with all: [...] / any: [...];
    'then_column' / 'else_column' copy another column. Operators: equals, not_equals, in, not_in,
    contains, not_contains, starts_with, ends_with, regex, is_blank, not_blank, gt, gte, lt, lte."""
    o = _opt(arg)
    if isinstance(v, list):
        raise TransformError("conditional works on one source column; combine columns first")
    row = ctx.get("row") or {}
    for rule in o.get("rules") or []:
        if _test(rule.get("when") or {}, v, row):
            return _branch(rule, "then", v, row)
    return _branch(o, "else", v, row)


# =========================================================================== look-up file

_FILES: dict[tuple, dict[str, str]] = {}


def _table(o: dict) -> dict[str, str]:
    raw = str(o.get("path") or "").strip().strip("\"'")
    if not raw:
        raise TransformError("path to the look-up CSV file is required")
    path = Path(raw).expanduser()
    try:
        stamp = path.stat().st_mtime
    except OSError:
        raise TransformError(f"look-up file not found: {path}") from None
    key = (str(path.resolve()), stamp, str(o.get("key_column", "")), str(o.get("value_column", "")), str(o.get("delimiter", ",")))
    if key not in _FILES:
        with path.open("r", encoding=str(o.get("encoding", "utf-8-sig")), newline="") as fh:
            reader = csv.DictReader(fh, delimiter=str(o.get("delimiter", ",")))
            names = {(h or "").strip().lower(): h for h in (reader.fieldnames or [])}
            kc, vc = (names.get(str(o.get(k, "")).strip().lower()) for k in ("key_column", "value_column"))
            if kc is None or vc is None:
                raise TransformError(f"{path.name} needs the columns {o.get('key_column')!r} and {o.get('value_column')!r}; found {list(names)}")
            _FILES[key] = {str(r[kc]).strip().lower(): str(r[vc]).strip() for r in reader if r.get(kc) not in (None, "")}
    return _FILES[key]


@register("lookup_file", elementwise=True)
def _lookup_file(v, arg, ctx):
    """Translate values with a two-column CSV file kept outside the mapping (shared code lists).
    {lookup_file: {path: 'maps/countries.csv', key_column: code, value_column: name,
                   on_missing: error|null|keep|default, default: 'Unknown'}}"""
    o = _opt(arg)
    hit = _table(o).get(str(v).strip().lower())
    if hit is not None:
        return hit or None
    mode = o.get("on_missing", "error")
    if mode == "null":
        return None
    if mode == "keep":
        return v
    if mode == "default":
        return o.get("default")
    raise TransformError(f"value {v!r} is not in {Path(str(o.get('path'))).name}")


# =========================================================================== formulas

def _num(x: Any) -> float:
    if isinstance(x, bool):
        raise TransformError("true/false used as a number")
    if isinstance(x, (int, float)):
        return x
    if _blank(x):
        raise TransformError("a blank value was used in a calculation (wrap it: if_else(is_blank(x), 0, num(x)))")
    return float(_decimal(x))


def _text(x: Any) -> str:
    if x is None:
        return ""
    if isinstance(x, float) and x.is_integer():
        return str(int(x))
    return str(x)


def _int_or(x: float) -> Any:
    return int(x) if isinstance(x, float) and x.is_integer() and abs(x) < 1e15 else x


def _round_half_up(x: Any, d: Any = 0) -> Any:
    q = Decimal(1).scaleb(-int(d))
    out = Decimal(str(_num(x))).quantize(q, rounding=ROUND_HALF_UP)
    return int(out) if int(d) <= 0 else float(out)


def _limit(s: str) -> str:
    if len(s) > _MAX_TEXT:
        raise TransformError("the formula produced too much text")
    return s


FUNCTIONS: dict[str, Callable[..., Any]] = {
    "upper": lambda s: _text(s).upper(), "lower": lambda s: _text(s).lower(), "trim": lambda s: _text(s).strip(),
    "title": lambda s: _text(s).title(), "length": lambda s: len(_text(s)), "len": lambda s: len(_text(s)),
    "left": lambda s, n: _text(s)[: int(n)], "right": lambda s, n: _text(s)[-int(n):] if int(n) > 0 else "",
    "substr": lambda s, start, n=None: (lambda t, b: t[b:] if n is None else t[b:b + int(n)])(_text(s), max(int(start) - 1, 0)),
    "replace": lambda s, a, b: _limit(_text(s).replace(_text(a), _text(b))),
    "contains": lambda s, p: _text(p).lower() in _text(s).lower(),
    "startswith": lambda s, p: _text(s).lower().startswith(_text(p).lower()),
    "endswith": lambda s, p: _text(s).lower().endswith(_text(p).lower()),
    "concat": lambda *a: _limit("".join(_text(x) for x in a)),
    "coalesce": lambda *a: next((x for x in a if not _blank(x)), None),
    "if_else": lambda c, a, b: a if c else b, "is_blank": _blank,
    "num": lambda x: _int_or(_num(x)), "text": _text,
    "round": _round_half_up, "floor": lambda x: math.floor(_num(x)), "ceil": lambda x: math.ceil(_num(x)),
    "abs": lambda x: _int_or(abs(_num(x))), "min": lambda *a: min(_num(x) for x in a), "max": lambda *a: max(_num(x) for x in a),
    "digits": lambda s: re.sub(r"\D", "", _text(s)),
    "pad_left": lambda s, w, c=" ": _limit(_text(s).rjust(int(w), (_text(c) or " ")[:1])),
    "pad_right": lambda s, w, c=" ": _limit(_text(s).ljust(int(w), (_text(c) or " ")[:1])),
    "split_part": lambda s, d, n: (lambda p, i: p[i].strip() if 0 <= i < len(p) else None)(_text(s).split(_text(d)), int(n) - 1),
    "regex_match": lambda s, p: re.search(_text(p), _text(s)) is not None,
    "today": lambda fmt="%Y-%m-%d": datetime.now().strftime(_text(fmt)),
}

_BINOPS = {ast.Add: "+", ast.Sub: "-", ast.Mult: "*", ast.Div: "/", ast.FloorDiv: "//", ast.Mod: "%"}
_COMPARE = {ast.Eq: lambda a, b: a == b, ast.NotEq: lambda a, b: a != b, ast.Lt: lambda a, b: a < b, ast.LtE: lambda a, b: a <= b,
            ast.Gt: lambda a, b: a > b, ast.GtE: lambda a, b: a >= b, ast.In: lambda a, b: a in b, ast.NotIn: lambda a, b: a not in b}
_TREES: dict[str, ast.AST] = {}


class _Formula:
    """Evaluates a whitelisted subset of Python expressions. No attribute access, no imports, no
    arbitrary calls: only the functions in FUNCTIONS, the current ``value`` and the row's columns."""

    def __init__(self, value: Any, row: dict):
        self.value, self.row = value, row

    def name(self, ident: str) -> Any:
        if ident == "value":
            return self.value
        key = ident.lower()
        if key in self.row:
            return self.row[key]
        raise TransformError(f"unknown column {ident!r} (columns with spaces: use col('Name'))")

    def arith(self, op: str, a: Any, b: Any) -> Any:
        if op == "+" and not isinstance(a, (int, float)) and not isinstance(b, (int, float)):
            return _limit(_text(a) + _text(b))
        x, y = _num(a), _num(b)
        try:
            out = {"+": lambda: x + y, "-": lambda: x - y, "*": lambda: x * y, "/": lambda: x / y, "//": lambda: x // y, "%": lambda: x % y}[op]()
        except ZeroDivisionError:
            raise TransformError("division by zero") from None
        return _int_or(out)

    def run(self, node: ast.AST) -> Any:
        if isinstance(node, ast.Expression):
            return self.run(node.body)
        if isinstance(node, ast.Constant):
            return node.value
        if isinstance(node, ast.Name):
            return self.name(node.id)
        if isinstance(node, ast.BoolOp):
            results = [self.run(v) for v in node.values]
            return all(results) if isinstance(node.op, ast.And) else any(results)
        if isinstance(node, ast.UnaryOp):
            v = self.run(node.operand)
            if isinstance(node.op, ast.Not):
                return not v
            return _int_or(-_num(v) if isinstance(node.op, ast.USub) else _num(v))
        if isinstance(node, ast.BinOp) and type(node.op) in _BINOPS:
            return self.arith(_BINOPS[type(node.op)], self.run(node.left), self.run(node.right))
        if isinstance(node, ast.Compare):
            left = self.run(node.left)
            for op, comp in zip(node.ops, node.comparators):
                right = self.run(comp)
                if type(op) not in _COMPARE:
                    break
                if isinstance(op, (ast.In, ast.NotIn)):          # case-insensitive membership / substring
                    a = _text(left).strip().lower()
                    b = [_text(x).strip().lower() for x in right] if isinstance(right, list) else _text(right).lower()
                    ok = _COMPARE[type(op)](a, b)
                elif isinstance(left, str) or isinstance(right, str):
                    a, b = _text(left), _text(right)
                    if isinstance(op, (ast.Eq, ast.NotEq)):
                        a, b = a.strip().lower(), b.strip().lower()
                    ok = _COMPARE[type(op)](a, b)
                else:
                    ok = _COMPARE[type(op)](left, right)
                if not ok:
                    return False
                left = right
            else:
                return True
            raise TransformError("comparison not allowed in a formula")
        if isinstance(node, ast.IfExp):
            return self.run(node.body) if self.run(node.test) else self.run(node.orelse)
        if isinstance(node, (ast.List, ast.Tuple)):
            return [self.run(e) for e in node.elts]
        if isinstance(node, ast.Subscript):
            target, sl = _text(self.run(node.value)), node.slice
            if isinstance(sl, ast.Slice):
                part = lambda n: None if n is None else int(self.run(n))   # noqa: E731
                return target[part(sl.lower):part(sl.upper)]
            idx = int(self.run(sl))
            return target[idx] if -len(target) <= idx < len(target) else ""
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and not node.keywords:
            if node.func.id == "col":
                if len(node.args) != 1:
                    raise TransformError("col() takes one column name")
                return self.name(_text(self.run(node.args[0])))
            fn = FUNCTIONS.get(node.func.id)
            if fn is None:
                raise TransformError(f"unknown function {node.func.id!r}. Available: {', '.join(sorted(FUNCTIONS))}, col")
            try:
                return fn(*[self.run(a) for a in node.args])
            except TypeError:
                raise TransformError(f"wrong number of arguments for {node.func.id}()") from None
        raise TransformError(f"{type(node).__name__} is not allowed in a formula")


def _parse_formula(text: str) -> ast.AST:
    if text not in _TREES:
        if len(text) > 1000:
            raise TransformError("formula is too long (1000 characters max)")
        try:
            tree = ast.parse(text.strip(), mode="eval")
        except SyntaxError as exc:
            raise TransformError(f"formula syntax error: {exc.msg}") from None
        if sum(1 for _ in ast.walk(tree)) > 250:
            raise TransformError("formula is too complex")
        _TREES[text] = tree
    return _TREES[text]


@register("expression")
def _expression(v, arg, ctx):
    """Compute the value from a formula. {expression: "upper(left(first_name, 1)) + '. ' + last_name"}
    Names are the row's columns (case-insensitive) and 'value' (the current value). Numbers coming from
    text need num(): num(price) * 1.2. Functions: see FUNCTIONS."""
    text = arg.get("formula") if isinstance(arg, dict) else arg
    if not text or not str(text).strip():
        raise TransformError("formula is empty")
    out = _Formula(v, ctx.get("row") or {}).run(_parse_formula(str(text)))
    if isinstance(out, float):
        out = _int_or(out)
    return None if out == "" else out
