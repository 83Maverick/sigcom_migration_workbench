"""Helpers for "only rows changed since the last extract".

A watermark is a source column (a modified-at timestamp, or an increasing number). Values are compared
as UTC timestamps when they parse as dates, as numbers when they are numeric, and as text otherwise.
"""
from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Any, Optional

_OFFSET = re.compile(r"([+-]\d{2})(\d{2})$")


def parse_timestamp(value: Any) -> Optional[datetime]:
    text = str(value).strip()
    if not text or not re.match(r"^\d{4}-\d{2}-\d{2}", text):
        return None
    text = text.replace("Z", "+00:00").replace(" ", "T", 1)
    text = _OFFSET.sub(r"\1:\2", text)          # +0000 -> +00:00
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def sort_key(value: Any) -> tuple:
    """Orders mixed watermark values: timestamps, then numbers, then text."""
    dt = parse_timestamp(value)
    if dt is not None:
        return (0, dt.timestamp(), "")
    try:
        return (1, float(str(value).strip()), "")
    except ValueError:
        return (2, 0.0, str(value))


def is_newer(value: Any, since: Any) -> bool:
    """True when ``value`` is after the watermark (blank values count as changed, to be safe)."""
    if value is None or str(value).strip() == "":
        return True
    return sort_key(value) > sort_key(since)


def soql_literal(since: Any) -> str:
    dt = parse_timestamp(since)
    if dt is not None:
        return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"
    try:
        float(str(since).strip())
        return str(since).strip()
    except ValueError:
        return "'" + str(since).replace("\\", "\\\\").replace("'", "\\'") + "'"
