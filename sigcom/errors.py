"""Exceptions shared by every Sigcom module."""
from __future__ import annotations

from typing import Optional


class ConfigError(Exception):
    """Invalid settings, connection or mapping configuration."""


class ConnectorError(Exception):
    """A source/target system call failed (auth, network, API error)."""

    def __init__(self, message: str, errors: Optional[list] = None, status: Optional[int] = None):
        super().__init__(message)
        self.errors = errors or []
        self.status = status


def format_errors(errors: Optional[list]) -> str:
    return " | ".join(f"{e.get('type', 'ERROR')}: {e.get('message', '')}" for e in errors or [])
