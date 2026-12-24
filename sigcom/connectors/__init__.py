"""Connector registry. Importing this package registers every built-in connector.

Add your own system:

    from sigcom.connectors import register_connector, TargetConnector, param

    @register_connector
    class MyCrm(TargetConnector):
        type, label, kinds = "my_crm", "My CRM", ("target",)
        params = [param("base_url", "Base URL", required=True)]
        ...

and list the module under ``run.custom_connector_modules`` in config/sigcom.yaml.
"""
from __future__ import annotations

from ..errors import ConfigError
from .base import Connector, SourceConnector, SourceReader, TargetConnector, param  # noqa: F401

CONNECTOR_TYPES: dict[str, type[Connector]] = {}


def register_connector(cls: type[Connector]) -> type[Connector]:
    if not cls.type:
        raise ValueError(f"{cls.__name__} must define a 'type'")
    CONNECTOR_TYPES[cls.type] = cls
    return cls


def build_connector(name: str, type_: str, config: dict) -> Connector:
    try:
        cls = CONNECTOR_TYPES[type_]
    except KeyError:
        raise ConfigError(f"connection '{name}': unknown type '{type_}'. "
                          f"Available: {sorted(CONNECTOR_TYPES)}") from None
    return cls(name, config)


def connector_catalog() -> list[dict]:
    """Serialisable description of every connector type (for the UI)."""
    return [{"type": c.type, "label": c.label, "description": c.description,
             "kinds": list(c.kinds), "params": c.params,
             "category": getattr(c, "category", "other"), "hidden": bool(getattr(c, "hidden", False))}
            for c in sorted(CONNECTOR_TYPES.values(), key=lambda c: c.label)]


from . import cloud_storage, csv_files, flat_file, rest, salesforce, sftp, sql, vault  # noqa: E402,F401  (register built-ins)
