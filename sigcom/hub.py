"""Builds connectors from settings and resolves which one a mapping uses."""
from __future__ import annotations

import importlib
import logging
from typing import Optional

from .config import ObjectMapping, Settings
from .connectors import Connector, SourceConnector, TargetConnector, build_connector
from .errors import ConfigError

log = logging.getLogger(__name__)


def load_plugins(settings: Settings) -> None:
    """Import user modules that register custom connectors."""
    for module in settings.run.custom_connector_modules:
        importlib.import_module(module)


class ConnectionHub:
    def __init__(self, settings: Settings, target_override: Optional[TargetConnector] = None):
        self.settings = settings
        self._cache: dict[str, Connector] = {}
        self._target_override = target_override  # tests / embedding: use this target for every mapping

    def get(self, name: str) -> Connector:
        if name not in self._cache:
            cfg = self.settings.connections.get(name)
            if cfg is None:
                raise ConfigError(f"Unknown connection '{name}'. Defined: {sorted(self.settings.connections)}")
            self._cache[name] = build_connector(name, cfg.type, cfg.params)
        return self._cache[name]

    def source_name(self, obj: ObjectMapping) -> str:
        name = obj.source_connection or self.settings.default_source
        if not name:
            raise ConfigError(f"[{obj.name}] no source connection: set source_connection in the mapping "
                              f"or defaults.source in the settings")
        return name

    def target_name(self, obj: ObjectMapping) -> str:
        return obj.target_connection or self.settings.default_target

    def source_for(self, obj: ObjectMapping) -> SourceConnector:
        conn = self.get(self.source_name(obj))
        if "source" not in conn.kinds:
            raise ConfigError(f"[{obj.name}] connection '{conn.name}' ({conn.type}) cannot be used as a source")
        return conn  # type: ignore[return-value]

    def target_for(self, obj: ObjectMapping) -> TargetConnector:
        if self._target_override is not None:
            self._target_override.file_hub = self
            return self._target_override
        name = self.target_name(obj)
        if not name:
            raise ConfigError(f"[{obj.name}] no target connection: set target_connection in the mapping "
                              f"or defaults.target in the settings")
        conn = self.get(name)
        if "target" not in conn.kinds:
            raise ConfigError(f"[{obj.name}] connection '{conn.name}' ({conn.type}) cannot be used as a target")
        if obj.operation not in conn.operations:  # type: ignore[attr-defined]
            raise ConfigError(f"[{obj.name}] target '{conn.name}' does not support operation '{obj.operation}'")
        conn.file_hub = self  # type: ignore[attr-defined]
        return conn  # type: ignore[return-value]

    def close(self) -> None:
        for conn in self._cache.values():
            try:
                conn.close()
            except Exception:  # never mask the real result
                log.debug("error closing %s", conn.name, exc_info=True)
        self._cache.clear()
