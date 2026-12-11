"""Cross-reference store: source record ID -> target record ID, per object mapping.

Used to resolve lookups (e.g. Contact.AccountId -> the migrated account), to resume interrupted
loads (--resume) and as an audit trail of what was migrated.
"""
from __future__ import annotations

import csv
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, Optional

_SCHEMA = """
CREATE TABLE IF NOT EXISTS id_xref (
    object_name TEXT NOT NULL,
    source_id   TEXT NOT NULL,
    target_id   TEXT NOT NULL,
    run_id      TEXT,
    loaded_at   TEXT,
    PRIMARY KEY (object_name, source_id)
);
CREATE INDEX IF NOT EXISTS ix_xref_target ON id_xref(object_name, target_id);
"""


class XrefStore:
    def __init__(self, path: str | Path):
        if str(path) != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(path))
        self.conn.executescript(_SCHEMA)
        self._cache: dict[str, dict[str, str]] = {}

    @classmethod
    def in_memory_copy(cls, path: str | Path) -> "XrefStore":
        """Dry runs work on a throw-away copy so they never touch the real store,
        while still resolving lookups to objects migrated in earlier live runs."""
        store = cls(":memory:")
        if Path(path).is_file():
            source = sqlite3.connect(str(path))
            source.backup(store.conn)
            source.close()
        return store

    def _map(self, object_name: str) -> dict[str, str]:
        if object_name not in self._cache:
            rows = self.conn.execute(
                "SELECT source_id, target_id FROM id_xref WHERE object_name = ?", (object_name,))
            self._cache[object_name] = dict(rows.fetchall())
        return self._cache[object_name]

    def get(self, object_name: str, source_id: Optional[str]) -> Optional[str]:
        return self._map(object_name).get(source_id) if source_id else None

    def put_many(self, object_name: str, pairs: Iterable[tuple[str, str]], run_id: str) -> None:
        now = datetime.now(timezone.utc).isoformat(timespec="seconds")
        rows = [(object_name, s, t, run_id, now) for s, t in pairs if s and t]
        if not rows:
            return
        self.conn.executemany(
            "INSERT OR REPLACE INTO id_xref (object_name, source_id, target_id, run_id, loaded_at) "
            "VALUES (?, ?, ?, ?, ?)", rows)
        self.conn.commit()
        cache = self._map(object_name)
        cache.update({s: t for _, s, t, _, _ in rows})

    def count(self, object_name: str) -> int:
        return len(self._map(object_name))

    def export_csv(self, path: str | Path) -> int:
        rows = self.conn.execute(
            "SELECT object_name, source_id, target_id, run_id, loaded_at FROM id_xref "
            "ORDER BY object_name, loaded_at").fetchall()
        with open(path, "w", newline="", encoding="utf-8") as fh:
            writer = csv.writer(fh)
            writer.writerow(["object_name", "source_id", "target_id", "run_id", "loaded_at"])
            writer.writerows(rows)
        return len(rows)

    def close(self) -> None:
        self.conn.close()
