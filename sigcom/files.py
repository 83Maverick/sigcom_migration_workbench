"""Document / attachment loads: reading the files themselves.

A file migration is a normal load whose records carry a *file reference* (a path or key) instead of the file's
bytes. The target connector turns the reference into an upload at write time, one file at a time, so nothing
large ever sits in the staging database or the batch spool:

    source files (S3 / Azure / GCS / SFTP / folder)  --fetch-->  temp file  --upload-->  Salesforce / Vault

Any connector that can hold files implements ``fetch_file(key, dest)`` (and usually ``list_files()``, which feeds
the ``@files`` listing used to build a manifest without writing a CSV).
"""
from __future__ import annotations

import hashlib
import os
import posixpath
import shutil
import tempfile
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator, Optional

from .errors import ConnectorError


@dataclass
class LocalFile:
    path: Path
    name: str
    size: int
    md5: str


def md5_of(path: Path) -> str:
    h = hashlib.md5()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


@contextmanager
def fetched(conn: Any, key: str, max_mb: Optional[float] = None) -> Iterator[LocalFile]:
    """Download one file from ``conn`` to a temp location, yield it, and always delete it afterwards."""
    key = str(key or "").strip().replace("\\", "/").lstrip("/")
    if not key:
        raise ConnectorError("the file reference is empty")
    if ".." in key.split("/"):
        raise ConnectorError(f"file reference '{key}' is not allowed")
    fetch = getattr(conn, "fetch_file", None)
    if fetch is None:
        raise ConnectorError(f"connection '{conn.name}' ({conn.type}) cannot supply files")
    tmp_dir = Path(tempfile.mkdtemp(prefix="smw-file-"))
    dest = tmp_dir / "content"
    try:
        try:
            fetch(key, dest)
        except FileNotFoundError:
            raise ConnectorError(f"file not found: {key}") from None
        if not dest.is_file():
            raise ConnectorError(f"file not found: {key}")
        size = dest.stat().st_size
        if max_mb and size > float(max_mb) * 1024 * 1024:
            raise ConnectorError(f"{key} is {size / 1048576:.1f} MB, over the {max_mb} MB limit "
                                 f"(raise 'max_file_mb' on the target connection if the system allows it)")
        yield LocalFile(dest, posixpath.basename(key), size, md5_of(dest))
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


def safe_join(root: Path, key: str) -> Path:
    """Resolve ``key`` under ``root`` and refuse anything that escapes it."""
    root = root.resolve()
    path = (root / key).resolve()
    if root != path and root not in path.parents:
        raise ConnectorError(f"file reference '{key}' is outside the folder")
    return path


def copy_file(src: Path, dest: Path) -> None:
    if not src.is_file():
        raise FileNotFoundError(str(src))
    shutil.copyfile(src, dest)
