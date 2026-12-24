"""SFTP / file-server connector (source): manifests and the document files for attachment loads.

Reads CSV manifests (``.csv .tsv .txt``) from a folder on an SFTP server and supplies the files themselves
to document / attachment loads (``@files`` lists every file under the folder). Needs ``pip install paramiko``.
"""
from __future__ import annotations

import os
import posixpath
import stat
import tempfile
import threading
from pathlib import Path
from typing import Any, Optional

from ..errors import ConnectorError
from . import register_connector
from .base import FILES_HEADERS, FILES_OBJECT, FilesReader, SourceConnector, SourceReader, param
from .cloud_storage import TempCsvReader

MANIFEST_EXT = (".csv", ".tsv", ".txt")


@register_connector
class SftpConnector(SourceConnector):
    type = "sftp"
    label = "SFTP / File Server"
    category = "files"
    description = "Files on an SFTP server: CSV manifests and the documents to load. Needs: pip install paramiko"
    kinds = ("source",)
    params = [
        param("host", "Host", required=True),
        param("port", "Port", "number", default=22),
        param("username", "Username", required=True),
        param("password", "Password", "password", help="Or use a private key below"),
        param("private_key_path", "Private Key File", help="Path to an OpenSSH/PEM key on this machine (optional)"),
        param("folder", "Folder", default="/", help="Base folder; every path is relative to it"),
        param("delimiter", "CSV Delimiter", default=","),
        param("encoding", "CSV Encoding", default="utf-8-sig"),
    ]

    def __init__(self, name: str, config: dict):
        super().__init__(name, config)
        self._lock = threading.RLock()
        self._ssh = None
        self._sftp = None

    # ------------------------------------------------------------------ connection
    def _client(self):
        with self._lock:
            if self._sftp is not None:
                try:
                    self._sftp.listdir(".")
                    return self._sftp
                except Exception:
                    self.close()
            try:
                import paramiko
            except ImportError:
                raise ConnectorError("The SFTP connector needs paramiko: pip install paramiko") from None
            ssh = paramiko.SSHClient()
            ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            try:
                key = str(self.get("private_key_path") or "") or None
                ssh.connect(str(self.get("host")), port=int(self.get("port", 22)), username=str(self.get("username")),
                            password=str(self.get("password") or "") or None, key_filename=key, timeout=30,
                            look_for_keys=False, allow_agent=False)
                self._ssh, self._sftp = ssh, ssh.open_sftp()
            except Exception as exc:
                ssh.close()
                raise ConnectorError(f"Cannot connect to {self.get('host')}: {exc}") from None
            return self._sftp

    def close(self) -> None:
        with self._lock:
            for c in (self._sftp, self._ssh):
                try:
                    if c is not None:
                        c.close()
                except Exception:
                    pass
            self._sftp = self._ssh = None

    @property
    def base(self) -> str:
        return posixpath.normpath("/" + str(self.get("folder", "/")).strip().replace("\\", "/").lstrip("/")) if self.get("folder") else "/"

    def _remote(self, key: str) -> str:
        key = key.replace("\\", "/").lstrip("/")
        if ".." in key.split("/"):
            raise ConnectorError(f"file reference '{key}' is not allowed")
        return posixpath.join(self.base, key)

    # ------------------------------------------------------------------ discovery
    def list_files(self) -> list[tuple[str, int]]:
        sftp, out = self._client(), []

        def walk(folder: str, rel: str) -> None:
            for e in sftp.listdir_attr(folder):
                path, r = posixpath.join(folder, e.filename), posixpath.join(rel, e.filename)
                if stat.S_ISDIR(e.st_mode or 0):
                    walk(path, r)
                else:
                    out.append((r, int(e.st_size or 0)))
        try:
            walk(self.base, "")
        except Exception as exc:
            raise ConnectorError(f"Cannot list {self.base}: {exc}") from None
        return out

    def test(self) -> str:
        sftp = self._client()
        try:
            n = len(sftp.listdir(self.base))
        except Exception as exc:
            raise ConnectorError(f"Cannot open folder {self.base}: {exc}") from None
        return f"Connected to {self.get('host')} - {n} item(s) in {self.base}"

    def list_objects(self) -> list[str]:
        try:
            names = self._client().listdir(self.base)
        except Exception as exc:
            raise ConnectorError(f"Cannot list {self.base}: {exc}") from None
        return [FILES_OBJECT] + sorted(n for n in names if n.lower().endswith(MANIFEST_EXT))

    def describe_object(self, object_name: str) -> list[dict]:
        if object_name == FILES_OBJECT:
            return [{"name": h, "type": "text", "required": False, "label": ""} for h in FILES_HEADERS]
        try:
            return [{"name": h, "type": "text", "required": False, "label": ""} for h in self.open(object_name).headers]
        except ConnectorError:
            return []

    # ------------------------------------------------------------------ source + files
    def fetch_file(self, key: str, dest: Path) -> None:
        try:
            self._client().get(self._remote(key), str(dest))
        except FileNotFoundError:
            raise
        except IOError as exc:
            if getattr(exc, "errno", None) == 2:
                raise FileNotFoundError(key) from None
            raise ConnectorError(f"Cannot download {key}: {exc}") from None

    def open(self, object_name: str) -> SourceReader:
        if object_name == FILES_OBJECT:
            return FilesReader(self.list_files(), f"files on {self.get('host')}:{self.base}")
        ext = os.path.splitext(object_name)[1].lower()
        if ext not in MANIFEST_EXT:
            raise ConnectorError(f"{object_name}: only CSV / TSV / TXT manifests can be read as rows")
        fd, name = tempfile.mkstemp(prefix="smw-sftp-", suffix=ext)
        os.close(fd)
        try:
            self.fetch_file(object_name, Path(name))
        except Exception:
            Path(name).unlink(missing_ok=True)
            raise
        delim = "\t" if ext == ".tsv" else str(self.get("delimiter", ","))
        return TempCsvReader(Path(name), f"sftp://{self.get('host')}{self._remote(object_name)}",
                             encoding=str(self.get("encoding", "utf-8-sig")), delimiter=delim)
