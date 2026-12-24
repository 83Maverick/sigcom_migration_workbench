"""Cloud object storage connectors: Amazon S3, Azure Blob Storage / ADLS Gen2, Google Cloud Storage.

Each one reads files from a bucket / container (as a **source**) and writes result files back (as a **target**).
Supported source formats: CSV / TSV (``.csv .tsv .txt``), JSON (``.json`` = a list of objects),
JSON Lines (``.jsonl .ndjson``) and Parquet (``.parquet``, needs ``pip install pyarrow``); any of them may be gzipped (``.gz``).
Targets write CSV (default) or JSON Lines.

The cloud SDKs are only imported when a connection is used, so SMW starts without them. Install what you need:

    pip install -r requirements-cloud.txt        # boto3, azure-storage-blob, google-cloud-storage
"""
from __future__ import annotations

import csv
import gzip
import io
import json
import os
import shutil
import tempfile
from pathlib import Path
from typing import Any, Iterator, Optional

from ..errors import ConnectorError
from . import register_connector
from .base import SourceConnector, SourceReader, TargetConnector, as_bool, failure, param
from .csv_files import SourceCSV
from .base import FILES_HEADERS, FILES_OBJECT, FilesReader

LIST_LIMIT = 1000
CSV_EXT = (".csv", ".tsv", ".txt")
JSON_EXT = (".json",)
JSONL_EXT = (".jsonl", ".ndjson")
PARQUET_EXT = (".parquet",)
READABLE = CSV_EXT + JSON_EXT + JSONL_EXT + PARQUET_EXT


def _strip_gz(key: str) -> tuple[str, bool]:
    return (key[:-3], True) if key.lower().endswith(".gz") else (key, False)


def _scalar(v: Any) -> Optional[str]:
    if v is None:
        return None
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (dict, list)):
        return json.dumps(v, ensure_ascii=False)
    return str(v)


class RowsReader(SourceReader):
    """Rows already parsed from a JSON / JSON Lines / Parquet file (flat records)."""

    def __init__(self, label: str, records: list[dict]):
        self.label = label
        headers: list[str] = []
        seen: set[str] = set()
        for r in records:
            for k in r:
                if k not in seen:
                    seen.add(k)
                    headers.append(str(k))
        self.headers, self._records = headers, records

    def rows(self) -> Iterator[tuple[int, dict, Optional[str]]]:
        for n, r in enumerate(self._records, start=1):
            yield n, {str(k).lower(): _scalar(v) for k, v in r.items()}, None


class TempCsvReader(SourceCSV):
    """A CSV downloaded to a temp file; the file is removed when the reader is garbage collected."""

    def __init__(self, path: Path, label: str, **kw):
        super().__init__(path, **kw)
        self.label = label

    def __del__(self):
        try:
            self.path.unlink(missing_ok=True)
        except OSError:
            pass


_COMMON = [
    param("prefix", "Folder (prefix)", help="Optional path inside the bucket/container, e.g. exports/2026/. Files are listed and written under it"),
    param("encoding", "Encoding", default="utf-8-sig", help="For CSV files. utf-8-sig also reads files saved by Excel"),
    param("delimiter", "CSV Delimiter", default=",", help="Used for .csv/.txt; .tsv files always use a tab"),
    param("write_format", "Output File Format", "select", default="csv", options=["csv", "jsonl"]),
    param("overwrite", "Overwrite Existing Files", "bool", default=True, help="Target only. Off = append to the existing file"),
]


class ObjectStoreConnector(SourceConnector, TargetConnector):
    """Shared logic. A subclass supplies the five storage primitives below."""

    kinds = ("source", "target")
    default_id_field = "id"
    sdk_hint = ""

    def __init__(self, name: str, config: dict):
        TargetConnector.__init__(self, name, config)
        self._tables: dict[str, dict[str, dict]] = {}
        self._columns: dict[str, list[str]] = {}

    # ------------------------------------------------------------------ storage primitives (per provider)
    def _where(self) -> str:                      # e.g. "s3://bucket" for messages
        raise NotImplementedError

    def _check_access(self) -> None:             # raise if the container is unreachable / credentials wrong
        raise NotImplementedError

    def _list(self, prefix: str, limit: int) -> list[tuple[str, int]]:
        raise NotImplementedError

    def _download(self, key: str, dest: Path) -> None:
        raise NotImplementedError

    def _upload(self, key: str, data: bytes, content_type: str) -> None:
        raise NotImplementedError

    def _exists(self, key: str) -> bool:
        raise NotImplementedError

    # ------------------------------------------------------------------ helpers
    @property
    def prefix(self) -> str:
        p = str(self.get("prefix") or "").strip().lstrip("/")
        return p if not p or p.endswith("/") else p + "/"

    def _key(self, object_name: str) -> str:
        return self.prefix + object_name.lstrip("/")

    def _wrap(self, exc: Exception, what: str) -> ConnectorError:
        if isinstance(exc, ConnectorError):
            return exc
        return ConnectorError(f"{self.label}: could not {what}: {exc}")

    def _need(self, module: str, package: str):
        try:
            return __import__(module, fromlist=["x"])
        except ImportError:
            raise ConnectorError(f"{self.label} needs the '{package}' package: pip install {package}   "
                                 f"(or pip install -r requirements-cloud.txt)") from None

    # ------------------------------------------------------------------ discovery
    def test(self) -> str:
        try:
            self._check_access()
            files = self._list(self.prefix, LIST_LIMIT)
        except Exception as exc:
            raise self._wrap(exc, "connect") from None
        readable = [k for k, _ in files if _strip_gz(k)[0].lower().endswith(READABLE)]
        more = "+" if len(files) >= LIST_LIMIT else ""
        return f"Connected to {self._where()}/{self.prefix} - {len(readable)}{more} readable file(s) found"

    def list_objects(self) -> list[str]:
        try:
            files = self._list(self.prefix, LIST_LIMIT)
        except Exception as exc:
            raise self._wrap(exc, "list files") from None
        names = [k[len(self.prefix):] for k, _ in files if k[len(self.prefix):] and not k.endswith("/")]
        return [FILES_OBJECT] + sorted(n for n in names if _strip_gz(n)[0].lower().endswith(READABLE))

    # ------------------------------------------------------------------ documents / attachments
    def list_files(self) -> list[tuple[str, int]]:
        try:
            files = self._list(self.prefix, 10_000_000)
        except Exception as exc:
            raise self._wrap(exc, "list files") from None
        return [(k[len(self.prefix):], size) for k, size in files if k[len(self.prefix):] and not k.endswith("/")]

    def fetch_file(self, key: str, dest: Path) -> None:
        try:
            self._download(self._key(key), dest)
        except ConnectorError:
            raise
        except Exception as exc:
            raise self._wrap(exc, f"download {key}") from None

    def describe_object(self, object_name: str) -> list[dict]:
        if object_name == FILES_OBJECT:
            return [{"name": h, "type": "text", "required": False, "label": ""} for h in FILES_HEADERS]
        try:
            reader = self.open(object_name)
        except (ConnectorError, FileNotFoundError):
            return []
        return [{"name": h, "type": "text", "required": False, "label": ""} for h in reader.headers]

    # ------------------------------------------------------------------ source
    def open(self, object_name: str) -> SourceReader:
        if object_name == FILES_OBJECT:
            return FilesReader(self.list_files(), f"files in {self._where()}/{self.prefix}")
        key = self._key(object_name)
        base, gz = _strip_gz(key)
        ext = os.path.splitext(base)[1].lower()
        if ext not in READABLE:
            raise ConnectorError(f"{object_name}: unsupported file type '{ext or '(none)'}'. Supported: .csv .tsv .txt .json .jsonl .ndjson .parquet (+ .gz)")
        fd, name = tempfile.mkstemp(prefix="smw-cloud-", suffix=ext)
        os.close(fd)
        tmp, raw = Path(name), Path(name + ".dl")
        try:
            self._download(key, raw)
            if gz:
                with gzip.open(raw, "rb") as src, tmp.open("wb") as dst:
                    shutil.copyfileobj(src, dst)
                raw.unlink(missing_ok=True)
            else:
                shutil.move(str(raw), str(tmp))
        except Exception as exc:
            tmp.unlink(missing_ok=True)
            raw.unlink(missing_ok=True)
            raise self._wrap(exc, f"download {object_name}") from None
        label = f"{self._where()}/{key}"
        if ext in CSV_EXT:
            delim = "\t" if ext == ".tsv" else str(self.get("delimiter", ","))
            return TempCsvReader(tmp, label, encoding=str(self.get("encoding", "utf-8-sig")), delimiter=delim)
        try:
            if ext in JSONL_EXT:
                records = []
                with tmp.open("r", encoding="utf-8-sig") as fh:
                    for line in fh:
                        if line.strip():
                            records.append(json.loads(line))
            elif ext in JSON_EXT:
                data = json.loads(tmp.read_text(encoding="utf-8-sig"))
                if isinstance(data, dict):      # {"records": [...]} / {"data": [...]} / a single object
                    lists = [v for v in data.values() if isinstance(v, list) and v and isinstance(v[0], dict)]
                    data = lists[0] if len(lists) == 1 else [data]
                records = data
            else:
                pq = self._need("pyarrow.parquet", "pyarrow")
                records = pq.read_table(str(tmp)).to_pylist()
            if not all(isinstance(r, dict) for r in records):
                raise ConnectorError(f"{object_name}: expected a list of JSON objects")
            return RowsReader(label, records)
        except ConnectorError:
            raise
        except Exception as exc:
            raise ConnectorError(f"{object_name}: could not read the file: {exc}") from None
        finally:
            tmp.unlink(missing_ok=True)

    # ------------------------------------------------------------------ target
    def _target_key(self, object_name: str) -> str:
        fmt = str(self.get("write_format", "csv")).lower()
        name = object_name if os.path.splitext(_strip_gz(object_name)[0])[1] else f"{object_name}.{'jsonl' if fmt == 'jsonl' else 'csv'}"
        return self._key(name)

    def _load(self, object_name: str) -> dict[str, dict]:
        if object_name in self._tables:
            return self._tables[object_name]
        rows: dict[str, dict] = {}
        key = self._target_key(object_name)
        self._columns[object_name] = ["id"]
        if not as_bool(self.get("overwrite", True)):
            try:
                if self._exists(key):
                    reader = self.open(key[len(self.prefix):])
                    for n, r, _err in reader.rows():
                        rid = r.get("id") or f"row-{n}"
                        rows[rid] = r
                    self._columns[object_name] = list(reader.headers) or ["id"]
            except Exception as exc:
                raise self._wrap(exc, f"read existing {key}") from None
        self._tables[object_name] = rows
        return rows

    def _flush(self, object_name: str) -> None:
        key = self._target_key(object_name)
        cols = self._columns[object_name]
        rows = self._tables[object_name].values()
        if _strip_gz(key)[0].lower().endswith(JSONL_EXT):
            data = "".join(json.dumps({c: r.get(c) for c in cols}, ensure_ascii=False) + "\n" for r in rows).encode("utf-8")
            ctype = "application/x-ndjson"
        else:
            buf = io.StringIO()
            w = csv.DictWriter(buf, fieldnames=cols, extrasaction="ignore", lineterminator="\n")
            w.writeheader()
            for r in rows:
                w.writerow({k: "" if v is None else v for k, v in r.items()})
            data, ctype = buf.getvalue().encode("utf-8"), "text/csv"
        if key.lower().endswith(".gz"):
            data = gzip.compress(data)
            ctype = "application/gzip"
        try:
            self._upload(key, data, ctype)
        except Exception as exc:
            raise self._wrap(exc, f"upload {key}") from None

    def write_records(self, object_name: str, records: list[dict], operation: str,
                      id_param: Optional[str] = None) -> list[dict]:
        table = self._load(object_name)
        columns = self._columns[object_name]
        results = []
        for rec in records:
            self.calls_made += 1
            if operation == "update":
                rid = str(rec.get("id", ""))
                if rid not in table:
                    results.append(failure(f"no row with id {rid} to update", "NOT_FOUND"))
                    continue
                table[rid].update({k: v for k, v in rec.items() if k != "id"})
            else:
                rid = None
                if operation == "upsert" and id_param and rec.get(id_param) not in (None, ""):
                    rid = next((i for i, row in table.items() if row.get(id_param) == str(rec[id_param])), None)
                if rid is not None:
                    table[rid].update(rec)
                else:
                    rid = str(rec.get("id") or f"row-{len(table) + 1}")
                    table[rid] = {"id": rid, **{k: v for k, v in rec.items() if k != "id"}}
            for key in table[rid]:
                if key not in columns:
                    columns.append(key)
            results.append({"responseStatus": "SUCCESS", "data": {"id": rid}})
        self._flush(object_name)
        return results

    def get_record(self, object_name: str, record_id: str) -> dict:
        return dict(self._load(object_name).get(record_id, {"id": record_id}))

    def count_records(self, object_name: str) -> Optional[int]:
        return len(self._tables[object_name]) if object_name in self._tables else None


# =========================================================================== Amazon S3

@register_connector
class S3Connector(ObjectStoreConnector):
    type = "s3"
    label = "Amazon S3"
    category = "files"
    description = "Read files from, or write result files to, an S3 bucket (also works with S3-compatible storage such as MinIO)."
    params = [
        param("bucket", "Bucket", required=True),
        *_COMMON[:1],
        param("region", "Region", help="e.g. eu-west-1. Optional for most buckets"),
        param("access_key_id", "Access Key ID", help="Leave empty to use the machine's AWS credentials (environment, profile or IAM role)"),
        param("secret_access_key", "Secret Access Key", "password"),
        param("session_token", "Session Token", "password", help="Only for temporary credentials"),
        param("endpoint_url", "Custom Endpoint", help="Only for S3-compatible storage (MinIO, Ceph ...), e.g. https://minio.company.com"),
        *_COMMON[1:],
    ]
    sdk_hint = "boto3"

    def _s3(self):
        if getattr(self, "_client", None) is None:
            boto3 = self._need("boto3", "boto3")
            session = boto3.session.Session(
                aws_access_key_id=self.get("access_key_id") or None, aws_secret_access_key=self.get("secret_access_key") or None,
                aws_session_token=self.get("session_token") or None, region_name=self.get("region") or None)
            self._client = session.client("s3", endpoint_url=self.get("endpoint_url") or None)
        return self._client

    def _where(self) -> str:
        return f"s3://{self.get('bucket')}"

    def _check_access(self) -> None:
        self._s3().head_bucket(Bucket=self.get("bucket"))

    def _list(self, prefix: str, limit: int) -> list[tuple[str, int]]:
        out: list[tuple[str, int]] = []
        for page in self._s3().get_paginator("list_objects_v2").paginate(Bucket=self.get("bucket"), Prefix=prefix):
            for o in page.get("Contents", []):
                out.append((o["Key"], int(o.get("Size", 0))))
                if len(out) >= limit:
                    return out
        return out

    def _download(self, key: str, dest: Path) -> None:
        self._s3().download_file(self.get("bucket"), key, str(dest))

    def _upload(self, key: str, data: bytes, content_type: str) -> None:
        self._s3().put_object(Bucket=self.get("bucket"), Key=key, Body=data, ContentType=content_type)

    def _exists(self, key: str) -> bool:
        try:
            self._s3().head_object(Bucket=self.get("bucket"), Key=key)
            return True
        except Exception as exc:
            if getattr(exc, "response", {}).get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                return False
            raise


# =========================================================================== Azure Blob Storage / ADLS Gen2

@register_connector
class AzureBlobConnector(ObjectStoreConnector):
    type = "azure_blob"
    label = "Azure Blob Storage"
    category = "files"
    description = "Read files from, or write result files to, an Azure Blob container (works with ADLS Gen2 accounts too)."
    params = [
        param("container", "Container", required=True),
        *_COMMON[:1],
        param("connection_string", "Connection String", "password", help="Easiest: Storage account → Access keys → Connection string. Leave empty to use account name + key / SAS below"),
        param("account_name", "Storage Account Name", help="Used when there is no connection string"),
        param("account_key", "Account Key", "password"),
        param("sas_token", "SAS Token", "password", help="Alternative to the account key; the token must allow list, read and (for targets) write"),
        *_COMMON[1:],
    ]
    sdk_hint = "azure-storage-blob"

    def _container(self):
        if getattr(self, "_cc", None) is None:
            blob = self._need("azure.storage.blob", "azure-storage-blob")
            if self.get("connection_string"):
                svc = blob.BlobServiceClient.from_connection_string(self.get("connection_string"))
            elif self.get("account_name") and (self.get("account_key") or self.get("sas_token")):
                svc = blob.BlobServiceClient(account_url=f"https://{self.get('account_name')}.blob.core.windows.net",
                                             credential=self.get("account_key") or self.get("sas_token"))
            else:
                raise ConnectorError("Azure Blob Storage: give a connection string, or the account name with an account key or SAS token")
            self._cc = svc.get_container_client(self.get("container"))
        return self._cc

    def _where(self) -> str:
        return f"azure://{self.get('container')}"

    def _check_access(self) -> None:
        self._container().get_container_properties()

    def _list(self, prefix: str, limit: int) -> list[tuple[str, int]]:
        out: list[tuple[str, int]] = []
        for b in self._container().list_blobs(name_starts_with=prefix or None):
            out.append((b.name, int(getattr(b, "size", 0) or 0)))
            if len(out) >= limit:
                break
        return out

    def _download(self, key: str, dest: Path) -> None:
        with dest.open("wb") as fh:
            self._container().download_blob(key).readinto(fh)

    def _upload(self, key: str, data: bytes, content_type: str) -> None:
        blob = self._need("azure.storage.blob", "azure-storage-blob")
        self._container().upload_blob(key, data, overwrite=True, content_settings=blob.ContentSettings(content_type=content_type))

    def _exists(self, key: str) -> bool:
        return bool(self._container().get_blob_client(key).exists())


# =========================================================================== Google Cloud Storage

@register_connector
class GcsConnector(ObjectStoreConnector):
    type = "gcs"
    label = "Google Cloud Storage"
    category = "files"
    description = "Read files from, or write result files to, a Google Cloud Storage bucket."
    params = [
        param("bucket", "Bucket", required=True),
        *_COMMON[:1],
        param("project", "Project ID", help="Optional; taken from the key file or the environment when empty"),
        param("credentials_file", "Service-Account Key File", help="Path to the JSON key file on this machine. Leave empty to use Application Default Credentials (gcloud login or attached service account)"),
        *_COMMON[1:],
    ]
    sdk_hint = "google-cloud-storage"

    def _gcs(self):
        if getattr(self, "_client", None) is None:
            storage = self._need("google.cloud.storage", "google-cloud-storage")
            path = str(self.get("credentials_file") or "").strip().strip("\"'")
            if path:
                if not Path(path).expanduser().is_file():
                    raise ConnectorError(f"Google Cloud Storage: key file not found: {path}")
                self._client = storage.Client.from_service_account_json(str(Path(path).expanduser()), project=self.get("project") or None)
            else:
                self._client = storage.Client(project=self.get("project") or None)
        return self._client

    def _where(self) -> str:
        return f"gs://{self.get('bucket')}"

    def _check_access(self) -> None:
        self._gcs().get_bucket(self.get("bucket"))

    def _list(self, prefix: str, limit: int) -> list[tuple[str, int]]:
        out: list[tuple[str, int]] = []
        for b in self._gcs().list_blobs(self.get("bucket"), prefix=prefix or None, max_results=limit):
            out.append((b.name, int(b.size or 0)))
        return out

    def _download(self, key: str, dest: Path) -> None:
        self._gcs().bucket(self.get("bucket")).blob(key).download_to_filename(str(dest))

    def _upload(self, key: str, data: bytes, content_type: str) -> None:
        self._gcs().bucket(self.get("bucket")).blob(key).upload_from_string(data, content_type=content_type)

    def _exists(self, key: str) -> bool:
        return bool(self._gcs().bucket(self.get("bucket")).blob(key).exists())
