"""Veeva Vault connector (source and target): reads with VQL, bulk object loads through the Vault REST API.

Source object: a Vault object name (``product__v``) or a full ``SELECT ... FROM ...`` VQL query.

Authentication: a Veeva API access token (`Authorization: Bearer veeva-vault-...`) is used
when `api_token` is set; otherwise the connector logs in via POST /api/{v}/auth.

Endpoints used:
  POST /api/{v}/auth                              session login (username/password only)
  POST /api/{v}/vobjects/{object}[?idParam=x]     create / upsert (max 500 records)
  PUT  /api/{v}/vobjects/{object}                 update (deferred self-lookups)
  GET  /api/{v}/metadata/vobjects[/{object}]      object list / field metadata
  GET  /api/{v}/objects/picklists/{picklist}      picklist values
  POST /api/{v}/query                             VQL (reconcile)
  Bulk mode (Vault Loader):
  PUT  /api/{v}/services/file_staging/items/{path}          upload the CSV to file staging
  POST /api/{v}/services/loader/load                        start the load job
  GET  /api/{v}/services/jobs/{job_id}                      poll the job
  GET  /api/{v}/services/loader/{job_id}/tasks/{task}/successlog | failurelog   per-row results (CSV)
"""
from __future__ import annotations

import csv
import io
import json
import logging
import random
import re
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Iterator, Optional

import requests

from ..errors import ConfigError, ConnectorError, format_errors
from ..files import fetched
from . import register_connector
from .base import SourceConnector, SourceReader, TargetConnector, as_bool, param

log = logging.getLogger(__name__)

RETRYABLE_HTTP = {429, 500, 502, 503, 504}
SESSION_ERRORS = {"INVALID_SESSION_ID"}
THROTTLE_ERRORS = {"API_LIMIT_EXCEEDED"}


@dataclass
class VaultSettings:
    dns: str
    api_version: str
    username: str = ""
    password: str = field(default="", repr=False)
    api_token: str = field(default="", repr=False)
    migration_mode: bool = True
    no_triggers: bool = False
    timeout_seconds: int = 120
    max_retries: int = 5
    burst_limit_threshold: int = 50
    burst_pause_seconds: int = 60
    client_id: str = "sigcom-migration"

    @property
    def base_url(self) -> str:
        dns = re.sub(r"^https?://", "", self.dns).strip("/")
        return f"https://{dns}/api/{self.api_version}"

    @classmethod
    def from_config(cls, name: str, c: dict) -> "VaultSettings":
        s = cls(
            dns=str(c.get("dns", "")), api_version=str(c.get("api_version", "v25.3")),
            username=str(c.get("username", "")), password=str(c.get("password", "")),
            api_token=str(c.get("api_token", "")),
            migration_mode=as_bool(c.get("migration_mode", True)),
            no_triggers=as_bool(c.get("no_triggers", False)),
            timeout_seconds=int(c.get("timeout_seconds", 120)), max_retries=int(c.get("max_retries", 5)),
            burst_limit_threshold=int(c.get("burst_limit_threshold", 50)),
            burst_pause_seconds=int(c.get("burst_pause_seconds", 60)),
            client_id=str(c.get("client_id", "sigcom-migration")))
        if not re.fullmatch(r"v\d+\.\d+", s.api_version):
            raise ConfigError(f"connection '{name}': api_version must look like 'v25.3', got '{s.api_version}'")
        if s.no_triggers and not s.migration_mode:
            raise ConfigError(f"connection '{name}': no_triggers requires migration_mode")
        return s


_SELECT = re.compile(r"^\s*select\b", re.I)
_API_PREFIX = re.compile(r"^/api/v\d+\.\d+")


def _flatten(record: dict, prefix: str = "") -> dict:
    """{'owner__sys': {'name__v': 'x'}} -> {'owner__sys.name__v': 'x'}; lists are kept as JSON text."""
    out: dict = {}
    for key, value in record.items():
        if isinstance(value, dict):
            out.update(_flatten(value, f"{prefix}{key}."))
        else:
            out[f"{prefix}{key}"] = value
    return out


def _text(value: Any) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (list, tuple)):
        return json.dumps(value)
    return str(value)


class _VqlReader(SourceReader):
    """Streams the rows of a VQL query, following Vault's `next_page` links."""

    def __init__(self, client: "VaultConnector", vql: str, label: str, headers: list[str]):
        self.client, self.vql, self.label, self.headers = client, vql, label, headers

    def rows(self) -> Iterator[tuple[int, dict, Optional[str]]]:
        row_no = 0
        for rec in self.client.query_all(self.vql):
            row_no += 1
            yield row_no, {k.lower(): _text(v) for k, v in _flatten(rec).items()}, None


@register_connector
class VaultConnector(SourceConnector, TargetConnector):
    type = "veeva_vault"
    label = "Veeva Vault"
    description = ("Veeva Vault objects (Vault CRM, RIM, PromoMats ...) through the REST API: "
                   "read with VQL, write with object record loads.")
    kinds = ("source", "target")
    max_batch_size = 500
    file_objects = frozenset({"documents"})
    readback_fields = ("created_date__v", "created_by__v", "modified_date__v", "modified_by__v")
    system_fields = frozenset({"id", "created_by__v", "created_date__v", "modified_by__v", "modified_date__v",
                               "status__v", "object_type__v", "lifecycle__v", "state__v", "global_id__sys",
                               "link__sys", "stage__sys"})
    params = [
        param("dns", "Vault DNS", required=True, help="e.g. mycompany-sandbox.veevavault.com (no https://)"),
        param("api_version", "API version", default="v25.3"),
        param("api_token", "API access token", "password", help="Preferred: user profile > API tokens (veeva-vault-...)"),
        param("username", "Username", help="Fallback login when no token is set"),
        param("password", "Password", "password"),
        param("migration_mode", "Record Migration Mode", "bool", default=True,
              help="Needs the Record Migration permission"),
        param("no_triggers", "Skip triggers", "bool", default=False, help="Only with migration mode"),
        param("bulk", "Load with Vault Loader", "bool", default=False,
              help="Sends each batch as one asynchronous Loader job - far fewer API calls for large loads"),
        param("bulk_batch_size", "Loader rows per job", "number", default=10000),
        param("bulk_timeout_seconds", "Loader job timeout (s)", "number", default=3600),
        param("file_source", "Documents: read files from connection",
              help="For document loads (object 'documents'): the S3 / Azure / GCS / SFTP / folder connection that holds the files"),
        param("max_file_mb", "Documents: max file size (MB)", "number", default=250),
        param("timeout_seconds", "Timeout (s)", "number", default=120),
        param("max_retries", "Max retries", "number", default=5),
        param("burst_limit_threshold", "Pause when burst calls left <", "number", default=50),
        param("burst_pause_seconds", "Burst pause (s)", "number", default=60),
        param("client_id", "Client ID (shows in Vault API logs)", default="sigcom-migration"),
    ]

    def __init__(self, name: str, config: dict):
        super().__init__(name, config)
        self.s = VaultSettings.from_config(name, self.config)
        self.bulk_mode = as_bool(self.get("bulk", False))
        if self.bulk_mode:
            self.max_batch_size = int(self.get("bulk_batch_size", 10000) or 10000)
        self.http = requests.Session()
        self.session_id: Optional[str] = None
        self._auth_ready = False
        self._token_rejected = False
        self._auth_lock = threading.RLock()   # parallel batches share one session; re-login once, not per thread

    def check_config(self) -> None:
        if not self.config.get("dns"):
            raise ConfigError(f"connection '{self.name}' (veeva_vault): Vault DNS is required")

    def test(self) -> str:
        self.authenticate()
        body = self._request("GET", "/metadata/vobjects")
        return f"Connected to {self.s.dns} ({self.s.api_version}), {len(body.get('objects', []))} objects visible"

    def list_objects(self) -> list[str]:
        body = self._request("GET", "/metadata/vobjects")
        return sorted(o["name"] for o in body.get("objects", []) if o.get("name"))

    # ------------------------------------------------------------------ plumbing
    @property
    def _using_token(self) -> bool:
        """True while an API access token is configured and has not been rejected."""
        return bool(self.s.api_token) and not self._token_rejected

    def authenticate(self) -> None:
        if self._using_token:
            # Veeva API access tokens replace the session ID; no login call is needed.
            self._auth_ready = True
            log.info("Authenticated to %s using Vault API access token", self.s.dns)
            return
        if not (self.s.dns and self.s.username and self.s.password):
            raise ConnectorError(
                "Vault dns/credentials are not set: provide VAULT_API_TOKEN or "
                "VAULT_USERNAME/VAULT_PASSWORD (check .env / config/sigcom.yaml)")
        resp = self.http.post(
            f"{self.s.base_url}/auth",
            data={"username": self.s.username, "password": self.s.password},
            headers={"Accept": "application/json", "X-VaultAPI-ClientID": self.s.client_id},
            timeout=self.s.timeout_seconds,
        )
        body = self._json(resp)
        if body.get("responseStatus") != "SUCCESS":
            raise ConnectorError(f"Authentication failed: {format_errors(body.get('errors'))}",
                                body.get("errors"), resp.status_code)
        self.session_id = body["sessionId"]
        self._auth_ready = True
        log.info("Authenticated to %s (vaultId=%s)", self.s.dns, body.get("vaultId"))

    def _ensure_auth(self) -> None:
        if not self._auth_ready:
            self.authenticate()

    def _authorization(self) -> str:
        return f"Bearer {self.s.api_token}" if self._using_token else (self.session_id or "")

    @staticmethod
    def _json(resp: requests.Response) -> dict:
        try:
            return resp.json()
        except ValueError:
            raise ConnectorError(f"Non-JSON response (HTTP {resp.status_code}): {resp.text[:300]}",
                                status=resp.status_code) from None

    def _headers(self, extra: Optional[dict] = None) -> dict:
        headers = {"Authorization": self._authorization(), "Accept": "application/json",
                   "X-VaultAPI-ClientID": self.s.client_id}
        headers.update(extra or {})
        return headers

    def _backoff(self, attempt: int, reason: str) -> None:
        delay = min(60.0, 2 ** attempt) + random.uniform(0, 1)
        log.warning("%s - retry %d/%d in %.1fs", reason, attempt, self.s.max_retries, delay)
        time.sleep(delay)

    def _throttle(self, resp: requests.Response) -> None:
        remaining = resp.headers.get("X-VaultAPI-BurstLimitRemaining")
        if remaining and remaining.isdigit() and int(remaining) < self.s.burst_limit_threshold:
            log.warning("Vault burst limit low (%s calls left) - pausing %ss",
                        remaining, self.s.burst_pause_seconds)
            time.sleep(self.s.burst_pause_seconds)
        daily = resp.headers.get("X-VaultAPI-DailyLimitRemaining")
        if daily and daily.isdigit() and int(daily) < 1000:
            log.warning("Vault daily API limit low: %s calls left", daily)

    def _request(self, method: str, path: str, *, idempotent: bool = True, **kwargs) -> dict:
        """Send a request with re-auth, throttling and retries.

        Non-idempotent calls (plain 'create') are only retried when we know the request
        never reached Vault (connect timeout, HTTP 429) - otherwise a retry could create
        duplicates. Prefer 'upsert' with an external ID so every call is safe to repeat.
        """
        self._ensure_auth()
        extra_headers = kwargs.pop("headers", None)
        want_text = kwargs.pop("text", False)       # Loader logs come back as CSV, not JSON
        last_error: Any = None
        for attempt in range(1, self.s.max_retries + 1):
            sid = self.session_id
            try:
                resp = self.http.request(method, f"{self.s.base_url}{path}",
                                         headers=self._headers(extra_headers),
                                         timeout=self.s.timeout_seconds, **kwargs)
            except requests.ConnectTimeout as exc:
                last_error = exc
                self._backoff(attempt, f"Connect timeout on {method} {path}")
                continue
            except (requests.ConnectionError, requests.Timeout) as exc:
                if not idempotent:
                    raise ConnectorError(f"Network error on non-idempotent {method} {path}; "
                                        f"not retried to avoid duplicates: {exc}") from exc
                last_error = exc
                self._backoff(attempt, f"Network error on {method} {path}")
                continue

            self.calls_made += 1
            self._throttle(resp)
            if resp.status_code in RETRYABLE_HTTP and (idempotent or resp.status_code == 429):
                last_error = f"HTTP {resp.status_code}"
                self._backoff(attempt, f"HTTP {resp.status_code} on {method} {path}")
                continue

            if want_text and "json" not in resp.headers.get("Content-Type", "").lower():
                if resp.status_code >= 400:
                    raise ConnectorError(f"{method} {path} failed: HTTP {resp.status_code} {resp.text[:300]}",
                                         status=resp.status_code)
                return {"responseStatus": "SUCCESS", "_text": resp.text}
            body = self._json(resp)
            if body.get("responseStatus") == "FAILURE":
                types = {e.get("type") for e in body.get("errors", [])}
                if types & SESSION_ERRORS:
                    if self._using_token:
                        self._token_rejected = True
                        if self.s.username and self.s.password:
                            log.warning("API access token rejected or expired - "
                                        "falling back to username/password login")
                            with self._auth_lock:
                                self._auth_ready = False
                                self.authenticate()
                            continue
                        raise ConnectorError(
                            "Vault API access token was rejected or has expired; generate "
                            "a new token in Vault (user profile > API tokens) and update .env",
                            body.get("errors"), resp.status_code)
                    with self._auth_lock:
                        if self.session_id == sid:       # another thread may already have logged in again
                            log.info("Vault session expired - re-authenticating")
                            self.authenticate()
                    continue
                if types & THROTTLE_ERRORS:
                    last_error = format_errors(body.get("errors"))
                    self._backoff(attempt + 2, "Vault API limit exceeded")
                    continue
            return body
        raise ConnectorError(f"{method} {path} failed after {self.s.max_retries} attempts: {last_error}")

    # ------------------------------------------------------------------ object records
    def write_records(self, object_name: str, records: list[dict], operation: str,
                      id_param: Optional[str] = None) -> list[dict]:
        """Create/upsert/update up to 500 records. Returns one result per input record,
        in input order: {"responseStatus": "SUCCESS"|"WARNING"|"FAILURE", "data": {...}, "errors": [...]}."""
        if self.is_file_object(object_name):
            return self._document_write(records, operation)
        if self.bulk_mode:
            return self._bulk_write(object_name, records, operation, id_param)
        method = "PUT" if operation == "update" else "POST"
        params = {"idParam": id_param} if id_param and operation in ("upsert", "update") else None
        headers = {}
        if self.s.migration_mode:
            headers["X-VaultAPI-MigrationMode"] = "true"
        if self.s.no_triggers:
            headers["X-VaultAPI-NoTriggers"] = "true"

        body = self._request(method, f"/vobjects/{object_name}", json=records, params=params,
                             headers=headers, idempotent=operation != "create")
        if body.get("responseStatus") == "FAILURE":
            # Whole-request failure (bad object name, permissions, duplicate idParam values...)
            errors = body.get("errors") or [{"type": "REQUEST_FAILED", "message": "unknown error"}]
            return [{"responseStatus": "FAILURE", "errors": errors} for _ in records]
        results = body.get("data") or []
        if len(results) != len(records):
            raise ConnectorError(f"Vault returned {len(results)} results for {len(records)} records")
        return results

    # ------------------------------------------------------------------ documents
    def _document_write(self, records: list[dict], operation: str) -> list[dict]:
        """Create documents (``POST /objects/documents``): every field except ``file`` goes in as a form field
        (name__v, type__v, subtype__v, classification__v, lifecycle__v ...); ``file`` holds the file's path in the
        *file source* connection. The MD5 checksum is sent so Vault rejects a file that arrived damaged."""
        def fail(kind: str, msg: str) -> dict:
            return {"responseStatus": "FAILURE", "errors": [{"type": kind, "message": msg}]}
        if operation != "create":
            return [fail("UNSUPPORTED", "document loads support 'create' only") for _ in records]
        try:
            store = self.file_source()
        except ConnectorError as exc:
            return [fail("CONFIG", str(exc)) for _ in records]
        limit = float(self.get("max_file_mb", 250) or 250)
        out = []
        for rec in records:
            ref = rec.get("file")
            if not ref:
                out.append(fail("MISSING_FILE", "the 'file' field must hold the file's path"))
                continue
            form = {k: ("true" if v is True else "false" if v is False else str(v))
                    for k, v in rec.items() if k != "file" and v is not None and v != ""}
            try:
                with fetched(store, str(ref), limit) as f:
                    body = self._request("POST", "/objects/documents", data=form,
                                         files={"file": (f.name, f.path.read_bytes(), "application/octet-stream")},
                                         headers={"X-VaultAPI-MD5Checksum": f.md5}, idempotent=False)
                    if body.get("responseStatus") == "FAILURE":
                        out.append({"responseStatus": "FAILURE", "errors": body.get("errors") or [
                            {"type": "REQUEST_FAILED", "message": "unknown error"}]})
                    else:
                        data = dict(body.get("data") or {})
                        data.update({"size": f.size, "md5": f.md5})
                        out.append({"responseStatus": "SUCCESS", "data": data})
            except ConnectorError as exc:
                out.append(fail("FILE_ERROR", str(exc)))
        return out

    # ------------------------------------------------------------------ Vault Loader (bulk)
    def _bulk_write(self, object_name: str, records: list[dict], operation: str,
                    id_param: Optional[str]) -> list[dict]:
        """One Vault Loader job per batch: stage the CSV, start the load, wait, read the per-row logs.

        Loader logs list rows in the order submitted, so results are paired by position; a row id
        column in the logs, when present, takes precedence. Counts that do not add up fail the
        unmatched rows instead of guessing."""
        headers: list[str] = []
        for rec in records:
            headers += [k for k in rec if k not in headers]
        buf = io.StringIO(newline="")
        writer = csv.writer(buf, lineterminator="\n")
        writer.writerow(headers)
        for rec in records:
            writer.writerow(["" if rec.get(h) is None else ("true" if rec[h] is True else "false" if rec[h] is False else str(rec[h]))
                             for h in headers])
        stage = f"/sigcom/{object_name}-{int(time.time() * 1000)}-{random.randint(1000, 9999)}.csv"
        body = self._request("PUT", f"/services/file_staging/items{stage}", data=buf.getvalue().encode("utf-8"),
                             headers={"Content-Type": "application/octet-stream"}, idempotent=True)
        if body.get("responseStatus") != "SUCCESS":
            raise ConnectorError(f"Cannot stage Loader file: {format_errors(body.get('errors'))}", body.get("errors"))
        spec = {"object_type": "vobjects__v", "object": object_name,
                "action": "create" if operation == "create" else operation, "file": stage, "order": 1}
        if operation in ("upsert", "update") and id_param:
            spec["idparam"] = id_param
        started = self._request("POST", "/services/loader/load", json=[spec], idempotent=False,
                                headers={"Content-Type": "application/json"})
        if started.get("responseStatus") != "SUCCESS":
            raise ConnectorError(f"Loader job not started: {format_errors(started.get('errors'))}", started.get("errors"))
        job_id = started.get("job_id")
        tasks = started.get("tasks") or []
        task_id = (tasks[0].get("task_id") if tasks else None) or 1

        deadline = time.time() + int(self.get("bulk_timeout_seconds", 3600) or 3600)
        wait = 3.0
        while True:
            info = self._request("GET", f"/services/jobs/{job_id}").get("data") or {}
            status = str(info.get("status", "")).upper()
            if status and status not in ("SCHEDULED", "QUEUED", "RUNNING", "IN_PROGRESS", "PENDING"):
                break
            if time.time() > deadline:
                raise ConnectorError(f"Loader job {job_id} did not finish in time (status {status or 'unknown'})")
            time.sleep(wait)
            wait = min(wait * 1.5, 20.0)
        if status in ("ERROR", "FAILED", "CANCELLED", "CANCELED"):
            raise ConnectorError(f"Loader job {job_id} {status.lower()}")

        def log_rows(kind: str) -> list[dict]:
            got = self._request("GET", f"/services/loader/{job_id}/tasks/{task_id}/{kind}", text=True)
            return list(csv.DictReader(io.StringIO(got.get("_text", ""))))

        ok, bad = log_rows("successlog"), log_rows("failurelog")
        results: list[Optional[dict]] = [None] * len(records)

        def place(rows: list[dict], make) -> None:
            keyed = [r for r in rows if str(r.get("rowId") or r.get("row_id") or "").isdigit()]
            if rows and len(keyed) == len(rows):          # explicit 1-based row number in the log
                for r in rows:
                    i = int(r.get("rowId") or r.get("row_id")) - 1
                    if 0 <= i < len(results) and results[i] is None:
                        results[i] = make(r)

        place(ok, lambda r: {"responseStatus": "SUCCESS", "data": {"id": r.get("id") or r.get("ID")}})
        place(bad, lambda r: {"responseStatus": "FAILURE", "errors": [{
            "type": r.get("errorType") or "LOAD_ERROR", "message": r.get("errorMessage") or r.get("error") or "rejected"}]})
        if any(r is None for r in results) and len(ok) + len(bad) == len(records) and not any(
                r.get("rowId") or r.get("row_id") for r in ok + bad):
            # No row numbers: fall back to log order - successes and failures interleave as submitted,
            # so only trust it when one of the two logs is empty.
            if not bad:
                for i, r in enumerate(ok):
                    results[i] = {"responseStatus": "SUCCESS", "data": {"id": r.get("id") or r.get("ID")}}
            elif not ok:
                for i, r in enumerate(bad):
                    results[i] = {"responseStatus": "FAILURE", "errors": [{
                        "type": r.get("errorType") or "LOAD_ERROR", "message": r.get("errorMessage") or "rejected"}]}
        for i, r in enumerate(results):
            if r is None:
                results[i] = {"responseStatus": "FAILURE", "errors": [{
                    "type": "NO_RESULT", "message": f"Loader job {job_id} gave no matching result for this row - check the Vault Loader logs"}]}
        return results

    # ------------------------------------------------------------------ metadata & query
    def get_record(self, object_name: str, record_id: str) -> dict:
        """Read one record back from Vault (used for the Veeva-generated success report)."""
        body = self._request("GET", f"/vobjects/{object_name}/{record_id}")
        if body.get("responseStatus") != "SUCCESS":
            raise ConnectorError(f"Cannot read {object_name}/{record_id}: "
                                f"{format_errors(body.get('errors'))}", body.get("errors"))
        return body.get("data") or {}

    def get_object_metadata(self, object_name: str) -> dict:
        body = self._request("GET", f"/metadata/vobjects/{object_name}")
        if body.get("responseStatus") != "SUCCESS":
            raise ConnectorError(f"Cannot read metadata for {object_name}: "
                                f"{format_errors(body.get('errors'))}", body.get("errors"))
        return body.get("object", {})

    def get_picklist_values(self, picklist_name: str) -> list[str]:
        body = self._request("GET", f"/objects/picklists/{picklist_name}")
        return [v.get("name") for v in body.get("picklistValues", [])]

    def query(self, vql: str) -> dict:
        body = self._request("POST", "/query", data={"q": vql},
                             headers={"Content-Type": "application/x-www-form-urlencoded"})
        if body.get("responseStatus") != "SUCCESS":
            raise ConnectorError(f"VQL failed: {format_errors(body.get('errors'))}", body.get("errors"))
        return body

    # ------------------------------------------------------------------ source (VQL)
    def query_all(self, vql: str) -> Iterator[dict]:
        """Yield every record of a VQL query, following next_page links."""
        body = self.query(vql)
        while True:
            yield from body.get("data") or []
            next_page = (body.get("responseDetails") or {}).get("next_page")
            if not next_page:
                return
            body = self._request("GET", _API_PREFIX.sub("", next_page))
            if body.get("responseStatus") != "SUCCESS":
                raise ConnectorError(f"VQL paging failed: {format_errors(body.get('errors'))}", body.get("errors"))

    def describe_object(self, object_name: str) -> list[dict]:
        if _SELECT.match(object_name):
            return [{"name": h, "type": "text", "required": False, "label": ""}
                    for h in self.open(object_name).headers]
        return super().describe_object(object_name)

    def open(self, object_name: str) -> _VqlReader:
        """Source object: a Vault object name (`product__v`) or a full `SELECT ... FROM ...` VQL query."""
        if _SELECT.match(object_name):
            select = re.match(r"^\s*select\s+(.*?)\s+from\b", object_name, re.I | re.S)
            headers = [c.strip().split()[-1] for c in select.group(1).split(",")] if select else []
            return _VqlReader(self, object_name, "VQL query", headers)
        fields, size = [], 0
        for f in self.get_object_metadata(object_name).get("fields", []):
            name = f.get("name")
            if not name or f.get("queryable") is False:
                continue
            size += len(name) + 2
            if size > 6000:  # keep the query comfortably inside Vault's request size limit
                log.warning("[%s] %s has many fields; reading the first %d. Use a VQL query to choose columns.",
                            self.name, object_name, len(fields))
                break
            fields.append(name)
        if not fields:
            raise ConnectorError(f"No queryable fields found for Vault object '{object_name}'")
        return _VqlReader(self, f"SELECT {', '.join(fields)} FROM {object_name}", object_name, fields)

    def count_records(self, object_name: str, where: Optional[str] = None) -> int:
        vql = f"SELECT id FROM {object_name}" + (f" WHERE {where}" if where else "") + " PAGESIZE 1"
        return int(self.query(vql).get("responseDetails", {}).get("total", 0))
