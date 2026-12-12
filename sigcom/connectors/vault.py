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
"""
from __future__ import annotations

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
        param("timeout_seconds", "Timeout (s)", "number", default=120),
        param("max_retries", "Max retries", "number", default=5),
        param("burst_limit_threshold", "Pause when burst calls left <", "number", default=50),
        param("burst_pause_seconds", "Burst pause (s)", "number", default=60),
        param("client_id", "Client ID (shows in Vault API logs)", default="sigcom-migration"),
    ]

    def __init__(self, name: str, config: dict):
        super().__init__(name, config)
        self.s = VaultSettings.from_config(name, self.config)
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
