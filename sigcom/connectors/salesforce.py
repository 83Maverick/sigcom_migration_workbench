"""Salesforce connector (REST API), usable as a source (SOQL) and a target (sObject Collections).

Authentication - pick one:
  * ``access_token`` + ``instance_url``      (e.g. from ``sf org display``)
  * ``username`` + ``password`` + ``security_token`` only (SOAP login, no connected app needed)
  * ``client_id`` + ``client_secret`` (+ ``username`` / ``password`` + ``security_token`` for the
    OAuth password flow; omit them for the client-credentials flow). ``login_url`` is
    https://login.salesforce.com, https://test.salesforce.com or your My Domain URL.

Source object: an sObject name (``Account``) or a full ``SELECT ... FROM ...`` SOQL query
(use a query to read relationship columns such as ``RecordType.Name``).
"""
from __future__ import annotations

import csv
import io
import logging
import random
import re
import threading
from collections import defaultdict, deque
import time
from typing import Any, Iterator, Optional

import requests

from ..errors import ConnectorError
from ..ids import to_18_char_id
from ..transforms import register as register_transform
from . import register_connector
from .base import SourceConnector, SourceReader, TargetConnector, as_bool, param

log = logging.getLogger(__name__)

_SELECT = re.compile(r"^\s*select\b", re.I)
_SKIP_TYPES = {"address", "location", "base64"}  # compound / binary fields cannot be queried plainly
RETRYABLE = {429, 500, 502, 503, 504}


def _text(value: Any) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _flatten(record: dict, prefix: str = "") -> dict:
    """{'RecordType': {'Name': 'x'}} -> {'RecordType.Name': 'x'} (drops 'attributes')."""
    out: dict = {}
    for key, value in record.items():
        if key == "attributes":
            continue
        if isinstance(value, dict):
            out.update(_flatten(value, f"{prefix}{key}."))
        else:
            out[f"{prefix}{key}"] = value
    return out


class _SoqlReader(SourceReader):
    normalize_ids = True

    def __init__(self, client: "SalesforceConnector", soql: str, label: str, headers: list[str]):
        self.client, self.soql, self.label, self.headers = client, soql, label, headers

    def filter_since(self, column: str, since: str) -> bool:
        from ..incremental import soql_literal
        if re.search(r"\b(order\s+by|group\s+by|limit|offset)\b", self.soql, re.I) or not re.match(r"^[A-Za-z0-9_.]+$", column):
            return False                  # cannot safely add a clause: the caller filters instead
        clause = f"{column} > {soql_literal(since)}"
        self.soql += f" AND {clause}" if re.search(r"\bwhere\b", self.soql, re.I) else f" WHERE {clause}"
        return True

    def rows(self) -> Iterator[tuple[int, dict, Optional[str]]]:
        for row_no, rec in enumerate(self.client.query_all(self.soql), start=1):
            flat = _flatten(rec)
            yield row_no, {k.lower(): _text(v) for k, v in flat.items()}, None


@register_transform("sf_id_18", elementwise=True)
def _sf_id_18(v, arg, ctx):
    """Normalise 15-character Salesforce IDs to their 18-character form."""
    v = str(v).strip()
    return to_18_char_id(v) if v else None


@register_connector
class SalesforceConnector(SourceConnector, TargetConnector):
    type = "salesforce"
    label = "Salesforce"
    description = "Salesforce REST API: read with SOQL, write with sObject Collections (create/update/upsert)."
    kinds = ("source", "target")
    max_batch_size = 200
    default_id_field = "Id"
    params = [
        param("login_url", "Login / My Domain URL", default="https://login.salesforce.com"),
        param("instance_url", "Instance URL", help="Required with an access token, e.g. https://acme.my.salesforce.com"),
        param("access_token", "Access token", "password", help="Use instead of the OAuth fields below"),
        param("client_id", "Connected app client ID"),
        param("client_secret", "Connected app client secret", "password"),
        param("username", "Username"),
        param("password", "Password", "password"),
        param("security_token", "Security token", "password"),
        param("api_version", "API version", default="v60.0"),
        param("timeout_seconds", "Timeout (s)", "number", default=120),
        param("max_retries", "Max retries", "number", default=5),
        param("bulk", "Load with Bulk API 2.0", "bool", default=False,
              help="Sends each batch as one asynchronous bulk job - far fewer API calls for large loads"),
        param("bulk_batch_size", "Bulk rows per job", "number", default=10000,
              help="Rows per bulk job (Salesforce allows up to 150 MB per job)"),
        param("bulk_timeout_seconds", "Bulk job timeout (s)", "number", default=3600),
    ]

    def __init__(self, name: str, config: dict):
        TargetConnector.__init__(self, name, config)
        self.http = requests.Session()
        self._token: Optional[str] = None
        self._auth_lock = threading.RLock()   # parallel batches share one session; re-login once, not per thread
        self._instance: Optional[str] = None
        self.bulk_mode = as_bool(self.get("bulk", False))
        if self.bulk_mode:       # one job carries thousands of rows, not the 200 of a REST collection call
            self.max_batch_size = int(self.get("bulk_batch_size", 10000) or 10000)

    def check_config(self) -> None:
        if not (self.get("access_token") or (self.get("client_id") and self.get("client_secret"))
                or (self.get("username") and self.get("password"))):
            from ..errors import ConfigError
            raise ConfigError(f"connection '{self.name}' (salesforce): set a username and password "
                              f"(plus security token), an access token, or a client ID and secret")

    # ------------------------------------------------------------------ auth / http
    def authenticate(self) -> None:
        if self.get("access_token"):
            if not self.get("instance_url"):
                raise ConnectorError("Salesforce: 'instance_url' is required with an access token")
            self._token, self._instance = str(self.get("access_token")), str(self.get("instance_url")).rstrip("/")
            return
        if not (self.get("client_id") and self.get("client_secret")):
            return self._soap_login()
        data = {"client_id": self.get("client_id"), "client_secret": self.get("client_secret")}
        if self.get("username") and self.get("password"):
            data.update(grant_type="password", username=self.get("username"),
                        password=f"{self.get('password')}{self.get('security_token', '')}")
        else:
            data["grant_type"] = "client_credentials"
        url = f"{str(self.get('login_url')).rstrip('/')}/services/oauth2/token"
        try:
            resp = self.http.post(url, data=data, timeout=int(self.get("timeout_seconds", 120)))
            body = resp.json()
        except (requests.RequestException, ValueError) as exc:
            raise ConnectorError(f"Salesforce login failed: {exc}") from None
        if resp.status_code != 200 or "access_token" not in body:
            raise ConnectorError(f"Salesforce login failed: {body.get('error_description') or body}",
                                 status=resp.status_code)
        self._token, self._instance = body["access_token"], body["instance_url"].rstrip("/")

    def _soap_login(self) -> None:
        """Username + password + security token login (no connected app required)."""
        import xml.etree.ElementTree as ET
        from urllib.parse import urlparse
        from xml.sax.saxutils import escape
        ver = str(self.get("api_version", "v60.0")).lstrip("vV")
        url = f"{str(self.get('login_url')).rstrip('/')}/services/Soap/u/{ver}"
        envelope = ('<?xml version="1.0" encoding="utf-8"?>'
                    '<env:Envelope xmlns:env="http://schemas.xmlsoap.org/soap/envelope/">'
                    '<env:Body><n1:login xmlns:n1="urn:partner.soap.sforce.com">'
                    f'<n1:username>{escape(str(self.get("username")).strip())}</n1:username>'
                    f'<n1:password>{escape(str(self.get("password")).strip() + str(self.get("security_token") or "").strip())}</n1:password>'
                    '</n1:login></env:Body></env:Envelope>')
        try:
            resp = self.http.post(url, data=envelope.encode("utf-8"), timeout=int(self.get("timeout_seconds", 120)),
                                  headers={"Content-Type": "text/xml; charset=UTF-8", "SOAPAction": "login"})
            root = ET.fromstring(resp.content)
        except (requests.RequestException, ET.ParseError) as exc:
            raise ConnectorError(f"Salesforce login failed: {exc}") from None
        found = {el.tag.split("}")[-1]: (el.text or "") for el in root.iter()}
        if resp.status_code != 200 or not found.get("sessionId"):
            raise ConnectorError(f"Salesforce login failed: {found.get('exceptionCode', '')} "
                                 f"{found.get('exceptionMessage') or found.get('faultstring') or 'unknown error'}".strip(),
                                 status=resp.status_code)
        host = urlparse(found["serverUrl"])
        self._token, self._instance = found["sessionId"], f"{host.scheme}://{host.netloc}"

    def _request(self, method: str, path: str, *, idempotent: bool = True, **kwargs) -> Any:
        if not self._token:
            with self._auth_lock:
                if not self._token:
                    self.authenticate()
        url = path if path.startswith("http") else f"{self._instance}/services/data/{self.get('api_version')}{path}"
        retries, reauthed = int(self.get("max_retries", 5)), False
        text = kwargs.pop("text", False)       # bulk results come back as CSV, not JSON
        extra_headers = kwargs.pop("headers", None) or {}
        last: Any = None
        for attempt in range(1, retries + 1):
            token = self._token
            try:
                resp = self.http.request(method, url, headers={"Authorization": f"Bearer {token}",
                                         "Accept": "application/json", **extra_headers},
                                         timeout=int(self.get("timeout_seconds", 120)), **kwargs)
            except requests.RequestException as exc:
                if not idempotent and not isinstance(exc, requests.ConnectTimeout):
                    raise ConnectorError(f"Network error on non-idempotent {method}; not retried: {exc}") from None
                last = exc
                self._sleep(attempt)
                continue
            self.calls_made += 1
            if resp.status_code == 401 and not reauthed and not self.get("access_token"):
                reauthed = True
                with self._auth_lock:
                    if self._token == token:     # another thread may already have logged in again
                        self._token = None
                        self.authenticate()
                continue
            if resp.status_code in RETRYABLE and (idempotent or resp.status_code == 429):
                last = f"HTTP {resp.status_code}"
                self._sleep(attempt)
                continue
            if text and resp.status_code < 400:
                return resp.text
            try:
                body = resp.json() if resp.content else {}
            except ValueError:
                raise ConnectorError(f"Non-JSON response (HTTP {resp.status_code}): {resp.text[:300]}",
                                     status=resp.status_code) from None
            if resp.status_code >= 400:
                errs = body if isinstance(body, list) else [body]
                raise ConnectorError("; ".join(f"{e.get('errorCode', 'ERROR')}: {e.get('message', '')}"
                                               for e in errs if isinstance(e, dict)) or f"HTTP {resp.status_code}",
                                     [{"type": e.get("errorCode"), "message": e.get("message")}
                                      for e in errs if isinstance(e, dict)], resp.status_code)
            return body
        raise ConnectorError(f"{method} {path} failed after {retries} attempts: {last}")

    @staticmethod
    def _sleep(attempt: int) -> None:
        time.sleep(min(30.0, 2 ** attempt) + random.uniform(0, 1))

    def test(self) -> str:
        self.authenticate()
        info = self._request("GET", "/limits")
        remaining = (info.get("DailyApiRequests") or {}).get("Remaining")
        return f"Connected to {self._instance}" + (f" ({remaining} API calls left today)" if remaining else "")

    # ------------------------------------------------------------------ discovery
    def list_objects(self) -> list[str]:
        body = self._request("GET", "/sobjects")
        return sorted(o["name"] for o in body.get("sobjects", []) if o.get("queryable"))

    def _describe(self, sobject: str) -> dict:
        return self._request("GET", f"/sobjects/{sobject}/describe")

    def describe_object(self, object_name: str) -> list[dict]:
        if _SELECT.match(object_name):
            return [{"name": h, "type": "text", "required": False, "label": ""}
                    for h in self.open(object_name).headers]
        return [{"name": f["name"], "type": f["type"], "label": f.get("label", ""),
                 "required": bool(f.get("createable") and not f.get("nillable") and not f.get("defaultedOnCreate"))}
                for f in self._describe(object_name).get("fields", [])]

    # ------------------------------------------------------------------ source
    def query_all(self, soql: str) -> Iterator[dict]:
        body = self._request("GET", "/query", params={"q": soql})
        while True:
            yield from body.get("records", [])
            if body.get("done", True) or not body.get("nextRecordsUrl"):
                return
            body = self._request("GET", f"{self._instance}{body['nextRecordsUrl']}")

    def open(self, object_name: str, columns: Optional[list[str]] = None) -> _SoqlReader:
        if _SELECT.match(object_name):
            select = re.match(r"^\s*select\s+(.*?)\s+from\b", object_name, re.I | re.S)
            headers = [c.strip().split()[-1] for c in select.group(1).split(",")] if select else []
            return _SoqlReader(self, object_name, "SOQL query", headers)
        if columns:
            # The caller chose the columns (Extract page): query exactly those, so a column that would
            # fall beyond the default field cap below is never silently dropped.
            known = {f["name"].lower(): f["name"] for f in self._describe(object_name).get("fields", [])}
            missing = [c for c in columns if c.lower() not in known]
            if missing:
                raise ConnectorError(f"{object_name} has no field(s): {', '.join(missing)}")
            fields = [known[c.lower()] for c in columns]
            soql = f"SELECT {', '.join(fields)} FROM {object_name}"
            if len(soql) > 14000:
                raise ConnectorError(f"{len(fields)} columns make the query too long for the Salesforce REST API "
                                     f"(about 16,000 characters). Select fewer columns and extract in several steps.")
            return _SoqlReader(self, soql, object_name, fields)
        fields, size = [], 0
        for f in self._describe(object_name).get("fields", []):
            if f.get("type") in _SKIP_TYPES:
                continue
            size += len(f["name"]) + 2
            if size > 9000:  # GET /query URLs are limited to ~16k chars; use a SOQL query for the rest
                log.warning("[%s] %s has many fields; reading the first %d. Use a SOQL query to choose columns.",
                            self.name, object_name, len(fields))
                break
            fields.append(f["name"])
        return _SoqlReader(self, f"SELECT {', '.join(fields)} FROM {object_name}", object_name, fields)

    # ------------------------------------------------------------------ target
    def get_object_metadata(self, object_name: str) -> dict:
        fields = []
        for f in self._describe(object_name).get("fields", []):
            fields.append({
                "name": f["name"], "type": f["type"], "label": f.get("label", ""),
                "required": bool(f.get("createable") and not f.get("nillable") and not f.get("defaultedOnCreate")),
                "editable": bool(f.get("createable") or f.get("updateable")),
                "unique": bool(f.get("unique") or f.get("externalId") or f["name"] == "Id"),
                "max_length": f.get("length") or None,
                "picklist_values": [v["value"] for v in f.get("picklistValues", []) if v.get("active")]
                if f.get("type") in ("picklist", "multipicklist") else None,
            })
        return {"fields": fields}

    # ------------------------------------------------------------------ Bulk API 2.0
    def _bulk_write(self, object_name: str, records: list[dict], operation: str,
                    id_param: Optional[str]) -> list[dict]:
        """One Bulk API 2.0 ingest job per batch: create the job, upload CSV, wait, read the per-row results.

        Bulk results are not guaranteed to come back in submission order, so each result row is matched to
        the record it echoes (all submitted columns); identical rows are paired first-come first-served."""
        rows = [{("Id" if k == "id" else k): v for k, v in rec.items()} for rec in records]
        headers: list[str] = []
        for row in rows:
            headers += [k for k in row if k not in headers]

        def cell(row: dict, key: str) -> str:
            if key not in row:
                return ""                 # blank cell = leave the field as it is
            v = row[key]
            if v is None:
                return "#N/A"             # Bulk API's marker for "set to null"
            return "true" if v is True else "false" if v is False else str(v)

        table = [[cell(r, h) for h in headers] for r in rows]
        buf = io.StringIO(newline="")
        writer = csv.writer(buf, lineterminator="\n")
        writer.writerow(headers)
        writer.writerows(table)

        spec = {"object": object_name, "operation": "insert" if operation == "create" else operation,
                "contentType": "CSV", "lineEnding": "LF"}
        if operation == "upsert":
            spec["externalIdFieldName"] = id_param
        job = self._request("POST", "/jobs/ingest", json=spec, idempotent=False)
        job_id = job["id"]
        self._request("PUT", f"/jobs/ingest/{job_id}/batches", data=buf.getvalue().encode("utf-8"),
                      headers={"Content-Type": "text/csv"}, text=True)
        self._request("PATCH", f"/jobs/ingest/{job_id}", json={"state": "UploadComplete"})

        deadline = time.time() + int(self.get("bulk_timeout_seconds", 3600) or 3600)
        wait = 2.0
        while True:
            info = self._request("GET", f"/jobs/ingest/{job_id}")
            state = info.get("state")
            if state in ("JobComplete", "Failed", "Aborted"):
                break
            if time.time() > deadline:
                raise ConnectorError(f"Bulk job {job_id} did not finish in time (state {state})")
            time.sleep(wait)
            wait = min(wait * 1.5, 15.0)
        if state != "JobComplete":
            raise ConnectorError(f"Bulk job {job_id} {state}: {info.get('errorMessage') or 'no details'}")

        pending: dict[tuple, deque] = defaultdict(deque)
        for i, vals in enumerate(table):
            pending[tuple(vals)].append(i)
        results: list[Optional[dict]] = [None] * len(rows)

        def claim(res: dict) -> Optional[int]:
            queue = pending.get(tuple(res.get(h, "") for h in headers))
            return queue.popleft() if queue else None

        ok_csv = self._request("GET", f"/jobs/ingest/{job_id}/successfulResults", text=True)
        for res in csv.DictReader(io.StringIO(ok_csv)):
            i = claim(res)
            if i is not None:
                results[i] = {"responseStatus": "SUCCESS", "data": {"id": res.get("sf__Id") or None}}
        bad_csv = self._request("GET", f"/jobs/ingest/{job_id}/failedResults", text=True)
        for res in csv.DictReader(io.StringIO(bad_csv)):
            i = claim(res)
            if i is not None:
                code, _, message = (res.get("sf__Error") or "").partition(":")
                results[i] = {"responseStatus": "FAILURE",
                              "errors": [{"type": code.strip() or "ERROR", "message": message.strip() or code}]}
        for i, r in enumerate(results):
            if r is None:
                results[i] = {"responseStatus": "FAILURE", "errors": [{
                    "type": "NO_RESULT", "message": f"Bulk job {job_id} returned no result for this row"}]}
        return results

    def write_records(self, object_name: str, records: list[dict], operation: str,
                      id_param: Optional[str] = None) -> list[dict]:
        if self.bulk_mode:
            return self._bulk_write(object_name, records, operation, id_param)
        body_records = []
        for rec in records:
            item = {"attributes": {"type": object_name}}
            item.update({("Id" if k == "id" else k): v for k, v in rec.items()})
            body_records.append(item)
        payload = {"allOrNone": False, "records": body_records}
        try:
            if operation == "create":
                raw = self._request("POST", "/composite/sobjects", json=payload, idempotent=False)
            elif operation == "update":
                raw = self._request("PATCH", "/composite/sobjects", json=payload)
            else:
                raw = self._request("PATCH", f"/composite/sobjects/{object_name}/{id_param}", json=payload)
        except ConnectorError as exc:
            return [{"responseStatus": "FAILURE", "errors": exc.errors or [{"type": "API_ERROR", "message": str(exc)}]}
                    for _ in records]
        results = []
        for item in raw:
            if item.get("success"):
                results.append({"responseStatus": "SUCCESS", "data": {"id": item.get("id")}})
            else:
                results.append({"responseStatus": "FAILURE", "errors": [
                    {"type": e.get("statusCode", "ERROR"), "message": e.get("message", ""),
                     "field": ",".join(e.get("fields") or [])} for e in item.get("errors", [])]})
        if len(results) != len(records):
            raise ConnectorError(f"Salesforce returned {len(results)} results for {len(records)} records")
        return results

    def get_record(self, object_name: str, record_id: str) -> dict:
        return {k: v for k, v in self._request("GET", f"/sobjects/{object_name}/{record_id}").items()
                if k != "attributes"}

    def count_records(self, object_name: str) -> Optional[int]:
        return int(self._request("GET", "/query", params={"q": f"SELECT COUNT() FROM {object_name}"}).get("totalSize", 0))
