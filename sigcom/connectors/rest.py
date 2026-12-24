"""Generic REST/JSON connector - reach any CRM or SaaS API that has no dedicated connector
(HubSpot, Dynamics 365, Zoho, Pipedrive, Freshsales ...) by describing it in the connection form.

Source: ``source_object`` is an endpoint path relative to the base URL (``/crm/v3/objects/contacts``).
Target: records are POSTed (create) / PATCHed (update) / PUT (upsert) one by one as JSON.
"""
from __future__ import annotations

import json
import logging
import random
import time
from typing import Any, Iterator, Optional
from urllib.parse import urljoin

import requests

from ..errors import ConfigError, ConnectorError
from . import register_connector
from .base import SourceConnector, SourceReader, TargetConnector, as_bool, param

log = logging.getLogger(__name__)
RETRYABLE = {429, 500, 502, 503, 504}


def dig(data: Any, path: str) -> Any:
    """Follow a dotted path ('data.items', 'paging.next.link') through dicts / list indexes."""
    for part in [p for p in (path or "").split(".") if p]:
        if isinstance(data, list):
            try:
                data = data[int(part)]
            except (ValueError, IndexError):
                return None
        elif isinstance(data, dict):
            data = data.get(part)
        else:
            return None
    return data


def _flatten(record: dict, prefix: str = "") -> dict:
    out: dict = {}
    for key, value in record.items():
        if isinstance(value, dict):
            out.update(_flatten(value, f"{prefix}{key}."))
        elif isinstance(value, list):
            out[f"{prefix}{key}"] = json.dumps(value) if any(isinstance(v, (dict, list)) for v in value) \
                else ",".join(str(v) for v in value)
        else:
            out[f"{prefix}{key}"] = value
    return out


def _text(value: Any) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


class _RestReader(SourceReader):
    def __init__(self, conn: "RestConnector", endpoint: str, first_page: list[dict]):
        self.conn, self.endpoint, self.label = conn, endpoint, endpoint
        self._first = first_page
        self.headers = list(dict.fromkeys(k for rec in first_page[:50] for k in _flatten(rec)))

    def rows(self) -> Iterator[tuple[int, dict, Optional[str]]]:
        for row_no, rec in enumerate(self.conn.iter_records(self.endpoint), start=1):
            if not isinstance(rec, dict):
                yield row_no, {}, f"record is not a JSON object: {str(rec)[:80]}"
                continue
            yield row_no, {k.lower(): _text(v) for k, v in _flatten(rec).items()}, None


@register_connector
class RestConnector(SourceConnector, TargetConnector):
    type = "rest"
    label = "Generic REST API"
    category = "apis"
    description = "Any JSON REST API (HubSpot, Dynamics 365, Zoho, Pipedrive ...): configure URL, auth and paging."
    kinds = ("source", "target")
    max_batch_size = 100
    params = [
        param("base_url", "Base URL", required=True, help="e.g. https://api.hubapi.com"),
        param("auth_type", "Authentication", "select", default="bearer",
              options=["none", "bearer", "basic", "header"]),
        param("token", "Token / API Key", "password", help="Bearer token, or the header value for 'header'"),
        param("username", "Username (basic)"),
        param("password", "Password (basic)", "password"),
        param("auth_header", "Header Name (header auth)", default="X-API-Key"),
        param("extra_headers", "Extra Headers (JSON)", "textarea", help='e.g. {"Accept": "application/json"}'),
        param("test_path", "Test Endpoint", help="GET path used by 'Test connection', e.g. /crm/v3/owners"),
        param("endpoints", "Objects (one endpoint per line)", "textarea",
              help="Listed in the UI as selectable objects, e.g. /crm/v3/objects/contacts"),
        param("records_path", "Records Path in Response", help="Dotted path to the list, blank = whole response; e.g. results"),
        param("pagination", "Pagination", "select", default="none", options=["none", "next_url", "page", "offset"]),
        param("next_path", "Next-Page URL Path", help="next_url mode: dotted path, e.g. paging.next.link"),
        param("page_param", "Page / Offset Parameter", default="page"),
        param("page_size_param", "Page Size Parameter", default="limit"),
        param("page_size", "Page Size", "number", default=100),
        param("id_path", "New-Record ID Path (target)", default="id", help="Dotted path to the id in create responses"),
        param("body_wrapper", "Wrap Body in Key (target)", help='e.g. "properties" for HubSpot'),
        param("create_method", "Create Method", "select", default="POST", options=["POST", "PUT"]),
        param("update_method", "Update Method", "select", default="PATCH", options=["PATCH", "PUT", "POST"]),
        param("update_path", "Update Path Template", default="{object}/{id}",
              help="Placeholders: {object} (endpoint), {id}"),
        param("upsert_path", "Upsert Path Template", default="{object}/{ext_id}",
              help="Upsert sends update_method to this path; {ext_id} = value of the external-id field"),
        param("timeout_seconds", "Timeout (s)", "number", default=60),
        param("max_retries", "Max Retries", "number", default=4),
    ]

    def __init__(self, name: str, config: dict):
        TargetConnector.__init__(self, name, config)
        self.http = requests.Session()
        try:
            self._extra = json.loads(self.get("extra_headers", "{}") or "{}")
        except ValueError:
            raise ConfigError(f"connection '{name}': extra headers must be valid JSON") from None

    # ------------------------------------------------------------------ http
    def _headers(self) -> dict:
        headers = {"Accept": "application/json", **self._extra}
        auth = self.get("auth_type", "bearer")
        if auth == "bearer":
            headers["Authorization"] = f"Bearer {self.get('token', '')}"
        elif auth == "header":
            headers[str(self.get("auth_header", "X-API-Key"))] = str(self.get("token", ""))
        return headers

    def _url(self, path: str) -> str:
        if path.startswith("http"):
            return path
        return f"{str(self.get('base_url')).rstrip('/')}/{path.lstrip('/')}"

    def _request(self, method: str, path: str, *, idempotent: bool = True, **kwargs) -> Any:
        auth = (str(self.get("username", "")), str(self.get("password", ""))) \
            if self.get("auth_type") == "basic" else None
        retries = int(self.get("max_retries", 4))
        last: Any = None
        for attempt in range(1, retries + 1):
            try:
                resp = self.http.request(method, self._url(path), headers=self._headers(), auth=auth,
                                         timeout=int(self.get("timeout_seconds", 60)), **kwargs)
            except requests.RequestException as exc:
                if not idempotent and not isinstance(exc, requests.ConnectTimeout):
                    raise ConnectorError(f"Network error on non-idempotent {method}; not retried: {exc}") from None
                last = exc
                time.sleep(min(30, 2 ** attempt) + random.uniform(0, 1))
                continue
            self.calls_made += 1
            if resp.status_code in RETRYABLE and (idempotent or resp.status_code == 429):
                last = f"HTTP {resp.status_code}"
                time.sleep(min(30, 2 ** attempt) + random.uniform(0, 1))
                continue
            try:
                body = resp.json() if resp.content else {}
            except ValueError:
                body = {"raw": resp.text[:300]}
            if resp.status_code >= 400:
                message = body.get("message") if isinstance(body, dict) else None
                raise ConnectorError(f"HTTP {resp.status_code}: {message or str(body)[:300]}",
                                     [{"type": f"HTTP_{resp.status_code}", "message": message or str(body)[:300]}],
                                     resp.status_code)
            return body
        raise ConnectorError(f"{method} {path} failed after {retries} attempts: {last}")

    def test(self) -> str:
        path = self.get("test_path") or (self.list_objects() or ["/"])[0]
        self._request("GET", path, params={self.get("page_size_param", "limit"): 1})
        return f"Reached {self._url(path)}"

    def list_objects(self) -> list[str]:
        return [line.strip() for line in str(self.get("endpoints", "")).splitlines() if line.strip()]

    # ------------------------------------------------------------------ source
    def _records(self, body: Any) -> list:
        data = dig(body, str(self.get("records_path", ""))) if self.get("records_path") else body
        return data if isinstance(data, list) else ([] if data is None else [data])

    def iter_records(self, endpoint: str) -> Iterator[dict]:
        mode, size = self.get("pagination", "none"), int(self.get("page_size", 100))
        params: dict = {self.get("page_size_param", "limit"): size} if mode != "none" else {}
        page_no, offset, url, seen = 1, 0, endpoint, 0
        while True:
            if mode == "page":
                params[self.get("page_param", "page")] = page_no
            elif mode == "offset":
                params[self.get("page_param", "offset")] = offset
            body = self._request("GET", url, params=params if not (mode == "next_url" and url != endpoint) else None)
            records = self._records(body)
            yield from records
            seen += len(records)
            if not records:
                return
            if mode == "next_url":
                nxt = dig(body, str(self.get("next_path", "")))
                if not nxt:
                    return
                url = urljoin(self._url(endpoint), str(nxt))
            elif mode == "page":
                page_no += 1
            elif mode == "offset":
                offset += len(records)
            else:
                return

    def open(self, object_name: str) -> _RestReader:
        first = []
        for rec in self.iter_records(object_name):
            first.append(rec)
            if len(first) >= 50:
                break
        reader = _RestReader(self, object_name, [r for r in first if isinstance(r, dict)])
        return reader

    def describe_object(self, object_name: str) -> list[dict]:
        return [{"name": h, "type": "text", "required": False, "label": ""} for h in self.open(object_name).headers]

    # ------------------------------------------------------------------ target
    def _body(self, rec: dict) -> dict:
        wrapper = self.get("body_wrapper")
        return {wrapper: rec} if wrapper else rec

    def write_records(self, object_name: str, records: list[dict], operation: str,
                      id_param: Optional[str] = None) -> list[dict]:
        results = []
        for rec in records:
            try:
                rid = str(rec.get("id", ""))
                payload = {k: v for k, v in rec.items() if k != "id"}
                if operation == "create":
                    body = self._request(str(self.get("create_method", "POST")), object_name,
                                         json=self._body(payload), idempotent=False)
                    new_id = dig(body, str(self.get("id_path", "id")))
                elif operation == "update":
                    path = str(self.get("update_path")).format(object=object_name.rstrip("/"), id=rid)
                    self._request(str(self.get("update_method", "PATCH")), path, json=self._body(payload))
                    new_id = rid
                else:
                    ext = rec.get(id_param) if id_param else None
                    path = str(self.get("upsert_path")).format(object=object_name.rstrip("/"), ext_id=ext)
                    body = self._request(str(self.get("update_method", "PATCH")), path, json=self._body(payload))
                    new_id = dig(body, str(self.get("id_path", "id"))) or ext
                results.append({"responseStatus": "SUCCESS", "data": {"id": "" if new_id is None else str(new_id)}})
            except ConnectorError as exc:
                results.append({"responseStatus": "FAILURE",
                                "errors": exc.errors or [{"type": "API_ERROR", "message": str(exc)}]})
        return results

    def get_record(self, object_name: str, record_id: str) -> dict:
        body = self._request("GET", f"{object_name.rstrip('/')}/{record_id}")
        return _flatten(body) if isinstance(body, dict) else {}
