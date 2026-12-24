"""Local web UI + JSON API for the Sigcom Migration Workbench (standard library only).

Security model: the server binds to 127.0.0.1 by default, rejects requests whose Host header is
not a loopback name (DNS-rebinding protection) and requires an ``X-Sigcom-UI`` header on every
write (browsers cannot send it cross-origin without a CORS pre-flight, which is never granted).
Secrets typed into the UI are written to ``.env``; the YAML only ever holds ``${VAR}`` references.
"""
from __future__ import annotations

import collections
import io
import json
import logging
import mimetypes
import os
import re
import zipfile
import sys
import threading
import webbrowser
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable, Optional
from urllib.parse import parse_qs, unquote, urlparse

import yaml

from .. import TOOL_NAME, __version__
from ..config import (ConnectionConfig, _parse_object, connections_dir, load_mappings, load_settings,
                      valid_name)
from ..connectors import CONNECTOR_TYPES, connector_catalog
from ..errors import ConfigError, ConnectorError
from ..hub import ConnectionHub, load_plugins
from ..mapping_builder import draft_mapping, parse_yaml, render_yaml
from ..transforms import REGISTRY
from . import auth as authmod
from .auth import Auth, AuthError
from .jobs import JobManager
from .tools import ToolError, ToolsMixin

log = logging.getLogger("sigcom.web")
STATIC = Path(__file__).parent / "static"
KEEP = "__keep__"
LOOPBACK = {"127.0.0.1", "localhost", "::1"}


class LogBuffer(logging.Handler):
    """Keeps the last few thousand log lines in memory so the UI can show the server log (also when SMW runs
    without a console window). Each line gets a sequence number so the page can ask for 'only what is new'."""

    def __init__(self, capacity: int = 3000):
        super().__init__(logging.INFO)
        self.lines: "collections.deque[tuple[int, str]]" = collections.deque(maxlen=capacity)
        self.seq = 0
        self._lock2 = threading.Lock()
        self.setFormatter(logging.Formatter("%(asctime)s %(levelname)-7s %(name)s: %(message)s"))

    def emit(self, record: logging.LogRecord) -> None:
        try:
            text = self.format(record)
        except Exception:
            return
        with self._lock2:
            for part in text.splitlines() or [""]:
                self.seq += 1
                self.lines.append((self.seq, part))

    def since(self, seq: int, limit: int = 1000) -> dict:
        with self._lock2:
            rows = [(n, t) for n, t in self.lines if n > seq]
            first = self.lines[0][0] if self.lines else 1
        if len(rows) > limit:
            rows = rows[-limit:]
        return {"lines": [t for _, t in rows], "next": rows[-1][0] if rows else max(seq, self.seq),
                "dropped": seq > 0 and seq < first - 1}


LOG_BUFFER = LogBuffer()


class ApiError(Exception):
    def __init__(self, message: str, status: int = 400):
        super().__init__(message)
        self.status = status


# --------------------------------------------------------------------------- .env handling

def _env_path() -> Path:
    return Path.cwd() / ".env"


def _env_quote(value: str) -> str:
    if re.fullmatch(r"[A-Za-z0-9_@%+=:,./-]*", value):
        return value
    return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'


def update_env(changes: dict[str, Optional[str]]) -> None:
    """Set (or, with None, remove) variables in .env, preserving every other line."""
    path = _env_path()
    lines = path.read_text(encoding="utf-8").splitlines() if path.is_file() else []
    pending = dict(changes)
    out: list[str] = []
    for line in lines:
        m = re.match(r"^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=", line)
        if m and m.group(1) in pending:
            value = pending.pop(m.group(1))
            if value is not None:
                out.append(f"{m.group(1)}={_env_quote(value)}")
        else:
            out.append(line)
    out += [f"{k}={_env_quote(v)}" for k, v in pending.items() if v is not None]
    path.write_text("\n".join(out) + "\n", encoding="utf-8")
    for k, v in changes.items():
        if v is None:
            os.environ.pop(k, None)
        else:
            os.environ[k] = v


def _env_var_name(connection: str, param: str) -> str:
    return "SIGCOM_" + re.sub(r"[^A-Za-z0-9]", "_", f"{connection}_{param}").upper()


_REF = re.compile(r"^\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-[^}]*)?\}$")


# --------------------------------------------------------------------------- application

class App(ToolsMixin):
    def __init__(self, settings_path: str):
        self.settings_path = str(settings_path)
        self.jobs = JobManager(self.settings_path)
        self._write_lock = threading.Lock()
        base = Path(self.settings_path).resolve().parent
        try:
            out_dir = Path(load_settings(self.settings_path).run.output_dir)
        except Exception:
            out_dir = Path("output")
        self.auth = Auth(base / "users.json", out_dir / "audit_log.jsonl")
        self.jobs.audit = self.auth.audit

    def _user_view(self) -> Optional[dict]:
        u = authmod.current_user()
        if not u:
            return None
        try:
            return {**u, **{k: v for k, v in self.auth.profile(u["username"]).items() if k in ("full_name", "email")}}
        except AuthError:
            return u

    def audit(self, action: str, detail: str = "") -> None:
        self.auth.audit(authmod.current_name(), action, detail)

    # -- users (admin) and own account
    def users_list(self) -> dict:
        self.require_admin()
        return {"users": self.auth.list_users()}

    def users_create(self, body: dict) -> dict:
        self.require_admin()
        u = self.auth.create_user(str(body.get("username") or ""), str(body.get("password") or ""), str(body.get("role") or "user"),
                                  str(body.get("full_name") or ""), str(body.get("email") or ""), bool(body.get("must_change")))
        self.audit("user_created", f"{u['username']} ({u['role']})")
        return u

    def users_update(self, name: str, body: dict) -> dict:
        self.require_admin()
        u = self.auth.update_user(name, role=body.get("role") or None, password=body.get("password") or None,
                                  full_name=body.get("full_name"), email=body.get("email"), disabled=body.get("disabled"),
                                  must_change=body.get("must_change"), acting=authmod.current_name())
        changed = [k for k in ("role", "password", "full_name", "email", "disabled", "must_change") if body.get(k) is not None and body.get(k) != ""]
        self.audit("user_updated", f"{name}: " + ", ".join(changed) + (" (account " + ("disabled" if body.get("disabled") else "enabled") + ")" if "disabled" in body else ""))
        return u

    def me(self) -> dict:
        u = authmod.current_user()
        if not u:
            raise ApiError("Sign in to continue", 401)
        return self.auth.profile(u["username"])

    def me_update(self, body: dict) -> dict:
        u = authmod.current_user()
        out = self.auth.update_profile(u["username"], body.get("full_name"), body.get("email"))
        self.audit("profile_updated", "")
        return out

    def users_delete(self, name: str) -> dict:
        self.require_admin()
        self.auth.delete_user(name, authmod.current_name())
        self.audit("user_deleted", name)
        return {"deleted": name}

    def save_connection_audited(self, name: str, body: dict) -> dict:
        self.require_admin()
        out = self.save_connection(name, body)
        self.audit("connection_saved", f"{name} ({body.get('type')})")
        return out

    def delete_connection_audited(self, name: str) -> dict:
        self.require_admin()
        out = self.delete_connection(name)
        self.audit("connection_deleted", name)
        return out

    @staticmethod
    def require_admin() -> None:
        u = authmod.current_user()
        if not u or u["role"] != "admin":
            raise ApiError("Only an administrator can do this", 403)

    # -- helpers
    def settings(self):
        s = load_settings(self.settings_path)
        load_plugins(s)
        return s

    def mapping_files(self, settings) -> dict[str, dict]:
        """name -> {file, path, mapping (raw dict) | None, error | None, editable}"""
        out: dict[str, dict] = {}
        for path in sorted(list(settings.run.mapping_dir.glob("*.yaml")) + list(settings.run.mapping_dir.glob("*.yml"))):
            try:
                raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
                if isinstance(raw, dict) and "objects" in raw:
                    for item in raw["objects"]:
                        obj = _parse_object(item, path.name)
                        out[obj.name] = {"file": path.name, "path": path, "mapping": item, "error": None, "editable": False}
                else:
                    obj = _parse_object(raw, path.name)
                    out[obj.name] = {"file": path.name, "path": path, "mapping": raw, "error": None, "editable": True}
            except (ConfigError, yaml.YAMLError, AttributeError, TypeError) as exc:
                out[f"! {path.stem}"] = {"file": path.name, "path": path, "mapping": None, "error": str(exc), "editable": True}
        return out

    def connection_view(self, cfg: ConnectionConfig, settings) -> dict:
        cls = CONNECTOR_TYPES.get(cfg.type)
        params_schema = cls.params if cls else []
        shown: dict[str, Any] = {}
        secrets: dict[str, bool] = {}
        for p in params_schema:
            raw = cfg.raw.get(p["name"])
            if p["type"] == "password":
                resolved = cfg.params.get(p["name"])
                secrets[p["name"]] = bool(resolved)
            elif raw is not None:
                shown[p["name"]] = raw
        return {"name": cfg.name, "type": cfg.type, "origin": cfg.origin, "params": shown, "secrets": secrets,
                "kinds": list(cls.kinds) if cls else [], "known_type": cls is not None,
                "is_default_source": cfg.name == settings.default_source,
                "is_default_target": cfg.name == settings.default_target}

    def mapping_summary(self, name: str, info: dict) -> dict:
        m = info["mapping"] or {}
        return {"name": name if info["mapping"] else info["file"], "file": info["file"], "error": info["error"],
                "editable": info["editable"], "enabled": m.get("enabled", True),
                "source_connection": m.get("source_connection"), "source_object": m.get("source_object") or m.get("source_file"),
                "target_connection": m.get("target_connection"), "target_object": m.get("target_object"),
                "operation": m.get("operation", "upsert"), "load_order": m.get("load_order", 100),
                "fields": len(m.get("fields") or [])}

    # -- GET /api/state
    def state(self) -> dict:
        settings = self.settings()
        files = self.mapping_files(settings)
        return {
            "tool": TOOL_NAME, "version": __version__, "settings_path": self.settings_path,
            "catalog": connector_catalog(),
            "connections": [self.connection_view(c, settings) for c in settings.connections.values()],
            "defaults": {"source": settings.default_source, "target": settings.default_target},
            "mappings": [self.mapping_summary(n, i) for n, i in files.items()],
            "transforms": sorted(REGISTRY),
            "output_dir": str(settings.run.output_dir),
            "user": self._user_view(),
        }

    # -- connections
    def reveal_secret(self, name: str, param: str) -> dict:
        """Return one saved secret so the edit form's eye button can show it (local UI only)."""
        cfg = self.settings().connections.get(name)
        cls = CONNECTOR_TYPES.get(cfg.type) if cfg else None
        if cfg is None or cls is None or not any(p["name"] == param and p["type"] == "password" for p in cls.params):
            raise ApiError("no such saved secret", 404)
        return {"value": str(cfg.params.get(param) or "")}

    def save_connection(self, name: str, body: dict) -> dict:
        if not valid_name(name):
            raise ApiError("connection name may only use letters, digits, '_', '-' and '.'")
        type_ = body.get("type")
        cls = CONNECTOR_TYPES.get(type_)
        if cls is None:
            raise ApiError(f"unknown connection type '{type_}'")
        incoming = body.get("params") or {}
        with self._write_lock:
            settings = self.settings()
            existing = settings.connections.get(name)
            old_raw = existing.raw if existing and existing.type == type_ else {}
            doc: dict[str, Any] = {"type": type_}
            env_changes: dict[str, Optional[str]] = {}
            for p in cls.params:
                key, value = p["name"], incoming.get(p["name"])
                if isinstance(value, str) and p["type"] != "password":
                    value = value.strip()
                    if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                        value = value[1:-1].strip()      # pasted "C:\path" with quotes
                if p["type"] == "password":
                    if value == KEEP:
                        if old_raw.get(key) not in (None, ""):
                            doc[key] = old_raw[key]
                    elif value:
                        if "\n" in str(value) or "\r" in str(value):
                            raise ApiError(f"{p['label']} must be a single line")
                        if _REF.match(str(value)):
                            doc[key] = str(value)
                        else:
                            var = _env_var_name(name, key)
                            env_changes[var] = str(value)
                            doc[key] = "${%s}" % var
                    continue
                if value in (None, ""):
                    continue
                if p["type"] == "bool":
                    doc[key] = value if isinstance(value, bool) else str(value).lower() in ("true", "1", "yes")
                elif p["type"] == "number":
                    try:
                        doc[key] = int(value) if float(value).is_integer() else float(value)
                    except (TypeError, ValueError):
                        raise ApiError(f"{p['label']} must be a number") from None
                else:
                    doc[key] = value
            if env_changes:
                update_env(env_changes)
            target = connections_dir(Path(self.settings_path)) / f"{name}.yaml"
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text("# Saved by the Sigcom web UI. Secrets live in .env and are referenced as ${VAR}.\n"
                              + yaml.safe_dump(doc, sort_keys=False, allow_unicode=True), encoding="utf-8")
            settings = self.settings()
            return self.connection_view(settings.connections[name], settings)

    def delete_connection(self, name: str) -> dict:
        with self._write_lock:
            settings = self.settings()
            cfg = settings.connections.get(name)
            if cfg is None:
                raise ApiError(f"connection '{name}' not found", 404)
            if cfg.origin == "settings":
                raise ApiError(f"'{name}' is defined in {Path(self.settings_path).name}; "
                               f"remove it there (the UI only manages connections it saved)")
            in_use = [m["name"] for m in self.state()["mappings"]
                      if name in (m["source_connection"], m["target_connection"])]
            if in_use:
                raise ApiError(f"connection '{name}' is used by mapping(s): {', '.join(in_use)}", 409)
            (connections_dir(Path(self.settings_path)) / f"{name}.yaml").unlink(missing_ok=True)
            refs = {m.group(1) for v in cfg.raw.values() if isinstance(v, str) and (m := _REF.match(v))
                    if m.group(1).startswith("SIGCOM_")}
            if refs:
                update_env({v: None for v in refs})
            return {"deleted": name, "reverted_to_settings_file": name in self.settings().connections}

    def _connector(self, name: str):
        settings = self.settings()
        if name not in settings.connections:
            raise ApiError(f"connection '{name}' not found", 404)
        return ConnectionHub(settings).get(name)

    def test_connection(self, name: str) -> dict:
        try:
            conn = self._connector(name)
            try:
                return {"ok": True, "message": conn.test()}
            finally:
                conn.close()
        except (ConnectorError, ConfigError) as exc:
            return {"ok": False, "message": str(exc)}
        except Exception as exc:  # driver missing, bad URL, ...
            return {"ok": False, "message": f"{type(exc).__name__}: {exc}"}

    def list_objects(self, name: str) -> dict:
        conn = self._connector(name)
        try:
            out = {"objects": conn.list_objects()}
            if conn.type in ("sql", "snowflake", "databricks"):
                from ..staging import table_kinds
                try:
                    out["kinds"] = table_kinds(conn)
                except Exception:      # the badges are a nicety; never block the table list
                    pass
            return out
        except (ConnectorError, ConfigError) as exc:
            raise ApiError(str(exc), 502) from None
        finally:
            conn.close()

    def list_fields(self, name: str, object_name: str) -> dict:
        conn = self._connector(name)
        try:
            return {"fields": conn.describe_object(object_name)}
        except (ConnectorError, ConfigError, FileNotFoundError) as exc:
            raise ApiError(str(exc), 502) from None
        finally:
            conn.close()

    def drop_table(self, name: str, table: str) -> dict:
        from ..staging import drop_table
        conn = self._connector(name)
        try:
            drop_table(conn, table)
        except (ConnectorError, ConfigError) as exc:
            raise ApiError(str(exc), 400) from None
        finally:
            conn.close()
        self.audit("table_deleted", f"{name}: {table}")
        return {"deleted": table}

    def sample_rows(self, name: str, q: dict) -> dict:
        from ..connectors.sql import SqlConnector
        from ..staging import sample_rows
        table, text = (q.get("table") or [""])[0], (q.get("q") or [""])[0].strip()
        limit = int((q.get("limit") or ["15"])[0])
        conn = self._connector(name)
        try:
            if isinstance(conn, SqlConnector):
                return sample_rows(conn, table, text, limit)
            rows, cols = [], []                # files, REST, Salesforce...: scan the first rows and filter here
            reader = conn.open(table)
            cols = list(reader.headers)
            for _, row, err in reader.rows():
                if err or (text and text.lower() not in " ".join(str(v) for v in row.values()).lower()):
                    continue
                rows.append({h: row.get(h.lower(), "") or "" for h in cols})
                if len(rows) >= max(1, min(limit, 100)):
                    break
            return {"columns": cols, "rows": rows}
        except (ConnectorError, ConfigError, FileNotFoundError) as exc:
            raise ApiError(str(exc), 502) from None
        finally:
            conn.close()

    def extract_preview(self, body: dict) -> dict:
        """First rows of what an extract would copy, with the chosen columns, query and filters applied, so a
        custom query or a filter can be checked before anything is written."""
        from ..staging import open_extract_reader
        from ..transformer import passes_filters
        for key in ("source_connection", "source_object"):
            if not body.get(key):
                raise ApiError(f"'{key}' is required")
        limit = max(1, min(int(body.get("limit") or 20), 100))
        cols = body.get("columns") or None
        src = self._connector(body["source_connection"])
        try:
            if "source" not in src.kinds:
                raise ApiError("choose a connection that can act as a source")
            reader, left = open_extract_reader(src, str(body["source_object"]), cols, body.get("filters"))
            shown = [h for h in reader.headers if not cols or h in cols]
            rows, scanned = [], 0
            for _, row, err in reader.rows():
                scanned += 1
                if err or (left and not passes_filters(row, left)):
                    if scanned >= 20000:
                        break
                    continue
                rows.append([row.get(h.lower()) or "" for h in shown])
                if len(rows) >= limit or scanned >= 20000:
                    break
            return {"columns": shown, "rows": rows, "scanned": scanned,
                    "filtered_in_source": bool(body.get("filters")) and not left,
                    "note": "Only the first 20,000 rows were searched." if scanned >= 20000 and len(rows) < limit else ""}
        except (ConnectorError, ConfigError, FileNotFoundError) as exc:
            raise ApiError(str(exc), 400) from None
        finally:
            src.close()

    def run_sql(self, name: str, body: dict) -> dict:
        from ..staging import run_sql
        conn = self._connector(name)
        try:
            return run_sql(conn, str(body.get("sql") or ""), int(body.get("max_rows") or 500))
        except (ConnectorError, ConfigError) as exc:
            raise ApiError(str(exc), 400) from None
        finally:
            conn.close()

    # -- mappings
    def get_mapping(self, name: str) -> dict:
        info = self.mapping_files(self.settings()).get(name)
        if info is None or info["mapping"] is None:
            raise ApiError(f"mapping '{name}' not found", 404)
        return {"name": name, "file": info["file"], "editable": info["editable"], "mapping": info["mapping"],
                "text": info["path"].read_text(encoding="utf-8")}

    def save_mapping(self, name: str, body: dict) -> dict:
        if not valid_name(name):
            raise ApiError("mapping name may only use letters, digits, '_', '-' and '.'")
        try:
            raw = parse_yaml(body["text"]) if "text" in body else dict(body.get("mapping") or {})
            raw["name"] = name if "text" not in body else raw.get("name", name)
            _parse_object(raw, f"{name}.yaml")           # full validation of the new document
        except ConfigError as exc:
            raise ApiError(str(exc)) from None
        with self._write_lock:
            settings = self.settings()
            files = self.mapping_files(settings)
            current = files.get(raw["name"])
            if current is not None and not current["editable"]:
                raise ApiError(f"'{raw['name']}' lives in a multi-object file ({current['file']}); edit that file by hand")
            path = current["path"] if current else settings.run.mapping_dir / f"{raw['name']}.yaml"
            path.parent.mkdir(parents=True, exist_ok=True)
            text = body["text"] if "text" in body else render_yaml(raw)
            path.write_text(text, encoding="utf-8")
            warnings = []
            try:
                load_mappings(settings.run.mapping_dir)  # cross-mapping checks (load order, lookups)
            except ConfigError as exc:
                warnings.append(str(exc))
            return {"saved": raw["name"], "file": path.name, "warnings": warnings}

    def delete_mapping(self, name: str) -> dict:
        with self._write_lock:
            info = self.mapping_files(self.settings()).get(name)
            if info is None:
                raise ApiError(f"mapping '{name}' not found", 404)
            if not info["editable"]:
                raise ApiError(f"'{name}' lives in a multi-object file; edit {info['file']} by hand")
            info["path"].unlink()
            return {"deleted": name}

    def draft(self, body: dict) -> dict:
        for key in ("source_connection", "source_object", "target_connection", "target_object"):
            if not body.get(key):
                raise ApiError(f"'{key}' is required")
        src = self._connector(body["source_connection"])
        tgt = self._connector(body["target_connection"])
        try:
            if "source" not in src.kinds or "target" not in tgt.kinds:
                raise ApiError("choose a connection that can act as a source and one that can act as a target")
            reader = src.open(body["source_object"])
            meta = tgt.get_object_metadata(body["target_object"]) if hasattr(tgt, "get_object_metadata") else {}
            fields = meta.get("fields") or [{"name": f["name"], "type": f["type"], "required": f["required"]}
                                            for f in tgt.describe_object(body["target_object"])]
            name = body.get("name") or re.sub(r"[^A-Za-z0-9_]", "_", str(body["target_object"]).strip("/"))[:40] or "mapping"
            result = draft_mapping(
                name=name, source_connection=body["source_connection"], source_object=body["source_object"],
                source_columns=reader.headers, target_connection=body["target_connection"],
                target_object=body["target_object"], target_fields=fields,
                target_operations=tuple(getattr(tgt, "operations", ("create", "upsert", "update"))),
                system_fields=frozenset(getattr(tgt, "system_fields", ())),
                salesforce_ids=reader.normalize_ids)
            result["source_columns"] = reader.headers
            result["target_fields"] = [{"name": f["name"], "type": f.get("type", ""), "required": bool(f.get("required"))}
                                       for f in fields]
            return result
        except (ConnectorError, ConfigError, FileNotFoundError) as exc:
            raise ApiError(str(exc), 502) from None
        finally:
            src.close()
            tgt.close()

    # -- jobs & runs
    def start_job(self, body: dict) -> dict:
        action = body.get("action")
        params = {"objects": body.get("objects") or None, "dry_run": bool(body.get("dry_run", True)),
                  "remote": bool(body.get("remote")), "resume": bool(body.get("resume")),
                  "confirm": bool(body.get("confirm")), "results_connection": body.get("results_connection") or None}
        if action == "extract":
            params = {"extract": body.get("extract") or {}}
        if action == "transform":
            params = {"transform": body.get("transform") or {}}
        if action == "run" and not params["dry_run"] and not params["confirm"]:
            raise ApiError("a live load must be confirmed", 400)
        try:
            job = self.jobs.start(action, params, authmod.current_name())
            return job.snapshot()
        except ConfigError as exc:
            raise ApiError(str(exc), 409) from None

    def server_log(self, q: dict) -> dict:
        self.require_admin()
        try:
            since = int((q.get("since") or ["0"])[0])
        except ValueError:
            since = 0
        out = LOG_BUFFER.since(since)
        out["log_file"] = str(Path("output") / "smw-server.log") if (Path("output") / "smw-server.log").exists() else ""
        return out

    def stop_server(self, body: dict) -> dict:
        """Shut the whole tool down (administrators only). Refuses while a job is running unless forced."""
        self.require_admin()
        running = self.jobs.current()
        if running is not None and not body.get("force"):
            raise ApiError("A job is still running. Cancel it first, or stop anyway.", 409)
        self.auth.audit(authmod.current_name(), "server_stopped", "from the UI")
        httpd = getattr(self, "httpd", None)
        if httpd is not None:
            threading.Timer(0.6, httpd.shutdown).start()      # after this response has been sent
        return {"ok": True}

    def cancel_job(self, job_id: str) -> dict:
        try:
            return self.jobs.cancel(job_id, authmod.current_name()).snapshot()
        except ConfigError as exc:
            raise ApiError(str(exc), 409) from None

    def get_job(self, job_id: str, since: int) -> dict:
        job = self.jobs.jobs.get(job_id)
        if job is None:
            raise ApiError("job not found", 404)
        return job.snapshot(since)

    def runs(self) -> dict:
        root = Path(self.settings().run.output_dir)
        out = []
        for d in sorted((p for p in root.iterdir() if p.is_dir()), key=lambda p: p.name, reverse=True) if root.is_dir() else []:
            summary = self._summary(d)
            out.append({"id": d.name, "dry_run": d.name.endswith("_dryrun"),
                        "objects": [o["object"] for o in (summary or {}).get("objects", [])],
                        "loaded": sum(o.get("loaded", 0) for o in (summary or {}).get("objects", [])),
                        "failed": sum(o.get("load_failed", 0) + o.get("rejected", 0) + o.get("duplicates", 0)
                                      for o in (summary or {}).get("objects", [])),
                        "has_summary": summary is not None})
        return {"runs": out}

    def report(self, q: dict) -> dict:
        """Extract or load report read from the staging tables, filtered by date range, status and text."""
        from ..staging import extract_tables, report_rows, table_rows

        def one(key: str) -> str:
            return ((q.get(key) or [""])[0] or "").strip()
        kind, status, text, table = one("type") or "load", one("status"), one("text").lower(), one("table")
        date_from, date_to, mode = one("from"), one("to"), one("mode")      # dates are YYYY-MM-DD, inclusive
        limit = int(one("limit") or 0)
        if kind == "activity":                 # who did what, from the audit trail
            rows = self.auth.activity()
            if one("user"):
                rows = [r for r in rows if r["user"] == one("user")]
            if date_from:
                rows = [r for r in rows if r["when"][:10] >= date_from]
            if date_to:
                rows = [r for r in rows if r["when"][:10] <= date_to]
            if text:
                rows = [r for r in rows if text in " ".join(r.values()).lower()]
            rows.sort(key=lambda r: r["when"], reverse=True)
            total = len(rows)
            return {"type": kind, "table": "", "tables": [], "columns": ["when", "user", "action", "detail"],
                    "rows": rows[:limit] if limit else rows, "total": total}
        if kind not in ("extract", "load"):
            raise ApiError("type must be 'extract', 'load' or 'activity'")
        conn = self._connector(one("connection"))
        tables: list[str] = []
        try:
            if kind == "extract":
                tables = extract_tables(conn)
            if kind == "extract" and table:       # the actual rows of one extracted table
                columns, rows = table_rows(conn, table)
                when, state = "_extracted_at", "_extract_status"
                rows = [r for r in rows if not status or (r.get(state) == "failed") == (status == "failed")]
            else:
                columns, rows = report_rows(conn, kind)
                when, state = ("extracted_at" if kind == "extract" else "run_at"), "status"
                if status in ("ok", "failed"):
                    rows = [r for r in rows if r.get(state) == status]
        except (ConnectorError, ConfigError) as exc:
            raise ApiError(str(exc), 400) from None
        finally:
            conn.close()
        if mode in ("live", "dry run"):
            rows = [r for r in rows if r.get("type") == mode]
        if date_from:
            rows = [r for r in rows if r[when][:10] >= date_from]
        if date_to:
            rows = [r for r in rows if r[when][:10] <= date_to]
        if text:
            rows = [r for r in rows if text in " ".join(str(v) for v in r.values()).lower()]
        if not (kind == "extract" and table):
            rows.sort(key=lambda r: r[when], reverse=True)
        picked = {k for k in q.get("pick", []) if k}          # only these rows (the ticked checkboxes), if any
        if picked:
            rows = [r for r in rows if _report_key(kind, r, table) in picked]
        total = len(rows)
        if limit:
            rows = rows[:limit]
        return {"type": kind, "table": table, "tables": tables, "columns": columns, "rows": rows, "total": total}

    @staticmethod
    def _summary(run_dir: Path) -> Optional[dict]:
        try:
            return json.loads((run_dir / "run_summary.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None

    def run_dir(self, run_id: str) -> Path:
        root = Path(self.settings().run.output_dir).resolve()
        path = (root / run_id).resolve()
        if root not in path.parents or not path.is_dir():
            raise ApiError("run not found", 404)
        return path

    def run_detail(self, run_id: str) -> dict:
        d = self.run_dir(run_id)
        files = sorted(str(p.relative_to(d)).replace("\\", "/") for p in d.rglob("*") if p.is_file() and not _internal(p))
        return {"id": run_id, "summary": self._summary(d), "files": [{"path": f, "size": (d / f).stat().st_size} for f in files]}

    def run_file(self, run_id: str, rel: str) -> Path:
        d = self.run_dir(run_id)
        path = (d / rel).resolve()
        if d not in path.parents or not path.is_file():
            raise ApiError("file not found", 404)
        return path


# --------------------------------------------------------------------------- HTTP plumbing

Route = tuple[str, "re.Pattern[str]", Callable]


def build_routes(app: App) -> list[Route]:
    def R(method: str, pattern: str, fn: Callable) -> Route:
        return method, re.compile(f"^{pattern}$"), fn

    return [
        R("GET", r"/api/state", lambda m, q, b: app.state()),
        R("PUT", r"/api/connections/([^/]+)", lambda m, q, b: app.save_connection_audited(m[0], b)),
        R("DELETE", r"/api/connections/([^/]+)", lambda m, q, b: app.delete_connection_audited(m[0])),
        R("GET", r"/api/me", lambda m, q, b: app.me()),
        R("PUT", r"/api/me", lambda m, q, b: app.me_update(b)),
        R("GET", r"/api/users", lambda m, q, b: app.users_list()),
        R("POST", r"/api/users", lambda m, q, b: app.users_create(b)),
        R("PUT", r"/api/users/([^/]+)", lambda m, q, b: app.users_update(m[0], b)),
        R("DELETE", r"/api/users/([^/]+)", lambda m, q, b: app.users_delete(m[0])),
        R("POST", r"/api/connections/([^/]+)/test", lambda m, q, b: app.test_connection(m[0])),
        R("GET", r"/api/connections/([^/]+)/objects", lambda m, q, b: app.list_objects(m[0])),
        R("GET", r"/api/connections/([^/]+)/fields", lambda m, q, b: app.list_fields(m[0], (q.get("object") or [""])[0])),
        R("DELETE", r"/api/connections/([^/]+)/tables/([^/]+)", lambda m, q, b: app.drop_table(m[0], m[1])),
        R("GET", r"/api/connections/([^/]+)/sample-rows", lambda m, q, b: app.sample_rows(m[0], q)),
        R("POST", r"/api/connections/([^/]+)/sql", lambda m, q, b: app.run_sql(m[0], b)),
        R("GET", r"/api/mappings/([^/]+)", lambda m, q, b: app.get_mapping(m[0])),
        R("PUT", r"/api/mappings/([^/]+)", lambda m, q, b: app.save_mapping(m[0], b)),
        R("DELETE", r"/api/mappings/([^/]+)", lambda m, q, b: app.delete_mapping(m[0])),
        R("GET", r"/api/connections/([^/]+)/field-details", lambda m, q, b: app.field_details(m[0], (q.get("object") or [""])[0])),
        R("GET", r"/api/connections/([^/]+)/secret/([^/]+)", lambda m, q, b: (app.require_admin(), app.reveal_secret(m[0], m[1]))[1]),
        R("POST", r"/api/fieldmap", lambda m, q, b: app.field_map(b)),
        R("POST", r"/api/lov", lambda m, q, b: app.lov(b)),
        R("POST", r"/api/extract/preview", lambda m, q, b: app.extract_preview(b)),
        R("POST", r"/api/transform/preview", lambda m, q, b: app.preview_transform(b)),
        R("GET", r"/api/transformations", lambda m, q, b: app.list_setups()),
        R("GET", r"/api/transformations/([^/]+)", lambda m, q, b: app.get_setup(m[0])),
        R("PUT", r"/api/transformations/([^/]+)", lambda m, q, b: app.save_setup(m[0], b)),
        R("DELETE", r"/api/transformations/([^/]+)", lambda m, q, b: app.delete_setup(m[0])),
        R("GET", r"/api/templates", lambda m, q, b: app.list_templates()),
        R("GET", r"/api/templates/([^/]+)", lambda m, q, b: app.get_template(m[0])),
        R("PUT", r"/api/templates/([^/]+)", lambda m, q, b: app.save_template(m[0], b)),
        R("DELETE", r"/api/templates/([^/]+)", lambda m, q, b: app.delete_template(m[0])),
        R("POST", r"/api/draft", lambda m, q, b: app.draft(b)),
        R("POST", r"/api/mapping/render", lambda m, q, b: {"text": render_yaml(b.get("mapping") or {})}),
        R("POST", r"/api/mapping/parse", lambda m, q, b: _parse_text(b)),
        R("GET", r"/api/server/log", lambda m, q, b: app.server_log(q)),
        R("POST", r"/api/server/stop", lambda m, q, b: app.stop_server(b)),
        R("POST", r"/api/jobs", lambda m, q, b: app.start_job(b)),
        R("POST", r"/api/jobs/([a-f0-9]+)/cancel", lambda m, q, b: app.cancel_job(m[0])),
        R("GET", r"/api/jobs/([a-f0-9]+)", lambda m, q, b: app.get_job(m[0], int((q.get("from") or ["0"])[0]))),
        R("GET", r"/api/jobs", lambda m, q, b: {"current": (app.jobs.current().snapshot() if app.jobs.current() else None)}),
        R("GET", r"/api/report", lambda m, q, b: app.report(q)),
        R("GET", r"/api/runs", lambda m, q, b: app.runs()),
        R("GET", r"/api/runs/([^/]+)", lambda m, q, b: app.run_detail(m[0])),
    ]


def _internal(path: Path) -> bool:
    """The loader's own working files (raw results spool); the readable CSV of each is what users see."""
    return path.name.endswith(("_results.jsonl", "_results.json")) and path.with_suffix(".csv").exists()


def _report_key(kind: str, row: dict, table: str = "") -> str:
    if kind == "extract":
        return f"{row.get('_row_id', '')}|{row.get('_extracted_at', '')}" if table else row["table"]
    return f"{row['run_id']}|{row['object']}"


def _parse_text(body: dict) -> dict:
    try:
        return {"mapping": parse_yaml(body.get("text", ""))}
    except ConfigError as exc:
        raise ApiError(str(exc)) from None


def make_handler(app: App, port: int):
    routes = build_routes(app)

    class Handler(BaseHTTPRequestHandler):
        server_version = "Sigcom"

        def log_message(self, fmt, *args):  # quiet; the job log is what matters
            log.debug("%s - %s", self.address_string(), fmt % args)

        # -- response helpers
        def _send(self, status: int, body: bytes, ctype: str, extra: Optional[dict] = None) -> None:
            self.send_response(status)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; "
                             "script-src 'self' 'unsafe-inline'; connect-src 'self'; img-src 'self' data:")
            for k, v in (extra or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)

        def _json(self, status: int, payload: Any) -> None:
            self._send(status, json.dumps(payload, default=str).encode("utf-8"), "application/json; charset=utf-8")

        def _host_ok(self) -> bool:
            host = urlparse("//" + (self.headers.get("Host") or "")).hostname or ""
            return host in LOOPBACK or (bool(os.environ.get("SIGCOM_ALLOW_HOST")) and host == os.environ["SIGCOM_ALLOW_HOST"])

        # -- dispatch
        def _handle(self, method: str) -> None:
            if not self._host_ok():
                return self._json(HTTPStatus.FORBIDDEN, {"error": "unexpected Host header"})
            url = urlparse(self.path)
            path, query = unquote(url.path), parse_qs(url.query)
            if method != "GET" and self.headers.get("X-Sigcom-UI") != "1":
                return self._json(HTTPStatus.FORBIDDEN, {"error": "missing X-Sigcom-UI header"})
            token = Auth.token_from(self.headers.get("Cookie") or "")
            user = app.auth.user_for(token)
            authmod.set_current(user)
            public = method == "GET" and (path in ("/", "/index.html", "/logo.svg", "/logo-mark.svg", "/logo.png", "/api/auth/status")
                                          or path.startswith("/brands/"))
            try:
                if path.startswith("/api/auth/"):
                    return self._auth_route(method, path, token, user)
                if not public and user is None:
                    return self._json(401, {"error": "Sign in to continue", "auth": True})
                if user and user.get("must_change") and not public and path not in ("/api/state", "/api/me"):
                    return self._json(403, {"error": "Choose a new password before you continue.", "must_change": True})
                if method == "GET" and path in ("/", "/index.html"):
                    return self._send(200, (STATIC / "index.html").read_bytes(), "text/html; charset=utf-8")
                if method == "GET" and (m := re.match(r"^/brands/([a-z0-9_-]+\.(?:svg|png))$", path)):
                    f = STATIC / "brands" / m.group(1)
                    if not f.is_file():
                        return self._json(404, {"error": "no such logo"})
                    return self._send(200, f.read_bytes(), "image/png" if f.suffix == ".png" else "image/svg+xml")
                if method == "GET" and path in ("/logo.svg", "/logo-mark.svg", "/logo.png"):
                    ctype = "image/png" if path.endswith(".png") else "image/svg+xml"
                    return self._send(200, (STATIC / path.lstrip("/")).read_bytes(), ctype)
                if method == "GET" and path == "/api/report/download":
                    return self._serve_report(query)
                if method == "GET" and (m := re.match(r"^/api/runs/([^/]+)/zip$", path)):
                    return self._serve_zip(m.group(1))
                if method == "GET" and (m := re.match(r"^/api/runs/([^/]+)/file$", path)):
                    return self._serve_file(m.group(1), (query.get("path") or [""])[0], "preview" in query)
                body: dict = {}
                if method in ("POST", "PUT"):
                    length = int(self.headers.get("Content-Length") or 0)
                    if length > 5_000_000:
                        raise ApiError("request too large", 413)
                    raw = self.rfile.read(length) if length else b""
                    body = json.loads(raw.decode("utf-8")) if raw else {}
                    if not isinstance(body, dict):
                        raise ApiError("JSON object expected")
                for verb, pattern, fn in routes:
                    match = pattern.match(path)
                    if verb == method and match:
                        return self._json(200, fn(match.groups(), query, body))
                raise ApiError("not found", 404)
            except (ApiError, AuthError) as exc:
                self._json(exc.status, {"error": str(exc)})
            except ToolError as exc:
                self._json(exc.status, {"error": str(exc)})
            except (ConfigError, ConnectorError) as exc:
                self._json(400, {"error": str(exc)})
            except json.JSONDecodeError:
                self._json(400, {"error": "invalid JSON body"})
            except Exception as exc:  # last resort - keep the server alive and tell the UI
                log.exception("unhandled error on %s %s", method, path)
                self._json(500, {"error": f"{type(exc).__name__}: {exc}"})

        def _auth_route(self, method: str, path: str, token: Optional[str], user: Optional[dict]) -> None:
            body: dict = {}
            if method == "POST":
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length).decode("utf-8")) if 0 < length <= 10_000 else {}
            cookie = lambda v, age: {"Set-Cookie": f"{authmod.COOKIE}={v}; HttpOnly; SameSite=Strict; Path=/; Max-Age={age}"}
            ok = lambda payload, extra=None: self._send(200, json.dumps(payload).encode("utf-8"), "application/json; charset=utf-8", extra)
            try:
                if method == "GET" and path == "/api/auth/status":
                    return ok({"setup_needed": app.auth.needs_setup(), "user": user})
                if method == "POST" and path == "/api/auth/setup":
                    if not app.auth.needs_setup():
                        raise ApiError("Setup is already done - sign in instead", 409)
                    u = app.auth.create_user(str(body.get("username") or ""), str(body.get("password") or ""), "admin")
                    tok, _ = app.auth.login(u["username"], str(body.get("password") or ""), self.client_address[0])
                    app.auth.audit(u["username"], "setup", "first administrator created")
                    return ok({"user": {"username": u["username"], "role": u["role"], "must_change": bool(u.get("must_change"))}}, cookie(tok, authmod.SESSION_IDLE_SECONDS))
                if method == "POST" and path == "/api/auth/login":
                    name = str(body.get("username") or "")
                    try:
                        tok, u = app.auth.login(name, str(body.get("password") or ""), self.client_address[0])
                    except AuthError as exc:
                        app.auth.audit(name, "login_failed", str(exc))
                        raise
                    app.auth.audit(u["username"], "login", "")
                    return ok({"user": {"username": u["username"], "role": u["role"], "must_change": bool(u.get("must_change"))}}, cookie(tok, authmod.SESSION_IDLE_SECONDS))
                if method == "POST" and path == "/api/auth/logout":
                    app.auth.logout(token)
                    if user:
                        app.auth.audit(user["username"], "logout", "")
                    return ok({"ok": True}, cookie("", 0))
                if method == "POST" and path == "/api/auth/password":
                    if not user:
                        raise ApiError("Sign in to continue", 401)
                    app.auth.change_own_password(user["username"], str(body.get("current") or ""), str(body.get("new") or ""))
                    app.auth.audit(user["username"], "password_changed", "")
                    tok, _ = app.auth.login(user["username"], str(body.get("new") or ""), self.client_address[0])
                    return ok({"ok": True}, cookie(tok, authmod.SESSION_IDLE_SECONDS))
                raise ApiError("not found", 404)
            except AuthError as exc:
                self._json(exc.status, {"error": str(exc)})
            except ApiError as exc:
                self._json(exc.status, {"error": str(exc)})
            except (json.JSONDecodeError, UnicodeDecodeError):
                self._json(400, {"error": "invalid JSON body"})

        def _serve_report(self, query: dict) -> None:
            from ..xlsx import write_xlsx
            rep = app.report(query)
            fmt = ((query.get("format") or ["csv"])[0]).lower()
            cols, data = rep["columns"], [[r[c] for c in rep["columns"]] for r in rep["rows"]]
            name = re.sub(r"[^A-Za-z0-9._-]+", "_", ((query.get("filename") or [""])[0])).strip("._")[:100] or f"{rep['type']}-report"
            if fmt == "xlsx":
                return self._send(200, write_xlsx(cols, data, f"{rep['type'].title()} report"),
                                  "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                                  {"Content-Disposition": f'attachment; filename="{name}.xlsx"'})
            import csv as _csv
            buf = io.StringIO()
            w = _csv.writer(buf)
            w.writerow(cols)
            w.writerows(data)
            self._send(200, ("\ufeff" + buf.getvalue()).encode("utf-8"), "text/csv; charset=utf-8",
                       {"Content-Disposition": f'attachment; filename="{name}.csv"'})

        def _serve_zip(self, run_id: str) -> None:
            run_dir = app.run_dir(run_id)
            buf = io.BytesIO()
            with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
                for f in sorted(p for p in run_dir.rglob("*") if p.is_file() and not _internal(p)):
                    zf.write(f, f"{run_id}/{f.relative_to(run_dir).as_posix()}")
            self._send(200, buf.getvalue(), "application/zip",
                       {"Content-Disposition": f'attachment; filename="{run_id}.zip"'})

        def _serve_file(self, run_id: str, rel: str, preview: bool) -> None:
            path = app.run_file(run_id, rel)
            if preview:
                with path.open("rb") as fh:
                    data = fh.read(200_000)
                note = b"\n... (preview truncated, download the file for everything)\n" if path.stat().st_size > 200_000 else b""
                return self._send(200, data + note, "text/plain; charset=utf-8")
            ctype = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
            self._send(200, path.read_bytes(), ctype,
                       {"Content-Disposition": f'attachment; filename="{path.name}"'})

        def do_GET(self):
            self._handle("GET")

        def do_POST(self):
            self._handle("POST")

        def do_PUT(self):
            self._handle("PUT")

        def do_DELETE(self):
            self._handle("DELETE")

    return Handler


def create_server(settings_path: str, host: str = "127.0.0.1", port: int = 8765) -> ThreadingHTTPServer:
    root = logging.getLogger()
    if root.level == logging.NOTSET or root.level > logging.INFO:
        root.setLevel(logging.INFO)
    if str(Path.cwd()) not in sys.path:
        sys.path.insert(0, str(Path.cwd()))
    if LOG_BUFFER not in root.handlers:
        root.addHandler(LOG_BUFFER)
    app = App(settings_path)
    load_plugins(app.settings())
    server = ThreadingHTTPServer((host, port), make_handler(app, port))
    logging.getLogger("sigcom.server").info("%s started on %s:%s (settings: %s)", TOOL_NAME, host, port, settings_path)
    server.app = app  # type: ignore[attr-defined]
    app.httpd = server
    return server


def serve(settings_path: str, host: str = "127.0.0.1", port: int = 8765, open_browser: bool = True) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(name)s: %(message)s")
    logging.getLogger("urllib3").setLevel(logging.WARNING)
    logging.getLogger("sigcom.web").setLevel(logging.WARNING)
    server = create_server(settings_path, host, port)
    url = f"http://{'localhost' if host in ('127.0.0.1', '::1') else host}:{port}/"
    if host not in ("127.0.0.1", "localhost", "::1"):
        print(f"WARNING: listening on {host} - anyone who can reach this port can run migrations. "
              f"Users must sign in, but traffic is not encrypted: put it behind HTTPS or use an SSH tunnel.")
    print(f"{TOOL_NAME} UI running at {url}  (Ctrl+C to stop)")
    if open_browser:
        threading.Timer(0.6, lambda: webbrowser.open(url)).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped.")
    finally:
        server.server_close()
