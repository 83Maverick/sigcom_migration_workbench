"""Sign-in for the SMW web UI: local accounts, signed-in sessions and an audit trail (standard library only).

* Accounts live in ``users.json`` next to the settings file. Passwords are stored as salted scrypt hashes.
* A session is an unguessable token in an HttpOnly, SameSite=Strict cookie; it is kept in memory, so
  restarting the server signs everyone out.
* Roles: ``admin`` (manages users and connections) and ``user`` (runs Extract / Transform / Load, views Results).
* Every sign-in, user change, connection change and job is appended to ``audit_log.jsonl`` in the output folder.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import logging
import os
import re
import secrets
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Optional

COOKIE = "smw_session"
ROLES = ("admin", "user")
SESSION_IDLE_SECONDS = 8 * 3600
USERNAME = re.compile(r"^[A-Za-z0-9_.@-]{3,64}$")
MIN_PASSWORD = 8
MAX_FAILS, LOCK_SECONDS = 5, 60


class AuthError(Exception):
    def __init__(self, message: str, status: int = 400):
        super().__init__(message)
        self.status = status


# thread-local "who is making this request", set by the HTTP handler and read by App / JobManager
_current = threading.local()


def set_current(user: Optional[dict]) -> None:
    _current.user = user


def current_user() -> Optional[dict]:
    return getattr(_current, "user", None)


def current_name() -> str:
    u = current_user()
    return u["username"] if u else ""


def hash_password(password: str) -> str:
    salt = secrets.token_bytes(16)
    digest = hashlib.scrypt(password.encode("utf-8"), salt=salt, n=2 ** 14, r=8, p=1, dklen=32)
    return f"scrypt$16384$8$1${salt.hex()}${digest.hex()}"


def verify_password(password: str, stored: str) -> bool:
    try:
        _, n, r, p, salt, digest = stored.split("$")
        got = hashlib.scrypt(password.encode("utf-8"), salt=bytes.fromhex(salt), n=int(n), r=int(r), p=int(p), dklen=len(digest) // 2)
        return hmac.compare_digest(got.hex(), digest)
    except (ValueError, TypeError):
        return False


class Auth:
    def __init__(self, users_path: Path, audit_path: Path):
        self.users_path, self.audit_path = Path(users_path), Path(audit_path)
        self._lock = threading.Lock()
        self._sessions: dict[str, dict] = {}
        self._fails: dict[str, tuple[int, float]] = {}

    # ------------------------------------------------------------------ users file
    def _load(self) -> dict[str, dict]:
        try:
            return json.loads(self.users_path.read_text(encoding="utf-8")).get("users", {})
        except (OSError, ValueError):
            return {}

    def _save(self, users: dict[str, dict]) -> None:
        self.users_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.users_path.with_suffix(".tmp")
        tmp.write_text(json.dumps({"users": users}, indent=2), encoding="utf-8")
        os.replace(tmp, self.users_path)
        try:
            os.chmod(self.users_path, 0o600)
        except OSError:
            pass

    @staticmethod
    def _view(u: dict) -> dict:
        return {"username": u["username"], "role": u["role"], "created": u.get("created", ""), "last_login": u.get("last_login", ""),
                "full_name": u.get("full_name", ""), "email": u.get("email", ""), "disabled": bool(u.get("disabled")),
                "must_change": bool(u.get("must_change"))}

    def profile(self, username: str) -> dict:
        u = self._load().get(username)
        if u is None:
            raise AuthError("No such user", 404)
        return self._view(u)

    def update_profile(self, username: str, full_name: Optional[str], email: Optional[str]) -> dict:
        with self._lock:
            users = self._load()
            u = users.get(username)
            if u is None:
                raise AuthError("No such user", 404)
            self._set_contact(u, full_name, email)
            self._unique_identity(users, u)
            self._save(users)
            return self._view(u)

    @staticmethod
    def _unique_identity(users: dict, u: dict) -> None:
        """Sign-in accepts a username or an email, so neither may point at two accounts: an email can belong
        to one account only, and no username may equal someone else's email (or the other way round)."""
        mail, name = (u.get("email") or "").lower(), u["username"].lower()
        for other in users.values():
            if other is u or other["username"] == u["username"]:
                continue
            if mail and mail in ((other.get("email") or "").lower(), other["username"].lower()):
                raise AuthError(f"The email {u['email']} is already used by another account", 409)
            if name == (other.get("email") or "").lower():
                raise AuthError(f"'{u['username']}' is already another account's email address", 409)

    @staticmethod
    def _set_contact(u: dict, full_name: Optional[str], email: Optional[str]) -> None:
        if full_name is not None:
            u["full_name"] = str(full_name).strip()[:100]
        if email is not None:
            email = str(email).strip()[:150]
            if email and not re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", email):
                raise AuthError("That email address does not look right")
            u["email"] = email

    def active_sessions(self) -> dict[str, int]:
        now, out = time.time(), {}
        with self._lock:
            for s in self._sessions.values():
                if now - s["seen"] <= SESSION_IDLE_SECONDS:
                    out[s["username"]] = out.get(s["username"], 0) + 1
        return out

    def needs_setup(self) -> bool:
        return not self._load()

    def list_users(self) -> list[dict]:
        last = {}
        for e in self.activity():              # last thing each person did (audit log is oldest first)
            last[e["user"]] = e["when"]
        sessions = self.active_sessions()
        out = []
        for u in self._load().values():
            v = self._view(u)
            v["last_activity"] = last.get(u["username"], "")
            v["online"] = sessions.get(u["username"], 0)
            out.append(v)
        return sorted(out, key=lambda u: u["username"].lower())

    @staticmethod
    def _check(username: str, password: Optional[str], role: Optional[str] = None) -> None:
        if not USERNAME.match(username or ""):
            raise AuthError("Username must be 3-64 characters: letters, digits, . _ - @")
        if password is not None and len(password) < MIN_PASSWORD:
            raise AuthError(f"Password must be at least {MIN_PASSWORD} characters")
        if role is not None and role not in ROLES:
            raise AuthError("Role must be admin or user")

    def create_user(self, username: str, password: str, role: str = "user", full_name: str = "", email: str = "",
                    must_change: bool = False) -> dict:
        username = (username or "").strip()
        self._check(username, password, role)
        with self._lock:
            users = self._load()
            if any(k.lower() == username.lower() for k in users):
                raise AuthError(f"User '{username}' already exists", 409)
            users[username] = {"username": username, "role": role, "password": hash_password(password),
                               "created": datetime.now().isoformat(timespec="seconds"), "must_change": bool(must_change)}
            self._set_contact(users[username], full_name, email)
            self._unique_identity(users, users[username])
            self._save(users)
            return self._view(users[username])

    def update_user(self, username: str, role: Optional[str] = None, password: Optional[str] = None,
                    full_name: Optional[str] = None, email: Optional[str] = None, disabled: Optional[bool] = None,
                    must_change: Optional[bool] = None, acting: str = "") -> dict:
        with self._lock:
            users = self._load()
            u = users.get(username)
            if u is None:
                raise AuthError("No such user", 404)
            self._check(username, password, role)
            if role is not None:
                if u["role"] == "admin" and role != "admin" and sum(1 for x in users.values() if x["role"] == "admin") <= 1:
                    raise AuthError("There must be at least one admin")
                u["role"] = role
                for s in self._sessions.values():
                    if s["username"] == username:
                        s["role"] = role
            if full_name is not None or email is not None:
                self._set_contact(u, full_name, email)
                self._unique_identity(users, u)
            if disabled is not None:
                if disabled:
                    if username == acting:
                        raise AuthError("You cannot disable your own account")
                    if u["role"] == "admin" and sum(1 for x in users.values() if x["role"] == "admin" and not x.get("disabled")) <= 1:
                        raise AuthError("There must be at least one active admin")
                u["disabled"] = bool(disabled)
                if disabled:
                    self._drop_sessions(username)
            if must_change is not None:
                u["must_change"] = bool(must_change)
            if password is not None:
                u["password"] = hash_password(password)
                self._drop_sessions(username)
            self._save(users)
            return self._view(u)

    def delete_user(self, username: str, acting: str) -> None:
        with self._lock:
            users = self._load()
            u = users.get(username)
            if u is None:
                raise AuthError("No such user", 404)
            if username == acting:
                raise AuthError("You cannot delete your own account")
            if u["role"] == "admin" and sum(1 for x in users.values() if x["role"] == "admin") <= 1:
                raise AuthError("There must be at least one admin")
            del users[username]
            self._save(users)
            self._drop_sessions(username)

    def _drop_sessions(self, username: str) -> None:
        for t in [t for t, s in self._sessions.items() if s["username"] == username]:
            del self._sessions[t]

    # ------------------------------------------------------------------ sessions
    def login(self, username: str, password: str, ip: str = "") -> tuple[str, dict]:
        key = f"{(username or '').lower()}|{ip}"
        with self._lock:
            n, until = self._fails.get(key, (0, 0.0))
            if n >= MAX_FAILS and time.time() < until:
                raise AuthError("Too many failed attempts. Wait a minute and try again.", 429)
            users = self._load()
            who = (username or "").strip().lower()      # a username, or the account's email address
            u = (next((x for k, x in users.items() if k.lower() == who), None)
                 or next((x for x in users.values() if who and (x.get("email") or "").lower() == who), None))
            # always run one hash so a wrong username and a wrong password take the same time
            ok = verify_password(password or "", u["password"] if u else hash_password("x"))
            if not (u and ok):
                self._fails[key] = (n + 1, time.time() + LOCK_SECONDS)
                raise AuthError("Wrong username/email or password", 401)
            if u.get("disabled"):
                raise AuthError("This account is disabled. Ask an administrator to enable it.", 403)
            self._fails.pop(key, None)
            u["last_login"] = datetime.now().isoformat(timespec="seconds")
            self._save(users)
            token = secrets.token_urlsafe(32)
            self._sessions[token] = {"username": u["username"], "role": u["role"], "seen": time.time(),
                                     "must_change": bool(u.get("must_change"))}
            return token, self._view(u)

    def user_for(self, token: Optional[str]) -> Optional[dict]:
        if not token:
            return None
        with self._lock:
            s = self._sessions.get(token)
            if s is None:
                return None
            if time.time() - s["seen"] > SESSION_IDLE_SECONDS:
                del self._sessions[token]
                return None
            s["seen"] = time.time()
            return {"username": s["username"], "role": s["role"], "must_change": s.get("must_change", False)}

    def logout(self, token: Optional[str]) -> None:
        with self._lock:
            self._sessions.pop(token or "", None)

    def change_own_password(self, username: str, current: str, new: str) -> None:
        u = self._load().get(username)
        if not u or not verify_password(current or "", u["password"]):
            raise AuthError("Current password is wrong", 401)
        self.update_user(username, password=new, must_change=False)

    @staticmethod
    def token_from(cookie_header: str) -> Optional[str]:
        for part in (cookie_header or "").split(";"):
            name, _, value = part.strip().partition("=")
            if name == COOKIE:
                return value
        return None

    # ------------------------------------------------------------------ audit trail
    def audit(self, user: str, action: str, detail: str = "") -> None:
        logging.getLogger("sigcom.audit").log(logging.WARNING if "failed" in action else logging.INFO,
                                              "%s %s%s", user or "-", action, f" - {detail}" if detail else "")
        try:
            self.audit_path.parent.mkdir(parents=True, exist_ok=True)
            with self._lock, self.audit_path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps({"when": datetime.now().isoformat(timespec="seconds"), "user": user or "-",
                                     "action": action, "detail": detail[:500]}) + "\n")
        except OSError:
            pass

    def activity(self) -> list[dict]:
        try:
            lines = self.audit_path.read_text(encoding="utf-8").splitlines()
        except OSError:
            return []
        out = []
        for ln in lines:
            try:
                e = json.loads(ln)
                out.append({"when": e["when"].replace("T", " "), "user": e.get("user", ""), "action": e.get("action", ""), "detail": e.get("detail", "")})
            except (ValueError, KeyError):
                continue
        return out
