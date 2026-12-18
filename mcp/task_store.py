"""State, OAuth client-credentials, and isolated synthetic-task logic.

Only this module touches task files. Tool inputs can never select a path or a
command: the task record owns a single fixed workspace and the check is a fixed
Python function.
"""
from __future__ import annotations

import fcntl
import hashlib
import hmac
import json
import os
import re
import secrets
import stat
import tempfile
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

TASK_ID_RE = re.compile(r"^gtask_[A-Za-z0-9_-]{20,64}$")
TASK_TOKEN_RE = re.compile(r"^gtok_[A-Za-z0-9_-]{32,128}$")
NEW_VALUE_RE = re.compile(r"^[A-Za-z0-9_-]{8,64}$")
CLIENT_ID_RE = re.compile(r"^gclient_[A-Za-z0-9_-]{16,64}$")
CLIENT_SECRET_RE = re.compile(r"^gsecret_[A-Za-z0-9_-]{32,128}$")
ACCESS_TOKEN_RE = re.compile(r"^gat_[A-Za-z0-9_-]{32,128}$")
MARKER_FILE = "marker.txt"
MARKER_CONTENT_RE = re.compile(r"^marker=([A-Za-z0-9_-]{8,64})\n?$")
AUDIT_KEYS = {"event", "tool", "task_id", "result", "reason", "detail"}
MAX_FILE_BYTES = 512


class StoreError(Exception):
    """Safe local admin error; message never contains a secret value."""


def iso_utc(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha256_hex(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _atomic_write(path: Path, data: bytes, mode: int = 0o600) -> None:
    parent = path.parent
    fd, tmp_name = tempfile.mkstemp(prefix=".tmp-", dir=str(parent))
    tmp_path = Path(tmp_name)
    try:
        os.fchmod(fd, mode)
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, path)
    except Exception:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def _atomic_write_json(path: Path, value: Any) -> None:
    payload = (json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8")
    _atomic_write(path, payload, 0o600)


def _ensure_private_dir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    try:
        os.chmod(path, 0o700)
    except OSError:
        pass
    st = os.lstat(path)
    if not stat.S_ISDIR(st.st_mode) or stat.S_ISLNK(st.st_mode):
        raise StoreError("state directory is not a real directory")


def init_auth(state_dir: Path) -> dict[str, Any]:
    """Create the single OAuth client credentials file. Never overwrites it."""
    state_dir = Path(state_dir).expanduser().resolve()
    _ensure_private_dir(state_dir)
    _ensure_private_dir(state_dir / "workspaces")
    auth_path = state_dir / "auth.json"
    if auth_path.exists():
        raise StoreError("auth.json already exists; refusing to overwrite credentials")
    client_id = "gclient_" + secrets.token_urlsafe(18)
    client_secret = "gsecret_" + secrets.token_urlsafe(32)
    record = {
        "version": 1,
        "client_id": client_id,
        "client_secret": client_secret,
        "scopes": ["mcp:task"],
        "created_at": time.time(),
    }
    _atomic_write_json(auth_path, record)
    return {
        "ok": True,
        "client_id": client_id,
        "credentials_file": str(auth_path),
    }


class TaskStore:
    def __init__(self, state_dir: str | Path, access_ttl: int = 900):
        self.state_dir = Path(state_dir).expanduser().resolve()
        _ensure_private_dir(self.state_dir)
        self.workspaces_dir = self.state_dir / "workspaces"
        _ensure_private_dir(self.workspaces_dir)
        self.auth_path = self.state_dir / "auth.json"
        self.tasks_path = self.state_dir / "tasks.json"
        self.audit_path = self.state_dir / "audit.jsonl"
        self.lock_path = self.state_dir / ".state.lock"
        self.lock = threading.RLock()
        self.access_ttl = access_ttl
        self._access_tokens: dict[str, dict[str, Any]] = {}
        self._auth = self._load_auth()
        self._tasks: dict[str, dict[str, Any]] = self._load_tasks()
        self._tasks_mtime_ns = self._tasks_mtime()

    def _tasks_mtime(self) -> int:
        try:
            return self.tasks_path.stat().st_mtime_ns
        except FileNotFoundError:
            return -1

    @contextmanager
    def _state_lock(self):
        """Serialize task mutations across threads and the local admin process."""
        with self.lock:
            fd = os.open(self.lock_path, os.O_CREAT | os.O_RDWR, 0o600)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX)
                mtime = self._tasks_mtime()
                if mtime != self._tasks_mtime_ns:
                    self._tasks = self._load_tasks()
                    self._tasks_mtime_ns = mtime
                yield
            finally:
                fcntl.flock(fd, fcntl.LOCK_UN)
                os.close(fd)

    def _load_auth(self) -> dict[str, str]:
        if not self.auth_path.is_file():
            raise StoreError("auth.json missing; run admin.py init first")
        st = os.stat(self.auth_path)
        if st.st_mode & 0o077:
            raise StoreError("auth.json permissions are too open (expected 0600)")
        data = json.loads(self.auth_path.read_text("utf-8"))
        client_id = data.get("client_id")
        client_secret = data.get("client_secret")
        if not isinstance(client_id, str) or not CLIENT_ID_RE.fullmatch(client_id):
            raise StoreError("auth.json has invalid client_id")
        if not isinstance(client_secret, str) or not CLIENT_SECRET_RE.fullmatch(client_secret):
            raise StoreError("auth.json has invalid client_secret")
        return {"client_id": client_id, "client_secret": client_secret}

    def _load_tasks(self) -> dict[str, dict[str, Any]]:
        if not self.tasks_path.exists():
            return {}
        data = json.loads(self.tasks_path.read_text("utf-8"))
        if not isinstance(data, dict):
            raise StoreError("tasks.json is invalid")
        return data

    def _save_tasks(self) -> None:
        _atomic_write_json(self.tasks_path, self._tasks)
        self._tasks_mtime_ns = self._tasks_mtime()

    def audit(self, event: str, **fields: Any) -> None:
        entry = {"ts": iso_utc(time.time()), "event": event}
        for key, value in fields.items():
            if key not in AUDIT_KEYS or value is None:
                continue
            if key == "detail" and isinstance(value, str):
                value = value[:160]
            entry[key] = value
        line = (json.dumps(entry, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8")
        with self.lock:
            fd = os.open(self.audit_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
            try:
                os.write(fd, line)
            finally:
                os.close(fd)

    # --- OAuth 2.0 client credentials (single pre-registered client) ---

    def issue_access_token(self, client_id: str | None, client_secret: str | None, scope: str | None) -> dict[str, Any] | None:
        if not isinstance(client_id, str) or not isinstance(client_secret, str):
            self.audit("oauth_token", result="denied", reason="missing_client_credentials")
            return None
        if scope not in (None, "", "mcp:task"):
            self.audit("oauth_token", result="denied", reason="invalid_scope")
            return None
        id_ok = hmac.compare_digest(client_id, self._auth["client_id"])
        secret_ok = hmac.compare_digest(client_secret, self._auth["client_secret"])
        if not (id_ok and secret_ok):
            self.audit("oauth_token", result="denied", reason="invalid_client")
            return None
        now = time.time()
        token = "gat_" + secrets.token_urlsafe(32)
        expires_at = now + self.access_ttl
        with self.lock:
            self._access_tokens[sha256_hex(token)] = {
                "client_id": client_id,
                "scope": "mcp:task",
                "expires_at": expires_at,
            }
            # Drop expired bearer tokens opportunistically.
            for key in [k for k, v in self._access_tokens.items() if v["expires_at"] <= now]:
                self._access_tokens.pop(key, None)
        self.audit("oauth_token", result="issued", reason="client_credentials")
        return {
            "access_token": token,
            "token_type": "Bearer",
            "expires_in": self.access_ttl,
            "scope": "mcp:task",
        }

    def verify_access_token(self, token: str | None) -> bool:
        if not isinstance(token, str) or not ACCESS_TOKEN_RE.fullmatch(token):
            return False
        now = time.time()
        with self.lock:
            rec = self._access_tokens.get(sha256_hex(token))
            if rec is None:
                return False
            if rec["expires_at"] <= now:
                self._access_tokens.pop(sha256_hex(token), None)
                return False
            return True

    # --- Synthetic task lifecycle ---

    def _workspace(self, task_id: str) -> Path:
        if not TASK_ID_RE.fullmatch(task_id):
            raise StoreError("invalid task id")
        ws = (self.workspaces_dir / task_id).resolve()
        if ws.parent != self.workspaces_dir:
            raise StoreError("workspace escapes state root")
        return ws

    def _marker_path(self, task_id: str) -> Path:
        return self._workspace(task_id) / MARKER_FILE

    @staticmethod
    def _expiry_fields(rec: dict[str, Any]) -> dict[str, Any]:
        exp = float(rec["expires_at"])
        return {"expires_at": iso_utc(exp), "expires_at_epoch": int(exp)}

    def create_task(self, ttl_seconds: int) -> dict[str, Any]:
        ttl = int(ttl_seconds)
        if ttl < 1 or ttl > 3600:
            raise StoreError("ttl must be between 1 and 3600 seconds")
        with self._state_lock():
            task_id = "gtask_" + secrets.token_urlsafe(18)
            task_token = "gtok_" + secrets.token_urlsafe(32)
            marker = secrets.token_hex(16)
            ws = self._workspace(task_id)
            ws.mkdir(mode=0o700)
            try:
                os.chmod(ws, 0o700)
                fd = os.open(ws / MARKER_FILE, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
                try:
                    os.write(fd, f"marker={marker}\n".encode("ascii"))
                finally:
                    os.close(fd)
                now = time.time()
                rec = {
                    "task_id": task_id,
                    "token_hash": sha256_hex(task_token),
                    "created_at": now,
                    "expires_at": now + ttl,
                    "ttl_seconds": ttl,
                    "state": "created",
                    "marker_before": marker,
                    "marker_after": None,
                    "read_at": None,
                    "replaced_at": None,
                    "completed_at": None,
                    "result": None,
                }
                self._tasks[task_id] = rec
                self._save_tasks()
            except Exception:
                self._tasks.pop(task_id, None)
                raise
            self.audit("task_created", task_id=task_id, result="ok")
            out = {
                "ok": True,
                "task_id": task_id,
                "task_token": task_token,
                "status": rec["state"],
                "ttl_seconds": ttl,
            }
            out.update(self._expiry_fields(rec))
            return out

    def _error(self, code: str, rec: dict[str, Any] | None = None, **extra: Any) -> dict[str, Any]:
        out: dict[str, Any] = {"ok": False, "error": code}
        if rec is not None:
            out["task_id"] = rec["task_id"]
            out.update(self._expiry_fields(rec))
        out.update(extra)
        return out

    def _authorize(self, task_id: str, task_token: str) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
        if not isinstance(task_id, str) or not TASK_ID_RE.fullmatch(task_id):
            return None, self._error("invalid_task_capability")
        if not isinstance(task_token, str) or not TASK_TOKEN_RE.fullmatch(task_token):
            return None, self._error("invalid_task_capability")
        rec = self._tasks.get(task_id)
        if rec is None:
            return None, self._error("invalid_task_capability")
        if not hmac.compare_digest(sha256_hex(task_token), rec.get("token_hash", "")):
            return None, self._error("invalid_task_capability")
        now = time.time()
        if rec.get("state") == "completed":
            return None, self._error("access_revoked", rec, reason="task_completed")
        if now >= float(rec["expires_at"]):
            if rec.get("state") != "expired":
                rec["state"] = "expired"
                self._save_tasks()
            return None, self._error("task_expired", rec, reason="task_ttl_elapsed")
        if rec.get("state") == "expired":
            return None, self._error("task_expired", rec, reason="task_ttl_elapsed")
        return rec, None

    def _read_marker_file(self, task_id: str) -> str | None:
        ws = self._workspace(task_id)
        path = ws / MARKER_FILE
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
        except OSError:
            return None
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode) or st.st_size > MAX_FILE_BYTES:
                return None
            raw = os.read(fd, MAX_FILE_BYTES + 1)
        finally:
            os.close(fd)
        if len(raw) > MAX_FILE_BYTES:
            return None
        try:
            text = raw.decode("ascii")
        except UnicodeDecodeError:
            return None
        match = MARKER_CONTENT_RE.fullmatch(text)
        return match.group(1) if match else None

    def tool_read_marker(self, task_id: str, task_token: str) -> dict[str, Any]:
        with self._state_lock():
            rec, err = self._authorize(task_id, task_token)
            if err is not None:
                self.audit("tool_call", tool="task_read_marker", task_id=task_id if isinstance(task_id, str) and TASK_ID_RE.fullmatch(task_id) else None, result="denied", reason=err["error"])
                return err
            assert rec is not None
            if rec["state"] not in ("created", "read"):
                self.audit("tool_call", tool="task_read_marker", task_id=task_id, result="denied", reason="invalid_task_state")
                return self._error("invalid_task_state", rec, required_state="created_or_read")
            observed = self._read_marker_file(task_id)
            if observed is None or observed != rec["marker_before"]:
                self.audit("tool_call", tool="task_read_marker", task_id=task_id, result="denied", reason="task_file_invalid")
                return self._error("task_file_invalid", rec)
            now = time.time()
            if rec["state"] == "created":
                rec["state"] = "read"
                rec["read_at"] = now
                self._save_tasks()
            self.audit("tool_call", tool="task_read_marker", task_id=task_id, result="ok")
            out = {
                "ok": True,
                "task_id": task_id,
                "status": rec["state"],
                "marker": observed,
                "remaining_seconds": max(0, int(float(rec["expires_at"]) - now)),
            }
            out.update(self._expiry_fields(rec))
            return out

    def tool_replace_marker(self, task_id: str, task_token: str, new_value: str) -> dict[str, Any]:
        with self._state_lock():
            rec, err = self._authorize(task_id, task_token)
            if err is not None:
                self.audit("tool_call", tool="task_replace_marker", task_id=task_id if isinstance(task_id, str) and TASK_ID_RE.fullmatch(task_id) else None, result="denied", reason=err["error"])
                return err
            assert rec is not None
            if rec["state"] != "read":
                self.audit("tool_call", tool="task_replace_marker", task_id=task_id, result="denied", reason="invalid_task_state")
                return self._error("invalid_task_state", rec, required_state="marker_read")
            if not isinstance(new_value, str) or not NEW_VALUE_RE.fullmatch(new_value):
                self.audit("tool_call", tool="task_replace_marker", task_id=task_id, result="denied", reason="invalid_new_value")
                return self._error("invalid_new_value", rec)
            if new_value == rec["marker_before"]:
                self.audit("tool_call", tool="task_replace_marker", task_id=task_id, result="denied", reason="new_value_unchanged")
                return self._error("new_value_unchanged", rec)
            current = self._read_marker_file(task_id)
            if current is None or current != rec["marker_before"]:
                self.audit("tool_call", tool="task_replace_marker", task_id=task_id, result="denied", reason="task_file_invalid")
                return self._error("task_file_invalid", rec)
            ws = self._workspace(task_id)
            try:
                _atomic_write(ws / MARKER_FILE, f"marker={new_value}\n".encode("ascii"), 0o600)
            except OSError:
                self.audit("tool_call", tool="task_replace_marker", task_id=task_id, result="denied", reason="write_failed")
                return self._error("task_write_failed", rec)
            rec["marker_after"] = new_value
            rec["replaced_at"] = time.time()
            rec["state"] = "replaced"
            self._save_tasks()
            self.audit("tool_call", tool="task_replace_marker", task_id=task_id, result="ok")
            out = {
                "ok": True,
                "task_id": task_id,
                "status": rec["state"],
                "new_marker": new_value,
            }
            out.update(self._expiry_fields(rec))
            return out

    def _fixed_check(self, rec: dict[str, Any]) -> dict[str, Any]:
        task_id = rec["task_id"]
        ws = self._workspace(task_id)
        try:
            ws_st = os.lstat(ws)
            dir_ok = stat.S_ISDIR(ws_st.st_mode) and not stat.S_ISLNK(ws_st.st_mode)
            entries = sorted(os.listdir(ws)) if dir_ok else []
        except OSError:
            dir_ok = False
            entries = []
        single_test_file = dir_ok and entries == [MARKER_FILE]
        observed = self._read_marker_file(task_id) if single_test_file else None
        expected = rec.get("marker_after")
        passed = bool(
            single_test_file
            and isinstance(expected, str)
            and observed is not None
            and observed == expected
        )
        return {
            "name": "fixed_marker_roundtrip_v1",
            "passed": passed,
            "single_test_file": single_test_file,
            "observed_marker": observed,
            "expected_marker": expected,
        }

    def tool_run_check(self, task_id: str, task_token: str) -> dict[str, Any]:
        with self._state_lock():
            rec, err = self._authorize(task_id, task_token)
            if err is not None:
                self.audit("tool_call", tool="task_run_check", task_id=task_id if isinstance(task_id, str) and TASK_ID_RE.fullmatch(task_id) else None, result="denied", reason=err["error"])
                return err
            assert rec is not None
            if rec["state"] != "replaced":
                self.audit("tool_call", tool="task_run_check", task_id=task_id, result="denied", reason="invalid_task_state")
                return self._error("invalid_task_state", rec, required_state="marker_replaced")
            now = time.time()
            check = self._fixed_check(rec)
            rec["state"] = "completed"
            rec["completed_at"] = now
            out: dict[str, Any] = {
                "ok": True,
                "task_id": task_id,
                "status": "completed",
                "marker_before": rec["marker_before"],
                "marker_after": rec["marker_after"],
                "check": check,
                "access": "revoked_on_completion",
                "completed_at": iso_utc(now),
            }
            out.update(self._expiry_fields(rec))
            rec["result"] = out
            self._save_tasks()
            self.audit("tool_call", tool="task_run_check", task_id=task_id, result="ok", detail="passed" if check["passed"] else "check_failed")
            return out
