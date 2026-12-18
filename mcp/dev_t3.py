"""Scoped T3 Code MCP access for Gemini Task Dev turns launched by T3.

The bridge writes a private, per-turn context file next to Dev MCP events with
the source T3 thread's MCP endpoint/token from the calling Pi process. Tokens
and endpoints stay server-side: models only see curated tool names/results.
"""

import hashlib
import http.client
import ipaddress
import json
import os
import re
import secrets
import socket
import stat
import struct
import subprocess
import threading
import time
from pathlib import Path
from urllib.parse import urlsplit

import dev_events
import dev_pi

STATE_PATH = Path.home() / ".local/state/gemini-task-mcp/t3-state.json"
CONTROL_SOCKET = Path.home() / ".local/state/gemini-task-mcp/bridge-control.sock"
T3_HTTP_TIMEOUT = 75
TURN_RE = re.compile(r"[ac][p0-9a-f][0-9a-f]{30}")
PROTOCOL = "2025-06-18"
MAX_STATE_ENTRIES = 400
STATE_TTL_SECS = 7 * 86400
TERMINAL = {"completed", "failed", "cancelled", "interrupted", "rolled_back"}
RUNTIME_RANK = {
    "approval-required": 0,
    "auto-accept-edits": 1,
    "auto": 2,
    "full-access": 3,
}
ROLES = {"implementation", "research", "review", "design", "test", "general"}

_LOCK = threading.RLock()
_THREAD_CACHE = {}
_CONTEXTS = {}
_CONTEXT_LOCK = threading.Lock()


def _schema_type(name, description, required=(), read_only=False, **properties):
    return {
        "name": name,
        "annotations": {"readOnlyHint": read_only},
        "description": description,
        "inputSchema": {
            "type": "object",
            "properties": {
                "cwd": {"type": "string"},
                **properties,
            },
            "required": list(required),
            "additionalProperties": False,
        },
    }


TOOLS = [
    _schema_type(
        "orchestrator_capabilities",
        "List T3 providers, models, options and runtime modes for delegate_task in the source T3 thread.",
        read_only=True,
        search={"type": "string"},
    ),
    _schema_type(
        "t3_thread_read",
        "Read state or messages of the source T3 thread only. Omit threadId for the current source thread; foreign threads are rejected.",
        read_only=True,
        threadId={"type": "string"},
        view={"type": "string"},
        afterPosition={"type": "integer", "minimum": -1},
        beforePosition={"type": "integer", "minimum": 0},
        itemId={"type": "string"},
        textOffset={"type": "integer", "minimum": 0},
        limit={"type": "integer", "minimum": 1},
        runLimit={"type": "integer", "minimum": 1},
        maxCharsPerItem={"type": "integer", "minimum": 1},
    ),
    _schema_type(
        "t3_queue",
        "Read the source T3 thread's queue (action list or read only). Foreign threads and queue mutations are rejected.",
        ("action",),
        read_only=True,
        action={"type": "string"},
        threadId={"type": "string"},
        cursor={"type": "integer", "minimum": 0},
        limit={"type": "integer", "minimum": 1},
        queuedRunId={"type": "string"},
    ),
    _schema_type(
        "delegate_task",
        "Start one real T3 child task under the source thread. Requires full-access source mode, forbids recursion/foreign projects/environments, and is idempotent per stable clientRequestId across resumes.",
        ("task",),
        task={"type": "string"},
        title={"type": "string"},
        role={"type": "string"},
        isolation={"type": "string"},
        mode={"type": "string"},
        timeoutMs={"type": "integer", "minimum": 1, "maximum": 45000},
        clientRequestId={"type": "string"},
        runtimeMode={"type": "string"},
        interactionMode={"type": "string"},
        target={
            "type": "object",
            "properties": {
                "providerInstanceId": {"type": "string"},
                "driverKind": {"type": "string"},
                "model": {"type": "string"},
                "options": {"type": "object"},
                "environmentId": {"type": "string"},
                "projectId": {"type": "string"},
            },
            "additionalProperties": False,
        },
    ),
    _schema_type(
        "task_status",
        "Read status/result of a T3 task delegated from this source thread. Unknown or foreign taskIds are rejected.",
        ("taskId",),
        read_only=True,
        taskId={"type": "string"},
    ),
    _schema_type(
        "task_wait",
        "Wait (bounded, <=45s per call) for a T3 task delegated from this source thread and return its status/result.",
        ("taskId",),
        read_only=True,
        taskId={"type": "string"},
        timeoutMs={"type": "integer", "minimum": 1, "maximum": 45000},
    ),
]

NAMES = {tool["name"] for tool in TOOLS}
SCHEMAS = {tool["name"]: tool["inputSchema"] for tool in TOOLS}


def _safe(message):
    text = str(message)
    text = re.sub(r"https?://\S+", "<url>", text)
    text = re.sub(r"[A-Za-z0-9._~+/-]{32,}", "<redacted>", text)
    return text[:500]


def _loopback_url(raw):
    if not isinstance(raw, str) or len(raw) > 2048 or not raw.isprintable():
        raise ValueError("Invalid T3 MCP endpoint context")
    parts = urlsplit(raw)
    if (
        parts.scheme != "http"
        or parts.username is not None
        or parts.password is not None
        or parts.query
        or parts.fragment
        or parts.path != "/mcp"
    ):
        raise ValueError("T3 MCP endpoint must be an HTTP loopback /mcp URL")
    host = parts.hostname or ""
    try:
        address = ipaddress.ip_address(host)
        if not address.is_loopback:
            raise ValueError
    except ValueError:
        if host != "localhost":
            raise ValueError("T3 MCP endpoint must be loopback")
    port = parts.port
    if port is None or not (1 <= port <= 65535):
        raise ValueError("T3 MCP endpoint has no port")
    return host, port


def _validate_context(data):
    if not isinstance(data, dict):
        raise ValueError("Invalid T3 MCP context")
    url = data.get("url")
    token = data.get("token")
    thread = data.get("thread_id")
    runtime = data.get("runtime_mode")
    host, port = _loopback_url(url)
    if (
        not isinstance(token, str)
        or not (1 <= len(token) <= 4096)
        or any(c.isspace() or not c.isprintable() for c in token)
    ):
        raise ValueError("Invalid T3 MCP credential context")
    if (
        not isinstance(thread, str)
        or not (1 <= len(thread) <= 512)
        or any(not c.isprintable() or c.isspace() for c in thread)
    ):
        raise ValueError("Invalid T3 source thread context")
    if runtime not in RUNTIME_RANK:
        runtime = "approval-required"
    return {
        "host": host,
        "port": port,
        "url": url,
        "token": token,
        "thread_id": thread,
        "runtime_mode": runtime,
    }


def register_context(turn, data):
    """Store a T3 source in gateway memory only; never write its token to disk."""
    if not isinstance(turn, str) or not TURN_RE.fullmatch(turn):
        raise ValueError("Invalid control turn_id")
    ctx = _validate_context(data)
    with _CONTEXT_LOCK:
        _CONTEXTS[turn] = (time.time(), ctx)


def unregister_context(turn):
    with _CONTEXT_LOCK:
        _CONTEXTS.pop(turn, None)


def _context(turn):
    if not isinstance(turn, str) or not TURN_RE.fullmatch(turn):
        raise ValueError("T3 tools require a live turn_id")
    with _CONTEXT_LOCK:
        entry = _CONTEXTS.get(turn)
        if not entry:
            raise ValueError("T3 MCP is not attached to this turn")
        created, ctx = entry
        if time.time() - created > 8 * 3600:
            _CONTEXTS.pop(turn, None)
            raise ValueError("T3 MCP context expired")
    return dict(ctx)


def _optional_context(turn):
    if isinstance(turn, str) and turn.startswith("c"):
        raise ValueError("T3 recursion is forbidden for delegated child turns")
    try:
        return _context(turn)
    except ValueError as exc:
        if "not attached" in str(exc):
            return None
        raise


def _rpc(ctx, method, params=None, session_id=None):
    body = json.dumps(
        {"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}},
        separators=(",", ":"),
    ).encode()
    headers = {
        "Accept": "application/json, text/event-stream",
        "Authorization": "Bearer " + ctx["token"],
        "Content-Type": "application/json",
        "Mcp-Protocol-Version": PROTOCOL,
    }
    if session_id:
        headers["Mcp-Session-Id"] = session_id
    try:
        conn = http.client.HTTPConnection(ctx["host"], ctx["port"], timeout=T3_HTTP_TIMEOUT)
        try:
            conn.request("POST", "/mcp", body, headers)
            response = conn.getresponse()
            raw = response.read()
            status = response.status
            content_type = response.getheader("Content-Type", "")
            new_session = response.getheader("Mcp-Session-Id")
        finally:
            conn.close()
    except (OSError, http.client.HTTPException):
        raise RuntimeError("T3 MCP is unreachable")
    if status != 200:
        raise RuntimeError(f"T3 MCP HTTP {status}")
    try:
        text = raw.decode("utf-8")
        if "text/event-stream" in content_type:
            payload = None
            for line in text.splitlines():
                if not line.startswith("data:"):
                    continue
                value = line[5:].strip()
                if not value:
                    continue
                item = json.loads(value)
                if item.get("id") == 1:
                    payload = item
                    break
            obj = payload
        else:
            obj = json.loads(text) if text.strip() else None
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise RuntimeError("Invalid T3 MCP response")
    if not isinstance(obj, dict):
        raise RuntimeError("Invalid T3 MCP response")
    if obj.get("error"):
        message = obj["error"].get("message") if isinstance(obj["error"], dict) else obj["error"]
        raise RuntimeError(_safe(message or "T3 MCP error"))
    return obj.get("result"), new_session


def _result_text(result):
    if not isinstance(result, dict):
        raise RuntimeError("Invalid T3 MCP tool result")
    texts = []
    for part in result.get("content") or []:
        if isinstance(part, dict) and part.get("type") == "text" and isinstance(part.get("text"), str):
            texts.append(part["text"])
    text = "\n".join(texts)
    if not text and result.get("structuredContent") is not None:
        text = json.dumps(result["structuredContent"], ensure_ascii=False, separators=(",", ":"))
    if result.get("isError"):
        raise RuntimeError(_safe(text or "T3 MCP tool failed"))
    if not text:
        raise RuntimeError("T3 MCP tool returned no content")
    return text


def _invoke(ctx, tool, arguments):
    _, session = _rpc(
        ctx,
        "initialize",
        {
            "protocolVersion": PROTOCOL,
            "capabilities": {},
            "clientInfo": {"name": "gemini-task-dev-t3", "version": "1.0.0"},
        },
    )
    result, _ = _rpc(
        ctx,
        "tools/call",
        {"name": tool, "arguments": arguments},
        session_id=session,
    )
    return _result_text(result)


def _thread_state(ctx):
    key = ctx["thread_id"]
    now = time.monotonic()
    cached = _THREAD_CACHE.get(key)
    if cached and now - cached[0] < 10:
        return cached[1]
    text = _invoke(
        ctx,
        "t3_thread_read",
        {"threadId": key, "view": "messages", "limit": 1},
    )
    try:
        data = json.loads(text)
        thread = data.get("thread")
        if not isinstance(thread, dict):
            raise ValueError
    except (ValueError, TypeError, AttributeError):
        raise RuntimeError("T3 thread state unavailable")
    _THREAD_CACHE[key] = (now, thread)
    return thread


def _check_not_recursive(ctx):
    thread = _thread_state(ctx)
    if ctx["thread_id"].startswith("thread:delegated-task:") or thread.get("parentThreadId"):
        raise ValueError("T3 recursion is forbidden for delegated child threads")


def local_delegation_allowed(turn):
    """Called by Dev MCP agent_start: T3-delegated child turns may not spawn more."""
    ctx = _optional_context(turn)
    if ctx is None:
        return
    if ctx["thread_id"].startswith("thread:delegated-task:"):
        raise ValueError("T3 recursion is forbidden for delegated child threads")
    _check_not_recursive(ctx)


def _load_state():
    path = STATE_PATH
    try:
        info = path.lstat()
    except FileNotFoundError:
        data = {}
    except OSError as exc:
        raise RuntimeError("T3 state unavailable") from exc
    else:
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or info.st_nlink != 1
            or info.st_mode & 0o077
        ):
            raise RuntimeError("T3 state has unsafe permissions")
        try:
            data = json.loads(path.read_text())
        except (OSError, ValueError, json.JSONDecodeError) as exc:
            raise RuntimeError("T3 state is corrupt") from exc
        if not isinstance(data, dict):
            raise RuntimeError("T3 state is corrupt")
    for key in ("tasks", "delegate"):
        if not isinstance(data.get(key), dict):
            data[key] = {}
    return data


def _save_state(state):
    now = time.time()
    for key in ("tasks", "delegate"):
        items = state.get(key, {})
        for name, entry in list(items.items()):
            if not isinstance(entry, dict) or now - entry.get("ts", 0) > STATE_TTL_SECS:
                del items[name]
        if len(items) > MAX_STATE_ENTRIES:
            for name, _ in sorted(items.items(), key=lambda kv: kv[1].get("ts", 0))[
                : len(items) - MAX_STATE_ENTRIES
            ]:
                items.pop(name, None)
    directory = STATE_PATH.parent
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    tmp = directory / f".t3-state.{os.getpid()}.{secrets.token_hex(4)}"
    raw = json.dumps(state, ensure_ascii=False, separators=(",", ":")).encode()
    try:
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            view = memoryview(raw)
            while view:
                written = os.write(fd, view)
                if written <= 0:
                    raise OSError("short T3 state write")
                view = view[written:]
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp, STATE_PATH)
    finally:
        try:
            tmp.unlink()
        except OSError:
            pass


def _task_entry(state, ctx, task_id):
    if not isinstance(task_id, str) or not (1 <= len(task_id) <= 512):
        raise ValueError("Invalid taskId")
    entry = state["tasks"].get(task_id)
    if not isinstance(entry, dict) or entry.get("source") != ctx["thread_id"]:
        raise ValueError("taskId was not delegated from this T3 source thread")
    return entry


def _capabilities(ctx, args):
    extra = set(args) - {"search", "cwd", "turn_id"}
    if extra:
        raise ValueError("Unsupported arguments")
    payload = {}
    if "search" in args:
        if not isinstance(args["search"], str):
            raise ValueError("Invalid search")
        payload["search"] = args["search"]
    return _invoke(ctx, "orchestrator_capabilities", payload)


def _thread_read(ctx, args):
    extra = set(args) - {
        "threadId", "view", "afterPosition", "beforePosition", "itemId",
        "textOffset", "limit", "runLimit", "maxCharsPerItem", "cwd", "turn_id",
    }
    if extra:
        raise ValueError("Unsupported arguments")
    thread_id = args.get("threadId")
    if thread_id is not None and thread_id != ctx["thread_id"]:
        raise ValueError("Foreign T3 threads are outside this thread's authority")
    payload = {"threadId": ctx["thread_id"]}
    for key in (
        "view", "afterPosition", "beforePosition", "itemId", "textOffset",
        "limit", "runLimit", "maxCharsPerItem",
    ):
        if key in args:
            payload[key] = args[key]
    return _invoke(ctx, "t3_thread_read", payload)


def _queue(ctx, args):
    extra = set(args) - {"action", "threadId", "cursor", "limit", "queuedRunId", "cwd", "turn_id"}
    if extra:
        raise ValueError("Unsupported arguments")
    action = args.get("action")
    if action not in {"list", "read"}:
        raise ValueError("Only queue list/read is allowed from Gemini Task")
    thread_id = args.get("threadId")
    if thread_id is not None and thread_id != ctx["thread_id"]:
        raise ValueError("Foreign T3 threads are outside this thread's authority")
    payload = {"action": action, "threadId": ctx["thread_id"]}
    for key in ("cursor", "limit", "queuedRunId"):
        if key in args:
            payload[key] = args[key]
    return _invoke(ctx, "t3_queue", payload)


def _delegate(ctx, args):
    extra = set(args) - {
        "task", "title", "role", "isolation", "mode", "timeoutMs",
        "clientRequestId", "runtimeMode", "interactionMode", "target", "cwd", "turn_id",
    }
    if extra:
        raise ValueError("Unsupported arguments")
    if ctx["runtime_mode"] != "full-access":
        raise ValueError("T3 delegation requires full-access source thread mode")
    _check_not_recursive(ctx)
    thread = _thread_state(ctx)
    task = args.get("task")
    if not isinstance(task, str) or not task.strip() or len(task) > 100000:
        raise ValueError("Invalid task")
    payload = {"task": task}
    for key in ("title", "role", "isolation", "mode", "runtimeMode", "interactionMode"):
        if key in args:
            if not isinstance(args[key], str):
                raise ValueError(f"Invalid {key}")
            payload[key] = args[key]
    if "title" in payload and len(payload["title"]) > 500:
        raise ValueError("Invalid title")
    if "role" in payload and payload["role"] not in ROLES:
        raise ValueError("Invalid role")
    if "isolation" in payload and payload["isolation"] not in {"shared", "worktree"}:
        raise ValueError("Invalid isolation")
    if "mode" in payload and payload["mode"] not in {"async", "wait"}:
        raise ValueError("Invalid mode")
    if "runtimeMode" in payload:
        requested = payload["runtimeMode"]
        if requested != "inherit":
            if requested not in RUNTIME_RANK:
                raise ValueError("Invalid runtimeMode")
            if RUNTIME_RANK[requested] > RUNTIME_RANK[ctx["runtime_mode"]]:
                raise ValueError("runtimeMode would expand source thread permissions")
    if "interactionMode" in payload and payload["interactionMode"] not in {"inherit", "default", "plan"}:
        raise ValueError("Invalid interactionMode")
    if "timeoutMs" in args:
        timeout = args["timeoutMs"]
        if type(timeout) is not int or not (1 <= timeout <= 45000):
            raise ValueError("Invalid timeoutMs")
        if payload.get("mode", "async") == "wait":
            payload["timeoutMs"] = timeout
    target = args.get("target")
    if target is not None:
        if not isinstance(target, dict):
            raise ValueError("Invalid target")
        if set(target) - {
            "providerInstanceId", "driverKind", "model", "options", "environmentId", "projectId",
        }:
            raise ValueError("Unsupported target fields")
        if target.get("environmentId"):
            env_text = _invoke(ctx, "t3_environment_read", {})
            try:
                env_id = json.loads(env_text).get("environmentId")
            except (ValueError, AttributeError):
                env_id = None
            if target["environmentId"] != env_id:
                raise ValueError("Foreign T3 environments are outside this thread's authority")
            target = dict(target)
            target.pop("environmentId", None)
        if target.get("projectId"):
            if target["projectId"] != thread.get("projectId"):
                raise ValueError("Foreign T3 projects are outside this thread's authority")
            target = dict(target)
            target.pop("projectId", None)
        if target.get("options") is not None:
            opts = target["options"]
            if not isinstance(opts, dict) or any(
                not isinstance(v, (str, bool)) for v in opts.values()
            ):
                raise ValueError("Invalid target options")
        for key in ("providerInstanceId", "driverKind", "model"):
            if key in target and not isinstance(target[key], str):
                raise ValueError(f"Invalid target {key}")
        if target:
            payload["target"] = target
    canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    digest = hashlib.sha256(canonical.encode()).hexdigest()
    turn_label = str(args.get("turn_id"))[-16:]
    request_id = args.get("clientRequestId")
    if request_id is None or request_id == "":
        request_id = f"gemini-task-{turn_label}-{digest[:16]}"
    if (
        not isinstance(request_id, str)
        or not (1 <= len(request_id) <= 200)
        or any(not c.isprintable() for c in request_id)
    ):
        raise ValueError("Invalid clientRequestId")
    payload["clientRequestId"] = request_id
    key = f"{ctx['thread_id']}|{request_id}"
    with _LOCK:
        state = _load_state()
        cached = state["delegate"].get(key)
        if cached:
            if cached.get("hash") != digest:
                raise ValueError("clientRequestId is already bound to different delegate_task arguments")
            return cached.get("result", "")
        text = _invoke(ctx, "delegate_task", payload)
        try:
            reply = json.loads(text)
            task_id = reply.get("taskId")
            if not isinstance(task_id, str) or not task_id:
                raise ValueError
        except (ValueError, TypeError, AttributeError):
            raise RuntimeError("T3 delegate_task returned no taskId")
        state["delegate"][key] = {
            "hash": digest,
            "result": text,
            "taskId": task_id,
            "ts": time.time(),
        }
        state["tasks"][task_id] = {
            "source": ctx["thread_id"],
            "child": reply.get("childThreadId"),
            "ts": time.time(),
        }
        _save_state(state)
        return text


def _task_status(ctx, args):
    extra = set(args) - {"taskId", "cwd", "turn_id"}
    if extra:
        raise ValueError("Unsupported arguments")
    with _LOCK:
        state = _load_state()
        _task_entry(state, ctx, args.get("taskId"))
    return _invoke(ctx, "task_status", {"taskId": args["taskId"]})


def _task_wait(ctx, args):
    extra = set(args) - {"taskId", "timeoutMs", "cwd", "turn_id"}
    if extra:
        raise ValueError("Unsupported arguments")
    timeout_ms = args.get("timeoutMs", 30000)
    if type(timeout_ms) is not int or not (1 <= timeout_ms <= 45000):
        raise ValueError("Invalid timeoutMs")
    task_id = args.get("taskId")
    with _LOCK:
        state = _load_state()
        entry = _task_entry(state, ctx, task_id)
    child = entry.get("child")
    if not isinstance(child, str) or not child:
        return _invoke(ctx, "task_status", {"taskId": task_id})
    deadline = time.monotonic() + timeout_ms / 1000
    last_status = "running"
    last_next = None
    while True:
        remaining_ms = int((deadline - time.monotonic()) * 1000)
        if remaining_ms <= 0:
            return json.dumps(
                {
                    "taskId": task_id,
                    "childThreadId": child,
                    "status": last_status,
                    "timedOut": True,
                    "next": last_next,
                },
                ensure_ascii=False,
                separators=(",", ":"),
            )
        wait_text = _invoke(
            ctx,
            "t3_thread_wait",
            {"threadId": child, "timeoutMs": min(remaining_ms, 45000)},
        )
        try:
            wait = json.loads(wait_text)
            last_status = wait.get("status") or last_status
            last_next = wait.get("next")
            timed_out = wait.get("timedOut") is True or bool(wait.get("next"))
        except (ValueError, AttributeError):
            raise RuntimeError("Invalid T3 wait response")
        if last_status in TERMINAL:
            return _invoke(ctx, "task_status", {"taskId": task_id})
        if timed_out:
            return json.dumps(
                {
                    "taskId": task_id,
                    "childThreadId": child,
                    "status": last_status,
                    "timedOut": True,
                    "next": last_next,
                },
                ensure_ascii=False,
                separators=(",", ":"),
            )


def _peer_creds(conn):
    try:
        raw = conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i"))
        return struct.unpack("3i", raw)[:2]
    except OSError:
        return None


def _default_peer_allowed(pid, uid):
    if uid != os.getuid() or pid <= 0:
        return False
    try:
        out = subprocess.check_output(
            [
                "systemctl",
                "--user",
                "show",
                "gemini-unified-bridge",
                "-p",
                "MainPID",
                "--value",
            ],
            text=True,
            timeout=2,
        ).strip()
        return out.isdigit() and int(out) == pid and int(out) > 0
    except (OSError, subprocess.SubprocessError):
        return False


class _ControlServer:
    def __init__(self, path=None, peer_allowed=None):
        self.path = Path(path or CONTROL_SOCKET)
        self.peer_allowed = peer_allowed or _default_peer_allowed
        self.stop = threading.Event()
        self.sock = None
        self.thread = None

    def start(self):
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        try:
            info = self.path.lstat()
            if not (stat.S_ISSOCK(info.st_mode) and info.st_uid == os.getuid()):
                raise ValueError("Control socket path is not a private socket")
            self.path.unlink()
        except FileNotFoundError:
            pass
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.bind(str(self.path))
        os.chmod(self.path, 0o600)
        sock.listen(16)
        sock.settimeout(0.5)
        self.sock = sock
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()
        return self

    def _serve(self):
        while not self.stop.is_set():
            try:
                conn, _ = self.sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(target=self._handle, args=(conn,), daemon=True).start()

    def _handle(self, conn):
        reply = {"ok": False, "error": "control error"}
        with conn:
            try:
                creds = _peer_creds(conn)
                if creds is None or not self.peer_allowed(*creds):
                    raise ValueError("peer not authorized")
                conn.settimeout(3)
                data = bytearray()
                while len(data) < 2**21 and b"\n" not in data:
                    chunk = conn.recv(4096)
                    if not chunk:
                        break
                    data.extend(chunk)
                if b"\n" not in data:
                    raise ValueError("incomplete control message")
                msg = json.loads(data.split(b"\n", 1)[0].decode("utf-8"))
                if not isinstance(msg, dict):
                    raise ValueError("invalid control message")
                action = msg.get("action")
                turn = msg.get("turn_id")
                if action == "pi":
                    return dev_pi.serve(turn, msg["tools"], conn)
                if action == "register":
                    register_context(turn, msg)
                elif action == "unregister":
                    if isinstance(turn, str):
                        unregister_context(turn)
                else:
                    raise ValueError("unknown control action")
                reply = {"ok": True}
            except Exception:
                pass
            try:
                conn.sendall((json.dumps(reply, separators=(",", ":")) + "\n").encode())
            except OSError:
                pass

    def close(self):
        self.stop.set()
        if self.sock is not None:
            try:
                self.sock.close()
            except OSError:
                pass
        if self.thread is not None:
            self.thread.join(timeout=1)
        try:
            self.path.unlink()
        except OSError:
            pass


def start_control_server(path=None, peer_allowed=None):
    return _ControlServer(path, peer_allowed).start()


def call(name, arguments, root):
    if name not in NAMES:
        raise ValueError("Unknown T3 tool")
    ctx = _context(arguments.get("turn_id"))
    if name == "orchestrator_capabilities":
        return _capabilities(ctx, arguments)
    if name == "t3_thread_read":
        return _thread_read(ctx, arguments)
    if name == "t3_queue":
        return _queue(ctx, arguments)
    if name == "delegate_task":
        return _delegate(ctx, arguments)
    if name == "task_status":
        return _task_status(ctx, arguments)
    if name == "task_wait":
        return _task_wait(ctx, arguments)
    raise ValueError("Unknown T3 tool")
