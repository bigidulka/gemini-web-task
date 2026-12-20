#!/usr/bin/env python3
"""Authenticated, loopback-only MCP for local development as the current user.

GEMINI_DEV_TOKEN_FILE must point to a private, owner-only file with a random
bearer token. GEMINI_DEV_CWD sets the default working directory. Paths are not
confined to it. Never route the unauthenticated synthetic probe here.
"""

import hmac
import os
import select
import signal
import stat
import subprocess
import threading
import time
from collections.abc import Callable
from contextlib import suppress
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import NamedTemporaryFile

import dev_events
import dev_jobs
import dev_skills
import dev_t3
import dev_pi
from probe import ProbeHandler

MAX_OUTPUT = 64 * 1024
MUTATE = threading.Lock()
CWD = {
    "type": "string",
    "description": "Local working directory. Use the user's project path.",
}
PAGE = {
    "offset": {
        "type": "integer",
        "minimum": 1,
        "description": "First line or entry (1-based).",
    },
    "limit": {"type": "integer", "minimum": 1, "maximum": 2000},
}
STRING = {"type": "string"}


def tool(tool_name, description, required=(), **optional):
    return {
        "name": tool_name,
        "annotations": {
            "readOnlyHint": tool_name
            in {"pi_tools", "pi_call", "list", "read", "grep", "skill_list", "skill_read"}
        },
        "description": description,
        "inputSchema": {
            "type": "object",
            "properties": {"cwd": CWD, **dict.fromkeys(required, STRING), **optional},
            "required": list(required),
            "additionalProperties": False,
        },
    }


TOOLS = [
    tool(
        "list", "List directory entries, including hidden files.", path=STRING, **PAGE
    ),
    tool("read", "Read a UTF-8 file by line range.", ("path",), **PAGE),
    tool(
        "write",
        "Create or replace a UTF-8 file and create missing parent directories.",
        ("path", "content"),
    ),
    tool(
        "edit",
        "Replace a unique text occurrence in a file.",
        ("path", "old_text", "new_text"),
    ),
    tool(
        "grep",
        "Search files with a ripgrep regex and an optional glob.",
        ("pattern",),
        path=STRING,
        glob=STRING,
    ),
    tool(
        "bash",
        "Run non-interactive Bash on the user's PC. Timeout in seconds (default 30).",
        ("command",),
        timeout={"type": "integer", "minimum": 1, "maximum": 300},
    ),
    tool(
        "skill_list",
        "List available Pi skill names in the project and user directories.",
    ),
    tool("skill_read", "Read one named Pi skill and its source location.", ("name",)),
    tool(
        "agent_start",
        "Start one independent Pi Task child only on explicit request. No recursion. Poll using job_status and job_log.",
        ("task", "cwd", "turn_id"),
    ),
    *dev_jobs.TOOLS,
    *dev_t3.TOOLS,
    tool(
        "pi_tools",
        "List live Pi tool names. Specify name for its exact parameter schema.",
        ("turn_id",),
        name=STRING,
        offset={"type": "integer", "minimum": 0},
    ),
    tool(
        "pi_call",
        "Run one allowed tool via the originating Pi session. Use arguments as a JSON object following pi_tools. Use a unique request_id per operation and reuse it for retries.",
        ("turn_id", "name", "request_id", "arguments"),
        arguments={"type": "object", "additionalProperties": True},
    ),
]
for entry in TOOLS[-2:]:
    entry["inputSchema"]["properties"].pop("cwd")
for definition in TOOLS:
    definition["inputSchema"]["properties"]["turn_id"] = {
        "type": "string",
        "description": "Copy the current Pi turn_id verbatim if supplied, never reuse an old turn.",
    }
SCHEMAS = {t["name"]: t["inputSchema"] for t in TOOLS}


CANCELLED = -999


def run(argv, cwd, timeout, turn=None):
    """Drain output without buffering an unbounded pipe or leaving timed-out children."""
    deadline = time.monotonic() + timeout
    data = bytearray()
    env = {
        k: os.environ[k]
        for k in ("PATH", "HOME", "USER", "LANG", "LC_ALL", "XDG_RUNTIME_DIR")
        if k in os.environ
    }
    with subprocess.Popen(
        argv,
        cwd=cwd,
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    ) as proc:
        while (remaining := deadline - time.monotonic()) > 0:
            if turn and dev_events.cancelled(turn):
                with suppress(ProcessLookupError):
                    os.killpg(proc.pid, signal.SIGKILL)
                with suppress(subprocess.TimeoutExpired):
                    proc.wait(timeout=1)
                return CANCELLED, bytes(data)
            ready = select.select([proc.stdout], [], [], min(remaining, 0.25))[0]
            if not ready:
                if proc.poll() is not None:
                    break
                continue
            part = os.read(proc.stdout.fileno(), MAX_OUTPUT)
            if not part:
                with suppress(subprocess.TimeoutExpired):
                    return proc.wait(
                        timeout=max(0, deadline - time.monotonic())
                    ), bytes(data)
                break
            data.extend(part[: MAX_OUTPUT + 1 - len(data)])
        with suppress(ProcessLookupError):
            os.killpg(proc.pid, signal.SIGKILL)
        return None, bytes(data)


def page(path, offset, limit, listing):
    data = bytearray()
    if listing:
        with os.scandir(path) as entries:
            names = sorted(
                e.name + ("/" if e.is_dir(follow_symlinks=False) else "")
                for e in entries
            )
        return "\n".join(names[offset - 1 : offset - 1 + limit]).encode(
            errors="replace"
        )
    if not path.is_file():
        raise ValueError("Not a regular file")
    with path.open("rb") as f:
        for i in range(1, offset + limit):
            line = f.readline(MAX_OUTPUT + 1)
            if not line:
                break
            if len(line) > MAX_OUTPUT and i < offset:
                raise ValueError("Line too long; use bash for byte ranges")
            if i >= offset:
                data.extend(line)
                if len(data) > MAX_OUTPUT:
                    break
    return bytes(data)


def save(path, name, args):
    with MUTATE:
        exists = path.exists()
        if exists and not path.is_file():
            raise ValueError("Not a regular file")
        if name == "edit":
            if path.stat().st_size > 8 * 1024 * 1024:
                raise ValueError("File exceeds 8 MiB edit limit")
            raw = path.read_bytes()
            old = args["old_text"].encode()
            if not old or old not in raw or raw.find(old) != raw.rfind(old):
                raise ValueError("old_text must match exactly once")
            data = raw.replace(old, args["new_text"].encode(), 1)
        else:
            data = args["content"].encode()
            path.parent.mkdir(parents=True, exist_ok=True)
        with NamedTemporaryFile(dir=path.parent, delete=False) as f:
            try:
                f.write(data)
                f.flush()
                if exists:
                    os.fchmod(f.fileno(), stat.S_IMODE(path.stat().st_mode) & 0o777)
                os.replace(f.name, path)
            finally:
                Path(f.name).unlink(missing_ok=True)
        return f"Wrote {len(data)} bytes to {path}".encode()


def call_tool(name: str, arguments: dict, *, cwd: Path) -> dict:
    """Trusted in-process dispatcher. The caller must authenticate first."""
    try:
        schema = SCHEMAS[name]
        if (
            not isinstance(arguments, dict)
            or not set(schema["required"]) <= arguments.keys()
        ):
            raise ValueError("Missing or invalid arguments")
        for key, v in arguments.items():
            field = schema["properties"][key]
            if field["type"] == "integer":
                if (
                    type(v) is not int
                    or v < field.get("minimum", 1)
                    or v > field.get("maximum", 2**31 - 1)
                ):
                    raise ValueError(f"Invalid {key}")
            elif field["type"] == "boolean":
                if type(v) is not bool:
                    raise ValueError(f"Invalid {key}")
            elif field["type"] == "object":
                if not isinstance(v, dict):
                    raise ValueError(f"Invalid {key}")
            elif field["type"] == "array":
                if not isinstance(v, list):
                    raise ValueError(f"Invalid {key}")
            elif not isinstance(v, str) or "\0" in v:
                raise ValueError(f"Invalid {key}")
        if (turn_id := arguments.get("turn_id")) and dev_events.cancelled(turn_id):
            return ProbeHandler._tool_result("Cancelled", True)
        if name in {"pi_tools", "pi_call"}:
            return ProbeHandler._tool_result(dev_pi.call(name, arguments), False)
        if dev_pi.restrict_direct(turn_id, name):
            raise ValueError("Use pi_tools and pi_call for this Pi turn")
        root = (cwd / Path(arguments.get("cwd", ".")).expanduser()).resolve(strict=True)
        if not root.is_dir():
            raise ValueError("cwd is not a directory")
        path = (root / Path(arguments.get("path", ".")).expanduser()).resolve()
        error = False
        prefix = ""
        if name in dev_t3.NAMES:
            data = dev_t3.call(name, arguments, root).encode()
        elif name.startswith("job_"):
            data = dev_jobs.call(name, arguments, root).encode()
        elif name in {"skill_list", "skill_read", "agent_start"}:
            data = dev_skills.call(name, arguments, root).encode()
        elif name in {"list", "read"}:
            data = page(
                path,
                arguments.get("offset", 1),
                arguments.get("limit", 2000),
                name == "list",
            )
        elif name in {"write", "edit"}:
            data = save(path, name, arguments)
        else:
            if name == "grep":
                glob = ["--glob", arguments["glob"]] if "glob" in arguments else []
                argv = [
                    "rg",
                    "--no-config",
                    "--color=never",
                    "-nH",
                    *glob,
                    "--",
                    arguments["pattern"],
                    str(path),
                ]
            else:
                argv = [
                    "/bin/bash",
                    "--noprofile",
                    "--norc",
                    "-c",
                    arguments["command"],
                ]
            code, data = run(
                argv,
                root,
                arguments.get("timeout", 30),
                turn=arguments.get("turn_id"),
            )
            if name == "grep" and code == 1:
                data = b"No matches"
            elif code == CANCELLED:
                error = True
                prefix = "Cancelled\n"
            elif code != 0:
                error = True
                prefix = "Timed out\n" if code is None else f"Exit {code}\n"
        text = data[:MAX_OUTPUT].decode(errors="replace")
        if len(data) > MAX_OUTPUT:
            text += "\n[Output truncated at 64 KiB]"
        return ProbeHandler._tool_result(prefix + text, error)
    except (OSError, ValueError, TypeError, KeyError, RuntimeError) as e:
        return ProbeHandler._tool_result(str(e)[:512], True)


class DevHandler(ProbeHandler):
    """Reuse the probe's chunked HTTP/JSON/SSE framing only."""

    timeout = 15

    def parse_request(self):
        if not super().parse_request():
            return False
        auth = self.headers.get_all("Authorization", [])
        scheme, _, token = auth[0].partition(" ") if len(auth) == 1 else ("", "", "")
        if scheme.lower() != "bearer" or not token or not self.server.authorize(token):
            self._send(401, headers={"WWW-Authenticate": 'Bearer realm="gemini-dev"'})
            return False
        if self.headers.get("Origin") not in (None, "https://gemini.google.com"):
            self._send(403)
            return False
        return True

    def _dispatch(self, request):
        method = request.get("method")
        req_id = request.get("id")
        params = request.get("params", {})
        if not isinstance(method, str) or not isinstance(params, dict):
            return self._rpc_error(req_id, -32600, "Invalid request")
        if "id" not in request:
            return None
        if method == "initialize":
            result = {
                "protocolVersion": params.get("protocolVersion") or "2025-06-18",
                "capabilities": {"tools": {"listChanged": False}},
                "serverInfo": {"name": "gemini-task-dev", "version": "1.0.0"},
                "instructions": "Local development on the user's PC. Pass the project's absolute cwd and turn_id. No shell state persists between calls. T3 tools work only when the turn came from a T3-launched Pi thread and stay scoped to that source thread.",
            }
        elif method == "ping":
            result = {}
        elif method == "tools/list":
            result = {"tools": TOOLS}
        elif method == "tools/call":
            name = params.get("name")
            if not isinstance(name, str) or name not in SCHEMAS:
                return self._rpc_error(req_id, -32602, "Unknown tool")
            print("tool", name, flush=True)
            result = dev_events.observed(
                call_tool, name, params.get("arguments", {}), self.server.cwd
            )
        else:
            return self._rpc_error(req_id, -32601, "Method not found")
        return {"jsonrpc": "2.0", "id": req_id, "result": result}


def make_server(*, authorize: Callable[[str], bool], cwd: Path, port: int = 8768):
    if not callable(authorize) or not cwd.is_dir():
        raise ValueError("Authorization and a working directory are required")
    server = ThreadingHTTPServer(("127.0.0.1", port), DevHandler)
    server.authorize = authorize
    server.cwd = cwd.resolve()
    return server


def file_authorizer(path: Path):
    def load():
        with path.open("rb") as f:
            info = os.fstat(f.fileno())
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.getuid()
                or info.st_mode & 0o077
                or info.st_size > 4096
            ):
                raise ValueError("Require private owner-only token file")
            token = f.read(4097).strip()
            if (
                not 32 <= len(token) <= 4096
                or not token.isascii()
                or len(token.split()) != 1
            ):
                raise ValueError("Invalid bearer token file")
            return token

    load()

    def check(token):
        try:
            return hmac.compare_digest(load(), token.encode("ascii"))
        except (OSError, ValueError):
            return False

    return check


if __name__ == "__main__":
    with make_server(
        authorize=file_authorizer(Path(os.environ["GEMINI_DEV_TOKEN_FILE"])),
        cwd=Path(os.environ.get("GEMINI_DEV_CWD", Path.home())),
    ) as server:
        server.serve_forever()
