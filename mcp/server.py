#!/usr/bin/env python3
"""Minimal MCP Streamable HTTP server on loopback for the isolated synthetic task.

Transport: single JSON response per POST /mcp (no SSE stream).
Auth: OAuth 2.0 client-credentials bearer token + per-task capability token.
No arbitrary commands, paths, or data access exist in this server.
"""
from __future__ import annotations

import base64
import ipaddress
import json
import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

from task_store import StoreError, TaskStore

SERVER_NAME = "gemini-task-safe"
SERVER_VERSION = "0.1.0"
SUPPORTED_PROTOCOLS = ("2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05")
MAX_BODY_BYTES = 32 * 1024
MAX_TOKEN_BODY_BYTES = 4 * 1024

TOOLS = [
    {
        "name": "task_read_marker",
        "title": "Read the synthetic task marker",
        "description": (
            "Read the random marker from this synthetic task's single isolated test file. "
            "Pass the exact task_id and task_token from the task prompt."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "task_id": {"type": "string", "description": "Task identifier from the task prompt."},
                "task_token": {"type": "string", "description": "Task capability token from the task prompt."},
            },
            "required": ["task_id", "task_token"],
            "additionalProperties": False,
        },
        "annotations": {
            "readOnlyHint": True,
            "destructiveHint": False,
            "idempotentHint": True,
            "openWorldHint": False,
        },
    },
    {
        "name": "task_replace_marker",
        "title": "Replace the synthetic task marker",
        "description": (
            "Replace the marker in the synthetic task's single test file after reading it. "
            "new_value must match ^[A-Za-z0-9_-]{8,64}$ and differ from the current marker. "
            "No file path is accepted."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "task_id": {"type": "string", "description": "Task identifier from the task prompt."},
                "task_token": {"type": "string", "description": "Task capability token from the task prompt."},
                "new_value": {
                    "type": "string",
                    "pattern": "^[A-Za-z0-9_-]{8,64}$",
                    "description": "Replacement synthetic marker (8-64 URL-safe characters).",
                },
            },
            "required": ["task_id", "task_token", "new_value"],
            "additionalProperties": False,
        },
        "annotations": {
            "readOnlyHint": False,
            "destructiveHint": False,
            "idempotentHint": False,
            "openWorldHint": False,
        },
    },
    {
        "name": "task_run_check",
        "title": "Run the fixed synthetic task check",
        "description": (
            "Run the fixed marker round-trip check on the synthetic task's single test file and "
            "return the task-bound result and access expiry. No command can be selected."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "task_id": {"type": "string", "description": "Task identifier from the task prompt."},
                "task_token": {"type": "string", "description": "Task capability token from the task prompt."},
            },
            "required": ["task_id", "task_token"],
            "additionalProperties": False,
        },
        "annotations": {
            "readOnlyHint": True,
            "destructiveHint": False,
            "idempotentHint": False,
            "openWorldHint": False,
        },
    },
]
TOOL_NAMES = {tool["name"] for tool in TOOLS}


def _fail_start(message: str) -> "NoReturn":  # type: ignore[name-defined]
    print(f"server error: {message}", file=sys.stderr)
    raise SystemExit(2)


def load_config() -> dict[str, Any]:
    host = os.environ.get("HOST", "127.0.0.1")
    try:
        if not ipaddress.ip_address(host).is_loopback:
            _fail_start("HOST must be a loopback address (127.0.0.1 only)")
    except ValueError:
        _fail_start("HOST must be an IP loopback address")
    if host != "127.0.0.1":
        _fail_start("HOST must be 127.0.0.1 for this minimal server")

    port_raw = os.environ.get("GEMINI_TASK_MCP_PORT", "8767")
    try:
        port = int(port_raw)
    except ValueError:
        _fail_start("PORT is invalid")
    if not 1 <= port <= 65535:
        _fail_start("PORT out of range")

    public_url = os.environ.get("GEMINI_TASK_MCP_PUBLIC_URL", f"http://127.0.0.1:{port}")
    parsed = urlsplit(public_url)
    if parsed.username or parsed.password or parsed.query or parsed.fragment or parsed.path not in ("", "/"):
        _fail_start("PUBLIC_URL must be an origin only")
    if not parsed.hostname or not parsed.netloc:
        _fail_start("PUBLIC_URL must include scheme and host")
    if parsed.scheme == "http":
        if parsed.hostname not in ("127.0.0.1", "localhost", "::1"):
            _fail_start("PUBLIC_URL must use https outside loopback")
    elif parsed.scheme != "https":
        _fail_start("PUBLIC_URL scheme must be http (loopback) or https")
    public_base = f"{parsed.scheme}://{parsed.netloc}"

    allowed_hosts = {f"127.0.0.1:{port}", f"localhost:{port}"}
    if parsed.netloc:
        allowed_hosts.add(parsed.netloc.lower())
    for item in os.environ.get("GEMINI_TASK_MCP_ALLOWED_HOSTS", "").split(","):
        item = item.strip().lower()
        if item:
            allowed_hosts.add(item)

    allowed_origins = {
        item.strip().lower().rstrip("/")
        for item in os.environ.get("GEMINI_TASK_MCP_ALLOWED_ORIGINS", "").split(",")
        if item.strip()
    }

    access_ttl_raw = os.environ.get("GEMINI_TASK_MCP_ACCESS_TTL", "900")
    try:
        access_ttl = int(access_ttl_raw)
    except ValueError:
        _fail_start("ACCESS_TTL is invalid")
    if not 1 <= access_ttl <= 86400:
        _fail_start("ACCESS_TTL out of range")

    state_dir = os.environ.get("GEMINI_TASK_MCP_STATE_DIR", "~/Projects/_tmp/gem-task-mcp/state")
    return {
        "host": host,
        "port": port,
        "public_base": public_base,
        "allowed_hosts": allowed_hosts,
        "allowed_origins": allowed_origins,
        "access_ttl": access_ttl,
        "state_dir": Path(state_dir).expanduser().resolve(),
    }


class TaskMcpServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, cfg: dict[str, Any]):
        self.cfg = cfg
        self.store = TaskStore(cfg["state_dir"], access_ttl=cfg["access_ttl"])
        super().__init__((cfg["host"], cfg["port"]), TaskMcpHandler)


class TaskMcpHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "gemini-task-safe/0.1"
    sys_version = ""

    @property
    def cfg(self) -> dict[str, Any]:
        return self.server.cfg  # type: ignore[attr-defined]

    @property
    def store(self) -> TaskStore:
        return self.server.store  # type: ignore[attr-defined]

    # --- transport helpers ---

    def log_message(self, fmt: str, *args: Any) -> None:  # noqa: A002
        return

    def log_request(self, code: Any = "-", size: Any = "-") -> None:
        path = urlsplit(getattr(self, "path", "")).path
        sys.stderr.write(f"[mcp-http] {self.command} {path} {code} {size}\n")

    def _send(self, status: int, body: bytes, content_type: str | None = None, extra: dict[str, str] | None = None) -> None:
        self.send_response(status)
        if content_type:
            self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Connection", "close")
        for key, value in (extra or {}).items():
            self.send_header(key, value)
        self.end_headers()
        if self.command != "HEAD" and body:
            self.wfile.write(body)
        self.close_connection = True

    def _json(self, status: int, payload: Any, extra: dict[str, str] | None = None) -> None:
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode("utf-8")
        self._send(status, body, "application/json; charset=utf-8", extra)

    def _empty(self, status: int, extra: dict[str, str] | None = None) -> None:
        self._send(status, b"", None, extra)

    def _guard(self) -> bool:
        hosts = self.server.cfg["allowed_hosts"]  # type: ignore[attr-defined]
        host = (self.headers.get("Host") or "").strip().lower()
        if not host or host not in hosts:
            self._json(403, {"error": "forbidden_host"})
            return False
        origin_values = self.headers.get_all("Origin") or []
        if origin_values:
            allowed = self.server.cfg["allowed_origins"]  # type: ignore[attr-defined]
            for origin in origin_values:
                if origin.strip().lower().rstrip("/") not in allowed:
                    self._json(403, {"error": "forbidden_origin"})
                    return False
        return True

    def _path(self) -> str:
        return urlsplit(self.path).path

    def _read_body(self, limit: int) -> bytes | None:
        length_header = self.headers.get("Content-Length")
        try:
            length = int(length_header) if length_header is not None else -1
        except ValueError:
            length = -1
        if length < 0:
            self._json(411, {"error": "length_required"})
            return None
        if length > limit:
            self._json(413, {"error": "payload_too_large"})
            return None
        body = self.rfile.read(length)
        if len(body) != length:
            self._json(400, {"error": "incomplete_body"})
            return None
        return body

    def _bearer_token(self) -> str | None:
        values = self.headers.get_all("Authorization") or []
        if len(values) != 1:
            return None
        parts = values[0].strip().split(None, 1)
        if len(parts) != 2 or parts[0].lower() != "bearer":
            return None
        return parts[1].strip()

    def _www_authenticate(self) -> str:
        public_base = self.server.cfg["public_base"]  # type: ignore[attr-defined]
        resource_metadata = f"{public_base}/.well-known/oauth-protected-resource/mcp"
        return f'Bearer realm="gemini-task-mcp", resource_metadata="{resource_metadata}", error="invalid_token"'

    # --- metadata endpoints ---

    def _metadata_protected_resource(self) -> dict[str, Any]:
        base = self.server.cfg["public_base"]  # type: ignore[attr-defined]
        return {
            "resource": f"{base}/mcp",
            "authorization_servers": [base],
            "scopes_supported": ["mcp:task"],
            "bearer_methods_supported": ["header"],
            "resource_name": SERVER_NAME,
        }

    def _metadata_authorization_server(self) -> dict[str, Any]:
        base = self.server.cfg["public_base"]  # type: ignore[attr-defined]
        return {
            "issuer": base,
            "token_endpoint": f"{base}/oauth/token",
            "grant_types_supported": ["client_credentials"],
            "token_endpoint_auth_methods_supported": ["client_secret_basic", "client_secret_post"],
            "scopes_supported": ["mcp:task"],
        }

    # --- OAuth token endpoint ---

    def _handle_token(self) -> None:
        ctype = (self.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
        if ctype != "application/x-www-form-urlencoded":
            self._json(400, {"error": "invalid_request"})
            return
        body = self._read_body(MAX_TOKEN_BODY_BYTES)
        if body is None:
            return
        try:
            form = parse_qs(body.decode("utf-8"), keep_blank_values=True, max_num_fields=16)
        except (UnicodeDecodeError, ValueError):
            self._json(400, {"error": "invalid_request"})
            return
        if any(len(values) != 1 for values in form.values()):
            self._json(400, {"error": "invalid_request"})
            return
        vals = {key: values[0] for key, values in form.items()}
        grant_type = vals.get("grant_type")
        if grant_type != "client_credentials":
            self._json(400, {"error": "unsupported_grant_type"})
            return
        if vals.get("scope") not in (None, "", "mcp:task"):
            self._json(400, {"error": "invalid_scope"})
            return
        client_id = vals.get("client_id")
        client_secret = vals.get("client_secret")
        auth_header = self.headers.get("Authorization")
        if auth_header:
            if client_id is not None or client_secret is not None:
                self._json(400, {"error": "invalid_request"})
                return
            parts = auth_header.strip().split(None, 1)
            if len(parts) != 2 or parts[0].lower() != "basic":
                self._json(401, {"error": "invalid_client"}, {"WWW-Authenticate": 'Basic realm="gemini-task-mcp"'})
                return
            try:
                decoded = base64.b64decode(parts[1], validate=True).decode("utf-8")
            except Exception:
                self._json(401, {"error": "invalid_client"}, {"WWW-Authenticate": 'Basic realm="gemini-task-mcp"'})
                return
            if ":" not in decoded:
                self._json(401, {"error": "invalid_client"}, {"WWW-Authenticate": 'Basic realm="gemini-task-mcp"'})
                return
            basic_id, basic_secret = decoded.split(":", 1)
            client_id = unquote(basic_id)
            client_secret = unquote(basic_secret)
        issued = self.store.issue_access_token(client_id, client_secret, vals.get("scope"))
        if issued is None:
            self._json(401, {"error": "invalid_client"}, {"WWW-Authenticate": 'Basic realm="gemini-task-mcp"'})
            return
        self._json(200, issued)

    # --- MCP JSON-RPC ---

    @staticmethod
    def _rpc_error(req_id: Any, code: int, message: str) -> dict[str, Any]:
        return {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}}

    @staticmethod
    def _tool_result(payload: dict[str, Any]) -> dict[str, Any]:
        return {
            "content": [{"type": "text", "text": json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)}],
            "structuredContent": payload,
            "isError": payload.get("ok") is not True,
        }

    def _handle_tools_call(self, params: dict[str, Any]) -> dict[str, Any]:
        name = params.get("name")
        arguments = params.get("arguments", {})
        if not isinstance(name, str) or name not in TOOL_NAMES:
            return self._rpc_error(None, -32602, "Unknown tool")
        if not isinstance(arguments, dict):
            return self._tool_result({"ok": False, "error": "invalid_arguments"})
        if name in ("task_read_marker", "task_run_check"):
            allowed = {"task_id", "task_token"}
            required = allowed
        else:
            allowed = {"task_id", "task_token", "new_value"}
            required = allowed
        if set(arguments.keys()) != required or not all(isinstance(arguments[k], str) for k in required):
            return self._tool_result({"ok": False, "error": "invalid_arguments"})
        task_id = arguments["task_id"]
        task_token = arguments["task_token"]
        if name == "task_read_marker":
            payload = self.store.tool_read_marker(task_id, task_token)
        elif name == "task_replace_marker":
            payload = self.store.tool_replace_marker(task_id, task_token, arguments["new_value"])
        else:
            payload = self.store.tool_run_check(task_id, task_token)
        return self._tool_result(payload)

    def _dispatch(self, request: dict[str, Any]) -> tuple[dict[str, Any] | None, int]:
        req_id = request.get("id")
        method = request.get("method")
        if not isinstance(method, str):
            return self._rpc_error(req_id, -32600, "Invalid Request"), 400
        params = request.get("params", {})
        if "id" not in request:
            # JSON-RPC notification: no response body, HTTP 202.
            return None, 202
        if params is None:
            params = {}
        if not isinstance(params, dict):
            return self._rpc_error(req_id, -32602, "Invalid params"), 200
        if method == "initialize":
            requested = params.get("protocolVersion")
            version = requested if isinstance(requested, str) and requested in SUPPORTED_PROTOCOLS else SUPPORTED_PROTOCOLS[0]
            result = {
                "protocolVersion": version,
                "capabilities": {"tools": {"listChanged": False}},
                "serverInfo": {"name": SERVER_NAME, "version": SERVER_VERSION},
                "instructions": (
                    "Isolated synthetic marker task only. Use exactly the task_id and task_token from the task prompt "
                    "with task_read_marker, then task_replace_marker with a new marker, then task_run_check. "
                    "No paths or commands are accepted; access expires and is revoked on completion."
                ),
            }
            return {"jsonrpc": "2.0", "id": req_id, "result": result}, 200
        if method == "ping":
            return {"jsonrpc": "2.0", "id": req_id, "result": {}}, 200
        if method == "tools/list":
            return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS}}, 200
        if method == "tools/call":
            name = params.get("name")
            if not isinstance(name, str) or name not in TOOL_NAMES:
                return self._rpc_error(req_id, -32602, "Unknown tool"), 200
            result = self._handle_tools_call(params)
            if "error" in result and "jsonrpc" in result:
                result["id"] = req_id
                return result, 400
            return {"jsonrpc": "2.0", "id": req_id, "result": result}, 200
        return self._rpc_error(req_id, -32601, "Method not found"), 200

    def _handle_mcp_post(self) -> None:
        token = self._bearer_token()
        if token is None or not self.store.verify_access_token(token):
            self.store.audit("http_auth", result="denied", reason="invalid_or_missing_bearer")
            self._json(401, {"error": "invalid_token"}, {"WWW-Authenticate": self._www_authenticate()})
            return
        ctype = (self.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
        if ctype != "application/json":
            self._json(415, {"error": "unsupported_media_type"})
            return
        body = self._read_body(MAX_BODY_BYTES)
        if body is None:
            return
        try:
            parsed = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            self._json(400, self._rpc_error(None, -32700, "Parse error"))
            return
        if not isinstance(parsed, dict):
            self._json(400, self._rpc_error(None, -32600, "Invalid Request"))
            return
        if parsed.get("jsonrpc") != "2.0":
            self._json(400, self._rpc_error(parsed.get("id"), -32600, "Invalid Request"))
            return
        try:
            response, status = self._dispatch(parsed)
        except Exception as exc:  # keep exception details out of client replies
            sys.stderr.write(f"[mcp-http] internal error: {type(exc).__name__}\n")
            if "id" in parsed and isinstance(parsed.get("method"), str):
                self._json(500, self._rpc_error(parsed.get("id"), -32603, "Internal error"))
            else:
                self._json(500, {"error": "internal_error"})
            return
        if response is None:
            self._empty(status)
            return
        self._json(status, response)

    # --- HTTP verbs / routing ---

    def do_GET(self) -> None:
        if not self._guard():
            return
        if urlsplit(self.path).query:
            self._json(400, {"error": "query_not_allowed"})
            return
        path = self._path()
        if path == "/healthz":
            self._json(200, {"ok": True, "service": SERVER_NAME})
            return
        if path in ("/.well-known/oauth-protected-resource", "/.well-known/oauth-protected-resource/mcp"):
            self._json(200, self._metadata_protected_resource())
            return
        if path == "/.well-known/oauth-authorization-server":
            self._json(200, self._metadata_authorization_server())
            return
        if path == "/mcp":
            self._json(405, {"error": "method_not_allowed"}, {"Allow": "POST"})
            return
        self._json(404, {"error": "not_found"})

    def do_POST(self) -> None:
        if not self._guard():
            return
        if urlsplit(self.path).query:
            self._json(400, {"error": "query_not_allowed"})
            return
        path = self._path()
        if path == "/oauth/token":
            self._handle_token()
            return
        if path == "/mcp":
            self._handle_mcp_post()
            return
        self._json(404, {"error": "not_found"})

    def do_DELETE(self) -> None:
        if not self._guard():
            return
        self._json(405, {"error": "method_not_allowed"}, {"Allow": "POST"})

    def do_OPTIONS(self) -> None:
        if not self._guard():
            return
        self._empty(405, {"Allow": "POST"})

    def do_HEAD(self) -> None:
        if not self._guard():
            return
        self._empty(405, {"Allow": "POST"})

    def do_PUT(self) -> None:
        if not self._guard():
            return
        self._empty(405, {"Allow": "POST"})


def main() -> int:
    cfg = load_config()
    try:
        httpd = TaskMcpServer(cfg)
    except StoreError as exc:
        print(f"server error: {exc}", file=sys.stderr)
        return 2
    print(
        json.dumps(
            {
                "service": SERVER_NAME,
                "bind": f"{cfg['host']}:{cfg['port']}",
                "public_base": cfg["public_base"],
                "state_dir": str(cfg["state_dir"]),
            },
            ensure_ascii=False,
        ),
        file=sys.stderr,
        flush=True,
    )
    try:
        httpd.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
