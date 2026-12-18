#!/usr/bin/env python3
"""Synthetic-only MCP Streamable HTTP probe (no auth) for Gemini native custom MCP.

Single synthetic task bound on the server. One private marker file only:
~/Projects/_tmp/gem-task-us/marker.txt. No paths, commands, project data, or secrets.
"""
from __future__ import annotations

import json
import os
import re
import secrets
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

HOST = "127.0.0.1"
PORT = 8767
MARKER_PATH = Path(os.path.expanduser("~/Projects/_tmp/gem-task-us/marker.txt"))
SAFE_MARKER_RE = re.compile(r"^[0-9a-f]{32}$")
LOCK = threading.Lock()
EXPECTED = {"marker": ""}

TOOLS = [
    {
        "name": "task_read_marker",
        "annotations": {"readOnlyHint": True, "openWorldHint": False},
        "description": "Read the current marker of the single synthetic task.",
        "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
    },
    {
        "name": "task_replace_marker",
        "annotations": {"readOnlyHint": False, "openWorldHint": False},
        "description": "Replace the marker of the single synthetic task with a new 32-character lowercase hex marker.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "new_value": {
                    "type": "string",
                    "description": "New synthetic marker (32 lowercase hex characters).",
                }
            },
            "required": ["new_value"],
            "additionalProperties": False,
        },
    },
    {
        "name": "task_run_check",
        "annotations": {"readOnlyHint": True, "openWorldHint": False},
        "description": "Verify that the single synthetic task marker file matches the expected marker.",
        "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
    },
]
TOOL_NAMES = {tool["name"] for tool in TOOLS}


def write_marker(value: str) -> None:
    MARKER_PATH.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(MARKER_PATH, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.write(fd, value.encode("ascii"))
    finally:
        os.close(fd)
    try:
        os.chmod(MARKER_PATH, 0o600)
    except OSError:
        pass


def read_marker() -> str:
    return MARKER_PATH.read_text("ascii").strip()


class ProbeHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):  # no raw request logs
        return

    def _send(self, status: int, body: bytes = b"", ctype: str | None = None, headers: dict | None = None) -> None:
        self.send_response(status)
        if ctype:
            self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        if body and self.command != "HEAD":
            try:
                self.wfile.write(body)
            except BrokenPipeError:
                pass
        self.close_connection = True

    def _json(self, status: int, obj: dict) -> None:
        body = json.dumps(obj, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        accept = (self.headers.get("Accept") or "").lower()
        if (
            self.command == "POST"
            and "text/event-stream" in accept
            and "application/json" not in accept
            and "*/*" not in accept
        ):
            event = b"event: message\ndata: " + body + b"\n\n"
            self._send(status, event, "text/event-stream")
        else:
            self._send(status, body, "application/json")

    def _read_body(self) -> bytes | None:
        limit = 64 * 1024
        if "chunked" in (self.headers.get("Transfer-Encoding") or "").lower():
            chunks: list[bytes] = []
            total = 0
            while True:
                line = self.rfile.readline(128)
                if not line:
                    return None
                try:
                    size = int(line.split(b";", 1)[0].strip(), 16)
                except ValueError:
                    return None
                if size < 0:
                    return None
                if size == 0:
                    while True:
                        trailer = self.rfile.readline(1024)
                        if trailer in (b"\r\n", b"\n", b""):
                            break
                    break
                total += size
                if total > limit:
                    return None
                data = self.rfile.read(size)
                if len(data) != size:
                    return None
                chunks.append(data)
                self.rfile.read(2)
            return b"".join(chunks)
        raw = self.headers.get("Content-Length")
        try:
            length = int(raw) if raw is not None else 0
        except ValueError:
            return None
        if length < 0 or length > limit:
            return None
        return self.rfile.read(length) if length else b""

    @staticmethod
    def _rpc_error(req_id, code: int, message: str) -> dict:
        return {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}}

    @staticmethod
    def _tool_result(text: str, is_error: bool = False) -> dict:
        result = {"content": [{"type": "text", "text": text}]}
        if is_error:
            result["isError"] = True
        return result

    def _dispatch(self, request: dict):
        req_id = request.get("id")
        method = request.get("method")
        if not isinstance(method, str):
            return self._rpc_error(req_id, -32600, "Invalid Request")
        if "id" not in request:
            return None  # JSON-RPC notification -> HTTP 202
        params = request.get("params")
        if params is None:
            params = {}
        if not isinstance(params, dict):
            return self._rpc_error(req_id, -32602, "Invalid params")
        if method == "initialize":
            version = params.get("protocolVersion")
            if not isinstance(version, str) or not version:
                version = "2025-06-18"
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": version,
                    "capabilities": {"tools": {"listChanged": False}},
                    "serverInfo": {"name": "gemini-task-probe", "version": "0.1.0"},
                    "instructions": (
                        "Synthetic task only. Read the marker using task_read_marker. Replace it only when requested."
                    ),
                },
            }
        if method == "ping":
            return {"jsonrpc": "2.0", "id": req_id, "result": {}}
        if method == "tools/list":
            return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS}}
        if method == "tools/call":
            name = params.get("name")
            if not isinstance(name, str) or name not in TOOL_NAMES:
                with LOCK:
                    print("tool unknown", flush=True)
                return self._rpc_error(req_id, -32602, "Unknown tool")
            with LOCK:
                print(f"tool {name}", flush=True)
            arguments = params.get("arguments")
            if not isinstance(arguments, dict):
                arguments = {}
            if name == "task_read_marker":
                with LOCK:
                    try:
                        marker = read_marker()
                    except OSError:
                        result = self._tool_result("marker unavailable", True)
                    else:
                        result = (
                            self._tool_result(marker)
                            if SAFE_MARKER_RE.fullmatch(marker)
                            else self._tool_result("marker invalid", True)
                        )
            elif name == "task_replace_marker":
                new_value = arguments.get("new_value")
                if not isinstance(new_value, str) or not SAFE_MARKER_RE.fullmatch(new_value):
                    result = self._tool_result("invalid new_value", True)
                else:
                    with LOCK:
                        try:
                            write_marker(new_value)
                            EXPECTED["marker"] = new_value
                        except OSError:
                            result = self._tool_result("write failed", True)
                        else:
                            result = self._tool_result(new_value)
            else:  # task_run_check
                with LOCK:
                    try:
                        current = read_marker()
                    except OSError:
                        result = self._tool_result("marker unavailable", True)
                    else:
                        passed = current == EXPECTED["marker"] and bool(SAFE_MARKER_RE.fullmatch(current))
                        result = self._tool_result("ok" if passed else "mismatch", not passed)
            return {"jsonrpc": "2.0", "id": req_id, "result": result}
        return self._rpc_error(req_id, -32601, "Method not found")

    def do_POST(self) -> None:
        path = urlsplit(self.path).path
        if path not in ("/mcp", "/mcp/"):
            self._send(404, b"not found", "text/plain")
            return
        self._serve_rpc(self._dispatch)

    def _serve_rpc(self, dispatch) -> None:
        body = self._read_body()
        if body is None:
            self._json(400, self._rpc_error(None, -32700, "Parse error"))
            return
        try:
            request = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            self._json(400, self._rpc_error(None, -32700, "Parse error"))
            return
        if not isinstance(request, dict) or request.get("jsonrpc") != "2.0":
            req_id = request.get("id") if isinstance(request, dict) else None
            self._json(400, self._rpc_error(req_id, -32600, "Invalid Request"))
            return
        response = dispatch(request)
        if response is None:
            self._send(202)
            return
        self._json(200, response)

    def do_GET(self) -> None:
        if urlsplit(self.path).path in ("/mcp", "/mcp/"):
            self._send(405, b"", None, {"Allow": "POST"})
        else:
            self._send(404, b"not found", "text/plain")

    def do_DELETE(self) -> None:
        self._send(405, b"", None, {"Allow": "POST"})

    def do_OPTIONS(self) -> None:
        self._send(405, b"", None, {"Allow": "POST"})


def main() -> None:
    marker = secrets.token_hex(16)
    write_marker(marker)
    EXPECTED["marker"] = marker
    server = ThreadingHTTPServer((HOST, PORT), ProbeHandler)
    server.daemon_threads = True
    print(f"probe ready on http://{HOST}:{PORT}/mcp", flush=True)
    try:
        server.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
