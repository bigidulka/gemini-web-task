#!/usr/bin/env python3
"""End-to-end local HTTP tests for the synthetic task MCP server.

Runs the real server on loopback and exercises OAuth, MCP initialize/list/call,
the complete synthetic task flow, expiry/revocation, and refusals.
Never prints tokens or client secrets.
"""
from __future__ import annotations

import base64
import http.client
import json
import os
import secrets
import shutil
import socket
import stat
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import urlencode

ROOT = Path(__file__).resolve().parent.parent
SCRATCH = Path(os.path.expanduser("~/Projects/_tmp/gem-task-mcp"))
SCRATCH.mkdir(parents=True, exist_ok=True)
CHECKS = 0


def check(condition: bool, name: str) -> None:
    global CHECKS
    if not condition:
        raise AssertionError(f"CHECK FAILED: {name}")
    CHECKS += 1
    print(f"ok {CHECKS:02d} - {name}")


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def run_admin(state_dir: Path, *args: str) -> tuple[int, str, str]:
    proc = subprocess.run(
        [sys.executable, str(ROOT / "admin.py"), "--state-dir", str(state_dir), *args],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=20,
        env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"},
    )
    return proc.returncode, proc.stdout, proc.stderr


class HttpClient:
    def __init__(self, port: int):
        self.port = port

    def request(self, method: str, path: str, body=None, headers: dict[str, str] | None = None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=15)
        hdrs = dict(headers or {})
        data: bytes | None = None
        if isinstance(body, (dict, list)):
            data = json.dumps(body).encode("utf-8")
            hdrs.setdefault("Content-Type", "application/json")
        elif isinstance(body, str):
            data = body.encode("utf-8")
        elif isinstance(body, (bytes, bytearray)):
            data = bytes(body)
        try:
            conn.request(method, path, body=data, headers=hdrs)
            resp = conn.getresponse()
            raw = resp.read()
            resp_headers = {k.lower(): v for k, v in resp.getheaders()}
            parsed = None
            if raw:
                try:
                    parsed = json.loads(raw.decode("utf-8"))
                except Exception:
                    parsed = None
            return resp.status, resp_headers, parsed
        finally:
            conn.close()


def start_server(state_dir: Path, port: int, log_path: Path, extra_env: dict[str, str] | None = None) -> subprocess.Popen:
    env = os.environ.copy()
    env.update(
        {
            "PYTHONDONTWRITEBYTECODE": "1",
            "GEMINI_TASK_MCP_STATE_DIR": str(state_dir),
            "GEMINI_TASK_MCP_PORT": str(port),
        }
    )
    if extra_env:
        env.update(extra_env)
    log_fh = open(log_path, "ab")
    proc = subprocess.Popen(
        [sys.executable, str(ROOT / "server.py")],
        cwd=ROOT,
        env=env,
        stdout=log_fh,
        stderr=subprocess.STDOUT,
    )
    deadline = time.time() + 8
    client = HttpClient(port)
    while time.time() < deadline:
        if proc.poll() is not None:
            raise AssertionError("server exited during startup")
        try:
            status, _, parsed = client.request("GET", "/healthz")
            if status == 200 and isinstance(parsed, dict) and parsed.get("ok") is True:
                return proc
        except OSError:
            pass
        time.sleep(0.05)
    proc.terminate()
    raise AssertionError("server did not become ready")


def mcp_rpc(port: int, token: str, method: str, params=None, req_id=1, extra_headers=None):
    body: dict = {"jsonrpc": "2.0", "id": req_id, "method": method}
    if params is not None:
        body["params"] = params
    headers = {"Authorization": f"Bearer {token}"}
    if extra_headers:
        headers.update(extra_headers)
    return HttpClient(port).request("POST", "/mcp", body, headers)


def tool_call(port: int, token: str, name: str, arguments: dict, req_id: int = 10):
    status, headers, parsed = mcp_rpc(port, token, "tools/call", {"name": name, "arguments": arguments}, req_id=req_id)
    result = (parsed or {}).get("result")
    payload = None
    if isinstance(result, dict) and isinstance(result.get("structuredContent"), dict):
        payload = result["structuredContent"]
    return status, headers, parsed, result, payload


def stop_server(proc: subprocess.Popen) -> None:
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


def read_auth(state_dir: Path) -> dict:
    return json.loads((state_dir / "auth.json").read_text("utf-8"))


def main() -> int:
    base_dir = SCRATCH / f"test-{os.getpid()}-{secrets.token_hex(4)}"
    base_dir.mkdir(mode=0o700)
    state_dir = base_dir / "state"
    log_path = base_dir / "server.log"
    expiry_dir = base_dir / "expiry-state"
    expiry_log = base_dir / "expiry-server.log"
    server_proc = None
    expiry_proc = None
    try:
        # --- local admin bootstrap ---
        rc, out, err = run_admin(state_dir, "init")
        check(rc == 0 and '"ok":true' in out.replace(" ", "") and "gsecret_" not in out, "admin init creates OAuth client without printing secret")
        auth = read_auth(state_dir)
        check(bool(auth.get("client_id")) and bool(auth.get("client_secret")), "local credentials file contains client id/secret")
        auth_mode = stat.S_IMODE(os.stat(state_dir / "auth.json").st_mode)
        check(auth_mode == 0o600, "auth.json mode is 0600")
        check(stat.S_IMODE(os.stat(state_dir).st_mode) == 0o700, "state directory mode is 0700")
        client_id = auth["client_id"]
        client_secret = auth["client_secret"]

        port = free_port()
        server_proc = start_server(state_dir, port, log_path)
        client = HttpClient(port)

        # --- guardrails ---
        status, headers, parsed = mcp_rpc(port, "gat_" + "x" * 43, "initialize", {"protocolVersion": "2025-11-25"})
        check(status == 401 and "resource_metadata=" in headers.get("www-authenticate", ""), "MCP rejects invalid bearer with 401 and OAuth resource metadata")

        status, headers, parsed = client.request("POST", "/mcp", {"jsonrpc": "2.0", "id": 1, "method": "initialize"})
        check(status == 401 and "resource_metadata=" in headers.get("www-authenticate", ""), "MCP rejects missing bearer with 401")

        status, headers, parsed = client.request("GET", "/healthz")
        check(status == 200 and parsed == {"ok": True, "service": "gemini-task-safe"}, "health endpoint is local and minimal")

        status, _, protected = client.request("GET", "/.well-known/oauth-protected-resource/mcp")
        check(status == 200 and protected.get("resource") == f"http://127.0.0.1:{port}/mcp", "protected-resource metadata binds /mcp resource")
        check(protected.get("authorization_servers") == [f"http://127.0.0.1:{port}"] and protected.get("scopes_supported") == ["mcp:task"], "protected-resource metadata advertises authorization server and scope")
        status, _, protected_root = client.request("GET", "/.well-known/oauth-protected-resource")
        check(status == 200 and protected_root == protected, "root protected-resource metadata mirrors /mcp path")
        status, _, as_meta = client.request("GET", "/.well-known/oauth-authorization-server")
        check(status == 200 and as_meta.get("token_endpoint") == f"http://127.0.0.1:{port}/oauth/token", "authorization-server metadata exposes token endpoint")
        check(as_meta.get("grant_types_supported") == ["client_credentials"] and as_meta.get("issuer") == f"http://127.0.0.1:{port}", "authorization-server metadata limits grant to client_credentials")

        # --- OAuth token endpoint ---
        def token_request(form: dict, headers: dict | None = None):
            hdrs = {"Content-Type": "application/x-www-form-urlencoded"}
            if headers:
                hdrs.update(headers)
            return client.request("POST", "/oauth/token", urlencode(form), hdrs)

        status, _, parsed = token_request({"grant_type": "client_credentials", "client_id": client_id, "client_secret": "wrong"})
        check(status == 401 and parsed.get("error") == "invalid_client", "token endpoint refuses wrong client secret")

        status, _, parsed = token_request({"grant_type": "password", "client_id": client_id, "client_secret": client_secret})
        check(status == 400 and parsed.get("error") == "unsupported_grant_type", "token endpoint refuses other grant types")

        status, _, parsed = token_request({"grant_type": "client_credentials", "client_id": client_id, "client_secret": client_secret, "scope": "admin"})
        check(status == 400 and parsed.get("error") == "invalid_scope", "token endpoint refuses other scopes")

        basic = base64.b64encode(f"{client_id}:{client_secret}".encode()).decode()
        status, _, token_payload = token_request({"grant_type": "client_credentials"}, {"Authorization": f"Basic {basic}"})
        check(status == 200 and token_payload.get("token_type") == "Bearer" and token_payload.get("scope") == "mcp:task", "token endpoint issues scoped bearer token via Basic auth")
        check(isinstance(token_payload.get("access_token"), str) and token_payload["access_token"].startswith("gat_") and token_payload.get("expires_in") == 900, "access token shape and TTL")
        access_token = token_payload["access_token"]

        status, _, token_payload2 = token_request({"grant_type": "client_credentials", "client_id": client_id, "client_secret": client_secret})
        check(status == 200 and token_payload2.get("access_token") != access_token, "token endpoint accepts client_secret_post and issues distinct tokens")
        access_token2 = token_payload2["access_token"]

        # --- MCP initialize/list ---
        status, headers, parsed = mcp_rpc(port, access_token, "initialize", {"protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": {"name": "local-test", "version": "1"}})
        result = (parsed or {}).get("result", {})
        check(status == 200 and result.get("protocolVersion") == "2025-11-25", "MCP initialize negotiates protocol version")
        check(result.get("serverInfo", {}).get("name") == "gemini-task-safe" and "tools" in result.get("capabilities", {}), "MCP initialize returns server info and tools capability")

        status, headers, parsed = client.request("POST", "/mcp", {"jsonrpc": "2.0", "method": "notifications/initialized"}, {"Authorization": f"Bearer {access_token}"})
        check(status == 202 and parsed is None, "MCP initialized notification returns 202 with empty body")

        status, headers, parsed = mcp_rpc(port, access_token, "tools/list", req_id=2)
        tools = (parsed or {}).get("result", {}).get("tools", [])
        names = sorted(tool.get("name") for tool in tools if isinstance(tool, dict))
        check(status == 200 and names == ["task_read_marker", "task_replace_marker", "task_run_check"], "tools/list exposes exactly the three synthetic task tools")
        by_name = {tool["name"]: tool for tool in tools}
        check(all(tool["inputSchema"].get("additionalProperties") is False for tool in tools), "all tool schemas reject additional properties")
        check(all("path" not in tool["inputSchema"]["properties"] and "command" not in tool["inputSchema"]["properties"] for tool in tools), "no tool accepts a path or command parameter")
        check(sorted(by_name["task_read_marker"]["inputSchema"]["properties"]) == ["task_id", "task_token"], "read schema takes only task_id/task_token")
        check(sorted(by_name["task_run_check"]["inputSchema"]["properties"]) == ["task_id", "task_token"], "check schema takes only task_id/task_token")
        check(sorted(by_name["task_replace_marker"]["inputSchema"]["properties"]) == ["new_value", "task_id", "task_token"], "replace schema adds only validated new_value")
        check(all(set(tool["inputSchema"]["required"]) == set(tool["inputSchema"]["properties"]) for tool in tools), "all tool schema properties are required")

        # --- HTTP/MCP refusals ---
        status, headers, parsed = mcp_rpc(port, access_token, "initialize", {"protocolVersion": "2025-11-25"}, extra_headers={"Origin": "https://evil.example"})
        check(status == 403 and parsed.get("error") == "forbidden_origin", "foreign Origin rejected with 403")
        status, _, parsed = client.request("POST", "/mcp", {"jsonrpc": "2.0", "id": 1, "method": "ping"}, {"Authorization": f"Bearer {access_token}", "Host": "evil.example"})
        check(status == 403 and parsed.get("error") == "forbidden_host", "foreign Host rejected with 403")
        status, headers, _ = client.request("GET", "/mcp", headers={"Authorization": f"Bearer {access_token}"})
        check(status == 405 and headers.get("allow") == "POST", "MCP GET not allowed without SSE")
        status, _, parsed = client.request("POST", "/mcp", "not-json", {"Authorization": f"Bearer {access_token}", "Content-Type": "application/json"})
        check(status == 400 and (parsed or {}).get("error", {}).get("code") == -32700, "malformed JSON-RPC returns parse error")
        status, _, parsed = client.request("POST", "/mcp", {"jsonrpc": "2.0", "id": 1, "method": "ping"}, {"Authorization": f"Bearer {access_token}", "Content-Type": "text/plain"})
        check(status == 415, "wrong content type rejected with 415")
        status, _, parsed = mcp_rpc(port, access_token, "does/not/exist", req_id=3)
        check(status == 200 and (parsed or {}).get("error", {}).get("code") == -32601, "unknown MCP method returns JSON-RPC -32601")
        status, _, parsed = mcp_rpc(port, access_token, "tools/call", {"name": "run_shell", "arguments": {}}, req_id=4)
        check(status == 200 and (parsed or {}).get("error", {}).get("code") == -32602, "unknown tool name returns JSON-RPC -32602")
        status, _, _ = mcp_rpc(port, access_token, "ping", req_id=5)
        check(status == 200, "MCP ping works with valid token")

        # --- synthetic task creation ---
        rc, out, err = run_admin(state_dir, "create-task", "--ttl", "600")
        check(rc == 0, "admin creates isolated synthetic task")
        task = json.loads(out)
        task_id = task["task_id"]
        task_token = task["task_token"]
        check(task_id.startswith("gtask_") and task_token.startswith("gtok_"), "task id and capability token shape")
        ws = state_dir / "workspaces" / task_id
        marker_path = ws / "marker.txt"
        check(marker_path.is_file() and sorted(p.name for p in ws.iterdir()) == ["marker.txt"], "task workspace contains exactly one test file")
        marker_before = marker_path.read_text().strip().split("=", 1)[1]
        check(len(marker_before) == 32 and all(c in "0123456789abcdef" for c in marker_before), "test file contains random marker")
        exp_epoch = int(task["expires_at_epoch"])
        check(abs((time.time() + 600) - exp_epoch) < 5 and task["expires_at"].endswith("Z"), "task carries absolute expiry")

        # refusals before state changes
        status, _, _, _, payload = tool_call(port, access_token, "task_read_marker", {"task_id": task_id, "task_token": task_token, "path": "/etc/passwd"})
        check(payload and payload.get("error") == "invalid_arguments", "extra path argument rejected before execution")
        status, _, _, _, payload = tool_call(port, access_token, "task_read_marker", {"task_id": task_id, "task_token": "gtok_" + "A" * 43})
        check(payload and payload.get("error") == "invalid_task_capability", "wrong task token refused uniformly")
        status, _, _, _, payload = tool_call(port, access_token, "task_read_marker", {"task_id": "gtask_" + "A" * 24, "task_token": task_token})
        check(payload and payload.get("error") == "invalid_task_capability", "wrong task id refused uniformly")
        status, _, _, _, payload = tool_call(port, access_token, "task_read_marker", {"task_id": "../../etc/passwd", "task_token": task_token})
        check(payload and payload.get("error") == "invalid_task_capability", "path traversal in task id refused")
        status, _, _, _, payload = tool_call(port, access_token, "task_run_check", {"task_id": task_id, "task_token": task_token})
        check(payload and payload.get("error") == "invalid_task_state" and payload.get("required_state") == "marker_replaced", "fixed check refused before read/replace")
        status, _, _, _, payload = tool_call(port, access_token, "task_replace_marker", {"task_id": task_id, "task_token": task_token, "new_value": "early-value-123"})
        check(payload and payload.get("error") == "invalid_task_state", "replace refused before read")

        # read
        status, _, _, result, payload = tool_call(port, access_token, "task_read_marker", {"task_id": task_id, "task_token": task_token})
        check(status == 200 and payload and payload.get("ok") is True, "task_read_marker succeeds with task capability")
        check(payload.get("task_id") == task_id and payload.get("marker") == marker_before, "read returns marker bound to the task")
        check(payload.get("expires_at") == task["expires_at"] and payload.get("expires_at_epoch") == task["expires_at_epoch"], "read response carries task expiry")
        check(task_token not in result["content"][0]["text"], "task token is not echoed in tool result")
        status, _, _, _, payload = tool_call(port, access_token, "task_read_marker", {"task_id": task_id, "task_token": task_token})
        check(payload and payload.get("ok") is True and payload.get("marker") == marker_before, "read is idempotent before replacement")

        # replace refusals
        before_text = marker_path.read_text()
        for bad in ("short", "bad value with spaces", "bad;rm -rf /", "x" * 65, marker_before):
            status, _, _, _, payload = tool_call(port, access_token, "task_replace_marker", {"task_id": task_id, "task_token": task_token, "new_value": bad})
            check(payload and payload.get("ok") is False and payload.get("error") in ("invalid_new_value", "new_value_unchanged"), "invalid replacement marker refused")
        status, _, _, _, payload = tool_call(port, access_token, "task_replace_marker", {"task_id": task_id, "task_token": task_token, "new_value": "valid-value-1234", "command": "id"})
        check(payload and payload.get("error") == "invalid_arguments", "extra command argument rejected before execution")
        check(marker_path.read_text() == before_text, "refused replacements left test file unchanged")

        # replace
        new_marker = "m" + secrets.token_hex(8)
        status, _, _, result, payload = tool_call(port, access_token, "task_replace_marker", {"task_id": task_id, "task_token": task_token, "new_value": new_marker})
        check(status == 200 and payload and payload.get("ok") is True and payload.get("new_marker") == new_marker, "task_replace_marker succeeds")
        check(payload.get("task_id") == task_id and payload.get("expires_at") == task["expires_at"], "replace response bound to task and expiry")
        check(marker_path.read_text() == f"marker={new_marker}\n" and sorted(p.name for p in ws.iterdir()) == ["marker.txt"], "single test file updated atomically")
        check(stat.S_IMODE(os.stat(marker_path).st_mode) == 0o600, "test file mode is 0600")
        status, _, _, _, payload = tool_call(port, access_token, "task_replace_marker", {"task_id": task_id, "task_token": task_token, "new_value": "second-write-123"})
        check(payload and payload.get("error") == "invalid_task_state", "second replace refused")
        status, _, _, _, payload = tool_call(port, access_token, "task_read_marker", {"task_id": task_id, "task_token": task_token})
        check(payload and payload.get("error") == "invalid_task_state", "read after replace refused")

        # fixed check and result binding
        status, _, _, result, payload = tool_call(port, access_token, "task_run_check", {"task_id": task_id, "task_token": task_token})
        check(status == 200 and payload and payload.get("ok") is True and payload.get("status") == "completed", "task_run_check completes task")
        check(payload.get("task_id") == task_id and payload.get("marker_before") == marker_before and payload.get("marker_after") == new_marker, "result bound to task and both markers")
        check(payload.get("check", {}).get("passed") is True and payload["check"].get("single_test_file") is True, "fixed check passed and verified single test file")
        check(payload.get("expires_at") == task["expires_at"] and payload.get("access") == "revoked_on_completion", "result carries access expiry and revocation state")
        check(task_token not in result["content"][0]["text"] and client_secret not in result["content"][0]["text"], "completion result leaks neither task token nor client secret")
        for tool_name, args in (
            ("task_read_marker", {"task_id": task_id, "task_token": task_token}),
            ("task_replace_marker", {"task_id": task_id, "task_token": task_token, "new_value": "another-value-123"}),
            ("task_run_check", {"task_id": task_id, "task_token": task_token}),
        ):
            status, _, _, _, payload = tool_call(port, access_token, tool_name, args)
            check(payload and payload.get("error") == "access_revoked", "completed task capability is revoked for further calls")

        # --- task expiry ---
        rc, out, _ = run_admin(state_dir, "create-task", "--ttl", "1")
        check(rc == 0, "short-TTL task created")
        short_task = json.loads(out)
        time.sleep(1.2)
        status, _, _, _, payload = tool_call(port, access_token, "task_read_marker", {"task_id": short_task["task_id"], "task_token": short_task["task_token"]})
        check(payload and payload.get("error") == "task_expired" and payload.get("task_id") == short_task["task_id"], "expired task capability refused")
        status, _, _, _, payload = tool_call(port, access_token, "task_replace_marker", {"task_id": short_task["task_id"], "task_token": short_task["task_token"], "new_value": "expired-value-123"})
        check(payload and payload.get("error") == "task_expired", "expired task refuses all mutations")

        # second access token also still valid independently
        status, _, parsed = mcp_rpc(port, access_token2, "tools/list", req_id=6)
        check(status == 200 and len((parsed or {}).get("result", {}).get("tools", [])) == 3, "second bearer token works for separate request")

        # --- server refuses non-loopback bind / missing auth ---
        proc = subprocess.run(
            [sys.executable, str(ROOT / "server.py")],
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=10,
            env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1", "HOST": "0.0.0.0", "GEMINI_TASK_MCP_PORT": str(free_port()), "GEMINI_TASK_MCP_STATE_DIR": str(state_dir)},
        )
        check(proc.returncode == 2 and "loopback" in proc.stderr, "server refuses non-loopback bind")
        empty_dir = base_dir / "empty-state"
        empty_dir.mkdir(mode=0o700)
        proc = subprocess.run(
            [sys.executable, str(ROOT / "server.py")],
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=10,
            env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1", "GEMINI_TASK_MCP_STATE_DIR": str(empty_dir), "GEMINI_TASK_MCP_PORT": str(free_port())},
        )
        check(proc.returncode == 2 and "auth.json" in proc.stderr, "server fails closed without auth credentials")

        # --- bearer expiry on separate instance ---
        rc, _, _ = run_admin(expiry_dir, "init")
        check(rc == 0, "expiry test auth initialized")
        expiry_auth = read_auth(expiry_dir)
        expiry_port = free_port()
        expiry_proc = start_server(expiry_dir, expiry_port, expiry_log, {"GEMINI_TASK_MCP_ACCESS_TTL": "1"})
        status, _, exp_token = HttpClient(expiry_port).request(
            "POST",
            "/oauth/token",
            urlencode({"grant_type": "client_credentials", "client_id": expiry_auth["client_id"], "client_secret": expiry_auth["client_secret"]}),
            {"Content-Type": "application/x-www-form-urlencoded"},
        )
        check(status == 200 and exp_token.get("expires_in") == 1, "short bearer TTL issued")
        short_access = exp_token["access_token"]
        status, _, _ = mcp_rpc(expiry_port, short_access, "ping", req_id=7)
        check(status == 200, "short-lived bearer works before expiry")
        time.sleep(1.2)
        status, headers, _ = mcp_rpc(expiry_port, short_access, "ping", req_id=8)
        check(status == 401 and "invalid_token" in headers.get("www-authenticate", ""), "expired bearer refused with 401")

        # --- secret hygiene / audit ---
        stop_server(expiry_proc)
        expiry_proc = None
        stop_server(server_proc)
        server_proc = None
        audit_text = (state_dir / "audit.jsonl").read_text("utf-8")
        check("task_created" in audit_text and "tool_call" in audit_text, "audit log records task creation and tool calls")
        check(all(secret not in audit_text for secret in (client_secret, access_token, access_token2, task_token, short_task["task_token"])), "audit log contains no tokens or secrets")
        logs = log_path.read_text("utf-8", errors="replace") + expiry_log.read_text("utf-8", errors="replace")
        check(all(secret not in logs for secret in (client_secret, access_token, access_token2, task_token, short_task["task_token"], short_access)), "server logs contain no tokens or secrets")
        check("gsecret_" not in out and "gsecret_" not in err, "admin output does not contain client secret")
        check(all(not (state_dir / "workspaces" / tid / "marker.txt").exists() or sorted(p.name for p in (state_dir / "workspaces" / tid).iterdir()) == ["marker.txt"] for tid in (task_id, short_task["task_id"])), "all task workspaces remain single-file")

        print(f"ALL {CHECKS} E2E CHECKS PASSED")
        return 0
    finally:
        if expiry_proc is not None:
            stop_server(expiry_proc)
        if server_proc is not None:
            stop_server(server_proc)
        if os.environ.get("KEEP_TEST_ARTIFACTS") == "1":
            print(f"artifacts kept at {base_dir}")
        else:
            shutil.rmtree(base_dir, ignore_errors=True)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except AssertionError as exc:
        print(str(exc), file=sys.stderr)
        raise SystemExit(1)
