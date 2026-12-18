"""Authenticated local MCP, with a disposable project and ephemeral credentials."""

import http.client
import json
import secrets
import sys
import tempfile
import threading
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import dev_events
from dev_mcp import MAX_OUTPUT, file_authorizer, make_server

SCRATCH = Path.home() / "Projects/_tmp/gem-task-dev"


def test_dev_mcp():
    SCRATCH.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=SCRATCH) as tmp:
        cwd = Path(tmp) / "project"
        cwd.mkdir()
        key = Path(tmp) / "auth"
        key.touch(mode=0o600)
        token = secrets.token_urlsafe(32)
        key.write_text(token)
        with make_server(authorize=file_authorizer(key), cwd=cwd, port=0) as server:
            assert server.server_address[0] == "127.0.0.1"
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()

            def rpc(method, params=None, status=200, *, bearer=token, chunked=False):
                req = {"jsonrpc": "2.0", "method": method, "params": params or {}}
                if status != 202:
                    req["id"] = 7
                body = json.dumps(req).encode()
                headers = {"Content-Type": "application/json"}
                if bearer:
                    headers["Authorization"] = "Bearer " + bearer
                conn = http.client.HTTPConnection(*server.server_address, timeout=5)
                conn.request(
                    "POST",
                    "/mcp",
                    [body] if chunked else body,
                    headers,
                    encode_chunked=chunked,
                )
                r = conn.getresponse()
                data = r.read()
                conn.close()
                assert r.status == status
                if status == 200:
                    return json.loads(data)["result"]

            def tool(method, *, error=False, **args):
                result = rpc("tools/call", {"name": method, "arguments": args})
                assert result.get("isError", False) == error
                return result["content"][0]["text"]

            try:
                rpc("initialize", status=401, bearer="")
                assert (
                    rpc("initialize", chunked=True)["serverInfo"]["name"]
                    == "gemini-task-dev"
                )
                rpc("notifications/initialized", status=202)
                assert {t["name"] for t in rpc("tools/list")["tools"]} == {
                    "list",
                    "read",
                    "write",
                    "edit",
                    "grep",
                    "bash",
                    "skill_list",
                    "skill_read",
                    "agent_start",
                    "job_start",
                    "job_status",
                    "job_stop",
                    "job_log",
                    "orchestrator_capabilities",
                    "t3_thread_read",
                    "t3_queue",
                    "delegate_task",
                    "task_status",
                    "task_wait",
                    "pi_tools",
                    "pi_call",
                }
                rpc(
                    "tools/call",
                    {"name": "bash", "arguments": {"command": "touch BAD"}},
                    401,
                    bearer="invalid",
                )
                assert not (cwd / "BAD").exists()
                tool("write", path="src/code.txt", content="Привет\nabc\nabc\n")
                assert tool("list") == "src/"
                assert tool("read", cwd="src", path="code.txt", limit=1) == "Привет\n"
                tool(
                    "edit",
                    path="src/code.txt",
                    old_text="abc",
                    new_text="bad",
                    error=True,
                )
                tool("edit", path="src/code.txt", old_text="Привет", new_text="мир")
                assert "code.txt:1:мир" in tool("grep", pattern="мир", glob="*.txt")
                assert (
                    tool("bash", cwd="src", command="cat code.txt") == "мир\nabc\nabc\n"
                )
                assert tool("bash", command="exit 9", error=True).startswith("Exit 9")
                assert "Timed out" in tool(
                    "bash", command="sleep 4 | cat", timeout=1, error=True
                )
                large = tool("bash", command="yes x | head -c 2000000")
                assert "truncated" in large and len(large) < MAX_OUTPUT + 100
                entry = cwd / ".pi/skills/demo/SKILL.md"
                entry.parent.mkdir(parents=True)
                entry.write_text("demo rule")
                assert "demo" in tool("skill_list").splitlines()
                assert tool("skill_read", name="demo").endswith("demo rule")
                tool("skill_read", name="../demo", error=True)
                task = json.loads(tool("job_start", command="sleep 60", cwd=str(cwd)))
                assert (
                    json.loads(tool("job_log", id=task["id"], offset=0))["next_offset"]
                    == 0
                )
                assert json.loads(tool("job_stop", id=task["id"]))["state"] == "stopped"
                for prefix in ("a", "c"):
                    turn = prefix + secrets.token_hex(16)[1:]
                    events = dev_events.EVENTS / (turn + ".jsonl")
                    events.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
                    events.touch(mode=0o600)
                    try:
                        assert (
                            tool("bash", command="echo PRIVATE", turn_id=turn)
                            == "PRIVATE\n"
                        )
                        data = events.read_text()
                        assert "PRIVATE" not in data
                        a, b = map(json.loads, data.splitlines())
                        assert (a["phase"], b["phase"], b["ok"]) == (
                            "start",
                            "end",
                            True,
                        )
                        assert a["id"] == b["id"]
                        if prefix == "c":
                            tool(
                                "agent_start",
                                task="test",
                                cwd=str(cwd),
                                turn_id=turn,
                                error=True,
                            )
                    finally:
                        events.unlink()
                # Cancelled turn_id must block write/bash immediately before execution.
                cturn = "a" + "f" * 31
                cpath = dev_events.EVENTS / f"{cturn}.cancel"
                cpath.parent.mkdir(parents=True, exist_ok=True)
                cpath.write_text("")
                cpath.chmod(0o600)
                try:
                    blocked_file = cwd / "should_not_exist.txt"
                    assert (
                        tool(
                            "write",
                            path="should_not_exist.txt",
                            content="nope",
                            turn_id=cturn,
                            error=True,
                        )
                        == "Cancelled"
                    )
                    assert not blocked_file.exists()
                    assert (
                        tool("bash", command="echo nope", turn_id=cturn, error=True)
                        == "Cancelled"
                    )
                finally:
                    cpath.unlink(missing_ok=True)
                key.write_text(secrets.token_urlsafe(32))
                rpc("tools/list", status=401)
                key.unlink()
                rpc("tools/list", status=401)
            finally:
                server.shutdown()
                thread.join()


if __name__ == "__main__":
    test_dev_mcp()
