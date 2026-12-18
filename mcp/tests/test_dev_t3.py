"""Scoped T3 MCP proxy: auth context, guards, idempotency, foreign-thread denial."""

import json
import os
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import dev_events
import dev_mcp
import dev_skills
import dev_t3

SCRATCH = Path.home() / "Projects/_tmp/gem-task-dev"


class FakeT3:
    def __init__(self):
        self.calls = []
        self.parent_thread = None
        self.project_id = "proj-1"
        owner = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                return

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                req = json.loads(self.rfile.read(length))
                result = {"protocolVersion": "2025-06-18", "capabilities": {}}
                if req["method"] == "tools/call":
                    name = req["params"]["name"]
                    args = req["params"].get("arguments", {})
                    owner.calls.append((name, args))
                    if name == "t3_thread_read":
                        payload = {
                            "thread": {
                                "threadId": args["threadId"],
                                "projectId": owner.project_id,
                                "parentThreadId": owner.parent_thread,
                            }
                        }
                    elif name == "orchestrator_capabilities":
                        payload = {"parentThreadId": "source-thread", "providers": []}
                    elif name == "t3_environment_read":
                        payload = {"environmentId": "env-current"}
                    elif name == "t3_queue":
                        payload = {"action": args["action"], "messages": []}
                    elif name == "delegate_task":
                        payload = {
                            "taskId": "task-" + str(len(owner.calls)),
                            "childThreadId": "child-thread",
                            "status": "running",
                            "link": "[child](t3-thread://child)",
                        }
                    elif name == "task_status":
                        payload = {
                            "taskId": args["taskId"],
                            "childThreadId": "child-thread",
                            "status": "completed",
                            "workState": "result_available",
                            "summary": "DONE",
                        }
                    elif name == "t3_thread_wait":
                        payload = {
                            "threadId": args["threadId"],
                            "runId": "run-1",
                            "status": "completed",
                            "timedOut": False,
                        }
                    else:
                        payload = {}
                    result = {
                        "content": [
                            {"type": "text", "text": json.dumps(payload)}
                        ],
                        "isError": False,
                    }
                body = json.dumps(
                    {"jsonrpc": "2.0", "id": 1, "method": req["method"], "result": result}
                ).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Mcp-Session-Id", "session-1")
                self.end_headers()
                self.wfile.write(body)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()


def run_test():
    SCRATCH.mkdir(parents=True, exist_ok=True)
    old = (dev_events.EVENTS, dev_t3.EVENTS, dev_t3.STATE_PATH)
    with tempfile.TemporaryDirectory(dir=SCRATCH) as tmp:
        base = Path(tmp)
        root = base / "project"
        root.mkdir()
        events = base / "events"
        events.mkdir(mode=0o700)
        dev_events.EVENTS = events
        dev_t3.EVENTS = events
        dev_t3.STATE_PATH = base / "state.json"
        dev_t3._THREAD_CACHE.clear()
        turn = "a" + "1" * 31

        with FakeT3() as fake:
            context_path = events / f"{turn}.t3.json"
            context = {
                "url": f"http://127.0.0.1:{fake.server.server_address[1]}/mcp",
                "token": "secret-token-value",
                "thread_id": "source-thread",
                "runtime_mode": "full-access",
            }
            context_path.write_text(json.dumps(context))
            context_path.chmod(0o600)
            (events / f"{turn}.jsonl").touch(mode=0o600)

            def call(name, **args):
                args.setdefault("turn_id", turn)
                args.setdefault("cwd", str(root))
                return dev_mcp.call_tool(name, args, cwd=root)

            def text(result):
                assert not result.get("isError"), result
                out = result["content"][0]["text"]
                assert "secret-token-value" not in out
                assert str(fake.server.server_address[1]) not in out
                return out

            def error(name, **args):
                args.setdefault("turn_id", turn)
                args.setdefault("cwd", str(root))
                result = dev_mcp.call_tool(name, args, cwd=root)
                assert result.get("isError"), result
                out = result["content"][0]["text"]
                assert "secret-token-value" not in out
                assert str(fake.server.server_address[1]) not in out
                return out

            # Read-only tools and source-thread scoping.
            assert "providers" in text(call("orchestrator_capabilities"))
            own = text(call("t3_thread_read"))
            assert "source-thread" in own
            assert "Foreign T3 threads" in error("t3_thread_read", threadId="other-thread")
            assert "messages" in text(call("t3_queue", action="list"))
            assert "Only queue list/read" in error("t3_queue", action="edit")
            assert "Foreign T3 threads" in error("t3_queue", action="list", threadId="other")

            # Delegation: stable idempotency across a simulated resume/reload.
            first = text(
                call(
                    "delegate_task",
                    task="offline compute",
                    title="worker one",
                    mode="async",
                    clientRequestId="stable-worker-1",
                )
            )
            first_obj = json.loads(first)
            assert first_obj["taskId"]
            assert sum(1 for name, _ in fake.calls if name == "delegate_task") == 1
            dev_t3._THREAD_CACHE.clear()
            replay = text(
                call(
                    "delegate_task",
                    task="offline compute",
                    title="worker one",
                    mode="async",
                    clientRequestId="stable-worker-1",
                )
            )
            assert replay == first
            assert sum(1 for name, _ in fake.calls if name == "delegate_task") == 1
            assert "already bound" in error(
                "delegate_task",
                task="different work",
                clientRequestId="stable-worker-1",
            )

            # Target scoping: only the current environment/project.
            assert "Foreign T3 environments" in error(
                "delegate_task",
                task="x",
                target={"environmentId": "env-other"},
                clientRequestId="target-env-1",
            )
            assert "Foreign T3 projects" in error(
                "delegate_task",
                task="x",
                target={"projectId": "proj-other"},
                clientRequestId="target-project-1",
            )
            ok_target = text(
                call(
                    "delegate_task",
                    task="x",
                    target={
                        "projectId": "proj-1",
                        "environmentId": "env-current",
                        "model": "some-model",
                    },
                    clientRequestId="target-ok-1",
                )
            )
            assert "taskId" in ok_target
            delegate_call = [a for n, a in fake.calls if n == "delegate_task"][-1]
            assert delegate_call["target"] == {"model": "some-model"}

            # Child task status/wait only for tasks delegated from this source.
            task_id = first_obj["taskId"]
            assert "completed" in text(call("task_status", taskId=task_id))
            assert "DONE" in text(call("task_wait", taskId=task_id, timeoutMs=2000))
            assert "not delegated" in error("task_status", taskId="unknown-task")

            # Non-full-access source mode cannot delegate or use T3 mutations.
            context_path.write_text(json.dumps(dict(context, runtime_mode="auto")))
            assert "full-access" in error("delegate_task", task="x")
            context_path.write_text(json.dumps(context))

            # A delegated child thread cannot recurse via delegate_task or agent_start.
            fake.parent_thread = "source-thread-parent"
            dev_events.EVENTS = events
            # fresh turn context/cache for child check
            dev_t3._THREAD_CACHE.clear()
            assert "recursion" in error("delegate_task", task="nested")
            dev_events.EVENTS = events
            try:
                dev_skills.call(
                    "agent_start",
                    {"task": "nested", "cwd": str(root), "turn_id": turn},
                    root,
                )
            except ValueError as exc:
                assert "recursion" in str(exc)
            else:
                raise AssertionError("delegated child agent_start was not rejected")
            fake.parent_thread = None
            dev_t3._THREAD_CACHE.clear()

            # Invalid context files are rejected without exposing details.
            context_path.chmod(0o644)
            assert "Invalid T3 MCP context" in error("t3_thread_read")
            context_path.chmod(0o600)

        # Missing context fails closed.
        context_path.unlink()
        dev_events.EVENTS = events
        result = dev_mcp.call_tool(
            "orchestrator_capabilities",
            {"turn_id": turn, "cwd": str(root)},
            cwd=root,
        )
        assert result.get("isError")
        assert "not attached" in result["content"][0]["text"]

    dev_events.EVENTS, dev_t3.EVENTS, dev_t3.STATE_PATH = old
    dev_t3._THREAD_CACHE.clear()


if __name__ == "__main__":
    run_test()
    print("test_dev_t3 OK")
