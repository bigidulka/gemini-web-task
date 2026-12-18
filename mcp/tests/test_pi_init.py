"""Real Pi across a restart, with an isolated home and a local stdio probe."""

import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

LAUNCHER = Path(__file__).resolve().parents[1] / "pi-task"
SCRATCH = Path.home() / "Projects/_tmp/gem-task-init-tests"
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import run_probe


def test_pi_init():
    assert run_probe.map_uid(1000, "         0          0 4294967295\n") == 1000
    assert run_probe.map_uid(0, "         0       1000          1\n") == 1000
    assert run_probe.map_uid(1001, "         0       1000          1\n") == 1001
    SCRATCH.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=SCRATCH) as tmp:
        home = Path(tmp)
        probe = home / "Projects/labs/gemini-task-mcp/run_probe.py"
        probe.parent.mkdir(parents=True)
        probe.write_text(r"""import json, re, sys
from pathlib import Path
req = json.loads(sys.stdin.readline())
Path("request.json").write_text(json.dumps(req))
turn = re.match(r'^\[Pass turn_id="([0-9a-f]{32})"',req["prompt"])
if turn:
    path = Path.home()/".local/state/gemini-task-mcp/events"/(turn[1]+".jsonl")
    assert path.stat().st_mode & 0o777 == 0o600
    with path.open("a") as out:
        print(json.dumps(dict(id="a",tool="edit",phase="start",detail="file.ts")),file=out)
        print("bad event",file=out)
        print(json.dumps(dict(id="a",tool="edit",phase="end",detail="\x1bchanged\nOK",ok=True,ms=2)),file=out)
if req["prompt"].endswith("PROBE_CRASH"):
    print("probe boom https://x.invalid/private", file=sys.stderr, flush=True)
    sys.exit(1)
if req["prompt"].endswith("FAIL_BEFORE_SEND"):
    print(json.dumps(dict(error="catalog unavailable", not_submitted=True)), flush=True)
    sys.exit(0)
if req["prompt"].endswith("APPROVAL_CARD"):
    text = "http://googleusercontent.com/action_card_content/example"
    print(json.dumps(dict(type="text_delta",delta=text)),flush=True)
    print(json.dumps(dict(completed=True,remy=True,text=text,same_chat=True,input_bytes=len(req["prompt"].encode()),
       model="4 Neon",effort_used="THINKING_LEVEL_STANDARD",cursor=dict(conversationId="c_fake",fpHistoryVersion=3))))
    sys.exit(0)
if req["model"]=="neon":
    assert req["stream"]
    for part in ("O","K"):
        print(json.dumps(dict(type="text_delta",delta=part)),flush=True)
print(json.dumps(dict(completed=True, remy=True, text="OK", same_chat=True,
    input_bytes=len(req["prompt"].encode()), model="4 Neon High", effort_used="THINKING_LEVEL_EXTENDED",
    cursor=dict(conversationId="c_fake", fpHistoryVersion=1))), flush=True)
""")
        agent = home / ".pi/agent"
        agent.mkdir(parents=True, exist_ok=True)
        (agent / "models.json").write_text('{"providers":{}}')
        (agent / "SYSTEM.md").write_text("CUSTOM_INSTRUCTION")
        (agent / "APPEND_SYSTEM.md").write_text("APPENDED_INSTRUCTION")
        policy = (
            "<!-- global-agent-policy:test -->\n"
            "# T3 Code multi-agent orchestration invariants\nPRIVATE_THREAD\n"
            "{next_heading}<!-- /global-agent-policy -->\n"
        )
        (agent / "AGENTS.md").write_text(
            policy.format(next_heading="") + "GLOBAL_TEST_RULE"
        )
        (home / "AGENTS.md").write_text(
            policy.format(next_heading="# LOCAL_TEST_RULE\n")
        )
        env = {
            "PATH": os.environ["PATH"],
            "HOME": tmp,
            "PI_CODING_AGENT_DIR": str(agent),
            "NODE_DISABLE_COMPILE_CACHE": "1",
            "GEMINI_TASK_PROBE_SCRIPT": str(probe),
        }
        cursor = {"conversationId": "c_fake", "fpHistoryVersion": 1}
        events = home / ".local/state/gemini-task-mcp/events"
        events.mkdir(parents=True)
        foreign = events / ("0" * 32 + ".jsonl")
        foreign.write_text(
            '{"id":"x","tool":"read","phase":"start","detail":"other"}\n'
        )
        failed = subprocess.run(
            [LAUNCHER, "-p", "FAIL_BEFORE_SEND"],
            cwd=home,
            env=env,
            timeout=30,
            text=True,
            check=False,
            capture_output=True,
        )
        assert "catalog unavailable" in failed.stdout + failed.stderr
        crash = subprocess.run(
            [LAUNCHER, "-p", "PROBE_CRASH"],
            cwd=home,
            env=env,
            timeout=30,
            text=True,
            check=False,
            capture_output=True,
        )
        assert crash.returncode != 0
        crash_text = crash.stdout + crash.stderr
        assert "Task probe exited before final reply" in crash_text
        assert "probe boom" in crash_text
        assert "x.invalid" not in crash_text
        # A crash after sending keeps the reserved binding on purpose; clear the
        # isolated test home before testing normal sessions in it.
        for reserved in home.glob("**/.gemini-task/*"):
            reserved.unlink()
        assert list(events.iterdir()) == [foreign]
        assert not any(p.is_file() for p in home.glob("**/.gemini-task/*"))
        turns = set()
        for flags, prompt in [
            (["--model", "gemini-bridge/gemini-task-neon"], "Первая реплика"),
            (["-c"], "Вторая реплика"),
            (["-c", "-m", "carbon"], "Смена модели"),
        ]:
            result = subprocess.run(
                [LAUNCHER, "-p", "--thinking", "high", *flags, prompt],
                cwd=home,
                timeout=30,
                text=True,
                env=env,
                check=True,
                capture_output=True,
            )
            calls = [
                json.loads(s.removeprefix("[gemini-task] "))
                for s in result.stderr.splitlines()
                if s.startswith("[gemini-task] ")
            ]
            assert [(e["phase"], e["detail"]) for e in calls] == [
                ("start", "file.ts"),
                ("end", "changed OK"),
            ]
            assert list(events.iterdir()) == [foreign]
            switching = "carbon" in flags
            assert result.stdout.strip() == (
                "[Task requested carbon/extended, Gemini reported 4 Neon High/extended]\nOK"
                if switching
                else "OK"
            )
            req = json.loads((home / "request.json").read_text())
            assert req["app"] is True and req["save_cursor"] is True
            assert req["model"] == ("carbon" if switching else "neon")
            assert req["effort"] == "extended"
            header, sent = req["prompt"].split("\n", 1)
            match = re.fullmatch(
                r'\[Pass turn_id="(a[0-9a-f]{31})" to every Dev MCP call this turn\. Do not print it\.\]',
                header,
            )
            assert match and match[1] not in turns
            turns.add(match[1])
            if "-c" in flags:
                assert req["cursor"] == cursor and sent == prompt
            else:
                assert not req.get("cursor")
                for part in (
                    "GLOBAL_TEST_RULE",
                    "LOCAL_TEST_RULE",
                    "CUSTOM_INSTRUCTION",
                    "APPENDED_INSTRUCTION",
                    "@Gemini Task Dev",
                    "skill_list",
                    "agent_start",
                    "job_start",
                    prompt,
                ):
                    assert sent.count(part) == 1
                assert "PRIVATE_THREAD" not in sent and "T3 Code" not in sent
                assert "You are a coding assistant running inside pi" not in sent
                assert "You are powered by the model" not in sent

        pending = subprocess.run(
            [LAUNCHER, "-c", "-p", "APPROVAL_CARD"],
            cwd=home,
            env=env,
            text=True,
            capture_output=True,
            timeout=30,
            check=False,
        )
        assert pending.returncode != 0 and "waiting for an action" in pending.stderr
        assert "action_card_content" not in pending.stdout
        assert any(
            '"fpHistoryVersion":3' in f.read_text()
            for f in home.glob("**/.gemini-task/*")
        )
        child = subprocess.run(
            [LAUNCHER, "--mode", "json", "--no-session", "Child test"],
            cwd=home,
            env={**env, "GEMINI_TASK_CHILD": "1"},
            timeout=30,
            check=True,
            text=True,
            capture_output=True,
        )
        sent = json.loads((home / "request.json").read_text())["prompt"]
        assert re.match(r'^\[Pass turn_id="c[0-9a-f]{31}"', sent)
        assert "further delegation is forbidden" in sent and "agent_start" not in sent
        assert "file.ts" in child.stderr and "file.ts" not in child.stdout
        assert all(json.loads(line)["type"] for line in child.stdout.splitlines())
        assert list(events.iterdir()) == [foreign]


if __name__ == "__main__":
    test_pi_init()
