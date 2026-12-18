"""Run real local jobs without starting the network service."""

import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from dev_jobs import PAGE, RETAIN, call


def job(name, **args):
    return json.loads(call("job_" + name, args, ROOT))


def wait(key, ready):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        status = job("status", id=key)
        if ready(status):
            return status
        time.sleep(0.01)
    raise AssertionError(status)


def test_log():
    command = f"head -c {RETAIN + 20} /dev/zero; printf '€done' >&2; exit 7"
    key = job("start", cwd=str(ROOT), command=command)["id"]
    result = wait(key, lambda s: s["state"] == "exited")
    assert result["exit_code"] == 7
    first = job("log", id=key)
    assert first["truncated"] and first["offset"] == result["bytes"] - RETAIN
    second = job("log", id=key, offset=result["bytes"] - 7 - PAGE + 1)
    assert len(second["text"]) == PAGE - 1
    last = job("log", id=key, offset=second["next_offset"])
    assert last["text"] == "€done" and last["next_offset"] == result["bytes"]


def test_stop():
    key = job("start", cwd=str(ROOT), command="sleep 60 & echo $!; wait")["id"]
    try:
        wait(key, lambda s: s["bytes"] > 0)
        pid = int(job("log", id=key)["text"])
        assert job("status", id=key)["state"] == "running"
    finally:
        stopped = job("stop", id=key)
    assert stopped["state"] == "stopped" and stopped["exit_code"] == -9
    assert job("stop", id=key) == stopped
    stat = Path(f"/proc/{pid}/stat")
    for _ in range(100):
        try:
            if stat.read_text().split()[2] == "Z":
                return
        except (FileNotFoundError, ProcessLookupError):
            return
        time.sleep(0.01)
    raise AssertionError("child process survived group stop")


if __name__ == "__main__":
    test_log()
    test_stop()
