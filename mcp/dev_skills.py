"""Discover Pi skill entry points without embedding the catalog in every prompt."""

import hashlib
import json
import os
import shlex
import stat
import threading
import time
from pathlib import Path

import dev_events
import dev_jobs
import dev_t3

STATE_PATH = Path.home() / ".local/state/gemini-task-mcp/agent-starts.json"
STATE_TTL = 7 * 86400
MAX_STATE = 500
_STARTED_LOCK = threading.Lock()


def skills(cwd):
    found = {}
    home = Path.home()
    for base in (
        home / ".pi/agent/skills",
        home / ".agents/skills",
        cwd / ".pi/skills",
        cwd / ".agents/skills",
    ):
        for entry in sorted(base.glob("*/SKILL.md")):
            if entry.is_file() and not entry.parent.name.startswith("."):
                found[entry.parent.name] = entry
    return found


def _load_state():
    try:
        info = STATE_PATH.lstat()
    except FileNotFoundError:
        return {}
    except OSError as exc:
        raise RuntimeError("agent_start state unavailable") from exc
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_uid != os.getuid()
        or info.st_nlink != 1
        or info.st_mode & 0o077
    ):
        raise RuntimeError("agent_start state has unsafe permissions")
    try:
        data = json.loads(STATE_PATH.read_text())
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        raise RuntimeError("agent_start state is corrupt") from exc
    if not isinstance(data, dict):
        raise RuntimeError("agent_start state is corrupt")
    return data


def _save_state(state):
    now = time.time()
    for key, entry in list(state.items()):
        if not isinstance(entry, dict) or now - entry.get("ts", 0) > STATE_TTL:
            del state[key]
    if len(state) > MAX_STATE:
        for key, _ in sorted(state.items(), key=lambda kv: kv[1].get("ts", 0))[
            : len(state) - MAX_STATE
        ]:
            del state[key]
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    raw = json.dumps(state, ensure_ascii=False, separators=(",", ":")).encode()
    tmp = STATE_PATH.with_name(f".agent-starts.{os.getpid()}.tmp")
    try:
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            view = memoryview(raw)
            while view:
                written = os.write(fd, view)
                if written <= 0:
                    raise OSError("short agent_start state write")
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


def _start_key(turn, root, cwd, task):
    raw = "\0".join((str(turn), str(root), str(cwd), str(task))).encode()
    return hashlib.sha256(raw).hexdigest()


def _start_agent(args, root):
    turn = args.get("turn_id")
    dev_t3.local_delegation_allowed(turn)
    path = dev_events.active(turn)
    if not path or not path.name.startswith("a"):
        raise ValueError("agent_start requires a live parent Pi turn_id")
    if (
        not root.is_absolute()
        or not Path(args["cwd"]).is_absolute()
        or not args["task"].strip()
    ):
        raise ValueError("Expected an absolute cwd and non-empty task")
    key = _start_key(turn, root, args["cwd"], args["task"])
    with _STARTED_LOCK:
        state = _load_state()
        existing = state.get(key)
        if isinstance(existing, dict):
            if isinstance(existing.get("job"), str):
                job_id = existing["job"]
                try:
                    status = json.loads(dev_jobs.call("job_status", {"id": job_id}, root))
                    if status.get("state"):
                        return json.dumps(status, ensure_ascii=False)
                except (ValueError, KeyError, TypeError):
                    # The job may have been evicted from dev_jobs after 32 entries.
                    # Replay must never create a second child for the same call.
                    return json.dumps(
                        {
                            "id": job_id,
                            "state": "expired",
                            "exit_code": None,
                            "bytes": 0,
                        },
                        ensure_ascii=False,
                    )
            # A pending marker means the child may already have been spawned;
            # never create a second one.
            raise ValueError(
                "agent_start already reserved for this call; check existing jobs before retrying"
            )
        state[key] = {"pending": True, "ts": time.time()}
        try:
            _save_state(state)
        except OSError as e:
            raise ValueError("Cannot persist agent_start reservation") from e
        # stdin, never an option or @file reference. Each job gets its own fresh Pi session.
        launcher = Path(__file__).resolve().with_name("pi-task")
        cmd = (
            "printf '%s' "
            + shlex.quote(args["task"])
            + " | GEMINI_TASK_CHILD=1 NODE_DISABLE_COMPILE_CACHE=1 "
            + shlex.quote(str(launcher))
            + " --no-session -p"
        )
        try:
            result = dev_jobs.call("job_start", {"command": cmd}, root)
        except Exception:
            state.pop(key, None)
            try:
                _save_state(state)
            except OSError:
                pass
            raise
        try:
            job_id = json.loads(result).get("id")
        except (ValueError, AttributeError, TypeError):
            job_id = None
        if isinstance(job_id, str) and job_id:
            state[key] = {"job": job_id, "ts": time.time()}
            try:
                _save_state(state)
            except OSError:
                # The pending marker remains on disk and blocks any replay.
                pass
            return result
        raise ValueError(
            "agent_start did not return a job id; check existing jobs before retrying"
        )


def call(name, args, root):
    if name == "agent_start":
        return _start_agent(args, root)
    catalog = skills(root)
    if name == "skill_list":
        return "\n".join(sorted(catalog)) or "No skills"
    entry = catalog.get(args["name"])
    if not entry:
        raise ValueError("Unknown skill")
    with entry.open(encoding="utf-8") as f:
        return f"Source: {entry}\n" + f.read(65536)
