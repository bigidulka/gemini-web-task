"""Discover Pi skill entry points without embedding the catalog in every prompt."""

import json
import shlex
import threading
from pathlib import Path

import dev_events
import dev_jobs
import dev_t3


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


_STARTED = {}
_STARTED_LOCK = threading.Lock()


def call(name, args, root):
    if name == "agent_start":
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
        # Resume replays of the same agent_start call must not start a second child.
        key = (turn, str(root), args["cwd"], args["task"])
        with _STARTED_LOCK:
            existing = _STARTED.get(key)
            if existing:
                try:
                    status = json.loads(dev_jobs.call("job_status", {"id": existing}, root))
                    if status.get("state"):
                        return json.dumps(status, ensure_ascii=False)
                except (ValueError, KeyError):
                    pass
            # stdin, never an option or @file reference. Each job gets its own fresh Pi session.
            launcher = Path(__file__).resolve().with_name("pi-task")
            cmd = (
                "printf '%s' "
                + shlex.quote(args["task"])
                + " | GEMINI_TASK_CHILD=1 NODE_DISABLE_COMPILE_CACHE=1 "
                + shlex.quote(str(launcher))
                + " --no-session -p"
            )
            result = dev_jobs.call("job_start", {"command": cmd}, root)
            try:
                job_id = json.loads(result).get("id")
                if job_id:
                    if len(_STARTED) >= 256:
                        _STARTED.pop(next(iter(_STARTED)))
                    _STARTED[key] = job_id
            except (ValueError, AttributeError):
                pass
            return result
    catalog = skills(root)
    if name == "skill_list":
        return "\n".join(sorted(catalog)) or "No skills"
    entry = catalog.get(args["name"])
    if not entry:
        raise ValueError("Unknown skill")
    with entry.open(encoding="utf-8") as f:
        return f"Source: {entry}\n" + f.read(65536)
