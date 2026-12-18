"""Discover Pi skill entry points without embedding the catalog in every prompt."""

import shlex
from pathlib import Path

import dev_events
import dev_jobs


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


def call(name, args, root):
    if name == "agent_start":
        path = dev_events.active(args.get("turn_id"))
        if not path or not path.name.startswith("a"):
            raise ValueError("agent_start requires a live parent Pi turn_id")
        if (
            not root.is_absolute()
            or not Path(args["cwd"]).is_absolute()
            or not args["task"].strip()
        ):
            raise ValueError("Expected an absolute cwd and non-empty task")
        # stdin, never an option or @file reference. Each job gets its own fresh Pi session.
        launcher = Path(__file__).resolve().with_name("pi-task")
        cmd = (
            "printf '%s' "
            + shlex.quote(args["task"])
            + " | GEMINI_TASK_CHILD=1 NODE_DISABLE_COMPILE_CACHE=1 "
            + shlex.quote(str(launcher))
            + " --no-session -p"
        )
        return dev_jobs.call("job_start", {"command": cmd}, root)
    catalog = skills(root)
    if name == "skill_list":
        return "\n".join(sorted(catalog)) or "No skills"
    entry = catalog.get(args["name"])
    if not entry:
        raise ValueError("Unknown skill")
    with entry.open(encoding="utf-8") as f:
        return f"Source: {entry}\n" + f.read(65536)
