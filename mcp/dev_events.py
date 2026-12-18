"""Private per-turn previews. No raw file contents, shell arguments or task text."""

import json
import os
import re
import secrets
import stat
import time
from pathlib import Path

EVENTS = Path.home() / ".local/state/gemini-task-mcp/events"


def active(turn):
    if not isinstance(turn, str) or not re.fullmatch("[ac][p0-9a-f][0-9a-f]{30}", turn):
        return None
    path = EVENTS / (turn + ".jsonl")
    try:
        info = path.lstat()
        if (
            stat.S_ISREG(info.st_mode)
            and info.st_uid == os.getuid()
            and info.st_nlink == 1
            and not info.st_mode & 0o077
            and time.time() - info.st_mtime < 7500
        ):
            return path
    except OSError:
        pass
    return None


def cancelled(turn):
    """True once the bridge requested a stop for this turn."""
    if not isinstance(turn, str) or not re.fullmatch("[ac][p0-9a-f][0-9a-f]{30}", turn):
        return False
    path = EVENTS / (turn + ".cancel")
    try:
        info = path.lstat()
        return (
            stat.S_ISREG(info.st_mode)
            and info.st_uid == os.getuid()
            and info.st_nlink == 1
            and not info.st_mode & 0o077
            and time.time() - info.st_mtime < 7500
        )
    except OSError:
        return False


def summary(tool, args, result):
    if result is not None:
        text = result["content"][0]["text"]
        if result.get("isError"):
            return (
                text.splitlines()[0]
                if re.match(r"^(Exit -?\d+|Timed out)\n", text)
                else "error"
            )
        if tool in {"write", "edit"}:
            return text.split(" to ", 1)[0]
        if tool.startswith("job_") or tool == "agent_start":
            job = json.loads(text)
            return f"{job['state']} · exit {job['exit_code']} · {job['bytes']} B"
        return f"{len(text.encode())} B · {len(text.splitlines())} lines"
    if tool in {"bash", "job_start"}:
        # Keep a command label only. Arguments, assignments and pipelines may contain secrets.
        cmd = args.get("command", "").strip()
        match = re.match(r"(?:[\w./-]+/)?([a-zA-Z][\w.-]{0,30})(?=\s|$)", cmd)
        if not match:
            return "shell"
        first = match[1]
        if first in {"git", "cargo", "npm", "pnpm", "go", "uv", "systemctl"}:
            sub = re.match(r"\s+([a-z][a-z-]{0,20})(?=\s|$)", cmd[match.end() :])
            if sub:
                return first + " " + sub[1]
        return first
    if tool == "edit":
        return f"{args['path'][:200]} · −{len(args['old_text'])} +{len(args['new_text'])} chars"
    if tool == "delegate_task":
        return (args.get("title") or args.get("role") or "task")[:120]
    if tool in {"task_status", "task_wait", "task_cancel"}:
        return str(args.get("taskId", "task"))[:120]
    if tool == "t3_queue":
        return str(args.get("action", "queue"))[:80]
    if tool == "t3_thread_read":
        return "source thread"
    if tool == "orchestrator_capabilities":
        return "providers/models"
    return args.get("path", args.get("name", args.get("cwd", ".")))[:240]


def report(path, data):
    try:
        fd = os.open(path, os.O_APPEND | os.O_WRONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            if os.fstat(fd).st_size < 1024 * 1024:
                os.write(fd, (json.dumps(data, ensure_ascii=False) + "\n").encode())
        finally:
            os.close(fd)
    except (OSError, UnicodeError):
        pass


def observed(fn, name, args, cwd):
    path = active(args.get("turn_id")) if isinstance(args, dict) else None
    if not path:
        return fn(name, args, cwd=cwd)
    start = time.monotonic()
    event = {"id": secrets.token_hex(8), "tool": name}
    try:
        detail = summary(name, args, None)
    except (TypeError, KeyError, AttributeError):
        detail = ""
    report(path, dict(event, phase="start", detail=detail))
    result = fn(name, args, cwd=cwd)
    report(
        path,
        dict(
            event,
            phase="end",
            ok=not result.get("isError"),
            ms=round(1000 * (time.monotonic() - start)),
            detail=summary(name, args, result),
        ),
    )
    return result
