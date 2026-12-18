"""Background Bash jobs for authenticated Dev calls. State lasts one gateway run."""

import atexit
import codecs
import fcntl
import json
import os
import secrets
import select
import signal
import subprocess
import threading
from contextlib import suppress

RETAIN = 256 * 1024
PAGE = 8192
MAX_ACTIVE = 8
MAX_JOBS = 32
_lock = threading.Lock()
_jobs = {}


def _tool(name, description, *required, **optional):
    strings = {key: {"type": "string"} for key in ("cwd", *required)}
    return {
        "name": name,
        "annotations": {"readOnlyHint": name in {"job_status", "job_log"}},
        "description": description,
        "inputSchema": {
            "type": "object",
            "properties": {**strings, **optional},
            "required": list(required),
            "additionalProperties": False,
        },
    }


TOOLS = [
    _tool(
        "job_start",
        "Start long-running non-interactive Bash in absolute project cwd. Keep the command in "
        "the foreground. Returns an id for job_status, job_log and job_stop. No timeout.",
        "command",
        "cwd",
    ),
    _tool("job_status", "Get job state, exit_code and total output bytes.", "id"),
    _tool(
        "job_log",
        "Read combined stdout/stderr from byte offset (default 0). Continue from next_offset. "
        "truncated means older data was dropped. Only the latest 256 KiB are retained.",
        "id",
        offset={"type": "integer", "minimum": 0, "maximum": 2**53 - 1},
    ),
    _tool("job_stop", "Kill a running job and its process group by id.", "id"),
]


class _Job:
    def __init__(self, command, root):
        self.done = threading.Event()
        self.stopped = False
        self.log = bytearray()
        self.total = 0
        env = ("PATH", "HOME", "USER", "LANG", "LC_ALL", "XDG_RUNTIME_DIR")
        self.proc = subprocess.Popen(
            ["/bin/bash", "--noprofile", "--norc", "-c", command],
            cwd=root,
            env={k: os.environ[k] for k in env if k in os.environ},
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        try:
            threading.Thread(target=self._watch, daemon=True).start()
        except RuntimeError:
            self._kill()
            self.proc.wait()
            self.proc.stdout.close()
            raise

    def _kill(self):
        with suppress(ProcessLookupError):
            os.killpg(self.proc.pid, signal.SIGKILL)

    def _read(self, size=65536):
        part = os.read(self.proc.stdout.fileno(), size)
        if part:
            with _lock:
                self.total += len(part)
                self.log.extend(part)
                del self.log[:-RETAIN]
        return bool(part)

    def _watch(self):
        # Keep the leader unreaped until killpg, so the PID cannot be reused.
        p = self.proc
        flags = os.WEXITED | os.WNOWAIT
        with p.stdout:
            try:
                poll = select.poll()
                poll.register(p.stdout, select.POLLIN)
                while not os.waitid(os.P_PID, p.pid, flags | os.WNOHANG):
                    if poll.poll(200) and not self._read():
                        os.waitid(os.P_PID, p.pid, flags)
                        break
            finally:
                # Shell exit can leave children holding a pipe. Drain pending bytes only.
                self._kill()
                with suppress(OSError):
                    fd = p.stdout.fileno()
                    os.set_blocking(fd, False)
                    self._read(fcntl.fcntl(fd, fcntl.F_GETPIPE_SZ))
                with _lock:
                    p.wait()
                    self.done.set()

    def page(self, offset):
        first = self.total - len(self.log)
        start = max(first, offset)
        if start > self.total:
            raise ValueError("Offset past end of job output")
        raw = self.log[start - first : start - first + PAGE]
        decoder = codecs.getincrementaldecoder("utf-8")("replace")
        text = decoder.decode(
            raw, final=self.done.is_set() and start + len(raw) == self.total
        )
        return {
            "offset": start,
            "next_offset": start + len(raw) - len(decoder.getstate()[0]),
            "text": text,
            "truncated": start > offset,
        }


def call(name, args, root):
    with _lock:
        if name == "job_start":
            if not args["command"].strip():
                raise ValueError("Expected a non-empty command")
            if sum(not j.done.is_set() for j in _jobs.values()) >= MAX_ACTIVE:
                raise ValueError("Too many active jobs")
            if len(_jobs) >= MAX_JOBS:
                del _jobs[next(k for k, j in _jobs.items() if j.done.is_set())]
            key = secrets.token_hex(12)
            _jobs[key] = job = _Job(args["command"], root)
        else:
            key = args["id"]
            if name not in ("job_log", "job_status", "job_stop") or key not in _jobs:
                raise ValueError("Unknown job or tool")
            job = _jobs[key]
            if name == "job_stop" and not job.done.is_set():
                job.stopped = True
                job._kill()
    if name == "job_stop":
        job.done.wait(2)
    with _lock:
        if job.done.is_set():
            state = "stopped" if job.stopped else "exited"
        else:
            state = "stopping" if job.stopped else "running"
        result = {
            "id": key,
            "state": state,
            "exit_code": job.proc.returncode,
            "bytes": job.total,
        }
        if name == "job_log":
            result.update(job.page(args.get("offset", 0)))
        return json.dumps(result, ensure_ascii=False)


@atexit.register
def _shutdown():
    with _lock:
        active = [j for j in _jobs.values() if not j.done.is_set()]
        for job in active:
            job._kill()
    for job in active:
        job.done.wait(1)
