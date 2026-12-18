"""One private duplex socket per live Pi turn. This module never executes tools."""

import hashlib
import json
import re
import secrets
import threading

from jsonschema import Draft202012Validator
from referencing import Registry

import dev_events

_TURNS = {}
_LOCK = threading.Lock()
_NAME = re.compile(r"[A-Za-z0-9_.:-]{1,160}")


def encode(value):
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


class Session:
    def __init__(self, tools, conn):
        self.catalog = {}
        self.calls = {}
        self.lock = threading.Lock()
        self.conn = conn
        for tool in tools:
            name = tool["name"]
            schema = tool["parameters"]
            if (
                not _NAME.fullmatch(name)
                or name in self.catalog
                or not isinstance(schema, dict)
            ):
                raise ValueError("Invalid Pi catalog")
            # An empty registry forbids fetching arbitrary remote schema references.
            self.catalog[name] = (
                tool,
                Draft202012Validator(schema, registry=Registry()),
            )

    def invoke(self, args):
        name = args["name"]
        request = args["request_id"]
        params = args["arguments"]
        if (
            not isinstance(name, str)
            or not isinstance(request, str)
            or not isinstance(params, dict)
            or not _NAME.fullmatch(request)
            or name not in self.catalog
        ):
            raise ValueError("Unknown or unavailable Pi tool or invalid request_id")
        try:
            valid = self.catalog[name][1].is_valid(params)
        except Exception:
            valid = False
        if not valid:
            raise ValueError(
                "Arguments do not match the Pi schema. Check pi_tools(name)."
            )
        fingerprint = hashlib.sha256(
            json.dumps([name, params], sort_keys=True).encode()
        ).digest()
        if not self.lock.acquire(blocking=False):
            raise ValueError("Pi is busy. Wait and reuse the same request_id.")
        try:
            if request in self.calls:
                old, result = self.calls[request]
                if old != fingerprint or result is None:
                    raise ValueError("Conflicting or uncertain call. Do not retry.")
                return result
            if len(self.calls) >= 512 or dev_events.cancelled(args["turn_id"]):
                raise ValueError("Turn closed")
            call_id = "call_" + secrets.token_hex(16)
            self.calls[request] = (fingerprint, None)
            self.conn.sendall(
                (encode(dict(id=call_id, name=name, arguments=params)) + "\n").encode()
            )
            reply = self.reader.readline(1024 * 1024)
            if not reply.endswith(b"\n"):
                raise ValueError("Pi disconnected. Outcome unknown, do not replay.")
            result = json.loads(reply)
            if result["id"] != call_id or not isinstance(result["content"], str):
                raise ValueError("Pi result mismatch")
            result["request_id"] = request
            self.calls[request] = (fingerprint, result)
            return result
        finally:
            self.lock.release()


def serve(turn, tools, conn):
    if (
        not isinstance(turn, str)
        or not re.fullmatch("[ac][p0-9a-f][0-9a-f]{30}", turn)
        or not isinstance(tools, list)
    ):
        raise ValueError("Invalid Pi turn")
    session = Session(tools, conn)
    conn.settimeout(None)
    with conn.makefile("rb") as session.reader:
        with _LOCK:
            if turn in _TURNS:
                raise ValueError("Duplicate Pi turn")
            _TURNS[turn] = session
        try:
            conn.sendall(b'{"ok":true}\n')
            # Only invoke() reads replies. The owner closes the fd at end of turn.
            import select
            import socket

            while select.select([conn], [], [conn])[0]:
                with session.lock:
                    if not select.select([conn], [], [], 0)[0]:
                        continue
                    if not conn.recv(1, socket.MSG_PEEK):
                        break
                    raise ValueError("Unsolicited Pi reply")
        finally:
            with _LOCK:
                _TURNS.pop(turn, None)


def restrict_direct(turn, name):
    """No direct fallback when Pi denies a call, disconnects, or times out."""
    with _LOCK:
        session = _TURNS.get(turn)
        if session is None:
            if isinstance(turn, str) and turn.startswith(("ap", "cp")):
                return True
            return bool(_TURNS) and not dev_events.active(turn)
        return (
            not session.catalog
            or name in session.catalog
            or name
            in {
                "read",
                "list",
                "grep",
                "write",
                "edit",
                "bash",
                "job_start",
                "agent_start",
            }
        )


def call(tool, args):
    with _LOCK:
        session = _TURNS.get(args["turn_id"])
    if not session:
        raise ValueError("No live Pi catalog for this turn")
    if tool == "pi_call":
        return encode(session.invoke(args))
    if "name" in args:
        if args["name"] not in session.catalog:
            raise ValueError("Unknown Pi tool")
        return encode(session.catalog[args["name"]][0])
    offset = args.get("offset", 0)
    names = list(session.catalog)
    return encode(dict(names=names[offset : offset + 100], total=len(names)))
