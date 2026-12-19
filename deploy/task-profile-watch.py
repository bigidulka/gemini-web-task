#!/usr/bin/env python3
"""Keep configured Task profiles running and their route binding current.

Run continuously by gemini-task-profile-watch.service. Reads
~/.config/gemini-unified-bridge/task-profiles.json, relaunches a stopped
headless Proteus profile, verifies the assigned account and Gemini Task Dev
connector before updating pid/started, and reloads the bridge only while it is
idle when the Task slot is not ready.
"""
from __future__ import annotations

import fcntl
import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

HOME = Path.home()
CONFIG = HOME / ".config/gemini-unified-bridge/task-profiles.json"
BRIDGE_DIR = Path(__file__).resolve().parent.parent
STATE_DIR = HOME / ".local/state/gemini-unified-bridge"
HEALTH_URL = "http://127.0.0.1:8082/health"
BRIDGE_UNIT = "gemini-unified-bridge.service"


def log(msg: str) -> None:
    print(f"{time.strftime('%Y-%m-%dT%H:%M:%S%z')} {msg}", flush=True)


def health() -> dict | None:
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(HEALTH_URL, timeout=3) as response:
            return json.load(response)
    except Exception:
        return None


def task_slot_ready(snapshot: dict | None) -> bool:
    accounts = (snapshot or {}).get("accounts", [])
    return any(
        a.get("task_profile") and a.get("ready") and not a.get("needs_reauth")
        for a in accounts
    )


def inflight(snapshot: dict | None) -> int:
    return sum(int(a.get("inflight") or 0) for a in (snapshot or {}).get("accounts", []))


def save_routes(routes: list[dict]) -> None:
    CONFIG.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".task-profiles-", dir=CONFIG.parent)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w") as out:
            json.dump(routes, out)
        os.replace(tmp_name, CONFIG)
    finally:
        try:
            os.unlink(tmp_name)
        except FileNotFoundError:
            pass


def verify_and_rebind(routes: list[dict], index: int) -> bool:
    """Check account + Dev in the running profile, persist pid/started."""
    from proteus import store

    route = routes[index]
    meta = store.find(route["profile"])
    if not meta:
        raise RuntimeError("profile not found")
    running = store.running().get(meta["id"])
    if not running:
        raise RuntimeError("profile is not running")
    if not route.get("proxy") or meta["network"]["proxy_id"] != route["proxy"]:
        raise RuntimeError("profile proxy does not match verified route")
    if not running.get("headless"):
        raise RuntimeError("profile is not running headless")

    candidate = dict(route, pid=running["pid"], started=running["started_at"])
    venv_python = HOME / "Projects/proteus-browser/.venv/bin/python"
    proc = subprocess.run(
        [str(venv_python), "-EPB", str(BRIDGE_DIR / "mcp/proteus_task.py")],
        input=json.dumps({"route": candidate, "operation": "catalog"}),
        text=True,
        capture_output=True,
        timeout=45,
        cwd=str(BRIDGE_DIR),
        env={"HOME": str(HOME), "PATH": "/usr/bin:/bin"},
    )
    if proc.returncode != 0:
        raise RuntimeError("profile catalog check failed")
    servers = json.loads(proc.stdout)
    dev = next(
        (
            s
            for s in servers
            if s.get("displayName") == "Gemini Task Dev"
            and s.get("url", "").endswith("/dev/mcp")
        ),
        None,
    )
    if not dev:
        raise RuntimeError("Gemini Task Dev connector is missing")
    state = dev.get("state") or {}
    if state.get("state") not in ("ACTIVE", "ENABLED", "STATE_ACTIVE", "STATE_ENABLED") or state.get("reason") in (
        "FORCE_DISABLED",
        "REASON_FORCE_DISABLED",
    ):
        raise RuntimeError("Gemini Task Dev connector is disabled")

    changed = candidate != route
    if changed:
        routes[index] = candidate
        save_routes(routes)
        log(f"verified {meta['name']} account and Dev; route updated")
    return changed


def watch() -> int:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    lock = open(STATE_DIR / "task-profile-watch.lock", "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return 0

    if not CONFIG.exists():
        return 0
    routes = json.loads(CONFIG.read_text())
    if not isinstance(routes, list):
        log("task-profiles.json is not a list")
        return 1
    if not routes:
        return 0

    from proteus import engine, store

    verified: set[int] = set()
    route_changed = False
    for index, route in enumerate(routes):
        meta = store.find(route["profile"])
        if not meta:
            raise RuntimeError(f"profile not found: {route.get('profile')}")
        if not route.get("proxy") or meta["network"]["proxy_id"] != route["proxy"]:
            raise RuntimeError(f"{meta['name']}: profile proxy does not match verified route")
        running = store.running().get(meta["id"])
        if running and not running.get("headless"):
            raise RuntimeError(f"{meta['name']}: running profile is not headless")
        if not running:
            engine.launch(meta, headless=True)
            running = store.running().get(meta["id"])
            if not running or not running.get("headless"):
                raise RuntimeError(f"{meta['name']}: profile did not start headless")
            log(f"launched {meta['name']} headless pid={running['pid']}")
        elif route.get("pid") != running.get("pid") or route.get("started") != running.get("started_at"):
            log(f"{meta['name']}: route pid/started is stale")
        else:
            continue
        if verify_and_rebind(routes, index):
            route_changed = True
        verified.add(index)

    snapshot = health()
    if task_slot_ready(snapshot) and not route_changed:
        return 0
    if snapshot is None:
        log("bridge health is unavailable")
        return 1

    # The Task slot is failing: confirm the profile and Dev are actually valid
    # before touching the bridge (a logged-out account must not cause restarts).
    for index in range(len(routes)):
        if index not in verified:
            verify_and_rebind(routes, index)

    for _ in range(4):
        if inflight(snapshot) != 0:
            log("Task slot not ready; waiting for inflight to drain")
            return 0
        time.sleep(1)
        snapshot = health()
        if snapshot is None:
            log("bridge health disappeared while waiting for idle")
            return 1
    if inflight(snapshot) != 0:
        log("Task slot not ready; waiting for inflight to drain")
        return 0

    stamp = STATE_DIR / "task-profile-watch.last-restart"
    now = time.time()
    if stamp.exists() and now - stamp.stat().st_mtime < 180:
        log("bridge restart throttled (last restart <180s ago)")
        return 0
    stamp.write_text(str(int(now)))
    log("restarting bridge to apply verified Task profile")
    subprocess.run(["systemctl", "--user", "restart", BRIDGE_UNIT], check=False, timeout=30)
    for _ in range(40):
        time.sleep(1)
        if task_slot_ready(health()):
            log("bridge Task slot ready")
            return 0
    log("bridge Task slot still not ready after restart")
    return 1


def main() -> int:
    if len(sys.argv) > 1 and sys.argv[1] == "--loop":
        while True:
            try:
                watch()
            except Exception as exc:
                log(f"error: {type(exc).__name__}: {exc}")
            time.sleep(45)
    try:
        return watch()
    except Exception as exc:
        log(f"error: {type(exc).__name__}: {exc}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
