import json
import os
import re
import subprocess
import sys
from pathlib import Path

if sys.argv[1:] not in (
    ["--submit-app"],
    ["--cycle-app"],
    ["--check-apps"],
    ["--stdio"],
):
    sys.exit("choose --stdio, --check-apps, --submit-app or --cycle-app")


def unavailable(message):
    if sys.argv[1] == "--stdio":
        print(json.dumps({"not_submitted": True, "error": message}), flush=True)
        sys.exit(1)
    sys.exit(message)


marker = Path.home() / "Projects/_tmp/gem-task-us/marker.txt"
if os.getenv("GEMINI_TASK_CHILD") == "1" and sys.argv[1:] == ["--stdio"]:
    # Only the Rust transport needs the host's session and verified US proxy.
    # No prompt or credentials in the unit arguments. MCP commands stay in netns.
    host_uid = int(Path("/proc/self/uid_map").read_text().split()[1])
    runtime = f"/run/user/{host_uid}"
    os.environ.update(
        XDG_RUNTIME_DIR=runtime, DBUS_SESSION_BUS_ADDRESS=f"unix:path={runtime}/bus"
    )
    os.execlp(
        "systemd-run",
        "systemd-run",
        "--user",
        "--pipe",
        "--wait",
        "--collect",
        "--quiet",
        "--property=RuntimeMaxSec=960",
        "--property=BindsTo=gemini-task-probe.service",
        "--setenv=GEMINI_TASK_CONNECTOR=dev",
        "--setenv=GEMINI_TASK_CHILD=0",
        "/usr/bin/python3",
        "-B",
        str(Path(__file__).resolve()),
        "--stdio",
    )
pid = subprocess.check_output(
    [
        "systemctl",
        "--user",
        "show",
        "gemini-unified-bridge",
        "-p",
        "MainPID",
        "--value",
    ],
    text=True,
).strip()
if not pid.isdecimal() or pid == "0":
    unavailable("Gemini bridge is offline")
env = dict(
    kv.split("=", 1)
    for kv in (Path("/proc") / pid / "environ").read_bytes().decode().split("\0")
    if "=" in kv
)
profile = Path.home() / ".cache/agent-browser-chrome-profile/Default/Preferences"
accts = [
    x.get("email")
    for x in json.loads(profile.read_text()).get("account_info", [])
    if x.get("email") and x.get("email") in env["GEMINI_BRIDGE_ACCOUNTS"].split(",")
]
if len(accts) != 1:
    unavailable("expected one matching bridge account in Chrome")
dev = sys.argv[1] == "--stdio" and os.getenv("GEMINI_TASK_CONNECTOR") == "dev"
if dev:
    config = Path.home() / ".config/gemini-task-mcp"
    if (
        not (config / "dev.enabled").is_file()
        or not (config / "dev/grant.json").is_file()
    ):
        unavailable("Gemini Task Dev is disabled or unpaired.")
    if subprocess.run(
        ["systemctl", "--user", "is-active", "--quiet", "gemini-task-probe.service"],
        check=False,
    ).returncode:
        unavailable("MCP offline. Run systemctl --user start gemini-task-probe.service")
e = dict(
    os.environ,
    GEMINI_BRIDGE_ACCOUNT=accts[0],
    GEMINI_BRIDGE_PROXY=env["GEMINI_BRIDGE_PROXY"],
    GEMINI_TASK_VERIFIED_URL=(
        os.environ.get("GEMINI_TASK_PUBLIC_ORIGIN", "https://gemini-task-lab.ternavoai.com").rstrip("/")
        + ("/dev/mcp" if dev else "/mcp")
    ),
    GEMINI_TASK_READONLY_TOOL="task_read_marker",
)
if sys.argv[1] in ("--cycle-app", "--submit-app"):
    e["GEMINI_TASK_EXPECTED_MARKER"] = marker.read_text().strip()
if sys.argv[1] == "--cycle-app":
    import secrets

    e["GEMINI_TASK_NEW_MARKER"] = secrets.token_hex(16)
exe = Path(
    os.environ.get("GEMINI_TASK_PROBE_BIN")
    or Path(__file__).resolve().parents[1] / "bridge/target/debug/examples/task_probe"
)
if sys.argv[1] == "--stdio":
    os.execve(exe, [str(exe), "--stdio"], e)
p = subprocess.run(
    [exe, sys.argv[1]], env=e, capture_output=True, text=True, check=False
)
for line in (p.stdout + "\n" + p.stderr).splitlines():
    if line.startswith(
        (
            "Error:",
            "custom_mcp_servers=",
            "events=",
            "Confirm tools/call",
            "app_match",
            "phase:",
            "diagnosis:",
        )
    ):
        print(re.sub(r"https?://\S+|\S+@\S+|[\w-]{25,}", "…", line[:250]))
if sys.argv[1] == "--cycle-app":
    changed = marker.read_text().strip() == e["GEMINI_TASK_NEW_MARKER"]
    print("local marker changed to requested value:", changed)
    if not changed:
        sys.exit(1)
sys.exit(p.returncode)
