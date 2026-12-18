"""Host-network launcher for the Gemini Task MCP gateway and Cloudflare Tunnel.

Gemini Web egress stays routed through US proxy inside gemini-unified-bridge;
the local Dev MCP gateway runs directly on the host network so local tools,
tests and localhost services remain reachable.
"""

import os
import re
import signal
import subprocess as sp
import sys
import tempfile
import threading
import time
from pathlib import Path

here = Path.home() / "Projects/_tmp/gem-task-us"
here.mkdir(mode=0o700, parents=True, exist_ok=True)
children: list[sp.Popen] = []
stop_requested = False


def start(*args, **kw):
    p = sp.Popen(args, **kw)
    children.append(p)
    return p


def wait_for(check):
    for _ in range(120):
        if stop_requested:
            raise SystemExit(0)
        if any(c.poll() is not None for c in children):
            raise RuntimeError("helper exited")
        if check():
            return
        time.sleep(0.05)
    raise RuntimeError("startup timeout")


def _on_signal(signum, _frame):
    global stop_requested
    stop_requested = True
    raise SystemExit(0)


def main():
    if len(sys.argv) != 1:
        raise SystemExit("run without arguments")
    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)

    credential = Path.home() / ".config/gemini-task-mcp/tunnel.token"
    if not credential.is_file():
        raise RuntimeError("missing dedicated tunnel credential")
    dev = (credential.parent / "dev.enabled").is_file()
    probe = Path(__file__).resolve().parents[1] / (
        "dev_gateway.py" if dev else "probe.py"
    )
    if not probe.is_file():
        raise RuntimeError("probe not ready")

    app_env = os.environ.copy()
    app_env.setdefault("HOME", str(Path.home()))
    app_env.setdefault("PATH", "/usr/bin:/bin")
    start(
        sys.executable,
        "-B",
        str(probe),
        *(["serve"] if dev else []),
        env=app_env,
    )

    def listening():
        return bool(sp.check_output(["ss", "-Hltn", "sport = :8767"]).strip())

    wait_for(listening)

    with tempfile.TemporaryDirectory(dir=here) as tmp:
        d = Path(tmp)
        (d / "empty.yml").write_text("{}\n")
        cf = start(
            "/usr/bin/cloudflared",
            "tunnel",
            "--config",
            str(d / "empty.yml"),
            "--no-autoupdate",
            "--protocol",
            "http2",
            "--edge-ip-version",
            "4",
            "run",
            "--token-file",
            str(credential),
            stderr=sp.STDOUT,
            stdout=sp.PIPE,
            text=True,
            env={"HOME": str(d), "PATH": "/usr/bin:/bin"},
        )

        def observe():
            assert cf.stdout is not None
            for line in cf.stdout:
                if "Registered tunnel connection" in line:
                    print("cloudflare registered (host network)", flush=True)
                if "ERR " in line:
                    print(
                        "tunnel diagnostic",
                        re.findall(
                            "timeout|refused|failed|deadline|DNS|resolve|TLS|x509|403|429|502|QUIC|unreachable|closed|lookup|invalid|connect",
                            line,
                            re.I,
                        )[:10],
                        flush=True,
                    )

        threading.Thread(target=observe, daemon=True).start()
        while not stop_requested and all(p.poll() is None for p in children):
            time.sleep(1)
        if not stop_requested:
            raise RuntimeError("connector component exited")


if __name__ == "__main__":
    try:
        main()
    finally:
        for p in reversed(children):
            if p.poll() is None:
                p.terminate()
            try:
                p.wait(2)
            except sp.TimeoutExpired:
                p.kill()
