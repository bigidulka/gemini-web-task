"""Independently paired OAuth clients for the dedicated Gemini Task Dev endpoint."""

import base64
import hashlib
import hmac
import json
import os
import re
import secrets
import sys
import threading
import time
from http.server import ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlencode

import probe
from dev_mcp import DevHandler
import dev_t3

ORIGIN = os.environ.get("GEMINI_TASK_PUBLIC_ORIGIN", "https://gemini-task-lab.ternavoai.com").rstrip("/")
MCP = "/dev/mcp"
RESOURCE = ORIGIN + MCP
META = "/.well-known/oauth-protected-resource"
CONF = Path.home() / ".config/gemini-task-mcp/dev"
LOCK = threading.Lock()
ACCESS_TTL = 3600
REFRESH_TTL = 30 * 86400
CLIENT = "gemini-task-dev"


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


def write_private(path, data):
    tmp = path.with_suffix(".new")
    with tmp.open("w") as f:
        os.fchmod(f.fileno(), 0o600)
        json.dump(data, f)
    tmp.replace(path)


def params(raw):
    values = parse_qs(raw, keep_blank_values=True, max_num_fields=24)
    if any(len(v) != 1 for v in values.values()):
        raise ValueError
    return {k: v[0] for k, v in values.items()}


def allowed_redirect(uri):
    return isinstance(uri, str) and re.fullmatch(
        r"https://oauth-redirect(?:-test|-sandbox)?\.googleusercontent\.com/[ar]/[A-Za-z0-9._~-]{12,256}",
        uri,
    )


class Gateway(probe.ProbeHandler):
    timeout = 15

    def send_meta(self, data, status=200):
        self._send(
            status,
            json.dumps(data).encode(),
            "application/json",
            {"Cache-Control": "no-store", "Pragma": "no-cache"},
        )

    def authorized(self):
        headers = self.headers.get_all("Authorization", [])
        kind, _, token = (
            headers[0].partition(" ") if len(headers) == 1 else ("", "", "")
        )
        if kind.lower() != "bearer" or not token:
            return False
        return self.grant_for("access", token, "expires") is not None

    def grant_for(self, field, token, deadline):
        hashed = digest(token)
        for path in self.server.directory.glob("grant*.json"):
            if not re.fullmatch(r"grant(?:-[a-f0-9]{32})?\.json", path.name):
                continue
            try:
                state = json.loads(path.read_text())
            except (FileNotFoundError, json.JSONDecodeError):
                continue
            if state.get(deadline, 0) > time.time() and hmac.compare_digest(
                state[field], hashed
            ):
                return path
        return None

    def authorize(self, query):
        p = params(query)
        challenge = p.get("code_challenge", "")
        redirect = p.get("redirect_uri", "")
        if (
            p.get("client_id") != CLIENT
            or p.get("response_type") != "code"
            or p.get("code_challenge_method") != "S256"
            or not re.fullmatch(r"[A-Za-z0-9_-]{43}", challenge)
            or redirect not in self.server.redirects
            or not p.get("state")
            or p.get("resource", RESOURCE) != RESOURCE
        ):
            raise ValueError
        # The local operator approves precisely the request shown in their Chrome popup.
        fingerprint = digest(query)
        approval = self.server.directory / "approve"
        with LOCK:
            if not (
                approval.is_file()
                and 0 <= time.time() - approval.stat().st_mtime < 180
                and hmac.compare_digest(json.loads(approval.read_text()), fingerprint)
            ):
                page = f"""<!doctype html><meta charset=utf-8><title>Gemini Task Dev</title>
<h2>Gemini Task Dev</h2><p>Full local file and shell access. Pair only your own Gemini session.</p>
<p>On the host run <code>python3 dev_gateway.py approve <span id="pair">{fingerprint}</span></code> and reload this page.</p>"""
                return self._send(
                    200,
                    page.encode(),
                    "text/html; charset=utf-8",
                    {
                        "Cache-Control": "no-store",
                        "Referrer-Policy": "no-referrer",
                        "Content-Security-Policy": "default-src 'none'; frame-ancestors 'none'",
                    },
                )
            approval.unlink()
            code = secrets.token_urlsafe(40)
            self.server.pending = (
                digest(code),
                challenge,
                redirect,
                time.monotonic() + 120,
            )
        self._send(
            302,
            headers={
                "Location": redirect
                + "?"
                + urlencode({"state": p["state"], "code": code}),
                "Cache-Control": "no-store",
                "Referrer-Policy": "no-referrer",
            },
        )

    def token(self, p):
        if (
            p.get("client_id", CLIENT) != CLIENT
            or p.get("resource", RESOURCE) != RESOURCE
        ):
            raise ValueError
        with LOCK:
            if p.get("grant_type") == "authorization_code":
                expected, challenge, redirect, expiry = self.server.pending or (
                    "",
                    "",
                    "",
                    0,
                )
                verifier = p.get("code_verifier", "")
                if not re.fullmatch(r"[A-Za-z0-9_.~-]{43,128}", verifier):
                    raise ValueError
                verified = (
                    base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest())
                    .decode()
                    .rstrip("=")
                )
                if (
                    expiry <= time.monotonic()
                    or p.get("redirect_uri") != redirect
                    or p.get("client_id") != CLIENT
                    or not hmac.compare_digest(expected, digest(p.get("code", "")))
                    or not hmac.compare_digest(verified, challenge)
                ):
                    raise ValueError
                self.server.pending = None
                path = self.server.directory / ("grant-" + secrets.token_hex(16) + ".json")
            elif p.get("grant_type") == "refresh_token":
                path = self.grant_for("refresh", p.get("refresh_token", ""), "until")
                if path is None:
                    raise ValueError
            else:
                raise ValueError
            access, refresh = secrets.token_urlsafe(40), secrets.token_urlsafe(48)
            write_private(
                path,
                {
                    "access": digest(access),
                    "expires": time.time() + ACCESS_TTL,
                    "refresh": digest(refresh),
                    "until": time.time() + REFRESH_TTL,
                },
            )
        self.send_meta(
            {
                "access_token": access,
                "token_type": "Bearer",
                "expires_in": ACCESS_TTL,
                "refresh_token": refresh,
            }
        )

    def handle_route(self):
        path, _, query = self.path.partition("?")
        get = self.command == "GET"
        if path in ("/mcp", "/mcp/"):
            return super().do_GET() if get else super().do_POST()
        if path == MCP:
            if not self.authorized():
                return self._send(
                    401,
                    headers={
                        "WWW-Authenticate": f'Bearer resource_metadata="{ORIGIN}{META}{MCP}"'
                    },
                )
            if self.headers.get("Origin") not in (None, "https://gemini.google.com"):
                return self._send(403)
            if get:
                return self._send(405, headers={"Allow": "POST"})
            return self._serve_rpc(lambda request: DevHandler._dispatch(self, request))
        if get and path in (META, META + MCP):
            return self.send_meta(
                {
                    "resource": RESOURCE,
                    "authorization_servers": [ORIGIN],
                    "bearer_methods_supported": ["header"],
                }
            )
        if get and path == "/.well-known/oauth-authorization-server":
            return self.send_meta(
                {
                    "issuer": ORIGIN,
                    "authorization_endpoint": ORIGIN + "/authorize",
                    "token_endpoint": ORIGIN + "/token",
                    "registration_endpoint": ORIGIN + "/register",
                    "grant_types_supported": ["authorization_code", "refresh_token"],
                    "response_types_supported": ["code"],
                    "code_challenge_methods_supported": ["S256"],
                    "token_endpoint_auth_methods_supported": ["none"],
                }
            )
        if get and path == "/authorize":
            return self.authorize(query)
        if not get and path == "/register":
            body = json.loads(self._read_body() or b"{}")
            redirects = body.get("redirect_uris") if isinstance(body, dict) else None
            if (
                not isinstance(redirects, list)
                or not 1 <= len(redirects) <= 12
                or not all(allowed_redirect(x) for x in redirects)
            ):
                raise ValueError
            with LOCK:
                self.server.redirects.update(
                    u
                    for u in redirects
                    if u.startswith("https://oauth-redirect.googleusercontent.com/")
                )
                if len(self.server.redirects) > 64:
                    self.server.redirects.clear()
                    raise ValueError
            return self.send_meta(
                {
                    "client_id": CLIENT,
                    "token_endpoint_auth_method": "none",
                    "redirect_uris": redirects,
                    "grant_types": ["authorization_code", "refresh_token"],
                    "response_types": ["code"],
                },
                201,
            )
        if not get and path == "/token":
            return self.token(params((self._read_body() or b"").decode()))
        return self._send(404)

    def do_GET(self):
        try:
            self.handle_route()
        except (ValueError, TypeError, AttributeError):
            self.send_meta(
                {
                    "error": "invalid_grant"
                    if self.path == "/token"
                    else "invalid_request"
                },
                400,
            )

    def do_HEAD(self):
        if self.path == MCP:
            return self._send(
                401,
                headers={
                    "WWW-Authenticate": f'Bearer resource_metadata="{ORIGIN}{META}{MCP}"'
                },
            )
        self._send(405)

    do_POST = do_GET

    def send_response(self, code, message=None):
        path = self.path.partition("?")[0]
        if path in (
            MCP,
            "/authorize",
            "/register",
            "/token",
            META,
            META + MCP,
            "/.well-known/oauth-authorization-server",
        ):
            print("dev", self.command, path, code, flush=True)
        super().send_response(code, message)


def make_gateway(directory, cwd, port):
    server = ThreadingHTTPServer(("127.0.0.1", port), Gateway)
    server.directory, server.cwd, server.pending = directory, cwd, None
    server.redirects = set()
    return server


if __name__ == "__main__":
    os.umask(0o077)
    CONF.mkdir(mode=0o700, parents=True, exist_ok=True)
    if (
        len(sys.argv) == 3
        and sys.argv[1] == "approve"
        and re.fullmatch("[0-9a-f]{64}", sys.argv[2])
    ):
        write_private(CONF / "approve", sys.argv[2])
    elif sys.argv[1:] == ["revoke"]:
        for path in [CONF / "approve", CONF / "grant.json", *CONF.glob("grant-????????????????????????????????.json")]:
            path.unlink(missing_ok=True)
    elif sys.argv[1:] == ["serve"]:
        if not probe.MARKER_PATH.is_file():
            probe.write_marker(secrets.token_hex(16))
        probe.EXPECTED["marker"] = probe.read_marker()
        control = dev_t3.start_control_server()
        try:
            with make_gateway(CONF, Path.home() / "Projects", probe.PORT) as server:
                server.serve_forever()
        finally:
            control.close()
    else:
        sys.exit("Use serve, approve <pairing fingerprint> or revoke")
