"""Loopback OAuth + actual file operation. No live credentials, browser or redirects."""

import base64
import hashlib
import http.client
import json
import secrets
import sys
import tempfile
import threading
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import dev_gateway as g


def test_gateway():
    root = Path.home() / "Projects/_tmp/gem-task-dev"
    root.mkdir(exist_ok=True, parents=True)
    with (
        tempfile.TemporaryDirectory(dir=root) as tmp,
        g.make_gateway(Path(tmp), Path(tmp), 0) as srv,
    ):
        threading.Thread(target=srv.serve_forever, daemon=True).start()

        def request(path, body=None, token="", status=200):
            c = http.client.HTTPConnection(*srv.server_address, timeout=4)
            h = {"Authorization": "Bearer " + token} if token else {}
            c.request("POST" if body is not None else "GET", path, body, h)
            r = c.getresponse()
            data = r.read()
            c.close()
            assert r.status == status, (r.status, status)
            if status == 302:
                return parse_qs(urlsplit(r.getheader("Location")).query)["code"][0]
            if status in (200, 201) and "application/json" in r.getheader(
                "Content-Type", ""
            ):
                return json.loads(data)
            return data

        try:
            rpc = json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {
                        "name": "write",
                        "arguments": {"path": "ok", "content": "test"},
                    },
                }
            )
            request(g.MCP, rpc, status=401)
            assert "error" in request("/mcp", rpc)
            assert not (Path(tmp) / "ok").exists()
            redirect = "https://oauth-redirect.googleusercontent.com/a/test-app-google"
            request("/register", json.dumps({"redirect_uris": [redirect]}), status=201)
            verifier = secrets.token_urlsafe(34)
            challenge = (
                base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest())
                .decode()
                .rstrip("=")
            )
            p = {
                "client_id": g.CLIENT,
                "state": secrets.token_hex(16),
                "redirect_uri": redirect,
                "response_type": "code",
                "code_challenge": challenge,
                "code_challenge_method": "S256",
            }
            query = urlencode(p)
            req = "/authorize?" + query
            assert g.digest(query).encode() in request(req)
            request(
                "/authorize?"
                + urlencode(dict(p, redirect_uri="https://wrong.invalid/foo")),
                status=400,
            )
            g.write_private(Path(tmp) / "approve", g.digest(query))
            code = request(req, status=302)
            assert b"pair" in request(req)
            form = {
                "client_id": g.CLIENT,
                "grant_type": "authorization_code",
                "code": code,
                "redirect_uri": redirect,
                "code_verifier": verifier,
            }
            request(
                "/token",
                urlencode(dict(form, code_verifier=verifier[::-1])),
                status=400,
            )
            grant = request("/token", urlencode(form))
            request("/token", urlencode(form), status=400)
            g.write_private(Path(tmp) / "approve", g.digest(query))
            form["code"] = request(req, status=302)
            second = request("/token", urlencode(form))
            bearer = grant["access_token"]
            assert "result" in request(g.MCP, rpc, bearer)
            assert (Path(tmp) / "ok").read_text() == "test"
            refresh = urlencode(
                {"grant_type": "refresh_token", "refresh_token": grant["refresh_token"]}
            )
            request("/token", refresh)
            request("/token", refresh, status=400)
            request(g.MCP, rpc, bearer, status=401)
            assert "result" in request(g.MCP, rpc, second["access_token"])
        finally:
            srv.shutdown()


if __name__ == "__main__":
    test_gateway()
