"""Task-only transport for a previously netchecked, operator-owned Proteus process.

The user signs in normally. Only the dedicated tab talks to Google. No browser
databases, cookie APIs, Chrome credentials, proxy URLs or browser storage.
"""

import fcntl
import json
import os
import queue
import secrets
import sys
import threading
import time
from contextlib import closing
from pathlib import Path

from proteus import store
from proteus.cli import live_browser

BINDING_PREFIX = "__ptStream_"
ORIGIN_URL = "https://gemini.google.com/customize/connectors"
STATE_DIR = Path.home() / ".local/state/gemini-unified-bridge"

CATALOG_JS = r"""async expected => {
    if (location.origin !== "https://gemini.google.com") return {err: "auth"};
    const parsePreload = text => {
        if (!text || !text.includes("listCustomMcpServers")) return null;
        try {
            for (const e of JSON.parse(text).events || []) {
                if (!e.chunk?.startsWith("[")) continue;
                const source = e.chunk.trimEnd().replace(/,$/, "");
                try {
                    const list = JSON.parse(source.endsWith("]") ? source : source + "]")[0]?.data?.viewer?.rpcs?.listCustomMcpServers?.servers;
                    if (list) return list.map(({url,state,serverId,displayName})=>({url,state,serverId,displayName}));
                } catch {}
            }
        } catch {}
        return null;
    };
    const deadline = Date.now() + 8000;
    let authed = false;
    while (Date.now() < deadline) {
        if (!authed) {
            const label = Array.from(document.querySelectorAll('a[aria-label],button[aria-label]'))
                .map(e=>e.ariaLabel||'').find(l=>l.includes('@')) || '';
            const id = label.match(/[\w.+-]+@[\w.-]+\.[a-z]+/i)?.[0];
            if (id) {
                const hash = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(id.toLowerCase()));
                if (Array.from(new Uint8Array(hash),n=>n.toString(16).padStart(2,'0')).join('') !== expected) {
                    return {err: "auth"};
                }
                authed = true;
            }
        }
        if (authed) {
            for (const node of document.querySelectorAll("script[data-bg3-relay-preload]")) {
                const servers = parsePreload(node.textContent);
                if (servers) return {servers};
            }
            // Fallback: fetch /customize/connectors in-page without navigating the shared tab
            // (reloading the shared tab detaches every concurrent Task stream).
            try {
                const r = await fetch("/customize/connectors", {
                    method: "GET",
                    credentials: "include",
                    headers: {"accept": "text/html,application/xhtml+xml"},
                    redirect: "error",
                    cache: "no-store"
                });
                if (r.status === 401 || r.status === 403) return {err: "auth"};
                if (r.ok) {
                    const html = await r.text();
                    const re = /<script\b[^>]*data-bg3-relay-preload[^>]*>([\s\S]*?)<\/script>/gi;
                    let m;
                    while ((m = re.exec(html)) !== null) {
                        const servers = parsePreload(m[1]);
                        if (servers) return {servers};
                    }
                }
            } catch (e) {
                return {err: `network:${String(e&&e.message||e)}`};
            }
            return {err: "catalog"};
        }
        await new Promise(r => setTimeout(r, 200));
    }
    return {err: authed ? "catalog" : "auth"};
}"""

QUOTA_JS = r"""async ({expected, signature, variables}) => {
    if (location.origin !== "https://gemini.google.com") return {err: "auth"};
    const deadline = Date.now() + 8000;
    let authed = false;
    while (Date.now() < deadline) {
        const label = Array.from(document.querySelectorAll('a[aria-label],button[aria-label]'))
            .map(e=>e.ariaLabel||'').find(l=>l.includes('@')) || '';
        const id = label.match(/[\w.+-]+@[\w.-]+\.[a-z]+/i)?.[0];
        if (id) {
            const hash = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(id.toLowerCase()));
            authed = Array.from(new Uint8Array(hash),n=>n.toString(16).padStart(2,'0')).join('') === expected;
            break;
        }
        await new Promise(r => setTimeout(r, 200));
    }
    if (!authed) return {err: "auth"};
    const qs = `query_signature=${encodeURIComponent(signature)}&variables=${encodeURIComponent(variables)}`;
    try {
        const r = await fetch(`/_/BardChatUi/graphql/schemas/GEMINI_WEB_GRAPHQL/executeQuery?${qs}`, {
            method: "GET",
            credentials: "include",
            headers: {"accept": "application/json"},
            redirect: "error",
            cache: "no-store"
        });
        if (r.status === 401 || r.status === 403) return {err: `auth:${r.status}`};
        if (r.ok) {
            const text = await r.text();
            if (text.includes("getUsageInfo")) return {kind: "graphql", body: text};
        }
    } catch {}
    try {
        const r2 = await fetch("/usage?hl=en", {
            method: "GET",
            credentials: "include",
            headers: {"accept": "text/html,application/xhtml+xml"},
            redirect: "error",
            cache: "no-store"
        });
        if (r2.status === 401 || r2.status === 403) return {err: `auth:${r2.status}`};
        if (!r2.ok) return {err: `http:${r2.status}`};
        return {kind: "html", body: await r2.text()};
    } catch (e) {
        return {err: `network:${String(e&&e.message||e)}`};
    }
}"""

POLL_TURN_JS = r"""async ({expected, conversationId, requestId}) => {
    if (location.origin !== "https://gemini.google.com") return {err: "auth"};
    const deadline = Date.now() + 8000;
    let authed = false;
    while (Date.now() < deadline) {
        const label = Array.from(document.querySelectorAll('a[aria-label],button[aria-label]'))
            .map(e=>e.ariaLabel||'').find(l=>l.includes('@')) || '';
        const id = label.match(/[\w.+-]+@[\w.-]+\.[a-z]+/i)?.[0];
        if (id) {
            const hash = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(id.toLowerCase()));
            authed = Array.from(new Uint8Array(hash),n=>n.toString(16).padStart(2,'0')).join('') === expected;
            break;
        }
        await new Promise(r => setTimeout(r, 200));
    }
    if (!authed) return {err: "auth"};
    const xsrf = window.WIZ_global_data?.SNlM0e;
    const bl = window.WIZ_global_data?.cfb2h;
    if (!xsrf || !bl) return {err: "wiz_missing"};
    const rpc = JSON.stringify([[["hNvQHb", JSON.stringify([conversationId, 10, null, 1, [0], [4], null, 1]), null, "generic"]]]);
    let res;
    try {
        res = await fetch(`/_/BardChatUi/data/batchexecute?rpcids=hNvQHb&bl=${encodeURIComponent(bl)}&rt=c`, {
            method: "POST",
            credentials: "include",
            headers: {"content-type": "application/x-www-form-urlencoded;charset=UTF-8"},
            body: `f.req=${encodeURIComponent(rpc)}&at=${encodeURIComponent(xsrf)}`,
            redirect: "error",
            cache: "no-store"
        });
    } catch (e) {
        return {err: `network:${String(e&&e.message||e)}`};
    }
    if (res.status === 401 || res.status === 403) return {err: `auth:${res.status}`};
    if (!res.ok) return {err: `http:${res.status}`};
    const txt = await res.text();
    let parsed = null;
    for (const line of txt.split('\n')) {
        if (!line.startsWith('[[')) continue;
        try {
            for (const item of JSON.parse(line)) {
                if (item[0] === 'wrb.fr' && item[1] === 'hNvQHb' && item[2]) {
                    parsed = JSON.parse(item[2]);
                }
            }
        } catch {}
    }
    const turns = (parsed && Array.isArray(parsed[0])) ? parsed[0] : [];
    const match = turns.find(t =>
        Array.isArray(t?.[0]) && t[0][0] === conversationId && t[0][1] === requestId
    );
    if (!match) return {found: false};
    const resp = Array.isArray(match[3]) ? match[3] : [];
    const cand = Array.isArray(resp[0]?.[0]) ? resp[0][0] : [];
    const text = Array.isArray(cand[1]) ? cand[1].filter(x => typeof x === 'string').join('\n') : "";
    const flag8 = Array.isArray(cand[8]) ? cand[8][0] : null;
    const isFinal = resp[9] === true || flag8 === 2;
    const model = typeof resp[21] === 'string' ? resp[21] : "";
    return {
        found: true,
        final: isFinal,
        text,
        model,
        clientTurnId: typeof match[15] === 'string' ? match[15] : ""
    };
}"""

# Request-specific anti-CSRF value is consumed in the same page. Only the Task
# response stream leaves it via CDP Runtime.addBinding push events — zero
# Runtime.evaluate calls during streaming, avoiding Chromium's 100/min limit.
# Reusing one shared signed-in connectors tab lets 8-16 concurrent streams run
# over one HTTP/2 connection without hammering Google with N full page loads.
RUN_STREAM_JS = r"""async ({expected,operation,body,model,binding})=>{
    const emit = window[binding];
    const send = msg => { try { emit(JSON.stringify(msg)); } catch {} };
    if (location.origin !== "https://gemini.google.com") { send({done:true, stage:"identity", err:"auth"}); return; }
    const deadline = Date.now() + 12000;
    let authed = false;
    while (Date.now() < deadline) {
        const label = Array.from(document.querySelectorAll('a[aria-label],button[aria-label]'))
            .map(e=>e.ariaLabel||'').find(l=>l.includes('@')) || '';
        const id = label.match(/[\w.+-]+@[\w.-]+\.[a-z]+/i)?.[0];
        if (id) {
            const hash = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(id.toLowerCase()));
            authed = Array.from(new Uint8Array(hash),n=>n.toString(16).padStart(2,'0')).join('') === expected;
            break;
        }
        await new Promise(r => setTimeout(r, 200));
    }
    if (!authed) { send({done:true, stage:"identity", err:"auth"}); return; }
    const base="/_/BardChatUi/graphql";
    let csrf;
    // Only the preflight GET is safe to retry. Never repeat the Task POST.
    for (let attempt=0; attempt<3; attempt++) {
        try {
            csrf = await fetch(base+"/xsrfToken",{redirect:"error",cache:"no-store"});
            break;
        } catch(e) {
            if (attempt===2) { send({done:true, stage:"start", err:"xsrf:network"}); return; }
            await new Promise(r=>setTimeout(r, 1000*(attempt+1)));
        }
    }
    if(!csrf.ok){ send({done:true, stage:"start", err:`xsrf:${csrf.status}`}); return; }
    const headers={"content-type":"application/json","accept":"application/json",
        "X-Framework-XSRF-Token":(await csrf.text()).trim()};
    if(model)headers["x-goog-ext-525001261-bin"]=model;
    let response;
    try {
        response=await fetch(base+"/schemas/GEMINI_WEB_GRAPHQL/"+operation,{
            method:"POST",headers,redirect:"error",body:JSON.stringify(body)});
    } catch(e){ send({done:true, stage:"start", err:"graphql:network"}); return; }
    if(!response.ok){ send({done:true, stage:"start", err:`graphql:${response.status}`}); return; }
    const reader=response.body.pipeThrough(new TextDecoderStream()).getReader();
    let buf="", timer=null;
    const flush=()=>{
        if(timer){ clearTimeout(timer); timer=null; }
        if(!buf.length) return;
        const v=buf; buf="";
        send({done:false, value:v});
    };
    const schedule=()=>{
        if(buf.length>=65536){ flush(); return; }
        if(!timer) timer=setTimeout(flush, 150);
    };
    try {
        while(true){
            const {value,done:d}=await reader.read();
            if(d) break;
            if(typeof value==="string") buf+=value;
            else if(value) buf+=new TextDecoder().decode(value);
            schedule();
        }
        flush();
        send({done:true});
    } catch(e){
        flush();
        send({done:true, stage:"stream", err:`Task stream error: ${String(e&&e.message||e)}`});
    } finally {
        try { delete window[binding]; } catch {}
    }
}"""


def sanitize(message: str) -> str:
    import re
    message = re.sub(r"[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}", "<email>", message)
    message = re.sub(r"[A-Za-z0-9_=-]{24,}", "<token>", message)
    return " ".join(message.split())[:200]


STAGE = "init"


class WorkerError(RuntimeError):
    code = 1


class PreflightNetworkError(WorkerError):
    code = 44


class AuthError(WorkerError):
    code = 42


class CatalogError(WorkerError):
    code = 43


class RouteError(WorkerError):
    code = 45


def navigate_connectors(browser, page, timeout: float = 20.0) -> None:
    loaded = threading.Event()
    browser.on(
        "Page.domContentEventFired",
        lambda _p, sid: loaded.set() if sid == page.session_id else None,
    )
    page.send("Page.navigate", {"url": ORIGIN_URL})
    loaded.wait(timeout)


def acquire_shared_page(browser, profile_id: str, reload_page: bool = False):
    """Reuse one persistent gemini.google.com/customize/connectors tab per profile.

    Serialized with a per-profile file lock so a burst of concurrent workers
    never races to open N tabs or trigger N simultaneous HTML page loads.
    """
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    lock_path = STATE_DIR / f"task-tab-{profile_id}.lock"
    with open(lock_path, "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        existing = [
            t
            for t in browser.pages()
            if (t.get("url") or "").startswith(ORIGIN_URL)
        ]
        try:
            if existing:
                page = browser.attach_page(existing[0]["targetId"])
                # Only navigation waits for Page.domContentEventFired.
                if reload_page:
                    page.send("Page.enable", timeout=8)
                page.send("Runtime.enable", timeout=8)
            else:
                page = browser.new_page()
        except TimeoutError:
            (STATE_DIR / f"task-tab-{profile_id}.timeout").touch()
            raise
        if existing:
            if reload_page:
                navigate_connectors(browser, page)
            return page
        navigate_connectors(browser, page)
        return page


def eval_with_retry(page, fn_src: str, arg, await_promise: bool = True, timeout: float = 30.0):
    """Run one JS call, backing off if browser CDP automation rate-limits."""
    expr = f"({fn_src})({json.dumps(arg)})"
    for attempt in range(4):
        try:
            return page.eval(expr, await_promise=await_promise, timeout=timeout)
        except Exception as exc:
            msg = str(exc)
            if "Automation rate limit" in msg and attempt < 3:
                time.sleep(2.0 * (attempt + 1))
                continue
            if "Execution context was destroyed" in msg and attempt < 2:
                time.sleep(0.5)
                continue
            raise


PREFLIGHT_BACKOFF_STREAM = (5, 15, 30, 45, 60, None)
PREFLIGHT_BACKOFF_SHORT = (2, 5, None)


def main():
    request = json.load(sys.stdin)
    # Back off in the worker so cancellation also stops pending retries.
    delays = (
        PREFLIGHT_BACKOFF_SHORT
        if request.get("operation") in ("quota", "catalog")
        else PREFLIGHT_BACKOFF_STREAM
    )
    for delay in delays:
        try:
            return run_request(request)
        except PreflightNetworkError as exc:
            if delay is None:
                raise
            print(
                f"Preflight network failure ({STAGE}: {sanitize(str(exc))}); retry in {delay}s",
                file=sys.stderr,
            )
            time.sleep(delay)


def run_request(request):
    global STAGE
    op = request.get("operation")
    STAGE = "route"
    route = request["route"]
    meta = store.find(route["profile"])
    running = store.running().get(meta["id"])
    if (
        not route["proxy"]
        or meta["network"]["proxy_id"] != route["proxy"]
        or not running
        or not running.get("headless")
        or running["pid"] != route["pid"]
        or running["started_at"] != route["started"]
    ):
        raise RouteError("Profile must be revalidated")
    if op not in ("catalog", "quota", "pollTurn", "executeSubscription", "executeQuery"):
        raise ValueError
    # Let the shared connection recover before starting more work. Existing
    # streams and resume/poll requests must not wait behind new turns.
    outage = STATE_DIR / f"task-tab-{meta['id']}.network"
    if op == "executeSubscription" and not request["body"]["variables"]["input"].get("resumeToken"):
        try:
            remaining = outage.stat().st_mtime + 30 - time.time()
        except FileNotFoundError:
            remaining = 0
        if remaining > 0:
            time.sleep(min(remaining, 30) + secrets.randbelow(5))
    with closing(live_browser(meta)) as browser:
        STAGE = "page"
        if op == "pollTurn":
            page = acquire_shared_page(browser, meta["id"], reload_page=False)
            STAGE = "pollTurn"
            body = request.get("body") or {}
            res = eval_with_retry(
                page,
                POLL_TURN_JS,
                {
                    "expected": route["account"],
                    "conversationId": body.get("conversationId") or "",
                    "requestId": body.get("requestId") or "",
                },
                timeout=20.0,
            )
            if not isinstance(res, dict) or res.get("err"):
                err = res.get("err") if isinstance(res, dict) else "empty"
                if isinstance(err, str) and err.startswith("auth"):
                    STAGE = "identity"
                    raise AuthError("Sign in to the assigned account")
                raise WorkerError(f"pollTurn failed ({err})")
            print(json.dumps(res, ensure_ascii=False))
            return
        if op == "quota":
            page = acquire_shared_page(browser, meta["id"], reload_page=False)
            STAGE = "quota"
            body = request.get("body") or {}
            res = eval_with_retry(
                page,
                QUOTA_JS,
                {
                    "expected": route["account"],
                    "signature": body.get("signature") or "",
                    "variables": body.get("variables") or "{}",
                },
                timeout=20.0,
            )
            if not isinstance(res, dict) or res.get("err"):
                err = res.get("err") if isinstance(res, dict) else "empty"
                if isinstance(err, str) and err.startswith("auth"):
                    STAGE = "identity"
                    raise AuthError("Sign in to the assigned account")
                if isinstance(err, str) and err.startswith("network:"):
                    raise PreflightNetworkError(f"Quota fetch failed ({err})")
                raise WorkerError(f"Quota fetch failed ({err})")
            print(json.dumps({"kind": res.get("kind"), "body": res.get("body", "")}))
            return
        if op == "catalog":
            page = acquire_shared_page(browser, meta["id"], reload_page=False)
            STAGE = "catalog"
            res = eval_with_retry(page, CATALOG_JS, route["account"], timeout=25.0)
            if not isinstance(res, dict) or not isinstance(res.get("servers"), list):
                err = res.get("err") if isinstance(res, dict) else None
                if err == "auth":
                    STAGE = "identity"
                    raise AuthError("Sign in to the assigned account")
                if isinstance(err, str) and err.startswith("network:"):
                    raise PreflightNetworkError(f"Catalog fetch failed ({err})")
                raise CatalogError("No catalog")
            print(json.dumps(res["servers"]))
            return

        page = acquire_shared_page(browser, meta["id"], reload_page=False)
        binding = BINDING_PREFIX + secrets.token_hex(8)
        events: queue.Queue = queue.Queue()
        page.send("Runtime.addBinding", {"name": binding})
        browser.on(
            "Runtime.bindingCalled",
            lambda params, sid: events.put(("data", params.get("payload")))
            if sid == page.session_id and params.get("name") == binding
            else None,
        )
        browser.on(
            "Inspector.targetCrashed",
            lambda _p, sid: events.put(("closed", "target crashed"))
            if sid == page.session_id
            else None,
        )
        browser.on(
            "Target.detachedFromTarget",
            lambda params, _sid: events.put(("closed", "target detached"))
            if params.get("sessionId") == page.session_id
            else None,
        )
        STAGE = "start"
        payload = {
            "expected": route["account"],
            "operation": request["operation"],
            "body": request["body"],
            "model": request["model"],
            "binding": binding,
        }
        # Start in-page async loop without awaiting it; stream arrives via Runtime.bindingCalled.
        eval_with_retry(page, RUN_STREAM_JS, payload, await_promise=False, timeout=20.0)
        STAGE = "stream"
        last_event = time.monotonic()
        received_data = False
        try:
            while True:
                try:
                    kind, raw = events.get(timeout=5.0)
                except queue.Empty:
                    if not browser._reader.is_alive():
                        raise WorkerError("CDP connection closed")
                    if time.monotonic() - last_event >= 610.0:
                        raise WorkerError("Task stream timed out")
                    continue
                last_event = time.monotonic()
                if kind == "closed":
                    raise WorkerError(f"Task page {raw}")
                msg = json.loads(raw)
                value = msg.get("value") or ""
                if value:
                    received_data = True
                    sys.stdout.write(value)
                    sys.stdout.flush()
                if msg.get("done"):
                    err = msg.get("err")
                    if err:
                        STAGE = msg.get("stage") or STAGE
                        if err == "auth":
                            raise AuthError("Sign in to the assigned account")
                        if not received_data and STAGE == "start" and err == "xsrf:network":
                            raise PreflightNetworkError("XSRF network failure before POST")
                        if err == "graphql:network" or err.startswith("Task stream error: network"):
                            outage.touch()  # Never replay a POST with an unknown outcome.
                        if STAGE == "start":
                            raise WorkerError(f"Task start rejected ({err})")
                        raise WorkerError(err)
                    break
        finally:
            try:
                page.send("Runtime.removeBinding", {"name": binding})
            except Exception:
                pass


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(
            f"proteus_task failed at {STAGE}: {type(exc).__name__}: {sanitize(str(exc))}",
            file=sys.stderr,
            flush=True,
        )
        sys.exit(getattr(exc, "code", 1))
