"""Task-only transport for a previously netchecked, operator-owned Proteus process.

The user signs in normally. Only the dedicated tab talks to Google. No browser
databases, cookie APIs, Chrome credentials, proxy URLs or browser storage.
"""

import json
import sys
import time
from contextlib import closing

from proteus import store
from proteus.cli import live_browser

IDENTITY = r"""async expected => {
    if (location.origin !== "https://gemini.google.com") return false;
    const deadline = Date.now() + 12000;
    while (Date.now() < deadline) {
        const label = Array.from(document.querySelectorAll('a[aria-label],button[aria-label]'))
            .map(e=>e.ariaLabel||'').find(l=>l.includes('@')) || '';
        const id = label.match(/[\w.+-]+@[\w.-]+\.[a-z]+/i)?.[0];
        if (id) {
            const hash = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(id.toLowerCase()));
            return Array.from(new Uint8Array(hash),n=>n.toString(16).padStart(2,'0')).join('') === expected;
        }
        await new Promise(r => setTimeout(r, 200));
    }
    return false;
}"""

SERVERS = r"""async () => {
    const deadline = Date.now() + 12000;
    while (true) {
        for(const node of document.querySelectorAll("script[data-bg3-relay-preload]")){
            if(!node.textContent.includes("listCustomMcpServers"))continue;
            try {
                for(const e of JSON.parse(node.textContent).events || []){
                    if(!e.chunk?.startsWith("["))continue;
                    const source=e.chunk.trimEnd().replace(/,$/,"");
                    try {
                        const list=JSON.parse(source.endsWith("]")?source:source+"]")[0]?.data?.viewer?.rpcs?.listCustomMcpServers?.servers;
                        if(list) return list.map(({url,state,serverId,displayName})=>({url,state,serverId,displayName}));
                    }catch{}
                }
            } catch {}
        }
        if (Date.now() >= deadline) return null;
        await new Promise(r => setTimeout(r, 250));
    }
}"""

# Request-specific anti-CSRF value is consumed in the same page. Only the Task
# response stream leaves it. No credential is read back by the bridge.
# Chunks are batched in the page so a long response does not turn into >100 CDP
# Runtime.evaluate calls per minute (the browser enforces that automation limit).
START = r"""async ({operation,body,model})=>{
    if(location.origin!=="https://gemini.google.com")return "origin";
    const base="/_/BardChatUi/graphql";
    let csrf;
    try { csrf = await fetch(base+"/xsrfToken",{redirect:"error",cache:"no-store"}); }
    catch(e){ return "xsrf:network"; }
    if(!csrf.ok)return `xsrf:${csrf.status}`;
    const headers={"content-type":"application/json","accept":"application/json",
        "X-Framework-XSRF-Token":(await csrf.text()).trim()};
    if(model)headers["x-goog-ext-525001261-bin"]=model;
    let response;
    try {
        response=await fetch(base+"/schemas/GEMINI_WEB_GRAPHQL/"+operation,{
            method:"POST",headers,redirect:"error",body:JSON.stringify(body)});
    } catch(e){ return "graphql:network"; }
    if(!response.ok)return `graphql:${response.status}`;
    const reader=response.body.pipeThrough(new TextDecoderStream()).getReader();
    let buf="", done=false, error=null, pending=null, timer=null, lastDeliver=Date.now();
    const finish=(forceDone)=>{
        clearTimeout(timer); timer=null;
        if(!pending) return;
        if(!forceDone && !buf.length) return;
        const r=pending; pending=null;
        const value=buf; buf=""; lastDeliver=Date.now();
        r(forceDone ? {done:true, value, ...(error?{error}:{})} : {done:false, value});
    };
    const pump=()=>{
        if(!pending) return;
        if(done){ finish(true); return; }
        if(buf.length>=131072){ finish(false); return; }
        if(timer) return;
        const wait=Math.max(0, 4000-(Date.now()-lastDeliver));
        timer=setTimeout(()=>{ timer=null; if(pending && (done || buf.length)) finish(done); }, wait);
    };
    (async()=>{
        try {
            while(true){
                const {value,done:d}=await reader.read();
                if(d) break;
                if(typeof value==="string") buf+=value;
                else if(value) buf+=new TextDecoder().decode(value);
                pump();
            }
        } catch(e){ error=String(e&&e.message||e); }
        done=true;
        pump();
    })();
    window.readTaskSegment = () => new Promise(resolve => {
        if(pending){ resolve({done:true, value:"", error:"concurrent reader"}); return; }
        if(done){ const value=buf; buf=""; resolve({done:true, value, ...(error?{error}:{})}); return; }
        if(buf.length){ const value=buf; buf=""; lastDeliver=Date.now(); resolve({done:false, value}); return; }
        pending=resolve;
    });
    return "ok";
}"""


def sanitize(message: str) -> str:
    import re
    message = re.sub(r"[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}", "<email>", message)
    message = re.sub(r"[A-Za-z0-9_=-]{24,}", "<token>", message)
    return " ".join(message.split())[:200]


STAGE = "init"


class WorkerError(RuntimeError):
    code = 1


class AuthError(WorkerError):
    code = 42


class CatalogError(WorkerError):
    code = 43


class RouteError(WorkerError):
    code = 45


def main():
    global STAGE
    request = json.load(sys.stdin)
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
    if op not in ("catalog", "executeSubscription", "executeQuery"):
        raise ValueError
    with closing(live_browser(meta)) as browser, closing(browser.new_page()) as page:
        STAGE = "page"
        page.goto("https://gemini.google.com/customize/connectors", wait=False)
        STAGE = "identity"
        for _ in range(2):
            try:
                if page.call(IDENTITY, route["account"]):
                    break
            except Exception:
                pass
        else:
            raise AuthError("Sign in to the assigned account")
        if op == "catalog":
            STAGE = "catalog"
            servers = page.eval(SERVERS)
            if not isinstance(servers, list):
                page.goto("https://gemini.google.com/customize/connectors", wait=False)
                time.sleep(0.5)
                servers = page.eval(SERVERS)
            if not isinstance(servers, list):
                raise CatalogError("No catalog")
            print(json.dumps(servers))
            return
        STAGE = "start"
        started = page.call(
            START, {k: request[k] for k in ("operation", "body", "model")}
        )
        if started != "ok":
            raise WorkerError(f"Task start rejected ({started})")
        STAGE = "stream"
        while True:
            chunk = page.eval("window.readTaskSegment()", timeout=610)
            value = chunk.get("value") or ""
            if value:
                sys.stdout.write(value)
                sys.stdout.flush()
            if chunk.get("done"):
                if chunk.get("error"):
                    raise WorkerError(f"Task stream error: {chunk['error']}")
                break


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
