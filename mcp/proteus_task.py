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
    const label = Array.from(document.querySelectorAll('a[aria-label],button[aria-label]'))
        .map(e=>e.ariaLabel||'').find(l=>l.includes('@')) || '';
    const id = label.match(/[\w.+-]+@[\w.-]+\.[a-z]+/i)?.[0];
    if (!id) return false;
    const hash = await crypto.subtle.digest('SHA-256',new TextEncoder().encode(id.toLowerCase()));
    return Array.from(new Uint8Array(hash),n=>n.toString(16).padStart(2,'0')).join('') === expected;
}"""

SERVERS = """() => {
    for(const node of document.querySelectorAll("script[data-bg3-relay-preload]")){
        if(!node.textContent.includes("listCustomMcpServers"))continue;
        for(const e of JSON.parse(node.textContent).events || []){
            if(!e.chunk?.startsWith("["))continue;
            const source=e.chunk.trimEnd().replace(/,$/,"");
            try {
                const list=JSON.parse(source.endsWith("]")?source:source+"]")[0]?.data?.viewer?.rpcs?.listCustomMcpServers?.servers;
                if(list) return list.map(({url,state,serverId,displayName})=>({url,state,serverId,displayName}));
            }catch{}
        }
    }
    return null;
}"""

# Request-specific anti-CSRF value is consumed in the same page. Only the Task
# response stream leaves it. No credential is read back by the bridge.
START = """async ({operation,body,model})=>{
    if(location.origin!=="https://gemini.google.com")return false;
    const base="/_/BardChatUi/graphql";
    const csrf=await fetch(base+"/xsrfToken",{redirect:"error",cache:"no-store"});
    if(!csrf.ok)return false;
    const headers={"content-type":"application/json","accept":"application/json",
        "X-Framework-XSRF-Token":(await csrf.text()).trim()};
    if(model)headers["x-goog-ext-525001261-bin"]=model;
    const response=await fetch(base+"/schemas/GEMINI_WEB_GRAPHQL/"+operation,{
        method:"POST",headers,redirect:"error",body:JSON.stringify(body)});
    if(!response.ok)return false;
    const reader=response.body.pipeThrough(new TextDecoderStream()).getReader();
    window.readTaskSegment=async()=>await reader.read();
    return true;
}"""


def main():
    request = json.load(sys.stdin)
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
        raise RuntimeError("Profile must be revalidated")
    op = request["operation"]
    if op not in ("catalog", "executeSubscription", "executeQuery"):
        raise ValueError
    with closing(live_browser(meta)) as browser, closing(browser.new_page()) as page:
        page.goto("https://gemini.google.com/customize/connectors", wait=False)
        for _ in range(120):
            try:
                if page.call(IDENTITY, route["account"]):
                    break
            except Exception:
                pass
            time.sleep(0.2)
        else:
            raise RuntimeError("Sign in to the assigned account")
        if op == "catalog":
            for _ in range(50):
                servers = page.eval(SERVERS)
                if isinstance(servers, list):
                    break
                time.sleep(.1)
            if not isinstance(servers, list):
                raise RuntimeError("No catalog")
            print(json.dumps(servers))
            return
        if not page.call(
            START, {k: request[k] for k in ("operation", "body", "model")}
        ):
            raise RuntimeError("Unavailable")
        while True:
            chunk = page.eval("window.readTaskSegment()", timeout=610)
            if chunk["done"]:
                break
            sys.stdout.write(chunk["value"])
            sys.stdout.flush()


if __name__ == "__main__":
    try:
        main()
    except (Exception, SystemExit):
        sys.exit(1)
