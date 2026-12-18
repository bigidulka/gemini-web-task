use base64::Engine as _;
use gemini_unified_bridge::account::AccountStore;
use gemini_unified_bridge::session;
use gemini_unified_bridge::waa;
use sha2::Digest as _;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const FIREFOX_UA: &str =
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:158.0) Gecko/20100101 Firefox/158.0";
const ORIGIN: &str = "https://aistudio.google.com";
const MAKERSUITE: &str =
    "https://alkalimakersuite-pa.clients6.google.com/$rpc/google.internal.alkali.applications.makersuite.v1.MakerSuiteService/";

fn encode_jspb_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn encode_jspb_fields(raw: &[u8]) -> anyhow::Result<Vec<u8>> {
    let fields: Vec<serde_json::Value> = serde_json::from_slice(raw)?;
    let mut out = Vec::new();
    for (idx, field) in fields.iter().enumerate() {
        let num = (idx + 1) as u64;
        match field {
            serde_json::Value::Null => {}
            serde_json::Value::String(s) => {
                encode_jspb_varint(&mut out, (num << 3) | 2);
                encode_jspb_varint(&mut out, s.len() as u64);
                out.extend_from_slice(s.as_bytes());
            }
            serde_json::Value::Bool(b) => {
                encode_jspb_varint(&mut out, num << 3);
                encode_jspb_varint(&mut out, u64::from(*b));
            }
            serde_json::Value::Number(n) => {
                if let Some(v) = n.as_i64() {
                    encode_jspb_varint(&mut out, num << 3);
                    encode_jspb_varint(&mut out, v as u64);
                }
            }
            _ => {}
        }
    }
    Ok(out)
}

fn main() -> anyhow::Result<()> {
    let store = AccountStore::new("~/.cache/agent-browser-chrome-profile", None)?;
    let session = Arc::new(Mutex::new(store.session()?));
    let client = session::blocking_client(Duration::from_secs(30))?;

    // 1. Load AI Studio page to extract WIu0Nc (public API key) and page globals.
    let page_url =
        "https://aistudio.google.com/prompts/new_chat?model=gemini-4-neon&temporary=true";
    let cookie = session
        .lock()
        .unwrap()
        .cookie_header("aistudio.google.com", "/prompts/new_chat");
    let page_resp = client
        .get(page_url)
        .header("User-Agent", FIREFOX_UA)
        .header(
            "Accept",
            "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        )
        .header("Accept-Language", "en-US,en;q=0.5")
        .header("Cookie", cookie)
        .send()?;
    let page_status = page_resp.status();
    let page_html = page_resp.text()?;
    println!("GET new_chat: {page_status} ({} bytes)", page_html.len());
    let api_key = page_html
        .split("\"WIu0Nc\":\"")
        .nth(1)
        .and_then(|s| s.split('"').next())
        .ok_or_else(|| anyhow::anyhow!("missing WIu0Nc"))?
        .to_owned();
    let visit_id = format!(
        "v1_{}",
        base64::engine::general_purpose::STANDARD.encode(uuid::Uuid::new_v4().to_string())
    );

    // 2. GetLoggingContext & GetAiStudioBenefitTier
    let rpc_call = |method: &str, body: &str, ext: Option<&str>| -> anyhow::Result<(u16, String)> {
        let s = session.lock().unwrap();
        let ck = s.cookie_header("alkalimakersuite-pa.clients6.google.com", "/");
        let auth = s.sapisid_authorization(ORIGIN);
        drop(s);
        let mut req = client
            .post(format!("{MAKERSUITE}{method}"))
            .header("User-Agent", FIREFOX_UA)
            .header("Accept", "*/*")
            .header("Accept-Language", "en-US,en;q=0.5")
            .header("Referer", format!("{ORIGIN}/"))
            .header("Origin", ORIGIN)
            .header("Content-Type", "application/json+protobuf")
            .header("X-Goog-Api-Key", &api_key)
            .header("X-Goog-AuthUser", "0")
            .header("X-User-Agent", "grpc-web-javascript/0.1")
            .header("X-AIStudio-Visit-Id", &visit_id)
            .header("Authorization", auth)
            .header("Cookie", ck)
            .body(body.to_owned());
        if let Some(ext) = ext {
            req = req.header("X-Goog-Ext-519733851-Bin", ext);
        }
        let r = req.send()?;
        let st = r.status().as_u16();
        let text = r.text()?;
        Ok((st, text))
    };

    let (st_lc, lc_body) = rpc_call("GetLoggingContext", "[]", None)?;
    println!("GetLoggingContext: HTTP {st_lc} ({} bytes)", lc_body.len());
    let ext_bin =
        base64::engine::general_purpose::STANDARD.encode(encode_jspb_fields(lc_body.as_bytes())?);
    let (st_tier, tier_body) = rpc_call("GetAiStudioBenefitTier", "[]", Some(&ext_bin))?;
    println!("GetAiStudioBenefitTier: HTTP {st_tier} body={tier_body}");

    // 3. Waa/Create
    let (cookie, auth) = {
        let s = session.lock().unwrap();
        (
            s.cookie_header("waa-pa.clients6.google.com", "/"),
            s.sapisid_authorization(ORIGIN),
        )
    };
    let resp = client
        .post(waa::CREATE_URL)
        .header("User-Agent", FIREFOX_UA)
        .header("Content-Type", "application/json+protobuf")
        .header("X-Goog-Api-Key", waa::WAA_API_KEY)
        .header("X-Goog-AuthUser", "0")
        .header("Authorization", auth)
        .header("Cookie", cookie)
        .header("Origin", ORIGIN)
        .header("Referer", format!("{ORIGIN}/"))
        .body(waa::Challenge::create_body(None))
        .send()?;
    let status = resp.status();
    let body = resp.text()?;
    println!("Waa/Create: {status} ({} bytes)", body.len());
    let challenge = waa::Challenge::parse(body.as_bytes())?;
    let interpreter = if !challenge.interpreter_javascript.is_empty() {
        challenge.interpreter_javascript.clone()
    } else {
        client
            .get(&challenge.interpreter_url)
            .header("User-Agent", FIREFOX_UA)
            .header("Referer", format!("{ORIGIN}/"))
            .send()?
            .text()?
    };

    // 4. Real loadFrame + loadImage callbacks!
    let sess_frame = session.clone();
    let load_frame: waa::host::ResourceLoader = Arc::new(move |address: String| {
        let Ok(c) = session::blocking_client(Duration::from_secs(30)) else {
            return false;
        };
        let mut target = address;
        for _ in 0..10 {
            let Ok(parsed) = url::Url::parse(&target) else {
                return false;
            };
            let ck = sess_frame
                .lock()
                .unwrap()
                .cookie_header(parsed.host_str().unwrap_or_default(), parsed.path());
            let Ok(r) = c
                .get(&target)
                .header("User-Agent", FIREFOX_UA)
                .header(
                    "Accept",
                    "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                )
                .header("Referer", format!("{ORIGIN}/"))
                .header("Sec-Fetch-Dest", "iframe")
                .header("Sec-Fetch-Mode", "navigate")
                .header("Sec-Fetch-Site", "same-origin")
                .header("Cookie", ck)
                .send()
            else {
                return false;
            };
            let code = r.status().as_u16();
            if !(300..400).contains(&code) {
                let _ = r.bytes();
                return true;
            }
            let Some(loc) = r.headers().get("location").and_then(|v| v.to_str().ok()) else {
                return false;
            };
            target = parsed.join(loc).map(|u| u.to_string()).unwrap_or_default();
        }
        false
    });

    let sess_img = session.clone();
    let load_image: waa::host::ResourceLoader = Arc::new(move |address: String| {
        let Ok(c) = session::blocking_client(Duration::from_secs(30)) else {
            return false;
        };
        let Ok(parsed) = url::Url::parse(&address) else {
            return false;
        };
        let ck = sess_img
            .lock()
            .unwrap()
            .cookie_header(parsed.host_str().unwrap_or_default(), parsed.path());
        let Ok(r) = c
            .get(&address)
            .header("User-Agent", FIREFOX_UA)
            .header(
                "Accept",
                "image/avif,image/webp,image/png,image/svg+xml,image/*;q=0.8,*/*;q=0.5",
            )
            .header("Referer", format!("{ORIGIN}/"))
            .header("Sec-Fetch-Dest", "image")
            .header("Sec-Fetch-Mode", "no-cors")
            .header("Cookie", ck)
            .send()
        else {
            return false;
        };
        let ok = r.status().is_success()
            && r.headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .map(|ct| ct.starts_with("image/"))
                .unwrap_or(false);
        let bytes = r.bytes().unwrap_or_default();
        ok && !bytes.is_empty()
    });

    let profile = waa::host::Profile {
        page_url: page_url.into(),
        locale: "en-US".into(),
        timezone: "Europe/Moscow".into(),
        has_focus: true,
        trusted_types: true,
        window: serde_json::json!({
            "innerWidth": 1920, "innerHeight": 995,
            "outerWidth": 1920, "outerHeight": 1080,
            "devicePixelRatio": 1, "screenX": 0, "screenY": 0,
            "screenLeft": 0, "screenTop": 0, "mozInnerScreenX": 0
        }),
        navigator: serde_json::json!({
            "userAgent": FIREFOX_UA,
            "language": "en-US",
            "languages": ["en-US", "en"],
            "platform": "Win32",
            "appVersion": "5.0 (Windows)",
            "oscpu": "Windows NT 10.0; Win64; x64",
            "vendor": "",
            "product": "Gecko",
            "productSub": "20100101",
            "hardwareConcurrency": 16,
            "maxTouchPoints": 0,
            "cookieEnabled": true,
            "onLine": true,
            "doNotTrack": "unspecified",
            "globalPrivacyControl": false
        }),
        screen: serde_json::json!({
            "width": 1920, "height": 1080,
            "availWidth": 1920, "availHeight": 1040,
            "availLeft": 0, "availTop": 0,
            "colorDepth": 24, "pixelDepth": 24
        }),
        document: serde_json::json!({
            "cookie": "",
            "lastModified": "11/30/2026 20:00:00"
        }),
        ..Default::default()
    };

    let mut vm = waa::Runtime::new(
        challenge,
        interpreter,
        profile,
        waa::HostCallbacks {
            load_image: Some(load_image),
            load_frame: Some(load_frame),
        },
    )?;
    vm.settle(Duration::from_secs(15))?;

    let prompt = "Reply with the single word: PONG";
    let digest = format!("{:x}", sha2::Sha256::digest(prompt.as_bytes()));
    let proof = vm.run_proof(&digest, prompt, Duration::from_secs(60))?;
    println!(
        "WAA proof: len={} starts_with_bang={} head={}",
        proof.len(),
        proof.starts_with('!'),
        &proof[..proof.len().min(40)]
    );

    // 5. Fire real MakerSuiteService/GenerateContent with models/gemini-4-neon!
    let req_body = serde_json::json!([
        "models/gemini-4-neon",
        [[[[null, prompt]], "user"]],
        null,
        [
            null,
            null,
            null,
            256,
            1.0,
            0.95,
            64,
            null,
            null,
            null,
            null,
            null,
            null,
            1,
            null,
            null,
            [1, null, null, 1]
        ],
        proof,
        null,
        null,
        null,
        null,
        null,
        1
    ]);
    let s = session.lock().unwrap();
    let ck = s.cookie_header("alkalimakersuite-pa.clients6.google.com", "/");
    let auth = s.sapisid_authorization(ORIGIN);
    drop(s);
    let gen_resp = client
        .post(format!("{MAKERSUITE}GenerateContent"))
        .header("User-Agent", FIREFOX_UA)
        .header("Accept", "*/*")
        .header("Accept-Language", "en-US,en;q=0.5")
        .header("Referer", format!("{ORIGIN}/"))
        .header("Origin", ORIGIN)
        .header("Content-Type", "application/json+protobuf")
        .header("X-Goog-Api-Key", &api_key)
        .header("X-Goog-AuthUser", "0")
        .header("X-User-Agent", "grpc-web-javascript/0.1")
        .header("X-AIStudio-Visit-Id", &visit_id)
        .header("X-AIStudio-G1-Tier", "TIER2")
        .header("X-Goog-Ext-519733851-Bin", &ext_bin)
        .header("Authorization", auth)
        .header("Cookie", ck)
        .body(serde_json::to_string(&req_body)?)
        .send()?;
    let gen_status = gen_resp.status();
    let gen_text = gen_resp.text()?;
    println!(
        "GenerateContent: HTTP {gen_status} ({} bytes)\n{}",
        gen_text.len(),
        &gen_text[..gen_text.len().min(600)]
    );

    vm.close();
    drop(vm);
    waa::shutdown();
    Ok(())
}
