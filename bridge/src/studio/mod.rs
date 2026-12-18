pub mod decoder;
pub mod models;
pub mod request;

use crate::account::{firefox_user_agent, AccountStore, Session};
use crate::protocol::{BridgeError, Effort, Reply, Request, Result};
use crate::session::Http;
use crate::waa;
use models::{Catalog, Model};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use sha2::{Digest as _, Sha256};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use tracing::{debug, info, warn};

const MAKERSUITE_RPC_BASE: &str = "https://alkalimakersuite-pa.clients6.google.com/$rpc/google.internal.alkali.applications.makersuite.v1.MakerSuiteService/";
const AI_STUDIO_ORIGIN: &str = "https://aistudio.google.com";
const JSON_PROTOBUF_CT: &str = "application/json+protobuf";

pub struct StudioClient {
    http: Http,
    api_key: String,
    visit_id: String,
    ext_bin: String,
    tier: String,
    catalog: Arc<RwLock<Catalog>>,
    waa_runtime: Option<Arc<tokio::sync::Mutex<waa::Runtime>>>,
}

impl StudioClient {
    pub async fn bootstrap(profile: &str, account: Option<&str>) -> Result<Self> {
        let profile_owned = profile.to_owned();
        let account_owned = account.map(str::to_owned);
        let session = tokio::task::spawn_blocking(move || {
            let store = AccountStore::new(&profile_owned, account_owned.as_deref())?;
            let mut session = store.session()?;
            // OAuthMultilogin via VPN may return cookies for .google.nl/.google.ru only.
            // Clone them to .google.com so they match alkalimakersuite-pa.clients6.google.com.
            let has_dotcom = session.cookies.iter().any(|c| c.domain == ".google.com");
            if !has_dotcom {
                let clones: Vec<_> = session
                    .cookies
                    .iter()
                    .filter(|c| c.domain.starts_with('.') && c.domain != ".google.com")
                    .map(|c| crate::account::Cookie {
                        name: c.name.clone(),
                        value: c.value.clone(),
                        domain: ".google.com".into(),
                        path: c.path.clone(),
                        expires: c.expires,
                        http_only: c.http_only,
                        secure: c.secure,
                    })
                    .collect();
                info!(
                    "OAuthMultilogin missing .google.com; cloned {} cookies",
                    clones.len()
                );
                session.cookies.extend(clones);
            }
            Ok::<_, BridgeError>(session)
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("spawn_blocking: {e}")))??;
        let http = Http::new(session)?;
        let api_key = fetch_api_key(&http).await?;
        info!("AI Studio API key obtained");
        let visit_id = format!(
            "v1_{}",
            base64::Engine::encode(
                &base64::engine::general_purpose::STANDARD,
                uuid::Uuid::new_v4().to_string(),
            )
        );
        let mut client = Self {
            http,
            api_key,
            visit_id,
            ext_bin: String::new(),
            tier: String::new(),
            catalog: Arc::new(RwLock::new(Catalog::default())),
            waa_runtime: None,
        };
        client.bootstrap_logging().await?;
        client.load_catalog().await?;
        if let Err(e) = client.bootstrap_waa().await {
            warn!("WAA bootstrap failed (will generate without proofs): {e}");
        }
        Ok(client)
    }

    async fn bootstrap_logging(&mut self) -> Result<()> {
        let lc_body = self.rpc_call("GetLoggingContext", b"[]").await?;
        self.ext_bin = encode_ext_header(&lc_body);
        debug!(
            "GetLoggingContext: {} bytes, ext_bin len={}",
            lc_body.len(),
            self.ext_bin.len()
        );
        let tier_body = self.rpc_call("GetAiStudioBenefitTier", b"[]").await?;
        let tier_str = String::from_utf8_lossy(&tier_body);
        self.tier = if tier_str.contains('2') {
            "TIER2".into()
        } else {
            "TIER1".into()
        };
        info!("AI Studio tier: {}", self.tier);
        Ok(())
    }

    async fn bootstrap_waa(&mut self) -> Result<()> {
        let challenge = fetch_waa_challenge(&self.http).await?;
        debug!(
            "WAA challenge: message_id={}, global={}",
            challenge.message_id, challenge.global_name
        );
        let interpreter = fetch_interpreter(&self.http, &challenge).await?;
        let profile = default_waa_profile();
        let session = self.http.session.clone();
        let callbacks = build_waa_callbacks(session);
        let rt = waa::Runtime::new(challenge, interpreter, profile, callbacks)
            .map_err(|e| BridgeError::Internal(format!("WAA runtime: {e}")))?;
        rt.settle(Duration::from_secs(15))
            .map_err(|e| BridgeError::Internal(format!("WAA settle: {e}")))?;
        info!("WAA runtime ready");
        self.waa_runtime = Some(Arc::new(tokio::sync::Mutex::new(rt)));
        Ok(())
    }

    async fn load_catalog(&self) -> Result<()> {
        let body = self.rpc_call("ListModels", b"[]").await?;
        let catalog = models::parse_models(&body)?;
        info!("loaded {} models from AI Studio", catalog.models.len());
        *self.catalog.write().await = catalog;
        Ok(())
    }

    pub async fn catalog(&self) -> tokio::sync::RwLockReadGuard<'_, Catalog> {
        self.catalog.read().await
    }

    pub async fn resolve_model(&self, raw_model: &str) -> Result<(String, Option<Effort>, Model)> {
        let (base, effort) = Effort::from_model(raw_model);
        let catalog = self.catalog.read().await;
        if let Some(model) = catalog.get(&base) {
            return Ok((base, effort, model.clone()));
        }
        drop(catalog);
        if let Some(model) = models::fallback_model(&base) {
            return Ok((base, effort, model));
        }
        Err(BridgeError::ModelNotFound(raw_model.to_owned()))
    }

    pub async fn generate(&self, req: &Request) -> Result<Reply> {
        let catalog = self.catalog.read().await;
        let defaults = catalog
            .get(&req.model)
            .map(|m| m.defaults.clone())
            .unwrap_or_else(|| {
                models::fallback_model(&req.model)
                    .map(|m| m.defaults)
                    .unwrap_or(request::ModelDefaults {
                        max_output_tokens: 32768,
                        thinking: true,
                        thinking_level: true,
                        thinking_budget: false,
                        thinking_levels: vec![1, 2, 3, 4, 5],
                        default_thinking_level: 2,
                    })
            });
        drop(catalog);

        let encoded =
            request::encode_generate_content(req, &req.messages, &defaults, None, &req.system)
                .map_err(|e| BridgeError::InvalidRequest(e))?;

        let prompt_text = encoded.page_prompt.clone();
        let binding = encoded.binding.clone();
        let mut body_value = encoded.body;

        let digest = hex::encode(Sha256::digest(binding.as_bytes()));
        let submit = request::submit_continuation(&req.messages);
        if let Some(waa_rt) = &self.waa_runtime {
            let proof = {
                let rt = waa_rt.lock().await;
                tokio::task::block_in_place(|| match &submit {
                    Some((result, rounds)) => {
                        debug!(
                            "WAA SubmitProof: rounds={}, result={} chars",
                            rounds,
                            result.len()
                        );
                        rt.submit_proof(&digest, result, *rounds, Duration::from_secs(30))
                    }
                    None => rt.run_proof(&digest, &prompt_text, Duration::from_secs(30)),
                })
            };
            match proof {
                Ok(proof) => {
                    if let Some(arr) = body_value.as_array_mut() {
                        if arr.len() > 4 {
                            arr[4] = serde_json::Value::String(proof);
                        }
                    }
                }
                Err(e) => {
                    warn!("WAA proof failed, sending without: {e}");
                }
            }
        }

        let body_bytes = serde_json::to_vec(&body_value)
            .map_err(|e| BridgeError::Internal(format!("serialize body: {e}")))?;

        let response = self.rpc_protected("GenerateContent", &body_bytes).await?;
        let reply = decoder::decode_body(&response)?;
        debug!(
            "reply: text={} chars, reasoning={} chars, calls={}",
            reply.text.len(),
            reply.reasoning.len(),
            reply.calls.len()
        );
        Ok(reply)
    }

    async fn rpc_protected(&self, method: &str, body: &[u8]) -> Result<Vec<u8>> {
        let url = format!("{MAKERSUITE_RPC_BASE}{method}");
        let method_owned = method.to_owned();
        let session = self.http.session().await;
        let authorization = session.sapisid_authorization(AI_STUDIO_ORIGIN);
        let ck = session.cookie_header("alkalimakersuite-pa.clients6.google.com", "/");
        drop(session);

        let body_owned = body.to_vec();
        let api_key = self.api_key.clone();
        let visit_id = self.visit_id.clone();
        let ext_bin = self.ext_bin.clone();
        let tier = self.tier.clone();

        let (status, bytes) = tokio::task::spawn_blocking(move || -> Result<(u16, Vec<u8>)> {
            let method = &method_owned;
            let client = crate::session::blocking_client(Duration::from_secs(120))?;
            let mut req = client
                .post(&url)
                .header("User-Agent", firefox_user_agent())
                .header("Accept", "*/*")
                .header("Accept-Language", "en-US,en;q=0.5")
                .header("Referer", format!("{AI_STUDIO_ORIGIN}/"))
                .header("Origin", AI_STUDIO_ORIGIN)
                .header("Content-Type", JSON_PROTOBUF_CT)
                .header("X-Goog-Api-Key", &api_key)
                .header("X-Goog-AuthUser", "0")
                .header("X-User-Agent", "grpc-web-javascript/0.1")
                .header("X-AIStudio-Visit-Id", &visit_id)
                .header("Authorization", &authorization)
                .header("Sec-Fetch-Dest", "empty")
                .header("Sec-Fetch-Mode", "cors")
                .header("Sec-Fetch-Site", "same-site")
                .header("Cookie", &ck)
                .body(body_owned);
            if !ext_bin.is_empty() {
                req = req.header("X-Goog-Ext-519733851-Bin", &ext_bin);
            }
            if !tier.is_empty() {
                req = req.header("X-AIStudio-G1-Tier", &tier);
            }
            let response = req
                .send()
                .map_err(|e| BridgeError::Upstream(format!("{method}: {e}")))?;
            let st = response.status().as_u16();
            let body = response
                .bytes()
                .map_err(|e| BridgeError::Upstream(format!("{method} read: {e}")))?;
            Ok((st, body.to_vec()))
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("spawn: {e}")))??;

        if status != 200 {
            return Err(decode_rpc_error(method, status, &bytes));
        }
        Ok(bytes)
    }

    async fn rpc_call(&self, method: &str, body: &[u8]) -> Result<Vec<u8>> {
        let url = format!("{MAKERSUITE_RPC_BASE}{method}");
        let headers = self.rpc_headers().await?;
        let response = self
            .http
            .client
            .post(&url)
            .headers(headers)
            .header(
                "cookie",
                self.http
                    .cookie_header("alkalimakersuite-pa.clients6.google.com", "/")
                    .await,
            )
            .body(body.to_vec())
            .send()
            .await
            .map_err(|e| BridgeError::Upstream(format!("{method}: {e}")))?;

        // Don't absorb RPC Set-Cookie — it can override SAPISID from OAuthMultilogin
        let status = response.status();
        let bytes = response
            .bytes()
            .await
            .map_err(|e| BridgeError::Upstream(format!("{method} read: {e}")))?;

        if !status.is_success() {
            return Err(decode_rpc_error(method, status.as_u16(), &bytes));
        }
        Ok(bytes.to_vec())
    }

    async fn rpc_headers(&self) -> Result<HeaderMap> {
        let session = self.http.session().await;
        let authorization = session.sapisid_authorization(AI_STUDIO_ORIGIN);
        let mut headers = HeaderMap::new();
        headers.insert("accept", hv("*/*"));
        headers.insert("accept-language", hv("en-US,en;q=0.5"));
        headers.insert("referer", hv(&format!("{AI_STUDIO_ORIGIN}/")));
        headers.insert("content-type", hv(JSON_PROTOBUF_CT));
        headers.insert("x-goog-api-key", hv(&self.api_key));
        headers.insert("x-goog-authuser", hv(&session.auth_user.to_string()));
        headers.insert("x-user-agent", hv("grpc-web-javascript/0.1"));
        headers.insert("authorization", hv(&authorization));
        headers.insert("origin", hv(AI_STUDIO_ORIGIN));
        headers.insert("sec-fetch-dest", hv("empty"));
        headers.insert("sec-fetch-mode", hv("cors"));
        headers.insert("sec-fetch-site", hv("same-site"));
        headers.insert(
            HeaderName::from_static("x-aistudio-visit-id"),
            hv(&self.visit_id),
        );
        if !self.ext_bin.is_empty() {
            headers.insert(
                HeaderName::from_static("x-goog-ext-519733851-bin"),
                hv(&self.ext_bin),
            );
        }
        if !self.tier.is_empty() {
            headers.insert(
                HeaderName::from_static("x-aistudio-g1-tier"),
                hv(&self.tier),
            );
        }
        Ok(headers)
    }
}

impl Clone for StudioClient {
    fn clone(&self) -> Self {
        Self {
            http: self.http.clone(),
            api_key: self.api_key.clone(),
            visit_id: self.visit_id.clone(),
            ext_bin: self.ext_bin.clone(),
            tier: self.tier.clone(),
            catalog: self.catalog.clone(),
            waa_runtime: self.waa_runtime.clone(),
        }
    }
}

fn hv(s: &str) -> HeaderValue {
    HeaderValue::from_str(s).expect("invalid header value")
}

fn insert_proof(body: &[u8], proof_at: usize, proof: &str) -> Vec<u8> {
    let encoded = serde_json::to_string(proof).unwrap_or_else(|_| "null".into());
    let mut out = Vec::with_capacity(body.len() - 4 + encoded.len());
    out.extend_from_slice(&body[..proof_at]);
    out.extend_from_slice(encoded.as_bytes());
    out.extend_from_slice(&body[proof_at + 4..]); // skip "null"
    out
}

async fn fetch_api_key(http: &Http) -> Result<String> {
    let url = format!("{AI_STUDIO_ORIGIN}/prompts/new_chat");
    let cookie = http.cookie_header("aistudio.google.com", "/").await;
    let response = http
        .client
        .get(&url)
        .header("cookie", &cookie)
        .header(
            "accept",
            "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        )
        .header("user-agent", firefox_user_agent())
        .header("sec-fetch-dest", "document")
        .header("sec-fetch-mode", "navigate")
        .header("sec-fetch-site", "none")
        .header("sec-fetch-user", "?1")
        .send()
        .await
        .map_err(|e| BridgeError::Auth(format!("load AI Studio page: {e}")))?;

    // Don't absorb page cookies — they may override SAPISID from OAuthMultilogin
    // http.absorb(&response).await;

    if response.status().is_redirection() {
        if let Some(loc) = response
            .headers()
            .get("location")
            .and_then(|v| v.to_str().ok())
        {
            if loc.contains("accounts.google.com") {
                return Err(BridgeError::Auth(
                    "not signed in to AI Studio (redirected to accounts.google.com)".into(),
                ));
            }
        }
        return Err(BridgeError::Auth(format!(
            "AI Studio page redirected: HTTP {}",
            response.status()
        )));
    }

    let status = response.status();
    if !status.is_success() {
        return Err(BridgeError::Auth(format!("AI Studio page: HTTP {status}")));
    }

    let body = response
        .text()
        .await
        .map_err(|e| BridgeError::Auth(format!("read AI Studio page: {e}")))?;

    extract_api_key(&body)
}

fn extract_api_key(html: &str) -> Result<String> {
    // Pattern: "WIu0Nc":"<api_key>"
    let marker = "\"WIu0Nc\":\"";
    let start = html
        .find(marker)
        .ok_or_else(|| BridgeError::Auth("AI Studio page missing WIu0Nc API key".into()))?;
    let rest = &html[start + marker.len()..];
    let end = rest
        .find('"')
        .ok_or_else(|| BridgeError::Auth("AI Studio page: malformed WIu0Nc".into()))?;
    let key = &rest[..end];
    if key.is_empty() {
        return Err(BridgeError::Auth("AI Studio page: empty WIu0Nc".into()));
    }
    Ok(key.to_owned())
}

async fn fetch_waa_challenge(http: &Http) -> Result<waa::Challenge> {
    let body = waa::Challenge::create_body(None);
    let session = http.session().await;
    let cookie = session.cookie_header("waa-pa.clients6.google.com", "/");
    let auth = session.sapisid_authorization(AI_STUDIO_ORIGIN);
    drop(session);
    let response = http
        .client
        .post(waa::CREATE_URL)
        .header("accept", "*/*")
        .header("accept-language", "en-US,en;q=0.5")
        .header("content-type", "application/json+protobuf")
        .header("x-goog-api-key", waa::WAA_API_KEY)
        .header("x-goog-authuser", "0")
        .header("x-user-agent", "grpc-web-javascript/0.1")
        .header("authorization", &auth)
        .header("cookie", &cookie)
        .header("user-agent", firefox_user_agent())
        .header("origin", AI_STUDIO_ORIGIN)
        .header("referer", format!("{AI_STUDIO_ORIGIN}/"))
        .header("sec-fetch-dest", "empty")
        .header("sec-fetch-mode", "cors")
        .header("sec-fetch-site", "same-site")
        .body(body)
        .send()
        .await
        .map_err(|e| BridgeError::Upstream(format!("WAA Create: {e}")))?;

    let bytes = response
        .bytes()
        .await
        .map_err(|e| BridgeError::Upstream(format!("WAA Create read: {e}")))?;

    waa::Challenge::parse(&bytes)
        .map_err(|e| BridgeError::Upstream(format!("WAA Create parse: {e}")))
}

async fn fetch_interpreter(http: &Http, challenge: &waa::Challenge) -> Result<String> {
    let url = if !challenge.interpreter_url.is_empty() {
        challenge.interpreter_url.clone()
    } else if !challenge.interpreter_javascript.is_empty() {
        return Ok(challenge.interpreter_javascript.clone());
    } else {
        return Err(BridgeError::Upstream(
            "WAA challenge has no interpreter source".into(),
        ));
    };

    let response = http
        .client
        .get(&url)
        .header("user-agent", firefox_user_agent())
        .header("referer", format!("{AI_STUDIO_ORIGIN}/"))
        .header("sec-fetch-dest", "script")
        .header("sec-fetch-mode", "no-cors")
        .header("sec-fetch-site", "cross-site")
        .send()
        .await
        .map_err(|e| BridgeError::Upstream(format!("fetch interpreter: {e}")))?;

    let bytes = response
        .bytes()
        .await
        .map_err(|e| BridgeError::Upstream(format!("read interpreter: {e}")))?;

    let hash = waa::challenge::interpreter_hash(&bytes);
    if hash != challenge.interpreter_hash {
        return Err(BridgeError::Upstream(format!(
            "interpreter hash mismatch: expected {}, got {}",
            challenge.interpreter_hash, hash
        )));
    }

    String::from_utf8(bytes.to_vec())
        .map_err(|_| BridgeError::Upstream("interpreter is not valid UTF-8".into()))
}

fn build_waa_callbacks(session: Arc<tokio::sync::RwLock<Session>>) -> waa::HostCallbacks {
    let snap = tokio::task::block_in_place(|| {
        tokio::runtime::Handle::current().block_on(async { session.read().await.clone() })
    });
    let snap = Arc::new(std::sync::Mutex::new(snap));

    let sess_frame = snap.clone();
    let load_frame: waa::host::ResourceLoader = Arc::new(move |address: String| {
        let Ok(c) = crate::session::blocking_client(Duration::from_secs(30)) else {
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
                .header("User-Agent", firefox_user_agent())
                .header(
                    "Accept",
                    "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                )
                .header("Referer", format!("{AI_STUDIO_ORIGIN}/"))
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

    let sess_img = snap;
    let load_image: waa::host::ResourceLoader = Arc::new(move |address: String| {
        let Ok(c) = crate::session::blocking_client(Duration::from_secs(30)) else {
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
            .header("User-Agent", firefox_user_agent())
            .header(
                "Accept",
                "image/avif,image/webp,image/png,image/svg+xml,image/*;q=0.8,*/*;q=0.5",
            )
            .header("Referer", format!("{AI_STUDIO_ORIGIN}/"))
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

    waa::HostCallbacks {
        load_image: Some(load_image),
        load_frame: Some(load_frame),
    }
}

fn default_waa_profile() -> waa::host::Profile {
    use serde_json::json;
    const FIREFOX_UA: &str =
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:158.0) Gecko/20100101 Firefox/158.0";
    waa::host::Profile {
        page_url: format!("{AI_STUDIO_ORIGIN}/prompts/new_chat?model=gemini-4-neon&temporary=true"),
        locale: "en-US".into(),
        timezone: "Europe/Moscow".into(),
        has_focus: true,
        trusted_types: true,
        window: json!({
            "innerWidth": 1920, "innerHeight": 995,
            "outerWidth": 1920, "outerHeight": 1080,
            "devicePixelRatio": 1, "screenX": 0, "screenY": 0,
            "screenLeft": 0, "screenTop": 0, "mozInnerScreenX": 0
        }),
        navigator: json!({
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
        screen: json!({
            "width": 1920, "height": 1080,
            "availWidth": 1920, "availHeight": 1040,
            "availLeft": 0, "availTop": 0,
            "colorDepth": 24, "pixelDepth": 24
        }),
        document: json!({
            "cookie": "",
            "lastModified": "11/30/2026 20:00:00"
        }),
        globals: json!({}),
        local_storage: std::collections::HashMap::new(),
        navigation_start_ms: crate::account::now_unix() * 1000 - 5000,
        navigation: json!(null),
        dom_loading: crate::account::now_unix() * 1000 - 3000,
        media_inputs: Vec::new(),
    }
}

fn encode_ext_header(logging_context_body: &[u8]) -> String {
    let Ok(fields) = serde_json::from_slice::<Vec<serde_json::Value>>(logging_context_body) else {
        return String::new();
    };
    let mut out = Vec::new();
    for (idx, field) in fields.iter().enumerate() {
        let num = (idx + 1) as u64;
        match field {
            serde_json::Value::Null => {}
            serde_json::Value::String(s) => {
                encode_varint(&mut out, (num << 3) | 2);
                encode_varint(&mut out, s.len() as u64);
                out.extend_from_slice(s.as_bytes());
            }
            serde_json::Value::Bool(b) => {
                encode_varint(&mut out, num << 3);
                encode_varint(&mut out, u64::from(*b));
            }
            serde_json::Value::Number(n) => {
                if let Some(v) = n.as_i64() {
                    encode_varint(&mut out, num << 3);
                    encode_varint(&mut out, v as u64);
                }
            }
            _ => {}
        }
    }
    base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &out)
}

fn encode_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn first_error_string(v: &serde_json::Value) -> Option<String> {
    match v {
        serde_json::Value::String(s) if !s.is_empty() => Some(s.clone()),
        serde_json::Value::Array(a) => a.iter().find_map(first_error_string),
        serde_json::Value::Object(m) => m.values().find_map(first_error_string),
        _ => None,
    }
}

fn decode_rpc_error(method: &str, status: u16, body: &[u8]) -> BridgeError {
    // Error bodies are sparse jspb arrays like `[,[7,"message"]]`, so fill holes
    // before parsing and recursively pick the first string (the human message).
    let filled = decoder::fill_holes(body);
    let detail = serde_json::from_slice::<serde_json::Value>(&filled)
        .ok()
        .as_ref()
        .and_then(first_error_string)
        .unwrap_or_else(|| {
            let text = String::from_utf8_lossy(body);
            text[..text.len().min(300)].to_owned()
        });
    match status {
        401 => BridgeError::Auth(format!("AI Studio {method}: {detail}")),
        403 => BridgeError::Permission(format!("AI Studio {method}: {detail}")),
        429 => BridgeError::Quota(format!("AI Studio {method}: {detail}")),
        400 if detail
            .contains("input token count exceeds the maximum number of tokens allowed") =>
        {
            BridgeError::ContextLength(detail)
        }
        400 => BridgeError::InvalidRequest(format!("AI Studio {method}: {detail}")),
        503 | 502 => {
            BridgeError::Unavailable(format!("AI Studio {method}: HTTP {status}: {detail}"))
        }
        _ => BridgeError::Upstream(format!("AI Studio {method}: HTTP {status}: {detail}")),
    }
}
