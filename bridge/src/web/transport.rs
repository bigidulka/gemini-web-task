//! HTTP transport for the Gemini web app: a truly headless, no-browser client.
//!
//! Bootstrap: mint the AI Studio OAuthMultilogin session (non-DBSC cookies),
//! then follow the `gemini/app -> accounts/ServiceLogin -> gemini/accounts/SetOSID
//! -> gemini/app` redirect, absorbing Set-Cookie (OSID etc.), until `/app`
//! returns the signed-in shell with an SNlM0e token. Everything over HTTP/1.1
//! (Google rejects HTTP/2 from this network with PROTOCOL_ERROR).

use super::wc::{self, Channel, Thread, WcTurn};
use super::wire::{self, WebModel, WebReply, WebThread};
use crate::account::{firefox_user_agent, AccountStore, Session};
use crate::protocol::{BridgeError, Result};
use futures_util::StreamExt;
use serde_json::json;
use std::sync::atomic::{AtomicI64, Ordering};
use tracing::{debug, info};

/// Which generation transport to use. The StreamGenerate path is the stale one
/// (the web app moved on) but is kept for A/B until the WebChannel rollout is
/// verified on a live account.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Engine {
    StreamGenerate,
    WebChannel,
    /// Experimental fallback transport: `POST v1/conversations:streamGenerate?alt=sse`
    /// with a Fava JSON request body and SSE response events.
    StreamSse,
}

impl Engine {
    /// `webchannel` is the active Gemini web protocol (`v1/processSession`).
    /// Pass `GEMINI_BRIDGE_WEB_ENGINE=stream-generate` to opt back into the
    /// legacy `StreamGenerate` path for A/B debugging, or `stream-sse` for the
    /// experimental SSE fallback.
    pub fn from_env() -> Self {
        match std::env::var("GEMINI_BRIDGE_WEB_ENGINE")
            .unwrap_or_default()
            .to_ascii_lowercase()
            .as_str()
        {
            "stream-generate" | "stream_generate" | "legacy" => Self::StreamGenerate,
            "stream-sse" | "stream_sse" | "sse" => Self::StreamSse,
            _ => Self::WebChannel,
        }
    }
}

pub struct WebSession {
    client: reqwest::Client,
    /// Handed to the WebChannel transport, which signs each request itself
    /// (SAPISIDHASH is time-based and cannot be cached).
    session: std::sync::Arc<Session>,
    tokens: wire::PageTokens,
    cookie_header: String,
    gen_session_id: String,
    language: String,
    reqid: AtomicI64,
    engine: Engine,
    authuser: u32,
    pub email: String,
}

fn build_client() -> Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder()
        .user_agent(firefox_user_agent())
        .connect_timeout(std::time::Duration::from_secs(15))
        // Do not set a global client-wide request timeout here: WebChannel
        // long-polls can legitimately stream past 300s (bounded by `wc.rs`'s own
        // `PUSH_TIMEOUT`, `turn_watchdog` and `TURN_DEADLINE = 600s`). Non-WC
        // calls apply their own per-request timeouts.
        .redirect(reqwest::redirect::Policy::none())
        // The WebChannel long-poll is a live byte stream; automatic decompression
        // turns it into 1-byte reads and hides the wire framing. The batchexecute
        // replies are small enough to fetch uncompressed.
        .no_gzip()
        .no_brotli()
        .no_zstd()
        .no_deflate()
        .http1_only();
    if let Ok(raw) = std::env::var("GEMINI_BRIDGE_PROXY") {
        if !raw.trim().is_empty() {
            let proxy = reqwest::Proxy::all(raw.trim())
                .map_err(|_| BridgeError::Unavailable("invalid GEMINI_BRIDGE_PROXY URL".into()))?;
            builder = builder.proxy(proxy);
        }
    }
    builder
        .build()
        .map_err(|e| BridgeError::Unavailable(e.to_string()))
}

pub(super) const TASK_STOP_QUERY: &str = "2/JhL8GIbdRGuC0vQBPDR5QO8bf0j8tbEVB0TOzsiOOFU=";
pub(super) const TASK_QUERY: &str = "2/2hfyULn66F/X1EseCAlOE2513cWrKZV0b7ratjyt2Qk=";
impl WebSession {
    pub async fn bootstrap(profile: &str, account: Option<&str>) -> Result<Self> {
        let profile = profile.to_owned();
        let account = account.map(str::to_owned);
        let session = tokio::task::spawn_blocking(move || -> Result<Session> {
            let store = AccountStore::new(&profile, account.as_deref())?;
            store.session()
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("spawn_blocking: {e}")))??;

        Self::from_session(session).await
    }

    pub async fn from_session(mut session: Session) -> Result<Self> {
        let client = build_client()?;
        let (tokens, cookie_header) = sign_in(&client, &mut session).await?;
        info!(
            "Gemini web signed in: account={} build={} fsid={}",
            crate::account::masked(&session.email),
            tokens.build_label,
            if tokens.session_id.is_empty() {
                "-"
            } else {
                "set"
            }
        );
        let language = if tokens.language.is_empty() {
            "en".into()
        } else {
            tokens.language.clone()
        };
        let authuser = session.auth_user;
        Ok(Self {
            client,
            session: std::sync::Arc::new(session.clone()),
            tokens,
            cookie_header,
            gen_session_id: uuid::Uuid::new_v4().to_string().to_ascii_uppercase(),
            language,
            reqid: AtomicI64::new(rand::random::<u32>() as i64 % 90000 + 10000),
            engine: Engine::from_env(),
            authuser,
            email: session.email.clone(),
        })
    }

    pub fn engine(&self) -> Engine {
        self.engine
    }

    /// Cookies for the WebChannel host, signed `SAPISIDHASH` and the account's
    /// auth-user index. Only probes use these directly; the transports sign every
    /// request themselves.
    pub fn wc_credentials(&self) -> (String, String, u32) {
        (
            self.session
                .cookie_header("geminiweb-pa.clients6.google.com", "/"),
            self.session
                .sapisid_authorization("https://gemini.google.com"),
            self.authuser,
        )
    }

    pub fn build_label(&self) -> &str {
        &self.tokens.build_label
    }

    /// Fetch live Gemini Web Ultra quota (`GXU_FIVE_HOURLY`, `GXU_WEEKLY`,
    /// optional `OVERAGE_CREDITS`) for this account via `UsagePageQuery` with
    /// automatic `/usage` SSR fallback.
    pub async fn fetch_quota(
        &self,
        sig_cache: &super::quota::SignatureCache,
    ) -> Result<super::quota::AccountQuota> {
        super::quota::fetch_usage_info(&self.client, &self.cookie_header, sig_cache).await
    }

    /// WebChannel transport bound to this account's session.
    fn channel(&self) -> Channel {
        Channel::new(self.client.clone(), self.session.clone(), self.authuser)
            .with_server_bl(&self.tokens.build_label)
    }

    fn next_reqid(&self) -> i64 {
        self.reqid.fetch_add(100000, Ordering::SeqCst)
    }

    fn base_headers(&self, builder: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        builder
            .header("Origin", wire::GEMINI_ORIGIN)
            .header("Referer", format!("{}/", wire::GEMINI_ORIGIN))
            .header("X-Same-Domain", "1")
            .header("Accept", "*/*")
            .header("Accept-Language", "en-US,en;q=0.9")
            .header("Cookie", &self.cookie_header)
    }

    /// Read only the caller's custom connector list, never the surrounding
    /// settings or conversation preload. An absent list is not an empty list.
    pub async fn custom_mcp_servers(&self) -> Result<Vec<serde_json::Value>> {
        let response = self
            .client
            .get("https://gemini.google.com/customize/connectors")
            .header("Cookie", &self.cookie_header)
            .timeout(std::time::Duration::from_secs(30))
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|e| BridgeError::Upstream(format!("Task connectors: {:?}", e.status())))?;
        let html = response
            .text()
            .await
            .map_err(|_| BridgeError::Upstream("Task settings read".into()))?;
        for tag in html.split("data-bg3-relay-preload").skip(1) {
            let Some((_, rest)) = tag.split_once('>') else {
                continue;
            };
            let Some((body, _)) = rest.split_once("</script>") else {
                continue;
            };
            if !body.contains("listCustomMcpServers") {
                continue;
            }
            let Ok(preload) = serde_json::from_str::<serde_json::Value>(body) else {
                continue;
            };
            for event in preload["events"].as_array().into_iter().flatten() {
                // Relay streams an unfinished array. Read only the first whole object.
                let Some(chunk) = event["chunk"]
                    .as_str()
                    .and_then(|s| s.trim_start().strip_prefix('['))
                else {
                    continue;
                };
                let Some(Ok(mut data)) = serde_json::Deserializer::from_str(chunk)
                    .into_iter::<serde_json::Value>()
                    .next()
                else {
                    continue;
                };
                if let Some(serde_json::Value::Array(servers)) =
                    data.pointer_mut("/data/viewer/rpcs/listCustomMcpServers/servers")
                {
                    return Ok(std::mem::take(servers));
                }
            }
        }
        Err(BridgeError::Upstream("missing custom MCP catalog".into()))
    }

    /// Stop a running Gemini Task turn. Uses the persisted GraphQL stop
    /// mutation from the web UI (`graphqlSubscriptionChatTransportStopMutation`).
    pub async fn task_stop(&self, resume_token: &str) -> Result<(), BridgeError> {
        const ROOT: &str = "https://gemini.google.com/_/BardChatUi/graphql";
        use std::time::Duration;
        let xsrf = self
            .client
            .get(format!("{ROOT}/xsrfToken"))
            .header("Cookie", &self.cookie_header)
            .timeout(Duration::from_secs(20))
            .header("Accept", "text/plain")
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|e| BridgeError::Upstream(format!("Task stop XSRF: {:?}", e.status())))?
            .text()
            .await
            .map_err(|_| BridgeError::Upstream("Task stop XSRF read".into()))?;
        if xsrf.trim().is_empty() {
            return Err(BridgeError::Auth("missing Task XSRF".into()));
        }
        let response = self
            .client
            .post(format!(
                "{ROOT}/schemas/GEMINI_WEB_GRAPHQL/executeQuery"
            ))
            .header("Cookie", &self.cookie_header)
            .header("Origin", wire::GEMINI_ORIGIN)
            .header("Referer", wire::APP_URL)
            .header("Accept", "application/json")
            .header("X-Framework-XSRF-Token", xsrf.trim())
            .timeout(Duration::from_secs(15))
            .json(&json!({
                "querySignature": TASK_STOP_QUERY,
                "variables": {"input": {
                    "resumeToken": resume_token,
                    "partialResponseAlreadyPresented": true
                }}
            }))
            .send()
            .await
            .map_err(|e| BridgeError::Upstream(format!("Task stop: {e}")))?;
        if !response.status().is_success() {
            return Err(BridgeError::Upstream(format!(
                "Task stop: {:?}",
                response.status()
            )));
        }
        Ok(())
    }

    /// One HTTP subscription, as in the web client's app-core HTTP branch.
    /// No reconnect or retry. A timeout after submit has an unknown outcome.
    pub async fn task_subscription(
        &self,
        variables: serde_json::Value,
    ) -> Result<serde_json::Value> {
        let response = self.task_response(variables).await?;
        let body = response
            .text()
            .await
            .map_err(|_| BridgeError::Upstream("Task response read".into()))?;
        let data = body.trim_start().strip_prefix(")]}'").unwrap_or(&body);
        serde_json::from_str(data).map_err(|_| BridgeError::Upstream("Task response shape".into()))
    }

    pub async fn task_final(
        &self,
        variables: serde_json::Value,
    ) -> Result<(usize, serde_json::Value)> {
        let (count, event, ()) = self.task_fold(variables, (), |_, _| {}).await?;
        Ok((count, event))
    }

    /// Observe successful snapshots in order on the blocking reader. Return the
    /// accumulator so a resumed subscription can keep the same output position.
    pub async fn task_fold<T: Send + 'static>(
        &self,
        variables: serde_json::Value,
        mut state: T,
        observe: fn(&mut T, &serde_json::Value),
    ) -> Result<(usize, serde_json::Value, T)> {
        use futures_util::TryStreamExt;
        use tokio_util::io::{StreamReader, SyncIoBridge};
        let stream = self
            .task_response(variables)
            .await?
            .bytes_stream()
            .map_err(std::io::Error::other);
        let reader = SyncIoBridge::new(StreamReader::new(stream));
        tokio::task::spawn_blocking(move || {
            let (count, event) = task_result(std::io::BufReader::new(reader), &mut |g| {
                observe(&mut state, g)
            })?;
            Ok((count, event, state))
        })
        .await
        .map_err(|_| BridgeError::Upstream("Task response worker failed".into()))?
    }

    async fn task_response(&self, variables: serde_json::Value) -> Result<reqwest::Response> {
        const ROOT: &str = "https://gemini.google.com/_/BardChatUi/graphql";
        // Public Relay document id from graphqlSubscriptionChatTransport.
        use std::time::Duration;
        let xsrf = self
            .client
            .get(format!("{ROOT}/xsrfToken"))
            .header("Cookie", &self.cookie_header)
            .timeout(Duration::from_secs(20))
            .header("Accept", "text/plain")
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|e| BridgeError::Upstream(format!("Task XSRF: {:?}", e.status())))?
            .text()
            .await
            .map_err(|_| BridgeError::Upstream("Task XSRF read".into()))?;
        if xsrf.trim().is_empty() {
            return Err(BridgeError::Auth("missing Task XSRF".into()));
        }
        let mut post = self
            .client
            .post(format!(
                "{ROOT}/schemas/GEMINI_WEB_GRAPHQL/executeSubscription"
            ))
            .header("Cookie", &self.cookie_header)
            .header("Origin", wire::GEMINI_ORIGIN)
            .header("Referer", wire::APP_URL)
            .timeout(Duration::from_millis(
                std::env::var("GEMINI_TASK_TIMEOUT_MS")
                    .ok()
                    .and_then(|ms| ms.parse::<u64>().ok())
                    .filter(|&ms| (1..=7_200_000).contains(&ms))
                    .unwrap_or(600_000),
            ))
            .header("Accept", "application/json")
            .header("X-Framework-XSRF-Token", xsrf.trim());
        if let Some(header) = task_header(&variables, &self.gen_session_id, &self.tokens.build_label) {
            post = post.header("x-goog-ext-525001261-bin", header);
        }
        let response = post
            .json(&json!({"querySignature":TASK_QUERY,"variables":variables}))
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|e| BridgeError::Upstream(format!("Task subscription: {:?}", e.status())))?;
        Ok(response)
    }

    /// batchexecute GetUserStatus → (status_code, models).
    pub async fn user_status(&self) -> Result<(i64, Vec<WebModel>)> {
        let generic_header = serde_json::to_string(&json!([
            1,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            [4, 5, 6, 8],
            null,
            null,
            null,
            null,
            null,
            null,
            self.gen_session_id
        ]))
        .unwrap_or_default();
        let reqid = self.next_reqid().to_string();
        let params = [
            ("rpcids", wire::RPC_GET_USER_STATUS),
            ("source-path", "/app"),
            ("hl", self.language.as_str()),
            ("_reqid", reqid.as_str()),
            ("rt", "c"),
            ("bl", self.tokens.build_label.as_str()),
            ("f.sid", self.tokens.session_id.as_str()),
        ];
        let form = [
            ("at", self.tokens.access_token.as_str()),
            ("f.req", &wire::batch_freq(wire::RPC_GET_USER_STATUS, "[]")),
        ];
        let req = self
            .base_headers(self.client.post(wire::BATCH_EXECUTE_URL))
            .timeout(std::time::Duration::from_secs(30))
            .header(
                "Content-Type",
                "application/x-www-form-urlencoded;charset=utf-8",
            )
            .header(wire::MODEL_HEADER_KEY, generic_header)
            .header("x-goog-ext-73010989-jspb", "[0]")
            .query(&params)
            .form(&form);
        let resp = req
            .send()
            .await
            .map_err(|e| BridgeError::Upstream(format!("GetUserStatus: {e}")))?;
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| BridgeError::Upstream(format!("GetUserStatus read: {e}")))?;
        if !status.is_success() {
            return Err(BridgeError::Upstream(format!(
                "GetUserStatus HTTP {status}"
            )));
        }
        let mut scanner = wire::FrameScanner::new();
        let frames = scanner.feed(&text);
        let (code, models) = wire::parse_user_status(&frames);
        Ok((code.unwrap_or(0), models))
    }

    /// One generation turn, dispatched to the configured transport.
    pub async fn stream_generate(
        &self,
        prompt: &str,
        model: &WebModel,
        thinking_level: i64,
        temporary: bool,
        thread: Option<&WebThread>,
    ) -> Result<WebReply> {
        match self.engine {
            Engine::WebChannel => {
                self.webchannel_turn(prompt, model, thinking_level, thread, |_| true)
                    .await
            }
            Engine::StreamGenerate => {
                self.stream_generate_legacy(prompt, model, thinking_level, temporary, thread)
                    .await
            }
            Engine::StreamSse => {
                self.stream_generate_sse(prompt, model, thinking_level, temporary, None, |_| true)
                    .await
            }
        }
    }

    /// Experimental SSE turn (`v1/conversations:streamGenerate?alt=sse`).
    /// Sends a Fava JSON request and accumulates the SSE payload frames; no
    /// continuation is performed here (full history is replayed each turn).
    #[allow(clippy::too_many_arguments)]
    async fn stream_generate_sse<F>(
        &self,
        prompt: &str,
        model: &WebModel,
        thinking_level: i64,
        temporary: bool,
        cancel: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
        mut on_update: F,
    ) -> Result<WebReply>
    where
        F: FnMut(&WebReply) -> bool,
    {
        if model.model_hash.is_empty() {
            return Err(BridgeError::ModelNotFound(format!(
                "{} has no SSE model hash; add it to wire::WC_CATALOG",
                model.name
            )));
        }
        let api_key = std::env::var("GEMINI_BRIDGE_WC_API_KEY")
            .unwrap_or_else(|_| super::sse::DEFAULT_API_KEY.to_owned());
        let authorization = self
            .session
            .sapisid_authorization("https://gemini.google.com");
        let cookie = self
            .session
            .cookie_header("geminiweb-pa.clients6.google.com", "/");
        let client_turn_id = format!("client:chat:{}", uuid::Uuid::new_v4());
        let body = super::sse::build_fava_request(
            prompt,
            &self.language,
            model,
            thinking_level,
            &client_turn_id,
            temporary,
        );
        let model_header = super::sse::build_model_header(
            model,
            thinking_level,
            &self.gen_session_id,
            &self.tokens.build_label,
        );
        let request = self
            .client
            .post(super::sse::STREAM_SSE_URL)
            .timeout(std::time::Duration::from_secs(300))
            .header("Origin", wire::GEMINI_ORIGIN)
            .header("Referer", format!("{}/", wire::GEMINI_ORIGIN))
            .header("Accept", "text/event-stream")
            .header("Accept-Language", "en-US,en;q=0.9")
            .header("Content-Type", "application/json+protobuf")
            .header("X-WebChannel-Content-Type", "application/json+protobuf")
            .header("X-Goog-Api-Key", api_key)
            .header("Authorization", authorization)
            .header("X-Goog-AuthUser", self.authuser.to_string())
            .header("x-goog-ext-525001261-bin", model_header)
            .header("Cookie", cookie)
            .body(body);
        let response = tokio::time::timeout(std::time::Duration::from_secs(60), request.send())
            .await
            .map_err(|_| BridgeError::Upstream("sse stream: request timed out".into()))?
            .map_err(|e| BridgeError::Upstream(format!("sse stream: {e}")))?;
        let status = response.status();
        if status.as_u16() == 429 {
            return Err(BridgeError::Quota("sse stream: HTTP 429".into()));
        }
        if status.as_u16() == 401 || status.as_u16() == 403 {
            return Err(BridgeError::Auth(format!("sse stream: HTTP {status}")));
        }
        if !status.is_success() {
            let text = response.text().await.unwrap_or_default();
            let snippet = text.chars().take(200).collect::<String>();
            return Err(BridgeError::Upstream(format!(
                "sse stream: HTTP {status}: {snippet}"
            )));
        }

        let mut stream = response.bytes_stream();
        let mut parser = super::sse::SseParser::new();
        let mut reply = WebReply::default();
        let mut pending: Vec<u8> = Vec::new();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(600);
        let mut stopped_by_caller = false;
        'read: while tokio::time::Instant::now() < deadline {
            if cancel
                .as_deref()
                .is_some_and(|flag| flag.load(std::sync::atomic::Ordering::SeqCst))
            {
                return Err(BridgeError::Cancelled);
            }
            let next =
                tokio::time::timeout(std::time::Duration::from_secs(120), stream.next()).await;
            let chunk = match next {
                Err(_) => {
                    return Err(BridgeError::SilentTurn(
                        "sse stream idle for 120s without a frame".into(),
                    ))
                }
                Ok(None) => break,
                Ok(Some(Err(e))) => {
                    return Err(BridgeError::Upstream(format!("sse stream read: {e}")))
                }
                Ok(Some(Ok(chunk))) => chunk,
            };
            pending.extend_from_slice(&chunk);
            let valid = match std::str::from_utf8(&pending) {
                Ok(_) => pending.len(),
                Err(e) => e.valid_up_to(),
            };
            if valid == 0 {
                continue;
            }
            let text = std::str::from_utf8(&pending[..valid])
                .unwrap_or_default()
                .to_owned();
            pending.drain(..valid);
            for event in parser.feed(&text) {
                match event {
                    Ok(payload) => {
                        let finished = super::sse::apply_payload(&mut reply, &payload);
                        if !on_update(&reply) {
                            stopped_by_caller = true;
                            break 'read;
                        }
                        if finished {
                            break 'read;
                        }
                    }
                    Err(e) => {
                        return Err(BridgeError::Upstream(format!(
                            "sse stream: invalid event JSON: {e}"
                        )))
                    }
                }
            }
        }
        if !stopped_by_caller {
            for payload in parser.finish().into_iter().flatten() {
                let finished = super::sse::apply_payload(&mut reply, &payload);
                if !on_update(&reply) {
                    stopped_by_caller = true;
                    break;
                }
                if finished {
                    break;
                }
            }
        }
        debug!(
            "Gemini web sse done: text={} chars, thoughts={} chars, finished={}, complete={}",
            reply.text.len(),
            reply.thoughts.len(),
            reply.finished,
            stopped_by_caller
        );
        reply.finish(stopped_by_caller, "sse")?;
        Ok(reply)
    }

    /// One WebChannel turn (`processSession`). `on_update` sees the cumulative
    /// reply; returning `false` stops the read (stop sequence / token cap).
    async fn webchannel_turn<F>(
        &self,
        prompt: &str,
        model: &WebModel,
        thinking_level: i64,
        thread: Option<&WebThread>,
        on_update: F,
    ) -> Result<WebReply>
    where
        F: FnMut(&WebReply) -> bool,
    {
        self.webchannel_turn_with_cancel(prompt, model, thinking_level, thread, None, on_update)
            .await
    }

    /// WebChannel turn with an external cancel flag (dropped SSE consumer).
    #[allow(clippy::too_many_arguments)]
    async fn webchannel_turn_with_cancel<F>(
        &self,
        prompt: &str,
        model: &WebModel,
        thinking_level: i64,
        thread: Option<&WebThread>,
        cancel: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
        on_update: F,
    ) -> Result<WebReply>
    where
        F: FnMut(&WebReply) -> bool,
    {
        if model.model_hash.is_empty() {
            return Err(BridgeError::ModelNotFound(format!(
                "{} has no WebChannel routing hash; add it to wire::WC_CATALOG",
                model.name
            )));
        }
        let thread = thread.map(|t| Thread {
            conversation_id: t.cid.clone(),
            token: t.token.clone(),
            turns: t.turns,
        });
        let (attestation, salt) = wc::attestation_from_env();
        let turn = WcTurn {
            prompt,
            model,
            thinking_level,
            language: &self.language,
            thread: thread.as_ref(),
            attestation,
            salt,
        };
        self.channel().run(&turn, cancel, on_update).await
    }

    /// One generation turn on the legacy `StreamGenerate` path.
    async fn stream_generate_legacy(
        &self,
        prompt: &str,
        model: &WebModel,
        thinking_level: i64,
        temporary: bool,
        thread: Option<&WebThread>,
    ) -> Result<WebReply> {
        let triple = thread.map(|t| t.triple());
        let (inner, request_uuid) = wire::build_inner_request(
            prompt,
            &self.language,
            model.model_number,
            temporary,
            thinking_level,
            triple.as_ref(),
        );
        let freq = wire::stream_freq(&inner);
        let model_header = model.header_value(thinking_level, &self.gen_session_id);
        let ext_uuid = serde_json::to_string(&json!([request_uuid, 1])).unwrap_or_default();

        let reqid = self.next_reqid().to_string();
        let params = [
            ("hl", self.language.as_str()),
            ("_reqid", reqid.as_str()),
            ("rt", "c"),
            ("bl", self.tokens.build_label.as_str()),
            ("f.sid", self.tokens.session_id.as_str()),
        ];
        let form = [
            ("at", self.tokens.access_token.as_str()),
            ("f.req", freq.as_str()),
        ];
        let req = self
            .base_headers(self.client.post(wire::STREAM_GENERATE_URL))
            .timeout(std::time::Duration::from_secs(300))
            .header(
                "Content-Type",
                "application/x-www-form-urlencoded;charset=utf-8",
            )
            .header(wire::MODEL_HEADER_KEY, model_header)
            .header("x-goog-ext-525005358-jspb", ext_uuid)
            .header("x-goog-ext-73010989-jspb", "[0]")
            .header("x-goog-ext-73010990-jspb", "[0,0,0]")
            .query(&params)
            .form(&form);

        let resp = req
            .send()
            .await
            .map_err(|e| BridgeError::Upstream(format!("StreamGenerate: {e}")))?;
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| BridgeError::Upstream(format!("StreamGenerate read: {e}")))?;
        if status.as_u16() == 429 {
            return Err(BridgeError::Quota("StreamGenerate: HTTP 429".into()));
        }
        if !status.is_success() {
            let snippet = text.chars().take(200).collect::<String>();
            return Err(BridgeError::Upstream(format!(
                "StreamGenerate HTTP {status}: {snippet}"
            )));
        }

        let mut scanner = wire::FrameScanner::new();
        let frames = scanner.feed(&text);
        let mut reply = WebReply::default();
        for frame in &frames {
            reply.apply_frame(frame);
        }
        debug!(
            "Gemini web reply: text={} chars, thoughts={} chars, finished={}, err={:?}",
            reply.text.len(),
            reply.thoughts.len(),
            reply.finished,
            reply.error_code
        );
        if let Some(code) = reply.error_code {
            let msg = wire::error_message(code);
            return match code {
                1037 => Err(BridgeError::Quota(format!(
                    "Gemini web: {msg} (code {code})"
                ))),
                1060 => Err(BridgeError::Permission(format!("Gemini web: {msg}"))),
                _ => Err(BridgeError::Upstream(format!(
                    "Gemini web: {msg} (code {code})"
                ))),
            };
        }
        // A body that ends without the protocol's completion marker is a
        // truncated reply, not a finished one — never report it as `stop`.
        reply.finish(false, "StreamGenerate")?;
        Ok(reply)
    }

    /// Streaming variant of [`WebSession::stream_generate`]: reads the response
    /// body incrementally, feeds the frame scanner chunk-by-chunk, and invokes
    /// `on_update` with the cumulative `WebReply` after every batch of new
    /// frames (the web app sends cumulative snapshots, so callers diff against
    /// what they already emitted). `on_update` returns `false` to stop early
    /// (e.g. a stop sequence or `max_tokens` cap was reached), aborting the
    /// upstream read. The final cumulative reply is returned either way.
    pub async fn stream_generate_streaming<F>(
        &self,
        prompt: &str,
        model: &WebModel,
        thinking_level: i64,
        temporary: bool,
        thread: Option<&WebThread>,
        on_update: F,
    ) -> Result<WebReply>
    where
        F: FnMut(&WebReply) -> bool,
    {
        self.stream_generate_streaming_cancellable(
            prompt,
            model,
            thinking_level,
            temporary,
            thread,
            None,
            on_update,
        )
        .await
    }

    /// [`WebSession::stream_generate_streaming`] with a cancel flag the caller can
    /// trip when its consumer goes away (the WebChannel read loop checks it
    /// between chunks; the legacy path runs to its own end).
    #[allow(clippy::too_many_arguments)]
    pub async fn stream_generate_streaming_cancellable<F>(
        &self,
        prompt: &str,
        model: &WebModel,
        thinking_level: i64,
        temporary: bool,
        thread: Option<&WebThread>,
        cancel: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
        on_update: F,
    ) -> Result<WebReply>
    where
        F: FnMut(&WebReply) -> bool,
    {
        match self.engine {
            Engine::WebChannel => {
                self.webchannel_turn_with_cancel(
                    prompt,
                    model,
                    thinking_level,
                    thread,
                    cancel,
                    on_update,
                )
                .await
            }
            Engine::StreamGenerate => {
                self.stream_generate_streaming_legacy(
                    prompt,
                    model,
                    thinking_level,
                    temporary,
                    thread,
                    cancel,
                    on_update,
                )
                .await
            }
            Engine::StreamSse => {
                self.stream_generate_sse(
                    prompt,
                    model,
                    thinking_level,
                    temporary,
                    cancel,
                    on_update,
                )
                .await
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn stream_generate_streaming_legacy<F>(
        &self,
        prompt: &str,
        model: &WebModel,
        thinking_level: i64,
        temporary: bool,
        thread: Option<&WebThread>,
        cancel: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
        mut on_update: F,
    ) -> Result<WebReply>
    where
        F: FnMut(&WebReply) -> bool,
    {
        let triple = thread.map(|t| t.triple());
        let (inner, request_uuid) = wire::build_inner_request(
            prompt,
            &self.language,
            model.model_number,
            temporary,
            thinking_level,
            triple.as_ref(),
        );
        let freq = wire::stream_freq(&inner);
        let model_header = model.header_value(thinking_level, &self.gen_session_id);
        let ext_uuid = serde_json::to_string(&json!([request_uuid, 1])).unwrap_or_default();

        let reqid = self.next_reqid().to_string();
        let params = [
            ("hl", self.language.as_str()),
            ("_reqid", reqid.as_str()),
            ("rt", "c"),
            ("bl", self.tokens.build_label.as_str()),
            ("f.sid", self.tokens.session_id.as_str()),
        ];
        let form = [
            ("at", self.tokens.access_token.as_str()),
            ("f.req", freq.as_str()),
        ];
        let req = self
            .base_headers(self.client.post(wire::STREAM_GENERATE_URL))
            .timeout(std::time::Duration::from_secs(300))
            .header(
                "Content-Type",
                "application/x-www-form-urlencoded;charset=utf-8",
            )
            .header(wire::MODEL_HEADER_KEY, model_header)
            .header("x-goog-ext-525005358-jspb", ext_uuid)
            .header("x-goog-ext-73010989-jspb", "[0]")
            .header("x-goog-ext-73010990-jspb", "[0,0,0]")
            .query(&params)
            .form(&form);

        let resp = req
            .send()
            .await
            .map_err(|e| BridgeError::Upstream(format!("StreamGenerate: {e}")))?;
        let status = resp.status();
        if status.as_u16() == 429 {
            return Err(BridgeError::Quota("StreamGenerate: HTTP 429".into()));
        }
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            let snippet = text.chars().take(200).collect::<String>();
            return Err(BridgeError::Upstream(format!(
                "StreamGenerate HTTP {status}: {snippet}"
            )));
        }

        let mut scanner = wire::FrameScanner::new();
        let mut reply = WebReply::default();
        let mut pending: Vec<u8> = Vec::new();
        let mut stopped_by_caller = false;
        let mut stream = resp.bytes_stream();
        while let Some(chunk) = stream.next().await {
            if cancel
                .as_deref()
                .is_some_and(|flag| flag.load(Ordering::SeqCst))
            {
                return Err(BridgeError::Cancelled);
            }
            let chunk =
                chunk.map_err(|e| BridgeError::Upstream(format!("StreamGenerate read: {e}")))?;
            pending.extend_from_slice(&chunk);
            // Decode the longest valid UTF-8 prefix; a multi-byte char may be
            // split across network chunks, so keep the remainder for next time.
            let valid = match std::str::from_utf8(&pending) {
                Ok(_) => pending.len(),
                Err(e) => e.valid_up_to(),
            };
            if valid == 0 {
                continue;
            }
            let text = std::str::from_utf8(&pending[..valid])
                .unwrap_or_default()
                .to_owned();
            pending.drain(..valid);
            let frames = scanner.feed(&text);
            if frames.is_empty() {
                continue;
            }
            for frame in &frames {
                reply.apply_frame(frame);
            }
            if let Some(code) = reply.error_code {
                let msg = wire::error_message(code);
                return match code {
                    1037 => Err(BridgeError::Quota(format!(
                        "Gemini web: {msg} (code {code})"
                    ))),
                    1060 => Err(BridgeError::Permission(format!("Gemini web: {msg}"))),
                    _ => Err(BridgeError::Upstream(format!(
                        "Gemini web: {msg} (code {code})"
                    ))),
                };
            }
            if !on_update(&reply) {
                stopped_by_caller = true;
                break;
            }
        }
        debug!(
            "Gemini web stream done: text={} chars, thoughts={} chars, finished={}, complete={}",
            reply.text.len(),
            reply.thoughts.len(),
            reply.finished,
            stopped_by_caller
        );
        reply.finish(stopped_by_caller, "StreamGenerate")?;
        Ok(reply)
    }
}

/// Follow the sign-in redirect chain, absorbing Set-Cookie, until `/app` returns
/// the signed-in shell with an SNlM0e token.
async fn sign_in(
    client: &reqwest::Client,
    session: &mut Session,
) -> Result<(wire::PageTokens, String)> {
    let mut url = url::Url::parse(wire::APP_URL).unwrap();
    let mut body = String::new();
    let mut last_status = 0u16;

    for hop in 0..15 {
        let host = url.host_str().unwrap_or("").to_owned();
        let path = url.path().to_owned();
        let cookie = session.cookie_header(&host, &path);
        let resp = client
            .get(url.as_str())
            .timeout(std::time::Duration::from_secs(30))
            .header("User-Agent", firefox_user_agent())
            .header(
                "Accept",
                "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            )
            .header("Accept-Language", "en-US,en;q=0.9")
            .header("Sec-Fetch-Dest", "document")
            .header("Sec-Fetch-Mode", "navigate")
            .header(
                "Sec-Fetch-Site",
                if hop == 0 { "none" } else { "cross-site" },
            )
            .header("Sec-Fetch-User", "?1")
            .header("Upgrade-Insecure-Requests", "1")
            .header("Cookie", &cookie)
            .send()
            .await
            .map_err(|e| BridgeError::Auth(format!("sign-in GET {host}: {e}")))?;
        last_status = resp.status().as_u16();

        for v in resp.headers().get_all("set-cookie") {
            if let Ok(s) = v.to_str() {
                session.merge_set_cookie(&host, s);
            }
        }

        if (300..400).contains(&last_status) {
            let loc = resp
                .headers()
                .get("location")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_owned();
            debug!("sign-in hop{hop}: {host}{path} -> {last_status}");
            if loc.is_empty() {
                break;
            }
            url = url
                .join(&loc)
                .map_err(|e| BridgeError::Auth(format!("bad redirect {loc}: {e}")))?;
            continue;
        }
        body = resp
            .text()
            .await
            .map_err(|e| BridgeError::Auth(format!("read {host}: {e}")))?;
        break;
    }

    let tokens = wire::parse_page_tokens(&body);
    if tokens.access_token.is_empty() {
        return Err(BridgeError::Auth(format!(
            "Gemini web sign-in did not yield an SNlM0e token (last HTTP {last_status}); the account may not be signed in to the Chrome profile"
        )));
    }
    let cookie_header = session.cookie_header("gemini.google.com", "/");
    Ok((tokens, cookie_header))
}

pub(super) fn task_header(variables:&serde_json::Value, session:&str, build:&str)->Option<String>{
        let req = &variables["input"]["request"];
        // The subscription falls back to Hydrogen if only the GraphQL fields are set.
        // A resume carries only the handle and must not override its model.
        if let Some(model) = wire::wc_catalog()
            .iter()
            .find(|m| req["requestedModeId"] == m.model_hash)
        {
            let level = match req["requestedThinkingLevel"].as_str() {
                Some("THINKING_LEVEL_EXTENDED") => 2,
                Some("THINKING_LEVEL_DEEP_THINK") => 3,
                Some("THINKING_LEVEL_MEDIUM") => 4,
                _ => 1,
            };
            let header = super::sse::build_model_header(
                model,
                level,
                session,
                build,
            );
            return Some(header);
        }
    None
}

// Relay sends an array of cumulative snapshots. Keeping all of them makes
// memory quadratic in answer length. Keep one snapshot, or the first error.
pub(super) fn task_result(
    mut reader: impl std::io::BufRead,
    observe: &mut dyn FnMut(&serde_json::Value),
) -> Result<(usize, serde_json::Value)> {
    use serde::de::{Deserializer, SeqAccess, Visitor};
    use serde_json::Value;
    struct Last<'a>(&'a mut dyn FnMut(&Value));
    impl<'de> Visitor<'de> for Last<'_> {
        type Value = (usize, Value);
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("Task events")
        }
        fn visit_seq<A: SeqAccess<'de>>(
            self,
            mut events: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let mut selected = Value::Null;
            let mut failed = false;
            let mut count = 0;
            while let Some(event) = events.next_element::<Value>()? {
                count += 1;
                let g = &event["data"]["generate"];
                if !failed {
                    failed = event["errors"].as_array().is_some_and(|v| !v.is_empty())
                        || !g["error"].is_null();
                    if !failed && g.is_object() {
                        (self.0)(g);
                    }
                    if failed || g.is_object() {
                        selected = event;
                    }
                }
            }
            Ok((count, selected))
        }
    }
    let invalid = || BridgeError::Upstream("Task response shape or interrupted read".into());
    while reader
        .fill_buf()
        .map_err(|_| invalid())?
        .first()
        .is_some_and(u8::is_ascii_whitespace)
    {
        reader.consume(1);
    }
    if reader.fill_buf().map_err(|_| invalid())?.first() == Some(&b')') {
        let mut prefix = [0; 4];
        reader.read_exact(&mut prefix).map_err(|_| invalid())?;
        if &prefix != b")]}'" {
            return Err(invalid());
        }
    }
    let mut de = serde_json::Deserializer::from_reader(reader);
    let response = de.deserialize_seq(Last(observe)).map_err(|_| invalid())?;
    de.end().map_err(|_| invalid())?;
    Ok(response)
}

#[test]
fn task_snapshots_preserve_errors_or_last_generation() {
    let prefix = b" )]}'\n[{\"data\":{\"generate\":{\"phase\":\"START\"}}},";
    let tail = br#"{"data":{"generate":{"phase":"COMPLETED"}}},{}]"#;
    let mut phases = Vec::new();
    let (n, event) = task_result([prefix.as_slice(), tail].concat().as_slice(), &mut |g| {
        phases.push(g["phase"].clone())
    })
    .unwrap();
    assert_eq!(phases, ["START", "COMPLETED"]);
    phases.clear();
    assert_eq!(n, 3);
    assert_eq!(event["data"]["generate"]["phase"], "COMPLETED");
    let (_, event) = task_result(
        [prefix.as_slice(), br#"{"errors":[{}]},"#, tail]
            .concat()
            .as_slice(),
        &mut |g| phases.push(g["phase"].clone()),
    )
    .unwrap();
    assert_eq!(phases, ["START"]);
    assert!(event["errors"].is_array());
    assert!(task_result(prefix.as_slice(), &mut |_| {}).is_err());
}
