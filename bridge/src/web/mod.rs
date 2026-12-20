//! Gemini web app (`gemini.google.com`) backend: a truly headless, no-browser
//! OpenAI-compatible client. It reuses the AI Studio OAuthMultilogin session
//! (non-DBSC cookies), lifts it to a signed-in Gemini-web session by following
//! the ServiceLogin/SetOSID redirect, and speaks the web app's generation
//! transports (WebChannel `v1/processSession` by default; legacy
//! `StreamGenerate` is kept only for A/B). Tool calls, JSON mode, `stop` and
//! `max_tokens` are emulated on text (the web app has no native tools).

pub mod chat;
pub mod proto;
pub mod quota;
pub mod sse;
pub mod task;
pub mod transport;
pub mod wc;
pub mod wire;

use crate::protocol::{
    BridgeError, Continuation, Effort, GeneratedImage, Message, Part, Reply, Request,
    ResponseFormat, Result, Usage,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, RwLock};
use tracing::info;
use transport::WebSession;
use wire::{WebModel, WebReply, WebThread};

/// Largest prompt the web app accepts (chars); above it, context_length_exceeded.
/// 900,000 chars ≈ 225,000 estimated tokens (`chars / 4`). The advertised
/// `context_length` is capped at the empirically safe web-prefill budget
/// (~280 KB ≈ 110k tokens estimated by clients): above ~250–300 KB of history
/// Google Web starts stalling with `silent_turn` / `stock failure`, so clients
/// like `pi` must compact well before the hard 900K char wall.
const MAX_PROMPT_CHARS: usize = 900_000;
const ADVERTISED_CONTEXT_TOKENS: i64 = 110_000;
const ADVERTISED_MAX_OUTPUT_TOKENS: i64 = 65_536;

/// How many times one HTTP request may invisibly relay a `[[CONTINUE]]`
/// pause marker on the same live WebChannel thread before surfacing the reply.
const MAX_CONTINUE_RELAYS: u32 = 3;
const CONTINUE_RELAY_PROMPT: &str =
    "## USER\nContinue immediately: execute the next required ```tool_call block(s) until the task is fully finished and verified.";

fn reply_web_thread(reply: &WebReply) -> Option<WebThread> {
    if reply.cid.is_empty() {
        return None;
    }
    Some(WebThread {
        cid: reply.cid.clone(),
        rid: reply.rid.clone(),
        rcid: reply.rcid.clone(),
        token: reply.token.clone(),
        turns: reply.turns,
    })
}

/// How long an idle temporary-chat thread stays reusable before we assume the
/// web app has dropped it and fall back to resending the whole history.
const CONVO_TTL: Duration = Duration::from_secs(30 * 60);
/// Most conversation threads to track at once (oldest evicted first).
const CONVO_CAP: usize = 256;

/// A live Gemini-web conversation thread we can continue via its cid/rid/rcid,
/// keyed by the fingerprint of the conversation it currently holds.
struct ConvoState {
    cid: String,
    rid: String,
    rcid: String,
    /// WebChannel continuation token of the same thread.
    token: String,
    turns: u32,
    model: String,
    last: Instant,
}

/// Fingerprint the conversation (system + active tools + messages) so a
/// follow-up whose prefix matches can reuse the stored thread. Intra-process
/// stable (`DefaultHasher` has fixed keys); the cache is in-memory, so
/// cross-run stability is moot.
///
/// Assistant `tool_call` entries are hashed by canonical `(name, arguments)`
/// rather than `id`, and assistant text is trimmed so harmless client-side
/// formatting or id regeneration never causes false cache misses, while any
/// change to `system`, declared `tools`, `parallel_tool_calls`, or history
/// safely falls back to `FULL_FLATTEN`.
pub(crate) fn convo_fp(
    system: &str,
    tools: &[crate::protocol::FunctionDecl],
    parallel_tool_calls: bool,
    messages: &[Message],
) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    system.hash(&mut h);
    0xFAu8.hash(&mut h);
    parallel_tool_calls.hash(&mut h);
    for t in tools {
        0xFBu8.hash(&mut h);
        t.name.hash(&mut h);
        t.description.hash(&mut h);
        if let Some(p) = &t.parameters {
            crate::protocol::canonical_json(p).hash(&mut h);
        }
    }
    for m in messages {
        0xFDu8.hash(&mut h);
        m.role.hash(&mut h);
        for p in &m.parts {
            0xFEu8.hash(&mut h);
            let text = if m.role == "assistant" {
                p.text.trim()
            } else {
                p.text.as_str()
            };
            text.hash(&mut h);
            if let Some(c) = &p.call {
                let (cname, cargs) = crate::protocol::canonical_call(c);
                cname.hash(&mut h);
                cargs.hash(&mut h);
            }
            if let Some(r) = &p.result {
                r.name.hash(&mut h);
                r.content.hash(&mut h);
            }
        }
    }
    h.finish()
}

/// Stable identity of a conversation for account affinity: the system prompt plus
/// the first user turn. Every follow-up of the same chat hashes to the same key,
/// so the pool keeps serving it and its live thread from the same account. (The
/// thread itself is cached per account under the exact-history [`convo_fp`], so
/// this key only decides routing; it never carries a conversation id across
/// accounts.)
pub fn conversation_key(system: &str, messages: &[Message]) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    system.hash(&mut h);
    0xF1u8.hash(&mut h);
    if let Some(first) = messages.iter().find(|m| m.role == "user") {
        for part in &first.parts {
            part.text.hash(&mut h);
        }
    }
    h.finish()
}

/// Drop expired threads, then cap the cache by evicting the oldest.
fn prune_convos(cache: &mut HashMap<u64, ConvoState>) {
    let now = Instant::now();
    cache.retain(|_, s| now.duration_since(s.last) <= CONVO_TTL);
    if cache.len() > CONVO_CAP {
        let mut ages: Vec<(u64, Instant)> = cache.iter().map(|(k, s)| (*k, s.last)).collect();
        ages.sort_by_key(|(_, t)| *t);
        for (k, _) in ages.into_iter().take(cache.len() - CONVO_CAP) {
            cache.remove(&k);
        }
    }
}

/// One streamed update emitted by [`WebClient::generate_stream`], mapped to an
/// OpenAI SSE chunk by the HTTP layer.
pub enum StreamItem {
    /// A one-time Task decision. Never emit a permission card as answer text.
    Confirmation(task::Confirmation),
    /// A reasoning (thinking) text delta.
    Reasoning(String),
    /// A visible content text delta (already `clean_reply`-ed).
    Text(String),
    /// Parsed tool calls (emitted right before `Done` when tools are active).
    ToolCalls(Vec<crate::protocol::ToolCall>),
    /// Terminal: the generation finished cleanly.
    Done { finish_reason: String, usage: Usage },
    /// Terminal: the generation failed.
    Err(BridgeError),
}

/// Earliest cut point (byte index) for a stop sequence or the `max_tokens` char
/// budget in the cumulative cleaned text, with the finish reason it implies.
#[cfg(test)]
fn stream_cut(
    text: &str,
    stop: &[String],
    max_chars: Option<usize>,
) -> (Option<usize>, Option<String>) {
    chat::cut_point(text, stop, max_chars)
}

/// Caller-facing aliases → the account's own web model names (bidirectional).
fn alias_models(name: &str) -> &'static [&'static str] {
    match name {
        "gemini-4-neon" => &["gemini-neon"],
        "gemini-neon" => &["gemini-4-neon"],
        "gemini-4-carbon" => &["gemini-carbon"],
        "gemini-carbon" => &["gemini-4-carbon"],
        "gemini-helium" => &["gemini-4-helium", "gemini-4-hydrogen", "gemini-hydrogen", "gemini-auto"],
        "gemini-4-helium" => &["gemini-helium", "gemini-4-hydrogen", "gemini-hydrogen", "gemini-auto"],
        "gemini-hydrogen" => &["gemini-helium", "gemini-4-hydrogen", "gemini-auto"],
        "gemini-4-hydrogen" => &["gemini-helium", "gemini-hydrogen", "gemini-auto"],
        "gemini-auto" => &["gemini-helium", "gemini-4-hydrogen", "gemini-hydrogen"],
        _ => &[],
    }
}

/// Headless, no-browser client for the Gemini web app. Mirrors `StudioClient`'s
/// public shape (`bootstrap` / `resolve_model` / `generate`).
pub struct WebClient {
    session: Arc<WebSession>,
    models: Arc<RwLock<Vec<WebModel>>>,
    status: i64,
    /// Live temporary-chat threads, keyed by conversation fingerprint, so a
    /// text-only follow-up resends only the new turn instead of the whole history.
    convos: Arc<Mutex<HashMap<u64, ConvoState>>>,
}

impl Clone for WebClient {
    fn clone(&self) -> Self {
        Self {
            session: self.session.clone(),
            models: self.models.clone(),
            status: self.status,
            convos: self.convos.clone(),
        }
    }
}

impl WebClient {
    pub async fn bootstrap(profile: &str, account: Option<&str>) -> Result<Self> {
        let session = WebSession::bootstrap(profile, account).await?;
        let (status, mut models) = session.user_status().await?;
        // The app's own model list is authoritative when present; the static
        // WebChannel catalog fills in the generation-path routing keys (and the
        // model names when `otAQ7b` no longer returns them at all).
        wire::merge_wc_catalog(&mut models);
        info!(
            "Gemini web ready: status={} ({}), {} models: {}",
            status,
            wire::account_status(status),
            models.len(),
            models
                .iter()
                .map(|m| m.name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        );
        // A signed-in session returns the model list; the status code at [14] is
        // not populated in every build, so treat "models present and no explicit
        // bad code" as healthy rather than hard-failing on an unparsed 0.
        if models.is_empty() || matches!(status, 1016 | 1021 | 1033 | 1040 | 1060) {
            return Err(BridgeError::Auth(format!(
                "Gemini web not usable: status {status} ({}), {} models",
                wire::account_status(status),
                models.len()
            )));
        }
        Ok(Self {
            session: Arc::new(session),
            models: Arc::new(RwLock::new(models)),
            status,
            convos: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Shared signed-in web session, used by the Task transport.
    pub(crate) fn session(&self) -> Arc<WebSession> {
        self.session.clone()
    }

    /// Send the web UI's stop mutation for one running Task turn.
    pub(crate) async fn stop_task(&self, resume_token: &str) -> Result<(), BridgeError> {
        self.session.task_stop(resume_token).await
    }

    /// Fetch live Gemini Web Ultra quota (`GXU_FIVE_HOURLY` / `GXU_WEEKLY`) for
    /// this signed-in account.
    pub async fn fetch_quota(
        &self,
        sig_cache: &quota::SignatureCache,
    ) -> Result<quota::AccountQuota> {
        self.session.fetch_quota(sig_cache).await
    }

    /// Whether the selected transport can continue an existing upstream thread.
    /// The experimental SSE engine currently replays full history every turn.
    fn supports_thread_continuation(&self) -> bool {
        self.session.engine() != transport::Engine::StreamSse
    }

    /// If this request is a follow-up (plain text or `TOOL RESULT`) whose parent
    /// conversation we still hold a live web thread for, return
    /// `(delta_prompt, WebThread)` to continue it; otherwise `None` (caller
    /// resends the full history).
    fn plan_continuation(&self, req: &Request, model_name: &str) -> Option<(String, WebThread)> {
        if !self.supports_thread_continuation()
            || !matches!(req.response_format, ResponseFormat::Text)
        {
            return None;
        }
        let last_assistant = req.messages.iter().rposition(|m| m.role == "assistant")?;
        let new = &req.messages[last_assistant + 1..];
        if new.is_empty() {
            return None;
        }
        // Only follow-up user/tool-result messages after the last assistant turn.
        let valid_tail = new
            .iter()
            .all(|m| m.role == "user" && m.parts.iter().all(|p| p.call.is_none()));
        if !valid_tail {
            return None;
        }
        let active_tools: &[crate::protocol::FunctionDecl] =
            if matches!(req.tool_choice, crate::protocol::ToolChoice::None) {
                &[]
            } else {
                &req.tools
            };
        let fp = convo_fp(
            &req.system,
            active_tools,
            req.parallel_tool_calls,
            &req.messages[..=last_assistant],
        );
        let mut cache = self.convos.lock().unwrap();
        prune_convos(&mut cache);
        let state = cache.get_mut(&fp)?;
        if state.model != model_name || state.last.elapsed() > CONVO_TTL {
            return None;
        }
        // WebChannel continuation requires BOTH `cid` and `token`: without the
        // opaque token, field 72 is omitted and Google treats the request as a
        // brand-new chat that has zero memory of turn 1!
        if self.session.engine() == transport::Engine::WebChannel && state.token.is_empty() {
            return None;
        }
        let delta = chat::build_delta_prompt(req, new);
        if delta.is_empty() || delta.len() > MAX_PROMPT_CHARS {
            return None;
        }
        state.last = Instant::now();
        let thread = WebThread {
            cid: state.cid.clone(),
            rid: state.rid.clone(),
            rcid: state.rcid.clone(),
            token: state.token.clone(),
            turns: state.turns,
        };
        Some((delta, thread))
    }

    /// Record the web thread that now holds `content` + `calls` as its last
    /// assistant turn, keyed by the full conversation fingerprint, so the next
    /// user or `TOOL RESULT` turn can continue it. No-op for JSON mode or when
    /// no cid was returned.
    fn remember_convo(
        &self,
        req: &Request,
        model_name: &str,
        content: &str,
        calls: &[crate::protocol::ToolCall],
        reply: &WebReply,
    ) {
        if reply.cid.is_empty()
            || !self.supports_thread_continuation()
            || (self.session.engine() == transport::Engine::WebChannel && reply.token.is_empty())
            || !matches!(req.response_format, ResponseFormat::Text)
        {
            return;
        }
        let mut parts = Vec::new();
        if !content.trim().is_empty() {
            parts.push(Part {
                text: content.to_owned(),
                ..Default::default()
            });
        }
        for c in calls {
            parts.push(Part {
                call: Some(c.clone()),
                ..Default::default()
            });
        }
        if parts.is_empty() {
            return;
        }
        let mut all = req.messages.clone();
        all.push(Message {
            role: "assistant".into(),
            parts,
        });
        let active_tools: &[crate::protocol::FunctionDecl] =
            if matches!(req.tool_choice, crate::protocol::ToolChoice::None) {
                &[]
            } else {
                &req.tools
            };
        let fp = convo_fp(&req.system, active_tools, req.parallel_tool_calls, &all);
        let mut cache = self.convos.lock().unwrap();
        prune_convos(&mut cache);
        cache.insert(
            fp,
            ConvoState {
                cid: reply.cid.clone(),
                rid: reply.rid.clone(),
                rcid: reply.rcid.clone(),
                token: reply.token.clone(),
                turns: reply.turns,
                model: model_name.to_owned(),
                last: Instant::now(),
            },
        );
    }

    pub async fn models(&self) -> Vec<WebModel> {
        self.models.read().await.clone()
    }

    pub fn status(&self) -> i64 {
        self.status
    }

    pub async fn resolve_model(&self, raw: &str) -> Result<(WebModel, Option<Effort>)> {
        let (base, effort) = Effort::from_model(raw);
        let models = self.models.read().await;
        if let Some(m) = models.iter().find(|m| m.matches(&base)) {
            return Ok((m.clone(), effort));
        }
        // Callers may use either short (`gemini-neon`, `gemini-carbon`, `gemini-hydrogen`)
        // or catalog (`gemini-4-neon`, `gemini-4-carbon`, `gemini-auto`) names.
        for aliased in alias_models(&base) {
            if let Some(m) = models.iter().find(|m| m.matches(aliased)) {
                return Ok((m.clone(), effort));
            }
        }
        Err(BridgeError::ModelNotFound(raw.to_owned()))
    }

    pub async fn generate(&self, req: &Request) -> Result<Reply> {
        let (model, _) = self.resolve_model(&req.model).await?;
        let level = chat::effort_to_level(req.effort);
        let thinking = wire::thinking_wire(level);

        let full = chat::build_compact_prompt(req);
        if full.len() > MAX_PROMPT_CHARS {
            return Err(BridgeError::ContextLength(format!(
                "prompt is too long: {} chars > {} maximum (context_length_exceeded)",
                full.len(),
                MAX_PROMPT_CHARS
            )));
        }
        let ptok = chat::prompt_tokens(&full);

        // Reuse a live temporary-chat thread for a text-only follow-up: send only
        // the new turn with its cid/rid/rcid. On a stale/rejected thread, fall
        // back to resending the full history as a fresh chat.
        let mut reply = match self.plan_continuation(req, &model.name) {
            Some((delta, thread)) => {
                info!(
                    "Gemini web: reusing thread, sending {} chars (full history {})",
                    delta.len(),
                    full.len()
                );
                match self
                    .session
                    .stream_generate(&delta, &model, thinking, true, Some(&thread))
                    .await
                {
                    Ok(r) => r,
                    Err(e) => {
                        info!("Gemini web: continuation failed ({e}); resending full history");
                        self.session
                            .stream_generate(&full, &model, thinking, true, None)
                            .await?
                    }
                }
            }
            None => {
                self.session
                    .stream_generate(&full, &model, thinking, true, None)
                    .await?
            }
        };
        let active_tools: &[crate::protocol::FunctionDecl] =
            if matches!(req.tool_choice, crate::protocol::ToolChoice::None) {
                &[]
            } else {
                &req.tools
            };
        // Invisible continuation relay: if the model emitted `[[CONTINUE]]` OR
        // hallucinated a fake tool-call limit pause ("лимит вызовов инструментов
        // исчерпан") with zero tool calls, immediately resume on the same live
        // WebChannel thread.
        if !active_tools.is_empty() {
            for relay in 0..MAX_CONTINUE_RELAYS {
                let cleaned_check = chat::clean_reply(&reply.text);
                let (_, parsed_calls) = chat::parse_reply(&cleaned_check, active_tools);
                let should_relay = parsed_calls.is_empty()
                    && (chat::is_continue_marker(&cleaned_check)
                        || chat::is_fake_tool_limit_stop(&cleaned_check));
                if !should_relay {
                    break;
                }
                let Some(next_thread) = reply_web_thread(&reply).filter(|t| {
                    self.supports_thread_continuation()
                        && (self.session.engine() != transport::Engine::WebChannel
                            || !t.token.is_empty())
                }) else {
                    break;
                };
                crate::metrics::inc_fake_limit_relay();
                info!(
                    relay = relay + 1,
                    "Gemini web: relaying fake-limit/continue pause on live thread"
                );
                reply = self
                    .session
                    .stream_generate(
                        CONTINUE_RELAY_PROMPT,
                        &model,
                        thinking,
                        true,
                        Some(&next_thread),
                    )
                    .await?;
            }
        }
        if reply.text.trim().is_empty() && reply.thoughts.trim().is_empty() {
            return Err(BridgeError::Upstream(
                "Gemini web returned an empty reply".into(),
            ));
        }

        let cleaned = chat::clean_reply(&reply.text);
        if chat::is_safety_refusal(&cleaned) {
            crate::metrics::inc_safety_refusal();
            tracing::warn!(
                event = "safety_refusal",
                "Gemini web returned a canned safety refusal"
            );
            return Err(BridgeError::ModelFailed(
                "Gemini web refused the request (safety/content filter)".into(),
            ));
        }
        if chat::is_stock_failure(&cleaned) {
            // The model failed and the app's canned apology is not an answer:
            // surface it as a retryable upstream error so the pool can rerun it.
            crate::metrics::inc_stock_failure();
            return Err(BridgeError::ModelFailed(
                "Gemini web answered with its stock failure line".into(),
            ));
        }
        let mut cleaned_for_parse = chat::strip_leading_stock_failure(&cleaned).to_owned();
        let (mut content, mut calls) = chat::parse_reply(&cleaned_for_parse, active_tools);
        let mut output = reply.text.clone();

        // One correction round for an unusable tool call.
        let mut corrected = false;
        if let Some(problem) = chat::call_problem(&calls, active_tools, &req.tool_choice) {
            let cprompt = chat::correction_prompt(&full, &output, &problem);
            if cprompt.len() <= MAX_PROMPT_CHARS {
                info!("Gemini web: asking again ({problem})");
                let second = self
                    .session
                    .stream_generate(&cprompt, &model, thinking, true, None)
                    .await?;
                let (_c2, calls2) =
                    chat::parse_reply(&chat::clean_reply(&second.text), active_tools);
                if !calls2.is_empty()
                    && chat::call_problem(&calls2, active_tools, &req.tool_choice).is_none()
                {
                    content = chat::prose_before_first_call(&cleaned_for_parse);
                    calls = calls2;
                    output.push_str(&second.text);
                    corrected = true;
                }
            }
        }
        let _ = &mut cleaned_for_parse;

        // JSON mode (only when no tool call won).
        let want_json = !matches!(req.response_format, ResponseFormat::Text);
        if want_json && calls.is_empty() {
            let schema = match &req.response_format {
                ResponseFormat::JsonSchema(s) => s.get("schema").or(Some(s)),
                _ => None,
            };
            let (jtext, problem) = chat::parse_json_reply(&cleaned, schema);
            if problem.is_none() {
                content = jtext;
            } else if let Some(problem) = problem {
                let cprompt = chat::correction_prompt(&full, &output, &problem);
                if cprompt.len() <= MAX_PROMPT_CHARS {
                    info!("Gemini web: asking again for JSON ({problem})");
                    if let Ok(second) = self
                        .session
                        .stream_generate(&cprompt, &model, thinking, true, None)
                        .await
                    {
                        let (j2, p2) =
                            chat::parse_json_reply(&chat::clean_reply(&second.text), schema);
                        if p2.is_none() {
                            content = j2;
                            output.push_str(&second.text);
                        }
                    }
                }
            }
        }

        // stop / max_tokens on plain text.
        let mut length_capped = false;
        if !want_json {
            let max_chars = req.max_tokens.map(|t| (t * 4) as usize);
            let (cut, reason) = chat::cut_reply(&content, &req.stop, max_chars);
            content = cut;
            length_capped = reason.as_deref() == Some("length");
        }

        if !req.parallel_tool_calls && calls.len() > 1 {
            calls.truncate(1);
        }

        // Remember this thread so the next user or TOOL RESULT follow-up can
        // continue it (skip if a correction round ran on a separate fresh chat).
        if !corrected {
            self.remember_convo(req, &model.name, &content, &calls, &reply);
        }

        let reasoning = reply.thoughts.clone();
        let reasoning_tokens = if reasoning.is_empty() {
            None
        } else {
            Some(chat::prompt_tokens(&reasoning))
        };
        let (pt, ct) = chat::usage(ptok, &output);
        let finish_reason = if length_capped { "max_tokens" } else { "stop" }.to_owned();

        let images = reply
            .images
            .iter()
            .map(|i| GeneratedImage {
                url: i.url.clone(),
                alt: i.alt.clone(),
                image_id: i.image_id.clone(),
                cid: reply.cid.clone(),
                rid: reply.rid.clone(),
                rcid: reply.rcid.clone(),
                kind: i.kind.clone(),
                bytes: None,
                mime: None,
            })
            .collect::<Vec<_>>();

        let continuation = if reply.cid.is_empty() {
            None
        } else {
            Some(Continuation {
                cid: reply.cid.clone(),
                rid: reply.rid.clone(),
                rcid: reply.rcid.clone(),
                token: reply.token.clone(),
                turns: reply.turns,
            })
        };

        Ok(Reply {
            text: content,
            reasoning,
            calls,
            usage: Usage {
                prompt_tokens: pt,
                completion_tokens: ct,
                total_tokens: pt + ct,
                cached_tokens: None,
                reasoning_tokens,
            },
            finish_reason,
            images,
            continuation,
        })
    }

    /// True token-by-token streaming for the plain-text path (no tools, no JSON
    /// mode). Spawns a task that drives one `StreamGenerate` turn and forwards
    /// reasoning/content deltas as they arrive, returning a receiver the HTTP
    /// layer turns into Server-Sent Events. Tool/JSON requests keep using the
    /// buffered [`WebClient::generate`] (the caller decides which path to take).
    pub fn generate_stream(&self, req: Request) -> mpsc::UnboundedReceiver<StreamItem> {
        self.generate_stream_cancellable(req, None)
    }

    /// [`WebClient::generate_stream`] with a cancel flag: trip it when the SSE
    /// consumer disconnects so the upstream turn is torn down instead of running
    /// to completion for nobody.
    pub fn generate_stream_cancellable(
        &self,
        req: Request,
        cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> mpsc::UnboundedReceiver<StreamItem> {
        let (tx, rx) = mpsc::unbounded_channel();
        let me = self.clone();
        tokio::spawn(async move {
            if let Err(e) = me.run_stream(&req, &tx, cancel).await {
                let _ = tx.send(StreamItem::Err(e));
            }
        });
        rx
    }

    async fn run_stream(
        &self,
        req: &Request,
        tx: &mpsc::UnboundedSender<StreamItem>,
        cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> Result<()> {
        let (model, _) = self.resolve_model(&req.model).await?;
        let level = chat::effort_to_level(req.effort);
        let initial_thinking = wire::thinking_wire(level);
        let fallback_thinking = if level == "high" {
            wire::thinking_wire("medium")
        } else {
            initial_thinking
        };

        let full = chat::build_compact_prompt(req);
        if full.len() > MAX_PROMPT_CHARS {
            return Err(BridgeError::ContextLength(format!(
                "prompt is too long: {} chars > {} maximum (context_length_exceeded)",
                full.len(),
                MAX_PROMPT_CHARS
            )));
        }
        let ptok = chat::prompt_tokens(&full);
        let max_chars = req.max_tokens.map(|t| (t * 4) as usize);
        let stop = req.stop.clone();
        let active_tools: Vec<crate::protocol::FunctionDecl> =
            if matches!(req.tool_choice, crate::protocol::ToolChoice::None) {
                Vec::new()
            } else {
                req.tools.clone()
            };

        // Streaming state, initialized per attempt in the loop below.
        let mut splitter;
        let mut reasoned_len; // bytes of thoughts already sent

        // Reuse a live thread for a text-only follow-up (send only the new turn);
        // if the thread is stale and nothing has streamed yet, retry once with the
        // full history as a fresh chat.
        let planned = self.plan_continuation(req, &model.name);
        if let Some((delta, _)) = &planned {
            info!(
                "Gemini web: reusing thread, streaming {} chars (full history {})",
                delta.len(),
                full.len()
            );
        }
        let mut cont_attempt: Option<(String, WebThread)> = planned;
        let mut fresh_prompt_override: Option<String> = None;
        let mut relays: u32 = 0;
        let mut stock_retries: u32 = 0;
        let mut salvaged = false;
        let mut thinking = initial_thinking;
        let reply = loop {
            let (send_prompt, cont): (&str, Option<&WebThread>) = match cont_attempt.as_ref() {
                Some((delta, c)) => (delta.as_str(), Some(c)),
                None => (
                    fresh_prompt_override.as_deref().unwrap_or(full.as_str()),
                    None,
                ),
            };
            // Arm the invisible fake-limit guard on EVERY tools-enabled turn
            // (including the very first user message, where models like
            // gemini-4-hydrogen can hallucinate "лимит вызовов инструментов
            // в текущей сессии исчерпан (0 remaining)" before doing any work).
            let arm_limit_guard = !active_tools.is_empty() && relays < MAX_CONTINUE_RELAYS;
            splitter = chat::StreamToolSplitter::new(active_tools.clone(), stop.clone(), max_chars)
                .with_limit_head_guard(arm_limit_guard);
            reasoned_len = 0;
            let mut latest_snapshot = WebReply::default();
            let res = self
                .session
                .stream_generate_streaming_cancellable(
                    send_prompt,
                    &model,
                    thinking,
                    true,
                    cont,
                    cancel.clone(),
                    |r| {
                        latest_snapshot.text.clone_from(&r.text);
                        latest_snapshot.thoughts.clone_from(&r.thoughts);
                        latest_snapshot.cid.clone_from(&r.cid);
                        latest_snapshot.token.clone_from(&r.token);
                        // Reasoning delta — thoughts are cumulative and monotonic.
                        if r.thoughts.len() > reasoned_len
                            && r.thoughts.is_char_boundary(reasoned_len)
                        {
                            let delta = r.thoughts[reasoned_len..].to_owned();
                            reasoned_len = r.thoughts.len();
                            if !delta.is_empty() {
                                let _ = tx.send(StreamItem::Reasoning(delta));
                            }
                        }
                        // Content delta — incremental via `StreamToolSplitter`, which
                        // streams safe plain text immediately and withholds only a short
                        // tail when a ` ```tool_call\n ` fence, `[[CONTINUE]]` marker,
                        // fake tool-limit opening, or stop sequence could be opening.
                        let cleaned_raw = chat::clean_reply(&r.text);
                        let cleaned = chat::strip_leading_stock_failure(&cleaned_raw);
                        let (delta, keep_going) = splitter.push(cleaned);
                        if let Some(d) = delta {
                            if !d.is_empty() {
                                let _ = tx.send(StreamItem::Text(d));
                            }
                        }
                        keep_going
                    },
                )
                .await;
            match res {
                Ok(r) => {
                    // Stock failure line ("Something went wrong" / "Произошла ошибка")
                    // sometimes arrives AFTER reasoning chunks have already been sent
                    // (which already opened HTTP 200 SSE so `openai.rs` cannot retry).
                    // Retry transparently on a fresh compacted chat, stepping down
                    // `high` -> `medium` so heavy contexts don't hit the same internal
                    // Google Web deadline twice.
                    let cleaned_check = chat::clean_reply(&r.text);
                    if chat::is_stock_failure(&cleaned_check)
                        && splitter.emitted().is_empty()
                        && reasoned_len > 0
                        && stock_retries < 1
                    {
                        crate::metrics::inc_stock_failure();
                        stock_retries += 1;
                        if thinking != fallback_thinking {
                            thinking = fallback_thinking;
                        }
                        info!(
                            attempt = stock_retries,
                            compact_chars = full.len(),
                            "Gemini web: stock failure line after reasoning started; retrying invisibly with compacted history (medium fallback)"
                        );
                        cont_attempt = None;
                        continue;
                    }
                    // Invisible in-stream continuation relay: nothing was emitted to
                    // the SSE consumer yet (StreamToolSplitter held the prefix), so if
                    // the model emitted `[[CONTINUE]]` OR started a fake tool-limit
                    // apology ("лимит tool-вызовов исчерпан"), we seamlessly resume
                    // inside the SAME open SSE stream with zero leaked bytes!
                    let (_, parsed_calls) = chat::parse_reply(&cleaned_check, &active_tools);
                    let is_fake_pause = !active_tools.is_empty()
                        && splitter.emitted().is_empty()
                        && parsed_calls.is_empty()
                        && relays < MAX_CONTINUE_RELAYS
                        && (chat::is_continue_marker(&cleaned_check)
                            || chat::is_fake_tool_limit_stop(&cleaned_check));
                    if is_fake_pause {
                        relays += 1;
                        crate::metrics::inc_fake_limit_relay();
                        if let Some(next_thread) = reply_web_thread(&r).filter(|t| {
                            self.supports_thread_continuation()
                                && (self.session.engine() != transport::Engine::WebChannel
                                    || !t.token.is_empty())
                        }) {
                            info!(
                                relay = relays,
                                "Gemini web: invisible in-stream relay on live thread (fake-limit/continue intercepted)"
                            );
                            cont_attempt = Some((CONTINUE_RELAY_PROMPT.to_owned(), next_thread));
                            continue;
                        }
                        // Early-cut fake-limit stops before the trailing continuation
                        // token arrived: retry cleanly with full history + relay nudge.
                        let mut fresh = full.clone();
                        fresh.push_str("\n\n");
                        fresh.push_str(CONTINUE_RELAY_PROMPT);
                        if fresh.len() <= MAX_PROMPT_CHARS {
                            info!(
                                relay = relays,
                                "Gemini web: invisible in-stream relay via fresh history (cut fake-limit early)"
                            );
                            cont_attempt = None;
                            fresh_prompt_override = Some(fresh);
                            continue;
                        }
                    }
                    break r;
                }
                Err(e)
                    if cont_attempt.is_some()
                        && splitter.emitted().is_empty()
                        && reasoned_len == 0
                        && relays == 0 =>
                {
                    if thinking != fallback_thinking && full.len() > 80_000 {
                        thinking = fallback_thinking;
                    }
                    info!(
                        compact_chars = full.len(),
                        "Gemini web: continuation failed ({e}); streaming compacted history"
                    );
                    cont_attempt = None;
                    continue;
                }
                Err(e)
                    if !active_tools.is_empty()
                        && matches!(e, BridgeError::Upstream(_))
                        && !latest_snapshot.text.is_empty() =>
                {
                    // Mid-turn truncation salvage: if the model emitted multiple huge
                    // ` ```tool_call ` blocks (e.g. 50–90KB across several files) and
                    // Google's WebChannel stalled/truncated inside a later block,
                    // salvage every ALREADY-COMPLETED, valid `tool_call` block instead
                    // of failing the whole turn! The client executes the salvaged calls
                    // and the model naturally writes the remaining file(s) next turn.
                    let cleaned_snap = chat::clean_reply(&latest_snapshot.text);
                    let (_, salvaged_calls) = chat::parse_reply(&cleaned_snap, &active_tools);
                    if !salvaged_calls.is_empty() {
                        info!(
                            salvaged_calls = salvaged_calls.len(),
                            bytes = latest_snapshot.text.len(),
                            error = %e,
                            "Gemini web: salvaging completed tool_call(s) from truncated upstream stream"
                        );
                        salvaged = true;
                        break latest_snapshot;
                    }
                    return Err(e);
                }
                Err(e) => return Err(e),
            }
        };

        // Finalize thoughts (if any arrived in the final frame).
        if reply.thoughts.len() > reasoned_len && reply.thoughts.is_char_boundary(reasoned_len) {
            let delta = reply.thoughts[reasoned_len..].to_owned();
            reasoned_len = reply.thoughts.len();
            if !delta.is_empty() {
                let _ = tx.send(StreamItem::Reasoning(delta));
            }
        }

        // Flush any tail held back on the final frame.
        let final_text_raw = chat::clean_reply(&reply.text);
        if chat::is_safety_refusal(&final_text_raw) {
            crate::metrics::inc_safety_refusal();
            tracing::warn!(
                event = "safety_refusal",
                "Gemini web returned a canned safety refusal"
            );
            return Err(BridgeError::ModelFailed(
                "Gemini web refused the request (safety/content filter)".into(),
            ));
        }
        if chat::is_stock_failure(&final_text_raw) {
            // Nothing was forwarded (the prefix guard held it back), so this turn
            // becomes a retryable error before the caller sees an "answer".
            crate::metrics::inc_stock_failure();
            return Err(BridgeError::ModelFailed(
                "Gemini web answered with its stock failure line".into(),
            ));
        }
        let final_text = chat::strip_leading_stock_failure(&final_text_raw);

        let mut finalized = splitter.finalize(final_text, req.parallel_tool_calls);
        let mut output_for_usage = reply.text.clone();

        // One correction round if tool calls are missing required args or
        // violated `tool_choice: required | named(...)`.
        let mut corrected = false;
        if !active_tools.is_empty() && splitter.done_reason().is_none() {
            if let Some(problem) =
                chat::call_problem(&finalized.calls, &active_tools, &req.tool_choice)
            {
                let cprompt = chat::correction_prompt(&full, &reply.text, &problem);
                if cprompt.len() <= MAX_PROMPT_CHARS {
                    info!("Gemini web: asking again ({problem})");
                    if let Ok(second) = self
                        .session
                        .stream_generate_streaming_cancellable(
                            &cprompt,
                            &model,
                            thinking,
                            true,
                            None,
                            cancel.clone(),
                            |_| true,
                        )
                        .await
                    {
                        let (_c2, mut calls2) =
                            chat::parse_reply(&chat::clean_reply(&second.text), &active_tools);
                        if !req.parallel_tool_calls && calls2.len() > 1 {
                            calls2.truncate(1);
                        }
                        if !calls2.is_empty()
                            && chat::call_problem(&calls2, &active_tools, &req.tool_choice)
                                .is_none()
                        {
                            finalized.calls = calls2;
                            finalized.trailing_text.clear();
                            output_for_usage.push_str(&second.text);
                            corrected = true;
                        }
                    }
                }
            }
        }

        if !finalized.trailing_text.is_empty() {
            let _ = tx.send(StreamItem::Text(finalized.trailing_text.clone()));
        }
        if !finalized.calls.is_empty() {
            let _ = tx.send(StreamItem::ToolCalls(finalized.calls.clone()));
        }

        let emitted_all = splitter.emitted().to_owned();
        if emitted_all.trim().is_empty() && finalized.calls.is_empty() && reasoned_len == 0 {
            return Err(BridgeError::Upstream(
                "Gemini web returned an empty reply".into(),
            ));
        }

        // Remember this thread so the next user or TOOL RESULT follow-up can
        // continue it (skip if a correction round ran or if this turn was salvaged
        // from a mid-stream truncation without a final continuation token).
        if !corrected && !salvaged {
            self.remember_convo(req, &model.name, &emitted_all, &finalized.calls, &reply);
        }

        let (pt, ct) = chat::usage(ptok, &output_for_usage);
        let reasoning_tokens = if reasoned_len == 0 {
            None
        } else {
            Some(chat::prompt_tokens(&reply.thoughts))
        };
        let finish_reason = finalized.finish_reason.unwrap_or_else(|| "stop".to_owned());
        let _ = tx.send(StreamItem::Done {
            finish_reason,
            usage: Usage {
                prompt_tokens: pt,
                completion_tokens: ct,
                total_tokens: pt + ct,
                cached_tokens: None,
                reasoning_tokens,
            },
        });
        Ok(())
    }

    /// OpenAI model objects for `/v1/models`.
    pub async fn model_objects(&self, only: &[String]) -> Vec<serde_json::Value> {
        use serde_json::json;
        self.models
            .read()
            .await
            .iter()
            .filter(|m| only.is_empty() || only.iter().any(|id| id == &m.name || id == &m.model_id))
            .map(|m| {
                json!({
                    "id": m.name,
                    "object": "model",
                    "created": 1700000000i64,
                    "owned_by": "google",
                    "name": m.display_name,
                    "description": m.description,
                    "context_length": ADVERTISED_CONTEXT_TOKENS,
                    "max_tokens": ADVERTISED_MAX_OUTPUT_TOKENS,
                    "root": m.name,
                    "parent": null,
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn user(text: &str) -> Message {
        Message {
            role: "user".into(),
            parts: vec![Part {
                text: text.into(),
                ..Default::default()
            }],
        }
    }

    fn assistant(text: &str) -> Message {
        Message {
            role: "assistant".into(),
            parts: vec![Part {
                text: text.into(),
                ..Default::default()
            }],
        }
    }

    #[test]
    fn conversation_key_is_stable_across_turns() {
        // The affinity key must not move when the history grows, or a follow-up
        // would leave the account that owns the live thread.
        let system = "You are terse.";
        let first = conversation_key(system, &[user("hi")]);
        let second = conversation_key(system, &[user("hi"), assistant("hello"), user("more")]);
        assert_eq!(first, second);
        assert_ne!(first, conversation_key(system, &[user("other")]));
        assert_ne!(first, conversation_key("Another system", &[user("hi")]));
        // No user turn at all: still deterministic, never panics.
        assert_eq!(
            conversation_key(system, &[assistant("x")]),
            conversation_key(system, &[assistant("y")])
        );
    }

    #[test]
    fn stream_cut_counts_unicode_chars_consistently_with_cut_reply() {
        // 6 Cyrillic chars = 12 UTF-8 bytes. A 4-char budget must cut at char 4
        // (8 bytes), matching `chat::cut_reply`, not at byte 4 (2 chars).
        let text = "привет";
        let (cut, reason) = stream_cut(text, &[], Some(4));
        assert_eq!(reason.as_deref(), Some("max_tokens"));
        let cut = cut.expect("must cut at 4 chars");
        assert_eq!(&text[..cut], "прив");
        assert_eq!(chat::cut_reply(text, &[], Some(4)).0, "прив");

        // Stop sequence earlier than max_chars wins.
        let (cut, reason) = stream_cut("привет STOP мир", &["STOP".into()], Some(12));
        assert_eq!(reason.as_deref(), Some("stop"));
        assert_eq!(&"привет STOP мир"[..cut.unwrap()], "привет ");
    }

    #[test]
    fn advertised_context_stays_safely_below_hard_prompt_char_limit() {
        // `pi` uses estimated `chars / 4` tokens to decide when to compact.
        // Keep ~10-15% headroom under `MAX_PROMPT_CHARS / 4` so compaction fires
        // before the bridge rejects a request with 400 context_length_exceeded.
        let hard_est_tokens = (MAX_PROMPT_CHARS / 4) as i64;
        assert!(ADVERTISED_CONTEXT_TOKENS <= hard_est_tokens * 9 / 10);
        assert_eq!(ADVERTISED_CONTEXT_TOKENS, 110_000);
        assert_eq!(ADVERTISED_MAX_OUTPUT_TOKENS, 65_536);
    }

    #[test]
    fn convo_fp_matches_tool_calls_across_regenerated_ids_and_invalidates_on_tool_change() {
        let tool_read = crate::protocol::FunctionDecl {
            name: "read".into(),
            description: "Read file".into(),
            parameters: Some(serde_json::json!({"type": "object"})),
        };
        let tool_bash = crate::protocol::FunctionDecl {
            name: "bash".into(),
            description: "Run cmd".into(),
            parameters: Some(serde_json::json!({"type": "object"})),
        };
        let asst_1 = Message {
            role: "assistant".into(),
            parts: vec![Part {
                call: Some(crate::protocol::ToolCall {
                    id: "call_aaa".into(),
                    name: "read".into(),
                    arguments: r#"{"b":2,"a":1}"#.into(),
                    thought_signature: None,
                }),
                ..Default::default()
            }],
        };
        let asst_2 = Message {
            role: "assistant".into(),
            parts: vec![Part {
                call: Some(crate::protocol::ToolCall {
                    id: "call_zzz".into(),
                    name: "read".into(),
                    arguments: r#"{"a": 1, "b": 2}"#.into(),
                    thought_signature: None,
                }),
                ..Default::default()
            }],
        };
        let fp1 = convo_fp(
            "sys",
            std::slice::from_ref(&tool_read),
            true,
            &[user("go"), asst_1.clone()],
        );
        let fp2 = convo_fp(
            "sys",
            std::slice::from_ref(&tool_read),
            true,
            &[user("go"), asst_2],
        );
        assert_eq!(
            fp1, fp2,
            "regenerated call ids or whitespace in JSON args must still hit continuation"
        );
        // Changing declared tools or parallel_tool_calls must invalidate cache.
        let fp_more_tools = convo_fp(
            "sys",
            &[tool_read.clone(), tool_bash],
            true,
            &[user("go"), asst_1.clone()],
        );
        assert_ne!(fp1, fp_more_tools);
        let fp_no_parallel = convo_fp("sys", &[tool_read], false, &[user("go"), asst_1]);
        assert_ne!(fp1, fp_no_parallel);
    }

    #[test]
    fn build_delta_prompt_renders_tool_results_with_resolved_names() {
        let req = Request {
            backend: crate::protocol::Backend::Web,
            model: "gemini-4-neon".into(),
            effort: None,
            system: "sys".into(),
            messages: vec![
                user("check cargo"),
                Message {
                    role: "assistant".into(),
                    parts: vec![Part {
                        call: Some(crate::protocol::ToolCall {
                            id: "call_1".into(),
                            name: "read".into(),
                            arguments: r#"{"path":"Cargo.toml"}"#.into(),
                            thought_signature: None,
                        }),
                        ..Default::default()
                    }],
                },
                Message {
                    role: "user".into(),
                    parts: vec![Part {
                        result: Some(crate::protocol::ToolResult {
                            call_id: "call_1".into(),
                            name: String::new(),
                            content: "version = 0.1.0".into(),
                        }),
                        ..Default::default()
                    }],
                },
            ],
            tools: vec![crate::protocol::FunctionDecl {
                name: "read".into(),
                description: String::new(),
                parameters: None,
            }],
            tool_choice: crate::protocol::ToolChoice::Auto,
            parallel_tool_calls: true,
            response_format: ResponseFormat::Text,
            stop: vec![],
            max_tokens: None,
            stream: true,
            conversation_key: None,
        };
        let delta = chat::build_delta_prompt(&req, &req.messages[2..]);
        assert!(delta.starts_with("## TOOL RESULT (read, call_1)\nversion = 0.1.0"));
        assert!(delta.contains("[[CONTINUE]]"));
    }

    #[test]
    fn alias_models_maps_short_and_catalog_names_bidirectionally() {
        assert!(alias_models("gemini-neon").contains(&"gemini-4-neon"));
        assert!(alias_models("gemini-carbon").contains(&"gemini-4-carbon"));
        assert!(alias_models("gemini-helium").contains(&"gemini-auto"));
        assert!(alias_models("gemini-hydrogen").contains(&"gemini-auto"));
        assert!(alias_models("gemini-4-hydrogen").contains(&"gemini-auto"));
        assert!(alias_models("gemini-4-neon").contains(&"gemini-neon"));
        assert!(alias_models("gemini-4-carbon").contains(&"gemini-carbon"));
    }
}
