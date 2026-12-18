//! Gemini web **WebChannel** transport (`geminiweb-pa.clients6.google.com/v1/processSession`).
//!
//! The web app stopped using `StreamGenerate` + `f.req` JSON for generation and
//! now speaks Google's binary WebChannel protocol:
//!
//! ```text
//! POST processSession?VER=8&authuser=N&RID=<rid>&CVER=22
//!      &X-HTTP-Session-Id=<client session>&$httpHeaders=Authorization:SAPISIDHASH%20<ts>_<hash>
//!      body: count=0                                  → 51\n[[0,["c","<SID>","",8,15,30000]]]
//! GET  processSession?gsessionid=<gs>&VER=8&authuser=N&RID=rpc&SID=<SID>
//!      long-poll, frames are `<byte_len>\n<json>`
//! POST processSession?...&RID=<rid> body: count=1&ofs=0&req0___data__=<b64 protobuf>   (metadata)
//! POST processSession?...&RID=<rid> body: count=1&ofs=1&req0___data__=<b64 protobuf>   (prompt)
//! POST processSession?...&RID=<rid> body: count=1&ofs=2&req0___data__=<b64 protobuf>   (ack/finalize)
//! ```
//!
//! Protobuf layout (confirmed against a live capture of this account on
//! 2026-12-12; the model hash lives in the envelope, not in a request header):
//!
//! ```text
//! outer:  1 { 1 { 1: 1, 2: <model_hash>, 3: <lang>, 4: <req_uuid> }
//!            2: 0
//!            8 { 5 { 1 { <core>, 4: 1 } } } }
//!
//! core:   1 { 1: <prompt bytes>, 2: 0, 4: <image attachments>, 7: 0 }  ← prompt container
//!         2 { 1: <language> }
//!         4: <botguard attestation, "!"-prefixed base64>              (optional here)
//!         5: <botguard salt, 32 hex>
//!         7 { 1: 0 }, 8: 1, 11: 1, 12: 0
//!         18 { 1 { 1: <turn index> } }, 19: 0, 28: 1
//!         31: packed capabilities [4, 27, 28, 16, 19, 12]             (this build)
//!         42 { 1: 1 }, 50: 0, 54: 0
//!         60: <req_uuid>, 62: "", 68: 0, 69: 2
//!         72 { 1: <conversation id>, 8: <continuation token> }        (continuation only)
//!         80: <model id>, 81: <thinking level>
//!         92: 1, 97: <0 new | 1 continuation>, 99: 1
//!
//! prompt: 2 { 1: 1, 9 { 1: <prompt text> } }
//! ack:    4 { 1: 1 }
//! ```
//!
//! Downstream, each long-poll frame is `[[seq, [<base64 protobuf>, ...]]]`; the
//! reply text is cumulative at `2.7.1.4.4.5.2.1`, the conversation id at
//! `2.7.1.4.4.2.1` and the continuation token at `2.7.1.4.4.26` (all three
//! confirmed on live `4 Neon` streams, 2026-12-12). Errors arrive as
//! `{"error":{"code":429,...}}` control frames.
//!
//! **End of turn** is the continuation-token frame: this build never sends a
//! `["close"]` payload and leaves the HTTP body open (it closes ~60s later when
//! the channel idles out), so waiting for EOF would turn every reply into a
//! timeout. A body that ends *without* the token frame is a truncated turn and is
//! reported as an error, never as a clean `stop`.
//!
//! Note: the upstream intermittently accepts a turn and then produces no frames
//! at all (the same silent stall the web UI shows as an endless spinner). A body
//! that yields only `noop`/`CgA=` framing is that stall, not progress, so a first
//! frame watchdog (`GEMINI_BRIDGE_WC_FIRST_FRAME_SECS`, default 18 s) aborts it as
//! `BridgeError::SilentTurn` — logged as `event="silent_turn"`, retried by the
//! pool (another account if one is free, the same account when it is the only
//! live one) and never reported as an empty `finish_reason: "stop"`. Measured
//! 2026-12-12 over 4 turns per variant: 3/4 answered on a NL account over the NL
//! line, 3/4 on a US Ultra account through a US static-ISP proxy, and 3/4 / 2/4
//! when the prompt push waits for the channel's first frame / `CgA=` "ready" frame
//! instead of a fixed 500 ms. Pacing is not the variable; the stall is upstream,
//! not the client, the account or the route.
//!
//! Newer UI cohorts (e.g. a fresh US profile on Chrome 156) no longer call
//! `processSession` at all: they use `GET/POST v1/executeGraphqlStream` with the
//! same WebChannel framing but JSON payloads
//! (`{"start":{"subscriptionId","persistedQueryId","operationName","variablesJson"}}`),
//! `VER=1`, the header block in a body field called `headers` instead of the
//! `$httpHeaders` query parameter, and two extra tunneled headers:
//! `X-Server-Token` (BotGuard attestation, ~1.3 KB) and `x-gemini-mendel-flags`
//! (~1.2 KB). `processSession` still answers for those accounts (verified), so
//! this module keeps the protobuf path; those two headers can be supplied via
//! [`extra_headers`] and the attestation via `GEMINI_BRIDGE_WC_ATTESTATION` /
//! `GEMINI_BRIDGE_WC_SALT` when a cohort needs them. The full wire contract of the
//! new cohort — handshake body, `ofs` payload shapes, header roles, frame types,
//! completion markers — is recorded in `docs/wc-execute-graphql-stream.md`.

use super::proto::{self, Writer};
use super::wire::{WebModel, WebReply};
use crate::account::Session;
use crate::protocol::{BridgeError, Result};
use base64::Engine as _;
use futures_util::StreamExt;
use serde_json::Value as Json;
use std::io::Write as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{debug, warn};

pub const PROCESS_SESSION_URL: &str = "https://geminiweb-pa.clients6.google.com/v1/processSession";
/// The newer UI cohort's generation endpoint. This client does not speak it; the
/// wire contract is recorded in `docs/wc-execute-graphql-stream.md` so the switch
/// can be made deliberately instead of reverse-engineered again.
pub const EXECUTE_GRAPHQL_STREAM_PATH: &str = "/v1/executeGraphqlStream";
/// Public web client key used by `gemini.google.com` (shipped in the page itself,
/// not a user credential). Overridable for A/B runs.
pub const DEFAULT_API_KEY: &str = "AIzaSyAPW83vB9zFQqfpMup_cMJdELqDQkWvTho";
/// `X-Goog-Ext-525001261` capability list observed in this build's `processSession`.
const CAPABILITIES: [u64; 6] = [4, 27, 28, 16, 19, 12];
/// How long a single upstream POST may take.
const PUSH_TIMEOUT: Duration = Duration::from_secs(30);
/// First-frame watchdog: how long the server may sit on an accepted turn without
/// any actual model output (text, thoughts, continuation token, or close) before
/// we call it the known silent stall and retry.
/// Note: on `high` thinking with a large prompt/context (200K–300K chars),
/// Google's prefill + initial silent thinking can take 40–110s before the first
/// thought summary frame arrives, whereas a dead spinner stays silent forever.
/// Giving `high` 135s avoids falsely killing slow-prefill turns and burning
/// 2–3× redundant retries; `GEMINI_BRIDGE_WC_FIRST_FRAME_SECS` overrides all.
const FIRST_FRAME_LOW: Duration = Duration::from_secs(30);
const FIRST_FRAME_MEDIUM: Duration = Duration::from_secs(75);
const FIRST_FRAME_HIGH: Duration = Duration::from_secs(135);
const FIRST_FRAME_CARBON: Duration = Duration::from_secs(135);
/// Continuation turns on an existing WebChannel thread should answer quickly
/// (no cold prefill); if a continuation sits silent for 65s, it's a dead
/// server-side thread, so fail fast into fresh compacted history instead of
/// burning 135s waiting on a zombie thread.
const FIRST_FRAME_CONT_CAP: Duration = Duration::from_secs(65);
#[cfg(test)]
const FIRST_FRAME_TIMEOUT: Duration = FIRST_FRAME_LOW;
/// Bytes-silence budget on the long-poll before we call the stream interrupted.
const READ_IDLE_TIMEOUT: Duration = Duration::from_secs(120);
/// Hard cap for one turn, including the model's thinking time.
const TURN_DEADLINE: Duration = Duration::from_secs(600);
/// Pacing between the metadata push and the prompt push (the app uses ~0.5s).
const PUSH_PACING: Duration = Duration::from_millis(500);
/// Hard upper bound for a single WebChannel frame length prefix (guards against
/// corrupt headers allocating unbounded memory).
const MAX_FRAME_BYTES: usize = 32 * 1024 * 1024;

/// One continuation of a web conversation: the app's id plus its opaque token.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Thread {
    pub conversation_id: String,
    pub token: String,
    pub turns: u32,
}

/// What the caller asks the channel to send.
pub struct WcTurn<'a> {
    pub prompt: &'a str,
    pub model: &'a WebModel,
    pub thinking_level: i64,
    pub language: &'a str,
    pub thread: Option<&'a Thread>,
    /// Botguard attestation, when one was harvested for this request.
    pub attestation: Option<String>,
    pub salt: Option<String>,
}

/// Build the `ofs=0` metadata payload (see the module docs for the layout).
pub fn build_metadata(turn: &WcTurn<'_>, request_id: &str) -> Vec<u8> {
    let mut prompt_container = Writer::new();
    // Text goes in the `ofs=1` message, exactly like the app: this stays empty.
    prompt_container.bytes(1, b"").varint(2, 0).varint(7, 0);

    let mut inner = Writer::new();
    inner.message(1, &prompt_container);
    let mut lang = Writer::new();
    lang.string(1, turn.language);
    inner.message(2, &lang);
    if let Some(attestation) = &turn.attestation {
        inner.string(4, attestation);
    }
    if let Some(salt) = &turn.salt {
        inner.string(5, salt);
    }
    let mut flag7 = Writer::new();
    flag7.varint(1, 1); // capture: `3a 02 08 01`, not the `08 00` the docs show
    inner
        .message(7, &flag7)
        .varint(8, 1)
        .varint(11, 1)
        .varint(12, 0);

    let thread = turn
        .thread
        .filter(|t| t.turns > 0 && !t.conversation_id.is_empty());
    let turn_index = thread.map(|t| u64::from(t.turns)).unwrap_or(0);
    let mut turn_field = Writer::new();
    turn_field.varint(1, turn_index);
    let mut turn_box = Writer::new();
    turn_box.message(1, &turn_field);
    inner.message(18, &turn_box).varint(19, 0).varint(28, 1);
    inner.packed_varints(31, &CAPABILITIES);

    let mut flag42 = Writer::new();
    flag42.varint(1, 1);
    inner.message(42, &flag42).varint(50, 0).varint(54, 0);
    // No field 68: this build's capture jumps 62 → 69.
    inner.string(60, request_id).bytes(62, b"").varint(69, 2);

    if let Some(thread) = thread {
        if !thread.token.is_empty() {
            let mut cont = Writer::new();
            cont.string(1, &thread.conversation_id)
                .string(8, &thread.token);
            inner.message(72, &cont);
        }
    }

    inner
        .varint(80, model_id_override().unwrap_or(turn.model.wc_id))
        .varint(81, u64::try_from(turn.thinking_level).unwrap_or(1))
        .varint(92, 1)
        .varint(97, if thread.is_some() { 1 } else { 0 })
        .varint(99, 1);

    let mut envelope = Writer::new();
    envelope.message(1, &inner).varint(4, 1);
    let mut tag8 = Writer::new();
    tag8.message(5, &envelope);

    let mut routing = Writer::new();
    routing
        .varint(1, 1)
        .string(2, &turn.model.model_hash)
        .string(3, turn.language)
        .string(4, request_id);

    let mut root = Writer::new();
    root.message(1, &routing).varint(2, 0).message(8, &tag8);
    let mut outer = Writer::new();
    outer.message(1, &root);
    outer.into_vec()
}

/// Probe-only override for the numeric mode id (field 80). The catalog ids are
/// captured per model; when a cohort renumbers them, an operator can check
/// candidates without rebuilding. Never used unless explicitly set.
fn model_id_override() -> Option<u64> {
    std::env::var("GEMINI_BRIDGE_WC_MODEL_ID")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
}

/// Build the `ofs=1` prompt payload.
pub fn build_prompt(prompt: &str) -> Vec<u8> {
    let mut text = Writer::new();
    text.string(1, prompt);
    let mut container = Writer::new();
    container.varint(1, 1).message(9, &text);
    let mut root = Writer::new();
    root.message(2, &container);
    root.into_vec()
}

/// Build the `ofs=2` finalize/ack payload.
pub fn build_ack() -> Vec<u8> {
    let mut body = Writer::new();
    body.varint(1, 1);
    let mut root = Writer::new();
    root.message(4, &body);
    root.into_vec()
}

/// The protobuf header block the app tunnels in `$httpHeaders` on the handshake:
/// `Authorization`, `X-Goog-Api-Key`, the `x-goog-ext-*-bin` set and the
/// `X-WebChannel-Content-Type` marker, CRLF-joined.
pub struct TunnelHeader<'a> {
    pub authorization: &'a str,
    pub api_key: &'a str,
    pub authuser: u32,
    pub model_hash: &'a str,
    pub model_id: u64,
    pub thinking_level: i64,
    pub session_uuid: &'a str,
    pub request_id: &'a str,
    pub server_bl: &'a str,
    /// Extra tunneled headers the served UI cohort sends (`X-Server-Token`,
    /// `x-gemini-mendel-flags`, …). Empty for the classic web UI.
    pub extra: &'a [(String, String)],
}

pub fn build_tunnel_headers(header: &TunnelHeader<'_>) -> String {
    let TunnelHeader {
        authorization,
        api_key,
        authuser,
        model_hash,
        model_id,
        thinking_level,
        session_uuid,
        request_id,
        server_bl,
        extra,
    } = *header;
    let mut ext = Writer::new();
    ext.varint(1, 1)
        .string(5, model_hash)
        .varint(8, 0)
        .packed_varints(9, &[4, 5, 6, 8, 16, 19, 20])
        .varint(12, 2)
        .varint(15, model_id)
        .varint(16, u64::try_from(thinking_level).unwrap_or(1))
        .string(17, session_uuid);
    let mut bl = Writer::new();
    bl.string(1, server_bl);
    ext.message(18, &bl);
    let mut clock1 = Writer::new();
    clock1.varint(2, u64::from(rand::random::<u32>() % 4_000_000 + 1_000_000));
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let mut clock2 = Writer::new();
    clock2
        .varint(1, now.as_secs())
        .varint(2, u64::from(now.subsec_nanos()));
    let mut clock = Writer::new();
    clock.message(1, &clock1).message(2, &clock2);
    ext.message(20, &clock);

    let mut trace = Writer::new();
    trace.string(1, request_id).varint(2, 1);
    let mut e73010989 = Writer::new();
    e73010989.varint(1, 0);
    let mut e73010990 = Writer::new();
    e73010990.varint(1, 0).varint(2, 0).varint(3, 0);

    let mut lines = vec![
        format!("Authorization:{authorization}"),
        format!("X-Goog-AuthUser:{authuser}"),
        format!("X-Goog-Api-Key:{api_key}"),
        format!("x-goog-ext-525001261-bin:{}", ext.to_base64()),
        format!("x-goog-ext-73010989-bin:{}", e73010989.to_base64()),
        format!("x-goog-ext-525005358-bin:{}", trace.to_base64()),
        format!("x-goog-ext-73010990-bin:{}", e73010990.to_base64()),
        "X-WebChannel-Content-Type:application/x-protobuf".to_owned(),
    ];
    for (name, value) in extra {
        lines.push(format!("{name}:{value}"));
    }
    lines.push(String::new());
    lines.join("\r\n")
}

/// The short tunnel block the newer UI cohort repeats on *every* subsequent
/// request (`$httpHeaders` on the long-poll and on each push), byte-for-byte
/// identical to the handshake's: `Authorization`, `X-Goog-AuthUser`,
/// `X-Goog-Api-Key` and the operator-supplied cohort extras (`X-Server-Token` …).
fn repeated_tunnel_header(
    authorization: &str,
    authuser: u32,
    api_key: &str,
    extra: &[(String, String)],
) -> String {
    let mut lines = vec![
        format!("Authorization:{authorization}"),
        format!("X-Goog-AuthUser:{authuser}"),
        format!("X-Goog-Api-Key:{api_key}"),
    ];
    for (name, value) in extra {
        lines.push(format!("{name}:{value}"));
    }
    lines.push(String::new());
    lines.join("\r\n")
}

/// `GEMINI_BRIDGE_WC_FIRST_FRAME_SECS` overrides the adaptive first-frame
/// watchdog. Without it, the timeout adapts to the model (`carbon` regularly
/// thinks silently for 30-55s before emitting its first frame) and thinking
/// level (`low` 30s, `medium` 45s, `high` 60s).
pub fn first_frame_timeout() -> Duration {
    first_frame_timeout_for("gemini-4-neon", 1)
}

pub fn first_frame_timeout_for(model_name: &str, thinking_level: i64) -> Duration {
    let default = if model_name.to_ascii_lowercase().contains("carbon") {
        FIRST_FRAME_CARBON
    } else {
        match thinking_level {
            2 => FIRST_FRAME_HIGH,   // high
            4 => FIRST_FRAME_MEDIUM, // medium
            _ => FIRST_FRAME_LOW,    // low
        }
    };
    env_secs("GEMINI_BRIDGE_WC_FIRST_FRAME_SECS", default, 3, 180)
}

/// `GEMINI_BRIDGE_WC_IDLE_SECS` overrides the mid-stream silence budget.
fn idle_timeout() -> Duration {
    env_secs("GEMINI_BRIDGE_WC_IDLE_SECS", READ_IDLE_TIMEOUT, 5, 600)
}

fn env_secs(name: &str, default: Duration, min: u64, max: u64) -> Duration {
    std::env::var(name)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|secs| (*secs).clamp(min, max) == *secs)
        .map(Duration::from_secs)
        .unwrap_or(default)
}

/// Decide whether a read iteration may still wait, and for how long.
///
/// Before the first *useful* frame (text, conversation id, continuation token,
/// close) the first-frame watchdog applies: a turn that only yields `noop`/`CgA=`
/// framing is the known silent stall, not a slow model. After it, the ordinary
/// mid-stream silence budget applies. Pure so both verdicts are pinned by tests.
#[allow(clippy::too_many_arguments)] // one read state, no hidden structure
fn turn_watchdog(
    progressed: u64,
    since_start: Duration,
    since_useful: Duration,
    first_frame: Duration,
    idle: Duration,
    frames: usize,
    text_len: usize,
) -> Result<Duration> {
    if progressed == 0 {
        let left = first_frame.saturating_sub(since_start);
        if left.is_zero() {
            return Err(BridgeError::SilentTurn(format!(
                "no useful frame within {}s after the prompt push ({frames} framing frames); \
                 the web UI shows the same endless spinner",
                first_frame.as_secs()
            )));
        }
        return Ok(left);
    }
    let left = idle.saturating_sub(since_useful);
    if left.is_zero() {
        return Err(BridgeError::Upstream(format!(
            "webchannel stream went silent for {}s after {} bytes of text",
            idle.as_secs(),
            text_len
        )));
    }
    Ok(left)
}

/// Log a silent turn once, with the masked account: `event="silent_turn"` is the
/// counter operators grep for.
fn log_silent_turn(timeout: Duration, frames: usize, account: &str) {
    crate::metrics::inc_silent_turn();
    warn!(
        event = "silent_turn",
        account = %crate::account::masked(account),
        timeout_secs = timeout.as_secs(),
        frames,
        "upstream accepted the turn and then sent no useful frame"
    );
}

/// Extra tunneled headers from `GEMINI_BRIDGE_WC_EXTRA_HEADERS`: a 0600 file of
/// `Name: value` lines (`#` comments). Lets an operator supply the headers a new
/// UI cohort requires (`X-Server-Token`, `x-gemini-mendel-flags`) without
/// embedding session-bound tokens in the binary. The file carries a BotGuard
/// attestation, so it must not be group/world readable: with looser permissions it
/// is ignored and only the path is logged.
pub fn extra_headers() -> Vec<(String, String)> {
    let Ok(path) = std::env::var("GEMINI_BRIDGE_WC_EXTRA_HEADERS") else {
        return Vec::new();
    };
    read_extra_headers(std::path::Path::new(&path))
}

fn read_extra_headers(path: &std::path::Path) -> Vec<(String, String)> {
    use std::os::unix::fs::PermissionsExt as _;
    let Ok(meta) = std::fs::metadata(path) else {
        debug!("cannot read GEMINI_BRIDGE_WC_EXTRA_HEADERS file");
        return Vec::new();
    };
    let mode = meta.permissions().mode() & 0o777;
    if mode & 0o077 != 0 {
        warn!(
            path = %path.display(),
            mode = format!("{mode:o}"),
            "GEMINI_BRIDGE_WC_EXTRA_HEADERS must be 0600 (session-bound token); ignoring it"
        );
        return Vec::new();
    }
    let Ok(text) = std::fs::read_to_string(path) else {
        debug!("cannot read GEMINI_BRIDGE_WC_EXTRA_HEADERS file");
        return Vec::new();
    };
    parse_extra_headers(&text)
}

fn parse_extra_headers(text: &str) -> Vec<(String, String)> {
    text.lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .filter_map(|line| {
            let (name, value) = line.split_once(':')?;
            let name = name.trim();
            let value = value.trim();
            (!name.is_empty() && !value.is_empty()).then(|| (name.to_owned(), value.to_owned()))
        })
        .collect()
}

/// BotGuard attestation (`Tag 4`, `!`-prefixed base64) and salt (`Tag 5`) from the
/// environment, when a cohort rejects requests without them. This client cannot
/// mint one — it has no JS runtime for the signer — but it can carry one.
pub fn attestation_from_env() -> (Option<String>, Option<String>) {
    let token = std::env::var("GEMINI_BRIDGE_WC_ATTESTATION")
        .ok()
        .filter(|v| !v.is_empty());
    let salt = std::env::var("GEMINI_BRIDGE_WC_SALT")
        .ok()
        .filter(|v| !v.is_empty());
    (token, salt)
}

/// Incremental reader for WebChannel's `<byte_len>\n<json>` framing. The length
/// prefix counts UTF-8 bytes, so this works on raw bytes and survives a
/// multi-byte character split across TCP chunks.
#[derive(Debug, Default)]
pub struct FrameReader {
    buf: Vec<u8>,
    need: Option<usize>,
}

impl FrameReader {
    pub fn new() -> Self {
        Self::default()
    }

    /// Feed raw bytes, returning every complete frame payload.
    pub fn push(&mut self, chunk: &[u8]) -> Vec<String> {
        self.buf.extend_from_slice(chunk);
        let mut out = Vec::new();
        loop {
            let Some(need) = self.need else {
                let Some(nl) = self.buf.iter().position(|b| *b == b'\n') else {
                    break;
                };
                let header = String::from_utf8_lossy(&self.buf[..nl]).trim().to_owned();
                if header.is_empty() || !header.bytes().all(|b| b.is_ascii_digit()) {
                    // Not a frame header: drop the line and resynchronise.
                    self.buf.drain(..=nl);
                    continue;
                }
                match header.parse::<usize>() {
                    Ok(len) if len <= MAX_FRAME_BYTES => {
                        self.buf.drain(..=nl);
                        self.need = Some(len);
                    }
                    _ => {
                        self.buf.drain(..=nl);
                    }
                }
                continue;
            };
            if self.buf.len() < need {
                break;
            }
            let frame: Vec<u8> = self.buf.drain(..need).collect();
            self.need = None;
            out.push(String::from_utf8_lossy(&frame).into_owned());
            // Frames may be separated by bare newlines.
            while self.buf.first().is_some_and(|b| *b == b'\n' || *b == b'\r') {
                self.buf.drain(..1);
            }
        }
        out
    }
}

/// Accumulated state of one downstream turn.
#[derive(Debug, Default)]
pub struct TurnState {
    pub text: String,
    pub thoughts: String,
    pub conversation_id: String,
    pub token: String,
    pub images: Vec<super::wire::WebImage>,
    pub closed: bool,
    /// Set when the generated-title frame (`2.7.1.4.4.11`) arrived along with
    /// non-empty text. If the server closes the HTTP body (or stops sending
    /// further frames) before emitting a separate `2.7.1.4.4.26` token frame
    /// (observed on `4 Carbon` short replies and intermittently on huge `4 Neon`
    /// multi-file responses), we complete cleanly instead of hanging for 120s.
    pub saw_title: bool,
    /// When `saw_title` first flipped true, used as a short grace window (~3s)
    /// to collect the trailing `2.7.1.4.4.26` continuation-token frame (which
    /// normally arrives ~90-150ms after the title frame) before finalizing.
    pub saw_title_at: Option<Instant>,
    pub error: Option<BridgeError>,
    pub frames: usize,
    /// Highest WebChannel sequence number (`[[seq, ...]]`) seen on the channel.
    /// Echoed as `AID=<last_aid>` when reconnecting a long-poll after a 45s
    /// HTTP/1.1 connection roll so the server resumes right where it left off.
    pub last_aid: u64,
    /// Bumped whenever a frame carries actual model output or completion (text,
    /// thoughts, continuation token, close). Handshake `noop`/`CgA=` frames AND
    /// the early `conversation_id` ack frame (which arrives ~15ms after prompt
    /// push even on stalled turns) must NOT count as progress, or the first-frame
    /// watchdog would be disarmed immediately and wait 120s instead.
    pub progressed: u64,
}

impl TurnState {
    fn absorb(&mut self, frame: &str) {
        let trimmed = frame.trim();
        if trimmed.is_empty() {
            return;
        }
        let Ok(json) = serde_json::from_str::<Json>(trimmed) else {
            return;
        };
        // Track the highest WebChannel array sequence id (`[[seq, payload], ...]`)
        // for `AID` reconnection when a long-poll HTTP response rolls at ~45s.
        if let Some(arr) = json.as_array() {
            for entry in arr {
                if let Some(seq) = entry.get(0).and_then(Json::as_u64) {
                    if seq > self.last_aid {
                        self.last_aid = seq;
                    }
                }
            }
        }
        // The new UI cohort answers with persisted GraphQL instead of channel
        // frames; name that explicitly instead of reporting a generic error.
        if let Some(err) = cohort_switch_error(&json) {
            self.error = Some(err);
            return;
        }
        if let Some(code) = control_error(&json) {
            self.error = Some(control_error_for(code));
            return;
        }
        let before = (
            self.text.len(),
            self.thoughts.len(),
            self.token.len(),
            self.closed,
        );
        self.images.extend(image_urls(&json));
        let mut strings = Vec::new();
        collect_strings(&json, &mut strings);

        for item in &strings {
            let raw = item.trim();
            if raw == "close" {
                self.closed = true;
            }
            if raw.len() < 24 || raw.starts_with("http") || raw.starts_with("noop") {
                continue;
            }
            let Some(bytes) = decode_b64(raw) else {
                continue;
            };
            let Some(fields) = proto::parse(&bytes) else {
                continue;
            };
            if let Some(cid) = proto::at_string(&fields, &[2, 7, 1, 4, 4, 2, 1]) {
                self.conversation_id = cid;
            }
            if let Some(token) = proto::at_string(&fields, &[2, 7, 1, 4, 4, 26]) {
                // The turn's completion signal: the server closes with the
                // continuation token and never sends a `["close"]` payload on this
                // build (observed live: token frame at ~7s, HTTP body left open
                // until the idle timeout).
                self.token = token;
                self.closed = true;
            }
            // Live WebChannel frames (confirmed 2026-12-13 on Neon medium/high)
            // deliver cumulative thought summaries at `2.7.1.4.4.5.38.1.1`;
            // keep `2.7.1.4.4.5.37.1.1` as fallback for older builds.
            if let Some(thoughts) = proto::at_string(&fields, &[2, 7, 1, 4, 4, 5, 38, 1, 1])
                .or_else(|| proto::at_string(&fields, &[2, 7, 1, 4, 4, 5, 37, 1, 1]))
            {
                self.thoughts = thoughts;
            }
            // Reply text is cumulative and lives at `2.7.1.4.4.5.2.1` (confirmed
            // against a live stream: `{1: "rc_...", 2: {1: "pong"}}`). Nothing
            // else in a frame is text, so no heuristic fallback: guessing would
            // put a request id into the reply.
            if let Some(text) = proto::at_string(&fields, &[2, 7, 1, 4, 4, 5, 2, 1]) {
                self.text = text;
            }
            // Some models (e.g. `4 Carbon` on short replies) deliver the full
            // reply + metadata inside a single final frame and immediately close
            // the HTTP body without a separate `2.7.1.4.4.26` token frame.
            // Do NOT set `self.closed = true` early on the title frame
            // (`2.7.1.4.4.11`), because on `4 Neon` the title frame arrives
            // ~90ms *before* the continuation-token frame (`2.7.1.4.4.26`):
            // closing early drops the token and breaks thread continuation!
            if proto::at_string(&fields, &[2, 7, 1, 4, 4, 11]).is_some() && !self.text.is_empty() {
                if !self.saw_title {
                    self.saw_title_at = Some(Instant::now());
                }
                self.saw_title = true;
            }
        }
        // `["close"]` / `["c","close"]` at payload position.
        if contains_close(&json) {
            self.closed = true;
        }
        if before
            != (
                self.text.len(),
                self.thoughts.len(),
                self.token.len(),
                self.closed,
            )
        {
            self.progressed += 1;
        }
        debug!(
            frame = trimmed.len(),
            strings = strings.len(),
            text = self.text.len(),
            conversation = self.conversation_id.len(),
            token = self.token.len(),
            closed = self.closed,
            "webchannel frame"
        );
    }
}

fn decode_b64(raw: &str) -> Option<Vec<u8>> {
    let cleaned: String = raw.chars().filter(|c| !c.is_whitespace()).collect();
    if cleaned.len() < 8 {
        return None;
    }
    base64::engine::general_purpose::STANDARD
        .decode(cleaned.as_bytes())
        .ok()
        .or_else(|| {
            base64::engine::general_purpose::URL_SAFE
                .decode(cleaned.as_bytes())
                .ok()
        })
}

fn collect_strings(value: &Json, out: &mut Vec<String>) {
    match value {
        Json::String(s) => out.push(s.clone()),
        Json::Array(items) => {
            for item in items {
                collect_strings(item, out);
            }
        }
        Json::Object(map) => {
            for value in map.values() {
                collect_strings(value, out);
            }
        }
        _ => {}
    }
}

/// `{ "error": { "code": 429, ... } }` anywhere in the frame.
fn control_error(value: &Json) -> Option<i64> {
    match value {
        Json::Object(map) => {
            if let Some(err) = map.get("error") {
                if let Some(code) = err.get("code").and_then(Json::as_i64) {
                    return Some(code);
                }
            }
            map.values().find_map(control_error)
        }
        Json::Array(items) => items.iter().find_map(control_error),
        _ => None,
    }
}

/// Map a control error code onto the error the pool acts on. `1037` (web quota
/// spent for the model) must be a `Quota` so the account is parked for the day
/// instead of being hammered for 60s, and `1060` is a permission block.
fn control_error_for(code: i64) -> BridgeError {
    match code {
        401 | 403 => BridgeError::Auth(format!("webchannel control error {code}")),
        429 => BridgeError::Quota("webchannel: 429 RESOURCE_EXHAUSTED".into()),
        1037 => BridgeError::Quota(format!(
            "webchannel: usage limit exceeded for this model (code {code})"
        )),
        1060 => BridgeError::Permission(format!("webchannel: blocked (code {code})")),
        other => BridgeError::Upstream(format!("webchannel control error {other}")),
    }
}

/// Detect the cohort switch: the newer UI speaks persisted GraphQL
/// (`v1/executeGraphqlStream`) and answers in a GraphQL envelope instead of
/// WebChannel channel frames. Naming it turns "generation failed" into an
/// actionable pointer (see `docs/wc-execute-graphql-stream.md`).
fn cohort_switch_error(value: &Json) -> Option<BridgeError> {
    fn find_errors(value: &Json) -> Option<&Vec<Json>> {
        match value {
            Json::Object(map) => {
                if let Some(errors) = map.get("errors").and_then(Json::as_array) {
                    if !errors.is_empty() {
                        return Some(errors);
                    }
                }
                map.values().find_map(find_errors)
            }
            Json::Array(items) => items.iter().find_map(find_errors),
            _ => None,
        }
    }
    let errors = find_errors(value)?;
    let code = errors[0]
        .get("extensions")
        .and_then(|e| e.get("code"))
        .or_else(|| errors[0].get("code"))
        .map(|c| c.to_string())
        .unwrap_or_else(|| "-".into());
    Some(BridgeError::Upstream(format!(
        "webchannel: upstream answered with a GraphQL error envelope (code {code}) instead of \
         channel frames; this cohort expects v1/executeGraphqlStream \
         (see docs/wc-execute-graphql-stream.md)"
    )))
}

fn contains_close(value: &Json) -> bool {
    match value {
        Json::Array(items) => {
            if items.len() == 1 && items[0].as_str() == Some("close") {
                return true;
            }
            items.iter().any(contains_close)
        }
        _ => false,
    }
}

fn image_urls(value: &Json) -> Vec<super::wire::WebImage> {
    let mut out = Vec::new();
    fn walk(value: &Json, out: &mut Vec<super::wire::WebImage>) {
        match value {
            Json::String(s) => {
                if s.starts_with("https://") && s.contains("googleusercontent.com") {
                    out.push(super::wire::WebImage {
                        url: s.clone(),
                        alt: String::new(),
                        image_id: String::new(),
                        kind: "generated".into(),
                    });
                }
            }
            Json::Array(items) => items.iter().for_each(|i| walk(i, out)),
            Json::Object(map) => map.values().for_each(|v| walk(v, out)),
            _ => {}
        }
    }
    walk(value, &mut out);
    out
}

/// Map a non-2xx HTTP status from WebChannel requests (`handshake`, `push`,
/// `stream`) onto the classified [`BridgeError`] the account pool acts on.
fn classify_http_status(stage: &str, status: reqwest::StatusCode, snippet: &str) -> BridgeError {
    if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
        return BridgeError::Quota(format!("webchannel {stage}: HTTP 429"));
    }
    if status == reqwest::StatusCode::UNAUTHORIZED || status == reqwest::StatusCode::FORBIDDEN {
        return BridgeError::Auth(format!("webchannel {stage}: HTTP {status}"));
    }
    if snippet.is_empty() {
        BridgeError::Upstream(format!("webchannel {stage}: HTTP {status}"))
    } else {
        BridgeError::Upstream(format!("webchannel {stage}: HTTP {status}: {snippet}"))
    }
}

/// Transport for one WebChannel turn.
pub struct Channel {
    client: reqwest::Client,
    session: Arc<Session>,
    authuser: u32,
    api_key: String,
    server_bl: String,
    extra_headers: Vec<(String, String)>,
    /// The tunnel block of this turn's handshake. The newer UI cohort repeats it
    /// byte-for-byte on the long-poll and on every push (`$httpHeaders`), so the
    /// channel keeps it for the turn. Only armed when cohort extras are
    /// configured: the classic `processSession` client is left exactly as captured.
    tunnel_block: std::sync::Mutex<Option<String>>,
    /// Reused across turns so the app's channel id stays stable, like the page.
    http_session_id: String,
    rid: AtomicI64,
}

impl Channel {
    pub fn new(client: reqwest::Client, session: Arc<Session>, authuser: u32) -> Self {
        let api_key = std::env::var("GEMINI_BRIDGE_WC_API_KEY")
            .unwrap_or_else(|_| DEFAULT_API_KEY.to_owned());
        Self {
            client,
            session,
            authuser,
            api_key,
            server_bl: String::new(),
            extra_headers: extra_headers(),
            tunnel_block: std::sync::Mutex::new(None),
            // The app uses a 22-char base64url channel id, not a UUID; the server
            // rejects a malformed `gsessionid` with HTTP 400.
            http_session_id: random_channel_id(),
            rid: AtomicI64::new(rand::random::<u32>() as i64 % 90_000 + 10_000),
        }
    }

    pub fn with_server_bl(mut self, bl: &str) -> Self {
        self.server_bl = bl.to_owned();
        self
    }

    fn next_rid(&self) -> i64 {
        self.rid.fetch_add(1, Ordering::SeqCst)
    }

    /// Debug aid: append one outgoing request (method, url, body) to
    /// `GEMINI_BRIDGE_WC_DUMP` so it can be replayed byte-for-byte. Cookies and
    /// headers are deliberately not included.
    fn dump(&self, method: &str, url: &str, body: &str) {
        let Ok(path) = std::env::var("GEMINI_BRIDGE_WC_DUMP") else {
            return;
        };
        let Ok(mut file) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(path)
        else {
            return;
        };
        let _ = writeln!(file, "{method} {url}\n{body}\n---");
    }

    fn authorization(&self) -> String {
        self.session
            .sapisid_authorization("https://gemini.google.com")
    }

    fn base(&self, builder: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        builder
            .header("Origin", "https://gemini.google.com")
            .header("Referer", "https://gemini.google.com/app")
            .header("Accept", "*/*")
            .header("Accept-Language", "en-US,en;q=0.9")
            .header(
                "Cookie",
                self.session
                    .cookie_header("geminiweb-pa.clients6.google.com", "/"),
            )
            .header("X-HTTP-Session-Id", &self.http_session_id)
    }

    /// One full turn: handshake, channel, metadata + prompt push, streaming read,
    /// finalize. `on_update` sees the cumulative [`WebReply`].
    ///
    /// `cancel` is checked between chunks, so a dropped SSE consumer stops the
    /// upstream turn instead of burning the account's quota to completion.
    pub async fn run<F>(
        &self,
        turn: &WcTurn<'_>,
        cancel: Option<Arc<AtomicBool>>,
        mut on_update: F,
    ) -> Result<WebReply>
    where
        F: FnMut(&WebReply) -> bool,
    {
        let request_id = uuid::Uuid::new_v4().to_string().to_ascii_uppercase();
        let handshake_rid = self.next_rid();
        // The server answers the handshake with two different ids: `SID` (the
        // channel, from the body) and a fresh `X-HTTP-Session-Id` (43 chars) that
        // must be echoed as `gsessionid` on every later request — replaying the
        // client's own id is rejected with HTTP 400.
        let (session_id, channel_id) = self.handshake(turn, &request_id, handshake_rid).await?;

        let mut state = TurnState::default();
        let mut reply = WebReply::default();
        let streamed = self
            .stream(
                turn,
                &request_id,
                &session_id,
                &channel_id,
                cancel.as_deref(),
                &mut state,
                &mut reply,
                &mut on_update,
            )
            .await;

        // Always tear the channel down: an ack lets the server free the turn, and
        // dropping the long-poll closes the socket.
        self.finalize(&session_id, &channel_id, state.last_aid as usize)
            .await;

        match streamed {
            Err(err) => Err(err),
            Ok(stopped_by_caller) => {
                reply.text = super::chat::clean_reply(&state.text);
                reply.thoughts = state.thoughts;
                reply.cid = state.conversation_id;
                reply.token = state.token;
                reply.images = state.images;
                reply.finished = state.closed || (state.saw_title && !state.text.is_empty());
                reply.turns = turn.thread.map(|t| t.turns + 1).unwrap_or(1);
                if let Some(err) = state.error.take() {
                    return Err(err);
                }
                if !stopped_by_caller && !reply.finished && !reply.text.is_empty() {
                    let head: String = reply.text.chars().take(180).collect();
                    let tail: String = reply
                        .text
                        .chars()
                        .rev()
                        .take(260)
                        .collect::<String>()
                        .chars()
                        .rev()
                        .collect();
                    warn!(
                        text_chars = reply.text.chars().count(),
                        aid = state.last_aid,
                        saw_title = state.saw_title,
                        head = %head,
                        tail = %tail,
                        "webchannel ended before completion"
                    );
                }
                reply.finish(stopped_by_caller, "webchannel")?;
                Ok(reply)
            }
        }
    }

    async fn handshake(
        &self,
        turn: &WcTurn<'_>,
        request_id: &str,
        rid: i64,
    ) -> Result<(String, String)> {
        let authorization = self.authorization();
        let headers = build_tunnel_headers(&TunnelHeader {
            authorization: &authorization,
            api_key: &self.api_key,
            authuser: self.authuser,
            model_hash: &turn.model.model_hash,
            model_id: turn.model.wc_id,
            thinking_level: turn.thinking_level,
            session_uuid: &self.http_session_id,
            request_id,
            server_bl: &self.server_bl,
            extra: &self.extra_headers,
        });
        let params = [
            ("VER", "8".to_owned()),
            ("authuser", self.authuser.to_string()),
            ("RID", rid.to_string()),
            ("CVER", "22".to_owned()),
            ("X-HTTP-Session-Id", self.http_session_id.clone()),
            ("$httpHeaders", headers),
        ];
        if !self.extra_headers.is_empty() {
            // Cache the short block so every later request of this turn repeats it,
            // exactly like the newer UI (the app sends an identical blob).
            if let Ok(mut slot) = self.tunnel_block.lock() {
                *slot = Some(repeated_tunnel_header(
                    &authorization,
                    self.authuser,
                    &self.api_key,
                    &self.extra_headers,
                ));
            }
        }
        let request = self
            .base(self.client.post(PROCESS_SESSION_URL))
            .header(
                "Content-Type",
                "application/x-www-form-urlencoded;charset=UTF-8",
            )
            .query(&params)
            .body("count=0");
        let response = tokio::time::timeout(PUSH_TIMEOUT, request.send())
            .await
            .map_err(|_| BridgeError::Upstream("webchannel handshake timed out".into()))?
            .map_err(|e| BridgeError::Upstream(format!("webchannel handshake: {e}")))?;
        let status = response.status();
        if !status.is_success() {
            return Err(classify_http_status("handshake", status, ""));
        }
        let channel_id = response
            .headers()
            .get("x-http-session-id")
            .and_then(|v| v.to_str().ok())
            .filter(|v| !v.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| self.http_session_id.clone());
        let body = response
            .text()
            .await
            .map_err(|e| BridgeError::Upstream(format!("webchannel handshake read: {e}")))?;
        // `51\n[[0,["c","<SID>","",8,15,30000]]]` (possibly several frames).
        let mut reader = FrameReader::new();
        for frame in reader.push(body.as_bytes()) {
            if let Ok(json) = serde_json::from_str::<Json>(frame.trim()) {
                if let Some(sid) = json
                    .get(0)
                    .and_then(|v| v.get(1))
                    .and_then(|v| v.get(1))
                    .and_then(Json::as_str)
                {
                    debug!(
                        channel = channel_id.len(),
                        "webchannel: channel established"
                    );
                    return Ok((sid.to_owned(), channel_id));
                }
            }
        }
        Err(BridgeError::Upstream(
            "webchannel handshake: no channel id in reply".into(),
        ))
    }

    async fn push(
        &self,
        session_id: &str,
        channel_id: &str,
        ofs: u8,
        payload: &[u8],
        ack_bytes: usize,
    ) -> Result<()> {
        let data = base64::engine::general_purpose::STANDARD.encode(payload);
        let params = self.post_params(session_id, channel_id, ack_bytes);
        let form = format!("count=1&ofs={ofs}&req0___data__={}", urlencode(&data));
        let url = reqwest::Url::parse_with_params(PROCESS_SESSION_URL, &params)
            .map(|u| u.to_string())
            .unwrap_or_default();
        self.dump("POST", &url, &form);
        let request = self
            .base(self.client.post(PROCESS_SESSION_URL))
            .header("X-HTTP-Session-Id", channel_id)
            .header(
                "Content-Type",
                "application/x-www-form-urlencoded;charset=UTF-8",
            )
            .query(&params)
            .body(form);
        let response = tokio::time::timeout(PUSH_TIMEOUT, request.send())
            .await
            .map_err(|_| BridgeError::Upstream(format!("webchannel ofs={ofs} push timed out")))?
            .map_err(|e| BridgeError::Upstream(format!("webchannel ofs={ofs} push: {e}")))?;
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        debug!(ofs, ack_len = body.trim().len(), "webchannel push acked");
        if !status.is_success() {
            return Err(classify_http_status(&format!("ofs={ofs} push"), status, ""));
        }
        Ok(())
    }

    fn post_params(
        &self,
        session_id: &str,
        channel_id: &str,
        ack_bytes: usize,
    ) -> Vec<(String, String)> {
        let mut params = vec![
            ("VER".into(), "8".into()),
            ("authuser".into(), self.authuser.to_string()),
            ("gsessionid".into(), channel_id.to_owned()),
            ("SID".into(), session_id.to_owned()),
            ("RID".into(), self.next_rid().to_string()),
            ("AID".into(), ack_bytes.to_string()),
            ("zx".into(), format!("{:x}", rand::random::<u64>())),
            ("t".into(), "1".into()),
        ];
        if let Some(block) = self.repeated_tunnel_block() {
            params.push(("$httpHeaders".into(), block));
        }
        params
    }

    /// The tunnel block to repeat on the long-poll/pushes. `None` for the classic
    /// account, whose working request shape is left untouched; when cohort extras
    /// (a `X-Server-Token`) are configured, the block is exactly what the new UI
    /// sends: `Authorization`, auth user, API key, extras — identical every time.
    fn repeated_tunnel_block(&self) -> Option<String> {
        if self.extra_headers.is_empty() {
            return None;
        }
        self.tunnel_block
            .lock()
            .ok()
            .and_then(|guard| guard.clone())
    }

    /// Open (or re-open) the WebChannel downstream long-poll at `aid`.
    async fn open_long_poll(
        &self,
        session_id: &str,
        channel_id: &str,
        aid: u64,
    ) -> Result<reqwest::Response> {
        let mut params = vec![
            ("gsessionid".to_owned(), channel_id.to_owned()),
            ("VER".to_owned(), "8".to_owned()),
            ("authuser".to_owned(), self.authuser.to_string()),
            ("RID".to_owned(), "rpc".to_owned()),
            ("SID".to_owned(), session_id.to_owned()),
            ("AID".to_owned(), aid.to_string()),
            ("CI".to_owned(), "0".to_owned()),
            ("TYPE".to_owned(), "xmlhttp".to_owned()),
            ("zx".to_owned(), format!("{:x}", rand::random::<u64>())),
            ("t".to_owned(), "1".to_owned()),
        ];
        if let Some(block) = self.repeated_tunnel_block() {
            params.push(("$httpHeaders".into(), block));
        }
        let request = self
            .base(self.client.get(PROCESS_SESSION_URL))
            .header("X-HTTP-Session-Id", channel_id)
            .query(&params)
            .header("Accept", "text/plain, */*");
        let response = tokio::time::timeout(PUSH_TIMEOUT, request.send())
            .await
            .map_err(|_| BridgeError::Upstream("webchannel stream: open timed out".into()))?
            .map_err(|e| BridgeError::Upstream(format!("webchannel stream: {e}")))?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            let snippet = body.chars().take(200).collect::<String>();
            return Err(classify_http_status("stream", status, &snippet));
        }
        Ok(response)
    }

    #[allow(clippy::too_many_arguments)] // one turn's read state, all of it borrowed
    async fn stream<F>(
        &self,
        turn: &WcTurn<'_>,
        request_id: &str,
        session_id: &str,
        channel_id: &str,
        cancel: Option<&AtomicBool>,
        state: &mut TurnState,
        reply: &mut WebReply,
        on_update: &mut F,
    ) -> Result<bool>
    where
        F: FnMut(&WebReply) -> bool,
    {
        // Start the downstream long-poll first: the server only accepts pushes
        // once the read side is registered, exactly like the web app.
        let mut response = self.open_long_poll(session_id, channel_id, 0).await?;

        if cancel.is_some_and(|flag| flag.load(Ordering::SeqCst)) {
            return Err(BridgeError::Cancelled);
        }
        let metadata = build_metadata(turn, request_id);
        self.push(session_id, channel_id, 0, &metadata, 0).await?;
        // Sleep in small slices so a client Ctrl+C cancels within ~50ms.
        let pace_until = Instant::now() + PUSH_PACING;
        while Instant::now() < pace_until {
            if cancel.is_some_and(|flag| flag.load(Ordering::SeqCst)) {
                return Err(BridgeError::Cancelled);
            }
            tokio::time::sleep(
                Duration::from_millis(50).min(pace_until.saturating_duration_since(Instant::now())),
            )
            .await;
        }
        if cancel.is_some_and(|flag| flag.load(Ordering::SeqCst)) {
            return Err(BridgeError::Cancelled);
        }
        self.push(session_id, channel_id, 1, &build_prompt(turn.prompt), 0)
            .await?;

        let deadline = Instant::now() + TURN_DEADLINE;
        // The watchdog starts when the prompt is on the wire: from that moment the
        // server has accepted a turn and owes us a frame.
        let turn_started = Instant::now();
        let mut first_frame = first_frame_timeout_for(&turn.model.name, turn.thinking_level);
        if turn.thread.is_some() && std::env::var("GEMINI_BRIDGE_WC_FIRST_FRAME_SECS").is_err() {
            first_frame = first_frame.min(FIRST_FRAME_CONT_CAP);
        }
        let idle = idle_timeout();
        let mut last_useful = turn_started;
        let mut progressed_seen = 0u64;
        let mut stopped_by_caller = false;
        let mut reconnects = 0u32;
        // Track whether the previous poll already got nothing new on this AID
        // so we never spin in a tight reconnect loop when the server is just
        // emitting `[[seq, ["noop"]]]` keepalives.
        let mut silence_reconnected_progressed = 0u64;
        const MAX_LONG_POLL_RECONNECTS: u32 = 16;
        // Never trigger the 45s mid-stream silence probe while `text` is still
        // empty (thinking-only phase on high-effort turns can pause 45–60s
        // between thought summaries before the first output byte arrives).
        const SILENCE_RECONNECT_AFTER: Duration = Duration::from_secs(45);

        'poll: loop {
            let mut reader = FrameReader::new();
            let mut bytes = response.bytes_stream();
            let mut frames_this_poll = 0usize;
            let mut force_reconnect = false;

            loop {
                if cancel.is_some_and(|flag| flag.load(Ordering::SeqCst)) {
                    return Err(BridgeError::Cancelled);
                }
                if Instant::now() >= deadline {
                    return Err(BridgeError::Upstream(
                        "webchannel turn exceeded its deadline".into(),
                    ));
                }
                let wait_left = turn_watchdog(
                    progressed_seen,
                    turn_started.elapsed(),
                    last_useful.elapsed(),
                    first_frame,
                    idle,
                    state.frames,
                    state.text.len(),
                )
                .map_err(|err| match err {
                    // Log the stall once, with the masked account, then classify it.
                    BridgeError::SilentTurn(msg) => {
                        log_silent_turn(first_frame, state.frames, &self.session.email);
                        BridgeError::SilentTurn(msg)
                    }
                    other => other,
                })?;
                // Poll in <=250ms slices when a cancel flag or post-title grace
                // timer is active so a dropped HTTP client aborts immediately
                // and a missing continuation-token frame after `saw_title`
                // finishes within ~3s instead of hanging for 120s.
                let title_grace_done = state
                    .saw_title_at
                    .is_some_and(|t| t.elapsed() >= Duration::from_secs(3));
                if title_grace_done && !state.closed {
                    debug!(
                        text = state.text.len(),
                        "webchannel title frame arrived with no trailing token within 3s; finishing turn cleanly"
                    );
                    state.closed = true;
                    break;
                }
                let need_silence_reconnect = progressed_seen > 0
                    && !state.text.is_empty()
                    && state.last_aid > 0
                    && progressed_seen != silence_reconnected_progressed
                    && reconnects < MAX_LONG_POLL_RECONNECTS
                    && last_useful.elapsed() >= SILENCE_RECONNECT_AFTER
                    && idle > SILENCE_RECONNECT_AFTER;
                if need_silence_reconnect {
                    silence_reconnected_progressed = progressed_seen;
                    force_reconnect = true;
                    let tail: String = state
                        .text
                        .chars()
                        .rev()
                        .take(180)
                        .collect::<String>()
                        .chars()
                        .rev()
                        .collect();
                    warn!(
                        aid = state.last_aid,
                        text = state.text.len(),
                        saw_title = state.saw_title,
                        tail = %tail,
                        "webchannel mid-stream silence (45s); probing one AID reconnect"
                    );
                    break;
                }
                let poll_budget = if cancel.is_some() || state.saw_title_at.is_some() {
                    wait_left.min(Duration::from_millis(250))
                } else if progressed_seen > 0
                    && state.last_aid > 0
                    && progressed_seen != silence_reconnected_progressed
                {
                    wait_left.min(
                        SILENCE_RECONNECT_AFTER
                            .saturating_sub(last_useful.elapsed())
                            .max(Duration::from_millis(250)),
                    )
                } else {
                    wait_left
                };
                let next = tokio::time::timeout(poll_budget, bytes.next()).await;
                let chunk = match next {
                    Err(_) => {
                        if cancel.is_some_and(|flag| flag.load(Ordering::SeqCst)) {
                            return Err(BridgeError::Cancelled);
                        }
                        if state
                            .saw_title_at
                            .is_some_and(|t| t.elapsed() >= Duration::from_secs(3))
                        {
                            debug!(
                                text = state.text.len(),
                                "webchannel title frame grace elapsed; finishing turn cleanly"
                            );
                            state.closed = true;
                            break;
                        }
                        if progressed_seen > 0
                            && !state.text.is_empty()
                            && state.last_aid > 0
                            && progressed_seen != silence_reconnected_progressed
                            && reconnects < MAX_LONG_POLL_RECONNECTS
                            && last_useful.elapsed() >= SILENCE_RECONNECT_AFTER
                            && idle > SILENCE_RECONNECT_AFTER
                        {
                            silence_reconnected_progressed = progressed_seen;
                            force_reconnect = true;
                            let tail: String = state
                                .text
                                .chars()
                                .rev()
                                .take(180)
                                .collect::<String>()
                                .chars()
                                .rev()
                                .collect();
                            warn!(
                                aid = state.last_aid,
                                text = state.text.len(),
                                saw_title = state.saw_title,
                                tail = %tail,
                                "webchannel mid-stream silence (45s); probing one AID reconnect"
                            );
                            break;
                        }
                        // If we only hit a short poll slice, re-check the real
                        // watchdog before timing out.
                        match turn_watchdog(
                            progressed_seen,
                            turn_started.elapsed(),
                            last_useful.elapsed(),
                            first_frame,
                            idle,
                            state.frames,
                            state.text.len(),
                        ) {
                            Ok(_) => continue,
                            Err(err) => {
                                if matches!(err, BridgeError::SilentTurn(_)) {
                                    log_silent_turn(first_frame, state.frames, &self.session.email);
                                }
                                return Err(err);
                            }
                        }
                    }
                    Ok(None) => break,
                    Ok(Some(Err(e))) => {
                        return Err(BridgeError::Upstream(format!(
                            "webchannel stream read: {e}"
                        )))
                    }
                    Ok(Some(Ok(chunk))) => chunk,
                };
                for frame in reader.push(&chunk) {
                    state.frames += 1;
                    frames_this_poll += 1;
                    state.absorb(&frame);
                    if state.progressed != progressed_seen {
                        progressed_seen = state.progressed;
                        last_useful = Instant::now();
                    }
                    if let Some(err) = state.error.take() {
                        // Keep the classification: auth/quota must reach the pool so
                        // the account is cooled down instead of retried.
                        return Err(err);
                    }
                    reply.text = state.text.clone();
                    reply.thoughts = state.thoughts.clone();
                    reply.cid = state.conversation_id.clone();
                    reply.token = state.token.clone();
                    if !on_update(reply) {
                        stopped_by_caller = true;
                        break;
                    }
                    if state.closed {
                        break;
                    }
                }
                if stopped_by_caller || state.closed {
                    break;
                }
            }

            if stopped_by_caller || state.closed {
                break 'poll;
            }
            // Google WebChannel intentionally rolls the GET long-poll response
            // every ~45s on long generations! Re-open the long-poll with the
            // same SID/gsessionid and `AID=<last_aid>` so the server continues
            // streaming seamlessly instead of truncating at 45s.
            if state.last_aid > 0
                && (frames_this_poll > 0 || force_reconnect)
                && reconnects < MAX_LONG_POLL_RECONNECTS
                && Instant::now() < deadline
            {
                reconnects += 1;
                debug!(
                    aid = state.last_aid,
                    reconnect = reconnects,
                    text = state.text.len(),
                    "webchannel long-poll rolled cleanly; reconnecting with AID"
                );
                match self
                    .open_long_poll(session_id, channel_id, state.last_aid)
                    .await
                {
                    Ok(next_resp) => {
                        response = next_resp;
                        continue 'poll;
                    }
                    Err(e) => {
                        // If the server explicitly rejected the channel (400/410)
                        // after closing, stop cleanly so the caller sees the
                        // truncation error instead of masking it.
                        debug!(error = %e, "webchannel reconnect ended");
                        break 'poll;
                    }
                }
            }
            break 'poll;
        }

        Ok(stopped_by_caller)
    }

    async fn finalize(&self, session_id: &str, channel_id: &str, frames: usize) {
        let payload = build_ack();
        let params = self.post_params(session_id, channel_id, frames);
        let data = base64::engine::general_purpose::STANDARD.encode(&payload);
        let form = format!("count=1&ofs=2&req0___data__={}", urlencode(&data));
        let request = self
            .base(self.client.post(PROCESS_SESSION_URL))
            .header("X-HTTP-Session-Id", channel_id)
            .header(
                "Content-Type",
                "application/x-www-form-urlencoded;charset=UTF-8",
            )
            .query(&params)
            .body(form);
        match tokio::time::timeout(Duration::from_secs(10), request.send()).await {
            Ok(Ok(response)) => debug!(status = %response.status(), "webchannel channel closed"),
            Ok(Err(e)) => debug!("webchannel close failed: {e}"),
            Err(_) => debug!("webchannel close timed out"),
        }
    }
}

/// 16 random bytes as unpadded base64url: same shape as the app's channel id
/// (`gsessionid` / `X-HTTP-Session-Id`).
fn random_channel_id() -> String {
    use base64::Engine as _;
    let bytes: [u8; 16] = rand::random();
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

fn urlencode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn model(hash: &str, id: u64) -> WebModel {
        WebModel {
            model_id: "test".into(),
            name: "gemini-4-neon".into(),
            display_name: "4 Neon".into(),
            description: String::new(),
            model_number: 1,
            capacity: 1,
            capacity_field: 12,
            aliases: vec![],
            model_hash: hash.into(),
            wc_id: id,
        }
    }

    /// Base64 of a `processSession` `ofs=0` payload recorded live from the web
    /// app (mode `4 Hydrogen`, fresh conversation). The botguard attestation and
    /// the request uuid were replaced with same-length placeholders, so only the
    /// wire structure — the thing this encoder must reproduce — is preserved.
    const METADATA_FIXTURE: &str = include_str!("fixtures/wc_metadata_hydrogen.b64");
    /// Recorded downstream frames of a turn that never got a reply: handshake
    /// `noop`s and the server's empty `CgA=` message. No `close` frame.
    const FRAMES_UNFINISHED: &str = include_str!("fixtures/wc_frames_unfinished.txt");

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    fn fixture_metadata() -> Vec<u8> {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD
            .decode(METADATA_FIXTURE.trim())
            .expect("fixture is base64")
    }

    #[test]
    fn encoder_reproduces_the_live_metadata_payload() {
        let original = fixture_metadata();
        let core = |path: &[u32]| -> Vec<u8> {
            let mut buf = original.clone();
            for field in path {
                let fields = proto::parse(&buf).unwrap();
                buf = fields
                    .iter()
                    .find(|(f, _)| f == field)
                    .unwrap()
                    .1
                    .as_bytes()
                    .unwrap()
                    .to_vec();
            }
            buf
        };
        let core_fields = proto::parse(&core(&[1, 8, 5, 1])).unwrap();
        let attestation = proto::at_string(&core_fields, &[4]).unwrap();
        let salt = proto::at_string(&core_fields, &[5]).unwrap();
        let attestation = if attestation.starts_with('!') {
            Some(attestation)
        } else {
            None
        };

        let model = model("56fdd199312815e2", 1);
        let turn = WcTurn {
            prompt: "Zebra prompt marker QWERTY42",
            model: &model,
            thinking_level: 1,
            language: "ru",
            thread: None,
            attestation,
            salt: Some(salt),
        };
        let rebuilt = build_metadata(&turn, "00000000-0000-4000-8000-000000000000");
        assert_eq!(
            rebuilt, original,
            "encoder must match the captured wire bytes (field numbers, order, flags)"
        );
    }

    #[test]
    fn metadata_matches_captured_shape() {
        let m = model("797f3d0293f288ad", 3);
        let turn = WcTurn {
            prompt: "hi",
            model: &m,
            thinking_level: 1,
            language: "ru",
            thread: None,
            attestation: None,
            salt: None,
        };
        let metadata = build_metadata(&turn, "DCD5AE8F-0DE7-4E59-A9A2-FBCE2407AD17");
        let fields = proto::parse(&metadata).unwrap();
        let routing = proto::parse(
            fields
                .iter()
                .find(|(f, _)| *f == 1)
                .unwrap()
                .1
                .as_bytes()
                .unwrap(),
        )
        .unwrap();
        let header = proto::parse(
            routing
                .iter()
                .find(|(f, _)| *f == 1)
                .unwrap()
                .1
                .as_bytes()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(proto::at_u64(&header, &[1]), Some(1));
        assert_eq!(
            proto::at_string(&header, &[2]).as_deref(),
            Some("797f3d0293f288ad")
        );
        assert_eq!(proto::at_string(&header, &[3]).as_deref(), Some("ru"));
        // Turn marker: 0 for a fresh conversation.
        let core = proto::at_string(&fields, &[1, 8, 5, 1, 60]);
        assert_eq!(
            core.as_deref(),
            Some("DCD5AE8F-0DE7-4E59-A9A2-FBCE2407AD17")
        );
    }

    #[test]
    fn tunnel_headers_carry_extras_after_the_standard_set() {
        let extra = vec![
            ("X-Server-Token".to_owned(), "tok".to_owned()),
            ("x-gemini-mendel-flags".to_owned(), "flags".to_owned()),
        ];
        let block = build_tunnel_headers(&TunnelHeader {
            authorization: "SAPISIDHASH 1_deadbeef",
            api_key: "k",
            authuser: 0,
            model_hash: "797f3d0293f288ad",
            model_id: 3,
            thinking_level: 1,
            session_uuid: "chan",
            request_id: "REQ",
            server_bl: "bl",
            extra: &extra,
        });
        let lines: Vec<&str> = block.split("\r\n").collect();
        assert_eq!(lines[0], "Authorization:SAPISIDHASH 1_deadbeef");
        assert!(lines.contains(&"X-Server-Token:tok"));
        assert!(lines.contains(&"x-gemini-mendel-flags:flags"));
        // The block always ends with a single empty line (RFC header block).
        assert_eq!(lines.last(), Some(&""));
        assert_eq!(lines[lines.len() - 2], "x-gemini-mendel-flags:flags");
    }

    #[test]
    fn repeated_tunnel_block_is_the_short_form_the_new_cohort_sends() {
        // The newer UI repeats exactly these lines on the long-poll and pushes:
        // Authorization, auth user, API key and the extras (X-Server-Token).
        let extra = vec![("X-Server-Token".to_owned(), "tok".to_owned())];
        let block = repeated_tunnel_header("SAPISIDHASH 1_ab", 0, "key", &extra);
        assert_eq!(
            block,
            "Authorization:SAPISIDHASH 1_ab\r\nX-Goog-AuthUser:0\r\nX-Goog-Api-Key:key\r\nX-Server-Token:tok\r\n"
        );
        // No extras -> the classic callers never see an added parameter.
        assert_eq!(
            repeated_tunnel_header("a", 1, "k", &[]),
            "Authorization:a\r\nX-Goog-AuthUser:1\r\nX-Goog-Api-Key:k\r\n"
        );
    }

    #[test]
    fn extra_header_file_parsing_ignores_comments_and_blanks() {
        let parsed = parse_extra_headers(
            "# tunneled headers for a new UI cohort\n\nX-Server-Token: abc\r\nx-gemini-mendel-flags:flag=1:2\nbad line\n",
        );
        assert_eq!(
            parsed,
            vec![
                ("X-Server-Token".to_owned(), "abc".to_owned()),
                ("x-gemini-mendel-flags".to_owned(), "flag=1:2".to_owned()),
            ]
        );
    }

    #[test]
    fn attestation_and_salt_land_in_the_core_message() {
        let model = model("797f3d0293f288ad", 3);
        let turn = WcTurn {
            prompt: "hi",
            model: &model,
            thinking_level: 1,
            language: "en",
            thread: None,
            attestation: Some("!AAAA".to_owned()),
            salt: Some("00112233445566778899aabbccddeeff".to_owned()),
        };
        let metadata = build_metadata(&turn, "REQ");
        let fields = proto::parse(&metadata).unwrap();
        assert_eq!(
            proto::at_string(&fields, &[1, 8, 5, 1, 4]).as_deref(),
            Some("!AAAA")
        );
        assert_eq!(
            proto::at_string(&fields, &[1, 8, 5, 1, 5]).as_deref(),
            Some("00112233445566778899aabbccddeeff")
        );
    }

    #[test]
    fn prompt_payload_layout() {
        let payload = build_prompt("Zebra prompt marker QWERTY42");
        let fields = proto::parse(&payload).unwrap();
        assert_eq!(
            proto::at_string(&fields, &[2, 9, 1]).as_deref(),
            Some("Zebra prompt marker QWERTY42")
        );
        assert_eq!(proto::at_u64(&fields, &[2, 1]), Some(1));
    }

    #[test]
    fn ack_payload_is_the_documented_four_bytes() {
        assert_eq!(build_ack(), vec![0x22, 0x02, 0x08, 0x01]);
    }

    #[test]
    fn frame_reader_splits_on_byte_lengths() {
        let mut reader = FrameReader::new();
        assert!(
            reader.push(b"14\n[[1,[\"no").is_empty(),
            "a split frame must not be emitted early"
        );
        let frames = reader.push(b"op\"]]]14\n[[2,[\"CgA=\"]]]");
        assert_eq!(
            frames,
            vec!["[[1,[\"noop\"]]]".to_owned(), "[[2,[\"CgA=\"]]]".to_owned()]
        );
    }

    #[test]
    fn frame_reader_handles_split_multibyte() {
        // A frame whose byte length differs from its char length.
        let frame = "[\"привет\"]"; // 12 bytes
        let payload = format!("{}\n{}", frame.len(), frame);
        let bytes = payload.as_bytes();
        let mut reader = FrameReader::new();
        let mut frames = reader.push(&bytes[..5]);
        frames.extend(reader.push(&bytes[5..]));
        assert_eq!(frames, vec![frame.to_owned()]);
    }

    #[test]
    fn interrupted_stream_is_an_error_not_a_stop() {
        // Recorded control frames of a channel that never delivers a reply: no
        // `close`, so the turn must not look like a clean finish.
        let mut state = TurnState::default();
        state.absorb("[[1,[\"noop\"]]]");
        state.absorb("[[2,[\"CgA=\"]]]");
        assert!(state.text.is_empty());
        assert!(!state.closed);
        let mut reply = WebReply {
            text: state.text.clone(),
            finished: state.closed,
            ..Default::default()
        };
        let err = reply.finish(false, "webchannel").unwrap_err();
        assert!(matches!(err, BridgeError::Upstream(_)), "got {err:?}");
    }

    #[test]
    fn unfinished_recording_never_reports_success() {
        let mut reader = FrameReader::new();
        let frames = reader.push(FRAMES_UNFINISHED.as_bytes());
        assert_eq!(frames.len(), 4, "recorded fixture has four frames");
        let mut state = TurnState::default();
        for frame in &frames {
            state.absorb(frame);
        }
        assert!(!state.closed);
        let mut reply = WebReply {
            text: state.text.clone(),
            finished: state.closed,
            ..Default::default()
        };
        assert!(reply.finish(false, "webchannel").is_err());
    }

    #[test]
    fn close_frame_ends_the_turn() {
        let mut state = TurnState::default();
        state.absorb("[[7,[\"close\"]]]");
        assert!(state.closed);
    }

    #[test]
    fn control_error_is_classified() {
        let mut state = TurnState::default();
        state.absorb(
            "[[1,{\"__sm__\":{\"status\":[[{\"error\":{\"code\":429,\"message\":\"quota\"}}]]}}]]",
        );
        assert!(matches!(state.error.take(), Some(BridgeError::Quota(_))));

        let mut state = TurnState::default();
        state.absorb("[[1,{\"__sm__\":{\"status\":[[{\"error\":{\"code\":401}}]]}}]]");
        assert!(matches!(state.error.take(), Some(BridgeError::Auth(_))));
    }

    #[test]
    fn web_quota_code_1037_parks_the_account_for_the_day() {
        let mut state = TurnState::default();
        state.absorb("[[1,{\"__sm__\":{\"status\":[[{\"error\":{\"code\":1037}}]]}}]]");
        let err = state.error.take().expect("error classified");
        assert!(matches!(err, BridgeError::Quota(_)), "got {err:?}");
        // `cooldown_for` keys the long (30 min) park off this wording.
        assert!(
            err.to_string().contains("usage limit"),
            "message must name the quota: {err}"
        );

        let mut state = TurnState::default();
        state.absorb("[[1,{\"__sm__\":{\"status\":[[{\"error\":{\"code\":1060}}]]}}]]");
        assert!(matches!(
            state.error.take(),
            Some(BridgeError::Permission(_))
        ));
    }

    #[test]
    fn graphql_error_envelope_names_the_cohort_switch() {
        // The newer UI cohort answers in GraphQL; when `processSession` sees that
        // shape the error must point at the documented switch, not say "failed".
        let mut state = TurnState::default();
        let frame = serde_json::json!([[
            1,
            {"__sm__": {"status": [[
                {"errors": [{"message": "bad query", "extensions": {"code": "INVALID_ARGUMENT"}}]}
            ]]}}
        ]]);
        state.absorb(&serde_json::to_string(&frame).unwrap());
        let err = state.error.take().expect("error classified");
        let text = err.to_string();
        assert!(matches!(err, BridgeError::Upstream(_)), "got {err:?}");
        assert!(text.contains("executeGraphqlStream"), "got: {text}");
        assert!(text.contains("INVALID_ARGUMENT"), "got: {text}");
    }

    #[test]
    fn watchdog_fires_on_a_stall_and_on_mid_stream_silence() {
        // Nothing useful yet, inside the first-frame budget: keep waiting.
        assert_eq!(
            turn_watchdog(0, secs(9), secs(9), secs(18), secs(120), 2, 0).unwrap(),
            secs(9)
        );
        // A turn that only produced framing past the budget is the silent stall.
        let err = turn_watchdog(0, secs(19), secs(19), secs(18), secs(120), 3, 0).unwrap_err();
        assert!(matches!(err, BridgeError::SilentTurn(_)), "got {err:?}");
        assert_eq!(err.http_status(), 504);
        assert!(err.retryable(), "a stalled turn must be retryable");
        assert!(err.to_string().contains("18s"), "got: {err}");

        // Progress happened, then the stream went quiet past the idle budget.
        let err = turn_watchdog(3, secs(300), secs(121), secs(18), secs(120), 9, 42).unwrap_err();
        assert!(matches!(err, BridgeError::Upstream(_)), "got {err:?}");
        assert!(err.to_string().contains("42 bytes"), "got: {err}");
        // And inside the idle budget it keeps waiting.
        assert_eq!(
            turn_watchdog(3, secs(300), secs(10), secs(18), secs(120), 9, 42).unwrap(),
            secs(110)
        );
    }

    #[test]
    fn watchdog_defaults_and_env_overrides() {
        assert_eq!(first_frame_timeout(), Duration::from_secs(30));
        assert_eq!(
            first_frame_timeout_for("gemini-4-neon", 2),
            Duration::from_secs(135)
        );
        assert_eq!(
            first_frame_timeout_for("gemini-4-carbon", 1),
            Duration::from_secs(135)
        );
        assert_eq!(idle_timeout(), READ_IDLE_TIMEOUT);
        // Out-of-range values fall back to the default rather than disabling it.
        assert_eq!(
            env_secs("__GUB_TEST_MISSING__", FIRST_FRAME_TIMEOUT, 3, 120),
            FIRST_FRAME_TIMEOUT
        );
    }

    #[test]
    fn extra_header_file_must_be_private() {
        let dir = std::env::temp_dir().join(format!("gub-xhdr-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("headers");
        std::fs::write(&path, "X-Server-Token: secret-token\n").unwrap();
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(
            read_extra_headers(&path).is_empty(),
            "a world-readable token file must be refused"
        );
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(
            read_extra_headers(&path),
            vec![("X-Server-Token".to_owned(), "secret-token".to_owned())]
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn framing_frames_do_not_count_as_progress() {
        // The `noop`/`CgA=` handshake frames, an empty channel message, AND an
        // early conversation-id-only ack frame must not disarm the first-frame
        // watchdog: only actual model output (text/thoughts) or completion
        // (token/close) counts as progress.
        let mut state = TurnState::default();
        state.absorb("[[1,[\"noop\"]]]");
        state.absorb("[[2,[\"CgA=\"]]]");

        let mut conversation = Writer::new();
        conversation.string(1, "c_only_ack");
        let mut reply = Writer::new();
        reply.message(2, &conversation);
        let mut l4 = Writer::new();
        l4.message(4, &reply);
        let mut l3 = Writer::new();
        l3.message(4, &l4);
        let mut l2 = Writer::new();
        l2.message(1, &l3);
        let mut l1 = Writer::new();
        l1.message(7, &l2);
        let mut chunk = Writer::new();
        chunk.message(2, &l1);
        let cid_only = serde_json::json!([[
            3,
            [base64::engine::general_purpose::STANDARD.encode(chunk.as_slice())]
        ]]);
        state.absorb(&serde_json::to_string(&cid_only).unwrap());
        assert_eq!(state.conversation_id, "c_only_ack");
        assert_eq!(
            state.progressed, 0,
            "framing and cid-only ack frames must not disarm the first-frame watchdog"
        );
    }

    #[test]
    fn text_cid_and_token_are_extracted_from_a_frame() {
        // Shape copied from a live stream, keeping only the fields the client
        // reads: `2.7.1.4.4` =
        //   {2: {1: "c_...", 2: "r_..."},
        //    5: {1: "rc_...", 2: {1: "<text>"}},
        //    26: "<continuation token>"}
        let mut text = Writer::new();
        text.string(1, "pong");
        let mut candidate = Writer::new();
        candidate.string(1, "rc_3956b145bb19b723").message(2, &text);
        let mut conversation = Writer::new();
        conversation.string(1, "c_7b0b4d2a38e59131");
        conversation.string(2, "r_371e804a7fb8285f");
        let mut reply = Writer::new();
        reply.message(2, &conversation);
        reply.message(5, &candidate);
        reply.string(26, "AwAAAAAAAAAQANM7mBjXKZTJrH-AJho");

        let mut level4 = Writer::new(); // `.4.4`
        level4.message(4, &reply);
        let mut level3 = Writer::new(); // `.1.4`
        level3.message(4, &level4);
        let mut level2 = Writer::new(); // `.7.1`
        level2.message(1, &level3);
        let mut level1 = Writer::new(); // `.2.7`
        level1.message(7, &level2);
        let mut chunk = Writer::new(); // `.2`
        chunk.message(2, &level1);

        let frame = serde_json::json!([[
            5,
            [base64::engine::general_purpose::STANDARD.encode(chunk.as_slice())]
        ]]);
        let mut state = TurnState::default();
        state.absorb(&serde_json::to_string(&frame).unwrap());
        assert_eq!(state.text, "pong");
        assert_eq!(state.conversation_id, "c_7b0b4d2a38e59131");
        assert_eq!(state.token, "AwAAAAAAAAAQANM7mBjXKZTJrH-AJho");
        assert!(state.closed, "the token frame marks the end of the turn");
    }

    #[test]
    fn frame_reader_rejects_oversized_frame_header() {
        let mut reader = FrameReader::new();
        let bogus = format!("{}\n14\n[[1,[\"noop\"]]]", MAX_FRAME_BYTES + 1);
        let frames = reader.push(bogus.as_bytes());
        assert_eq!(frames, vec!["[[1,[\"noop\"]]]".to_owned()]);
    }

    #[test]
    fn long_poll_http_status_preserves_quota_and_auth_classification() {
        assert!(matches!(
            classify_http_status("stream", reqwest::StatusCode::TOO_MANY_REQUESTS, ""),
            BridgeError::Quota(_)
        ));
        assert!(matches!(
            classify_http_status("stream", reqwest::StatusCode::UNAUTHORIZED, ""),
            BridgeError::Auth(_)
        ));
        assert!(matches!(
            classify_http_status("stream", reqwest::StatusCode::FORBIDDEN, ""),
            BridgeError::Auth(_)
        ));
        assert!(matches!(
            classify_http_status("stream", reqwest::StatusCode::BAD_GATEWAY, "oops"),
            BridgeError::Upstream(_)
        ));
    }

    #[test]
    fn turn_state_extracts_live_slot_38_thoughts_and_counts_as_progress() {
        let mut t_inner = Writer::new();
        t_inner.string(1, "**Thinking step**\nChecking primes.");
        let mut slot38 = Writer::new();
        slot38.message(1, &t_inner);
        let mut candidate = Writer::new();
        candidate.string(1, "rc_123").message(38, &slot38);
        let mut reply = Writer::new();
        reply.message(5, &candidate);

        let mut l4 = Writer::new();
        l4.message(4, &reply);
        let mut l3 = Writer::new();
        l3.message(4, &l4);
        let mut l2 = Writer::new();
        l2.message(1, &l3);
        let mut l1 = Writer::new();
        l1.message(7, &l2);
        let mut chunk = Writer::new();
        chunk.message(2, &l1);

        let frame = serde_json::json!([[
            6,
            [base64::engine::general_purpose::STANDARD.encode(chunk.as_slice())]
        ]]);
        let mut state = TurnState::default();
        state.absorb(&serde_json::to_string(&frame).unwrap());
        assert_eq!(state.thoughts, "**Thinking step**\nChecking primes.");
        assert_eq!(
            state.progressed, 1,
            "thoughts frame must disarm first-frame watchdog"
        );
        assert_eq!(
            state.last_aid, 6,
            "sequence id must be tracked for AID long-poll reconnects"
        );
        assert!(!state.closed);
    }

    #[test]
    fn turn_state_tracks_monotonic_last_aid_across_frames() {
        let mut state = TurnState::default();
        state.absorb(r#"[[1,["noop"]]]"#);
        assert_eq!(state.last_aid, 1);
        state.absorb(r#"[[42,["noop"]],[43,["CgA="]]]"#);
        assert_eq!(state.last_aid, 43);
        // Out-of-order lower seq must never regress `last_aid`.
        state.absorb(r#"[[5,["noop"]]]"#);
        assert_eq!(state.last_aid, 43);
    }

    #[test]
    fn title_frame_does_not_close_before_continuation_token_frame() {
        // Regression: on 4 Neon the title frame (`2.7.1.4.4.11`) arrives ~90ms
        // before the continuation-token frame (`2.7.1.4.4.26`). Setting `closed`
        // on the title frame caused `stream()` to break before reading the token,
        // silently breaking thread continuation!
        let make_frame = |seq: u64, reply: &Writer| -> String {
            let mut l4 = Writer::new();
            l4.message(4, reply);
            let mut l3 = Writer::new();
            l3.message(4, &l4);
            let mut l2 = Writer::new();
            l2.message(1, &l3);
            let mut l1 = Writer::new();
            l1.message(7, &l2);
            let mut chunk = Writer::new();
            chunk.message(2, &l1);
            serde_json::to_string(&serde_json::json!([[
                seq,
                [base64::engine::general_purpose::STANDARD.encode(chunk.as_slice())]
            ]]))
            .unwrap()
        };

        let mut text = Writer::new();
        text.string(1, "stored");
        let mut cand = Writer::new();
        cand.string(1, "rc_1").message(2, &text);
        let mut r_text = Writer::new();
        r_text.message(5, &cand);

        let mut r_title = Writer::new();
        r_title.string(11, "Secret Code");

        let mut r_tok = Writer::new();
        r_tok.string(26, "AwAAAAAAAAAQTOKEN");

        let mut state = TurnState::default();
        state.absorb(&make_frame(10, &r_text));
        state.absorb(&make_frame(11, &r_title));
        assert!(state.saw_title);
        assert!(
            !state.closed,
            "title frame must NOT close the stream before the token frame arrives"
        );
        state.absorb(&make_frame(12, &r_tok));
        assert!(state.closed);
        assert_eq!(state.token, "AwAAAAAAAAAQTOKEN");
    }

    #[test]
    fn adaptive_first_frame_timeout_scales_by_model_and_thinking() {
        // Ensure defaults scale properly when env override is unset.
        if std::env::var("GEMINI_BRIDGE_WC_FIRST_FRAME_SECS").is_err() {
            assert_eq!(first_frame_timeout_for("gemini-4-neon", 1), FIRST_FRAME_LOW);
            assert_eq!(
                first_frame_timeout_for("gemini-4-neon", 4),
                FIRST_FRAME_MEDIUM
            );
            assert_eq!(
                first_frame_timeout_for("gemini-4-neon", 2),
                FIRST_FRAME_HIGH
            );
            assert_eq!(
                first_frame_timeout_for("gemini-4-carbon", 1),
                FIRST_FRAME_CARBON
            );
            assert_eq!(
                first_frame_timeout_for("gemini-carbon", 2),
                FIRST_FRAME_CARBON
            );
        }
    }
}
