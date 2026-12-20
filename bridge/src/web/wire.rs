//! Wire format for the Gemini web app (`gemini.google.com`), ported from the
//! reference `gemini_web_image/protocol.py` + `client.py` (both reconstructed
//! from live traffic and cross-checked against HanaokaYuzu/Gemini-API).
//!
//! The two endpoints that matter:
//! * `StreamGenerate` — the POST that produces a reply (text, thoughts, images).
//! * `batchexecute` — Google's generic RPC channel (account status / models).
//!
//! JSPB payloads are positional arrays: field *n* is at index *n*. Nothing here
//! touches the network.

use serde_json::{json, Value};

pub const GEMINI_ORIGIN: &str = "https://gemini.google.com";
pub const APP_URL: &str = "https://gemini.google.com/app?hl=en";
pub const STREAM_GENERATE_URL: &str =
    "https://gemini.google.com/_/BardChatUi/data/assistant.lamda.BardFrontendService/StreamGenerate";
pub const BATCH_EXECUTE_URL: &str = "https://gemini.google.com/_/BardChatUi/data/batchexecute";

pub const MODEL_HEADER_KEY: &str = "x-goog-ext-525001261-jspb";

pub const RPC_GET_USER_STATUS: &str = "otAQ7b";

/// Reasoning levels of the web app's menu and their wire value (slot 80 + model
/// header). Read from the app 2026-11-28: low 1, medium 4, high 2.
pub fn thinking_wire(level: &str) -> i64 {
    match level {
        "medium" => 4,
        "high" => 2,
        _ => 1,
    }
}

// -- Session bootstrap tokens -------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct PageTokens {
    pub access_token: String, // SNlM0e (XSRF `at`)
    pub build_label: String,  // cfb2h (`bl`)
    pub session_id: String,   // FdrFJe (`f.sid`)
    pub language: String,     // TuX5cc
    pub push_id: String,      // qKIAYe
}

fn extract_token(html: &str, key: &str) -> Option<String> {
    // Matches `"<key>":"<value>"` with the value not containing a quote.
    let needle = format!("\"{key}\":\"");
    let start = html.find(&needle)? + needle.len();
    let rest = &html[start..];
    let end = rest.find('"')?;
    Some(rest[..end].to_owned())
}

pub fn parse_page_tokens(html: &str) -> PageTokens {
    PageTokens {
        access_token: extract_token(html, "SNlM0e").unwrap_or_default(),
        build_label: extract_token(html, "cfb2h").unwrap_or_default(),
        session_id: extract_token(html, "FdrFJe").unwrap_or_default(),
        language: extract_token(html, "TuX5cc").unwrap_or_default(),
        push_id: extract_token(html, "qKIAYe").unwrap_or_default(),
    }
}

// -- Models -------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct WebModel {
    pub model_id: String,
    pub name: String,
    pub display_name: String,
    pub description: String,
    pub model_number: i64,
    pub capacity: i64,
    pub capacity_field: i64,
    pub aliases: Vec<String>,
    /// Routing key of the WebChannel protocol (`processSession` payload, field 2
    /// of the envelope header). Confirmed live 2026-12-12 per mode.
    pub model_hash: String,
    /// Numeric model id of the WebChannel payload (field 80).
    pub wc_id: u64,
}

/// Model catalog of the WebChannel generation path, captured live on 2026-12-12
/// from `processSession` payloads of the logged-in web app (one capture per mode
/// in the mode menu). `(served name, display name, hash, numeric id)`.
///
/// The plain `Hydrogen` ("auto") mode reuses the `4 Hydrogen` hash and id: the
/// picker only changes the thinking level, not the model.
pub const WC_CATALOG: &[(&str, &str, &str, u64)] = &[
    ("gemini-4-hydrogen", "4 Hydrogen", "56fdd199312815e2", 1),
    ("gemini-4-neon", "4 Neon", "797f3d0293f288ad", 3),
    ("gemini-4-carbon", "4 Carbon", "95a4c0abcba24364", 8),
];

/// The static WebChannel catalog as [`WebModel`]s (used when the account's
/// `otAQ7b` model list is empty or still uses the old names).
pub fn wc_catalog() -> Vec<WebModel> {
    WC_CATALOG
        .iter()
        .map(|(name, display, hash, id)| WebModel {
            model_id: (*name).to_owned(),
            name: (*name).to_owned(),
            display_name: (*display).to_owned(),
            description: String::new(),
            model_number: 1,
            capacity: 1,
            capacity_field: 12,
            aliases: vec![
                (*name).to_owned(),
                (*display).to_ascii_lowercase(),
                (*display).to_ascii_lowercase().replace(' ', "-"),
                format!("gemini-{}", display.to_ascii_lowercase().replace(' ', "-")),
            ],
            model_hash: (*hash).to_owned(),
            wc_id: *id,
        })
        .collect()
}

/// Merge the static WebChannel catalog into a discovered model list, keeping the
/// discovered entries (they carry the account's own names) and appending any
/// catalog model the account did not list.
pub fn merge_wc_catalog(models: &mut Vec<WebModel>) {
    // First fill in the routing key of discovered models that predate the
    // WebChannel catalog (the `otAQ7b` list has no hash). Note that newer
    // builds put the mode name ("4 Hydrogen", "4 Neon", "4 Carbon") into
    // `description` while `display_name` holds a tagline ("Everyday help").
    for model in models.iter_mut() {
        if !model.model_hash.is_empty() {
            continue;
        }
        let name = model.name.to_ascii_lowercase();
        let display = model.display_name.to_ascii_lowercase();
        let desc = model.description.to_ascii_lowercase();
        if let Some((_, _, hash, id)) = WC_CATALOG.iter().find(|(cat_name, cat_display, _, _)| {
            let cat_disp_low = cat_display.to_ascii_lowercase();
            name == *cat_name
                || display == cat_disp_low
                || desc == cat_disp_low
                || (matches!(name.as_str(), "gemini-auto" | "gemini-helium" | "gemini-4-helium" | "gemini-гелий")
                    && *cat_name == "gemini-4-hydrogen")
                || (name == "gemini-neon" && *cat_name == "gemini-4-neon")
                || (name == "gemini-carbon" && *cat_name == "gemini-4-carbon")
        }) {
            model.model_hash = (*hash).to_owned();
            model.wc_id = *id;
        }
    }
    for candidate in wc_catalog() {
        let already = models.iter().any(|m| {
            m.name.eq_ignore_ascii_case(&candidate.name)
                || m.display_name.eq_ignore_ascii_case(&candidate.display_name)
                || m.description.eq_ignore_ascii_case(&candidate.display_name)
                || (!m.model_hash.is_empty() && m.model_hash == candidate.model_hash)
        });
        if !already {
            models.push(candidate);
        }
    }
}

impl WebModel {
    /// Serialise the `x-goog-ext-525001261-jspb` header for this model.
    pub fn header_value(&self, thinking_level: i64, session_id: &str) -> String {
        let mut h: Vec<Value> = vec![
            json!(1),
            Value::Null,
            Value::Null,
            Value::Null,
            json!(self.model_id),
            Value::Null,
            Value::Null,
            json!(0),
            json!([4, 5, 6, 8]),
            Value::Null,
            Value::Null,
        ];
        if self.capacity_field == 13 {
            h.push(Value::Null);
            h.push(json!(self.capacity));
        } else {
            h.push(json!(self.capacity));
        }
        h.push(Value::Null);
        h.push(Value::Null);
        h.push(json!(self.model_number));
        h.push(json!(thinking_level));
        h.push(json!(session_id));
        serde_json::to_string(&h).unwrap_or_default()
    }

    pub fn matches(&self, name: &str) -> bool {
        let n = name.trim().to_ascii_lowercase();
        n == self.name.to_ascii_lowercase()
            || n == self.model_id.to_ascii_lowercase()
            || self.aliases.iter().any(|a| a.to_ascii_lowercase() == n)
    }
}

fn compute_capacity(tier_flags: &[Value], capability_flags: &[Value]) -> (i64, i64) {
    let has = |arr: &[Value], n: i64| arr.iter().any(|v| v.as_i64() == Some(n));
    if has(tier_flags, 21) {
        return (1, 13);
    }
    if has(tier_flags, 22) {
        return (2, 13);
    }
    if has(capability_flags, 115) {
        return (4, 12);
    }
    if has(tier_flags, 16) || has(capability_flags, 106) {
        return (3, 12);
    }
    if has(tier_flags, 8) || has(capability_flags, 19) {
        (2, 12)
    } else {
        (1, 12)
    }
}

fn model_from_entry(entry: &Value, capacity: i64, capacity_field: i64) -> Option<WebModel> {
    let model_id = at(entry, &[0])?.as_str()?.to_owned();
    if model_id.is_empty() {
        return None;
    }
    let category = at(entry, &[1])
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| at(entry, &[10]).and_then(Value::as_str))
        .unwrap_or("")
        .to_owned();
    let display = at(entry, &[11])
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| at(entry, &[19]).and_then(Value::as_str))
        .or_else(|| at(entry, &[1]).and_then(Value::as_str))
        .unwrap_or(&model_id)
        .to_owned();
    let description = at(entry, &[12])
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| at(entry, &[2]).and_then(Value::as_str))
        .unwrap_or("")
        .to_owned();
    let model_number = at(entry, &[17])
        .and_then(Value::as_i64)
        .or_else(|| at(entry, &[9]).and_then(Value::as_i64))
        .unwrap_or(1);
    let slug = {
        let base = if !category.is_empty() {
            &category
        } else {
            &display
        };
        base.trim().to_ascii_lowercase().replace(' ', "-")
    };
    let name = if slug.is_empty() {
        format!("gemini-{model_id}")
    } else {
        format!("gemini-{slug}")
    };
    let mut aliases: Vec<String> = vec![
        model_id.to_ascii_lowercase(),
        name.clone(),
        category.to_ascii_lowercase(),
        display.to_ascii_lowercase(),
    ];
    let extra: Vec<String> = aliases.iter().map(|a| a.replace(' ', "-")).collect();
    aliases.extend(extra);
    aliases.retain(|a| !a.is_empty());
    aliases.sort();
    aliases.dedup();
    Some(WebModel {
        model_id,
        name,
        display_name: display,
        description,
        model_number,
        capacity,
        capacity_field,
        aliases,
        model_hash: String::new(),
        wc_id: 0,
    })
}

/// Parse a GetUserStatus (otAQ7b) batchexecute reply: `(status_code, models)`.
pub fn parse_user_status(frames: &[Value]) -> (Option<i64>, Vec<WebModel>) {
    let mut status = None;
    let mut models = Vec::new();
    for frame in frames {
        for part in iter_parts(frame) {
            let Some(body) = part_payload(&part) else {
                continue;
            };
            if status.is_none() {
                status = at(&body, &[14]).and_then(Value::as_i64);
            }
            if let Some(list) = at(&body, &[15]).and_then(Value::as_array).cloned() {
                let tier = at(&body, &[16])
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let cap = at(&body, &[17])
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let (capacity, capacity_field) = compute_capacity(&tier, &cap);
                for entry in &list {
                    if let Some(m) = model_from_entry(entry, capacity, capacity_field) {
                        models.push(m);
                    }
                }
            }
        }
    }
    (status, models)
}

// -- Generation request -------------------------------------------------------

fn default_metadata() -> Value {
    json!(["", "", "", null, null, null, null, null, null, ""])
}

/// Build the 81-slot request array + its request uuid.
pub fn build_inner_request(
    prompt: &str,
    language: &str,
    model_number: i64,
    temporary: bool,
    thinking_level: i64,
    continuation: Option<&(String, String, String)>, // (cid, rid, rcid)
) -> (Value, String) {
    let mut inner: Vec<Value> = vec![Value::Null; 81];
    inner[0] = json!([prompt, 0, null, null, null, null, 0]);
    inner[1] = json!([language]);
    inner[2] = match continuation {
        Some((cid, rid, rcid)) => json!([cid, rid, rcid, null, null, null, null, null, null, ""]),
        None => default_metadata(),
    };
    inner[6] = json!([1]);
    inner[7] = json!(1); // streaming
    inner[10] = json!(1);
    inner[11] = json!(0);
    inner[17] = json!([[0]]);
    inner[18] = json!(0);
    inner[27] = json!(1);
    inner[30] = json!([4]);
    inner[41] = json!([1]);
    if temporary {
        inner[45] = json!(1);
    }
    inner[53] = json!(0);
    let request_uuid = uuid::Uuid::new_v4().to_string().to_ascii_uppercase();
    inner[59] = json!(request_uuid);
    inner[61] = json!([]);
    inner[68] = json!(1);
    inner[79] = json!(model_number);
    inner[80] = json!(thinking_level);
    (Value::Array(inner), request_uuid)
}

/// A live web conversation we can continue: the `StreamGenerate` triple and the
/// WebChannel conversation id + continuation token.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WebThread {
    pub cid: String,
    pub rid: String,
    pub rcid: String,
    pub token: String,
    pub turns: u32,
}

impl WebThread {
    pub fn triple(&self) -> (String, String, String) {
        (self.cid.clone(), self.rid.clone(), self.rcid.clone())
    }
}

/// `f.req` value for StreamGenerate: `[null, "<inner serialised>"]`.
pub fn stream_freq(inner: &Value) -> String {
    let inner_str = serde_json::to_string(inner).unwrap_or_default();
    serde_json::to_string(&json!([null, inner_str])).unwrap_or_default()
}

/// `f.req` value for a batchexecute single-RPC call.
pub fn batch_freq(rpcid: &str, payload: &str) -> String {
    serde_json::to_string(&json!([[[rpcid, payload, null, "generic"]]])).unwrap_or_default()
}

// -- Response frames ----------------------------------------------------------

/// Incrementally split Google's chunked JSON stream into complete frames. The
/// body opens with `)]}'`, then alternates a byte-length line and one JSON
/// value; the length lines parse as bare numbers and are ignored (only arrays
/// are real frames).
#[derive(Default)]
pub struct FrameScanner {
    buf: String,
    prefix_checked: bool,
}

impl FrameScanner {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn feed(&mut self, chunk: &str) -> Vec<Value> {
        self.buf.push_str(chunk);
        if !self.prefix_checked {
            let trimmed = self.buf.trim_start();
            if trimmed.len() < 4 && ")]}'".starts_with(trimmed) {
                return Vec::new(); // cannot tell yet
            }
            if let Some(rest) = trimmed.strip_prefix(")]}'") {
                self.buf = rest.to_owned();
            }
            self.prefix_checked = true;
        }

        let mut out = Vec::new();
        let mut consumed = 0usize;
        {
            let mut stream = serde_json::Deserializer::from_str(&self.buf).into_iter::<Value>();
            loop {
                match stream.next() {
                    Some(Ok(v)) => {
                        consumed = stream.byte_offset();
                        if v.is_array() {
                            out.push(v);
                        }
                    }
                    Some(Err(e)) if e.is_eof() => break,
                    Some(Err(_)) => {
                        // Make forward progress past unexpected bytes.
                        let off = stream.byte_offset();
                        consumed = if off > consumed { off } else { consumed + 1 };
                        break;
                    }
                    None => break,
                }
            }
        }
        if consumed > self.buf.len() {
            consumed = self.buf.len();
        }
        // Keep from the last char boundary at or before `consumed`.
        while consumed < self.buf.len() && !self.buf.is_char_boundary(consumed) {
            consumed += 1;
        }
        self.buf = self.buf[consumed..].to_owned();
        out
    }
}

/// Walk positional array indices, returning the value at the path.
pub fn at<'a>(value: &'a Value, path: &[usize]) -> Option<&'a Value> {
    let mut cur = value;
    for &i in path {
        cur = cur.as_array()?.get(i)?;
    }
    Some(cur)
}

fn str_at(value: &Value, path: &[usize]) -> Option<String> {
    at(value, path)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

/// A frame part is `["wrb.fr", <rpcid|null>, "<payload json>", ...]`: the payload
/// JSON string is always at index 2 (index 1 is the rpcid for batchexecute, null
/// for StreamGenerate), so detect on index 2.
fn is_part(item: &Value) -> bool {
    item.as_array()
        .map(|a| a.len() >= 3 && a[2].is_string())
        .unwrap_or(false)
}

/// Yield the RPC parts inside one frame (bare part, list of parts, or wrapped).
pub fn iter_parts(frame: &Value) -> Vec<Value> {
    let mut parts = Vec::new();
    if is_part(frame) {
        parts.push(frame.clone());
        return parts;
    }
    if let Some(items) = frame.as_array() {
        for item in items {
            if is_part(item) {
                parts.push(item.clone());
            } else if let Some(inner) = item.as_array() {
                for v in inner {
                    if is_part(v) {
                        parts.push(v.clone());
                    }
                }
            }
        }
    }
    parts
}

/// The decoded payload array of a part: `part[2]` is a JSON string.
pub fn part_payload(part: &Value) -> Option<Value> {
    let raw = at(part, &[2])?.as_str()?;
    serde_json::from_str::<Value>(raw).ok()
}

#[derive(Debug, Clone, Default)]
pub struct WebImage {
    pub url: String,
    pub alt: String,
    pub image_id: String,
    pub kind: String,
}

#[derive(Debug, Clone, Default)]
pub struct WebReply {
    pub text: String,
    pub thoughts: String,
    pub cid: String,
    pub rid: String,
    pub rcid: String,
    /// WebChannel continuation token (`2.7.1.4.4.26` downstream).
    pub token: String,
    pub finished: bool,
    /// Set only when the turn ended by design (upstream close, or the caller's own
    /// stop sequence / token cap). A stream that dies earlier is never `complete`.
    pub complete: bool,
    /// Number of turns this conversation has had on the upstream thread (0 when
    /// the transport does not track it).
    pub turns: u32,
    pub error_code: Option<i64>,
    pub images: Vec<WebImage>,
}

impl WebReply {
    /// Decide whether the turn really ended.
    ///
    /// A stream that stops early — a dropped connection, a proxy timeout, a
    /// truncated body — must surface as an error. Reporting it as a normal
    /// `finish_reason: "stop"` would hand the caller silently truncated text.
    pub fn finish(
        &mut self,
        stopped_by_caller: bool,
        transport: &str,
    ) -> crate::protocol::Result<()> {
        self.complete = stopped_by_caller || self.finished;
        if self.complete {
            // A protocol-level completion with nothing in it is still a failed
            // turn: the caller asked for an answer, not an empty `stop`.
            if !stopped_by_caller && self.text.trim().is_empty() && self.thoughts.trim().is_empty()
            {
                self.complete = false;
                return Err(crate::protocol::BridgeError::SilentTurn(format!(
                    "{transport} completed the turn without any text"
                )));
            }
            return Ok(());
        }
        Err(crate::protocol::BridgeError::Upstream(format!(
            "{transport} stream ended before completion after {} chars of text",
            self.text.chars().count()
        )))
    }

    /// Apply one stream frame to the accumulating reply (mirrors client.py
    /// `_apply_frame`).
    pub fn apply_frame(&mut self, frame: &Value) {
        for part in iter_parts(frame) {
            // Error code at part[5][2][0][1][0].
            if let Some(code) = at(&part, &[5, 2, 0, 1, 0]).and_then(Value::as_i64) {
                self.error_code = Some(code);
                return;
            }
            let Some(payload) = part_payload(&part) else {
                continue;
            };

            if let Some(cid) = str_at(&payload, &[1, 0]) {
                self.cid = cid;
            }
            if let Some(rid) = str_at(&payload, &[1, 1]) {
                self.rid = rid;
            }
            if at(&payload, &[25]).map(Value::is_string).unwrap_or(false) {
                self.finished = true;
            }

            let Some(candidates) = at(&payload, &[4]).and_then(Value::as_array).cloned() else {
                continue;
            };
            for candidate in &candidates {
                let Some(rcid) = str_at(candidate, &[0]) else {
                    continue;
                };
                self.rcid = rcid;

                let mut text = str_at(candidate, &[1, 0]).unwrap_or_default();
                if text.starts_with("https://googleusercontent.com/card_content/") {
                    if let Some(t) = str_at(candidate, &[22, 0]) {
                        text = t;
                    }
                }
                if !text.is_empty() {
                    self.text = text;
                }
                if let Some(thoughts) = str_at(candidate, &[37, 0, 0]) {
                    self.thoughts = thoughts;
                }
                // Generated images: candidate[12][7][*][0][3][3] = url.
                if let Some(gen) = at(candidate, &[12, 7]).and_then(Value::as_array) {
                    for entry in gen {
                        if let Some(url) = str_at(entry, &[0, 3, 3]) {
                            self.images.push(WebImage {
                                url,
                                alt: str_at(entry, &[0, 3, 2]).unwrap_or_default(),
                                image_id: str_at(entry, &[1, 0]).unwrap_or_default(),
                                kind: "generated".into(),
                            });
                        }
                    }
                }
            }
        }
    }
}

/// Error codes carried in the generation stream.
pub fn error_message(code: i64) -> &'static str {
    match code {
        1013 => "temporary error (retry shortly)",
        1037 => "usage limit exceeded for this model",
        1050 => "model does not match the existing conversation",
        1052 => "model header rejected (protocol may have changed)",
        1060 => "IP temporarily blocked",
        _ => "generation failed",
    }
}

/// Account status codes from GetUserStatus.
pub fn account_status(code: i64) -> &'static str {
    match code {
        1000 => "available",
        1016 => "unauthenticated (cookies missing or expired)",
        1021 => "account rejected",
        1033 => "account did not pass trust checks",
        1040 => "terms of service pending",
        1060 => "location rejected",
        _ => "unknown",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::BridgeError;

    #[test]
    fn truncated_reply_is_never_a_clean_stop() {
        let mut reply = WebReply {
            text: "half an ans".into(),
            ..Default::default()
        };
        let err = reply.finish(false, "StreamGenerate").unwrap_err();
        assert!(matches!(err, BridgeError::Upstream(_)), "got {err:?}");
        assert!(!reply.complete);
    }

    #[test]
    fn finished_reply_completes() {
        let mut reply = WebReply {
            text: "done".into(),
            finished: true,
            ..Default::default()
        };
        reply.finish(false, "StreamGenerate").unwrap();
        assert!(reply.complete);
    }

    #[test]
    fn completion_without_any_text_is_an_error() {
        // The transport reports the protocol's end marker but the model produced
        // nothing: an empty `finish_reason: "stop"` would be a lie.
        let mut reply = WebReply {
            finished: true,
            cid: "c_1".into(),
            token: "tok".into(),
            ..Default::default()
        };
        let err = reply.finish(false, "webchannel").unwrap_err();
        assert!(
            matches!(err, BridgeError::SilentTurn(_)),
            "empty completion must be a silent-turn error, got {err:?}"
        );
        assert!(!reply.complete);
        // A caller-side stop with no text was requested by the caller, not faked.
        let mut stopped = WebReply::default();
        stopped.finish(true, "webchannel").unwrap();
    }

    #[test]
    fn caller_side_stop_is_a_clean_end() {
        // A stop sequence or `max_tokens` cap makes us hang up early on purpose.
        let mut reply = WebReply {
            text: "cut".into(),
            ..Default::default()
        };
        reply.finish(true, "webchannel").unwrap();
        assert!(reply.complete);
    }

    #[test]
    fn catalog_has_the_live_hashes() {
        let catalog = wc_catalog();
        let by_name = |n: &str| catalog.iter().find(|m| m.name == n).cloned().unwrap();
        assert_eq!(by_name("gemini-4-neon").model_hash, "797f3d0293f288ad");
        assert_eq!(by_name("gemini-4-neon").wc_id, 3);
        assert_eq!(by_name("gemini-4-hydrogen").model_hash, "56fdd199312815e2");
        assert_eq!(by_name("gemini-4-hydrogen").wc_id, 1);
        assert_eq!(by_name("gemini-4-carbon").model_hash, "95a4c0abcba24364");
        assert_eq!(by_name("gemini-4-carbon").wc_id, 8);
    }

    #[test]
    fn catalog_merge_keeps_discovered_models_and_fills_hashes() {
        let mut models = vec![]; // nothing from `otAQ7b`, as on the current build
        merge_wc_catalog(&mut models);
        assert_eq!(models.len(), 3);

        // A discovered model with the same display name must not be duplicated.
        let mut models = vec![WebModel {
            model_id: "abc".into(),
            name: "gemini-neon".into(),
            display_name: "4 Neon".into(),
            description: String::new(),
            model_number: 1,
            capacity: 1,
            capacity_field: 12,
            aliases: vec!["gemini-neon".into()],
            model_hash: String::new(),
            wc_id: 0,
        }];
        merge_wc_catalog(&mut models);
        assert_eq!(models.len(), 3);
        assert_eq!(models[0].model_hash, "797f3d0293f288ad");
        assert_eq!(models[0].wc_id, 3);

        // Live 2026-12-12 `otAQ7b` shape: display_name is a tagline ("Everyday help")
        // while the mode label ("4 Hydrogen" / "4 Neon" / "4 Carbon") is in description.
        let mut live = vec![
            WebModel {
                model_id: "auto".into(),
                name: "gemini-auto".into(),
                display_name: "Auto".into(),
                description: "Adapts to your needs".into(),
                model_number: 1,
                capacity: 1,
                capacity_field: 12,
                aliases: vec!["gemini-auto".into()],
                model_hash: String::new(),
                wc_id: 0,
            },
            WebModel {
                model_id: "h".into(),
                name: "gemini-4-hydrogen".into(),
                display_name: "Everyday help".into(),
                description: "4 Hydrogen".into(),
                model_number: 1,
                capacity: 1,
                capacity_field: 12,
                aliases: vec!["gemini-4-hydrogen".into()],
                model_hash: String::new(),
                wc_id: 0,
            },
            WebModel {
                model_id: "n".into(),
                name: "gemini-neon".into(),
                display_name: "Deeper analysis".into(),
                description: "4 Neon".into(),
                model_number: 1,
                capacity: 1,
                capacity_field: 12,
                aliases: vec!["gemini-neon".into()],
                model_hash: String::new(),
                wc_id: 0,
            },
            WebModel {
                model_id: "c".into(),
                name: "gemini-carbon".into(),
                display_name: "Code & complex work".into(),
                description: "4 Carbon".into(),
                model_number: 1,
                capacity: 1,
                capacity_field: 12,
                aliases: vec!["gemini-carbon".into()],
                model_hash: String::new(),
                wc_id: 0,
            },
        ];
        merge_wc_catalog(&mut live);
        assert_eq!(
            live.len(),
            4,
            "no duplicates when all modes are already discovered"
        );
        assert_eq!(live[0].model_hash, "56fdd199312815e2");
        assert_eq!(live[0].wc_id, 1);
        assert_eq!(live[1].model_hash, "56fdd199312815e2");
        assert_eq!(live[1].wc_id, 1);
        assert_eq!(live[2].model_hash, "797f3d0293f288ad");
        assert_eq!(live[2].wc_id, 3);
        assert_eq!(live[3].model_hash, "95a4c0abcba24364");
        assert_eq!(live[3].wc_id, 8);
    }
}
