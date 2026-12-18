//! AI Studio `GenerateContent` streamed jspb decoder.
//!
//! The upstream body is a JSON array whose first element is itself an array of
//! frames delivered incrementally: `[[FRAME,FRAME,...],...]`. Frames contain
//! *sparse* arrays (`[null,"P"]` is sent as `[,\"P\"]`), so a pre-pass fills
//! holes with `null` before any parsing. Each frame is `[[candidates], ...]`
//! where `candidates[0] = [content, finishReason, ...]` and
//! `content = [parts, "model"]`. Ported from AIStudio2API `decoder.go`,
//! `event.go`, `generate.go`.

use crate::protocol::{BridgeError, Reply, ToolCall, Usage};
use serde_json::Value;
use std::collections::HashMap;

/// Incremental frame splitter over a byte stream.
///
/// The body is `[[FRAME,FRAME,...],TAIL]`. Frames arrive incrementally and may
/// contain sparse holes, which are filled with `null` on the fly. Every
/// complete frame (depth-2 value inside the root's first element) is emitted.
pub struct FrameSplitter {
    /// Current frame being accumulated (after hole filling).
    current: Vec<u8>,
    /// Depth inside the current frame (0 = not inside a frame).
    depth: usize,
    /// Root structure: 0 = before `[[`, 1 = after first `[`, 2 = inside the
    /// frame list, 3 = frame list closed (tail).
    stage: usize,
    in_string: bool,
    escaped: bool,
    /// Last significant byte of the current frame (for hole detection).
    previous: u8,
    finished: bool,
    frames: usize,
}

impl FrameSplitter {
    pub fn new() -> Self {
        Self {
            current: Vec::with_capacity(16 << 10),
            depth: 0,
            stage: 0,
            in_string: false,
            escaped: false,
            previous: 0,
            finished: false,
            frames: 0,
        }
    }

    /// Feed raw bytes; returns every frame that became complete.
    pub fn feed(&mut self, chunk: &[u8]) -> Result<Vec<Value>, BridgeError> {
        let mut out = Vec::new();
        for &b in chunk {
            if self.stage == 0 {
                if b.is_ascii_whitespace() {
                    continue;
                }
                if b != b'[' {
                    return Err(BridgeError::Upstream(
                        "GenerateContent stream: expected root array".into(),
                    ));
                }
                self.stage = 1;
                continue;
            }
            if self.stage == 1 {
                if b.is_ascii_whitespace() {
                    continue;
                }
                if b != b'[' {
                    return Err(BridgeError::Upstream(
                        "GenerateContent stream: expected frame array".into(),
                    ));
                }
                self.stage = 2;
                continue;
            }
            if self.stage >= 3 {
                // Tail (stream status). Nothing more to decode.
                self.finished = true;
                break;
            }
            if self.depth == 0 {
                if b.is_ascii_whitespace() || b == b',' {
                    continue;
                }
                if b == b']' {
                    self.stage = 3;
                    self.finished = true;
                    break;
                }
                if b != b'[' {
                    return Err(BridgeError::Upstream(format!(
                        "GenerateContent stream: unexpected byte {b:?} at frame start"
                    )));
                }
                self.current.clear();
                self.depth = 1;
                self.in_string = false;
                self.escaped = false;
                self.previous = b'[';
                self.current.push(b);
                continue;
            }
            // Inside a frame.
            if self.in_string {
                self.current.push(b);
                if self.escaped {
                    self.escaped = false;
                } else if b == b'\\' {
                    self.escaped = true;
                } else if b == b'"' {
                    self.in_string = false;
                }
                continue;
            }
            let hole = (b == b',' && (self.previous == b'[' || self.previous == b','))
                || (b == b']' && self.previous == b',');
            if hole {
                self.current.extend_from_slice(b"null");
                if b == b']' {
                    self.current.push(b']');
                    self.previous = b']';
                    self.depth -= 1;
                    if self.depth == 0 {
                        self.frames += 1;
                        out.push(parse_frame(&self.current)?);
                    }
                    continue;
                }
            }
            self.current.push(b);
            if !b.is_ascii_whitespace() {
                self.previous = b;
            }
            match b {
                b'"' => self.in_string = true,
                b'[' | b'{' => self.depth += 1,
                b']' | b'}' => {
                    self.depth -= 1;
                    if self.depth == 0 {
                        self.frames += 1;
                        out.push(parse_frame(&self.current)?);
                    }
                }
                _ => {}
            }
        }
        Ok(out)
    }

    pub fn finished(&self) -> bool {
        self.finished
    }

    pub fn frames(&self) -> usize {
        self.frames
    }
}

fn parse_frame(raw: &[u8]) -> Result<Value, BridgeError> {
    serde_json::from_slice(raw).map_err(|e| {
        BridgeError::Upstream(format!(
            "GenerateContent frame: {e}: {}",
            String::from_utf8_lossy(&raw[..raw.len().min(200)])
        ))
    })
}

/// Fill sparse holes in a frame slice: `[,` → `[null,`, `,]` → `,null]`, `,,` → `,null,`.
pub fn fill_holes(raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(raw.len() + 16);
    let mut in_string = false;
    let mut escaped = false;
    let mut previous = 0u8;
    for &b in raw {
        if in_string {
            out.push(b);
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_string = false;
            }
            continue;
        }
        let empty = (b == b',' && (previous == b'[' || previous == b','))
            || (b == b']' && previous == b',');
        if empty {
            out.extend_from_slice(b"null");
            if b == b']' {
                out.push(b']');
                previous = b']';
                continue;
            }
        }
        out.push(b);
        if !b.is_ascii_whitespace() {
            previous = b;
        }
    }
    out
}

/// Decode one frame (already a parsed JSON array) into a `Reply` delta.
/// Returns `None` for frames carrying no candidate (e.g. prompt feedback).
pub struct FrameDecoder {
    pub finished: bool,
    frames: usize,
    usage: Option<Usage>,
    reasoning: String,
    text: String,
    calls: Vec<ToolCall>,
    images: Vec<String>,
    finish_reason: Option<String>,
    finish_message: String,
    /// AI Studio turn token from frame field 8 — used for continuation.
    turn_token: String,
    response_id: String,
    /// Model turns recorded by this process, keyed by rolling digest.
    #[allow(dead_code)]
    turns: HashMap<String, StoredTurn>,
    /// Rolling digest of the conversation so far (tip of the turn chain).
    #[allow(dead_code)]
    tip: String,
    pub last_frame: Value,
    #[allow(dead_code)]
    safety_ratings: Vec<Value>,
}

#[derive(Clone)]
pub struct StoredTurn {
    pub parts: Vec<crate::protocol::Part>,
    pub turn_token: String,
}

impl FrameDecoder {
    pub fn new() -> Self {
        Self {
            finished: false,
            frames: 0,
            usage: None,
            reasoning: String::new(),
            text: String::new(),
            calls: Vec::new(),
            images: Vec::new(),
            finish_reason: None,
            finish_message: String::new(),
            turn_token: String::new(),
            response_id: String::new(),
            turns: HashMap::new(),
            tip: String::new(),
            last_frame: Value::Null,
            safety_ratings: Vec::new(),
        }
    }

    pub fn frames(&self) -> usize {
        self.frames
    }

    pub fn turn_token(&self) -> &str {
        &self.turn_token
    }

    /// Feed a parsed frame; returns true when the finish frame was seen.
    pub fn decode(&mut self, frame: &Value) -> Result<bool, BridgeError> {
        self.frames += 1;
        self.last_frame = frame.clone();
        let Some(frame) = frame.as_array() else {
            return Err(protocol_error("$[0][]", "expected array", &self.last_frame));
        };
        if frame.is_empty() {
            return Err(protocol_error("$[0][]", "empty frame", &self.last_frame));
        }
        if frame[0].is_null() {
            // Prompt feedback: input blocked.
            if let Some(feedback) = frame.get(1).filter(|v| !v.is_null()) {
                let reason = feedback
                    .as_array()
                    .and_then(|a| a.first())
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                let message = feedback
                    .as_array()
                    .and_then(|a| a.get(2))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let reason = prompt_block_reason(reason);
                return Err(match reason {
                    "safety" | "blocklist" | "prohibited_content" => BridgeError::InvalidRequest(
                        format!("AI Studio rejected the input: {reason}: {message}"),
                    ),
                    other => BridgeError::Upstream(format!(
                        "AI Studio prompt feedback: {other}: {message}"
                    )),
                });
            }
            return Ok(false);
        }
        let candidates = frame[0].as_array().ok_or_else(|| {
            protocol_error("$[0][][0]", "expected candidates array", &self.last_frame)
        })?;
        if candidates.len() != 1 {
            return Err(protocol_error(
                "$[0][][0]",
                "candidate count is not 1",
                &self.last_frame,
            ));
        }
        let candidate = candidates[0].as_array().ok_or_else(|| {
            protocol_error("$[0][][0][0]", "expected candidate", &self.last_frame)
        })?;
        let finish_raw = candidate.get(1);
        let frame_token = candidate.get(8).and_then(Value::as_str).unwrap_or("");
        let mut new_text = String::new();
        if let Some(content) = candidate.first().filter(|c| !c.is_null()) {
            let content = content.as_array().ok_or_else(|| {
                protocol_error("$[0][][0][0][0]", "expected content", &self.last_frame)
            })?;
            let role = content.get(1).and_then(Value::as_str).unwrap_or("");
            if role != "model" {
                return Err(protocol_error(
                    "$[0][][0][0][0][1]",
                    "response role is not model",
                    &self.last_frame,
                ));
            }
            if let Some(parts) = content
                .first()
                .filter(|p| !p.is_null())
                .and_then(Value::as_array)
            {
                for part in parts {
                    let part = part.as_array().ok_or_else(|| {
                        protocol_error("$[0][][0][0][0][0][]", "expected part", &self.last_frame)
                    })?;
                    // The thought flag arrives as jspb `1`/`true` (or null when unset).
                    let thought = part.get(12).map_or(false, |v| {
                        v.as_bool().unwrap_or(false) || v.as_i64() == Some(1)
                    });
                    let signature = part.get(14).and_then(Value::as_str).unwrap_or("");
                    if let Some(text) = part.get(1).and_then(Value::as_str) {
                        if !text.is_empty() {
                            if thought {
                                self.reasoning.push_str(text);
                            } else {
                                new_text.push_str(text);
                                self.text.push_str(text);
                            }
                        }
                    }
                    if let Some(inline) = part.get(2).and_then(Value::as_array) {
                        if let (Some(mime), Some(data)) = (
                            inline.first().and_then(Value::as_str),
                            inline.get(1).and_then(Value::as_str),
                        ) {
                            self.images.push(format!("data:{mime};base64,{data}"));
                        }
                    }
                    if let Some(call) = part.get(10).and_then(Value::as_array) {
                        let name = call.first().and_then(Value::as_str).unwrap_or("");
                        let id = call.get(2).and_then(Value::as_str).unwrap_or("");
                        let args = call.get(1).cloned().unwrap_or(Value::Null);
                        self.calls.push(ToolCall {
                            id: if id.is_empty() {
                                format!("call_{}", self.calls.len())
                            } else {
                                id.to_owned()
                            },
                            name: name.to_owned(),
                            arguments: decode_wire_struct(args),
                            thought_signature: (!signature.is_empty())
                                .then_some(signature.to_owned()),
                        });
                    }
                }
            }
        }
        let turn_token = frame
            .get(7)
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        if !turn_token.is_empty() {
            self.turn_token = turn_token.clone();
            self.response_id = turn_response_id(&turn_token);
        }
        if let Some(usage_raw) = frame.get(2).filter(|v| !v.is_null()) {
            if let Some(usage) = decode_usage(usage_raw) {
                self.usage = Some(usage);
            }
        }
        if let Some(code) = finish_raw.and_then(Value::as_i64) {
            let reason = finish_reason(code);
            let message = candidate.get(3).and_then(Value::as_str).unwrap_or("");
            if !self.finished {
                self.finish_reason = Some(reason.to_owned());
                self.finish_message = message.to_owned();
                self.finished = true;
            }
        }
        if let Some(ratings) = candidate.get(4).filter(|v| !v.is_null()) {
            self.safety_ratings = ratings.as_array().cloned().unwrap_or_default();
        }
        let _ = frame_token;
        Ok(self.finished)
    }

    pub fn into_reply(self) -> Reply {
        Reply {
            text: self.text,
            reasoning: self.reasoning,
            calls: self.calls,
            usage: self.usage.unwrap_or_default(),
            finish_reason: self.finish_reason.unwrap_or_else(|| "stop".into()),
            images: self
                .images
                .into_iter()
                .map(|url| crate::protocol::GeneratedImage {
                    url,
                    alt: String::new(),
                    image_id: String::new(),
                    cid: String::new(),
                    rid: String::new(),
                    rcid: String::new(),
                    kind: "inline".into(),
                    bytes: None,
                    mime: None,
                })
                .collect(),
            continuation: Some(crate::protocol::Continuation {
                cid: String::new(),
                rid: String::new(),
                rcid: String::new(),
                token: self.turn_token.clone(),
                turns: 0,
            }),
        }
    }
}

fn decode_usage(raw: &Value) -> Option<Usage> {
    let values = raw.as_array()?;
    let input = values.first().and_then(Value::as_i64)?;
    let total = values.get(2).and_then(Value::as_i64)?;
    let output = values.get(1).and_then(Value::as_i64).unwrap_or(0);
    let cached = values.get(3).and_then(Value::as_i64).unwrap_or(0);
    let reasoning = values.get(9).and_then(Value::as_i64).unwrap_or(0);
    // OpenAI `completion_tokens` includes reasoning (a subset detail), mirroring
    // AIStudio2API `outputTokens = OutputTokens + ReasoningTokens`. Tool-use
    // prompt tokens (field 8) belong to the prompt side, not completion.
    Some(Usage {
        prompt_tokens: input as u64,
        completion_tokens: (output + reasoning) as u64,
        total_tokens: total as u64,
        cached_tokens: (cached > 0).then_some(cached as u64),
        reasoning_tokens: (reasoning > 0).then_some(reasoning as u64),
    })
}

/// Wire `Struct` (`[[[key, value], ...]]`) → JSON object string.
fn decode_wire_struct(value: Value) -> String {
    let out = Value::Object(decode_wire_struct_object(&value));
    crate::protocol::canonical_json(&out)
}

/// Decode a jspb `Struct`: entries live at index 0, each `[key, valueWrapper]`.
fn decode_wire_struct_object(value: &Value) -> serde_json::Map<String, Value> {
    let mut object = serde_json::Map::new();
    let Some(fields) = value.as_array() else {
        return object;
    };
    let Some(entries) = fields.first().and_then(Value::as_array) else {
        return object;
    };
    for entry in entries {
        if let Some(pair) = entry.as_array() {
            if let (Some(k), Some(v)) = (pair.first().and_then(Value::as_str), pair.get(1)) {
                object.insert(k.to_owned(), decode_wire_value(v));
            }
        }
    }
    object
}

/// Decode a jspb `Value` oneof: 0 null, 1 number, 2 string, 3 bool, 4 struct, 5 list.
fn decode_wire_value(value: &Value) -> Value {
    let Some(fields) = value.as_array() else {
        return Value::Null;
    };
    if let Some(n) = fields.get(1).filter(|v| !v.is_null()) {
        return n.clone();
    }
    if let Some(s) = fields.get(2).and_then(Value::as_str) {
        return Value::String(s.to_owned());
    }
    if let Some(b) = fields.get(3).and_then(Value::as_bool) {
        return Value::Bool(b);
    }
    if let Some(st) = fields.get(4).filter(|v| !v.is_null()) {
        return Value::Object(decode_wire_struct_object(st));
    }
    if let Some(list) = fields.get(5).filter(|v| !v.is_null()) {
        return decode_wire_list(list);
    }
    Value::Null
}

/// Decode a jspb `ListValue`: items live at index 0.
fn decode_wire_list(value: &Value) -> Value {
    let Some(fields) = value.as_array() else {
        return Value::Array(Vec::new());
    };
    let Some(items) = fields.first().and_then(Value::as_array) else {
        return Value::Array(Vec::new());
    };
    Value::Array(items.iter().map(decode_wire_value).collect())
}

pub fn prompt_block_reason(code: i64) -> &'static str {
    match code {
        1 => "safety",
        2 => "other",
        3 => "blocklist",
        4 => "prohibited_content",
        5 => "image_safety",
        _ => "unspecified",
    }
}

pub fn finish_reason(code: i64) -> &'static str {
    match code {
        0 => "unspecified",
        1 => "stop",
        2 => "max_tokens",
        3 => "safety",
        4 => "recitation",
        5 => "other",
        6 => "language",
        7 => "blocklist",
        8 => "prohibited_content",
        9 => "spii",
        10 => "malformed_function_call",
        11 => "image_safety",
        12 => "unexpected_tool_call",
        13 => "too_many_tool_calls",
        14 => "image_prohibited_content",
        15 => "image_other",
        16 => "no_image",
        17 => "image_recitation",
        18 => "missing_thought_signature",
        19 => "malformed_response",
        22 => "continuation",
        _ => "other",
    }
}

fn protocol_error(path: &str, detail: &str, raw: &Value) -> BridgeError {
    let text = serde_json::to_string(raw).unwrap_or_default();
    BridgeError::Upstream(format!(
        "AI Studio GenerateContent protocol at {path}: {detail}: {}",
        &text[..text.len().min(400)]
    ))
}

/// `v1_<base64url protobuf>` → field 2 (responseId).
pub fn turn_response_id(token: &str) -> String {
    use base64::Engine as _;
    let Some(encoded) = token.strip_prefix("v1_") else {
        return String::new();
    };
    let Ok(mut data) = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(encoded) else {
        return String::new();
    };
    while !data.is_empty() {
        let Some((tag, n)) = read_varint(&data) else {
            return String::new();
        };
        if n == 0 || tag & 7 != 2 {
            return String::new();
        }
        let Some((size, m)) = read_varint(&data[n..]) else {
            return String::new();
        };
        if m == 0 || size as usize > data.len() - n - m {
            return String::new();
        }
        let value = &data[n + m..n + m + size as usize];
        if tag >> 3 == 2 {
            return String::from_utf8_lossy(value).into_owned();
        }
        data = data[n + m + size as usize..].to_vec();
    }
    String::new()
}

fn read_varint(data: &[u8]) -> Option<(u64, usize)> {
    let mut value = 0u64;
    let mut shift = 0;
    for (i, &b) in data.iter().enumerate() {
        value |= ((b & 0x7f) as u64) << shift;
        if b & 0x80 == 0 {
            return Some((value, i + 1));
        }
        shift += 7;
        if shift > 63 {
            return None;
        }
    }
    None
}

/// Parse a complete upstream body (non-streaming convenience).
pub fn decode_body(body: &[u8]) -> Result<Reply, BridgeError> {
    let filled = fill_holes(body);
    let root: Value = serde_json::from_slice(&filled)
        .map_err(|e| BridgeError::Upstream(format!("GenerateContent body: {e}")))?;
    let frames = root
        .as_array()
        .and_then(|a| a.first())
        .and_then(Value::as_array)
        .ok_or_else(|| BridgeError::Upstream("GenerateContent body: missing frames".into()))?;
    let mut decoder = FrameDecoder::new();
    for frame in frames {
        decoder.decode(frame)?;
    }
    if !decoder.finished {
        return Err(BridgeError::Upstream(
            "GenerateContent stream ended before a finish frame".into(),
        ));
    }
    Ok(decoder.into_reply())
}
