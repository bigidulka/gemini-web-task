//! Experimental Gemini Web SSE generation transport
//! (`POST /v1/conversations:streamGenerate?alt=sse`).
//!
//! The endpoint is the legacy/bidi cohort's chat-turn transport (the frontend
//! selects it when the oxygen/GraphQL flag is off). It accepts the request as a
//! **Fava** JSON array (JSPB positional fields), streams `data: <fava-json>`
//! events, and closes the body at the end of the turn. The response payload
//! shares the same positional field layout as the classic `StreamGenerate`
//! protobuf (`[1]` = `[cid, rid]`, `[4]` = candidates, text at `[4][0][1][0]`,
//! thoughts at `[4][0][37][0][0]`, completion/token at `[25]`).
//!
//! This module only builds/parses wire data; I/O lives in `transport.rs` and is
//! enabled only with `GEMINI_BRIDGE_WEB_ENGINE=stream-sse`. The default stays
//! `webchannel` (`v1/processSession`) until the SSE path is stress-tested.

use super::proto::Writer;
use super::wire::WebModel;
use serde_json::{json, Value};
use tracing::debug;

pub const STREAM_SSE_URL: &str =
    "https://geminiweb-pa.clients6.google.com/v1/conversations:streamGenerate?alt=sse";

/// Public web client key shipped in `gemini.google.com` (same one used by the
/// WebChannel transport; overridable via `GEMINI_BRIDGE_WC_API_KEY`).
pub const DEFAULT_API_KEY: &str = "AIzaSyAPW83vB9zFQqfpMup_cMJdELqDQkWvTho";

/// Build the Fava (JSPB JSON) request array for one fresh turn. Continuation is
/// intentionally not implemented here yet; the caller sends full history.
pub fn build_fava_request(
    prompt: &str,
    language: &str,
    model: &WebModel,
    thinking_level: i64,
    client_turn_id: &str,
    temporary: bool,
) -> String {
    let mut fields: Vec<Value> = vec![Value::Null; 99];
    // Field 1: prompt text + is-voice flag (Fava message `[text, 0]`).
    fields[0] = json!([prompt, 0]);
    // Field 2: UI language.
    fields[1] = json!([language]);
    // Fields 7, 8, 11, 12 observed in the live request skeleton.
    fields[6] = json!([0]);
    fields[7] = json!(1);
    fields[10] = json!(1);
    fields[11] = json!(0);
    // Field 23: feature/capability stub observed from the current web build.
    fields[22] = json!([null, null, null, null, null, null, null, [1]]);
    fields[27] = json!(1);
    // Field 31: packed capabilities list from the live build.
    fields[30] = json!([4, 52, 27, 28, 48, 16, 19, 12, 41]);
    if temporary {
        // Field 46: temporary chat (keep one-off bridge turns out of history).
        fields[45] = json!(1);
    }
    fields[53] = json!(0);
    // Field 60: client turn id (`client:chat:<uuid>`).
    fields[59] = json!(client_turn_id);
    // Field 62: empty attachment list.
    fields[61] = json!([]);
    fields[68] = json!(1);
    // Field 80: requested mode category enum (3=PRO, 4=AUTO).
    fields[79] = json!(mode_category(model));
    // Field 81: thinking level enum (1=standard, 2=extended, 4=medium).
    fields[80] = json!(thinking_level);
    fields[91] = json!(0);
    fields[96] = json!(0);
    fields[98] = json!(1);
    serde_json::to_string(&fields).unwrap_or_else(|_| "[]".into())
}

/// Category enum accepted by field 80 (`MODE_CATEGORY_PRO` = 3,
/// `MODE_CATEGORY_AUTO` = 4). Hydrogen is the auto/flagship bucket; Neon and
/// Carbon are Pro modes.
pub fn mode_category(model: &WebModel) -> i64 {
    let name =
        format!("{} {} {}", model.name, model.model_id, model.display_name).to_ascii_lowercase();
    if name.contains("hydrogen") || name.contains("helium") || name.contains("auto") {
        4
    } else {
        3
    }
}

/// Build the base64 `x-goog-ext-525001261-bin` client-metadata header so the
/// server routes the turn to the selected model/thinking level instead of the
/// default Flash-Lite fallback.
pub fn build_model_header(
    model: &WebModel,
    thinking_level: i64,
    session_uuid: &str,
    server_bl: &str,
) -> String {
    let mut ext = Writer::new();
    ext.varint(1, 1)
        .string(5, &model.model_hash)
        .varint(8, 0)
        .packed_varints(9, &[4, 8, 38, 6, 33, 19, 22, 16, 20, 5])
        .varint(15, model.wc_id)
        .varint(16, u64::try_from(thinking_level).unwrap_or(1))
        .string(17, session_uuid);
    let mut bl = Writer::new();
    bl.string(1, server_bl);
    ext.message(18, &bl);
    let mut flag29 = Writer::new();
    flag29.varint(1, 1).varint(5, 1);
    ext.message(29, &flag29);
    ext.to_base64()
}

/// Incremental SSE block parser. Feed decoded text chunks; returns every
/// complete `data:` JSON event once its blank-line terminator arrived.
#[derive(Debug, Default)]
pub struct SseParser {
    line: String,
    data: String,
}

impl SseParser {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn feed(&mut self, chunk: &str) -> Vec<Result<Value, String>> {
        let mut out = Vec::new();
        self.line.push_str(chunk);
        while let Some(pos) = self.line.find('\n') {
            let mut line: String = self.line.drain(..=pos).collect();
            line.pop(); // '\n'
            if line.ends_with('\r') {
                line.pop();
            }
            if line.is_empty() {
                self.flush(&mut out);
            } else if let Some(rest) = line.strip_prefix("data:") {
                let rest = rest.strip_prefix(' ').unwrap_or(rest);
                if !self.data.is_empty() {
                    self.data.push('\n');
                }
                self.data.push_str(rest);
            }
            // Comments (`:`) and event/id/retry fields are ignored.
        }
        out
    }

    /// Flush a final event when the stream ends without a trailing blank line.
    pub fn finish(&mut self) -> Vec<Result<Value, String>> {
        let mut out = Vec::new();
        if !self.line.is_empty() {
            let line = std::mem::take(&mut self.line);
            if let Some(rest) = line.strip_prefix("data:") {
                let rest = rest.strip_prefix(' ').unwrap_or(rest);
                if !self.data.is_empty() {
                    self.data.push('\n');
                }
                self.data.push_str(rest);
            }
        }
        self.flush(&mut out);
        out
    }

    fn flush(&mut self, out: &mut Vec<Result<Value, String>>) {
        let data = std::mem::take(&mut self.data);
        let data = data.trim();
        if data.is_empty() || data == "[DONE]" {
            return;
        }
        out.push(serde_json::from_str::<Value>(data).map_err(|e| e.to_string()));
    }
}

fn at<'a>(value: &'a Value, path: &[usize]) -> Option<&'a Value> {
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

/// Apply one decoded SSE payload (already Fava/JSPB JSON, not a `wrb.fr` part)
/// to the accumulating reply. Returns true when a completion/token frame was
/// seen.
pub fn apply_payload(reply: &mut super::wire::WebReply, payload: &Value) -> bool {
    if let Some(cid) = str_at(payload, &[1, 0]) {
        reply.cid = cid;
    }
    if let Some(rid) = str_at(payload, &[1, 1]) {
        reply.rid = rid;
    }
    let mut finished = false;
    if let Some(token) = str_at(payload, &[25]) {
        // Field 26: completion marker + continuation handle (same layout as
        // classic StreamGenerate). The SSE body closes right after this.
        reply.token = token;
        reply.finished = true;
        finished = true;
    }
    if let Some(model_name) = at(payload, &[42]).and_then(Value::as_str) {
        debug!(model = model_name, "sse response model attribution");
    }
    if let Some(candidates) = at(payload, &[4]).and_then(Value::as_array) {
        for candidate in candidates {
            if let Some(rcid) = str_at(candidate, &[0]) {
                reply.rcid = rcid;
            }
            if let Some(text) = str_at(candidate, &[1, 0]) {
                reply.text = text;
            }
            if let Some(thoughts) = str_at(candidate, &[37, 0, 0]) {
                reply.thoughts = thoughts;
            }
        }
    }
    // Title generation frame (field 11) is ignored by this transport; the
    // conversation's text/token frames are all the bridge needs.
    finished
}

#[cfg(test)]
mod tests {
    use super::*;

    fn model(name: &str, hash: &str, id: u64) -> WebModel {
        WebModel {
            model_id: name.into(),
            name: name.into(),
            display_name: name.into(),
            description: String::new(),
            model_number: 1,
            capacity: 1,
            capacity_field: 12,
            aliases: vec![],
            model_hash: hash.into(),
            wc_id: id,
        }
    }

    #[test]
    fn fava_request_sets_prompt_language_turn_category_and_thinking() {
        let m = model("gemini-4-neon", "797f3d0293f288ad", 3);
        let body = build_fava_request("hello", "en", &m, 4, "client:chat:abc", true);
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v[0], json!(["hello", 0]));
        assert_eq!(v[1], json!(["en"]));
        assert_eq!(v[45], json!(1));
        assert_eq!(v[59], json!("client:chat:abc"));
        assert_eq!(v[79], json!(3));
        assert_eq!(v[80], json!(4));
        assert_eq!(v[98], json!(1));
        let hydrogen = model("gemini-4-hydrogen", "56fdd199312815e2", 1);
        let hv: Value =
            serde_json::from_str(&build_fava_request("x", "en", &hydrogen, 1, "t", false)).unwrap();
        assert_eq!(hv[79], json!(4));
        assert!(hv[45].is_null());
    }

    #[test]
    fn model_header_carries_hash_and_id() {
        let m = model("gemini-4-neon", "797f3d0293f288ad", 3);
        let b64 = build_model_header(&m, 4, "sess", "bl");
        let bytes =
            base64::Engine::decode(&base64::engine::general_purpose::STANDARD, b64).unwrap();
        let fields = super::super::proto::parse(&bytes).unwrap();
        assert_eq!(
            super::super::proto::at_string(&fields, &[5]).unwrap(),
            "797f3d0293f288ad"
        );
        assert_eq!(super::super::proto::at_u64(&fields, &[15]), Some(3));
        assert_eq!(super::super::proto::at_u64(&fields, &[16]), Some(4));
        assert_eq!(
            super::super::proto::at_string(&fields, &[18, 1]).unwrap(),
            "bl"
        );
    }

    #[test]
    fn sse_parser_handles_crlf_split_chunks_and_multiple_events() {
        let mut p = SseParser::new();
        let a = p.feed("data: {\"a\":1}\r");
        assert!(a.is_empty());
        let b = p.feed("\n\r\n");
        assert_eq!(b.len(), 1);
        assert_eq!(b[0].as_ref().unwrap()["a"], 1);
        let c = p.feed("data: {\"b\":2}\n");
        assert!(c.is_empty());
        let d = p.finish();
        assert_eq!(d.len(), 1);
        assert_eq!(d[0].as_ref().unwrap()["b"], 2);
    }

    #[test]
    fn apply_payload_extracts_live_frame_shape() {
        let mut reply = super::super::wire::WebReply::default();
        let f1 = json!([
            null,
            ["c_test", "r_test"],
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            ["ctx"]
        ]);
        assert!(!apply_payload(&mut reply, &f1));
        let f2 = json!([
            null,
            ["c_test", "r_test"],
            null,
            null,
            [[
                "rc_test",
                ["HELLO"],
                null,
                null,
                null,
                null,
                null,
                null,
                [1],
                "en"
            ]],
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null
        ]);
        assert!(!apply_payload(&mut reply, &f2));
        assert_eq!(reply.cid, "c_test");
        assert_eq!(reply.rid, "r_test");
        assert_eq!(reply.text, "HELLO");
        let mut f3 = vec![Value::Null; 26];
        f3[1] = json!(["c_test", "r_test"]);
        f3[25] = json!("tok");
        assert!(apply_payload(&mut reply, &Value::Array(f3)));
        assert!(reply.finished);
        assert_eq!(reply.token, "tok");
    }
}
