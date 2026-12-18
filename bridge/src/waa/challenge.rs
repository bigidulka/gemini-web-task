//! Waa/Create challenge decoding (ported from AIStudio2API `waa/challenge.go`).

use base64::Engine as _;
use serde_json::Value;
use sha2::{Digest as _, Sha256};

pub const REQUEST_KEY: &str = "lmnUSbltwc5ULv48iKLX";
pub const WAA_API_KEY: &str = "AIzaSyBGb5fGAyC-pRcRU6MUHb__b_vKha71HRE";
pub const CREATE_URL: &str =
    "https://waa-pa.clients6.google.com/$rpc/google.internal.waa.v1.Waa/Create";
pub const PING_URL: &str =
    "https://waa-pa.clients6.google.com/$rpc/google.internal.waa.v1.Waa/Ping";

#[derive(Debug, Clone, Default)]
pub struct Challenge {
    pub message_id: String,
    pub interpreter_javascript: String,
    pub interpreter_url: String,
    pub interpreter_hash: String,
    pub program: String,
    pub global_name: String,
    pub client_experiments_state_blob: String,
    pub packed: bool,
}

impl Challenge {
    pub fn parse(raw: &[u8]) -> anyhow::Result<Self> {
        let outer: Vec<Value> = serde_json::from_slice(raw)?;
        let mut fields = Vec::new();
        let encoded = outer.get(1).and_then(Value::as_str).unwrap_or_default();
        let packed = !encoded.is_empty();
        if packed {
            let mut decoded = base64::engine::general_purpose::STANDARD.decode(encoded)?;
            for b in &mut decoded {
                *b = b.wrapping_add(97);
            }
            fields = serde_json::from_slice(&decoded)?;
        } else if let Some(first) = outer.first() {
            fields = serde_json::from_value(first.clone())?;
        }
        if fields.len() < 8 {
            anyhow::bail!("WAA challenge has only {} fields", fields.len());
        }
        let mut challenge = Self {
            message_id: string_at(&fields, 0),
            interpreter_javascript: first_string(fields.get(1)),
            interpreter_hash: string_at(&fields, 3),
            program: string_at(&fields, 4),
            global_name: string_at(&fields, 5),
            client_experiments_state_blob: string_at(&fields, 7),
            packed,
            ..Default::default()
        };
        let path = first_string(fields.get(2));
        if !path.is_empty() {
            challenge.interpreter_url = if path.starts_with("https:") {
                path
            } else {
                format!("https:{path}")
            };
        }
        if challenge.interpreter_hash.is_empty()
            || challenge.program.is_empty()
            || challenge.global_name.is_empty()
        {
            anyhow::bail!("WAA challenge is missing interpreter hash, program or global name");
        }
        Ok(challenge)
    }

    pub fn create_body(previous: Option<(&str, &str)>) -> String {
        match previous {
            Some((hash, snapshot)) => serde_json::to_string(&[
                Value::from(REQUEST_KEY),
                Value::from(hash),
                Value::from(snapshot),
            ])
            .unwrap(),
            None => serde_json::to_string(&[Value::from(REQUEST_KEY)]).unwrap(),
        }
    }
}

fn string_at(fields: &[Value], index: usize) -> String {
    fields
        .get(index)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}
fn first_string(value: Option<&Value>) -> String {
    value
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .find(|s| !s.is_empty())
        .unwrap_or_default()
        .to_owned()
}

pub fn interpreter_hash(source: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(source);
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(hasher.finalize())
}
