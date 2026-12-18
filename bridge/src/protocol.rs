//! Shared protocol types: OpenAI chat requests, canonical messages, upstream
//! turns and errors. Nothing here knows about HTTP or a specific Google app.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Backend {
    #[serde(alias = "aistudio", alias = "studio")]
    Studio,
    #[serde(alias = "gemini-web", alias = "gemini_web", alias = "web")]
    Web,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Effort {
    None,
    Minimal,
    Low,
    Medium,
    High,
    XHigh,
    Max,
}

impl Effort {
    pub fn parse(raw: Option<&str>) -> Option<Self> {
        let raw = raw?.trim().to_ascii_lowercase();
        Some(match raw.as_str() {
            "" | "auto" => return None,
            "none" | "off" => Self::None,
            "minimal" => Self::Minimal,
            "low" => Self::Low,
            "medium" => Self::Medium,
            "high" => Self::High,
            "xhigh" | "extra_high" | "extra-high" => Self::XHigh,
            "max" => Self::Max,
            _ => return None,
        })
    }

    /// Suffix form supported by every served model: `gemini-4-neon-high`.
    pub fn from_model(model: &str) -> (String, Option<Self>) {
        for (suffix, effort) in [
            ("-low", Self::Low),
            ("-medium", Self::Medium),
            ("-high", Self::High),
            ("-xhigh", Self::XHigh),
            ("-minimal", Self::Minimal),
            ("-max", Self::Max),
        ] {
            if let Some(base) = model.strip_suffix(suffix) {
                return (base.to_owned(), Some(effort));
            }
        }
        (model.to_owned(), None)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FunctionDecl {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub parameters: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolCall {
    pub id: String,
    pub name: String,
    /// JSON string exactly as the upstream model produced it.
    pub arguments: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thought_signature: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Part {
    #[serde(default)]
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<ImagePart>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call: Option<ToolCall>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<ToolResult>,
    #[serde(default)]
    pub thought: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thought_signature: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImagePart {
    pub name: String,
    pub mime: String,
    #[serde(with = "base64_bytes")]
    pub data: Vec<u8>,
}

mod base64_bytes {
    use base64::Engine as _;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(data: &[u8], s: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        s.serialize_str(&base64::engine::general_purpose::STANDARD.encode(data))
    }
    pub fn deserialize<'de, D>(d: D) -> Result<Vec<u8>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let text = String::deserialize(d)?;
        base64::engine::general_purpose::STANDARD
            .decode(text)
            .map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolResult {
    pub call_id: String,
    pub name: String,
    pub content: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    pub role: String,
    #[serde(default)]
    pub parts: Vec<Part>,
}

impl Message {
    pub fn text(&self) -> String {
        self.parts
            .iter()
            .map(|p| p.text.as_str())
            .collect::<Vec<_>>()
            .join("\n")
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Usage {
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
    pub total_tokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cached_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_tokens: Option<u64>,
}

impl Usage {
    pub fn to_openai(self) -> Value {
        let mut out = serde_json::json!({
            "prompt_tokens": self.prompt_tokens,
            "completion_tokens": self.completion_tokens,
            "total_tokens": self.total_tokens,
        });
        let mut prompt_details = serde_json::Map::new();
        if let Some(cached) = self.cached_tokens {
            prompt_details.insert("cached_tokens".into(), cached.into());
            out["prompt_tokens_details"] = Value::Object(prompt_details);
        }
        if let Some(reasoning) = self.reasoning_tokens {
            out["completion_tokens_details"] = serde_json::json!({"reasoning_tokens": reasoning});
        }
        out
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Reply {
    pub text: String,
    pub reasoning: String,
    pub calls: Vec<ToolCall>,
    #[serde(default)]
    pub usage: Usage,
    #[serde(default = "default_finish")]
    pub finish_reason: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub images: Vec<GeneratedImage>,
    /// Upstream continuation handle (AI Studio turn token / Gemini cid+rid+rcid).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continuation: Option<Continuation>,
}

fn default_finish() -> String {
    "stop".into()
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Continuation {
    pub cid: String,
    pub rid: String,
    pub rcid: String,
    pub token: String,
    pub turns: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GeneratedImage {
    pub url: String,
    #[serde(default)]
    pub alt: String,
    #[serde(default)]
    pub image_id: String,
    #[serde(default)]
    pub cid: String,
    #[serde(default)]
    pub rid: String,
    #[serde(default)]
    pub rcid: String,
    #[serde(default)]
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Request {
    pub backend: Backend,
    pub model: String,
    pub effort: Option<Effort>,
    pub system: String,
    pub messages: Vec<Message>,
    #[serde(default)]
    pub tools: Vec<FunctionDecl>,
    #[serde(default)]
    pub tool_choice: ToolChoice,
    #[serde(default)]
    pub parallel_tool_calls: bool,
    #[serde(default)]
    pub response_format: ResponseFormat,
    #[serde(default)]
    pub stop: Vec<String>,
    #[serde(default)]
    pub max_tokens: Option<u64>,
    #[serde(default)]
    pub stream: bool,
    /// Optional caller-stable conversation id (pi sends its session key here).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conversation_key: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub enum ToolChoice {
    #[default]
    Auto,
    None,
    Required,
    Named(String),
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub enum ResponseFormat {
    #[default]
    Text,
    JsonObject,
    JsonSchema(Value),
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum BridgeError {
    #[error("authentication failed: {0}")]
    Auth(String),
    #[error("permission denied: {0}")]
    Permission(String),
    #[error("rate limited: {0}")]
    Quota(String),
    #[error("context length exceeded: {0}")]
    ContextLength(String),
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    #[error("model not found: {0}")]
    ModelNotFound(String),
    #[error("upstream error: {0}")]
    Upstream(String),
    /// The upstream accepted the turn and then produced no useful frame. This is
    /// the web app's own stall (endless spinner), not a rejected request, so it
    /// is retryable and must never look like a normal empty answer.
    #[error("silent turn: {0}")]
    SilentTurn(String),
    /// The model itself failed while the transport was fine: the web app answers
    /// with a stock one-sentence apology and a normal `stop`. Retryable like a
    /// stall, and never forwarded as an answer.
    #[error("model failed: {0}")]
    ModelFailed(String),
    #[error("upstream unavailable: {0}")]
    Unavailable(String),
    /// The Task subscription broke (code 14 / service unavailable) and the
    /// live turn could not be reattached. Never replay the prompt blindly.
    #[error("task outcome unknown: {0}")]
    TaskIndeterminate(String),
    /// Client disconnected / cancelled the request mid-flight. Never pollutes
    /// account health or triggers cooldowns.
    #[error("request cancelled by client")]
    Cancelled,
    #[error("internal error: {0}")]
    Internal(String),
}

impl BridgeError {
    pub fn http_status(&self) -> u16 {
        match self {
            Self::Auth(_) => 401,
            Self::Permission(_) => 403,
            Self::Quota(_) => 429,
            Self::ContextLength(_) | Self::InvalidRequest(_) => 400,
            Self::ModelNotFound(_) => 404,
            Self::Upstream(_) => 502,
            Self::ModelFailed(_) => 502,
            Self::SilentTurn(_) => 504,
            Self::Unavailable(_) => 503,
            Self::TaskIndeterminate(_) => 504,
            Self::Cancelled => 499,
            Self::Internal(_) => 500,
        }
    }
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Auth(_) => "authentication_error",
            Self::Permission(_) => "permission_error",
            Self::Quota(_) => "rate_limit_error",
            Self::ContextLength(_) | Self::InvalidRequest(_) | Self::ModelNotFound(_) => {
                "invalid_request_error"
            }
            Self::Upstream(_)
            | Self::SilentTurn(_)
            | Self::ModelFailed(_)
            | Self::Unavailable(_)
            | Self::TaskIndeterminate(_) => "upstream_error",
            Self::Cancelled => "cancelled_error",
            Self::Internal(_) => "internal_error",
        }
    }
    /// OpenAI error `code` is a string enum or `null` — never a number.
    pub fn code(&self) -> Value {
        match self {
            Self::ContextLength(_) => Value::String("context_length_exceeded".into()),
            Self::ModelNotFound(_) => Value::String("model_not_found".into()),
            Self::Quota(_) => Value::String("rate_limit_exceeded".into()),
            Self::TaskIndeterminate(_) => Value::String("task_outcome_indeterminate".into()),
            _ => Value::Null,
        }
    }
    /// True when replaying the same request can produce a different result.
    pub fn retryable(&self) -> bool {
        matches!(
            self,
            Self::Quota(_)
                | Self::Upstream(_)
                | Self::SilentTurn(_)
                | Self::ModelFailed(_)
                | Self::Unavailable(_)
        )
    }
}

pub type Result<T, E = BridgeError> = std::result::Result<T, E>;

/// Canonical key of an assistant turn for history matching. Thought text and
/// tool-call ids are deliberately excluded: harnesses regenerate the ids, and
/// Gemini may return different thought summaries for the same content.
pub fn canonical_call(call: &ToolCall) -> (String, String) {
    let args = serde_json::from_str::<Value>(&call.arguments)
        .map(|v| canonical_json(&v))
        .unwrap_or_else(|_| call.arguments.clone());
    (call.name.clone(), args)
}

pub fn canonical_json(value: &Value) -> String {
    fn normalize(v: &Value) -> Value {
        match v {
            Value::Object(map) => {
                let sorted: BTreeMap<_, _> =
                    map.iter().map(|(k, v)| (k.clone(), normalize(v))).collect();
                Value::Object(sorted.into_iter().collect())
            }
            Value::Array(items) => Value::Array(items.iter().map(normalize).collect()),
            other => other.clone(),
        }
    }
    serde_json::to_string(&normalize(value)).unwrap_or_default()
}
