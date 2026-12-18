//! Live AI Studio model catalog (`ListModels`) and generation defaults.

use super::decoder::fill_holes;
use super::request::ModelDefaults;
use crate::protocol::{BridgeError, Result};
use serde::Serialize;
use serde_json::Value;
use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone, Serialize)]
pub struct Model {
    pub id: String,
    pub name: String,
    pub description: String,
    pub version: String,
    pub stage: String,
    pub input_token_limit: u64,
    pub output_token_limit: u64,
    pub methods: Vec<String>,
    pub capabilities: HashSet<String>,
    pub thinking_levels: Vec<i64>,
    #[serde(skip)]
    pub defaults: ModelDefaults,
}

impl Model {
    pub fn supports(&self, capability: &str) -> bool {
        self.capabilities.contains(capability)
    }
}

#[derive(Debug, Clone, Default)]
pub struct Catalog {
    pub models: Vec<Model>,
    by_id: HashMap<String, usize>,
}

impl Catalog {
    pub fn get(&self, id: &str) -> Option<&Model> {
        let id = id.strip_prefix("models/").unwrap_or(id);
        self.by_id.get(id).map(|index| &self.models[*index])
    }

    pub fn insert(&mut self, model: Model) {
        if let Some(index) = self.by_id.get(&model.id).copied() {
            self.models[index] = model;
        } else {
            self.by_id.insert(model.id.clone(), self.models.len());
            self.models.push(model);
        }
    }
}

pub fn parse_models(raw: &[u8]) -> Result<Catalog> {
    let filled = fill_holes(raw);
    let root: Value = serde_json::from_slice(&filled)
        .map_err(|e| BridgeError::Upstream(format!("ListModels: {e}")))?;
    let rows = root
        .as_array()
        .and_then(|r| r.first())
        .and_then(Value::as_array)
        .ok_or_else(|| BridgeError::Upstream("ListModels: missing model rows".into()))?;
    let mut catalog = Catalog::default();
    for (index, row) in rows.iter().enumerate() {
        let model = parse_model(row)
            .map_err(|e| BridgeError::Upstream(format!("ListModels row {index}: {e}")))?;
        catalog.insert(model);
    }
    Ok(catalog)
}

fn string_at(row: &[Value], index: usize) -> String {
    row.get(index)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}
fn int_at(row: &[Value], index: usize) -> i64 {
    row.get(index).and_then(Value::as_i64).unwrap_or(0)
}
fn int_list_at(row: &[Value], index: usize) -> Vec<i64> {
    row.get(index)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_i64)
        .collect()
}
fn string_list_at(row: &[Value], index: usize) -> Vec<String> {
    row.get(index)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect()
}

fn capability_name(code: i64) -> Option<&'static str> {
    Some(match code {
        1 => "chat_model",
        9 => "code_execution",
        10 => "function_declarations",
        12 => "google_search",
        13 => "browse",
        20 => "video_route",
        21 => "image_route",
        25 => "thinking",
        26 => "live_route",
        35 => "thinking_budget",
        37 => "speech_route",
        43 => "media_resolution",
        46 => "speech_translation",
        47 => "aspect_ratio",
        48 => "code_assistant",
        49 => "output_resolution",
        52 => "thinking_level",
        53 => "music_route",
        54 => "image_search",
        58 => "google_maps",
        59 => "thinking_summaries",
        69 => "agentic_video",
        74 => "transcription_word_timestamps",
        76 => "transcription_language_codes",
        77 => "transcription_output",
        80 => "transcription_speaker_labels",
        81 => "transcription_custom_vocabulary",
        84 => "transcription_smart",
        85 => "speech_metadata",
        91 => "output_continuation",
        _ => return None,
    })
}

fn parse_model(value: &Value) -> std::result::Result<Model, String> {
    let row = value.as_array().ok_or("model row is not an array")?;
    let id = string_at(row, 0).trim_start_matches("models/").to_owned();
    if id.is_empty() {
        return Err("model id is empty".into());
    }
    let name = string_at(row, 3);
    let description = string_at(row, 4);
    let version = string_at(row, 2);
    let input_limit = int_at(row, 5).max(0) as u64;
    let output_limit = int_at(row, 6).max(0) as u64;
    let methods = string_list_at(row, 7);
    let stage_code = int_at(row, 22);
    let stage = [
        "",
        "UNSTABLE_EXPERIMENTAL",
        "EXPERIMENTAL",
        "PREVIEW",
        "STABLE",
        "LEGACY",
        "DEPRECATED",
        "RETIRED",
    ]
    .get(stage_code.max(0) as usize)
    .unwrap_or(&"")
    .to_string();
    let mut capabilities = HashSet::new();
    for code in int_list_at(row, 64) {
        if let Some(name) = capability_name(code) {
            capabilities.insert(name.to_owned());
        }
        capabilities.insert(format!("capability_code_{code}"));
    }
    for code in int_list_at(row, 74) {
        capabilities.insert(format!("secondary_capability_code_{code}"));
    }
    for code in int_list_at(row, 81) {
        capabilities.insert(format!("default_capability_code_{code}"));
    }
    let mut default_level = 2;
    let mut levels = Vec::new();
    if let Some(thinking) = row.get(71).and_then(Value::as_array) {
        let level = int_at(thinking, 5);
        if level > 0 {
            default_level = level;
        }
        levels = int_list_at(thinking, 6);
    }
    let defaults = ModelDefaults {
        max_output_tokens: output_limit as i64,
        thinking: capabilities.contains("thinking"),
        thinking_budget: capabilities.contains("thinking_budget"),
        thinking_level: capabilities.contains("thinking_level"),
        thinking_levels: levels.clone(),
        default_thinking_level: default_level,
    };
    Ok(Model {
        id,
        name,
        description,
        version,
        stage,
        input_token_limit: input_limit,
        output_token_limit: output_limit,
        methods,
        capabilities,
        thinking_levels: levels,
        defaults,
    })
}

/// Safe defaults if the catalog is temporarily unavailable. These match the
/// public limits of the currently served Gemini chat models.
pub fn fallback_model(id: &str) -> Option<Model> {
    let id = id.strip_prefix("models/").unwrap_or(id);
    if !id.starts_with("gemini-") {
        return None;
    }
    Some(Model {
        id: id.to_owned(),
        name: id.to_owned(),
        description: String::new(),
        version: String::new(),
        stage: String::new(),
        input_token_limit: 1_048_576,
        output_token_limit: 32_768,
        methods: vec!["generateContent".into()],
        capabilities: [
            "chat_model",
            "thinking",
            "thinking_level",
            "function_declarations",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect(),
        thinking_levels: vec![1, 2, 3, 4, 5],
        defaults: ModelDefaults {
            max_output_tokens: 32_768,
            thinking: true,
            thinking_level: true,
            thinking_budget: false,
            thinking_levels: vec![1, 2, 3, 4, 5],
            default_thinking_level: 2,
        },
    })
}
