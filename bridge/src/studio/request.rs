//! AI Studio `GenerateContent` request encoding (Playground wire arrays).
//!
//! Ported from Mag1cFall/AIStudio2API `internal/aistudio/{request,generate,
//! tools,schema}.go`. Wire arrays are plain JSON arrays where index `n` holds
//! protobuf field `n+1`; trailing `null`s are trimmed by serde when the value
//! is `Value::Null` only up to the last non-null slot.

use crate::protocol::{FunctionDecl, Message, Part, Request, ResponseFormat, ToolCall, ToolResult};
use base64::Engine as _;
use serde_json::{json, Map, Value};
use sha2::{Digest as _, Sha256};

pub const MAX_WIRE_FUNCTION_NAME: usize = 63;

/// Everything the transport needs to send one protected RPC.
pub struct EncodedRequest {
    pub body: Value,
    /// Byte offset of the proof slot (`null`) inside `body_json`.
    pub proof_at: usize,
    pub body_json: String,
    /// Text bound to the WAA proof digest (all parts joined by spaces).
    pub binding: String,
    /// Text typed into the page prompt box (last user turn).
    pub page_prompt: String,
}

pub fn wire_function_name(name: &str) -> String {
    if name.len() <= MAX_WIRE_FUNCTION_NAME {
        return name.to_owned();
    }
    let digest = Sha256::digest(name.as_bytes());
    let suffix = format!("_{}", hex::encode(&digest[..6]));
    format!(
        "{}{}",
        &name[..MAX_WIRE_FUNCTION_NAME - suffix.len()],
        suffix
    )
}

/// `null`-padded array: every element before the last non-null is written
/// explicitly so that index == field number - 1 holds in the JSON.
pub fn set_wire_field(mut wire: Vec<Value>, index: usize, value: Value) -> Vec<Value> {
    if wire.len() <= index {
        wire.resize(index + 1, Value::Null);
    }
    wire[index] = value;
    wire
}

pub fn trim_wire(mut wire: Vec<Value>) -> Value {
    while wire.last().is_some_and(|v| v.is_null()) {
        wire.pop();
    }
    Value::Array(wire)
}

// ---------------------------------------------------------------------------
// Parts / contents
// ---------------------------------------------------------------------------

fn encode_part(part: &Part) -> Result<Vec<Value>, String> {
    let mut wire: Vec<Value> = Vec::new();
    let signature = part.thought_signature.as_deref().unwrap_or("");
    if let Some(call) = &part.call {
        let arguments: Value = serde_json::from_str(&call.arguments).unwrap_or(Value::Null);
        let mut fc = vec![
            Value::String(wire_function_name(&call.name)),
            encode_wire_struct_json(arguments),
        ];
        if !call.id.is_empty() {
            fc.push(Value::String(call.id.clone()));
        }
        wire = set_wire_field(wire, 10, Value::Array(fc));
        // Function calls need a signature or the validator rejects the replay.
        let sig = if !signature.is_empty() {
            signature
        } else {
            call.thought_signature.as_deref().unwrap_or("")
        };
        let sig = if sig.is_empty() {
            "skip_thought_signature_validator"
        } else {
            sig
        };
        wire = set_wire_field(wire, 14, Value::String(sig.to_owned()));
        return Ok(wire);
    }
    if let Some(result) = &part.result {
        let content: Value = serde_json::from_str(&result.content).unwrap_or(Value::Null);
        let mut fr = vec![
            Value::String(wire_function_name(&result.name)),
            encode_wire_struct_json(content),
        ];
        if !result.call_id.is_empty() {
            fr.push(Value::String(result.call_id.clone()));
        }
        wire = set_wire_field(wire, 11, Value::Array(fr));
        if !signature.is_empty() {
            wire = set_wire_field(wire, 14, Value::String(signature.to_owned()));
        }
        return Ok(wire);
    }
    if let Some(image) = &part.image {
        wire = vec![
            Value::Null,
            Value::Null,
            json!([
                image.mime,
                base64::engine::general_purpose::STANDARD.encode(&image.data)
            ]),
        ];
        if !signature.is_empty() {
            wire = set_wire_field(wire, 14, Value::String(signature.to_owned()));
        }
        return Ok(wire);
    }
    if part.thought {
        wire = set_wire_field(wire, 12, json!(1));
    }
    wire = set_wire_field(wire, 1, Value::String(part.text.clone()));
    if !signature.is_empty() {
        wire = set_wire_field(wire, 14, Value::String(signature.to_owned()));
    }
    Ok(wire)
}

/// Struct value encoding for function-call arguments and results: a JSON
/// object becomes `[[key, value], ...]` (JS key order), a non-object is
/// wrapped as `{"result": value}`.
pub fn encode_wire_struct_json(raw: Value) -> Value {
    let object = match raw {
        Value::Object(map) => map,
        other => {
            let mut m = Map::new();
            m.insert("result".into(), other);
            m
        }
    };
    if object.is_empty() {
        return Value::Array(Vec::new());
    }
    let entries: Vec<Value> = ordered_keys(&object)
        .into_iter()
        .map(|k| json!([k, encode_wire_value(object[&k].clone())]))
        .collect();
    // A jspb Struct wraps its FieldsEntry list at index 0.
    Value::Array(vec![Value::Array(entries)])
}

/// JS `Object.keys` ordering: array-index-like keys ascending first, then insertion order.
pub fn ordered_keys(map: &Map<String, Value>) -> Vec<String> {
    let mut indexed: Vec<(u32, &String)> = Vec::new();
    let mut rest: Vec<&String> = Vec::new();
    for k in map.keys() {
        match array_index_key(k) {
            Some(i) => indexed.push((i, k)),
            None => rest.push(k),
        }
    }
    indexed.sort_by_key(|(i, _)| *i);
    indexed
        .into_iter()
        .map(|(_, k)| k.clone())
        .chain(rest.into_iter().cloned())
        .collect()
}

fn array_index_key(key: &str) -> Option<u32> {
    if key.is_empty() || (key.len() > 1 && key.starts_with('0')) {
        return None;
    }
    key.parse::<u32>().ok()
}

/// Value encoding: `null` → `[0]`, number → `[null, n]`, string → `[null,null,s]`,
/// bool → `[null,null,null,b]`, array → `[null×5, [[items]]]`, struct → `[null×5, [[k,v]...]]`.
pub fn encode_wire_value(value: Value) -> Value {
    match value {
        Value::Null => json!([0]),
        Value::Number(n) => json!([null, n]),
        Value::String(s) => json!([null, null, s]),
        Value::Bool(b) => json!([null, null, null, b]),
        Value::Object(map) => json!([
            null,
            null,
            null,
            null,
            encode_wire_struct_json(Value::Object(map))
        ]),
        Value::Array(items) => {
            let values: Vec<Value> = items.into_iter().map(encode_wire_value).collect();
            json!([null, null, null, null, null, [values]])
        }
    }
}

fn link_function_results(messages: &mut [Message]) -> Result<(), String> {
    let mut pending: Vec<ToolCall> = Vec::new();
    for message in messages.iter_mut() {
        if message.role == "user" && !message.parts.iter().any(|p| p.result.is_some()) {
            pending.clear();
        }
        for part in message.parts.iter_mut() {
            if let Some(call) = &part.call {
                pending.push(call.clone());
            }
            let Some(result) = part.result.clone() else {
                continue;
            };
            let mut matched: Option<usize> = None;
            if !result.call_id.is_empty() {
                matched = pending.iter().position(|c| c.id == result.call_id);
            }
            if matched.is_none()
                && pending.len() == 1
                && (result.name.is_empty() || result.name == pending[0].name)
            {
                matched = Some(0);
            }
            if matched.is_none() && !result.name.is_empty() {
                matched = pending.iter().position(|c| c.name == result.name);
            }
            let Some(index) = matched else {
                part.result = None;
                let mut text = format!("Function result for {}", result.name);
                if !result.call_id.is_empty() {
                    text.push_str(&format!(" (call {})", result.call_id));
                }
                text.push_str(&format!(": {}", result.content));
                part.text = text;
                continue;
            };
            if part
                .result
                .as_ref()
                .map(|r| r.name.is_empty())
                .unwrap_or(false)
            {
                if let Some(r) = part.result.as_mut() {
                    r.name = pending[index].name.clone();
                }
            }
            pending.remove(index);
        }
    }
    Ok(())
}

pub fn contents_text(messages: &[Message]) -> String {
    messages
        .iter()
        .flat_map(|m| m.parts.iter())
        .filter(|p| !p.text.is_empty())
        .map(|p| p.text.as_str())
        .collect::<Vec<_>>()
        .join(" ")
}

/// Text bound to the proof digest, mirroring AIStudio2API `bindingPrompt`
/// exactly: only text parts, base64 image data and file ids contribute content;
/// **every other part (function calls and function responses included)
/// contributes an empty slot**. Encoding the call/result JSON here instead makes
/// the digest diverge from the server's recomputed binding, and the WAA gate
/// rejects the request with `PERMISSION_DENIED` — which is why tool-result
/// continuations 403 regardless of the proof interaction used.
pub fn binding_prompt(messages: &[Message]) -> String {
    let mut values = Vec::new();
    for m in messages {
        for p in &m.parts {
            if !p.text.is_empty() {
                values.push(p.text.clone());
            } else if let Some(image) = &p.image {
                values.push(base64::engine::general_purpose::STANDARD.encode(&image.data));
            } else {
                values.push(String::new());
            }
        }
    }
    values.join(" ")
}

/// Detect a function-result continuation (an OpenAI `tool` turn answering a
/// prior function call) and return the result text to paste plus the chat round
/// count for `SubmitProof`. Mirrors AIStudio2API `wireFunctionResult` +
/// `submitRounds`: the last content turn must be a `user` role with exactly one
/// function-response part. Returns `None` for ordinary text turns (use RunProof)
/// or unmatched results (link turns them into text).
pub fn submit_continuation(messages: &[Message]) -> Option<(String, usize)> {
    let mut linked = messages.to_vec();
    link_function_results(&mut linked).ok()?;
    let last = linked.iter().rev().find(|m| !m.parts.is_empty())?;
    let is_user = matches!(last.role.as_str(), "user" | "tool");
    if !is_user || last.parts.len() != 1 {
        return None;
    }
    let result = last.parts[0].result.as_ref()?;
    // rounds = number of `user`-role content turns, minus the final result turn.
    let user_turns = linked
        .iter()
        .filter(|m| !m.parts.is_empty() && matches!(m.role.as_str(), "user" | "tool"))
        .count();
    let rounds = user_turns.saturating_sub(1).max(1);
    Some((result.content.clone(), rounds))
}

fn encode_contents(messages: &[Message]) -> Result<Value, String> {
    let mut linked = messages.to_vec();
    link_function_results(&mut linked)?;
    let mut wire = Vec::new();
    for m in &linked {
        if m.parts.is_empty() {
            continue;
        }
        let role = match m.role.as_str() {
            "user" | "tool" => "user",
            "assistant" => "model",
            other => return Err(format!("unknown content role {other:?}")),
        };
        let mut parts = Vec::new();
        for p in &m.parts {
            parts.push(trim_wire(encode_part(p)?));
        }
        wire.push(json!([parts, role]));
    }
    if wire.is_empty() {
        return Err("GenerateContent contents cannot be empty".into());
    }
    Ok(Value::Array(wire))
}

// ---------------------------------------------------------------------------
// Tools
// ---------------------------------------------------------------------------

fn schema_type_names() -> [&'static str; 7] {
    [
        "TYPE_UNSPECIFIED",
        "STRING",
        "NUMBER",
        "INTEGER",
        "BOOLEAN",
        "ARRAY",
        "OBJECT",
    ]
}

fn json_type_to_gemini(name: &str) -> Option<&'static str> {
    Some(match name.to_ascii_lowercase().as_str() {
        "" => "TYPE_UNSPECIFIED",
        "string" => "STRING",
        "number" => "NUMBER",
        "integer" => "INTEGER",
        "boolean" => "BOOLEAN",
        "array" => "ARRAY",
        "object" => "OBJECT",
        _ => return None,
    })
}

/// Gemini `Schema` object (JSON) → Playground `Schema` array.
pub fn playground_schema(schema: &Map<String, Value>, emit_ordering: bool, branch: bool) -> Value {
    let fields: &[(&str, usize)] = &[
        ("type", 0),
        ("format", 1),
        ("description", 2),
        ("nullable", 3),
        ("enum", 4),
        ("items", 5),
        ("properties", 6),
        ("required", 7),
        ("minProperties", 8),
        ("maxProperties", 9),
        ("minimum", 10),
        ("maximum", 11),
        ("minLength", 12),
        ("maxLength", 13),
        ("pattern", 14),
        ("example", 15),
        ("oneOf", 16),
        ("anyOf", 17),
        ("allOf", 18),
        ("not", 19),
        ("maxItems", 20),
        ("minItems", 21),
        ("propertyOrdering", 22),
    ];
    let mut wire: Vec<Value> = Vec::new();
    let ordering: Vec<String> = schema
        .get("propertyOrdering")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    for (name, value) in schema {
        let Some((_, index)) = fields.iter().find(|(n, _)| *n == name) else {
            continue;
        };
        let mut value = value.clone();
        match name.as_str() {
            "type" => {
                let code = schema_type_names()
                    .iter()
                    .position(|t| value.as_str() == Some(t))
                    .unwrap_or(0);
                value = json!(code);
            }
            "items" | "not" => {
                if let Some(obj) = value.as_object() {
                    value = playground_schema(obj, emit_ordering, branch);
                }
            }
            "properties" => {
                let Some(props) = value.as_object() else {
                    continue;
                };
                let mut names: Vec<String> = props.keys().cloned().collect();
                names.sort_by(|left, right| {
                    let li = ordering.iter().position(|n| n == left);
                    let ri = ordering.iter().position(|n| n == right);
                    match (li, ri) {
                        (Some(a), Some(b)) => a.cmp(&b),
                        (Some(_), None) => std::cmp::Ordering::Less,
                        (None, Some(_)) => std::cmp::Ordering::Greater,
                        (None, None) => left.cmp(right),
                    }
                });
                let entries: Vec<Value> = names
                    .iter()
                    .map(|n| {
                        json!([
                            n,
                            playground_schema(
                                props[n].as_object().unwrap_or(&Map::new()),
                                emit_ordering,
                                branch
                            )
                        ])
                    })
                    .collect();
                value = Value::Array(entries);
            }
            "example" => value = encode_wire_value(value),
            "oneOf" | "anyOf" | "allOf" => {
                if let Some(items) = value.as_array() {
                    let variants: Vec<Value> = items
                        .iter()
                        .map(|v| {
                            playground_schema(v.as_object().unwrap_or(&Map::new()), branch, branch)
                        })
                        .collect();
                    value = Value::Array(variants);
                }
            }
            "propertyOrdering" => {
                if !emit_ordering || !branch {
                    continue;
                }
            }
            _ => {}
        }
        wire = set_wire_field(wire, *index, value);
    }
    trim_wire(wire)
}

/// Normalize a JSON-Schema-ish object into a Gemini schema object.
fn gemini_schema(raw: &Value) -> Result<Map<String, Value>, String> {
    let mut schema = match raw {
        Value::Object(map) => map.clone(),
        Value::Bool(true) => return Ok(open_schema()),
        Value::Bool(false) => return Err("schema false forbids all values".into()),
        other => {
            let mut m = Map::new();
            m.insert("type".into(), other.clone());
            m
        }
    };
    // Normalize `type: [.., "null"]` into nullable + single type.
    if let Some(Value::Array(types)) = schema.get("type").cloned() {
        let mut non_null = Vec::new();
        let mut nullable = false;
        for t in types {
            match t.as_str() {
                Some(s) if s.eq_ignore_ascii_case("null") => nullable = true,
                Some(_) => non_null.push(t),
                None => {}
            }
        }
        if nullable {
            schema.insert("nullable".into(), Value::Bool(true));
        }
        match non_null.len() {
            0 => {}
            1 => {
                schema.insert("type".into(), non_null[0].clone());
            }
            _ => {
                schema.insert("type".into(), Value::Array(non_null));
            }
        }
    }
    if let Some(items) = schema.get("items").cloned() {
        if items == Value::Bool(false) {
            if schema.contains_key("prefixItems") {
                return Err("prefixItems with items=false is not supported".into());
            }
            schema.insert("items".into(), Value::Bool(true));
            schema.insert("maxItems".into(), json!(0));
        }
    }
    let has_type = schema
        .get("type")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.is_empty());
    let has_union = ["anyOf", "oneOf"].iter().any(|k| schema.get(*k).is_some());
    if !has_type {
        let infer_object = schema.contains_key("properties") || schema.contains_key("required");
        let infer_array = schema.contains_key("items")
            || schema.contains_key("minItems")
            || schema.contains_key("maxItems");
        let inferred = if infer_object {
            "OBJECT"
        } else if infer_array {
            "ARRAY"
        } else {
            ""
        };
        if !inferred.is_empty() {
            schema.insert("type".into(), json!(inferred));
        } else if !has_union {
            for (k, v) in open_schema() {
                schema.entry(k).or_insert(v);
            }
        }
    }
    if let Some(Value::String(t)) = schema.get("type").cloned() {
        if let Some(g) = json_type_to_gemini(&t) {
            schema.insert("type".into(), json!(g));
        }
    }
    if let Some(Value::Array(_)) = schema.get("type") {
        // Multi-type without null → anyOf.
        let types = schema.remove("type").unwrap();
        let variants: Vec<Value> = types
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|t| t.as_str())
            .map(|t| json!({"type": json_type_to_gemini(t).unwrap_or("TYPE_UNSPECIFIED")}))
            .collect();
        schema.insert("anyOf".into(), Value::Array(variants));
    }
    if let Some(items) = schema.get("items").cloned() {
        let encoded = gemini_schema(&items)?;
        schema.insert("items".into(), Value::Object(encoded));
    }
    if let Some(Value::Object(props)) = schema.get("properties").cloned() {
        let required: Vec<String> = schema
            .get("required")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        let mut encoded = Map::new();
        for (name, prop) in props {
            if prop == Value::Bool(false) && !required.contains(&name) {
                continue;
            }
            encoded.insert(name, Value::Object(gemini_schema(&prop)?));
        }
        schema.insert("properties".into(), Value::Object(encoded));
    }
    for key in ["oneOf", "anyOf", "allOf", "not"] {
        match schema.get(key).cloned() {
            Some(Value::Array(items)) => {
                let mut variants = Vec::new();
                for item in items {
                    variants.push(Value::Object(gemini_schema(&item)?));
                }
                schema.insert(key.into(), Value::Array(variants));
            }
            Some(other) if key == "not" => {
                schema.insert(key.into(), Value::Object(gemini_schema(&other)?));
            }
            _ => {}
        }
    }
    if schema.get("type").and_then(Value::as_str) == Some("TYPE_UNSPECIFIED")
        && !schema.contains_key("anyOf")
        && !schema.contains_key("oneOf")
        && !schema.contains_key("allOf")
    {
        for (k, v) in open_schema() {
            schema.entry(k).or_insert(v);
        }
    }
    Ok(schema)
}

fn open_schema() -> Map<String, Value> {
    let scalars = || {
        vec![
            json!({"type": "STRING"}),
            json!({"type": "NUMBER"}),
            json!({"type": "BOOLEAN"}),
        ]
    };
    let items = json!({"type": "TYPE_UNSPECIFIED", "nullable": true, "anyOf": scalars()});
    let mut m = Map::new();
    m.insert("type".into(), json!("TYPE_UNSPECIFIED"));
    m.insert("nullable".into(), json!(true));
    let mut variants = scalars();
    variants.push(json!({"type": "ARRAY", "items": items}));
    m.insert("anyOf".into(), Value::Array(variants));
    m
}

pub fn encode_json_schema(parameters: Option<&Value>) -> Result<Value, String> {
    let Some(parameters) = parameters else {
        return Ok(Value::Array(vec![]));
    };
    let schema = gemini_schema(parameters)?;
    Ok(playground_schema(&schema, true, false))
}

fn encode_function_declaration(decl: &FunctionDecl) -> Result<Value, String> {
    if decl.name.is_empty() {
        return Err("function declaration is missing a name".into());
    }
    let parameters = encode_json_schema(decl.parameters.as_ref())?;
    Ok(json!([
        wire_function_name(&decl.name),
        decl.description,
        parameters
    ]))
}

fn encode_requested_tools(request: &Request) -> Result<(Vec<Value>, bool), String> {
    match &request.tool_choice {
        crate::protocol::ToolChoice::None => return Ok((Vec::new(), true)),
        crate::protocol::ToolChoice::Named(_) => {
            return Err("named tool_choice is not supported by AI Studio".into())
        }
        _ => {}
    }
    if request.tools.is_empty() {
        return Ok((Vec::new(), false));
    }
    let mut wire = Vec::new();
    let mut declarations = Vec::new();
    for decl in &request.tools {
        declarations.push(encode_function_declaration(decl)?);
    }
    wire.push(json!([null, declarations]));
    Ok((wire, true))
}

// ---------------------------------------------------------------------------
// Generation config
// ---------------------------------------------------------------------------

pub struct ThinkingSettings {
    pub level: Option<i64>,
    pub budget: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct ModelDefaults {
    pub max_output_tokens: i64,
    pub thinking: bool,
    pub thinking_level: bool,
    pub thinking_budget: bool,
    pub thinking_levels: Vec<i64>,
    pub default_thinking_level: i64,
}

/// Effort → ListModels thinking level (1 low, 2 medium, 3 high, 4 minimal, 5 xhigh).
fn effort_level(effort: crate::protocol::Effort) -> i64 {
    use crate::protocol::Effort as E;
    match effort {
        E::Low => 1,
        E::Medium => 2,
        E::High => 3,
        E::XHigh | E::Max => 5,
        E::Minimal | E::None => 4,
    }
}

fn closest_supported(level: i64, levels: &[i64]) -> i64 {
    if levels.is_empty() {
        return level;
    }
    *levels.iter().min_by_key(|l| (**l - level).abs()).unwrap()
}

fn generate_thinking_level(level: i64) -> i64 {
    if level == 5 {
        6
    } else {
        level
    }
}

fn encode_generation_config(
    request: &Request,
    defaults: &ModelDefaults,
) -> Result<(Vec<Value>, Option<ThinkingSettings>), String> {
    let mut wire: Vec<Value> = vec![Value::Null; 17];
    let mut thinking_level = defaults.default_thinking_level;
    let mut thinking_budget: Option<i64> = None;
    let has_effort = request.effort.is_some();
    if let Some(effort) = request.effort {
        thinking_level = effort_level(effort);
        if matches!(effort, crate::protocol::Effort::None)
            && !defaults.thinking_level
            && defaults.thinking_budget
        {
            thinking_budget = Some(0);
        }
    }
    let mut has_effort = has_effort && defaults.thinking_level;
    if has_effort {
        thinking_level = closest_supported(thinking_level, &defaults.thinking_levels);
    }
    let mut thinking = if defaults.thinking
        || defaults.thinking_budget
        || defaults.thinking_level
        || thinking_budget.is_some()
        || has_effort
    {
        Some(ThinkingSettings {
            level: defaults.thinking_level.then_some(thinking_level),
            budget: thinking_budget,
        })
    } else {
        None
    };
    if !defaults.thinking_budget {
        if let Some(t) = thinking.as_mut() {
            t.budget = None;
        }
    }
    let limit = defaults.max_output_tokens;
    if limit <= 0 {
        return Err("model catalog is missing a valid output token limit".into());
    }
    let max_output = request
        .max_tokens
        .map(|m| m as i64)
        .unwrap_or(limit)
        .clamp(1, limit);
    wire[3] = json!(max_output);
    wire[13] = json!(1);
    if let Some(settings) = &thinking {
        let mut value = vec![json!(1)];
        if let Some(level) = settings.level {
            value = vec![
                json!(1),
                Value::Null,
                Value::Null,
                json!(generate_thinking_level(level)),
            ];
        }
        if let Some(budget) = settings.budget {
            if value.len() < 2 {
                value.push(Value::Null);
            }
            value[1] = json!(budget);
        }
        wire[16] = Value::Array(value);
    }
    if let ResponseFormat::JsonObject | ResponseFormat::JsonSchema(_) = &request.response_format {
        wire[7] = json!("application/json");
        if let ResponseFormat::JsonSchema(schema) = &request.response_format {
            let inner = schema
                .get("schema")
                .cloned()
                .unwrap_or_else(|| schema.clone());
            match encode_json_schema(Some(&inner)) {
                Ok(encoded) => wire[8] = encoded,
                Err(_) => {
                    wire[7] = Value::Null;
                }
            }
        }
    }
    if !request.stop.is_empty() {
        wire[1] = json!(request.stop);
    }
    Ok((wire, thinking))
}

// ---------------------------------------------------------------------------
// Top-level request
// ---------------------------------------------------------------------------

pub fn encode_generate_content(
    request: &Request,
    messages: &[Message],
    defaults: &ModelDefaults,
    turn_token: Option<&str>,
    system_prompt: &str,
) -> Result<EncodedRequest, String> {
    let (tools, explicit_tools) = encode_requested_tools(request)?;
    let contents = encode_contents(messages)?;
    let (config, _thinking) = encode_generation_config(request, defaults)?;
    let length = if turn_token.is_some() { 12 } else { 11 };
    let mut wire: Vec<Value> = vec![Value::Null; length];
    wire[0] = json!(format!("models/{}", request.model));
    wire[1] = contents;
    wire[3] = trim_wire(config);
    let mut system: Vec<String> = if system_prompt.is_empty() {
        Vec::new()
    } else {
        vec![system_prompt.to_owned()]
    };
    // If the response schema could not be expressed, describe it in the system instruction.
    if let ResponseFormat::JsonSchema(schema) = &request.response_format {
        if wire[3]
            .as_array()
            .is_some_and(|c| c.get(8).is_none_or(Value::is_null))
        {
            system.push(format!(
                "Respond with JSON matching this schema: {}",
                schema
            ));
        }
    }
    if !system.is_empty() {
        let parts: Vec<Value> = system.iter().map(|t| json!([null, t])).collect();
        wire[5] = json!([parts, "user"]);
    }
    if explicit_tools {
        wire[6] = Value::Array(tools);
    }
    wire[10] = json!(1);
    if let Some(token) = turn_token {
        wire[11] = json!(token);
    }
    wire[4] = Value::Null;
    let page_prompt = messages
        .last()
        .map(|m| contents_text(std::slice::from_ref(m)))
        .unwrap_or_default();
    Ok(EncodedRequest {
        body: Value::Array(wire),
        binding: binding_prompt(messages),
        page_prompt,
        proof_at: 0,
        body_json: String::new(),
    })
}

impl EncodedRequest {
    /// Serialize with the proof slot located. `proof_at` is the byte offset of
    /// the `null` for field 5 (index 4).
    pub fn serialize(mut self) -> Result<Self, String> {
        let items = self
            .body
            .as_array()
            .cloned()
            .ok_or("body must be an array")?;
        let mut out = String::from("[");
        let mut at = 0;
        for (index, item) in items.iter().enumerate() {
            if index > 0 {
                out.push(',');
            }
            if index == 4 {
                at = out.len();
            }
            serde_json::to_writer(unsafe { out.as_mut_vec() }, item).map_err(|e| e.to_string())?;
        }
        out.push(']');
        self.proof_at = at;
        self.body_json = out;
        Ok(self)
    }
}

/// Restore full model turns (thought parts, signatures) for replies this
/// process produced; see `turn_store`.
pub fn turn_links(messages: &[Message]) -> Vec<TurnLink> {
    let mut links = Vec::new();
    let mut digest = String::new();
    let mut start = 0;
    while start < messages.len() {
        let model = messages[start].role == "assistant";
        let mut parts: Vec<Part> = messages[start].parts.clone();
        let mut end = start + 1;
        while end < messages.len() && (messages[end].role == "assistant") == model {
            parts.extend(messages[end].parts.iter().cloned());
            end += 1;
        }
        digest = turn_link_digest(&digest, model, &parts);
        links.push(TurnLink {
            end,
            model,
            digest: digest.clone(),
        });
        start = end;
    }
    links
}

pub struct TurnLink {
    pub end: usize,
    pub model: bool,
    pub digest: String,
}

pub fn canonical_json_value(value: &Value) -> String {
    crate::protocol::canonical_json(value)
}

/// Rolling digest over a turn group. Thought parts and call ids are excluded;
/// text is concatenated (trimmed), calls/results contribute name + canonical
/// arguments, images contribute their SHA-256.
pub fn turn_link_digest(previous: &str, model: bool, parts: &[Part]) -> String {
    let mut text = String::new();
    let mut items: Vec<Value> = Vec::new();
    for part in parts {
        if part.thought {
            continue;
        }
        if let Some(call) = &part.call {
            let args: Value = serde_json::from_str(&call.arguments).unwrap_or(Value::Null);
            items.push(json!([call.name, crate::protocol::canonical_json(&args)]));
        } else if let Some(result) = &part.result {
            let content: Value = serde_json::from_str(&result.content).unwrap_or(Value::Null);
            items.push(json!(crate::protocol::canonical_json(&content)));
        } else if let Some(image) = &part.image {
            let sum = Sha256::digest(&image.data);
            items.push(json!({"image": hex::encode(sum), "mime": image.mime}));
        } else if !part.text.is_empty() {
            text.push_str(&part.text);
        }
    }
    let encoded =
        serde_json::to_string(&json!([previous, model, text.trim(), items])).unwrap_or_default();
    hex::encode(Sha256::digest(encoded.as_bytes()))
}

#[allow(dead_code)]
pub fn tool_result_transcript(result: &ToolResult) -> String {
    format!(
        "Function result for {} (call {}): {}",
        result.name, result.call_id, result.content
    )
}
