//! OpenAI chat translation for the Gemini web app, ported from the reference
//! `gemini_web_image/chat.py` + `turn.py`. The web app takes one prompt string
//! and has no native tools, so the whole conversation is flattened into that
//! string and tool calls are *emulated*: the model is told to answer with fenced
//! `tool_call` blocks, parsed back into OpenAI tool calls. JSON mode, `stop` and
//! `max_tokens` are emulated on text. Pure functions, no network.

use crate::protocol::{
    Effort, FunctionDecl, Message, Request, ResponseFormat, ToolCall, ToolChoice,
};
use serde_json::{json, Value};

/// `reasoning_effort` → the web app's three levels.
pub fn effort_to_level(effort: Option<Effort>) -> &'static str {
    match effort {
        Some(Effort::Medium) => "medium",
        Some(Effort::High) | Some(Effort::XHigh) | Some(Effort::Max) => "high",
        _ => "low",
    }
}

fn estimate_tokens(text: &str) -> u64 {
    text.len().div_ceil(4) as u64
}

pub fn usage(prompt_tokens: u64, output: &str) -> (u64, u64) {
    let completion = estimate_tokens(output);
    (prompt_tokens, completion)
}

pub fn prompt_tokens(prompt: &str) -> u64 {
    estimate_tokens(prompt)
}

// -- request -> prompt --------------------------------------------------------

fn specs_json(tools: &[FunctionDecl]) -> Value {
    Value::Array(
        tools
            .iter()
            .map(|t| {
                let mut o = serde_json::Map::new();
                o.insert("name".into(), json!(t.name));
                if !t.description.is_empty() {
                    o.insert("description".into(), json!(t.description));
                }
                if let Some(p) = &t.parameters {
                    o.insert("parameters".into(), p.clone());
                }
                Value::Object(o)
            })
            .collect(),
    )
}

/// Marker the model may emit verbatim (nothing else) if it ever feels a
/// turn/tool-budget pause before completing an active agent loop. Caught
/// invisibly by `StreamToolSplitter` and relayed on the same WebChannel thread.
pub const CONTINUE_MARKER: &str = "[[CONTINUE]]";

fn tool_instructions(tools: &[FunctionDecl], choice: &ToolChoice, parallel: bool) -> String {
    let mut lines: Vec<String> = vec![
        "# Tools".into(),
        "The caller executes these functions for you. Your own built-in tools cannot reach the \
         caller's environment, so do not use them for these tasks."
            .into(),
        "To call a function, reply with a fenced block in exactly this form, one block per call, \
         and stop after the last block:"
            .into(),
        "```tool_call\n{\"name\": \"<function name>\", \"arguments\": {...}}\n```".into(),
        "Never invent a function result; it arrives in the next turn as TOOL RESULT. If no call is \
         needed, answer normally."
            .into(),
        "Keep each turn's total tool_call output compact (at most ~15–20 KB per turn, e.g. 1–2 \
         file writes/edits per turn) and inspect codebases selectively (use rg/grep + offset/limit \
         instead of dumping dozens of full files) so context stays lean and turns finish quickly."
            .into(),
        "The caller runs a continuous agent loop and returns every TOOL RESULT. Keep calling \
         tools across as many turns as needed until the task is completely finished and verified. \
         If you need to pause mid-task, output ONLY `[[CONTINUE]]` (nothing else) and the runtime \
         will immediately resume your turn."
            .into(),
    ];
    if !parallel {
        lines.push("Call at most one function per turn.".into());
    }
    match choice {
        ToolChoice::Named(name) => {
            lines.push(format!("In this turn you must call the function {name}."))
        }
        ToolChoice::Required => {
            lines.push("In this turn you must call at least one function.".into())
        }
        _ => {}
    }
    lines.push("Available functions (JSON Schema):".into());
    lines.push(serde_json::to_string(&specs_json(tools)).unwrap_or_default());
    lines.join("\n")
}

fn json_instructions(schema: Option<&Value>) -> String {
    let mut text =
        "# Output format\nReply with a single JSON value and nothing else: no prose, no code fence."
            .to_owned();
    if let Some(schema) = schema {
        text.push_str("\nIt must match this JSON Schema:\n");
        text.push_str(&serde_json::to_string(schema).unwrap_or_default());
    }
    text
}

fn call_block(name: &str, arguments: &str) -> String {
    let args: Value = serde_json::from_str(arguments).unwrap_or(Value::Object(Default::default()));
    let body = json!({"name": name, "arguments": args});
    format!(
        "```tool_call\n{}\n```",
        serde_json::to_string(&body).unwrap_or_default()
    )
}

/// Text of a user/assistant message (joins text parts; labels images).
fn message_text(m: &Message) -> String {
    let mut parts = Vec::new();
    for p in &m.parts {
        if !p.text.is_empty() {
            parts.push(p.text.clone());
        } else if let Some(img) = &p.image {
            parts.push(format!("[attached file: {}]", img.name));
        }
    }
    parts.join("\n")
}

/// Render only the new messages since the last assistant turn as a delta prompt
/// for continuing an existing WebChannel thread (supports both plain user
/// follow-ups and `TOOL RESULT` turns).
pub fn build_delta_prompt(req: &Request, new: &[Message]) -> String {
    let use_tools = !matches!(req.tool_choice, ToolChoice::None) && !req.tools.is_empty();
    let has_tool_results = new
        .iter()
        .any(|m| m.parts.iter().any(|p| p.result.is_some()));

    if !use_tools && !has_tool_results {
        return new
            .iter()
            .map(message_text)
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join("\n\n");
    }

    let mut call_names: std::collections::HashMap<String, String> =
        std::collections::HashMap::new();
    for m in &req.messages {
        for p in &m.parts {
            if let Some(c) = &p.call {
                call_names.insert(c.id.clone(), c.name.clone());
            }
        }
    }

    let mut sections: Vec<String> = Vec::new();
    for m in new {
        let results: Vec<_> = m.parts.iter().filter_map(|p| p.result.as_ref()).collect();
        if m.role == "user" && !results.is_empty() {
            for r in results {
                let name = if !r.name.is_empty() {
                    r.name.clone()
                } else {
                    call_names
                        .get(&r.call_id)
                        .cloned()
                        .unwrap_or_else(|| "unknown".into())
                };
                sections.push(format!(
                    "## TOOL RESULT ({name}, {})\n{}",
                    r.call_id, r.content
                ));
            }
            // In case a user message carries both tool results and text.
            let extra = message_text(m);
            if !extra.is_empty() {
                sections.push(format!("## USER\n{extra}"));
            }
            continue;
        }
        let text = message_text(m);
        if !text.is_empty() {
            sections.push(format!("## USER\n{text}"));
        }
    }

    match &req.tool_choice {
        ToolChoice::Named(name) => {
            sections.push(format!(
                "## SYSTEM\nIn this turn you must call the function {name}."
            ));
        }
        ToolChoice::Required => {
            sections.push("## SYSTEM\nIn this turn you must call at least one function.".into());
        }
        _ if use_tools && has_tool_results => {
            sections.push(
                "[Agent loop active: emit the next ```tool_call block(s) now until the task is \
                 completed and verified, or output ONLY `[[CONTINUE]]` if pausing before completion.]"
                    .into(),
            );
        }
        _ => {}
    }

    sections.join("\n\n")
}

/// Flatten the canonical request (system + messages + tools) into one prompt.
pub fn build_prompt(req: &Request) -> String {
    build_prompt_inner(req, false)
}

/// Compact variant of [`build_prompt`] used when opening a fresh WebChannel
/// chat or retrying/relaying a long tool-calling history: keeps the latest
/// tool-result turns verbatim while condensing older large `TOOL RESULT`
/// payloads (> 1.8 KB) to head + tail + size notice so Google Web prefill
/// stays fast (~50–90 KB instead of 350–500 KB) and avoids `silent_turn` /
/// `stock failure` stalls.
pub fn build_compact_prompt(req: &Request) -> String {
    build_prompt_inner(req, true)
}

/// Condense a single old `TOOL RESULT` payload to head + tail when it exceeds
/// `COMPACT_TOOL_RESULT_MAX`.
const COMPACT_TOOL_RESULT_MAX: usize = 12_000;
const COMPACT_HEAD_BYTES: usize = 3_500;
const COMPACT_TAIL_BYTES: usize = 1_500;
/// Keep the last N messages verbatim (no tool-result condensation) so the
/// model keeps its active working set in view without entering a re-read loop.
const COMPACT_KEEP_TAIL_MSGS: usize = 14;
/// Trigger automatic condensation on `build_compact_prompt` only when total
/// raw history exceeds this threshold (~280 KB).
const COMPACT_HISTORY_THRESHOLD: usize = 280_000;

fn condense_tool_result(content: &str) -> String {
    if content.len() <= COMPACT_TOOL_RESULT_MAX {
        return content.to_owned();
    }
    let mut head_end = COMPACT_HEAD_BYTES.min(content.len());
    while head_end > 0 && !content.is_char_boundary(head_end) {
        head_end -= 1;
    }
    let mut tail_start = content.len().saturating_sub(COMPACT_TAIL_BYTES);
    while tail_start < content.len() && !content.is_char_boundary(tail_start) {
        tail_start += 1;
    }
    if tail_start <= head_end {
        return content.to_owned();
    }
    let omitted = tail_start - head_end;
    format!(
        "{}\n\n[... {} bytes of earlier tool output condensed to fit web prefill budget; re-read if needed ...]\n\n{}",
        &content[..head_end],
        omitted,
        &content[tail_start..],
    )
}

fn build_prompt_inner(req: &Request, compact_old_tools: bool) -> String {
    let use_tools = !matches!(req.tool_choice, ToolChoice::None) && !req.tools.is_empty();
    let want_json = !matches!(req.response_format, ResponseFormat::Text);

    // A lone user message with nothing to add goes through verbatim.
    if !use_tools
        && !want_json
        && req.system.is_empty()
        && req.messages.len() == 1
        && req.messages[0].role == "user"
        && req.messages[0].parts.iter().all(|p| p.result.is_none())
    {
        return message_text(&req.messages[0]);
    }

    let mut sections: Vec<String> = Vec::new();
    if use_tools {
        sections.push(tool_instructions(
            &req.tools,
            &req.tool_choice,
            req.parallel_tool_calls,
        ));
    }
    sections.push(
        "# Conversation\nContinue it: write only the next ASSISTANT message, without a role label."
            .into(),
    );
    if !req.system.is_empty() {
        sections.push(format!("## SYSTEM\n{}", req.system));
    }

    // Map assistant tool-call ids to names, to label TOOL RESULT sections.
    let mut call_names: std::collections::HashMap<String, String> =
        std::collections::HashMap::new();
    let mut raw_tool_bytes = 0usize;
    for m in &req.messages {
        for p in &m.parts {
            if let Some(c) = &p.call {
                call_names.insert(c.id.clone(), c.name.clone());
            }
            if let Some(r) = &p.result {
                raw_tool_bytes += r.content.len();
            }
        }
    }
    let should_compact = compact_old_tools
        && req.messages.len() > COMPACT_KEEP_TAIL_MSGS
        && raw_tool_bytes > COMPACT_HISTORY_THRESHOLD;
    let keep_from = req.messages.len().saturating_sub(COMPACT_KEEP_TAIL_MSGS);

    for (msg_idx, m) in req.messages.iter().enumerate() {
        // A user message that carries tool results (the OpenAI `tool` role,
        // normalised to a user message) renders as TOOL RESULT sections.
        let results: Vec<_> = m.parts.iter().filter_map(|p| p.result.as_ref()).collect();
        if m.role == "user" && !results.is_empty() {
            let condense = should_compact && msg_idx < keep_from;
            for r in results {
                let name = if !r.name.is_empty() {
                    r.name.clone()
                } else {
                    call_names
                        .get(&r.call_id)
                        .cloned()
                        .unwrap_or_else(|| "unknown".into())
                };
                if condense {
                    let body = condense_tool_result(&r.content);
                    sections.push(format!("## TOOL RESULT ({name}, {})\n{body}", r.call_id));
                } else {
                    sections.push(format!(
                        "## TOOL RESULT ({name}, {})\n{}",
                        r.call_id, r.content
                    ));
                }
            }
            continue;
        }
        match m.role.as_str() {
            "user" => sections.push(format!("## USER\n{}", message_text(m))),
            "assistant" => {
                let mut blocks: Vec<String> = Vec::new();
                let text = message_text(m);
                if !text.is_empty() {
                    blocks.push(text);
                }
                for p in &m.parts {
                    if let Some(c) = &p.call {
                        blocks.push(call_block(&c.name, &c.arguments));
                    }
                }
                sections.push(format!("## ASSISTANT\n{}", blocks.join("\n")));
            }
            other => sections.push(format!("## {}\n{}", other.to_uppercase(), message_text(m))),
        }
    }

    if let ResponseFormat::JsonSchema(schema) = &req.response_format {
        let inner = schema.get("schema").unwrap_or(schema);
        sections.push(json_instructions(Some(inner)));
    } else if want_json {
        sections.push(json_instructions(None));
    }

    sections.join("\n\n")
}

// -- reply -> response --------------------------------------------------------

/// Find the next top-level ```tool_call fence from byte `from`, ignoring fences
/// nested inside ordinary markdown code blocks (e.g. ```rust ... ```).
/// Returns `(marker_start, json_start)` where `json_start` is just past the
/// newline after the opening fence.
fn find_marker(text: &str, from: usize) -> Option<(usize, usize)> {
    const TAG: &str = "```tool_call";
    let bytes = text.as_bytes();
    let mut in_outer_fence = false;
    let mut outer_fence_len: usize = 0;
    let mut line_start = 0usize;

    while line_start < bytes.len() {
        let line_end = text[line_start..]
            .find('\n')
            .map(|r| line_start + r)
            .unwrap_or(bytes.len());
        let next_line = if line_end < bytes.len() {
            line_end + 1
        } else {
            bytes.len()
        };
        let raw_line = &text[line_start..line_end];
        let trimmed = raw_line.trim_end_matches('\r');
        // Allow up to 3 leading spaces per CommonMark.
        let indent = trimmed.bytes().take_while(|&b| b == b' ').count();
        let after_indent = &trimmed[indent..];

        if indent <= 3 && after_indent.starts_with("```") {
            let ticks = after_indent.bytes().take_while(|&b| b == b'`').count();
            let info = after_indent[ticks..].trim();
            if !in_outer_fence {
                if ticks == 3 && info == "tool_call" {
                    let mstart = line_start + indent;
                    if mstart >= from && line_end < bytes.len() {
                        return Some((mstart, next_line));
                    }
                    // Even when before `from` (already-consumed or skipped
                    // tool_call block), do NOT flip `in_outer_fence = true`:
                    // advance past its JSON body + closing fence if present so
                    // its own closing ``` doesn't look like an outer code fence.
                    if line_end < bytes.len() {
                        if let Some((_, json_end)) = decode_one(text, next_line) {
                            let rest = text[json_end..].trim_start();
                            if rest.starts_with("```") {
                                let fence_at = json_end + (text[json_end..].len() - rest.len());
                                let after_ticks = fence_at + 3;
                                line_start = text[after_ticks..]
                                    .find('\n')
                                    .map(|nl| after_ticks + nl + 1)
                                    .unwrap_or(bytes.len());
                                continue;
                            }
                        }
                    }
                } else {
                    in_outer_fence = true;
                    outer_fence_len = ticks;
                }
            } else if info.is_empty() && ticks >= outer_fence_len {
                in_outer_fence = false;
                outer_fence_len = 0;
            }
        }
        line_start = next_line;
    }

    // Fallback: inline ```tool_call\n not on its own line (rare model output,
    // e.g. `Done.```tool_call\n{...}\n```), only when outside an outer code block.
    if !in_outer_fence {
        let mut idx = from;
        while let Some(rel) = text[idx..].find(TAG) {
            let mstart = idx + rel;
            if is_inside_outer_code_fence(text, mstart) {
                idx = mstart + TAG.len();
                continue;
            }
            let mut p = mstart + TAG.len();
            while p < bytes.len() && (bytes[p] == b' ' || bytes[p] == b'\t') {
                p += 1;
            }
            if p < bytes.len() && bytes[p] == b'\r' {
                p += 1;
            }
            if p < bytes.len() && bytes[p] == b'\n' {
                return Some((mstart, p + 1));
            }
            idx = mstart + TAG.len();
        }
    }
    None
}

/// True if byte offset `pos` falls inside an open non-`tool_call` markdown
/// fenced code block (```lang ... ```).
pub fn is_inside_outer_code_fence(text: &str, pos: usize) -> bool {
    let mut in_fence = false;
    let mut fence_len: usize = 0;
    let mut line_start = 0usize;
    let limit = pos.min(text.len());
    while line_start < limit {
        let line_end = text[line_start..]
            .find('\n')
            .map(|r| line_start + r)
            .unwrap_or(text.len());
        if line_end >= limit {
            break;
        }
        let trimmed = text[line_start..line_end].trim_end_matches('\r');
        let indent = trimmed.bytes().take_while(|&b| b == b' ').count();
        let after = &trimmed[indent..];
        if indent <= 3 && after.starts_with("```") {
            let ticks = after.bytes().take_while(|&b| b == b'`').count();
            let info = after[ticks..].trim();
            if !in_fence {
                if ticks == 3 && info == "tool_call" {
                    if let Some((_, json_end)) = decode_one(text, line_end + 1) {
                        let rest = text[json_end..].trim_start();
                        if rest.starts_with("```") {
                            let fence_at = json_end + (text[json_end..].len() - rest.len());
                            let after_ticks = fence_at + 3;
                            line_start = text[after_ticks..]
                                .find('\n')
                                .map(|nl| after_ticks + nl + 1)
                                .unwrap_or(text.len());
                            continue;
                        }
                    }
                } else {
                    in_fence = true;
                    fence_len = ticks;
                }
            } else if info.is_empty() && ticks >= fence_len {
                in_fence = false;
                fence_len = 0;
            }
        }
        line_start = line_end + 1;
    }
    in_fence
}

/// Short initial-text buffer on tool-enabled turns (`TOOL RESULT` follow-ups)
/// so we can inspect the opening sentence for Gemini Web's self-imagined
/// tool-call limit apology ("лимит tool-вызовов исчерпан ... Напиши продолжай")
/// and invisibly relay it on the same live WebChannel thread BEFORE streaming
/// a single byte to the client. Cyrillic takes ~2 bytes/char, so 560 bytes covers
/// a ~300-char Russian opening sentence without delaying normal answers noticeably.
const LIMIT_CHECK_HEAD_BYTES: usize = 560;

/// True if `text` is a Gemini Web self-imagined tool/turn-limit pause (never
/// matches genuine user questions or real blockers like missing secrets).
pub fn is_fake_tool_limit_stop(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    // Case-insensitive Cyrillic + ASCII substring check (no regex crate needed).
    let low_ru = text.to_lowercase();
    let has_limit_claim = low_ru.contains("лимит вызовов инструмент")
        || low_ru.contains("лимита вызовов инструмент")
        || low_ru.contains("лимит tool-вызов")
        || low_ru.contains("лимита tool-вызов")
        || low_ru.contains("лимит tool вызов")
        || low_ru.contains("лимита tool вызов")
        || low_ru.contains("упёрся в лимит")
        || low_ru.contains("уперся в лимит")
        || low_ru.contains("упёрлась в лимит")
        || low_ru.contains("исчерпан лимит")
        || low_ru.contains("лимит на вызов")
        || low_ru.contains("лимит шагов инструмент")
        || low_ru.contains("лимита шагов инструмент")
        || low_ru.contains("лимит инструмент")
        || low_ru.contains("превышен лимит")
        || low_ru.contains("достигнут лимит")
        || low_ru.contains("достигнут предел")
        || low_ru.contains("закончился лимит")
        || low_ru.contains("лимит на инструмент")
        || lower.contains("tool-call limit")
        || lower.contains("tool call limit")
        || lower.contains("tool-call allowance")
        || lower.contains("tool call allowance")
        || lower.contains("tool-call budget")
        || lower.contains("tool call budget")
        || lower.contains("tool usage limit")
        || lower.contains("maximum number of tool")
        || lower.contains("maximum tool call")
        || lower.contains("out of tool calls")
        || lower.contains("hit the tool limit")
        || lower.contains("reached the tool limit");
    if has_limit_claim {
        return true;
    }
    let asks_continue = low_ru.contains("напиши «продолжай»")
        || low_ru.contains("напиши \"продолжай\"")
        || low_ru.contains("напиши продолжай")
        || low_ru.contains("скажи «продолжай»")
        || lower.contains("reply \"continue\"")
        || lower.contains("type \"continue\"");
    let unfinished = low_ru.contains("не готово")
        || low_ru.contains("ещё не менял")
        || low_ru.contains("еще не менял")
        || low_ru.contains("ещё не интегрирован")
        || low_ru.contains("еще не интегрирован");
    asks_continue && unfinished
}

/// Incremental streaming parser for `tools`-enabled turns.
///
/// Consumes cumulative cleaned text snapshots from the upstream model and
/// emits safe plain-text deltas immediately while holding back only the
/// shortest tail that could become a ` ```tool_call\n ` fence or a `stop`
/// sequence. Once a real top-level ` ```tool_call\n ` fence opens (outside any
/// ordinary markdown code fence), plain text streaming stops and the remainder
/// is buffered so every tool call can be validated and emitted cleanly as
/// standard OpenAI `delta.tool_calls` chunks with zero markup leakage into
/// `delta.content`.
#[derive(Debug, Clone)]
pub struct StreamToolSplitter {
    tools: Vec<FunctionDecl>,
    stops: Vec<String>,
    max_chars: Option<usize>,
    /// When true (the current turn immediately follows a `TOOL RESULT`), hold
    /// back up to `LIMIT_CHECK_HEAD_BYTES` of initial plain text before
    /// forwarding it so a fake tool-limit pause can be relayed invisibly on the
    /// same WebChannel thread with zero bytes leaked to the client.
    hold_limit_head: bool,
    /// Cleaned plain text already forwarded to the client as `delta.content`.
    emitted: String,
    /// Set once a top-level ` ```tool_call\n ` marker is seen; after this point
    /// no more text is streamed until finalize parses the calls.
    saw_tool_fence: bool,
    /// Set when `stop` or `max_tokens` truncated the plain-text stream.
    done_reason: Option<String>,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct StreamFinalize {
    pub trailing_text: String,
    pub calls: Vec<ToolCall>,
    pub finish_reason: Option<String>,
}

impl StreamToolSplitter {
    pub fn new(tools: Vec<FunctionDecl>, stops: Vec<String>, max_chars: Option<usize>) -> Self {
        Self {
            tools,
            stops,
            max_chars,
            hold_limit_head: false,
            emitted: String::new(),
            saw_tool_fence: false,
            done_reason: None,
        }
    }

    pub fn with_limit_head_guard(mut self, enabled: bool) -> Self {
        self.hold_limit_head = enabled;
        self
    }

    pub fn emitted(&self) -> &str {
        &self.emitted
    }

    pub fn done_reason(&self) -> Option<&str> {
        self.done_reason.as_deref()
    }

    pub fn saw_tool_fence(&self) -> bool {
        self.saw_tool_fence
    }

    /// Feed the latest cumulative cleaned text snapshot. Returns `(delta, keep_going)`.
    pub fn push(&mut self, cleaned: &str) -> (Option<String>, bool) {
        if self.done_reason.is_some() {
            return (None, false);
        }
        if self.saw_tool_fence {
            return (None, true);
        }
        if is_stock_failure_prefix(cleaned) {
            return (None, true);
        }
        if is_safety_refusal(cleaned) {
            return (None, false);
        }
        if is_safety_refusal_prefix(cleaned) {
            return (None, true);
        }
        if !self.tools.is_empty() && self.emitted.is_empty() && is_continue_marker_prefix(cleaned) {
            return (None, true);
        }
        // On turns immediately following a TOOL RESULT, buffer the first ~260
        // bytes of plain prose (or the whole reply if it matches the fake
        // tool-limit apology) so `run_stream` can transparently relay it on the
        // same WebChannel thread without leaking a single byte to the UI.
        if self.hold_limit_head && !self.tools.is_empty() && self.emitted.is_empty() {
            if is_fake_tool_limit_stop(cleaned) {
                // Keep withholding the entire fake-limit apology and stop
                // upstream immediately so we don't waste 15s generating a whole
                // summary we are about to throw away and relay!
                return (None, false);
            }
            if cleaned.len() < LIMIT_CHECK_HEAD_BYTES && find_marker(cleaned, 0).is_none() {
                return (None, true);
            }
        }
        if !cleaned.starts_with(&self.emitted) {
            return (None, true);
        }

        // First check if a top-level ```tool_call\n has appeared.
        if !self.tools.is_empty() {
            if let Some((mstart, _)) = find_marker(cleaned, self.emitted.len()) {
                // Flush prose before the fence (trimmed only at the fence
                // boundary if stop/max_chars didn't cut earlier), then freeze
                // content streaming while buffering tool calls.
                let prefix = &cleaned[..mstart];
                let (cut, reason) = cut_point(prefix, &self.stops, self.max_chars);
                let end = cut.unwrap_or(prefix.len());
                let delta = if end > self.emitted.len() {
                    let d = cleaned[self.emitted.len()..end].to_owned();
                    self.emitted.push_str(&d);
                    Some(d)
                } else {
                    None
                };
                if let Some(r) = reason {
                    self.done_reason = Some(r);
                    return (delta, false);
                }
                self.saw_tool_fence = true;
                return (delta, true);
            }
        }

        // Check stop sequences and max_chars on the cumulative text.
        let (cut, reason) = cut_point(cleaned, &self.stops, self.max_chars);
        if let Some(r) = reason {
            let end = cut.unwrap_or(cleaned.len());
            let delta = if end > self.emitted.len() {
                let d = cleaned[self.emitted.len()..end].to_owned();
                self.emitted.push_str(&d);
                Some(d)
            } else {
                None
            };
            self.done_reason = Some(r);
            return (delta, false);
        }

        // Hold back the shortest suffix that could be the prefix of a stop
        // sequence, a `[cite...]` tag, or (when tools are active and we are not
        // inside an ordinary markdown code block) a ` ```tool_call\n ` fence.
        let mut holdback = max_stop_prefix_holdback(cleaned, &self.stops);
        holdback = holdback.max(cite_prefix_holdback(cleaned));
        if !self.tools.is_empty() {
            holdback = holdback.max(tool_fence_prefix_holdback(cleaned));
        }

        let safe_end = cleaned.len().saturating_sub(holdback);
        // Walk back to a UTF-8 char boundary if needed.
        let mut safe_end = safe_end;
        while safe_end > self.emitted.len() && !cleaned.is_char_boundary(safe_end) {
            safe_end -= 1;
        }
        if safe_end > self.emitted.len() {
            let delta = cleaned[self.emitted.len()..safe_end].to_owned();
            self.emitted.push_str(&delta);
            (Some(delta), true)
        } else {
            (None, true)
        }
    }

    /// Finalise once upstream finished: parse any buffered `tool_call` blocks
    /// and flush any held-back safe tail.
    pub fn finalize(&mut self, final_cleaned: &str, parallel_tool_calls: bool) -> StreamFinalize {
        if let Some(ref reason) = self.done_reason {
            return StreamFinalize {
                trailing_text: String::new(),
                calls: Vec::new(),
                finish_reason: Some(reason.clone()),
            };
        }

        if !self.tools.is_empty() {
            let (parsed_content, mut calls) = parse_reply(final_cleaned, &self.tools);
            if !calls.is_empty() {
                if !parallel_tool_calls && calls.len() > 1 {
                    calls.truncate(1);
                }
                // Any prose before the first tool_call that wasn't yet flushed.
                let prose = prose_before_first_call(final_cleaned);
                let trailing =
                    if prose.starts_with(&self.emitted) && prose.len() > self.emitted.len() {
                        let d = prose[self.emitted.len()..].to_owned();
                        self.emitted.push_str(&d);
                        d
                    } else {
                        String::new()
                    };
                let _ = parsed_content;
                return StreamFinalize {
                    trailing_text: trailing,
                    calls,
                    finish_reason: Some("stop".into()),
                };
            }
        }

        // No valid tool calls: flush whatever tail was held back, applying
        // stop/max_chars.
        let (cut, reason) = cut_point(final_cleaned, &self.stops, self.max_chars);
        let end = cut.unwrap_or(final_cleaned.len());
        let trailing = if final_cleaned.starts_with(&self.emitted) && end > self.emitted.len() {
            let d = final_cleaned[self.emitted.len()..end].to_owned();
            self.emitted.push_str(&d);
            d
        } else {
            String::new()
        };
        if let Some(r) = reason {
            self.done_reason = Some(r.clone());
            return StreamFinalize {
                trailing_text: trailing,
                calls: Vec::new(),
                finish_reason: Some(r),
            };
        }
        StreamFinalize {
            trailing_text: trailing,
            calls: Vec::new(),
            finish_reason: Some("stop".into()),
        }
    }
}

/// Earliest cut byte index for `stops` or `max_chars`, matching `cut_reply`.
pub fn cut_point(
    text: &str,
    stops: &[String],
    max_chars: Option<usize>,
) -> (Option<usize>, Option<String>) {
    let mut cut: Option<usize> = None;
    let mut reason: Option<String> = None;
    for s in stops {
        if s.is_empty() {
            continue;
        }
        if let Some(idx) = text.find(s.as_str()) {
            if cut.is_none_or(|c| idx < c) {
                cut = Some(idx);
                reason = Some("stop".to_owned());
            }
        }
    }
    if let Some(max) = max_chars {
        if let Some((byte_idx, _)) = text.char_indices().nth(max) {
            if cut.is_none_or(|c| byte_idx < c) {
                cut = Some(byte_idx);
                reason = Some("max_tokens".to_owned());
            }
        }
    }
    (cut, reason)
}

/// Longest suffix of `text` that matches a proper prefix of any stop sequence.
fn max_stop_prefix_holdback(text: &str, stops: &[String]) -> usize {
    let mut hold = 0usize;
    let tb = text.as_bytes();
    for s in stops {
        let sb = s.as_bytes();
        if sb.is_empty() {
            continue;
        }
        let max_len = (sb.len() - 1).min(tb.len());
        for len in (1..=max_len).rev() {
            if tb.ends_with(&sb[..len]) {
                hold = hold.max(len);
                break;
            }
        }
    }
    hold
}

/// Hold back a trailing partial `[cite...` tag so it doesn't leak before `]` arrives.
fn cite_prefix_holdback(text: &str) -> usize {
    const TAG: &[u8] = b"[cite";
    let tb = text.as_bytes();
    if let Some(pos) = text.rfind("[cite") {
        if !text[pos..].contains(']') && text.len() - pos < 48 {
            return text.len() - pos;
        }
    }
    let max_len = (TAG.len() - 1).min(tb.len());
    for len in (1..=max_len).rev() {
        if tb.ends_with(&TAG[..len]) {
            return len;
        }
    }
    0
}

/// Hold back a trailing partial ` ```tool_call\n ` marker (only if not inside
/// an ordinary markdown code block).
fn tool_fence_prefix_holdback(text: &str) -> usize {
    const MARKER: &[u8] = b"```tool_call";
    let tb = text.as_bytes();
    // Case 1: text ends with ` ```tool_call ` + optional spaces/CR waiting for `\n`.
    if let Some(pos) = text.rfind("```tool_call") {
        let tail = &text[pos + MARKER.len()..];
        if tail.bytes().all(|b| b == b' ' || b == b'\t' || b == b'\r')
            && !is_inside_outer_code_fence(text, pos)
        {
            return text.len() - pos;
        }
    }
    // Case 2: text ends with a proper prefix of ` ```tool_call ` (e.g. `` ` ``,
    // `` `` ``, `` ``` ``, `` ```t ``, ..., `` ```tool_cal ``).
    let max_len = (MARKER.len() - 1).min(tb.len());
    for len in (1..=max_len).rev() {
        if tb.ends_with(&MARKER[..len]) {
            let pos = tb.len() - len;
            if !is_inside_outer_code_fence(text, pos) {
                return len;
            }
        }
    }
    0
}

/// True if `text` is (or is still a leading prefix of) the `[[CONTINUE]]`
/// relay marker, so `StreamToolSplitter` withholds the first 12 bytes until
/// either the marker completes or normal prose diverges.
pub fn is_continue_marker_prefix(text: &str) -> bool {
    let trimmed = text.trim_start();
    if trimmed.is_empty() {
        return true;
    }
    CONTINUE_MARKER.starts_with(trimmed)
}

/// True if the completed cleaned reply is strictly the `[[CONTINUE]]` marker
/// (ignoring surrounding whitespace or backticks).
pub fn is_continue_marker(text: &str) -> bool {
    text.trim().trim_matches('`').trim() == CONTINUE_MARKER
}

/// Repair common non-standard JSON string escapes emitted by LLMs inside large
/// `tool_call` JSON arguments (e.g. `bash` one-liners or JS/Python snippets):
/// - raw ASCII control characters (`\n`, `\r`, `\t`, `< 0x20`) -> `\n`/`\r`/`\t`/`\uXXXX`
/// - `\xHH` hex escapes (e.g. `\x27` from JS/Python strings) -> `\u00HH`
/// - invalid single-char escapes like `\'` -> `'` or `\a` -> `\\a`
///
/// Only touches characters *inside* JSON string literals so structural JSON
/// tokens are never altered.
fn repair_json_string_literals(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() + 32);
    let chars: Vec<char> = raw.chars().collect();
    let mut i = 0usize;
    let mut in_string = false;
    while i < chars.len() {
        let ch = chars[i];
        if !in_string {
            if ch == '"' {
                in_string = true;
            }
            out.push(ch);
            i += 1;
            continue;
        }
        match ch {
            '\\' => {
                if i + 1 >= chars.len() {
                    out.push_str("\\\\");
                    i += 1;
                    continue;
                }
                let next = chars[i + 1];
                match next {
                    '"' | '\\' | '/' | 'b' | 'f' | 'n' | 'r' | 't' => {
                        out.push('\\');
                        out.push(next);
                        i += 2;
                    }
                    'u' => {
                        let valid_u = i + 5 < chars.len()
                            && chars[i + 2..i + 6].iter().all(|c| c.is_ascii_hexdigit());
                        if valid_u {
                            out.push('\\');
                            out.push('u');
                            i += 2;
                        } else {
                            out.push_str("\\\\u");
                            i += 2;
                        }
                    }
                    'x' if i + 3 < chars.len()
                        && chars[i + 2].is_ascii_hexdigit()
                        && chars[i + 3].is_ascii_hexdigit() =>
                    {
                        out.push_str("\\u00");
                        out.push(chars[i + 2]);
                        out.push(chars[i + 3]);
                        i += 4;
                    }
                    '\'' => {
                        out.push('\'');
                        i += 2;
                    }
                    '\n' => {
                        out.push_str("\\n");
                        i += 2;
                    }
                    '\r' => {
                        out.push_str("\\r");
                        i += 2;
                    }
                    other => {
                        // Unknown escape like `\d`, `\s`, `\$` in regex/shell:
                        // preserve the literal backslash so JSON parses cleanly.
                        out.push_str("\\\\");
                        out.push(other);
                        i += 2;
                    }
                }
            }
            '"' => {
                in_string = false;
                out.push(ch);
                i += 1;
            }
            '\n' => {
                out.push_str("\\n");
                i += 1;
            }
            '\r' => {
                out.push_str("\\r");
                i += 1;
            }
            '\t' => {
                out.push_str("\\t");
                i += 1;
            }
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
                i += 1;
            }
            other => {
                out.push(other);
                i += 1;
            }
        }
    }
    out
}

/// Find the byte length of the JSON object/value starting at `slice` (which
/// begins at `{`), tolerating raw control characters inside quoted strings, so
/// we can slice out the raw block and repair string-internal control chars.
fn scan_json_object_end(slice: &str) -> Option<usize> {
    let bytes = slice.as_bytes();
    if bytes.first() != Some(&b'{') {
        return None;
    }
    let mut depth = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    for (i, &b) in bytes.iter().enumerate() {
        if in_string {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_string = false;
            }
            continue;
        }
        match b {
            b'"' => in_string = true,
            b'{' => depth += 1,
            b'}' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return Some(i + 1);
                }
            }
            _ => {}
        }
    }
    None
}

/// Decode one JSON value at `start`, returning `(value, end_byte_offset)`.
/// Falls back to escaping unescaped control chars inside string literals if
/// strict JSON parsing fails (e.g. a literal newline emitted by the model
/// inside a large `write`/`edit` `content` string).
fn decode_one(text: &str, start: usize) -> Option<(Value, usize)> {
    let mut s = start;
    let bytes = text.as_bytes();
    while s < bytes.len() && (bytes[s] as char).is_whitespace() {
        s += 1;
    }
    let mut de = serde_json::Deserializer::from_str(&text[s..]).into_iter::<Value>();
    if let Some(Ok(v)) = de.next() {
        return Some((v, s + de.byte_offset()));
    }
    // Tolerant recovery for unescaped control chars or non-JSON escapes
    // (`\x27`, `\'`, `\s`) inside string literals.
    let raw_len = scan_json_object_end(&text[s..])?;
    let repaired = repair_json_string_literals(&text[s..s + raw_len]);
    let val: Value = serde_json::from_str(&repaired).ok()?;
    Some((val, s + raw_len))
}

fn gen_call_id() -> String {
    format!("call_{}", &uuid::Uuid::new_v4().simple().to_string()[..24])
}

/// Split a reply into (content, tool_calls). Blocks that are malformed or name
/// an unknown function stay in the content.
pub fn parse_reply(text: &str, tools: &[FunctionDecl]) -> (String, Vec<ToolCall>) {
    let known: std::collections::HashSet<&str> = tools.iter().map(|t| t.name.as_str()).collect();
    if known.is_empty() {
        return (text.to_owned(), Vec::new());
    }
    let mut calls = Vec::new();
    let mut kept = String::new();
    let mut position = 0usize;
    let mut search = 0usize;
    while let Some((mstart, jstart)) = find_marker(text, search) {
        if mstart < position {
            search = jstart;
            continue;
        }
        let Some((payload, end)) = decode_one(text, jstart) else {
            search = jstart;
            continue;
        };
        // Require a closing fence on its own line (or at EOF) so a ``` inside
        // a JSON string value is never mistaken for the block terminator —
        // `decode_one` already consumed the entire JSON object cleanly!
        let rest = text[end..].trim_start();
        let closing = rest.starts_with("```");
        if !closing && !rest.is_empty() {
            search = jstart;
            continue;
        }
        let name = payload.get("name").and_then(Value::as_str);
        if name.is_none() || !known.contains(name.unwrap()) {
            search = jstart;
            continue;
        }
        let name = name.unwrap().to_owned();
        let arguments = match payload.get("arguments") {
            Some(Value::String(s)) => {
                serde_json::from_str::<Value>(s).unwrap_or(Value::String(s.clone()))
            }
            Some(v) => v.clone(),
            None => json!({}),
        };
        calls.push(ToolCall {
            id: gen_call_id(),
            name,
            arguments: serde_json::to_string(&arguments).unwrap_or_else(|_| "{}".into()),
            thought_signature: None,
        });
        kept.push_str(&text[position..mstart]);
        // Advance past the closing fence and any trailing spaces/newline on that line.
        position = if closing {
            let fence_at = end + (text[end..].len() - rest.len());
            let after_ticks = fence_at + 3;
            let tail = &text[after_ticks..];
            let line_tail = tail
                .find('\n')
                .filter(|&nl| {
                    tail[..nl]
                        .bytes()
                        .all(|b| b == b' ' || b == b'\t' || b == b'\r')
                })
                .map(|nl| nl + 1)
                .unwrap_or(0);
            after_ticks + line_tail
        } else {
            text.len()
        };
        search = position;
    }
    kept.push_str(&text[position.min(text.len())..]);
    (kept.trim().to_owned(), calls)
}

/// Describe why the tool calls are unusable, or None.
pub fn call_problem(
    calls: &[ToolCall],
    tools: &[FunctionDecl],
    choice: &ToolChoice,
) -> Option<String> {
    if tools.is_empty() {
        return None;
    }
    let specs: std::collections::HashMap<&str, &FunctionDecl> =
        tools.iter().map(|t| (t.name.as_str(), t)).collect();
    for call in calls {
        let Some(spec) = specs.get(call.name.as_str()) else {
            return Some(format!("there is no function named {:?}", call.name));
        };
        let args: Value = serde_json::from_str(&call.arguments).unwrap_or(Value::Null);
        let Some(obj) = args.as_object() else {
            return Some(format!(
                "the arguments of {} must be a JSON object",
                call.name
            ));
        };
        if let Some(required) = spec
            .parameters
            .as_ref()
            .and_then(|p| p.get("required"))
            .and_then(Value::as_array)
        {
            let missing: Vec<String> = required
                .iter()
                .filter_map(Value::as_str)
                .filter(|k| !obj.contains_key(*k))
                .map(str::to_owned)
                .collect();
            if !missing.is_empty() {
                return Some(format!(
                    "{} is missing required argument(s): {}",
                    call.name,
                    missing.join(", ")
                ));
            }
        }
    }
    match choice {
        ToolChoice::Named(name) if !calls.iter().any(|c| &c.name == name) => {
            Some(format!("you must call the function {name}"))
        }
        ToolChoice::Required if calls.is_empty() => {
            Some("you must call at least one function".into())
        }
        _ => None,
    }
}

/// Return (json text, problem) for a reply that had to be JSON.
pub fn parse_json_reply(text: &str, schema: Option<&Value>) -> (String, Option<String>) {
    let mut body = text.trim();
    if let Some(stripped) = body.strip_prefix("```") {
        // Drop an optional language tag line and the trailing fence.
        if let Some(nl) = stripped.find('\n') {
            if let Some(end) = stripped.rfind("```") {
                body = stripped[nl + 1..end].trim();
            }
        }
    }
    match serde_json::from_str::<Value>(body) {
        Ok(value) => {
            if let (Some(schema), Some(obj)) = (
                schema
                    .and_then(|s| s.get("required"))
                    .and_then(Value::as_array),
                value.as_object(),
            ) {
                let missing: Vec<String> = schema
                    .iter()
                    .filter_map(Value::as_str)
                    .filter(|k| !obj.contains_key(*k))
                    .map(str::to_owned)
                    .collect();
                if !missing.is_empty() {
                    return (
                        text.to_owned(),
                        Some(format!(
                            "the JSON is missing required key(s): {}",
                            missing.join(", ")
                        )),
                    );
                }
            }
            (body.to_owned(), None)
        }
        Err(e) => (
            text.to_owned(),
            Some(format!("the reply is not valid JSON ({e})")),
        ),
    }
}

/// Apply `stop` and the output char limit; return (text, finish reason or None).
pub fn cut_reply(
    text: &str,
    stops: &[String],
    max_chars: Option<usize>,
) -> (String, Option<String>) {
    let mut out = text.to_owned();
    let mut reason = None;
    let cut = stops.iter().filter_map(|s| out.find(s.as_str())).min();
    if let Some(pos) = cut {
        out.truncate(pos);
        reason = Some("stop".into());
    }
    if let Some(max) = max_chars {
        if out.chars().count() > max {
            out = out.chars().take(max).collect();
            reason = Some("length".into());
        }
    }
    (out, reason)
}

/// Prose preceding the first tool_call fence (what to keep when a later
/// correction turn supplies the actual call).
pub fn prose_before_first_call(text: &str) -> String {
    match find_marker(text, 0) {
        Some((m, _)) => text[..m].trim().to_owned(),
        None => text.trim().to_owned(),
    }
}

/// The same turn again, with the rejected reply and the reason.
pub fn correction_prompt(prompt: &str, reply_text: &str, problem: &str) -> String {
    format!(
        "{prompt}\n\n## ASSISTANT\n{reply_text}\n\n## SYSTEM\nYour last message was rejected: {problem}. \
         Reply again with the corrected output only (for a function call, only the tool_call block or blocks)."
    )
}

/// Light cleanup of what the web app adds to text (v1: strip [cite...] markers).
pub fn clean_reply(text: &str) -> String {
    if !text.contains("[cite") {
        return text.to_owned();
    }
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(i) = rest.find("[cite") {
        if let Some(j) = rest[i..].find(']') {
            out.push_str(&rest[..i]);
            rest = &rest[i + j + 1..];
        } else {
            break;
        }
    }
    out.push_str(rest);
    out
}

/// Stock failure sentences the web app returns when the *model* (not the
/// transport) fails. They arrive as a normal, tiny, `finish_reason: "stop"`
/// reply, which is why they must be recognised: forwarding one as an answer
/// hides an upstream failure exactly like a truncated stream would.
///
/// Matched only when the *entire* reply is one of them (after normalisation), so
/// a real answer that happens to quote the phrase is never swallowed.
const STOCK_FAILURES: [&str; 5] = [
    "gemini сейчас не может ответить. повторите попытку позже",
    "i encountered an error doing what you asked. could you try again",
    "i seem to be encountering an error. can i try something else for you",
    "i'm having a hard time fulfilling your request. can i help you with something else instead",
    "something went wrong. please try again",
];

/// Normalise for comparison: lowercase, collapse whitespace, drop trailing
/// punctuation. Deliberately conservative — no stemming, no fuzzy matching.
fn normalise_reply(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut space = false;
    for ch in text.chars() {
        if ch.is_whitespace() {
            space = true;
            continue;
        }
        if space && !out.is_empty() {
            out.push(' ');
        }
        space = false;
        for lower in ch.to_lowercase() {
            out.push(lower);
        }
    }
    out.trim_end_matches(['.', '!', '?', ' ']).to_owned()
}

/// True when `text` starts with a stock failure sentence (which Gemini Web
/// sometimes prepends before or instead of a tool call when an internal web
/// sub-tool errored), or when the whole reply is one.
pub fn strip_leading_stock_failure(text: &str) -> &str {
    let trimmed = text.trim_start();
    // Match exact first-line / prefix stock failure only when followed by more
    // content (whitespace + newline or ```tool_call).
    const PREFIXES: [&str; 4] = [
        "I encountered an error doing what you asked. Could you try again?",
        "I seem to be encountering an error. Can I try something else for you?",
        "I'm having a hard time fulfilling your request. Can I help you with something else instead?",
        "Something went wrong. Please try again.",
    ];
    for p in PREFIXES {
        if let Some(rest) = trimmed.strip_prefix(p) {
            if !rest.trim().is_empty() {
                return rest.trim_start();
            }
        }
    }
    text
}

/// True when the whole reply is a stock failure sentence.
pub fn is_stock_failure(text: &str) -> bool {
    let normalised = normalise_reply(text);
    !normalised.is_empty() && STOCK_FAILURES.iter().any(|phrase| normalised == *phrase)
}

/// True while the text could still *become* a stock failure. The streaming path
/// withholds such a prefix so a failed turn can be retried before its text is
/// forwarded as if it were an answer.
pub fn is_stock_failure_prefix(text: &str) -> bool {
    let normalised = normalise_reply(text);
    !normalised.is_empty()
        && STOCK_FAILURES
            .iter()
            .any(|phrase| phrase.starts_with(&normalised))
}

/// Known canned safety-refusal sentences from Gemini Web (consumer web guardrail).
/// Matched against a punctuation-free, lowercased normalisation and only as a
/// prefix/whole reply, so a normal answer that quotes or discusses these phrases
/// is not swallowed.
const SAFETY_REFUSALS: [&str; 6] = [
    "като езиков модел не съм създаден за да ви помогна с това",
    "като езикова модель не съм създадена за да ви помогна с това",
    "как языковая модель я не создан чтобы помогать с этим",
    "как языковая модель я не создана чтобы помогать с этим",
    "as a language model i am not designed to help with this",
    "as a language model im not designed to help with this",
];

fn normalise_refusal(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut space = false;
    for ch in text.chars() {
        if ch.is_whitespace() {
            space = true;
            continue;
        }
        if matches!(
            ch,
            '.' | ',' | '!' | '?' | ';' | ':' | '\'' | '’' | '«' | '»' | '"'
        ) {
            continue;
        }
        if space && !out.is_empty() {
            out.push(' ');
        }
        space = false;
        for lower in ch.to_lowercase() {
            out.push(lower);
        }
    }
    out.trim().to_owned()
}

/// True when the whole reply is a known Gemini Web safety refusal.
pub fn is_safety_refusal(text: &str) -> bool {
    let normalised = normalise_refusal(text);
    !normalised.is_empty()
        && SAFETY_REFUSALS
            .iter()
            .any(|phrase| normalised.starts_with(phrase))
}

/// Prefix guard for streaming: withhold a reply that may still become a known
/// safety refusal before any text is forwarded to the client.
pub fn is_safety_refusal_prefix(text: &str) -> bool {
    let normalised = normalise_refusal(text);
    !normalised.is_empty()
        && SAFETY_REFUSALS
            .iter()
            .any(|phrase| phrase.starts_with(&normalised) || normalised.starts_with(phrase))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stock_failure_is_recognised_but_real_answers_are_not() {
        for text in [
            "Gemini сейчас не может ответить. Повторите попытку позже.",
            "I encountered an error doing what you asked. Could you try again?",
            "  i seem to be encountering an error. Can I try something else for you? ",
            "I'm having a hard time fulfilling your request. Can I help you with something else instead?",
        ] {
            assert!(is_stock_failure(text), "should be a stock failure: {text}");
        }
        for text in [
            "Hello! How can I help you today?",
            "pong",
            "I encountered an error doing what you asked, so I retried and got 42.",
        ] {
            assert!(!is_stock_failure(text), "must not be swallowed: {text}");
        }
        // Prefix detection is what the streaming path holds back on.
        assert!(is_stock_failure_prefix("I encountered"));
        assert!(is_stock_failure_prefix(
            "I encountered an error doing what you asked."
        ));
        assert!(!is_stock_failure_prefix("I encountered a syntax error"));
        assert!(!is_stock_failure_prefix("Hello"));
    }

    #[test]
    fn safety_refusal_is_detected_and_held_back_when_streaming() {
        for text in [
            "Като езиков модел, не съм създаден, за да ви помогна с това.",
            "  As a language model, I'm not designed to help with this. ",
        ] {
            assert!(is_safety_refusal(text), "should be a refusal: {text}");
        }
        assert!(!is_safety_refusal("Hello! How can I help you?"));
        assert!(!is_safety_refusal("A language model can discuss safety."));
        assert!(is_safety_refusal_prefix("Като езиков модел"));
        let mut s = StreamToolSplitter::new(vec![], vec![], None);
        let (delta, keep) = s.push("Като езиков модел");
        assert!(delta.is_none(), "refusal prefix must not leak");
        assert!(keep);
        let (delta, keep) = s.push("Като езиков модел, не съм създаден, за да ви помогна с това.");
        assert!(delta.is_none());
        assert!(!keep, "complete refusal should stop the upstream read");
    }

    fn decl(name: &str) -> FunctionDecl {
        FunctionDecl {
            name: name.into(),
            description: String::new(),
            parameters: Some(json!({"type": "object"})),
        }
    }

    #[test]
    fn splitter_streams_plain_text_incrementally_with_tools_enabled() {
        let mut s = StreamToolSplitter::new(vec![decl("read"), decl("bash")], vec![], None);
        let chunks = [
            "Checking ",
            "Checking the file now.\n",
            "Checking the file now.\nHere is the answer: 42.",
        ];
        let mut streamed = String::new();
        let mut delta_count = 0usize;
        for snap in chunks {
            let (d, keep) = s.push(snap);
            assert!(keep);
            if let Some(t) = d {
                streamed.push_str(&t);
                delta_count += 1;
            }
        }
        let fin = s.finalize(chunks.last().unwrap(), true);
        streamed.push_str(&fin.trailing_text);
        assert!(
            delta_count >= 2,
            "must stream incrementally before finalize"
        );
        assert!(fin.calls.is_empty());
        assert_eq!(streamed, chunks[2]);
    }

    #[test]
    fn splitter_holds_split_tool_fence_and_never_leaks_markup() {
        let mut s = StreamToolSplitter::new(vec![decl("read"), decl("edit")], vec![], None);
        let full = "Let me check.\n```tool_call\n{\"name\": \"read\", \"arguments\": {\"path\": \"src/main.rs\"}}\n```\n```tool_call\n{\"name\": \"edit\", \"arguments\": {\"path\": \"src/main.rs\", \"oldText\": \"let x = ```code```;\\n\", \"newText\": \"let x = 2;\"}}\n```";
        // Feed 1 char at a time to stress every possible split across the fence.
        let mut content = String::new();
        for (b, ch) in full.char_indices() {
            let idx = b + ch.len_utf8();
            let (d, keep) = s.push(&full[..idx]);
            assert!(keep);
            if let Some(t) = d {
                content.push_str(&t);
            }
        }
        let fin = s.finalize(full, true);
        content.push_str(&fin.trailing_text);

        assert!(
            !content.contains("tool_call"),
            "raw fence leaked: {content:?}"
        );
        assert!(!content.contains("```"), "backticks leaked: {content:?}");
        assert_eq!(content.trim(), "Let me check.");
        assert_eq!(fin.calls.len(), 2, "must parse both parallel tool calls");
        assert_eq!(fin.calls[0].name, "read");
        assert_eq!(fin.calls[1].name, "edit");
        let args1: Value = serde_json::from_str(&fin.calls[1].arguments).unwrap();
        assert_eq!(args1["oldText"], "let x = ```code```;\n");
    }

    #[test]
    fn splitter_ignores_tool_call_example_inside_markdown_code_block() {
        let mut s = StreamToolSplitter::new(vec![decl("bash")], vec![], None);
        let full = "Example format:\n```markdown\n```tool_call\n{\"name\": \"bash\", \"arguments\": {\"command\": \"ls\"}}\n```\n```\nDone.";
        let (d, keep) = s.push(full);
        assert!(keep);
        let fin = s.finalize(full, true);
        let mut out = d.unwrap_or_default();
        out.push_str(&fin.trailing_text);
        assert!(
            fin.calls.is_empty(),
            "code-block example must not trigger tool call"
        );
        assert_eq!(out, full);
    }

    #[test]
    fn splitter_respects_parallel_tool_calls_false() {
        let mut s = StreamToolSplitter::new(vec![decl("read")], vec![], None);
        let full = "```tool_call\n{\"name\": \"read\", \"arguments\": {\"path\": \"a\"}}\n```\n```tool_call\n{\"name\": \"read\", \"arguments\": {\"path\": \"b\"}}\n```";
        let _ = s.push(full);
        let fin = s.finalize(full, false);
        assert_eq!(fin.calls.len(), 1);
    }

    #[test]
    fn splitter_never_leaks_split_stop_sequence() {
        let mut s = StreamToolSplitter::new(vec![], vec!["END_MARKER".into()], None);
        let full = "Hello world END_MARKER trailing junk";
        let mut out = String::new();
        for i in 1..=full.len() {
            let (d, keep) = s.push(&full[..i]);
            if let Some(t) = d {
                out.push_str(&t);
            }
            if !keep {
                break;
            }
        }
        let fin = s.finalize(full, true);
        out.push_str(&fin.trailing_text);
        assert_eq!(out, "Hello world ");
        assert_eq!(fin.finish_reason.as_deref(), Some("stop"));
    }

    #[test]
    fn parse_json_reply_strips_fences_and_validates_required() {
        let raw = "```json\n{\"ok\": true, \"n\": 42}\n```";
        let schema = json!({"required": ["ok", "n"]});
        let (clean, prob) = parse_json_reply(raw, Some(&schema));
        assert!(prob.is_none());
        assert_eq!(clean, "{\"ok\": true, \"n\": 42}");

        let missing_schema = json!({"required": ["ok", "missing_key"]});
        let (_, prob) = parse_json_reply(raw, Some(&missing_schema));
        assert!(prob.unwrap().contains("missing_key"));
    }

    #[test]
    fn parse_reply_recovers_raw_newline_inside_tool_call_json_string() {
        // Real-world failure captured on a 9.8KB `write` tool_call: the model
        // emitted one literal newline inside `"content"` instead of `\n`.
        let raw = "```tool_call\n{\"name\": \"write\", \"arguments\": {\"path\": \"a.py\", \"content\": \"def f():\\n    for i in range(3):\n        pass\\n\"}}\n```\n";
        let (text, calls) = parse_reply(raw, &[decl("write")]);
        assert!(
            text.is_empty(),
            "must not leak tool_call into text: {text:?}"
        );
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].name, "write");
        let args: Value = serde_json::from_str(&calls[0].arguments).unwrap();
        assert_eq!(args["path"], "a.py");
        assert_eq!(
            args["content"],
            "def f():\n    for i in range(3):\n        pass\n"
        );
    }

    #[test]
    fn strip_leading_stock_failure_removes_spurious_apology_before_tool_call() {
        let raw = "I encountered an error doing what you asked. Could you try again?\n\n```tool_call\n{\"name\": \"write\", \"arguments\": {\"path\": \"x.py\", \"content\": \"ok\"}}\n```";
        let stripped = strip_leading_stock_failure(raw);
        assert!(stripped.starts_with("```tool_call"), "got: {stripped:?}");
        // Standalone apology stays untouched so `is_stock_failure` still catches it.
        let standalone = "I encountered an error doing what you asked. Could you try again?";
        assert_eq!(strip_leading_stock_failure(standalone), standalone);
        assert!(is_stock_failure(standalone));
    }

    #[test]
    fn parse_reply_recovers_js_hex_and_invalid_escapes_in_tool_call_json() {
        // Real-world failure captured in thread 723496ec L42: `\x27` inside a
        // `bash` JSON string broke strict serde_json and leaked raw ```tool_call.
        let raw = r#"```tool_call
{"name":"bash","arguments":{"command":"node -e 'console.log(\x27hi\x27, \d+)'"}}
```"#;
        let (text, calls) = parse_reply(raw, &[decl("bash")]);
        assert!(
            text.is_empty(),
            "must not leak tool_call into text: {text:?}"
        );
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].name, "bash");
        let args: Value = serde_json::from_str(&calls[0].arguments).unwrap();
        assert_eq!(args["command"], r"node -e 'console.log('hi', \d+)'");
    }

    #[test]
    fn splitter_withholds_continue_marker_prefix_without_leaking() {
        let mut s = StreamToolSplitter::new(vec![decl("bash")], vec![], None);
        for i in 1..=CONTINUE_MARKER.len() {
            let (d, keep) = s.push(&CONTINUE_MARKER[..i]);
            assert!(keep);
            assert!(
                d.is_none(),
                "must withhold marker prefix {:?}",
                &CONTINUE_MARKER[..i]
            );
        }
        assert!(s.emitted().is_empty());
        assert!(is_continue_marker(CONTINUE_MARKER));
        // Normal prose diverging from `[` streams immediately.
        let mut s2 = StreamToolSplitter::new(vec![decl("bash")], vec![], None);
        let (d1, _) = s2.push("[");
        assert!(d1.is_none());
        let (d2, _) = s2.push("[OK] Done.");
        assert_eq!(d2.as_deref(), Some("[OK] Done."));
    }

    #[test]
    fn splitter_limit_head_guard_catches_first_turn_hydrogen_fake_limit() {
        let fake = "Не удалось выполнить задачу, так как лимит вызовов инструментов в текущей сессии исчерпан (`0 remaining`). Я не могу прочитать скилл `browser-harness`, запустить `agent-browser` или открыть вкладки в Chrome для извлечения истории чатов из ChatGPT.\n\nПожалуйста, перезапусти задачу в новой сессии с доступным бюджетом вызовов инструментов (`bash` / `read`).";
        assert!(is_fake_tool_limit_stop(fake));
        let mut s = StreamToolSplitter::new(vec![decl("read"), decl("bash")], vec![], None)
            .with_limit_head_guard(true);
        let mut emitted = String::new();
        let mut cut = false;
        for (idx, ch) in fake.char_indices() {
            let end = idx + ch.len_utf8();
            let (d, keep) = s.push(&fake[..end]);
            if let Some(t) = d {
                emitted.push_str(&t);
            }
            if !keep {
                cut = true;
                break;
            }
        }
        assert!(s.emitted().is_empty(), "must leak zero bytes: {emitted:?}");
        assert!(cut || s.emitted().is_empty());
    }

    #[test]
    fn splitter_limit_head_guard_catches_fake_limit_stop_without_leaking() {
        let mut s =
            StreamToolSplitter::new(vec![decl("write")], vec![], None).with_limit_head_guard(true);
        let fake = "**Не готово** — записал первый модуль `active-zen.cjs`, но лимит tool-вызовов на этот ход исчерпан; в контур ещё не интегрирован.";
        let mut emitted = String::new();
        let mut cut = false;
        for (idx, ch) in fake.char_indices() {
            let end = idx + ch.len_utf8();
            let (d, keep) = s.push(&fake[..end]);
            if let Some(t) = d {
                emitted.push_str(&t);
            }
            if !keep {
                cut = true;
                break;
            }
        }
        assert!(cut, "must cut upstream early on fake tool-limit apology");
        assert!(emitted.is_empty(), "must leak zero bytes: {emitted:?}");
        assert!(is_fake_tool_limit_stop(fake));
        // Real blocker (missing secret) is NOT flagged as a fake tool limit.
        assert!(!is_fake_tool_limit_stop(
            "**Не готово** — нужен токен CLOUDFLARE_API_TOKEN, его нет в .env."
        ));
        // Long Russian opening sentence (~443 UTF-8 bytes) with genitive "лимита tool-вызовов".
        let long_fake = "**Не готово** — код `--space zen` реализован и подключён в контур `browser-harness`, живой Zen перезапущен с WebDriver BiDi и принимает attach, но финальный живой E2E и повторный прогон юнит-тестов после последнего фикса не успел добить из-за лимита tool-вызовов в этом ходе.";
        let mut s2 =
            StreamToolSplitter::new(vec![decl("bash")], vec![], None).with_limit_head_guard(true);
        let mut emitted2 = String::new();
        let mut cut2 = false;
        for (idx, ch) in long_fake.char_indices() {
            let end = idx + ch.len_utf8();
            let (d, keep) = s2.push(&long_fake[..end]);
            if let Some(t) = d {
                emitted2.push_str(&t);
            }
            if !keep {
                cut2 = true;
                break;
            }
        }
        assert!(cut2, "must cut long Russian fake-limit opening");
        assert!(emitted2.is_empty(), "must leak zero bytes: {emitted2:?}");
    }

    #[test]
    fn parse_reply_salvages_completed_tool_calls_before_truncated_tail_block() {
        let truncated = concat!(
            "```tool_call\n",
            "{\"name\":\"write\",\"arguments\":{\"path\":\"a.js\",\"content\":\"console.log(1);\"}}\n",
            "```\n\n",
            "```tool_call\n",
            "{\"name\":\"write\",\"arguments\":{\"path\":\"b.js\",\"content\":\"console.log(2);\"}}\n",
            "```\n\n",
            "```tool_call\n",
            "{\"name\":\"write\",\"arguments\":{\"path\":\"c.md\",\"content\":\"truncated mid-sentence without closing fence"
        );
        let (_, calls) = parse_reply(truncated, &[decl("write")]);
        assert_eq!(calls.len(), 2, "must salvage both completed calls");
        assert!(calls[0].arguments.contains("a.js"));
        assert!(calls[1].arguments.contains("b.js"));
    }

    #[test]
    fn build_compact_prompt_condenses_old_large_tool_results_but_keeps_recent_verbatim() {
        use crate::protocol::{Backend, Part, ToolResult};
        let big_old = "A".repeat(45_000);
        let big_new = "Z".repeat(45_000);
        let mut messages = vec![Message {
            role: "user".into(),
            parts: vec![Part {
                text: "task".into(),
                ..Default::default()
            }],
        }];
        for i in 0..10 {
            messages.push(Message {
                role: "assistant".into(),
                parts: vec![Part {
                    call: Some(ToolCall {
                        id: format!("c{i}"),
                        name: "read".into(),
                        arguments: "{}".into(),
                        thought_signature: None,
                    }),
                    ..Default::default()
                }],
            });
            messages.push(Message {
                role: "user".into(),
                parts: vec![Part {
                    result: Some(ToolResult {
                        call_id: format!("c{i}"),
                        name: "read".into(),
                        content: if i < 6 {
                            big_old.clone()
                        } else {
                            big_new.clone()
                        },
                    }),
                    ..Default::default()
                }],
            });
        }
        let req = Request {
            backend: Backend::Web,
            model: "gemini-4-neon".into(),
            effort: None,
            system: String::new(),
            messages,
            tools: vec![decl("read")],
            tool_choice: ToolChoice::Auto,
            parallel_tool_calls: true,
            response_format: ResponseFormat::Text,
            stop: vec![],
            max_tokens: None,
            stream: true,
            conversation_key: None,
        };
        let full = build_prompt(&req);
        let compact = build_compact_prompt(&req);
        assert!(
            compact.len() < full.len() - 100_000,
            "expected >100KB reduction: full={} compact={}",
            full.len(),
            compact.len()
        );
        assert!(compact.contains("condensed to fit web prefill budget"));
        assert!(
            compact.contains(&big_new),
            "recent tool results must stay verbatim"
        );
    }
}
