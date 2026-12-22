//! A Task continues to run while Pi owns an ordinary OpenAI tool turn.
//! Only structured, validated requests from the peer-checked MCP socket enter here.
use super::*;
use crate::web::task::Confirmation;

const CONFIRM: &str = "gemini_task_confirm";
use std::collections::HashSet;
use std::sync::LazyLock;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::UnixStream;
use tokio::sync::oneshot;
use tokio::time::{timeout, Duration};

type Output = tokio::sync::mpsc::UnboundedSender<Result<Bytes, Infallible>>;
struct Pending {
    key: String,
    model: String,
    name: String,
    preview: Option<Value>,
    tx: oneshot::Sender<(Output, Value, u64)>,
}
static PENDING: LazyLock<Mutex<HashMap<String, Pending>>> = LazyLock::new(Default::default);
type Runs = HashMap<String, (String, tokio::sync::watch::Sender<()>)>;
static ACTIVE: LazyLock<Mutex<Runs>> = LazyLock::new(Default::default);

pub(super) struct Active(String);
impl Active {
    pub async fn claim(key: &str, hash: &str) -> Result<Self, BridgeError> {
        let busy = || BridgeError::InvalidRequest("Task session already running".into());
        let mut done = {
            let mut active = ACTIVE.lock().unwrap();
            match active.get(key) {
                Some((old, _)) if old == hash => return Err(busy()),
                Some((_, tx)) => tx.subscribe(),
                None => {
                    active.insert(key.into(), (hash.into(), tokio::sync::watch::channel(()).0));
                    return Ok(Self(key.into()));
                }
            }
        };
        // A separate child completion can wake T3 while the parent is settling.
        // Wait for the persisted cursor, never dispatch two prompts concurrently.
        let _ = timeout(Duration::from_secs(100), done.changed())
            .await
            .map_err(|_| busy())?;
        let mut active = ACTIVE.lock().unwrap();
        if active.contains_key(key) {
            return Err(busy());
        }
        active.insert(key.into(), (hash.into(), tokio::sync::watch::channel(()).0));
        Ok(Self(key.into()))
    }
}
impl Drop for Active {
    fn drop(&mut self) {
        ACTIVE.lock().unwrap().remove(&self.0);
    }
}

pub(super) fn response(
    rx: tokio::sync::mpsc::UnboundedReceiver<Result<Bytes, Infallible>>,
) -> Response {
    Response::builder()
        .header("content-type", "text/event-stream")
        .header("cache-control", "no-cache")
        .body(Body::from_stream(UnboundedReceiverStream::new(rx)))
        .unwrap()
}

// Pi triggers compaction from the last response's usage. Measure the local
// window with its JS length / 4 heuristic, even when Gemini sees only a delta.
pub(super) fn window_tokens(body: &ChatRequest) -> u64 {
    let len = |s: &str| s.encode_utf16().count() as u64;
    let mut tokens = 0;
    for msg in &body.messages {
        let mut chars = msg.content.as_ref().map_or(0, |c| len(&content_to_text(c)));
        for call in msg.tool_calls.iter().flatten() {
            chars += len(&call.function.name) + len(&call.function.arguments);
        }
        tokens += chars.div_ceil(4);
    }
    for tool in &body.tools {
        tokens += len(&serde_json::to_string(&tool.function).unwrap_or_default()).div_ceil(4);
    }
    tokens
}

pub(super) fn report_window(usage: &mut crate::protocol::Usage, tokens: u64) {
    usage.prompt_tokens = tokens;
    usage.total_tokens = tokens + usage.completion_tokens;
}

// Never treat a late, duplicate or uncorrelated result as a new user prompt.
pub(super) fn resume(key: &str, body: &ChatRequest) -> Option<Response> {
    let bad = || {
        Some(error_response(&BridgeError::InvalidRequest(
            "No matching live Task tool call".into(),
        )))
    };
    // T3 may append a child notification to the same batch, after a tool result.
    let index = body
        .messages
        .iter()
        .rposition(|m| m.role != "user" && m.role != "system" && m.role != "developer")?;
    let result = &body.messages[index];
    if result.role != "tool" {
        return None;
    }
    let id = result.tool_call_id.as_deref().unwrap_or_default();
    let tail = &body.messages[index + 1..];
    let mut map = PENDING.lock().unwrap();
    let Some(p) = map.get(id) else {
        return if tail.iter().any(|m| m.role == "user") {
            None
        } else {
            bad()
        };
    };
    if !body.stream
        || p.key != key
        || p.model != body.model
        || result.name.as_ref().is_some_and(|s| s != &p.name)
        || !body.messages[..index].last().is_some_and(|m| {
            m.role == "assistant"
                && m.tool_calls.as_ref().is_some_and(|c| {
                    c.len() == 1
                        && c[0].id == id
                        && c[0].function.name == p.name
                        && p.preview.as_ref().is_none_or(|args| {
                            serde_json::from_str::<Value>(&c[0].function.arguments)
                                .ok()
                                .as_ref()
                                == Some(args)
                        })
                })
        })
    {
        return bad();
    }
    let Some(content) = result.content.as_ref() else {
        return bad();
    };
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let text: String = content_to_text(content).chars().take(65536).collect();
    let mut message = json!({"id":id,"content":text});
    let updates: Vec<_> = tail
        .iter()
        .filter(|m| m.role == "user")
        .filter_map(|m| m.content.as_ref())
        .map(|c| content_to_text(c).chars().take(8192).collect::<String>())
        .take(4)
        .collect();
    if !updates.is_empty() {
        message["user_updates"] = json!(updates);
    }
    let pending = map.remove(id).unwrap();
    drop(map);
    if pending.tx.send((tx, message, window_tokens(body))).is_err() {
        return bad();
    }
    Some(response(rx))
}

enum Guard {
    Open,
    Expected(String, Value),
    Denied,
}

pub(super) struct Relay {
    confirm_enabled: bool,
    guard: Guard,
    lines: Lines<BufReader<UnixStream>>,
    key: String,
    names: HashSet<String>,
}

impl Relay {
    pub async fn open(
        key: &str,
        turn: &str,
        body: &ChatRequest,
    ) -> Result<Option<Self>, BridgeError> {
        let disabled = body.tool_choice.as_ref().is_some_and(|v| v == "none");
        if !disabled && body.tools.is_empty() {
            return Ok(None);
        }
        if !body.stream {
            return Err(BridgeError::InvalidRequest(
                "Task tool policy requires streaming".into(),
            ));
        }
        let selected = body
            .tool_choice
            .as_ref()
            .and_then(|v| v["function"]["name"].as_str());
        // A bridge-only UI tool. Never expose it to Gemini's MCP catalog.
        let confirm_enabled = !disabled
            && selected.is_none()
            && body.tools.iter().any(|t| t.function.name == CONFIRM);
        let tools: Vec<_> = body
            .tools
            .iter()
            .filter(|t| {
                t.function.name != CONFIRM
                    && !disabled
                    && selected.is_none_or(|n| n == t.function.name)
            })
            .filter(|t| {
                !turn.starts_with('c')
                    || !["delegate_task", "agent_start"]
                        .iter()
                        .any(|name| t.function.name.ends_with(name))
            })
            .map(|t| &t.function)
            .collect();
        if tools.is_empty() && !disabled && !confirm_enabled {
            return Err(BridgeError::InvalidRequest(
                "Unknown requested Task tool".into(),
            ));
        }
        let socket =
            std::os::unix::net::UnixStream::connect(crate::web::task::control_socket_path())
                .map_err(|_| BridgeError::Unavailable("Pi relay not running".into()))?;
        if !crate::t3_context::verify_control_server(&socket) {
            return Err(BridgeError::Internal("Unverified Pi relay peer".into()));
        }
        let failed = || BridgeError::Unavailable("Pi catalog rejected by Dev MCP".into());
        socket.set_nonblocking(true).map_err(|_| failed())?;
        let mut lines = BufReader::new(UnixStream::from_std(socket).map_err(|_| failed())?).lines();
        let data = format!("{}\n", json!({"action":"pi","turn_id":turn,"tools":tools}));
        timeout(Duration::from_secs(5), async {
            lines
                .get_mut()
                .get_mut()
                .write_all(data.as_bytes())
                .await
                .map_err(|_| failed())?;
            if lines.next_line().await.map_err(|_| failed())?.as_deref() != Some(r#"{"ok":true}"#) {
                return Err(failed());
            }
            Ok(())
        })
        .await
        .map_err(|_| failed())??;
        info!(count = tools.len(), "Pi Task tools attached");
        Ok(Some(Self {
            confirm_enabled,
            guard: Guard::Open,
            lines,
            key: key.into(),
            names: tools.iter().map(|t| t.name.clone()).collect(),
        }))
    }

    pub async fn next(relay: &mut Option<Self>) -> Option<Value> {
        match relay {
            None => std::future::pending().await,
            Some(r) => serde_json::from_str(&r.lines.next_line().await.ok()??).ok(),
        }
    }

    pub fn can_confirm(&self, action: &Confirmation) -> bool {
        self.confirm_enabled
            && self.names.contains(&action.name)
            && matches!(self.guard, Guard::Open)
    }

    pub async fn confirm(
        &mut self,
        action: Confirmation,
        out: &mut Output,
        id: &str,
        model: &str,
        created: i64,
    ) -> Option<u64> {
        let call = json!({
            "id":format!("call_confirm_{}", uuid::Uuid::new_v4().simple()),
            "name":CONFIRM,
            "arguments":{"tool":action.name, "arguments":action.arguments.to_string()}
        });
        let (tokens, reply) = self.ask(&call, out, id, model, created).await?;
        // Never send the UI answer to the tool socket. Only the matching
        // operation may cross the relay after Google's confirmation step.
        let allowed = reply["content"] == r#"{"confirmed":true}"# && !out.is_closed();
        self.guard = if allowed {
            Guard::Expected(action.name, action.arguments)
        } else {
            Guard::Denied
        };
        action.reply.send(allowed).ok()?;
        Some(tokens)
    }

    pub async fn exchange(
        &mut self,
        call: Value,
        out: &mut Output,
        id: &str,
        model: &str,
        created: i64,
    ) -> Option<u64> {
        let name = call["name"].as_str()?;
        if !self.names.contains(name) || !call["arguments"].is_object() {
            return None;
        }
        let (tokens, content) = match &self.guard {
            Guard::Open => self.ask(&call, out, id, model, created).await?,
            Guard::Expected(tool, args) if name == tool && call["arguments"] == *args => {
                self.guard = Guard::Open;
                self.ask(&call, out, id, model, created).await?
            }
            _ => {
                self.guard = Guard::Denied;
                self.write_result(&json!({"id":call["id"], "content":"Action not authorized. Stop. Do not retry."})).await?;
                return Some(0);
            }
        };
        self.write_result(&content).await?;
        Some(tokens)
    }

    async fn write_result(&mut self, content: &Value) -> Option<()> {
        self.lines
            .get_mut()
            .get_mut()
            .write_all(format!("{content}\n").as_bytes())
            .await
            .ok()
    }

    async fn ask(
        &self,
        call: &Value,
        out: &mut Output,
        id: &str,
        model: &str,
        created: i64,
    ) -> Option<(u64, Value)> {
        let call_id = call["id"].as_str()?;
        let name = call["name"].as_str()?;
        let (tx, rx) = oneshot::channel();
        PENDING.lock().unwrap().insert(
            call_id.into(),
            Pending {
                key: self.key.clone(),
                model: model.into(),
                name: name.into(),
                preview: (name == CONFIRM).then(|| call["arguments"].clone()),
                tx,
            },
        );
        let chunk = |delta: Value, reason: Value| {
            Ok(sse_bytes(&json!({
                "id":id,"object":"chat.completion.chunk","created":created,"model":model,
                "choices":[{"index":0,"delta":delta,"finish_reason":reason}]
            })))
        };
        let delta = json!({"tool_calls":[{"index":0,"id":call_id,"type":"function",
            "function":{"name":name,"arguments":call["arguments"].to_string()}}]});
        let sent = out.send(chunk(delta, Value::Null)).is_ok()
            && out.send(chunk(json!({}), json!("tool_calls"))).is_ok()
            && out
                .send(Ok(Bytes::from_static(b"data: [DONE]\n\n")))
                .is_ok();
        // Release the last sender now. Some clients start execution only at EOF.
        *out = tokio::sync::mpsc::unbounded_channel().0;
        let result = if sent {
            timeout(
                Duration::from_secs(if name == CONFIRM { 240 } else { 900 }),
                rx,
            )
            .await
            .ok()
            .and_then(Result::ok)
        } else {
            None
        };
        PENDING.lock().unwrap().remove(call_id);
        let (next, content, tokens) = result?;
        *out = next;
        out.send(chunk(json!({"role":"assistant","content":""}), Value::Null))
            .ok()?;
        Some((tokens, content))
    }
}

#[tokio::test]
async fn task_tool_handoff_stays_scoped_and_consumes_result_once() {
    let (a, b) = UnixStream::pair().unwrap();
    let mut relay = Relay {
        confirm_enabled: true,
        guard: Guard::Open,
        lines: BufReader::new(a).lines(),
        key: "source".into(),
        names: HashSet::from(["nonce".into()]),
    };
    let (mut out, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let driver = tokio::spawn(async move {
        relay
            .exchange(
                json!({"id":"call_unique","name":"nonce","arguments":{"value":7}}),
                &mut out,
                "s",
                "gemini-task-neon",
                1,
            )
            .await
            .unwrap()
    });
    let chunk = rx.recv().await.unwrap().unwrap();
    assert!(std::str::from_utf8(&chunk).unwrap().contains("call_unique"));
    let body:ChatRequest=serde_json::from_value(json!({"model":"gemini-task-neon","stream":true,"messages":[
        {"role":"assistant","tool_calls":[{"id":"call_unique","function":{"name":"nonce","arguments":"{}"}}]},
        {"role":"tool","tool_call_id":"call_unique","content":"answer"},
        {"role":"user","content":"child ready"}
    ]})).unwrap();
    timeout(Duration::from_secs(2), async {
        while rx.recv().await.is_some() {}
    })
    .await
    .unwrap();
    assert_eq!(resume("other", &body).unwrap().status(), 400);
    let response = resume("source", &body).unwrap();
    assert_eq!(response.status(), 200);
    let mut late = body;
    late.messages.pop();
    assert_eq!(resume("source", &late).unwrap().status(), 400);
    // Including the post-tool child notification, not only the initial prompt.
    assert_eq!(driver.await.unwrap(), 7);
    let line = BufReader::new(b)
        .lines()
        .next_line()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&line).unwrap(),
        json!({"id":"call_unique","content":"answer","user_updates":["child ready"]})
    );
}

#[tokio::test]
async fn task_no_tools_policy_cannot_fall_back_to_direct_mcp() {
    let body: ChatRequest = serde_json::from_value(
        json!({"model":"gemini-task-neon","messages":[],"tool_choice":"none"}),
    )
    .unwrap();
    assert!(matches!(
        Relay::open("k", "t", &body).await,
        Err(BridgeError::InvalidRequest(_))
    ));
}

#[tokio::test]
async fn task_concurrent_followup_waits_for_previous_cursor() {
    let first = Active::claim("turn-lock", "start").await.unwrap();
    assert!(Active::claim("turn-lock", "start").await.is_err());
    let next = tokio::spawn(Active::claim("turn-lock", "completion"));
    tokio::task::yield_now().await;
    assert!(!next.is_finished());
    drop(first);
    assert!(next.await.unwrap().is_ok());
}

// Pi's summary requests have no session identity. The durable history stays in
// Gemini. Retain bounded, verbatim excerpts for Pi and subsequent handoffs.
const SUMMARY_SYSTEM: &str = "You are a context summarization assistant. Your task is to read a conversation between a user and an AI assistant, then produce a structured summary following the exact format specified.

Do NOT continue the conversation. Do NOT respond to any questions in the conversation. ONLY output the structured summary.";

fn excerpt(s: &str, head: usize, tail: usize) -> String {
    let Some((start, _)) = s.char_indices().nth(head) else {
        return s.to_owned();
    };
    let end = s
        .char_indices()
        .rev()
        .nth(tail)
        .map_or(0, |(n, c)| n + c.len_utf8());
    if end <= start {
        s.to_owned()
    } else {
        format!("{}\n[… excerpt …]\n{}", &s[..start], &s[end..])
    }
}

pub(super) fn checkpoint(system: &str, prompt: &str) -> Option<Result<String, BridgeError>> {
    if system.trim() != SUMMARY_SYSTEM {
        return None;
    }
    let (history, previous, instructions) = if let Some(input) =
        prompt.strip_prefix("# Conversation\n")
    {
        let (history, instructions) = input.rsplit_once("\n\n# Instructions\n")?;
        instructions
            .strip_prefix("The messages above are earlier context from an ongoing conversation.")?;
        (history, "", instructions)
    } else {
        let input = prompt.strip_prefix("<conversation>\n")?;
        let (history, rest) = input.rsplit_once("\n</conversation>\n\n")?;
        if let Some(update) = rest.strip_prefix("<previous-summary>\n") {
            let (previous, instructions) = update.rsplit_once("\n</previous-summary>\n\n")?;
            instructions
                .strip_prefix("The messages above are NEW conversation messages to incorporate")?;
            (history, previous, instructions)
        } else {
            rest.strip_prefix("The messages above are a conversation to summarize.")?;
            (history, "", rest)
        }
    };
    let mut users = String::new();
    let mut progress = String::new();
    let mut target = None;
    let mut calls = 0;
    for block in history.split("\n\n") {
        if block.starts_with("[User]: ") {
            target = Some(&mut users);
        } else if block.starts_with("[Assistant]: ") {
            target = Some(&mut progress);
        } else if block.starts_with("[Assistant tool calls]: ")
            || block.starts_with("[Tool result]: ")
        {
            calls += usize::from(block.starts_with("[Assistant tool calls]: "));
            target = None;
        }
        if let Some(out) = &mut target {
            out.push_str(block);
            out.push_str("\n\n");
        }
    }
    if users.is_empty() && progress.is_empty() && calls == 0 && previous.is_empty() {
        return Some(Err(BridgeError::InvalidRequest(
            "Pi checkpoint has no usable history".into(),
        )));
    }
    let focus = instructions
        .split_once("\n\nAdditional focus: ")
        .map_or("", |(_, s)| s);
    let mut text = excerpt(previous, 4096, 2048);
    text.push_str("\n\n## Pi checkpoint — historical excerpts\n");
    if !focus.is_empty() {
        text.push_str(&format!("Focus: {}\n", excerpt(focus, 256, 256)));
    }
    text.push_str(&excerpt(&users, 1024, 3072));
    text.push_str(&excerpt(&progress, 512, 3584));
    text.push_str(&format!(
        "\nTool request groups: {calls}. Check results before repeating actions."
    ));
    Some(Ok(text.trim().to_owned()))
}

#[test]
fn task_checkpoint_is_local_bounded_and_preserves_updates() {
    let initial = format!("<conversation>\n[User]: goal {}\n\n[Assistant tool calls]: read(secret)\n\n[Tool result]: raw\n\nmore\n\n[User]: решение\n\n[Assistant]: done\n</conversation>\n\nThe messages above are a conversation to summarize.", "я".repeat(730000));
    let checkpoint_text = |p| checkpoint(SUMMARY_SYSTEM, p).unwrap().unwrap();
    let first = checkpoint_text(&initial);
    assert!(first.contains("goal") && first.contains("решение") && first.contains("done"));
    assert!(first.chars().count() < 4500 && !first.contains("secret") && !first.contains("raw"));
    let update = format!("<conversation>\n[User]: next\n</conversation>\n\n<previous-summary>\n{first}\n</previous-summary>\n\nThe messages above are NEW conversation messages to incorporate\n\nAdditional focus: tests");
    let next = checkpoint_text(&update);
    assert!(next.contains("goal") && next.contains("next") && next.contains("tests"));
    let split = "# Conversation\n[Assistant]: ready\n\n# Instructions\nThe messages above are earlier context from an ongoing conversation.";
    assert!(checkpoint_text(split).contains("ready"));
    assert!(checkpoint("regular", &initial).is_none());
    assert!(checkpoint(SUMMARY_SYSTEM, "ordinary question").is_none());
}

#[test]
fn task_usage_includes_pi_history_and_resets_after_compaction() {
    let mut body: ChatRequest =
        serde_json::from_value(json!({"model":"gemini-task-neon","messages":[
            {"role":"user","content":[{"type":"text","text":"я".repeat(730000)}]},
            {"role":"assistant","content":"done"},
            {"role":"user","content":"go"}
        ]}))
        .unwrap();
    let mut usage = crate::protocol::Usage {
        completion_tokens: 3,
        ..Default::default()
    };
    report_window(&mut usage, window_tokens(&body));
    assert_eq!(usage.total_tokens, 182505);
    body.messages[0].content = Some(json!("🧪📍"));
    report_window(&mut usage, window_tokens(&body));
    assert_eq!((usage.prompt_tokens, usage.total_tokens), (3, 6));
}

#[tokio::test]
async fn task_confirmation_binds_preview_and_blocks_a_changed_action() {
    let (a, b) = UnixStream::pair().unwrap();
    let mut relay = Relay {
        confirm_enabled: true,
        guard: Guard::Open,
        lines: BufReader::new(a).lines(),
        key: "card".into(),
        names: HashSet::from(["read".into()]),
    };
    let (reply, result) = oneshot::channel();
    let action = Confirmation {
        name: "read".into(),
        arguments: json!({"path":"sample"}),
        reply,
    };
    let (mut out, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let driver = tokio::spawn(async move {
        relay
            .confirm(action, &mut out, "s", "gemini-task-neon", 1)
            .await
            .unwrap();
        relay
            .exchange(
                json!({"id":"changed","name":"read","arguments":{"path":"other"}}),
                &mut out,
                "s",
                "gemini-task-neon",
                1,
            )
            .await
    });
    let bytes = rx.recv().await.unwrap().unwrap();
    let event: Value = serde_json::from_slice(&bytes[6..]).unwrap();
    let call = &event["choices"][0]["delta"]["tool_calls"][0];
    let mut body:ChatRequest=serde_json::from_value(json!({"model":"gemini-task-neon","stream":true,"messages":[
        {"role":"assistant","tool_calls":[call]}, {"role":"tool","tool_call_id":call["id"],"content":"{\"confirmed\":true}"}
    ]})).unwrap();
    let args = &mut body.messages[0].tool_calls.as_mut().unwrap()[0]
        .function
        .arguments;
    let original = std::mem::replace(args, "{}".into());
    assert_eq!(resume("card", &body).unwrap().status(), 400);
    body.messages[0].tool_calls.as_mut().unwrap()[0]
        .function
        .arguments = original;
    let _response = resume("card", &body).unwrap();
    assert!(result.await.unwrap());
    assert_eq!(resume("card", &body).unwrap().status(), 400);
    body.messages.push(serde_json::from_value(json!({"role":"user","content":"next"})).unwrap());
    assert!(resume("card", &body).is_none());
    assert_eq!(driver.await.unwrap(), Some(0));
    let line = BufReader::new(b)
        .lines()
        .next_line()
        .await
        .unwrap()
        .unwrap();
    assert!(line.contains("not authorized") && !line.contains("confirmed"));
}
