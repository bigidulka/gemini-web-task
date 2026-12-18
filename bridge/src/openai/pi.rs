//! A Task continues to run while Pi owns an ordinary OpenAI tool turn.
//! Only structured, validated requests from the peer-checked MCP socket enter here.
use super::*;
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
    tx: oneshot::Sender<(Output, Value)>,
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
                && m.tool_calls
                    .as_ref()
                    .is_some_and(|c| c.len() == 1 && c[0].id == id && c[0].function.name == p.name)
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
    if map.remove(id).unwrap().tx.send((tx, message)).is_err() {
        return bad();
    }
    Some(response(rx))
}

pub(super) struct Relay {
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
        let tools: Vec<_> = body
            .tools
            .iter()
            .filter(|t| !disabled && selected.is_none_or(|n| n == t.function.name))
            .filter(|t| {
                !turn.starts_with('c')
                    || !["delegate_task", "agent_start"]
                        .iter()
                        .any(|name| t.function.name.ends_with(name))
            })
            .map(|t| &t.function)
            .collect();
        if tools.is_empty() && !disabled {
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

    pub async fn exchange(
        &mut self,
        call: Value,
        out: &mut Output,
        id: &str,
        model: &str,
        created: i64,
    ) -> Option<()> {
        let call_id = call["id"].as_str()?;
        let name = call["name"].as_str()?;
        if !self.names.contains(name) || !call["arguments"].is_object() {
            return None;
        }
        let (tx, rx) = oneshot::channel();
        PENDING.lock().unwrap().insert(
            call_id.into(),
            Pending {
                key: self.key.clone(),
                model: model.into(),
                name: name.into(),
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
            timeout(Duration::from_secs(90), rx)
                .await
                .ok()
                .and_then(Result::ok)
        } else {
            None
        };
        PENDING.lock().unwrap().remove(call_id);
        let (next, content) = result?;
        *out = next;
        out.send(chunk(json!({"role":"assistant","content":""}), Value::Null))
            .ok()?;
        let raw = format!("{content}\n");
        self.lines
            .get_mut()
            .get_mut()
            .write_all(raw.as_bytes())
            .await
            .ok()
    }
}

#[tokio::test]
async fn task_tool_handoff_stays_scoped_and_consumes_result_once() {
    let (a, b) = UnixStream::pair().unwrap();
    let mut relay = Relay {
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
            .unwrap();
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
    driver.await.unwrap();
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
