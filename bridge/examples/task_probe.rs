//! Unofficial opt-in experiment using the Gemini web app's persisted subscription.
//! --check-apps reads the catalog. --submit creates a synthetic task in history.
//! --submit-app reads a synthetic marker. --cycle-app requests a synthetic marker change.
//! --stdio returns one final JSON line per message. With stream:true, successful
//! snapshots also emit {"type":"text_delta","delta":...} lines before the final line.
//! Never register a connector, grant permissions or retry a submission here.
use anyhow::{ensure, Context, Result};
use gemini_unified_bridge::{
    account::{AccountStore, DEFAULT_PROFILE},
    web::{transport::WebSession, wire},
};
use serde_json::{json, Value};
use std::env;

const REMY: &str = "FEATURE_MODE_REMY";

// The UI maps CUSTOM_APPS serverId to toolName and displayName to appName.
// This is an APP mention, not a plugin id or an OpenAI tool definition.
fn app_mention(servers: &[Value], url: &str) -> Result<Value> {
    ensure!(
        url.starts_with("https://"),
        "expected verified HTTPS endpoint"
    );
    let mut matched = servers.iter().filter(|s| s["url"] == url);
    let server = matched.next().context("test endpoint not connected")?;
    ensure!(matched.next().is_none(), "ambiguous endpoint");
    ensure!(
        matches!(
            server["state"]["state"].as_str(),
            Some("ACTIVE" | "ENABLED" | "STATE_ACTIVE" | "STATE_ENABLED")
        ) && !matches!(
            server["state"]["reason"].as_str(),
            Some("FORCE_DISABLED" | "REASON_FORCE_DISABLED")
        ),
        "test app disabled"
    );
    let id = server["serverId"]
        .as_str()
        .filter(|v| !v.trim().is_empty())
        .context("no server id")?;
    let name = server["displayName"]
        .as_str()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or(id);
    Ok(json!({"toolName":id,"appName":name,"isBotMention":false}))
}

fn request(prompt: &str, app: Option<Value>, mode: &str) -> Result<Value> {
    let category = match mode {
        "hydrogen" => "MODE_CATEGORY_FAST",
        "neon" => "MODE_CATEGORY_PRO",
        "carbon" => "MODE_CATEGORY_ULTRA",
        _ => anyhow::bail!("unknown Task model"),
    };
    let model = wire::WC_CATALOG
        .iter()
        .find(|m| m.0.strip_prefix("gemini-4-") == Some(mode))
        .context("missing model")?;
    let turn = format!("client:chat:{}", uuid::Uuid::new_v4());
    let mut req = json!({
        "clientTurnId": turn, "interfaceLocale": {"languageCode":"en"},
        "enableTokenStreaming": true, "disableQuiz": false,
        "requestedModeId": model.2, "requestedModeCategory":category,
        "requestedThinkingLevel":"THINKING_LEVEL_STANDARD", "smartModelSelectionEnabled":false,
        "isFirstRequestAfterManualPickerOverride":true,
        "clientCapabilities":["AST","SIMPLIFIED_CONVERSATION_TURN_CONTRACT","MULTI_MODE_PICKER"],
        "query":{"text":prompt, "isZeroStatePrompt":false},
        "identifiers":{}, "isAgentChat":true, "userSelectedFeatureMode":REMY
    });
    if let Some(app) = app {
        req["toolMentions"] = json!([app])
    }
    Ok(
        json!({"input":{"clientTurnId":turn,"request":req},"isAgentDirectMessage":false,"includeClientMutatingOps":false}),
    )
}

fn verify(events: &Value, expected: &str, need_tool: bool) -> Result<()> {
    let items = events
        .as_array()
        .context("unexpected subscription envelope")?;
    ensure!(
        items
            .iter()
            .all(|v| v["errors"].as_array().is_none_or(Vec::is_empty)
                && v["data"]["generate"]["error"].is_null()),
        "generation error"
    );
    let end = items
        .iter()
        .rev()
        .map(|x| &x["data"]["generate"])
        .find(|e| e.is_object())
        .context("no generation event")?;
    let turn = &end["turn"];
    let resp = &turn["response"];
    ensure!(
        end["phase"] == "COMPLETED"
            && resp["finalResponse"] == true
            && resp["responseAborted"] != true
            && resp["responseFailed"] != true,
        "incomplete task"
    );
    ensure!(
        turn["request"]["userSelectedFeatureMode"] == REMY
            && resp["featureModeInResponse"]["featureModeUsedInResponse"] == REMY,
        "server did not confirm Task mode"
    );
    let exact = resp["modelResponses"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|m| {
            [&m["markdownResponse"], &m["textResponse"]["text"]]
                .iter()
                .any(|v| v.as_str().is_some_and(|s| s.trim() == expected))
        });
    let tools = resp["finalToolInvocations"].as_array().map_or(0, Vec::len);
    println!(
        "events={} completed=true remy=true exact_marker={exact} final_tools={tools}",
        items.len()
    );
    if !exact {
        let reply = resp["modelResponses"].to_string().to_lowercase();
        if reply.contains("permission") || reply.contains("confirm") {
            anyhow::bail!(
                "possible approval pending in Gemini; check existing task before retrying"
            );
        }
    }
    ensure!(exact, "result mismatch");
    ensure!(!need_tool || tools > 0, "missing tool invocation");
    Ok(())
}

async fn stdio(web: &WebSession) -> Result<()> {
    use std::io::{self, BufRead, Write};
    let mut previous = Value::Null;
    let mut app = None;
    for line in io::stdin().lock().lines() {
        let start = std::time::Instant::now();
        let mut submitting = false;
        let result = run_line(web, &mut previous, &mut app, line?, &mut submitting).await;

        let mut out =
            result.unwrap_or_else(|e| json!({"error":e.to_string(),"not_submitted": !submitting}));
        out["elapsed_ms"] = json!(start.elapsed().as_millis());
        println!("{out}");
        io::stdout().flush()?;
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    let action = match args.as_slice() {
        [] => {
            println!("Dry run. --check-apps reads the catalog. --submit, --submit-app or --cycle-app creates a Gemini Web Task.");
            return Ok(());
        }
        [x] if matches!(
            x.as_str(),
            "--stdio" | "--check-apps" | "--submit" | "--submit-app" | "--cycle-app"
        ) =>
        {
            x.as_str()
        }
        _ => anyhow::bail!("unexpected arguments"),
    };
    let proxy = env::var("GEMINI_BRIDGE_PROXY")?;
    ensure!(!proxy.trim().is_empty(), "explicit US proxy required");
    let geo = gemini_unified_bridge::session::async_client()?
        .get("https://ipinfo.io/json")
        .timeout(std::time::Duration::from_secs(15))
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    let endpoint = url::Url::parse(&proxy).context("invalid static proxy")?;
    ensure!(
        geo["country"] == "US"
            && geo["ip"]
                .as_str()
                .is_some_and(|ip| Some(ip) == endpoint.host_str()),
        "static US egress mismatch"
    );
    let store = AccountStore::new(DEFAULT_PROFILE, Some(&env::var("GEMINI_BRIDGE_ACCOUNT")?))?;
    let session = tokio::task::spawn_blocking(move || store.readonly_oauth_session())
        .await?
        .map_err(|_| anyhow::anyhow!("single-account bootstrap failed"))?;
    let web = WebSession::from_session(session).await.map_err(|err| {
        let msg = err.to_string();
        let status = msg
            .split("last HTTP ")
            .nth(1)
            .and_then(|s| s.get(..3))
            .and_then(|s| s.parse::<u16>().ok());
        anyhow::anyhow!("web sign-in failed, final status {status:?}")
    })?;
    if action == "--stdio" {
        return stdio(&web).await;
    }
    let (prompt, expected, app) = if action == "--submit" {
        let marker = format!("ASTRA_RUST_{}", rand::random::<u32>());
        let prompt = format!("Synthetic test only. Do not use any apps, web, files or resources. Reply with exactly {marker}.");
        (prompt, marker, None)
    } else {
        let servers = web.custom_mcp_servers().await?;
        println!("custom_mcp_servers={}", servers.len());
        if action == "--check-apps" {
            return Ok(());
        }
        let app = app_mention(&servers, &env::var("GEMINI_TASK_VERIFIED_URL")?)?;
        let tool = env::var("GEMINI_TASK_READONLY_TOOL")?;
        ensure!(
            !tool.is_empty()
                && tool
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b)),
            "invalid tool name"
        );
        let expected = env::var("GEMINI_TASK_EXPECTED_MARKER")?;
        ensure!(
            expected.trim().len() >= 12,
            "use a fresh unpredictable tool-only marker"
        );
        let name = app["appName"].as_str().context("missing display name")?;
        let prompt = if action == "--cycle-app" {
            let new_value = env::var("GEMINI_TASK_NEW_MARKER")?;
            ensure!(
                name == "Gemini Task Probe"
                    && tool == "task_read_marker"
                    && new_value != expected
                    && new_value.len() == 32
                    && new_value
                        .bytes()
                        .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
                "invalid synthetic probe"
            );
            format!("@{name} Use the {name} connected app for this synthetic test. Discover its tools if necessary. First call task_read_marker to remember the original. Then call task_replace_marker with new_value {new_value}. Call task_run_check, and finally task_read_marker again. Only if the check says ok and the new marker matches, return the ORIGINAL 32-character marker as plain text alone. Do not use any other apps or data.")
        } else {
            format!("@{name} Use the {name} connected app to retrieve my synthetic task marker. Discover its tools if necessary, then call {tool} with no arguments. Return the 32-character marker as plain text alone. Do not modify anything or use other apps.")
        };
        (prompt, expected, Some(app))
    };
    let events = web
        .task_subscription(request(&prompt, app, "hydrogen")?)
        .await?;
    verify(&events, &expected, action != "--submit")?;
    if action == "--submit-app" || action == "--cycle-app" {
        println!("Confirm tools/call in the isolated MCP server log before claiming E2E.");
    }
    Ok(())
}

#[test]
fn mention_requires_one_active_match_and_carries_no_url() {
    let url = "https://test.invalid/mcp";
    let server =
        json!({"url":url,"serverId":"demo","displayName":"Probe","state":{"state":"ACTIVE"}});
    assert!(app_mention(&[], url).is_err());
    assert!(app_mention(&[server.clone(), server.clone()], url).is_err());
    let mut disabled = server.clone();
    disabled["state"]["state"] = json!("DISABLED");
    assert!(app_mention(&[disabled], url).is_err());
    let body = request(
        "test",
        Some(app_mention(&[server], url).unwrap()),
        "hydrogen",
    )
    .unwrap();
    assert_eq!(
        body["input"]["request"]["toolMentions"],
        json!([{"toolName":"demo","appName":"Probe","isBotMention":false}])
    );
    assert!(!body.to_string().contains(url));
    assert!(
        request("test", None, "hydrogen").unwrap()["input"]["request"]
            .get("toolMentions")
            .is_none()
    );
}

#[test]
fn marker_alone_is_not_a_task() {
    let mut events = json!([{"data":{"generate":{"phase":"COMPLETED","turn":{
        "request":{"userSelectedFeatureMode":REMY},
        "response":{"finalResponse":true,"modelResponses":[{"markdownResponse":"EXPECTED"}]}
    }}}}]);
    assert!(verify(&events, "EXPECTED", false).is_err());
    events[0]["data"]["generate"]["turn"]["response"]["featureModeInResponse"] =
        json!({"featureModeUsedInResponse":REMY});
    assert!(verify(&events, "EXPECTED", false).is_ok());
    assert!(verify(&events, "EXPECTED", true).is_err());
    assert!(verify(&events, "OTHER", false).is_err());
    events[0]["data"]["generate"]["phase"] = json!("REQUIRES_CLIENT_ACTION");
    assert!(verify(&events, "EXPECTED", false).is_err());
}

#[test]
fn task_picker_matches_model_catalog() {
    for (name, label, hash, _) in wire::WC_CATALOG {
        let mode = name.strip_prefix("gemini-4-").unwrap();
        let vars = request("test", None, mode).unwrap();
        let req = &vars["input"]["request"];
        assert_eq!(req["requestedModeId"], *hash, "{label}");
        assert_eq!(req["smartModelSelectionEnabled"], false);
        assert_eq!(req["userSelectedFeatureMode"], REMY);
    }
    assert!(request("test", None, "unknown").is_err());
}

// Only the public answer field is eligible for display. Never serialize the
// rest of a snapshot (thinking, app calls, arguments, or continuation handles).
fn answer_text(response: &Value) -> &str {
    let m = &response["modelResponses"][0];
    if m["thought"] == true || m["isThought"] == true {
        return "";
    }
    [&m["markdownResponse"], &m["textResponse"]["text"]]
        .into_iter()
        .filter_map(Value::as_str)
        .find(|s| !s.is_empty())
        .unwrap_or("")
}

#[derive(Default)]
struct Visible {
    chat: Value,
    request: Value,
    sent: String,
    first: Option<std::time::Instant>,
    deltas: usize,
}

impl Visible {
    fn delta<'a>(&mut self, g: &'a Value) -> Option<&'a str> {
        let r = &g["turn"]["response"];
        g["conversationId"].as_str().filter(|s| !s.is_empty())?;
        g["requestId"].as_str().filter(|s| !s.is_empty())?;
        if (!self.chat.is_null() && self.chat != g["conversationId"])
            || (!self.request.is_null() && self.request != g["requestId"])
            || r["responseFailed"] == true
            || r["responseAborted"] == true
            || g["phase"] == "REQUIRES_CLIENT_ACTION"
        {
            return None;
        }
        if self.request.is_null() {
            self.chat = g["conversationId"].clone();
            self.request = g["requestId"].clone();
        }
        let text = answer_text(r);
        // Ignore repeats and any divergent revision. The authoritative final
        // text replaces the preview in Pi if the service changed a prefix.
        let delta = text.strip_prefix(&self.sent)?;
        if delta.is_empty()
            || (self.sent.is_empty()
                && (delta.trim().is_empty()
                    || gemini_unified_bridge::web::chat::is_stock_failure_prefix(delta)))
        {
            return None;
        }
        self.sent.push_str(delta);
        self.first.get_or_insert_with(std::time::Instant::now);
        self.deltas += 1;
        Some(delta)
    }
}

fn emit_delta(output: &mut Option<Visible>, g: &Value) {
    use std::io::Write;
    if let Some(delta) = output.as_mut().and_then(|v| v.delta(g)) {
        println!("{}", json!({"type":"text_delta","delta":delta}));
        let _ = std::io::stdout().flush();
    }
}

async fn run_line(
    web: &WebSession,
    previous: &mut Value,
    app: &mut Option<Value>,
    line: String,
    submitting: &mut bool,
) -> Result<Value> {
    let started = std::time::Instant::now();
    let input: Value = serde_json::from_str(&line).context("invalid task input")?;
    let prompt = input["prompt"]
        .as_str()
        .filter(|s| !s.is_empty())
        .context("no prompt")?;
    let mention = if input["app"] == true {
        if app.is_none() {
            let servers = web.custom_mcp_servers().await?;
            *app = Some(app_mention(
                &servers,
                &env::var("GEMINI_TASK_VERIFIED_URL")?,
            )?);
        }
        app.clone()
    } else {
        None
    };
    let mode = input["model"].as_str().unwrap_or("hydrogen");
    let mut vars = request(prompt, mention, mode)?;
    let req = &mut vars["input"]["request"];
    let effort = input["effort"].as_str().unwrap_or("standard");
    ensure!(
        matches!(
            effort,
            "low" | "medium" | "standard" | "high" | "minimal" | "extended" | "max" | "deep_think"
        ),
        "unsupported effort"
    );
    req["requestedThinkingLevel"] = json!(format!("THINKING_LEVEL_{}", effort.to_uppercase()));
    if !input["cursor"].is_null() {
        let v = &input["cursor"];
        ensure!(
            v["conversationId"]
                .as_str()
                .is_some_and(|s| s.starts_with("c_"))
                && !v["fpHistoryVersion"].is_null(),
            "invalid Task cursor"
        );
        req["identifiers"] =
            json!({"conversationId":v["conversationId"],"fpHistoryVersion":v["fpHistoryVersion"]});
        *previous = Value::Null;
    } else if input["continue"] == true {
        ensure!(previous.is_object(), "no previous completed task");
        req["identifiers"] = previous.take();
    } else {
        *previous = Value::Null;
    }
    // Keep Relay's cumulative answer snapshots, even for streamed stdio.
    req["enableTokenStreaming"] = json!(false);
    if input["auto"] == true && input["model"].is_null() {
        req["smartModelSelectionEnabled"] = json!(true);
        req.as_object_mut()
            .unwrap()
            .remove("isFirstRequestAfterManualPickerOverride");
    }
    let cid = req["identifiers"]["conversationId"].clone();
    let client_turn = vars["input"]["clientTurnId"].clone();
    let output = (input["stream"] == true).then(|| Visible {
        chat: cid.clone(),
        ..Default::default()
    });
    *submitting = true;
    let (mut count, mut e, mut output) = web.task_fold(vars, output, emit_delta).await?;
    let mut resumes = 0;
    // The web client resumes this same subscription with only a resume handle
    // and the original client turn id. Never resubmit the prompt or its tools.
    check_generation(&e)?;
    loop {
        let g = &e["data"]["generate"];
        ensure!(g.is_object(), "no generation");
        ensure!(
            cid.is_null() || cid == g["conversationId"],
            "Gemini did not continue the selected Task"
        );
        if let Some(v) = &output {
            ensure!(
                v.request.is_null()
                    || (v.chat == g["conversationId"] && v.request == g["requestId"]),
                "Task stream changed conversation or request"
            );
        }
        if g["phase"] != "RESUMABLE" || resumes >= 64 {
            break;
        }
        let resume = resume_input(g, &client_turn)?;
        if let Some(v) = &mut output {
            v.chat = g["conversationId"].clone();
            v.request = g["requestId"].clone();
        }
        let (more, next, continued) = web.task_fold(resume, output, emit_delta).await?;
        output = continued;
        let n = &next["data"]["generate"];
        check_generation(&next)?;
        ensure!(
            g["conversationId"] == n["conversationId"] && g["requestId"] == n["requestId"],
            "Task resume changed conversation or request"
        );
        count += more;
        resumes += 1;
        e = next;
    }
    let end = &e["data"]["generate"];

    let turn = &end["turn"];
    let r = &turn["response"];
    let text = answer_text(r);
    let ok = end["phase"] == "COMPLETED"
        && r["finalResponse"] == true
        && r["responseAborted"] != true
        && r["responseFailed"] != true;
    let remy = turn["request"]["userSelectedFeatureMode"] == REMY
        && r["featureModeInResponse"]["featureModeUsedInResponse"] == REMY;
    let mut out = json!({
        "completed":ok, "remy":remy, "events":count, "resumes":resumes, "phase":end["phase"],
        "model":r["modelAttributionName"],
        "requested_model":mode, "same_chat":cid.as_str().map(|_|cid==end["conversationId"]),
        "smart":r["isSmartModelSelectionResponse"], "category":r["resolvedModeCategory"],
        "effort_used":r["thinkingLevel"], "tools":r["finalToolInvocations"].as_array().map_or(0,Vec::len),
        "input_bytes":prompt.len(), "output_bytes":text.len()
    });
    if let Some(v) = output {
        out["ttft_ms"] = json!(v.first.map(|t| t.duration_since(started).as_millis()));
        out["stream_deltas"] = json!(v.deltas);
        out["revised"] = json!(!text.starts_with(&v.sent));
    }
    ensure!(
        !gemini_unified_bridge::web::chat::is_stock_failure(text),
        "Task returned a stock failure"
    );
    if ok && remy && !text.is_empty() {
        *previous = end["conversationContinuationIdentifiers"].clone();
        if input["save_cursor"] == true {
            ensure!(
                previous["conversationId"] == end["conversationId"]
                    && !previous["fpHistoryVersion"].is_null(),
                "missing Task cursor"
            );
            out["cursor"] = json!({"conversationId":previous["conversationId"],"fpHistoryVersion":previous["fpHistoryVersion"]});
        }
        out["text"] = json!(text);
    } else {
        out["error"] = json!("incomplete, empty or non-Task reply");
    }
    Ok(out)
}

fn check_generation(e: &Value) -> Result<()> {
    if e["errors"].as_array().is_some_and(|a| !a.is_empty())
        || !e["data"]["generate"]["error"].is_null()
    {
        let s = format!("{} {}", e["errors"], e["data"]["generate"]["error"]).to_lowercase();
        let kind = [
            "resource_exhausted",
            "rate limit",
            "quota",
            "too long",
            "too large",
            "invalid_argument",
            "invalid value",
            "enum",
            "thinking_level",
            "token limit",
            "input",
            "length",
            "size",
            "invalid",
            "internal",
            "failed_precondition",
        ]
        .iter()
        .find(|k| s.contains(**k))
        .unwrap_or(&"unclassified");
        anyhow::bail!("generation error ({kind})");
    }
    Ok(())
}

fn resume_input(g: &Value, client_turn: &Value) -> Result<Value> {
    ensure!(
        g["phase"] == "RESUMABLE"
            && g["error"].is_null()
            && g["conversationId"].is_string()
            && g["requestId"].is_string()
            && g["resumeToken"].as_str().is_some_and(|s| !s.is_empty()),
        "Task cannot resume without a routed turn"
    );
    Ok(
        json!({"input":{"clientTurnId":client_turn,"resumeToken":g["resumeToken"]},
        "isAgentDirectMessage":false,"includeClientMutatingOps":false}),
    )
}

#[test]
fn resume_does_not_resubmit_the_user_message() {
    let mut g = json!({"phase":"RESUMABLE","conversationId":"c_test","requestId":"r_test","resumeToken":"demo"});
    assert!(check_generation(&json!({"errors":[{}],"data":{"generate":g}})).is_err());
    let input = resume_input(&g, &json!("turn")).unwrap();
    assert_eq!(
        input["input"],
        json!({"clientTurnId":"turn","resumeToken":"demo"})
    );
    g["phase"] = json!("REQUIRES_CLIENT_ACTION");
    assert!(resume_input(&g, &json!("turn")).is_err());
}

#[test]
fn task_preview_emits_only_new_visible_text_across_resume() {
    let mut v = Visible::default();
    let mut g = json!({"conversationId":"c_test","requestId":"r_test","turn":{"response":{
        "thinking":"hidden", "finalToolInvocations":[{"args":"hidden"}],
        "modelResponses":[{"textResponse":{"text":"Привет"}}]
    }}});
    assert_eq!(v.delta(&g), Some("Привет"));
    assert_eq!(v.chat, "c_test");
    assert_eq!(v.request, "r_test");
    assert_eq!(v.delta(&g), None);
    g["turn"]["response"]["modelResponses"][0]["markdownResponse"] = json!("Привет🌱");
    g["requestId"] = json!("r_other");
    assert_eq!(v.delta(&g), None);
    g["requestId"] = json!("r_test");
    assert_eq!(v.delta(&g), Some("🌱"));
    g["turn"]["response"]["modelResponses"][0]["markdownResponse"] = json!("Rewritten");
    assert_eq!(v.delta(&g), None);
    assert_eq!(answer_text(&g["turn"]["response"]), "Rewritten");
    assert_eq!(v.deltas, 2);
    assert_eq!(v.sent, "Привет🌱");
}
