//! Optional account-pinned Task-only profile. Authentication stays inside Proteus.
use super::*;
use std::process::Stdio;
use tokio::io::AsyncWriteExt;
use tokio::process::{Child, Command};
use tokio_util::io::SyncIoBridge;

/// Exit code emitted by `mcp/proteus_task.py` for `PreflightNetworkError`
/// (network failure strictly before the Task POST is sent — 100% safe to retry).
/// Distinct from `AuthError` (42), `CatalogError` (43), `RouteError` (45), and
/// mid-stream `WorkerError` (1).
pub(crate) const PREFLIGHT_NETWORK_EXIT_CODE: i32 = 44;

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Profile {
    pub account: String,
    profile: String,
    proxy: String,
    pid: u32,
    started: String,
}

impl Profile {
    /// Re-read the verified route for this `(account, profile, proxy)` from
    /// `GEMINI_TASK_PROFILES` if `task-profile-watch.py` has relaunched the
    /// headless Proteus browser with a new `(pid, started)`. Never changes
    /// `account`, `profile`, or `proxy` — only refreshes `(pid, started)`.
    fn current_route(&self) -> Self {
        let Some(path) = std::env::var_os("GEMINI_TASK_PROFILES") else {
            return self.clone();
        };
        let Ok(bytes) = std::fs::read(path) else {
            return self.clone();
        };
        let Ok(routes) = serde_json::from_slice::<Vec<Profile>>(&bytes) else {
            return self.clone();
        };
        routes
            .into_iter()
            .find(|r| {
                r.account == self.account
                    && r.profile == self.profile
                    && r.proxy == self.proxy
            })
            .unwrap_or_else(|| self.clone())
    }

    async fn start(
        &self,
        operation: &str,
        body: Value,
        model: Value,
    ) -> Result<Child, BridgeError> {
        let route = self.current_route();
        let home = PathBuf::from(std::env::var("HOME").unwrap_or_default());
        let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../mcp/proteus_task.py");
        let mut process = Command::new(home.join("Projects/proteus-browser/.venv/bin/python"))
            .arg("-EPB")
            .arg(script)
            .env_clear()
            .env("HOME", home)
            .env("PATH", "/usr/bin:/bin")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .map_err(|_| BridgeError::Unavailable("Profile worker unavailable".into()))?;
        let data = json!({"operation":operation,"body":body,"model":model,"route":route});
        process
            .stdin
            .take()
            .unwrap()
            .write_all(data.to_string().as_bytes())
            .await
            .map_err(|_| BridgeError::Unavailable("Profile worker disconnected".into()))?;
        Ok(process)
    }
    pub async fn catalog(&self) -> Result<Vec<Value>, BridgeError> {
        let child = self.start("catalog", Value::Null, Value::Null).await?;
        let output = child
            .wait_with_output()
            .await
            .map_err(|_| BridgeError::Unavailable("Profile worker failed".into()))?;
        if !output.status.success() {
            let code = output.status.code().unwrap_or(-1);
            return Err(if code == 42 {
                BridgeError::Auth(
                    "Check the signed-in Task profile, verified runtime and assigned route".into(),
                )
            } else {
                BridgeError::Unavailable(format!(
                    "Task profile catalog failed (worker exit {code}); retry the turn"
                ))
            });
        }
        serde_json::from_slice(&output.stdout)
            .map_err(|_| BridgeError::Unavailable("Missing profile Task catalog".into()))
    }
    pub async fn fetch_quota(
        &self,
        sig_cache: &crate::web::quota::SignatureCache,
    ) -> Result<crate::web::quota::AccountQuota, BridgeError> {
        let body = json!({
            "signature": sig_cache.get(),
            "variables": crate::web::quota::USAGE_QUERY_VARS_JSON,
        });
        let child = self.start("quota", body, Value::Null).await?;
        let output = tokio::time::timeout(
            std::time::Duration::from_secs(25),
            child.wait_with_output(),
        )
        .await
        .map_err(|_| BridgeError::Upstream("Profile quota timed out".into()))?
        .map_err(|_| BridgeError::Unavailable("Profile quota worker failed".into()))?;
        if !output.status.success() {
            let code = output.status.code().unwrap_or(-1);
            return Err(if code == 42 {
                BridgeError::Auth("Profile quota auth error".into())
            } else if code == PREFLIGHT_NETWORK_EXIT_CODE {
                BridgeError::Unavailable(format!(
                    "Profile quota preflight network error (worker exit {code})"
                ))
            } else {
                BridgeError::Upstream(format!("Profile quota worker exit {code}"))
            });
        }
        let resp: Value = serde_json::from_slice(&output.stdout)
            .map_err(|_| BridgeError::Upstream("Profile quota invalid worker JSON".into()))?;
        let now = crate::account::now_unix();
        parse_profile_quota_payload(&resp, now)
    }
    /// Read the committed state of a specific `(conversation_id, request_id)` turn
    /// via `hNvQHb` when a reattach subscription returns `HANDED_OFF` (meaning the
    /// turn is running on another shard or already completed server-side).
    pub async fn poll_turn(
        &self,
        conversation_id: &str,
        request_id: &str,
    ) -> Result<PolledTurn, BridgeError> {
        let body = json!({
            "conversationId": conversation_id,
            "requestId": request_id,
        });
        let child = self.start("pollTurn", body, Value::Null).await?;
        let output = tokio::time::timeout(
            std::time::Duration::from_secs(25),
            child.wait_with_output(),
        )
        .await
        .map_err(|_| BridgeError::Upstream("Profile pollTurn timed out".into()))?
        .map_err(|_| BridgeError::Unavailable("Profile pollTurn worker failed".into()))?;
        if !output.status.success() {
            let code = output.status.code().unwrap_or(-1);
            return Err(BridgeError::Upstream(format!(
                "Profile pollTurn worker exit {code}"
            )));
        }
        serde_json::from_slice(&output.stdout)
            .map_err(|_| BridgeError::Upstream("Profile pollTurn invalid JSON".into()))
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct PolledTurn {
    #[serde(default)]
    pub found: bool,
    #[serde(default, rename = "final")]
    pub is_final: bool,
    #[serde(default)]
    pub text: String,
    #[serde(default)]
    pub model: String,
    #[serde(default, rename = "clientTurnId")]
    pub client_turn_id: String,
}

pub(crate) fn parse_profile_quota_payload(
    resp: &Value,
    now: i64,
) -> Result<crate::web::quota::AccountQuota, BridgeError> {
    let kind = resp.get("kind").and_then(Value::as_str).unwrap_or("");
    let raw = resp.get("body").and_then(Value::as_str).unwrap_or("");
    match kind {
        "graphql" => crate::web::quota::parse_graphql_response(raw, now),
        "html" => crate::web::quota::parse_usage_html_preload(raw, now),
        _ => Err(BridgeError::Upstream(
            "Profile quota unexpected payload kind".into(),
        )),
    }
}

#[derive(Clone)]
pub enum Session {
    Direct(Arc<crate::web::transport::WebSession>),
    Isolated(Profile),
}
impl Session {
    pub async fn custom_mcp_servers(&self) -> Result<Vec<Value>, BridgeError> {
        match self {
            Self::Direct(s) => s.custom_mcp_servers().await,
            Self::Isolated(p) => p.catalog().await,
        }
    }
    pub async fn stop_task(&self, token: &str) -> Result<(), BridgeError> {
        let p = match self {
            Self::Isolated(p) => p,
            Self::Direct(s) => return s.task_stop(token).await,
        };
        let request = json!({"querySignature":super::super::transport::TASK_STOP_QUERY,"variables":{"input":{"resumeToken":token,"partialResponseAlreadyPresented":true}}});
        let child = p.start("executeQuery", request, Value::Null).await?;
        if child
            .wait_with_output()
            .await
            .is_ok_and(|s| s.status.success())
        {
            Ok(())
        } else {
            Err(BridgeError::Upstream("Profile Task stop failed".into()))
        }
    }
    pub async fn poll_turn(
        &self,
        conversation_id: &str,
        request_id: &str,
    ) -> Result<Option<PolledTurn>, BridgeError> {
        match self {
            Self::Isolated(p) => p.poll_turn(conversation_id, request_id).await.map(Some),
            Self::Direct(_) => Ok(None),
        }
    }
    pub async fn task_fold<T: Send + 'static>(
        &self,
        variables: Value,
        mut state: T,
        observe: fn(&mut T, &Value),
    ) -> Result<(usize, Value, T), BridgeError> {
        let p = match self {
            Self::Direct(s) => return s.task_fold(variables, state, observe).await,
            Self::Isolated(p) => p,
        };
        let model =
            super::super::transport::task_header(&variables, &uuid::Uuid::new_v4().to_string(), "");
        let body =
            json!({"querySignature":super::super::transport::TASK_QUERY,"variables":variables});
        let mut child = p.start("executeSubscription", body, json!(model)).await?;
        let read = SyncIoBridge::new(child.stdout.take().unwrap());
        let unknown = || {
            BridgeError::TaskIndeterminate("Profile Task disconnected. Check the original conversation before continuing. Do not replay.".into())
        };
        let (result, state, observed) = tokio::task::spawn_blocking(move || {
            let mut observed = false;
            let result = super::super::transport::task_result(
                std::io::BufReader::new(read),
                &mut |g| {
                    observed = true;
                    observe(&mut state, g)
                },
            );
            (result, state, observed)
        })
        .await
        .map_err(|_| unknown())?;
        let exit_code = match child.wait().await {
            Ok(status) => status.code(),
            Err(error) => {
                tracing::warn!(%error, "Profile Task worker wait failed");
                None
            }
        };
        classify_task_fold_outcome(result, exit_code, observed, state)
    }
}

pub(crate) fn classify_task_fold_outcome<T>(
    result: Result<(usize, Value), BridgeError>,
    exit_code: Option<i32>,
    observed: bool,
    state: T,
) -> Result<(usize, Value, T), BridgeError> {
    // A truncated JSON array may already have yielded a validated resume
    // token. Keep that state, never a partial answer or the original prompt.
    match result {
        Ok((n, event)) if exit_code == Some(0) => return Ok((n, event, state)),
        Ok(_) => tracing::warn!(?exit_code, "Profile Task worker exited without success"),
        Err(error) => tracing::warn!(%error, ?exit_code, "Profile Task stream read failed"),
    }
    if exit_code == Some(PREFLIGHT_NETWORK_EXIT_CODE) && !observed {
        return Err(BridgeError::Unavailable(
            "Task preflight network error before dispatch; safe to retry".into(),
        ));
    }
    tracing::warn!(?exit_code, observed, "Profile Task stream interrupted");
    Ok((0, Value::Null, state))
}

/// Operator-only preflight before authorizing Dev. A single benign Task, no tools.
#[tokio::test]
#[ignore = "requires an explicitly verified live Proteus account"]
async fn task_profile_preflight() {
    let path = std::env::var("GEMINI_TASK_PREFLIGHT").unwrap();
    let mut profiles: Vec<Profile> = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(profiles.len(), 1);
    let s = Session::Isolated(profiles.remove(0));
    let marker = format!("check-{:012x}", rand::random::<u64>());
    let mut vars = request(
        &format!("Use no tools or files. Reply only with {marker}."),
        None,
        "neon",
    )
    .unwrap();
    vars["input"]["request"]["requestedThinkingLevel"] = json!("THINKING_LEVEL_EXTENDED");
    vars["input"]["request"]["enableTokenStreaming"] = json!(false);
    let (n, event, ()) = s.task_fold(vars, (), |_, _| {}).await.unwrap();
    let end = &event["data"]["generate"];
    let turn = &end["turn"];
    let r = &turn["response"];
    let text = answer_text(r);
    eprintln!(
        "Task events={n} model={} effort={} matched={}",
        r["modelAttributionName"],
        r["thinkingLevel"],
        text.trim() == marker
    );
    assert!(!classify_final_snapshot(end, turn, r, text, false, false).unwrap());
    assert!(text.trim() == marker);
}

#[test]
fn parse_profile_quota_payload_handles_graphql_and_rejects_unknown_kind() {
    let raw = r#")]}'
[{"data":{"viewer":{"if_can_see_usage_limits":{"rpcs":{"getUsageInfo":{
    "subscriptionTier":"TIER2",
    "useOverageAiCredits":false,
    "pools":[
        {"poolType":"GXU_FIVE_HOURLY","percentageUsed":0.12,"remainingCredits":"880","gxu":{"windowRefreshesAt":"2026-12-20T23:00:00Z"}},
        {"poolType":"GXU_WEEKLY","percentageUsed":0.25,"remainingCredits":"7500","gxu":{"windowRefreshesAt":"2026-12-26T00:00:00Z"}}
    ]
}}}}}}]"#;
    let q = parse_profile_quota_payload(&json!({"kind": "graphql", "body": raw}), 1_797_700_000)
        .expect("graphql quota payload");
    assert_eq!(q.tier.as_deref(), Some("TIER2"));
    assert_eq!(q.five_hour.as_ref().unwrap().used_percent, 12.0);
    assert_eq!(q.five_hour.as_ref().unwrap().remaining_credits, Some(880));
    assert_eq!(q.weekly.as_ref().unwrap().used_percent, 25.0);
    assert!(parse_profile_quota_payload(&json!({"kind": "other", "body": ""}), 0).is_err());
}

#[test]
fn current_route_refreshes_pid_and_started_for_same_account_profile_proxy() {
    let tmp = std::env::temp_dir().join(format!("task-profiles-test-{}.json", uuid::Uuid::new_v4()));
    let initial = Profile {
        account: "acct-hash".into(),
        profile: "prof-1".into(),
        proxy: "proxy-1".into(),
        pid: 100,
        started: "2026-12-26T10:00:00Z".into(),
    };
    let updated = json!([{
        "account": "acct-hash",
        "profile": "prof-1",
        "proxy": "proxy-1",
        "pid": 200,
        "started": "2026-12-26T22:15:48Z"
    }]);
    std::fs::write(&tmp, updated.to_string()).unwrap();
    let prev = std::env::var_os("GEMINI_TASK_PROFILES");
    std::env::set_var("GEMINI_TASK_PROFILES", &tmp);
    let refreshed = initial.current_route();
    assert_eq!(refreshed.pid, 200);
    assert_eq!(refreshed.started, "2026-12-26T22:15:48Z");

    // Different proxy must NOT match (security invariant).
    let mismatched = json!([{
        "account": "acct-hash",
        "profile": "prof-1",
        "proxy": "proxy-other",
        "pid": 300,
        "started": "2026-12-26T23:00:00Z"
    }]);
    std::fs::write(&tmp, mismatched.to_string()).unwrap();
    let kept = initial.current_route();
    assert_eq!(kept.pid, 100);
    assert_eq!(kept.proxy, "proxy-1");

    match prev {
        Some(v) => std::env::set_var("GEMINI_TASK_PROFILES", v),
        None => std::env::remove_var("GEMINI_TASK_PROFILES"),
    }
    let _ = std::fs::remove_file(&tmp);
}

#[test]
fn classify_task_fold_outcome_maps_preflight_exit_44_to_retryable_unavailable() {
    let err = classify_task_fold_outcome(
        Err(BridgeError::Upstream("Task response shape or interrupted read".into())),
        Some(PREFLIGHT_NETWORK_EXIT_CODE),
        false,
        (),
    )
    .unwrap_err();
    assert!(
        matches!(err, BridgeError::Unavailable(_)),
        "expected retryable BridgeError::Unavailable, got {err:?}"
    );
}

#[test]
fn classify_task_fold_outcome_keeps_exit_1_fail_closed_for_task_indeterminate() {
    let (n, event, ()) = classify_task_fold_outcome(
        Err(BridgeError::Upstream("Task response shape or interrupted read".into())),
        Some(1),
        false,
        (),
    )
    .expect("exit 1 without resumeToken must return Value::Null so task.rs fails closed");
    assert_eq!(n, 0);
    assert!(event.is_null());
    assert!(super::needs_reattach(&event));
}

#[test]
fn classify_task_fold_outcome_keeps_exit_44_after_observed_event_fail_closed() {
    let (n, event, ()) = classify_task_fold_outcome(
        Err(BridgeError::Upstream("Task response shape or interrupted read".into())),
        Some(PREFLIGHT_NETWORK_EXIT_CODE),
        true,
        (),
    )
    .expect("exit 44 after an observed event must stay fail-closed");
    assert_eq!(n, 0);
    assert!(event.is_null());
}
