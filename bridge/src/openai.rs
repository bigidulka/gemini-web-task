mod pi;
use crate::web::task::profile::{Profile, Session as TaskSession};
use crate::protocol::{
    Backend, BridgeError, Effort, FunctionDecl, Message, Part, Reply, Request, ResponseFormat,
    ToolCall, ToolChoice, ToolResult,
};
use crate::studio::StudioClient;
use crate::web::quota::{AccountQuota, SignatureCache, QUOTA_CACHE_TTL_SECS};
use crate::web::StreamItem;
use axum::body::Body;
use axum::extract::{ConnectInfo, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::Bytes;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tracing::info;

pub struct ServeOptions {
    pub host: String,
    pub port: u16,
    pub account: Option<String>,
    pub accounts: Vec<String>,
    pub api_key: Option<String>,
    pub chrome_profile: String,
    pub only_models: Vec<String>,
    pub backend: Backend,
}

/// One of the two upstream clients, chosen per process by `--backend`.
enum Client {
    Profile(Profile),
    Studio(StudioClient),
    Web(crate::web::WebClient),
}

impl Client {
    async fn resolve_model(&self, model: &str) -> Result<(String, Option<Effort>), BridgeError> {
        match self {
            Client::Profile(_) => Err(BridgeError::ModelNotFound(model.into())),
            Client::Studio(s) => {
                let (base, effort, _m) = s.resolve_model(model).await?;
                Ok((base, effort))
            }
            Client::Web(w) => {
                let (m, effort) = w.resolve_model(model).await?;
                Ok((m.name, effort))
            }
        }
    }

    async fn generate(&self, req: &Request) -> Result<Reply, BridgeError> {
        match self {
            Client::Profile(_) => Err(BridgeError::ModelNotFound(req.model.clone())),
            Client::Studio(s) => s.generate(req).await,
            Client::Web(w) => w.generate(req).await,
        }
    }

    async fn fetch_quota(&self, sig_cache: &SignatureCache) -> Result<AccountQuota, BridgeError> {
        match self {
            Client::Web(w) => w.fetch_quota(sig_cache).await,
            Client::Profile(p) => p.fetch_quota(sig_cache).await,
            Client::Studio(_) => Err(BridgeError::Unavailable(
                "quota inspection is only supported on the gemini-web backend".into(),
            )),
        }
    }

    async fn list_model_objects(&self, only: &[String]) -> Vec<Value> {
        match self {
            Client::Studio(s) => {
                let catalog = s.catalog().await;
                catalog
                    .models
                    .iter()
                    .filter(|m| only.is_empty() || only.iter().any(|id| id == &m.id))
                    .map(model_object)
                    .collect()
            }
            Client::Profile(_) => vec![],
            Client::Web(w) => w.model_objects(only).await,
        }
    }

    async fn get_model_object(&self, base: &str) -> Option<Value> {
        match self {
            Client::Studio(s) => {
                let catalog = s.catalog().await;
                if let Some(m) = catalog.get(base) {
                    return Some(model_object(m));
                }
                drop(catalog);
                crate::studio::models::fallback_model(base).map(|m| model_object(&m))
            }
            Client::Profile(_) => None,
            Client::Web(w) => {
                let (wm, _) = w.resolve_model(base).await.ok()?;
                w.model_objects(std::slice::from_ref(&wm.name))
                    .await
                    .into_iter()
                    .next()
            }
        }
    }
}

struct AppState {
    pool: Arc<Pool>,
    api_key: Option<String>,
    only_models: Vec<String>,
    listen_ip: std::net::Ipv4Addr,
    listen_port: u16,
}

/// Per-account concurrency cap. With shared-tab HTTP/2 multiplexing and
/// CDP binding push streaming, one Ultra account sustains 8+ concurrent Task
/// turns cleanly; keep 8 as the default (configurable 1..=64 via
/// GEMINI_TASK_MAX_INFLIGHT).
const MAX_INFLIGHT_PER_ACCOUNT: usize = 8;

/// Runtime concurrency cap; defaults to 8 and can be tuned with
/// GEMINI_TASK_MAX_INFLIGHT (1..=64).
fn max_inflight() -> usize {
    static LIMIT: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *LIMIT.get_or_init(|| {
        std::env::var("GEMINI_TASK_MAX_INFLIGHT")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|n| (1..=64).contains(n))
            .unwrap_or(MAX_INFLIGHT_PER_ACCOUNT)
    })
}

/// Optional minimum spacing (ms) between Task dispatches on the same account so
/// a burst of 8-16 requests ramps smoothly instead of tripping Google's cold
/// burst anti-bot/1095 guard. Defaults to 350ms (0 disables).
fn task_dispatch_pacing_ms() -> u64 {
    static MS: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *MS.get_or_init(|| {
        std::env::var("GEMINI_TASK_DISPATCH_PACING_MS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|n| *n <= 5000)
            .unwrap_or(350)
    })
}
/// A `violation of Terms of Service` refusal is re-checked after this first
/// pause, doubling per consecutive refusal up to the cap.
const TOS_COOLDOWN_SECS: i64 = 30 * 60;
const TOS_COOLDOWN_MAX_SECS: i64 = 6 * 60 * 60;
/// Transport/5xx hiccup: brief pause, retried soon.
const TRANSIENT_COOLDOWN_SECS: i64 = 120;
/// Default pause for a rate limit that does not state its own retry delay.
const QUOTA_COOLDOWN_SECS: i64 = 60;
/// A model whose daily web quota is spent (`1037 usage limit exceeded`) does not
/// recover in a minute; park the account for half an hour so the pool rotates
/// instead of hammering it.
const MODEL_QUOTA_COOLDOWN_SECS: i64 = 30 * 60;
/// Upper bound on how many accounts one request may try before giving up.
const MAX_ROTATIONS: usize = 8;
/// How many times one request may re-run a *silent* turn (`SilentTurn`). A stall
/// is dispatching noise, not the account's fault, so it is retried even when the
/// pool has a single account; three attempts turn a 25% stall into ~2%.
const SILENT_TURN_ATTEMPTS: u32 = 3;
/// How long a `needs_reauth` account waits before the bridge automatically
/// re-reads fresh cookies/OAuth tokens from the Chrome profile (no manual
/// daemon restart needed when cookies expire or rotate).
const REAUTH_RETRY_COOLDOWN_SECS: i64 = 5 * 60;
/// Bootstrap that failed for a non-auth reason (network, empty model list).
const BOOTSTRAP_COOLDOWN_SECS: i64 = 60;
/// How long a conversation stays pinned to the account holding its live thread.
const AFFINITY_TTL_SECS: i64 = 30 * 60;
const AFFINITY_CAP: usize = 512;

/// One Google account: its lazily bootstrapped client plus health state.
struct Slot {
    route: std::sync::OnceLock<Profile>,
    email: String,
    client: tokio::sync::RwLock<Option<Arc<Client>>>,
    booting: tokio::sync::Mutex<()>,
    inflight: AtomicUsize,
    cooldown_until: AtomicI64,
    /// Per-model cooldowns (`1037 usage limit exceeded for this model` must not
    /// park the whole account for other models). Canonical lower-case model key ->
    /// unix timestamp.
    model_cooldowns: Mutex<HashMap<String, i64>>,
    failures: AtomicU32,
    needs_reauth: AtomicBool,
    reauth_retry_after: AtomicI64,
    last_error: Mutex<Option<String>>,
    /// Cached live Gemini Web quota (`GXU_FIVE_HOURLY` / `GXU_WEEKLY`),
    /// refreshed lazily on `/v1/quota`, after warm-up, and on `1037` / `429`.
    quota: Mutex<Option<AccountQuota>>,
    quota_inflight: tokio::sync::Mutex<()>,
    /// Next allowed Task dispatch instant on this account (smooths bursts).
    next_task_dispatch: tokio::sync::Mutex<Option<tokio::time::Instant>>,
    /// Per-account FIFO Task dispatch gate (paces bursts and auto-queues on 1095).
    task_dispatch_gate: Arc<crate::web::task::DispatchGate>,
}

impl Slot {
    fn new(email: String) -> Self {
        Self {
            email,
            route: Default::default(),
            client: tokio::sync::RwLock::new(None),
            booting: tokio::sync::Mutex::new(()),
            inflight: AtomicUsize::new(0),
            cooldown_until: AtomicI64::new(0),
            model_cooldowns: Mutex::new(HashMap::new()),
            failures: AtomicU32::new(0),
            needs_reauth: AtomicBool::new(false),
            reauth_retry_after: AtomicI64::new(0),
            last_error: Mutex::new(None),
            quota: Mutex::new(None),
            quota_inflight: tokio::sync::Mutex::new(()),
            next_task_dispatch: tokio::sync::Mutex::new(None),
            task_dispatch_gate: Arc::new(crate::web::task::DispatchGate::new(
                std::time::Duration::from_millis(task_dispatch_pacing_ms()),
            )),
        }
    }

    async fn pace_task_dispatch(&self) {
        let step_ms = task_dispatch_pacing_ms();
        if step_ms == 0 {
            return;
        }
        let step = std::time::Duration::from_millis(step_ms);
        let wait_until = {
            let mut next = self.next_task_dispatch.lock().await;
            let now = tokio::time::Instant::now();
            let scheduled = match *next {
                Some(t) if t > now => t,
                _ => now,
            };
            *next = Some(scheduled + step);
            scheduled
        };
        let now = tokio::time::Instant::now();
        if wait_until > now {
            tokio::time::sleep_until(wait_until).await;
        }
    }

    fn model_blocked_until(&self, now: i64, model_key: Option<&str>) -> Option<i64> {
        let mut map = self.model_cooldowns.lock().unwrap();
        map.retain(|_, until| *until > now);
        let key = model_key?;
        map.get(key).copied().filter(|until| *until > now)
    }

    fn usable(&self, now: i64) -> bool {
        self.usable_for(now, None)
    }

    fn usable_for(&self, now: i64, model_key: Option<&str>) -> bool {
        self.inflight.load(Ordering::Relaxed) < max_inflight()
            && self.eligible(now, model_key)
    }

    fn eligible(&self, now: i64, model_key: Option<&str>) -> bool {
        let auth_blocked = self.needs_reauth.load(Ordering::Relaxed)
            && self.reauth_retry_after.load(Ordering::Relaxed) > now;
        !auth_blocked
            && self.cooldown_until.load(Ordering::Relaxed) <= now
            && self.model_blocked_until(now, model_key).is_none()
    }

    fn health(&self) -> SlotHealth {
        let five_hour_remaining = self
            .quota
            .lock()
            .unwrap()
            .as_ref()
            .and_then(AccountQuota::five_hour_remaining);
        SlotHealth {
            usable: false, // filled in by the caller, which knows `now`
            needs_reauth: self.needs_reauth.load(Ordering::Relaxed),
            cooldown_until: self.cooldown_until.load(Ordering::Relaxed),
            inflight: self.inflight.load(Ordering::Relaxed),
            five_hour_remaining,
        }
    }
}

/// Health snapshot of one account, the input of the (pure) selection rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotHealth {
    pub usable: bool,
    pub needs_reauth: bool,
    pub cooldown_until: i64,
    pub inflight: usize,
    /// Known remaining 5-hour GXU credits (`None` when not yet fetched or
    /// non-web backend). Higher remaining credits win among equally loaded
    /// accounts when starting a new conversation.
    pub five_hour_remaining: Option<i64>,
}

/// What the selection rule decided for one request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Pick {
    Serve(usize),
    /// A conversation is bound to an account that cannot serve it right now.
    /// Another account must never pick the thread up.
    Pinned {
        idx: usize,
        wait: i64,
    },
    /// No account is usable; retry after `wait` seconds.
    Cooling(i64),
    /// No eligible account is authorized.
    Reauth,
}

/// Choose the account for one request.
///
/// * a conversation with sticky affinity prefers its owner account when usable
///   and not excluded (so WebChannel thread continuation hits);
/// * if the owner is cooling down, at concurrency cap, excluded, or needs
///   re-auth, transparently fail over to another usable account (which replays
///   the full OpenAI `messages` history cleanly instead of breaking the user's
///   session with 429);
/// * `exclude` holds accounts this request already failed on;
/// * otherwise the least busy usable account wins, tie-broken round-robin.
pub fn pick_slot(
    health: &[SlotHealth],
    affinity: Option<usize>,
    exclude: &[usize],
    cursor: usize,
    now: i64,
) -> Pick {
    if let Some(idx) = affinity {
        if let Some(slot) = health.get(idx) {
            if !exclude.contains(&idx) && slot.usable {
                return Pick::Serve(idx);
            }
        }
    }
    let len = health.len();
    let mut candidates: Vec<usize> = (0..len)
        .filter(|i| health[*i].usable && !exclude.contains(i))
        .collect();
    if candidates.is_empty() {
        // Only consider accounts this request may actually use: a route-bound
        // Task request excludes the web slots, so their healthy state must not
        // hide a needs-reauth Task slot behind a misleading 429 cooldown.
        let consider_all = health.iter().enumerate().all(|(i, _)| exclude.contains(&i));
        let scope: Vec<&SlotHealth> = if consider_all {
            health.iter().collect()
        } else {
            health
                .iter()
                .enumerate()
                .filter(|(i, _)| !exclude.contains(i))
                .map(|(_, s)| s)
                .collect()
        };
        if !scope.is_empty() && scope.iter().all(|s| s.needs_reauth) {
            return Pick::Reauth;
        }
        let wait = scope
            .iter()
            .filter(|s| !s.needs_reauth)
            .map(|s| (s.cooldown_until - now).max(1))
            .min()
            .unwrap_or(1);
        return Pick::Cooling(wait);
    }
    let cursor = if len == 0 { 0 } else { cursor % len };
    // Spread load by fewest inflight first; when quota is known for candidates,
    // prefer the account with more remaining 5h GXU credits (bucketed by 1,000
    // credits so tiny 1-turn noise does not disable round-robin spreading),
    // tie-broken by the round-robin cursor.
    let all_have_quota = candidates
        .iter()
        .all(|i| health[*i].five_hour_remaining.is_some());
    candidates.sort_by_key(|i| {
        let quota_rank = if all_have_quota {
            std::cmp::Reverse(health[*i].five_hour_remaining.unwrap_or(0) / 1_000)
        } else {
            std::cmp::Reverse(0)
        };
        (health[*i].inflight, quota_rank, (*i + len - cursor) % len)
    });
    Pick::Serve(candidates[0])
}

/// Why a conversation's own account cannot serve the request right now. Kept
/// separate from `Pick` so the error text names the real cause (re-auth, load or
/// cooldown) instead of always claiming a cooldown.
pub fn pinned_reason(health: SlotHealth, wait: i64) -> String {
    if health.needs_reauth {
        "needs re-authorization".to_owned()
    } else if health.inflight >= max_inflight() {
        format!("is at its concurrency cap ({} in flight)", health.inflight)
    } else {
        format!("is cooling down for {wait}s")
    }
}

/// What to do after one failed attempt. Pure so the rotation rules are testable
/// without a network: quota/5xx rotate to the next *untried* account, a silent
/// turn is re-run (even on the only account), and nothing loops forever.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retry {
    /// Park the failed account and let the rule pick another one (`tried` grows).
    Rotate,
    /// Run the turn again, on any free account including the same one.
    Again,
    /// Return the error to the caller.
    Stop,
}

pub fn retry_after(
    err: &BridgeError,
    idx: usize,
    tried: &[usize],
    rotation_cap: usize,
    silent_retries: u32,
) -> Retry {
    if matches!(
        err,
        BridgeError::SilentTurn(_) | BridgeError::ModelFailed(_)
    ) {
        return if silent_retries < SILENT_TURN_ATTEMPTS {
            Retry::Again
        } else {
            Retry::Stop
        };
    }
    if !err.retryable() || tried.contains(&idx) {
        return Retry::Stop;
    }
    if tried.len() + 1 < rotation_cap {
        Retry::Rotate
    } else {
        Retry::Stop
    }
}

/// Choose the exclude list for the next attempt after a soft retry
/// (`SilentTurn` / `ModelFailed`). Hard-failed accounts (`hard_excluded`, e.g.
/// 429/quota) are never cleared; soft-excluded accounts are rotated over while
/// another usable account exists, and cleared only when every remaining usable
/// account has already been tried for a soft failure.
pub fn next_soft_retry_excludes(
    health: &[SlotHealth],
    idx: usize,
    hard_excluded: &[usize],
    soft_excluded: &mut Vec<usize>,
) {
    if !soft_excluded.contains(&idx) {
        soft_excluded.push(idx);
    }
    let another_untried = health
        .iter()
        .enumerate()
        .any(|(i, h)| h.usable && !hard_excluded.contains(&i) && !soft_excluded.contains(&i));
    if !another_untried {
        soft_excluded.clear();
    }
}

/// Canonical model key used by per-model cooldowns. Strips the effort suffix and
/// folds the caller-facing aliases onto the Web catalog names so `gemini-4-neon`,
/// `gemini-neon` and `gemini-4-neon-high` share one quota bucket.
pub fn cooldown_model_key(raw: &str) -> String {
    let (base, _) = Effort::from_model(raw.trim());
    match base.trim().to_ascii_lowercase().as_str() {
        "gemini-4-neon" | "gemini-neon" => "gemini-neon".into(),
        "gemini-4-carbon" | "gemini-carbon" => "gemini-carbon".into(),
        "gemini-helium" | "gemini-4-helium" | "gemini-hydrogen" | "gemini-4-hydrogen" | "gemini-auto" => {
            "gemini-4-hydrogen".into()
        }
        "gemini-task-helium" | "gemini-task-hydrogen" | "gemini-task" => {
            "gemini-task-helium".into()
        }
        other => other.to_owned(),
    }
}

/// Cooldown (seconds) implied by a failed attempt. Pure so the numbers the pool
/// applies are pinned by tests.
pub fn cooldown_for(err: &BridgeError, streak: u32) -> i64 {
    match err {
        BridgeError::Permission(msg) if msg.contains("Terms of Service") => {
            (TOS_COOLDOWN_SECS << (streak.saturating_sub(1)).min(5)).min(TOS_COOLDOWN_MAX_SECS)
        }
        BridgeError::Permission(_) => 5 * 60,
        BridgeError::Quota(msg) => {
            if msg.to_ascii_lowercase().contains("usage limit") {
                MODEL_QUOTA_COOLDOWN_SECS
            } else if msg.contains("1095") {
                // Transient Gemini Task burst limiter (`bardErrorCode: 1095`)
                // is already paced by per-account `DispatchGate` FIFO queueing;
                // parking the whole account for 60s would reject unrelated
                // threads with HTTP 429 before they even reach the queue.
                0
            } else {
                retry_after_secs(msg).unwrap_or(QUOTA_COOLDOWN_SECS)
            }
        }
        BridgeError::Auth(_) | BridgeError::InvalidRequest(_) | BridgeError::ContextLength(_) => 0,
        BridgeError::ModelNotFound(_) => 0,
        // A stalled turn is retried inside the same request; parking the account
        // would only reject the retry (and the account is healthy). A stock
        // model-failure answer is the same: the account can serve the next turn.
        BridgeError::SilentTurn(_) | BridgeError::ModelFailed(_) => 0,
        // The account is healthy; parking it would only make /health degraded
        // and reject unrelated requests while the old Task outcome is unknown.
        BridgeError::TaskIndeterminate(_) => 0,
        _ => TRANSIENT_COOLDOWN_SECS,
    }
}

/// Account set behind one server. Every request is served by exactly one
/// account; a request never switches accounts mid-flight.
struct Pool {
    backend: Backend,
    profile: String,
    slots: Vec<Arc<Slot>>,
    released: tokio::sync::Notify,
    /// Conversation fingerprint -> (slot index, expiry). Keeps a follow-up on the
    /// account that owns the live temporary-chat thread so `plan_continuation`
    /// can still hit instead of resending the whole history.
    affinity: Mutex<HashMap<u64, (usize, i64)>>,
    /// Round-robin cursor, so equal load spreads instead of always hitting the
    /// first account.
    cursor: AtomicUsize,
    /// Shared Gemini Web persisted GraphQL signature cache for `UsagePageQuery`.
    quota_sig: SignatureCache,
}

impl Pool {
    fn new(backend: Backend, profile: String, accounts: Vec<String>) -> Arc<Self> {
        let mut slots: Vec<Arc<Slot>> = Vec::new();
        for email in accounts {
            let email = email.trim().to_ascii_lowercase();
            if !email.is_empty() && !slots.iter().any(|s| s.email == email) {
                slots.push(Arc::new(Slot::new(email)));
            }
        }
        // An empty list is a configuration error; `serve` refuses to start.

        Arc::new(Self {
            backend,
            profile,
            slots,
            released: tokio::sync::Notify::new(),
            affinity: Mutex::new(HashMap::new()),
            cursor: AtomicUsize::new(0),
            quota_sig: SignatureCache::default(),
        })
    }

    fn labels(&self) -> Vec<String> {
        self.slots
            .iter()
            .map(|s| crate::account::masked(&s.email))
            .collect()
    }

    fn len(&self) -> usize {
        self.slots.len()
    }

    fn health_snapshot(&self, now: i64, model_key: Option<&str>) -> Vec<SlotHealth> {
        self.slots
            .iter()
            .map(|slot| {
                let mut health = slot.health();
                health.usable = slot.usable_for(now, model_key);
                health
            })
            .collect()
    }

    fn affinity_slot(&self, fp: Option<u64>) -> Option<usize> {
        let fp = fp?;
        let mut map = self.affinity.lock().unwrap();
        let now = crate::account::now_unix();
        map.retain(|_, (_, exp)| *exp > now);
        let hit = map.get(&fp).map(|(idx, _)| *idx);
        tracing::debug!(
            fp = format!("{fp:016x}"),
            hit,
            "conversation affinity lookup"
        );
        hit
    }

    fn note_affinity(&self, fp: Option<u64>, idx: usize) {
        let Some(fp) = fp else { return };
        let mut map = self.affinity.lock().unwrap();
        if map.len() >= AFFINITY_CAP {
            let now = crate::account::now_unix();
            map.retain(|_, (_, exp)| *exp > now);
        }
        tracing::debug!(
            fp = format!("{fp:016x}"),
            idx,
            "conversation affinity noted"
        );
        map.insert(fp, (idx, crate::account::now_unix() + AFFINITY_TTL_SECS));
    }

    async fn client_for(&self, idx: usize) -> Result<Arc<Client>, BridgeError> {
        let slot = &self.slots[idx];
        if let Some(client) = slot.client.read().await.clone() {
            return Ok(client);
        }
        // Only one bootstrap per account at a time; re-check under the lock so a
        // queued request reuses the session instead of minting a second one.
        let _boot = slot.booting.lock().await;
        if let Some(client) = slot.client.read().await.clone() {
            return Ok(client);
        }
        let built = if let Some(p) = slot.route.get() {
            p.catalog().await.and_then(|catalog| {
                crate::web::task::app_mention(&catalog,&crate::web::task::verified_url())?;
                Ok(Client::Profile(p.clone()))
            })
        } else {match self.backend {
            Backend::Web => crate::web::WebClient::bootstrap(&self.profile, Some(&slot.email))
                .await
                .map(Client::Web),
            Backend::Studio => StudioClient::bootstrap(&self.profile, Some(&slot.email))
                .await
                .map(Client::Studio),
        }};
        match built {
            Ok(client) => {
                let client = Arc::new(client);
                *slot.client.write().await = Some(client.clone());
                slot.needs_reauth.store(false, Ordering::Relaxed);
                slot.reauth_retry_after.store(0, Ordering::Relaxed);
                *slot.last_error.lock().unwrap() = None;
                info!(account = %crate::account::masked(&slot.email), "account ready");
                Ok(client)
            }
            Err(e) => {
                *slot.last_error.lock().unwrap() = Some(e.to_string());
                match e {
                    BridgeError::Auth(_) => {
                        slot.needs_reauth.store(true, Ordering::Relaxed);
                        slot.reauth_retry_after.store(
                            crate::account::now_unix() + REAUTH_RETRY_COOLDOWN_SECS,
                            Ordering::Relaxed,
                        );
                    }
                    _ => slot.cooldown_until.store(
                        crate::account::now_unix() + BOOTSTRAP_COOLDOWN_SECS,
                        Ordering::Relaxed,
                    ),
                }
                Err(e)
            }
        }
    }

    /// Acquire an account for one request. `exclude` lists accounts this request
    /// already failed on: rotation never retries the same account, and a
    /// conversation bound to an excluded/cooling account fails instead of being
    /// replayed on another one.
    /// Which account one attempt must use, from the current health, the owner of
    /// a bound conversation, and the accounts this request already burned.
    ///
    /// Pure (no I/O, no client bootstrap) so the selection rule is testable and so
    /// selecting an account can never bind a conversation by itself: affinity is
    /// written only on the success path (`Lease::pin_conversation`).
    fn pick(&self, fp: Option<u64>, exclude: &[usize], model_key: Option<&str>) -> Pick {
        let now = crate::account::now_unix();
        let health = self.health_snapshot(now, model_key);
        let affinity = self.affinity_slot(fp);
        let cursor = self.cursor.load(Ordering::Relaxed);
        pick_slot(&health, affinity, exclude, cursor, now)
    }

    async fn acquire(
        self: &Arc<Self>,
        fp: Option<u64>,
        exclude: &[usize],
        model_key: Option<&str>,
    ) -> Result<Lease, BridgeError> {
        let mut exclude = exclude.to_vec();
        let task = model_key.and_then(crate::web::task::task_mode).is_some();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(180);
        if !task {
            exclude.extend(self.slots.iter().enumerate().filter(|(_,slot)|slot.route.get().is_some()).map(|(i,_)|i));
        }
        let mut first_error: Option<BridgeError> = None;
        loop {
            // Register before selection so a concurrent release cannot be missed.
            let released = self.released.notified();
            let pick = self.pick(fp, &exclude, model_key);
            let idx = match pick {
                Pick::Serve(idx) => idx,
                Pick::Pinned { idx, wait } => {
                    let reason = self.health_snapshot(crate::account::now_unix(), model_key)[idx];
                    return Err(BridgeError::Quota(format!(
                        "conversation is bound to account #{} which {}; \
                         it will not be replayed on another account",
                        idx + 1,
                        pinned_reason(reason, wait)
                    )));
                }
                Pick::Cooling(_) if task && self.slots.iter().enumerate().any(|(i, slot)| {
                    !exclude.contains(&i) && slot.eligible(crate::account::now_unix(), model_key)
                }) => {
                    // Only wait before dispatch. Pi tool results resume without acquiring.
                    tokio::time::timeout_at(deadline, released).await.map_err(|_| {
                        BridgeError::Quota("Task concurrency limit reached. Waited 180s for a free slot. Request was not sent.".into())
                    })?;
                    continue;
                }
                // A short account cooldown ends without a lease release notification.
                // Recheck the same route within the original admission deadline.
                Pick::Cooling(wait) if task && wait <= QUOTA_COOLDOWN_SECS
                    && self.slots.iter().enumerate().any(|(i, slot)| {
                        let now = crate::account::now_unix();
                        !exclude.contains(&i) && !slot.needs_reauth.load(Ordering::Relaxed)
                            && slot.cooldown_until.load(Ordering::Relaxed) > now
                            && slot.model_blocked_until(now, model_key).is_none()
                    }) && tokio::time::Instant::now() + std::time::Duration::from_secs(wait as u64) <= deadline =>
                {
                    tokio::time::sleep(std::time::Duration::from_secs(wait as u64)).await;
                    continue;
                }
                Pick::Cooling(wait) => {
                    return Err(first_error.unwrap_or_else(|| {
                        BridgeError::Quota(format!("all accounts cooling down, retry in {wait}s"))
                    }))
                }
                Pick::Reauth => {
                    return Err(first_error.unwrap_or_else(|| {
                        BridgeError::Auth(format!(
                            "no eligible account is authorized: {}",
                            self.labels().join(", ")
                        ))
                    }))
                }
            };
            match self.client_for(idx).await {
                Ok(client) => {
                    // Selection and client bootstrap can race with another request.
                    let cap = max_inflight();
                    if self.slots[idx].inflight.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                        (n < cap).then_some(n + 1)
                    }).is_err() {
                        continue;
                    }
                    self.cursor.store(idx + 1, Ordering::Relaxed);
                    let lease = Lease {
                        pool: Arc::clone(self),
                        idx,
                        client,
                        model_key: model_key.map(str::to_owned),
                        resolved_model_key: None,
                        released: AtomicBool::new(false),
                    };
                    if task {
                        self.slots[idx].pace_task_dispatch().await;
                    }
                    return Ok(lease);
                }
                Err(e) => {
                    // Bootstrap failures are per-account: skip this one and let the
                    // rule pick the next live account. The caller sees the first
                    // error (the real complaint), not a later account's re-auth.
                    let last = exclude.len() + 1 >= self.slots.len();
                    let fatal = e.http_status() >= 500;
                    if first_error.is_none() {
                        first_error = Some(e);
                    }
                    exclude.push(idx);
                    if last || fatal {
                        return Err(first_error.unwrap());
                    }
                }
            }
        }
    }

    /// One `BridgeError::ModelNotFound` or `InvalidRequest` must not pollute the
    /// account's `last_error` in `/health` — the account itself is healthy.
    /// Release with the canonical model keys that were involved in this attempt.
    /// A per-model quota refusal (`1037 usage limit`) only blocks those models on
    /// this account; other models stay usable without waiting 30 minutes.
    fn release_with_models(&self, idx: usize, err: Option<&BridgeError>, model_keys: &[String]) {
        let slot = &self.slots[idx];
        self.record_outcome(idx, err, model_keys);
        slot.inflight.fetch_sub(1, Ordering::Release);
        self.released.notify_waiters();
    }

    fn record_outcome(&self, idx: usize, err: Option<&BridgeError>, model_keys: &[String]) {
        let slot = &self.slots[idx];
        let now = crate::account::now_unix();
        let Some(err) = err else {
            slot.failures.store(0, Ordering::Relaxed);
            *slot.last_error.lock().unwrap() = None;
            return;
        };
        if matches!(
            err,
            BridgeError::InvalidRequest(_)
                | BridgeError::ContextLength(_)
                | BridgeError::ModelNotFound(_)
                | BridgeError::Cancelled
        ) {
            return;
        }
        crate::metrics::inc_request_failed();
        *slot.last_error.lock().unwrap() = Some(err.to_string());
        if matches!(err, BridgeError::Auth(_)) {
            // Clear the stale client immediately so the next re-bootstrap
            // re-reads fresh cookies/OAuth tokens from Chrome; allow one
            // immediate refresh on the next attempt by leaving
            // `reauth_retry_after` at `now` when this was a live-session 401/403
            // (bootstrap failure itself sets the 5m backoff).
            let had_client = if let Ok(mut guard) = slot.client.try_write() {
                guard.take().is_some()
            } else {
                false
            };
            if had_client {
                info!(
                    account = %crate::account::masked(&slot.email),
                    "session expired (401/403); dropping cached client for automatic cookie refresh"
                );
                slot.needs_reauth.store(false, Ordering::Relaxed);
                slot.reauth_retry_after.store(0, Ordering::Relaxed);
            } else {
                slot.needs_reauth.store(true, Ordering::Relaxed);
                slot.reauth_retry_after
                    .store(now + REAUTH_RETRY_COOLDOWN_SECS, Ordering::Relaxed);
            }
            return;
        }
        if matches!(err, BridgeError::Quota(msg) if msg.to_ascii_lowercase().contains("usage limit"))
            && !model_keys.is_empty()
        {
            let until = now + MODEL_QUOTA_COOLDOWN_SECS;
            let mut map = slot.model_cooldowns.lock().unwrap();
            for key in model_keys {
                map.insert(key.clone(), until);
            }
            drop(map);
            crate::metrics::inc_model_quota_cooldown();
            info!(
                account = %crate::account::masked(&slot.email),
                models = ?model_keys,
                cooldown_secs = MODEL_QUOTA_COOLDOWN_SECS,
                "Gemini web model quota exhausted; cooling only this model on the account"
            );
            return;
        }
        let streak = match err {
            BridgeError::Permission(msg) if msg.contains("Terms of Service") => {
                slot.failures.fetch_add(1, Ordering::Relaxed) + 1
            }
            _ => slot.failures.load(Ordering::Relaxed),
        };
        let base = cooldown_for(err, streak);
        slot.cooldown_until.store(now + base, Ordering::Relaxed);
    }

    /// Refresh live Gemini Web quota for slot `idx`. When `force` is false,
    /// returns the cached snapshot while it is younger than `QUOTA_CACHE_TTL_SECS`.
    /// If the refreshed snapshot proves the account is exhausted (5h or 7d
    /// window at 100% / 0 credits and overage disabled), updates `cooldown_until`
    /// to the exact `windowRefreshesAt` timestamp.
    async fn refresh_quota(&self, idx: usize, force: bool) -> Option<AccountQuota> {
        if self.backend != Backend::Web {
            return None;
        }
        let slot = self.slots.get(idx)?;
        let now = crate::account::now_unix();
        if !force {
            if let Some(cached) = slot.quota.lock().unwrap().clone() {
                if now - cached.fetched_at < QUOTA_CACHE_TTL_SECS {
                    return Some(cached);
                }
            }
        }
        let _guard = slot.quota_inflight.lock().await;
        let now = crate::account::now_unix();
        if !force {
            if let Some(cached) = slot.quota.lock().unwrap().clone() {
                if now - cached.fetched_at < QUOTA_CACHE_TTL_SECS {
                    return Some(cached);
                }
            }
        }
        let client = match self.client_for(idx).await {
            Ok(c) => c,
            Err(_) => return slot.quota.lock().unwrap().clone(),
        };
        match client.fetch_quota(&self.quota_sig).await {
            Ok(q) => {
                if let Some(until) = q.exhausted_until_unix(now) {
                    let cur = slot.cooldown_until.load(Ordering::Relaxed);
                    // Only extend or align when exhausted; never un-park an
                    // account that has a longer ToS/auth pause.
                    if until > cur || cur <= now + MODEL_QUOTA_COOLDOWN_SECS {
                        slot.cooldown_until.store(until, Ordering::Relaxed);
                        info!(
                            account = %crate::account::masked(&slot.email),
                            resets_in_secs = until - now,
                            "Gemini web quota exhausted; parked until exact windowRefreshesAt"
                        );
                    }
                }
                *slot.quota.lock().unwrap() = Some(q.clone());
                Some(q)
            }
            Err(e) => {
                tracing::debug!(
                    account = %crate::account::masked(&slot.email),
                    error = %e,
                    "quota refresh failed"
                );
                slot.quota.lock().unwrap().clone()
            }
        }
    }

    /// Fire-and-forget quota refresh after a `Quota` error (`1037` / `429`) so
    /// the slot's heuristic 30m park is immediately tightened to the exact
    /// `windowRefreshesAt` from `getUsageInfo`.
    fn spawn_quota_sync(self: &Arc<Self>, idx: usize) {
        if self.backend != Backend::Web {
            return;
        }
        let pool = Arc::clone(self);
        tokio::spawn(async move {
            let _ = pool.refresh_quota(idx, true).await;
        });
    }

    /// Structured per-account quota snapshot for `/v1/quota`.
    async fn quota_report(&self, force: bool) -> Value {
        let now = crate::account::now_unix();
        let mut accounts = Vec::with_capacity(self.slots.len());
        for (idx, slot) in self.slots.iter().enumerate() {
            let quota = self.refresh_quota(idx, force).await;
            let cooldown_secs = (slot.cooldown_until.load(Ordering::Relaxed) - now).max(0);
            accounts.push(json!({
                "account": crate::account::masked(&slot.email),
                "task_profile": slot.route.get().is_some(),
                "ready": slot.client.read().await.is_some(),
                "usable": slot.usable(now),
                "cooldown_secs": cooldown_secs,
                "needs_reauth": slot.needs_reauth.load(Ordering::Relaxed),
                "tier": quota.as_ref().and_then(|q| q.tier.as_deref()),
                "use_overage_ai_credits": quota.as_ref().map(|q| q.use_overage_ai_credits),
                "rejection_reason": quota.as_ref().and_then(|q| q.rejection_reason.as_deref()),
                "exhausted": quota.as_ref().map(AccountQuota::is_exhausted),
                "five_hour": quota.as_ref().and_then(|q| q.five_hour.as_ref()),
                "weekly": quota.as_ref().and_then(|q| q.weekly.as_ref()),
                "overage": quota.as_ref().and_then(|q| q.overage.as_ref()),
                "fetched_at": quota.as_ref().map(|q| q.fetched_at),
            }));
        }
        json!({
            "backend": format!("{:?}", self.backend).to_ascii_lowercase(),
            "cache_ttl_secs": QUOTA_CACHE_TTL_SECS,
            "accounts": accounts,
        })
    }

    /// A client for read-only surfaces (`/v1/models`). Prefers a ready account,
    /// else boots the first usable one.
    async fn read_client(&self) -> Result<Arc<Client>, BridgeError> {
        for slot in &self.slots {
            if let Some(client) = slot.client.read().await.clone() {
                return Ok(client);
            }
        }
        let now = crate::account::now_unix();
        for (idx, slot) in self.slots.iter().enumerate() {
            if !slot.needs_reauth.load(Ordering::Relaxed)
                && slot.cooldown_until.load(Ordering::Relaxed) <= now
            {
                return self.client_for(idx).await;
            }
        }
        Err(BridgeError::Unavailable("no usable account".into()))
    }

    async fn health(&self) -> Value {
        let now = crate::account::now_unix();
        let mut accounts = Vec::new();
        for slot in &self.slots {
            let quota_summary = slot.quota.lock().unwrap().as_ref().map(|q| {
                json!({
                    "tier": q.tier,
                    "use_overage_ai_credits": q.use_overage_ai_credits,
                    "exhausted": q.is_exhausted(),
                    "five_hour": q.five_hour,
                    "weekly": q.weekly,
                    "fetched_at": q.fetched_at,
                })
            });
            let model_cooldowns: serde_json::Map<String, Value> = slot
                .model_cooldowns
                .lock()
                .unwrap()
                .iter()
                .filter_map(|(model, until)| {
                    let secs = until - now;
                    (secs > 0).then(|| (model.clone(), json!(secs)))
                })
                .collect();
            accounts.push(json!({
                "email": crate::account::masked(&slot.email),
                "task_profile": slot.route.get().is_some(),
                "ready": slot.client.read().await.is_some(),
                "inflight": slot.inflight.load(Ordering::Relaxed),
                "cooldown_secs": (slot.cooldown_until.load(Ordering::Relaxed) - now).max(0),
                "model_cooldowns": model_cooldowns,
                "needs_reauth": slot.needs_reauth.load(Ordering::Relaxed),
                "failures": slot.failures.load(Ordering::Relaxed),
                "last_error": *slot.last_error.lock().unwrap(),
                "quota": quota_summary,
            }));
        }
        let usable = self.slots.iter().filter(|s| s.usable(now)).count();
        json!({
            "status": if usable > 0 { "ok" } else { "degraded" },
            "accounts": accounts,
            "metrics": crate::metrics::snapshot(),
        })
    }
}

/// A request's hold on one account. Releases exactly once, even on panic or an
/// abandoned stream.
struct Lease {
    pool: Arc<Pool>,
    idx: usize,
    client: Arc<Client>,
    /// Canonical request model key (used for per-model cooldown booking).
    model_key: Option<String>,
    /// Canonical resolved upstream model name, when it differs from `model_key`.
    resolved_model_key: Option<String>,
    released: AtomicBool,
}

impl Lease {
    fn client(&self) -> Arc<Client> {
        self.client.clone()
    }

    fn label(&self) -> String {
        crate::account::masked(&self.pool.slots[self.idx].email)
    }

    fn idx(&self) -> usize {
        self.idx
    }

    fn set_resolved_model_key(&mut self, model: &str) {
        self.resolved_model_key = Some(cooldown_model_key(model));
    }

    fn model_keys(&self) -> Vec<String> {
        let mut keys = Vec::new();
        if let Some(key) = &self.model_key {
            keys.push(key.clone());
        }
        if let Some(key) = &self.resolved_model_key {
            if !keys.contains(key) {
                keys.push(key.clone());
            }
        }
        keys
    }

    /// Bind the conversation to this account, and only do it once the turn
    /// actually succeeded. Pinning on acquisition used to poison the rotation: a
    /// first attempt that hit a 429 left the conversation bound to the throttled
    /// account, so the next turn could never rotate and every follow-up failed.
    fn pin_conversation(&self, fp: Option<u64>) {
        self.pool.note_affinity(fp, self.idx);
    }

    fn email(&self) -> &str {
        &self.pool.slots[self.idx].email
    }

    fn task_dispatch_gate(&self) -> Arc<crate::web::task::DispatchGate> {
        Arc::clone(&self.pool.slots[self.idx].task_dispatch_gate)
    }

    fn release(&self, err: Option<&BridgeError>) {
        if !self.released.swap(true, Ordering::Relaxed) {
            self.pool
                .release_with_models(self.idx, err, &self.model_keys());
            if matches!(err, Some(BridgeError::Quota(_))) {
                self.pool.spawn_quota_sync(self.idx);
            }
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.release(None);
    }
}

/// `retry after 42s` / `retry-after: 42` -> 42, bounded to something sane.
fn retry_after_secs(msg: &str) -> Option<i64> {
    let lower = msg.to_ascii_lowercase();
    let at = lower.find("retry")?;
    let digits: String = lower[at..]
        .chars()
        .skip_while(|c| !c.is_ascii_digit())
        .take_while(char::is_ascii_digit)
        .collect();
    let secs = digits.parse::<i64>().ok()?;
    Some(secs.clamp(1, 3600))
}

pub async fn serve(options: ServeOptions) -> anyhow::Result<()> {
    let accounts = if options.accounts.is_empty() {
        options.account.clone().into_iter().collect::<Vec<_>>()
    } else {
        options.accounts.clone()
    };
    if accounts.is_empty() {
        anyhow::bail!(
            "no Google account configured: pass --account/--accounts or GEMINI_BRIDGE_ACCOUNT"
        );
    }
    let pool = Pool::new(options.backend, options.chrome_profile.clone(), accounts);
    if let Some(path)=std::env::var_os("GEMINI_TASK_PROFILES"){
        let routes:Vec<Profile>=serde_json::from_slice(&std::fs::read(path)?)?;
        for route in routes {
            let Some(slot)=pool.slots.iter().find(|s| crate::web::task::prompt_fingerprint(&s.email)==route.account) else {
                anyhow::bail!("Task route has no matching account");
            };
            if slot.route.set(route).is_err(){anyhow::bail!("Duplicate Task route")}
        }
    }
    info!("account pool: {}", pool.labels().join(", "));
    // Warm one account so `/v1/models` answers at once. A dead account is not
    // fatal: it is reported on `/health` and retried, the others keep serving.
    if let Err(e) = pool.read_client().await {
        info!("no account ready at startup: {e}");
    }
    // Warm the remaining accounts in the background so the first burst does not
    // pay the bootstrap latency, and seed each ready web slot's live quota so
    // `/health` and load balancing start with accurate GXU numbers immediately.
    for idx in 0..pool.slots.len() {
        let warm = Arc::clone(&pool);
        tokio::spawn(async move {
            match warm.client_for(idx).await {
                Ok(_) => {
                    let _ = warm.refresh_quota(idx, true).await;
                }
                Err(e) => {
                    info!(account = %crate::account::masked(&warm.slots[idx].email), "warm-up failed: {e}");
                }
            }
        });
    }
    let addr: SocketAddr = format!("{}:{}", options.host, options.port).parse()?;
    let listen_ip = match addr.ip() {
        std::net::IpAddr::V4(ip) => ip,
        std::net::IpAddr::V6(_) => {
            anyhow::bail!("IPv4 loopback listen host required for T3 control discovery")
        }
    };
    let state = Arc::new(AppState {
        pool,
        api_key: options.api_key,
        only_models: options.only_models,
        listen_ip,
        listen_port: options.port,
    });

    let app = Router::new()
        .route("/v1/models", get(list_models))
        .route("/v1/models/{model}", get(get_model))
        .route("/v1/chat/completions", post(chat_completions))
        .route("/v1/quota", get(get_quota))
        .route("/health", get(health))
        .route("/", get(health))
        .with_state(state);

    info!("serving OpenAI-compatible API on {addr}");
    let listener = TcpListener::bind(addr).await?;
    axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>()).await?;
    Ok(())
}

pub async fn ask_once(
    profile: &str,
    account: Option<&str>,
    backend: &str,
    model: &str,
    effort: Option<&str>,
    prompt: &str,
) -> anyhow::Result<String> {
    let is_web = matches!(backend, "web" | "gemini-web" | "gemini_web");
    let (base_model, suffix_effort, backend_enum, web): (
        String,
        Option<Effort>,
        Backend,
        Option<crate::web::WebClient>,
    ) = if is_web {
        let web = crate::web::WebClient::bootstrap(profile, account).await?;
        let (m, e) = web.resolve_model(model).await?;
        (m.name, e, Backend::Web, Some(web))
    } else {
        let studio = StudioClient::bootstrap(profile, account).await?;
        let (base_model, e, _m) = studio.resolve_model(model).await?;
        // Studio keeps its own path below; re-bootstrap avoided by storing it.
        return ask_studio(studio, base_model, e, effort, prompt).await;
    };
    let effort = effort
        .map(|e| Effort::parse(Some(e)))
        .unwrap_or(suffix_effort);
    let request = Request {
        backend: backend_enum,
        model: base_model,
        effort,
        system: String::new(),
        messages: vec![Message {
            role: "user".into(),
            parts: vec![Part {
                text: prompt.into(),
                ..Default::default()
            }],
        }],
        tools: Vec::new(),
        tool_choice: ToolChoice::Auto,
        parallel_tool_calls: false,
        response_format: ResponseFormat::Text,
        stop: Vec::new(),
        max_tokens: None,
        stream: false,
        conversation_key: None,
    };
    let reply = web.unwrap().generate(&request).await?;
    Ok(if reply.text.is_empty() {
        reply.reasoning
    } else {
        reply.text
    })
}

async fn ask_studio(
    studio: StudioClient,
    base_model: String,
    suffix_effort: Option<Effort>,
    effort: Option<&str>,
    prompt: &str,
) -> anyhow::Result<String> {
    let effort = effort
        .map(|e| Effort::parse(Some(e)))
        .unwrap_or(suffix_effort);
    let request = Request {
        backend: Backend::Studio,
        model: base_model,
        effort,
        system: String::new(),
        messages: vec![Message {
            role: "user".into(),
            parts: vec![Part {
                text: prompt.into(),
                ..Default::default()
            }],
        }],
        tools: Vec::new(),
        tool_choice: ToolChoice::Auto,
        parallel_tool_calls: false,
        response_format: ResponseFormat::Text,
        stop: Vec::new(),
        max_tokens: None,
        stream: false,
        conversation_key: None,
    };
    let reply = studio.generate(&request).await?;
    Ok(if reply.text.is_empty() {
        reply.reasoning
    } else {
        reply.text
    })
}

// -- Handlers --

#[derive(Deserialize, Default)]
struct QuotaQuery {
    #[serde(default)]
    fresh: bool,
}

async fn health(State(state): State<Arc<AppState>>) -> Response {
    Json(state.pool.health().await).into_response()
}

async fn get_quota(
    State(state): State<Arc<AppState>>,
    Query(query): Query<QuotaQuery>,
) -> Response {
    Json(state.pool.quota_report(query.fresh).await).into_response()
}

/// Public OpenAI model object. Beyond the standard fields it exposes the token
/// limits (so a harness can size the context window) under both AIStudio2API's
/// names (`input_token_limit`/`output_token_limit`) and the common
/// `context_length`/`max_tokens` aliases.
fn model_object(m: &crate::studio::models::Model) -> Value {
    let mut item = json!({
        "id": m.id,
        "object": "model",
        "created": 1700000000i64,
        "owned_by": "google",
        "name": m.name,
        "description": m.description,
        "supported_generation_methods": m.methods,
        "input_token_limit": m.input_token_limit,
        "output_token_limit": m.output_token_limit,
        "context_length": m.input_token_limit,
        "max_tokens": m.output_token_limit,
        "root": m.id,
        "parent": null,
    });
    if !m.thinking_levels.is_empty() {
        item["thinking_levels"] = json!(m.thinking_levels);
    }
    item
}

async fn list_models(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let mut models = match state.pool.read_client().await {
        Ok(client) => client.list_model_objects(&state.only_models).await,
        Err(_) => Vec::new(),
    };
    if state.pool.backend == Backend::Web {
        for id in crate::web::task::task_model_ids() {
            if state.only_models.is_empty() || state.only_models.iter().any(|m| m == id) {
                models.push(json!({
                    "id": id,
                    "object": "model",
                    "created": 1700000000i64,
                    "owned_by": "google",
                    "name": format!("Gemini Task ({})", id.trim_start_matches("gemini-task-")),
                    "context_length": 131072,
                    "max_tokens": 65536,
                    "reasoning": true,
                    "root": id,
                    "parent": null,
                }));
            }
        }
    }
    Json(json!({
        "object": "list",
        "data": models,
    }))
}

async fn get_model(
    State(state): State<Arc<AppState>>,
    axum::extract::Path(model): axum::extract::Path<String>,
) -> Response {
    let raw = model.strip_prefix("models/").unwrap_or(&model);
    if let Some(mode) = crate::web::task::task_mode(raw) {
        if state.pool.backend != Backend::Web {
            return error_response(&BridgeError::ModelNotFound(model));
        }
        return Json(json!({
            "id": raw,
            "object": "model",
            "created": 1700000000i64,
            "owned_by": "google",
            "name": format!("Gemini Task ({mode})"),
            "context_length": 131072,
            "max_tokens": 65536,
            "reasoning": true,
            "root": raw,
            "parent": null,
        }))
        .into_response();
    }
    let (base, _) = Effort::from_model(raw);
    let client = match state.pool.read_client().await {
        Ok(client) => client,
        Err(e) => return error_response(&e),
    };
    match client.get_model_object(&base).await {
        Some(obj) => Json(obj).into_response(),
        None => error_response(&BridgeError::ModelNotFound(model)),
    }
}

#[derive(Deserialize)]
struct StreamOptions {
    #[serde(default)]
    include_usage: bool,
}

#[derive(Deserialize)]
struct ChatRequest {
    model: String,
    messages: Vec<ChatMessage>,
    #[serde(default)]
    tools: Vec<ChatTool>,
    #[serde(default)]
    tool_choice: Option<Value>,
    #[serde(default = "default_parallel_tool_calls")]
    parallel_tool_calls: bool,
    #[serde(default)]
    response_format: Option<Value>,
    #[serde(default)]
    stop: Option<Value>,
    #[serde(default)]
    max_tokens: Option<u64>,
    #[serde(default)]
    max_completion_tokens: Option<u64>,
    #[serde(default)]
    stream: bool,
    #[serde(default)]
    stream_options: Option<StreamOptions>,
    #[serde(default)]
    reasoning_effort: Option<String>,
    #[serde(default)]
    prompt_cache_key: Option<String>,
}

fn default_parallel_tool_calls() -> bool {
    true
}

#[derive(Deserialize)]
struct ChatMessage {
    role: String,
    #[serde(default)]
    content: Option<Value>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    tool_calls: Option<Vec<ChatToolCall>>,
    #[serde(default)]
    tool_call_id: Option<String>,
}

#[derive(Deserialize)]
struct ChatTool {
    #[serde(rename = "type")]
    _type: Option<String>,
    function: ChatFunction,
}

#[derive(Deserialize, serde::Serialize)]
struct ChatFunction {
    name: String,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    parameters: Option<Value>,
}

#[derive(Deserialize)]
struct ChatToolCall {
    id: String,
    function: ChatToolCallFunction,
}

#[derive(Deserialize)]
struct ChatToolCallFunction {
    name: String,
    arguments: String,
}

async fn chat_completions(
    State(state): State<Arc<AppState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: axum::http::HeaderMap,
    Json(body): Json<ChatRequest>,
) -> Response {
    if let Some(ref key) = state.api_key {
        let presented = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .unwrap_or("");
        if presented != key {
            return error_response(&BridgeError::Auth("invalid API key".into()));
        }
    }

    if crate::web::task::task_mode(&body.model).is_some() {
        return task_chat_completions(state, &headers, body, peer).await;
    }

    let (system, messages) = match parse_messages(&body.messages, state.pool.backend) {
        Ok(r) => r,
        Err(e) => return error_response(&BridgeError::InvalidRequest(e)),
    };

    let tools: Vec<FunctionDecl> = body
        .tools
        .iter()
        .map(|t| FunctionDecl {
            name: t.function.name.clone(),
            description: t.function.description.clone().unwrap_or_default(),
            parameters: t.function.parameters.clone(),
        })
        .collect();

    let tool_choice = match body.tool_choice.as_ref() {
        None => ToolChoice::Auto,
        Some(Value::String(ref s)) if s == "auto" => ToolChoice::Auto,
        Some(Value::String(ref s)) if s == "none" => ToolChoice::None,
        Some(Value::String(ref s)) if s == "required" => ToolChoice::Required,
        Some(Value::Object(ref m)) => {
            if let Some(name) = m
                .get("function")
                .and_then(|f| f.get("name"))
                .and_then(Value::as_str)
            {
                ToolChoice::Named(name.to_owned())
            } else {
                ToolChoice::Auto
            }
        }
        _ => ToolChoice::Auto,
    };

    let response_format = match body.response_format.as_ref() {
        Some(Value::Object(ref m)) => match m.get("type").and_then(Value::as_str) {
            Some("json_object") => ResponseFormat::JsonObject,
            Some("json_schema") => {
                if let Some(schema) = m.get("json_schema") {
                    ResponseFormat::JsonSchema(schema.clone())
                } else {
                    ResponseFormat::JsonObject
                }
            }
            _ => ResponseFormat::Text,
        },
        _ => ResponseFormat::Text,
    };

    let stop = match body.stop {
        Some(Value::String(s)) => vec![s],
        Some(Value::Array(arr)) => arr
            .into_iter()
            .filter_map(|v| v.as_str().map(str::to_owned))
            .collect(),
        _ => Vec::new(),
    };

    let max_tokens = body.max_completion_tokens.or(body.max_tokens);
    let include_usage = body
        .stream_options
        .as_ref()
        .is_some_and(|o| o.include_usage);

    // Track sticky account affinity across text and tool-calling conversations
    // (where the web backend can reuse its live thread). Failover to another
    // healthy account on 429/SilentTurn/ModelFailed is allowed: the new account
    // simply receives the full `messages` history and takes over sticky
    // affinity on success.
    let can_web_stream = matches!(response_format, ResponseFormat::Text);
    let fingerprint = can_web_stream.then(|| crate::web::conversation_key(&system, &messages));
    let requested_model_key = cooldown_model_key(&body.model);

    let mut hard_excluded: Vec<usize> = Vec::new();
    let mut soft_excluded: Vec<usize> = Vec::new();
    let mut auth_refreshed: Vec<usize> = Vec::new();
    let mut silent_retries: u32 = 0;
    let mut attempts: usize = 0;
    let rotation_cap = state.pool.len().clamp(1, MAX_ROTATIONS);
    let max_attempts = MAX_ROTATIONS + SILENT_TURN_ATTEMPTS as usize + state.pool.len();
    loop {
        if attempts >= max_attempts {
            return error_response(&BridgeError::Upstream(format!(
                "gave up after {attempts} attempts"
            )));
        }
        attempts += 1;
        let mut exclude = hard_excluded.clone();
        for &i in &soft_excluded {
            if !exclude.contains(&i) {
                exclude.push(i);
            }
        }
        let mut lease = match state
            .pool
            .acquire(fingerprint, &exclude, Some(&requested_model_key))
            .await
        {
            Ok(lease) => lease,
            Err(e) => return error_response(&e),
        };
        let client = lease.client();

        let (base_model, suffix_effort) = match client.resolve_model(&body.model).await {
            Ok(r) => r,
            Err(e) => {
                lease.release(Some(&e));
                return error_response(&e);
            }
        };
        lease.set_resolved_model_key(&base_model);

        let effort = body
            .reasoning_effort
            .as_deref()
            .and_then(|e| Effort::parse(Some(e)))
            .or(suffix_effort);

        let request = Request {
            backend: state.pool.backend,
            model: base_model.clone(),
            effort,
            system: system.clone(),
            messages: messages.clone(),
            tools: tools.clone(),
            tool_choice: tool_choice.clone(),
            parallel_tool_calls: body.parallel_tool_calls,
            response_format: response_format.clone(),
            stop: stop.clone(),
            max_tokens,
            stream: body.stream,
            conversation_key: None,
        };

        // Plain text and tool-calling turns stream incrementally via
        // `StreamToolSplitter`; only JSON mode (`json_object` / `json_schema`)
        // stays buffered so schema validation and code-fence stripping can run
        // cleanly before emitting the single JSON value.
        let attempt: Result<Reply, BridgeError> =
            match (body.stream && can_web_stream, client.as_ref()) {
                (true, Client::Web(w)) => {
                    let cancel = Arc::new(AtomicBool::new(false));
                    match open_web_stream(w, request.clone(), cancel.clone()).await {
                        Ok((rx, first)) => {
                            return web_stream_response(
                                lease,
                                &base_model,
                                rx,
                                cancel,
                                first,
                                fingerprint,
                                include_usage,
                            )
                        }
                        Err(e) => Err(e),
                    }
                }
                _ => client.generate(&request).await,
            };

        match attempt {
            Ok(reply) => {
                lease.pin_conversation(fingerprint);
                lease.release(None);
                return if body.stream {
                    stream_response(&base_model, reply, include_usage)
                } else {
                    non_stream_response(&base_model, reply)
                };
            }
            Err(e) => {
                let idx = lease.idx();
                let account = lease.label();
                lease.release(Some(&e));
                if matches!(e, BridgeError::Auth(_)) {
                    // On a live-session 401/403, `release()` dropped the cached
                    // client so we can re-bootstrap once from fresh Chrome
                    // cookies/OAuth without restarting the daemon; if it fails
                    // again, rotate to another healthy account.
                    if !auth_refreshed.contains(&idx) {
                        auth_refreshed.push(idx);
                        info!(
                            account = %account,
                            "retrying once after automatic cookie refresh"
                        );
                        continue;
                    }
                    if !hard_excluded.contains(&idx) {
                        hard_excluded.push(idx);
                    }
                    if hard_excluded.len() < rotation_cap {
                        info!(account = %account, "auth still failing; rotating to next account");
                        continue;
                    }
                    return error_response(&e);
                }
                if matches!(e, BridgeError::SilentTurn(_) | BridgeError::ModelFailed(_)) {
                    silent_retries += 1;
                }
                match retry_after(&e, idx, &hard_excluded, rotation_cap, silent_retries) {
                    Retry::Rotate => {
                        info!(account = %account, error = %e, "rotating to the next account");
                        hard_excluded.push(idx);
                    }
                    Retry::Again => {
                        // A stalled or model-failed turn is retried: prefer another
                        // usable untried account, never un-excluding hard-failed
                        // (e.g. 429) accounts, and wrap around soft-excludes only
                        // once every remaining healthy account was tried.
                        info!(
                            account = %account,
                            error = %e,
                            attempt = silent_retries,
                            "soft retry of the turn"
                        );
                        let health = state.pool.health_snapshot(
                            crate::account::now_unix(),
                            Some(&requested_model_key),
                        );
                        next_soft_retry_excludes(&health, idx, &hard_excluded, &mut soft_excluded);
                    }
                    Retry::Stop => return error_response(&e),
                }
            }
        }
    }
}

/// Wait for the first item of a Gemini-web stream so an early failure becomes a
/// proper HTTP error (and is retried on another account) instead of a 200 stream
/// that carries only an error chunk.
async fn open_web_stream(
    w: &crate::web::WebClient,
    request: Request,
    cancel: Arc<AtomicBool>,
) -> Result<(tokio::sync::mpsc::UnboundedReceiver<StreamItem>, StreamItem), BridgeError> {
    let mut rx = w.generate_stream_cancellable(request, Some(cancel));
    match rx.recv().await {
        Some(
            item @ (StreamItem::Text(_) | StreamItem::Reasoning(_) | StreamItem::ToolCalls(_)),
        ) => Ok((rx, item)),
        Some(StreamItem::Err(e)) => Err(e),
        Some(StreamItem::Done { .. } | StreamItem::Confirmation(_)) | None => Err(BridgeError::Upstream(
            "Gemini web returned an empty reply".into(),
        )),
    }
}

/// True incremental SSE for Gemini-web (both plain text and tool-calling):
/// forwards reasoning, content deltas, and tool calls as upstream produces them,
/// cancels upstream immediately when the client disconnects (via drop guard),
/// and obeys `stream_options.include_usage`.
#[allow(clippy::too_many_arguments)]
fn web_stream_response(
    lease: Lease,
    model: &str,
    mut rx: tokio::sync::mpsc::UnboundedReceiver<StreamItem>,
    cancel: Arc<AtomicBool>,
    first: StreamItem,
    fingerprint: Option<u64>,
    include_usage: bool,
) -> Response {
    let id = format!("chatcmpl-{}", uuid::Uuid::new_v4().simple());
    let created = crate::account::now_unix();
    let model = model.to_owned();
    info!(account = %lease.label(), "streaming from account");
    let (btx, brx) = tokio::sync::mpsc::unbounded_channel::<Result<Bytes, Infallible>>();

    // Role chunk first, so the client sees the stream open immediately.
    let _ = btx.send(Ok(sse_bytes(&json!({
        "id": &id, "object": "chat.completion.chunk", "created": created, "model": &model,
        "choices": [{"index": 0, "delta": {"role": "assistant", "content": ""}, "finish_reason": null}],
    }))));

    let cancel_for_stream = cancel.clone();
    tokio::spawn(async move {
        let failure = forward_web_stream(
            &btx,
            &id,
            &model,
            created,
            &mut rx,
            &cancel,
            first,
            include_usage,
        )
        .await;
        if failure.is_none() && !cancel.load(Ordering::SeqCst) {
            // The thread now lives on this account: only a finished turn may bind
            // the conversation (a failed or cancelled one must not poison affinity).
            lease.pin_conversation(fingerprint);
        }
        // Client disconnect must not pollute account health / `last_error`.
        if cancel.load(Ordering::SeqCst) {
            lease.release(Some(&BridgeError::Cancelled));
        } else {
            lease.release(failure.as_ref());
        }
    });

    // Drop guard: the moment axum/hyper drops the response body stream (client
    // Ctrl+C or TCP reset), trip `cancel` immediately so `wc.rs` aborts the
    // upstream long-poll and releases the slot within ~250ms even if upstream
    // is currently silent.
    let guarded = CancelOnDropStream {
        inner: UnboundedReceiverStream::new(brx),
        cancel: cancel_for_stream,
    };

    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/event-stream")
        .header("cache-control", "no-cache")
        .header("connection", "keep-alive")
        .body(Body::from_stream(guarded))
        .unwrap()
}

struct CancelOnDropStream<S> {
    inner: S,
    cancel: Arc<AtomicBool>,
}

impl<S> Drop for CancelOnDropStream<S> {
    fn drop(&mut self) {
        self.cancel.store(true, Ordering::SeqCst);
    }
}

impl<S: futures_util::Stream + Unpin> futures_util::Stream for CancelOnDropStream<S> {
    type Item = S::Item;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        std::pin::Pin::new(&mut self.inner).poll_next(cx)
    }
}

/// Drain `rx` (starting with `first`) into OpenAI SSE chunks on `btx`. Emits
/// exactly one terminal chunk (`finish_reason: "error"` + `"error"` on failure,
/// or `finish_reason: stop|length|tool_calls|...` + optional usage chunk when
/// `include_usage` is true) followed by `data: [DONE]`. Pure over channels so
/// the SSE wire contract is directly unit-testable without a network.
#[allow(clippy::too_many_arguments)]
async fn forward_web_stream(
    btx: &tokio::sync::mpsc::UnboundedSender<Result<Bytes, Infallible>>,
    id: &str,
    model: &str,
    created: i64,
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<StreamItem>,
    cancel: &AtomicBool,
    first: StreamItem,
    include_usage: bool,
) -> Option<BridgeError> {
    let mut usage = Value::Null;
    let mut finish = "stop".to_owned();
    let mut has_tools = false;
    let mut failure: Option<BridgeError> = None;
    if let Some(err) = send_stream_item(
        btx,
        id,
        model,
        created,
        first,
        &mut usage,
        &mut finish,
        &mut has_tools,
    ) {
        failure = Some(err);
    }
    while failure.is_none() {
        if btx.is_closed() || cancel.load(Ordering::SeqCst) {
            // The caller hung up: tear the upstream turn down instead of
            // burning the account's quota on a stream nobody reads.
            cancel.store(true, Ordering::SeqCst);
            return None;
        }
        tokio::select! {
            _ = btx.closed() => {
                cancel.store(true, Ordering::SeqCst);
                return None;
            }
            maybe_item = rx.recv() => {
                match maybe_item {
                    Some(item) => {
                        if let Some(err) = send_stream_item(
                            btx,
                            id,
                            model,
                            created,
                            item,
                            &mut usage,
                            &mut finish,
                            &mut has_tools,
                        ) {
                            failure = Some(err);
                        }
                    }
                    None => break,
                }
            }
        }
    }
    if let Some(err) = &failure {
        if matches!(err, BridgeError::Cancelled) {
            return None;
        }
        // Never dress an interrupted upstream stream up as `finish_reason:
        // "stop"`, and do not emit a second duplicate terminal chunk after it.
        let _ = btx.send(Ok(sse_bytes(&json!({
            "id": id, "object": "chat.completion.chunk", "created": created, "model": model,
            "choices": [{"index": 0, "delta": {}, "finish_reason": "error"}],
            "error": {"message": err.to_string(), "type": err.kind(), "code": err.code()},
        }))));
    } else {
        let fin = json!({
            "id": id, "object": "chat.completion.chunk", "created": created, "model": model,
            "choices": [{"index": 0, "delta": {}, "finish_reason": openai_finish_reason(&finish, has_tools)}],
        });
        let _ = btx.send(Ok(sse_bytes(&fin)));
        // OpenAI `stream_options.include_usage = true` spec: emit a dedicated
        // trailing chunk with `choices: []` and `usage: {...}` right before `[DONE]`.
        if include_usage && !usage.is_null() {
            let _ = btx.send(Ok(sse_bytes(&json!({
                "id": id, "object": "chat.completion.chunk", "created": created, "model": model,
                "choices": [],
                "usage": usage,
            }))));
        }
    }
    let _ = btx.send(Ok(Bytes::from_static(b"data: [DONE]\n\n")));
    failure
}

/// Map one `StreamItem` to an SSE chunk. Returns the terminal error, when the
/// stream must end now.
#[allow(clippy::too_many_arguments)]
fn send_stream_item(
    btx: &tokio::sync::mpsc::UnboundedSender<Result<Bytes, Infallible>>,
    id: &str,
    model: &str,
    created: i64,
    item: StreamItem,
    usage: &mut Value,
    finish: &mut String,
    has_tools: &mut bool,
) -> Option<BridgeError> {
    match item {
        StreamItem::Text(delta) => {
            let _ = btx.send(Ok(sse_bytes(&json!({
                "id": id, "object": "chat.completion.chunk", "created": created, "model": model,
                "choices": [{"index": 0, "delta": {"content": delta}, "finish_reason": null}],
            }))));
            None
        }
        StreamItem::Reasoning(delta) => {
            let _ = btx.send(Ok(sse_bytes(&json!({
                "id": id, "object": "chat.completion.chunk", "created": created, "model": model,
                "choices": [{"index": 0, "delta": {"reasoning_content": delta}, "finish_reason": null}],
            }))));
            None
        }
        StreamItem::ToolCalls(calls) => {
            if !calls.is_empty() {
                *has_tools = true;
            }
            for (i, call) in calls.into_iter().enumerate() {
                let _ = btx.send(Ok(sse_bytes(&json!({
                    "id": id, "object": "chat.completion.chunk", "created": created, "model": model,
                    "choices": [{"index": 0, "delta": {"tool_calls": [{
                        "index": i,
                        "id": call.id,
                        "type": "function",
                        "function": {
                            "name": call.name,
                            "arguments": call.arguments,
                        }
                    }]}, "finish_reason": null}],
                }))));
            }
            None
        }
        StreamItem::Done {
            finish_reason,
            usage: u,
        } => {
            *finish = finish_reason;
            *usage = u.to_openai();
            None
        }
        StreamItem::Confirmation(_) => Some(BridgeError::InvalidRequest("Task confirmation requires Pi".into())),
        StreamItem::Err(e) => {
            *finish = "error".to_owned();
            Some(e)
        }
    }
}

fn sse_bytes(value: &Value) -> Bytes {
    Bytes::from(format!(
        "data: {}\n\n",
        serde_json::to_string(value).unwrap_or_default()
    ))
}

fn task_header(headers: &axum::http::HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
}

fn task_session_key(
    headers: &axum::http::HeaderMap,
    prompt_cache_key: Option<&str>,
    system: &str,
    first_user: &str,
) -> String {
    for name in ["session_id", "x-session-affinity"] {
        if let Some(v) = task_header(headers, name) {
            return v.chars().take(256).collect();
        }
    }
    if let Some(k) = prompt_cache_key.map(str::trim).filter(|s| !s.is_empty()) {
        return k.chars().take(256).collect();
    }
    crate::web::task::fallback_session_key(system, first_user)
}

fn format_task_prior_history(messages: &[crate::protocol::Message]) -> Option<String> {
    let last_user_idx = messages.iter().rposition(|m| m.role == "user")?;
    if last_user_idx == 0 {
        return None;
    }
    let mut lines: Vec<String> = Vec::new();
    for m in &messages[..last_user_idx] {
        let text = m.text();
        let trimmed = text.trim();
        if trimmed.is_empty() {
            continue;
        }
        let role = match m.role.as_str() {
            "user" => "User",
            "assistant" => "Assistant",
            other => other,
        };
        lines.push(format!("{role}: {trimmed}"));
    }
    if lines.is_empty() {
        None
    } else {
        Some(lines.join("\n\n"))
    }
}

fn persist_provisional_task_binding(
    key: &str,
    mode: &str,
    account: &str,
    t3_thread_id: Option<&str>,
    observed: &Mutex<Option<crate::web::task::Cursor>>,
) {
    let Some(cursor) = observed.lock().ok().and_then(|slot| slot.clone()) else {
        return;
    };
    let binding =
        crate::web::task::provisional_binding(mode, cursor, Some(account), t3_thread_id);
    let conversation_id = binding.conversation_id.clone();
    match crate::web::task::save_binding(key, binding) {
        Ok(()) => tracing::info!(
            conversation_id = %conversation_id,
            "saved provisional Task binding after failed turn"
        ),
        Err(e) => tracing::warn!(
            conversation_id = %conversation_id,
            error = %e,
            "failed to save provisional Task binding"
        ),
    }
}

async fn task_chat_completions(
    state: Arc<AppState>,
    headers: &axum::http::HeaderMap,
    body: ChatRequest,
    peer: SocketAddr,
) -> Response {
    let Some(mode) = crate::web::task::task_mode(&body.model) else {
        return error_response(&BridgeError::ModelNotFound(body.model));
    };
    if state.pool.backend != Backend::Web {
        return error_response(&BridgeError::ModelNotFound(body.model));
    }
    let (system, messages) = match parse_messages(&body.messages, Backend::Web) {
        Ok(r) => r,
        Err(e) => return error_response(&BridgeError::InvalidRequest(e)),
    };
    let include_usage = body
        .stream_options
        .as_ref()
        .is_some_and(|o| o.include_usage);
    let first_user = messages
        .iter()
        .find(|m| m.role == "user")
        .map(crate::protocol::Message::text)
        .unwrap_or_default();
    let last_user = messages
        .iter()
        .rev()
        .find(|m| m.role == "user")
        .map(crate::protocol::Message::text)
        .unwrap_or_default();
    let prompt = last_user.trim();

    // Pi sends compaction separately, without the live session key. Handle it
    // before acquiring a slot, discovering T3, or creating a Gemini conversation.
    if body.tools.is_empty() && body.messages.len() == 2 && body.messages[1].role == "user" {
        if let Some(result) = pi::checkpoint(&system, prompt) {
            let text = match result {
                Ok(text) => text,
                Err(e) => return error_response(&e),
            };
            let reply = Reply { text, finish_reason: "stop".into(), ..Default::default() };
            return if body.stream {
                stream_response(&body.model, reply, include_usage)
            } else {
                non_stream_response(&body.model, reply)
            };
        }
    }

    let listen_ip = state.listen_ip;
    let listen_port = state.listen_port;
    let t3_source = tokio::task::spawn_blocking(move || {
        crate::t3_context::discover(peer, listen_ip, listen_port)
    })
    .await
    .ok()
    .flatten();
    if t3_source.is_some() {
        info!("T3 MCP context attached to Task turn");
    }
    let t3_thread_id = t3_source.as_ref().map(|s| s.thread_id.clone());
    let key = task_session_key(
        headers,
        body.prompt_cache_key.as_deref(),
        &system,
        &first_user,
    );
    let binding_key = crate::web::task::binding_key_for(&key, t3_thread_id.as_deref());
    if let Some(response) = pi::resume(&binding_key, &body) {
        return response;
    }
    if prompt.is_empty() {
        return error_response(&BridgeError::InvalidRequest("Gemini Task requires a non-empty user message".into()));
    }
    let prompt_hash = crate::web::task::prompt_fingerprint(prompt);
    let active = match pi::Active::claim(&binding_key, &prompt_hash).await {
        Ok(v) => v,
        Err(e) => return error_response(&e),
    };
    if crate::web::task::is_uncertain_replay(&binding_key, &prompt_hash) {
        return error_response(&BridgeError::TaskIndeterminate(
            "previous Task turn outcome is unknown after interruption; blind replay of the same prompt is blocked. Inspect the existing Task and send a different follow-up prompt.".into(),
        ));
    }
    let fp = crate::web::task::session_fingerprint(&binding_key);
    // Reconstruct affinity from the persisted owner after restart or TTL expiry.
    let saved = crate::web::task::load_binding(&binding_key)
        .or_else(||crate::web::task::load_binding(&key))
        .filter(|b|crate::web::task::binding_owned_by(b,t3_thread_id.as_deref()));
    let mut excluded = Vec::new();
    if let Some(owner) = saved.and_then(|b| b.account) {
        let Some(idx) = state.pool.slots.iter().position(|s| s.email == owner) else {
            return error_response(&BridgeError::Auth("Bound Task account unavailable".into()));
        };
        excluded.extend((0..state.pool.len()).filter(|i| *i != idx));
        state.pool.note_affinity(Some(fp), idx);
    } else if state.pool.slots.iter().any(|s| s.route.get().is_some()) {
        // When verified Ultra Task profiles are configured, route ALL Task modes
        // (helium/hydrogen, neon, carbon) to them instead of leaking to free web slots.
        excluded.extend(
            state
                .pool
                .slots
                .iter()
                .enumerate()
                .filter(|(_, s)| s.route.get().is_none())
                .map(|(i, _)| i),
        );
    }
    let model_key = cooldown_model_key(&body.model);
    let lease = match state
        .pool
        .acquire(Some(fp), &excluded, Some(&model_key))
        .await
    {
        Ok(lease) => lease,
        Err(e) => return error_response(&e),
    };
    let account_email = lease.email().to_owned();
    let binding = match crate::web::task::load_scoped_binding(
        &key,
        &binding_key,
        &account_email,
        t3_thread_id.as_deref(),
    ) {
        Ok(binding) => binding,
        Err(e) => {
            lease.release(None);
            return error_response(&e);
        }
    };
    let started_new_conversation = binding.is_none();
    let include_init = binding
        .as_ref()
        .is_none_or(|b| b.init != crate::web::task::init_version());
    let prior_history = if binding.is_none() {
        format_task_prior_history(&messages)
    } else {
        None
    };
    if started_new_conversation {
        tracing::info!(
            prior_history = prior_history.is_some(),
            "Task session has no binding; starting new conversation"
        );
    }
    let full_prompt = match (include_init, prior_history) {
        (true, Some(history)) => format!(
            "{}\n\n[Prior conversation context]\n{history}\n\n[User message]\n{prompt}",
            crate::web::task::instructions_from_system(&system)
        ),
        (true, None) => format!(
            "{}\n\n[User message]\n{prompt}",
            crate::web::task::instructions_from_system(&system)
        ),
        (false, _) => prompt.to_owned(),
    };
    let child = match &t3_source {
        Some(source) => crate::t3_context::is_delegated_child(source).await,
        None => false,
    };
    let mut turn_id = crate::web::task::new_turn_id_with_prefix(if child { 'c' } else { 'a' });
    let disabled = body.tool_choice.as_ref().is_some_and(|v|v=="none");
    if disabled || !body.tools.is_empty() {
        // A Pi turn stays identifiable even after disconnection or gateway restart.
        turn_id.replace_range(1..2,"p");
    }
    let relay = match pi::Relay::open(&binding_key, &turn_id, &body).await {
        Ok(relay) => relay,
        Err(e) => return error_response(&e),
    };
    let full_prompt = if disabled {
        format!("[All tool use is disabled for this turn. Answer directly.]\n{full_prompt}")
    } else if relay.is_some() {
        format!("[Current turn tool policy overrides prior tool routing: use @Gemini Task Dev pi_tools(turn_id) for available Pi tool names, pi_tools(turn_id,name) for exact schema, and pi_call(turn_id,name,request_id,arguments) with a JSON object and unique request_id per operation. Wait for each result. Reuse the same request_id on retry. Only the original Pi session may execute local actions. Never use direct file/shell tools, simulate calls, bypass a denial, or replay an uncertain outcome. For T3 use Pi tools when listed, otherwise only the scoped T3 tools supplied for this thread.]\n{full_prompt}")
    } else { full_prompt };
    let turn = crate::web::task::TaskTurn {
        turn_id,
        prompt: full_prompt,
        mode: mode.to_owned(),
        effort: crate::web::task::parse_effort(body.reasoning_effort.as_deref()).to_owned(),
        cursor: binding.as_ref().map(|b| crate::web::task::Cursor {
            conversation_id: b.conversation_id.clone(),
            fp_history_version: b.fp_history_version.clone(),
        }),
        app_url: crate::web::task::verified_url(),
        t3: t3_source,
    };
    let client = lease.client();
    let web = match client.as_ref() {
        Client::Web(w) => TaskSession::Direct(w.session()),
        Client::Profile(p) => TaskSession::Isolated(p.clone()),
        _ => {
            let e = BridgeError::ModelNotFound(body.model.clone());
            lease.release(Some(&e));
            return error_response(&e);
        }
    };
    let window = pi::window_tokens(&body);
    let cancel = Arc::new(AtomicBool::new(false));
    let dispatch_gate = lease.task_dispatch_gate();
    if !body.stream {
        let observed = Arc::new(Mutex::new(None::<crate::web::task::Cursor>));
        let result = crate::web::task::run_task_gated(
            &web,
            &turn,
            None,
            cancel,
            Some(observed.clone()),
            Some(dispatch_gate),
        )
        .await;
        return match result {
            Ok(reply) => {
                if let Err(e) = crate::web::task::save_task_reply(
                    &binding_key,
                    mode,
                    &reply,
                    Some(&account_email),
                    t3_thread_id.as_deref(),
                ) {
                    lease.release(Some(&e));
                    return error_response(&e);
                }
                crate::web::task::clear_task_uncertain(&binding_key, &prompt_hash);
                lease.pin_conversation(Some(fp));
                lease.release(None);
                let mut usage = reply.usage.clone();
                pi::report_window(&mut usage, window);
                let text = reply.text.clone();
                let reasoning = reply.thoughts.clone();
                non_stream_response(
                    &body.model,
                    Reply {
                        text,
                        reasoning,
                        usage,
                        finish_reason: "stop".into(),
                        ..Default::default()
                    },
                )
            }
            Err(e) => {
                if started_new_conversation {
                    persist_provisional_task_binding(
                        &binding_key,
                        mode,
                        &account_email,
                        t3_thread_id.as_deref(),
                        &observed,
                    );
                }
                if matches!(e, BridgeError::TaskIndeterminate(_)) {
                    if let Err(mark) = crate::web::task::mark_task_uncertain(&binding_key, &prompt_hash) {
                        tracing::warn!(error = %mark, "failed to persist uncertain Task replay guard");
                    }
                }
                lease.release(Some(&e));
                error_response(&e)
            }
        };
    }

    let id = format!("chatcmpl-{}", uuid::Uuid::new_v4().simple());
    let created = crate::account::now_unix();
    let response_model = body.model.clone();
    let (btx, brx) = tokio::sync::mpsc::unbounded_channel::<Result<Bytes, Infallible>>();
    let _ = btx.send(Ok(sse_bytes(&json!({
        "id": &id, "object": "chat.completion.chunk", "created": created, "model": &response_model,
        "choices": [{"index": 0, "delta": {"role": "assistant", "content": ""}, "finish_reason": null}],
    }))));
    let (itx, mut irx) = tokio::sync::mpsc::unbounded_channel::<crate::web::StreamItem>();
    let driver_key = binding_key.clone();
    let driver_mode = mode.to_owned();
    let driver_account = account_email;
    let driver_t3_thread = t3_thread_id.clone();
    let driver_prompt_hash = prompt_hash.clone();
    let driver_cancel = cancel.clone();
    let driver_observed = Arc::new(Mutex::new(None::<crate::web::task::Cursor>));
    let driver_new_conversation = started_new_conversation;
    let driven_observed = driver_observed.clone();
    tokio::spawn(async move {
        let _active = active;
        let result = crate::web::task::run_task_gated(
            &web,
            &turn,
            Some(itx.clone()),
            driver_cancel,
            Some(driven_observed),
            Some(dispatch_gate),
        )
        .await;
        let release_err = match result {
            Ok(reply) => {
                match crate::web::task::save_task_reply(
                    &driver_key,
                    &driver_mode,
                    &reply,
                    Some(&driver_account),
                    driver_t3_thread.as_deref(),
                ) {
                    Ok(()) => {
                        crate::web::task::clear_task_uncertain(&driver_key, &driver_prompt_hash);
                        lease.pin_conversation(Some(fp));
                        let _ = itx.send(crate::web::StreamItem::Done {
                            finish_reason: "stop".into(),
                            usage: reply.usage,
                        });
                        None
                    }
                    Err(e) => {
                        let _ = itx.send(crate::web::StreamItem::Err(e.clone()));
                        Some(e)
                    }
                }
            }
            Err(e) => {
                if driver_new_conversation {
                    persist_provisional_task_binding(
                        &driver_key,
                        &driver_mode,
                        &driver_account,
                        driver_t3_thread.as_deref(),
                        &driver_observed,
                    );
                }
                if matches!(e, BridgeError::TaskIndeterminate(_)) {
                    if let Err(mark) = crate::web::task::mark_task_uncertain(&driver_key, &driver_prompt_hash) {
                        tracing::warn!(error = %mark, "failed to persist uncertain Task replay guard");
                    }
                }
                tracing::warn!(error = %e, "Gemini Task turn failed");
                let _ = itx.send(crate::web::StreamItem::Err(e.clone()));
                Some(e)
            }
        };
        drop(itx);
        lease.release(release_err.as_ref());
    });
    tokio::spawn(async move {
        forward_task_stream(btx, &id, &response_model, created, &mut irx, include_usage, cancel, relay, window).await;
    });
    pi::response(brx)
}

#[allow(clippy::too_many_arguments)]
async fn forward_task_stream(
    mut btx: tokio::sync::mpsc::UnboundedSender<Result<Bytes, Infallible>>,
    id: &str,
    model: &str,
    created: i64,
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<crate::web::StreamItem>,
    include_usage: bool,
    cancel: Arc<AtomicBool>,
    mut relay: Option<pi::Relay>,
    mut window: u64,
) {
    // Drop intermediate HTTP responses without cancelling the live Task.
    // The full forwarder owns cancellation until final completion or disconnect.
    struct Cancel(Arc<AtomicBool>);
    impl Drop for Cancel {
        fn drop(&mut self) {self.0.store(true,Ordering::SeqCst);}
    }
    let _guard = Cancel(cancel.clone());
    let mut usage = Value::Null;
    let mut finish = "stop".to_owned();
    let mut has_tools = false;
    let mut failure: Option<BridgeError> = None;
    // SSE comments keep the connection writable, so a client abort is noticed
    // within ~1s even while Gemini Task is silent (thinking / running a tool).
    let mut heartbeat = tokio::time::interval(std::time::Duration::from_secs(1));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        if btx.is_closed() || cancel.load(Ordering::SeqCst) {
            return;
        }
        tokio::select! {
            _ = btx.closed() => return,
            _ = heartbeat.tick() => {
                if btx.send(Ok(Bytes::from_static(b": keepalive\n\n"))).is_err() {
                    return;
                }
            }
            call = pi::Relay::next(&mut relay) => {
                let Some(call)=call else {return};
                let Some(tokens) = relay.as_mut().unwrap().exchange(call,&mut btx,id,model,created).await else {
                    return;
                };
                window = tokens;
            }
            item = rx.recv() => match item {
                Some(StreamItem::Confirmation(action)) => {
                    let Some(bridge) = relay.as_mut() else { continue };
                    if !bridge.can_confirm(&action) { continue; }
                    let Some(tokens) = bridge.confirm(action, &mut btx, id, model, created).await else {
                        return;
                    };
                    window = tokens;
                }
                Some(mut item) => {
                    if let StreamItem::Done { usage, .. } = &mut item {
                        pi::report_window(usage, window);
                    }
                    if let Some(err) = send_stream_item(
                        &btx, id, model, created, item, &mut usage, &mut finish, &mut has_tools,
                    ) {
                        failure = Some(err);
                        break;
                    }
                }
                None => break,
            }
        }
    }
    if btx.is_closed() || cancel.load(Ordering::SeqCst) {
        return;
    }
    if let Some(err) = &failure {
        if matches!(err, BridgeError::Cancelled) {
            return;
        }
        let _ = btx.send(Ok(sse_bytes(&json!({
            "id": id, "object": "chat.completion.chunk", "created": created, "model": model,
            "choices": [{"index": 0, "delta": {}, "finish_reason": "error"}],
            "error": {"message": err.to_string(), "type": err.kind(), "code": err.code()},
        }))));
    } else {
        let fin = json!({
            "id": id, "object": "chat.completion.chunk", "created": created, "model": model,
            "choices": [{"index": 0, "delta": {}, "finish_reason": openai_finish_reason(&finish, has_tools)}],
        });
        let _ = btx.send(Ok(sse_bytes(&fin)));
        if include_usage && !usage.is_null() {
            let _ = btx.send(Ok(sse_bytes(&json!({
                "id": id, "object": "chat.completion.chunk", "created": created, "model": model,
                "choices": [],
                "usage": usage,
            }))));
        }
    }
    let _ = btx.send(Ok(Bytes::from_static(b"data: [DONE]\n
")));
}

fn parse_messages(
    msgs: &[ChatMessage],
    backend: Backend,
) -> std::result::Result<(String, Vec<Message>), String> {
    let mut system = String::new();
    let mut messages = Vec::new();

    for msg in msgs {
        match msg.role.as_str() {
            "developer" | "system" => {
                if let Some(content) = &msg.content {
                    let text = content_to_text(content);
                    if !system.is_empty() {
                        system.push('\n');
                    }
                    system.push_str(&text);
                }
            }
            "user" => {
                let parts = content_to_parts(&msg.content, backend)?;
                messages.push(Message {
                    role: "user".into(),
                    parts,
                });
            }
            "assistant" => {
                let mut parts = Vec::new();
                if let Some(content) = &msg.content {
                    let text = content_to_text(content);
                    if !text.is_empty() {
                        parts.push(Part {
                            text,
                            ..Default::default()
                        });
                    }
                }
                if let Some(calls) = &msg.tool_calls {
                    for call in calls {
                        parts.push(Part {
                            call: Some(ToolCall {
                                id: call.id.clone(),
                                name: call.function.name.clone(),
                                arguments: call.function.arguments.clone(),
                                thought_signature: None,
                            }),
                            ..Default::default()
                        });
                    }
                }
                if !parts.is_empty() {
                    messages.push(Message {
                        role: "assistant".into(),
                        parts,
                    });
                }
            }
            "tool" => {
                let content = msg
                    .content
                    .as_ref()
                    .map(content_to_text)
                    .unwrap_or_default();
                let call_id = msg.tool_call_id.clone().unwrap_or_default();
                let name = msg.name.clone().unwrap_or_default();
                messages.push(Message {
                    role: "user".into(),
                    parts: vec![Part {
                        result: Some(ToolResult {
                            call_id,
                            name,
                            content,
                        }),
                        ..Default::default()
                    }],
                });
            }
            other => return Err(format!("unknown message role: {other}")),
        }
    }

    Ok((system, messages))
}

fn content_to_text(content: &Value) -> String {
    match content {
        Value::String(s) => s.clone(),
        Value::Array(parts) => parts
            .iter()
            .filter_map(|p| {
                let ptype = p.get("type").and_then(Value::as_str);
                if matches!(ptype, Some("text") | Some("input_text")) {
                    p.get("text").and_then(Value::as_str).map(str::to_owned)
                } else {
                    None
                }
            })
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

fn content_to_parts(
    content: &Option<Value>,
    backend: Backend,
) -> std::result::Result<Vec<Part>, String> {
    let Some(content) = content else {
        return Ok(Vec::new());
    };
    match content {
        Value::String(s) => Ok(vec![Part {
            text: s.clone(),
            ..Default::default()
        }]),
        Value::Array(parts) => {
            let mut out = Vec::new();
            for p in parts {
                let ptype = p.get("type").and_then(Value::as_str).unwrap_or("text");
                match ptype {
                    "text" | "input_text" => {
                        let text = p
                            .get("text")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_owned();
                        out.push(Part {
                            text,
                            ..Default::default()
                        });
                    }
                    "image_url" => {
                        let url_obj = p.get("image_url").ok_or_else(|| {
                            "image_url content part is missing image_url object".to_owned()
                        })?;
                        let url = match url_obj {
                            Value::String(s) => s.as_str(),
                            Value::Object(m) => m.get("url").and_then(Value::as_str).unwrap_or(""),
                            _ => "",
                        };
                        if matches!(backend, Backend::Web) {
                            return Err(
                                "image_url inputs are not supported by the Gemini WebChannel backend \
                                 (WebChannel binary file upload is not implemented); send text-only messages \
                                 or use a vision-capable provider"
                                    .to_owned(),
                            );
                        }
                        if let Some(rest) = url.strip_prefix("data:") {
                            let Some((mime, data)) = rest.split_once(";base64,") else {
                                return Err(
                                    "invalid data: URL in image_url (expected base64)".into()
                                );
                            };
                            let bytes = base64::Engine::decode(
                                &base64::engine::general_purpose::STANDARD,
                                data,
                            )
                            .map_err(|_| "invalid base64 payload in image_url".to_owned())?;
                            out.push(Part {
                                image: Some(crate::protocol::ImagePart {
                                    name: "image".into(),
                                    mime: mime.to_owned(),
                                    data: bytes,
                                }),
                                ..Default::default()
                            });
                        } else {
                            return Err(
                                "remote http(s) image_url is not supported; pass a data:<mime>;base64,... URL"
                                    .to_owned(),
                            );
                        }
                    }
                    _ => {}
                }
            }
            Ok(out)
        }
        _ => Ok(Vec::new()),
    }
}

fn non_stream_response(model: &str, reply: Reply) -> Response {
    let id = format!("chatcmpl-{}", uuid::Uuid::new_v4().simple());
    let created = crate::account::now_unix();
    let finish_reason = openai_finish_reason(&reply.finish_reason, !reply.calls.is_empty());

    let mut message = json!({
        "role": "assistant",
        "content": if reply.text.is_empty() { Value::Null } else { Value::String(reply.text.clone()) },
    });
    if !reply.reasoning.is_empty() {
        message["reasoning_content"] = Value::String(reply.reasoning.clone());
    }

    if !reply.calls.is_empty() {
        let tool_calls: Vec<Value> = reply
            .calls
            .iter()
            .map(|c| {
                json!({
                    "id": c.id,
                    "type": "function",
                    "function": {
                        "name": c.name,
                        "arguments": c.arguments,
                    }
                })
            })
            .collect();
        message["tool_calls"] = Value::Array(tool_calls);
    }

    let choice = json!({
        "index": 0,
        "message": message,
        "finish_reason": finish_reason,
    });

    let body = json!({
        "id": id,
        "object": "chat.completion",
        "created": created,
        "model": model,
        "choices": [choice],
        "usage": reply.usage.to_openai(),
    });

    Json(body).into_response()
}

fn stream_response(model: &str, reply: Reply, include_usage: bool) -> Response {
    let id = format!("chatcmpl-{}", uuid::Uuid::new_v4().simple());
    let created = crate::account::now_unix();
    let finish_reason = openai_finish_reason(&reply.finish_reason, !reply.calls.is_empty());
    let model = model.to_owned();

    let mut chunks = Vec::new();

    // Role chunk
    chunks.push(sse_chunk(&json!({
        "id": &id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": &model,
        "choices": [{"index": 0, "delta": {"role": "assistant", "content": ""}, "finish_reason": null}],
    })));

    // Reasoning chunk (if any)
    if !reply.reasoning.is_empty() {
        chunks.push(sse_chunk(&json!({
            "id": &id,
            "object": "chat.completion.chunk",
            "created": created,
            "model": &model,
            "choices": [{"index": 0, "delta": {"reasoning_content": reply.reasoning}, "finish_reason": null}],
        })));
    }

    // Content chunk
    if !reply.text.is_empty() {
        chunks.push(sse_chunk(&json!({
            "id": &id,
            "object": "chat.completion.chunk",
            "created": created,
            "model": &model,
            "choices": [{"index": 0, "delta": {"content": reply.text}, "finish_reason": null}],
        })));
    }

    // Tool call chunks
    for (i, call) in reply.calls.iter().enumerate() {
        chunks.push(sse_chunk(&json!({
            "id": &id,
            "object": "chat.completion.chunk",
            "created": created,
            "model": &model,
            "choices": [{"index": 0, "delta": {"tool_calls": [{"index": i, "id": call.id, "type": "function", "function": {"name": call.name, "arguments": call.arguments}}]}, "finish_reason": null}],
        })));
    }

    // Finish chunk
    chunks.push(sse_chunk(&json!({
        "id": &id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": &model,
        "choices": [{"index": 0, "delta": {}, "finish_reason": finish_reason}],
    })));

    if include_usage {
        chunks.push(sse_chunk(&json!({
            "id": &id,
            "object": "chat.completion.chunk",
            "created": created,
            "model": &model,
            "choices": [],
            "usage": reply.usage.to_openai(),
        })));
    }

    chunks.push("data: [DONE]\n\n".to_owned());

    let body = chunks.join("");
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/event-stream")
        .header("cache-control", "no-cache")
        .header("connection", "keep-alive")
        .body(Body::from(body))
        .unwrap()
}

fn sse_chunk(value: &Value) -> String {
    format!(
        "data: {}\n\n",
        serde_json::to_string(value).unwrap_or_default()
    )
}

/// OpenAI `finish_reason`, mirroring AIStudio2API `openAIFinishReason(reason,
/// hasTools)`: length/content_filter take precedence by reason, otherwise the
/// presence of tool calls decides `tool_calls` vs `stop`. A successful function
/// call arrives with upstream reason `stop`, so `has_tools` is what promotes it
/// to `tool_calls` — required by tool-calling harnesses.
fn openai_finish_reason(reason: &str, has_tools: bool) -> &'static str {
    match reason {
        // A truncated/failed upstream stream is an error, never a clean `stop`.
        "error" | "interrupted" | "incomplete" => "error",
        "max_tokens" | "continuation" => "length",
        "safety"
        | "blocklist"
        | "prohibited_content"
        | "image_safety"
        | "image_prohibited_content"
        | "spii" => "content_filter",
        _ if has_tools => "tool_calls",
        _ => "stop",
    }
}

fn error_response(err: &BridgeError) -> Response {
    let status =
        StatusCode::from_u16(err.http_status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let body = json!({
        "error": {
            "message": err.to_string(),
            "type": err.kind(),
            "code": err.code(),
        }
    });
    (status, Json(body)).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn health(usable: bool, cooldown_until: i64) -> SlotHealth {
        SlotHealth {
            usable,
            needs_reauth: false,
            cooldown_until,
            inflight: 0,
            five_hour_remaining: None,
        }
    }

    #[test]
    fn quota_error_parks_the_account_with_model_backoff() {
        // `1037 usage limit exceeded for this model`: the daily web quota is gone,
        // a 60s pause would just repeat the same failure.
        let err = BridgeError::Quota(
            "Gemini web: usage limit exceeded for this model (code 1037)".into(),
        );
        assert_eq!(cooldown_for(&err, 0), MODEL_QUOTA_COOLDOWN_SECS);
        // A plain rate limit keeps the short pause, and an explicit `retry after`
        // from the upstream wins.
        assert_eq!(
            cooldown_for(&BridgeError::Quota("webchannel: HTTP 429".into()), 0),
            QUOTA_COOLDOWN_SECS
        );
        assert_eq!(
            cooldown_for(
                &BridgeError::Quota("all accounts cooling down, retry after 42s".into()),
                0
            ),
            42
        );
        // Transient Task burst 1095 is paced by per-account DispatchGate FIFO,
        // so it must not park the account for 60s and 429 unrelated threads.
        assert_eq!(
            cooldown_for(
                &BridgeError::Quota(
                    r#"Task generation error (quota): null {"code":8.0,"bardErrorCode":1095.0,"message":"Resource has been exhausted (e.g. check quota)."}"#.into()
                ),
                0
            ),
            0
        );
        // Transient upstream hiccups and auth states.
        assert_eq!(
            cooldown_for(&BridgeError::Upstream("reset".into()), 0),
            TRANSIENT_COOLDOWN_SECS
        );
        assert_eq!(cooldown_for(&BridgeError::Auth("expired".into()), 0), 0);
        assert_eq!(
            cooldown_for(
                &BridgeError::Permission("violation of Terms of Service".into()),
                2
            ),
            TOS_COOLDOWN_SECS * 2
        );
    }

    #[test]
    fn throttled_account_rotates_to_the_next_one() {
        let now = 1_000;
        let err = BridgeError::Quota(
            "Gemini web: usage limit exceeded for this model (code 1037)".into(),
        );
        let wait = cooldown_for(&err, 0);
        // Account 0 just answered 429/quota: parked, and the request that failed
        // on it must not be retried there.
        let slots = [health(false, now + wait), health(true, 0)];
        assert_eq!(pick_slot(&slots, None, &[0], 0, now), Pick::Serve(1));
        // Both parked: the caller gets a retry hint instead of a hammering loop.
        let both = [health(false, now + wait), health(false, now + 5)];
        assert_eq!(pick_slot(&both, None, &[0, 1], 0, now), Pick::Cooling(5));
        // Everything needs re-auth is a different, non-retryable state.
        let reauth = [
            SlotHealth {
                usable: false,
                needs_reauth: true,
                cooldown_until: 0,
                inflight: 0,
                five_hour_remaining: None,
            },
            SlotHealth {
                usable: false,
                needs_reauth: true,
                cooldown_until: 0,
                inflight: 0,
                five_hour_remaining: None,
            },
        ];
        assert_eq!(pick_slot(&reauth, None, &[], 0, now), Pick::Reauth);
        // A route-bound Task request excludes the healthy web slot. When the
        // only eligible slot needs re-auth it must report that, not a cooling
        // cooldown for the excluded account.
        let route_only = [health(true, 0), reauth[0]];
        assert_eq!(pick_slot(&route_only, None, &[0], 0, now), Pick::Reauth);
    }

    #[test]
    fn conversation_fails_over_transparently_when_owner_is_cooling() {
        let now = 1_000;
        // The thread lives on account 0, which is cooling down: failover picks
        // healthy account 1 so the caller's session continues seamlessly with
        // full message history instead of failing with 429.
        let slots = [health(false, now + 600), health(true, 0)];
        assert_eq!(
            pick_slot(&slots, Some(0), &[], 0, now),
            Pick::Serve(1),
            "a cooling owner must transparently fail over to another healthy account"
        );
        // Same when this request already burned its attempt on the owner.
        let slots = [health(true, 0), health(true, 0)];
        assert_eq!(pick_slot(&slots, Some(0), &[0], 0, now), Pick::Serve(1));
        // When ALL accounts are cooling/excluded, return Cooling with the
        // earliest wait.
        let both_cooling = [health(false, now + 600), health(false, now + 15)];
        assert_eq!(
            pick_slot(&both_cooling, Some(0), &[], 0, now),
            Pick::Cooling(15)
        );
        // The owner is healthy: sticky affinity always prefers it over an idle sibling.
        assert_eq!(pick_slot(&slots, Some(0), &[], 0, now), Pick::Serve(0));
    }

    #[test]
    fn rotation_spreads_load_and_skips_tried_accounts() {
        let now = 1_000;
        let slots = [health(true, 0), health(true, 0)];
        assert_eq!(pick_slot(&slots, None, &[], 0, now), Pick::Serve(0));
        assert_eq!(pick_slot(&slots, None, &[], 1, now), Pick::Serve(1));
        assert_eq!(pick_slot(&slots, None, &[0], 0, now), Pick::Serve(1));
        assert_eq!(pick_slot(&slots, None, &[0, 1], 0, now), Pick::Cooling(1));
        // A busy account loses to an idle sibling.
        let busy = [
            SlotHealth {
                usable: true,
                needs_reauth: false,
                cooldown_until: 0,
                inflight: 3,
                five_hour_remaining: None,
            },
            health(true, 0),
        ];
        assert_eq!(pick_slot(&busy, None, &[], 0, now), Pick::Serve(1));
    }

    #[test]
    fn quota_aware_pick_prefers_account_with_more_5h_credits() {
        let now = 1_000;
        let slots = [
            SlotHealth {
                usable: true,
                needs_reauth: false,
                cooldown_until: 0,
                inflight: 0,
                five_hour_remaining: Some(8_000),
            },
            SlotHealth {
                usable: true,
                needs_reauth: false,
                cooldown_until: 0,
                inflight: 0,
                five_hour_remaining: Some(45_000),
            },
        ];
        // Even with cursor=0, slot 1 has far more 5h headroom so it wins new chats.
        assert_eq!(pick_slot(&slots, None, &[], 0, now), Pick::Serve(1));
        // Sticky affinity still prefers slot 0 for its own live conversation.
        assert_eq!(pick_slot(&slots, Some(0), &[], 0, now), Pick::Serve(0));
        // Within the same 1,000-credit bucket, round-robin cursor still spreads load.
        let close = [
            SlotHealth {
                five_hour_remaining: Some(46_972),
                ..slots[0]
            },
            SlotHealth {
                five_hour_remaining: Some(46_200),
                ..slots[1]
            },
        ];
        assert_eq!(pick_slot(&close, None, &[], 0, now), Pick::Serve(0));
        assert_eq!(pick_slot(&close, None, &[], 1, now), Pick::Serve(1));
    }

    #[test]
    fn quota_rotates_once_and_never_retries_the_same_account() {
        let quota = BridgeError::Quota("webchannel: 429 RESOURCE_EXHAUSTED".into());
        // Four accounts: the first failure moves on.
        assert_eq!(retry_after(&quota, 0, &[], 4, 0), Retry::Rotate);
        // A second failure on a fresh account moves on again.
        assert_eq!(retry_after(&quota, 1, &[0], 4, 0), Retry::Rotate);
        // The same account already tried is never re-entered.
        assert_eq!(retry_after(&quota, 0, &[0], 4, 0), Retry::Stop);
        // A single-account pool fails fast instead of looping on 429.
        assert_eq!(retry_after(&quota, 0, &[], 1, 0), Retry::Stop);
        // The last account of the pool has nobody left to rotate to.
        assert_eq!(retry_after(&quota, 1, &[0], 2, 0), Retry::Stop);
        // Non-retryable errors never rotate.
        assert_eq!(
            retry_after(&BridgeError::Auth("expired".into()), 0, &[], 4, 0),
            Retry::Stop
        );
    }

    #[test]
    fn silent_turn_retries_even_on_the_only_account() {
        let stalled = BridgeError::SilentTurn("no useful frame within 18s".into());
        assert_eq!(retry_after(&stalled, 0, &[], 1, 1), Retry::Again);
        assert_eq!(retry_after(&stalled, 0, &[], 1, 2), Retry::Again);
        // Bounded: the third stall is returned to the caller, no endless loop.
        assert_eq!(retry_after(&stalled, 0, &[], 1, 3), Retry::Stop);
        assert_eq!(retry_after(&stalled, 2, &[0, 1], 4, 1), Retry::Again);
        // A stock model-failure answer (the app's canned apology) is the same
        // kind of soft failure: retried, never forwarded as an answer.
        let canned = BridgeError::ModelFailed("stock failure line".into());
        assert_eq!(retry_after(&canned, 0, &[], 1, 1), Retry::Again);
        assert_eq!(retry_after(&canned, 0, &[], 1, 3), Retry::Stop);
        assert_eq!(cooldown_for(&canned, 0), 0, "must stay retryable");
        assert_eq!(canned.http_status(), 502);
    }

    #[tokio::test]
    async fn saturated_task_waits_for_its_account_without_dispatch_or_rotation() {
        let pool = Pool::new(Backend::Web, "test".into(), vec!["a".into(), "b".into()]);
        let slot = &pool.slots[1];
        let profile = serde_json::from_value(json!({
            "account":"test","profile":"test","proxy":"test","pid":1,"started":"test"
        })).unwrap();
        *slot.client.write().await = Some(Arc::new(Client::Profile(profile)));
        let acquire = || pool.acquire(None, &[0], Some("gemini-task-neon"));
        let mut leases = Vec::new();
        for _ in 0..max_inflight() {
            leases.push(acquire().await.unwrap());
        }
        let next = acquire();
        tokio::pin!(next);
        let short = std::time::Duration::from_millis(50);
        assert!(tokio::time::timeout(short, &mut next).await.is_err());
        drop(leases.pop());
        let lease = tokio::time::timeout(
            std::time::Duration::from_millis(task_dispatch_pacing_ms() + 200),
            next,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(lease.idx, 1);
        assert_eq!(slot.inflight.load(Ordering::Relaxed), max_inflight());
        drop(lease);
        slot.cooldown_until.store(crate::account::now_unix() + 1, Ordering::Relaxed);
        let resumed = tokio::time::timeout(std::time::Duration::from_secs(3), acquire()).await.unwrap().unwrap();
        assert_eq!(resumed.idx, 1);
        drop(resumed);
        slot.cooldown_until.store(crate::account::now_unix() + 600, Ordering::Relaxed);
        assert!(matches!(tokio::time::timeout(short, acquire()).await, Ok(Err(BridgeError::Quota(_)))));
    }

    #[test]
    fn selection_never_binds_a_conversation_by_itself() {
        // Regression: `acquire` used to record affinity before the turn ran, so a
        // first attempt that hit 429 pinned the conversation to the throttled
        // account and every retry/follow-up failed with `Pinned`.
        let pool = Pool::new(
            Backend::Web,
            "test".into(),
            vec!["a@example.com".into(), "b@example.com".into()],
        );
        let fp = Some(0xFEED_u64);
        assert_eq!(pool.pick(fp, &[], None), Pick::Serve(0));
        assert_eq!(
            pool.affinity_slot(fp),
            None,
            "selecting an account must not bind the conversation"
        );
        // Only the success path binds it, and then it wins over the idle account.
        pool.note_affinity(fp, 0);
        assert_eq!(pool.affinity_slot(fp), Some(0));
        assert_eq!(pool.pick(fp, &[], None), Pick::Serve(0));

        // Owner parked: transparent failover moves to healthy sibling #1
        // (and when both are parked, returns Cooling).
        let now = crate::account::now_unix();
        pool.slots[0]
            .cooldown_until
            .store(now + 600, Ordering::Relaxed);
        assert_eq!(
            pool.pick(fp, &[], None),
            Pick::Serve(1),
            "cooling owner must fail over to healthy sibling"
        );
        pool.slots[1]
            .cooldown_until
            .store(now + 45, Ordering::Relaxed);
        match pool.pick(fp, &[], None) {
            Pick::Cooling(wait) => assert!((40..=45).contains(&wait), "wait {wait}"),
            other => panic!("both cooling must return Cooling, got {other:?}"),
        }
        let health = pool.health_snapshot(now, None)[0];
        assert!(pinned_reason(health, 600).contains("cooling down for 600s"));
    }

    #[tokio::test]
    async fn model_quota_refusal_cools_only_that_model_on_the_account() {
        let pool = Pool::new(
            Backend::Web,
            "test".into(),
            vec!["a@example.com".into(), "b@example.com".into()],
        );
        let now = crate::account::now_unix();
        let key = cooldown_model_key("gemini-4-neon-high");
        assert_eq!(key, "gemini-neon");
        assert_eq!(cooldown_model_key("gemini-4-carbon"), "gemini-carbon");
        assert_eq!(cooldown_model_key("gemini-hydrogen"), "gemini-4-hydrogen");
        // Failure on slot 0 for Neon parks only Neon there, not the account.
        pool.slots[0].model_cooldowns.lock().unwrap().insert(
            cooldown_model_key("gemini-neon"),
            now + MODEL_QUOTA_COOLDOWN_SECS,
        );
        assert!(!pool.slots[0].usable_for(now, Some(&key)));
        assert!(pool.slots[0].usable_for(now, Some("gemini-carbon")));
        assert!(pool.slots[0].usable_for(now, None));
        assert_eq!(pool.slots[0].cooldown_until.load(Ordering::Relaxed), 0);
        // Another model on the same account is still picked for a new chat.
        let snapshot = pool.health_snapshot(now, Some("gemini-carbon"));
        assert!(snapshot[0].usable);
        let health = pool.health().await;
        assert!(
            health["accounts"][0]["model_cooldowns"]["gemini-neon"]
                .as_i64()
                .unwrap()
                > 0
        );
        assert!(health["metrics"]["model_quota_cooldowns"]
            .as_u64()
            .is_some());
        // And releasing a usage-limit error stores the model key, not the account.
        let err = BridgeError::Quota(
            "Gemini web: usage limit exceeded for this model (code 1037)".into(),
        );
        pool.release_with_models(1, Some(&err), &[cooldown_model_key("gemini-carbon")]);
        assert!(pool.slots[1]
            .model_cooldowns
            .lock()
            .unwrap()
            .contains_key("gemini-carbon"));
        assert_eq!(pool.slots[1].cooldown_until.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn pinned_reason_names_the_real_cause() {
        let mut slot = health(false, 0);
        assert_eq!(pinned_reason(slot, 42), "is cooling down for 42s");
        slot.needs_reauth = true;
        assert_eq!(pinned_reason(slot, 42), "needs re-authorization");
        let busy = SlotHealth {
            usable: true,
            needs_reauth: false,
            cooldown_until: 0,
            inflight: MAX_INFLIGHT_PER_ACCOUNT,
            five_hour_remaining: None,
        };
        assert!(pinned_reason(busy, 0).contains("concurrency cap"));
    }

    #[test]
    fn soft_retry_rotates_two_healthy_accounts_and_never_reenters_hard_excluded() {
        let now = 1_000;
        // Two healthy accounts: soft failure on 0 -> moves to 1; soft failure on
        // 1 -> wraps back to 0 instead of excluding both and failing with Cooling.
        let both_healthy = [health(true, 0), health(true, 0)];
        let hard: Vec<usize> = Vec::new();
        let mut soft: Vec<usize> = Vec::new();
        next_soft_retry_excludes(&both_healthy, 0, &hard, &mut soft);
        assert_eq!(soft, vec![0]);
        assert_eq!(
            pick_slot(&both_healthy, None, &soft, 1, now),
            Pick::Serve(1)
        );
        next_soft_retry_excludes(&both_healthy, 1, &hard, &mut soft);
        assert!(
            soft.is_empty(),
            "must wrap when every healthy account was soft-tried"
        );
        assert_eq!(
            pick_slot(&both_healthy, None, &soft, 0, now),
            Pick::Serve(0)
        );

        // Account 0 failed with 429 (hard_excluded), account 1 had a SilentTurn:
        // soft_excluded clears, but hard_excluded MUST remain so account 0 is
        // never re-entered even if its short cooldown already expired.
        let hard = vec![0];
        let mut soft = Vec::new();
        next_soft_retry_excludes(&both_healthy, 1, &hard, &mut soft);
        assert!(soft.is_empty());
        assert_eq!(
            pick_slot(&both_healthy, None, &hard, 0, now),
            Pick::Serve(1),
            "429 account must stay excluded across soft retries"
        );
    }

    #[tokio::test]
    async fn sse_stream_error_emits_single_terminal_error_chunk_before_done() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        tx.send(StreamItem::Err(BridgeError::Upstream(
            "webchannel stream ended before completion after 6 chars of text".into(),
        )))
        .unwrap();
        drop(tx);

        let (btx, mut brx) = tokio::sync::mpsc::unbounded_channel();
        let cancel = AtomicBool::new(false);
        let failure = forward_web_stream(
            &btx,
            "chatcmpl-test",
            "gemini-4-neon",
            1_700_000_000,
            &mut rx,
            &cancel,
            StreamItem::Text("partial".into()),
            true,
        )
        .await;
        drop(btx);
        assert!(matches!(failure, Some(BridgeError::Upstream(_))));

        let mut events = Vec::new();
        while let Some(Ok(bytes)) = brx.recv().await {
            events.push(String::from_utf8(bytes.to_vec()).unwrap());
        }
        assert_eq!(
            events.len(),
            3,
            "expected text delta + single error terminal chunk + [DONE], got: {events:?}"
        );
        let delta: Value =
            serde_json::from_str(events[0].trim().strip_prefix("data: ").unwrap()).unwrap();
        assert_eq!(delta["choices"][0]["delta"]["content"], "partial");
        assert_eq!(delta["choices"][0]["finish_reason"], Value::Null);

        let err_chunk: Value =
            serde_json::from_str(events[1].trim().strip_prefix("data: ").unwrap()).unwrap();
        assert_eq!(err_chunk["choices"][0]["finish_reason"], "error");
        assert!(err_chunk["error"]["message"]
            .as_str()
            .unwrap()
            .contains("ended before completion"));
        assert_eq!(events[2], "data: [DONE]\n\n");
    }

    #[tokio::test]
    async fn health_endpoint_masks_account_emails() {
        let pool = Pool::new(
            Backend::Web,
            "test".into(),
            vec!["secret.user@gmail.com".into()],
        );
        let health = pool.health().await;
        let rendered = serde_json::to_string(&health).unwrap();
        assert!(
            !rendered.contains("secret.user"),
            "health endpoint must never expose raw account emails: {rendered}"
        );
        assert_eq!(health["accounts"][0]["email"], "s***@gmail.com");
    }

    #[tokio::test]
    async fn sse_stream_emits_reasoning_text_tool_calls_and_usage_per_openai_spec() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        tx.send(StreamItem::Text("Checking files.".into())).unwrap();
        tx.send(StreamItem::ToolCalls(vec![
            ToolCall {
                id: "call_1".into(),
                name: "read".into(),
                arguments: r#"{"path":"a.rs"}"#.into(),
                thought_signature: None,
            },
            ToolCall {
                id: "call_2".into(),
                name: "bash".into(),
                arguments: r#"{"command":"ls"}"#.into(),
                thought_signature: None,
            },
        ]))
        .unwrap();
        tx.send(StreamItem::Done {
            finish_reason: "stop".into(),
            usage: crate::protocol::Usage {
                prompt_tokens: 120,
                completion_tokens: 30,
                total_tokens: 150,
                cached_tokens: None,
                reasoning_tokens: Some(15),
            },
        })
        .unwrap();
        drop(tx);

        let (btx, mut brx) = tokio::sync::mpsc::unbounded_channel();
        let cancel = AtomicBool::new(false);
        let failure = forward_web_stream(
            &btx,
            "chatcmpl-tools",
            "gemini-4-neon",
            1_700_000_000,
            &mut rx,
            &cancel,
            StreamItem::Reasoning("Thinking...".into()),
            true,
        )
        .await;
        drop(btx);
        assert!(failure.is_none());

        let mut events = Vec::new();
        while let Some(Ok(bytes)) = brx.recv().await {
            events.push(String::from_utf8(bytes.to_vec()).unwrap());
        }
        // Expected: reasoning, text, tool#0, tool#1, finish(tool_calls), usage(choices:[]), [DONE]
        assert_eq!(events.len(), 7, "events: {events:?}");
        let j = |idx: usize| -> Value {
            serde_json::from_str(events[idx].trim().strip_prefix("data: ").unwrap()).unwrap()
        };
        assert_eq!(
            j(0)["choices"][0]["delta"]["reasoning_content"],
            "Thinking..."
        );
        assert_eq!(j(1)["choices"][0]["delta"]["content"], "Checking files.");
        assert_eq!(j(2)["choices"][0]["delta"]["tool_calls"][0]["index"], 0);
        assert_eq!(
            j(2)["choices"][0]["delta"]["tool_calls"][0]["function"]["name"],
            "read"
        );
        assert_eq!(j(3)["choices"][0]["delta"]["tool_calls"][0]["index"], 1);
        assert_eq!(
            j(3)["choices"][0]["delta"]["tool_calls"][0]["function"]["name"],
            "bash"
        );
        assert_eq!(j(4)["choices"][0]["finish_reason"], "tool_calls");
        assert_eq!(j(5)["choices"], json!([]));
        assert_eq!(j(5)["usage"]["prompt_tokens"], 120);
        assert_eq!(j(5)["usage"]["completion_tokens"], 30);
        assert_eq!(j(5)["usage"]["total_tokens"], 150);
        assert_eq!(
            j(5)["usage"]["completion_tokens_details"]["reasoning_tokens"],
            15
        );
        assert_eq!(events[6], "data: [DONE]\n\n");
    }

    #[tokio::test]
    async fn sse_stream_omits_usage_chunk_when_include_usage_is_false() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        tx.send(StreamItem::Done {
            finish_reason: "stop".into(),
            usage: crate::protocol::Usage {
                prompt_tokens: 10,
                completion_tokens: 5,
                total_tokens: 15,
                cached_tokens: None,
                reasoning_tokens: None,
            },
        })
        .unwrap();
        drop(tx);

        let (btx, mut brx) = tokio::sync::mpsc::unbounded_channel();
        let cancel = AtomicBool::new(false);
        let failure = forward_web_stream(
            &btx,
            "chatcmpl-nousage",
            "gemini-4-neon",
            1_700_000_000,
            &mut rx,
            &cancel,
            StreamItem::Text("hi".into()),
            false,
        )
        .await;
        drop(btx);
        assert!(failure.is_none());

        let mut events = Vec::new();
        while let Some(Ok(bytes)) = brx.recv().await {
            events.push(String::from_utf8(bytes.to_vec()).unwrap());
        }
        assert_eq!(events.len(), 3, "text + finish + [DONE], no usage chunk");
        assert_eq!(events[2], "data: [DONE]\n\n");
    }

    #[tokio::test]
    async fn client_disconnect_sets_cancel_and_does_not_pollute_slot_health() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let (btx, brx) = tokio::sync::mpsc::unbounded_channel();
        let cancel = Arc::new(AtomicBool::new(false));
        // Drop the HTTP consumer right away (simulating Ctrl+C).
        drop(brx);

        let failure = forward_web_stream(
            &btx,
            "chatcmpl-cancel",
            "gemini-4-neon",
            1_700_000_000,
            &mut rx,
            &cancel,
            StreamItem::Text("hi".into()),
            true,
        )
        .await;
        drop(tx);
        assert!(
            cancel.load(Ordering::SeqCst),
            "cancel flag must be set on client drop"
        );
        assert!(
            failure.is_none(),
            "client cancel must not be treated as upstream failure"
        );

        let pool = Pool::new(Backend::Web, "test".into(), vec!["a@example.com".into()]);
        pool.slots[0].inflight.fetch_add(1, Ordering::Relaxed);
        pool.release_with_models(0, Some(&BridgeError::Cancelled), &[]);
        assert_eq!(pool.slots[0].inflight.load(Ordering::Relaxed), 0);
        assert!(pool.slots[0].last_error.lock().unwrap().is_none());
        assert_eq!(pool.slots[0].cooldown_until.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn chat_request_accepts_extra_openai_fields_and_defaults_parallel_tools_true() {
        let raw = json!({
            "model": "gemini-4-neon",
            "messages": [
                {"role": "developer", "content": "Be brief."},
                {"role": "user", "content": [{"type": "text", "text": "hi"}]}
            ],
            "stream": true,
            "stream_options": {"include_usage": true},
            "reasoning_effort": "medium",
            "user": "u-123",
            "seed": 42,
            "frequency_penalty": 0.1,
            "presence_penalty": 0.2,
            "logprobs": false,
            "store": false,
            "metadata": {"session": "abc"}
        });
        let parsed: ChatRequest = serde_json::from_value(raw).unwrap();
        assert!(parsed.parallel_tool_calls);
        assert!(parsed.stream_options.unwrap().include_usage);
        assert_eq!(parsed.reasoning_effort.as_deref(), Some("medium"));
        let (sys, msgs) = parse_messages(&parsed.messages, Backend::Web).unwrap();
        assert_eq!(sys, "Be brief.");
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].text(), "hi");
    }

    #[test]
    fn web_backend_rejects_image_url_with_clear_error_instead_of_silently_dropping() {
        let msgs = vec![ChatMessage {
            role: "user".into(),
            content: Some(json!([
                {"type": "text", "text": "describe this"},
                {"type": "image_url", "image_url": {"url": "data:image/png;base64,iVBOR"}}
            ])),
            name: None,
            tool_calls: None,
            tool_call_id: None,
        }];
        let err = parse_messages(&msgs, Backend::Web).unwrap_err();
        assert!(err.contains("image_url"), "got: {err}");
    }

    #[test]
    fn task_prior_history_seeds_only_turns_before_last_user() {
        use crate::protocol::{Message, Part};
        let msg = |role: &str, text: &str| Message {
            role: role.into(),
            parts: vec![Part {
                text: text.into(),
                ..Default::default()
            }],
        };
        assert!(format_task_prior_history(&[msg("user", "only")]).is_none());
        let hist = format_task_prior_history(&[
            msg("user", "first Q"),
            msg("assistant", "first A"),
            msg("user", "second Q"),
        ])
        .unwrap();
        assert!(hist.contains("User: first Q"));
        assert!(hist.contains("Assistant: first A"));
        assert!(!hist.contains("second Q"));
    }
}
