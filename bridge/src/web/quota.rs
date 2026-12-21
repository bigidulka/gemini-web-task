//! Live Gemini Web Ultra (20x) quota reader (`assistant.lamda.GetUsageInfo`).
//!
//! Fetches real-time 5-hour (`GXU_FIVE_HOURLY`) and 7-day (`GXU_WEEKLY`) usage
//! windows directly from `gemini.google.com` using the account's existing
//! `OAuthMultilogin` cookies — no browser, no OAuth flow, no WAA/BotGuard, and
//! no XSRF token required.
//!
//! Primary path: GraphQL persisted query `UsagePageQuery` on
//! `/_/BardChatUi/graphql/schemas/GEMINI_WEB_GRAPHQL/executeQuery`.
//! Self-healing fallback: if Google rotates the persisted query signature on a
//! frontend deploy, we fetch `/usage?hl=en`, read the identical SSR-preloaded
//! `getUsageInfo` payload from `<script type="application/json" data-bg3-relay-preload>`,
//! and update the cached `UsagePageQuery` signature from `UsagePageSurface-*.js`.

use crate::protocol::{BridgeError, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::{Arc, Mutex};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use tracing::{debug, info, warn};

const EXECUTE_QUERY_URL: &str =
    "https://gemini.google.com/_/BardChatUi/graphql/schemas/GEMINI_WEB_GRAPHQL/executeQuery";
const USAGE_PAGE_URL: &str = "https://gemini.google.com/usage?hl=en";
const DEFAULT_USAGE_QUERY_SIG: &str = "2/5lDNmBrHIZkSoin7wYb4bP/STTnKMgWgTsrorauoKeg=";
const USAGE_QUERY_VARS: &str =
    r#"{"includeUsageLimits":true,"g1Request":{},"workspaceRequest":{}}"#;
const REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);

pub const USAGE_QUERY_VARS_JSON: &str = USAGE_QUERY_VARS;

/// How long a fetched quota snapshot is served from memory before refreshing.
pub const QUOTA_CACHE_TTL_SECS: i64 = 90;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct QuotaWindow {
    pub pool_type: String,
    /// Usage percentage on the standard 0.0..=100.0 scale (converted from
    /// Google's 0.0..=1.0 `percentageUsed`).
    pub used_percent: f64,
    pub remaining_credits: Option<i64>,
    pub resets_at: Option<String>,
    pub resets_at_unix: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AccountQuota {
    pub tier: Option<String>,
    pub use_overage_ai_credits: bool,
    pub rejection_reason: Option<String>,
    pub five_hour: Option<QuotaWindow>,
    pub weekly: Option<QuotaWindow>,
    pub overage: Option<QuotaWindow>,
    pub fetched_at: i64,
}

impl AccountQuota {
    /// Remaining credits on the 5-hour window, used for proactive pool
    /// balancing across healthy accounts.
    pub fn five_hour_remaining(&self) -> Option<i64> {
        self.five_hour.as_ref().and_then(|w| w.remaining_credits)
    }

    /// True if any primary Gemini Web window is exhausted (>= 100% or <= 0
    /// credits) and overage AI credits are not enabled.
    pub fn is_exhausted(&self) -> bool {
        if self.use_overage_ai_credits {
            return false;
        }
        [self.five_hour.as_ref(), self.weekly.as_ref()]
            .into_iter()
            .flatten()
            .any(window_exhausted)
    }

    /// Exact Unix timestamp when an exhausted account will next recover.
    ///
    /// * If both 5h and 7d windows are exhausted, recovery requires **both** to
    ///   reset -> `max(five_hour.resets_at_unix, weekly.resets_at_unix)`.
    /// * If only one window is exhausted, returns that window's reset time.
    /// * If neither reports exhausted yet (e.g., race right after a `1037`),
    ///   returns `None` so the caller keeps its conservative fallback cooldown.
    pub fn exhausted_until_unix(&self, now: i64) -> Option<i64> {
        if self.use_overage_ai_credits {
            return None;
        }
        let mut latest: Option<i64> = None;
        for w in [self.five_hour.as_ref(), self.weekly.as_ref()]
            .into_iter()
            .flatten()
        {
            if window_exhausted(w) {
                if let Some(ts) = w.resets_at_unix.filter(|&t| t > now) {
                    latest = Some(latest.map_or(ts, |cur| cur.max(ts)));
                }
            }
        }
        latest
    }
}

fn window_exhausted(w: &QuotaWindow) -> bool {
    w.used_percent >= 100.0 || matches!(w.remaining_credits, Some(c) if c <= 0)
}

/// Shared persisted-query signature holder so all accounts benefit if one
/// account discovers a rotated `UsagePageQuery` signature from `/usage`.
#[derive(Clone)]
pub struct SignatureCache {
    sig: Arc<Mutex<String>>,
}

impl Default for SignatureCache {
    fn default() -> Self {
        Self {
            sig: Arc::new(Mutex::new(DEFAULT_USAGE_QUERY_SIG.to_owned())),
        }
    }
}

impl SignatureCache {
    pub fn get(&self) -> String {
        self.sig.lock().unwrap().clone()
    }

    pub fn set(&self, next: String) {
        if !next.is_empty() {
            *self.sig.lock().unwrap() = next;
        }
    }
}

/// Fetch live quota for one signed-in Gemini Web session.
///
/// Tries the fast single-GET persisted GraphQL query first; on any non-200 or
/// parse/schema error, falls back to SSR `GET /usage?hl=en` and refreshes the
/// cached persisted query signature from `UsagePageSurface-*.js`.
pub async fn fetch_usage_info(
    client: &reqwest::Client,
    cookie_header: &str,
    sig_cache: &SignatureCache,
) -> Result<AccountQuota> {
    let now = crate::account::now_unix();
    let sig = sig_cache.get();
    match fetch_via_graphql(client, cookie_header, &sig, now).await {
        Ok(q) => Ok(q),
        Err(first_err) => {
            // Do not hammer `/usage` on auth errors — let the pool refresh cookies.
            if matches!(first_err, BridgeError::Auth(_)) {
                return Err(first_err);
            }
            warn!(error = %first_err, "UsagePageQuery failed; falling back to /usage SSR preload");
            fetch_via_usage_page(client, cookie_header, sig_cache, now).await
        }
    }
}

async fn fetch_via_graphql(
    client: &reqwest::Client,
    cookie_header: &str,
    signature: &str,
    now: i64,
) -> Result<AccountQuota> {
    let resp = client
        .get(EXECUTE_QUERY_URL)
        .timeout(REQUEST_TIMEOUT)
        .header("Cookie", cookie_header)
        .header("Accept", "application/json")
        .header("Accept-Language", "en-US,en;q=0.9")
        .header("Referer", USAGE_PAGE_URL)
        .query(&[
            ("query_signature", signature),
            ("variables", USAGE_QUERY_VARS),
        ])
        .send()
        .await
        .map_err(|e| BridgeError::Upstream(format!("getUsageInfo: {e}")))?;

    let status = resp.status();
    if status.as_u16() == 401 || status.as_u16() == 403 {
        return Err(BridgeError::Auth(format!("getUsageInfo HTTP {status}")));
    }
    if status.is_redirection() {
        return Err(BridgeError::Auth(format!(
            "getUsageInfo redirected (HTTP {status})"
        )));
    }
    let body = resp
        .text()
        .await
        .map_err(|e| BridgeError::Upstream(format!("getUsageInfo read: {e}")))?;
    if !status.is_success() {
        return Err(BridgeError::Upstream(format!("getUsageInfo HTTP {status}")));
    }
    parse_graphql_response(&body, now)
}

async fn fetch_via_usage_page(
    client: &reqwest::Client,
    cookie_header: &str,
    sig_cache: &SignatureCache,
    now: i64,
) -> Result<AccountQuota> {
    let resp = client
        .get(USAGE_PAGE_URL)
        .timeout(REQUEST_TIMEOUT)
        .header("Cookie", cookie_header)
        .header("Accept", "text/html,application/xhtml+xml")
        .header("Accept-Language", "en-US,en;q=0.9")
        .send()
        .await
        .map_err(|e| BridgeError::Upstream(format!("GET /usage: {e}")))?;

    let status = resp.status();
    if status.as_u16() == 401 || status.as_u16() == 403 || status.is_redirection() {
        return Err(BridgeError::Auth(format!(
            "GET /usage auth required (HTTP {status})"
        )));
    }
    let html = resp
        .text()
        .await
        .map_err(|e| BridgeError::Upstream(format!("GET /usage read: {e}")))?;
    if !status.is_success() {
        return Err(BridgeError::Upstream(format!("GET /usage HTTP {status}")));
    }

    // Best-effort signature refresh from the linked UsagePageSurface bundle so
    // subsequent calls go back to the lightweight GraphQL endpoint.
    if let Some(asset_url) = extract_usage_surface_js_url(&html) {
        if let Ok(js_resp) = client.get(&asset_url).timeout(REQUEST_TIMEOUT).send().await {
            if js_resp.status().is_success() {
                if let Ok(js) = js_resp.text().await {
                    if let Some(new_sig) = extract_usage_query_signature(&js) {
                        info!("refreshed Gemini UsagePageQuery signature from bundle");
                        sig_cache.set(new_sig);
                    }
                }
            }
        }
    }

    parse_usage_html_preload(&html, now)
}

/// Parse the JSON returned by `GEMINI_WEB_GRAPHQL/executeQuery` (`UsagePageQuery`).
pub fn parse_graphql_response(raw: &str, now: i64) -> Result<AccountQuota> {
    let clean = strip_xssi(raw);
    let root: Value = serde_json::from_str(clean)
        .map_err(|e| BridgeError::Upstream(format!("getUsageInfo invalid JSON: {e}")))?;
    // Response is a 1-element array `[{"data": {"viewer": ...}}]` (or plain object).
    let entry = if let Some(arr) = root.as_array() {
        arr.first()
            .ok_or_else(|| BridgeError::Upstream("getUsageInfo empty array".into()))?
    } else {
        &root
    };
    if let Some(errs) = entry.get("errors").and_then(Value::as_array) {
        if !errs.is_empty() && entry.get("data").is_none_or(Value::is_null) {
            let msg = errs[0]
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("GraphQL error");
            return Err(BridgeError::Upstream(format!("getUsageInfo: {msg}")));
        }
    }
    let viewer = entry
        .get("data")
        .and_then(|d| d.get("viewer"))
        .ok_or_else(|| BridgeError::Upstream("getUsageInfo missing data.viewer".into()))?;
    parse_viewer_value(viewer, now)
}

/// Parse `getUsageInfo` embedded in `<script type="application/json" data-bg3-relay-preload>`
/// inside `GET https://gemini.google.com/usage?hl=en`.
pub fn parse_usage_html_preload(html: &str, now: i64) -> Result<AccountQuota> {
    let mut pos = 0;
    while let Some(tag_rel) = html[pos..].find("data-bg3-relay-preload") {
        let tag_start = pos + tag_rel;
        let Some(gt_rel) = html[tag_start..].find('>') else {
            break;
        };
        let content_start = tag_start + gt_rel + 1;
        let Some(end_rel) = html[content_start..].find("</script>") else {
            break;
        };
        let json_str = html[content_start..content_start + end_rel].trim();
        pos = content_start + end_rel + 9;
        if let Ok(val) = serde_json::from_str::<Value>(json_str) {
            if let Some(viewer) = find_viewer_with_usage(&val) {
                if let Ok(parsed) = parse_viewer_value(viewer, now) {
                    return Ok(parsed);
                }
            }
        }
    }
    Err(BridgeError::Upstream(
        "GET /usage did not contain preloaded getUsageInfo".into(),
    ))
}

fn find_viewer_with_usage(val: &Value) -> Option<&Value> {
    match val {
        Value::Object(map) => {
            if map.contains_key("getUsageInfo") {
                return Some(val);
            }
            if let Some(v) = map.get("viewer") {
                if find_key_recursive(v, "getUsageInfo").is_some() {
                    return Some(v);
                }
            }
            for child in map.values() {
                if let Some(found) = find_viewer_with_usage(child) {
                    return Some(found);
                }
            }
            None
        }
        Value::Array(arr) => arr.iter().find_map(find_viewer_with_usage),
        _ => None,
    }
}

fn find_key_recursive<'a>(val: &'a Value, key: &str) -> Option<&'a Value> {
    match val {
        Value::Object(map) => {
            if let Some(v) = map.get(key) {
                return Some(v);
            }
            for child in map.values() {
                if let Some(found) = find_key_recursive(child, key) {
                    return Some(found);
                }
            }
            None
        }
        Value::Array(arr) => arr.iter().find_map(|c| find_key_recursive(c, key)),
        _ => None,
    }
}

fn parse_viewer_value(viewer: &Value, now: i64) -> Result<AccountQuota> {
    let rejection_reason = viewer
        .get("status")
        .and_then(|s| s.get("rejectionReason"))
        .and_then(Value::as_str)
        .map(str::to_owned);

    let info = find_key_recursive(viewer, "getUsageInfo").ok_or_else(|| {
        BridgeError::Upstream("getUsageInfo field not present in response".into())
    })?;

    let tier = info
        .get("subscriptionTier")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let use_overage_ai_credits = info
        .get("useOverageAiCredits")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let mut five_hour = None;
    let mut weekly = None;
    let mut overage = None;

    if let Some(pools) = info.get("pools").and_then(Value::as_array) {
        for pool in pools {
            let Some(pool_type) = pool.get("poolType").and_then(Value::as_str) else {
                continue;
            };
            let raw_pct = pool
                .get("percentageUsed")
                .and_then(Value::as_f64)
                .unwrap_or(0.0);
            // Google returns 0.0..=1.0 fractions; round to 4 decimals in 0..100%.
            let used_percent = ((raw_pct * 100.0).clamp(0.0, 100.0) * 10_000.0).round() / 10_000.0;
            let remaining_credits = parse_i64_field(pool.get("remainingCredits"));
            let resets_at = pool
                .get("gxu")
                .and_then(|g| g.get("windowRefreshesAt"))
                .and_then(Value::as_str)
                .or_else(|| pool.get("windowRefreshesAt").and_then(Value::as_str))
                .map(str::to_owned);
            let resets_at_unix = resets_at.as_deref().and_then(parse_rfc3339_unix);
            let win = QuotaWindow {
                pool_type: pool_type.to_owned(),
                used_percent,
                remaining_credits,
                resets_at,
                resets_at_unix,
            };
            match pool_type {
                "GXU_FIVE_HOURLY" => five_hour = Some(win),
                "GXU_WEEKLY" => weekly = Some(win),
                "OVERAGE_CREDITS" => overage = Some(win),
                other => {
                    debug!(pool_type = other, "ignoring unknown Gemini quota pool");
                }
            }
        }
    }

    Ok(AccountQuota {
        tier,
        use_overage_ai_credits,
        rejection_reason,
        five_hour,
        weekly,
        overage,
        fetched_at: now,
    })
}

fn strip_xssi(raw: &str) -> &str {
    let s = raw.trim_start();
    if let Some(rest) = s.strip_prefix(")]}'") {
        rest.trim_start()
    } else {
        s
    }
}

fn parse_i64_field(v: Option<&Value>) -> Option<i64> {
    match v? {
        Value::Number(n) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
        Value::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

fn parse_rfc3339_unix(s: &str) -> Option<i64> {
    OffsetDateTime::parse(s.trim(), &Rfc3339)
        .ok()
        .map(|dt| dt.unix_timestamp())
}

/// Extract the `UsagePageSurface-<hash>.js` URL from `/usage` HTML.
pub fn extract_usage_surface_js_url(html: &str) -> Option<String> {
    let needle = "UsagePageSurface-";
    let idx = html.find(needle)?;
    let prefix = &html[..idx];
    let start = prefix.rfind(['"', '\''])? + 1;
    let suffix = &html[idx..];
    let end = suffix.find(".js")? + 3;
    let url = &html[start..idx + end];
    if url.starts_with("https://") {
        Some(url.to_owned())
    } else {
        None
    }
}

/// Extract the persisted query `id` for `UsagePageQuery` from `UsagePageSurface-*.js`.
pub fn extract_usage_query_signature(js: &str) -> Option<String> {
    // Matches patterns like: id:`2/5lDN...=`,metadata:{},name:`UsagePageQuery`
    // or with single/double quotes.
    for marker in [
        "name:`UsagePageQuery`",
        "name:\"UsagePageQuery\"",
        "name:'UsagePageQuery'",
    ] {
        let Some(pos) = js.find(marker) else {
            continue;
        };
        let window_start = pos.saturating_sub(160);
        let window = &js[window_start..pos];
        let Some(id_pos) = window.rfind("id:") else {
            continue;
        };
        let after = window[id_pos + 3..].trim_start();
        let quote = after.chars().next()?;
        if !matches!(quote, '`' | '"' | '\'') {
            continue;
        }
        let rest = &after[quote.len_utf8()..];
        let end = rest.find(quote)?;
        let sig = &rest[..end];
        if !sig.is_empty() && sig.len() < 128 {
            return Some(sig.to_owned());
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE_GQL: &str = r#"[{"data":{"viewer":{"status":{"featureGates":{"canSeeUsageLimits":true,"canUseTier2Quota":true},"accountAttributes":{"isTier2ConsumerAccount":true},"rejectionReason":null},"if_can_see_usage_limits":{"rpcs":{"getUsageInfo":{"subscriptionTier":"TIER2","pools":[{"poolType":"GXU_FIVE_HOURLY","percentageUsed":0.02,"remainingCredits":"46972","gxu":{"windowRefreshesAt":"2026-12-13T10:44:30.655582Z"}},{"poolType":"GXU_WEEKLY","percentageUsed":0.00642576,"remainingCredits":"961461","gxu":{"windowRefreshesAt":"2026-12-18T19:44:30.655655Z"}}],"useOverageAiCredits":false,"advancedSettings":null}}}}}}]"#;

    #[test]
    fn parses_live_graphql_usage_response() {
        let q = parse_graphql_response(SAMPLE_GQL, 1_797_150_000).unwrap();
        assert_eq!(q.tier.as_deref(), Some("TIER2"));
        assert!(!q.use_overage_ai_credits);
        assert!(!q.is_exhausted());

        let h5 = q.five_hour.as_ref().unwrap();
        assert_eq!(h5.used_percent, 2.0);
        assert_eq!(h5.remaining_credits, Some(46_972));
        assert_eq!(h5.resets_at.as_deref(), Some("2026-12-13T10:44:30.655582Z"));
        assert!(h5.resets_at_unix.unwrap() > 1_790_000_000);

        let wk = q.weekly.as_ref().unwrap();
        assert!((wk.used_percent - 0.6426).abs() < 1e-4);
        assert_eq!(wk.remaining_credits, Some(961_461));
        assert!(wk.resets_at_unix.unwrap() > h5.resets_at_unix.unwrap());
    }

    #[test]
    fn parses_xssi_prefixed_and_ssr_preload_html() {
        let with_xssi = format!(")]}}'\n{SAMPLE_GQL}");
        assert!(parse_graphql_response(&with_xssi, 100).is_ok());

        let html = format!(
            r#"<html><head><link rel="modulepreload" href="https://www.gstatic.com/bg3/boq-bard-web/islands/assets/UsagePageSurface-BZHkYmOD.js"></head><body><script type="application/json" data-bg3-relay-preload>{{"queries":[{{"response":{SAMPLE_GQL}}}]}}</script></body></html>"#
        );
        let q = parse_usage_html_preload(&html, 100).unwrap();
        assert_eq!(q.five_hour_remaining(), Some(46_972));
        assert_eq!(
            extract_usage_surface_js_url(&html).as_deref(),
            Some("https://www.gstatic.com/bg3/boq-bard-web/islands/assets/UsagePageSurface-BZHkYmOD.js")
        );
    }

    #[test]
    fn extracts_rotated_signature_from_bundle() {
        let js = r#"const a={id:`2/ABCdef123456+789/xyz=`,metadata:{},name:`UsagePageQuery`,operationKind:`query`};"#;
        assert_eq!(
            extract_usage_query_signature(js).as_deref(),
            Some("2/ABCdef123456+789/xyz=")
        );
    }

    #[test]
    fn exhausted_until_picks_reset_of_spent_window() {
        let now = 1_797_150_000;
        let q = AccountQuota {
            tier: Some("TIER2".into()),
            use_overage_ai_credits: false,
            rejection_reason: None,
            five_hour: Some(QuotaWindow {
                pool_type: "GXU_FIVE_HOURLY".into(),
                used_percent: 100.0,
                remaining_credits: Some(0),
                resets_at: Some("2026-12-13T12:00:00Z".into()),
                resets_at_unix: Some(now + 7_200),
            }),
            weekly: Some(QuotaWindow {
                pool_type: "GXU_WEEKLY".into(),
                used_percent: 12.0,
                remaining_credits: Some(850_000),
                resets_at: Some("2026-12-18T12:00:00Z".into()),
                resets_at_unix: Some(now + 400_000),
            }),
            overage: None,
            fetched_at: now,
        };
        assert!(q.is_exhausted());
        assert_eq!(q.exhausted_until_unix(now), Some(now + 7_200));

        // When overage AI credits are enabled, hitting 100% GXU does not block.
        let mut with_overage = q.clone();
        with_overage.use_overage_ai_credits = true;
        assert!(!with_overage.is_exhausted());
        assert_eq!(with_overage.exhausted_until_unix(now), None);
    }
}
