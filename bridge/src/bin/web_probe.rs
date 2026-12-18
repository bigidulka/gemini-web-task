//! Probe: can the OAuthMultilogin (non-DBSC) session the AI Studio bridge mints
//! be lifted to a signed-in Gemini-web session by following the ServiceLogin
//! redirect and absorbing Set-Cookie (which mints __Secure-1PSIDTS)?
//! Prints only presence/length of tokens, never their values.

use bridge::account::{firefox_user_agent, AccountStore, Session};
use gemini_unified_bridge as bridge;
use std::time::Duration;

/// Manual redirect-follow using the bridge's own cookie logic, absorbing every
/// Set-Cookie into `session`. Returns (final_status, final_url, snlm0e, has_1psidts, body_len).
fn bootstrap_follow(session: &mut Session) -> anyhow::Result<(u16, String, bool, bool, usize)> {
    // Google behind this network's tunnel rejects HTTP/2 with PROTOCOL_ERROR, so
    // force HTTP/1.1 (same reason the inventory notes for curl_cffi).
    let client = reqwest::blocking::Client::builder()
        .user_agent(firefox_user_agent())
        .connect_timeout(Duration::from_secs(15))
        .timeout(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .http1_only()
        .build()?;
    let mut url = url::Url::parse("https://gemini.google.com/app?hl=en").unwrap();
    let mut last_status = 0u16;
    let mut body = String::new();
    for hop in 0..15 {
        let host = url.host_str().unwrap_or("").to_owned();
        let path = url.path().to_owned();
        let ck = session.cookie_header(&host, &path);
        let resp = client
            .get(url.as_str())
            .header("User-Agent", firefox_user_agent())
            .header(
                "Accept",
                "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            )
            .header("Accept-Language", "en-US,en;q=0.9")
            .header("Sec-Fetch-Dest", "document")
            .header("Sec-Fetch-Mode", "navigate")
            .header(
                "Sec-Fetch-Site",
                if hop == 0 { "none" } else { "cross-site" },
            )
            .header("Sec-Fetch-User", "?1")
            .header("Upgrade-Insecure-Requests", "1")
            .header("Cookie", &ck)
            .send()?;
        last_status = resp.status().as_u16();
        let sets: Vec<String> = resp
            .headers()
            .get_all("set-cookie")
            .iter()
            .filter_map(|v| v.to_str().ok().map(str::to_owned))
            .collect();
        let set_names: Vec<String> = sets
            .iter()
            .filter_map(|c| c.split('=').next().map(str::to_owned))
            .collect();
        eprintln!("    hop{hop}: {host}{path} -> {last_status} set:{set_names:?}");
        for sc in &sets {
            session.merge_set_cookie(&host, sc);
        }
        if (300..400).contains(&last_status) {
            let loc = resp
                .headers()
                .get("location")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_owned();
            drop(resp);
            if loc.is_empty() {
                break;
            }
            url = url.join(&loc).unwrap_or(url);
            continue;
        }
        body = resp.text()?;
        break;
    }
    let snlm0e = body.contains("\"SNlM0e\":\"") && !body.contains("\"SNlM0e\":\"\"");
    let has_ts = session.get("__Secure-1PSIDTS").is_some();
    let final_url = url.as_str().split('?').next().unwrap_or("").to_owned();
    Ok((last_status, final_url, snlm0e, has_ts, body.len()))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let profile = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "~/.cache/agent-browser-chrome-profile".into());
    let account = std::env::args()
        .nth(2)
        .or_else(|| std::env::var("GEMINI_BRIDGE_ACCOUNT").ok())
        .expect("usage: web_probe <profile> <account>  (or set GEMINI_BRIDGE_ACCOUNT)");

    let session = tokio::task::spawn_blocking(move || -> anyhow::Result<Session> {
        let store = AccountStore::new(&profile, Some(&account))?;
        Ok(store.session()?)
    })
    .await??;
    eprintln!(
        "minted session: email={} cookies={} non-DBSC={}",
        bridge::account::masked(&session.email),
        session.cookies.len(),
        session.single_account
    );

    let (status, final_url, snlm0e, has_ts, len) = {
        let mut s = session.clone();
        tokio::task::spawn_blocking(move || bootstrap_follow(&mut s)).await??
    };
    eprintln!("follow bootstrap: final HTTP {status} url={final_url} body={len} 1PSIDTS_minted={has_ts} SNlM0e={snlm0e}");
    if snlm0e {
        eprintln!("VERDICT: following ServiceLogin mints 1PSIDTS and signs in Gemini-web. TRULY HEADLESS, no Firefox.");
    } else {
        eprintln!(
            "VERDICT: still not signed in; inspect the redirect trail above for where it stalls."
        );
    }
    Ok(())
}
