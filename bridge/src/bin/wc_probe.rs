//! Probe for the WebChannel transport: bootstraps a session, mints a channel and
//! reports what the endpoint accepts. Status codes and shapes only — it writes the
//! request credentials into a 0600 file for the experiment driver and never
//! prints them.
//!
//! Usage: wc_probe <out-file> [do-not-print]
//! Env: GEMINI_BRIDGE_ACCOUNT, GEMINI_BRIDGE_CHROME_PROFILE, GEMINI_BRIDGE_CHROME_PROFILE

use bridge::web::transport::WebSession;
use gemini_unified_bridge as bridge;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    use std::io::Write as _;
    use std::os::unix::fs::OpenOptionsExt as _;

    let out = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "/tmp/wc-probe.txt".into());
    let profile = std::env::var("GEMINI_BRIDGE_CHROME_PROFILE")
        .unwrap_or_else(|_| "~/.cache/agent-browser-chrome-profile".into());
    let account = std::env::var("GEMINI_BRIDGE_ACCOUNT").ok();
    let session = WebSession::bootstrap(&profile, account.as_deref()).await?;
    let (cookie, authorization, authuser) = session.wc_credentials();

    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .mode(0o600)
        .open(&out)?;
    writeln!(file, "COOKIE {}", cookie)?;
    writeln!(file, "AUTHZ {authorization}")?;
    writeln!(file, "AUTHUSER {authuser}")?;
    writeln!(file, "BL {}", session.build_label())?;
    drop(file);
    println!("wrote credentials to {out} (0600, not printed)");
    Ok(())
}
