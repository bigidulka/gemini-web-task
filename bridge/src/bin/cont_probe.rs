//! Probe: does a Gemini-web *temporary* chat remember context across turns when
//! we thread it via the native continuation tokens (cid/rid/rcid in inner[2])?
//!
//! Turn 1 plants two distinctive facts. Turn 2 asks for them WITH the
//! continuation of turn 1. A control turn asks the same WITHOUT continuation
//! (fresh chat). If the continuation turn recalls the facts and the control does
//! not, native temp-chat reuse is validated.
//!
//! Env: GEMINI_BRIDGE_ACCOUNT, GEMINI_BRIDGE_CHROME_PROFILE, GUB_TEMP=0 to test
//! a non-temporary chat. Arg 1 = model name fragment (default "hydrogen").

use bridge::web::transport::WebSession;
use bridge::web::wire::thinking_wire;
use gemini_unified_bridge as bridge;

const PLANT: &str = "Remember these two facts for the rest of this chat: my codename is Zephyr, and my lucky number is 4242. Reply with only the single word: noted.";
const ASK: &str = "Using only what I told you earlier in this chat, what is my codename and my lucky number? Answer in one short line.";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let profile = std::env::var("GEMINI_BRIDGE_CHROME_PROFILE")
        .unwrap_or_else(|_| "~/.cache/agent-browser-chrome-profile".into());
    let account = std::env::var("GEMINI_BRIDGE_ACCOUNT").ok();
    let temporary = std::env::var("GUB_TEMP").map(|v| v != "0").unwrap_or(true);
    let want = std::env::args().nth(1).unwrap_or_else(|| "hydrogen".into());

    let session = WebSession::bootstrap(&profile, account.as_deref()).await?;
    let (_status, models) = session.user_status().await?;
    let model = models
        .iter()
        .find(|m| m.name.contains(&want) || m.matches(&want))
        .cloned()
        .or_else(|| models.first().cloned())
        .ok_or_else(|| anyhow::anyhow!("no models"))?;
    let think = thinking_wire("low");
    eprintln!("model={} temporary={}", model.name, temporary);

    // Turn 1 — plant the facts.
    let r1 = session
        .stream_generate(PLANT, &model, think, temporary, None)
        .await?;
    eprintln!("turn1: {:?}", r1.text.trim());
    eprintln!("  cid={} rid={} rcid={}", r1.cid, r1.rid, r1.rcid);
    if r1.cid.is_empty() {
        println!("RESULT: no cid returned — cannot thread");
        return Ok(());
    }
    let cont = bridge::web::wire::WebThread {
        cid: r1.cid.clone(),
        rid: r1.rid.clone(),
        rcid: r1.rcid.clone(),
        token: r1.token.clone(),
        turns: r1.turns,
    };

    // Turn 2 — ask WITH continuation.
    let r2 = session
        .stream_generate(ASK, &model, think, temporary, Some(&cont))
        .await?;
    let t2 = r2.text.trim().to_string();
    eprintln!("turn2 (WITH cont): {:?}", t2);
    let with = t2.contains("Zephyr") && t2.contains("4242");

    // Control — ask WITHOUT continuation (fresh chat).
    let r3 = session
        .stream_generate(ASK, &model, think, temporary, None)
        .await?;
    let t3 = r3.text.trim().to_string();
    eprintln!("turn3 (NO cont, control): {:?}", t3);
    let without = t3.contains("Zephyr") && t3.contains("4242");

    println!(
        "RESULT: with_continuation_remembers={} control_remembers={} => reuse_works={}",
        with,
        without,
        with && !without
    );
    Ok(())
}
