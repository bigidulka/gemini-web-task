//! Process-lifetime counters for upstream anomalies that used to be visible
//! only in journald (silent stalls, stock failures, safety refusals, fake
//! tool-limit relays, per-model quota parks). Exposed on `/health` so operators
//! can alert on rates without grepping logs.

use std::sync::atomic::{AtomicU64, Ordering};

static SILENT_TURNS: AtomicU64 = AtomicU64::new(0);
static STOCK_FAILURES: AtomicU64 = AtomicU64::new(0);
static SAFETY_REFUSALS: AtomicU64 = AtomicU64::new(0);
static FAKE_LIMIT_RELAYS: AtomicU64 = AtomicU64::new(0);
static MODEL_QUOTA_COOLDOWNS: AtomicU64 = AtomicU64::new(0);
static REQUESTS_FAILED: AtomicU64 = AtomicU64::new(0);

fn bump(counter: &AtomicU64) {
    counter.fetch_add(1, Ordering::Relaxed);
}

pub fn inc_silent_turn() {
    bump(&SILENT_TURNS);
}
pub fn inc_stock_failure() {
    bump(&STOCK_FAILURES);
}
pub fn inc_safety_refusal() {
    bump(&SAFETY_REFUSALS);
}
pub fn inc_fake_limit_relay() {
    bump(&FAKE_LIMIT_RELAYS);
}
pub fn inc_model_quota_cooldown() {
    bump(&MODEL_QUOTA_COOLDOWNS);
}
pub fn inc_request_failed() {
    bump(&REQUESTS_FAILED);
}

/// Snapshot for `/health` (never contains account data or secrets).
pub fn snapshot() -> serde_json::Value {
    serde_json::json!({
        "silent_turns": SILENT_TURNS.load(Ordering::Relaxed),
        "stock_failures": STOCK_FAILURES.load(Ordering::Relaxed),
        "safety_refusals": SAFETY_REFUSALS.load(Ordering::Relaxed),
        "fake_limit_relays": FAKE_LIMIT_RELAYS.load(Ordering::Relaxed),
        "model_quota_cooldowns": MODEL_QUOTA_COOLDOWNS.load(Ordering::Relaxed),
        "requests_failed": REQUESTS_FAILED.load(Ordering::Relaxed),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_exposes_all_counters_as_numbers() {
        inc_silent_turn();
        let snap = snapshot();
        for key in [
            "silent_turns",
            "stock_failures",
            "safety_refusals",
            "fake_limit_relays",
            "model_quota_cooldowns",
            "requests_failed",
        ] {
            assert!(snap.get(key).and_then(|v| v.as_u64()).is_some(), "{key}");
        }
        assert!(snap["silent_turns"].as_u64().unwrap() >= 1);
    }
}
