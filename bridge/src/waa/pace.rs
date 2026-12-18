//! VM clock: time observed by BotGuard advances with CPU time inside a task,
//! and stops at a per-task limit. Ported from AIStudio2API `waa/pace.go` and
//! `mozjs/clock.cpp`.

use rand::Rng as _;
use std::sync::Mutex;

const PROOF_COSTS: &[f64] = &[5.0, 4.0, 3.0, 5.0, 5.0, 3.0];

pub fn new_proof_cost() -> f64 {
    let mut rng = rand::rng();
    PROOF_COSTS[rng.random_range(0..PROOF_COSTS.len())] + rng.random::<f64>()
}

static SNAPSHOT_COSTS: Mutex<(usize, [f64; 9])> = Mutex::new((0, [0.0; 9]));

pub fn record_snapshot_cost(milliseconds: f64) {
    let mut state = SNAPSHOT_COSTS.lock().unwrap();
    let index = state.0 % state.1.len();
    state.1[index] = milliseconds;
    state.0 += 1;
}

pub fn recent_snapshot_costs() -> Vec<f64> {
    let state = SNAPSHOT_COSTS.lock().unwrap();
    let count = state.0.min(state.1.len());
    let mut values = state.1[..count].to_vec();
    values.sort_by(|a, b| a.total_cmp(b));
    values
}

pub fn proof_pace(cost: f64) -> f64 {
    let recent = recent_snapshot_costs();
    match recent.first() {
        Some(min) if *min > 0.0 => cost / (0.7 * min),
        _ => 1.0,
    }
}

pub fn task_pace() -> f64 {
    let recent = recent_snapshot_costs();
    if recent.is_empty() {
        return 1.0;
    }
    let median = recent[recent.len() / 2];
    if median <= 0.0 {
        return 1.0;
    }
    let official = PROOF_COSTS.iter().sum::<f64>() / PROOF_COSTS.len() as f64 + 0.5;
    (official / median).min(1.0)
}

pub fn set_clock(base: f64, pace: f64, limit: f64) {
    unsafe { crate::mozjs::mz_set_clock(base, pace, limit) }
}
pub fn clock() -> f64 {
    unsafe { crate::mozjs::mz_clock() }
}
pub fn now() -> f64 {
    unsafe { crate::mozjs::mz_now() }
}
pub fn cpu() -> f64 {
    unsafe { crate::mozjs::mz_cpu() }
}
