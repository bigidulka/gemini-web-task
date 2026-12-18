//! BotGuard runtime: Firefox host + official interpreter + snapshot proofs.
//! Ported from Mag1cFall/AIStudio2API (`internal/waa/runtime.go`, `loop.go`,
//! `rhythm.go`) to Rust.

use crate::mozjs::{self, Value};
use crate::waa::challenge::Challenge;
use crate::waa::host::{self, Agent, DispatchItem, HostBus, Profile, ResourceLoader};
use crate::waa::pace;
use rand::Rng as _;
use serde_json::Value as Json;
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

pub type WaaResult<T> = Result<T, WaaError>;

#[derive(Debug)]
pub enum WaaError {
    Js(mozjs::JsError),
    Closed,
    Timeout,
    Other(String),
}

impl std::fmt::Display for WaaError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Js(e) => write!(f, "{e}"),
            Self::Closed => write!(f, "WAA runtime is closed"),
            Self::Timeout => write!(f, "WAA operation timed out"),
            Self::Other(e) => write!(f, "{e}"),
        }
    }
}
impl std::error::Error for WaaError {}
impl From<mozjs::JsError> for WaaError {
    fn from(e: mozjs::JsError) -> Self {
        Self::Js(e)
    }
}

#[derive(Clone, Debug)]
pub struct Rhythm {
    pub press: f64,
    pub hold: f64,
    pub proof: f64,
    pub control: f64,
    pub key: f64,
    pub release: f64,
}

impl Rhythm {
    pub fn random() -> Self {
        const PRESS: &[f64] = &[9., 5., 66., 8., 1., 6., 3., 11., 4., 12., 10., 3., 10., 18.];
        const HOLD: &[f64] = &[
            69., 143., 86., 67., 63., 88., 83., 68., 65., 63., 68., 73., 64., 70.,
        ];
        const PROOF: &[f64] = &[79., 77., 57., 56., 49., 40., 87., 58., 74., 52.];
        const CONTROL: &[f64] = &[31., 28.];
        const KEY: &[f64] = &[108., 101.];
        const RELEASE: &[f64] = &[27., 29.];
        Self {
            press: sample(PRESS),
            hold: sample(HOLD),
            proof: sample(PROOF),
            control: sample(CONTROL),
            key: sample(KEY),
            release: sample(RELEASE),
        }
    }
}

fn sample(values: &[f64]) -> f64 {
    let mut rng = rand::rng();
    let v = values[rng.random_range(0..values.len())] + rng.random::<f64>() * 3.0 - 1.5;
    let lo = values.iter().copied().fold(f64::INFINITY, f64::min);
    let hi = values.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    v.clamp(lo, hi)
}

#[derive(Clone, Debug)]
struct PointerState {
    at: String,
    focus: String,
    rounds: i32,
    edited: bool,
}

impl Default for PointerState {
    fn default() -> Self {
        Self {
            at: String::new(),
            focus: "prompt".into(),
            rounds: 0,
            edited: false,
        }
    }
}

impl PointerState {
    fn step(
        &mut self,
        action: &str,
        to_arg: &str,
    ) -> (String, String, String, String, i32, Vec<&'static str>) {
        let from = self.at.clone();
        let mut to = self.at.clone();
        let blurred = self.focus.clone();
        let mut focused = self.focus.clone();
        let rounds = self.rounds;
        let mut types: Vec<&'static str> = Vec::new();
        match action {
            "move" => {
                to = to_arg.to_owned();
                if from == to {
                    types.extend(["pointermove", "mousemove"]);
                } else if from.is_empty() {
                    types.extend(["pointerover", "pointermove", "mouseover", "mousemove"]);
                } else {
                    types.extend([
                        "pointerout",
                        "pointerover",
                        "pointermove",
                        "mouseout",
                        "mouseover",
                        "mousemove",
                    ]);
                }
            }
            "press" => {
                types.extend(["pointerdown", "mousedown"]);
                if from != "discard" {
                    focused = from.clone();
                    if focused != blurred {
                        if matches!(
                            blurred.as_str(),
                            "prompt" | "result" | "instructions" | "declarations"
                        ) && self.edited
                        {
                            types.push("change");
                            self.edited = false;
                        }
                        if !blurred.is_empty() {
                            types.push("focusout");
                        }
                        types.push("focusin");
                    }
                }
            }
            "release" => {
                types.extend(["pointerup", "mouseup", "click"]);
            }
            "replace" => {
                if from == "run" {
                    types.extend(["pointerover", "mouseover"]);
                }
            }
            _ => {}
        }
        self.at = to.clone();
        self.focus = focused.clone();
        (from, to, blurred, focused, rounds, types)
    }
}

type Job = Box<dyn FnOnce(&mut Agent) + Send>;

struct Task {
    at: f64,
    seq: u64,
    host: bool,
    pace: f64,
    limit: f64,
    job: Job,
}
impl PartialEq for Task {
    fn eq(&self, other: &Self) -> bool {
        self.at == other.at && self.seq == other.seq
    }
}
impl Eq for Task {}
impl PartialOrd for Task {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Task {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .at
            .total_cmp(&self.at)
            .then_with(|| other.seq.cmp(&self.seq))
    }
}

struct Shared {
    queue: Mutex<BinaryHeap<Task>>,
    wake: Condvar,
    seq: Mutex<u64>,
    last: Mutex<f64>,
    shutdown: AtomicBool,
}

impl Shared {
    fn push(&self, at: f64, host_task: bool, task_pace: f64, limit: f64, job: Job) {
        let mut seq = self.seq.lock().unwrap();
        *seq += 1;
        let seq_val = *seq;
        drop(seq);
        let mut queue = self.queue.lock().unwrap();
        queue.push(Task {
            at,
            seq: seq_val,
            host: host_task,
            pace: task_pace,
            limit,
            job,
        });
        drop(queue);
        self.wake.notify_one();
    }
}

pub struct VmState {
    pub snapshot: Arc<Mutex<(u32, u32)>>,
    pub options: u32,
    pub bind: u32,
    pub prompt: u32,
    pub pointer_fn: u32,
    pub key_fn: u32,
    pub clear: u32,
    pub deliver: u32,
    pub next_result: u64,
    pointer: PointerState,
    rhythm: Rhythm,
}

#[derive(Default, Clone)]
pub struct HostCallbacks {
    pub load_image: Option<ResourceLoader>,
    pub load_frame: Option<ResourceLoader>,
}

pub struct Runtime {
    shared: Arc<Shared>,
    bus: Arc<HostBus>,
    context_id: usize,
    thread: Option<std::thread::JoinHandle<()>>,
    operation: Arc<Mutex<()>>,
    rhythm: Rhythm,
}

#[derive(Clone, Copy)]
struct AgentPtr(*mut Agent);
unsafe impl Send for AgentPtr {}

impl Runtime {
    pub fn new(
        challenge: Challenge,
        interpreter: String,
        profile: Profile,
        callbacks: HostCallbacks,
    ) -> WaaResult<Self> {
        let rhythm = Rhythm::random();
        let shared = Arc::new(Shared {
            queue: Mutex::new(BinaryHeap::new()),
            wake: Condvar::new(),
            seq: Mutex::new(0),
            last: Mutex::new(pace::now()),
            shutdown: AtomicBool::new(false),
        });
        let pending = Arc::new((Mutex::new(0usize), Condvar::new()));

        let push_shared = shared.clone();
        let pending_for_push = pending.clone();
        let push_dispatch: Arc<dyn Fn(DispatchItem) + Send + Sync> = Arc::new(move |item| {
            let pending_for_task = pending_for_push.clone();
            push_shared.push(
                item.at,
                false,
                0.0,
                f64::INFINITY,
                Box::new(move |agent| {
                    let (dispatch_fn, report_fn) = *item.realm_handles.lock().unwrap();
                    if dispatch_fn != 0 {
                        match agent.invoke(dispatch_fn, 0, &[Value::Number(item.id), item.argument])
                        {
                            Ok(v) => agent.cx.release_value(&v),
                            Err(e) => agent.report_exception(report_fn, &e),
                        }
                    }
                    if item.finish_load {
                        let mut p = pending_for_task.0.lock().unwrap();
                        *p = p.saturating_sub(1);
                        if *p == 0 {
                            pending_for_task.1.notify_all();
                        }
                    }
                }),
            );
        });

        let bus = Arc::new(HostBus {
            push_dispatch,
            pending,
            iframe: Mutex::new(None),
        });

        let (ready_tx, ready_rx) = mpsc::channel::<WaaResult<usize>>();
        let thread_shared = shared.clone();
        let thread_bus = bus.clone();
        let thread_rhythm = rhythm.clone();

        let handle = std::thread::Builder::new()
            .name("waa-vm".into())
            .stack_size(16 * 1024 * 1024)
            .spawn(move || {
                let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let t0 = pace::now();
                    pace::set_clock(t0, 1.0, f64::INFINITY);
                    *thread_shared.last.lock().unwrap() = t0;

                    let agent = match Agent::new(
                        profile,
                        callbacks.load_image,
                        callbacks.load_frame,
                        thread_bus.clone(),
                    ) {
                        Ok(a) => a,
                        Err(e) => {
                            let _ = ready_tx.send(Err(WaaError::Js(e)));
                            return;
                        }
                    };
                    // Heap-pin Agent so the iframe factory raw pointer stays valid for the
                    // entire lifetime of event_loop on this OS thread.
                    let mut agent = Box::new(agent);
                    let context_id = agent.cx.id;
                    let agent_cell: Arc<Mutex<Option<AgentPtr>>> =
                        Arc::new(Mutex::new(Some(AgentPtr(&mut *agent as *mut Agent))));
                    let cell_for_factory = agent_cell.clone();
                    *thread_bus.iframe.lock().unwrap() = Some(Box::new(move || {
                        let ptr = *cell_for_factory.lock().unwrap();
                        ptr.and_then(|ptr| unsafe {
                            let agent = &mut *ptr.0;
                            let top = agent.top.as_ref().map(|r| r.global).unwrap_or(0);
                            match agent.install_realm("frame", top) {
                                Ok(r) => Some(r.global),
                                Err(e) => {
                                    if std::env::var_os("WAA_DEBUG").is_some() {
                                        eprintln!("[waa] install_realm(frame) failed: {e}");
                                    }
                                    None
                                }
                            }
                        })
                    }));

                    let ready_once = Arc::new(Mutex::new(Some(ready_tx)));
                    let ready_for_start = ready_once.clone();
                    thread_shared.push(
                        pace::now(),
                        false,
                        0.0,
                        f64::INFINITY,
                        Box::new(move |agent| {
                            if let Err(e) = start(
                                agent,
                                &challenge,
                                &interpreter,
                                thread_rhythm,
                                ready_for_start.clone(),
                            ) {
                                if let Some(tx) = ready_for_start.lock().unwrap().take() {
                                    let _ = tx.send(Err(e));
                                }
                            }
                        }),
                    );

                    event_loop(&thread_shared, &mut agent);

                    // Clear raw pointer BEFORE dropping the boxed Agent on this thread.
                    *agent_cell.lock().unwrap() = None;
                    *thread_bus.iframe.lock().unwrap() = None;
                    unregister_results(context_id);
                    drop(agent);
                }));
                if res.is_err() {
                    eprintln!("[waa] VM thread panicked");
                }
            })
            .map_err(|e| WaaError::Other(e.to_string()))?;

        match ready_rx.recv_timeout(Duration::from_secs(60)) {
            Ok(Ok(context_id)) => {
                // Match Go: run a normal GC after bootstrap (keeps JIT code).
                shared.push(
                    pace::now(),
                    true,
                    1.0,
                    f64::INFINITY,
                    Box::new(|agent| agent.cx.gc(false)),
                );
                Ok(Self {
                    shared,
                    bus,
                    context_id,
                    thread: Some(handle),
                    operation: Arc::new(Mutex::new(())),
                    rhythm,
                })
            }
            Ok(Err(e)) => {
                shared.shutdown.store(true, AtomicOrdering::SeqCst);
                shared.wake.notify_all();
                let _ = handle.join();
                Err(e)
            }
            Err(_) => {
                shared.shutdown.store(true, AtomicOrdering::SeqCst);
                shared.wake.notify_all();
                let _ = handle.join();
                Err(WaaError::Timeout)
            }
        }
    }

    pub fn settle(&self, timeout: Duration) -> WaaResult<()> {
        let (lock, cvar) = &*self.bus.pending;
        let deadline = Instant::now() + timeout;
        let mut guard = lock.lock().unwrap();
        while *guard > 0 {
            let now = Instant::now();
            if now >= deadline {
                return Err(WaaError::Timeout);
            }
            let (g, _) = cvar.wait_timeout(guard, deadline - now).unwrap();
            guard = g;
        }
        Ok(())
    }

    /// Generate a content-bound WAA proof using the realistic Firefox paste +
    /// click Run event sequence (mirroring AIStudio2API's `RunProof`).
    pub fn run_proof(&self, digest: &str, prompt: &str, timeout: Duration) -> WaaResult<String> {
        let _guard = self.operation.lock().unwrap();
        let digest = digest.to_owned();
        let prompt = prompt.replace("\r\n", "\n").replace('\r', "\n");
        let (tx, rx) = mpsc::channel();
        let cost = pace::new_proof_cost();
        let p_pace = pace::proof_pace(cost);
        let rhythm = self.rhythm.clone();
        let shared = self.shared.clone();

        // Arrange interaction + snapshot inside the idle window just like Go's loop.arrange.
        let need_ms = 10.0
            + rhythm.control
            + rhythm.key
            + rhythm.release
            + rhythm.press
            + rhythm.hold
            + rhythm.proof
            + clock_lead(cost, p_pace);
        let now = pace::now();
        let last = *self.shared.last.lock().unwrap();
        let start_at = last.max(now - need_ms);

        let mut cursor = start_at;
        let prompt_for_paste = prompt.clone();

        // Step 1: focus prompt if needed, then paste keys.
        let cursor_k1 = cursor + 10.0;
        let cursor_k2 = cursor_k1 + rhythm.control;
        let cursor_k3 = cursor_k2 + rhythm.key;
        let cursor_k4 = cursor_k3 + rhythm.release;
        let cursor_m1 = cursor_k4 + 5.0;
        let cursor_m2 = cursor_m1 + rhythm.press;
        let cursor_m3 = cursor_m2 + rhythm.hold;
        let cursor_snap = cursor_m3 + rhythm.proof;
        cursor = cursor_snap;
        let _ = cursor;

        if !prompt_for_paste.is_empty() {
            shared.push(
                start_at,
                false,
                0.0,
                10.0,
                Box::new(|agent| {
                    let focused = agent
                        .vm
                        .as_ref()
                        .map(|vm| vm.pointer.focus == "prompt")
                        .unwrap_or(true);
                    if !focused {
                        let _ = agent.pointer_step("move", "prompt");
                        let _ = agent.pointer_step("press", "");
                        let _ = agent.pointer_step("release", "");
                    }
                }),
            );
            shared.push(
                cursor_k1,
                false,
                0.0,
                rhythm.control,
                Box::new(|agent| {
                    let _ = agent.key_step("prompt", "", &["keydown:Control"]);
                }),
            );
            shared.push(
                cursor_k2,
                false,
                0.0,
                rhythm.key,
                Box::new(move |agent| {
                    let ok = agent.key_step(
                        "prompt",
                        &prompt_for_paste,
                        &["keydown:v", "paste", "beforeinput", "input"],
                    );
                    if ok.is_ok() {
                        if let Some(vm) = agent.vm.as_mut() {
                            vm.pointer.edited = true;
                        }
                    }
                }),
            );
            shared.push(
                cursor_k3,
                false,
                0.0,
                rhythm.release,
                Box::new(|agent| {
                    let _ = agent.key_step("prompt", "", &["keyup:v"]);
                }),
            );
            shared.push(
                cursor_k4,
                false,
                0.0,
                5.0,
                Box::new(|agent| {
                    let _ = agent.key_step("prompt", "", &["keyup:Control"]);
                }),
            );
        }

        // Step 2: click Run button.
        shared.push(
            cursor_m1,
            false,
            0.0,
            rhythm.press,
            Box::new(|agent| {
                let _ = agent.pointer_step("move", "run");
            }),
        );
        shared.push(
            cursor_m2,
            false,
            0.0,
            rhythm.hold,
            Box::new(|agent| {
                let _ = agent.pointer_step("press", "");
            }),
        );
        shared.push(
            cursor_m3,
            false,
            0.0,
            rhythm.proof,
            Box::new(|agent| {
                let _ = agent.pointer_step("release", "");
            }),
        );

        // Step 3: call BotGuard snapshot({content: digest}).
        shared.push(
            cursor_snap,
            false,
            p_pace,
            cost,
            Box::new(move |agent| {
                if let Err(e) = agent.start_snapshot(Some(&digest), tx.clone()) {
                    let _ = tx.send(Err(e));
                }
            }),
        );

        let result = rx.recv_timeout(timeout).map_err(|_| WaaError::Timeout)?;
        self.shared.push(
            pace::now(),
            false,
            0.0,
            f64::INFINITY,
            Box::new(|agent| {
                let _ = agent.clear_prompt();
            }),
        );
        result
    }

    /// Generate a content-bound WAA proof for a function-result continuation.
    ///
    /// Mirrors AIStudio2API's `Runtime.SubmitProof`: on a `rounds`-turn chat it
    /// clicks the function-response input box of the last round's function-call
    /// block, pastes the function `result`, then clicks Submit — the same event
    /// order the website produces when a user submits a function result for the
    /// next `GenerateContent`. The snapshot binding (`digest`) is identical to
    /// `run_proof`; only the realistic interaction differs.
    pub fn submit_proof(
        &self,
        digest: &str,
        result: &str,
        rounds: usize,
        timeout: Duration,
    ) -> WaaResult<String> {
        let _guard = self.operation.lock().unwrap();
        let digest = digest.to_owned();
        let result_text = result.replace("\r\n", "\n").replace('\r', "\n");
        let rounds_i32 = rounds.max(1) as i32;
        let (tx, rx) = mpsc::channel();
        let cost = pace::new_proof_cost();
        let p_pace = pace::proof_pace(cost);
        let rhythm = self.rhythm.clone();
        let shared = self.shared.clone();

        // Interaction span: click result box (press+hold) + paste (lead 10 +
        // control + key + release) + click submit (press+hold) + proof, mirroring
        // the Go loop.arrange idle fitting.
        let need_ms = 2.0 * rhythm.press
            + 2.0 * rhythm.hold
            + rhythm.control
            + rhythm.key
            + rhythm.release
            + rhythm.proof
            + 15.0
            + clock_lead(cost, p_pace);
        let now = pace::now();
        let last = *self.shared.last.lock().unwrap();
        let start_at = last.max(now - need_ms);

        // Step 1: click the function-response input box (always; focus follows).
        let r_move = start_at;
        let r_press = r_move + rhythm.press;
        let r_release = r_press + rhythm.hold;
        // Step 2: paste the function result into the result box.
        let k1 = r_release + 10.0;
        let k2 = k1 + rhythm.control;
        let k3 = k2 + rhythm.key;
        let k4 = k3 + rhythm.release;
        // Step 3: click Submit.
        let s_move = k4 + 5.0;
        let s_press = s_move + rhythm.press;
        let s_release = s_press + rhythm.hold;
        let cursor_snap = s_release + rhythm.proof;

        shared.push(
            r_move,
            false,
            0.0,
            rhythm.press,
            Box::new(move |agent| {
                // The round count positions the function-call block in pointer.js.
                if let Some(vm) = agent.vm.as_mut() {
                    vm.pointer.rounds = rounds_i32;
                }
                let _ = agent.pointer_step("move", "result");
            }),
        );
        shared.push(
            r_press,
            false,
            0.0,
            rhythm.hold,
            Box::new(|agent| {
                let _ = agent.pointer_step("press", "");
            }),
        );
        shared.push(
            r_release,
            false,
            0.0,
            10.0,
            Box::new(|agent| {
                let _ = agent.pointer_step("release", "");
            }),
        );
        shared.push(
            k1,
            false,
            0.0,
            rhythm.control,
            Box::new(|agent| {
                let _ = agent.key_step("result", "", &["keydown:Control"]);
            }),
        );
        let paste_text = result_text.clone();
        shared.push(
            k2,
            false,
            0.0,
            rhythm.key,
            Box::new(move |agent| {
                let ok = agent.key_step(
                    "result",
                    &paste_text,
                    &["keydown:v", "paste", "beforeinput", "input"],
                );
                if ok.is_ok() {
                    if let Some(vm) = agent.vm.as_mut() {
                        vm.pointer.edited = true;
                    }
                }
            }),
        );
        shared.push(
            k3,
            false,
            0.0,
            rhythm.release,
            Box::new(|agent| {
                let _ = agent.key_step("result", "", &["keyup:v"]);
            }),
        );
        shared.push(
            k4,
            false,
            0.0,
            5.0,
            Box::new(|agent| {
                let _ = agent.key_step("result", "", &["keyup:Control"]);
            }),
        );
        shared.push(
            s_move,
            false,
            0.0,
            rhythm.press,
            Box::new(|agent| {
                let _ = agent.pointer_step("move", "submit");
            }),
        );
        shared.push(
            s_press,
            false,
            0.0,
            rhythm.hold,
            Box::new(|agent| {
                let _ = agent.pointer_step("press", "");
            }),
        );
        shared.push(
            s_release,
            false,
            0.0,
            rhythm.proof,
            Box::new(|agent| {
                let _ = agent.pointer_step("release", "");
            }),
        );
        shared.push(
            cursor_snap,
            false,
            p_pace,
            cost,
            Box::new(move |agent| {
                if let Err(e) = agent.start_snapshot(Some(&digest), tx.clone()) {
                    let _ = tx.send(Err(e));
                }
            }),
        );

        let result = rx.recv_timeout(timeout).map_err(|_| WaaError::Timeout)?;
        self.shared.push(
            pace::now(),
            false,
            0.0,
            f64::INFINITY,
            Box::new(|agent| {
                let _ = agent.clear_prompt();
            }),
        );
        result
    }

    /// Generate an unbound snapshot for 12-hour `Waa/Create` VM refresh.
    pub fn refresh_snapshot(&self, timeout: Duration) -> WaaResult<String> {
        let _guard = self.operation.lock().unwrap();
        let (tx, rx) = mpsc::channel();
        let cost = pace::new_proof_cost();
        let p_pace = pace::proof_pace(cost);
        let now = pace::now();
        let last = *self.shared.last.lock().unwrap();
        let at = last.max(now - clock_lead(cost, p_pace));
        self.shared.push(
            at,
            false,
            p_pace,
            cost,
            Box::new(move |agent| {
                if let Err(e) = agent.start_snapshot(None, tx.clone()) {
                    let _ = tx.send(Err(e));
                }
            }),
        );
        rx.recv_timeout(timeout).map_err(|_| WaaError::Timeout)?
    }

    pub fn close(&mut self) {
        if self.thread.is_none() {
            return;
        }
        self.shared.shutdown.store(true, AtomicOrdering::SeqCst);
        self.shared.wake.notify_all();
        mozjs::request_interrupt_by_id(self.context_id);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        self.close();
    }
}

fn clock_lead(limit: f64, p: f64) -> f64 {
    if limit <= 0.0 || p <= 1.0 || !limit.is_finite() {
        0.0
    } else {
        limit - limit / p
    }
}

fn event_loop(shared: &Arc<Shared>, agent: &mut Agent) {
    loop {
        if shared.shutdown.load(AtomicOrdering::SeqCst) {
            let _ = agent.shutdown_vm();
            return;
        }
        let task = {
            let mut queue = shared.queue.lock().unwrap();
            loop {
                if shared.shutdown.load(AtomicOrdering::SeqCst) {
                    drop(queue);
                    let _ = agent.shutdown_vm();
                    return;
                }
                let Some(next) = queue.peek() else {
                    queue = shared
                        .wake
                        .wait_timeout(queue, Duration::from_millis(100))
                        .unwrap()
                        .0;
                    continue;
                };
                let last = *shared.last.lock().unwrap();
                let started = next.at.max(last);
                let pace_val = if next.pace == 0.0 {
                    pace::task_pace()
                } else {
                    next.pace
                };
                let wait_ms = started + clock_lead(next.limit, pace_val) - pace::now();
                if wait_ms > 0.5 {
                    let dur =
                        Duration::from_micros(((wait_ms * 1000.0) as u64).clamp(500, 100_000));
                    queue = shared.wake.wait_timeout(queue, dur).unwrap().0;
                    continue;
                }
                break queue.pop();
            }
        };
        let Some(task) = task else {
            continue;
        };
        if task.host {
            (task.job)(agent);
            continue;
        }
        let last = *shared.last.lock().unwrap();
        let started = task.at.max(last);
        let pace_val = if task.pace == 0.0 {
            pace::task_pace()
        } else {
            task.pace
        };
        pace::set_clock(started, pace_val, task.limit);
        (task.job)(agent);
        agent.after_task();
        *shared.last.lock().unwrap() = pace::clock();
    }
}

impl Agent {
    fn pointer_step(&mut self, action: &str, to_arg: &str) -> WaaResult<()> {
        let (pointer_fn, from, to, blurred, focused, rounds, types) = {
            let Some(vm) = self.vm.as_mut() else {
                return Err(WaaError::Closed);
            };
            let (from, to, blurred, focused, rounds, types) = vm.pointer.step(action, to_arg);
            (vm.pointer_fn, from, to, blurred, focused, rounds, types)
        };
        if types.is_empty() {
            return Ok(());
        }
        let list = self.new_string_array(&types)?;
        let mouse_input = self.mouse_input;
        let res = self.invoke(
            pointer_fn,
            0,
            &[
                Value::Object(mouse_input),
                Value::String(from),
                Value::String(to),
                Value::String(blurred),
                Value::String(focused),
                Value::Number(rounds as f64),
                list.clone(),
            ],
        );
        self.cx.release_value(&list);
        match res {
            Ok(v) => {
                self.cx.release_value(&v);
                Ok(())
            }
            Err(e) => {
                self.release_err(&e);
                Err(WaaError::Js(e))
            }
        }
    }

    fn key_step(&mut self, target: &str, text: &str, types: &[&str]) -> WaaResult<()> {
        let key_fn = self.vm.as_ref().ok_or(WaaError::Closed)?.key_fn;
        let key_input = self.key_input;
        let list = self.new_string_array(types)?;
        let res = self.invoke(
            key_fn,
            0,
            &[
                Value::Object(key_input),
                Value::String(text.to_owned()),
                list.clone(),
                Value::String(target.to_owned()),
            ],
        );
        self.cx.release_value(&list);
        match res {
            Ok(v) => {
                self.cx.release_value(&v);
                Ok(())
            }
            Err(e) => {
                self.release_err(&e);
                Err(WaaError::Js(e))
            }
        }
    }

    fn new_string_array(&mut self, items: &[&str]) -> WaaResult<Value> {
        let values: Vec<Value> = items
            .iter()
            .map(|s| Value::String((*s).to_owned()))
            .collect();
        self.invoke(self.array_fn, 0, &values).map_err(Into::into)
    }

    pub fn clear_prompt(&mut self) -> WaaResult<()> {
        let Some(clear) = self.vm.as_ref().map(|vm| vm.clear) else {
            return Ok(());
        };
        match self.invoke(clear, 0, &[]) {
            Ok(v) => self.cx.release_value(&v),
            Err(e) => self.release_err(&e),
        }
        Ok(())
    }

    pub fn start_snapshot(
        &mut self,
        digest: Option<&str>,
        sender: Sender<WaaResult<String>>,
    ) -> WaaResult<()> {
        let (id, bind, deliver, options_fn, snapshot_fn) = {
            let Some(vm) = self.vm.as_mut() else {
                return Err(WaaError::Closed);
            };
            let snap = vm.snapshot.lock().unwrap().0;
            if snap == 0 {
                return Err(WaaError::Other("WAA snapshot function not ready".into()));
            }
            vm.next_result += 1;
            let id = vm.next_result;
            (id, vm.bind, vm.deliver, vm.options, snap)
        };
        let cpu_start = pace::cpu();
        register_result(self.cx.id, id, (sender, cpu_start));

        let callback = self
            .invoke(bind, 0, &[Value::Object(deliver), Value::Number(id as f64)])?
            .handle()
            .ok_or_else(|| WaaError::Other("bind did not return a function".into()))?;
        let digest_val = match digest {
            Some(d) => Value::String(d.to_owned()),
            None => Value::Undefined,
        };
        let options = self
            .invoke(options_fn, 0, &[digest_val])?
            .handle()
            .ok_or_else(|| WaaError::Other("options did not return an array".into()))?;
        let res = self.invoke(
            snapshot_fn,
            0,
            &[Value::Object(callback), Value::Object(options)],
        );
        self.cx.release(callback);
        self.cx.release(options);
        match res {
            Ok(v) => {
                self.cx.release_value(&v);
                Ok(())
            }
            Err(e) => {
                self.release_err(&e);
                Err(WaaError::Js(e))
            }
        }
    }

    pub fn after_task(&mut self) {
        self.cx.clear_kept_objects();
        if self.track != 0 {
            if let Err(e) = self.cx.flush_rejections(self.track) {
                self.release_err(&e);
            }
        }
        if self.notify != 0 {
            match self.invoke(self.notify, 0, &[]) {
                Ok(v) => self.cx.release_value(&v),
                Err(e) => self.release_err(&e),
            }
        }
    }

    pub fn shutdown_vm(&mut self) -> WaaResult<()> {
        let shutdown_fn = self
            .vm
            .as_ref()
            .map(|vm| vm.snapshot.lock().unwrap().1)
            .unwrap_or(0);
        if shutdown_fn != 0 {
            match self.invoke(shutdown_fn, 0, &[]) {
                Ok(v) => self.cx.release_value(&v),
                Err(e) => self.release_err(&e),
            }
        }
        Ok(())
    }
}

const HELPER_SCRIPT: &str = r#"({
  array: (...items) => items,
  options: digest => [digest === undefined ? undefined : { content: digest }, undefined, undefined, undefined],
  bind: (deliver, id) => value => deliver(id, value),
})"#;

const CLEAR_PROMPT_SCRIPT: &str = r#"(() => {
  const box = document.querySelector('ms-prompt-box');
  if (box) Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, 'value').set.call(box.querySelector('textarea'), '');
})"#;

const RECORDER_SCRIPT: &str = r#"(record => {
  let skip = Math.floor(Math.random() * 200);
  return [
    (u, w, B, F) => {
      const name = w ? 'h' : B ? 'u' : 'k';
      if (name !== 'k') {
        if (F !== 0) record('ec', name, 1), record('el', name, u);
      } else if (skip <= 0) {
        record('ec', name, 1), record('el', name, u);
        skip = Math.floor(Math.random() * 200);
      } else skip--;
    },
    (u, w) => record('el', u, w),
    u => record('cec', String(u), 1),
    u => record('od/p', '', u),
    (u, w) => record('od/n', u, w),
  ];
})"#;

fn start(
    agent: &mut Agent,
    challenge: &Challenge,
    interpreter: &str,
    rhythm: Rhythm,
    ready_once: Arc<Mutex<Option<Sender<WaaResult<usize>>>>>,
) -> WaaResult<()> {
    let top = agent.install_realm("top", 0)?;
    let helpers = agent
        .evaluate(top.global, HELPER_SCRIPT, host::HOST_SCRIPT)?
        .handle()
        .ok_or_else(|| WaaError::Other("helpers not an object".into()))?;
    let options = agent.cx.get(helpers, "options")?.handle().unwrap_or(0);
    let bind = agent.cx.get(helpers, "bind")?.handle().unwrap_or(0);
    let array_fn = agent.cx.get(helpers, "array")?.handle().unwrap_or(0);
    agent.cx.release(helpers);

    let prompt = agent
        .evaluate(top.global, host::PROMPT_SCRIPT, host::HOST_SCRIPT)?
        .handle()
        .unwrap_or(0);
    let pointer_fn = agent
        .evaluate(top.global, host::POINTER_SCRIPT, host::HOST_SCRIPT)?
        .handle()
        .unwrap_or(0);
    let key_fn = agent
        .evaluate(top.global, host::KEY_SCRIPT, host::HOST_SCRIPT)?
        .handle()
        .unwrap_or(0);
    let clear = agent
        .evaluate(top.global, CLEAR_PROMPT_SCRIPT, host::HOST_SCRIPT)?
        .handle()
        .unwrap_or(0);

    let deliver = agent.cx.new_native(top.global, "deliver", 2, move |call| {
        let id = call.arg_number(0) as u64;
        let value = call.arg(1);
        let text = match value {
            Value::String(s) => s,
            Value::Number(n) => n.to_string(),
            _ => String::new(),
        };
        deliver_result(host::call_context_id(), id, text);
        Ok(())
    })?;

    let snapshot_handles = Arc::new(Mutex::new((0u32, 0u32)));
    agent.array_fn = array_fn;
    agent.vm = Some(VmState {
        snapshot: snapshot_handles.clone(),
        options,
        bind,
        prompt,
        pointer_fn,
        key_fn,
        clear,
        deliver,
        next_result: 0,
        pointer: PointerState::default(),
        rhythm,
    });

    let source_name = if challenge.interpreter_url.is_empty() {
        format!(
            "https://www.google.com/js/bg/{}.js",
            challenge.interpreter_hash
        )
    } else {
        challenge.interpreter_url.clone()
    };
    let v = agent.evaluate(top.global, interpreter, &source_name)?;
    agent.cx.release_value(&v);
    let v = agent.invoke(top.order, 0, &[])?;
    agent.cx.release_value(&v);

    let object = agent
        .cx
        .get(top.global, &challenge.global_name)?
        .handle()
        .ok_or_else(|| WaaError::Other("WAA interpreter did not define global object".into()))?;
    let initialize = agent
        .cx
        .get(object, "a")?
        .handle()
        .ok_or_else(|| WaaError::Other("WAA interpreter missing initialize function".into()))?;
    let (signals, state0) =
        experiment_signals(agent, top.global, &challenge.client_experiments_state_blob)?;

    let context_id = agent.cx.id;
    let callback = agent.cx.new_native(top.global, "", 2, move |call| {
        let snap = call.arg(0).handle().unwrap_or(0);
        let shut = call.arg(1).handle().unwrap_or(0);
        if snap == 0 {
            if let Some(tx) = ready_once.lock().unwrap().take() {
                let _ = tx.send(Err(WaaError::Other(
                    "WAA interpreter did not return snapshot function".into(),
                )));
            }
            return Ok(());
        }
        *snapshot_handles.lock().unwrap() = (snap, shut);
        if let Some(tx) = ready_once.lock().unwrap().take() {
            let _ = tx.send(Ok(context_id));
        }
        Ok(())
    })?;

    let record = agent.cx.new_native(top.global, "", 3, |_call| Ok(()))?;
    let recorder = agent
        .evaluate(top.global, RECORDER_SCRIPT, "")?
        .handle()
        .unwrap_or(0);
    let recorded = agent
        .invoke(recorder, 0, &[Value::Object(record)])?
        .handle()
        .unwrap_or(0);
    agent.cx.release(recorder);
    agent.cx.release(record);

    let mut callbacks = Vec::with_capacity(5);
    for index in 0..5 {
        callbacks.push(agent.cx.get(recorded, &index.to_string())?);
    }
    agent.cx.release(recorded);

    let loggers = agent.invoke(
        array_fn,
        0,
        &[
            callbacks[1].clone(),
            callbacks[2].clone(),
            callbacks[3].clone(),
            callbacks[4].clone(),
        ],
    )?;

    let init_res = agent.invoke(
        initialize,
        object,
        &[
            Value::String(challenge.program.clone()),
            Value::Object(callback),
            Value::Bool(true),
            Value::Undefined,
            callbacks[0].clone(),
            signals.clone(),
            state0,
            Value::Bool(false),
            loggers.clone(),
        ],
    );

    // Release temporary handles; `callback` is retained by JS if async, so
    // releasing our root slot does not collect it while JS holds a reference.
    agent.cx.release(callback);
    agent.cx.release(initialize);
    agent.cx.release(object);
    agent.cx.release_value(&signals);
    agent.cx.release_value(&loggers);
    for cb in &callbacks {
        agent.cx.release_value(cb);
    }

    let v = init_res?;
    agent.cx.release_value(&v);
    Ok(())
}

type ResultEntry = (Sender<WaaResult<String>>, f64);
type ResultTable = Arc<Mutex<HashMap<u64, ResultEntry>>>;
static RESULTS: OnceLock<Mutex<HashMap<usize, ResultTable>>> = OnceLock::new();

fn results() -> &'static Mutex<HashMap<usize, ResultTable>> {
    RESULTS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn register_result(context: usize, id: u64, entry: ResultEntry) {
    results()
        .lock()
        .unwrap()
        .entry(context)
        .or_insert_with(|| Arc::new(Mutex::new(HashMap::new())))
        .lock()
        .unwrap()
        .insert(id, entry);
}

fn unregister_results(context: usize) {
    results().lock().unwrap().remove(&context);
}

fn deliver_result(context: usize, id: u64, text: String) {
    let entry = results()
        .lock()
        .unwrap()
        .get(&context)
        .and_then(|table| table.lock().unwrap().remove(&id));
    if let Some((tx, cpu_start)) = entry {
        pace::record_snapshot_cost((pace::cpu() - cpu_start).max(0.1));
        let _ = tx.send(Ok(text));
    }
}

fn experiment_signals(agent: &mut Agent, global: u32, blob: &str) -> WaaResult<(Value, Value)> {
    if blob.is_empty() {
        let signals = agent.cx.parse_json(global, "[[],[]]")?;
        return Ok((signals, Value::Undefined));
    }
    let fields: Vec<Json> =
        serde_json::from_str(blob).map_err(|e| WaaError::Other(e.to_string()))?;
    let mut low = Vec::new();
    let mut high = Vec::new();
    if let Some(entries) = fields.get(5).and_then(Json::as_array) {
        for entry in entries {
            let Some(pair) = entry.as_array() else {
                continue;
            };
            let Some(value) = pair.first().and_then(Json::as_f64) else {
                continue;
            };
            let Some(key) = pair.get(1).and_then(Json::as_f64) else {
                continue;
            };
            if key <= 53.0 {
                low.push(value);
            } else {
                high.push(value);
            }
        }
    }
    let state0 = match fields.get(4).and_then(Json::as_str) {
        Some(s) if !s.is_empty() => Value::String(s.to_owned()),
        _ => Value::Undefined,
    };
    let mut list = low.clone();
    list.extend(high.iter());
    let mut types = vec![1; low.len()];
    types.extend(vec![2; high.len()]);
    let signals = agent.cx.parse_json(
        global,
        &serde_json::to_string(&serde_json::json!([list, types])).unwrap(),
    )?;
    Ok((signals, state0))
}
