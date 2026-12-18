//! Firefox-shaped host for the official BotGuard/WAA interpreter.
//!
//! Ported from Mag1cFall/AIStudio2API (MPL-2.0). The JS side runs the same
//! `dom.js`, `host.js`, `smhost.js`, and `firefox158.json.gz` shape table inside
//! embedded SpiderMonkey; all host natives are implemented in Rust.

use crate::mozjs::{self, Call, Context, JsError, NativeFn, Value};
use crate::waa::pace;
use crate::waa::url;
use rand::Rng as _;
use serde_json::{json, Value as Json};
use sha1::Sha1;
use sha2::{Digest as _, Sha256, Sha384, Sha512};
use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::Instant;

pub const DOM_JS: &str = include_str!("../../waa/dom.js");
pub const SMHOST_JS: &str = include_str!("../../waa/smhost.js");
pub const HOST_JS: &str = include_str!("../../waa/host.js");
pub const PROMPT_SCRIPT: &str = include_str!("../../waa/prompt.js");
pub const POINTER_SCRIPT: &str = include_str!("../../waa/pointer.js");
pub const KEY_SCRIPT: &str = include_str!("../../waa/key.js");
pub const SHAPE_GZIP: &[u8] = include_bytes!("../../waa/firefox158.json.gz");

pub const HOST_SCRIPT: &str = "self-hosted";

#[derive(Clone, Debug, Default)]
pub struct Profile {
    pub page_url: String,
    pub locale: String,
    pub timezone: String,
    pub window: Json,
    pub navigator: Json,
    pub screen: Json,
    pub document: Json,
    pub globals: Json,
    pub local_storage: HashMap<String, String>,
    pub has_focus: bool,
    pub trusted_types: bool,
    pub navigation_start_ms: i64,
    pub navigation: Json,
    pub dom_loading: i64,
    pub media_inputs: Vec<String>,
}

pub type ResourceLoader = Arc<dyn Fn(String) -> bool + Send + Sync>;

#[derive(Clone, Debug)]
pub struct Realm {
    pub name: String,
    pub global: u32,
    pub dispatch: u32,
    pub report: u32,
    pub order: u32,
}

pub struct DispatchItem {
    pub at: f64,
    pub realm_handles: Arc<Mutex<(u32, u32)>>,
    pub id: f64,
    pub argument: Value,
    pub finish_load: bool,
}

pub struct HostBus {
    pub push_dispatch: Arc<dyn Fn(DispatchItem) + Send + Sync>,
    pub pending: Arc<(Mutex<usize>, Condvar)>,
    pub iframe: Mutex<Option<Box<dyn FnMut() -> Option<u32> + Send>>>,
}

impl HostBus {
    pub fn inc_pending(&self) {
        let mut p = self.pending.0.lock().unwrap();
        *p += 1;
    }

    pub fn dec_pending(&self) {
        let mut p = self.pending.0.lock().unwrap();
        *p = p.saturating_sub(1);
        if *p == 0 {
            self.pending.1.notify_all();
        }
    }
}

pub struct Agent {
    pub cx: Context,
    pub vm: Option<crate::waa::runtime::VmState>,
    pub profile: Profile,
    pub load_image: Option<ResourceLoader>,
    pub load_frame: Option<ResourceLoader>,
    pub bus: Arc<HostBus>,
    pub depth: usize,
    pub top: Option<Realm>,
    pub realms: Vec<Realm>,
    pub shared: u32,
    pub track: u32,
    pub notify: u32,
    pub activate: u32,
    pub mouse_input: u32,
    pub key_input: u32,
    pub array_fn: u32,
}

// Reentrancy-safe per-context native registry. Cloning the `Arc` before
// dropping the map lock ensures `push_native` (e.g. during `createIframeWindow`)
// can freely reallocate the `Vec` without invalidating live calls.
static REGISTRY: OnceLock<Mutex<HashMap<usize, Vec<Arc<Mutex<NativeFn>>>>>> = OnceLock::new();

fn registry() -> &'static Mutex<HashMap<usize, Vec<Arc<Mutex<NativeFn>>>>> {
    REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

pub fn register(id: usize) {
    registry().lock().unwrap().insert(id, Vec::new());
}

pub fn unregister(id: usize) {
    registry().lock().unwrap().remove(&id);
}

pub fn push_native(id: usize, func: NativeFn) -> i32 {
    let mut reg = registry().lock().unwrap();
    let list = reg.entry(id).or_default();
    list.push(Arc::new(Mutex::new(func)));
    (list.len() - 1) as i32
}

thread_local! {
    static CURRENT_CONTEXT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub fn call_context_id() -> usize {
    CURRENT_CONTEXT.with(|c| c.get())
}

/// # Safety
/// `raw` must be a valid pointer to SpiderMonkey `JS::CallArgs` for the active context `id`.
pub unsafe fn dispatch_native(id: usize, native: i32, raw: *mut std::ffi::c_void) -> bool {
    let prev = CURRENT_CONTEXT.with(|c| c.replace(id));
    let func = {
        let reg = registry().lock().unwrap();
        reg.get(&id).and_then(|list| {
            if native < 0 {
                None
            } else {
                list.get(native as usize).cloned()
            }
        })
    };
    let Some(func) = func else {
        CURRENT_CONTEXT.with(|c| c.set(prev));
        return false;
    };
    let cx = crate::mozjs::context_raw(id);
    let mut call = unsafe { Call::from_raw(raw, cx) };
    let ok = {
        let mut guard = func.lock().unwrap();
        match (guard)(&mut call) {
            Ok(()) => true,
            Err(err) => {
                if std::env::var_os("WAA_DEBUG").is_some() {
                    eprintln!("[waa-native-err] {}", err.message);
                }
                call.throw("Error", &err.message);
                false
            }
        }
    };
    CURRENT_CONTEXT.with(|c| c.set(prev));
    ok
}

pub struct ShapeTable {
    pub parts: Vec<String>,
    pub names: String,
    pub defaults: HashMap<String, String>,
    pub members: HashMap<String, String>,
}

fn shape_table() -> Result<&'static ShapeTable, JsError> {
    static TABLE: OnceLock<Result<ShapeTable, String>> = OnceLock::new();
    TABLE
        .get_or_init(|| build_shape().map_err(|e| e.to_string()))
        .as_ref()
        .map_err(|e| JsError::new(e.clone()))
}

fn build_shape() -> anyhow::Result<ShapeTable> {
    use flate2::read::GzDecoder;
    use std::io::Read as _;
    let mut text = String::new();
    GzDecoder::new(SHAPE_GZIP).read_to_string(&mut text)?;
    let root: Json = serde_json::from_str(&text)?;
    let mut defaults = HashMap::new();
    let mut names = Vec::new();
    if let Some(map) = root.get("defaults").and_then(Json::as_object) {
        for (name, value) in map {
            names.push(name.clone());
            defaults.insert(name.clone(), serde_json::to_string(value)?);
        }
    }
    let mut members = HashMap::new();
    let mut interfaces = root
        .get("interfaces")
        .cloned()
        .unwrap_or(Json::Array(vec![]));
    if let Some(list) = interfaces.as_array_mut() {
        for info in list {
            let Some(obj) = info.as_object_mut() else {
                continue;
            };
            let Some(name) = obj.get("n").and_then(Json::as_str).map(str::to_owned) else {
                continue;
            };
            if let Some(pr) = obj.remove("pr") {
                let mut keys = Vec::new();
                if let Some(items) = pr.as_array() {
                    for member in items {
                        let n = member
                            .get("n")
                            .and_then(Json::as_str)
                            .unwrap_or_default()
                            .to_owned();
                        let k = member
                            .get("k")
                            .and_then(Json::as_str)
                            .unwrap_or_default()
                            .to_owned();
                        if n == "@@iterator"
                            && member.get("fn").and_then(Json::as_str) == Some("entries")
                        {
                            obj.insert("pi".into(), Json::Bool(true));
                        }
                        keys.push(json!([n, k]));
                    }
                }
                members.insert(name, serde_json::to_string(&pr)?);
                obj.insert("pk".into(), Json::Array(keys));
            }
        }
    }
    let mut rebuilt = serde_json::Map::new();
    for (key, value) in root.as_object().into_iter().flat_map(|m| m.iter()) {
        match key.as_str() {
            "defaults" => {
                rebuilt.insert(key.clone(), json!({}));
            }
            "interfaces" => {
                rebuilt.insert(key.clone(), interfaces.clone());
            }
            _ => {
                rebuilt.insert(key.clone(), value.clone());
            }
        }
    }
    let full = serde_json::to_string(&Json::Object(rebuilt))?;
    let parts = split_closure_lm(&full);
    Ok(ShapeTable {
        parts,
        names: serde_json::to_string(&names)?,
        defaults,
        members,
    })
}

fn split_closure_lm(text: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut last = 0usize;
    let bytes = text.as_bytes();
    let needle = b"closure_lm_";
    let mut i = 0usize;
    while i + needle.len() < bytes.len() {
        if &bytes[i..i + needle.len()] == needle {
            let mut end = i + needle.len();
            while end < bytes.len() && bytes[end].is_ascii_digit() {
                end += 1;
            }
            if end > i + needle.len() {
                parts.push(text[last..i].to_owned());
                last = end;
                i = end;
                continue;
            }
        }
        i += 1;
    }
    parts.push(text[last..].to_owned());
    parts
}

impl Agent {
    pub fn new(
        profile: Profile,
        load_image: Option<ResourceLoader>,
        load_frame: Option<ResourceLoader>,
        bus: Arc<HostBus>,
    ) -> Result<Self, JsError> {
        let locale = if profile.locale.is_empty() {
            "en-US"
        } else {
            &profile.locale
        };
        let cx = Context::new(1 << 30, locale)?;
        Ok(Self {
            cx,
            vm: None,
            profile,
            load_image,
            load_frame,
            bus,
            depth: 0,
            top: None,
            realms: Vec::new(),
            shared: 0,
            track: 0,
            notify: 0,
            activate: 0,
            mouse_input: 0,
            key_input: 0,
            array_fn: 0,
        })
    }

    pub fn invoke(&mut self, func: u32, thisv: u32, args: &[Value]) -> Result<Value, JsError> {
        self.depth += 1;
        let res = self.cx.call(func, thisv, args);
        self.depth -= 1;
        if self.depth == 0 {
            self.cx.run_jobs();
        }
        res
    }

    pub fn evaluate(&mut self, global: u32, source: &str, name: &str) -> Result<Value, JsError> {
        self.depth += 1;
        let res = self.cx.evaluate(global, source, name);
        self.depth -= 1;
        if self.depth == 0 {
            self.cx.run_jobs();
        }
        res
    }

    pub fn release_err(&mut self, err: &JsError) {
        if err.value != 0 {
            self.cx.release(err.value);
        }
    }

    pub fn report_exception(&mut self, report_fn: u32, err: &JsError) {
        if report_fn == 0 || err.value == 0 {
            self.release_err(err);
            return;
        }
        self.cx
            .set_throw_location(&err.filename, err.line, err.column);
        match self.invoke(report_fn, 0, &[Value::Object(err.value)]) {
            Ok(v) => self.cx.release_value(&v),
            Err(e) => self.release_err(&e),
        }
        self.cx.release(err.value);
    }

    pub fn wall_ms(&self) -> f64 {
        now_ms() as f64 + (pace::clock() - pace::now())
    }

    pub fn install_realm(&mut self, name: &str, same: u32) -> Result<Realm, JsError> {
        let tz = if self.profile.timezone.is_empty() {
            "UTC"
        } else {
            &self.profile.timezone
        };
        let global = self.cx.new_global(same, tz)?;
        self.cx.install_window_natives(global)?;

        let install_dom = self
            .evaluate(global, DOM_JS, HOST_SCRIPT)?
            .handle()
            .ok_or_else(|| JsError::new("dom.js did not return a function"))?;
        let install = self
            .evaluate(global, HOST_JS, HOST_SCRIPT)?
            .handle()
            .ok_or_else(|| JsError::new("host.js did not return a function"))?;
        let build = self
            .evaluate(global, SMHOST_JS, HOST_SCRIPT)?
            .handle()
            .ok_or_else(|| JsError::new("smhost.js did not return a function"))?;
        let natives = self.cx.new_object(global)?;
        self.cx.install_host_natives(natives)?;

        let realm_handles = Arc::new(Mutex::new((0u32, 0u32)));
        self.install_natives(global, natives, name, realm_handles.clone())?;

        let config = self.cx.new_object(global)?;
        let profile_json =
            serde_json::to_string(&self.realm_profile(name)).unwrap_or_else(|_| "{}".into());
        let wall_now = self.wall_ms();
        let realm_started = if name == "top" && self.profile.navigation_start_ms != 0 {
            self.profile.navigation_start_ms as f64
        } else {
            wall_now
        };
        let started = pace::clock() - (wall_now - realm_started);
        let fields = [
            ("realm", Value::String(name.to_owned())),
            ("trustedTypes", Value::Bool(self.profile.trusted_types)),
            ("profileJSON", Value::String(profile_json)),
            ("timeOrigin", Value::Number(realm_started)),
            ("started", Value::Number(started)),
        ];
        for (key, value) in fields {
            self.cx.set(config, key, &value)?;
        }
        if self.shared == 0 {
            let shape = shape_table()?;
            let random = format!("closure_lm_{}", rand::rng().random_range(0..1_000_000u32));
            let joined = shape.parts.join(&random);
            self.cx.set(config, "shapeJSON", &Value::String(joined))?;
            self.cx
                .set(config, "shapeDefaults", &Value::String(shape.names.clone()))?;
        }
        let shared = if self.shared == 0 {
            Value::Undefined
        } else {
            Value::Object(self.shared)
        };
        let result = self
            .invoke(
                build,
                0,
                &[
                    Value::Object(natives),
                    Value::Object(install_dom),
                    Value::Object(install),
                    Value::Object(config),
                    shared,
                ],
            )?
            .handle()
            .ok_or_else(|| JsError::new("smhost.js returned no host object"))?;

        // Release setup temporaries.
        self.cx.release(install_dom);
        self.cx.release(install);
        self.cx.release(build);
        self.cx.release(natives);
        self.cx.release(config);

        let dispatch = self.cx.get(result, "dispatch")?.handle().unwrap_or(0);
        let report = self.cx.get(result, "report")?.handle().unwrap_or(0);
        let order = self.cx.get(result, "orderGlobal")?.handle().unwrap_or(0);
        *realm_handles.lock().unwrap() = (dispatch, report);

        if self.shared == 0 {
            self.shared = self.cx.get(result, "shared")?.handle().unwrap_or(0);
            self.track = self.cx.get(result, "track")?.handle().unwrap_or(0);
            self.notify = self.cx.get(result, "notify")?.handle().unwrap_or(0);
            self.activate = self.cx.get(result, "activate")?.handle().unwrap_or(0);
            self.mouse_input = self.cx.get(result, "mouseInput")?.handle().unwrap_or(0);
            self.key_input = self.cx.get(result, "keyInput")?.handle().unwrap_or(0);
            let reporter = self
                .cx
                .get(result, "reportMicrotask")?
                .handle()
                .unwrap_or(0);
            self.cx.set_microtask_reporter(reporter);
            let registry = self.cx.get(self.shared, "registry")?.handle().unwrap_or(0);
            let trusted = self.cx.get(registry, "trusted")?.handle().unwrap_or(0);
            self.cx.release(registry);
            self.cx
                .set_trusted_types(trusted, self.profile.trusted_types);
        }
        self.cx.release(result);

        let realm = Realm {
            name: name.to_owned(),
            global,
            dispatch,
            report,
            order,
        };
        if name == "top" {
            self.top = Some(realm.clone());
        }
        self.realms.push(realm.clone());
        Ok(realm)
    }

    fn install_natives(
        &mut self,
        global: u32,
        target: u32,
        realm: &str,
        realm_handles: Arc<Mutex<(u32, u32)>>,
    ) -> Result<(), JsError> {
        let bus = self.bus.clone();
        macro_rules! native {
            ($name:literal, $nargs:expr, $func:expr) => {{
                let handle = self.cx.new_native(global, $name, $nargs, $func)?;
                self.cx.set(target, $name, &Value::Object(handle))?;
                self.cx.release(handle);
            }};
        }

        {
            let bus = bus.clone();
            let rh = realm_handles.clone();
            native!("schedule", 2, move |call: &mut Call| {
                let delay = call.arg_number(0);
                let task_id = call.arg_number(1);
                let wait = if delay.is_nan() || delay < 0.0 {
                    0.0
                } else {
                    delay
                };
                let at = pace::clock() + wait;
                (bus.push_dispatch)(DispatchItem {
                    at,
                    realm_handles: rh.clone(),
                    id: task_id,
                    argument: Value::Undefined,
                    finish_load: false,
                });
                Ok(())
            });
        }

        native!("digest", 2, |call: &mut Call| {
            let name = call.arg_string(0);
            let data = call.arg_bytes(1);
            call.ret_bytes(&digest_bytes(&name, &data));
            Ok(())
        });

        native!("encodingName", 1, |call: &mut Call| {
            let label = call.arg_string(0);
            let name = encoding_rs::Encoding::for_label(label.trim().as_bytes())
                .map(|e| e.name().to_owned())
                .unwrap_or_default();
            call.ret(&Value::String(name));
            Ok(())
        });

        native!("decodeText", 3, |call: &mut Call| {
            let label = call.arg_string(0);
            let data = call.arg_bytes(1);
            let fatal = call.arg(2).as_bool().unwrap_or(false);
            let Some(enc) = encoding_rs::Encoding::for_label(label.trim().as_bytes()) else {
                call.throw("TypeError", "TextDecoder.decode: Decoding failed.");
                return Ok(());
            };
            let (text, _, had_errors) = enc.decode(&data);
            if fatal && had_errors {
                call.throw("TypeError", "TextDecoder.decode: Decoding failed.");
                return Ok(());
            }
            call.ret(&Value::String(text.into_owned()));
            Ok(())
        });

        native!("parseURL", 2, |call: &mut Call| {
            let input = call.arg_string(0);
            let base = match call.arg(1) {
                Value::String(s) => Some(s),
                _ => None,
            };
            let record = url::parse_url(&input, base.as_deref());
            call.ret(&Value::String(
                record
                    .map(|r| r.to_string())
                    .unwrap_or_else(|| "null".into()),
            ));
            Ok(())
        });

        native!("updateURL", 3, |call: &mut Call| {
            let href = call.arg_string(0);
            let field = call.arg_string(1);
            let value = call.arg_string(2);
            let record = url::update_url(&href, &field, &value);
            call.ret(&Value::String(
                record
                    .map(|r| r.to_string())
                    .unwrap_or_else(|| "null".into()),
            ));
            Ok(())
        });

        native!("randomUUID", 0, |call: &mut Call| {
            call.ret(&Value::String(uuid::Uuid::new_v4().to_string()));
            Ok(())
        });

        native!("randomBytes", 1, |call: &mut Call| {
            let size = call.arg_number(0).max(0.0) as usize;
            let mut data = vec![0u8; size];
            rand::rng().fill(&mut data[..]);
            call.ret_bytes(&data);
            Ok(())
        });

        if let Some(loader) = &self.load_image {
            let loader = loader.clone();
            let bus = bus.clone();
            let rh = realm_handles.clone();
            native!("loadImage", 2, move |call: &mut Call| {
                let address = call.arg_string(0);
                let id = call.arg_number(1);
                bus.inc_pending();
                let issued = pace::clock();
                let started = Instant::now();
                let loader = loader.clone();
                let bus = bus.clone();
                let rh = rh.clone();
                std::thread::spawn(move || {
                    let loaded = loader(address);
                    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
                    (bus.push_dispatch)(DispatchItem {
                        at: issued + elapsed_ms,
                        realm_handles: rh,
                        id,
                        argument: Value::Bool(loaded),
                        finish_load: true,
                    });
                });
                Ok(())
            });
        }

        if let Some(loader) = &self.load_frame {
            let loader = loader.clone();
            let bus = bus.clone();
            let rh = realm_handles.clone();
            native!("loadFrame", 2, move |call: &mut Call| {
                let address = call.arg_string(0);
                let id = call.arg_number(1);
                bus.inc_pending();
                let issued = pace::clock();
                let started = Instant::now();
                let loader = loader.clone();
                let bus = bus.clone();
                let rh = rh.clone();
                std::thread::spawn(move || {
                    let loaded = loader(address);
                    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
                    (bus.push_dispatch)(DispatchItem {
                        at: issued + elapsed_ms,
                        realm_handles: rh,
                        id,
                        argument: Value::Bool(loaded),
                        finish_load: true,
                    });
                });
                Ok(())
            });
        }

        if realm == "top" {
            let shape = shape_table()?;
            let defaults = shape.defaults.clone();
            let members = shape.members.clone();
            native!("shapeEntry", 2, move |call: &mut Call| {
                let kind = call.arg_string(0);
                let name = call.arg_string(1);
                let table = if kind == "pr" { &members } else { &defaults };
                call.ret(&Value::String(
                    table.get(&name).cloned().unwrap_or_default(),
                ));
                Ok(())
            });

            let bus_for_iframe = bus.clone();
            native!("createIframeWindow", 0, move |call: &mut Call| {
                let mut factory = bus_for_iframe.iframe.lock().unwrap();
                let frame = factory.as_mut().and_then(|f| f());
                match frame {
                    Some(global) => {
                        call.ret(&Value::Object(global));
                        Ok(())
                    }
                    None => Err(JsError::new("iframe creation failed")),
                }
            });
        }
        Ok(())
    }

    pub fn realm_profile(&self, realm: &str) -> Json {
        let mut values = serde_json::Map::new();
        if !self.profile.navigator.is_null() {
            values.insert("navigator".into(), self.profile.navigator.clone());
        }
        if !self.profile.screen.is_null() {
            values.insert("screen".into(), self.profile.screen.clone());
        }
        let mut window = self.profile.window.as_object().cloned().unwrap_or_default();
        if realm != "top" {
            const FRAME_KEYS: &[&str] = &[
                "outerWidth",
                "outerHeight",
                "screenX",
                "screenY",
                "screenLeft",
                "screenTop",
                "devicePixelRatio",
                "mozInnerScreenX",
            ];
            window.retain(|k, _| FRAME_KEYS.contains(&k.as_str()));
        }
        if realm == "top" {
            if !self.profile.document.is_null() {
                values.insert("document".into(), self.profile.document.clone());
            }
            if let Some(width) = self.profile.window.get("innerWidth") {
                values.insert(
                    "visualViewport".into(),
                    json!({"width": width, "height": self.profile.window.get("innerHeight")}),
                );
            }
            if !self.profile.navigation.is_null() {
                values.insert(
                    "performance.navigationEntry".into(),
                    self.profile.navigation.clone(),
                );
            }
        } else if !self.profile.document.is_null() {
            let mut doc = serde_json::Map::new();
            for key in ["cookie", "lastModified"] {
                if let Some(v) = self.profile.document.get(key) {
                    doc.insert(key.into(), v.clone());
                }
            }
            values.insert("document".into(), Json::Object(doc));
        }
        let mut result = serde_json::Map::new();
        result.insert("hasFocus".into(), Json::Bool(self.profile.has_focus));
        result.insert("window".into(), Json::Object(window));
        result.insert("values".into(), Json::Object(values));
        result.insert("mediaInputs".into(), json!(self.profile.media_inputs));
        if realm == "top" {
            if self.profile.dom_loading != 0 {
                result.insert("domLoading".into(), self.profile.dom_loading.into());
            }
            if !self.profile.globals.is_null() {
                result.insert("globals".into(), self.profile.globals.clone());
            }
            if !self.profile.page_url.is_empty() {
                result.insert(
                    "location".into(),
                    url::location_profile(&self.profile.page_url),
                );
            }
        }
        if !self.profile.local_storage.is_empty() {
            result.insert("localStorage".into(), json!(self.profile.local_storage));
        }
        Json::Object(result)
    }
}

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

pub fn digest_bytes(name: &str, data: &[u8]) -> Vec<u8> {
    match name {
        "SHA-1" => {
            let mut h = Sha1::new();
            h.update(data);
            h.finalize().to_vec()
        }
        "SHA-384" => {
            let mut h = Sha384::new();
            h.update(data);
            h.finalize().to_vec()
        }
        "SHA-512" => {
            let mut h = Sha512::new();
            h.update(data);
            h.finalize().to_vec()
        }
        _ => {
            let mut h = Sha256::new();
            h.update(data);
            h.finalize().to_vec()
        }
    }
}
