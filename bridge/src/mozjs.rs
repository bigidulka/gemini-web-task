//! Rust-side SpiderMonkey bindings for the ported `mozjs` shim.
//!
//! The C++ shim is ported from Mag1cFall/AIStudio2API (MPL-2.0): each OS thread
//! owns one `JSContext`, a root table of opaque handles, and a microtask queue.

use std::collections::HashMap;
use std::ffi::{c_char, c_void, CStr, CString};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};

#[derive(Clone, Debug)]
pub enum Value {
    Undefined,
    Null,
    Bool(bool),
    Number(f64),
    String(String),
    Object(u32),
}

impl Value {
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Value::Bool(v) => Some(*v),
            _ => None,
        }
    }
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::String(v) => Some(v),
            _ => None,
        }
    }
    pub fn handle(&self) -> Option<u32> {
        match self {
            Value::Object(h) => Some(*h),
            _ => None,
        }
    }
}

#[repr(C)]
pub struct RawValue {
    pub kind: i32,
    pub boolean: bool,
    pub number: f64,
    pub str: *mut c_char,
    pub len: usize,
    pub handle: u32,
}

impl Default for RawValue {
    fn default() -> Self {
        Self {
            kind: 0,
            boolean: false,
            number: 0.0,
            str: std::ptr::null_mut(),
            len: 0,
            handle: 0,
        }
    }
}

#[repr(C)]
pub struct RawException {
    message: *mut c_char,
    stack: *mut c_char,
    filename: *mut c_char,
    line: u32,
    column: u32,
    value: u32,
}

#[derive(Debug, Clone)]
pub struct JsError {
    pub message: String,
    pub stack: String,
    pub filename: String,
    pub line: u32,
    pub column: u32,
    pub value: u32,
}

impl JsError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            stack: String::new(),
            filename: String::new(),
            line: 0,
            column: 0,
            value: 0,
        }
    }
}

impl fmt::Display for JsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.stack.is_empty() {
            write!(f, "{}", self.message)
        } else {
            write!(f, "{}\n{}", self.message, self.stack)
        }
    }
}
impl std::error::Error for JsError {}

pub type NativeFn = Box<dyn FnMut(&mut Call) -> Result<(), JsError> + Send>;

pub struct Call {
    raw: *mut c_void,
    cx: *mut RawContext,
}

impl Call {
    /// # Safety
    /// `raw` must be a live `mz_call*` owned by the current native callback.
    pub unsafe fn from_raw(raw: *mut c_void, cx: *mut RawContext) -> Self {
        Self { raw, cx }
    }

    pub fn arg(&mut self, index: u32) -> Value {
        unsafe {
            let mut out = RawValue::default();
            mz_call_arg(self.raw, index, &mut out);
            from_raw(self.cx, out)
        }
    }

    pub fn arg_string(&mut self, index: u32) -> String {
        self.arg(index).as_str().unwrap_or_default().to_owned()
    }

    pub fn arg_number(&mut self, index: u32) -> f64 {
        match self.arg(index) {
            Value::Number(n) => n,
            _ => 0.0,
        }
    }

    pub fn arg_bytes(&mut self, index: u32) -> Vec<u8> {
        unsafe {
            let mut data: *mut u8 = std::ptr::null_mut();
            let mut len: usize = 0;
            if mz_call_arg_bytes(self.raw, index, &mut data, &mut len) && !data.is_null() {
                let slice = std::slice::from_raw_parts(data, len);
                let out = slice.to_vec();
                mz_free(data as *mut c_void);
                out
            } else {
                Vec::new()
            }
        }
    }

    pub fn ret(&mut self, value: &Value) -> bool {
        unsafe {
            let raw = to_raw(value);
            let ok = mz_call_return(self.raw, &raw);
            free_raw(raw);
            ok
        }
    }

    pub fn ret_bytes(&mut self, data: &[u8]) -> bool {
        unsafe { mz_call_return_bytes(self.raw, data.as_ptr(), data.len()) }
    }

    pub fn throw(&mut self, ty: &str, message: &str) {
        unsafe {
            let ty = CString::new(ty).unwrap_or_default();
            let msg = CString::new(message).unwrap_or_default();
            mz_call_throw(self.raw, ty.as_ptr(), msg.as_ptr());
        }
    }
}

#[repr(C)]
pub struct RawContext {
    _private: [u8; 0],
}

unsafe extern "C" {
    pub fn mz_init() -> *const c_char;
    pub fn mz_shutdown();
    pub fn mz_context_new(
        id: usize,
        heap_bytes: u32,
        stack_quota: usize,
        locale: *const c_char,
    ) -> *mut RawContext;
    pub fn mz_context_free(mz: *mut RawContext);
    pub fn mz_set_camou_locale(locale: *const c_char);
    pub fn mz_global_new(mz: *mut RawContext, same: u32, timezone: *const c_char) -> u32;
    pub fn mz_release(mz: *mut RawContext, handle: u32);
    pub fn mz_free(ptr: *mut c_void);
    pub fn mz_evaluate(
        mz: *mut RawContext,
        global: u32,
        source: *const c_char,
        len: usize,
        filename: *const c_char,
        line: u32,
        out: *mut RawValue,
    ) -> bool;
    pub fn mz_call_function(
        mz: *mut RawContext,
        func: u32,
        thisv: u32,
        args: *const RawValue,
        argc: i32,
        out: *mut RawValue,
    ) -> bool;
    pub fn mz_get_property(
        mz: *mut RawContext,
        object: u32,
        name: *const c_char,
        out: *mut RawValue,
    ) -> bool;
    pub fn mz_set_property(
        mz: *mut RawContext,
        object: u32,
        name: *const c_char,
        value: *const RawValue,
    ) -> bool;
    pub fn mz_new_object(mz: *mut RawContext, global: u32) -> u32;
    pub fn mz_parse_json(
        mz: *mut RawContext,
        global: u32,
        json: *const c_char,
        len: usize,
        out: *mut RawValue,
    ) -> bool;
    pub fn mz_new_function(
        mz: *mut RawContext,
        global: u32,
        name: *const c_char,
        nargs: u32,
        native: i32,
    ) -> u32;
    pub fn mz_install_host_natives(mz: *mut RawContext, target: u32) -> bool;
    pub fn mz_install_window_natives(mz: *mut RawContext, global: u32) -> bool;
    pub fn mz_set_trusted_types(mz: *mut RawContext, registry: u32, block_strings: bool);
    pub fn mz_call_arg(call: *mut c_void, index: u32, out: *mut RawValue) -> bool;
    pub fn mz_call_arg_bytes(
        call: *mut c_void,
        index: u32,
        data: *mut *mut u8,
        len: *mut usize,
    ) -> bool;
    pub fn mz_call_return(call: *mut c_void, value: *const RawValue) -> bool;
    pub fn mz_call_return_bytes(call: *mut c_void, data: *const u8, len: usize) -> bool;
    pub fn mz_call_throw(call: *mut c_void, ty: *const c_char, message: *const c_char);
    pub fn mz_take_exception(mz: *mut RawContext, out: *mut RawException) -> bool;
    pub fn mz_set_throw_location(
        mz: *mut RawContext,
        filename: *const c_char,
        line: u32,
        column: u32,
    );
    pub fn mz_run_jobs(mz: *mut RawContext);
    pub fn mz_clear_kept_objects(mz: *mut RawContext);
    pub fn mz_set_microtask_reporter(mz: *mut RawContext, report: u32);
    pub fn mz_flush_rejections(mz: *mut RawContext, func: u32) -> bool;
    pub fn mz_request_interrupt(mz: *mut RawContext);
    pub fn mz_now() -> f64;
    pub fn mz_gc(mz: *mut RawContext, shrink: bool);
    pub fn mz_thread_stack_size() -> usize;
    pub fn mz_set_clock(base: f64, pace: f64, limit: f64);
    pub fn mz_cpu() -> f64;
    pub fn mz_clock() -> f64;
    pub fn mz_clock_task() -> f64;
}

static INIT_RESULT: OnceLock<Result<(), String>> = OnceLock::new();
static SHUT_DOWN: AtomicBool = AtomicBool::new(false);

pub fn init() -> Result<(), JsError> {
    let res = INIT_RESULT.get_or_init(|| unsafe {
        let reason = mz_init();
        if reason.is_null() {
            Ok(())
        } else {
            Err(CStr::from_ptr(reason).to_string_lossy().into_owned())
        }
    });
    res.clone().map_err(JsError::new)
}

/// Shut down the process-wide SpiderMonkey engine once all `Context`s have been
/// dropped. Prevents SpiderMonkey's background helper threads from tripping
/// `pthread_mutex_destroy` during C++ static teardown at process exit.
pub fn shutdown() {
    if INIT_RESULT.get().is_some() && !SHUT_DOWN.swap(true, Ordering::SeqCst) {
        unsafe { mz_shutdown() };
    }
}

pub fn set_camou_locale(locale: &str) {
    if let Ok(c) = CString::new(locale) {
        unsafe { mz_set_camou_locale(c.as_ptr()) };
    }
}

fn from_raw(_cx: *mut RawContext, raw: RawValue) -> Value {
    let value = unsafe {
        match raw.kind {
            1 => Value::Null,
            2 => Value::Bool(raw.boolean),
            3 => Value::Number(raw.number),
            4 => {
                if raw.str.is_null() {
                    Value::String(String::new())
                } else {
                    let bytes = std::slice::from_raw_parts(raw.str as *const u8, raw.len);
                    Value::String(String::from_utf8_lossy(bytes).into_owned())
                }
            }
            5 => Value::Object(raw.handle),
            _ => Value::Undefined,
        }
    };
    if raw.kind == 4 && !raw.str.is_null() {
        unsafe { mz_free(raw.str as *mut c_void) };
    }
    value
}

fn to_raw(value: &Value) -> RawValue {
    match value {
        Value::Undefined => RawValue::default(),
        Value::Null => RawValue {
            kind: 1,
            ..Default::default()
        },
        Value::Bool(v) => RawValue {
            kind: 2,
            boolean: *v,
            ..Default::default()
        },
        Value::Number(n) => RawValue {
            kind: 3,
            number: *n,
            ..Default::default()
        },
        Value::String(s) => {
            let bytes = s.as_bytes();
            let ptr = unsafe { libc::malloc(bytes.len() + 1) } as *mut c_char;
            unsafe {
                std::ptr::copy_nonoverlapping(bytes.as_ptr() as *const c_char, ptr, bytes.len());
                *ptr.add(bytes.len()) = 0;
            }
            RawValue {
                kind: 4,
                str: ptr,
                len: bytes.len(),
                ..Default::default()
            }
        }
        Value::Object(h) => RawValue {
            kind: 5,
            handle: *h,
            ..Default::default()
        },
    }
}

fn free_raw(raw: RawValue) {
    if raw.kind == 4 && !raw.str.is_null() {
        unsafe { libc::free(raw.str as *mut c_void) };
    }
}

pub struct Context {
    pub raw: *mut RawContext,
    pub id: usize,
}

unsafe impl Send for Context {}

impl Context {
    pub fn new(heap_bytes: u32, locale: &str) -> Result<Self, JsError> {
        init()?;
        if !locale.is_empty() {
            set_camou_locale(locale);
        }
        unsafe {
            let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
            let quota = mz_thread_stack_size()
                .saturating_sub(256 << 10)
                .max(512 << 10);
            let locale = CString::new(locale).unwrap_or_default();
            let raw = mz_context_new(id, heap_bytes, quota, locale.as_ptr());
            if raw.is_null() {
                return Err(JsError::new("failed to create SpiderMonkey context"));
            }
            contexts().lock().unwrap().insert(id, ContextPtr(raw));
            crate::waa::host::register(id);
            Ok(Self { raw, id })
        }
    }

    pub fn new_global(&mut self, same: u32, timezone: &str) -> Result<u32, JsError> {
        unsafe {
            let tz = CString::new(timezone).unwrap_or_default();
            let handle = mz_global_new(self.raw, same, tz.as_ptr());
            if handle == 0 {
                Err(self.take_error())
            } else {
                Ok(handle)
            }
        }
    }

    pub fn evaluate(
        &mut self,
        global: u32,
        source: &str,
        filename: &str,
    ) -> Result<Value, JsError> {
        unsafe {
            let file = CString::new(filename).unwrap_or_default();
            let mut out = RawValue::default();
            let ok = mz_evaluate(
                self.raw,
                global,
                source.as_ptr() as *const c_char,
                source.len(),
                file.as_ptr(),
                1,
                &mut out,
            );
            if ok {
                Ok(from_raw(self.raw, out))
            } else {
                Err(self.take_error())
            }
        }
    }

    pub fn call(&mut self, func: u32, thisv: u32, args: &[Value]) -> Result<Value, JsError> {
        unsafe {
            let raw_args: Vec<RawValue> = args.iter().map(to_raw).collect();
            let mut out = RawValue::default();
            let ok = mz_call_function(
                self.raw,
                func,
                thisv,
                raw_args.as_ptr(),
                raw_args.len() as i32,
                &mut out,
            );
            for raw in raw_args {
                free_raw(raw);
            }
            if ok {
                Ok(from_raw(self.raw, out))
            } else {
                Err(self.take_error())
            }
        }
    }

    pub fn get(&mut self, object: u32, name: &str) -> Result<Value, JsError> {
        unsafe {
            let name = CString::new(name).unwrap_or_default();
            let mut out = RawValue::default();
            if mz_get_property(self.raw, object, name.as_ptr(), &mut out) {
                Ok(from_raw(self.raw, out))
            } else {
                Err(self.take_error())
            }
        }
    }

    pub fn set(&mut self, object: u32, name: &str, value: &Value) -> Result<(), JsError> {
        unsafe {
            let name = CString::new(name).unwrap_or_default();
            let raw = to_raw(value);
            let ok = mz_set_property(self.raw, object, name.as_ptr(), &raw);
            free_raw(raw);
            if ok {
                Ok(())
            } else {
                Err(self.take_error())
            }
        }
    }

    pub fn new_object(&mut self, global: u32) -> Result<u32, JsError> {
        unsafe {
            let h = mz_new_object(self.raw, global);
            if h == 0 {
                Err(self.take_error())
            } else {
                Ok(h)
            }
        }
    }

    pub fn parse_json(&mut self, global: u32, json: &str) -> Result<Value, JsError> {
        unsafe {
            let mut out = RawValue::default();
            if mz_parse_json(
                self.raw,
                global,
                json.as_ptr() as *const c_char,
                json.len(),
                &mut out,
            ) {
                Ok(from_raw(self.raw, out))
            } else {
                Err(self.take_error())
            }
        }
    }

    pub fn new_native<F>(
        &mut self,
        global: u32,
        name: &str,
        nargs: u32,
        func: F,
    ) -> Result<u32, JsError>
    where
        F: FnMut(&mut Call) -> Result<(), JsError> + Send + 'static,
    {
        unsafe {
            let name = CString::new(name).unwrap_or_default();
            let native = crate::waa::host::push_native(self.id, Box::new(func));
            let h = mz_new_function(self.raw, global, name.as_ptr(), nargs, native);
            if h == 0 {
                Err(self.take_error())
            } else {
                Ok(h)
            }
        }
    }

    pub fn install_host_natives(&mut self, target: u32) -> Result<(), JsError> {
        unsafe {
            if mz_install_host_natives(self.raw, target) {
                Ok(())
            } else {
                Err(self.take_error())
            }
        }
    }

    pub fn install_window_natives(&mut self, global: u32) -> Result<(), JsError> {
        unsafe {
            if mz_install_window_natives(self.raw, global) {
                Ok(())
            } else {
                Err(self.take_error())
            }
        }
    }

    pub fn set_trusted_types(&mut self, registry: u32, block: bool) {
        unsafe { mz_set_trusted_types(self.raw, registry, block) };
    }

    pub fn run_jobs(&mut self) {
        unsafe { mz_run_jobs(self.raw) };
    }

    pub fn clear_kept_objects(&mut self) {
        unsafe { mz_clear_kept_objects(self.raw) };
    }

    pub fn set_microtask_reporter(&mut self, report: u32) {
        unsafe { mz_set_microtask_reporter(self.raw, report) };
    }

    pub fn flush_rejections(&mut self, func: u32) -> Result<(), JsError> {
        unsafe {
            if mz_flush_rejections(self.raw, func) {
                Ok(())
            } else {
                Err(self.take_error())
            }
        }
    }

    pub fn release(&mut self, handle: u32) {
        if handle != 0 {
            unsafe { mz_release(self.raw, handle) };
        }
    }

    pub fn release_value(&mut self, value: &Value) {
        if let Value::Object(h) = value {
            self.release(*h);
        }
    }

    pub fn gc(&mut self, shrink: bool) {
        unsafe { mz_gc(self.raw, shrink) };
    }

    pub fn set_throw_location(&mut self, filename: &str, line: u32, column: u32) {
        unsafe {
            let file = CString::new(filename).unwrap_or_default();
            mz_set_throw_location(self.raw, file.as_ptr(), line, column);
        }
    }

    pub fn take_error(&mut self) -> JsError {
        unsafe {
            let mut ex = RawException {
                message: std::ptr::null_mut(),
                stack: std::ptr::null_mut(),
                filename: std::ptr::null_mut(),
                line: 0,
                column: 0,
                value: 0,
            };
            if mz_take_exception(self.raw, &mut ex) {
                let err = JsError {
                    message: if ex.message.is_null() {
                        String::new()
                    } else {
                        CStr::from_ptr(ex.message).to_string_lossy().into_owned()
                    },
                    stack: if ex.stack.is_null() {
                        String::new()
                    } else {
                        CStr::from_ptr(ex.stack).to_string_lossy().into_owned()
                    },
                    filename: if ex.filename.is_null() {
                        String::new()
                    } else {
                        CStr::from_ptr(ex.filename).to_string_lossy().into_owned()
                    },
                    line: ex.line,
                    column: ex.column,
                    value: ex.value,
                };
                for p in [ex.message, ex.stack, ex.filename] {
                    if !p.is_null() {
                        mz_free(p as *mut c_void);
                    }
                }
                err
            } else {
                JsError::new("SpiderMonkey call failed")
            }
        }
    }
}

impl Drop for Context {
    fn drop(&mut self) {
        unsafe {
            contexts().lock().unwrap().remove(&self.id);
            crate::waa::host::unregister(self.id);
            mz_context_free(self.raw);
        }
    }
}

#[derive(Clone, Copy)]
struct ContextPtr(*mut RawContext);
unsafe impl Send for ContextPtr {}

static NEXT_ID: AtomicUsize = AtomicUsize::new(1);
static CONTEXTS: OnceLock<Mutex<HashMap<usize, ContextPtr>>> = OnceLock::new();

fn contexts() -> &'static Mutex<HashMap<usize, ContextPtr>> {
    CONTEXTS.get_or_init(|| Mutex::new(HashMap::new()))
}

pub fn context_raw(id: usize) -> *mut RawContext {
    contexts()
        .lock()
        .unwrap()
        .get(&id)
        .map(|p| p.0)
        .unwrap_or(std::ptr::null_mut())
}

pub fn request_interrupt_by_id(id: usize) {
    let raw = context_raw(id);
    if !raw.is_null() {
        unsafe { mz_request_interrupt(raw) };
    }
}

/// # Safety
/// Invoked from C++ SpiderMonkey bindings with a valid `call` pointer for context `id`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn mozjs_rust_native(id: usize, native: i32, call: *mut c_void) -> bool {
    unsafe { crate::waa::host::dispatch_native(id, native, call) }
}
