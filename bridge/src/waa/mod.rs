//! BotGuard / Web App Attestation support for AI Studio's protected RPCs.
//!
//! The Firefox host shape and interpreter bootstrap are ported from
//! Mag1cFall/AIStudio2API (MPL-2.0). No browser process is started: the official
//! interpreter runs in an embedded SpiderMonkey VM.

pub mod challenge;
pub mod host;
pub mod pace;
pub mod runtime;
pub mod url;

pub use challenge::{Challenge, CREATE_URL, PING_URL, REQUEST_KEY, WAA_API_KEY};
pub use runtime::{HostCallbacks, Runtime, WaaError, WaaResult};

/// Shut down SpiderMonkey cleanly before exiting the process (after all
/// `Runtime` instances have been dropped).
pub fn shutdown() {
    crate::mozjs::shutdown();
}
