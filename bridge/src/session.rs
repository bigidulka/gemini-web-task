//! HTTP transport shared by both upstreams. Reqwest is used for its mature
//! async streaming, redirect and cookie handling; a Chrome-shaped header set is
//! applied by each caller. No browser process is involved.

pub use crate::account::{chrome_user_agent, firefox_user_agent};
use crate::account::{Cookie, Session};
use crate::protocol::{BridgeError, Result};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::{Client, ClientBuilder};
use std::sync::Arc;
use std::time::Duration;

/// Read an optional upstream proxy URL from `GEMINI_BRIDGE_PROXY` (or standard
/// `HTTPS_PROXY`/`ALL_PROXY`). Never logged because the URL may contain proxy
/// credentials.
fn upstream_proxy() -> Result<Option<reqwest::Proxy>> {
    let raw = std::env::var("GEMINI_BRIDGE_PROXY")
        .ok()
        .filter(|v| !v.trim().is_empty());
    match raw {
        Some(url) => reqwest::Proxy::all(url.trim())
            .map(Some)
            .map_err(|_| BridgeError::Unavailable("invalid GEMINI_BRIDGE_PROXY URL".into())),
        None => Ok(None),
    }
}

pub fn blocking_client(timeout: Duration) -> Result<reqwest::blocking::Client> {
    let mut builder = reqwest::blocking::Client::builder()
        .user_agent(firefox_user_agent())
        .connect_timeout(Duration::from_secs(15))
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none());
    if let Some(proxy) = upstream_proxy()? {
        builder = builder.proxy(proxy);
    }
    builder
        .build()
        .map_err(|e| BridgeError::Unavailable(e.to_string()))
}

pub fn async_client() -> Result<Client> {
    let mut builder = ClientBuilder::new()
        .user_agent(firefox_user_agent())
        .connect_timeout(Duration::from_secs(15))
        .redirect(reqwest::redirect::Policy::limited(8))
        .gzip(true)
        .brotli(true)
        .zstd(true);
    if let Some(proxy) = upstream_proxy()? {
        builder = builder.proxy(proxy);
    }
    builder
        .build()
        .map_err(|e| BridgeError::Unavailable(e.to_string()))
}

#[derive(Clone)]
pub struct Http {
    pub client: Client,
    pub session: Arc<tokio::sync::RwLock<Session>>,
}

impl Http {
    pub fn new(session: Session) -> Result<Self> {
        Ok(Self {
            client: async_client()?,
            session: Arc::new(tokio::sync::RwLock::new(session)),
        })
    }

    pub async fn session(&self) -> Session {
        self.session.read().await.clone()
    }

    pub async fn cookie_header(&self, host: &str, path: &str) -> String {
        self.session.read().await.cookie_header(host, path)
    }

    pub async fn absorb(&self, response: &reqwest::Response) {
        let values: Vec<String> = response
            .headers()
            .get_all(reqwest::header::SET_COOKIE)
            .iter()
            .filter_map(|v| v.to_str().ok().map(str::to_owned))
            .collect();
        if values.is_empty() {
            return;
        }
        let mut session = self.session.write().await;
        for value in values {
            if let Some(host) = response.url().host_str() {
                session.merge_set_cookie(host, &value);
            }
        }
    }

    pub fn headers(&self, entries: &[(&str, String)]) -> Result<HeaderMap> {
        let mut map = HeaderMap::new();
        for (name, value) in entries {
            let name = HeaderName::from_bytes(name.as_bytes())
                .map_err(|e| BridgeError::Internal(e.to_string()))?;
            let value =
                HeaderValue::from_str(value).map_err(|e| BridgeError::Internal(e.to_string()))?;
            map.insert(name, value);
        }
        Ok(map)
    }
}

pub fn cookies_from_pairs(pairs: &[(&str, &str)]) -> Vec<Cookie> {
    pairs
        .iter()
        .map(|(name, value)| Cookie {
            name: (*name).to_owned(),
            value: (*value).to_owned(),
            domain: ".google.com".into(),
            path: "/".into(),
            expires: None,
            http_only: false,
            secure: true,
        })
        .collect()
}
