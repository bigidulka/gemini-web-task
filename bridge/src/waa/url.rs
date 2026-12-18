//! WHATWG URL helpers used by the BotGuard host. Ported from AIStudio2API
//! `internal/waa/url.go`; the Rust `url` crate implements the same standard.

use serde_json::{json, Value};
use url::Url;

pub fn parse_url(input: &str, base: Option<&str>) -> Option<Value> {
    let parsed = match base {
        Some(base) => Url::parse(base).ok()?.join(input).ok()?,
        None => Url::parse(input).ok()?,
    };
    Some(record(&parsed))
}

pub fn update_url(href: &str, field: &str, value: &str) -> Option<Value> {
    let mut url = Url::parse(href).ok()?;
    match field {
        "href" => url = Url::parse(value).ok()?,
        "protocol" => {
            let _ = url.set_scheme(value);
        }
        "username" => {
            let _ = url.set_username(value);
        }
        "password" => {
            let _ = url.set_password(Some(value));
        }
        "host" => {
            let _ = url.set_host(Some(value));
        }
        "hostname" => {
            let _ = url.set_host(Some(value));
        }
        "port" => {
            let _ = url.set_port(value.parse().ok());
        }
        "pathname" => url.set_path(value),
        "search" => url.set_query(Some(value.trim_start_matches('?'))),
        "hash" => url.set_fragment(Some(value.trim_start_matches('#'))),
        _ => {}
    }
    Some(record(&url))
}

pub fn record(url: &Url) -> Value {
    let port = url.port().map(|p| p.to_string()).unwrap_or_default();
    let host = match url.host_str() {
        Some(host) if port.is_empty() => host.to_owned(),
        Some(host) => format!("{host}:{port}"),
        None => String::new(),
    };
    json!({
        "href": url.as_str(),
        "origin": origin(url),
        "protocol": format!("{}:", url.scheme()),
        "username": url.username(),
        "password": url.password().unwrap_or_default(),
        "host": host,
        "hostname": url.host_str().unwrap_or_default(),
        "port": port,
        "pathname": url.path(),
        "search": url.query().map(|q| format!("?{q}")).unwrap_or_default(),
        "hash": url.fragment().map(|f| format!("#{f}")).unwrap_or_default(),
    })
}

fn origin(url: &Url) -> Value {
    match url.scheme() {
        "http" | "https" | "ws" | "wss" | "ftp" => {
            Value::String(url.origin().ascii_serialization())
        }
        "blob" => Url::parse(url.path())
            .map(|u| origin(&u))
            .unwrap_or(Value::String("null".into())),
        _ => Value::String("null".into()),
    }
}

pub fn location_profile(raw: &str) -> Value {
    Url::parse(raw)
        .map(|u| record(&u))
        .unwrap_or_else(|_| json!({"href": raw}))
}
