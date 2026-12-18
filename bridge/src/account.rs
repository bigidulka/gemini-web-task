//! Google session bootstrap and renewal without a browser.
//!
//! Two sources are supported, in order:
//!
//! 1. Chrome's `Web Data` OAuth refresh token (`token_service`, `MultiBearer`
//!    OAuthMultilogin) — gives a *single-account*, non-DBSC cookie set that works
//!    from a plain HTTP client. This is the preferred path and is how the
//!    service survives cookie rotation.
//! 2. The Chrome cookie jar itself (`Default/Cookies`, AES-128-CBC v10/v11 with
//!    the v24 host hash prefix). Used as a fallback for machines where the
//!    token service is unavailable.
//!
//! No cookie, token or key material is ever logged.

use crate::protocol::{BridgeError, Result};
use aes::Aes128;
use cbc::cipher::{block_padding::Pkcs7, BlockDecryptMut, KeyIvInit};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use sha1::{Digest as _, Sha1};
use sha2::Sha256;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use zeroize::Zeroize;

type Aes128CbcDec = cbc::Decryptor<Aes128>;

pub const DEFAULT_PROFILE: &str = "~/.cache/agent-browser-chrome-profile";

/// Log-safe form of an account address: enough to tell two accounts apart, never
/// the address itself (`j***@gmail.com`).
pub fn masked(email: &str) -> String {
    let (local, domain) = email.split_once('@').unwrap_or((email, ""));
    let first = local.chars().next().map(String::from).unwrap_or_default();
    if domain.is_empty() {
        format!("{first}***")
    } else {
        format!("{first}***@{domain}")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Zeroize)]
#[zeroize(drop)]
pub struct Cookie {
    pub name: String,
    pub value: String,
    pub domain: String,
    #[serde(default = "root_path")]
    pub path: String,
    #[serde(default)]
    pub expires: Option<i64>,
    #[serde(default)]
    pub http_only: bool,
    #[serde(default = "default_true")]
    pub secure: bool,
}
fn root_path() -> String {
    "/".into()
}
fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Session {
    pub email: String,
    pub gaia_id: String,
    pub auth_user: u32,
    pub cookies: Vec<Cookie>,
    /// Set when the session came from OAuthMultilogin rather than the jar.
    pub single_account: bool,
}

impl Session {
    pub fn cookie_header(&self, host: &str, path: &str) -> String {
        let now = now_unix();
        let mut selected: Vec<&Cookie> = self
            .cookies
            .iter()
            .filter(|c| cookie_matches(c, host, path, now))
            .collect();
        selected.sort_by_key(|c| std::cmp::Reverse(c.path.len()));
        let mut seen = std::collections::HashSet::new();
        selected
            .into_iter()
            .filter(|c| seen.insert((&c.name, &c.domain, &c.path)))
            .map(|c| format!("{}={}", c.name, c.value))
            .collect::<Vec<_>>()
            .join("; ")
    }

    pub fn get(&self, name: &str) -> Option<&str> {
        self.cookies
            .iter()
            .filter(|c| c.name == name)
            .max_by_key(|c| c.domain.len())
            .map(|c| c.value.as_str())
    }

    pub fn merge_set_cookie(&mut self, host: &str, set_cookie: &str) {
        let Ok(parsed) = cookie::Cookie::parse(set_cookie) else {
            return;
        };
        let name = parsed.name().to_owned();
        let value = parsed.value().to_owned();
        // cookie::Cookie::domain strips the leading dot. Our jar uses it to distinguish domain cookies.
        let domain = match parsed.domain() {
            Some(d) if host == d || host.ends_with(&format!(".{d}")) => format!(".{d}"),
            Some(_) => return,
            None => host.to_owned(),
        };
        let path = parsed
            .path()
            .map(str::to_owned)
            .unwrap_or_else(|| "/".into());
        let expires = parsed.max_age().map(|a| now_unix() + a.whole_seconds());
        if let Some(existing) = self
            .cookies
            .iter_mut()
            .find(|c| c.name == name && c.domain == domain && c.path == path)
        {
            existing.value = value;
            existing.expires = expires;
        } else {
            self.cookies.push(Cookie {
                name,
                value,
                domain,
                path,
                expires,
                http_only: parsed.http_only().unwrap_or(false),
                secure: parsed.secure().unwrap_or(true),
            });
        }
    }

    pub fn sapisid_authorization(&self, origin: &str) -> String {
        let ts = now_unix();
        [
            ("SAPISIDHASH", "SAPISID"),
            ("SAPISID1PHASH", "__Secure-1PAPISID"),
            ("SAPISID3PHASH", "__Secure-3PAPISID"),
        ]
        .into_iter()
        .filter_map(|(label, name)| {
            let value = self.get(name)?;
            let mut hasher = Sha1::new();
            hasher.update(format!("{ts} {value} {origin}"));
            let digest = hex_lower(&hasher.finalize());
            Some(format!("{label} {ts}_{digest}"))
        })
        .collect::<Vec<_>>()
        .join(" ")
    }
}

fn cookie_matches(cookie: &Cookie, host: &str, path: &str, now: i64) -> bool {
    if cookie.expires.is_some_and(|e| e > 0 && e < now) {
        return false;
    }
    if cookie.secure
        && !host.ends_with("google.com")
        && !host.ends_with("googleapis.com")
        && !host.ends_with("googleusercontent.com")
    {
        // Secure cookies are only sent over https; all our targets are https.
    }
    let domain_ok = if let Some(domain) = cookie.domain.strip_prefix('.') {
        host == domain || host.ends_with(&format!(".{domain}"))
    } else {
        host == cookie.domain
    };
    domain_ok && path.starts_with(&cookie.path)
}

pub fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

fn hex_lower(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[derive(Debug, Clone, Serialize)]
pub struct AccountReport {
    pub email: String,
    pub gaia_id: String,
    pub auth_user: u32,
    pub cookie_count: usize,
    pub oauth_available: bool,
    pub single_account: bool,
    pub gemini_web_ok: bool,
    pub ai_studio_ok: bool,
}

pub struct AccountStore {
    pub profile: PathBuf,
    pub email: String,
}

impl AccountStore {
    pub fn new(profile: &str, email: Option<&str>) -> Result<Self> {
        let profile = PathBuf::from(shellexpand(profile));
        let email = email.map(str::to_ascii_lowercase).unwrap_or_default();
        if email.is_empty() {
            return Err(BridgeError::Auth(
                "no Google account configured: pass --account/--accounts or GEMINI_BRIDGE_ACCOUNT"
                    .into(),
            ));
        }
        Ok(Self { profile, email })
    }

    pub fn gaia_id(&self) -> Result<String> {
        let prefs = self.profile.join("Default/Preferences");
        let text = std::fs::read_to_string(&prefs)
            .map_err(|e| BridgeError::Auth(format!("cannot read {}: {e}", prefs.display())))?;
        let json: serde_json::Value = serde_json::from_str(&text)
            .map_err(|e| BridgeError::Auth(format!("bad Preferences: {e}")))?;
        json.get("account_info")
            .and_then(|v| v.as_array())
            .into_iter()
            .flatten()
            .find(|a| {
                a.get("email")
                    .and_then(|v| v.as_str())
                    .map(|e| e.eq_ignore_ascii_case(&self.email))
                    .unwrap_or(false)
            })
            .and_then(|a| a.get("gaia").and_then(|v| v.as_str()))
            .map(str::to_owned)
            .ok_or_else(|| {
                BridgeError::Auth(format!(
                    "{} is not signed in to Chrome profile {}",
                    masked(&self.email),
                    self.profile.display()
                ))
            })
    }

    pub fn oauth_cookies(&self) -> Result<Vec<Cookie>> {
        let gaia = self.gaia_id()?;
        let snapshot = TempSnapshot::create(&self.profile.join("Default/Web Data"))?;
        let token = self.refresh_token(&gaia, snapshot.path())?;
        drop(snapshot);
        Self::multilogin_cookies(&token, &gaia)
    }

    /// Single-account probes must not copy browser databases or fall back to
    /// another signed-in account. Only read an idle rollback-journal database.
    pub fn readonly_oauth_session(&self) -> Result<Session> {
        let gaia = self.gaia_id()?;
        let db = self.profile.join("Default/Web Data");
        // Chrome keeps an exclusive lock. Pin a read-only view for this one
        // SELECT only, rejecting a live journal, WAL or concurrent change.
        let idle = || {
            let busy = ["Web Data-journal", "Web Data-wal"].iter().any(|name| {
                match db.with_file_name(name).metadata() {
                    Ok(m) => m.len() > 0,
                    Err(e) => e.kind() != std::io::ErrorKind::NotFound,
                }
            });
            if busy {
                return Err(BridgeError::Auth("Web Data is busy".into()));
            }
            db.metadata()
                .and_then(|m| m.modified())
                .map_err(|_| BridgeError::Auth("Web Data missing".into()))
        };
        let before = idle()?;
        let mut uri = url::Url::from_file_path(&db)
            .map_err(|_| BridgeError::Auth("absolute profile required".into()))?;
        uri.set_query(Some("mode=ro&immutable=1"));
        let token = self.refresh_token(&gaia, Path::new(uri.as_str()))?;
        if idle()? != before {
            return Err(BridgeError::Auth("Web Data changed".into()));
        }
        let cookies = Self::multilogin_cookies(&token, &gaia)?;
        Ok(Session {
            email: self.email.clone(),
            gaia_id: gaia,
            auth_user: 0,
            cookies,
            single_account: true,
        })
    }

    fn multilogin_cookies(token: &str, gaia: &str) -> Result<Vec<Cookie>> {
        let body = oauth_multilogin(token, gaia)?;
        let mut cookies = Vec::new();
        for c in body
            .get("cookies")
            .and_then(|v| v.as_array())
            .into_iter()
            .flatten()
        {
            let Some(name) = c.get("name").and_then(|v| v.as_str()) else {
                continue;
            };
            let Some(value) = c.get("value").and_then(|v| v.as_str()) else {
                continue;
            };
            cookies.push(Cookie {
                name: name.to_owned(),
                value: value.to_owned(),
                domain: c
                    .get("domain")
                    .and_then(|v| v.as_str())
                    .unwrap_or(".google.com")
                    .to_owned(),
                path: c
                    .get("path")
                    .and_then(|v| v.as_str())
                    .unwrap_or("/")
                    .to_owned(),
                expires: c
                    .get("maxAge")
                    .and_then(|v| v.as_i64())
                    .map(|age| now_unix() + age),
                http_only: c
                    .get("isHttpOnly")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false),
                secure: c.get("isSecure").and_then(|v| v.as_bool()).unwrap_or(true),
            });
        }
        if cookies.is_empty() {
            return Err(BridgeError::Auth(
                "OAuthMultilogin returned no cookies".into(),
            ));
        }
        Ok(cookies)
    }

    pub fn session(&self) -> Result<Session> {
        let gaia = self.gaia_id()?;
        match self.oauth_cookies() {
            Ok(cookies) => Ok(Session {
                email: self.email.clone(),
                gaia_id: gaia,
                auth_user: 0,
                cookies,
                single_account: true,
            }),
            Err(oauth_err) => {
                let cookies = self.chrome_cookies()?;
                if cookies.is_empty() {
                    return Err(oauth_err);
                }
                Ok(Session {
                    email: self.email.clone(),
                    gaia_id: gaia,
                    auth_user: 0,
                    cookies,
                    single_account: false,
                })
            }
        }
    }

    fn refresh_token(&self, gaia: &str, db: &Path) -> Result<String> {
        let encrypted = {
            let conn = Connection::open_with_flags(
                db,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_URI,
            )
            .map_err(|e| BridgeError::Auth(format!("open Web Data: {e}")))?;
            let service = format!("AccountId-{gaia}");
            let mut stmt = conn
                .prepare("SELECT encrypted_token FROM token_service WHERE service = ?1")
                .map_err(|e| BridgeError::Auth(e.to_string()))?;
            stmt.query_row([&service], |row| row.get::<_, Vec<u8>>(0))
                .map_err(|_| {
                    BridgeError::Auth(format!("no OAuth token for {}", masked(&self.email)))
                })?
        };
        let plain = decrypt_chrome_value(&encrypted, Some(".google.com"))?;
        let token = String::from_utf8(plain)
            .map_err(|_| BridgeError::Auth("OAuth token is not UTF-8".into()))?;
        if !token.starts_with("1//") {
            return Err(BridgeError::Auth(
                "OAuth token is not a Chrome v11 refresh token".into(),
            ));
        }
        Ok(token)
    }

    pub fn chrome_cookies(&self) -> Result<Vec<Cookie>> {
        let db = self.profile.join("Default/Cookies");
        let snapshot = TempSnapshot::create(&db)?;
        let conn = Connection::open_with_flags(
            snapshot.path(),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .map_err(|e| BridgeError::Auth(format!("open Cookies: {e}")))?;
        let version: i64 = conn
            .query_row("SELECT value FROM meta WHERE key='version'", [], |r| {
                let v: String = r.get(0)?;
                Ok(v.parse().unwrap_or(0))
            })
            .unwrap_or(0);
        let mut stmt = conn.prepare("SELECT host_key, path, name, value, encrypted_value, expires_utc, is_httponly, is_secure FROM cookies WHERE host_key LIKE '%google.com%'")
            .map_err(|e| BridgeError::Auth(e.to_string()))?;
        let rows = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, Vec<u8>>(4)?,
                    row.get::<_, i64>(5)?,
                    row.get::<_, bool>(6)?,
                    row.get::<_, bool>(7)?,
                ))
            })
            .map_err(|e| BridgeError::Auth(e.to_string()))?;
        let mut cookies = Vec::new();
        for row in rows.flatten() {
            let (host, path, name, value, encrypted, expires_utc, http_only, secure) = row;
            let value = if !value.is_empty() {
                value
            } else if encrypted.is_empty() {
                continue;
            } else {
                match decrypt_chrome_value(&encrypted, Some(&host)) {
                    Ok(plain) => String::from_utf8_lossy(&plain).into_owned(),
                    Err(_) => continue,
                }
            };
            let expires = if expires_utc > 0 {
                Some((expires_utc / 1_000_000) - 11_644_473_600)
            } else {
                None
            };
            let _ = version;
            cookies.push(Cookie {
                name,
                value,
                domain: host,
                path,
                expires,
                http_only,
                secure,
            });
        }
        drop(stmt);
        drop(conn);
        drop(snapshot);
        Ok(cookies)
    }
}

/// A private copy of a live Chrome SQLite database.
///
/// Chrome keeps the original locked and rewrites `-wal`/`-shm` under the running
/// browser, so reads happen on a snapshot. The snapshot contains token/cookie
/// rows, therefore it lives in a `0700` directory, every file is `0600`, and the
/// directory is removed on drop — including when the caller returns early or
/// panics mid-query.
#[derive(Debug)]
pub struct TempSnapshot {
    dir: PathBuf,
    path: PathBuf,
}

impl TempSnapshot {
    pub fn create(source: &Path) -> Result<Self> {
        Self::create_in(&std::env::temp_dir(), source)
    }

    /// Build under `base`. The guard owns the directory from the moment it is
    /// created, so every later failure (chmod, copy, sidecar copy) drops it and
    /// removes the copy — no plaintext cookie/token rows are left behind.
    fn create_in(base: &Path, source: &Path) -> Result<Self> {
        let dir = base.join(format!("gub-sqlite-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir)
            .map_err(|e| BridgeError::Internal(format!("snapshot dir: {e}")))?;
        let mut guard = Self {
            dir,
            path: PathBuf::new(),
        };
        restrict(&guard.dir, 0o700)?;
        guard.path = guard.dir.join(
            source
                .file_name()
                .unwrap_or_else(|| std::ffi::OsStr::new("snapshot")),
        );
        let target = guard.path.clone();
        std::fs::copy(source, &target)
            .map_err(|e| BridgeError::Auth(format!("copy {}: {e}", source.display())))?;
        restrict(&target, 0o600)?;
        for suffix in ["-wal", "-shm", "-journal"] {
            let side = PathBuf::from(format!("{}{}", source.display(), suffix));
            if !side.exists() {
                continue;
            }
            let side_target = PathBuf::from(format!("{}{}", target.display(), suffix));
            if std::fs::copy(&side, &side_target).is_ok() {
                restrict(&side_target, 0o600)?;
            }
        }
        Ok(guard)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempSnapshot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn restrict(path: &Path, mode: u32) -> Result<()> {
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
        .map_err(|e| BridgeError::Internal(format!("chmod {}: {e}", path.display())))
}

fn keyring_password() -> String {
    for attrs in [
        &["application", "chrome"][..],
        &[
            "application",
            "chrome",
            "xdg:schema",
            "chrome_libsecret_os_crypt_password_v2",
        ][..],
    ] {
        if let Ok(out) = Command::new("secret-tool")
            .arg("lookup")
            .args(attrs)
            .output()
        {
            if out.status.success() {
                let text = String::from_utf8_lossy(&out.stdout).trim().to_owned();
                if !text.is_empty() {
                    return text;
                }
            }
        }
    }
    "peanuts".into()
}

fn derive_key(password: &str) -> [u8; 16] {
    let mut key = [0u8; 16];
    pbkdf2::pbkdf2_hmac::<Sha1>(password.as_bytes(), b"saltysalt", 1, &mut key);
    key
}

pub fn decrypt_chrome_value(encrypted: &[u8], host: Option<&str>) -> Result<Vec<u8>> {
    if encrypted.len() < 4 {
        return Err(BridgeError::Auth("empty encrypted value".into()));
    }
    let (prefix, payload) = encrypted.split_at(3);
    if prefix != b"v10" && prefix != b"v11" {
        return Ok(payload.to_vec());
    }
    let key = derive_key(&keyring_password());
    let decryptor = Aes128CbcDec::new(&key.into(), &[b' '; 16].into());
    let plain = decryptor
        .decrypt_padded_vec_mut::<Pkcs7>(payload)
        .map_err(|_| BridgeError::Auth("cannot decrypt Chrome value".into()))?;
    if let Some(host) = host {
        if plain.len() >= 32 {
            let mut hasher = Sha256::new();
            hasher.update(host.as_bytes());
            if plain[..32] == hasher.finalize()[..] {
                return Ok(plain[32..].to_vec());
            }
        }
    }
    Ok(plain)
}

pub fn oauth_multilogin(refresh_token: &str, gaia: &str) -> Result<serde_json::Value> {
    let client = crate::session::blocking_client(Duration::from_secs(30))?;
    let response = client
        .post("https://accounts.google.com/oauth/multilogin?source=ChromiumAccountReconcilorDice&reuseCookies=0")
        .header("Authorization", format!("MultiBearer {refresh_token}:{gaia}"))
        .header("Content-Type", "application/x-www-form-urlencoded")
        .header("Sec-Fetch-Site", "none")
        .header("Sec-Fetch-Mode", "no-cors")
        .header("Sec-Fetch-Dest", "empty")
        .header("User-Agent", chrome_user_agent())
        .header("Accept-Language", "en-US,en;q=0.9")
        .body(" ")
        .send()
        .map_err(|e| BridgeError::Auth(format!("OAuthMultilogin failed: {e}")))?;
    if !response.status().is_success() {
        return Err(BridgeError::Auth(format!(
            "OAuthMultilogin returned HTTP {}",
            response.status()
        )));
    }
    let text = response
        .text()
        .map_err(|e| BridgeError::Auth(e.to_string()))?;
    let stripped = text
        .strip_prefix(")]}'")
        .map(|s| s.trim_start_matches(['\r', '\n']))
        .unwrap_or(&text);
    serde_json::from_str(stripped)
        .map_err(|e| BridgeError::Auth(format!("OAuthMultilogin response: {e}")))
}

/// Chromium UA for the OAuthMultilogin cookie reconciliation flow only, which
/// impersonates Chrome's AccountReconcilorDice source.
pub fn chrome_user_agent() -> &'static str {
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36"
}

/// Single browser identity for every AI Studio / WAA request, matching the WAA
/// fingerprint profile and AIStudio2API's `publicDiscoveryUserAgent`.
pub fn firefox_user_agent() -> &'static str {
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:158.0) Gecko/20100101 Firefox/158.0"
}

fn shellexpand(path: &str) -> String {
    if let Some(rest) = path.strip_prefix("~/") {
        let _ = rest;
        format!(
            "{}{}",
            std::env::var("HOME").unwrap_or_default(),
            &path[1..]
        )
    } else if path == "~" {
        std::env::var("HOME").unwrap_or_default()
    } else {
        path.to_owned()
    }
}

pub async fn check(profile: &str, account: Option<&str>) -> Result<AccountReport> {
    let store = AccountStore::new(profile, account)?;
    let gaia = store.gaia_id()?;
    let session = store.session()?;
    Ok(AccountReport {
        email: session.email,
        gaia_id: gaia,
        auth_user: session.auth_user,
        cookie_count: session.cookies.len(),
        oauth_available: session.single_account,
        single_account: session.single_account,
        gemini_web_ok: false,
        ai_studio_ok: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt as _;

    #[test]
    fn host_and_domain_cookies_survive_sign_in_redirects() {
        let mut s = Session::default();
        s.merge_set_cookie("www.google.com", "demo=one; Domain=.google.com; Path=/");
        s.merge_set_cookie("www.google.com", "demo=two; Domain=google.com; Path=/");
        s.merge_set_cookie("www.google.com", "local=only; Path=/");
        assert_eq!(s.cookie_header("gemini.google.com", "/app"), "demo=two");
        assert!(s.cookie_header("www.google.com", "/").contains("local=only"));
    }

    #[test]
    fn temp_snapshot_is_private_and_removed_on_drop() {
        let source_dir = std::env::temp_dir().join(format!("gub-src-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&source_dir).unwrap();
        let source = source_dir.join("Web Data");
        std::fs::write(&source, b"not really sqlite").unwrap();

        let dir;
        {
            let snapshot = TempSnapshot::create(&source).unwrap();
            dir = snapshot.path().parent().unwrap().to_path_buf();
            assert!(dir.exists());
            #[cfg(unix)]
            {
                let copy_mode = std::fs::metadata(snapshot.path())
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777;
                let dir_mode = std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777;
                assert_eq!(copy_mode, 0o600, "snapshot copy must not be world readable");
                assert_eq!(dir_mode, 0o700);
            }
        }
        assert!(
            !dir.exists(),
            "snapshot directory must not survive the guard"
        );

        // Early return / error path: dropping right after a failed open still cleans up.
        let snapshot = TempSnapshot::create(&source).unwrap();
        let dir = snapshot.path().parent().unwrap().to_path_buf();
        drop(Connection::open_with_flags(
            snapshot.path(),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        ));
        drop(snapshot);
        assert!(!dir.exists());

        std::fs::remove_dir_all(&source_dir).ok();
    }

    #[test]
    fn temp_snapshot_is_removed_when_the_copy_fails() {
        // The guard must be armed before the first fallible step: a missing
        // source file used to leave the (empty) directory behind.
        let base = std::env::temp_dir().join(format!("gub-base-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&base).unwrap();
        let missing = base.join("incoming").join("Web Data");
        let err = TempSnapshot::create_in(&base, &missing)
            .expect_err("a missing source must fail the copy");
        assert!(matches!(err, BridgeError::Auth(_)), "got {err:?}");
        let leftovers: Vec<_> = std::fs::read_dir(&base)
            .unwrap()
            .flatten()
            .map(|e| e.file_name())
            .collect();
        assert!(
            leftovers.is_empty(),
            "no snapshot dir may survive a failed copy: {leftovers:?}"
        );
        std::fs::remove_dir_all(&base).ok();
    }

    #[test]
    fn masking_never_leaks_the_address() {
        let masked = masked("someone@example.com");
        assert!(!masked.contains("someone"));
        assert!(masked.starts_with("s***@"), "got {masked}");
    }
}
