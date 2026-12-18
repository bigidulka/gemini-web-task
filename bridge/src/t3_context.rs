//! Attach a T3-launched Pi turn to its source T3 Code MCP authority.
//!
//! The Pi process gets its per-thread T3 MCP endpoint/token from T3 Code in its
//! environment. The bridge never forwards those credentials to the model: it
//! finds the calling local Pi process through the loopback socket, validates
//! its T3 context, and writes a private per-turn file consumed by Dev MCP.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::net::{Ipv4Addr, SocketAddr};
use std::os::unix::fs::MetadataExt;
use std::os::unix::io::AsRawFd;
use std::path::PathBuf;
use std::time::Duration;
use url::{Host, Url};

#[derive(Clone, Serialize, Deserialize)]
pub struct T3Source {
    pub url: String,
    pub token: String,
    pub thread_id: String,
    pub runtime_mode: String,
}

fn valid_token(raw: &str) -> Option<String> {
    let token = raw.strip_prefix("Bearer ").unwrap_or(raw);
    if token.is_empty()
        || token.len() > 4096
        || token.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return None;
    }
    Some(token.to_owned())
}

fn loopback_url(raw: &str) -> Option<String> {
    if raw.len() > 2048 || raw.chars().any(|c| c.is_control()) {
        return None;
    }
    let url = Url::parse(raw).ok()?;
    if url.scheme() != "http"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.path() != "/mcp"
        || url.query().is_some()
        || url.fragment().is_some()
        || url.port().is_none()
    {
        return None;
    }
    let loopback = match url.host()? {
        Host::Ipv4(ip) => ip.is_loopback(),
        Host::Ipv6(ip) => ip.is_loopback(),
        Host::Domain(name) => name == "localhost",
    };
    if !loopback {
        return None;
    }
    Some(url.to_string())
}

fn valid_thread_id(raw: &str) -> Option<String> {
    if raw.is_empty()
        || raw.len() > 512
        || raw.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return None;
    }
    Some(raw.to_owned())
}

fn runtime_mode(raw: Option<&str>) -> String {
    match raw.unwrap_or("") {
        "full-access" | "auto" | "auto-accept-edits" | "approval-required" => {
            raw.unwrap().to_owned()
        }
        _ => "approval-required".to_owned(),
    }
}

fn source_from_values(values: &HashMap<String, String>) -> Option<T3Source> {
    let url = loopback_url(values.get("T3_MCP_URL")?)?;
    let token = valid_token(values.get("T3_MCP_BEARER_TOKEN")?)?;
    let thread_id = valid_thread_id(values.get("T3CODE_THREAD_ID")?)?;
    Some(T3Source {
        url,
        token,
        thread_id,
        runtime_mode: runtime_mode(values.get("T3_PI_RUNTIME_MODE").map(String::as_str)),
    })
}

fn parse_env(raw: &[u8]) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for entry in raw.split(|b| *b == 0) {
        let Ok(text) = std::str::from_utf8(entry) else {
            continue;
        };
        if let Some((key, value)) = text.split_once('=') {
            map.insert(key.to_owned(), value.to_owned());
        }
    }
    map
}

fn parse_proc_addr(raw: &str) -> Option<(u32, u16)> {
    let (ip, port) = raw.split_once(':')?;
    if ip.len() != 8 || port.len() != 4 {
        return None;
    }
    let ip = u32::from_str_radix(ip, 16).ok()?;
    let port = u16::from_str_radix(port, 16).ok()?;
    Some((ip, port))
}

fn parse_tcp_inode(
    table: &str,
    peer: SocketAddr,
    server_ip: Ipv4Addr,
    server_port: u16,
) -> Option<u64> {
    let std::net::IpAddr::V4(peer_ip) = peer.ip() else {
        return None;
    };
    let mut found = None;
    for line in table.lines().skip(1) {
        let fields: Vec<&str> = line.split_whitespace().collect();
        if fields.len() < 10 || fields[3] != "01" {
            continue;
        }
        let Some((local_ip, local_port)) = parse_proc_addr(fields[1]) else {
            continue;
        };
        let Some((remote_ip, remote_port)) = parse_proc_addr(fields[2]) else {
            continue;
        };
        let remote = std::net::Ipv4Addr::from(remote_ip.to_le_bytes());
        let local = std::net::Ipv4Addr::from(local_ip.to_le_bytes());
        if local_port == peer.port()
            && remote_port == server_port
            && local == peer_ip
            && remote == server_ip
        {
            if let Ok(inode) = fields[9].parse::<u64>() {
                if inode > 0 {
                    found = Some(inode);
                }
            }
        }
    }
    found
}

fn is_pi_process(proc_dir: &std::path::Path) -> bool {
    if let Ok(comm) = fs::read_to_string(proc_dir.join("comm")) {
        if comm.trim() == "pi" {
            return true;
        }
    }
    let Ok(cmdline) = fs::read(proc_dir.join("cmdline")) else {
        return false;
    };
    let first = cmdline.split(|b| *b == 0).next().unwrap_or_default();
    let Ok(first) = std::str::from_utf8(first) else {
        return false;
    };
    std::path::Path::new(first)
        .file_name()
        .and_then(|s| s.to_str())
        == Some("pi")
}

fn find_pi_pid_for_inode(inode: u64, proc_root: &std::path::Path) -> Option<u32> {
    let target = format!("socket:[{inode}]");
    let uid = unsafe { libc::geteuid() };
    let mut pids: Vec<u32> = fs::read_dir(proc_root)
        .ok()?
        .flatten()
        .filter_map(|e| e.file_name().to_string_lossy().parse::<u32>().ok())
        .collect();
    pids.sort_unstable();
    for pid in pids {
        let proc_dir: PathBuf = proc_root.join(pid.to_string());
        let Ok(meta) = fs::metadata(&proc_dir) else {
            continue;
        };
        if meta.uid() != uid || !is_pi_process(&proc_dir) {
            continue;
        }
        let Ok(fds) = fs::read_dir(proc_dir.join("fd")) else {
            continue;
        };
        for fd in fds.flatten() {
            if fs::read_link(fd.path())
                .ok()
                .is_some_and(|link| link.to_string_lossy() == target)
            {
                return Some(pid);
            }
        }
    }
    None
}

fn read_proc_source(pid: u32, proc_root: &std::path::Path) -> Option<T3Source> {
    let raw = fs::read(proc_root.join(pid.to_string()).join("environ")).ok()?;
    source_from_values(&parse_env(&raw))
}

fn discover_in(
    proc_root: &std::path::Path,
    tcp_table: &str,
    peer: SocketAddr,
    server_ip: Ipv4Addr,
    server_port: u16,
) -> Option<T3Source> {
    if !peer.ip().is_loopback() || !server_ip.is_loopback() {
        return None;
    }
    let inode = parse_tcp_inode(tcp_table, peer, server_ip, server_port)?;
    let pid = find_pi_pid_for_inode(inode, proc_root)?;
    read_proc_source(pid, proc_root)
}

/// Resolve the local T3 Pi process that owns a loopback HTTP connection.
pub fn discover(peer: SocketAddr, server_ip: Ipv4Addr, server_port: u16) -> Option<T3Source> {
    let table = fs::read_to_string("/proc/net/tcp").ok()?;
    discover_in(
        std::path::Path::new("/proc"),
        &table,
        peer,
        server_ip,
        server_port,
    )
}

fn parse_stat_ppid(stat: &str) -> Option<i32> {
    let (_, after) = stat.rsplit_once(')')?;
    after.split_whitespace().nth(1)?.parse().ok()
}

/// Verify the connected control socket belongs to the real dev_gateway launched
/// by gemini-task-probe.service before sending the T3 credential to it.
pub fn verify_control_server(stream: &std::os::unix::net::UnixStream) -> bool {
    let mut cred: libc::ucred = unsafe { std::mem::zeroed() };
    let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
    let ok = unsafe {
        libc::getsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            &mut cred as *mut _ as *mut libc::c_void,
            &mut len,
        )
    };
    if ok != 0 || cred.uid != unsafe { libc::geteuid() } || cred.pid <= 0 {
        return false;
    }
    let out = match std::process::Command::new("systemctl")
        .args([
            "--user",
            "show",
            "gemini-task-probe.service",
            "-p",
            "MainPID",
            "--value",
        ])
        .output()
    {
        Ok(out) if out.status.success() => out,
        _ => return false,
    };
    let probe_pid: i32 = match String::from_utf8_lossy(&out.stdout).trim().parse() {
        Ok(pid) if pid > 0 => pid,
        _ => return false,
    };
    let stat = match fs::read_to_string(format!("/proc/{}/stat", cred.pid)) {
        Ok(stat) => stat,
        Err(_) => return false,
    };
    if parse_stat_ppid(&stat) != Some(probe_pid) {
        return false;
    }
    let cmdline = fs::read(format!("/proc/{}/cmdline", cred.pid))
        .map(|b| String::from_utf8_lossy(&b).replace('\0', " "))
        .unwrap_or_default();
    cmdline.contains("dev_gateway.py") && cmdline.contains("serve")
}

use std::net::IpAddr;

fn mcp_result_text(content_type: &str, body: &str) -> Option<String> {
    let value: serde_json::Value = if content_type.contains("text/event-stream") {
        let mut selected = None;
        for line in body.lines() {
            let Some(raw) = line.strip_prefix("data:") else {
                continue;
            };
            let raw = raw.trim();
            if raw.is_empty() {
                continue;
            }
            let item: serde_json::Value = serde_json::from_str(raw).ok()?;
            if item.get("id") == Some(&serde_json::json!(2))
                || item.get("result").is_some()
                || item.get("error").is_some()
            {
                selected = Some(item);
            }
        }
        selected?
    } else {
        serde_json::from_str(body).ok()?
    };
    if value.get("error").is_some_and(|e| !e.is_null()) {
        return None;
    }
    let result = value.get("result")?;
    if result.get("isError") == Some(&serde_json::json!(true)) {
        return None;
    }
    let content = result.get("content")?.as_array()?;
    for part in content {
        if part.get("type").and_then(|v| v.as_str()) == Some("text") {
            if let Some(text) = part.get("text").and_then(|v| v.as_str()) {
                return Some(text.to_owned());
            }
        }
    }
    None
}

fn thread_payload_is_child(text: &str, thread_id: &str) -> Option<bool> {
    if thread_id.starts_with("thread:delegated-task:") {
        return Some(true);
    }
    let payload: serde_json::Value = serde_json::from_str(text).ok()?;
    let thread = payload.get("thread")?;
    let parent = thread.get("parentThreadId")?;
    Some(!parent.is_null())
}

fn parse_control_mcp(content_type: &str, body: &str, thread_id: &str) -> Option<bool> {
    let text = mcp_result_text(content_type, body)?;
    thread_payload_is_child(&text, thread_id)
}

/// Query the source T3 thread. Returns true when it is a delegated child or
/// when the check cannot be completed (fail closed for local recursion).
pub async fn is_delegated_child(source: &T3Source) -> bool {
    if source.thread_id.starts_with("thread:delegated-task:") {
        return true;
    }
    let Ok(client) = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(4))
        .build()
    else {
        return true;
    };
    let auth = format!("Bearer {}", source.token);
    let init = client
        .post(&source.url)
        .header("Authorization", &auth)
        .header("Accept", "application/json, text/event-stream")
        .header("Content-Type", "application/json")
        .header("Mcp-Protocol-Version", "2025-06-18")
        .json(&serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "gemini-bridge", "version": "1.0.0"}
            }
        }))
        .send()
        .await;
    let Ok(init) = init else {
        return true;
    };
    let session = init
        .headers()
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let _ = init.text().await;
    let mut req = client
        .post(&source.url)
        .header("Authorization", &auth)
        .header("Accept", "application/json, text/event-stream")
        .header("Content-Type", "application/json")
        .header("Mcp-Protocol-Version", "2025-06-18")
        .json(&serde_json::json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "t3_thread_read",
                "arguments": {
                    "threadId": source.thread_id,
                    "view": "messages",
                    "limit": 1
                }
            }
        }));
    if let Some(session) = session {
        req = req.header("Mcp-Session-Id", session);
    }
    let Ok(response) = req.send().await else {
        return true;
    };
    if !response.status().is_success() {
        return true;
    }
    let content_type = response
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_owned();
    let Ok(body) = response.text().await else {
        return true;
    };
    parse_control_mcp(&content_type, &body, &source.thread_id).unwrap_or(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_t3_env_and_loopback_url() {
        let mut env = HashMap::new();
        env.insert("T3CODE_THREAD_ID".into(), "mcp:launch:abc".into());
        env.insert("T3_MCP_URL".into(), "http://127.0.0.1:3773/mcp".into());
        env.insert("T3_MCP_BEARER_TOKEN".into(), "secret-token".into());
        env.insert("T3_PI_RUNTIME_MODE".into(), "full-access".into());
        let src = source_from_values(&env).unwrap();
        assert_eq!(src.thread_id, "mcp:launch:abc");
        assert_eq!(src.runtime_mode, "full-access");
        assert_eq!(src.token, "secret-token");
        env.insert("T3_MCP_URL".into(), "http://10.0.0.1:3773/mcp".into());
        assert!(source_from_values(&env).is_none());
        env.insert("T3_MCP_URL".into(), "http://127.0.0.1:3773/other".into());
        assert!(source_from_values(&env).is_none());
        env.remove("T3_PI_RUNTIME_MODE");
        env.insert("T3_MCP_URL".into(), "http://127.0.0.1:3773/mcp".into());
        assert_eq!(source_from_values(&env).unwrap().runtime_mode, "approval-required");
    }

    #[test]
    fn resolves_pi_process_from_tcp_table_and_fake_proc() {
        let dir = std::env::temp_dir().join(format!(
            "t3-context-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let pid_dir = dir.join("4242");
        fs::create_dir_all(pid_dir.join("fd")).unwrap();
        fs::write(pid_dir.join("comm"), "pi\n").unwrap();
        let env = b"PATH=/bin\0T3CODE_THREAD_ID=parent-thread\0T3_MCP_URL=http://127.0.0.1:3773/mcp\0T3_MCP_BEARER_TOKEN=secret-token\0T3_PI_RUNTIME_MODE=full-access\0";
        fs::write(pid_dir.join("environ"), env).unwrap();
        std::os::unix::fs::symlink("socket:[12345]", pid_dir.join("fd/3")).unwrap();
        let table = "  sl local rem st\n  0: 0100007F:8B68 0100007F:1F92 01 00000000:00000000 00:00000000 00000000 1000 0 12345 1 0 0 0 0 0\n";
        let peer: SocketAddr = "127.0.0.1:35688".parse().unwrap();
        let src = discover_in(&dir, table, peer, Ipv4Addr::LOCALHOST, 8082).unwrap();
        assert_eq!(src.thread_id, "parent-thread");
        assert_eq!(src.token, "secret-token");
        assert_eq!(src.runtime_mode, "full-access");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn parses_thread_parent_and_stat_ppid() {
        let stat = "1234 (dev (gw)) S 777 1 1 0 -1 4194304";
        assert_eq!(parse_stat_ppid(stat), Some(777));
        let child = r#"{"thread":{"threadId":"t","parentThreadId":"parent"}}"#;
        assert_eq!(thread_payload_is_child(child, "t"), Some(true));
        let top = r#"{"thread":{"threadId":"t","parentThreadId":null}}"#;
        assert_eq!(thread_payload_is_child(top, "t"), Some(false));
        let incomplete = r#"{"thread":{"threadId":"t"}}"#;
        assert_eq!(thread_payload_is_child(incomplete, "t"), None);
        let mcp = r#"{"jsonrpc":"2.0","id":2,"result":{"content":[{"type":"text","text":"{\"thread\":{\"parentThreadId\":\"p\"}}"}]}}"#;
        assert_eq!(parse_control_mcp("application/json", mcp, "t"), Some(true));
    }

    #[test]
    fn finds_client_inode_from_proc_tcp_row() {
        let table = "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n  0: 0100007F:8B68 0100007F:1F5A 01 00000000:00000000 00:00000000 00000000  1000        0 12345 1 0 0 0 0 0\n  1: 0100007F:8B69 0100007F:1F5A 06 00000000:00000000 00:00000000 00000000  1000        0 12346 1 0 0 0 0 0\n";
        // server side is 8082 (0x1F92); use matching remote port for client row
        let table = table.replace("1F5A", "1F92");
        let peer: SocketAddr = "127.0.0.1:35688".parse().unwrap();
        assert_eq!(parse_tcp_inode(&table, peer, Ipv4Addr::LOCALHOST, 0x1F92), Some(12345));
        let wrong_ip: SocketAddr = "127.0.0.2:35688".parse().unwrap();
        assert_eq!(parse_tcp_inode(&table, wrong_ip, Ipv4Addr::LOCALHOST, 0x1F92), None);
        let wrong_port: SocketAddr = "127.0.0.1:35689".parse().unwrap();
        assert_eq!(parse_tcp_inode(&table, wrong_port, Ipv4Addr::LOCALHOST, 0x1F92), None);
        assert_eq!(
            parse_tcp_inode(&table, peer, Ipv4Addr::new(127, 0, 0, 2), 0x1F92),
            None
        );
    }
}
