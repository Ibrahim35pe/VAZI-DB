//! Secure-default transport policy + pre-auth hardening, end to end:
//! plaintext is loopback-only, TLS is mandatory for remote binds
//! (including no PG-wire plaintext downgrade), the explicit
//! `allow_insecure_plaintext_remote` override is the only escape
//! hatch, and failed logins are rate-limited before Argon2 work.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use vazi_protocol::msg;
use vazi_protocol::{read_frame, write_frame, ErrorMessage, Hello, Writer, DEFAULT_MAX_FRAME};
use vazi_server::{start, ServerConfig};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "vazi-security-test-{}-{tag}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn config(dir: PathBuf) -> ServerConfig {
    ServerConfig {
        port: 0,
        data_dir: dir,
        http_port: None,
        // Fast Argon2 for tests (production default is OWASP).
        argon2_m_kib: 64,
        argon2_t_cost: 1,
        argon2_p_lanes: 1,
        admin_password: Some("test-admin-password".to_string()),
        ..Default::default()
    }
}

#[test]
fn validate_refuses_remote_plaintext_accepts_loopback_tls_and_override() {
    let dir = temp_dir("validate");
    // Remote binds without TLS: refused (wildcard, LAN, public,
    // IPv6 wildcard, and hostnames — never trusted via DNS).
    for host in [
        "0.0.0.0",
        "::",
        "192.168.1.10",
        "203.0.113.5",
        "db.example.com",
        "example.internal",
    ] {
        let mut cfg = config(dir.clone());
        cfg.host = host.to_string();
        let err = cfg.validate().unwrap_err();
        assert!(
            err.message.contains("not loopback") && err.message.contains("plaintext"),
            "host {host}: {err}"
        );
        assert!(
            err.message.contains("allow_insecure_plaintext_remote"),
            "error must name the explicit override: {err}"
        );
    }
    // Loopback plaintext: unchanged, accepted.
    for host in [
        "127.0.0.1",
        "127.0.0.53",
        "::1",
        "[::1]",
        "localhost",
        "LOCALHOST",
    ] {
        let mut cfg = config(dir.clone());
        cfg.host = host.to_string();
        cfg.validate()
            .unwrap_or_else(|e| panic!("loopback host {host} refused: {e}"));
    }
    // Remote + TLS configured: accepted.
    let mut cfg = config(dir.clone());
    cfg.host = "0.0.0.0".to_string();
    cfg.tls_self_signed = true;
    cfg.validate().unwrap();
    let mut cfg = config(dir.clone());
    cfg.host = "0.0.0.0".to_string();
    cfg.tls_cert = Some(PathBuf::from("cert.pem"));
    cfg.tls_key = Some(PathBuf::from("key.pem"));
    cfg.validate().unwrap();
    // Remote plaintext + explicit override: accepted (warned at start).
    let mut cfg = config(dir.clone());
    cfg.host = "0.0.0.0".to_string();
    cfg.allow_insecure_plaintext_remote = true;
    cfg.validate().unwrap();
    // Config-file keys parse (and the override defaults off).
    let mut cfg = config(dir.clone());
    assert!(!cfg.allow_insecure_plaintext_remote);
    cfg.set("allow_insecure_plaintext_remote", "true").unwrap();
    assert!(cfg.allow_insecure_plaintext_remote);
    cfg.set("auth_max_concurrent", "2").unwrap();
    assert_eq!(cfg.auth_max_concurrent, 2);
    cfg.set("auth_failure_limit_per_minute", "5").unwrap();
    assert_eq!(cfg.auth_failure_limit_per_minute, 5);
    // Auth limit bounds.
    let mut cfg = config(dir.clone());
    cfg.auth_max_concurrent = 0;
    assert!(cfg.validate().is_err());
    // Outbound replication to a remote primary in plaintext: refused;
    // with a CA (TLS) or the override: accepted.
    let mut cfg = config(dir.clone());
    cfg.replication_id = Some("standby-1".to_string());
    cfg.replication_primary = Some("203.0.113.5:7656".to_string());
    cfg.replication_databases = vec!["vazi".to_string()];
    let err = cfg.validate().unwrap_err();
    assert!(err.message.contains("replication_primary"), "{err}");
    cfg.replication_tls_ca = Some(PathBuf::from("ca.pem"));
    cfg.validate().unwrap();
    cfg.replication_tls_ca = None;
    cfg.allow_insecure_plaintext_remote = true;
    cfg.validate().unwrap();
}

#[test]
fn start_refuses_remote_plaintext_and_serves_loopback_and_override() {
    // Remote plaintext: start() refuses before creating the data dir.
    let dir = temp_dir("start-refused");
    let mut cfg = config(dir.clone());
    cfg.host = "0.0.0.0".to_string();
    let err = match start(cfg) {
        Ok(handle) => {
            handle.shutdown();
            panic!("remote plaintext server started");
        }
        Err(e) => e,
    };
    assert!(err.message.contains("refusing to start"), "{err}");
    assert!(!dir.exists(), "refused start must not create the data dir");

    // Loopback plaintext: starts as before.
    let dir = temp_dir("start-loopback");
    let handle = start(config(dir.clone())).unwrap();
    assert!(handle.addr.ip().is_loopback());
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);

    // Remote plaintext with the explicit override: starts.
    let dir = temp_dir("start-override");
    let mut cfg = config(dir.clone());
    cfg.host = "0.0.0.0".to_string();
    cfg.allow_insecure_plaintext_remote = true;
    let handle = start(cfg).unwrap();
    assert!(handle.addr.ip().is_unspecified());
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

/// Send a plaintext PG startup packet; return the first response
/// message type byte ('R' = auth request, 'E' = error).
fn pg_plaintext_startup(addr: std::net::SocketAddr) -> u8 {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut params = Vec::new();
    for (key, value) in [("user", "admin"), ("database", "vazi")] {
        params.extend_from_slice(key.as_bytes());
        params.push(0);
        params.extend_from_slice(value.as_bytes());
        params.push(0);
    }
    params.push(0);
    let len = (8 + params.len()) as u32;
    let mut packet = Vec::new();
    packet.extend_from_slice(&len.to_be_bytes());
    packet.extend_from_slice(&196608u32.to_be_bytes()); // protocol 3.0
    packet.extend_from_slice(&params);
    stream.write_all(&packet).unwrap();
    let mut buf = [0u8; 1];
    stream.read_exact(&mut buf).unwrap();
    buf[0]
}

#[test]
fn pg_plaintext_downgrade_refused_on_remote_tls_bind_kept_on_loopback() {
    // Remote bind + TLS configured: a client that simply omits
    // SSLRequest must not get a plaintext session.
    let dir = temp_dir("pg-remote-tls");
    let mut cfg = config(dir.clone());
    cfg.host = "0.0.0.0".to_string();
    cfg.tls_self_signed = true;
    cfg.pg_port = Some(0);
    cfg.database = Some("vazi".to_string());
    let handle = start(cfg).unwrap();
    let pg_addr = handle.pg_addr.unwrap();
    // Connect via loopback to the wildcard listener.
    let connect_addr = std::net::SocketAddr::from(([127, 0, 0, 1], pg_addr.port()));
    assert_eq!(
        pg_plaintext_startup(connect_addr),
        b'E',
        "plaintext PG startup on a remote TLS bind must be refused"
    );
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);

    // Loopback bind (TLS available but not required): existing
    // plaintext PG behaviour is preserved.
    let dir = temp_dir("pg-loopback");
    let mut cfg = config(dir.clone());
    cfg.tls_self_signed = true;
    cfg.pg_port = Some(0);
    cfg.database = Some("vazi".to_string());
    let handle = start(cfg).unwrap();
    assert_eq!(
        pg_plaintext_startup(handle.pg_addr.unwrap()),
        b'R',
        "loopback plaintext PG startup must keep working"
    );
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn consensus_remote_without_secret_refused() {
    let dir = temp_dir("consensus-remote");
    let mut cfg = config(dir.clone());
    cfg.consensus = true;
    cfg.consensus_id = Some(1);
    cfg.consensus_listen = Some("0.0.0.0:0".to_string());
    cfg.consensus_peers = Some("1=127.0.0.1:0".to_string());
    // No VAZI_CONSENSUS_SECRET / secret file: plaintext, unauthenticated
    // consensus on a remote address must refuse to start.
    match start(cfg) {
        Ok(handle) => {
            handle.shutdown();
            panic!("remote consensus without secret started");
        }
        Err(e) => assert!(
            e.message.contains("consensus secret"),
            "unexpected error: {e}"
        ),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn vzp_failed_logins_rate_limited() {
    let dir = temp_dir("vzp-ratelimit");
    let mut cfg = config(dir.clone());
    cfg.auth_failure_limit_per_minute = 2;
    let handle = start(cfg).unwrap();

    let attempt = |password: &str| -> Result<(), ErrorMessage> {
        let mut stream = TcpStream::connect(handle.addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let hello = Hello {
            min_version: 1,
            max_version: 1,
            database: String::new(),
            schema_revision: None,
            client_name: "security-test".to_string(),
            client_version: "0.1".to_string(),
            allow_retired: false,
        };
        write_frame(&mut stream, msg::HELLO, &hello.encode()).unwrap();
        let frame = read_frame(&mut stream, DEFAULT_MAX_FRAME).unwrap().unwrap();
        assert_eq!(frame.msg_type, msg::HELLO_OK);
        let mut w = Writer::new();
        w.string("admin").string(password);
        write_frame(&mut stream, msg::AUTH, &w.buf).unwrap();
        let frame = read_frame(&mut stream, DEFAULT_MAX_FRAME).unwrap().unwrap();
        if frame.msg_type == msg::AUTH_OK {
            Ok(())
        } else {
            assert_eq!(frame.msg_type, msg::ERROR);
            Err(ErrorMessage::decode(&frame.payload).unwrap())
        }
    };

    // Two failures exhaust the (admin, 127.0.0.1) bucket...
    for _ in 0..2 {
        let err = attempt("wrong-password").unwrap_err();
        assert_eq!(err.code, 1010, "auth failure code: {err:?}");
    }
    // ...then even the correct password is refused as rate-limited
    // (1013), before any Argon2 work.
    let err = attempt("test-admin-password").unwrap_err();
    assert_eq!(err.code, 1013, "rate-limited code: {err:?}");
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

fn raw_http(addr: std::net::SocketAddr, request: &str) -> String {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream.write_all(request.as_bytes()).unwrap();
    let mut raw = String::new();
    let _ = stream.read_to_string(&mut raw);
    raw
}

#[test]
fn http_ambiguous_framing_and_cross_origin_websocket_refused() {
    let dir = temp_dir("framing");
    let mut cfg = config(dir.clone());
    cfg.http_port = Some(0);
    let handle = start(cfg).unwrap();
    let http = handle.http_addr.unwrap();

    // Duplicate Content-Length (request smuggling shape): 400.
    let raw = raw_http(
        http,
        "POST /v1/query HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 2\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
    );
    assert!(raw.starts_with("HTTP/1.1 400"), "{raw}");
    // Transfer-Encoding + Content-Length: 400.
    let raw = raw_http(
        http,
        "POST /v1/query HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\nContent-Length: 2\r\nConnection: close\r\n\r\n0\r\n\r\n",
    );
    assert!(raw.starts_with("HTTP/1.1 400"), "{raw}");
    // Unsupported Transfer-Encoding is not silently ignored: 400.
    let raw = raw_http(
        http,
        "POST /v1/query HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: gzip\r\nConnection: close\r\n\r\n",
    );
    assert!(raw.starts_with("HTTP/1.1 400"), "{raw}");
    // API responses carry no-store + nosniff.
    let raw = raw_http(
        http,
        "GET /v1/health HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n",
    );
    assert!(raw.starts_with("HTTP/1.1 200"), "{raw}");
    assert!(raw.contains("Cache-Control: no-store"), "{raw}");
    assert!(raw.contains("X-Content-Type-Options: nosniff"), "{raw}");

    // Cross-origin WebSocket handshake: 403 before auth/upgrade.
    let raw = raw_http(
        http,
        &format!(
            "GET /v1/ws HTTP/1.1\r\nHost: {http}\r\nOrigin: http://evil.example\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
        ),
    );
    assert!(raw.starts_with("HTTP/1.1 403"), "{raw}");
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}
