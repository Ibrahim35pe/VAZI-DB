//! Server/protocol integration tests (Phase 8): raw VZP/1 frames,
//! auth/role enforcement, config parsing, anonymous mode, shutdown.

use std::io::Write;
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use vazi_protocol::msg;
use vazi_protocol::{
    encode_frame, read_frame, write_frame, ErrorMessage, Hello, HelloOk, Reader, Writer,
    DEFAULT_MAX_FRAME,
};
use vazi_server::{start, ServerConfig};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir =
        std::env::temp_dir().join(format!("vazi-server-test-{}-{tag}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn config(dir: PathBuf) -> ServerConfig {
    ServerConfig {
        port: 0,
        data_dir: dir,
        pbkdf2_iterations: 1000,
        http_port: Some(0),
        admin_password: Some("server-test-admin-pw".to_string()),
        ..Default::default()
    }
}

fn hello(database: &str, min: u16, max: u16) -> Vec<u8> {
    Hello {
        min_version: min,
        max_version: max,
        database: database.to_string(),
        schema_revision: None,
        client_name: "raw-test".to_string(),
        client_version: "0.1".to_string(),
        allow_retired: false,
    }
    .encode()
}

fn read_error(stream: &mut TcpStream) -> ErrorMessage {
    let frame = read_frame(stream, DEFAULT_MAX_FRAME)
        .unwrap()
        .expect("error frame");
    assert_eq!(frame.msg_type, msg::ERROR);
    ErrorMessage::decode(&frame.payload).unwrap()
}

#[test]
fn config_file_and_validation() {
    let dir = temp_dir("config");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("vazi.toml");
    std::fs::write(
        &path,
        "# comment\n[server]\nhost = \"127.0.0.1\"\nport = 9999\ndata_dir = \"/tmp/x\"\nallow_anonymous = true\nmax_frame = 1048576\n",
    )
    .unwrap();
    let config = ServerConfig::from_file(&path).unwrap();
    assert_eq!(config.port, 9999);
    assert!(config.allow_anonymous);
    assert_eq!(config.max_frame, 1_048_576);
    // Secrets are refused from config files; unknown keys are errors.
    std::fs::write(&path, "admin_password = \"hunter2\"\n").unwrap();
    assert!(ServerConfig::from_file(&path).is_err());
    std::fs::write(&path, "nonsense_key = 1\n").unwrap();
    assert!(ServerConfig::from_file(&path).is_err());
    // Media-storage defaults: 128 MiB BINARY fits every route.
    let defaults = ServerConfig::default();
    assert_eq!(defaults.max_record_bytes, 256 * 1024 * 1024);
    assert_eq!(defaults.max_frame, 160 * 1024 * 1024);
    assert_eq!(defaults.max_request_bytes, 192 * 1024 * 1024);
    assert!(defaults.validate().is_ok());
    std::fs::write(&path, "max_record_bytes = 134217728\n").unwrap();
    assert_eq!(
        ServerConfig::from_file(&path).unwrap().max_record_bytes,
        128 * 1024 * 1024
    );
    // Validation bounds.
    let bad = ServerConfig {
        max_frame: usize::MAX,
        ..Default::default()
    };
    assert!(bad.validate().is_err());
    let bad = ServerConfig {
        max_record_bytes: 2 * 1024 * 1024 * 1024,
        ..Default::default()
    };
    assert!(bad.validate().is_err());
    let bad = ServerConfig {
        max_request_bytes: usize::MAX,
        ..Default::default()
    };
    assert!(bad.validate().is_err());
    let bad = ServerConfig {
        pbkdf2_iterations: 10,
        ..Default::default()
    };
    assert!(bad.validate().is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn no_users_no_admin_password_fails_closed() {
    let dir = temp_dir("failclosed");
    let mut cfg = config(dir.clone());
    cfg.admin_password = None;
    let err = start(cfg).err().expect("must fail closed");
    assert_eq!(err.code.as_u32(), 1010);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn handshake_auth_and_state_machine() {
    let dir = temp_dir("handshake");
    let handle = start(config(dir.clone())).unwrap();
    let addr = handle.addr;

    // Query before HELLO -> protocol error, fatal.
    let mut stream = TcpStream::connect(addr).unwrap();
    let mut w = Writer::new();
    w.string("SELECT 1").values(&[]);
    write_frame(&mut stream, msg::QUERY, &w.buf).unwrap();
    let error = read_error(&mut stream);
    assert_eq!(error.code, 1012);
    assert!(error.fatal);
    drop(stream);

    // Version negotiation failure.
    let mut stream = TcpStream::connect(addr).unwrap();
    write_frame(&mut stream, msg::HELLO, &hello("", 2, 3)).unwrap();
    assert_eq!(read_error(&mut stream).code, 1004);
    drop(stream);

    // Unknown database.
    let mut stream = TcpStream::connect(addr).unwrap();
    write_frame(&mut stream, msg::HELLO, &hello("nope", 1, 1)).unwrap();
    assert_eq!(read_error(&mut stream).code, 6002);
    drop(stream);

    // Happy HELLO, query before AUTH -> 1010 (not fatal), wrong password
    // -> 1010, right password -> AUTH_OK, then query works.
    let mut stream = TcpStream::connect(addr).unwrap();
    write_frame(&mut stream, msg::HELLO, &hello("", 1, 1)).unwrap();
    let frame = read_frame(&mut stream, DEFAULT_MAX_FRAME).unwrap().unwrap();
    assert_eq!(frame.msg_type, msg::HELLO_OK);
    let hello_ok = HelloOk::decode(&frame.payload).unwrap();
    assert_eq!(hello_ok.negotiated_version, 1);
    assert!(hello_ok.auth_required);

    let mut w = Writer::new();
    w.string("SELECT 1").values(&[]);
    write_frame(&mut stream, msg::QUERY, &w.buf).unwrap();
    let error = read_error(&mut stream);
    assert_eq!(error.code, 1010);
    assert!(!error.fatal);

    let mut w = Writer::new();
    w.string("admin").string("wrong-password");
    write_frame(&mut stream, msg::AUTH, &w.buf).unwrap();
    assert_eq!(read_error(&mut stream).code, 1010);

    let mut w = Writer::new();
    w.string("admin").string("server-test-admin-pw");
    write_frame(&mut stream, msg::AUTH, &w.buf).unwrap();
    let frame = read_frame(&mut stream, DEFAULT_MAX_FRAME).unwrap().unwrap();
    assert_eq!(frame.msg_type, msg::AUTH_OK);

    // PING/PONG heartbeat with nonce.
    let mut w = Writer::new();
    w.u64(12345);
    write_frame(&mut stream, msg::PING, &w.buf).unwrap();
    let frame = read_frame(&mut stream, DEFAULT_MAX_FRAME).unwrap().unwrap();
    assert_eq!(frame.msg_type, msg::PONG);
    let mut r = Reader::new(&frame.payload);
    assert_eq!(r.u64().unwrap(), 12345);

    // BYE -> BYE_OK and lease released.
    write_frame(&mut stream, msg::BYE, &[]).unwrap();
    let frame = read_frame(&mut stream, DEFAULT_MAX_FRAME).unwrap().unwrap();
    assert_eq!(frame.msg_type, msg::BYE_OK);
    drop(stream);
    assert!(handle.db.list_sessions().is_empty());
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn bad_magic_and_oversized_frames_rejected() {
    let dir = temp_dir("frames");
    let mut cfg = config(dir.clone());
    cfg.max_frame = 1024;
    let handle = start(cfg).unwrap();

    let mut stream = TcpStream::connect(handle.addr).unwrap();
    stream.write_all(b"NOPE not evp at all........").unwrap();
    let error = read_error(&mut stream);
    assert_eq!(error.code, 1012);
    assert!(error.fatal);
    drop(stream);

    let mut stream = TcpStream::connect(handle.addr).unwrap();
    let big = encode_frame(msg::QUERY, &vec![0u8; 4096]);
    stream.write_all(&big).unwrap();
    let error = read_error(&mut stream);
    assert_eq!(error.code, 1012);
    drop(stream);
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn anonymous_mode_and_graceful_shutdown() {
    let dir = temp_dir("anon");
    let mut cfg = config(dir.clone());
    cfg.allow_anonymous = true;
    cfg.admin_password = None;
    let handle = start(cfg).unwrap();
    let mut stream = TcpStream::connect(handle.addr).unwrap();
    write_frame(&mut stream, msg::HELLO, &hello("", 1, 1)).unwrap();
    let frame = read_frame(&mut stream, DEFAULT_MAX_FRAME).unwrap().unwrap();
    let hello_ok = HelloOk::decode(&frame.payload).unwrap();
    assert!(!hello_ok.auth_required);
    assert_eq!(hello_ok.role, Some(vazi_protocol::Role::Admin));
    // Query without AUTH works in anonymous mode.
    let mut w = Writer::new();
    w.string("CREATE TABLE t (id BIGINT PRIMARY KEY)")
        .values(&[]);
    write_frame(&mut stream, msg::QUERY, &w.buf).unwrap();
    let frame = read_frame(&mut stream, DEFAULT_MAX_FRAME).unwrap().unwrap();
    assert_eq!(frame.msg_type, msg::RESULT_BEGIN);
    drop(stream);
    let addr = handle.addr;
    handle.shutdown(); // graceful: returns, listener closed
    assert!(TcpStream::connect(addr).is_err());
    let _ = std::fs::remove_dir_all(&dir);
}
