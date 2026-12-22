//! Shard-channel mTLS: a shard node configured with
//! `shard_tls_*` requires a client certificate chaining to the CA
//! and the coordinator verifies the node's certificate. Proof:
//! correct mTLS routes real SQL; plaintext, no-client-cert TLS and
//! wrong-CA client certificates are all refused at the handshake,
//! before any frame is read. Loopback, one host.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use vazi_server::shard_router::{
    RouterShardMap, ShardMember, ShardRouter, ShardRouterOptions, ShardSqlNode,
    ShardSqlNodeOptions, ShardSqlServer, ShardTls,
};
use vazi_server::ServerConfig;
use vazi_sql::VaziDb;
use vazi_types::Value;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "vazi-shard-mtls-test-{}-{tag}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

struct Pki {
    dir: PathBuf,
    ca: PathBuf,
    node_cert: PathBuf,
    node_key: PathBuf,
    coord_cert: PathBuf,
    coord_key: PathBuf,
    wrong_ca: PathBuf,
    wrong_cert: PathBuf,
    wrong_key: PathBuf,
}

fn make_ca(cn: &str) -> (rcgen::Certificate, rcgen::KeyPair) {
    let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    params.key_usages = vec![
        rcgen::KeyUsagePurpose::KeyCertSign,
        rcgen::KeyUsagePurpose::CrlSign,
    ];
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, cn);
    let key = rcgen::KeyPair::generate().unwrap();
    (params.self_signed(&key).unwrap(), key)
}

fn make_leaf(
    cn: &str,
    sans: Vec<String>,
    eku: rcgen::ExtendedKeyUsagePurpose,
    ca: &rcgen::Certificate,
    ca_key: &rcgen::KeyPair,
) -> (String, String) {
    let mut params = rcgen::CertificateParams::new(sans).unwrap();
    params.extended_key_usages = vec![eku];
    params.key_usages = vec![rcgen::KeyUsagePurpose::DigitalSignature];
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, cn);
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = params.signed_by(&key, ca, ca_key).unwrap();
    (cert.pem(), key.serialize_pem())
}

fn make_pki(dir: PathBuf) -> Pki {
    std::fs::create_dir_all(&dir).unwrap();
    let (ca, ca_key) = make_ca("vazi-shard-ca");
    let (wrong_ca, wrong_ca_key) = make_ca("vazi-wrong-ca");
    let (node_cert, node_key) = make_leaf(
        "node-a",
        vec!["127.0.0.1".to_string(), "localhost".to_string()],
        rcgen::ExtendedKeyUsagePurpose::ServerAuth,
        &ca,
        &ca_key,
    );
    let (coord_cert, coord_key) = make_leaf(
        "coordinator",
        vec![],
        rcgen::ExtendedKeyUsagePurpose::ClientAuth,
        &ca,
        &ca_key,
    );
    let (wrong_cert, wrong_key) = make_leaf(
        "mallory",
        vec![],
        rcgen::ExtendedKeyUsagePurpose::ClientAuth,
        &wrong_ca,
        &wrong_ca_key,
    );
    let write = |name: &str, pem: &str| {
        let path = dir.join(name);
        std::fs::write(&path, pem).unwrap();
        path
    };
    Pki {
        ca: write("ca.pem", &ca.pem()),
        node_cert: write("node-cert.pem", &node_cert),
        node_key: write("node-key.pem", &node_key),
        coord_cert: write("coord-cert.pem", &coord_cert),
        coord_key: write("coord-key.pem", &coord_key),
        wrong_ca: write("wrong-ca.pem", &wrong_ca.pem()),
        wrong_cert: write("wrong-cert.pem", &wrong_cert),
        wrong_key: write("wrong-key.pem", &wrong_key),
        dir,
    }
}

fn router(addr: String, tls: Option<Arc<ShardTls>>) -> ShardRouter {
    let members = vec![ShardMember::new("node-a", addr)];
    let map = RouterShardMap::build(1, 4, 1, 128, &["node-a".to_string()]).unwrap();
    ShardRouter::new(
        map,
        members,
        Vec::new(),
        ShardRouterOptions {
            tls,
            rpc_timeout: Duration::from_secs(3),
            ..Default::default()
        },
    )
    .unwrap()
}

#[test]
fn shard_channel_mtls_accepts_valid_and_refuses_others() {
    let base = temp_dir("e2e");
    let pki = make_pki(base.join("pki"));
    let db = VaziDb::open_named(&base.join("node"), "shard_mtls_node").unwrap();
    let node_tls = vazi_server::tls::load_server_config_with_client_auth(
        &pki.node_cert,
        &pki.node_key,
        Some(&pki.ca),
        true,
    )
    .unwrap();
    let node = Arc::new(
        ShardSqlNode::new(
            "node-a",
            db,
            ShardSqlNodeOptions {
                secret: None,
                tls: Some(node_tls),
                fence_file: None,
            },
        )
        .unwrap(),
    );
    assert!(node.tls_enabled());
    let server = ShardSqlServer::start(node, "127.0.0.1:0", 64, Duration::from_secs(5)).unwrap();
    let addr = server.addr().to_string();

    // Correct mTLS: real routed SQL end to end.
    let good = Arc::new(ShardTls::load(&pki.ca, &pki.coord_cert, &pki.coord_key, None).unwrap());
    let router_good = router(addr.clone(), Some(good));
    router_good
        .create_sharded_table(
            "CREATE TABLE IF NOT EXISTS users (id BIGINT PRIMARY KEY, name TEXT)",
            "id",
        )
        .unwrap();
    let outcome = router_good
        .execute(
            "INSERT INTO users (id, name) VALUES ($1, $2)",
            &[Value::Int64(7), Value::Text("seven".to_string())],
        )
        .unwrap();
    assert_eq!(outcome.rows_affected, 1);
    let outcome = router_good
        .execute("SELECT name FROM users WHERE id = $1", &[Value::Int64(7)])
        .unwrap();
    assert_eq!(outcome.rows.len(), 1);

    // Plaintext coordinator against the mTLS node: refused.
    let router_plain = router(addr.clone(), None);
    assert!(
        router_plain
            .create_sharded_table(
                "CREATE TABLE IF NOT EXISTS nope (id BIGINT PRIMARY KEY)",
                "id"
            )
            .is_err(),
        "plaintext must not reach an mTLS shard node"
    );

    // Wrong-CA client certificate: handshake refused.
    let wrong = Arc::new(ShardTls::load(&pki.ca, &pki.wrong_cert, &pki.wrong_key, None).unwrap());
    let router_wrong = router(addr.clone(), Some(wrong));
    assert!(
        router_wrong
            .execute("SELECT name FROM users WHERE id = $1", &[Value::Int64(7)])
            .is_err(),
        "wrong-CA client certificate must be refused"
    );

    // Coordinator trusting the wrong CA: node certificate refused.
    let wrong_ca =
        Arc::new(ShardTls::load(&pki.wrong_ca, &pki.coord_cert, &pki.coord_key, None).unwrap());
    let router_wrong_ca = router(addr.clone(), Some(wrong_ca));
    assert!(
        router_wrong_ca
            .execute("SELECT name FROM users WHERE id = $1", &[Value::Int64(7)])
            .is_err(),
        "node certificate from another CA must be refused"
    );

    // Raw plaintext frame bytes: no response, connection dropped.
    let mut raw = TcpStream::connect(&addr).unwrap();
    raw.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    raw.write_all(&[0, 0, 0, 4, 1, 16, 0, 0]).unwrap();
    let mut buf = [0u8; 64];
    match raw.read(&mut buf) {
        Ok(0) => {}
        // A TLS alert record (type 21) is the refusal; a shard
        // frame response would start with a length prefix.
        Ok(n) => assert_eq!(buf[0], 21, "plaintext frame got non-alert {n} bytes"),
        Err(_) => {} // reset/timeout after refusal is also a refusal
    }

    // TLS without any client certificate: handshake refused.
    let mut roots = rustls::RootCertStore::empty();
    let ca_pem = std::fs::read_to_string(&pki.ca).unwrap();
    for der in vazi_server::tls::pem_blocks(&ca_pem, "CERTIFICATE") {
        roots
            .add(rustls::pki_types::CertificateDer::from(der))
            .unwrap();
    }
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let client_config = Arc::new(
        rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    );
    let sock = TcpStream::connect(&addr).unwrap();
    sock.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    sock.set_write_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let name = rustls::pki_types::ServerName::try_from("127.0.0.1").unwrap();
    let conn = rustls::ClientConnection::new(client_config, name).unwrap();
    let mut tls = rustls::StreamOwned::new(conn, sock);
    // TLS 1.3: the client side can finish its handshake before
    // the server's client-certificate rejection arrives, so the
    // refusal surfaces on first IO. Either way no frame is served.
    let handshake = tls.conn.complete_io(&mut tls.sock);
    let served = handshake.is_ok()
        && tls.write_all(&[0, 0, 0, 4, 1, 16, 0, 0]).is_ok()
        && tls.flush().is_ok()
        && matches!(tls.read(&mut buf), Ok(n) if n > 0);
    assert!(!served, "TLS without a client certificate must be refused");

    server.shutdown();
    let _ = std::fs::remove_dir_all(&pki.dir);
}

#[test]
fn shard_tls_config_is_all_or_none() {
    let mut config = ServerConfig {
        shard_tls_ca: Some(PathBuf::from("ca.pem")),
        ..Default::default()
    };
    assert!(config.validate().is_err());
    config.shard_tls_cert = Some(PathBuf::from("cert.pem"));
    config.shard_tls_key = Some(PathBuf::from("key.pem"));
    assert!(config.shard_tls_configured());
    assert!(config.validate().is_ok());
}
