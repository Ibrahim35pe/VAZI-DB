//! WP-6 KV-channel mTLS: a shard node configured with cluster TLS
//! requires a coordinator client certificate chaining to the CA,
//! and the coordinator verifies the node's certificate. Proof:
//! correct mTLS (with the shared secret still enforced on top)
//! serves real RPCs directly and through `NetworkCluster`;
//! plaintext, no-client-cert TLS, wrong-CA client certificates and
//! a coordinator trusting the wrong CA are all refused before any
//! frame is served; partial TLS configuration is a startup error;
//! plaintext deployments without TLS config keep working.
//! Loopback, one host.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use vazi_cluster::{
    ClusterTlsConfig, MemberAddr, NetworkCluster, NetworkClusterOptions, Node, Record,
    RemoteShardNode, ShardConfig, ShardNode, ShardNodeServer, ShardNodeServerOptions,
};

static COUNTER: AtomicU64 = AtomicU64::new(0);
const SECRET: &str = "cluster-mtls-test-secret";

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "vazi-cluster-mtls-test-{}-{tag}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

struct Pki {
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
    let (ca, ca_key) = make_ca("vazi-cluster-ca");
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
    }
}

fn node_tls(pki: &Pki) -> ClusterTlsConfig {
    ClusterTlsConfig {
        ca_path: pki.ca.clone(),
        cert_path: pki.node_cert.clone(),
        key_path: pki.node_key.clone(),
        server_name: None,
    }
}

fn coord_tls(pki: &Pki) -> ClusterTlsConfig {
    ClusterTlsConfig {
        ca_path: pki.ca.clone(),
        cert_path: pki.coord_cert.clone(),
        key_path: pki.coord_key.clone(),
        server_name: None,
    }
}

fn start_mtls_node(base: &std::path::Path, pki: &Pki) -> ShardNodeServer {
    let node = Node::open("node-a", &base.join("node-a")).unwrap();
    let server = ShardNodeServer::start(
        node,
        "127.0.0.1:0",
        ShardNodeServerOptions {
            secret: Some(SECRET.to_string()),
            tls: Some(node_tls(pki)),
            ..ShardNodeServerOptions::default()
        },
    )
    .unwrap();
    assert!(server.tls_enabled());
    server
}

fn stub(addr: &str, secret: Option<String>) -> RemoteShardNode {
    RemoteShardNode::new("node-a", addr.to_string(), secret, Duration::from_secs(3))
}

fn record(key: &str, value: &[u8], version: u64) -> Record {
    Record {
        key: key.to_string(),
        value: value.to_vec(),
        version,
        epoch: 1,
        deleted: false,
    }
}

#[test]
fn kv_channel_mtls_accepts_valid_and_refuses_others() {
    let base = temp_dir("e2e");
    let pki = make_pki(base.join("pki"));
    let server = start_mtls_node(&base, &pki);
    let addr = server.addr().to_string();

    // Correct mTLS + secret: real RPCs end to end.
    let good = stub(&addr, Some(SECRET.to_string()))
        .with_tls(&coord_tls(&pki))
        .unwrap();
    assert!(good.tls_enabled());
    let status = good.hello().unwrap();
    assert_eq!(status.id, "node-a");
    assert!(good.put_record(&record("k:1", b"one", 1)).unwrap());
    let got = good.get_record("k:1").unwrap().unwrap();
    assert_eq!(got.value, b"one");

    // Correct mTLS, wrong secret: the secret is still enforced
    // inside the encrypted channel.
    let bad_secret = stub(&addr, Some("wrong".to_string()))
        .with_tls(&coord_tls(&pki))
        .unwrap();
    assert!(
        bad_secret.put_record(&record("k:evil", b"x", 2)).is_err(),
        "wrong secret over mTLS must be refused"
    );

    // Plaintext client (even with the right secret): refused, and
    // nothing it tried to write landed.
    let plain = stub(&addr, Some(SECRET.to_string()));
    assert!(!plain.tls_enabled());
    assert!(
        plain.put_record(&record("k:evil", b"x", 3)).is_err(),
        "plaintext must not reach an mTLS shard node"
    );

    // Wrong-CA client certificate: handshake refused.
    let wrong = stub(&addr, Some(SECRET.to_string()))
        .with_tls(&ClusterTlsConfig {
            ca_path: pki.ca.clone(),
            cert_path: pki.wrong_cert.clone(),
            key_path: pki.wrong_key.clone(),
            server_name: None,
        })
        .unwrap();
    assert!(
        wrong.put_record(&record("k:evil", b"x", 4)).is_err(),
        "wrong-CA client certificate must be refused"
    );

    // Coordinator trusting the wrong CA: node certificate refused.
    let wrong_ca = stub(&addr, Some(SECRET.to_string()))
        .with_tls(&ClusterTlsConfig {
            ca_path: pki.wrong_ca.clone(),
            cert_path: pki.coord_cert.clone(),
            key_path: pki.coord_key.clone(),
            server_name: None,
        })
        .unwrap();
    assert!(
        wrong_ca.hello().is_err(),
        "node certificate from another CA must be refused"
    );

    // None of the refused writes landed; the good one is intact.
    assert!(good.get_record("k:evil").unwrap().is_none());
    assert_eq!(good.status().unwrap().record_count, 1);

    // Raw plaintext frame bytes: no RPC response, connection
    // dropped (a TLS alert record, type 21, is the refusal).
    let mut raw = TcpStream::connect(&addr).unwrap();
    raw.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    raw.write_all(&[0, 0, 0, 4, 1, 1, 0, 0]).unwrap();
    let mut buf = [0u8; 64];
    match raw.read(&mut buf) {
        Ok(0) => {}
        Ok(n) => assert_eq!(buf[0], 21, "plaintext frame got non-alert {n} bytes"),
        Err(_) => {} // reset/timeout after refusal is also a refusal
    }

    // TLS without any client certificate: refused, no frame served.
    let mut roots = rustls::RootCertStore::empty();
    let ca_pem = std::fs::read_to_string(&pki.ca).unwrap();
    for der in vazi_cluster::tls::pem_blocks(&ca_pem, "CERTIFICATE") {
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
    // TLS 1.3: the client side can finish its handshake before the
    // server's client-certificate rejection arrives, so the refusal
    // surfaces on first IO. Either way no frame is served.
    let handshake = tls.conn.complete_io(&mut tls.sock);
    let served = handshake.is_ok()
        && tls.write_all(&[0, 0, 0, 4, 1, 1, 0, 0]).is_ok()
        && tls.flush().is_ok()
        && matches!(tls.read(&mut buf), Ok(n) if n > 0);
    assert!(!served, "TLS without a client certificate must be refused");

    server.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn network_cluster_runs_over_mtls() {
    let base = temp_dir("coord");
    let pki = make_pki(base.join("pki"));
    // Two mTLS nodes (same node certificate; SAN covers 127.0.0.1).
    let mut servers = Vec::new();
    let mut members = Vec::new();
    for id in ["node-a", "node-b"] {
        let node = Node::open(id, &base.join(id)).unwrap();
        let server = ShardNodeServer::start(
            node,
            "127.0.0.1:0",
            ShardNodeServerOptions {
                secret: Some(SECRET.to_string()),
                tls: Some(node_tls(&pki)),
                ..ShardNodeServerOptions::default()
            },
        )
        .unwrap();
        members.push(MemberAddr::new(id, server.addr().to_string()));
        servers.push(server);
    }
    let cluster = NetworkCluster::bootstrap(
        ShardConfig {
            num_shards: 16,
            replication_factor: 2,
            virtual_nodes: 64,
        },
        members,
        &base.join("coordinator"),
        NetworkClusterOptions {
            secret: Some(SECRET.to_string()),
            rpc_timeout: Duration::from_secs(3),
            tls: Some(coord_tls(&pki)),
            ..NetworkClusterOptions::default()
        },
    )
    .unwrap();
    cluster.put("user:7", b"seven").unwrap();
    assert_eq!(cluster.get("user:7").unwrap().unwrap(), b"seven");
    for server in servers {
        server.shutdown();
    }
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn partial_or_broken_tls_config_is_a_startup_error() {
    // All-or-none at the config seam.
    let p = |s: &str| Some(PathBuf::from(s));
    assert!(ClusterTlsConfig::from_parts(p("ca.pem"), None, None, None).is_err());
    assert!(ClusterTlsConfig::from_parts(None, p("cert.pem"), p("key.pem"), None).is_err());
    assert!(ClusterTlsConfig::from_parts(None, None, None, Some("node-a".into())).is_err());
    assert!(ClusterTlsConfig::from_parts(None, None, None, None)
        .unwrap()
        .is_none());

    // Unreadable files: node refuses to start (no plaintext bind).
    let base = temp_dir("broken");
    let node = Node::open("node-a", &base.join("node-a")).unwrap();
    let err = ShardNodeServer::start(
        node,
        "127.0.0.1:0",
        ShardNodeServerOptions {
            tls: Some(ClusterTlsConfig {
                ca_path: base.join("nope-ca.pem"),
                cert_path: base.join("nope-cert.pem"),
                key_path: base.join("nope-key.pem"),
                server_name: None,
            }),
            ..ShardNodeServerOptions::default()
        },
    )
    .err()
    .expect("broken TLS files must refuse startup");
    assert!(err.message.contains("cluster TLS"), "{err}");

    // Coordinator bootstrap likewise fails before serving.
    let err = NetworkCluster::bootstrap(
        ShardConfig {
            num_shards: 4,
            replication_factor: 1,
            virtual_nodes: 16,
        },
        vec![MemberAddr::new("node-a", "127.0.0.1:1")],
        &base.join("coordinator"),
        NetworkClusterOptions {
            tls: Some(ClusterTlsConfig {
                ca_path: base.join("nope-ca.pem"),
                cert_path: base.join("nope-cert.pem"),
                key_path: base.join("nope-key.pem"),
                server_name: None,
            }),
            ..NetworkClusterOptions::default()
        },
    )
    .err()
    .expect("broken TLS files must refuse bootstrap");
    assert!(err.message.contains("cluster TLS"), "{err}");
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn mtls_node_may_bind_non_loopback_without_secret() {
    let base = temp_dir("bind");
    let pki = make_pki(base.join("pki"));
    // No secret, no unsafe override — mTLS alone authenticates.
    let node = Node::open("node-a", &base.join("node-a")).unwrap();
    let server = ShardNodeServer::start(
        node,
        "0.0.0.0:0",
        ShardNodeServerOptions {
            tls: Some(node_tls(&pki)),
            ..ShardNodeServerOptions::default()
        },
    )
    .unwrap();
    let addr = format!("127.0.0.1:{}", server.addr().port());
    let good = stub(&addr, None).with_tls(&coord_tls(&pki)).unwrap();
    assert_eq!(good.hello().unwrap().id, "node-a");
    server.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn plaintext_without_tls_config_still_works() {
    let base = temp_dir("plain");
    let node = Node::open("node-a", &base.join("node-a")).unwrap();
    let server =
        ShardNodeServer::start(node, "127.0.0.1:0", ShardNodeServerOptions::default()).unwrap();
    assert!(!server.tls_enabled());
    let plain = stub(&server.addr().to_string(), None);
    assert!(plain.put_record(&record("k:1", b"one", 1)).unwrap());
    assert_eq!(plain.get_record("k:1").unwrap().unwrap().value, b"one");
    server.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}
