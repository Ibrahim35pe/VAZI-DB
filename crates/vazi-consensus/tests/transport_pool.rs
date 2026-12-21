//! Phase 3 WP-2 transport tests: persistent pooled connections,
//! DNS hostnames, bounded server threads/timeouts, reconnect with
//! backoff, and mTLS with WP-1 fingerprint identity.
//!
//! Every test runs over real loopback TCP/TLS sockets on this
//! machine only — no multi-host or WAN claim. TLS tests need the
//! `tls` feature, which this crate's dev-dependencies enable for
//! its own test builds (see Cargo.toml), so they always run under
//! `cargo test -p vazi-consensus`.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use vazi_consensus::transport::{
    serve_pooled_handler_until, EnvelopeHandler, PoolConfig, PooledTcpTransport, ServeConfig,
    ServeStats, Transport,
};
use vazi_consensus::wire::{encode_envelope, Envelope, Rpc, RpcResponse};

static SEQ: AtomicU64 = AtomicU64::new(1);

fn status_request(sender: u64) -> Envelope {
    Envelope::request(
        None,
        sender,
        42,
        SEQ.fetch_add(1, Ordering::SeqCst),
        &Rpc::Status,
    )
    .unwrap()
}

fn echo_handler() -> EnvelopeHandler {
    Arc::new(|request, _fingerprint| {
        Envelope::response(
            None,
            99,
            1,
            &request,
            &RpcResponse::Status("ok".to_string()),
        )
    })
}

struct TestServer {
    addr: String,
    port: u16,
    shutdown: Arc<AtomicBool>,
    stats: Arc<ServeStats>,
    thread: Option<std::thread::JoinHandle<()>>,
}

fn start_echo_server(config: ServeConfig) -> TestServer {
    start_handler_server(echo_handler(), config)
}

fn start_handler_server(handler: EnvelopeHandler, config: ServeConfig) -> TestServer {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let stats = config.stats.clone();
    let shutdown = Arc::new(AtomicBool::new(false));
    let thread = {
        let shutdown = shutdown.clone();
        std::thread::spawn(move || serve_pooled_handler_until(listener, handler, config, shutdown))
    };
    TestServer {
        addr: format!("127.0.0.1:{port}"),
        port,
        shutdown,
        stats,
        thread: Some(thread),
    }
}

impl TestServer {
    fn stop(mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        // Wake the accept loop so it observes the shutdown flag.
        let _ = TcpStream::connect(&self.addr);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn assert_status_ok(response: &Envelope, request: &Envelope) {
    let decoded = response.open_response(None, request).unwrap();
    assert_eq!(decoded, RpcResponse::Status("ok".to_string()));
}

fn fast_pool() -> PoolConfig {
    PoolConfig {
        connect_timeout: Duration::from_millis(500),
        io_timeout: Duration::from_secs(5),
        backoff_initial: Duration::from_millis(50),
        backoff_max: Duration::from_millis(200),
        ..PoolConfig::default()
    }
}

// ---------------------------------------------------------------------------
// Pooling
// ---------------------------------------------------------------------------

#[test]
fn pooled_connections_are_reused_loopback() {
    let server = start_echo_server(ServeConfig::default());
    let transport =
        PooledTcpTransport::new(HashMap::from([(2, server.addr.clone())]), fast_pool()).unwrap();
    for _ in 0..50 {
        let request = status_request(1);
        let response = transport.send(2, request.clone()).unwrap();
        assert_status_ok(&response, &request);
    }
    let stats = transport.stats();
    assert_eq!(stats.connections_opened, 1, "50 RPCs, one connection");
    assert_eq!(stats.connections_reused, 49);
    assert_eq!(stats.rpcs, 50);
    assert_eq!(stats.rpc_failures, 0);
    assert_eq!(server.stats.snapshot().accepted, 1);
    assert_eq!(server.stats.snapshot().frames, 50);
    server.stop();
}

#[test]
fn concurrent_rpcs_use_bounded_pool_loopback() {
    let handler: EnvelopeHandler = Arc::new(|request, _fp| {
        std::thread::sleep(Duration::from_millis(50));
        Envelope::response(None, 99, 1, &request, &RpcResponse::Status("ok".into()))
    });
    let server = start_handler_server(handler, ServeConfig::default());
    let config = PoolConfig {
        max_connections_per_peer: 4,
        ..fast_pool()
    };
    let transport =
        PooledTcpTransport::new(HashMap::from([(2, server.addr.clone())]), config).unwrap();
    let mut threads = Vec::new();
    for _ in 0..16 {
        let transport = transport.clone();
        threads.push(std::thread::spawn(move || {
            for _ in 0..4 {
                let request = status_request(1);
                let response = transport
                    .send_with_timeout(2, request.clone(), Duration::from_secs(10))
                    .unwrap();
                assert_status_ok(&response, &request);
            }
        }));
    }
    for thread in threads {
        thread.join().unwrap();
    }
    let stats = transport.stats();
    assert_eq!(stats.rpcs, 64);
    assert_eq!(stats.rpc_failures, 0);
    assert!(
        stats.connections_opened <= 4,
        "pool cap respected: opened {}",
        stats.connections_opened
    );
    assert!(server.stats.snapshot().accepted <= 4);
    server.stop();
}

#[test]
fn pool_cap_waits_then_times_out_loopback() {
    let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = Mutex::new(release_rx);
    let handler: EnvelopeHandler = Arc::new(move |request, _fp| {
        let _ = entered_tx.send(());
        let _ = release_rx
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(10));
        Envelope::response(None, 99, 1, &request, &RpcResponse::Status("ok".into()))
    });
    let server = start_handler_server(handler, ServeConfig::default());
    let config = PoolConfig {
        max_connections_per_peer: 1,
        ..fast_pool()
    };
    let transport =
        PooledTcpTransport::new(HashMap::from([(2, server.addr.clone())]), config).unwrap();

    let first = {
        let transport = transport.clone();
        std::thread::spawn(move || {
            let request = status_request(1);
            transport
                .send_with_timeout(2, request.clone(), Duration::from_secs(10))
                .map(|response| assert_status_ok(&response, &request))
        })
    };
    entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("first RPC reached the handler");
    // The single pooled connection is busy; a second RPC with a
    // short deadline must fail with a pool-exhaustion error instead
    // of opening a second connection or hanging.
    let request = status_request(1);
    let err = transport
        .send_with_timeout(2, request, Duration::from_millis(200))
        .unwrap_err();
    assert!(err.contains("exhausted"), "unexpected error: {err}");
    assert_eq!(transport.stats().connections_opened, 1);
    assert_eq!(transport.stats().pool_wait_timeouts, 1);

    release_tx.send(()).unwrap();
    first.join().unwrap().unwrap();
    server.stop();
}

// ---------------------------------------------------------------------------
// DNS hostnames
// ---------------------------------------------------------------------------

#[test]
fn hostname_peer_address_loopback() {
    let server = start_echo_server(ServeConfig::default());
    // Bootstrap with an IP literal, then re-point the peer at a DNS
    // hostname via add_peer (the membership-change path): the old
    // pooled connection must be dropped and the name resolved at
    // connect time.
    let transport =
        PooledTcpTransport::new(HashMap::from([(2, server.addr.clone())]), fast_pool()).unwrap();
    let request = status_request(1);
    assert_status_ok(&transport.send(2, request.clone()).unwrap(), &request);

    transport.add_peer(2, Some(&format!("localhost:{}", server.port)));
    for _ in 0..5 {
        let request = status_request(1);
        let response = transport.send(2, request.clone()).unwrap();
        assert_status_ok(&response, &request);
    }
    let stats = transport.stats();
    assert_eq!(stats.connections_opened, 2, "one per address form");
    assert_eq!(stats.rpc_failures, 0);
    server.stop();
}

#[test]
fn malformed_peer_address_fails_cleanly_loopback() {
    // (A bogus-DNS-name test would be environment-dependent:
    // wildcard resolvers answer for every name. Malformed
    // addresses must fail deterministically before any connect.)
    for addr in ["no-port", ":7400", "host:notaport", "::1:7400"] {
        let transport =
            PooledTcpTransport::new(HashMap::from([(2, addr.to_string())]), fast_pool()).unwrap();
        let err = transport.send(2, status_request(1)).unwrap_err();
        assert!(
            err.contains("host:port") || err.contains("invalid port"),
            "addr {addr:?}: unexpected error: {err}"
        );
        assert_eq!(transport.stats().connect_failures, 1);
    }
}

// ---------------------------------------------------------------------------
// Reconnect / backoff
// ---------------------------------------------------------------------------

#[test]
fn reconnect_after_idle_cut_loopback() {
    // Server closes idle connections after 200 ms; the client
    // keeps them pooled for 30 s, so its next RPC hits a stale
    // connection. That RPC fails honestly (never auto-retried: the
    // envelope replay window would reject a re-send), the dead
    // connection is discarded, and the following RPC reconnects.
    let serve = ServeConfig {
        idle_timeout: Duration::from_millis(200),
        ..ServeConfig::default()
    };
    let server = start_echo_server(serve);
    let transport =
        PooledTcpTransport::new(HashMap::from([(2, server.addr.clone())]), fast_pool()).unwrap();
    let request = status_request(1);
    assert_status_ok(&transport.send(2, request.clone()).unwrap(), &request);

    std::thread::sleep(Duration::from_millis(500));
    let _ = transport.send(2, status_request(1)); // stale: may fail once
    let request = status_request(1);
    let response = transport.send(2, request.clone()).unwrap();
    assert_status_ok(&response, &request);
    assert!(transport.stats().connections_opened >= 2);
    assert!(transport.stats().connections_discarded >= 1);
    server.stop();
}

#[test]
fn reconnect_after_server_restart_with_backoff_loopback() {
    let server = start_echo_server(ServeConfig::default());
    let port = server.port;
    let addr = server.addr.clone();
    let transport =
        PooledTcpTransport::new(HashMap::from([(2, addr.clone())]), fast_pool()).unwrap();
    let request = status_request(1);
    assert_status_ok(&transport.send(2, request.clone()).unwrap(), &request);

    // Cut everything: pooled connections closed client-side first
    // (so the port can be rebound), then the server stops.
    transport.pool().close_idle();
    server.stop();

    // While down: sends fail (connect refused / backoff), never hang.
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut failures = 0;
    while Instant::now() < deadline {
        match transport.send_with_timeout(2, status_request(1), Duration::from_millis(500)) {
            Ok(_) => panic!("send succeeded with no server listening"),
            Err(_) => failures += 1,
        }
        std::thread::sleep(Duration::from_millis(60));
        if failures >= 3 {
            break;
        }
    }
    assert!(failures >= 1);
    assert!(transport.stats().connect_failures >= 1);

    // Restart on the same port; the pool must recover on its own
    // once the backoff window passes.
    let listener = {
        let mut listener = None;
        for _ in 0..50 {
            match TcpListener::bind(("127.0.0.1", port)) {
                Ok(bound) => {
                    listener = Some(bound);
                    break;
                }
                Err(_) => std::thread::sleep(Duration::from_millis(100)),
            }
        }
        listener.expect("rebind restarted server port")
    };
    let shutdown = Arc::new(AtomicBool::new(false));
    let thread = {
        let shutdown = shutdown.clone();
        std::thread::spawn(move || {
            serve_pooled_handler_until(listener, echo_handler(), ServeConfig::default(), shutdown)
        })
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let request = status_request(1);
        match transport.send_with_timeout(2, request.clone(), Duration::from_secs(2)) {
            Ok(response) => {
                assert_status_ok(&response, &request);
                break;
            }
            Err(e) => {
                assert!(Instant::now() < deadline, "pool never recovered: {e}");
                std::thread::sleep(Duration::from_millis(80));
            }
        }
    }
    shutdown.store(true, Ordering::SeqCst);
    let _ = TcpStream::connect(&addr);
    let _ = thread.join();
}

#[test]
fn connect_backoff_fails_fast_loopback() {
    // Reserve then release a port so nothing listens there.
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    // Long backoff window: on a loaded CI runner a short window
    // can expire between the two sends, turning the expected
    // backoff rejection into a fresh connect attempt.
    let config = PoolConfig {
        backoff_initial: Duration::from_secs(10),
        backoff_max: Duration::from_secs(10),
        ..fast_pool()
    };
    let transport =
        PooledTcpTransport::new(HashMap::from([(2, format!("127.0.0.1:{port}"))]), config).unwrap();
    let first = transport.send(2, status_request(1)).unwrap_err();
    assert!(first.contains("connect"), "unexpected error: {first}");
    let started = Instant::now();
    let second = transport.send(2, status_request(1)).unwrap_err();
    assert!(second.contains("backoff"), "unexpected error: {second}");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "backoff rejection must fail fast, took {:?}",
        started.elapsed()
    );
    let stats = transport.stats();
    assert_eq!(stats.connect_failures, 1);
    assert_eq!(stats.backoff_rejections, 1);
}

// ---------------------------------------------------------------------------
// Server bounds
// ---------------------------------------------------------------------------

#[test]
fn server_connection_cap_loopback() {
    let serve = ServeConfig {
        max_connections: 2,
        max_connections_per_ip: 2,
        idle_timeout: Duration::from_secs(10),
        ..ServeConfig::default()
    };
    let server = start_echo_server(serve);

    // Hold both slots with raw connections.
    let mut held: Vec<TcpStream> = (0..2)
        .map(|_| TcpStream::connect(&server.addr).unwrap())
        .collect();
    // Poll instead of a fixed sleep: accept-thread scheduling on
    // a loaded runner is not bounded by 200ms.
    let deadline = Instant::now() + Duration::from_secs(10);
    while server.stats.snapshot().active != 2 {
        assert!(
            Instant::now() < deadline,
            "held connections never became active: {}",
            server.stats.snapshot().active
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    // A third connection is accepted and immediately closed, not
    // queued and not given a thread.
    let mut third = TcpStream::connect(&server.addr).unwrap();
    third
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let mut buf = [0u8; 1];
    let read = third.read(&mut buf).unwrap_or(0);
    assert_eq!(read, 0, "over-cap connection must be closed");
    let deadline = Instant::now() + Duration::from_secs(2);
    while server.stats.snapshot().rejected_over_limit == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(server.stats.snapshot().rejected_over_limit >= 1);
    assert_eq!(server.stats.snapshot().active, 2);

    // Freeing a slot admits new work again.
    held.clear();
    let deadline = Instant::now() + Duration::from_secs(10);
    while server.stats.snapshot().active >= 2 {
        assert!(
            Instant::now() < deadline,
            "freed slots never released: {}",
            server.stats.snapshot().active
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    let transport =
        PooledTcpTransport::new(HashMap::from([(2, server.addr.clone())]), fast_pool()).unwrap();
    let request = status_request(1);
    assert_status_ok(&transport.send(2, request.clone()).unwrap(), &request);
    server.stop();
}

#[test]
fn server_frame_deadline_and_size_cap_loopback() {
    let serve = ServeConfig {
        idle_timeout: Duration::from_millis(400),
        frame_timeout: Duration::from_millis(400),
        max_frame_bytes: 1024,
        ..ServeConfig::default()
    };
    let server = start_echo_server(serve);

    // Slow-loris: header promises 100 bytes, payload trickles
    // never. The total frame deadline must close the connection.
    let mut slow = TcpStream::connect(&server.addr).unwrap();
    slow.write_all(&100u32.to_be_bytes()).unwrap();
    slow.write_all(b"x").unwrap();
    slow.set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let started = Instant::now();
    let mut buf = [0u8; 1];
    let read = slow.read(&mut buf).unwrap_or(0);
    assert_eq!(read, 0, "trickled frame must be cut off");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "frame deadline not enforced: {:?}",
        started.elapsed()
    );

    // Oversized frame: rejected from the header alone.
    let mut big = TcpStream::connect(&server.addr).unwrap();
    big.write_all(&2048u32.to_be_bytes()).unwrap();
    big.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    let read = big.read(&mut buf).unwrap_or(0);
    assert_eq!(read, 0, "oversized frame must be rejected");

    // The server is unharmed for well-behaved peers.
    let transport =
        PooledTcpTransport::new(HashMap::from([(2, server.addr.clone())]), fast_pool()).unwrap();
    let request = status_request(1);
    assert_status_ok(&transport.send(2, request.clone()).unwrap(), &request);
    server.stop();
}

// ---------------------------------------------------------------------------
// mTLS + WP-1 identity (feature `tls`, always on in this crate's tests)
// ---------------------------------------------------------------------------

#[cfg(feature = "tls")]
mod tls_tests {
    use super::*;
    use std::sync::RwLock;
    use vazi_consensus::identity::{Fingerprint, IdentityConfig, IdentityRegistry};
    use vazi_consensus::transport::tls_transport::{
        serve_tls_until, TlsIdentity, TlsPooledTransport, TlsTransportConfig,
    };
    use vazi_consensus::{Applier, ClusterConfig, InProcessTransport, LogIndex, Node};

    struct NoopApplier;
    impl Applier for NoopApplier {
        fn apply(&mut self, _index: LogIndex, _command: &[u8]) -> Result<Vec<u8>, String> {
            Ok(Vec::new())
        }
    }

    fn self_signed() -> TlsIdentity {
        let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        // Exercise the PEM loading path operators will use.
        TlsIdentity::from_pem(&certified.cert.pem(), &certified.key_pair.serialize_pem()).unwrap()
    }

    struct TlsNodeServer {
        node: Node,
        addr: String,
        port: u16,
        shutdown: Arc<AtomicBool>,
        stats: Arc<ServeStats>,
        thread: Option<std::thread::JoinHandle<()>>,
        dir: std::path::PathBuf,
    }

    /// A real single Raft node (id 1) with identity enforcement,
    /// served over pooled mTLS. `registry` is shared with the
    /// client transport, as in a real deployment.
    fn start_tls_node(
        name: &str,
        server_identity: &TlsIdentity,
        registry: Arc<RwLock<IdentityRegistry>>,
    ) -> TlsNodeServer {
        let dir =
            std::env::temp_dir().join(format!("vazi-transport-pool-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut cfg = ClusterConfig::new(1, vec![1], dir.clone());
        cfg.identity = Some(IdentityConfig {
            registry,
            own_fingerprint: Some(server_identity.fingerprint()),
            registry_path: None,
        });
        let node = Node::start(cfg, InProcessTransport::new(), Box::new(NoopApplier)).unwrap();

        let mut tls_config = TlsTransportConfig::new(server_identity.clone());
        tls_config.pool = fast_pool();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let serve = ServeConfig::default();
        let stats = serve.stats.clone();
        let shutdown = Arc::new(AtomicBool::new(false));
        let thread = {
            let shutdown = shutdown.clone();
            let node = node.clone();
            let server_config = tls_config.server_config().unwrap();
            std::thread::spawn(move || {
                serve_tls_until(
                    listener,
                    node,
                    server_config,
                    serve,
                    Duration::from_secs(5),
                    shutdown,
                )
            })
        };
        TlsNodeServer {
            node,
            addr: format!("localhost:{port}"),
            port,
            shutdown,
            stats,
            thread: Some(thread),
            dir,
        }
    }

    impl TlsNodeServer {
        fn stop(mut self) {
            self.shutdown.store(true, Ordering::SeqCst);
            let _ = TcpStream::connect(("127.0.0.1", self.port));
            if let Some(thread) = self.thread.take() {
                let _ = thread.join();
            }
            self.node.shutdown();
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    fn registry_with(entries: &[(u64, Fingerprint)]) -> Arc<RwLock<IdentityRegistry>> {
        let mut registry = IdentityRegistry::new();
        for (id, fingerprint) in entries {
            registry.register_node(*id, *fingerprint, "").unwrap();
        }
        Arc::new(RwLock::new(registry))
    }

    fn client_transport(
        identity: TlsIdentity,
        registry: Arc<RwLock<IdentityRegistry>>,
        addr: &str,
    ) -> Arc<TlsPooledTransport> {
        let mut config = TlsTransportConfig::new(identity).with_registry(registry);
        config.pool = fast_pool();
        TlsPooledTransport::new(HashMap::from([(1, addr.to_string())]), config).unwrap()
    }

    #[test]
    fn mtls_correct_fingerprint_accepted_and_pooled_loopback() {
        let server_identity = self_signed();
        let client_identity = self_signed();
        let registry = registry_with(&[
            (1, server_identity.fingerprint()),
            (2, client_identity.fingerprint()),
        ]);
        let server = start_tls_node("mtls-ok", &server_identity, registry.clone());
        let transport = client_transport(client_identity, registry, &server.addr);

        for _ in 0..10 {
            let request = status_request(2);
            let response = transport.send(1, request.clone()).unwrap();
            let decoded = response.open_response(None, &request).unwrap();
            match decoded {
                RpcResponse::Status(text) => {
                    assert!(text.contains("node=1") || text.contains("1"), "{text}")
                }
                other => panic!("expected Status response, got {other:?}"),
            }
        }
        let stats = transport.stats();
        assert_eq!(stats.connections_opened, 1, "mTLS connection pooled");
        assert_eq!(stats.connections_reused, 9);
        assert_eq!(
            transport.pool().peer_fingerprint(1),
            Some(server_identity.fingerprint())
        );
        assert_eq!(server.stats.snapshot().frames, 10);
        assert_eq!(server.stats.snapshot().handler_errors, 0);
        server.stop();
    }

    #[test]
    fn mtls_unregistered_fingerprint_rejected_loopback() {
        let server_identity = self_signed();
        let registered_client = self_signed();
        let stranger = self_signed();
        let registry = registry_with(&[
            (1, server_identity.fingerprint()),
            (2, registered_client.fingerprint()),
        ]);
        let server = start_tls_node("mtls-stranger", &server_identity, registry.clone());
        // The stranger's certificate is valid TLS but registered to
        // nobody; claiming sender 2 must be rejected by identity
        // before dispatch, even though the handshake succeeded.
        let transport = client_transport(stranger, registry, &server.addr);
        let request = status_request(2);
        let response = transport.send(1, request.clone()).unwrap();
        let decoded = response.open_response(None, &request).unwrap();
        match decoded {
            RpcResponse::Client {
                result: Err(message),
                ..
            } => assert!(
                message.contains("identity"),
                "expected identity rejection, got: {message}"
            ),
            other => panic!("expected identity error response, got {other:?}"),
        }
        assert!(server.stats.snapshot().handler_errors >= 1);
        server.stop();
    }

    #[test]
    fn mtls_impersonation_with_registered_cert_rejected_loopback() {
        let server_identity = self_signed();
        let client_identity = self_signed();
        let registry = registry_with(&[
            (1, server_identity.fingerprint()),
            (2, client_identity.fingerprint()),
        ]);
        let server = start_tls_node("mtls-impersonate", &server_identity, registry.clone());
        let transport = client_transport(client_identity, registry, &server.addr);
        // Node 2's certificate, but the envelope claims to be node 1
        // (the leader). Fingerprint/sender mismatch: rejected.
        let request = status_request(1);
        let response = transport.send(1, request.clone()).unwrap();
        let decoded = response.open_response(None, &request).unwrap();
        match decoded {
            RpcResponse::Client {
                result: Err(message),
                ..
            } => assert!(
                message.contains("identity"),
                "expected identity rejection, got: {message}"
            ),
            other => panic!("expected identity error response, got {other:?}"),
        }
        server.stop();
    }

    #[test]
    fn mtls_wrong_server_fingerprint_rejected_before_sending_loopback() {
        let server_identity = self_signed();
        let client_identity = self_signed();
        let other = self_signed();
        // The server's own registry is correct (its startup
        // validates that), but the CLIENT binds node 1 to a
        // DIFFERENT fingerprint than the server presents: the
        // client must refuse the connection and send nothing.
        let server_registry = registry_with(&[
            (1, server_identity.fingerprint()),
            (2, client_identity.fingerprint()),
        ]);
        let client_registry =
            registry_with(&[(1, other.fingerprint()), (2, client_identity.fingerprint())]);
        let server = start_tls_node("mtls-wrong-server", &server_identity, server_registry);
        let transport = client_transport(client_identity, client_registry, &server.addr);
        let err = transport.send(1, status_request(2)).unwrap_err();
        assert!(
            err.contains("identity"),
            "expected outbound identity rejection, got: {err}"
        );
        assert_eq!(transport.stats().connect_failures, 1);
        assert_eq!(
            server.stats.snapshot().frames,
            0,
            "no envelope may reach an unverified peer"
        );
        server.stop();
    }

    #[test]
    #[allow(deprecated)] // ring provider, same as the library
    fn mtls_plaintext_and_certless_clients_rejected_loopback() {
        let server_identity = self_signed();
        let client_identity = self_signed();
        let registry = registry_with(&[
            (1, server_identity.fingerprint()),
            (2, client_identity.fingerprint()),
        ]);
        let server = start_tls_node("mtls-plaintext", &server_identity, registry);

        // Plaintext envelope frame to the TLS port: no valid
        // response, connection closed by the failed handshake.
        let mut plain = TcpStream::connect(("127.0.0.1", server.port)).unwrap();
        plain
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let frame = encode_envelope(&status_request(2));
        let mut wire = (frame.len() as u32).to_be_bytes().to_vec();
        wire.extend_from_slice(&frame);
        let _ = plain.write_all(&wire);
        // The server may send a TLS alert before closing; what it
        // must never do is answer with an envelope frame.
        let mut received = Vec::new();
        let _ = plain.read_to_end(&mut received);
        assert!(
            received.len() < 64,
            "plaintext must not be answered on the TLS port, got {} bytes",
            received.len()
        );

        // TLS client presenting no certificate: handshake fails
        // (client auth is mandatory).
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        #[derive(Debug)]
        struct AcceptAnyServer;
        impl rustls::client::danger::ServerCertVerifier for AcceptAnyServer {
            fn verify_server_cert(
                &self,
                _end_entity: &rustls::pki_types::CertificateDer<'_>,
                _intermediates: &[rustls::pki_types::CertificateDer<'_>],
                _server_name: &rustls::pki_types::ServerName<'_>,
                _ocsp_response: &[u8],
                _now: rustls::pki_types::UnixTime,
            ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
                Ok(rustls::client::danger::ServerCertVerified::assertion())
            }
            fn verify_tls12_signature(
                &self,
                message: &[u8],
                cert: &rustls::pki_types::CertificateDer<'_>,
                dss: &rustls::DigitallySignedStruct,
            ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error>
            {
                rustls::crypto::verify_tls12_signature(
                    message,
                    cert,
                    dss,
                    &rustls::crypto::ring::default_provider().signature_verification_algorithms,
                )
            }
            fn verify_tls13_signature(
                &self,
                message: &[u8],
                cert: &rustls::pki_types::CertificateDer<'_>,
                dss: &rustls::DigitallySignedStruct,
            ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error>
            {
                rustls::crypto::verify_tls13_signature(
                    message,
                    cert,
                    dss,
                    &rustls::crypto::ring::default_provider().signature_verification_algorithms,
                )
            }
            fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
                rustls::crypto::ring::default_provider()
                    .signature_verification_algorithms
                    .supported_schemes()
            }
        }
        let client_config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(AcceptAnyServer))
            .with_no_client_auth();
        let server_name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
        let conn = rustls::ClientConnection::new(Arc::new(client_config), server_name).unwrap();
        let sock = TcpStream::connect(("127.0.0.1", server.port)).unwrap();
        sock.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        sock.set_write_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let mut stream = rustls::StreamOwned::new(conn, sock);
        // TLS 1.3 lets the client finish its side before the server
        // rejects the missing client certificate, so the failure
        // may surface on the first application read instead of the
        // handshake call. Either way no envelope is ever answered.
        let handshake = stream.conn.complete_io(&mut stream.sock);
        if handshake.is_ok() {
            let mut buf = [0u8; 64];
            let read = stream.read(&mut buf).unwrap_or(0);
            assert_eq!(read, 0, "cert-less TLS client must be cut off");
        }
        assert_eq!(server.stats.snapshot().frames, 0);
        server.stop();
    }

    #[test]
    fn mtls_reconnect_after_cut_loopback() {
        let server_identity = self_signed();
        let client_identity = self_signed();
        let registry = registry_with(&[
            (1, server_identity.fingerprint()),
            (2, client_identity.fingerprint()),
        ]);
        let server = start_tls_node("mtls-reconnect", &server_identity, registry.clone());
        let transport = client_transport(client_identity, registry, &server.addr);
        let request = status_request(2);
        transport.send(1, request).unwrap();
        assert_eq!(transport.stats().connections_opened, 1);

        // Drop pooled connections; the next RPC must re-handshake
        // and re-verify, then succeed.
        transport.pool().close_idle();
        std::thread::sleep(Duration::from_millis(100));
        let request = status_request(2);
        let response = transport.send(1, request.clone()).unwrap();
        assert!(matches!(
            response.open_response(None, &request).unwrap(),
            RpcResponse::Status(_)
        ));
        assert_eq!(transport.stats().connections_opened, 2);
        server.stop();
    }

    #[test]
    fn mtls_ca_mode_requires_chain_and_fingerprint_loopback() {
        // CA mode: WebPKI chain verification on top of fingerprint
        // pinning. A leaf from the configured CA works; the same
        // setup with a self-signed client (not chaining to the CA)
        // is rejected at the handshake.
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca_cert = ca_params.self_signed(&ca_key).unwrap();
        let ca_der = ca_cert.der().to_vec();

        let leaf = |ca_cert: &rcgen::Certificate, ca_key: &rcgen::KeyPair| {
            let key = rcgen::KeyPair::generate().unwrap();
            let params = rcgen::CertificateParams::new(vec!["localhost".to_string()]).unwrap();
            let cert = params.signed_by(&key, ca_cert, ca_key).unwrap();
            TlsIdentity::from_der(vec![cert.der().to_vec()], key.serialize_der()).unwrap()
        };
        let server_identity = leaf(&ca_cert, &ca_key);
        let client_identity = leaf(&ca_cert, &ca_key);
        let registry = registry_with(&[
            (1, server_identity.fingerprint()),
            (2, client_identity.fingerprint()),
        ]);

        // Server with CA roots.
        let dir = std::env::temp_dir().join(format!(
            "vazi-transport-pool-mtls-ca-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let mut cfg = ClusterConfig::new(1, vec![1], dir.clone());
        cfg.identity = Some(IdentityConfig {
            registry: registry.clone(),
            own_fingerprint: Some(server_identity.fingerprint()),
            registry_path: None,
        });
        let node = Node::start(cfg, InProcessTransport::new(), Box::new(NoopApplier)).unwrap();
        let mut server_tls = TlsTransportConfig::new(server_identity.clone());
        server_tls.ca_roots_der = vec![ca_der.clone()];
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let shutdown = Arc::new(AtomicBool::new(false));
        let thread = {
            let shutdown = shutdown.clone();
            let node = node.clone();
            let server_config = server_tls.server_config().unwrap();
            std::thread::spawn(move || {
                serve_tls_until(
                    listener,
                    node,
                    server_config,
                    ServeConfig::default(),
                    Duration::from_secs(5),
                    shutdown,
                )
            })
        };
        let addr = format!("localhost:{port}");

        // CA-issued client: accepted.
        let mut config = TlsTransportConfig::new(client_identity).with_registry(registry.clone());
        config.ca_roots_der = vec![ca_der];
        config.pool = fast_pool();
        let transport =
            TlsPooledTransport::new(HashMap::from([(1, addr.clone())]), config).unwrap();
        let request = status_request(2);
        let response = transport.send(1, request.clone()).unwrap();
        assert!(matches!(
            response.open_response(None, &request).unwrap(),
            RpcResponse::Status(_)
        ));

        // Self-signed client (registered fingerprint, but no CA
        // chain): rejected before dispatch.
        let self_signed_client = self_signed();
        registry
            .write()
            .unwrap()
            .register_node(3, self_signed_client.fingerprint(), "")
            .unwrap();
        let mut config =
            TlsTransportConfig::new(self_signed_client).with_registry(registry.clone());
        config.ca_roots_der = vec![ca_cert.der().to_vec()];
        config.pool = fast_pool();
        let transport = TlsPooledTransport::new(HashMap::from([(1, addr)]), config).unwrap();
        let err = transport.send(1, status_request(3)).unwrap_err();
        assert!(
            err.contains("TLS") || err.contains("identity") || err.contains("alert"),
            "expected CA-chain rejection, got: {err}"
        );

        shutdown.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(("127.0.0.1", port));
        let _ = thread.join();
        node.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    struct RecordingApplier {
        applied: Arc<Mutex<Vec<Vec<u8>>>>,
    }
    impl Applier for RecordingApplier {
        fn apply(&mut self, _index: LogIndex, command: &[u8]) -> Result<Vec<u8>, String> {
            if !command.is_empty() {
                self.applied.lock().unwrap().push(command.to_vec());
            }
            Ok(Vec::new())
        }
    }

    #[test]
    fn three_node_raft_over_pooled_mtls_loopback() {
        // The real thing: three Raft nodes whose only peer channel
        // is pooled mTLS with identity enforcement. Election and a
        // committed write must flow over it; connections are reused
        // across heartbeats (opened << heartbeats sent).
        let ids = [1u64, 2, 3];
        let identities: Vec<TlsIdentity> = ids.iter().map(|_| self_signed()).collect();
        let registry = registry_with(
            &ids.iter()
                .zip(&identities)
                .map(|(id, identity)| (*id, identity.fingerprint()))
                .collect::<Vec<_>>(),
        );
        // Reserve ports first so every transport knows every peer.
        let listeners: Vec<TcpListener> = ids
            .iter()
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let addrs: HashMap<u64, String> = ids
            .iter()
            .zip(&listeners)
            .map(|(id, listener)| {
                (
                    *id,
                    format!("localhost:{}", listener.local_addr().unwrap().port()),
                )
            })
            .collect();

        let base = std::env::temp_dir().join(format!(
            "vazi-transport-pool-raft-mtls-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&base);
        let mut nodes = Vec::new();
        let mut transports = Vec::new();
        let mut applied_logs = Vec::new();
        let mut shutdowns = Vec::new();
        let mut threads = Vec::new();
        for (index, id) in ids.iter().enumerate() {
            let mut config =
                TlsTransportConfig::new(identities[index].clone()).with_registry(registry.clone());
            config.pool = fast_pool();
            let transport = TlsPooledTransport::new(addrs.clone(), config.clone()).unwrap();
            transports.push(transport.clone());

            let mut cfg = ClusterConfig::new(*id, ids.to_vec(), base.join(format!("node{id}")));
            cfg.peer_addrs = addrs.clone();
            cfg.identity = Some(IdentityConfig {
                registry: registry.clone(),
                own_fingerprint: Some(identities[index].fingerprint()),
                registry_path: None,
            });
            let applied = Arc::new(Mutex::new(Vec::new()));
            applied_logs.push(applied.clone());
            let node = Node::start(cfg, transport, Box::new(RecordingApplier { applied })).unwrap();
            nodes.push(node.clone());

            let shutdown = Arc::new(AtomicBool::new(false));
            shutdowns.push(shutdown.clone());
            let listener = listeners[index].try_clone().unwrap();
            let server_config = config.server_config().unwrap();
            threads.push(std::thread::spawn(move || {
                serve_tls_until(
                    listener,
                    node,
                    server_config,
                    ServeConfig::default(),
                    Duration::from_secs(5),
                    shutdown,
                )
            }));
        }
        drop(listeners);

        // Wait for a leader, propose a write, wait for it to be
        // applied on every node.
        let deadline = Instant::now() + Duration::from_secs(20);
        let leader = loop {
            if let Some(leader) = nodes.iter().find(|node| node.is_leader()) {
                break leader.clone();
            }
            assert!(Instant::now() < deadline, "no leader elected over mTLS");
            std::thread::sleep(Duration::from_millis(50));
        };
        leader
            .propose(b"mtls-write", Duration::from_secs(10))
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if applied_logs
                .iter()
                .all(|log| log.lock().unwrap().iter().any(|cmd| cmd == b"mtls-write"))
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "write not applied on all nodes over mTLS: {:?}",
                applied_logs
                    .iter()
                    .map(|log| log.lock().unwrap().clone())
                    .collect::<Vec<_>>()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
        // Heartbeats reuse pooled connections instead of opening
        // one per RPC: over several heartbeat rounds the RPC count
        // grows while the opened-connection count stays at one per
        // directed peer pair (3 nodes x 2 peers = 6).
        let opened_before: u64 = transports
            .iter()
            .map(|t| t.stats().connections_opened)
            .sum();
        let rpcs_before: u64 = transports.iter().map(|t| t.stats().rpcs).sum();
        std::thread::sleep(Duration::from_millis(1200));
        let opened: u64 = transports
            .iter()
            .map(|t| t.stats().connections_opened)
            .sum();
        let rpcs: u64 = transports.iter().map(|t| t.stats().rpcs).sum();
        assert!(
            rpcs > rpcs_before,
            "heartbeats should keep flowing: rpcs {rpcs_before} -> {rpcs}"
        );
        assert_eq!(
            opened, opened_before,
            "no new connections while heartbeating over the pool"
        );
        assert!(opened <= 6, "one connection per directed pair: {opened}");

        // Set every shutdown flag before waking any accept loop:
        // a wake connection to a server whose flag is not set yet
        // is consumed as a (failed-handshake) connection and the
        // loop then blocks in accept forever.
        for shutdown in &shutdowns {
            shutdown.store(true, Ordering::SeqCst);
        }
        for addr in addrs.values() {
            let _ = TcpStream::connect(addr.replace("localhost", "127.0.0.1"));
        }
        for thread in threads {
            let _ = thread.join();
        }
        for node in &nodes {
            node.shutdown();
        }
        let _ = std::fs::remove_dir_all(&base);
    }
}
