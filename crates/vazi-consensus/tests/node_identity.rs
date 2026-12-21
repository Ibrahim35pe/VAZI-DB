//! WP-1 per-node Raft identity (Phase 3): local fingerprint
//! registry, sender↔fingerprint binding, impersonation rejection
//! even with the correct shared secret, single-node revocation,
//! certificate rotation, registered clients with explicit write
//! permission, and a 3-node cluster running with identity enforced.
//!
//! The cluster test uses a transport that presents each sender's
//! registered fingerprint alongside the envelope — exactly the
//! interface the mTLS transport (WP-2) will use, where the
//! fingerprint comes from the TLS peer certificate instead of a
//! table. Loopback/in-process only.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use vazi_consensus::identity::{
    decode_identity_change, encode_identity_change, IdentityChange, Principal,
};
use vazi_consensus::wire::{AuthKey, Envelope, Rpc, RpcResponse};
use vazi_consensus::{
    Applier, ClusterConfig, Fingerprint, IdentityConfig, IdentityError, IdentityRegistry, Node,
    Transport, VerifiedPrincipal,
};

fn fp(label: &str) -> Fingerprint {
    Fingerprint::of_certificate_der(label.as_bytes())
}

fn registry_123() -> IdentityRegistry {
    let mut registry = IdentityRegistry::new();
    registry
        .register_node(1, fp("node-1-cert"), "node1")
        .unwrap();
    registry
        .register_node(2, fp("node-2-cert"), "node2")
        .unwrap();
    registry
        .register_node(3, fp("node-3-cert"), "node3")
        .unwrap();
    registry
        .register_client("alice", fp("alice-cert"), true)
        .unwrap();
    registry
        .register_client("auditor", fp("auditor-cert"), false)
        .unwrap();
    registry
}

// ---------------------------------------------------------------------------
// Registry invariants, rotation, revocation
// ---------------------------------------------------------------------------

#[test]
fn registry_invariants_and_single_node_revocation() {
    let mut registry = registry_123();

    // Node 0 is the legacy client sender, never a node identity.
    assert!(registry.register_node(0, fp("zero"), "").is_err());
    // A fingerprint belongs to exactly one principal.
    assert!(registry.register_node(4, fp("node-1-cert"), "").is_err());
    assert!(registry
        .register_client("mallory", fp("node-2-cert"), true)
        .is_err());
    assert!(registry.register_node(4, fp("alice-cert"), "").is_err());
    // Re-registering the same fingerprint to its owner is a no-op.
    registry
        .register_node(1, fp("node-1-cert"), "node1")
        .unwrap();
    assert_eq!(registry.node_identity(1).unwrap().fingerprints.len(), 1);
    // Label conflict is an error, not a silent rename.
    assert!(registry
        .register_node(1, fp("node-1-new"), "other")
        .is_err());
    // Invalid names/labels.
    assert!(registry
        .register_client("bad name!", fp("x"), true)
        .is_err());
    assert!(registry.register_client("", fp("x"), true).is_err());
    assert!(registry.register_node(4, fp("x"), "bad label!").is_err());

    // Rotation: add new fingerprint, both accepted, remove old.
    registry
        .add_node_fingerprint(2, fp("node-2-cert-v2"))
        .unwrap();
    assert_eq!(
        registry.verify_sender(2, Some(&fp("node-2-cert"))).unwrap(),
        VerifiedPrincipal::Node(2)
    );
    assert_eq!(
        registry
            .verify_sender(2, Some(&fp("node-2-cert-v2")))
            .unwrap(),
        VerifiedPrincipal::Node(2)
    );
    assert!(registry
        .remove_node_fingerprint(2, &fp("node-2-cert"))
        .unwrap());
    assert!(registry.verify_sender(2, Some(&fp("node-2-cert"))).is_err());
    // Removing the last fingerprint is refused; revoke is explicit.
    assert!(registry
        .remove_node_fingerprint(2, &fp("node-2-cert-v2"))
        .is_err());
    assert!(!registry
        .remove_node_fingerprint(99, &fp("node-2-cert-v2"))
        .unwrap());

    // Revoke node 3 only: 1, 2 and the clients keep working.
    let revoked = registry.revoke_node(3).unwrap();
    assert_eq!(revoked.node_id, 3);
    assert!(registry.revoke_node(3).is_none());
    assert_eq!(
        registry.verify_sender(3, Some(&fp("node-3-cert"))),
        Err(IdentityError::UnregisteredNode { node_id: 3 })
    );
    assert_eq!(
        registry.verify_sender(1, Some(&fp("node-1-cert"))).unwrap(),
        VerifiedPrincipal::Node(1)
    );
    assert_eq!(
        registry
            .verify_sender(2, Some(&fp("node-2-cert-v2")))
            .unwrap(),
        VerifiedPrincipal::Node(2)
    );
    assert!(registry.verify_sender(0, Some(&fp("alice-cert"))).is_ok());
    // After revocation the fingerprint is free to register to a
    // replacement node (operator decision, explicit).
    registry
        .register_node(3, fp("node-3-replacement"), "")
        .unwrap();
    assert!(registry
        .verify_sender(3, Some(&fp("node-3-replacement")))
        .is_ok());
}

#[test]
fn verify_sender_matrix_and_client_authorization() {
    let registry = registry_123();

    // Correct bindings.
    assert_eq!(
        registry.verify_sender(1, Some(&fp("node-1-cert"))).unwrap(),
        VerifiedPrincipal::Node(1)
    );
    assert_eq!(
        registry.verify_sender(0, Some(&fp("alice-cert"))).unwrap(),
        VerifiedPrincipal::Client {
            name: "alice".into(),
            can_write: true
        }
    );
    assert_eq!(
        registry.verify_peer(2, Some(&fp("node-2-cert"))).unwrap(),
        2
    );

    // Impersonation: node 3's certificate claiming to be node 2
    // (the leader), client cert claiming a node id, node cert
    // claiming the client sender.
    assert_eq!(
        registry.verify_sender(2, Some(&fp("node-3-cert"))),
        Err(IdentityError::SenderMismatch {
            claimed_sender: 2,
            registered: Principal::Node(3)
        })
    );
    assert_eq!(
        registry.verify_sender(1, Some(&fp("alice-cert"))),
        Err(IdentityError::SenderMismatch {
            claimed_sender: 1,
            registered: Principal::Client("alice".into())
        })
    );
    assert_eq!(
        registry.verify_sender(0, Some(&fp("node-1-cert"))),
        Err(IdentityError::SenderMismatch {
            claimed_sender: 0,
            registered: Principal::Node(1)
        })
    );

    // Unknown fingerprint, unregistered node, missing fingerprint.
    assert_eq!(
        registry.verify_sender(1, Some(&fp("stranger-cert"))),
        Err(IdentityError::UnknownFingerprint {
            fingerprint: fp("stranger-cert")
        })
    );
    assert_eq!(
        registry.verify_sender(0, Some(&fp("stranger-cert"))),
        Err(IdentityError::UnknownFingerprint {
            fingerprint: fp("stranger-cert")
        })
    );
    assert_eq!(
        registry.verify_sender(9, Some(&fp("stranger-cert"))),
        Err(IdentityError::UnregisteredNode { node_id: 9 })
    );
    assert_eq!(
        registry.verify_sender(1, None),
        Err(IdentityError::MissingFingerprint { claimed_sender: 1 })
    );
    assert_eq!(
        registry.verify_sender(0, None),
        Err(IdentityError::MissingFingerprint { claimed_sender: 0 })
    );

    // Client authorization: read-only cannot write/change
    // membership; no client may send peer RPCs; write client can
    // write but still not peer RPCs; nodes unrestricted.
    let auditor = registry
        .verify_sender(0, Some(&fp("auditor-cert")))
        .unwrap();
    assert!(auditor.authorize(&Rpc::Status).is_ok());
    assert!(auditor
        .authorize(&Rpc::ClientRead {
            command: b"SELECT 1".to_vec(),
            forwarded: false
        })
        .is_ok());
    assert!(auditor
        .authorize(&Rpc::ClientReadBarrier { forwarded: false })
        .is_ok());
    assert_eq!(
        auditor.authorize(&Rpc::ClientWrite {
            command: b"INSERT".to_vec(),
            forwarded: false
        }),
        Err(IdentityError::ClientWriteNotPermitted {
            name: "auditor".into()
        })
    );
    assert!(auditor
        .authorize(&Rpc::ClientMembership {
            add: true,
            node_id: 4,
            addr: None,
            forwarded: false
        })
        .is_err());
    let alice = registry.verify_sender(0, Some(&fp("alice-cert"))).unwrap();
    assert!(alice
        .authorize(&Rpc::ClientWrite {
            command: b"INSERT".to_vec(),
            forwarded: false
        })
        .is_ok());
    assert_eq!(
        alice.authorize(&Rpc::RequestVote {
            term: 9,
            candidate_id: 0,
            last_log_index: 0,
            last_log_term: 0
        }),
        Err(IdentityError::PeerRpcFromClient {
            name: "alice".into()
        })
    );
    assert!(alice
        .authorize(&Rpc::AppendEntries {
            term: 9,
            leader_id: 0,
            prev_log_index: 0,
            prev_log_term: 0,
            leader_commit: 0,
            entries: Vec::new()
        })
        .is_err());
    let node = registry.verify_sender(1, Some(&fp("node-1-cert"))).unwrap();
    assert!(node
        .authorize(&Rpc::ClientWrite {
            command: b"INSERT".to_vec(),
            forwarded: true
        })
        .is_ok());

    // Privilege change is explicit, never a registration side
    // effect.
    let mut registry = registry;
    assert!(registry
        .register_client("auditor", fp("auditor-cert-v2"), true)
        .is_err());
    assert!(registry.set_client_can_write("auditor", true));
    assert!(!registry.set_client_can_write("nobody", true));
    registry
        .register_client("auditor", fp("auditor-cert-v2"), true)
        .unwrap();
}

// ---------------------------------------------------------------------------
// Registry file
// ---------------------------------------------------------------------------

#[test]
fn registry_file_round_trip_and_strict_parsing() {
    let mut registry = registry_123();
    registry
        .add_node_fingerprint(2, fp("node-2-cert-v2"))
        .unwrap();
    let text = registry.to_text();
    assert!(text.contains("version 1"));
    assert_eq!(IdentityRegistry::from_text(&text).unwrap(), registry);

    // Save/load through a real file (atomic sidecar).
    let dir = std::env::temp_dir().join(format!("vazi-identity-file-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let path = dir.join("identity-registry.txt");
    registry.save_to_file(&path).unwrap();
    assert_eq!(IdentityRegistry::load_from_file(&path).unwrap(), registry);
    let _ = std::fs::remove_dir_all(&dir);

    let good_node = format!("node 1 {}", fp("node-1-cert").to_hex());
    // Missing version, wrong version, version after registrations.
    assert!(IdentityRegistry::from_text(&format!("{good_node}\n")).is_err());
    assert!(IdentityRegistry::from_text("version 2\n").is_err());
    assert!(IdentityRegistry::from_text(&format!("{good_node}\nversion 1\n")).is_err());
    assert!(IdentityRegistry::from_text("").is_err());
    // Unknown directive and malformed lines carry line numbers.
    let err = IdentityRegistry::from_text("version 1\npeer 1 abc\n").unwrap_err();
    assert!(err.contains("line 2"), "{err}");
    assert!(IdentityRegistry::from_text("version 1\nnode 1 nothex\n").is_err());
    assert!(IdentityRegistry::from_text("version 1\nnode x abc\n").is_err());
    assert!(
        IdentityRegistry::from_text(&format!("version 1\nnode 0 {}\n", fp("zero").to_hex()))
            .is_err()
    );
    assert!(IdentityRegistry::from_text(&format!(
        "version 1\nclient alice {} admin\n",
        fp("alice-cert").to_hex()
    ))
    .is_err());
    // Same fingerprint bound to two principals in one file.
    let shared = fp("shared-cert").to_hex();
    assert!(
        IdentityRegistry::from_text(&format!("version 1\nnode 1 {shared}\nnode 2 {shared}\n"))
            .is_err()
    );
    // Client privilege conflict across lines.
    assert!(IdentityRegistry::from_text(&format!(
        "version 1\nclient alice {} write\nclient alice {} readonly\n",
        fp("alice-cert").to_hex(),
        fp("alice-cert-v2").to_hex()
    ))
    .is_err());
    // Comments, blank lines and colon-form fingerprints are fine.
    let colon = fp("node-1-cert")
        .to_hex()
        .as_bytes()
        .chunks(2)
        .map(|pair| std::str::from_utf8(pair).unwrap())
        .collect::<Vec<_>>()
        .join(":");
    let parsed = IdentityRegistry::from_text(&format!(
        "# operator registry\n\nversion 1\nnode 1 {colon} primary\n"
    ))
    .unwrap();
    assert_eq!(parsed.node_identity(1).unwrap().label, "primary");
}

// ---------------------------------------------------------------------------
// CFG2 codec (defined + gated, not issued)
// ---------------------------------------------------------------------------

#[test]
fn cfg2_identity_change_codec_exact_and_idempotent() {
    let changes = vec![
        IdentityChange::RegisterNode {
            node_id: 4,
            fingerprint: fp("node-4-cert"),
        },
        IdentityChange::RevokeNode { node_id: 3 },
        IdentityChange::RegisterClient {
            name: "alice".into(),
            fingerprint: fp("alice-cert"),
            can_write: true,
        },
        IdentityChange::RegisterClient {
            name: "auditor".into(),
            fingerprint: fp("auditor-cert"),
            can_write: false,
        },
        IdentityChange::RevokeClient {
            name: "alice".into(),
        },
    ];
    for change in &changes {
        let encoded = encode_identity_change(change);
        assert!(encoded.starts_with(b"\x00VAZI-CFG2\x00"));
        assert_eq!(decode_identity_change(&encoded).as_ref(), Some(change));
        // Trailing bytes: never half-applied.
        let mut appended = encoded.clone();
        appended.push(0);
        assert_eq!(decode_identity_change(&appended), None);
        for cut in 0..encoded.len() {
            assert_eq!(decode_identity_change(&encoded[..cut]), None, "cut {cut}");
        }
    }
    // Not CFG2: ordinary command, CFG1-shaped bytes, unknown tag,
    // node id 0.
    assert_eq!(decode_identity_change(b"INSERT INTO t VALUES (1)"), None);
    assert_eq!(
        decode_identity_change(b"\x00VAZI-CFG1\x00\x01\x04\0\0\0\0\0\0\0\0\0\0\0"),
        None
    );
    let mut unknown_tag = encode_identity_change(&IdentityChange::RevokeNode { node_id: 3 });
    unknown_tag[11] = 99;
    assert_eq!(decode_identity_change(&unknown_tag), None);
    assert_eq!(
        decode_identity_change(&encode_identity_change(&IdentityChange::RevokeNode {
            node_id: 0
        })),
        None
    );

    // Applying changes is replay-idempotent; conflicts error.
    let mut registry = registry_123();
    let register4 = IdentityChange::RegisterNode {
        node_id: 4,
        fingerprint: fp("node-4-cert"),
    };
    registry.apply_change(&register4).unwrap();
    registry.apply_change(&register4).unwrap();
    registry
        .apply_change(&IdentityChange::RevokeNode { node_id: 4 })
        .unwrap();
    registry
        .apply_change(&IdentityChange::RevokeNode { node_id: 4 })
        .unwrap();
    assert!(registry
        .apply_change(&IdentityChange::RegisterNode {
            node_id: 5,
            fingerprint: fp("node-1-cert"),
        })
        .is_err());
}

// ---------------------------------------------------------------------------
// Node-level enforcement
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct MemApplier {
    applied: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl Applier for MemApplier {
    fn apply(&mut self, _index: u64, command: &[u8]) -> Result<Vec<u8>, String> {
        self.applied.lock().unwrap().push(command.to_vec());
        Ok(b"applied".to_vec())
    }
}

fn base_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("vazi-identity-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn wait_leader(node: &Node) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !node.is_leader() {
        assert!(Instant::now() < deadline, "node never became leader");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn node_enforces_identity_despite_correct_shared_secret() {
    let base = base_dir("single");
    let key = AuthKey::from_key_bytes([7u8; 32]);
    let transport = vazi_consensus::InProcessTransport::new();
    let applier = MemApplier::default();
    let applied = applier.applied.clone();
    let mut cfg = ClusterConfig::new(1, vec![1], base.join("raft"));
    cfg.election_timeout_min_ms = 400;
    cfg.election_timeout_max_ms = 800;
    cfg.heartbeat_ms = 100;
    cfg.auth_key = Some(key.clone());
    cfg.identity =
        Some(IdentityConfig::new(registry_123()).with_own_fingerprint(fp("node-1-cert")));
    let node = Node::start(cfg, transport.for_node(1), Box::new(applier)).unwrap();
    transport.register(&node);
    wait_leader(&node);

    let mut seq = 0u64;
    let mut envelope = |sender: u64, rpc: &Rpc| {
        seq += 1;
        Envelope::request(Some(&key), sender, 555, seq, rpc).unwrap()
    };

    // Correct secret, no fingerprint presented: rejected.
    let req = envelope(0, &Rpc::Status);
    let err = node.handle_envelope(req).unwrap_err();
    assert!(err.contains("no peer fingerprint"), "{err}");
    // Correct secret, unregistered fingerprint: rejected.
    let req = envelope(0, &Rpc::Status);
    assert!(node
        .handle_envelope_from(req, Some(&fp("stranger-cert")))
        .is_err());
    // Impersonation with the correct secret: claim to be node 2
    // (or the leader, node 1) while presenting node 3's / a
    // client's certificate. The seal is valid; identity rejects.
    let forged = envelope(
        2,
        &Rpc::AppendEntries {
            term: 99,
            leader_id: 2,
            prev_log_index: 0,
            prev_log_term: 0,
            leader_commit: 0,
            entries: Vec::new(),
        },
    );
    let err = node
        .handle_envelope_from(forged, Some(&fp("node-3-cert")))
        .unwrap_err();
    assert!(err.contains("registered to node 3"), "{err}");
    let forged = envelope(1, &Rpc::Status);
    assert!(node
        .handle_envelope_from(forged, Some(&fp("alice-cert")))
        .is_err());
    assert!(node.is_leader(), "forged AppendEntries must not depose");

    // Registered read-only client: status ok, write rejected
    // before dispatch (nothing applied).
    let req = envelope(0, &Rpc::Status);
    let resp = node
        .handle_envelope_from(req.clone(), Some(&fp("auditor-cert")))
        .unwrap();
    assert!(matches!(
        resp.open_response(Some(&key), &req).unwrap(),
        RpcResponse::Status(_)
    ));
    let applied_before = applied.lock().unwrap().len();
    let req = envelope(
        0,
        &Rpc::ClientWrite {
            command: b"INSERT INTO t VALUES (1)".to_vec(),
            forwarded: false,
        },
    );
    let err = node
        .handle_envelope_from(req, Some(&fp("auditor-cert")))
        .unwrap_err();
    assert!(err.contains("no write permission"), "{err}");
    assert_eq!(applied.lock().unwrap().len(), applied_before);

    // Registered write client: write applies.
    let req = envelope(
        0,
        &Rpc::ClientWrite {
            command: b"INSERT INTO t VALUES (1)".to_vec(),
            forwarded: false,
        },
    );
    let resp = node
        .handle_envelope_from(req.clone(), Some(&fp("alice-cert")))
        .unwrap();
    match resp.open_response(Some(&key), &req).unwrap() {
        RpcResponse::Client { result, .. } => assert!(result.is_ok(), "{result:?}"),
        other => panic!("expected Client response, got {other:?}"),
    }
    assert_eq!(applied.lock().unwrap().len(), applied_before + 1);

    // Runtime revocation of the write client, persisted to the
    // registry file; re-registering restores access.
    node.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn runtime_revoke_persists_and_startup_self_check() {
    let base = base_dir("runtime");
    std::fs::create_dir_all(&base).unwrap();
    let registry_path = base.join("identity-registry.txt");
    registry_123().save_to_file(&registry_path).unwrap();

    let transport = vazi_consensus::InProcessTransport::new();
    let mut cfg = ClusterConfig::new(1, vec![1], base.join("raft"));
    cfg.election_timeout_min_ms = 400;
    cfg.election_timeout_max_ms = 800;
    cfg.heartbeat_ms = 100;
    cfg.identity = Some(
        IdentityConfig::from_registry_file(&registry_path)
            .unwrap()
            .with_own_fingerprint(fp("node-1-cert")),
    );
    let node = Node::start(cfg, transport.for_node(1), Box::new(MemApplier::default())).unwrap();
    transport.register(&node);
    wait_leader(&node);

    let status_from_alice = |seq: u64| {
        let req = Envelope::request(None, 0, 777, seq, &Rpc::Status).unwrap();
        node.handle_envelope_from(req, Some(&fp("alice-cert")))
    };
    assert!(status_from_alice(1).is_ok());

    assert!(node.revoke_client_identity("alice").unwrap());
    assert!(!node.revoke_client_identity("alice").unwrap());
    assert!(status_from_alice(2).is_err());
    // Persisted: a fresh load of the file no longer knows alice,
    // and everyone else is untouched.
    let reloaded = IdentityRegistry::load_from_file(&registry_path).unwrap();
    assert!(reloaded.client_identity("alice").is_none());
    assert!(reloaded.node_identity(1).is_some());
    assert!(reloaded.client_identity("auditor").is_some());

    node.register_client_identity("alice", fp("alice-cert"), true)
        .unwrap();
    assert!(status_from_alice(3).is_ok());
    assert!(IdentityRegistry::load_from_file(&registry_path)
        .unwrap()
        .client_identity("alice")
        .is_some());
    node.shutdown();

    // Startup self-check: own fingerprint not registered for this
    // node id is a hard startup error.
    let mut cfg = ClusterConfig::new(1, vec![1], base.join("raft2"));
    cfg.identity =
        Some(IdentityConfig::new(registry_123()).with_own_fingerprint(fp("node-2-cert")));
    let err = Node::start(cfg, transport.for_node(1), Box::new(MemApplier::default()))
        .err()
        .expect("mismatched own fingerprint must fail startup");
    assert!(err.contains("not registered for node 1"), "{err}");

    // Without identity configured, register/revoke are explicit
    // errors and presented fingerprints are ignored (legacy
    // behaviour unchanged).
    let mut cfg = ClusterConfig::new(1, vec![1], base.join("raft3"));
    cfg.election_timeout_min_ms = 400;
    cfg.election_timeout_max_ms = 800;
    cfg.heartbeat_ms = 100;
    let legacy = Node::start(cfg, transport.for_node(1), Box::new(MemApplier::default())).unwrap();
    transport.register(&legacy);
    wait_leader(&legacy);
    assert!(legacy.revoke_node_identity(2).is_err());
    assert!(legacy.identity_registry().is_none());
    let req = Envelope::request(None, 0, 888, 1, &Rpc::Status).unwrap();
    assert!(legacy
        .handle_envelope_from(req, Some(&fp("anything")))
        .is_ok());
    legacy.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

// ---------------------------------------------------------------------------
// 3-node cluster with identity enforced
// ---------------------------------------------------------------------------

/// Transport that presents the connecting peer's fingerprint with
/// each envelope, as the mTLS transport (WP-2) will from the TLS
/// peer certificate.
struct PresentingTransport {
    nodes: Arc<Mutex<HashMap<u64, Node>>>,
    fingerprints: Arc<HashMap<u64, Fingerprint>>,
}

impl PresentingTransport {
    fn new(fingerprints: HashMap<u64, Fingerprint>) -> Arc<Self> {
        Arc::new(PresentingTransport {
            nodes: Arc::new(Mutex::new(HashMap::new())),
            fingerprints: Arc::new(fingerprints),
        })
    }
    fn register(&self, node: &Node) {
        self.nodes.lock().unwrap().insert(node.id(), node.clone());
    }
}

impl Transport for PresentingTransport {
    fn send(&self, to: u64, request: Envelope) -> Result<Envelope, String> {
        let target = self
            .nodes
            .lock()
            .unwrap()
            .get(&to)
            .cloned()
            .ok_or_else(|| format!("node {to} is not reachable"))?;
        let presented = self.fingerprints.get(&request.sender_id);
        target.handle_envelope_from(request, presented)
    }
}

struct ClusterNode {
    node: Node,
    applied: Arc<Mutex<Vec<Vec<u8>>>>,
}

fn wait_for<F: FnMut() -> bool>(what: &str, timeout: Duration, mut check: F) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if check() {
            return;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    panic!("timed out waiting for {what}");
}

#[test]
fn three_node_cluster_with_identity_and_revocation() {
    let base = base_dir("cluster");
    let fingerprints: HashMap<u64, Fingerprint> = (1..=3)
        .map(|id| (id, fp(&format!("node-{id}-cert"))))
        .collect();
    let transport = PresentingTransport::new(fingerprints);
    let key = AuthKey::from_key_bytes([9u8; 32]);

    let mut nodes = Vec::new();
    for id in 1..=3u64 {
        let applier = MemApplier::default();
        let applied = applier.applied.clone();
        let mut cfg = ClusterConfig::new(id, vec![1, 2, 3], base.join(format!("node{id}-raft")));
        cfg.auth_key = Some(key.clone());
        cfg.identity = Some(
            IdentityConfig::new(registry_123())
                .with_own_fingerprint(fp(&format!("node-{id}-cert"))),
        );
        let node = Node::start(cfg, transport.clone(), Box::new(applier)).unwrap();
        transport.register(&node);
        nodes.push(ClusterNode { node, applied });
    }

    let leader_idx = |nodes: &[ClusterNode]| nodes.iter().position(|n| n.node.is_leader());
    wait_for("a leader", Duration::from_secs(15), || {
        leader_idx(&nodes).is_some()
    });
    let leader = leader_idx(&nodes).unwrap();
    let follower = (leader + 1) % 3;

    // Write through the leader and through a follower (forwarding
    // presents the follower's own fingerprint to the leader).
    nodes[leader]
        .node
        .propose(b"write-1", Duration::from_secs(10))
        .unwrap();
    nodes[follower]
        .node
        .propose(b"write-2", Duration::from_secs(10))
        .unwrap();
    for n in &nodes {
        wait_for(
            "all nodes applied 2 writes",
            Duration::from_secs(10),
            || n.applied.lock().unwrap().len() >= 2,
        );
    }

    // Revoke one follower's identity on every node (operator
    // distributes the updated registry). The remaining majority
    // keeps committing; the revoked node receives nothing new —
    // neither its requests are accepted nor data replicated to it.
    let victim = (leader + 2) % 3;
    let victim_id = nodes[victim].node.id();
    for n in &nodes {
        assert!(n.node.revoke_node_identity(victim_id).unwrap());
    }
    let victim_applied = nodes[victim].applied.lock().unwrap().len();
    nodes[leader]
        .node
        .propose(b"write-3", Duration::from_secs(10))
        .unwrap();
    nodes[leader]
        .node
        .propose(b"write-4", Duration::from_secs(10))
        .unwrap();
    for (i, n) in nodes.iter().enumerate() {
        if i != victim {
            wait_for("majority applied 4 writes", Duration::from_secs(10), || {
                n.applied.lock().unwrap().len() >= 4
            });
        }
    }
    std::thread::sleep(Duration::from_millis(700));
    assert_eq!(
        nodes[victim].applied.lock().unwrap().len(),
        victim_applied,
        "revoked node must not receive new replicated data"
    );

    // A crafted envelope from the revoked node with the correct
    // shared secret is rejected by the leader.
    let forged = Envelope::request(
        Some(&key),
        victim_id,
        999,
        1,
        &Rpc::AppendEntries {
            term: 99,
            leader_id: victim_id,
            prev_log_index: 0,
            prev_log_term: 0,
            leader_commit: 0,
            entries: Vec::new(),
        },
    )
    .unwrap();
    let err = nodes[leader]
        .node
        .handle_envelope_from(forged, Some(&fp(&format!("node-{victim_id}-cert"))))
        .unwrap_err();
    assert!(err.contains("not registered"), "{err}");
    assert!(nodes[leader].node.is_leader());

    // Re-register the node everywhere: it rejoins and catches up.
    // (Its term may have advanced while isolated, so leadership
    // may move first; propose with retries until the cluster
    // settles and every node has every write.)
    for n in &nodes {
        n.node
            .register_node_identity(victim_id, fp(&format!("node-{victim_id}-cert")), "")
            .unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if nodes.iter().all(|n| n.applied.lock().unwrap().len() >= 4) {
            break;
        }
        assert!(Instant::now() < deadline, "revoked node never caught up");
        if let Some(idx) = leader_idx(&nodes) {
            let _ = nodes[idx].node.propose(b"write-5", Duration::from_secs(5));
        }
        std::thread::sleep(Duration::from_millis(200));
    }

    for n in &nodes {
        n.node.shutdown();
    }
    let _ = std::fs::remove_dir_all(&base);
}
