//! Per-node identity registry for Raft (Phase 3, WP-1).
//!
//! Today every node and client authenticates with one shared
//! cluster secret (see [`crate::wire::AuthKey`]): any holder of the
//! secret can claim any `sender_id`, including the leader's, and
//! there is no way to revoke a single node. This module adds an
//! independent identity per node on top of that, without changing
//! any existing wire or on-disk format:
//!
//! * Each node (and each direct consensus client) owns a
//!   certificate/key pair; the SHA-256 [`Fingerprint`] of its leaf
//!   certificate DER is registered against its [`NodeId`] (or client
//!   name) in a local [`IdentityRegistry`].
//! * The registry is a new sidecar text file
//!   ([`IDENTITY_REGISTRY_FILE`], format version 1) that the
//!   operator distributes to every node, mirroring the standby
//!   registry in leader–follower replication. No existing file
//!   (`raft-state.txt`, `raft-log.bin`, snapshots) changes.
//! * When identity is configured on a node
//!   ([`crate::ClusterConfig::identity`]), every incoming envelope
//!   must be presented with the fingerprint the transport observed
//!   for the connecting peer (see
//!   [`crate::Node::handle_envelope_from`]). The fingerprint must be
//!   registered for exactly the claimed `sender_id`; a correct
//!   shared secret no longer suffices to impersonate another node,
//!   and a fingerprint registered to a client cannot act as a node
//!   (or vice versa). Missing/unknown/mismatched fingerprints are
//!   rejected before dispatch — fail closed.
//! * Revoking one node ([`IdentityRegistry::revoke_node`],
//!   [`crate::Node::revoke_node_identity`]) removes only that node's
//!   fingerprints; every other identity keeps working. The send
//!   side is gated too: a node never replicates to a peer its
//!   registry does not know, so revocation also stops inbound data
//!   flow to the revoked node (register a new node's fingerprint
//!   before `add_member`). Certificate
//!   rotation registers the new fingerprint alongside the old one,
//!   then removes the old one once the peer has switched.
//! * Direct clients are registered by name with an explicit
//!   write permission. With identity enforced, an unregistered
//!   client is rejected and a read-only client cannot write or
//!   change membership. (Without identity configured, today's
//!   behaviour is unchanged: the shared secret alone authenticates,
//!   and a secret holder is effectively cluster-admin.)
//!
//! Transport integration (WP-2, mTLS): the transport terminates
//! TLS, computes `Fingerprint::of_certificate_der(peer_leaf_der)`,
//! and calls `Node::handle_envelope_from(envelope, Some(&fp))`.
//! For outbound RPCs the transport should likewise check the
//! connection peer with [`IdentityRegistry::verify_peer`] before
//! trusting a response as coming from the intended node. The
//! in-process and plain-TCP transports present no fingerprint, so
//! enabling identity with them rejects all wire traffic — identity
//! is opt-in and only meaningful with a transport that presents
//! peer fingerprints. Local in-process calls (`Node::propose` etc.)
//! are unaffected: the embedding process is trusted, identity
//! governs the wire.
//!
//! Compatibility: nothing here appends fields to existing
//! encodings (the current decoders reject trailing bytes; see
//! `tests/compat_wire.rs`). Moving the registry into the Raft log
//! itself is a later step behind a capability gate (Hello, WP-3):
//! [`IdentityChange`] entries use the new [`CONFIG2_PREFIX`] format,
//! which old nodes never see because issuance is gated on every
//! node having upgraded. The codec is defined and tested here, but
//! no code path issues CFG2 entries yet, and this version never
//! passes a CFG2-prefixed entry to the state machine.

use crate::wire::{Rpc, CLIENT_SENDER_ID};
use crate::NodeId;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

/// Sidecar registry file name inside a node's data directory (or
/// wherever the operator keeps it; the path is explicit in
/// [`IdentityConfig`]).
pub const IDENTITY_REGISTRY_FILE: &str = "identity-registry.txt";

/// Reserved log-entry prefix for identity/membership config entries
/// of format version 2. Defined now so the prefix is reserved
/// (`Node::propose` rejects it) before any node can issue such
/// entries; issuance waits for the capability gate (WP-3) because a
/// node that does not understand CFG2 would silently ignore the
/// change. Never append fields to the CFG1 format instead: its
/// decoder rejects any length mismatch.
pub const CONFIG2_PREFIX: &[u8] = b"\x00VAZI-CFG2\x00";

// ---------------------------------------------------------------------------
// SHA-256 (FIPS 180-4). vazi-consensus has no hash dependency and
// must not grow one for this: fingerprints are the only use.
// ---------------------------------------------------------------------------

const SHA256_K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

/// SHA-256 digest of `data`.
#[allow(clippy::chunks_exact_to_as_chunks)] // as_chunks needs Rust 1.88; keep older toolchains working
pub fn sha256(data: &[u8]) -> [u8; 32] {
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut msg = Vec::with_capacity(data.len() + 72);
    msg.extend_from_slice(data);
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());
    for block in msg.chunks_exact(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes(block[i * 4..i * 4 + 4].try_into().unwrap());
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let (mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh) =
            (h[0], h[1], h[2], h[3], h[4], h[5], h[6], h[7]);
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ (!e & g);
            let t1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(SHA256_K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        for (slot, v) in h.iter_mut().zip([a, b, c, d, e, f, g, hh]) {
            *slot = slot.wrapping_add(v);
        }
    }
    let mut out = [0u8; 32];
    for (i, v) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&v.to_be_bytes());
    }
    out
}

/// SHA-256 fingerprint of a node's (or client's) leaf certificate
/// DER — the same value replication pins for standbys and TLS
/// tooling prints. It is a public identifier, not a secret.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Fingerprint([u8; 32]);

impl Fingerprint {
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Fingerprint(bytes)
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Fingerprint of a certificate in DER form, as presented by a
    /// TLS peer.
    pub fn of_certificate_der(der: &[u8]) -> Self {
        Fingerprint(sha256(der))
    }

    /// Lowercase hex, 64 characters (the form used in the registry
    /// file and by replication's fingerprint pinning).
    pub fn to_hex(&self) -> String {
        let mut out = String::with_capacity(64);
        for byte in self.0 {
            out.push_str(&format!("{byte:02x}"));
        }
        out
    }

    /// Parse 64 hex characters, case-insensitive, optionally
    /// colon-separated in byte pairs (`ab:cd:...`, as certificate
    /// tools print fingerprints).
    pub fn from_hex(text: &str) -> Result<Self, String> {
        let cleaned: String = text.chars().filter(|c| *c != ':').collect();
        if cleaned.len() != 64 || !cleaned.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(format!(
                "fingerprint must be a SHA-256 hex fingerprint (64 hex characters), got {text:?}"
            ));
        }
        let mut bytes = [0u8; 32];
        for i in 0..32 {
            bytes[i] = u8::from_str_radix(&cleaned[i * 2..i * 2 + 2], 16)
                .map_err(|_| format!("invalid fingerprint hex {text:?}"))?;
        }
        Ok(Fingerprint(bytes))
    }
}

impl std::fmt::Display for Fingerprint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.to_hex())
    }
}

impl std::fmt::Debug for Fingerprint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Fingerprint({})", self.to_hex())
    }
}

// ---------------------------------------------------------------------------
// Registry
// ---------------------------------------------------------------------------

/// A registered Raft node identity. `fingerprints` holds more than
/// one entry only during certificate rotation (old + new both
/// accepted until the old one is removed).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeIdentity {
    pub node_id: NodeId,
    /// Operator label (e.g. hostname); informational only.
    pub label: String,
    pub fingerprints: Vec<Fingerprint>,
}

/// A registered direct consensus client. `can_write` is explicit:
/// without it the client may only read / ask status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientIdentity {
    pub name: String,
    pub can_write: bool,
    pub fingerprints: Vec<Fingerprint>,
}

/// Who a fingerprint is registered to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Principal {
    Node(NodeId),
    Client(String),
}

impl std::fmt::Display for Principal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Principal::Node(id) => write!(f, "node {id}"),
            Principal::Client(name) => write!(f, "client {name:?}"),
        }
    }
}

/// A sender whose presented fingerprint matched the registry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VerifiedPrincipal {
    Node(NodeId),
    Client { name: String, can_write: bool },
}

impl VerifiedPrincipal {
    /// Authorize one decoded RPC for this principal. Nodes may send
    /// peer RPCs and forward client RPCs (the ingress node already
    /// authorized the client; peers are cluster-trusted). Clients
    /// may never send peer RPCs, and writes/membership changes need
    /// the explicit write permission.
    pub fn authorize(&self, rpc: &Rpc) -> Result<(), IdentityError> {
        match self {
            VerifiedPrincipal::Node(_) => Ok(()),
            VerifiedPrincipal::Client { name, can_write } => match rpc {
                Rpc::RequestVote { .. }
                | Rpc::AppendEntries { .. }
                | Rpc::InstallSnapshot { .. }
                | Rpc::InstallSnapshotBegin { .. }
                | Rpc::InstallSnapshotChunk { .. }
                | Rpc::InstallSnapshotEnd { .. } => {
                    Err(IdentityError::PeerRpcFromClient { name: name.clone() })
                }
                Rpc::ClientWrite { .. } | Rpc::ClientMembership { .. } if !can_write => {
                    Err(IdentityError::ClientWriteNotPermitted { name: name.clone() })
                }
                _ => Ok(()),
            },
        }
    }
}

/// Why a presented identity was rejected. Every variant is a hard
/// rejection before dispatch; there is no fallback to the shared
/// secret once identity is enforced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IdentityError {
    /// Transport presented no fingerprint (e.g. plaintext TCP or
    /// in-process transport) while identity is enforced.
    MissingFingerprint { claimed_sender: NodeId },
    /// Fingerprint is not registered to anyone, and the claimed
    /// node is registered (so this is not its certificate).
    UnknownFingerprint { fingerprint: Fingerprint },
    /// Claimed node id has no registration at all (never
    /// registered, or revoked).
    UnregisteredNode { node_id: NodeId },
    /// Fingerprint belongs to a different principal than the
    /// claimed sender — the impersonation case.
    SenderMismatch {
        claimed_sender: NodeId,
        registered: Principal,
    },
    /// Registered read-only client attempted a write or membership
    /// change.
    ClientWriteNotPermitted { name: String },
    /// Registered client attempted a peer RPC (vote/append/
    /// snapshot).
    PeerRpcFromClient { name: String },
}

impl std::fmt::Display for IdentityError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            IdentityError::MissingFingerprint { claimed_sender } => write!(
                f,
                "identity required: no peer fingerprint presented for sender {claimed_sender}"
            ),
            IdentityError::UnknownFingerprint { fingerprint } => write!(
                f,
                "identity rejected: fingerprint {fingerprint} is not registered"
            ),
            IdentityError::UnregisteredNode { node_id } => write!(
                f,
                "identity rejected: node {node_id} is not registered (unknown or revoked)"
            ),
            IdentityError::SenderMismatch {
                claimed_sender,
                registered,
            } => write!(
                f,
                "identity rejected: fingerprint is registered to {registered}, \
                 not to claimed sender {claimed_sender}"
            ),
            IdentityError::ClientWriteNotPermitted { name } => write!(
                f,
                "identity rejected: client {name:?} has no write permission"
            ),
            IdentityError::PeerRpcFromClient { name } => write!(
                f,
                "identity rejected: client {name:?} may not send peer RPCs"
            ),
        }
    }
}
impl std::error::Error for IdentityError {}

fn valid_name(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 64
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
}

/// Local registry binding node ids and client names to certificate
/// fingerprints. Invariants, enforced on every mutation and load:
/// node id 0 is never a node (it is the legacy client sender);
/// every identity has at least one fingerprint; a fingerprint
/// belongs to exactly one principal, so a presented fingerprint
/// identifies its owner unambiguously.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IdentityRegistry {
    nodes: BTreeMap<NodeId, NodeIdentity>,
    clients: BTreeMap<String, ClientIdentity>,
}

impl IdentityRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty() && self.clients.is_empty()
    }

    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    pub fn client_count(&self) -> usize {
        self.clients.len()
    }

    pub fn node_identity(&self, node_id: NodeId) -> Option<&NodeIdentity> {
        self.nodes.get(&node_id)
    }

    pub fn client_identity(&self, name: &str) -> Option<&ClientIdentity> {
        self.clients.get(name)
    }

    pub fn nodes(&self) -> impl Iterator<Item = &NodeIdentity> {
        self.nodes.values()
    }

    pub fn clients(&self) -> impl Iterator<Item = &ClientIdentity> {
        self.clients.values()
    }

    /// The principal a fingerprint is registered to, if any.
    pub fn principal_for_fingerprint(&self, fingerprint: &Fingerprint) -> Option<Principal> {
        for node in self.nodes.values() {
            if node.fingerprints.contains(fingerprint) {
                return Some(Principal::Node(node.node_id));
            }
        }
        for client in self.clients.values() {
            if client.fingerprints.contains(fingerprint) {
                return Some(Principal::Client(client.name.clone()));
            }
        }
        None
    }

    fn check_fingerprint_free(
        &self,
        fingerprint: &Fingerprint,
        owner: &Principal,
    ) -> Result<(), String> {
        match self.principal_for_fingerprint(fingerprint) {
            None => Ok(()),
            Some(existing) if &existing == owner => Ok(()),
            Some(existing) => Err(format!(
                "fingerprint {fingerprint} is already registered to {existing}; \
                 revoke it there before registering it to {owner}"
            )),
        }
    }

    /// Register a node fingerprint. Registering an already-known
    /// node adds the fingerprint alongside the existing ones — that
    /// is the certificate-rotation path. Re-registering the same
    /// fingerprint to the same node is a no-op. A fingerprint owned
    /// by another principal is an error.
    pub fn register_node(
        &mut self,
        node_id: NodeId,
        fingerprint: Fingerprint,
        label: &str,
    ) -> Result<(), String> {
        if node_id == CLIENT_SENDER_ID {
            return Err(
                "node id 0 is reserved for clients and cannot be registered as a node".into(),
            );
        }
        if !label.is_empty() && !valid_name(label) {
            return Err(format!(
                "node label {label:?} must be 1-64 characters of [A-Za-z0-9._-]"
            ));
        }
        self.check_fingerprint_free(&fingerprint, &Principal::Node(node_id))?;
        let entry = self.nodes.entry(node_id).or_insert_with(|| NodeIdentity {
            node_id,
            label: String::new(),
            fingerprints: Vec::new(),
        });
        if !label.is_empty() {
            if !entry.label.is_empty() && entry.label != label {
                return Err(format!(
                    "node {node_id} is already registered with label {:?}, not {label:?}",
                    entry.label
                ));
            }
            entry.label = label.to_string();
        }
        if !entry.fingerprints.contains(&fingerprint) {
            entry.fingerprints.push(fingerprint);
        }
        Ok(())
    }

    /// Add a fingerprint to an already-registered node (rotation).
    pub fn add_node_fingerprint(
        &mut self,
        node_id: NodeId,
        fingerprint: Fingerprint,
    ) -> Result<(), String> {
        if !self.nodes.contains_key(&node_id) {
            return Err(format!("node {node_id} is not registered"));
        }
        self.register_node(node_id, fingerprint, "")
    }

    /// Remove one fingerprint from a node (end of rotation).
    /// Refuses to remove the last one — use [`Self::revoke_node`]
    /// to revoke the node entirely, so the two operations cannot
    /// be confused. Returns false when node/fingerprint absent.
    pub fn remove_node_fingerprint(
        &mut self,
        node_id: NodeId,
        fingerprint: &Fingerprint,
    ) -> Result<bool, String> {
        let Some(entry) = self.nodes.get_mut(&node_id) else {
            return Ok(false);
        };
        let Some(pos) = entry.fingerprints.iter().position(|fp| fp == fingerprint) else {
            return Ok(false);
        };
        if entry.fingerprints.len() == 1 {
            return Err(format!(
                "refusing to remove the last fingerprint of node {node_id}; \
                 use revoke_node to revoke the node"
            ));
        }
        entry.fingerprints.remove(pos);
        Ok(true)
    }

    /// Revoke one node: all its fingerprints stop being accepted
    /// immediately. Other nodes and clients are unaffected. Pair
    /// with membership removal (`Node::remove_member`) to retire a
    /// node fully; revocation alone already stops it talking.
    pub fn revoke_node(&mut self, node_id: NodeId) -> Option<NodeIdentity> {
        self.nodes.remove(&node_id)
    }

    /// Register a client fingerprint with an explicit write
    /// permission. Re-registering the same client adds a
    /// fingerprint (rotation); changing `can_write` for an existing
    /// client is an error here — use
    /// [`Self::set_client_can_write`] so privilege changes are
    /// explicit, never a side effect of adding a certificate.
    pub fn register_client(
        &mut self,
        name: &str,
        fingerprint: Fingerprint,
        can_write: bool,
    ) -> Result<(), String> {
        if !valid_name(name) {
            return Err(format!(
                "client name {name:?} must be 1-64 characters of [A-Za-z0-9._-]"
            ));
        }
        self.check_fingerprint_free(&fingerprint, &Principal::Client(name.to_string()))?;
        if let Some(existing) = self.clients.get(name) {
            if existing.can_write != can_write {
                return Err(format!(
                    "client {name:?} is already registered with can_write={}; \
                     use set_client_can_write to change it",
                    existing.can_write
                ));
            }
        }
        let entry = self
            .clients
            .entry(name.to_string())
            .or_insert_with(|| ClientIdentity {
                name: name.to_string(),
                can_write,
                fingerprints: Vec::new(),
            });
        if !entry.fingerprints.contains(&fingerprint) {
            entry.fingerprints.push(fingerprint);
        }
        Ok(())
    }

    pub fn add_client_fingerprint(
        &mut self,
        name: &str,
        fingerprint: Fingerprint,
    ) -> Result<(), String> {
        let Some(existing) = self.clients.get(name) else {
            return Err(format!("client {name:?} is not registered"));
        };
        let can_write = existing.can_write;
        self.register_client(name, fingerprint, can_write)
    }

    pub fn remove_client_fingerprint(
        &mut self,
        name: &str,
        fingerprint: &Fingerprint,
    ) -> Result<bool, String> {
        let Some(entry) = self.clients.get_mut(name) else {
            return Ok(false);
        };
        let Some(pos) = entry.fingerprints.iter().position(|fp| fp == fingerprint) else {
            return Ok(false);
        };
        if entry.fingerprints.len() == 1 {
            return Err(format!(
                "refusing to remove the last fingerprint of client {name:?}; \
                 use revoke_client to revoke the client"
            ));
        }
        entry.fingerprints.remove(pos);
        Ok(true)
    }

    pub fn set_client_can_write(&mut self, name: &str, can_write: bool) -> bool {
        match self.clients.get_mut(name) {
            Some(entry) => {
                entry.can_write = can_write;
                true
            }
            None => false,
        }
    }

    pub fn revoke_client(&mut self, name: &str) -> Option<ClientIdentity> {
        self.clients.remove(name)
    }

    /// Verify a claimed envelope sender against the fingerprint the
    /// transport observed for the connection. `claimed_sender` is
    /// the envelope's `sender_id`: a node id for peers, or
    /// [`CLIENT_SENDER_ID`] (0) for direct clients — in which case
    /// the fingerprint must belong to a registered client. A node
    /// fingerprint presented with sender 0 (or a client fingerprint
    /// claiming a node id) is a mismatch, not a fallback.
    pub fn verify_sender(
        &self,
        claimed_sender: NodeId,
        presented: Option<&Fingerprint>,
    ) -> Result<VerifiedPrincipal, IdentityError> {
        let Some(fingerprint) = presented else {
            return Err(IdentityError::MissingFingerprint { claimed_sender });
        };
        match self.principal_for_fingerprint(fingerprint) {
            Some(Principal::Node(node_id)) if claimed_sender == node_id => {
                Ok(VerifiedPrincipal::Node(node_id))
            }
            Some(Principal::Client(name)) if claimed_sender == CLIENT_SENDER_ID => {
                let can_write = self
                    .clients
                    .get(&name)
                    .map(|client| client.can_write)
                    .unwrap_or(false);
                Ok(VerifiedPrincipal::Client { name, can_write })
            }
            Some(registered) => Err(IdentityError::SenderMismatch {
                claimed_sender,
                registered,
            }),
            None => {
                if claimed_sender != CLIENT_SENDER_ID && !self.nodes.contains_key(&claimed_sender) {
                    Err(IdentityError::UnregisteredNode {
                        node_id: claimed_sender,
                    })
                } else {
                    Err(IdentityError::UnknownFingerprint {
                        fingerprint: *fingerprint,
                    })
                }
            }
        }
    }

    /// Verify that a connection peer really is node `expected`
    /// (outbound side: before trusting a response, and for the
    /// transport's own peer check in WP-2).
    pub fn verify_peer(
        &self,
        expected: NodeId,
        presented: Option<&Fingerprint>,
    ) -> Result<NodeId, IdentityError> {
        match self.verify_sender(expected, presented)? {
            VerifiedPrincipal::Node(node_id) => Ok(node_id),
            // verify_sender only returns Client for claimed sender
            // 0, and expected node ids are never 0 in a valid
            // cluster; keep the mapping total anyway.
            VerifiedPrincipal::Client { name, .. } => Err(IdentityError::SenderMismatch {
                claimed_sender: expected,
                registered: Principal::Client(name),
            }),
        }
    }

    // -- Sidecar file format (version 1) ------------------------------
    //
    //   # comment
    //   version 1
    //   node <id> <sha256-hex> [label]
    //   client <name> <sha256-hex> write|readonly
    //
    // One line per fingerprint: a node/client with two lines is in
    // certificate rotation. Parsing is strict — unknown directives,
    // a missing/wrong version, malformed fingerprints and
    // conflicting registrations are errors with line numbers, never
    // silently skipped (a skipped line could silently un-revoke or
    // mis-bind an identity).

    pub fn to_text(&self) -> String {
        let mut out = String::from(
            "# vazi-consensus identity registry; distribute to every node.\n\
             # node <id> <sha256-hex-fingerprint> [label]\n\
             # client <name> <sha256-hex-fingerprint> write|readonly\n\
             version 1\n",
        );
        for node in self.nodes.values() {
            for fingerprint in &node.fingerprints {
                out.push_str(&format!("node {} {}", node.node_id, fingerprint.to_hex()));
                if !node.label.is_empty() {
                    out.push_str(&format!(" {}", node.label));
                }
                out.push('\n');
            }
        }
        for client in self.clients.values() {
            for fingerprint in &client.fingerprints {
                out.push_str(&format!(
                    "client {} {} {}\n",
                    client.name,
                    fingerprint.to_hex(),
                    if client.can_write {
                        "write"
                    } else {
                        "readonly"
                    }
                ));
            }
        }
        out
    }

    pub fn from_text(text: &str) -> Result<Self, String> {
        let mut registry = IdentityRegistry::new();
        let mut seen_version = false;
        for (index, raw_line) in text.lines().enumerate() {
            let line_no = index + 1;
            let line = raw_line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let parts: Vec<&str> = line.split_whitespace().collect();
            let err = |message: String| format!("identity registry line {line_no}: {message}");
            match parts[0] {
                "version" => {
                    if seen_version {
                        return Err(err("duplicate version line".into()));
                    }
                    if !registry.is_empty() {
                        return Err(err("version line must come before registrations".into()));
                    }
                    if parts.len() != 2 || parts[1] != "1" {
                        return Err(err(format!(
                            "unsupported identity registry version {:?}; this build reads version 1",
                            parts.get(1).copied().unwrap_or("")
                        )));
                    }
                    seen_version = true;
                }
                "node" => {
                    if !seen_version {
                        return Err(err("missing 'version 1' line before registrations".into()));
                    }
                    if parts.len() < 3 || parts.len() > 4 {
                        return Err(err("expected: node <id> <sha256-hex> [label]".into()));
                    }
                    let node_id: NodeId = parts[1]
                        .parse()
                        .map_err(|_| err(format!("invalid node id {:?}", parts[1])))?;
                    let fingerprint = Fingerprint::from_hex(parts[2]).map_err(&err)?;
                    registry
                        .register_node(node_id, fingerprint, parts.get(3).copied().unwrap_or(""))
                        .map_err(&err)?;
                }
                "client" => {
                    if !seen_version {
                        return Err(err("missing 'version 1' line before registrations".into()));
                    }
                    if parts.len() != 4 {
                        return Err(err(
                            "expected: client <name> <sha256-hex> write|readonly".into()
                        ));
                    }
                    let fingerprint = Fingerprint::from_hex(parts[2]).map_err(&err)?;
                    let can_write = match parts[3] {
                        "write" => true,
                        "readonly" => false,
                        other => {
                            return Err(err(format!(
                                "client permission must be 'write' or 'readonly', got {other:?}"
                            )))
                        }
                    };
                    registry
                        .register_client(parts[1], fingerprint, can_write)
                        .map_err(&err)?;
                }
                other => {
                    return Err(err(format!("unknown directive {other:?}")));
                }
            }
        }
        if !seen_version {
            return Err("identity registry is missing its 'version 1' line".into());
        }
        Ok(registry)
    }

    pub fn load_from_file(path: &Path) -> Result<Self, String> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| format!("read identity registry {}: {e}", path.display()))?;
        Self::from_text(&text).map_err(|e| format!("{}: {e}", path.display()))
    }

    /// Persist atomically (temp file in the same directory, fsync,
    /// rename, directory fsync), like snapshot storage: a crash
    /// leaves either the old or the new registry, never a torn one.
    pub fn save_to_file(&self, path: &Path) -> Result<(), String> {
        let dir = path.parent().filter(|p| !p.as_os_str().is_empty());
        if let Some(dir) = dir {
            std::fs::create_dir_all(dir).map_err(|e| format!("create {}: {e}", dir.display()))?;
        }
        let file_name = path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_else(|| IDENTITY_REGISTRY_FILE.to_string());
        let tmp = match dir {
            Some(dir) => dir.join(format!(".{file_name}.tmp-{}", std::process::id())),
            None => PathBuf::from(format!(".{file_name}.tmp-{}", std::process::id())),
        };
        {
            let mut file = std::fs::File::create(&tmp)
                .map_err(|e| format!("create identity registry tmp: {e}"))?;
            use std::io::Write;
            file.write_all(self.to_text().as_bytes())
                .map_err(|e| format!("write identity registry: {e}"))?;
            file.sync_all()
                .map_err(|e| format!("fsync identity registry: {e}"))?;
        }
        std::fs::rename(&tmp, path)
            .map_err(|e| format!("rename identity registry to {}: {e}", path.display()))?;
        if let Some(dir) = dir {
            if let Ok(dir_file) = std::fs::File::open(dir) {
                let _ = dir_file.sync_all();
            }
        }
        Ok(())
    }

    /// Apply one [`IdentityChange`] (the future CFG2 log entry).
    /// Idempotent for replay: re-registering the same fingerprint
    /// to the same principal and revoking an absent principal are
    /// both fine; a fingerprint bound to a different principal is
    /// an error.
    pub fn apply_change(&mut self, change: &IdentityChange) -> Result<(), String> {
        match change {
            IdentityChange::RegisterNode {
                node_id,
                fingerprint,
            } => self.register_node(*node_id, *fingerprint, ""),
            IdentityChange::RevokeNode { node_id } => {
                self.revoke_node(*node_id);
                Ok(())
            }
            IdentityChange::RegisterClient {
                name,
                fingerprint,
                can_write,
            } => self.register_client(name, *fingerprint, *can_write),
            IdentityChange::RevokeClient { name } => {
                self.revoke_client(name);
                Ok(())
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Node configuration
// ---------------------------------------------------------------------------

/// Identity enforcement configuration for one node. Present in
/// [`crate::ClusterConfig::identity`] = enforced on every incoming
/// envelope; absent = today's shared-secret-only behaviour.
#[derive(Clone)]
pub struct IdentityConfig {
    /// Shared registry: the node reads it on every envelope, and
    /// operator code (or `Node::revoke_node_identity` etc.) mutates
    /// it through the same handle, so revocation takes effect
    /// without a restart.
    pub registry: Arc<RwLock<IdentityRegistry>>,
    /// This node's own certificate fingerprint, as the TLS layer
    /// will present it to peers. When set, node startup fails if
    /// the registry does not bind it to this node's id — a definite
    /// misconfiguration peers would reject anyway.
    pub own_fingerprint: Option<Fingerprint>,
    /// When set, runtime register/revoke through the `Node` API is
    /// persisted back to this file (atomically). The operator
    /// remains responsible for distributing the updated file to the
    /// other nodes until the registry moves into the Raft log
    /// behind the capability gate.
    pub registry_path: Option<PathBuf>,
}

impl IdentityConfig {
    pub fn new(registry: IdentityRegistry) -> Self {
        IdentityConfig {
            registry: Arc::new(RwLock::new(registry)),
            own_fingerprint: None,
            registry_path: None,
        }
    }

    /// Load the registry from `path` and persist runtime changes
    /// back to it.
    pub fn from_registry_file(path: impl Into<PathBuf>) -> Result<Self, String> {
        let path = path.into();
        let registry = IdentityRegistry::load_from_file(&path)?;
        Ok(IdentityConfig {
            registry: Arc::new(RwLock::new(registry)),
            own_fingerprint: None,
            registry_path: Some(path),
        })
    }

    pub fn with_own_fingerprint(mut self, fingerprint: Fingerprint) -> Self {
        self.own_fingerprint = Some(fingerprint);
        self
    }

    pub fn shared_registry(&self) -> Arc<RwLock<IdentityRegistry>> {
        self.registry.clone()
    }
}

impl std::fmt::Debug for IdentityConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (nodes, clients) = self
            .registry
            .read()
            .map(|registry| (registry.node_count(), registry.client_count()))
            .unwrap_or((0, 0));
        f.debug_struct("IdentityConfig")
            .field("registered_nodes", &nodes)
            .field("registered_clients", &clients)
            .field("own_fingerprint", &self.own_fingerprint)
            .field("registry_path", &self.registry_path)
            .finish()
    }
}

// ---------------------------------------------------------------------------
// CFG2 identity-change entries (defined, gated, not yet issued)
// ---------------------------------------------------------------------------

/// One identity-registry change, as it will travel in the Raft log
/// once every node advertises the identity capability (WP-3 Hello
/// gate). Encoding: [`CONFIG2_PREFIX`] + tag + fields, integers
/// little-endian like CFG1. Decoding is exact-length: trailing
/// bytes, unknown tags and invalid names/ids decode to `None`,
/// mirroring `decode_config`, so a malformed entry can never be
/// half-applied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IdentityChange {
    RegisterNode {
        node_id: NodeId,
        fingerprint: Fingerprint,
    },
    RevokeNode {
        node_id: NodeId,
    },
    RegisterClient {
        name: String,
        fingerprint: Fingerprint,
        can_write: bool,
    },
    RevokeClient {
        name: String,
    },
}

pub fn encode_identity_change(change: &IdentityChange) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(CONFIG2_PREFIX);
    match change {
        IdentityChange::RegisterNode {
            node_id,
            fingerprint,
        } => {
            out.push(1);
            out.extend_from_slice(&node_id.to_le_bytes());
            out.extend_from_slice(fingerprint.as_bytes());
        }
        IdentityChange::RevokeNode { node_id } => {
            out.push(2);
            out.extend_from_slice(&node_id.to_le_bytes());
        }
        IdentityChange::RegisterClient {
            name,
            fingerprint,
            can_write,
        } => {
            out.push(3);
            out.extend_from_slice(&(name.len() as u32).to_le_bytes());
            out.extend_from_slice(name.as_bytes());
            out.extend_from_slice(fingerprint.as_bytes());
            out.push(if *can_write { 1 } else { 0 });
        }
        IdentityChange::RevokeClient { name } => {
            out.push(4);
            out.extend_from_slice(&(name.len() as u32).to_le_bytes());
            out.extend_from_slice(name.as_bytes());
        }
    }
    out
}

/// Decode a CFG2 entry; `None` for anything that is not an exact,
/// well-formed CFG2 identity change (including CFG1 entries and
/// ordinary commands).
pub fn decode_identity_change(command: &[u8]) -> Option<IdentityChange> {
    let rest = command.strip_prefix(CONFIG2_PREFIX)?;
    let (tag, rest) = rest.split_first()?;
    match tag {
        1 => {
            if rest.len() != 8 + 32 {
                return None;
            }
            let node_id = u64::from_le_bytes(rest[0..8].try_into().ok()?);
            if node_id == CLIENT_SENDER_ID {
                return None;
            }
            let fingerprint = Fingerprint::from_bytes(rest[8..40].try_into().ok()?);
            Some(IdentityChange::RegisterNode {
                node_id,
                fingerprint,
            })
        }
        2 => {
            if rest.len() != 8 {
                return None;
            }
            let node_id = u64::from_le_bytes(rest[0..8].try_into().ok()?);
            if node_id == CLIENT_SENDER_ID {
                return None;
            }
            Some(IdentityChange::RevokeNode { node_id })
        }
        3 => {
            if rest.len() < 4 {
                return None;
            }
            let name_len = u32::from_le_bytes(rest[0..4].try_into().ok()?) as usize;
            if rest.len() != 4 + name_len + 32 + 1 {
                return None;
            }
            let name = String::from_utf8(rest[4..4 + name_len].to_vec()).ok()?;
            if !valid_name(&name) {
                return None;
            }
            let fingerprint =
                Fingerprint::from_bytes(rest[4 + name_len..4 + name_len + 32].try_into().ok()?);
            let can_write = match rest[4 + name_len + 32] {
                0 => false,
                1 => true,
                _ => return None,
            };
            Some(IdentityChange::RegisterClient {
                name,
                fingerprint,
                can_write,
            })
        }
        4 => {
            if rest.len() < 4 {
                return None;
            }
            let name_len = u32::from_le_bytes(rest[0..4].try_into().ok()?) as usize;
            if rest.len() != 4 + name_len {
                return None;
            }
            let name = String::from_utf8(rest[4..].to_vec()).ok()?;
            if !valid_name(&name) {
                return None;
            }
            Some(IdentityChange::RevokeClient { name })
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha256_known_vectors() {
        // FIPS 180-4 / NIST example vectors.
        assert_eq!(
            Fingerprint(sha256(b"")).to_hex(),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            Fingerprint(sha256(b"abc")).to_hex(),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        // 56-byte message: padding spills into a second block.
        assert_eq!(
            Fingerprint(sha256(
                b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"
            ))
            .to_hex(),
            "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
        );
        assert_eq!(
            Fingerprint::of_certificate_der(b"abc"),
            Fingerprint::from_hex(
                "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
            )
            .unwrap()
        );
    }

    #[test]
    fn fingerprint_hex_forms() {
        let fp = Fingerprint::from_bytes([0xab; 32]);
        assert_eq!(fp.to_hex(), "ab".repeat(32));
        assert_eq!(Fingerprint::from_hex(&"AB".repeat(32)).unwrap(), fp);
        assert_eq!(
            Fingerprint::from_hex(&vec!["ab"; 32].join(":")).unwrap(),
            fp
        );
        assert!(Fingerprint::from_hex("abcd").is_err());
        assert!(Fingerprint::from_hex(&"zz".repeat(32)).is_err());
        assert!(Fingerprint::from_hex(&"ab".repeat(33)).is_err());
    }
}
