//! Length-prefixed binary wire format for peer RPC and the client
//! protocol (same listener).
//!
//! Every RPC and response travels in an [`Envelope`]: sender id,
//! per-sender boot id + monotonic sequence (replay window on the
//! receiver), a random nonce echoed by the response, and the encoded
//! RPC/response body. When a shared secret is configured the body is
//! sealed with ChaCha20-Poly1305 AEAD (via `vazi-crypto`, key derived
//! from the secret with Argon2id): unauthenticated, wrong-key or
//! tampered frames fail to open and are rejected before dispatch, and
//! responses are authenticated the same way (a forged AppendEntries
//! ack cannot manufacture a majority). Without a secret the envelope
//! is plaintext and anyone reaching the port can propose writes —
//! that mode is explicitly insecure and logged as a warning at node
//! startup. See `docs/CONSENSUS_HA.md`.
//!
//! Frame: `[len u32 BE][payload]`. All integers are big-endian.
//! Decoders bounds-check every field and reject oversized frames.
//!
//! Compatibility rule (Phase 3, WP-3): existing encodings never
//! gain appended fields — every decoder rejects trailing bytes, so
//! an appended field would make an older node reject (RPCs) or
//! silently ignore (config entries) the whole message. New
//! capabilities therefore arrive as new RPC/response tags that are
//! only sent to a peer that advertised them in `Hello`, and new
//! log-entry formats use new versioned prefixes behind the same
//! capability gate. A peer that never answers `Hello` (an older
//! binary rejects the unknown tag) is treated as protocol 1 with
//! no features: the cluster keeps working in the old mode, and
//! nothing new is ever sent to it.

use crate::{Entry, NodeId};
use std::io::{Read, Write};

/// Frame cap: 320 MiB, so a replicated write statement carrying a
/// 128 MiB media value (hex/base64 in SQL text) fits, and a snapshot
/// up to ~320 MiB fits in one InstallSnapshot frame. A frame is
/// materialised in RAM on every peer.
pub const MAX_FRAME_BYTES: usize = 320 * 1024 * 1024;

/// Sender id used by standalone clients (not a cluster member).
pub const CLIENT_SENDER_ID: NodeId = 0;

// ---------------------------------------------------------------------------
// Protocol versions and capability negotiation (Hello)
// ---------------------------------------------------------------------------

/// Oldest wire protocol this binary can speak. Protocol 1 is the
/// pre-WP-3 wire: tags 1-8, no `Hello`, no pre-vote. Speaking
/// protocol 1 to an older peer is always safe; it is the rolling
/// upgrade fallback.
pub const PROTOCOL_MIN: u32 = 1;
/// Newest wire protocol this binary can speak. Protocol 2 adds
/// the `Hello`/`PreVote` tags (16/17) and feature negotiation;
/// every protocol-1 message keeps its exact encoding.
pub const PROTOCOL_MAX: u32 = 2;

/// Feature bits advertised in `Hello`. A feature is only ever used
/// with a peer when *both* sides advertised it (see
/// [`negotiate`]); bits are never reused or repurposed.
pub mod feature {
    /// Raft pre-vote (dissertation §9.6): a partitioned or
    /// rejoining node cannot raise the cluster term.
    pub const PRE_VOTE: u64 = 1 << 0;
    /// Understands CFG2 identity config entries
    /// (`identity::CONFIG2_PREFIX`) well enough that issuing one
    /// is safe. Defined so the gate can be negotiated, but *not*
    /// advertised by default: this version reserves and ignores
    /// CFG2 entries instead of applying them, so advertising it
    /// would let a peer issue identity changes that silently do
    /// not take effect here. Advertise only once CFG2 apply is
    /// implemented.
    pub const IDENTITY_CFG2: u64 = 1 << 1;
    /// Streamed InstallSnapshot (WP-4, wired WP-9): chunked
    /// `VAZISSTR` v2 transfer (RPC tags 9/10/11, response tag 6)
    /// instead of one whole-envelope frame. Only sent to peers
    /// that advertised this bit; everyone else keeps receiving
    /// the legacy single-frame InstallSnapshot.
    pub const STREAMED_SNAPSHOT: u64 = 1 << 2;
}

/// Features this binary advertises by default. Operators/embedders
/// may override via `ClusterConfig::advertised_features` (e.g.
/// clear `PRE_VOTE` to pin a node to the old election behaviour
/// during a rolling upgrade).
pub const LOCAL_FEATURES: u64 = feature::PRE_VOTE | feature::STREAMED_SNAPSHOT;

/// Outcome of a successful `Hello` negotiation with one peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Negotiation {
    /// Agreed protocol version: the highest both sides speak.
    pub protocol: u32,
    /// Features both sides advertised. Always 0 when the agreed
    /// protocol is 1 (features only exist from protocol 2).
    pub features: u64,
}

impl Negotiation {
    pub fn has(&self, feature_bit: u64) -> bool {
        self.features & feature_bit != 0
    }
}

/// Negotiate protocol version and features with a peer that
/// advertised `[remote_min, remote_max]` and `remote_features`.
/// Returns `None` when the version ranges do not overlap — a
/// clear refusal, never a guess: the caller must not send that
/// peer new-feature RPCs, and (when the peer's minimum is above
/// our maximum) the peer will reject our protocol-1 RPCs itself.
pub fn negotiate(
    local_min: u32,
    local_max: u32,
    local_features: u64,
    remote_min: u32,
    remote_max: u32,
    remote_features: u64,
) -> Option<Negotiation> {
    let protocol = local_max.min(remote_max);
    if protocol < local_min.max(remote_min) {
        return None;
    }
    let features = if protocol >= 2 {
        local_features & remote_features
    } else {
        0
    };
    Some(Negotiation { protocol, features })
}

/// Shared-secret wire authentication key. Derived from the operator
/// secret with Argon2id (fixed application salt: every node and
/// client must derive the identical key from the identical secret),
/// or supplied as raw key bytes by an embedder/KMS. Never logged;
/// `Debug` is redacted.
#[derive(Clone)]
pub struct AuthKey(vazi_crypto::AeadKey);

impl std::fmt::Debug for AuthKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AuthKey(<redacted>)")
    }
}

const AUTH_KDF_SALT: &[u8] = b"vazi-consensus-wire-v1";

impl AuthKey {
    /// Derive the wire key from a shared secret (minimum 16
    /// characters; use a long random secret in production).
    pub fn from_secret(secret: &str) -> Result<Self, String> {
        if secret.chars().count() < 16 {
            return Err("consensus shared secret must be at least 16 characters".to_string());
        }
        let key =
            vazi_crypto::derive_key(secret, AUTH_KDF_SALT, vazi_crypto::Argon2Params::default())
                .map_err(|e| e.message.clone())?;
        Ok(AuthKey(key))
    }

    /// Raw 32-byte key (embedders that manage key material
    /// themselves, e.g. from a KMS).
    pub fn from_key_bytes(bytes: [u8; 32]) -> Self {
        AuthKey(vazi_crypto::AeadKey(bytes))
    }

    fn seal(&self, aad: &[u8], plaintext: &[u8]) -> Result<Vec<u8>, String> {
        vazi_crypto::seal(&self.0, aad, plaintext).map_err(|e| e.message.clone())
    }

    fn open(&self, aad: &[u8], sealed: &[u8]) -> Result<Vec<u8>, String> {
        vazi_crypto::open(&self.0, aad, sealed).map_err(|_| "authentication failed".to_string())
    }
}

/// One authenticated (or explicitly plaintext) RPC/response frame
/// body. `seq` is monotonic per `(sender_id, boot_id)`; receivers
/// keep a sliding replay window per sender boot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Envelope {
    pub sender_id: NodeId,
    pub boot_id: u64,
    pub seq: u64,
    pub nonce: [u8; 16],
    pub sealed: bool,
    /// Encoded RPC/response, AEAD-sealed when `sealed` is true.
    pub body: Vec<u8>,
}

impl Envelope {
    fn aad(&self) -> Vec<u8> {
        let mut aad = Vec::with_capacity(41);
        aad.push(1u8); // envelope version
        aad.extend_from_slice(&self.sender_id.to_be_bytes());
        aad.extend_from_slice(&self.boot_id.to_be_bytes());
        aad.extend_from_slice(&self.seq.to_be_bytes());
        aad.extend_from_slice(&self.nonce);
        aad.push(if self.sealed { 1 } else { 0 });
        aad
    }

    /// Build a request envelope for `rpc`. Returns the envelope and
    /// the nonce the response must echo.
    pub fn request(
        auth: Option<&AuthKey>,
        sender_id: NodeId,
        boot_id: u64,
        seq: u64,
        rpc: &Rpc,
    ) -> Result<Self, String> {
        let nonce_bytes = vazi_crypto::random_bytes(16).map_err(|e| e.message.clone())?;
        let mut nonce = [0u8; 16];
        nonce.copy_from_slice(&nonce_bytes);
        let mut env = Envelope {
            sender_id,
            boot_id,
            seq,
            nonce,
            sealed: auth.is_some(),
            body: Vec::new(),
        };
        let plaintext = encode_rpc(rpc);
        env.body = match auth {
            Some(key) => key.seal(&env.aad(), &plaintext)?,
            None => plaintext,
        };
        Ok(env)
    }

    /// Build the response envelope answering `request`: same nonce
    /// (echoed inside the sealed body as well as the header), seq
    /// echoed from the request.
    pub fn response(
        auth: Option<&AuthKey>,
        sender_id: NodeId,
        boot_id: u64,
        request: &Envelope,
        resp: &RpcResponse,
    ) -> Result<Self, String> {
        let mut env = Envelope {
            sender_id,
            boot_id,
            seq: request.seq,
            nonce: request.nonce,
            sealed: auth.is_some(),
            body: Vec::new(),
        };
        let mut plaintext = Vec::with_capacity(16 + 64);
        plaintext.extend_from_slice(&request.nonce);
        plaintext.extend_from_slice(&encode_response(resp));
        env.body = match auth {
            Some(key) => key.seal(&env.aad(), &plaintext)?,
            None => plaintext,
        };
        Ok(env)
    }

    /// Verify and decode a request envelope. Fails closed: a sealed
    /// envelope with no key configured, a plaintext envelope when a
    /// key is configured, a wrong key and any tampering are all
    /// rejected.
    pub fn open_request(&self, auth: Option<&AuthKey>) -> Result<Rpc, String> {
        let plaintext = self.open_body(auth)?;
        decode_rpc(&plaintext)
    }

    /// Verify and decode a response envelope answering `request`:
    /// nonce must echo the request nonce inside the authenticated
    /// body, so a replayed response to a different request is
    /// rejected.
    pub fn open_response(
        &self,
        auth: Option<&AuthKey>,
        request: &Envelope,
    ) -> Result<RpcResponse, String> {
        if self.nonce != request.nonce || self.seq != request.seq {
            return Err("response does not match request nonce/sequence".to_string());
        }
        let plaintext = self.open_body(auth)?;
        if plaintext.len() < 16 || plaintext[..16] != request.nonce {
            return Err("response nonce echo mismatch".to_string());
        }
        decode_response(&plaintext[16..])
    }

    fn open_body(&self, auth: Option<&AuthKey>) -> Result<Vec<u8>, String> {
        match (auth, self.sealed) {
            (Some(key), true) => key.open(&self.aad(), &self.body),
            (Some(_), false) => {
                Err("authentication failed: plaintext frame, shared secret required".to_string())
            }
            (None, true) => Err(
                "authentication failed: sealed frame but no shared secret configured".to_string(),
            ),
            (None, false) => Ok(self.body.clone()),
        }
    }
}

pub fn encode_envelope(env: &Envelope) -> Vec<u8> {
    let mut w = Writer(Vec::new());
    w.u8(1);
    w.u64(env.sender_id);
    w.u64(env.boot_id);
    w.u64(env.seq);
    w.0.extend_from_slice(&env.nonce);
    w.bool(env.sealed);
    w.bytes(&env.body);
    w.0
}

pub fn decode_envelope(data: &[u8]) -> Result<Envelope, String> {
    let mut r = Reader { data, pos: 0 };
    let version = r.u8()?;
    if version != 1 {
        return Err(format!("unknown envelope version {version}"));
    }
    let sender_id = r.u64()?;
    let boot_id = r.u64()?;
    let seq = r.u64()?;
    let nonce: [u8; 16] = r.take(16)?.try_into().unwrap();
    let sealed = r.bool()?;
    let body = r.bytes()?;
    r.done()?;
    Ok(Envelope {
        sender_id,
        boot_id,
        seq,
        nonce,
        sealed,
        body,
    })
}

/// Sliding-window replay check (IPsec-style) for one
/// `(sender_id, boot_id)` stream: sequence numbers must not repeat
/// within a 1024-message window behind the highest seen.
#[derive(Debug, Clone, Default)]
pub struct ReplayWindow {
    max_seq: u64,
    /// Bit i (0 = max_seq) set when that sequence was seen.
    bits: [u64; 16],
    started: bool,
}

impl ReplayWindow {
    /// Returns true and records `seq` if it is fresh; false if it is
    /// a replay or too old to verify.
    pub fn check_and_record(&mut self, seq: u64) -> bool {
        if seq == 0 {
            return false;
        }
        if !self.started {
            self.started = true;
            self.max_seq = seq;
            self.bits = [0; 16];
            self.bits[0] = 1;
            return true;
        }
        if seq > self.max_seq {
            let shift = seq - self.max_seq;
            if shift >= 1024 {
                self.bits = [0; 16];
            } else {
                // Shift bitmap up by `shift` bits (bit i tracks
                // max_seq - i).
                let word_shift = (shift / 64) as usize;
                let bit_shift = (shift % 64) as u32;
                let mut next = [0u64; 16];
                for i in (0..16).rev() {
                    let mut v = 0u64;
                    if i >= word_shift {
                        v = self.bits[i - word_shift] << bit_shift;
                        if bit_shift > 0 && i > word_shift {
                            v |= self.bits[i - word_shift - 1] >> (64 - bit_shift);
                        }
                    }
                    next[i] = v;
                }
                self.bits = next;
            }
            self.max_seq = seq;
            self.bits[0] |= 1;
            return true;
        }
        let behind = self.max_seq - seq;
        if behind >= 1024 {
            return false;
        }
        let word = (behind / 64) as usize;
        let bit = 1u64 << (behind % 64);
        if self.bits[word] & bit != 0 {
            return false;
        }
        self.bits[word] |= bit;
        true
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rpc {
    RequestVote {
        term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
    },
    AppendEntries {
        term: u64,
        leader_id: NodeId,
        prev_log_index: u64,
        prev_log_term: u64,
        leader_commit: u64,
        entries: Vec<Entry>,
    },
    /// Leader → lagging follower: install this snapshot (state as of
    /// `last_included_index`) instead of replaying compacted log
    /// entries. `data` is the snapshot envelope (header + checksum +
    /// state-machine payload; see `crate::snapshot`).
    InstallSnapshot {
        term: u64,
        leader_id: NodeId,
        last_included_index: u64,
        last_included_term: u64,
        data: Vec<u8>,
    },
    ClientWrite {
        command: Vec<u8>,
        forwarded: bool,
    },
    ClientRead {
        command: Vec<u8>,
        forwarded: bool,
    },
    /// ReadIndex-style barrier: the leader confirms leadership with
    /// a quorum heartbeat round and returns its commit index; the
    /// caller waits for its local applied index to cover it, then
    /// reads locally with full fidelity (params, identity, types).
    /// Added for the vazi-server integration; older nodes reject
    /// the unknown tag, so upgrade every node together.
    ClientReadBarrier {
        forwarded: bool,
    },
    /// Client request to add (`add=true`, with the new node's
    /// address) or remove one voting member. Forwarded to the leader
    /// like a write; single-server change, see docs.
    ClientMembership {
        add: bool,
        node_id: NodeId,
        addr: Option<String>,
        forwarded: bool,
    },
    Status,
    /// Capability negotiation (tag 16, protocol 2). Sent to a peer
    /// before any new-feature RPC is used with it, and refreshed
    /// periodically so upgrades/downgrades are noticed. An older
    /// node rejects the unknown tag, which is exactly how a new
    /// node learns the peer is protocol 1 (legacy) and must only
    /// ever receive protocol-1 messages. `node_id` must equal the
    /// envelope sender (checked on receipt, like `candidate_id`).
    Hello {
        node_id: NodeId,
        protocol_min: u32,
        protocol_max: u32,
        features: u64,
    },
    /// Raft pre-vote (tag 17, protocol 2, feature
    /// [`feature::PRE_VOTE`]): "would you vote for me at
    /// `term` (= candidate's current term + 1) if I campaigned?"
    /// Answering must not change any persistent or volatile state
    /// on the responder — no term bump, no `voted_for`, no
    /// election-deadline reset — so a partitioned node probing
    /// with pre-votes cannot disrupt a healthy cluster, and only
    /// starts a real election (raising its term) once a majority
    /// has said yes. Only sent to peers that advertised
    /// `PRE_VOTE` in `Hello`.
    PreVote {
        term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
    },
    /// Streamed snapshot transfer (tags 9/10/11, protocol 2,
    /// feature [`feature::STREAMED_SNAPSHOT`]): `frame` is one
    /// `snapshot::StreamFrame::encode()` output (Begin / Chunk /
    /// End). Only sent to peers that advertised the feature; an
    /// older node rejects the unknown tags, which is exactly why
    /// sending them is capability-gated. Chunk frames are
    /// <= chunk_size + small overhead, far under the frame cap,
    /// so snapshots larger than the legacy frame cap transfer
    /// with bounded memory on both sides.
    InstallSnapshotBegin {
        term: u64,
        leader_id: NodeId,
        frame: Vec<u8>,
    },
    InstallSnapshotChunk {
        term: u64,
        leader_id: NodeId,
        frame: Vec<u8>,
    },
    InstallSnapshotEnd {
        term: u64,
        leader_id: NodeId,
        frame: Vec<u8>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RpcResponse {
    Vote {
        term: u64,
        granted: bool,
    },
    Append {
        term: u64,
        success: bool,
        conflict_index: u64,
        conflict_term: u64,
    },
    Snapshot {
        term: u64,
        success: bool,
    },
    /// Client write/read/membership result: `Ok(bytes)` or
    /// `Err(message)`, plus the current leader hint when known.
    Client {
        result: Result<Vec<u8>, String>,
        leader_hint: Option<NodeId>,
    },
    Status(String),
    /// Answer to `Hello` (tag 16): the responder's own version
    /// range and advertised features, and whether the ranges
    /// overlap (`accepted`). `accepted=false` is a clear protocol
    /// refusal — the two binaries have no version in common and
    /// must not exchange peer RPCs until one is upgraded.
    Hello {
        node_id: NodeId,
        protocol_min: u32,
        protocol_max: u32,
        features: u64,
        accepted: bool,
    },
    /// Answer to `PreVote` (tag 17): the responder's current term
    /// (so a stale candidate can sync its term without having
    /// disrupted anyone) and whether it would vote.
    PreVote {
        term: u64,
        granted: bool,
    },
    /// Answer to a streamed-snapshot frame (tag 6):
    /// `received_bytes` is the receiver's verified resume offset
    /// (retransmit from there on `success=false`); `error` says
    /// why a frame was refused. A successful End ack means the
    /// snapshot was verified, installed and restored.
    SnapshotChunk {
        term: u64,
        success: bool,
        received_bytes: u64,
        error: Option<String>,
    },
}

struct Writer(Vec<u8>);
impl Writer {
    fn u8(&mut self, v: u8) {
        self.0.push(v);
    }
    fn u32(&mut self, v: u32) {
        self.0.extend_from_slice(&v.to_be_bytes());
    }
    fn u64(&mut self, v: u64) {
        self.0.extend_from_slice(&v.to_be_bytes());
    }
    fn bytes(&mut self, v: &[u8]) {
        self.u32(v.len() as u32);
        self.0.extend_from_slice(v);
    }
    fn bool(&mut self, v: bool) {
        self.u8(if v { 1 } else { 0 });
    }
}

struct Reader<'a> {
    data: &'a [u8],
    pos: usize,
}
impl<'a> Reader<'a> {
    fn remaining(&self) -> usize {
        self.data.len().saturating_sub(self.pos)
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        if self.pos + n > self.data.len() {
            return Err("truncated frame".to_string());
        }
        let out = &self.data[self.pos..self.pos + n];
        self.pos += n;
        Ok(out)
    }
    fn u8(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> Result<u32, String> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64, String> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn bytes(&mut self) -> Result<Vec<u8>, String> {
        let len = self.u32()? as usize;
        if len > MAX_FRAME_BYTES {
            return Err("field too large".to_string());
        }
        Ok(self.take(len)?.to_vec())
    }
    fn bool(&mut self) -> Result<bool, String> {
        Ok(self.u8()? != 0)
    }
    fn done(&self) -> Result<(), String> {
        if self.pos != self.data.len() {
            return Err("trailing bytes in frame".to_string());
        }
        Ok(())
    }
}

// Tag allocation: 1-8 are protocol 1 (frozen encodings). Tags
// 9-15 stay reserved — WP-0 pinned that an older node rejects
// them, and keeping them unassigned leaves room for future
// protocol-1-compatible extensions without ambiguity during a
// rolling upgrade. Phase-3 (protocol 2) tags start at 16 and are
// only sent to peers that advertised the matching feature.
pub fn encode_rpc(rpc: &Rpc) -> Vec<u8> {
    let mut w = Writer(Vec::new());
    match rpc {
        Rpc::RequestVote {
            term,
            candidate_id,
            last_log_index,
            last_log_term,
        } => {
            w.u8(1);
            w.u64(*term);
            w.u64(*candidate_id);
            w.u64(*last_log_index);
            w.u64(*last_log_term);
        }
        Rpc::AppendEntries {
            term,
            leader_id,
            prev_log_index,
            prev_log_term,
            leader_commit,
            entries,
        } => {
            w.u8(2);
            w.u64(*term);
            w.u64(*leader_id);
            w.u64(*prev_log_index);
            w.u64(*prev_log_term);
            w.u64(*leader_commit);
            w.u32(entries.len() as u32);
            for entry in entries {
                w.u64(entry.term);
                w.u64(entry.index);
                w.bytes(&entry.command);
            }
        }
        Rpc::ClientWrite { command, forwarded } => {
            w.u8(3);
            w.bool(*forwarded);
            w.bytes(command);
        }
        Rpc::ClientRead { command, forwarded } => {
            w.u8(4);
            w.bool(*forwarded);
            w.bytes(command);
        }
        Rpc::Status => w.u8(5),
        Rpc::ClientReadBarrier { forwarded } => {
            w.u8(8);
            w.bool(*forwarded);
        }
        Rpc::InstallSnapshot {
            term,
            leader_id,
            last_included_index,
            last_included_term,
            data,
        } => {
            w.u8(6);
            w.u64(*term);
            w.u64(*leader_id);
            w.u64(*last_included_index);
            w.u64(*last_included_term);
            w.bytes(data);
        }
        Rpc::ClientMembership {
            add,
            node_id,
            addr,
            forwarded,
        } => {
            w.u8(7);
            w.bool(*add);
            w.u64(*node_id);
            w.bool(*forwarded);
            match addr {
                Some(addr) => {
                    w.bool(true);
                    w.bytes(addr.as_bytes());
                }
                None => w.bool(false),
            }
        }
        Rpc::Hello {
            node_id,
            protocol_min,
            protocol_max,
            features,
        } => {
            w.u8(16);
            w.u64(*node_id);
            w.u32(*protocol_min);
            w.u32(*protocol_max);
            w.u64(*features);
        }
        Rpc::PreVote {
            term,
            candidate_id,
            last_log_index,
            last_log_term,
        } => {
            w.u8(17);
            w.u64(*term);
            w.u64(*candidate_id);
            w.u64(*last_log_index);
            w.u64(*last_log_term);
        }
        Rpc::InstallSnapshotBegin {
            term,
            leader_id,
            frame,
        } => {
            w.u8(9);
            w.u64(*term);
            w.u64(*leader_id);
            w.bytes(frame);
        }
        Rpc::InstallSnapshotChunk {
            term,
            leader_id,
            frame,
        } => {
            w.u8(10);
            w.u64(*term);
            w.u64(*leader_id);
            w.bytes(frame);
        }
        Rpc::InstallSnapshotEnd {
            term,
            leader_id,
            frame,
        } => {
            w.u8(11);
            w.u64(*term);
            w.u64(*leader_id);
            w.bytes(frame);
        }
    }
    w.0
}

pub fn decode_rpc(data: &[u8]) -> Result<Rpc, String> {
    let mut r = Reader { data, pos: 0 };
    let rpc = match r.u8()? {
        1 => Rpc::RequestVote {
            term: r.u64()?,
            candidate_id: r.u64()?,
            last_log_index: r.u64()?,
            last_log_term: r.u64()?,
        },
        2 => {
            let term = r.u64()?;
            let leader_id = r.u64()?;
            let prev_log_index = r.u64()?;
            let prev_log_term = r.u64()?;
            let leader_commit = r.u64()?;
            let count = r.u32()? as usize;
            // Each entry needs at least term+index+len = 20 bytes
            // on the wire: a count the remaining frame cannot hold
            // is malformed, and initial capacity is capped so a
            // hostile count cannot force a huge preallocation.
            if count > 1_000_000 || count > r.remaining() / 20 {
                return Err("too many entries in frame".to_string());
            }
            let mut entries = Vec::with_capacity(count.min(1024));
            for _ in 0..count {
                entries.push(Entry {
                    term: r.u64()?,
                    index: r.u64()?,
                    command: r.bytes()?,
                });
            }
            Rpc::AppendEntries {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                leader_commit,
                entries,
            }
        }
        3 => Rpc::ClientWrite {
            forwarded: r.bool()?,
            command: r.bytes()?,
        },
        4 => Rpc::ClientRead {
            forwarded: r.bool()?,
            command: r.bytes()?,
        },
        5 => Rpc::Status,
        8 => Rpc::ClientReadBarrier {
            forwarded: r.bool()?,
        },
        6 => Rpc::InstallSnapshot {
            term: r.u64()?,
            leader_id: r.u64()?,
            last_included_index: r.u64()?,
            last_included_term: r.u64()?,
            data: r.bytes()?,
        },
        7 => {
            let add = r.bool()?;
            let node_id = r.u64()?;
            let forwarded = r.bool()?;
            let addr = if r.bool()? {
                Some(
                    String::from_utf8(r.bytes()?)
                        .map_err(|_| "membership address is not UTF-8".to_string())?,
                )
            } else {
                None
            };
            Rpc::ClientMembership {
                add,
                node_id,
                addr,
                forwarded,
            }
        }
        16 => Rpc::Hello {
            node_id: r.u64()?,
            protocol_min: r.u32()?,
            protocol_max: r.u32()?,
            features: r.u64()?,
        },
        17 => Rpc::PreVote {
            term: r.u64()?,
            candidate_id: r.u64()?,
            last_log_index: r.u64()?,
            last_log_term: r.u64()?,
        },
        9 => Rpc::InstallSnapshotBegin {
            term: r.u64()?,
            leader_id: r.u64()?,
            frame: r.bytes()?,
        },
        10 => Rpc::InstallSnapshotChunk {
            term: r.u64()?,
            leader_id: r.u64()?,
            frame: r.bytes()?,
        },
        11 => Rpc::InstallSnapshotEnd {
            term: r.u64()?,
            leader_id: r.u64()?,
            frame: r.bytes()?,
        },
        tag => return Err(format!("unknown rpc tag {tag}")),
    };
    r.done()?;
    Ok(rpc)
}

pub fn encode_response(resp: &RpcResponse) -> Vec<u8> {
    let mut w = Writer(Vec::new());
    match resp {
        RpcResponse::Vote { term, granted } => {
            w.u8(1);
            w.u64(*term);
            w.bool(*granted);
        }
        RpcResponse::Append {
            term,
            success,
            conflict_index,
            conflict_term,
        } => {
            w.u8(2);
            w.u64(*term);
            w.bool(*success);
            w.u64(*conflict_index);
            w.u64(*conflict_term);
        }
        RpcResponse::Client {
            result,
            leader_hint,
        } => {
            w.u8(3);
            match leader_hint {
                Some(id) => {
                    w.bool(true);
                    w.u64(*id);
                }
                None => w.bool(false),
            }
            match result {
                Ok(bytes) => {
                    w.bool(true);
                    w.bytes(bytes);
                }
                Err(message) => {
                    w.bool(false);
                    w.bytes(message.as_bytes());
                }
            }
        }
        RpcResponse::Status(text) => {
            w.u8(4);
            w.bytes(text.as_bytes());
        }
        RpcResponse::Snapshot { term, success } => {
            w.u8(5);
            w.u64(*term);
            w.bool(*success);
        }
        RpcResponse::Hello {
            node_id,
            protocol_min,
            protocol_max,
            features,
            accepted,
        } => {
            w.u8(16);
            w.u64(*node_id);
            w.u32(*protocol_min);
            w.u32(*protocol_max);
            w.u64(*features);
            w.bool(*accepted);
        }
        RpcResponse::SnapshotChunk {
            term,
            success,
            received_bytes,
            error,
        } => {
            w.u8(6);
            w.u64(*term);
            w.bool(*success);
            w.u64(*received_bytes);
            match error {
                Some(message) => {
                    w.bool(true);
                    w.bytes(message.as_bytes());
                }
                None => w.bool(false),
            }
        }
        RpcResponse::PreVote { term, granted } => {
            w.u8(17);
            w.u64(*term);
            w.bool(*granted);
        }
    }
    w.0
}

pub fn decode_response(data: &[u8]) -> Result<RpcResponse, String> {
    let mut r = Reader { data, pos: 0 };
    let resp = match r.u8()? {
        1 => RpcResponse::Vote {
            term: r.u64()?,
            granted: r.bool()?,
        },
        2 => RpcResponse::Append {
            term: r.u64()?,
            success: r.bool()?,
            conflict_index: r.u64()?,
            conflict_term: r.u64()?,
        },
        3 => {
            let leader_hint = if r.bool()? { Some(r.u64()?) } else { None };
            let ok = r.bool()?;
            let payload = r.bytes()?;
            let result = if ok {
                Ok(payload)
            } else {
                Err(String::from_utf8_lossy(&payload).into_owned())
            };
            RpcResponse::Client {
                result,
                leader_hint,
            }
        }
        4 => RpcResponse::Status(String::from_utf8_lossy(&r.bytes()?).into_owned()),
        5 => RpcResponse::Snapshot {
            term: r.u64()?,
            success: r.bool()?,
        },
        16 => RpcResponse::Hello {
            node_id: r.u64()?,
            protocol_min: r.u32()?,
            protocol_max: r.u32()?,
            features: r.u64()?,
            accepted: r.bool()?,
        },
        17 => RpcResponse::PreVote {
            term: r.u64()?,
            granted: r.bool()?,
        },
        6 => RpcResponse::SnapshotChunk {
            term: r.u64()?,
            success: r.bool()?,
            received_bytes: r.u64()?,
            error: if r.bool()? {
                Some(String::from_utf8_lossy(&r.bytes()?).into_owned())
            } else {
                None
            },
        },
        tag => return Err(format!("unknown response tag {tag}")),
    };
    r.done()?;
    Ok(resp)
}

pub fn write_frame(stream: &mut impl Write, payload: &[u8]) -> std::io::Result<()> {
    stream.write_all(&(payload.len() as u32).to_be_bytes())?;
    stream.write_all(payload)?;
    stream.flush()
}

pub fn read_frame(stream: &mut impl Read) -> Result<Vec<u8>, String> {
    let mut header = [0u8; 4];
    stream
        .read_exact(&mut header)
        .map_err(|e| format!("read frame header: {e}"))?;
    let len = u32::from_be_bytes(header) as usize;
    if len > MAX_FRAME_BYTES {
        return Err(format!("frame too large: {len} bytes"));
    }
    // Grow with bytes actually received: the announced length is
    // unauthenticated, so it must not force a full-size allocation
    // up front (a 320 MiB announcement costs 64 KiB until data
    // actually arrives).
    let mut payload = Vec::with_capacity(len.min(64 * 1024));
    let mut chunk = [0u8; 64 * 1024];
    while payload.len() < len {
        let want = (len - payload.len()).min(chunk.len());
        match stream.read(&mut chunk[..want]) {
            Ok(0) => return Err("read frame payload: connection closed".to_string()),
            Ok(n) => payload.extend_from_slice(&chunk[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(format!("read frame payload: {e}")),
        }
    }
    Ok(payload)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rpc_round_trip() {
        let rpcs = vec![
            Rpc::RequestVote {
                term: 3,
                candidate_id: 2,
                last_log_index: 10,
                last_log_term: 2,
            },
            Rpc::AppendEntries {
                term: 3,
                leader_id: 1,
                prev_log_index: 9,
                prev_log_term: 2,
                leader_commit: 8,
                entries: vec![
                    Entry {
                        term: 3,
                        index: 10,
                        command: b"INSERT INTO t VALUES (1)".to_vec(),
                    },
                    Entry {
                        term: 3,
                        index: 11,
                        command: Vec::new(),
                    },
                ],
            },
            Rpc::ClientWrite {
                command: b"CREATE TABLE t (id BIGINT)".to_vec(),
                forwarded: true,
            },
            Rpc::ClientRead {
                command: b"SELECT 1".to_vec(),
                forwarded: false,
            },
            Rpc::Status,
            Rpc::InstallSnapshot {
                term: 4,
                leader_id: 1,
                last_included_index: 42,
                last_included_term: 3,
                data: vec![1, 2, 3],
            },
            Rpc::ClientMembership {
                add: true,
                node_id: 4,
                addr: Some("127.0.0.1:7704".to_string()),
                forwarded: false,
            },
        ];
        for rpc in rpcs {
            assert_eq!(decode_rpc(&encode_rpc(&rpc)).unwrap(), rpc);
        }
        let resps = vec![
            RpcResponse::Vote {
                term: 3,
                granted: true,
            },
            RpcResponse::Append {
                term: 3,
                success: false,
                conflict_index: 5,
                conflict_term: 2,
            },
            RpcResponse::Client {
                result: Ok(b"ok".to_vec()),
                leader_hint: Some(1),
            },
            RpcResponse::Client {
                result: Err("not leader".to_string()),
                leader_hint: None,
            },
            RpcResponse::Status("id=1 role=leader".to_string()),
            RpcResponse::Snapshot {
                term: 4,
                success: true,
            },
        ];
        for resp in resps {
            assert_eq!(decode_response(&encode_response(&resp)).unwrap(), resp);
        }
        assert!(decode_rpc(&[99]).is_err());
        assert!(decode_rpc(&[1, 0, 0]).is_err());
    }

    #[test]
    fn hello_and_prevote_round_trip_and_trailing_bytes_rejected() {
        let rpcs = vec![
            Rpc::Hello {
                node_id: 2,
                protocol_min: 1,
                protocol_max: 2,
                features: feature::PRE_VOTE | feature::IDENTITY_CFG2,
            },
            Rpc::PreVote {
                term: 7,
                candidate_id: 2,
                last_log_index: 41,
                last_log_term: 6,
            },
            Rpc::InstallSnapshotBegin {
                term: 7,
                leader_id: 2,
                frame: vec![1, 2, 3],
            },
            Rpc::InstallSnapshotChunk {
                term: 7,
                leader_id: 2,
                frame: vec![4, 5, 6, 7],
            },
            Rpc::InstallSnapshotEnd {
                term: 7,
                leader_id: 2,
                frame: vec![8, 9],
            },
        ];
        for rpc in rpcs {
            let encoded = encode_rpc(&rpc);
            assert_eq!(decode_rpc(&encoded).unwrap(), rpc);
            // Exact-length format: an appended field is rejected,
            // never partially read (the compatibility rule).
            let mut appended = encoded.clone();
            appended.push(0);
            assert!(decode_rpc(&appended).is_err(), "{rpc:?}");
            for cut in 0..encoded.len() {
                assert!(decode_rpc(&encoded[..cut]).is_err(), "{rpc:?} cut {cut}");
            }
        }
        let resps = vec![
            RpcResponse::Hello {
                node_id: 2,
                protocol_min: 1,
                protocol_max: 2,
                features: feature::PRE_VOTE,
                accepted: true,
            },
            RpcResponse::Hello {
                node_id: 2,
                protocol_min: 99,
                protocol_max: 100,
                features: 0,
                accepted: false,
            },
            RpcResponse::PreVote {
                term: 7,
                granted: true,
            },
            RpcResponse::SnapshotChunk {
                term: 7,
                success: true,
                received_bytes: 4096,
                error: None,
            },
            RpcResponse::SnapshotChunk {
                term: 7,
                success: false,
                received_bytes: 0,
                error: Some("refused: stale term".to_string()),
            },
        ];
        for resp in resps {
            let encoded = encode_response(&resp);
            assert_eq!(decode_response(&encoded).unwrap(), resp);
            let mut appended = encoded.clone();
            appended.push(0);
            assert!(decode_response(&appended).is_err(), "{resp:?}");
            for cut in 0..encoded.len() {
                assert!(
                    decode_response(&encoded[..cut]).is_err(),
                    "{resp:?} cut {cut}"
                );
            }
        }
        // Tags 9/10/11 are streamed-snapshot frames (WP-4/WP-9,
        // capability-gated; older nodes reject them as unknown,
        // which is why they are never sent unnegotiated). The
        // remaining reserved tags stay unknown.
        for tag in [12u8, 13, 14, 15, 18, 99] {
            assert_eq!(
                decode_rpc(&[tag]).unwrap_err(),
                format!("unknown rpc tag {tag}")
            );
        }
        // Response tag 6 is SnapshotChunk (WP-4/WP-9).
        for tag in [7u8, 8, 9, 15, 18, 99] {
            assert_eq!(
                decode_response(&[tag]).unwrap_err(),
                format!("unknown response tag {tag}")
            );
        }
    }

    #[test]
    fn negotiate_matrix() {
        // New <-> new: protocol 2, feature intersection only.
        let n = negotiate(
            PROTOCOL_MIN,
            PROTOCOL_MAX,
            feature::PRE_VOTE | feature::IDENTITY_CFG2,
            1,
            2,
            feature::PRE_VOTE,
        )
        .unwrap();
        assert_eq!(n.protocol, 2);
        assert!(n.has(feature::PRE_VOTE));
        assert!(!n.has(feature::IDENTITY_CFG2));
        // Neither side advertising a feature means it is off, even
        // at protocol 2.
        let n = negotiate(1, 2, 0, 1, 2, feature::PRE_VOTE).unwrap();
        assert_eq!(n.features, 0);
        // Peer capped at protocol 1 (but speaking Hello): agreed
        // protocol 1 and no features, whatever was advertised.
        let n = negotiate(1, 2, feature::PRE_VOTE, 1, 1, feature::PRE_VOTE).unwrap();
        assert_eq!(n.protocol, 1);
        assert_eq!(n.features, 0);
        // Future peer that dropped our versions: clear refusal.
        assert_eq!(negotiate(1, 2, feature::PRE_VOTE, 3, 4, u64::MAX), None);
        // We require protocol 2+, peer only speaks 1: refusal.
        assert_eq!(negotiate(2, 2, feature::PRE_VOTE, 1, 1, 0), None);
        // Future peer still speaking protocol 2: negotiate down.
        let n = negotiate(1, 2, feature::PRE_VOTE, 2, 5, feature::PRE_VOTE).unwrap();
        assert_eq!(n.protocol, 2);
        assert!(n.has(feature::PRE_VOTE));
        // Default advertisement never includes CFG2 (apply not
        // implemented); streamed snapshots are wired (WP-9) and
        // advertised, gated per peer on negotiation.
        assert_eq!(
            LOCAL_FEATURES,
            feature::PRE_VOTE | feature::STREAMED_SNAPSHOT
        );
    }

    #[test]
    fn envelope_auth_wrong_key_tamper_and_plaintext_rejected() {
        let key = AuthKey::from_key_bytes([7u8; 32]);
        let wrong = AuthKey::from_key_bytes([8u8; 32]);
        let rpc = Rpc::ClientWrite {
            command: b"INSERT INTO t VALUES (1)".to_vec(),
            forwarded: false,
        };
        let env = Envelope::request(Some(&key), 0, 99, 1, &rpc).unwrap();
        let decoded = decode_envelope(&encode_envelope(&env)).unwrap();
        assert_eq!(decoded.open_request(Some(&key)).unwrap(), rpc);
        // Wrong key, no key, and tampered body/header all rejected.
        assert!(decoded.open_request(Some(&wrong)).is_err());
        assert!(decoded.open_request(None).is_err());
        let mut tampered = decoded.clone();
        tampered.body[0] ^= 1;
        assert!(tampered.open_request(Some(&key)).is_err());
        let mut tampered_header = decoded.clone();
        tampered_header.sender_id = 2;
        assert!(tampered_header.open_request(Some(&key)).is_err());
        // Plaintext rejected when a key is configured.
        let plain = Envelope::request(None, 0, 99, 2, &rpc).unwrap();
        assert!(plain.open_request(Some(&key)).is_err());
        assert_eq!(plain.open_request(None).unwrap(), rpc);
        // Response must echo the request nonce; replaying a response
        // against a different request fails.
        let resp = RpcResponse::Client {
            result: Ok(b"ok".to_vec()),
            leader_hint: Some(1),
        };
        let resp_env = Envelope::response(Some(&key), 1, 5, &env, &resp).unwrap();
        assert_eq!(resp_env.open_response(Some(&key), &env).unwrap(), resp);
        let other_req = Envelope::request(Some(&key), 0, 99, 3, &rpc).unwrap();
        assert!(resp_env.open_response(Some(&key), &other_req).is_err());
        assert!(resp_env.open_response(Some(&wrong), &env).is_err());
    }

    #[test]
    fn replay_window_rejects_duplicates_and_old() {
        let mut w = ReplayWindow::default();
        assert!(w.check_and_record(10));
        assert!(w.check_and_record(12));
        assert!(w.check_and_record(11)); // out of order within window
        assert!(!w.check_and_record(11)); // replay
        assert!(!w.check_and_record(10));
        assert!(w.check_and_record(2000));
        assert!(!w.check_and_record(12)); // too old
        assert!(!w.check_and_record(0));
    }
}

#[cfg(test)]
mod count_limit_tests {
    use super::*;

    #[test]
    fn append_entries_count_cannot_exceed_frame() {
        // Tag 2 + term/leader/prev/prev_term/commit (5*u64) +
        // count claiming a million entries in an empty frame.
        let mut data = vec![2u8];
        for _ in 0..5 {
            data.extend_from_slice(&1u64.to_be_bytes());
        }
        data.extend_from_slice(&1_000_000u32.to_be_bytes());
        assert!(decode_rpc(&data).is_err());
    }

    #[test]
    fn read_frame_truncated_huge_announcement_errors() {
        // Announces 320 MiB, delivers nothing: error, and the
        // reader grows only with received bytes.
        let mut data = (MAX_FRAME_BYTES as u32).to_be_bytes().to_vec();
        data.extend_from_slice(b"tiny");
        let mut cursor = std::io::Cursor::new(data);
        assert!(read_frame(&mut cursor).is_err());
    }
}
