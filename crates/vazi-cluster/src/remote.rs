//! Network shard nodes (phase 3, WP-6): the [`ShardNode`] seam, a
//! TCP RPC server wrapping a local [`Node`], and [`RemoteShardNode`],
//! the client stub the network coordinator routes through.
//!
//! Wire protocol (new; no existing format is touched):
//! `[len u32 BE][payload]`, payload = `[version u8 = 1][tag u8]
//! [secret_len u16 BE][secret][fields...]`. Responses use tag 0 for
//! success and tag 255 for an error carrying the original
//! [`ErrorCode`] and message, so a stale-epoch rejection arrives at
//! the coordinator as the same `SchemaConflict` the local layer
//! raises. Decoding rejects trailing bytes and oversized frames;
//! unknown tags/versions are errors, never silently ignored.
//!
//! Honest limits:
//! * Transport is plaintext TCP **unless** mTLS is configured
//!   ([`crate::tls::ClusterTlsConfig`], all-or-none CA/cert/key on
//!   both ends — see `docs/CLUSTER_MTLS_2026-12-22.md`). With mTLS,
//!   certificates are verified on both sides (no skip-verify mode),
//!   plaintext / certificate-less / wrong-CA peers are refused at
//!   the handshake before any frame is read, and the optional
//!   shared secret remains an additional gate inside the encrypted
//!   channel. Without it, the shared secret is only a gate against
//!   unauthenticated/accidental access on a trusted network
//!   (loopback/LAN), **not** encryption and not per-node identity:
//!   anyone who can observe the wire can replay it. Either way this
//!   layer also verifies that the node answering at an address
//!   reports the expected node id (wrong-node-at-address is a hard
//!   error), which prevents misrouting.
//! * One TCP connection per RPC (like the current Raft
//!   `TcpTransport`); connection pooling is a later optimisation.
//! * Proof level is loopback / one host. Nothing here has been
//!   exercised across independent machines or a WAN.

use crate::map::{load_node_fence, persist_node_fence};
use crate::tls::{ClusterClientTls, ClusterServerTls, ClusterStream, ClusterTlsConfig};
use crate::{hash64, Node, NodeId, Record};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use vazi_core::{ErrorCode, Result, VaziError};

/// Hard frame cap. A record value must fit in one frame; larger
/// values are rejected with a clear error instead of truncating.
pub const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
const MAX_KEY_BYTES: usize = 1024 * 1024;
const MAX_SECRET_BYTES: usize = 4096;
const WIRE_VERSION: u8 = 1;

const TAG_HELLO: u8 = 1;
const TAG_PUT: u8 = 2;
const TAG_GET: u8 = 3;
const TAG_SCAN: u8 = 4;
const TAG_FENCE: u8 = 5;
const TAG_DELETE: u8 = 6;
const TAG_STATUS: u8 = 7;
const TAG_OK: u8 = 0;
const TAG_ERROR: u8 = 255;

/// One page of a scan. `next_cursor` is the last key examined;
/// pass it back to continue. `None` means the scan is complete.
#[derive(Debug, Clone)]
pub struct ScanPage {
    pub records: Vec<Record>,
    pub next_cursor: Option<String>,
}

/// What a node reports about itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeStatus {
    pub id: NodeId,
    pub fenced_epoch: u64,
    pub record_count: usize,
}

/// The shard-node seam (design §هـ): identical semantics whether the
/// node is a local [`Node`] in this process or a
/// [`RemoteShardNode`] across TCP. The network coordinator is written
/// against this trait; the existing local
/// [`Cluster`](crate::Cluster) is unchanged.
pub trait ShardNode: Send + Sync {
    fn id(&self) -> &str;
    /// Version-checked upsert; `Ok(false)` = node already holds a
    /// newer version. Stale-epoch records are rejected.
    fn put_record(&self, rec: &Record) -> Result<bool>;
    fn get_record(&self, key: &str) -> Result<Option<Record>>;
    /// Page through records of one shard (`shard = None`: all
    /// records), keys ascending, strictly after `cursor`.
    fn scan_page(
        &self,
        shard: Option<u32>,
        num_shards: u32,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<ScanPage>;
    /// Raise the node's fence to `epoch` (never lowers it); returns
    /// the resulting fenced epoch.
    fn fence(&self, epoch: u64) -> Result<u64>;
    fn fenced_epoch(&self) -> Result<u64>;
    /// Physically drop a key (rebalance cleanup). Fenced: `epoch`
    /// must be >= the node's fenced epoch.
    fn delete_key(&self, key: &str, epoch: u64) -> Result<()>;
    fn status(&self) -> Result<NodeStatus>;
}

impl ShardNode for Node {
    fn id(&self) -> &str {
        &self.id
    }

    fn put_record(&self, rec: &Record) -> Result<bool> {
        Node::put_record(self, rec)
    }

    fn get_record(&self, key: &str) -> Result<Option<Record>> {
        Node::get_record(self, key)
    }

    fn scan_page(
        &self,
        shard: Option<u32>,
        num_shards: u32,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<ScanPage> {
        scan_page_local(self, shard, num_shards, cursor, limit)
    }

    fn fence(&self, epoch: u64) -> Result<u64> {
        // Bounded fence: absurd jumps from a secret holder are
        // refused instead of bricking the node (see
        // `Node::try_fence`).
        let fenced = Node::try_fence(self, epoch)?;
        persist_node_fence(&self.dir, fenced)?;
        Ok(fenced)
    }

    fn fenced_epoch(&self) -> Result<u64> {
        Ok(Node::fenced_epoch(self))
    }

    fn delete_key(&self, key: &str, epoch: u64) -> Result<()> {
        self.check_epoch(epoch)?;
        Node::delete_key(self, key)
    }

    fn status(&self) -> Result<NodeStatus> {
        Ok(NodeStatus {
            id: self.id.clone(),
            fenced_epoch: Node::fenced_epoch(self),
            record_count: self.record_count()?,
        })
    }
}

/// Local paged scan shared by the trait impl and the RPC server.
/// Pages the underlying table in key order (bounded memory: one raw
/// page at a time) and returns up to `limit` records matching the
/// shard filter; the cursor tracks the last key *examined*, so
/// filtered-out keys are never re-read and never skipped.
pub(crate) fn scan_page_local(
    node: &Node,
    shard: Option<u32>,
    num_shards: u32,
    cursor: Option<&str>,
    limit: usize,
) -> Result<ScanPage> {
    if limit == 0 {
        return Err(VaziError::invalid("scan limit must be >= 1"));
    }
    if num_shards == 0 {
        return Err(VaziError::invalid("num_shards must be >= 1"));
    }
    let mut records = Vec::new();
    let mut after: Option<String> = cursor.map(|s| s.to_string());
    loop {
        // Raw page sized to the remaining quota (at least 64 so a
        // heavily filtered shard still makes progress per query).
        let raw_limit = (limit - records.len()).max(64);
        let raw = node.scan_page_raw(after.as_deref(), raw_limit)?;
        if raw.is_empty() {
            return Ok(ScanPage {
                records,
                next_cursor: None,
            });
        }
        let exhausted = raw.len() < raw_limit;
        for rec in raw {
            after = Some(rec.key.clone());
            let matches = match shard {
                None => true,
                Some(s) => (hash64(rec.key.as_bytes()) % num_shards as u64) as u32 == s,
            };
            if matches {
                records.push(rec);
                if records.len() == limit {
                    return Ok(ScanPage {
                        records,
                        next_cursor: after,
                    });
                }
            }
        }
        if exhausted {
            return Ok(ScanPage {
                records,
                next_cursor: None,
            });
        }
    }
}

// ---- wire codec -----------------------------------------------------------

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
    fn bytes(&mut self, b: &[u8]) {
        self.u32(b.len() as u32);
        self.0.extend_from_slice(b);
    }
    fn string(&mut self, s: &str) {
        self.bytes(s.as_bytes());
    }
    fn opt_string(&mut self, s: Option<&str>) {
        match s {
            None => self.u8(0),
            Some(s) => {
                self.u8(1);
                self.string(s);
            }
        }
    }
    fn record(&mut self, rec: &Record) {
        self.string(&rec.key);
        self.bytes(&rec.value);
        self.u64(rec.version);
        self.u64(rec.epoch);
        self.u8(rec.deleted as u8);
    }
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Reader<'a> {
        Reader { buf, pos: 0 }
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.pos + n > self.buf.len() {
            return Err(protocol("truncated frame"));
        }
        let out = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(out)
    }
    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn bytes(&mut self) -> Result<Vec<u8>> {
        let len = self.u32()? as usize;
        if len > MAX_FRAME_BYTES {
            return Err(protocol("field exceeds frame cap"));
        }
        Ok(self.take(len)?.to_vec())
    }
    fn string(&mut self) -> Result<String> {
        let bytes = self.bytes()?;
        if bytes.len() > MAX_KEY_BYTES {
            return Err(protocol("string field too large"));
        }
        String::from_utf8(bytes).map_err(|_| protocol("string field is not UTF-8"))
    }
    fn opt_string(&mut self) -> Result<Option<String>> {
        match self.u8()? {
            0 => Ok(None),
            1 => Ok(Some(self.string()?)),
            _ => Err(protocol("bad option tag")),
        }
    }
    fn record(&mut self) -> Result<Record> {
        Ok(Record {
            key: self.string()?,
            value: self.bytes()?,
            version: self.u64()?,
            epoch: self.u64()?,
            deleted: self.u8()? != 0,
        })
    }
    fn done(&self) -> Result<()> {
        if self.pos != self.buf.len() {
            return Err(protocol("trailing bytes in frame"));
        }
        Ok(())
    }
}

fn protocol(msg: &str) -> VaziError {
    VaziError::new(
        ErrorCode::ProtocolError,
        format!("shard-node wire protocol: {msg}"),
    )
}

fn write_frame(stream: &mut ClusterStream, payload: &[u8]) -> Result<()> {
    if payload.len() > MAX_FRAME_BYTES {
        return Err(VaziError::new(
            ErrorCode::PayloadTooLarge,
            format!(
                "shard RPC frame of {} bytes exceeds cap {MAX_FRAME_BYTES}",
                payload.len()
            ),
        ));
    }
    stream.write_all(&(payload.len() as u32).to_be_bytes())?;
    stream.write_all(payload)?;
    stream.flush()?;
    Ok(())
}

fn read_frame(stream: &mut ClusterStream) -> Result<Vec<u8>> {
    let mut header = [0u8; 4];
    stream.read_exact(&mut header)?;
    let len = u32::from_be_bytes(header) as usize;
    if len > MAX_FRAME_BYTES {
        return Err(protocol("frame exceeds cap"));
    }
    // Grow with bytes actually received: the announced length is
    // unauthenticated and must not force a full-size (64 MiB)
    // allocation up front.
    let mut payload = Vec::with_capacity(len.min(64 * 1024));
    let mut chunk = [0u8; 64 * 1024];
    while payload.len() < len {
        let want = (len - payload.len()).min(chunk.len());
        match stream.read(&mut chunk[..want]) {
            Ok(0) => {
                return Err(VaziError::new(
                    ErrorCode::Io,
                    "shard RPC frame truncated: connection closed",
                ))
            }
            Ok(n) => payload.extend_from_slice(&chunk[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e.into()),
        }
    }
    Ok(payload)
}

fn secret_matches(expected: Option<&str>, presented: &[u8]) -> bool {
    match expected {
        None => true,
        Some(secret) => {
            // Constant-time over the longer length.
            let secret = secret.as_bytes();
            let mut diff = (secret.len() ^ presented.len()) as u32;
            for i in 0..secret.len().max(presented.len()) {
                let a = secret.get(i).copied().unwrap_or(0);
                let b = presented.get(i).copied().unwrap_or(0);
                diff |= (a ^ b) as u32;
            }
            diff == 0
        }
    }
}

// ---- server ---------------------------------------------------------------

/// Options for [`ShardNodeServer`].
#[derive(Debug, Clone)]
pub struct ShardNodeServerOptions {
    /// Shared secret clients must present; `None` = open (loopback
    /// development only — see module docs on what this does/doesn't
    /// guarantee).
    pub secret: Option<String>,
    /// Maximum simultaneous client connections; excess connections
    /// are refused with an error frame instead of spawning unbounded
    /// threads.
    pub max_connections: usize,
    /// Per-connection read/write timeout (slow-loris bound).
    pub io_timeout: Duration,
    /// Explicit unsafe override: allow a non-loopback listen
    /// address with NO shared secret (open plaintext RPC anyone
    /// reaching the port can write through). Default false =
    /// refuse to start, mirroring the main server's
    /// `allow_insecure_plaintext_remote`. A configured secret
    /// always permits a remote bind (still plaintext on the wire —
    /// trusted networks only, see module docs).
    pub allow_insecure_plaintext_remote: bool,
    /// mTLS for the KV channel (all-or-none CA/cert/key; build via
    /// [`ClusterTlsConfig::from_parts`] / `from_env`). `None` =
    /// plaintext exactly as before. When set, the node requires a
    /// client certificate chaining to the CA and refuses
    /// plaintext/certificate-less/wrong-CA peers at the handshake,
    /// a non-loopback bind no longer needs a secret or the unsafe
    /// override, and a configured secret stays as an additional
    /// gate. Unreadable/invalid files are a startup error.
    pub tls: Option<ClusterTlsConfig>,
}

impl Default for ShardNodeServerOptions {
    fn default() -> Self {
        Self {
            secret: None,
            max_connections: 64,
            io_timeout: Duration::from_secs(30),
            allow_insecure_plaintext_remote: false,
            tls: None,
        }
    }
}

/// A shard node served over TCP: one [`Node`] (its own directory,
/// WAL-durable) behind a thread-per-connection RPC listener. This is
/// what runs in each independent shard-node process
/// (`vazi-shard-node` binary) or thread.
pub struct ShardNodeServer {
    node: Arc<Node>,
    addr: std::net::SocketAddr,
    tls_enabled: bool,
    shutdown: Arc<AtomicBool>,
    accept_thread: Option<std::thread::JoinHandle<()>>,
}

impl ShardNodeServer {
    /// Bind `addr` (`host:port`; port 0 picks a free port, read it
    /// back with [`ShardNodeServer::addr`]) and start serving.
    /// Restores the node's persisted fence before accepting, so a
    /// restarted node keeps rejecting stale-epoch writes.
    pub fn start(
        node: Arc<Node>,
        addr: &str,
        options: ShardNodeServerOptions,
    ) -> Result<ShardNodeServer> {
        // Secure default: an open (no-secret) shard RPC listener is
        // loopback-only. Resolve first and refuse before binding if
        // any resolved address is non-loopback, unless a secret is
        // configured or the operator explicitly opted into the
        // unsafe override.
        let has_secret = options
            .secret
            .as_deref()
            .map(|secret| !secret.is_empty())
            .unwrap_or(false);
        // Load mTLS material before binding: unreadable/invalid
        // CA/cert/key is a clear startup error, never a silent
        // plaintext fallback.
        let server_tls = match &options.tls {
            Some(cfg) => Some(Arc::new(ClusterServerTls::load(cfg)?)),
            None => None,
        };
        if !has_secret && server_tls.is_none() && !options.allow_insecure_plaintext_remote {
            let resolved: Vec<std::net::SocketAddr> = addr
                .to_socket_addrs()
                .map(|iter| iter.collect())
                .unwrap_or_default();
            // Unresolvable names fall through to bind(), which
            // reports the real error; a resolved non-loopback
            // address (incl. 0.0.0.0/::) is refused here.
            if resolved.iter().any(|a| !a.ip().is_loopback()) {
                return Err(VaziError::invalid(format!(
                    "refusing to start shard node {} on {addr}: address is not loopback and no shared secret is configured (VAZI_SHARD_SECRET), so anyone reaching the port could read/write this shard in plaintext. Set a secret, bind a loopback address, or explicitly pass --allow-insecure-plaintext-remote on a trusted private network",
                    node.id
                )));
            }
        }
        if let Some(fence) = load_node_fence(&node.dir)? {
            node.fence(fence);
        }
        let listener = TcpListener::bind(addr).map_err(|e| {
            VaziError::new(
                ErrorCode::Io,
                format!("shard node {} cannot bind {addr}: {e}", node.id),
            )
        })?;
        listener.set_nonblocking(true)?;
        let bound = listener.local_addr()?;
        let tls_enabled = server_tls.is_some();
        let shutdown = Arc::new(AtomicBool::new(false));
        let active = Arc::new(AtomicUsize::new(0));
        let accept_thread = {
            let node = node.clone();
            let shutdown = shutdown.clone();
            let options = Arc::new(options);
            std::thread::spawn(move || loop {
                if shutdown.load(Ordering::SeqCst) {
                    break;
                }
                match listener.accept() {
                    Ok((stream, _peer)) => {
                        if active.load(Ordering::SeqCst) >= options.max_connections {
                            // Plaintext keeps the courtesy error
                            // frame; under mTLS nothing plaintext
                            // is ever written — just drop.
                            if server_tls.is_none() {
                                let mut stream = ClusterStream::plain(stream);
                                let _ = write_frame(
                                    &mut stream,
                                    &error_payload(&VaziError::new(
                                        ErrorCode::RateLimited,
                                        "shard node connection limit reached",
                                    )),
                                );
                            }
                            continue;
                        }
                        active.fetch_add(1, Ordering::SeqCst);
                        let node = node.clone();
                        let options = options.clone();
                        let server_tls = server_tls.clone();
                        let active = active.clone();
                        std::thread::spawn(move || {
                            let _ =
                                serve_connection(stream, &node, &options, server_tls.as_deref());
                            active.fetch_sub(1, Ordering::SeqCst);
                        });
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    Err(_) => {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                }
            })
        };
        Ok(ShardNodeServer {
            node,
            addr: bound,
            tls_enabled,
            shutdown,
            accept_thread: Some(accept_thread),
        })
    }

    pub fn addr(&self) -> std::net::SocketAddr {
        self.addr
    }

    /// True when this node requires mTLS client certificates.
    pub fn tls_enabled(&self) -> bool {
        self.tls_enabled
    }

    pub fn node(&self) -> &Arc<Node> {
        &self.node
    }

    /// Stop accepting new connections. In-flight RPCs finish on
    /// their own threads; the node's data directory stays on disk.
    pub fn shutdown(mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(handle) = self.accept_thread.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for ShardNodeServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(handle) = self.accept_thread.take() {
            let _ = handle.join();
        }
    }
}

fn error_payload(err: &VaziError) -> Vec<u8> {
    let mut w = Writer(Vec::new());
    w.u8(WIRE_VERSION);
    w.u8(TAG_ERROR);
    w.u32(err.code.as_u32());
    w.string(&err.message);
    w.0
}

fn ok_payload(fill: impl FnOnce(&mut Writer)) -> Vec<u8> {
    let mut w = Writer(Vec::new());
    w.u8(WIRE_VERSION);
    w.u8(TAG_OK);
    fill(&mut w);
    w.0
}

fn serve_connection(
    stream: TcpStream,
    node: &Arc<Node>,
    options: &ShardNodeServerOptions,
    server_tls: Option<&ClusterServerTls>,
) -> Result<()> {
    stream.set_nodelay(true).ok();
    stream.set_read_timeout(Some(options.io_timeout)).ok();
    stream.set_write_timeout(Some(options.io_timeout)).ok();
    // mTLS handshake first: plaintext, certificate-less and
    // wrong-CA peers are refused here, before any frame is read.
    let mut stream = match server_tls {
        Some(tls) => match ClusterStream::accept_tls(stream, tls) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("cluster_mtls_rejected node={} {}", node.id, e.message);
                return Ok(());
            }
        },
        None => ClusterStream::plain(stream),
    };
    // One request per connection (client opens a fresh connection
    // per RPC); loop anyway so a future pooled client works.
    loop {
        let payload = match read_frame(&mut stream) {
            Ok(p) => p,
            Err(_) => return Ok(()), // client went away / timed out
        };
        let response = match dispatch(&payload, node, options) {
            Ok(bytes) => bytes,
            Err(err) => error_payload(&err),
        };
        if write_frame(&mut stream, &response).is_err() {
            return Ok(());
        }
    }
}

fn dispatch(payload: &[u8], node: &Arc<Node>, options: &ShardNodeServerOptions) -> Result<Vec<u8>> {
    let mut r = Reader::new(payload);
    let version = r.u8()?;
    if version != WIRE_VERSION {
        return Err(VaziError::new(
            ErrorCode::UnsupportedVersion,
            format!("shard-node wire version {version} not supported (expected {WIRE_VERSION})"),
        ));
    }
    let tag = r.u8()?;
    let secret_len = {
        let b = r.take(2)?;
        u16::from_be_bytes(b.try_into().unwrap()) as usize
    };
    if secret_len > MAX_SECRET_BYTES {
        return Err(protocol("secret field too large"));
    }
    let secret = r.take(secret_len)?;
    if !secret_matches(options.secret.as_deref(), secret) {
        return Err(VaziError::new(
            ErrorCode::AuthenticationFailed,
            format!("shard node {} rejected the presented secret", node.id),
        ));
    }
    match tag {
        TAG_HELLO | TAG_STATUS => {
            r.done()?;
            let status = ShardNode::status(node.as_ref())?;
            Ok(ok_payload(|w| {
                w.string(&status.id);
                w.u64(status.fenced_epoch);
                w.u64(status.record_count as u64);
            }))
        }
        TAG_PUT => {
            let rec = r.record()?;
            r.done()?;
            if rec.key.len() > MAX_KEY_BYTES {
                return Err(protocol("key too large"));
            }
            let applied = ShardNode::put_record(node.as_ref(), &rec)?;
            Ok(ok_payload(|w| {
                w.u8(applied as u8);
                w.u64(node.fenced_epoch());
            }))
        }
        TAG_GET => {
            let key = r.string()?;
            r.done()?;
            let found = ShardNode::get_record(node.as_ref(), &key)?;
            Ok(ok_payload(|w| match &found {
                None => w.u8(0),
                Some(rec) => {
                    w.u8(1);
                    w.record(rec);
                }
            }))
        }
        TAG_SCAN => {
            let shard = match r.u8()? {
                0 => None,
                1 => Some(r.u32()?),
                _ => return Err(protocol("bad shard option tag")),
            };
            let num_shards = r.u32()?;
            let cursor = r.opt_string()?;
            let limit = r.u32()? as usize;
            r.done()?;
            if limit == 0 || limit > 100_000 {
                return Err(protocol("scan limit out of range"));
            }
            let page = scan_page_local(node, shard, num_shards, cursor.as_deref(), limit)?;
            Ok(ok_payload(|w| {
                w.u32(page.records.len() as u32);
                for rec in &page.records {
                    w.record(rec);
                }
                w.opt_string(page.next_cursor.as_deref());
            }))
        }
        TAG_FENCE => {
            let epoch = r.u64()?;
            r.done()?;
            let fenced = ShardNode::fence(node.as_ref(), epoch)?;
            Ok(ok_payload(|w| w.u64(fenced)))
        }
        TAG_DELETE => {
            let key = r.string()?;
            let epoch = r.u64()?;
            r.done()?;
            ShardNode::delete_key(node.as_ref(), &key, epoch)?;
            Ok(ok_payload(|_| {}))
        }
        other => Err(protocol(&format!("unknown RPC tag {other}"))),
    }
}

// ---- client ---------------------------------------------------------------

/// Client stub for a shard node in another process/thread, reached
/// at `addr` (`host:port`, DNS names resolved per connection so a
/// moved node is picked up). Every method is a real TCP RPC; a node
/// that cannot be reached yields a clear *unavailable* error naming
/// the node and address — never fabricated data.
#[derive(Debug, Clone)]
pub struct RemoteShardNode {
    id: NodeId,
    addr: String,
    secret: Option<String>,
    connect_timeout: Duration,
    io_timeout: Duration,
    /// Loaded mTLS client state; `None` = plaintext (unchanged
    /// behaviour). Shared across stubs via `Arc`.
    tls: Option<Arc<ClusterClientTls>>,
}

impl RemoteShardNode {
    pub fn new(
        id: impl Into<String>,
        addr: impl Into<String>,
        secret: Option<String>,
        timeout: Duration,
    ) -> RemoteShardNode {
        RemoteShardNode {
            id: id.into(),
            addr: addr.into(),
            secret,
            connect_timeout: timeout,
            io_timeout: timeout,
            tls: None,
        }
    }

    /// Attach mTLS: the node certificate is verified against the
    /// config's CA and expected server name (config override, else
    /// the host part of this node's address — node certificates
    /// need that host/IP as a SAN), and the config's client
    /// certificate is presented. Loading errors (unreadable/invalid
    /// CA/cert/key) surface here, before any RPC. There is no
    /// skip-verify mode.
    pub fn with_tls(mut self, cfg: &ClusterTlsConfig) -> Result<RemoteShardNode> {
        self.tls = Some(Arc::new(ClusterClientTls::load(cfg)?));
        Ok(self)
    }

    /// Attach already-loaded mTLS client state (one load shared by
    /// every stub, e.g. from the network coordinator).
    pub fn with_loaded_tls(mut self, tls: Arc<ClusterClientTls>) -> RemoteShardNode {
        self.tls = Some(tls);
        self
    }

    pub fn tls_enabled(&self) -> bool {
        self.tls.is_some()
    }

    pub fn addr(&self) -> &str {
        &self.addr
    }

    fn unavailable(&self, why: &str) -> VaziError {
        VaziError::new(
            ErrorCode::Io,
            format!("shard node {} at {} unavailable: {why}", self.id, self.addr),
        )
    }

    /// True for transport-level failures (node down/unreachable/
    /// timed out), as opposed to an application error the node
    /// itself returned (stale epoch, auth, ...). The coordinator
    /// degrades around the former and hard-fails on the latter.
    pub fn is_unavailable(err: &VaziError) -> bool {
        err.code == ErrorCode::Io
    }

    fn rpc(&self, tag: u8, fill: impl FnOnce(&mut Writer)) -> Result<Vec<u8>> {
        let mut w = Writer(Vec::new());
        w.u8(WIRE_VERSION);
        w.u8(tag);
        let secret = self.secret.as_deref().unwrap_or("");
        if secret.len() > MAX_SECRET_BYTES {
            return Err(VaziError::invalid("shard secret too long"));
        }
        w.0.extend_from_slice(&(secret.len() as u16).to_be_bytes());
        w.0.extend_from_slice(secret.as_bytes());
        fill(&mut w);
        if w.0.len() > MAX_FRAME_BYTES {
            return Err(VaziError::new(
                ErrorCode::PayloadTooLarge,
                format!(
                    "record for shard node {} exceeds the {MAX_FRAME_BYTES}-byte RPC frame cap",
                    self.id
                ),
            ));
        }
        let addrs: Vec<std::net::SocketAddr> = self
            .addr
            .to_socket_addrs()
            .map_err(|e| self.unavailable(&format!("cannot resolve address: {e}")))?
            .collect();
        if addrs.is_empty() {
            return Err(self.unavailable("address resolved to nothing"));
        }
        let mut last_err = None;
        let mut stream = None;
        for addr in &addrs {
            match TcpStream::connect_timeout(addr, self.connect_timeout) {
                Ok(s) => {
                    stream = Some(s);
                    break;
                }
                Err(e) => last_err = Some(e),
            }
        }
        let stream = match stream {
            Some(s) => s,
            None => {
                return Err(self.unavailable(&format!(
                    "connect failed: {}",
                    last_err.map(|e| e.to_string()).unwrap_or_default()
                )))
            }
        };
        stream.set_nodelay(true).ok();
        stream.set_read_timeout(Some(self.io_timeout)).ok();
        stream.set_write_timeout(Some(self.io_timeout)).ok();
        // mTLS handshake before any frame is written: a node whose
        // certificate does not chain to the CA / match the expected
        // name, or that refuses our client certificate, fails here
        // as unavailable — never a plaintext retry.
        let mut stream = match &self.tls {
            Some(tls) => {
                let server_name = tls.expected_server_name(&self.addr);
                ClusterStream::connect_tls(stream, tls, &server_name)
                    .map_err(|e| self.unavailable(&e.message))?
            }
            None => ClusterStream::plain(stream),
        };
        write_frame(&mut stream, &w.0)
            .map_err(|e| self.unavailable(&format!("send failed: {}", e.message)))?;
        let payload = read_frame(&mut stream)
            .map_err(|e| self.unavailable(&format!("no response: {}", e.message)))?;
        let mut r = Reader::new(&payload);
        let version = r.u8()?;
        if version != WIRE_VERSION {
            return Err(protocol(&format!(
                "node {} answered wire version {version}",
                self.id
            )));
        }
        match r.u8()? {
            TAG_OK => Ok(payload[2..].to_vec()),
            TAG_ERROR => {
                let code = ErrorCode::from_u32(r.u32()?).unwrap_or(ErrorCode::Internal);
                let message = r.string()?;
                Err(VaziError::new(
                    code,
                    format!("shard node {} at {}: {message}", self.id, self.addr),
                ))
            }
            other => Err(protocol(&format!(
                "node {} answered unknown response tag {other}",
                self.id
            ))),
        }
    }

    /// Hello + identity check: the node at the address must report
    /// the id we expect, otherwise routing to it would silently
    /// write another node's shards.
    pub fn hello(&self) -> Result<NodeStatus> {
        let body = self.rpc(TAG_HELLO, |_| {})?;
        let mut r = Reader::new(&body);
        let status = NodeStatus {
            id: r.string()?,
            fenced_epoch: r.u64()?,
            record_count: r.u64()? as usize,
        };
        r.done()?;
        if status.id != self.id {
            return Err(VaziError::new(
                ErrorCode::ProtocolError,
                format!(
                    "shard node identity mismatch: expected {:?} at {}, \
                     but the node there reports {:?}; refusing to route to it",
                    self.id, self.addr, status.id
                ),
            ));
        }
        Ok(status)
    }
}

impl ShardNode for RemoteShardNode {
    fn id(&self) -> &str {
        &self.id
    }

    fn put_record(&self, rec: &Record) -> Result<bool> {
        let body = self.rpc(TAG_PUT, |w| w.record(rec))?;
        let mut r = Reader::new(&body);
        let applied = r.u8()? != 0;
        let _fenced_epoch = r.u64()?;
        r.done()?;
        Ok(applied)
    }

    fn get_record(&self, key: &str) -> Result<Option<Record>> {
        let body = self.rpc(TAG_GET, |w| w.string(key))?;
        let mut r = Reader::new(&body);
        let found = match r.u8()? {
            0 => None,
            1 => Some(r.record()?),
            _ => return Err(protocol("bad get response tag")),
        };
        r.done()?;
        Ok(found)
    }

    fn scan_page(
        &self,
        shard: Option<u32>,
        num_shards: u32,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<ScanPage> {
        let body = self.rpc(TAG_SCAN, |w| {
            match shard {
                None => w.u8(0),
                Some(s) => {
                    w.u8(1);
                    w.u32(s);
                }
            }
            w.u32(num_shards);
            w.opt_string(cursor);
            w.u32(limit as u32);
        })?;
        let mut r = Reader::new(&body);
        let count = r.u32()? as usize;
        let mut records = Vec::with_capacity(count.min(100_000));
        for _ in 0..count {
            records.push(r.record()?);
        }
        let next_cursor = r.opt_string()?;
        r.done()?;
        Ok(ScanPage {
            records,
            next_cursor,
        })
    }

    fn fence(&self, epoch: u64) -> Result<u64> {
        let body = self.rpc(TAG_FENCE, |w| w.u64(epoch))?;
        let mut r = Reader::new(&body);
        let fenced = r.u64()?;
        r.done()?;
        Ok(fenced)
    }

    fn fenced_epoch(&self) -> Result<u64> {
        Ok(self.hello()?.fenced_epoch)
    }

    fn delete_key(&self, key: &str, epoch: u64) -> Result<()> {
        let body = self.rpc(TAG_DELETE, |w| {
            w.string(key);
            w.u64(epoch);
        })?;
        Reader::new(&body).done()
    }

    fn status(&self) -> Result<NodeStatus> {
        self.hello()
    }
}
