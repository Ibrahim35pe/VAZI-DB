//! Transports: in-process (tests, embedded clusters) and TCP
//! (multi-process clusters). Both are synchronous request/response
//! and carry authenticated [`Envelope`]s (see `wire`); the node
//! seals/opens envelopes, the transport only moves them.
//!
//! Phase 3 WP-2 adds a production network transport next to the
//! originals (which stay exactly as they were for compatibility):
//!
//! * [`PooledTcpTransport`] — persistent pooled connections per peer
//!   instead of one TCP connection per RPC, DNS hostnames in peer
//!   addresses (resolved at connect time, re-resolved on every new
//!   connection), bounded connections per peer, reconnect backoff
//!   with jitter, and frame-size/deadline limits.
//! * [`serve_pooled_until`] — the matching server: many RPCs per
//!   connection, a hard cap on connection threads and on connections
//!   per source IP, and a total deadline for receiving one frame
//!   (slow-loris bound).
//! * `tls_transport` (feature `tls`) — the same pool and server loop
//!   over rustls mTLS. The peer leaf-certificate fingerprint is
//!   computed from the TLS handshake and passed to
//!   `Node::handle_envelope_from`, binding the connection to the
//!   WP-1 identity registry; outbound connections verify the peer
//!   fingerprint before any envelope is sent.
//!
//! Integrated (WP-9): `tls_transport` is declared in `lib.rs` as
//! `vazi_consensus::tls_transport` (feature `tls`) and the new
//! public types are re-exported at the crate root. The old
//! `transport::tls_transport` path is kept as a re-export for
//! compatibility. The wire format is untouched (same
//! length-prefixed envelope frames, now several per connection
//! instead of one).

use crate::identity::Fingerprint;
use crate::wire::{
    decode_envelope, encode_envelope, read_frame, write_frame, Envelope, MAX_FRAME_BYTES,
};
use crate::{Node, NodeId};
use std::collections::{HashMap, HashSet};
use std::io::{self, BufReader, Read, Write};
use std::net::{IpAddr, Shutdown, SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::{Duration, Instant};

/// Compatibility re-export: the module lives at
/// `crate::tls_transport` since WP-9 integration.
#[cfg(feature = "tls")]
pub use crate::tls_transport;

pub trait Transport: Send + Sync {
    fn send(&self, to: NodeId, request: Envelope) -> Result<Envelope, String>;

    /// Send with a caller-chosen response timeout. Peer RPCs
    /// (AppendEntries/RequestVote) use a short timeout so one slow
    /// or hung peer cannot stall a whole replication round (and
    /// with it every heartbeat) for the transport's default IO
    /// timeout; forwarded client RPCs use a long one so the
    /// transport does not cut off a write the leader is still
    /// committing. The default ignores `timeout` (in-process
    /// transports answer synchronously); TCP honours it.
    fn send_with_timeout(
        &self,
        to: NodeId,
        request: Envelope,
        _timeout: Duration,
    ) -> Result<Envelope, String> {
        self.send(to, request)
    }

    /// Learn (or update) a peer's transport address, e.g. when a
    /// membership change adds a node. In-process transports ignore
    /// addresses; TCP transports insert into their peer table.
    fn add_peer(&self, _id: NodeId, _addr: Option<&str>) {}
}

// ---------------------------------------------------------------------------
// In-process transport with partition control (for tests)
// ---------------------------------------------------------------------------

#[derive(Default)]
struct InProcessInner {
    nodes: HashMap<NodeId, Weak<crate::Inner>>,
    /// Blocked directed pairs (from, to).
    blocked: HashSet<(NodeId, NodeId)>,
}

pub struct InProcessTransport {
    shared: Arc<Mutex<InProcessInner>>,
    /// Sender identity for partition checks; `None` on the registry
    /// handle returned by `new()`, set on per-node handles.
    sender: Option<NodeId>,
}

impl InProcessTransport {
    pub fn new() -> Arc<Self> {
        Arc::new(InProcessTransport {
            shared: Arc::new(Mutex::new(InProcessInner::default())),
            sender: None,
        })
    }

    /// A transport handle bound to one sending node, sharing the
    /// registry/partition state with the parent. Pass this handle to
    /// `Node::start` so partitions can be enforced per sender.
    pub fn for_node(self: &Arc<Self>, sender: NodeId) -> Arc<Self> {
        Arc::new(InProcessTransport {
            shared: self.shared.clone(),
            sender: Some(sender),
        })
    }

    fn state(&self) -> &Mutex<InProcessInner> {
        &self.shared
    }

    pub fn register(&self, node: &Node) {
        self.state()
            .lock()
            .unwrap()
            .nodes
            .insert(node.id(), Arc::downgrade(&node.inner));
    }

    pub fn unregister(&self, id: NodeId) {
        self.state().lock().unwrap().nodes.remove(&id);
    }

    /// Block traffic both ways between two nodes (network partition).
    pub fn block_pair(&self, a: NodeId, b: NodeId) {
        let mut inner = self.state().lock().unwrap();
        inner.blocked.insert((a, b));
        inner.blocked.insert((b, a));
    }

    /// Isolate one node from every other registered node.
    pub fn isolate(&self, id: NodeId) {
        let mut inner = self.state().lock().unwrap();
        let others: Vec<NodeId> = inner.nodes.keys().copied().collect();
        for other in others {
            if other != id {
                inner.blocked.insert((id, other));
                inner.blocked.insert((other, id));
            }
        }
    }

    pub fn heal_all(&self) {
        self.state().lock().unwrap().blocked.clear();
    }
}

impl Transport for InProcessTransport {
    fn send(&self, to: NodeId, request: Envelope) -> Result<Envelope, String> {
        let target = {
            let inner = self.state().lock().unwrap();
            if let Some(sender) = self.sender {
                if inner.blocked.contains(&(sender, to)) {
                    return Err(format!("partition: {sender} cannot reach {to}"));
                }
            }
            inner
                .nodes
                .get(&to)
                .and_then(|weak| weak.upgrade())
                .ok_or_else(|| format!("node {to} is not reachable"))?
        };
        if !target.running.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(format!("node {to} is shut down"));
        }
        target.handle_envelope(request)
    }
}

// ---------------------------------------------------------------------------
// TCP transport (multi-process)
// ---------------------------------------------------------------------------

pub struct TcpTransport {
    peers: Mutex<HashMap<NodeId, SocketAddr>>,
    connect_timeout: Duration,
    io_timeout: Duration,
}

impl TcpTransport {
    pub fn new(peers: HashMap<NodeId, SocketAddr>) -> Arc<Self> {
        Arc::new(TcpTransport {
            peers: Mutex::new(peers),
            connect_timeout: Duration::from_millis(300),
            io_timeout: Duration::from_secs(5),
        })
    }

    /// Override connect/IO timeouts. The server integration sets
    /// the IO timeout above its propose timeout so a forwarded
    /// write is not cut off by the transport while the leader is
    /// still committing it.
    pub fn with_timeouts(
        self: Arc<Self>,
        connect_timeout: Duration,
        io_timeout: Duration,
    ) -> Arc<Self> {
        Arc::new(TcpTransport {
            peers: Mutex::new(self.peers.lock().unwrap().clone()),
            connect_timeout,
            io_timeout,
        })
    }

    pub fn peer_addr(&self, id: NodeId) -> Option<SocketAddr> {
        self.peers.lock().unwrap().get(&id).copied()
    }
}

impl Transport for TcpTransport {
    fn send(&self, to: NodeId, request: Envelope) -> Result<Envelope, String> {
        let addr = self
            .peer_addr(to)
            .ok_or_else(|| format!("no address configured for node {to}"))?;
        send_tcp(addr, &request, self.connect_timeout, self.io_timeout)
    }

    fn send_with_timeout(
        &self,
        to: NodeId,
        request: Envelope,
        timeout: Duration,
    ) -> Result<Envelope, String> {
        let addr = self
            .peer_addr(to)
            .ok_or_else(|| format!("no address configured for node {to}"))?;
        send_tcp(addr, &request, self.connect_timeout.min(timeout), timeout)
    }

    fn add_peer(&self, id: NodeId, addr: Option<&str>) {
        if let Some(addr) = addr {
            // Hostnames are valid membership addresses: resolve
            // (bounded) instead of silently dropping the peer.
            // Resolution happens once here; the pooled transport
            // re-resolves per connection and is preferred where a
            // peer may move.
            match resolve_peer_addr_timeout(addr, Duration::from_secs(2)) {
                Ok(addrs) => {
                    self.peers.lock().unwrap().insert(id, addrs[0]);
                }
                Err(e) => {
                    eprintln!(
                        "level=warn event=consensus_bad_peer_addr node={id} addr=\"{addr}\" error=\"{e}\""
                    );
                }
            }
        }
    }
}

/// One synchronous envelope RPC over a fresh TCP connection. Also
/// used by the node binary's client mode.
pub fn send_tcp(
    addr: SocketAddr,
    request: &Envelope,
    connect_timeout: Duration,
    io_timeout: Duration,
) -> Result<Envelope, String> {
    let mut stream = TcpStream::connect_timeout(&addr, connect_timeout)
        .map_err(|e| format!("connect {addr}: {e}"))?;
    stream
        .set_read_timeout(Some(io_timeout))
        .map_err(|e| e.to_string())?;
    stream
        .set_write_timeout(Some(io_timeout))
        .map_err(|e| e.to_string())?;
    let _ = stream.set_nodelay(true);
    write_frame(&mut stream, &encode_envelope(request))
        .map_err(|e| format!("write {addr}: {e}"))?;
    let mut reader = BufReader::new(stream);
    let payload = read_frame(&mut reader)?;
    decode_envelope(&payload)
}

/// Serve peer RPC + client requests on `listener` for `node`, one
/// thread per connection. Runs until the listener errors; spawn it
/// on a background thread. Authentication is enforced inside
/// `Node::handle_envelope` when a shared secret is configured;
/// without one this is plaintext on a trusted network only.
pub fn serve_tcp(listener: TcpListener, node: Node) {
    serve_tcp_until(
        listener,
        node,
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
    )
}

/// Like [`serve_tcp`], but the accept loop exits once `shutdown`
/// is set (checked between accepts; wake it by connecting once).
/// Used by the vazi-server integration for graceful shutdown.
pub fn serve_tcp_until(
    listener: TcpListener,
    node: Node,
    shutdown: Arc<std::sync::atomic::AtomicBool>,
) {
    // Bound concurrent connection threads: an unauthenticated
    // connection flood must not spawn unbounded threads. Excess
    // connections are dropped immediately.
    let active = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    for stream in listener.incoming() {
        if shutdown.load(std::sync::atomic::Ordering::SeqCst) {
            break;
        }
        match stream {
            Ok(stream) => {
                if active.fetch_add(1, std::sync::atomic::Ordering::SeqCst) >= 256 {
                    active.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                    drop(stream);
                    continue;
                }
                let node = node.clone();
                let active = active.clone();
                std::thread::spawn(move || {
                    struct Guard(Arc<std::sync::atomic::AtomicUsize>);
                    impl Drop for Guard {
                        fn drop(&mut self) {
                            self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                        }
                    }
                    let _guard = Guard(active);
                    let _ = stream.set_nodelay(true);
                    // Per-read inactivity bound so a silent or
                    // trickling connection cannot pin the thread
                    // forever (large frames still progress).
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
                    let _ = stream.set_write_timeout(Some(Duration::from_secs(30)));
                    let mut reader = BufReader::new(stream);
                    let payload = match read_frame(&mut reader) {
                        Ok(payload) => payload,
                        Err(_) => return,
                    };
                    let (request_meta, response) = match decode_envelope(&payload) {
                        Ok(envelope) => {
                            let meta = (envelope.seq, envelope.nonce);
                            (meta, node.handle_envelope(envelope))
                        }
                        Err(e) => ((0, [0u8; 16]), Err(format!("bad frame: {e}"))),
                    };
                    // On authentication failure there is no trusted
                    // channel to answer on: send a plaintext error
                    // envelope echoing nothing sensitive. A keyed
                    // sender rejects it as unauthenticated, which is
                    // the correct surface; an unkeyed client can read
                    // the "authentication failed" message.
                    let response = response.unwrap_or_else(|message| {
                        let mut body = Vec::new();
                        body.extend_from_slice(&request_meta.1);
                        body.extend_from_slice(&crate::wire::encode_response(
                            &crate::RpcResponse::Client {
                                result: Err(message),
                                leader_hint: None,
                            },
                        ));
                        Envelope {
                            sender_id: node.id(),
                            boot_id: 0,
                            seq: request_meta.0,
                            nonce: request_meta.1,
                            sealed: false,
                            body,
                        }
                    });
                    let mut stream = reader.into_inner();
                    let _ = write_frame(&mut stream, &encode_envelope(&response));
                });
            }
            Err(e) => {
                eprintln!("level=error event=consensus_accept_failed error=\"{e}\"");
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Persistent pooled transport (Phase 3 WP-2)
//
// One synchronous RPC still occupies one connection at a time (the
// envelope request/response pairing, including its replay window,
// is unchanged), but connections are kept and reused per peer
// instead of paying a TCP (and, with TLS, handshake) setup for
// every 200 ms heartbeat. Concurrent RPCs to the same peer use
// distinct pooled connections up to a hard cap; beyond the cap the
// caller waits, bounded by its own RPC timeout.
//
// Failure semantics, deliberately conservative because of the
// envelope replay window (a re-sent seq is rejected as a replay):
// a request that was fully written but whose response never arrived
// is NEVER retried automatically on a fresh connection — the peer
// may have processed it, and the retry would surface as a replay
// rejection instead of the honest "outcome unknown" error. The
// failed connection is discarded, so the caller's next RPC (the
// next heartbeat, a client retry with a fresh seq) uses a new
// connection. Stale idle connections are mostly avoided by
// discarding pooled connections idle longer than
// `PoolConfig::idle_timeout`, which defaults below the server's
// idle close.
// ---------------------------------------------------------------------------

/// A stream the pool/server can drive: plain TCP, or TLS over TCP
/// (see `crate::tls_transport::TlsStream`). Timeouts apply to the
/// underlying socket.
pub trait PooledStream: Read + Write + Send {
    fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()>;
    fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()>;
    /// Close the connection (best effort).
    fn shutdown(&self);
}

impl PooledStream for TcpStream {
    fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        TcpStream::set_read_timeout(self, timeout)
    }
    fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        TcpStream::set_write_timeout(self, timeout)
    }
    fn shutdown(&self) {
        let _ = TcpStream::shutdown(self, Shutdown::Both);
    }
}

/// Split a peer address `host:port` (hostname, IPv4, or
/// `[IPv6]:port`) into host and port. Hostnames are kept as names:
/// resolution happens at connect time so DNS changes and
/// re-registration are picked up on the next new connection.
pub fn split_host_port(addr: &str) -> Result<(String, u16), String> {
    let addr = addr.trim();
    if let Some(rest) = addr.strip_prefix('[') {
        let (host, port) = rest
            .split_once("]:")
            .ok_or_else(|| format!("peer address {addr:?} must be host:port or [ipv6]:port"))?;
        let port: u16 = port
            .parse()
            .map_err(|_| format!("peer address {addr:?} has an invalid port"))?;
        if host.is_empty() {
            return Err(format!("peer address {addr:?} has an empty host"));
        }
        return Ok((host.to_string(), port));
    }
    let (host, port) = addr
        .rsplit_once(':')
        .ok_or_else(|| format!("peer address {addr:?} must be host:port"))?;
    if host.is_empty() || host.contains(':') {
        return Err(format!(
            "peer address {addr:?} must be host:port (bracket IPv6 literals: [::1]:port)"
        ));
    }
    let port: u16 = port
        .parse()
        .map_err(|_| format!("peer address {addr:?} has an invalid port"))?;
    Ok((host.to_string(), port))
}

/// Resolve a peer address (`host:port`, hostname or IP literal) to
/// socket addresses via DNS. Called on every new connection, never
/// cached: a peer that moves (new IP behind the same name) is found
/// again after its pooled connections die.
pub fn resolve_peer_addr(addr: &str) -> Result<Vec<SocketAddr>, String> {
    let (host, port) = split_host_port(addr)?;
    let mut addrs: Vec<SocketAddr> = (host.as_str(), port)
        .to_socket_addrs()
        .map_err(|e| format!("resolve peer address {addr:?}: {e}"))?
        .collect();
    if addrs.is_empty() {
        return Err(format!("resolve peer address {addr:?}: no addresses"));
    }
    addrs.truncate(16);
    Ok(addrs)
}

/// [`resolve_peer_addr`] with a total time bound. The std resolver
/// has no timeout, so resolution runs on a helper thread and the
/// caller waits at most `timeout` (the helper may linger inside a
/// stuck resolver, but the caller's budget is honoured).
pub fn resolve_peer_addr_timeout(addr: &str, timeout: Duration) -> Result<Vec<SocketAddr>, String> {
    // IP literals need no resolver thread.
    if let Ok(parsed) = addr.parse::<SocketAddr>() {
        return Ok(vec![parsed]);
    }
    let owned = addr.to_string();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(resolve_peer_addr(&owned));
    });
    match rx.recv_timeout(timeout) {
        Ok(result) => result,
        Err(_) => Err(format!(
            "resolve peer address {addr:?}: timed out after {timeout:?}"
        )),
    }
}

/// Connect to the first reachable resolved address for `addr`
/// (DNS name or IP literal), trying each resolved address in order
/// within the overall `timeout` budget.
pub fn connect_peer(addr: &str, timeout: Duration) -> Result<TcpStream, String> {
    // DNS is inside the same total budget as the connect attempts.
    let deadline = Instant::now() + timeout;
    let addrs = resolve_peer_addr_timeout(addr, timeout)?;
    let mut last_err = String::new();
    for socket_addr in &addrs {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        match TcpStream::connect_timeout(socket_addr, remaining) {
            Ok(stream) => {
                let _ = stream.set_nodelay(true);
                return Ok(stream);
            }
            Err(e) => last_err = format!("connect {addr} ({socket_addr}): {e}"),
        }
    }
    if last_err.is_empty() {
        last_err = format!("connect {addr}: timed out after {timeout:?}");
    }
    Err(last_err)
}

/// Read exactly `buf.len()` bytes before `deadline` (a total
/// deadline for the whole buffer, not per-read inactivity: a peer
/// trickling one byte at a time still hits it — the slow-loris
/// bound). The socket read timeout is tightened to the remaining
/// budget before every read.
fn read_exact_deadline<S: PooledStream>(
    stream: &mut S,
    buf: &mut [u8],
    deadline: Instant,
) -> Result<(), String> {
    let mut filled = 0;
    while filled < buf.len() {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err("frame read deadline exceeded".to_string());
        }
        stream
            .set_read_timeout(Some(remaining))
            .map_err(|e| format!("set read timeout: {e}"))?;
        match stream.read(&mut buf[filled..]) {
            Ok(0) => return Err("connection closed by peer".to_string()),
            Ok(n) => filled += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(format!("read frame: {e}")),
        }
    }
    Ok(())
}

/// Read one length-prefixed envelope frame with a size cap and a
/// total receive deadline. `header_deadline` bounds waiting for the
/// 4-byte header (idle bound on the server), `frame_deadline`
/// bounds receiving the payload once the header is in.
pub fn read_frame_limited<S: PooledStream>(
    stream: &mut S,
    max_bytes: usize,
    header_deadline: Instant,
    frame_deadline: Instant,
) -> Result<Vec<u8>, String> {
    let mut header = [0u8; 4];
    read_exact_deadline(stream, &mut header, header_deadline)?;
    let len = u32::from_be_bytes(header) as usize;
    if len > max_bytes {
        return Err(format!("frame too large: {len} bytes (limit {max_bytes})"));
    }
    // Grow with bytes actually received under the same total
    // deadline: the announced length is unauthenticated and must
    // not force a full-size allocation up front.
    let mut payload = Vec::with_capacity(len.min(64 * 1024));
    let mut chunk = [0u8; 64 * 1024];
    while payload.len() < len {
        let want = (len - payload.len()).min(chunk.len());
        read_exact_deadline(stream, &mut chunk[..want], frame_deadline)?;
        payload.extend_from_slice(&chunk[..want]);
    }
    Ok(payload)
}

/// Client-side pool configuration. Defaults suit Raft peer RPCs
/// (200 ms heartbeats, 1.5–3 s election timeouts); every bound is
/// explicit so an operator can tighten them.
#[derive(Debug, Clone)]
pub struct PoolConfig {
    /// Budget for DNS resolution + TCP connect (+ TLS handshake
    /// where applicable) for one new connection.
    pub connect_timeout: Duration,
    /// Default response timeout for `Transport::send`
    /// (`send_with_timeout` overrides per call).
    pub io_timeout: Duration,
    /// Hard cap on simultaneous connections to one peer. RPCs
    /// beyond the cap wait for a free connection, bounded by
    /// their own timeout. Must be at least 1.
    pub max_connections_per_peer: usize,
    /// Pooled connections idle longer than this are discarded
    /// instead of reused. Keep below the server's idle close
    /// (`ServeConfig::idle_timeout`) to avoid stale-connection
    /// RPC failures.
    pub idle_timeout: Duration,
    /// First reconnect backoff after a failed connect; doubles per
    /// consecutive failure (plus jitter) up to `backoff_max`.
    /// While backing off, sends to that peer fail fast instead of
    /// hammering a dead peer every heartbeat. Worst case, a peer
    /// that just came back is noticed `backoff_max` late.
    pub backoff_initial: Duration,
    pub backoff_max: Duration,
    /// Largest envelope frame accepted from a peer. Defaults to
    /// the wire maximum (snapshot RPCs); tighten it on links that
    /// never carry snapshots.
    pub max_frame_bytes: usize,
}

impl Default for PoolConfig {
    fn default() -> Self {
        PoolConfig {
            connect_timeout: Duration::from_millis(500),
            io_timeout: Duration::from_secs(5),
            max_connections_per_peer: 8,
            idle_timeout: Duration::from_secs(30),
            backoff_initial: Duration::from_millis(50),
            backoff_max: Duration::from_secs(1),
            max_frame_bytes: MAX_FRAME_BYTES,
        }
    }
}

impl PoolConfig {
    fn validate(&self) -> Result<(), String> {
        if self.max_connections_per_peer == 0 {
            return Err("max_connections_per_peer must be at least 1".to_string());
        }
        if self.connect_timeout.is_zero() || self.io_timeout.is_zero() {
            return Err("pool timeouts must be non-zero".to_string());
        }
        if self.max_frame_bytes == 0 || self.max_frame_bytes > MAX_FRAME_BYTES {
            return Err(format!(
                "max_frame_bytes must be within 1..={MAX_FRAME_BYTES}"
            ));
        }
        Ok(())
    }
}

/// Counters for one pool (all monotonic). Exposed for status/admin
/// surfaces and for tests proving reuse instead of reconnects.
#[derive(Debug, Default)]
pub struct PoolStats {
    pub connections_opened: AtomicU64,
    pub connections_reused: AtomicU64,
    pub connections_discarded: AtomicU64,
    pub connect_failures: AtomicU64,
    pub backoff_rejections: AtomicU64,
    pub pool_wait_timeouts: AtomicU64,
    pub rpcs: AtomicU64,
    pub rpc_failures: AtomicU64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PoolStatsSnapshot {
    pub connections_opened: u64,
    pub connections_reused: u64,
    pub connections_discarded: u64,
    pub connect_failures: u64,
    pub backoff_rejections: u64,
    pub pool_wait_timeouts: u64,
    pub rpcs: u64,
    pub rpc_failures: u64,
}

impl PoolStats {
    pub fn snapshot(&self) -> PoolStatsSnapshot {
        PoolStatsSnapshot {
            connections_opened: self.connections_opened.load(Ordering::Relaxed),
            connections_reused: self.connections_reused.load(Ordering::Relaxed),
            connections_discarded: self.connections_discarded.load(Ordering::Relaxed),
            connect_failures: self.connect_failures.load(Ordering::Relaxed),
            backoff_rejections: self.backoff_rejections.load(Ordering::Relaxed),
            pool_wait_timeouts: self.pool_wait_timeouts.load(Ordering::Relaxed),
            rpcs: self.rpcs.load(Ordering::Relaxed),
            rpc_failures: self.rpc_failures.load(Ordering::Relaxed),
        }
    }
}

/// Opens one new connection to a peer: given the peer id, its
/// configured `host:port` address and the connect budget, returns
/// the stream plus the peer certificate fingerprint observed during
/// setup (`None` for plaintext). The TLS connector verifies the
/// fingerprint against the identity registry before returning, so a
/// pooled connection is only ever created to the intended node.
pub type Connector<S> =
    Arc<dyn Fn(NodeId, &str, Duration) -> Result<(S, Option<Fingerprint>), String> + Send + Sync>;

struct IdleConn<S> {
    stream: S,
    idle_since: Instant,
    fingerprint: Option<Fingerprint>,
    /// Address this connection was opened to; reuse/checkin must
    /// verify it still matches the peer's configured address.
    addr: String,
}

struct PeerState<S> {
    addr: Option<String>,
    idle: Vec<IdleConn<S>>,
    /// Idle + checked-out connections.
    total: usize,
    consecutive_connect_failures: u32,
    next_connect_attempt: Option<Instant>,
    last_fingerprint: Option<Fingerprint>,
}

struct PeerPool<S> {
    state: Mutex<PeerState<S>>,
    available: Condvar,
}

/// A per-peer connection pool over stream type `S`. This is the
/// shared core of [`PooledTcpTransport`] (plaintext) and
/// `crate::tls_transport::TlsPooledTransport` (mTLS); both implement
/// [`Transport`] by delegating here.
pub struct ConnectionPool<S: PooledStream> {
    config: PoolConfig,
    connector: Connector<S>,
    peers: Mutex<HashMap<NodeId, Arc<PeerPool<S>>>>,
    stats: Arc<PoolStats>,
}

impl<S: PooledStream> ConnectionPool<S> {
    pub fn new(config: PoolConfig, connector: Connector<S>) -> Result<Self, String> {
        config.validate()?;
        Ok(ConnectionPool {
            config,
            connector,
            peers: Mutex::new(HashMap::new()),
            stats: Arc::new(PoolStats::default()),
        })
    }

    pub fn config(&self) -> &PoolConfig {
        &self.config
    }

    pub fn stats(&self) -> PoolStatsSnapshot {
        self.stats.snapshot()
    }

    fn peer(&self, id: NodeId) -> Arc<PeerPool<S>> {
        fn fresh<S>() -> Arc<PeerPool<S>> {
            Arc::new(PeerPool {
                state: Mutex::new(PeerState {
                    addr: None,
                    idle: Vec::new(),
                    total: 0,
                    consecutive_connect_failures: 0,
                    next_connect_attempt: None,
                    last_fingerprint: None,
                }),
                available: Condvar::new(),
            })
        }
        let mut peers = self.peers.lock().unwrap();
        if let Some(peer) = peers.get(&id) {
            return peer.clone();
        }
        // Bound the peer map: arbitrary ids must not grow it
        // without limit. Evict an idle, address-less entry if one
        // exists; otherwise hand back an unstored ephemeral pool
        // (its checkout fails with "no address configured").
        const MAX_POOL_PEERS: usize = 1024;
        if peers.len() >= MAX_POOL_PEERS {
            let evictable = peers.iter().find_map(|(pid, pool)| {
                let state = pool.state.lock().unwrap();
                if state.addr.is_none() && state.total == 0 && state.idle.is_empty() {
                    Some(*pid)
                } else {
                    None
                }
            });
            match evictable {
                Some(pid) => {
                    peers.remove(&pid);
                }
                None => return fresh(),
            }
        }
        let peer = fresh();
        peers.insert(id, peer.clone());
        peer
    }

    /// Learn/update a peer address (`host:port`, hostname allowed).
    /// A changed address drops pooled connections to the old one and
    /// clears reconnect backoff: membership changes must take effect
    /// immediately, not after a backoff window.
    pub fn add_peer(&self, id: NodeId, addr: Option<&str>) {
        let Some(addr) = addr else { return };
        let peer = self.peer(id);
        let drained: Vec<IdleConn<S>> = {
            let mut state = peer.state.lock().unwrap();
            if state.addr.as_deref() == Some(addr) {
                return;
            }
            state.addr = Some(addr.to_string());
            state.consecutive_connect_failures = 0;
            state.next_connect_attempt = None;
            state.last_fingerprint = None;
            let drained = std::mem::take(&mut state.idle);
            state.total -= drained.len();
            drained
        };
        for conn in drained {
            conn.stream.shutdown();
            self.stats
                .connections_discarded
                .fetch_add(1, Ordering::Relaxed);
        }
        peer.available.notify_all();
    }

    /// The peer certificate fingerprint observed on the most recent
    /// connection to `id` (TLS transports only).
    pub fn peer_fingerprint(&self, id: NodeId) -> Option<Fingerprint> {
        let peer = self.peers.lock().unwrap().get(&id).cloned()?;
        let fingerprint = peer.state.lock().unwrap().last_fingerprint;
        fingerprint
    }

    /// Drop every idle pooled connection (checked-out ones finish
    /// their RPC and are discarded on return if the pool is gone).
    pub fn close_idle(&self) {
        let peers: Vec<Arc<PeerPool<S>>> = self.peers.lock().unwrap().values().cloned().collect();
        for peer in peers {
            let drained: Vec<IdleConn<S>> = {
                let mut state = peer.state.lock().unwrap();
                let drained = std::mem::take(&mut state.idle);
                state.total -= drained.len();
                drained
            };
            for conn in drained {
                conn.stream.shutdown();
            }
            peer.available.notify_all();
        }
    }

    fn backoff_for(&self, failures: u32) -> Duration {
        let shift = failures.saturating_sub(1).min(16);
        let base = self
            .config
            .backoff_initial
            .saturating_mul(1u32 << shift)
            .min(self.config.backoff_max);
        // Jitter up to +25% so a cluster restarting together does
        // not reconnect in lockstep.
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_nanos() as u64)
            .unwrap_or(0);
        let jitter = Duration::from_nanos(nanos % (base.as_nanos() as u64 / 4 + 1));
        base + jitter
    }

    /// Check out a connection to `to`, creating one if under the
    /// cap. Returns the stream, its peer fingerprint, and whether
    /// it was reused from the idle pool.
    fn checkout(
        &self,
        to: NodeId,
        deadline: Instant,
    ) -> Result<(S, Option<Fingerprint>, bool, String), String> {
        let peer = self.peer(to);
        let mut state = peer.state.lock().unwrap();
        loop {
            let addr = state
                .addr
                .clone()
                .ok_or_else(|| format!("no address configured for node {to}"))?;
            // Reuse the freshest idle connection; discard stale ones.
            while let Some(conn) = state.idle.pop() {
                if conn.addr == addr && conn.idle_since.elapsed() <= self.config.idle_timeout {
                    self.stats
                        .connections_reused
                        .fetch_add(1, Ordering::Relaxed);
                    return Ok((conn.stream, conn.fingerprint, true, addr));
                }
                state.total -= 1;
                conn.stream.shutdown();
                self.stats
                    .connections_discarded
                    .fetch_add(1, Ordering::Relaxed);
            }
            if state.total < self.config.max_connections_per_peer {
                if let Some(next) = state.next_connect_attempt {
                    if Instant::now() < next {
                        self.stats
                            .backoff_rejections
                            .fetch_add(1, Ordering::Relaxed);
                        return Err(format!(
                            "node {to} unreachable, reconnect backoff until {:?} from now",
                            next.saturating_duration_since(Instant::now())
                        ));
                    }
                }
                state.total += 1;
                drop(state);
                let budget = self
                    .config
                    .connect_timeout
                    .min(deadline.saturating_duration_since(Instant::now()));
                let result = if budget.is_zero() {
                    Err(format!("connect node {to}: RPC deadline exceeded"))
                } else {
                    (self.connector)(to, &addr, budget)
                };
                let mut state = peer.state.lock().unwrap();
                match result {
                    Ok((stream, fingerprint)) => {
                        // The address may have changed while we were
                        // connecting; never pool a connection to a
                        // superseded address.
                        if state.addr.as_deref() != Some(addr.as_str()) {
                            state.total -= 1;
                            drop(state);
                            stream.shutdown();
                            peer.available.notify_all();
                            return Err(format!("node {to} address changed during connect; retry"));
                        }
                        state.consecutive_connect_failures = 0;
                        state.next_connect_attempt = None;
                        state.last_fingerprint = fingerprint;
                        self.stats
                            .connections_opened
                            .fetch_add(1, Ordering::Relaxed);
                        return Ok((stream, fingerprint, false, addr));
                    }
                    Err(e) => {
                        state.total -= 1;
                        state.consecutive_connect_failures += 1;
                        let backoff = self.backoff_for(state.consecutive_connect_failures);
                        state.next_connect_attempt = Some(Instant::now() + backoff);
                        self.stats.connect_failures.fetch_add(1, Ordering::Relaxed);
                        drop(state);
                        peer.available.notify_all();
                        return Err(e);
                    }
                }
            }
            // At cap: wait for a checkin/discard, bounded by deadline.
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                self.stats
                    .pool_wait_timeouts
                    .fetch_add(1, Ordering::Relaxed);
                return Err(format!(
                    "connection pool for node {to} exhausted ({} connections), RPC deadline exceeded",
                    self.config.max_connections_per_peer
                ));
            }
            let (guard, _) = peer.available.wait_timeout(state, remaining).unwrap();
            state = guard;
        }
    }

    fn checkin(&self, to: NodeId, stream: S, fingerprint: Option<Fingerprint>, addr: String) {
        let peer = self.peer(to);
        let discard = {
            let mut state = peer.state.lock().unwrap();
            if state.addr.as_deref() == Some(addr.as_str()) {
                state.idle.push(IdleConn {
                    stream,
                    idle_since: Instant::now(),
                    fingerprint,
                    addr,
                });
                None
            } else {
                // Address changed while the RPC was in flight:
                // never pool a connection to the old address for
                // reuse against the new one.
                state.total = state.total.saturating_sub(1);
                Some(stream)
            }
        };
        if let Some(stream) = discard {
            stream.shutdown();
            self.stats
                .connections_discarded
                .fetch_add(1, Ordering::Relaxed);
        }
        peer.available.notify_one();
    }

    fn discard(&self, to: NodeId, stream: S) {
        stream.shutdown();
        let peer = self.peer(to);
        {
            let mut state = peer.state.lock().unwrap();
            state.total = state.total.saturating_sub(1);
        }
        self.stats
            .connections_discarded
            .fetch_add(1, Ordering::Relaxed);
        peer.available.notify_one();
    }

    /// One synchronous envelope RPC over a pooled connection,
    /// bounded overall by `timeout` (pool wait + connect + write +
    /// response read).
    pub fn send(
        &self,
        to: NodeId,
        request: Envelope,
        timeout: Duration,
    ) -> Result<Envelope, String> {
        self.stats.rpcs.fetch_add(1, Ordering::Relaxed);
        let result = self.send_inner(to, &request, timeout);
        if result.is_err() {
            self.stats.rpc_failures.fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    fn send_inner(
        &self,
        to: NodeId,
        request: &Envelope,
        timeout: Duration,
    ) -> Result<Envelope, String> {
        let deadline = Instant::now() + timeout;
        let (mut stream, fingerprint, _reused, addr) = self.checkout(to, deadline)?;
        let exchange = (|| -> Result<Envelope, String> {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(format!("RPC to node {to}: deadline exceeded"));
            }
            stream
                .set_write_timeout(Some(remaining))
                .map_err(|e| e.to_string())?;
            write_frame(&mut stream, &encode_envelope(request))
                .map_err(|e| format!("write node {to}: {e}"))?;
            let payload =
                read_frame_limited(&mut stream, self.config.max_frame_bytes, deadline, deadline)
                    .map_err(|e| format!("read node {to}: {e}"))?;
            let response = decode_envelope(&payload)?;
            // The pooled connection carries one RPC at a time, so a
            // response that does not echo this request's seq/nonce
            // means the stream is desynchronised; discard it below
            // rather than returning another RPC's answer.
            if response.seq != request.seq || response.nonce != request.nonce {
                return Err(format!(
                    "response from node {to} does not echo request seq/nonce; connection discarded"
                ));
            }
            Ok(response)
        })();
        match exchange {
            Ok(response) => {
                self.checkin(to, stream, fingerprint, addr);
                Ok(response)
            }
            Err(e) => {
                // Never return a failed connection to the pool, and
                // never auto-retry a written request (replay window;
                // see module note). The next RPC reconnects.
                self.discard(to, stream);
                Err(e)
            }
        }
    }
}

/// Persistent pooled plaintext TCP transport. Same trust model as
/// [`TcpTransport`] (AEAD envelope when a secret is configured;
/// plaintext only on trusted networks / loopback) with DNS
/// hostnames, connection reuse, caps and reconnect backoff. For
/// mTLS use `crate::tls_transport::TlsPooledTransport`.
pub struct PooledTcpTransport {
    pool: ConnectionPool<TcpStream>,
}

impl PooledTcpTransport {
    pub fn new(peers: HashMap<NodeId, String>, config: PoolConfig) -> Result<Arc<Self>, String> {
        let connector: Connector<TcpStream> =
            Arc::new(|_to, addr, budget| connect_peer(addr, budget).map(|stream| (stream, None)));
        let transport = Arc::new(PooledTcpTransport {
            pool: ConnectionPool::new(config, connector)?,
        });
        for (id, addr) in &peers {
            transport.pool.add_peer(*id, Some(addr));
        }
        Ok(transport)
    }

    pub fn pool(&self) -> &ConnectionPool<TcpStream> {
        &self.pool
    }

    pub fn stats(&self) -> PoolStatsSnapshot {
        self.pool.stats()
    }
}

impl Transport for PooledTcpTransport {
    fn send(&self, to: NodeId, request: Envelope) -> Result<Envelope, String> {
        self.pool.send(to, request, self.pool.config().io_timeout)
    }

    fn send_with_timeout(
        &self,
        to: NodeId,
        request: Envelope,
        timeout: Duration,
    ) -> Result<Envelope, String> {
        self.pool.send(to, request, timeout)
    }

    fn add_peer(&self, id: NodeId, addr: Option<&str>) {
        self.pool.add_peer(id, addr);
    }
}

// ---------------------------------------------------------------------------
// Bounded pooled-connection server (Phase 3 WP-2)
// ---------------------------------------------------------------------------

/// Server-side bounds for [`serve_pooled_until`] /
/// `crate::tls_transport::serve_tls_until`. Unlike the original
/// thread-per-connection [`serve_tcp_until`], the number of
/// connection threads is hard-capped, connections per source IP are
/// capped, and receiving one frame has a total deadline.
#[derive(Clone)]
pub struct ServeConfig {
    /// Hard cap on simultaneous connections (== connection
    /// threads). Connections beyond the cap are accepted and
    /// immediately closed (counted in stats), never queued
    /// unboundedly and never spawning a thread.
    pub max_connections: usize,
    /// Cap on simultaneous connections from one source IP.
    pub max_connections_per_ip: usize,
    /// How long a connection may sit idle between frames before
    /// the server closes it. Keep above the client's
    /// `PoolConfig::idle_timeout`.
    pub idle_timeout: Duration,
    /// Total deadline to receive one complete frame payload once
    /// its header arrived (slow-loris bound), and the write
    /// deadline for the response.
    pub frame_timeout: Duration,
    /// Largest envelope frame accepted. Defaults to the wire
    /// maximum (snapshot RPCs).
    pub max_frame_bytes: usize,
    /// Shared counters; clone the `Arc` before serving to read
    /// them from a status surface.
    pub stats: Arc<ServeStats>,
}

impl Default for ServeConfig {
    fn default() -> Self {
        ServeConfig {
            max_connections: 256,
            max_connections_per_ip: 64,
            idle_timeout: Duration::from_secs(60),
            frame_timeout: Duration::from_secs(30),
            max_frame_bytes: MAX_FRAME_BYTES,
            stats: Arc::new(ServeStats::default()),
        }
    }
}

impl ServeConfig {
    fn validate(&self) -> Result<(), String> {
        if self.max_connections == 0 || self.max_connections_per_ip == 0 {
            return Err("serve connection caps must be at least 1".to_string());
        }
        if self.idle_timeout.is_zero() || self.frame_timeout.is_zero() {
            return Err("serve timeouts must be non-zero".to_string());
        }
        if self.max_frame_bytes == 0 || self.max_frame_bytes > MAX_FRAME_BYTES {
            return Err(format!(
                "max_frame_bytes must be within 1..={MAX_FRAME_BYTES}"
            ));
        }
        Ok(())
    }
}

/// Counters for one pooled server (monotonic except `active`).
#[derive(Debug, Default)]
pub struct ServeStats {
    pub accepted: AtomicU64,
    pub rejected_over_limit: AtomicU64,
    pub rejected_per_ip: AtomicU64,
    pub active: AtomicUsize,
    pub frames: AtomicU64,
    pub handler_errors: AtomicU64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ServeStatsSnapshot {
    pub accepted: u64,
    pub rejected_over_limit: u64,
    pub rejected_per_ip: u64,
    pub active: usize,
    pub frames: u64,
    pub handler_errors: u64,
}

impl ServeStats {
    pub fn snapshot(&self) -> ServeStatsSnapshot {
        ServeStatsSnapshot {
            accepted: self.accepted.load(Ordering::Relaxed),
            rejected_over_limit: self.rejected_over_limit.load(Ordering::Relaxed),
            rejected_per_ip: self.rejected_per_ip.load(Ordering::Relaxed),
            active: self.active.load(Ordering::Relaxed),
            frames: self.frames.load(Ordering::Relaxed),
            handler_errors: self.handler_errors.load(Ordering::Relaxed),
        }
    }
}

/// Handles one decoded envelope. The second argument is the peer
/// certificate fingerprint the transport observed for this
/// connection (`Some` only under mTLS); node handlers forward it to
/// `Node::handle_envelope_from` for WP-1 identity enforcement.
pub type EnvelopeHandler =
    Arc<dyn Fn(Envelope, Option<&Fingerprint>) -> Result<Envelope, String> + Send + Sync>;

/// The plaintext error envelope sent when a request cannot be
/// handled (authentication/identity failure, undecodable frame):
/// echoes seq/nonce, carries no trusted content. A keyed sender
/// rejects it as unauthenticated, which is the correct surface; an
/// unkeyed client can read the message. Same shape as the original
/// [`serve_tcp_until`] error path.
fn error_envelope(sender_id: NodeId, seq: u64, nonce: [u8; 16], message: String) -> Envelope {
    let mut body = Vec::new();
    body.extend_from_slice(&nonce);
    body.extend_from_slice(&crate::wire::encode_response(&crate::RpcResponse::Client {
        result: Err(message),
        leader_hint: None,
    }));
    Envelope {
        sender_id,
        boot_id: 0,
        seq,
        nonce,
        sealed: false,
        body,
    }
}

/// Serve envelope RPCs on one already-established connection until
/// the peer closes it, a frame violates the size/deadline bounds,
/// a write fails, or `shutdown` is set. Many sequential RPCs per
/// connection; the connection's peer fingerprint (mTLS) is
/// presented to the handler for every envelope on it.
/// `error_sender_id` is this node's id, used only for plaintext
/// error envelopes.
///
/// The shutdown check matters with persistent connections: without
/// it, a connection thread outlives its node's shutdown and keeps
/// answering RPCs from the dead incarnation's in-memory state, so
/// a restarted node at the same address never sees replication
/// (the leader's pool keeps reusing the zombie connection and
/// getting acks). Closing here makes the peer's pool discard the
/// connection and reconnect to the new incarnation.
pub fn serve_connection<S: PooledStream>(
    mut stream: S,
    handler: &EnvelopeHandler,
    config: &ServeConfig,
    peer_fingerprint: Option<Fingerprint>,
    error_sender_id: NodeId,
    shutdown: &AtomicBool,
) {
    loop {
        if shutdown.load(Ordering::SeqCst) {
            stream.shutdown();
            return;
        }
        let header_deadline = Instant::now() + config.idle_timeout;
        let frame_deadline = Instant::now() + config.frame_timeout.max(config.idle_timeout);
        let payload = match read_frame_limited(
            &mut stream,
            config.max_frame_bytes,
            header_deadline,
            frame_deadline,
        ) {
            Ok(payload) => payload,
            // Idle close, peer disconnect, oversized or trickled
            // frame: close without answering. There is no trusted
            // request to answer yet.
            Err(_) => return,
        };
        if shutdown.load(Ordering::SeqCst) {
            stream.shutdown();
            return;
        }
        config.stats.frames.fetch_add(1, Ordering::Relaxed);
        let (seq, nonce, response) = match decode_envelope(&payload) {
            Ok(envelope) => {
                let (seq, nonce) = (envelope.seq, envelope.nonce);
                let response = handler(envelope, peer_fingerprint.as_ref());
                (seq, nonce, response)
            }
            Err(e) => (0, [0u8; 16], Err(format!("bad frame: {e}"))),
        };
        let response = match response {
            Ok(response) => response,
            Err(message) => {
                config.stats.handler_errors.fetch_add(1, Ordering::Relaxed);
                error_envelope(error_sender_id, seq, nonce, message)
            }
        };
        let _ = stream.set_write_timeout(Some(config.frame_timeout));
        if write_frame(&mut stream, &encode_envelope(&response)).is_err() {
            return;
        }
    }
}

/// Admission control shared by the plaintext and TLS accept loops:
/// global and per-IP connection caps with counters. A slot is held
/// for the connection's lifetime and released on drop.
pub struct ConnectionLimiter {
    config: ServeConfig,
    per_ip: Mutex<HashMap<IpAddr, usize>>,
}

pub struct ConnectionSlot {
    limiter: Arc<ConnectionLimiter>,
    ip: IpAddr,
}

impl ConnectionLimiter {
    pub fn new(config: ServeConfig) -> Result<Arc<Self>, String> {
        config.validate()?;
        Ok(Arc::new(ConnectionLimiter {
            config,
            per_ip: Mutex::new(HashMap::new()),
        }))
    }

    pub fn config(&self) -> &ServeConfig {
        &self.config
    }

    /// Try to admit one connection from `ip`. `None` = over a cap;
    /// the caller closes the socket immediately.
    pub fn admit(self: &Arc<Self>, ip: IpAddr) -> Option<ConnectionSlot> {
        let stats = &self.config.stats;
        // Reserve the global slot first with a CAS loop so the cap
        // is exact under concurrent accepts.
        loop {
            let active = stats.active.load(Ordering::SeqCst);
            if active >= self.config.max_connections {
                stats.rejected_over_limit.fetch_add(1, Ordering::Relaxed);
                return None;
            }
            if stats
                .active
                .compare_exchange(active, active + 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                break;
            }
        }
        {
            let mut per_ip = self.per_ip.lock().unwrap();
            let count = per_ip.entry(ip).or_insert(0);
            if *count >= self.config.max_connections_per_ip {
                stats.rejected_per_ip.fetch_add(1, Ordering::Relaxed);
                stats.active.fetch_sub(1, Ordering::SeqCst);
                return None;
            }
            *count += 1;
        }
        stats.accepted.fetch_add(1, Ordering::Relaxed);
        Some(ConnectionSlot {
            limiter: self.clone(),
            ip,
        })
    }
}

impl Drop for ConnectionSlot {
    fn drop(&mut self) {
        let stats = &self.limiter.config.stats;
        stats.active.fetch_sub(1, Ordering::SeqCst);
        let mut per_ip = self.limiter.per_ip.lock().unwrap();
        if let Some(count) = per_ip.get_mut(&self.ip) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                per_ip.remove(&self.ip);
            }
        }
    }
}

/// Accept loop shared by plaintext/TLS pooled servers. `wrap`
/// turns an accepted socket into a stream plus its peer
/// fingerprint (TLS handshake + fingerprint extraction), or
/// rejects it. Runs until `shutdown` is set (checked between
/// accepts; wake it by connecting once, as with
/// [`serve_tcp_until`]) or the listener fails permanently.
pub fn serve_pooled_loop<S, F>(
    listener: TcpListener,
    handler: EnvelopeHandler,
    config: ServeConfig,
    error_sender_id: NodeId,
    shutdown: Arc<AtomicBool>,
    wrap: F,
) where
    S: PooledStream + 'static,
    F: Fn(TcpStream) -> Result<(S, Option<Fingerprint>), String> + Send + Sync + 'static,
{
    let limiter = match ConnectionLimiter::new(config) {
        Ok(limiter) => limiter,
        Err(e) => {
            eprintln!("level=error event=consensus_serve_config_invalid error=\"{e}\"");
            return;
        }
    };
    let wrap = Arc::new(wrap);
    for stream in listener.incoming() {
        if shutdown.load(Ordering::SeqCst) {
            break;
        }
        let stream = match stream {
            Ok(stream) => stream,
            Err(e) => {
                eprintln!("level=error event=consensus_accept_failed error=\"{e}\"");
                continue;
            }
        };
        let ip = stream
            .peer_addr()
            .map(|addr| addr.ip())
            .unwrap_or(IpAddr::from([0, 0, 0, 0]));
        let Some(slot) = limiter.admit(ip) else {
            // Over the thread/connection cap: close immediately.
            // The client's pool sees a failed RPC and reconnects
            // with backoff instead of queueing here unboundedly.
            let _ = stream.shutdown(Shutdown::Both);
            continue;
        };
        let handler = handler.clone();
        let config = limiter.config().clone();
        let wrap = wrap.clone();
        let shutdown = shutdown.clone();
        std::thread::spawn(move || {
            let _slot = slot;
            let _ = stream.set_nodelay(true);
            match wrap(stream) {
                Ok((stream, fingerprint)) => serve_connection(
                    stream,
                    &handler,
                    &config,
                    fingerprint,
                    error_sender_id,
                    &shutdown,
                ),
                Err(e) => {
                    eprintln!("level=warn event=consensus_connection_rejected error=\"{e}\"");
                }
            }
        });
    }
}

/// Serve `node` on `listener` over persistent pooled plaintext
/// connections with bounded threads/timeouts. Same trust model as
/// [`serve_tcp_until`]; prefer `crate::tls_transport::serve_tls_until`
/// with identity enforcement off loopback.
pub fn serve_pooled_until(
    listener: TcpListener,
    node: Node,
    config: ServeConfig,
    shutdown: Arc<AtomicBool>,
) {
    let error_sender_id = node.id();
    let handler: EnvelopeHandler =
        Arc::new(move |envelope, fingerprint| node.handle_envelope_from(envelope, fingerprint));
    serve_pooled_loop(
        listener,
        handler,
        config,
        error_sender_id,
        shutdown,
        |stream| Ok((stream, None)),
    );
}

/// Handler-based variant of [`serve_pooled_until`] for embedders
/// that dispatch envelopes themselves. The handler receives no
/// fingerprint (plaintext).
pub fn serve_pooled_handler_until(
    listener: TcpListener,
    handler: EnvelopeHandler,
    config: ServeConfig,
    shutdown: Arc<AtomicBool>,
) {
    serve_pooled_loop(listener, handler, config, 0, shutdown, |stream| {
        Ok((stream, None))
    });
}

#[cfg(test)]
mod pooled_unit_tests {
    use super::*;

    #[test]
    fn split_host_port_forms() {
        assert_eq!(
            split_host_port("node1.example.com:7400").unwrap(),
            ("node1.example.com".to_string(), 7400)
        );
        assert_eq!(
            split_host_port("127.0.0.1:7400").unwrap(),
            ("127.0.0.1".to_string(), 7400)
        );
        assert_eq!(
            split_host_port("[::1]:7400").unwrap(),
            ("::1".to_string(), 7400)
        );
        assert!(split_host_port("no-port").is_err());
        assert!(split_host_port(":7400").is_err());
        assert!(split_host_port("host:notaport").is_err());
        assert!(split_host_port("::1:7400").is_err());
    }

    #[test]
    fn resolve_localhost_and_literal() {
        let addrs = resolve_peer_addr("localhost:7400").unwrap();
        assert!(addrs.iter().all(|a| a.port() == 7400));
        assert!(addrs.iter().any(|a| a.ip().is_loopback()));
        assert_eq!(
            resolve_peer_addr("127.0.0.1:7400").unwrap(),
            vec!["127.0.0.1:7400".parse::<SocketAddr>().unwrap()]
        );
    }
}

#[cfg(test)]
mod pool_checkin_tests {
    use super::*;

    #[test]
    fn checkin_after_address_change_discards_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let connector: Connector<TcpStream> =
            Arc::new(|_to, addr, budget| connect_peer(addr, budget).map(|s| (s, None)));
        let pool = ConnectionPool::new(PoolConfig::default(), connector).unwrap();
        pool.add_peer(7, Some(&addr));
        let (stream, fingerprint, _reused, checkout_addr) = pool
            .checkout(7, Instant::now() + Duration::from_secs(5))
            .unwrap();
        assert_eq!(checkout_addr, addr);
        // Address changes while the connection is checked out.
        pool.add_peer(7, Some("127.0.0.1:9"));
        pool.checkin(7, stream, fingerprint, checkout_addr);
        let peer = pool.peer(7);
        let state = peer.state.lock().unwrap();
        assert!(state.idle.is_empty(), "old-address connection was pooled");
        assert_eq!(state.total, 0);
    }
}
