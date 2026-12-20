//! Transports: in-process (tests, embedded clusters) and TCP
//! (multi-process clusters). Both are synchronous request/response
//! and carry authenticated [`Envelope`]s (see `wire`); the node
//! seals/opens envelopes, the transport only moves them.

use crate::wire::{decode_envelope, encode_envelope, read_frame, write_frame, Envelope};
use crate::{Node, NodeId};
use std::collections::{HashMap, HashSet};
use std::io::BufReader;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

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
            if let Ok(parsed) = addr.parse::<SocketAddr>() {
                self.peers.lock().unwrap().insert(id, parsed);
            } else {
                eprintln!("level=warn event=consensus_bad_peer_addr node={id} addr=\"{addr}\"");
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
    for stream in listener.incoming() {
        if shutdown.load(std::sync::atomic::Ordering::SeqCst) {
            break;
        }
        match stream {
            Ok(stream) => {
                let node = node.clone();
                std::thread::spawn(move || {
                    let _ = stream.set_nodelay(true);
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
