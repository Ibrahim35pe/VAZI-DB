//! Transports: in-process (tests, embedded clusters) and TCP
//! (multi-process clusters). Both are synchronous request/response.

use crate::wire::{
    decode_response, decode_rpc, encode_response, encode_rpc, read_frame, write_frame,
};
use crate::{Node, NodeId, Rpc, RpcResponse};
use std::collections::{HashMap, HashSet};
use std::io::BufReader;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

pub trait Transport: Send + Sync {
    fn send(&self, to: NodeId, rpc: Rpc) -> Result<RpcResponse, String>;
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
    fn send(&self, to: NodeId, rpc: Rpc) -> Result<RpcResponse, String> {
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
        Ok(target.handle_rpc(rpc))
    }
}

// ---------------------------------------------------------------------------
// TCP transport (multi-process)
// ---------------------------------------------------------------------------

pub struct TcpTransport {
    peers: HashMap<NodeId, SocketAddr>,
    connect_timeout: Duration,
    io_timeout: Duration,
}

impl TcpTransport {
    pub fn new(peers: HashMap<NodeId, SocketAddr>) -> Arc<Self> {
        Arc::new(TcpTransport {
            peers,
            connect_timeout: Duration::from_millis(300),
            io_timeout: Duration::from_secs(5),
        })
    }
}

impl Transport for TcpTransport {
    fn send(&self, to: NodeId, rpc: Rpc) -> Result<RpcResponse, String> {
        let addr = self
            .peers
            .get(&to)
            .ok_or_else(|| format!("no address configured for node {to}"))?;
        send_tcp(*addr, &rpc, self.connect_timeout, self.io_timeout)
    }
}

/// One synchronous RPC over a fresh TCP connection. Also used by the
/// node binary's client mode.
pub fn send_tcp(
    addr: SocketAddr,
    rpc: &Rpc,
    connect_timeout: Duration,
    io_timeout: Duration,
) -> Result<RpcResponse, String> {
    let mut stream = TcpStream::connect_timeout(&addr, connect_timeout)
        .map_err(|e| format!("connect {addr}: {e}"))?;
    stream
        .set_read_timeout(Some(io_timeout))
        .map_err(|e| e.to_string())?;
    stream
        .set_write_timeout(Some(io_timeout))
        .map_err(|e| e.to_string())?;
    let _ = stream.set_nodelay(true);
    write_frame(&mut stream, &encode_rpc(rpc)).map_err(|e| format!("write {addr}: {e}"))?;
    let mut reader = BufReader::new(stream);
    let payload = read_frame(&mut reader)?;
    decode_response(&payload)
}

/// Serve peer RPC + client requests on `listener` for `node`, one
/// thread per connection. Runs until the listener errors; spawn it
/// on a background thread. No authentication/TLS (trusted network).
pub fn serve_tcp(listener: TcpListener, node: Node) {
    for stream in listener.incoming() {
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
                    let response = match decode_rpc(&payload) {
                        Ok(rpc) => node.handle_rpc(rpc),
                        Err(e) => RpcResponse::Client {
                            result: Err(format!("bad frame: {e}")),
                            leader_hint: None,
                        },
                    };
                    let mut stream = reader.into_inner();
                    let _ = write_frame(&mut stream, &encode_response(&response));
                });
            }
            Err(e) => {
                eprintln!("level=error event=consensus_accept_failed error=\"{e}\"");
            }
        }
    }
}
