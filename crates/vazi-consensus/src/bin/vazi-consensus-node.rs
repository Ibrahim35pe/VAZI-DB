//! Standalone VAZI consensus node + client.
//!
//! Node mode (one process per cluster member):
//!   vazi-consensus-node node --id 1 --listen 127.0.0.1:7701 \
//!     --peers 1=127.0.0.1:7701,2=127.0.0.1:7702,3=127.0.0.1:7703 \
//!     --data-dir /var/lib/vazi/node1
//!   (Raft log in <data-dir>/raft, SQL database in <data-dir>/db)
//!
//! Client mode (talks to any node; followers forward writes/reads
//! to the leader):
//!   vazi-consensus-node client --addr 127.0.0.1:7701 status
//!   vazi-consensus-node client --addr 127.0.0.1:7701 write "CREATE TABLE t (id BIGINT PRIMARY KEY)"
//!   vazi-consensus-node client --addr 127.0.0.1:7701 write "INSERT INTO t VALUES (1)"
//!   vazi-consensus-node client --addr 127.0.0.1:7701 read "SELECT * FROM t"
//!
//! No authentication or TLS: trusted network only. See
//! docs/CONSENSUS_HA.md.

use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::time::Duration;
use vazi_consensus::sql::{validate_read, validate_write, SqlApplier};
use vazi_consensus::transport::{send_tcp, serve_tcp, TcpTransport};
use vazi_consensus::{ClusterConfig, Node, Rpc, RpcResponse};

fn usage() -> ! {
    eprintln!(
        "usage:\n  vazi-consensus-node node --id N --listen ADDR --peers 1=ADDR,2=ADDR,... --data-dir DIR\n  vazi-consensus-node client --addr ADDR status|write \"SQL\"|read \"SQL\""
    );
    std::process::exit(2);
}

fn arg_value(args: &[String], name: &str) -> Option<String> {
    args.windows(2)
        .find(|pair| pair[0] == name)
        .map(|pair| pair[1].clone())
}

fn parse_peers(text: &str) -> HashMap<u64, SocketAddr> {
    let mut peers = HashMap::new();
    for part in text.split(',') {
        let (id, addr) = part.split_once('=').unwrap_or_else(|| usage());
        let id: u64 = id.trim().parse().unwrap_or_else(|_| usage());
        let addr: SocketAddr = addr.trim().parse().unwrap_or_else(|_| usage());
        peers.insert(id, addr);
    }
    peers
}

fn run_node(args: &[String]) -> Result<(), String> {
    let id: u64 = arg_value(args, "--id")
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| usage());
    let listen: SocketAddr = arg_value(args, "--listen")
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| usage());
    let peers = parse_peers(&arg_value(args, "--peers").unwrap_or_else(|| usage()));
    if peers.get(&id) != Some(&listen) {
        return Err(format!("--peers must contain this node as {id}={listen}"));
    }
    let data_dir = PathBuf::from(arg_value(args, "--data-dir").unwrap_or_else(|| usage()));
    let mut peer_ids: Vec<u64> = peers.keys().copied().collect();
    peer_ids.sort_unstable();

    let listener = TcpListener::bind(listen).map_err(|e| format!("bind {listen}: {e}"))?;
    let applier = SqlApplier::open(&data_dir.join("db"))?;
    let transport = TcpTransport::new(peers);
    let cfg = ClusterConfig::new(id, peer_ids, data_dir.join("raft"));
    let node = Node::start(cfg, transport, Box::new(applier))?;
    println!(
        "vazi-consensus-node id={id} listening={listen} data_dir={}",
        data_dir.display()
    );
    // Serve peer RPC + client requests until killed.
    serve_tcp(listener, node);
    Ok(())
}

fn run_client(args: &[String]) -> Result<(), String> {
    let addr: SocketAddr = arg_value(args, "--addr")
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| usage());
    let command = args
        .iter()
        .find(|a| matches!(a.as_str(), "status" | "write" | "read"))
        .unwrap_or_else(|| usage())
        .clone();
    let rpc = match command.as_str() {
        "status" => Rpc::Status,
        "write" => {
            let sql = args.last().unwrap_or_else(|| usage()).clone();
            validate_write(&sql)?;
            Rpc::ClientWrite {
                command: sql.into_bytes(),
                forwarded: false,
            }
        }
        "read" => {
            let sql = args.last().unwrap_or_else(|| usage()).clone();
            validate_read(&sql)?;
            Rpc::ClientRead {
                command: sql.into_bytes(),
                forwarded: false,
            }
        }
        _ => usage(),
    };
    match send_tcp(addr, &rpc, Duration::from_secs(2), Duration::from_secs(15))? {
        RpcResponse::Status(text) => {
            println!("{text}");
            Ok(())
        }
        RpcResponse::Client { result, .. } => match result {
            Ok(bytes) => {
                print!("{}", String::from_utf8_lossy(&bytes));
                if !bytes.ends_with(b"\n") {
                    println!();
                }
                Ok(())
            }
            Err(message) => Err(message),
        },
        other => Err(format!("unexpected response: {other:?}")),
    }
}

fn main() {
    vazi_core::apply_legacy_env_aliases();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.first().map(|s| s.as_str()) {
        Some("node") => run_node(&args[1..]),
        Some("client") => run_client(&args[1..]),
        _ => usage(),
    };
    if let Err(e) = result {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}
