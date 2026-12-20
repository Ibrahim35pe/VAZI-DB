//! Standalone VAZI consensus node + client.
//!
//! Node mode (one process per cluster member):
//!   VAZI_CONSENSUS_SECRET='...' vazi-consensus-node node --id 1 \
//!     --listen 127.0.0.1:7701 \
//!     --peers 1=127.0.0.1:7701,2=127.0.0.1:7702,3=127.0.0.1:7703 \
//!     --data-dir /var/lib/vazi/node1
//!   (Raft log + snapshots in <data-dir>/raft, SQL database in
//!   <data-dir>/db)
//!
//! A node joining an existing cluster lists the *existing* members
//! in --peers and excludes itself; it starts as a non-voting
//! learner until `client add-member` commits it into the config:
//!   vazi-consensus-node node --id 4 --listen 127.0.0.1:7704 \
//!     --peers 1=127.0.0.1:7701,2=127.0.0.1:7702,3=127.0.0.1:7703 \
//!     --data-dir /var/lib/vazi/node4
//!   vazi-consensus-node client --addr 127.0.0.1:7701 add-member 4 127.0.0.1:7704
//!
//! Client mode (talks to any node; followers forward writes/reads
//! and membership changes to the leader):
//!   vazi-consensus-node client --addr 127.0.0.1:7701 status
//!   vazi-consensus-node client --addr 127.0.0.1:7701 write "CREATE TABLE t (id BIGINT PRIMARY KEY)"
//!   vazi-consensus-node client --addr 127.0.0.1:7701 batch "INSERT INTO t VALUES (1)" "INSERT INTO t VALUES (2)"
//!   vazi-consensus-node client --addr 127.0.0.1:7701 read "SELECT * FROM t"
//!   vazi-consensus-node client --addr 127.0.0.1:7701 remove-member 4
//!
//! Authentication: set VAZI_CONSENSUS_SECRET (same value on every
//! node and client) or pass --secret-file PATH. Without a secret
//! the wire is plaintext and anyone reaching the port can propose
//! writes; the node logs an explicit insecure-mode warning. See
//! docs/CONSENSUS_HA.md.

use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::time::Duration;
use vazi_consensus::sql::{validate_read, validate_write, SqlApplier};
use vazi_consensus::transport::{send_tcp, serve_tcp, TcpTransport};
use vazi_consensus::wire::{AuthKey, Envelope, CLIENT_SENDER_ID};
use vazi_consensus::{encode_batch, ClusterConfig, Node, Rpc, RpcResponse};

fn usage() -> ! {
    eprintln!(
        "usage:\n  vazi-consensus-node node --id N --listen ADDR --peers 1=ADDR,2=ADDR,... --data-dir DIR [--secret-file PATH] [--snapshot-threshold N] [--snapshot-retention N] [--election-timeout-min-ms N] [--election-timeout-max-ms N] [--heartbeat-ms N]\n  vazi-consensus-node client --addr ADDR [--secret-file PATH] status|write \"SQL\"|batch \"SQL\" \"SQL\"...|read \"SQL\"|add-member ID ADDR|remove-member ID"
    );
    std::process::exit(2);
}

fn arg_value(args: &[String], name: &str) -> Option<String> {
    args.windows(2)
        .find(|pair| pair[0] == name)
        .map(|pair| pair[1].clone())
}

/// Shared secret from --secret-file or VAZI_CONSENSUS_SECRET.
/// The secret itself is never printed or logged.
fn load_auth_key(args: &[String]) -> Result<Option<AuthKey>, String> {
    let secret = if let Some(path) = arg_value(args, "--secret-file") {
        Some(
            std::fs::read_to_string(&path)
                .map_err(|e| format!("read secret file {path}: {e}"))?
                .trim_end_matches(['\n', '\r'])
                .to_string(),
        )
    } else {
        std::env::var("VAZI_CONSENSUS_SECRET").ok()
    };
    match secret {
        Some(secret) if !secret.is_empty() => Ok(Some(AuthKey::from_secret(&secret)?)),
        _ => Ok(None),
    }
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
    // --peers lists bootstrap members. It contains this node for a
    // fresh cluster, and excludes it for a node joining as a
    // learner. If present, it must match --listen.
    if let Some(own) = peers.get(&id) {
        if *own != listen {
            return Err(format!(
                "--peers lists this node as {id}={own}, not {listen}"
            ));
        }
    }
    let data_dir = PathBuf::from(arg_value(args, "--data-dir").unwrap_or_else(|| usage()));
    let mut peer_ids: Vec<u64> = peers.keys().copied().collect();
    peer_ids.sort_unstable();

    let listener = TcpListener::bind(listen).map_err(|e| format!("bind {listen}: {e}"))?;
    let applier = SqlApplier::open(&data_dir.join("db"))?;
    let mut transport_peers = peers.clone();
    transport_peers.insert(id, listen);
    let transport = TcpTransport::new(transport_peers);
    let mut cfg = ClusterConfig::new(id, peer_ids, data_dir.join("raft"));
    cfg.peer_addrs = peers
        .iter()
        .map(|(peer_id, addr)| (*peer_id, addr.to_string()))
        .collect();
    cfg.peer_addrs.insert(id, listen.to_string());
    cfg.auth_key = load_auth_key(args)?;
    if let Some(threshold) = arg_value(args, "--snapshot-threshold") {
        cfg.snapshot_threshold = threshold
            .parse()
            .map_err(|_| "--snapshot-threshold must be a non-negative integer".to_string())?;
    }
    // Election/heartbeat timing (defaults: 1500/3000/200 ms from
    // ClusterConfig::new). Keep the election timeout comfortably
    // above worst-case heartbeat-round latency on the host, or
    // followers campaign during ordinary slow rounds.
    if let Some(value) = arg_value(args, "--election-timeout-min-ms") {
        cfg.election_timeout_min_ms = value
            .parse()
            .map_err(|_| "--election-timeout-min-ms must be a positive integer".to_string())?;
    }
    if let Some(value) = arg_value(args, "--election-timeout-max-ms") {
        cfg.election_timeout_max_ms = value
            .parse()
            .map_err(|_| "--election-timeout-max-ms must be a positive integer".to_string())?;
    }
    if let Some(value) = arg_value(args, "--heartbeat-ms") {
        cfg.heartbeat_ms = value
            .parse()
            .map_err(|_| "--heartbeat-ms must be a positive integer".to_string())?;
    }
    if let Some(retention) = arg_value(args, "--snapshot-retention") {
        cfg.snapshot_retention = retention
            .parse()
            .map_err(|_| "--snapshot-retention must be a positive integer".to_string())?;
    }
    let joining = !cfg.peers.contains(&id);
    let node = Node::start(cfg, transport, Box::new(applier))?;
    println!(
        "vazi-consensus-node id={id} listening={listen} data_dir={}{}",
        data_dir.display(),
        if joining {
            " joining=learner (awaiting add-member)"
        } else {
            ""
        }
    );
    // Serve peer RPC + client requests until killed.
    serve_tcp(listener, node);
    Ok(())
}

fn run_client(args: &[String]) -> Result<(), String> {
    let addr: SocketAddr = arg_value(args, "--addr")
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| usage());
    let command_index = args
        .iter()
        .position(|a| {
            matches!(
                a.as_str(),
                "status" | "write" | "batch" | "read" | "add-member" | "remove-member"
            )
        })
        .unwrap_or_else(|| usage());
    let command = args[command_index].clone();
    let rest = &args[command_index + 1..];
    let (rpc, io_timeout) = match command.as_str() {
        "status" => (Rpc::Status, Duration::from_secs(15)),
        "write" => {
            let sql = rest.first().unwrap_or_else(|| usage()).clone();
            validate_write(&sql)?;
            (
                Rpc::ClientWrite {
                    command: sql.into_bytes(),
                    forwarded: false,
                },
                Duration::from_secs(15),
            )
        }
        "batch" => {
            if rest.is_empty() {
                usage();
            }
            let mut commands = Vec::new();
            for sql in rest {
                validate_write(sql)?;
                commands.push(sql.clone().into_bytes());
            }
            (
                Rpc::ClientWrite {
                    command: encode_batch(&commands),
                    forwarded: false,
                },
                Duration::from_secs(15),
            )
        }
        "read" => {
            let sql = rest.first().unwrap_or_else(|| usage()).clone();
            validate_read(&sql)?;
            (
                Rpc::ClientRead {
                    command: sql.into_bytes(),
                    forwarded: false,
                },
                Duration::from_secs(15),
            )
        }
        "add-member" => {
            let node_id: u64 = rest
                .first()
                .and_then(|v| v.parse().ok())
                .unwrap_or_else(|| usage());
            let member_addr = rest.get(1).unwrap_or_else(|| usage()).clone();
            if member_addr.parse::<SocketAddr>().is_err() {
                return Err(format!(
                    "add-member address {member_addr:?} is not a socket address"
                ));
            }
            (
                Rpc::ClientMembership {
                    add: true,
                    node_id,
                    addr: Some(member_addr),
                    forwarded: false,
                },
                // Learner catch-up can take a while on a big log.
                Duration::from_secs(90),
            )
        }
        "remove-member" => {
            let node_id: u64 = rest
                .first()
                .and_then(|v| v.parse().ok())
                .unwrap_or_else(|| usage());
            (
                Rpc::ClientMembership {
                    add: false,
                    node_id,
                    addr: None,
                    forwarded: false,
                },
                Duration::from_secs(30),
            )
        }
        _ => usage(),
    };
    let auth_key = load_auth_key(args)?;
    let boot_id = vazi_crypto::random_bytes(8)
        .ok()
        .and_then(|bytes| bytes.try_into().ok())
        .map(u64::from_le_bytes)
        .filter(|id| *id != 0)
        .unwrap_or(1);
    let request = Envelope::request(auth_key.as_ref(), CLIENT_SENDER_ID, boot_id, 1, &rpc)?;
    let response_envelope = send_tcp(addr, &request, Duration::from_secs(2), io_timeout)?;
    let response = response_envelope.open_response(auth_key.as_ref(), &request)?;
    match response {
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
