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
//! (and without mTLS) the wire is plaintext and anyone reaching
//! the port can propose writes, so a non-loopback `--listen`
//! refuses to start unless `--allow-insecure-plaintext-remote`
//! is given explicitly. See docs/CONSENSUS_HA.md.
//!
//! mTLS + per-node identity (Phase 3 WP-9, builds with the `tls`
//! feature): pass --tls-cert/--tls-key/--identity-file (all three)
//! to node mode, and the same three plus --node-id N (the id of
//! the node at --addr, for fingerprint verification) to client
//! mode. Peer/client addresses may be DNS hostnames; they are
//! resolved at connect time by the pooled transport.

use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;
#[cfg(feature = "tls")]
use vazi_consensus::identity::IdentityConfig;
use vazi_consensus::sql::{validate_read, validate_write, SqlApplier};
#[cfg(feature = "tls")]
use vazi_consensus::tls_transport::{
    serve_tls_until, TlsIdentity, TlsPooledTransport, TlsTransportConfig,
};
use vazi_consensus::transport::{send_tcp, serve_pooled_until, split_host_port};
use vazi_consensus::wire::{AuthKey, Envelope, CLIENT_SENDER_ID};
use vazi_consensus::{
    encode_batch, ClusterConfig, Node, PoolConfig, PooledTcpTransport, Rpc, RpcResponse,
    ServeConfig, Transport,
};

fn usage() -> ! {
    eprintln!(
        "usage:\n  vazi-consensus-node node --id N --listen ADDR --peers 1=ADDR,2=ADDR,... --data-dir DIR [--secret-file PATH] [--tls-cert PATH --tls-key PATH --identity-file PATH] [--allow-insecure-plaintext-remote] [--snapshot-threshold N] [--snapshot-retention N] [--election-timeout-min-ms N] [--election-timeout-max-ms N] [--heartbeat-ms N]\n  vazi-consensus-node client --addr ADDR [--secret-file PATH] [--tls-cert PATH --tls-key PATH --identity-file PATH --node-id N] status|write \"SQL\"|batch \"SQL\" \"SQL\"...|read \"SQL\"|add-member ID ADDR|remove-member ID"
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
    if let Some(path) = arg_value(args, "--secret-file") {
        let secret = std::fs::read_to_string(&path)
            .map_err(|e| format!("read secret file {path}: {e}"))?
            .trim_end_matches(['\n', '\r'])
            .to_string();
        // An explicitly configured but empty secret file is a
        // misconfiguration, never a silent fall-back to the
        // unauthenticated plaintext wire.
        if secret.is_empty() {
            return Err(format!(
                "secret file {path} is empty; refusing to start unauthenticated"
            ));
        }
        return Ok(Some(AuthKey::from_secret(&secret)?));
    }
    match std::env::var("VAZI_CONSENSUS_SECRET") {
        Ok(secret) if !secret.is_empty() => Ok(Some(AuthKey::from_secret(&secret)?)),
        _ => Ok(None),
    }
}

/// True when `addr` (host:port) is provably loopback without DNS:
/// a loopback IP literal or `localhost`. Hostnames are never
/// trusted to resolve to loopback.
fn addr_is_loopback(addr: &str) -> bool {
    let Ok((host, _port)) = split_host_port(addr) else {
        return false;
    };
    let host = host.trim().trim_start_matches('[').trim_end_matches(']');
    if host.eq_ignore_ascii_case("localhost") || host.eq_ignore_ascii_case("localhost.") {
        return true;
    }
    host.parse::<std::net::IpAddr>()
        .map(|ip| ip.is_loopback())
        .unwrap_or(false)
}

fn parse_peers(text: &str) -> HashMap<u64, String> {
    let mut peers = HashMap::new();
    for part in text.split(',') {
        let (id, addr) = part.split_once('=').unwrap_or_else(|| usage());
        let id: u64 = id.trim().parse().unwrap_or_else(|_| usage());
        let addr = addr.trim().to_string();
        if split_host_port(&addr).is_err() {
            usage();
        }
        peers.insert(id, addr);
    }
    peers
}

/// `--tls-cert/--tls-key/--identity-file`: all three or none.
fn tls_args(args: &[String]) -> Result<Option<(PathBuf, PathBuf, PathBuf)>, String> {
    let cert = arg_value(args, "--tls-cert");
    let key = arg_value(args, "--tls-key");
    let identity = arg_value(args, "--identity-file");
    match (cert, key, identity) {
        (None, None, None) => Ok(None),
        (Some(cert), Some(key), Some(identity)) => Ok(Some((
            PathBuf::from(cert),
            PathBuf::from(key),
            PathBuf::from(identity),
        ))),
        _ => Err("--tls-cert, --tls-key and --identity-file must be given together".to_string()),
    }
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
        let (own_host, own_port) = split_host_port(own).unwrap_or_default();
        let mismatch = own_port != 0
            && (own_port != listen.port()
                || (own_host.parse::<std::net::IpAddr>().is_ok()
                    && own.parse::<SocketAddr>().ok() != Some(listen)));
        if mismatch {
            return Err(format!(
                "--peers lists this node as {id}={own}, not {listen}"
            ));
        }
    }
    let data_dir = PathBuf::from(arg_value(args, "--data-dir").unwrap_or_else(|| usage()));
    let mut peer_ids: Vec<u64> = peers.keys().copied().collect();
    peer_ids.sort_unstable();
    let tls = tls_args(args)?;
    let auth_key = load_auth_key(args)?;
    // Secure default (mirrors the main server): a non-loopback
    // listen address with neither a shared secret nor mTLS is an
    // open plaintext write endpoint — refuse before binding unless
    // the operator explicitly opted into the unsafe override.
    let allow_insecure = args
        .iter()
        .any(|a| a == "--allow-insecure-plaintext-remote");
    // The listen address AND every peer address: a loopback
    // listener that replicates to a remote peer still sends the
    // log (and accepts its responses) over plaintext
    // unauthenticated TCP.
    let remote_peer = peers.values().find(|addr| !addr_is_loopback(addr));
    if (!listen.ip().is_loopback() || remote_peer.is_some())
        && auth_key.is_none()
        && tls.is_none()
        && !allow_insecure
    {
        return Err(format!(
            "refusing to start consensus node {id} on {listen}: listen/peer address is not loopback{} and neither a shared secret (VAZI_CONSENSUS_SECRET/--secret-file) nor mTLS (--tls-cert/--tls-key/--identity-file) is configured, so anyone reaching the port could propose writes in plaintext. Configure a secret or mTLS, keep consensus on loopback, or explicitly pass --allow-insecure-plaintext-remote on a trusted private network",
            remote_peer.map(|addr| format!(" (peer {addr})")).unwrap_or_default()
        ));
    }

    let listener = TcpListener::bind(listen).map_err(|e| format!("bind {listen}: {e}"))?;
    let applier = SqlApplier::open(&data_dir.join("db"))?;
    let mut transport_peers = peers.clone();
    transport_peers.insert(id, listen.to_string());
    #[cfg(not(feature = "tls"))]
    if tls.is_some() {
        return Err(
            "this build has no tls feature; rebuild vazi-consensus with --features tls".to_string(),
        );
    }
    let mut cfg = ClusterConfig::new(id, peer_ids, data_dir.join("raft"));
    cfg.peer_addrs = peers.clone();
    cfg.peer_addrs.insert(id, listen.to_string());
    cfg.auth_key = auth_key;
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
    // Transport + serve loop: pooled plaintext by default, pooled
    // mTLS with identity enforcement when the TLS trio is given.
    #[cfg(feature = "tls")]
    let (transport, tls_server_config): (
        Arc<dyn Transport>,
        Option<Arc<rustls::ServerConfig>>,
    ) = match &tls {
        Some((cert, key, identity_file)) => {
            let identity = TlsIdentity::load(cert, key)?;
            let identity_config = IdentityConfig::from_registry_file(identity_file.clone())?
                .with_own_fingerprint(identity.fingerprint());
            let tls_config =
                TlsTransportConfig::new(identity).with_registry(identity_config.shared_registry());
            let server_config = tls_config.server_config()?;
            cfg.identity = Some(identity_config);
            (
                TlsPooledTransport::new(transport_peers, tls_config)? as Arc<dyn Transport>,
                Some(server_config),
            )
        }
        None => (
            PooledTcpTransport::new(transport_peers, PoolConfig::default())? as Arc<dyn Transport>,
            None,
        ),
    };
    #[cfg(not(feature = "tls"))]
    let transport: Arc<dyn Transport> =
        PooledTcpTransport::new(transport_peers, PoolConfig::default())?;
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
    let shutdown = Arc::new(AtomicBool::new(false));
    #[cfg(feature = "tls")]
    match tls_server_config {
        Some(server_config) => serve_tls_until(
            listener,
            node,
            server_config,
            ServeConfig::default(),
            Duration::from_secs(5),
            shutdown,
        ),
        None => serve_pooled_until(listener, node, ServeConfig::default(), shutdown),
    }
    #[cfg(not(feature = "tls"))]
    serve_pooled_until(listener, node, ServeConfig::default(), shutdown);
    Ok(())
}

fn run_client(args: &[String]) -> Result<(), String> {
    let addr = arg_value(args, "--addr").unwrap_or_else(|| usage());
    if split_host_port(&addr).is_err() {
        usage();
    }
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
            if split_host_port(&member_addr).is_err() {
                return Err(format!(
                    "add-member address {member_addr:?} is not host:port"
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
    let tls = tls_args(args)?;
    if !addr_is_loopback(&addr)
        && auth_key.is_none()
        && tls.is_none()
        && !args
            .iter()
            .any(|a| a == "--allow-insecure-plaintext-remote")
    {
        return Err(format!(
            "refusing to talk to consensus node at {addr}: address is not loopback and neither a shared secret (VAZI_CONSENSUS_SECRET/--secret-file) nor mTLS (--tls-cert/--tls-key/--identity-file) is configured, so SQL and results would cross the network in plaintext and the node could not be authenticated. Configure a secret or mTLS, or explicitly pass --allow-insecure-plaintext-remote on a trusted private network"
        ));
    }
    let boot_id = vazi_crypto::random_bytes(8)
        .ok()
        .and_then(|bytes| bytes.try_into().ok())
        .map(u64::from_le_bytes)
        .filter(|id| *id != 0)
        .unwrap_or(1);
    let request = Envelope::request(auth_key.as_ref(), CLIENT_SENDER_ID, boot_id, 1, &rpc)?;
    #[cfg(not(feature = "tls"))]
    if tls.is_some() {
        return Err(
            "this build has no tls feature; rebuild vazi-consensus with --features tls".to_string(),
        );
    }
    let response_envelope = match &tls {
        #[cfg(feature = "tls")]
        Some((cert, key, identity_file)) => {
            // The client certificate must be registered as a
            // client in the nodes' identity registry; --node-id
            // names whose fingerprint to verify at --addr.
            let node_id: u64 = arg_value(args, "--node-id")
                .and_then(|v| v.parse().ok())
                .ok_or_else(|| {
                    "--node-id N (id of the node at --addr) is required with TLS".to_string()
                })?;
            let identity = TlsIdentity::load(cert, key)?;
            let registry = vazi_consensus::IdentityRegistry::load_from_file(identity_file)?;
            let tls_config = TlsTransportConfig::new(identity)
                .with_registry(Arc::new(std::sync::RwLock::new(registry)));
            let transport =
                TlsPooledTransport::new(HashMap::from([(node_id, addr.clone())]), tls_config)?;
            transport.send_with_timeout(node_id, request.clone(), io_timeout)?
        }
        _ => {
            let sock_addr = addr
                .to_socket_addrs()
                .map_err(|e| format!("resolve {addr}: {e}"))?
                .next()
                .ok_or_else(|| format!("resolve {addr}: no addresses"))?;
            send_tcp(sock_addr, &request, Duration::from_secs(2), io_timeout)?
        }
    };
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback_detection_never_trusts_hostnames() {
        assert!(addr_is_loopback("127.0.0.1:7701"));
        assert!(addr_is_loopback("[::1]:7701"));
        assert!(addr_is_loopback("localhost:7701"));
        assert!(!addr_is_loopback("0.0.0.0:7701"));
        assert!(!addr_is_loopback("192.168.1.5:7701"));
        assert!(!addr_is_loopback("node2.example:7701"));
        assert!(!addr_is_loopback("garbage"));
    }

    #[test]
    fn empty_secret_file_is_an_error_not_plaintext_fallback() {
        let path = std::env::temp_dir().join(format!(
            "vazi-consensus-empty-secret-{}",
            std::process::id()
        ));
        std::fs::write(&path, "\n").unwrap();
        let args = vec![
            "--secret-file".to_string(),
            path.to_string_lossy().into_owned(),
        ];
        assert!(load_auth_key(&args).is_err());
        let _ = std::fs::remove_file(&path);
    }
}
