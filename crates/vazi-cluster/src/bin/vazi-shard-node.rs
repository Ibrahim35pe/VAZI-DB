//! Standalone shard-node process (phase 3, WP-6): one [`Node`]
//! (own directory, WAL-durable) served over TCP RPC, so shard
//! owners are independent processes with network addresses, not
//! objects inside the coordinator.
//!
//! Usage:
//!   vazi-shard-node --id <node-id> --dir <data-dir> [--addr host:port]
//!                   [--tls-ca <ca.pem> --tls-cert <cert.pem> --tls-key <key.pem>]
//!                   [--allow-insecure-plaintext-remote]
//!
//! `--addr` defaults to `127.0.0.1:0` (free loopback port). The
//! bound address is printed as `READY <addr>` on stdout once
//! serving. The optional shared secret comes from the
//! `VAZI_SHARD_SECRET` environment variable (never argv, so it does
//! not leak into process listings). A non-loopback `--addr`
//! without a secret refuses to start (open plaintext RPC) unless
//! `--allow-insecure-plaintext-remote` is given explicitly.
//!
//! mTLS (all-or-none): `--tls-ca/--tls-cert/--tls-key`, or the
//! `VAZI_CLUSTER_TLS_CA/CERT/KEY` environment variables when no
//! flags are given. Partial configuration refuses to start (never
//! a silent plaintext fallback); with mTLS the node requires a
//! coordinator client certificate chaining to the CA, a
//! non-loopback bind needs no secret/override, and a configured
//! secret stays as an additional gate. Runs until killed; data
//! and the persisted epoch fence survive restart on the same
//! `--dir`.

use std::io::Write;
use std::path::PathBuf;
use vazi_cluster::{ClusterTlsConfig, Node, ShardNodeServer, ShardNodeServerOptions};

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut id: Option<String> = None;
    let mut dir: Option<PathBuf> = None;
    let mut addr = "127.0.0.1:0".to_string();
    let mut allow_insecure_plaintext_remote = false;
    let mut tls_ca: Option<PathBuf> = None;
    let mut tls_cert: Option<PathBuf> = None;
    let mut tls_key: Option<PathBuf> = None;
    let mut i = 0;
    while i < args.len() {
        if args[i] == "--allow-insecure-plaintext-remote" {
            allow_insecure_plaintext_remote = true;
            i += 1;
            continue;
        }
        let value = args.get(i + 1).cloned();
        match args[i].as_str() {
            "--id" => id = value,
            "--dir" => dir = value.map(PathBuf::from),
            "--addr" => {
                if let Some(v) = value {
                    addr = v;
                }
            }
            "--tls-ca" => tls_ca = value.map(PathBuf::from),
            "--tls-cert" => tls_cert = value.map(PathBuf::from),
            "--tls-key" => tls_key = value.map(PathBuf::from),
            other => {
                eprintln!("unknown argument {other:?}");
                std::process::exit(2);
            }
        }
        i += 2;
    }
    let (Some(id), Some(dir)) = (id, dir) else {
        eprintln!(
            "usage: vazi-shard-node --id <node-id> --dir <data-dir> [--addr host:port] [--tls-ca <ca.pem> --tls-cert <cert.pem> --tls-key <key.pem>] [--allow-insecure-plaintext-remote]"
        );
        std::process::exit(2);
    };
    let node = match Node::open(id.clone(), &dir) {
        Ok(node) => node,
        Err(e) => {
            eprintln!("shard node {id} cannot open {}: {e}", dir.display());
            std::process::exit(1);
        }
    };
    // mTLS: flags win; environment only when no TLS flag was
    // given. All-or-none either way — partial config is a clear
    // startup error, never plaintext.
    let tls = if tls_ca.is_some() || tls_cert.is_some() || tls_key.is_some() {
        ClusterTlsConfig::from_parts(tls_ca, tls_cert, tls_key, None)
    } else {
        ClusterTlsConfig::from_env()
    };
    let tls = match tls {
        Ok(tls) => tls,
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(2);
        }
    };
    let options = ShardNodeServerOptions {
        secret: std::env::var("VAZI_SHARD_SECRET")
            .ok()
            .filter(|s| !s.is_empty()),
        allow_insecure_plaintext_remote,
        tls,
        ..ShardNodeServerOptions::default()
    };
    let server = match ShardNodeServer::start(node, &addr, options) {
        Ok(server) => server,
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(1);
        }
    };
    println!("READY {}", server.addr());
    std::io::stdout().flush().ok();
    // Serve until killed. The accept loop runs on its own thread.
    loop {
        std::thread::sleep(std::time::Duration::from_secs(3600));
    }
}
