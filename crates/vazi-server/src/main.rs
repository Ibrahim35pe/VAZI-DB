//! vazi-server binary: VZP/1 server in the foreground.
//! Usage: vazi-server [--config file] [--host H] [--port P]
//!        [--data-dir D] [--database NAME] [--allow-anonymous]
//! Environment VAZI_* overrides config file values; flags override both.
//! First admin: VAZI_ADMIN_USER / VAZI_ADMIN_PASSWORD (created only
//! when no users exist). Stop with SIGINT/SIGTERM (graceful).

use std::path::PathBuf;
use std::process::ExitCode;
use vazi_server::{serve_forever, ServerConfig};

fn main() -> ExitCode {
    vazi_core::apply_legacy_env_aliases();
    let args: Vec<String> = std::env::args().collect();
    match run(&args[1..]) {
        Ok(()) => ExitCode::SUCCESS,
        Err(msg) => {
            eprintln!("vazi-server: {msg}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: &[String]) -> Result<(), String> {
    let mut config = ServerConfig::default();
    let mut i = 0;
    // First pass: --config so file values load before env/flags.
    while i < args.len() {
        if args[i] == "--config" {
            let path = args.get(i + 1).ok_or("--config needs a value")?;
            config = ServerConfig::from_file(&PathBuf::from(path)).map_err(|e| e.to_string())?;
            i += 2;
        } else {
            i += 1;
        }
    }
    config.apply_env();
    let mut i = 0;
    while i < args.len() {
        let flag = args[i].as_str();
        let value = |i: usize| {
            args.get(i + 1)
                .cloned()
                .ok_or(format!("{flag} needs a value"))
        };
        match flag {
            "--config" => i += 2,
            "--host" => {
                config.host = value(i)?;
                i += 2;
            }
            "--port" => {
                config.port = value(i)?.parse().map_err(|_| "invalid --port")?;
                i += 2;
            }
            "--data-dir" => {
                config.data_dir = PathBuf::from(value(i)?);
                i += 2;
            }
            "--database" => {
                config.database = Some(value(i)?);
                i += 2;
            }
            "--allow-anonymous" => {
                config.allow_anonymous = true;
                i += 1;
            }
            "--allow-insecure-plaintext-remote" => {
                // Explicit unsafe override (see ServerConfig docs):
                // plaintext listeners on a non-loopback host.
                config.allow_insecure_plaintext_remote = true;
                i += 1;
            }
            "--http-port" => {
                config
                    .set("http_port", &value(i)?)
                    .map_err(|e| e.to_string())?;
                i += 2;
            }
            "--pg-port" => {
                config
                    .set("pg_port", &value(i)?)
                    .map_err(|e| e.to_string())?;
                i += 2;
            }
            "--consensus-id" => {
                config.consensus = true;
                config.consensus_id =
                    Some(value(i)?.parse().map_err(|_| "invalid --consensus-id")?);
                i += 2;
            }
            "--consensus-listen" => {
                config.consensus = true;
                config.consensus_listen = Some(value(i)?);
                i += 2;
            }
            "--consensus-peers" => {
                config.consensus = true;
                config.consensus_peers = Some(value(i)?);
                i += 2;
            }
            "--consensus-secret-file" => {
                config.consensus_secret_file = Some(PathBuf::from(value(i)?));
                i += 2;
            }
            "--consensus-tls-cert" => {
                config.consensus = true;
                config.consensus_tls_cert = Some(PathBuf::from(value(i)?));
                i += 2;
            }
            "--consensus-tls-key" => {
                config.consensus = true;
                config.consensus_tls_key = Some(PathBuf::from(value(i)?));
                i += 2;
            }
            "--consensus-identity-file" => {
                config.consensus = true;
                config.consensus_identity_file = Some(PathBuf::from(value(i)?));
                i += 2;
            }
            "--replication-port" => {
                config
                    .set("replication_port", &value(i)?)
                    .map_err(|e| e.to_string())?;
                i += 2;
            }
            "--replication-id" => {
                config.replication_id = Some(value(i)?);
                i += 2;
            }
            "--replication-primary" => {
                config.replication_primary = Some(value(i)?);
                i += 2;
            }
            "--replication-databases" => {
                config
                    .set("replication_databases", &value(i)?)
                    .map_err(|e| e.to_string())?;
                i += 2;
            }
            "--replication-secret-file" => {
                config.replication_secret_file = Some(PathBuf::from(value(i)?));
                i += 2;
            }
            "--replication-sync-policy" => {
                config.replication_sync_policy = value(i)?;
                i += 2;
            }
            "--replication-tls-require" => {
                config.replication_tls_require = true;
                i += 1;
            }
            "--replication-tls-ca" => {
                config.replication_tls_ca = Some(PathBuf::from(value(i)?));
                i += 2;
            }
            "--replication-tls-cert" => {
                config.replication_tls_cert = Some(PathBuf::from(value(i)?));
                i += 2;
            }
            "--replication-tls-key" => {
                config.replication_tls_key = Some(PathBuf::from(value(i)?));
                i += 2;
            }
            "--replication-log-retention-entries" => {
                config
                    .set("replication_log_retention_entries", &value(i)?)
                    .map_err(|e| e.to_string())?;
                i += 2;
            }
            "--replication-log-prune-margin-entries" => {
                config
                    .set("replication_log_prune_margin_entries", &value(i)?)
                    .map_err(|e| e.to_string())?;
                i += 2;
            }
            "--shard-members" => {
                config.shard_members = Some(value(i)?);
                i += 2;
            }
            "--shard-num-shards" => {
                config
                    .set("shard_num_shards", &value(i)?)
                    .map_err(|e| e.to_string())?;
                i += 2;
            }
            "--shard-replication-factor" => {
                config
                    .set("shard_replication_factor", &value(i)?)
                    .map_err(|e| e.to_string())?;
                i += 2;
            }
            "--shard-epoch" => {
                config
                    .set("shard_epoch", &value(i)?)
                    .map_err(|e| e.to_string())?;
                i += 2;
            }
            "--shard-tables" => {
                config.shard_tables = Some(value(i)?);
                i += 2;
            }
            "--shard-secret-file" => {
                config.shard_secret_file = Some(PathBuf::from(value(i)?));
                i += 2;
            }
            "--shard-allow-partial-scatter" => {
                config.shard_allow_partial_scatter = true;
                i += 1;
            }
            "--shard-tls-ca" => {
                config.shard_tls_ca = Some(PathBuf::from(value(i)?));
                i += 2;
            }
            "--shard-tls-cert" => {
                config.shard_tls_cert = Some(PathBuf::from(value(i)?));
                i += 2;
            }
            "--shard-tls-key" => {
                config.shard_tls_key = Some(PathBuf::from(value(i)?));
                i += 2;
            }
            "--shard-tls-server-name" => {
                config.shard_tls_server_name = Some(value(i)?);
                i += 2;
            }
            "--shard-coordinator-id" => {
                config.shard_coordinator_id = Some(value(i)?);
                i += 2;
            }
            "--shard-decision-log" => {
                config.shard_decision_log = Some(PathBuf::from(value(i)?));
                i += 2;
            }
            "--shard-node-id" => {
                config.shard_node_id = Some(value(i)?);
                i += 2;
            }
            "--shard-node-listen" => {
                config.shard_node_listen = Some(value(i)?);
                i += 2;
            }
            "--rate-limit" => {
                config.rate_limit_per_minute =
                    value(i)?.parse().map_err(|_| "invalid --rate-limit")?;
                i += 2;
            }
            "--help" | "-h" => {
                println!(
                    "vazi-server {}\nusage: vazi-server [--config file] [--host H] [--port P] [--http-port P|off] [--pg-port P|off] [--rate-limit N] [--data-dir D] [--database NAME] [--allow-anonymous] [--allow-insecure-plaintext-remote] [--consensus-id N --consensus-listen HOST:PORT --consensus-peers 1=HOST:PORT,2=HOST:PORT,... [--consensus-secret-file PATH] [--consensus-tls-cert PATH --consensus-tls-key PATH --consensus-identity-file PATH]] [--replication-port P --replication-id ID [--replication-primary HOST:PORT --replication-databases DB,...] [--replication-secret-file PATH] [--replication-sync-policy fail|block] [--replication-tls-require] [--replication-tls-ca PATH] [--replication-tls-cert PATH --replication-tls-key PATH] [--replication-log-retention-entries N] [--replication-log-prune-margin-entries N]] [--shard-members id=HOST:PORT,id=HOST:PORT --shard-num-shards N [--shard-replication-factor N] [--shard-epoch N] [--shard-tables table:key,table:key] [--shard-secret-file PATH] [--shard-allow-partial-scatter] [--shard-tls-ca PATH --shard-tls-cert PATH --shard-tls-key PATH [--shard-tls-server-name NAME]] [--shard-coordinator-id ID] [--shard-decision-log PATH]] [--shard-node-id ID --shard-node-listen HOST:PORT]\nenv: VAZI_HOST VAZI_PORT VAZI_HTTP_PORT VAZI_PG_PORT VAZI_RATE_LIMIT_PER_MINUTE VAZI_DATA_DIR VAZI_DATABASE VAZI_ADMIN_USER VAZI_ADMIN_PASSWORD VAZI_ALLOW_ANONYMOUS VAZI_ALLOW_INSECURE_PLAINTEXT_REMOTE VAZI_AUTH_MAX_CONCURRENT VAZI_AUTH_FAILURE_LIMIT_PER_MINUTE VAZI_CONSENSUS VAZI_CONSENSUS_ID VAZI_CONSENSUS_LISTEN VAZI_CONSENSUS_PEERS VAZI_CONSENSUS_SECRET VAZI_CONSENSUS_SECRET_FILE VAZI_CONSENSUS_TLS_CERT VAZI_CONSENSUS_TLS_KEY VAZI_CONSENSUS_IDENTITY_FILE VAZI_REPLICATION_PORT VAZI_REPLICATION_ID VAZI_REPLICATION_PRIMARY VAZI_REPLICATION_DATABASES VAZI_REPLICATION_SECRET VAZI_REPLICATION_SECRET_FILE VAZI_REPLICATION_SYNC_POLICY VAZI_REPLICATION_TLS_REQUIRE VAZI_REPLICATION_TLS_CA VAZI_REPLICATION_LOG_RETENTION_ENTRIES VAZI_REPLICATION_LOG_PRUNE_MARGIN_ENTRIES VAZI_SHARD_MEMBERS VAZI_SHARD_NUM_SHARDS VAZI_SHARD_REPLICATION_FACTOR VAZI_SHARD_EPOCH VAZI_SHARD_TABLES VAZI_SHARD_SECRET VAZI_SHARD_SECRET_FILE VAZI_SHARD_TLS_CA VAZI_SHARD_TLS_CERT VAZI_SHARD_TLS_KEY VAZI_SHARD_TLS_SERVER_NAME VAZI_SHARD_COORDINATOR_ID VAZI_SHARD_DECISION_LOG VAZI_SHARD_NODE_ID VAZI_SHARD_NODE_LISTEN",
                    env!("CARGO_PKG_VERSION")
                );
                return Ok(());
            }
            "--version" | "-V" => {
                println!("vazi-server {}", env!("CARGO_PKG_VERSION"));
                return Ok(());
            }
            other => return Err(format!("unknown flag {other}; try --help")),
        }
    }
    serve_forever(config).map_err(|e| e.to_string())
}
