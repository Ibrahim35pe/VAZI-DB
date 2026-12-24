//! VAZI server: VZP/1 over TCP (Phase 8) + HTTP REST / WebSocket
//! change feed / PostgreSQL-wire frontend (Phase 9), thread per
//! connection. HTTP/1.1, RFC 6455 WebSocket and the PG frontend are
//! own implementations in `http`, `ws`, `pg`. Each connection/session
//! gets its own pinned schema revision + lease + transaction state via
//! the Phase-6 session API.
//!
//! Phase B: TLS via rustls (ring) for all listeners when configured
//! (`tls_cert`/`tls_key` or `tls_self_signed`; see `tls` module),
//! Argon2id password hashing, optional encryption at rest.
//!
//! Secure transport defaults: plaintext listeners may bind
//! **loopback only**. Binding a non-loopback host (including
//! `0.0.0.0`/`::` and hostnames, which are never trusted to resolve
//! to loopback) without TLS configured refuses to start, because
//! passwords (VZP/PG cleartext, HTTP Basic) and data would cross
//! the network unencrypted. The only escape hatch is the explicit,
//! loudly-logged `allow_insecure_plaintext_remote` policy key
//! (config/env/CLI), intended for a trusted private network or a
//! TLS-terminating proxy in front. With TLS configured on a
//! non-loopback host, PG-wire plaintext startup is refused too
//! (no downgrade); on loopback, existing plaintext behaviour is
//! unchanged. `tls_require` additionally refuses plaintext even on
//! loopback. Pre-auth Argon2 work is bounded (see `auth` module).

pub mod auth;
pub mod backup;
pub mod blob;
pub(crate) mod codec;
pub(crate) mod consensus;
pub mod http;
pub mod json;
pub mod multidb;
pub mod pg;
pub mod replication;
pub mod shard_router;
pub(crate) mod shard_wiring;
pub mod static_files;
pub mod tls;
pub mod tokens;
pub mod ws;

use auth::AuthStore;
use std::collections::HashMap;
use std::io::Write as _;
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tls::ConnStream;
use vazi_core::{
    ErrorCode, Result, RevisionId, VaziError, DEFAULT_MAX_RECORD_BYTES, HARD_MAX_RECORD_BYTES,
};
use vazi_protocol::msg;
use vazi_protocol::{
    count_parameters, protocol_error, read_frame, write_frame, AuthOk, ErrorMessage, Hello,
    HelloOk, Reader, Role, Writer, DEFAULT_MAX_FRAME, HARD_MAX_FRAME, MAX_SUPPORTED_VERSION,
    MIN_SUPPORTED_VERSION,
};
use vazi_sql::{parse_all, ConnectOptions, QueryResult, Session, Statement, VaziDb};
use vazi_types::Value;

pub const SERVER_NAME: &str = "vazi-server";
pub const ROW_BATCH_SIZE: usize = 128;
/// ROW_BATCH frames flush at this many payload bytes as well as at
/// [`ROW_BATCH_SIZE`] rows, so a batch of media rows cannot build a
/// frame far beyond `max_frame` (a single row larger than this is
/// sent alone).
pub const ROW_BATCH_MAX_BYTES: usize = 8 * 1024 * 1024;
/// Default HTTP body / WebSocket message cap: 192 MiB, enough for a
/// 128 MiB `BINARY` media value base64-encoded in JSON (~171 MiB).
/// Lower it (`max_request_bytes`) on untrusted networks.
pub const DEFAULT_MAX_REQUEST_BYTES: usize = 192 * 1024 * 1024;
/// Ceiling for `max_request_bytes`: base64 of a hard-cap 1 GiB
/// record plus JSON framing.
pub const HARD_MAX_REQUEST_BYTES: usize = 1536 * 1024 * 1024;
/// Default per-connection read/idle timeout (seconds): bounds TLS
/// handshake, HTTP header/body drip, and idle VZP/HTTP/PG/WebSocket
/// connections so slow-loris peers cannot hold connection slots
/// forever. `read_timeout_secs = 0` in config/env explicitly
/// disables the idle bound (the TLS handshake keeps a 30s cap).
/// Long-lived idle clients (VZP heartbeat PING, WebSocket
/// subscriptions — kept alive by server ping frames, PG LISTEN)
/// either heartbeat or should raise this value.
pub const DEFAULT_READ_TIMEOUT_SECS: u64 = 60;

#[derive(Clone)]
pub struct ServerConfig {
    pub host: String,
    pub port: u16,
    pub data_dir: PathBuf,
    /// Logical database name; None = data-dir basename.
    pub database: Option<String>,
    pub max_frame: usize,
    /// Media-storage record-size write cap (bytes). Default 256 MiB,
    /// hard cap 1 GiB; config `max_record_bytes` /
    /// `VAZI_MAX_RECORD_BYTES`. See docs/MEDIA_STORAGE.md.
    pub max_record_bytes: usize,
    pub max_connections: usize,
    /// Dev only: skip AUTH, sessions get the admin role. Default false.
    pub allow_anonymous: bool,
    /// Explicit unsafe override: allow plaintext (unencrypted)
    /// listeners on a non-loopback host. Default false = refuse to
    /// start. Only for trusted private networks / behind a
    /// TLS-terminating proxy; startup logs a SECURITY WARNING.
    /// Config `allow_insecure_plaintext_remote`, env
    /// `VAZI_ALLOW_INSECURE_PLAINTEXT_REMOTE`, CLI
    /// `--allow-insecure-plaintext-remote`.
    pub allow_insecure_plaintext_remote: bool,
    /// Max concurrent Argon2 operations (verify/dummy/rehash/create).
    /// Default 4 (~76 MiB at OWASP parameters). Config
    /// `auth_max_concurrent` / env `VAZI_AUTH_MAX_CONCURRENT`.
    pub auth_max_concurrent: usize,
    /// Failed password attempts per (user, source IP) per minute
    /// before further attempts are refused pre-hash (per-source and
    /// per-user caps are 3x). Default 10; 0 disables (warned at
    /// startup). Config `auth_failure_limit_per_minute` / env
    /// `VAZI_AUTH_FAILURE_LIMIT_PER_MINUTE`.
    pub auth_failure_limit_per_minute: u32,
    pub lease_ttl_millis: Option<u64>,
    pub pbkdf2_iterations: u32,
    /// Per-connection read/idle timeout; default
    /// [`DEFAULT_READ_TIMEOUT_SECS`], 0 = explicitly disabled.
    pub read_timeout_secs: u64,
    /// Bootstrap admin (created only if the auth store is empty).
    /// Prefer env VAZI_ADMIN_PASSWORD; never hardcode in a repo.
    /// Phase 9 HTTP REST + WebSocket port. None = disabled,
    /// Some(0) = ephemeral (tests). Default 7655.
    pub http_port: Option<u16>,
    /// Phase 9 PostgreSQL-wire frontend port. None = disabled
    /// (default; opt-in), Some(0) = ephemeral.
    pub pg_port: Option<u16>,
    /// Phase 9 per-identity (token/user/IP) HTTP request budget per
    /// minute; 0 = unlimited. Default 600.
    pub rate_limit_per_minute: u32,
    /// Phase 9 max HTTP request body / WebSocket message bytes.
    pub max_request_bytes: usize,
    /// Phase 9 REST transaction idle lifetime in seconds.
    pub rest_txn_ttl_secs: u64,
    /// Phase B TLS: PEM certificate chain path (with tls_key).
    pub tls_cert: Option<PathBuf>,
    /// Phase B TLS: PEM private key path (with tls_cert).
    pub tls_key: Option<PathBuf>,
    /// Phase B TLS: generate/reuse a self-signed dev certificate in
    /// <data_dir>/tls/ (clients must pin it; no insecure mode).
    pub tls_self_signed: bool,
    /// Phase B: refuse to start unless TLS is configured.
    pub tls_require: bool,
    /// mTLS: PEM CA bundle client certificates must chain to
    /// (config `tls_client_ca` / env `VAZI_TLS_CLIENT_CA`). Requires
    /// server TLS (tls_cert/tls_key or tls_self_signed).
    pub tls_client_ca: Option<PathBuf>,
    /// mTLS: reject connections without a valid client certificate
    /// at handshake time (config `tls_require_client_cert` / env
    /// `VAZI_TLS_REQUIRE_CLIENT_CERT`). Requires `tls_client_ca`.
    /// When false but a client CA is set, certificate-less clients
    /// may still connect; presented certificates are verified and
    /// recorded.
    pub tls_require_client_cert: bool,
    /// mTLS revocation: PEM bundle of X.509 CRLs (`-----BEGIN X509
    /// CRL-----`) issued by the `tls_client_ca` CA(s). When set,
    /// client certificates listed on a CRL are rejected at
    /// handshake time (rustls/webpki revocation checking, unknown
    /// or expired-CRL status fails closed). Requires
    /// `tls_client_ca`. Config `tls_client_crl` / env
    /// `VAZI_TLS_CLIENT_CRL`. Loaded once at startup: rotating a
    /// CRL means restarting (or reloading) the server. There is
    /// no OCSP checking.
    pub tls_client_crl: Option<PathBuf>,
    /// Continuous WAL archiving: directory receiving consistent
    /// whole-segment WAL snapshots (`wal-<first>-<last>.log` +
    /// `.sha256`, same format as `vazi backup archive-wal`) for
    /// PITR (config `wal_archive_dir` / env `VAZI_WAL_ARCHIVE_DIR`).
    /// None = disabled.
    pub wal_archive_dir: Option<PathBuf>,
    /// Seconds between WAL archive snapshots (config
    /// `wal_archive_interval_secs` / env
    /// `VAZI_WAL_ARCHIVE_INTERVAL_SECS`). Default 60.
    pub wal_archive_interval_secs: u64,
    /// Phase B Argon2id password-hashing parameters.
    pub argon2_m_kib: u32,
    pub argon2_t_cost: u32,
    pub argon2_p_lanes: u32,
    /// Phase B encryption-at-rest passphrase (env only, never config
    /// file). None = plaintext storage (documented default), unless
    /// VAZI_ENCRYPTION_KEY_HEX is set.
    pub encryption_passphrase: Option<String>,
    pub admin_username: String,
    pub admin_password: Option<String>,
    /// Consensus (Raft HA) mode: writes on every frontend route
    /// through `vazi-consensus` instead of executing locally.
    /// Layout changes in this mode: the database lives in
    /// `<data_dir>/db` and Raft state in `<data_dir>/raft`
    /// (auth/tokens/blobs stay in `<data_dir>`). See
    /// docs/CONSENSUS_HA.md. Default off; non-consensus behaviour
    /// is unchanged.
    pub consensus: bool,
    /// This node's Raft id (nonzero, unique in the cluster).
    pub consensus_id: Option<u64>,
    /// Raft listen address `host:port` (IP literal).
    pub consensus_listen: Option<String>,
    /// Bootstrap members `1=host:port,2=host:port,...`. Includes
    /// this node for a fresh cluster; excludes it when joining an
    /// existing cluster as a learner (then `add-member` via the
    /// consensus client commits it into the config).
    pub consensus_peers: Option<String>,
    /// File holding the shared cluster secret (alternative to
    /// env `VAZI_CONSENSUS_SECRET`; never in the config file
    /// itself). Without a secret the consensus wire is plaintext.
    pub consensus_secret_file: Option<PathBuf>,
    /// Propose/read-barrier timeout in seconds. Default 10.
    pub consensus_timeout_secs: u64,
    /// Applied entries between automatic snapshots (0 = off).
    pub consensus_snapshot_threshold: u64,
    /// Snapshots retained per node. Default 3.
    pub consensus_snapshot_retention: usize,
    /// fsync Raft log/state before acknowledging. Default true;
    /// false voids the durability guarantee on power loss.
    pub consensus_sync: bool,
    pub consensus_election_timeout_min_ms: u64,
    pub consensus_election_timeout_max_ms: u64,
    pub consensus_heartbeat_ms: u64,
    /// Consensus mTLS + per-node identity (Phase 3 WP-9): this
    /// node's certificate/key (PEM) and the identity registry
    /// file binding node ids (and direct clients) to certificate
    /// SHA-256 fingerprints. All three or none; partial
    /// configuration refuses to start. With all three, the Raft
    /// channel is pooled mTLS, every envelope's sender must match
    /// its registered fingerprint, and the shared secret becomes
    /// optional defence-in-depth instead of the only credential.
    pub consensus_tls_cert: Option<PathBuf>,
    pub consensus_tls_key: Option<PathBuf>,
    pub consensus_identity_file: Option<PathBuf>,
    /// Leader-follower replication (see `replication` module and
    /// docs/DISTRIBUTED_REPLICATION.md). Mutually exclusive with
    /// consensus mode. Primary: `replication_port` (Some(0) =
    /// ephemeral) + `replication_id`. Standby:
    /// `replication_primary` (host:port) + `replication_id` +
    /// `replication_databases` + credential (env
    /// VAZI_REPLICATION_SECRET / `replication_secret_file`, or a
    /// client certificate pinned by fingerprint on the primary).
    pub replication_port: Option<u16>,
    pub replication_id: Option<String>,
    pub replication_primary: Option<String>,
    pub replication_databases: Vec<String>,
    pub replication_secret_file: Option<PathBuf>,
    /// Synchronous-standby ack timeout (ms). Default 5000.
    pub replication_sync_timeout_ms: u64,
    /// "fail" (default: sync write errors when a sync standby is
    /// down/paused past the timeout) or "block" (wait for the
    /// sync ack indefinitely).
    pub replication_sync_policy: String,
    /// Refuse plaintext replication transport.
    pub replication_tls_require: bool,
    /// Standby side: CA bundle verifying the primary certificate.
    pub replication_tls_ca: Option<PathBuf>,
    /// Standby side: client certificate/key for mTLS.
    pub replication_tls_cert: Option<PathBuf>,
    pub replication_tls_key: Option<PathBuf>,
    /// Standby side: TLS server name to verify (default localhost).
    pub replication_tls_server_name: Option<String>,
    /// Standby side: PEM bundle of X.509 CRLs for the
    /// `replication_tls_ca` CA(s); a primary certificate listed
    /// on a CRL is rejected (unknown/expired status fails
    /// closed). Requires `replication_tls_ca`. Config
    /// `replication_tls_crl` / env `VAZI_REPLICATION_TLS_CRL`.
    /// Loaded once at startup; no OCSP.
    pub replication_tls_crl: Option<PathBuf>,
    /// Replication log pruning bounds (Phase 3 WP-5/WP-9):
    /// entries kept behind the slowest confirmed standby LSN,
    /// plus an extra safety margin. Env
    /// `VAZI_REPLICATION_LOG_RETENTION_ENTRIES` /
    /// `VAZI_REPLICATION_LOG_PRUNE_MARGIN_ENTRIES` still override.
    pub replication_log_retention_entries: u64,
    pub replication_log_prune_margin_entries: u64,
    /// SQL shard routing, coordinator side (see `shard_wiring`
    /// and docs/SHARDING_MULTI_DB_POOLING.md). Setting
    /// `shard_members` (`id=host:port,...`, the shard-node SQL
    /// endpoints) enables routing of statements on declared
    /// sharded tables through `shard_router` on every frontend
    /// (VZP/HTTP/PG); unset = local execution exactly as before.
    /// Mutually exclusive with consensus and replication modes.
    pub shard_members: Option<String>,
    /// Fixed shard count for the cluster's lifetime. Required
    /// (> 0) when `shard_members` is set; every coordinator must
    /// agree on it.
    pub shard_num_shards: u32,
    /// Owners per shard (synchronous replicas). Default 1.
    pub shard_replication_factor: usize,
    /// Shard-map epoch stamped on every routed statement. Raise
    /// it (on every coordinator) when membership changes so
    /// stale coordinators are fenced out by the nodes. Default 1.
    pub shard_epoch: u64,
    /// Consistent-hash ring points per member. Default 128.
    pub shard_virtual_nodes: usize,
    /// Declared sharded tables: `table:shard_key_column,...`.
    /// Client CREATE TABLE for a declared table broadcasts to
    /// every member; undeclared tables stay local.
    pub shard_tables: Option<String>,
    /// Shared shard secret (env `VAZI_SHARD_SECRET` only, never
    /// the config file). A gate on a trusted network, not
    /// encryption; with shard mTLS configured it is an
    /// additional gate on top.
    pub shard_secret: Option<String>,
    /// Shard-channel mTLS (coordinator and node side): CA bundle
    /// both sides verify against, this process's certificate and
    /// key (node: its server certificate; coordinator: its client
    /// certificate). All three or none. With them set, the
    /// coordinator verifies node certificates and the node
    /// requires a client certificate chaining to the CA, so the
    /// shard channel is encrypted and mutually authenticated and
    /// may cross untrusted networks.
    pub shard_tls_ca: Option<PathBuf>,
    pub shard_tls_cert: Option<PathBuf>,
    pub shard_tls_key: Option<PathBuf>,
    /// Coordinator side: server name node certificates are
    /// verified against (default: each member's host).
    pub shard_tls_server_name: Option<String>,
    /// File holding the shared shard secret (alternative to
    /// env `VAZI_SHARD_SECRET`).
    pub shard_secret_file: Option<PathBuf>,
    /// Per-RPC timeout to shard nodes (ms). Default 5000.
    pub shard_rpc_timeout_ms: u64,
    /// Row cap for scatter-gather without LIMIT; exceeding it is
    /// an explicit error. Default 10000.
    pub shard_max_scatter_rows: usize,
    /// Return partial scatter results (with a warning) instead
    /// of erroring when a shard has no reachable owner.
    /// Default false.
    pub shard_allow_partial_scatter: bool,
    /// Shard node side: serve this server's primary database as
    /// a shard-node SQL endpoint under this node id. Requires
    /// `shard_node_listen`. Can coexist with coordinator routing
    /// in the same process.
    /// Coordinator identity for cross-shard two-phase commit
    /// global ids. Must be unique per coordinator. Default:
    /// derived from the data directory path.
    pub shard_coordinator_id: Option<String>,
    /// Coordinator 2PC decision log path. Default:
    /// `<data_dir>/shard-2pc-decisions.log`.
    pub shard_decision_log: Option<PathBuf>,
    pub shard_node_id: Option<String>,
    /// Shard node listen address `host:port` (port 0 =
    /// ephemeral). Requires `shard_node_id`.
    pub shard_node_listen: Option<String>,
}

/// Manual `Debug`: the derived impl would print the plaintext
/// secrets this struct carries (`admin_password`,
/// `encryption_passphrase`, `shard_secret`) into any log line or
/// panic message that formats a config. Secrets render as
/// `<redacted>` / `None`; the rest is a non-exhaustive summary.
impl std::fmt::Debug for ServerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let redacted = |present: bool| if present { Some("<redacted>") } else { None };
        f.debug_struct("ServerConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("data_dir", &self.data_dir)
            .field("database", &self.database)
            .field("allow_anonymous", &self.allow_anonymous)
            .field(
                "allow_insecure_plaintext_remote",
                &self.allow_insecure_plaintext_remote,
            )
            .field("http_port", &self.http_port)
            .field("pg_port", &self.pg_port)
            .field("tls_configured", &self.tls_configured())
            .field("tls_require_client_cert", &self.tls_require_client_cert)
            .field("consensus", &self.consensus)
            .field("replication_port", &self.replication_port)
            .field("admin_username", &self.admin_username)
            .field("admin_password", &redacted(self.admin_password.is_some()))
            .field(
                "encryption_passphrase",
                &redacted(self.encryption_passphrase.is_some()),
            )
            .field("shard_secret", &redacted(self.shard_secret.is_some()))
            .finish_non_exhaustive()
    }
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 7654,
            data_dir: PathBuf::from("vazi-data"),
            database: None,
            max_frame: DEFAULT_MAX_FRAME,
            max_record_bytes: DEFAULT_MAX_RECORD_BYTES,
            max_connections: 128,
            allow_anonymous: false,
            allow_insecure_plaintext_remote: false,
            auth_max_concurrent: auth::DEFAULT_AUTH_MAX_CONCURRENT,
            auth_failure_limit_per_minute: auth::DEFAULT_AUTH_FAILURE_LIMIT_PER_MINUTE,
            lease_ttl_millis: None,
            pbkdf2_iterations: auth::DEFAULT_ITERATIONS,
            read_timeout_secs: DEFAULT_READ_TIMEOUT_SECS,
            http_port: Some(7655),
            pg_port: None,
            rate_limit_per_minute: 600,
            max_request_bytes: DEFAULT_MAX_REQUEST_BYTES,
            rest_txn_ttl_secs: 300,
            tls_cert: None,
            tls_key: None,
            tls_self_signed: false,
            tls_require: false,
            tls_client_ca: None,
            tls_require_client_cert: false,
            tls_client_crl: None,
            wal_archive_dir: None,
            wal_archive_interval_secs: 60,
            argon2_m_kib: vazi_crypto::Argon2Params::default().m_kib,
            argon2_t_cost: vazi_crypto::Argon2Params::default().t_cost,
            argon2_p_lanes: vazi_crypto::Argon2Params::default().p_lanes,
            encryption_passphrase: None,
            admin_username: "admin".to_string(),
            admin_password: None,
            consensus: false,
            consensus_id: None,
            consensus_listen: None,
            consensus_peers: None,
            consensus_secret_file: None,
            consensus_timeout_secs: 10,
            consensus_snapshot_threshold: 1024,
            consensus_snapshot_retention: 3,
            consensus_sync: true,
            consensus_election_timeout_min_ms: 1500,
            consensus_election_timeout_max_ms: 3000,
            consensus_heartbeat_ms: 200,
            consensus_tls_cert: None,
            consensus_tls_key: None,
            consensus_identity_file: None,
            replication_port: None,
            replication_id: None,
            replication_primary: None,
            replication_databases: Vec::new(),
            replication_secret_file: None,
            replication_sync_timeout_ms: 5000,
            replication_sync_policy: "fail".to_string(),
            replication_tls_require: false,
            replication_tls_ca: None,
            replication_tls_cert: None,
            replication_tls_key: None,
            replication_tls_server_name: None,
            replication_tls_crl: None,
            replication_log_retention_entries: 1024,
            replication_log_prune_margin_entries: 0,
            shard_members: None,
            shard_num_shards: 0,
            shard_replication_factor: 1,
            shard_epoch: 1,
            shard_virtual_nodes: 128,
            shard_tables: None,
            shard_secret: None,
            shard_tls_ca: None,
            shard_tls_cert: None,
            shard_tls_key: None,
            shard_tls_server_name: None,
            shard_secret_file: None,
            shard_rpc_timeout_ms: 5000,
            shard_max_scatter_rows: 10_000,
            shard_allow_partial_scatter: false,
            shard_coordinator_id: None,
            shard_decision_log: None,
            shard_node_id: None,
            shard_node_listen: None,
        }
    }
}

impl ServerConfig {
    /// TOML-ish config: `key = value` lines, `#` comments, optional
    /// `[section]` headers (ignored). Values: strings (quoted or bare),
    /// integers, booleans. Unknown keys are an error (typos must not
    /// silently change security posture).
    pub fn from_file(path: &Path) -> Result<ServerConfig> {
        let text = std::fs::read_to_string(path).map_err(|e| {
            VaziError::new(
                ErrorCode::Io,
                format!("cannot read config {}: {e}", path.display()),
            )
        })?;
        let mut config = ServerConfig::default();
        for (lineno, raw) in text.lines().enumerate() {
            let line = raw.trim();
            if line.is_empty() || line.starts_with('#') || line.starts_with('[') {
                continue;
            }
            let (key, value) = line.split_once('=').ok_or_else(|| {
                VaziError::invalid(format!(
                    "config line {} is not key = value: {raw:?}",
                    lineno + 1
                ))
            })?;
            config.set(key.trim(), value.trim().trim_matches('"'))?;
        }
        Ok(config)
    }

    pub fn set(&mut self, key: &str, value: &str) -> Result<()> {
        let bad = |what: &str| VaziError::invalid(format!("invalid {what} value {value:?}"));
        match key {
            "host" => self.host = value.to_string(),
            "port" => self.port = value.parse().map_err(|_| bad("port"))?,
            "data_dir" => self.data_dir = PathBuf::from(value),
            "database" => self.database = Some(value.to_string()),
            "max_frame" => self.max_frame = value.parse().map_err(|_| bad("max_frame"))?,
            "max_record_bytes" => {
                self.max_record_bytes = value.parse().map_err(|_| bad("max_record_bytes"))?
            }
            "max_connections" => {
                self.max_connections = value.parse().map_err(|_| bad("max_connections"))?
            }
            "allow_anonymous" => {
                self.allow_anonymous = parse_bool(value).ok_or_else(|| bad("allow_anonymous"))?
            }
            "allow_insecure_plaintext_remote" => {
                self.allow_insecure_plaintext_remote =
                    parse_bool(value).ok_or_else(|| bad("allow_insecure_plaintext_remote"))?
            }
            "auth_max_concurrent" => {
                self.auth_max_concurrent =
                    value.parse().map_err(|_| bad("auth_max_concurrent"))?
            }
            "auth_failure_limit_per_minute" => {
                self.auth_failure_limit_per_minute =
                    value.parse().map_err(|_| bad("auth_failure_limit_per_minute"))?
            }
            "lease_ttl_millis" => {
                self.lease_ttl_millis = Some(value.parse().map_err(|_| bad("lease_ttl_millis"))?)
            }
            "pbkdf2_iterations" => {
                self.pbkdf2_iterations = value.parse().map_err(|_| bad("pbkdf2_iterations"))?
            }
            "read_timeout_secs" => {
                self.read_timeout_secs = value.parse().map_err(|_| bad("read_timeout_secs"))?
            }
            "http_port" => {
                self.http_port = parse_optional_port(value).ok_or_else(|| bad("http_port"))?
            }
            "pg_port" => self.pg_port = parse_optional_port(value).ok_or_else(|| bad("pg_port"))?,
            "rate_limit_per_minute" => {
                self.rate_limit_per_minute =
                    value.parse().map_err(|_| bad("rate_limit_per_minute"))?
            }
            "max_request_bytes" => {
                self.max_request_bytes = value.parse().map_err(|_| bad("max_request_bytes"))?
            }
            "rest_txn_ttl_secs" => {
                self.rest_txn_ttl_secs = value.parse().map_err(|_| bad("rest_txn_ttl_secs"))?
            }
            "tls_cert" => self.tls_cert = Some(PathBuf::from(value)),
            "tls_key" => self.tls_key = Some(PathBuf::from(value)),
            "tls_self_signed" => {
                self.tls_self_signed = parse_bool(value).ok_or_else(|| bad("tls_self_signed"))?
            }
            "tls_require" => {
                self.tls_require = parse_bool(value).ok_or_else(|| bad("tls_require"))?
            }
            "tls_client_ca" => self.tls_client_ca = Some(PathBuf::from(value)),
            "tls_require_client_cert" => {
                self.tls_require_client_cert =
                    parse_bool(value).ok_or_else(|| bad("tls_require_client_cert"))?
            }
            "tls_client_crl" => self.tls_client_crl = Some(PathBuf::from(value)),
            "wal_archive_dir" => self.wal_archive_dir = Some(PathBuf::from(value)),
            "wal_archive_interval_secs" => {
                self.wal_archive_interval_secs =
                    value.parse().map_err(|_| bad("wal_archive_interval_secs"))?
            }
            "argon2_m_kib" => {
                self.argon2_m_kib = value.parse().map_err(|_| bad("argon2_m_kib"))?
            }
            "argon2_t_cost" => {
                self.argon2_t_cost = value.parse().map_err(|_| bad("argon2_t_cost"))?
            }
            "argon2_p_lanes" => {
                self.argon2_p_lanes = value.parse().map_err(|_| bad("argon2_p_lanes"))?
            }
            "encryption_passphrase" => {
                return Err(VaziError::invalid(
                    "encryption_passphrase must come from VAZI_ENCRYPTION_PASSPHRASE, not the config file",
                ))
            }
            "consensus" => self.consensus = parse_bool(value).ok_or_else(|| bad("consensus"))?,
            "consensus_id" => {
                self.consensus_id = Some(value.parse().map_err(|_| bad("consensus_id"))?)
            }
            "consensus_listen" => self.consensus_listen = Some(value.to_string()),
            "consensus_peers" => self.consensus_peers = Some(value.to_string()),
            "consensus_secret_file" => {
                self.consensus_secret_file = Some(PathBuf::from(value))
            }
            "consensus_secret" => {
                return Err(VaziError::invalid(
                    "consensus_secret must come from VAZI_CONSENSUS_SECRET or consensus_secret_file, not the config file",
                ))
            }
            "consensus_timeout_secs" => {
                self.consensus_timeout_secs =
                    value.parse().map_err(|_| bad("consensus_timeout_secs"))?
            }
            "consensus_snapshot_threshold" => {
                self.consensus_snapshot_threshold =
                    value.parse().map_err(|_| bad("consensus_snapshot_threshold"))?
            }
            "consensus_snapshot_retention" => {
                self.consensus_snapshot_retention =
                    value.parse().map_err(|_| bad("consensus_snapshot_retention"))?
            }
            "consensus_sync" => {
                self.consensus_sync = parse_bool(value).ok_or_else(|| bad("consensus_sync"))?
            }
            "consensus_election_timeout_min_ms" => {
                self.consensus_election_timeout_min_ms = value
                    .parse()
                    .map_err(|_| bad("consensus_election_timeout_min_ms"))?
            }
            "consensus_election_timeout_max_ms" => {
                self.consensus_election_timeout_max_ms = value
                    .parse()
                    .map_err(|_| bad("consensus_election_timeout_max_ms"))?
            }
            "consensus_heartbeat_ms" => {
                self.consensus_heartbeat_ms =
                    value.parse().map_err(|_| bad("consensus_heartbeat_ms"))?
            }
            "consensus_tls_cert" => self.consensus_tls_cert = Some(PathBuf::from(value)),
            "consensus_tls_key" => self.consensus_tls_key = Some(PathBuf::from(value)),
            "consensus_identity_file" => {
                self.consensus_identity_file = Some(PathBuf::from(value))
            }
            "replication_port" => {
                self.replication_port =
                    parse_optional_port(value).ok_or_else(|| bad("replication_port"))?
            }
            "replication_id" => self.replication_id = Some(value.to_string()),
            "replication_primary" => self.replication_primary = Some(value.to_string()),
            "replication_databases" => {
                self.replication_databases = value
                    .split(',')
                    .map(|v| v.trim().to_string())
                    .filter(|v| !v.is_empty())
                    .collect()
            }
            "replication_secret_file" => {
                self.replication_secret_file = Some(PathBuf::from(value))
            }
            "replication_secret" => {
                return Err(VaziError::invalid(
                    "replication_secret must come from VAZI_REPLICATION_SECRET or replication_secret_file, not the config file",
                ))
            }
            "replication_sync_timeout_ms" => {
                self.replication_sync_timeout_ms =
                    value.parse().map_err(|_| bad("replication_sync_timeout_ms"))?
            }
            "replication_sync_policy" => self.replication_sync_policy = value.to_string(),
            "replication_tls_require" => {
                self.replication_tls_require =
                    parse_bool(value).ok_or_else(|| bad("replication_tls_require"))?
            }
            "replication_tls_ca" => self.replication_tls_ca = Some(PathBuf::from(value)),
            "replication_tls_cert" => {
                self.replication_tls_cert = Some(PathBuf::from(value))
            }
            "replication_tls_key" => self.replication_tls_key = Some(PathBuf::from(value)),
            "replication_tls_server_name" => {
                self.replication_tls_server_name = Some(value.to_string())
            }
            "replication_tls_crl" => {
                self.replication_tls_crl = Some(PathBuf::from(value))
            }
            "replication_log_retention_entries" => {
                self.replication_log_retention_entries = value
                    .parse()
                    .map_err(|_| bad("replication_log_retention_entries"))?
            }
            "replication_log_prune_margin_entries" => {
                self.replication_log_prune_margin_entries = value
                    .parse()
                    .map_err(|_| bad("replication_log_prune_margin_entries"))?
            }
            "shard_members" => self.shard_members = Some(value.to_string()),
            "shard_num_shards" => {
                self.shard_num_shards = value.parse().map_err(|_| bad("shard_num_shards"))?
            }
            "shard_replication_factor" => {
                self.shard_replication_factor =
                    value.parse().map_err(|_| bad("shard_replication_factor"))?
            }
            "shard_epoch" => {
                self.shard_epoch = value.parse().map_err(|_| bad("shard_epoch"))?
            }
            "shard_virtual_nodes" => {
                self.shard_virtual_nodes =
                    value.parse().map_err(|_| bad("shard_virtual_nodes"))?
            }
            "shard_tables" => self.shard_tables = Some(value.to_string()),
            "shard_secret_file" => self.shard_secret_file = Some(PathBuf::from(value)),
            "shard_tls_ca" => self.shard_tls_ca = Some(PathBuf::from(value)),
            "shard_tls_cert" => self.shard_tls_cert = Some(PathBuf::from(value)),
            "shard_tls_key" => self.shard_tls_key = Some(PathBuf::from(value)),
            "shard_tls_server_name" => {
                self.shard_tls_server_name = Some(value.to_string())
            }
            "shard_secret" => {
                return Err(VaziError::invalid(
                    "shard_secret must come from VAZI_SHARD_SECRET or shard_secret_file, not the config file",
                ))
            }
            "shard_rpc_timeout_ms" => {
                self.shard_rpc_timeout_ms =
                    value.parse().map_err(|_| bad("shard_rpc_timeout_ms"))?
            }
            "shard_max_scatter_rows" => {
                self.shard_max_scatter_rows =
                    value.parse().map_err(|_| bad("shard_max_scatter_rows"))?
            }
            "shard_allow_partial_scatter" => {
                self.shard_allow_partial_scatter =
                    parse_bool(value).ok_or_else(|| bad("shard_allow_partial_scatter"))?
            }
            "shard_coordinator_id" => {
                self.shard_coordinator_id = Some(value.to_string())
            }
            "shard_decision_log" => {
                self.shard_decision_log = Some(PathBuf::from(value))
            }
            "shard_node_id" => self.shard_node_id = Some(value.to_string()),
            "shard_node_listen" => self.shard_node_listen = Some(value.to_string()),
            "admin_username" => self.admin_username = value.to_string(),
            // Deliberately not accepted from a config file: secrets come
            // from the environment or the CLI, not a file in a repo.
            "admin_password" => {
                return Err(VaziError::invalid(
                    "admin_password must come from VAZI_ADMIN_PASSWORD, not the config file",
                ))
            }
            other => return Err(VaziError::invalid(format!("unknown config key {other:?}"))),
        }
        Ok(())
    }

    /// Environment overrides: VAZI_HOST/PORT/DATA_DIR/DATABASE/
    /// MAX_FRAME/MAX_CONNECTIONS/ALLOW_ANONYMOUS/LEASE_TTL_MILLIS/
    /// PBKDF2_ITERATIONS/READ_TIMEOUT_SECS/ADMIN_USER/ADMIN_PASSWORD.
    pub fn apply_env(&mut self) {
        let pairs = [
            ("VAZI_HOST", "host"),
            ("VAZI_PORT", "port"),
            ("VAZI_DATA_DIR", "data_dir"),
            ("VAZI_DATABASE", "database"),
            ("VAZI_MAX_FRAME", "max_frame"),
            ("VAZI_MAX_RECORD_BYTES", "max_record_bytes"),
            ("VAZI_MAX_CONNECTIONS", "max_connections"),
            ("VAZI_ALLOW_ANONYMOUS", "allow_anonymous"),
            (
                "VAZI_ALLOW_INSECURE_PLAINTEXT_REMOTE",
                "allow_insecure_plaintext_remote",
            ),
            ("VAZI_AUTH_MAX_CONCURRENT", "auth_max_concurrent"),
            (
                "VAZI_AUTH_FAILURE_LIMIT_PER_MINUTE",
                "auth_failure_limit_per_minute",
            ),
            ("VAZI_LEASE_TTL_MILLIS", "lease_ttl_millis"),
            ("VAZI_PBKDF2_ITERATIONS", "pbkdf2_iterations"),
            ("VAZI_READ_TIMEOUT_SECS", "read_timeout_secs"),
            ("VAZI_ADMIN_USER", "admin_username"),
            ("VAZI_HTTP_PORT", "http_port"),
            ("VAZI_PG_PORT", "pg_port"),
            ("VAZI_RATE_LIMIT_PER_MINUTE", "rate_limit_per_minute"),
            ("VAZI_MAX_REQUEST_BYTES", "max_request_bytes"),
            ("VAZI_REST_TXN_TTL_SECS", "rest_txn_ttl_secs"),
            ("VAZI_TLS_CERT", "tls_cert"),
            ("VAZI_TLS_KEY", "tls_key"),
            ("VAZI_TLS_SELF_SIGNED", "tls_self_signed"),
            ("VAZI_TLS_REQUIRE", "tls_require"),
            ("VAZI_TLS_CLIENT_CA", "tls_client_ca"),
            ("VAZI_TLS_REQUIRE_CLIENT_CERT", "tls_require_client_cert"),
            ("VAZI_TLS_CLIENT_CRL", "tls_client_crl"),
            ("VAZI_WAL_ARCHIVE_DIR", "wal_archive_dir"),
            (
                "VAZI_WAL_ARCHIVE_INTERVAL_SECS",
                "wal_archive_interval_secs",
            ),
            ("VAZI_ARGON2_M_KIB", "argon2_m_kib"),
            ("VAZI_ARGON2_T_COST", "argon2_t_cost"),
            ("VAZI_ARGON2_P_LANES", "argon2_p_lanes"),
            ("VAZI_CONSENSUS", "consensus"),
            ("VAZI_CONSENSUS_ID", "consensus_id"),
            ("VAZI_CONSENSUS_LISTEN", "consensus_listen"),
            ("VAZI_CONSENSUS_PEERS", "consensus_peers"),
            ("VAZI_CONSENSUS_SECRET_FILE", "consensus_secret_file"),
            ("VAZI_CONSENSUS_TIMEOUT_SECS", "consensus_timeout_secs"),
            (
                "VAZI_CONSENSUS_SNAPSHOT_THRESHOLD",
                "consensus_snapshot_threshold",
            ),
            (
                "VAZI_CONSENSUS_SNAPSHOT_RETENTION",
                "consensus_snapshot_retention",
            ),
            ("VAZI_CONSENSUS_SYNC", "consensus_sync"),
            ("VAZI_CONSENSUS_TLS_CERT", "consensus_tls_cert"),
            ("VAZI_CONSENSUS_TLS_KEY", "consensus_tls_key"),
            ("VAZI_CONSENSUS_IDENTITY_FILE", "consensus_identity_file"),
            ("VAZI_REPLICATION_PORT", "replication_port"),
            ("VAZI_REPLICATION_ID", "replication_id"),
            ("VAZI_REPLICATION_PRIMARY", "replication_primary"),
            ("VAZI_REPLICATION_DATABASES", "replication_databases"),
            ("VAZI_REPLICATION_SECRET_FILE", "replication_secret_file"),
            (
                "VAZI_REPLICATION_SYNC_TIMEOUT_MS",
                "replication_sync_timeout_ms",
            ),
            ("VAZI_REPLICATION_SYNC_POLICY", "replication_sync_policy"),
            ("VAZI_REPLICATION_TLS_REQUIRE", "replication_tls_require"),
            ("VAZI_REPLICATION_TLS_CA", "replication_tls_ca"),
            ("VAZI_REPLICATION_TLS_CERT", "replication_tls_cert"),
            ("VAZI_REPLICATION_TLS_KEY", "replication_tls_key"),
            (
                "VAZI_REPLICATION_TLS_SERVER_NAME",
                "replication_tls_server_name",
            ),
            ("VAZI_REPLICATION_TLS_CRL", "replication_tls_crl"),
            (
                "VAZI_REPLICATION_LOG_RETENTION_ENTRIES",
                "replication_log_retention_entries",
            ),
            (
                "VAZI_REPLICATION_LOG_PRUNE_MARGIN_ENTRIES",
                "replication_log_prune_margin_entries",
            ),
            ("VAZI_SHARD_MEMBERS", "shard_members"),
            ("VAZI_SHARD_NUM_SHARDS", "shard_num_shards"),
            ("VAZI_SHARD_REPLICATION_FACTOR", "shard_replication_factor"),
            ("VAZI_SHARD_EPOCH", "shard_epoch"),
            ("VAZI_SHARD_VIRTUAL_NODES", "shard_virtual_nodes"),
            ("VAZI_SHARD_TABLES", "shard_tables"),
            ("VAZI_SHARD_SECRET_FILE", "shard_secret_file"),
            ("VAZI_SHARD_TLS_CA", "shard_tls_ca"),
            ("VAZI_SHARD_TLS_CERT", "shard_tls_cert"),
            ("VAZI_SHARD_TLS_KEY", "shard_tls_key"),
            ("VAZI_SHARD_TLS_SERVER_NAME", "shard_tls_server_name"),
            ("VAZI_SHARD_RPC_TIMEOUT_MS", "shard_rpc_timeout_ms"),
            ("VAZI_SHARD_MAX_SCATTER_ROWS", "shard_max_scatter_rows"),
            (
                "VAZI_SHARD_ALLOW_PARTIAL_SCATTER",
                "shard_allow_partial_scatter",
            ),
            ("VAZI_SHARD_COORDINATOR_ID", "shard_coordinator_id"),
            ("VAZI_SHARD_DECISION_LOG", "shard_decision_log"),
            ("VAZI_SHARD_NODE_ID", "shard_node_id"),
            ("VAZI_SHARD_NODE_LISTEN", "shard_node_listen"),
        ];
        for (env, key) in pairs {
            if let Ok(value) = std::env::var(env) {
                if let Err(e) = self.set(key, &value) {
                    log(
                        "warn",
                        "config_env_ignored",
                        &format!("env={env} error={e}"),
                    );
                }
            }
        }
        if let Ok(passphrase) = std::env::var("VAZI_ENCRYPTION_PASSPHRASE") {
            if !passphrase.is_empty() {
                self.encryption_passphrase = Some(passphrase);
            }
        }
        if let Ok(password) = std::env::var("VAZI_ADMIN_PASSWORD") {
            if !password.is_empty() {
                self.admin_password = Some(password);
            }
        }
        if let Ok(secret) = std::env::var("VAZI_SHARD_SECRET") {
            if !secret.is_empty() {
                self.shard_secret = Some(secret);
            }
        }
    }

    /// True when `host` is provably loopback without DNS: a loopback
    /// IP literal (`127.0.0.0/8`, `::1`, optionally bracketed) or
    /// `localhost`. Everything else — `0.0.0.0`, `::`, LAN/public
    /// IPs, and hostnames (never trusted to resolve to loopback) —
    /// counts as remote.
    pub fn host_is_loopback(host: &str) -> bool {
        let host = host.trim().trim_start_matches('[').trim_end_matches(']');
        if host.eq_ignore_ascii_case("localhost") || host.eq_ignore_ascii_case("localhost.") {
            return true;
        }
        host.parse::<std::net::IpAddr>()
            .map(|ip| ip.is_loopback())
            .unwrap_or(false)
    }

    /// Shard-channel mTLS is fully configured (CA + cert + key).
    pub fn shard_tls_configured(&self) -> bool {
        self.shard_tls_ca.is_some() && self.shard_tls_cert.is_some() && self.shard_tls_key.is_some()
    }

    /// TLS will be configured for the client listeners.
    pub fn tls_configured(&self) -> bool {
        (self.tls_cert.is_some() && self.tls_key.is_some()) || self.tls_self_signed
    }

    /// Plaintext on this bind host is acceptable policy-wise:
    /// loopback, or the operator explicitly opted into insecure
    /// remote plaintext. Used for the PG-wire downgrade check.
    pub fn plaintext_permitted(&self) -> bool {
        Self::host_is_loopback(&self.host) || self.allow_insecure_plaintext_remote
    }

    /// Effective read/idle timeout, `None` only when the operator
    /// explicitly set `read_timeout_secs = 0`.
    pub fn read_timeout(&self) -> Option<Duration> {
        (self.read_timeout_secs > 0).then(|| Duration::from_secs(self.read_timeout_secs))
    }

    pub fn validate(&self) -> Result<()> {
        if self.max_frame == 0 || self.max_frame > HARD_MAX_FRAME {
            return Err(VaziError::invalid(format!(
                "max_frame must be 1..={HARD_MAX_FRAME}"
            )));
        }
        if self.max_connections == 0 {
            return Err(VaziError::invalid("max_connections must be > 0"));
        }
        if self.max_record_bytes == 0 || self.max_record_bytes > HARD_MAX_RECORD_BYTES {
            return Err(VaziError::invalid(format!(
                "max_record_bytes must be 1..={HARD_MAX_RECORD_BYTES}"
            )));
        }
        if self.max_request_bytes == 0 || self.max_request_bytes > HARD_MAX_REQUEST_BYTES {
            return Err(VaziError::invalid(format!(
                "max_request_bytes must be 1..={HARD_MAX_REQUEST_BYTES}"
            )));
        }
        if self.rest_txn_ttl_secs == 0 {
            return Err(VaziError::invalid("rest_txn_ttl_secs must be > 0"));
        }
        if self.tls_cert.is_some() != self.tls_key.is_some() {
            return Err(VaziError::invalid(
                "tls_cert and tls_key must be configured together",
            ));
        }
        if self.tls_require_client_cert && self.tls_client_ca.is_none() {
            return Err(VaziError::invalid(
                "tls_require_client_cert is on but no tls_client_ca is configured",
            ));
        }
        if self.tls_client_crl.is_some() && self.tls_client_ca.is_none() {
            return Err(VaziError::invalid(
                "tls_client_crl is set but no tls_client_ca is configured; CRLs only apply to mTLS client certificates",
            ));
        }
        if self.replication_tls_crl.is_some() && self.replication_tls_ca.is_none() {
            return Err(VaziError::invalid(
                "replication_tls_crl is set but no replication_tls_ca is configured; CRLs only apply when verifying the primary certificate",
            ));
        }
        if self.tls_client_ca.is_some() && self.tls_cert.is_none() && !self.tls_self_signed {
            return Err(VaziError::invalid(
                "tls_client_ca is set but server TLS is not configured (set tls_cert/tls_key or tls_self_signed); client certificates need a TLS listener",
            ));
        }
        if self.wal_archive_interval_secs == 0 {
            return Err(VaziError::invalid("wal_archive_interval_secs must be > 0"));
        }
        if self.tls_require && self.tls_cert.is_none() && !self.tls_self_signed {
            return Err(VaziError::invalid(
                "tls_require is on but no TLS certificate is configured (set tls_cert/tls_key or tls_self_signed)",
            ));
        }
        // Secure default: plaintext is loopback-only. A non-loopback
        // bind without TLS would put cleartext passwords (VZP/PG/
        // HTTP Basic) and data on the network, so refuse to start
        // unless the operator explicitly opted into the unsafe
        // override. This covers VZP/HTTP/PG and the replication
        // listener, which share `host` and the TLS config.
        if !Self::host_is_loopback(&self.host)
            && !self.tls_configured()
            && !self.allow_insecure_plaintext_remote
        {
            return Err(VaziError::invalid(format!(
                "refusing to start: host {:?} is not loopback and TLS is not configured, so passwords and data would cross the network in plaintext. Configure TLS (tls_cert/tls_key, or tls_self_signed for development), bind a loopback host (127.0.0.1 / ::1 / localhost), or — only on a trusted private network or behind a TLS-terminating proxy — explicitly set allow_insecure_plaintext_remote = true (env VAZI_ALLOW_INSECURE_PLAINTEXT_REMOTE=1, CLI --allow-insecure-plaintext-remote)",
                self.host
            )));
        }
        // Same policy for the outbound replication connection: a
        // standby must not send its secret and receive data in
        // plaintext from a non-loopback primary.
        if let Some(primary) = &self.replication_primary {
            let primary_host = primary
                .rsplit_once(':')
                .map(|(host, _)| host)
                .unwrap_or(primary.as_str());
            if !Self::host_is_loopback(primary_host)
                && self.replication_tls_ca.is_none()
                && !self.allow_insecure_plaintext_remote
            {
                return Err(VaziError::invalid(format!(
                    "refusing to start: replication_primary {primary:?} is not loopback and replication_tls_ca is not configured, so the standby secret and replicated data would cross the network in plaintext. Configure replication TLS (replication_tls_ca, plus replication_tls_cert/replication_tls_key for mTLS), or explicitly set allow_insecure_plaintext_remote = true on a trusted private network"
                )));
            }
        }
        if self.auth_max_concurrent == 0 || self.auth_max_concurrent > 64 {
            return Err(VaziError::invalid(
                "auth_max_concurrent must be 1..=64 (default 4; each concurrent Argon2 operation holds argon2_m_kib of memory)",
            ));
        }
        if self.auth_failure_limit_per_minute > 10_000 {
            return Err(VaziError::invalid(
                "auth_failure_limit_per_minute must be <= 10000 (default 10, 0 disables)",
            ));
        }
        if self.argon2_m_kib < 8 || self.argon2_t_cost == 0 || self.argon2_p_lanes == 0 {
            return Err(VaziError::invalid(
                "argon2 parameters must be m_kib >= 8, t_cost >= 1, p_lanes >= 1 (OWASP default m=19456,t=2,p=1)",
            ));
        }
        vazi_crypto::Argon2Params {
            m_kib: self.argon2_m_kib,
            t_cost: self.argon2_t_cost,
            p_lanes: self.argon2_p_lanes,
        }
        .validate()
        .map_err(|e| {
            VaziError::invalid(format!(
                "argon2 parameters out of accepted range: {}",
                e.message
            ))
        })?;
        if self.consensus {
            match self.consensus_id {
                None | Some(0) => {
                    return Err(VaziError::invalid(
                        "consensus mode needs consensus_id (nonzero, unique per node)",
                    ))
                }
                _ => {}
            }
            if self.consensus_listen.is_none() {
                return Err(VaziError::invalid(
                    "consensus mode needs consensus_listen (host:port)",
                ));
            }
            match &self.consensus_peers {
                None => {
                    return Err(VaziError::invalid(
                        "consensus mode needs consensus_peers (id=host:port,...)",
                    ))
                }
                Some(peers) => {
                    consensus::parse_consensus_peers(peers)?;
                }
            }
            if self.consensus_timeout_secs == 0 {
                return Err(VaziError::invalid("consensus_timeout_secs must be > 0"));
            }
            if self.consensus_snapshot_retention == 0 {
                return Err(VaziError::invalid(
                    "consensus_snapshot_retention must be > 0",
                ));
            }
            let tls_parts = [
                self.consensus_tls_cert.is_some(),
                self.consensus_tls_key.is_some(),
                self.consensus_identity_file.is_some(),
            ];
            if tls_parts.iter().any(|set| *set) && !tls_parts.iter().all(|set| *set) {
                return Err(VaziError::invalid(
                    "consensus mTLS identity needs all of consensus_tls_cert, consensus_tls_key and consensus_identity_file (or none of them)",
                ));
            }
            if self.consensus_election_timeout_min_ms == 0
                || self.consensus_election_timeout_max_ms < self.consensus_election_timeout_min_ms
                || self.consensus_heartbeat_ms == 0
            {
                return Err(VaziError::invalid(
                    "consensus election/heartbeat timeouts must be positive with max >= min",
                ));
            }
        }
        if self.replication_port.is_some() || self.replication_primary.is_some() {
            if self.consensus {
                return Err(VaziError::invalid(
                    "replication and consensus are mutually exclusive HA modes; enable one",
                ));
            }
            match &self.replication_id {
                None => {
                    return Err(VaziError::invalid(
                        "replication needs replication_id (unique per node)",
                    ))
                }
                Some(id) if id.trim().is_empty() => {
                    return Err(VaziError::invalid("replication_id must not be empty"))
                }
                _ => {}
            }
            if self.replication_sync_policy != "fail" && self.replication_sync_policy != "block" {
                return Err(VaziError::invalid(
                    "replication_sync_policy must be fail or block",
                ));
            }
            if self.replication_sync_timeout_ms == 0 {
                return Err(VaziError::invalid(
                    "replication_sync_timeout_ms must be > 0",
                ));
            }
            if self.replication_primary.is_some() && self.replication_databases.is_empty() {
                return Err(VaziError::invalid(
                    "a replication standby needs replication_databases (comma-separated databases to replicate)",
                ));
            }
            if self.replication_tls_cert.is_some() != self.replication_tls_key.is_some() {
                return Err(VaziError::invalid(
                    "replication_tls_cert and replication_tls_key must be configured together",
                ));
            }
        }
        // SQL shard routing / shard node endpoint (shard_wiring).
        // Each of consensus, replication and sharding claims the
        // write path; composing them is not proven, so refuse the
        // combination instead of silently picking one.
        let shard_coordinator = self.shard_members.is_some();
        let shard_node = self.shard_node_listen.is_some() || self.shard_node_id.is_some();
        if (shard_coordinator || shard_node) && self.consensus {
            return Err(VaziError::invalid(
                "shard routing / shard node mode and consensus mode are mutually exclusive; enable one (a shard's replica set is not a Raft group in this phase)",
            ));
        }
        if (shard_coordinator || shard_node)
            && (self.replication_port.is_some() || self.replication_primary.is_some())
        {
            return Err(VaziError::invalid(
                "shard routing / shard node mode and leader-follower replication are mutually exclusive; enable one (routed writes bypass the local database and would not replicate)",
            ));
        }
        if self.shard_node_listen.is_some() != self.shard_node_id.is_some() {
            return Err(VaziError::invalid(
                "shard_node_id and shard_node_listen must be configured together",
            ));
        }
        if let Some(id) = &self.shard_node_id {
            if id.trim().is_empty() {
                return Err(VaziError::invalid("shard_node_id must not be empty"));
            }
        }
        if !shard_coordinator {
            if self.shard_tables.is_some() {
                return Err(VaziError::invalid(
                    "shard_tables is set but shard_members is not: declared sharded tables need a coordinator (set shard_members and shard_num_shards)",
                ));
            }
            if self.shard_num_shards != 0 {
                return Err(VaziError::invalid(
                    "shard_num_shards is set but shard_members is not: set shard_members to enable shard routing, or remove shard_num_shards",
                ));
            }
        } else {
            let members =
                shard_wiring::parse_shard_members(self.shard_members.as_deref().unwrap())?;
            if self.shard_num_shards == 0 {
                return Err(VaziError::invalid(
                    "shard routing needs shard_num_shards (> 0, fixed for the cluster's lifetime and identical on every coordinator)",
                ));
            }
            if self.shard_replication_factor == 0 || self.shard_replication_factor > members.len() {
                return Err(VaziError::invalid(format!(
                    "shard_replication_factor must be 1..={} (the member count)",
                    members.len()
                )));
            }
            if self.shard_epoch == 0 {
                return Err(VaziError::invalid(
                    "shard_epoch must be >= 1 (raise it when membership changes so stale coordinators are fenced out)",
                ));
            }
            if self.shard_virtual_nodes == 0 {
                return Err(VaziError::invalid("shard_virtual_nodes must be >= 1"));
            }
            if self.shard_rpc_timeout_ms == 0 {
                return Err(VaziError::invalid("shard_rpc_timeout_ms must be > 0"));
            }
            if self.shard_max_scatter_rows == 0 {
                return Err(VaziError::invalid("shard_max_scatter_rows must be > 0"));
            }
            if let Some(tables) = &self.shard_tables {
                shard_wiring::parse_shard_tables(tables)?;
            }
            // Plaintext shard channel (no shard mTLS): a non-loopback member
            // without a shared secret is refused unless the
            // operator explicitly opted into insecure remote
            // plaintext (trusted private network). With a secret
            // it is still plaintext data — startup logs that.
            let has_secret = self.shard_secret.is_some() || self.shard_secret_file.is_some();
            if !has_secret && !self.shard_tls_configured() && !self.allow_insecure_plaintext_remote
            {
                for member in &members {
                    let host = member
                        .addr
                        .rsplit_once(':')
                        .map(|(host, _)| host)
                        .unwrap_or(member.addr.as_str());
                    if !Self::host_is_loopback(host) {
                        return Err(VaziError::invalid(format!(
                            "refusing to start: shard member {:?} at {:?} is not loopback and no shard secret is configured, so routed SQL and data would cross the network in plaintext with no gate at all. Set VAZI_SHARD_SECRET / shard_secret_file (same secret on every node and coordinator), or — only on a trusted private network — explicitly set allow_insecure_plaintext_remote = true",
                            member.id, member.addr
                        )));
                    }
                }
            }
        }
        {
            let shard_tls_parts = [
                self.shard_tls_ca.is_some(),
                self.shard_tls_cert.is_some(),
                self.shard_tls_key.is_some(),
            ];
            if shard_tls_parts.iter().any(|set| *set) && !shard_tls_parts.iter().all(|set| *set) {
                return Err(VaziError::invalid(
                    "shard mTLS needs all of shard_tls_ca, shard_tls_cert and shard_tls_key (or none for plaintext)",
                ));
            }
            if self.shard_tls_server_name.is_some() && !self.shard_tls_configured() {
                return Err(VaziError::invalid(
                    "shard_tls_server_name is set but shard mTLS is not configured (shard_tls_ca/cert/key)",
                ));
            }
        }
        if let Some(listen) = &self.shard_node_listen {
            let host = listen
                .rsplit_once(':')
                .map(|(host, _)| host)
                .unwrap_or(listen.as_str());
            let has_secret = self.shard_secret.is_some() || self.shard_secret_file.is_some();
            if !Self::host_is_loopback(host)
                && !self.shard_tls_configured()
                && !self.allow_insecure_plaintext_remote
            {
                return Err(VaziError::invalid(format!(
                    "refusing to start: shard_node_listen {listen:?} is not loopback and the shard SQL channel is plaintext TCP (the shared secret is a gate, not encryption), so anyone on the path could read routed SQL/data and a secret holder gets full SQL access to this node's database. Bind a loopback/private address reachable only by coordinators, or — only on a trusted private network — explicitly set allow_insecure_plaintext_remote = true{}",
                    if has_secret {
                        ""
                    } else {
                        " and set VAZI_SHARD_SECRET / shard_secret_file"
                    }
                )));
            }
            if !Self::host_is_loopback(host) && !has_secret && !self.shard_tls_configured() {
                return Err(VaziError::invalid(format!(
                    "refusing to start: shard_node_listen {listen:?} is not loopback and no shard secret is configured, so anyone who can reach it gets full SQL access to this node's database. Set VAZI_SHARD_SECRET / shard_secret_file"
                )));
            }
        }
        if !(1000..=auth::MAX_PBKDF2_ITERATIONS).contains(&self.pbkdf2_iterations) {
            return Err(VaziError::invalid(format!(
                "pbkdf2_iterations must be 1000..={} (default 210000)",
                auth::MAX_PBKDF2_ITERATIONS
            )));
        }
        Ok(())
    }
}

fn vazi_storage_env_key() -> Result<Option<vazi_sql::EncryptionKey>> {
    // VAZI_ENCRYPTION_KEY_HEX (passphrase is handled via config).
    // Set-but-invalid is an explicit startup error, never a silent
    // fall-back to plaintext storage.
    match std::env::var("VAZI_ENCRYPTION_KEY_HEX") {
        Err(_) => Ok(None),
        Ok(hex) if hex.trim().is_empty() => Err(VaziError::invalid(
            "VAZI_ENCRYPTION_KEY_HEX is set but empty; unset it for plaintext or set a 64-hex-char key",
        )),
        Ok(hex) => vazi_crypto::key_from_hex(&hex)
            .map(|key| Some(vazi_sql::EncryptionKey::RawKey(key)))
            .map_err(|e| {
                VaziError::invalid(format!(
                    "VAZI_ENCRYPTION_KEY_HEX is set but invalid ({}); refusing to start with plaintext storage",
                    e.message
                ))
            }),
    }
}

fn parse_optional_port(value: &str) -> Option<Option<u16>> {
    match value.to_ascii_lowercase().as_str() {
        "off" | "none" | "disabled" => Some(None),
        _ => value.parse::<u16>().ok().map(Some),
    }
}

fn parse_bool(value: &str) -> Option<bool> {
    match value.to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" => Some(true),
        "false" | "0" | "no" => Some(false),
        _ => None,
    }
}

/// Escape control characters so untrusted field values (a
/// certificate CN, a startup username, a peer-supplied id) cannot
/// forge extra log lines or smuggle terminal escapes into the
/// structured log. Applied to every field string in [`log`].
pub(crate) fn sanitize_log_fields(fields: &str) -> String {
    if !fields.chars().any(|c| c.is_control()) {
        return fields.to_string();
    }
    let mut out = String::with_capacity(fields.len());
    for c in fields.chars() {
        match c {
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => out.push_str(&format!("\\u{{{:x}}}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

/// Structured log line to stderr: `ts_micros=.. level=.. event=.. k=v..`
/// Field values are control-character-escaped (see
/// [`sanitize_log_fields`]) so a log line is always one line.
pub fn log(level: &str, event: &str, fields: &str) {
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros())
        .unwrap_or(0);
    let _ = writeln!(
        std::io::stderr(),
        "ts_micros={ts} level={level} event={event} {}",
        sanitize_log_fields(fields)
    );
}

/// Real counters behind GET /v1/metrics (Phase 9). All listeners
/// (VZP/HTTP/WebSocket/PG) feed the same counters.
#[derive(Default)]
pub(crate) struct Metrics {
    pub queries_total: AtomicU64,
    pub errors_total: AtomicU64,
    pub connections_total: AtomicU64,
    pub http_requests_total: AtomicU64,
    pub websocket_connections_total: AtomicU64,
    pub pg_connections_total: AtomicU64,
    pub rate_limited_total: AtomicU64,
    /// Connections that presented a verified mTLS client certificate
    /// (VZP/HTTP; PG-wire handshakes are logged, see tls module).
    pub mtls_connections_total: AtomicU64,
    /// Continuous WAL archiving counters (0 when disabled).
    pub wal_archive_total: AtomicU64,
    pub wal_archive_errors_total: AtomicU64,
    pub wal_archive_last_lsn: AtomicU64,
    pub wal_archive_last_success_micros: AtomicU64,
    pub wal_archive_last_error_micros: AtomicU64,
}

impl Metrics {
    pub fn query(&self) {
        self.queries_total.fetch_add(1, Ordering::Relaxed);
    }
    pub fn error(&self) {
        self.errors_total.fetch_add(1, Ordering::Relaxed);
    }
}

/// Authenticated identity for HTTP/WebSocket/PG requests.
#[derive(Debug, Clone)]
pub(crate) struct Identity {
    pub name: String,
    pub role: Role,
    /// "token" | "user" | "anonymous"
    pub kind: &'static str,
}

impl Identity {
    pub fn rate_key(&self) -> String {
        format!("{}:{}", self.kind, self.name)
    }
}

pub(crate) struct RestTxn {
    /// Extra database this transaction runs on (None = primary).
    pub database: Option<String>,
    pub session: Session,
    pub router: consensus::RouterState,
}

/// One REST transaction in the registry. The registry map lock is
/// held only to clone this `Arc`; SQL execution serializes on the
/// per-transaction mutex, so one slow REST query no longer blocks
/// every other REST transaction (begin/status/finish/sweep).
pub(crate) struct RestTxnEntry {
    pub owner: String,
    pub expires_at: Mutex<Instant>,
    /// Set when finished/expired: a query that cloned the entry
    /// just before removal must not execute afterwards.
    pub closed: AtomicBool,
    pub txn: Mutex<RestTxn>,
}

pub(crate) struct Shared {
    /// Current database handle. Swapped (with a generation bump)
    /// when a consensus snapshot restore replaces the database
    /// directory; always fetch through `Shared::db()` instead of
    /// caching, or you may read the superseded copy.
    pub db_handle: Arc<RwLock<Arc<VaziDb>>>,
    pub db_generation: Arc<AtomicU64>,
    /// Unique id for this server instance (PG LISTEN registry key).
    pub instance_id: u64,
    /// Raft runtime in consensus mode; None = local execution.
    pub consensus: Option<Arc<consensus::ConsensusRuntime>>,
    /// Additional named databases in this process (see `multidb`).
    pub databases: Arc<multidb::DatabaseRegistry>,
    pub auth: AuthStore,
    pub tokens: tokens::TokenStore,
    pub config: ServerConfig,
    pub active_connections: AtomicUsize,
    pub metrics: Metrics,
    pub started_at: Instant,
    /// REST transactions by id (Phase 9).
    pub rest_txns: Mutex<HashMap<String, Arc<RestTxnEntry>>>,
    /// Streaming blob store under <data_dir>/blobs (see blob module).
    pub blobs: blob::BlobStore,
    /// Fixed-window rate limiter: key -> (window_start_unix_secs, count).
    pub rate_windows: Mutex<HashMap<String, (u64, u32)>>,
    /// WebSocket broadcast subscribers: (id, channel, bounded
    /// sender of JSON text). A subscriber that does not drain is
    /// pruned on a full queue instead of buffering without bound.
    pub broadcast: Mutex<Vec<(u64, String, std::sync::mpsc::SyncSender<String>)>>,
    pub next_subscriber: AtomicU64,
    /// Phase B TLS server config (None = plaintext listeners).
    pub tls: Option<Arc<rustls::ServerConfig>>,
    /// Certificate path in use (for health/diagnostics reporting).
    pub tls_cert_path: Option<PathBuf>,
    /// Last continuous-WAL-archive failure, if the most recent
    /// attempt failed (health/metrics visibility; archiving never
    /// crashes the server).
    pub wal_archive_last_error: Mutex<Option<String>>,
    /// Leader-follower replication runtime (inert when not
    /// configured; see `replication` module).
    pub replication: Arc<replication::ReplicationRuntime>,
    /// SQL shard router when coordinator routing is configured
    /// (`shard_members`); None = local execution (see
    /// `shard_wiring`).
    pub shard_router: Option<Arc<shard_router::ShardRouter>>,
    /// Column (name, type display) of declared sharded tables,
    /// learned from broadcast CREATE TABLE statements. The PG
    /// frontend uses it for parameter-type inference and
    /// Describe, since the local catalog does not hold sharded
    /// tables. Keyed by lowercase table name.
    pub shard_table_columns: Mutex<std::collections::HashMap<String, Vec<(String, String)>>>,
}

impl Shared {
    /// The current database handle (see `db_handle`).
    pub fn db(&self) -> Arc<VaziDb> {
        self.db_handle.read().unwrap().clone()
    }

    /// Phase 13 audit append (persisted in the server data dir,
    /// no secrets). In consensus mode this is the node-local root
    /// directory, not the replicated `<data_dir>/db`, so audit
    /// history survives snapshot restores.
    pub fn audit(&self, category: &str, actor: &str, action: &str, outcome: &str, detail: &str) {
        let _ = vazi_core::audit::append(
            &self.config.data_dir,
            category,
            actor,
            action,
            outcome,
            detail,
        );
    }

    /// Fixed-window (60s) per-key rate limit. 0 configured = unlimited.
    pub fn rate_check(&self, key: &str) -> Result<()> {
        let limit = self.config.rate_limit_per_minute;
        if limit == 0 {
            return Ok(());
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let window = now - (now % 60);
        let mut windows = self.rate_windows.lock().unwrap();
        // Opportunistic cleanup so the map cannot grow unboundedly.
        if windows.len() > 4096 {
            windows.retain(|_, (start, _)| *start == window);
        }
        let entry = windows.entry(key.to_string()).or_insert((window, 0));
        if entry.0 != window {
            *entry = (window, 0);
        }
        entry.1 += 1;
        if entry.1 > limit {
            self.metrics
                .rate_limited_total
                .fetch_add(1, Ordering::Relaxed);
            return Err(VaziError::new(
                ErrorCode::RateLimited,
                format!("rate limit exceeded: {limit} requests/minute for this identity"),
            ));
        }
        Ok(())
    }

    /// Push a JSON text message to WebSocket subscribers of `channel`
    /// ("migrations" / "server"). Dead or non-draining subscribers
    /// are pruned (bounded queue, never blocks the broadcaster).
    pub fn broadcast(&self, channel: &str, message: String) {
        let mut subscribers = self.broadcast.lock().unwrap();
        subscribers
            .retain(|(_, ch, sender)| ch != channel || sender.try_send(message.clone()).is_ok());
    }

    /// Authenticate an HTTP-style request: `Authorization: Bearer
    /// <token>` or `Authorization: Basic base64(user:password)`, or a
    /// `?token=` query parameter (WebSocket browser clients cannot set
    /// headers). Anonymous mode (dev only) yields the admin role.
    pub fn authenticate(
        &self,
        authorization: Option<&str>,
        query_token: Option<&str>,
        peer_ip: Option<&str>,
    ) -> Result<Identity> {
        let result = self.authenticate_inner(authorization, query_token, peer_ip);
        match &result {
            Err(_) => {
                self.audit("auth", "unknown", "http_authenticate", "failure", "");
            }
            Ok(identity) if identity.kind != "anonymous" => {
                // Phase B: HTTP auth successes are audited too (the
                // audit log rotates, bounding growth).
                self.audit(
                    "auth",
                    &identity.name,
                    "http_authenticate",
                    "success",
                    &format!("kind={} role={}", identity.kind, identity.role.as_str()),
                );
            }
            Ok(_) => {}
        }
        result
    }

    fn authenticate_inner(
        &self,
        authorization: Option<&str>,
        query_token: Option<&str>,
        peer_ip: Option<&str>,
    ) -> Result<Identity> {
        if let Some(header) = authorization {
            let header = header.trim();
            if let Some(token) = header
                .strip_prefix("Bearer ")
                .or_else(|| header.strip_prefix("bearer "))
            {
                let record = self.tokens.verify(token.trim())?;
                return Ok(Identity {
                    name: record.name,
                    role: record.role,
                    kind: "token",
                });
            }
            if let Some(encoded) = header
                .strip_prefix("Basic ")
                .or_else(|| header.strip_prefix("basic "))
            {
                // Reject oversized credentials before decoding or
                // hashing: base64 of username(64) + ':' + password(1024).
                if encoded.trim().len() > 1460 {
                    return Err(VaziError::new(
                        ErrorCode::AuthenticationFailed,
                        "malformed Basic authorization header",
                    ));
                }
                let decoded = codec::base64_decode(encoded.trim()).ok_or_else(|| {
                    VaziError::new(
                        ErrorCode::AuthenticationFailed,
                        "malformed Basic authorization header",
                    )
                })?;
                let text = String::from_utf8_lossy(&decoded).into_owned();
                let (username, password) = text.split_once(':').ok_or_else(|| {
                    VaziError::new(
                        ErrorCode::AuthenticationFailed,
                        "malformed Basic authorization header",
                    )
                })?;
                let role = self.auth.verify_from(username, password, peer_ip)?;
                return Ok(Identity {
                    name: username.to_string(),
                    role,
                    kind: "user",
                });
            }
            return Err(VaziError::new(
                ErrorCode::AuthenticationFailed,
                "unsupported Authorization scheme (use Bearer <api-token> or Basic)",
            ));
        }
        if let Some(token) = query_token {
            let record = self.tokens.verify(token)?;
            return Ok(Identity {
                name: record.name,
                role: record.role,
                kind: "token",
            });
        }
        if self.config.allow_anonymous {
            return Ok(Identity {
                name: "anonymous".to_string(),
                role: Role::Admin,
                kind: "anonymous",
            });
        }
        Err(VaziError::new(
            ErrorCode::AuthenticationFailed,
            "authentication required: Authorization: Bearer <api-token> or Basic <user:password>",
        ))
    }

    /// Revalidate a long-lived session's identity against the
    /// current auth/token stores: a deleted user, a changed role,
    /// or a revoked/expired token must stop working on already
    /// open VZP/PG/WebSocket connections, not only on the next
    /// login. Anonymous sessions are valid only while anonymous
    /// mode is still configured.
    pub fn identity_still_valid(&self, identity: &Identity) -> bool {
        match identity.kind {
            "user" => self.auth.role_of(&identity.name) == Some(identity.role),
            "token" => self
                .tokens
                .identity_still_valid(&identity.name, identity.role),
            "anonymous" => self.config.allow_anonymous,
            _ => false,
        }
    }

    /// Like `open_session`, with the authenticated identity attached
    /// for table/column grant enforcement (Phase B).
    pub fn open_session_as(
        &self,
        client_name: &str,
        revision: Option<u64>,
        allow_retired: bool,
        identity: Option<&Identity>,
    ) -> Result<Session> {
        self.open_session_as_on(None, client_name, revision, allow_retired, identity)
    }

    /// `open_session_as` on a named database (None/primary = the
    /// primary database). Enforces per-database access when an
    /// identity is given (see `multidb`).
    pub fn open_session_as_on(
        &self,
        database: Option<&str>,
        client_name: &str,
        revision: Option<u64>,
        allow_retired: bool,
        identity: Option<&Identity>,
    ) -> Result<Session> {
        let db = self.db_named(database)?;
        if let Some(identity) = identity {
            self.check_database_access(identity, db.database_name())?;
        }
        let mut options = ConnectOptions::new(client_name, env!("CARGO_PKG_VERSION"));
        options.database = Some(db.database_name().to_string());
        options.schema_revision = revision.map(RevisionId);
        options.allow_retired = allow_retired;
        options.lease_ttl_millis = self.config.lease_ttl_millis;
        let mut session = db.connect(options)?;
        if !self.databases.is_registered(db.database_name(), &db) {
            session.disconnect();
            return Err(VaziError::new(
                ErrorCode::UndefinedTable,
                format!(
                    "database {:?} was dropped while the session was opening",
                    db.database_name()
                ),
            ));
        }
        if let Some(identity) = identity {
            session.set_identity(&identity.name, identity.role == Role::Admin);
        }
        Ok(session)
    }

    /// True when `database` names an extra (non-primary) database.
    #[allow(dead_code)]
    pub fn is_extra_database(&self, database: Option<&str>) -> bool {
        matches!(database, Some(name) if !name.is_empty() && name != self.databases.primary_name())
    }
}

pub struct ServerHandle {
    /// VZP/1 listener address.
    pub addr: std::net::SocketAddr,
    /// HTTP REST + WebSocket listener address, if enabled.
    pub http_addr: Option<std::net::SocketAddr>,
    /// PostgreSQL-wire listener address, if enabled.
    pub pg_addr: Option<std::net::SocketAddr>,
    /// Raft consensus listen address, in consensus mode.
    pub consensus_addr: Option<std::net::SocketAddr>,
    /// Shard-node SQL endpoint address, when this server serves
    /// its primary database as a shard node
    /// (`shard_node_id`/`shard_node_listen`).
    pub shard_node_addr: Option<std::net::SocketAddr>,
    shard_node_server: Option<shard_router::ShardSqlServer>,
    shutdown: Arc<AtomicBool>,
    joins: Vec<std::thread::JoinHandle<()>>,
    /// Database handle as opened at startup. In consensus mode a
    /// snapshot restore can swap the live database; use
    /// `current_db()` for the live handle.
    pub db: Arc<VaziDb>,
    shared: Arc<Shared>,
    /// Exclusive data-directory lock for this server's lifetime.
    _dir_lock: Option<vazi_storage::DataDirLock>,
}

/// Address to connect to in order to wake an accept loop bound to
/// `addr`. For wildcard binds (`0.0.0.0`/`::`) connecting to the
/// unspecified address does not reliably reach the listener, so
/// wake via loopback instead.
pub(crate) fn wake_addr(addr: std::net::SocketAddr) -> std::net::SocketAddr {
    if addr.ip().is_unspecified() {
        let loopback = if addr.is_ipv6() {
            std::net::IpAddr::V6(std::net::Ipv6Addr::LOCALHOST)
        } else {
            std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)
        };
        std::net::SocketAddr::new(loopback, addr.port())
    } else {
        addr
    }
}

impl ServerHandle {
    /// Live database handle (follows consensus snapshot restores).
    pub fn current_db(&self) -> Arc<VaziDb> {
        self.shared.db()
    }

    /// Consensus status text (`id=.. role=.. term=.. leader=..
    /// commit_index=.. last_applied=..`), or None when consensus
    /// mode is off.
    pub fn consensus_status(&self) -> Option<String> {
        self.shared
            .consensus
            .as_ref()
            .map(|runtime| runtime.status().to_text())
    }

    /// All databases served by this process: primary first, then
    /// extra databases (see `multidb`).
    pub fn list_databases(&self) -> Vec<String> {
        let mut names = vec![self.shared.databases.primary_name().to_string()];
        names.extend(self.shared.databases.list());
        names
    }

    /// Handle of a named database (primary or extra), if it exists.
    pub fn database(&self, name: &str) -> Option<Arc<VaziDb>> {
        self.shared.db_named(Some(name)).ok()
    }

    /// Create an extra database in this server process (admin API;
    /// same as SQL `CREATE DATABASE name` / `POST /v1/databases`).
    pub fn create_database(&self, name: &str) -> Result<Arc<VaziDb>> {
        let db = self.shared.databases.create(name)?;
        self.shared
            .audit("admin", "server-handle", "database_create", "success", name);
        Ok(db)
    }

    /// Drop an extra database and delete its directory.
    pub fn drop_database(&self, name: &str) -> Result<()> {
        self.shared.databases.drop_database(name)?;
        self.shared
            .audit("admin", "server-handle", "database_drop", "success", name);
        Ok(())
    }

    /// Grant a non-admin identity (user or token name) access to an
    /// extra database.
    pub fn grant_database_access(&self, database: &str, identity: &str) -> Result<()> {
        self.shared.databases.grant(database, identity)
    }

    pub fn revoke_database_access(&self, database: &str, identity: &str) -> Result<bool> {
        self.shared.databases.revoke(database, identity)
    }

    /// The shard router when coordinator routing is configured.
    /// Embedding/admin API: register additional sharded tables,
    /// inspect the map, or adopt a new map after a membership
    /// change (`update_map` + raise `shard_epoch` in config so a
    /// restart keeps the fence). Client statements on registered
    /// tables route through this router on every frontend.
    pub fn shard_router(&self) -> Option<Arc<shard_router::ShardRouter>> {
        self.shared.shard_router.clone()
    }

    /// Replication listen address when this node is a primary
    /// with a listener (see `replication` module).
    pub fn replication_addr(&self) -> Option<std::net::SocketAddr> {
        self.shared.replication.listen_addr()
    }

    /// Replication status JSON (same shape as
    /// `GET /v1/admin/replication/status`).
    pub fn replication_status(&self) -> json::Json {
        self.shared.replication.status_json(&self.shared)
    }

    /// Register a standby identity on this primary (admin API;
    /// same as `POST /v1/admin/replication/standbys`). Returns
    /// the record and a generated secret when one was created
    /// (shown once; only its hash is stored).
    pub fn register_standby(
        &self,
        id: &str,
        databases: Vec<String>,
        mode: replication::StandbyMode,
        secret: Option<&str>,
        cert_fingerprint: Option<&str>,
    ) -> Result<(replication::StandbyRecord, Option<String>)> {
        self.shared.replication.register_standby(
            "server-handle",
            id,
            databases,
            mode,
            secret,
            cert_fingerprint,
        )
    }

    /// Manual promotion of this standby to primary (admin API).
    pub fn promote_replication(&self, port: Option<u16>) -> Result<json::Json> {
        self.shared
            .replication
            .clone()
            .promote("server-handle", port)
    }

    /// (Re)join as standby of the given primary (admin API).
    pub fn rejoin_replication(
        &self,
        primary_addr: &str,
        databases: Option<Vec<String>>,
        resync: bool,
    ) -> Result<json::Json> {
        self.shared
            .replication
            .clone()
            .rejoin("server-handle", primary_addr, databases, resync)
    }

    /// Pause/resume standby apply (admin API).
    pub fn set_replication_paused(&self, paused: bool) -> Result<()> {
        self.shared.replication.set_paused("server-handle", paused)
    }

    /// Graceful shutdown: stop accepting on all listeners, let the
    /// accept loops exit. In-flight connection threads finish their
    /// current request and exit on the next frame boundary / client
    /// disconnect; committed work is WAL-durable regardless.
    pub fn shutdown(mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        // Wake the accept loops.
        let _ = TcpStream::connect(wake_addr(self.addr));
        if let Some(addr) = self.http_addr {
            let _ = TcpStream::connect(wake_addr(addr));
        }
        if let Some(addr) = self.pg_addr {
            let _ = TcpStream::connect(wake_addr(addr));
        }
        for join in self.joins.drain(..) {
            let _ = join.join();
        }
        if let Some(runtime) = &self.shared.consensus {
            runtime.shutdown();
        }
        self.shared.replication.shutdown();
        if let Some(node_server) = self.shard_node_server.take() {
            node_server.shutdown();
        }
        // Detached connection threads (client handlers, replication
        // standby handlers) hold `Arc<Shared>` clones, and through
        // them the database handle and its data-directory lock
        // reference. They observe the shutdown flag on their next
        // poll (tens of ms), but under load they may not be
        // scheduled before this returns — and an immediate restart
        // on the same data directory in this process then fails
        // with a spurious "already open in this process" lock
        // conflict (CI #96). Wait, bounded, for those threads to
        // release the shared state so shutdown really means the
        // directory is free. The bound keeps a genuinely stuck or
        // idle connection from hanging shutdown forever; past it
        // we proceed exactly as before.
        let deadline = Instant::now() + Duration::from_secs(5);
        while Arc::strong_count(&self.shared) > 1 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        if Arc::strong_count(&self.shared) > 1 {
            log(
                "warn",
                "shutdown_threads_still_holding_shared",
                &format!(
                    "holders={} msg=\"connection threads still hold shared state after 5s; \
                     proceeding with shutdown anyway\"",
                    Arc::strong_count(&self.shared)
                ),
            );
        }
        // Release the data-directory lock explicitly; the database
        // handle in this struct drops right after.
        drop(self._dir_lock.take());
        log("info", "server_stopped", &format!("addr={}", self.addr));
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ListenerKind {
    Evp,
    Http,
    Pg,
}

/// Bind and start serving on background threads (VZP always; HTTP and
/// PG-wire per config).
pub fn start(config: ServerConfig) -> Result<ServerHandle> {
    config.validate()?;
    std::fs::create_dir_all(&config.data_dir)?;
    // One process per data directory, enforced by flock (see
    // vazi_storage::dir_lock): a second server — in this process or
    // any other — fails here naming the holder pid, instead of two
    // writers corrupting one directory. Held until shutdown.
    let dir_lock =
        vazi_storage::DataDirLock::acquire_exclusive(&config.data_dir, "start a second server")?;
    let encryption = match &config.encryption_passphrase {
        Some(passphrase) => Some(vazi_sql::EncryptionKey::Passphrase(passphrase.clone())),
        None => vazi_storage_env_key()?,
    };
    let db_name = config.database.clone().unwrap_or_else(|| {
        config
            .data_dir
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .filter(|n| !n.is_empty())
            .unwrap_or_else(|| "vazi".to_string())
    });
    // Consensus layout: database in <data_dir>/db, Raft state in
    // <data_dir>/raft, so snapshot restore can swap the database
    // directory without touching auth/tokens/blobs or the data-dir
    // lock. Refuse a legacy single-node layout instead of silently
    // starting an empty cluster database next to real data.
    let db_dir = if config.consensus {
        let nested = config.data_dir.join("db");
        let legacy_db =
            config.data_dir.join("data.vazi").exists() || config.data_dir.join("wal.log").exists();
        if legacy_db && !nested.join("data.vazi").exists() {
            return Err(VaziError::invalid(format!(
                "consensus mode expects the database in {}/db, but {} looks like a single-node data directory; stop the server, move the database files into a db/ subdirectory (auth/tokens stay at the top), or start consensus with a fresh data_dir and let the cluster replicate/snapshot into it",
                config.data_dir.display(),
                config.data_dir.display()
            )));
        }
        std::fs::create_dir_all(&nested)?;
        nested
    } else {
        config.data_dir.clone()
    };
    let db = VaziDb::open_named_with_config(
        &db_dir,
        &db_name,
        encryption.clone(),
        config.max_record_bytes,
    )?;
    let auth = AuthStore::open_with_limits(
        &config.data_dir,
        config.pbkdf2_iterations,
        vazi_crypto::Argon2Params {
            m_kib: config.argon2_m_kib,
            t_cost: config.argon2_t_cost,
            p_lanes: config.argon2_p_lanes,
        },
        auth::AuthLimits {
            max_concurrent: config.auth_max_concurrent,
            failure_limit_per_minute: config.auth_failure_limit_per_minute,
        },
    )?;
    let token_store = tokens::TokenStore::open(&config.data_dir)?;
    if auth.is_empty() && !config.allow_anonymous {
        match &config.admin_password {
            Some(password) => {
                auth.create_user(&config.admin_username, password, Role::Admin)?;
                log(
                    "info",
                    "admin_created",
                    &format!("username={} source=env", config.admin_username),
                );
            }
            None => {
                return Err(VaziError::new(
                    ErrorCode::AuthenticationFailed,
                    "no users exist and VAZI_ADMIN_PASSWORD is not set; \
                     create the first admin with `vazi user create <data-dir> <name> admin` \
                     (password via VAZI_USER_PASSWORD) or set VAZI_ADMIN_PASSWORD, \
                     or explicitly enable allow_anonymous for local development",
                ));
            }
        }
    }
    // Loud warnings for insecure-but-explicit configurations.
    // (Remote plaintext without the override never reaches here:
    // validate() refuses it.)
    let remote_bind = !ServerConfig::host_is_loopback(&config.host);
    if config.allow_anonymous {
        if remote_bind {
            log(
                "warn",
                "anonymous_access_enabled_remote",
                &format!(
                    "host={} msg=\"SECURITY WARNING: allow_anonymous is on AND the bind host is not loopback: ANY client that can reach this server gets the admin role with no password. Turn allow_anonymous off before exposing this server\"",
                    config.host
                ),
            );
        } else {
            log(
                "warn",
                "anonymous_access_enabled",
                "msg=\"allow_anonymous is on: unauthenticated clients get the admin role (local development only)\"",
            );
        }
    }
    if remote_bind && !config.tls_configured() && config.allow_insecure_plaintext_remote {
        log(
            "warn",
            "insecure_plaintext_remote_enabled",
            &format!(
                "host={} msg=\"SECURITY WARNING: allow_insecure_plaintext_remote is on: VZP/HTTP/PG (and replication, if enabled) are PLAINTEXT on a non-loopback host — passwords and data cross the network unencrypted and can be read or altered by anyone on the path. Use TLS unless this is a trusted private network or a TLS-terminating proxy sits in front\"",
                config.host
            ),
        );
    }
    if remote_bind && config.tls_self_signed && config.tls_cert.is_none() {
        log(
            "warn",
            "tls_self_signed_remote",
            &format!(
                "host={} msg=\"SECURITY WARNING: tls_self_signed on a non-loopback host: the generated certificate only covers localhost/127.0.0.1/::1, so remote clients cannot hostname-verify it and must pin this exact certificate; use tls_cert/tls_key with a real certificate for remote access\"",
                config.host
            ),
        );
    }
    if config.auth_failure_limit_per_minute == 0 {
        log(
            "warn",
            "auth_failure_rate_limit_disabled",
            "msg=\"SECURITY WARNING: auth_failure_limit_per_minute = 0 disables failed-login rate limiting; online password guessing is bounded only by Argon2 cost and the concurrency cap\"",
        );
    }
    if remote_bind && config.rate_limit_per_minute == 0 {
        log(
            "warn",
            "http_rate_limit_disabled_remote",
            &format!(
                "host={} msg=\"SECURITY WARNING: rate_limit_per_minute = 0 (unlimited HTTP requests) on a non-loopback host\"",
                config.host
            ),
        );
    }
    // Phase B TLS: bring-your-own cert, or generated self-signed dev
    // cert; mTLS client-CA verification when configured (applies to
    // every listener through the shared rustls config).
    let (tls_config, tls_cert_path) =
        if let (Some(cert), Some(key)) = (&config.tls_cert, &config.tls_key) {
            (
                Some(tls::load_server_config_with_client_auth_crl(
                    cert,
                    key,
                    config.tls_client_ca.as_deref(),
                    config.tls_require_client_cert,
                    config.tls_client_crl.as_deref(),
                )?),
                Some(cert.clone()),
            )
        } else if config.tls_self_signed {
            let (cert, key) = tls::ensure_self_signed(&config.data_dir, &[])?;
            (
                Some(tls::load_server_config_with_client_auth_crl(
                    &cert,
                    &key,
                    config.tls_client_ca.as_deref(),
                    config.tls_require_client_cert,
                    config.tls_client_crl.as_deref(),
                )?),
                Some(cert),
            )
        } else {
            (None, None)
        };
    // Continuous WAL archiving setup: resolve the at-rest key (an
    // encrypted WAL's frame LSNs are sealed) and create the archive
    // directory up front, so misconfiguration fails at startup
    // rather than silently never archiving.
    let wal_archive = match &config.wal_archive_dir {
        Some(archive_dir) => {
            std::fs::create_dir_all(archive_dir).map_err(|e| {
                VaziError::new(
                    ErrorCode::Io,
                    format!(
                        "cannot create WAL archive directory {}: {e}",
                        archive_dir.display()
                    ),
                )
            })?;
            if archive_dir.starts_with(&config.data_dir) {
                log(
                    "warn",
                    "wal_archive_inside_data_dir",
                    &format!(
                        "archive_dir={} msg=\"archive inside the data directory shares its fate; use separate storage for real PITR\"",
                        archive_dir.display()
                    ),
                );
            }
            let key = wal_archive_key(&config, &db_dir, db.engine().is_encrypted())?;
            Some((archive_dir.clone(), key))
        }
        None => None,
    };
    let evp_listener = TcpListener::bind((config.host.as_str(), config.port))?;
    let addr = evp_listener.local_addr()?;
    let http_listener = match config.http_port {
        Some(port) => Some(TcpListener::bind((config.host.as_str(), port))?),
        None => None,
    };
    let http_addr = http_listener.as_ref().map(|l| l.local_addr()).transpose()?;
    let pg_listener = match config.pg_port {
        Some(port) => Some(TcpListener::bind((config.host.as_str(), port))?),
        None => None,
    };
    let pg_addr = pg_listener.as_ref().map(|l| l.local_addr()).transpose()?;
    let shutdown = Arc::new(AtomicBool::new(false));
    // Streaming blob store: creates <data_dir>/blobs, sweeps expired
    // incomplete uploads and crash orphans before serving.
    let blobs = blob::BlobStore::open(&config.data_dir)?;
    let db_handle = Arc::new(RwLock::new(db.clone()));
    let db_generation = Arc::new(AtomicU64::new(0));
    // Consensus node starts before any client listener accepts:
    // a node that cannot join the cluster must not take writes.
    let consensus_runtime = if config.consensus {
        Some(Arc::new(consensus::start_consensus(
            &config,
            db.clone(),
            db_handle.clone(),
            db_generation.clone(),
            encryption.clone(),
            &db_name,
        )?))
    } else {
        None
    };
    let consensus_addr = consensus_runtime
        .as_ref()
        .map(|runtime| runtime.listen_addr);
    // Multi-database registry: extra named databases under
    // <data_dir>/databases/ (refused in consensus mode, which
    // replicates the primary database only). See `multidb`.
    let databases = multidb::DatabaseRegistry::open(
        &config.data_dir,
        &db_name,
        encryption.clone(),
        config.max_record_bytes,
        !config.consensus,
    )?;
    static NEXT_INSTANCE_ID: AtomicU64 = AtomicU64::new(1);
    let replication_runtime = replication::ReplicationRuntime::new(&config)?;
    // SQL shard routing (coordinator) + shard node endpoint.
    // Both are opt-in; validate() refused consensus/replication
    // combinations and unsafe plaintext exposure. The node
    // endpoint wraps this server's primary database; its fence
    // persists in <data_dir>/shard-fence.txt (WP-6 format).
    let shard_router = shard_wiring::build_router(&config)?;
    if let Some(router) = &shard_router {
        let members = router.members();
        let remote: Vec<&str> = members
            .iter()
            .filter(|member| {
                let host = member
                    .addr
                    .rsplit_once(':')
                    .map(|(host, _)| host)
                    .unwrap_or(member.addr.as_str());
                !ServerConfig::host_is_loopback(host)
            })
            .map(|member| member.id.as_str())
            .collect();
        log(
            "info",
            "shard_routing_enabled",
            &format!(
                "epoch={} num_shards={} members={} tables={} msg=\"statements on declared sharded tables route to shard nodes on VZP/HTTP/PG; other statements execute locally\"",
                router.epoch(),
                router.shard_map().num_shards,
                members
                    .iter()
                    .map(|m| format!("{}={}", m.id, m.addr))
                    .collect::<Vec<_>>()
                    .join(","),
                router
                    .tables()
                    .iter()
                    .map(|t| format!("{}:{}", t.name, t.shard_key))
                    .collect::<Vec<_>>()
                    .join(",")
            ),
        );
        if !remote.is_empty() && !config.shard_tls_configured() {
            log(
                "warn",
                "shard_channel_plaintext_remote",
                &format!(
                    "members={} msg=\"SECURITY WARNING: the shard SQL channel is plaintext TCP; the shared secret is a gate, not encryption, so routed SQL and data to non-loopback members cross the network readable. Use a trusted private network\"",
                    remote.join(",")
                ),
            );
        }
    }
    // 2PC recovery: re-drive in-doubt coordinator decisions from
    // a previous run (presumed-abort for intent-only gids) until
    // every participant acks. Runs in the background so a down
    // shard node does not block startup; unresolved gids stay
    // in-doubt and are retried with backoff.
    if let Some(router) = &shard_router {
        let router = Arc::clone(router);
        let local = Arc::clone(&db);
        std::thread::spawn(move || {
            let mut delay = std::time::Duration::from_secs(1);
            loop {
                match router.recover_in_doubt(Some(&local)) {
                    Ok(report) => {
                        for gid in &report.resolved {
                            log(
                                "info",
                                "shard_2pc_recovered",
                                &format!(
                                    "gid={gid} msg=\"in-doubt decision re-driven and closed\""
                                ),
                            );
                        }
                        if report.unresolved.is_empty() {
                            return;
                        }
                        for (gid, why) in &report.unresolved {
                            log(
                                "warn",
                                "shard_2pc_in_doubt",
                                &format!("gid={gid} error={why} msg=\"still in-doubt; retrying\""),
                            );
                        }
                    }
                    Err(e) => {
                        log(
                            "warn",
                            "shard_2pc_recovery_failed",
                            &format!("error={} msg=\"retrying\"", e.message),
                        );
                    }
                }
                std::thread::sleep(delay);
                delay = (delay * 2).min(std::time::Duration::from_secs(60));
            }
        });
    }
    let shard_node_server = match (&config.shard_node_id, &config.shard_node_listen) {
        (Some(node_id), Some(listen)) => {
            let secret = shard_wiring::resolve_shard_secret(&config)?;
            if secret.is_none() {
                log(
                    "warn",
                    "shard_node_open_no_secret",
                    &format!(
                        "node={node_id} listen={listen} msg=\"SECURITY WARNING: shard node endpoint has no shared secret; anyone who can reach it gets full SQL access to this node's database (loopback development only)\""
                    ),
                );
            }
            let node_tls = if config.shard_tls_configured() {
                Some(tls::load_server_config_with_client_auth(
                    config.shard_tls_cert.as_deref().unwrap(),
                    config.shard_tls_key.as_deref().unwrap(),
                    config.shard_tls_ca.as_deref(),
                    true,
                )?)
            } else {
                None
            };
            let node = Arc::new(shard_router::ShardSqlNode::new(
                node_id.clone(),
                db.clone(),
                shard_router::ShardSqlNodeOptions {
                    secret,
                    tls: node_tls,
                    fence_file: Some(config.data_dir.join("shard-fence.txt")),
                },
            )?);
            // Generous IO timeout: pinned transaction connections
            // idle between statements must not be dropped by the
            // node while the client thinks.
            let server = shard_router::ShardSqlServer::start(
                node,
                listen,
                config.max_connections,
                Duration::from_secs(3600),
            )?;
            log(
                "info",
                "shard_node_listening",
                &format!(
                    "node={node_id} addr={} database={} mtls={}",
                    server.addr(),
                    db_name,
                    config.shard_tls_configured()
                ),
            );
            Some(server)
        }
        _ => None,
    };
    let shard_node_addr = shard_node_server.as_ref().map(|server| server.addr());
    let shared = Arc::new(Shared {
        db_handle,
        db_generation,
        instance_id: NEXT_INSTANCE_ID.fetch_add(1, Ordering::SeqCst),
        consensus: consensus_runtime,
        databases,
        auth,
        tokens: token_store,
        config,
        active_connections: AtomicUsize::new(0),
        metrics: Metrics::default(),
        started_at: Instant::now(),
        rest_txns: Mutex::new(HashMap::new()),
        blobs,
        rate_windows: Mutex::new(HashMap::new()),
        broadcast: Mutex::new(Vec::new()),
        next_subscriber: AtomicU64::new(1),
        tls: tls_config,
        tls_cert_path: tls_cert_path.clone(),
        wal_archive_last_error: Mutex::new(None),
        replication: replication_runtime,
        shard_router,
        shard_table_columns: Mutex::new(std::collections::HashMap::new()),
    });
    // Replication recovery + listener/follower before any client
    // listener accepts: a primary that cannot bind its
    // replication port, or a standby that cannot reconcile its
    // log, must not take writes/reads as if healthy.
    shared.replication.clone().start(&shared)?;
    log(
        "info",
        "server_listening",
        &format!(
            "addr={addr} http_addr={} pg_addr={} consensus_addr={} database={} protocol=VZP/1+HTTP/1.1+WS tls={} mtls={} wal_archive={}",
            http_addr
                .map(|a| a.to_string())
                .unwrap_or_else(|| "off".into()),
            pg_addr
                .map(|a| a.to_string())
                .unwrap_or_else(|| "off".into()),
            consensus_addr
                .map(|a| a.to_string())
                .unwrap_or_else(|| "off".into()),
            db.database_name(),
            if tls_cert_path.is_some() {
                "rustls"
            } else {
                "none-plain-tcp"
            },
            if shared.config.tls_require_client_cert {
                "required"
            } else if shared.config.tls_client_ca.is_some() {
                "optional"
            } else {
                "off"
            },
            shared
                .config
                .wal_archive_dir
                .as_ref()
                .map(|d| d.display().to_string())
                .unwrap_or_else(|| "off".into())
        ),
    );
    let mut joins = Vec::new();
    for (listener, kind) in [
        (Some(evp_listener), ListenerKind::Evp),
        (http_listener, ListenerKind::Http),
        (pg_listener, ListenerKind::Pg),
    ] {
        if let Some(listener) = listener {
            let shared = shared.clone();
            let shutdown = shutdown.clone();
            joins.push(std::thread::spawn(move || {
                accept_loop(listener, shared, shutdown, kind)
            }));
        }
    }
    if let Some((archive_dir, archive_key)) = wal_archive {
        let shared = shared.clone();
        let shutdown = shutdown.clone();
        let interval = Duration::from_secs(shared.config.wal_archive_interval_secs);
        joins.push(std::thread::spawn(move || {
            wal_archive_loop(shared, shutdown, archive_dir, interval, archive_key)
        }));
    }
    Ok(ServerHandle {
        addr,
        http_addr,
        pg_addr,
        consensus_addr,
        shard_node_addr,
        shard_node_server,
        shutdown,
        joins,
        db,
        shared,
        _dir_lock: Some(dir_lock),
    })
}

/// At-rest key for WAL archiving: frame LSNs in an encrypted WAL are
/// sealed, so the archiver needs the same key the engine opened
/// with (passphrase from config, or raw key from
/// `VAZI_ENCRYPTION_KEY_HEX`). Plaintext databases archive keyless.
fn wal_archive_key(
    config: &ServerConfig,
    db_dir: &Path,
    db_encrypted: bool,
) -> Result<Option<vazi_crypto::AeadKey>> {
    if !db_encrypted {
        return Ok(None);
    }
    if let Some(passphrase) = &config.encryption_passphrase {
        let header = vazi_storage::buffer_pool::read_enc_header(&db_dir.join("data.vazi"))?
            .ok_or_else(|| {
                VaziError::corrupt("database reports encrypted but has no encryption header")
            })?;
        return vazi_crypto::derive_key(passphrase, &header.salt, header.params).map(Some);
    }
    if let Ok(hex) = std::env::var("VAZI_ENCRYPTION_KEY_HEX") {
        if !hex.is_empty() {
            return vazi_crypto::key_from_hex(&hex).map(Some);
        }
    }
    Err(VaziError::invalid(
        "wal_archive_dir is set and the database is encrypted, but no encryption passphrase/key is available to the archiver",
    ))
}

fn now_micros_u64() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as u64)
        .unwrap_or(0)
}

/// Continuous WAL archiving thread: every interval, snapshot the
/// complete-frame prefix of `wal.log` into the archive directory
/// (see `backup::archive_wal_snapshot` for the format). Failures
/// are logged, counted in metrics, surfaced in health, and audited
/// — they never crash or block the server. On shutdown one final
/// archive attempt runs so clean stops lose nothing archivable.
fn wal_archive_loop(
    shared: Arc<Shared>,
    shutdown: Arc<AtomicBool>,
    archive_dir: PathBuf,
    interval: Duration,
    key: Option<vazi_crypto::AeadKey>,
) {
    // Seed from existing archive files so a restart does not
    // rewrite an unchanged snapshot.
    let mut last_archived = backup::latest_archived_range(&archive_dir);
    log(
        "info",
        "wal_archiving_started",
        &format!(
            "archive_dir={} interval_secs={} last_archived={:?}",
            archive_dir.display(),
            interval.as_secs(),
            last_archived
        ),
    );
    loop {
        // Sleep in slices so shutdown is prompt.
        let deadline = Instant::now() + interval;
        while Instant::now() < deadline && !shutdown.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(50));
        }
        wal_archive_once(&shared, &archive_dir, key.as_ref(), &mut last_archived);
        if shutdown.load(Ordering::SeqCst) {
            break;
        }
    }
    log("info", "wal_archiving_stopped", "");
}

fn wal_archive_once(
    shared: &Shared,
    archive_dir: &Path,
    key: Option<&vazi_crypto::AeadKey>,
    last_archived: &mut Option<(u64, u64)>,
) {
    // The WAL lives in the database directory (<data_dir>/db in
    // consensus mode, <data_dir> otherwise).
    let db_dir = shared.db().dir().to_path_buf();
    match backup::archive_wal_snapshot(&db_dir, archive_dir, key, last_archived) {
        Ok(Some(info)) => {
            shared
                .metrics
                .wal_archive_total
                .fetch_add(1, Ordering::Relaxed);
            shared
                .metrics
                .wal_archive_last_lsn
                .store(info.last_lsn, Ordering::Relaxed);
            shared
                .metrics
                .wal_archive_last_success_micros
                .store(now_micros_u64(), Ordering::Relaxed);
            *shared.wal_archive_last_error.lock().unwrap() = None;
            log(
                "info",
                "wal_archived",
                &format!(
                    "file={} lsn_range={}-{} bytes={}",
                    info.path.display(),
                    info.first_lsn,
                    info.last_lsn,
                    info.bytes
                ),
            );
        }
        Ok(None) => {
            // Nothing new to archive: archiver is healthy.
            shared
                .metrics
                .wal_archive_last_success_micros
                .store(now_micros_u64(), Ordering::Relaxed);
            *shared.wal_archive_last_error.lock().unwrap() = None;
        }
        Err(e) => {
            shared
                .metrics
                .wal_archive_errors_total
                .fetch_add(1, Ordering::Relaxed);
            shared
                .metrics
                .wal_archive_last_error_micros
                .store(now_micros_u64(), Ordering::Relaxed);
            *shared.wal_archive_last_error.lock().unwrap() = Some(e.message.clone());
            log(
                "error",
                "wal_archive_failed",
                &format!(
                    "archive_dir={} error=\"{e}\" msg=\"server keeps serving; PITR coverage is stale until archiving recovers\"",
                    archive_dir.display()
                ),
            );
            shared.audit(
                "backup",
                "vazi-server",
                "wal-archive",
                "failure",
                &e.message,
            );
        }
    }
}

fn accept_loop(
    listener: TcpListener,
    shared: Arc<Shared>,
    shutdown: Arc<AtomicBool>,
    kind: ListenerKind,
) {
    for stream in listener.incoming() {
        if shutdown.load(Ordering::SeqCst) {
            break;
        }
        match stream {
            Ok(stream) => {
                shared
                    .metrics
                    .connections_total
                    .fetch_add(1, Ordering::Relaxed);
                let active = shared.active_connections.fetch_add(1, Ordering::SeqCst) + 1;
                if active > shared.config.max_connections {
                    shared.active_connections.fetch_sub(1, Ordering::SeqCst);
                    log(
                        "warn",
                        "connection_rejected",
                        &format!("reason=max_connections active={active} kind={kind:?}"),
                    );
                    if kind == ListenerKind::Evp && shared.tls.is_none() {
                        let mut stream = ConnStream::plain(stream);
                        let _ = send_error(
                            &mut stream,
                            ErrorCode::ProtocolError.as_u32(),
                            "server at max_connections; try again later",
                            true,
                        );
                    }
                    continue;
                }
                let shared = shared.clone();
                std::thread::spawn(move || {
                    // Bound the pre-auth phase (TLS handshake, PG
                    // startup) even if the operator disabled the
                    // idle timeout: a handshake never legitimately
                    // takes longer than this, and unbounded pre-auth
                    // sockets are a slow-loris slot exhaustion.
                    let handshake_timeout = shared
                        .config
                        .read_timeout()
                        .unwrap_or(Duration::from_secs(30))
                        .min(Duration::from_secs(30));
                    let _ = stream.set_read_timeout(Some(handshake_timeout));
                    let _ = stream.set_write_timeout(Some(handshake_timeout));
                    let peer = stream
                        .peer_addr()
                        .map(|a| a.to_string())
                        .unwrap_or_else(|_| "?".into());
                    // Phase B: TLS wrap (handshake) before protocol code.
                    // PG-wire has its own SSLRequest negotiation, handled
                    // inside pg::handle_pg_connection with the raw socket.
                    let result = match kind {
                        ListenerKind::Pg => pg::handle_pg_connection(stream, &shared),
                        ListenerKind::Evp | ListenerKind::Http => {
                            let conn = match &shared.tls {
                                Some(tls_config) => {
                                    match ConnStream::accept_tls(stream, tls_config.clone()) {
                                        Ok(conn) => {
                                            // Subject/fingerprint are logged in
                                            // accept_tls (covers PG-wire too);
                                            // count VZP/HTTP here.
                                            if conn.client_cert_info().is_some() {
                                                shared
                                                    .metrics
                                                    .mtls_connections_total
                                                    .fetch_add(1, Ordering::Relaxed);
                                            }
                                            conn
                                        }
                                        Err(e) => {
                                            log(
                                                "info",
                                                "tls_handshake_failed",
                                                &format!("peer={peer} kind={kind:?} error=\"{e}\""),
                                            );
                                            shared
                                                .active_connections
                                                .fetch_sub(1, Ordering::SeqCst);
                                            return;
                                        }
                                    }
                                }
                                None => ConnStream::plain(stream),
                            };
                            // Handshake done: the write cap was for
                            // the handshake flight only; large
                            // results to slow clients must not be
                            // cut at 30s. Reads stay bounded by the
                            // configured timeout in the handlers.
                            let _ = conn.set_write_timeout(None);
                            match kind {
                                ListenerKind::Evp => handle_connection(conn, &shared),
                                _ => http::handle_http_connection(conn, &shared),
                            }
                        }
                    };
                    if let Err(e) = result {
                        log(
                            "info",
                            "client_disconnected",
                            &format!("peer={peer} kind={kind:?} error=\"{e}\""),
                        );
                    }
                    shared.active_connections.fetch_sub(1, Ordering::SeqCst);
                });
            }
            Err(e) => {
                if shutdown.load(Ordering::SeqCst) {
                    break;
                }
                log("error", "accept_failed", &format!("error=\"{e}\""));
            }
        }
    }
}

// --- graceful shutdown on SIGINT/SIGTERM (Unix, std-only FFI) -------------
static SIGNAL_SHUTDOWN: AtomicBool = AtomicBool::new(false);

#[cfg(unix)]
extern "C" fn on_signal(_signum: i32) {
    SIGNAL_SHUTDOWN.store(true, Ordering::SeqCst);
}

#[cfg(unix)]
fn install_signal_handlers() {
    extern "C" {
        fn signal(signum: i32, handler: usize) -> usize;
    }
    unsafe {
        signal(2, on_signal as *const () as usize); // SIGINT
        signal(15, on_signal as *const () as usize); // SIGTERM
    }
}

/// Serve in the foreground until SIGINT/SIGTERM (Unix) — used by the
/// `vazi-server` binary and `vazi server start`.
pub fn serve_forever(config: ServerConfig) -> Result<()> {
    let handle = start(config)?;
    #[cfg(unix)]
    install_signal_handlers();
    while !SIGNAL_SHUTDOWN.load(Ordering::SeqCst) {
        std::thread::sleep(Duration::from_millis(100));
    }
    log("info", "shutdown_signal", "");
    handle.shutdown();
    Ok(())
}

// ---------------------------------------------------------------------------
// Connection handling
// ---------------------------------------------------------------------------

struct Connection {
    /// Peer IP for auth failure rate limiting.
    peer_ip: Option<String>,
    hello: Option<Hello>,
    /// Database selected in HELLO (None = primary).
    database: Option<String>,
    username: Option<String>,
    role: Option<Role>,
    session: Option<Session>,
    /// Consensus routing state for this connection's session.
    router: Option<consensus::RouterState>,
    prepared: HashMap<u64, String>,
    next_prepared: u64,
}

impl Connection {
    fn identity(&self) -> Identity {
        Identity {
            name: self.username.clone().unwrap_or_else(|| "unknown".into()),
            role: self.role.unwrap_or(Role::ReadOnly),
            kind: if self.username.as_deref() == Some("anonymous") {
                "anonymous"
            } else {
                "user"
            },
        }
    }

    /// (Re)create the router after authentication, carrying the
    /// identity and schema pin from HELLO.
    fn init_router(&mut self, shared: &Shared) {
        let hello = self.hello.as_ref().expect("hello before router");
        let identity = match (&self.username, self.role) {
            (Some(username), Some(role)) => Some(Identity {
                name: username.clone(),
                role,
                kind: if username == "anonymous" {
                    "anonymous"
                } else {
                    "user"
                },
            }),
            _ => None,
        };
        self.router = Some(
            consensus::RouterState::new(
                &hello.client_name,
                identity,
                hello.schema_revision,
                hello.allow_retired,
                shared.db_generation.load(Ordering::SeqCst),
            )
            .with_database(self.database.clone()),
        );
    }
}

fn send_error(stream: &mut ConnStream, code: u32, message: &str, fatal: bool) -> Result<()> {
    let payload = ErrorMessage {
        code,
        message: message.to_string(),
        fatal,
    }
    .encode();
    write_frame(stream, msg::ERROR, &payload)
}

fn handle_connection(mut stream: ConnStream, shared: &Shared) -> Result<()> {
    let _ = stream.set_nodelay();
    let mut conn = Connection {
        peer_ip: stream.peer_addr().ok().map(|a| a.ip().to_string()),
        hello: None,
        database: None,
        username: None,
        role: None,
        session: None,
        router: None,
        prepared: HashMap::new(),
        next_prepared: 1,
    };
    // Total pre-auth budget: the per-read timeout alone lets a
    // peer hold a connection slot forever by trickling PINGs or
    // failed AUTHs just inside the idle cap. Authentication must
    // complete within 30s and 32 frames of connecting (HELLO +
    // AUTH is 2; the slack covers a few failed attempts, which
    // the auth failure limiter also bounds).
    let connected_at = Instant::now();
    let mut pre_auth_frames = 0u32;
    loop {
        if conn.username.is_none() && !shared.config.allow_anonymous {
            pre_auth_frames += 1;
            if pre_auth_frames > 32 || connected_at.elapsed() > Duration::from_secs(30) {
                let _ = send_error(
                    &mut stream,
                    ErrorCode::AuthenticationFailed.as_u32(),
                    "authentication did not complete in time; reconnect and authenticate promptly",
                    true,
                );
                break;
            }
        }
        // Pre-auth frames (HELLO/AUTH) are tiny; cap them far below
        // max_frame so an unauthenticated peer cannot make the
        // server buffer a media-sized frame before proving identity.
        // Pre-auth reads keep a hard 30s cap even when the operator
        // disabled the idle timeout; after AUTH the configured
        // timeout (possibly disabled) applies.
        let _ = stream.set_read_timeout(if conn.username.is_none() {
            Some(
                shared
                    .config
                    .read_timeout()
                    .unwrap_or(Duration::from_secs(30))
                    .min(Duration::from_secs(30))
                    // Remaining total pre-auth budget (see above).
                    .min(
                        Duration::from_secs(30)
                            .saturating_sub(connected_at.elapsed())
                            .max(Duration::from_millis(1)),
                    ),
            )
        } else {
            shared.config.read_timeout()
        });
        let frame_cap = if conn.username.is_none() && !shared.config.allow_anonymous {
            shared.config.max_frame.min(64 * 1024)
        } else {
            shared.config.max_frame
        };
        let frame = match read_frame(&mut stream, frame_cap) {
            Ok(Some(frame)) => frame,
            Ok(None) => break, // clean EOF
            Err(e) => {
                let _ = send_error(&mut stream, e.code.as_u32(), &e.message, true);
                break;
            }
        };
        match dispatch(
            &mut stream,
            shared,
            &mut conn,
            frame.msg_type,
            &frame.payload,
        ) {
            Ok(true) => continue,
            Ok(false) => break, // BYE
            Err(e) => {
                shared.metrics.error();
                let fatal =
                    e.code == ErrorCode::ProtocolError || e.code == ErrorCode::UnsupportedVersion;
                let _ = send_error(&mut stream, e.code.as_u32(), &e.message, fatal);
                if fatal {
                    break;
                }
            }
        }
    }
    if let Some(mut session) = conn.session.take() {
        session.disconnect(); // rolls back open txn, releases lease
    }
    Ok(())
}

/// Returns Ok(false) when the connection should close (BYE).
fn dispatch(
    stream: &mut ConnStream,
    shared: &Shared,
    conn: &mut Connection,
    msg_type: u8,
    payload: &[u8],
) -> Result<bool> {
    match msg_type {
        msg::HELLO => {
            if conn.hello.is_some() {
                return Err(protocol_error("duplicate HELLO"));
            }
            let hello = Hello::decode(payload)?;
            if hello.min_version > hello.max_version
                || hello.max_version < MIN_SUPPORTED_VERSION
                || hello.min_version > MAX_SUPPORTED_VERSION
            {
                return Err(VaziError::new(
                    ErrorCode::UnsupportedVersion,
                    format!(
                        "no common VZP version: client {}..={}, server {}..={}",
                        hello.min_version,
                        hello.max_version,
                        MIN_SUPPORTED_VERSION,
                        MAX_SUPPORTED_VERSION
                    ),
                ));
            }
            if hello.client_name.trim().is_empty() || hello.client_version.trim().is_empty() {
                return Err(VaziError::invalid(
                    "client_name and client_version are required in HELLO",
                ));
            }
            // Multi-database: HELLO may name the primary or any
            // registered extra database; unknown names rejected.
            let selected_db = shared.db_named(Some(&hello.database))?;
            conn.database = if hello.database.is_empty() {
                None
            } else {
                Some(hello.database.clone())
            };
            let negotiated = hello.max_version.min(MAX_SUPPORTED_VERSION);
            conn.hello = Some(hello);
            let mut hello_ok = HelloOk {
                negotiated_version: negotiated,
                server_name: SERVER_NAME.to_string(),
                server_version: env!("CARGO_PKG_VERSION").to_string(),
                database: selected_db.database_name().to_string(),
                active_revision: selected_db.active_schema_revision().map(|r| r.id.0),
                auth_required: !shared.config.allow_anonymous,
                max_frame: shared.config.max_frame as u32,
                pinned_revision: None,
                lease_id: None,
                role: None,
            };
            if shared.config.allow_anonymous {
                conn.username = Some("anonymous".to_string());
                conn.role = Some(Role::Admin);
                let session = open_session(shared, conn)?;
                hello_ok.pinned_revision = session.schema_revision().map(|r| r.0);
                hello_ok.lease_id = session.lease_id();
                hello_ok.role = Some(Role::Admin);
                conn.session = Some(session);
                conn.init_router(shared);
            }
            write_frame(stream, msg::HELLO_OK, &hello_ok.encode())?;
            Ok(true)
        }
        msg::AUTH => {
            let hello = conn
                .hello
                .as_ref()
                .ok_or_else(|| protocol_error("AUTH before HELLO"))?;
            let _ = hello;
            if conn.session.is_some() {
                return Err(protocol_error("already authenticated"));
            }
            let mut r = Reader::new(payload);
            let username = r.string()?;
            let password = r.string()?;
            r.finish()?;
            let role = match shared
                .auth
                .verify_from(&username, &password, conn.peer_ip.as_deref())
            {
                Ok(role) => role,
                Err(e) => {
                    // Audit genuine credential failures only: a
                    // rate-limited flood must not become an
                    // audit-log flooding vector.
                    if e.code == ErrorCode::AuthenticationFailed {
                        shared.audit("auth", &username, "evp_login", "failure", "");
                    }
                    return Err(e);
                }
            };
            shared.audit(
                "auth",
                &username,
                "evp_login",
                "success",
                &format!("role={}", role.as_str()),
            );
            // Check database access BEFORE marking the connection
            // authenticated: a refused AUTH must leave the
            // connection in the pre-auth state (frame cap, read
            // deadline, frame budget), not half-authenticated.
            if let Some(database) = &conn.database {
                let identity = Identity {
                    name: username.clone(),
                    role,
                    kind: "user",
                };
                shared.check_database_access(&identity, database)?;
            }
            conn.username = Some(username.clone());
            conn.role = Some(role);
            let session = match open_session(shared, conn) {
                Ok(session) => session,
                Err(e) => {
                    conn.username = None;
                    conn.role = None;
                    return Err(e);
                }
            };
            let auth_ok = AuthOk {
                username: username.clone(),
                role,
                pinned_revision: session.schema_revision().map(|r| r.0),
                lease_id: session.lease_id(),
            };
            conn.session = Some(session);
            conn.init_router(shared);
            log(
                "info",
                "client_authenticated",
                &format!(
                    "username={username} role={} revision={:?}",
                    role.as_str(),
                    auth_ok.pinned_revision
                ),
            );
            write_frame(stream, msg::AUTH_OK, &auth_ok.encode())?;
            Ok(true)
        }
        msg::BYE => {
            let r = Reader::new(payload);
            r.finish()?;
            if let Some(mut session) = conn.session.take() {
                session.disconnect();
            }
            write_frame(stream, msg::BYE_OK, &[])?;
            Ok(false)
        }
        msg::PING => {
            let mut r = Reader::new(payload);
            let nonce = r.u64()?;
            r.finish()?;
            // Heartbeat renews the lease (Phase 6).
            let (pinned, lease) = match &mut conn.session {
                Some(session) => {
                    session.heartbeat()?;
                    (session.schema_revision().map(|r| r.0), session.lease_id())
                }
                None => (None, None),
            };
            let mut w = Writer::new();
            w.u64(nonce).opt_u64(pinned).opt_u64(lease);
            write_frame(stream, msg::PONG, &w.buf)?;
            Ok(true)
        }
        msg::QUERY
        | msg::PREPARE
        | msg::EXECUTE
        | msg::BEGIN
        | msg::COMMIT
        | msg::ROLLBACK
        | msg::CLOSE_PREPARED => {
            if conn.hello.is_none() {
                return Err(protocol_error("message before HELLO"));
            }
            if conn.session.is_none() {
                return Err(VaziError::new(
                    ErrorCode::AuthenticationFailed,
                    "AUTH required before queries",
                ));
            }
            // Revocation takes effect on open connections: a
            // deleted user / changed role stops here.
            if !shared.identity_still_valid(&conn.identity()) {
                return Err(VaziError::new(
                    ErrorCode::AuthenticationFailed,
                    "identity is no longer valid (user deleted or role changed); reconnect",
                ));
            }
            handle_query_message(stream, shared, conn, msg_type, payload)?;
            Ok(true)
        }
        other => Err(protocol_error(format!("unknown message type {other}"))),
    }
}

fn open_session(shared: &Shared, conn: &Connection) -> Result<Session> {
    let hello = conn.hello.as_ref().expect("hello before session");
    let db = shared.db_named(conn.database.as_deref())?;
    let mut options = ConnectOptions::new(&hello.client_name, &hello.client_version);
    options.database = Some(db.database_name().to_string());
    options.schema_revision = hello.schema_revision.map(RevisionId);
    options.allow_retired = hello.allow_retired;
    options.lease_ttl_millis = shared.config.lease_ttl_millis;
    let mut session = db.connect(options)?;
    if !shared.databases.is_registered(db.database_name(), &db) {
        session.disconnect();
        return Err(VaziError::new(
            ErrorCode::UndefinedTable,
            format!(
                "database {:?} was dropped while the session was opening",
                db.database_name()
            ),
        ));
    }
    if let (Some(username), Some(role)) = (&conn.username, conn.role) {
        session.set_identity(username, role == Role::Admin);
    }
    Ok(session)
}

/// Minimum role a statement needs. EXPLAIN ANALYZE executes its inner
/// statement, so it inherits the inner requirement.
///
/// This match is deliberately exhaustive with NO wildcard default:
/// a new `Statement` variant must be classified here explicitly
/// (compile error) instead of silently inheriting ReadOnly — the
/// old `_ => ReadOnly` default let readonly users run TRUNCATE and
/// CALL (procedure bodies write). Classification:
/// - Admin: DDL, GRANT/REVOKE, VACUUM/ANALYZE, COPY, TRUNCATE
///   (mass delete + CASCADE/RESTART IDENTITY; no grantable
///   TRUNCATE privilege exists), trigger-body-only statements.
/// - ReadWrite: INSERT/UPDATE/DELETE, CALL (bodies are DML/SELECT
///   only, validated at CREATE PROCEDURE, and grant-checked per
///   body statement), SELECT .. FOR UPDATE/SHARE (locking),
///   EXECUTE of a prepared statement (its text is not re-derived
///   here, so it stays write-class as before).
/// - ReadOnly: plain SELECT, SHOW/DESCRIBE, transaction/session
///   control, cursors, session-local SET (except
///   `strict_permissions`, which is Admin and also checked in the
///   engine).
fn required_role(stmt: &Statement) -> Role {
    match stmt {
        Statement::CreateTable { .. }
        | Statement::CreateTableAs { .. }
        | Statement::Truncate { .. }
        | Statement::CreatePartition { .. }
        | Statement::DropTable { .. }
        | Statement::AlterTable { .. }
        | Statement::CreateIndex { .. }
        | Statement::DropIndex { .. }
        | Statement::CreateView { .. }
        | Statement::DropView { .. }
        | Statement::Vacuum { .. }
        | Statement::Grant { .. }
        | Statement::Revoke { .. }
        | Statement::CreateTrigger { .. }
        | Statement::DropTrigger { .. }
        | Statement::CreateSequence { .. }
        | Statement::DropSequence { .. }
        | Statement::AlterSequence { .. }
        | Statement::Copy { .. }
        | Statement::Analyze(_)
        | Statement::CreateSchema { .. }
        | Statement::DropSchema { .. }
        | Statement::CreatePolicy { .. }
        | Statement::DropPolicy { .. }
        | Statement::CreateFunction { .. }
        | Statement::DropFunction { .. }
        | Statement::CreateProcedure { .. }
        | Statement::DropProcedure { .. }
        | Statement::TriggerSetNew { .. }
        | Statement::TriggerReturn { .. } => Role::Admin,
        Statement::SetConfig { name, .. } if name.eq_ignore_ascii_case("strict_permissions") => {
            Role::Admin
        }
        Statement::Insert { .. }
        | Statement::Update { .. }
        | Statement::Delete { .. }
        | Statement::Call { .. }
        | Statement::ExecutePrepared { .. } => Role::ReadWrite,
        Statement::Select(select) if select.locking.is_some() => Role::ReadWrite,
        Statement::Prepare { statement, .. } => required_role(statement),
        Statement::Explain { inner, .. } => required_role(inner),
        Statement::Select(_)
        | Statement::Begin { .. }
        | Statement::Commit
        | Statement::Rollback
        | Statement::SetIsolation(_)
        | Statement::ShowTables
        | Statement::ShowTriggers
        | Statement::Describe(_)
        | Statement::ShowGrants(_)
        | Statement::Savepoint(_)
        | Statement::ReleaseSavepoint(_)
        | Statement::RollbackToSavepoint(_)
        | Statement::Deallocate(_)
        | Statement::DeclareCursor { .. }
        | Statement::FetchCursor { .. }
        | Statement::CloseCursor(_)
        | Statement::SetConfig { .. }
        | Statement::ShowConfig(_)
        | Statement::ShowSchemas
        | Statement::ShowPolicies(_)
        | Statement::ShowFunctions
        | Statement::ShowIndexes(_)
        | Statement::ShowForeignKeys(_)
        | Statement::ShowStats(_) => Role::ReadOnly,
    }
}

pub(crate) fn check_role(role: Role, sql: &str) -> Result<()> {
    // Database DDL is intercepted by the server layer (admin-only
    // check in `multidb`); the SQL parser does not know it.
    if multidb::parse_database_ddl(sql).is_some() {
        return Ok(());
    }
    for stmt in parse_all(sql)? {
        let needed = required_role(&stmt);
        let allowed = match role {
            Role::Admin => true,
            Role::ReadWrite => needed != Role::Admin,
            Role::ReadOnly => needed == Role::ReadOnly,
        };
        if !allowed {
            return Err(VaziError::new(
                ErrorCode::PermissionDenied,
                format!(
                    "role {} may not run this statement (requires {})",
                    role.as_str(),
                    needed.as_str()
                ),
            ));
        }
    }
    Ok(())
}

fn handle_query_message(
    stream: &mut ConnStream,
    shared: &Shared,
    conn: &mut Connection,
    msg_type: u8,
    payload: &[u8],
) -> Result<()> {
    let role = conn.role.unwrap_or(Role::ReadOnly);
    match msg_type {
        msg::QUERY => {
            let mut r = Reader::new(payload);
            let sql = r.string()?;
            let params = r.values()?;
            r.finish()?;
            if let Err(e) = check_role(role, &sql) {
                if e.code == ErrorCode::PermissionDenied {
                    shared.audit(
                        "permission",
                        conn.username.as_deref().unwrap_or("unknown"),
                        "statement_denied",
                        "failure",
                        &format!("role={}", role.as_str()),
                    );
                }
                return Err(e);
            }
            // Database DDL (CREATE/DROP DATABASE, GRANT ACCESS ...)
            // is handled by the server layer, admin only.
            if let Some(result) = shared.execute_database_ddl(&conn.identity(), &sql) {
                let result = result?;
                shared.metrics.query();
                let pinned = conn
                    .session
                    .as_ref()
                    .and_then(|s| s.schema_revision().map(|r| r.0));
                return send_result(stream, &result, pinned);
            }
            shared.metrics.query();
            let Connection {
                session, router, ..
            } = conn;
            let session = session.as_mut().expect("session checked");
            let router = router.as_mut().expect("router checked");
            // Routed for primary and extra databases alike:
            // consensus serves the primary only (extra databases
            // are refused there), replication logs per database.
            let result = shared.execute_routed(session, router, &sql, &params)?;
            send_result(stream, &result, session.schema_revision().map(|r| r.0))
        }
        msg::PREPARE => {
            let mut r = Reader::new(payload);
            let sql = r.string()?;
            r.finish()?;
            if let Err(e) = check_role(role, &sql) {
                if e.code == ErrorCode::PermissionDenied {
                    shared.audit(
                        "permission",
                        conn.username.as_deref().unwrap_or("unknown"),
                        "statement_denied",
                        "failure",
                        &format!("role={}", role.as_str()),
                    );
                }
                return Err(e);
            } // also validates syntax via parse_all
            let param_count = count_parameters(&sql);
            if param_count > vazi_protocol::MAX_PARAMETERS {
                return Err(VaziError::invalid(format!(
                    "statement has more than {} parameters",
                    vazi_protocol::MAX_PARAMETERS
                )));
            }
            // Bounded prepared-statement cache per connection
            // (count and total SQL bytes): PREPARE in a loop must
            // not grow server memory without limit.
            const MAX_PREPARED_PER_CONNECTION: usize = 1024;
            const MAX_PREPARED_BYTES_PER_CONNECTION: usize = 16 * 1024 * 1024;
            let prepared_bytes: usize = conn.prepared.values().map(|s| s.len()).sum();
            if conn.prepared.len() >= MAX_PREPARED_PER_CONNECTION
                || prepared_bytes.saturating_add(sql.len()) > MAX_PREPARED_BYTES_PER_CONNECTION
            {
                return Err(VaziError::new(
                    ErrorCode::RateLimited,
                    "too many prepared statements on this connection; CLOSE_PREPARED some first",
                ));
            }
            let id = conn.next_prepared;
            conn.next_prepared = conn.next_prepared.wrapping_add(1).max(1);
            conn.prepared.insert(id, sql);
            let mut w = Writer::new();
            w.u64(id).u32(param_count as u32);
            write_frame(stream, msg::PREPARED, &w.buf)
        }
        msg::EXECUTE => {
            let mut r = Reader::new(payload);
            let id = r.u64()?;
            let params = r.values()?;
            r.finish()?;
            let sql =
                conn.prepared.get(&id).cloned().ok_or_else(|| {
                    VaziError::invalid(format!("unknown prepared statement id {id}"))
                })?;
            if let Err(e) = check_role(role, &sql) {
                if e.code == ErrorCode::PermissionDenied {
                    shared.audit(
                        "permission",
                        conn.username.as_deref().unwrap_or("unknown"),
                        "statement_denied",
                        "failure",
                        &format!("role={}", role.as_str()),
                    );
                }
                return Err(e);
            }
            // Database DDL (CREATE/DROP DATABASE, GRANT ACCESS ...)
            // is handled by the server layer, admin only.
            if let Some(result) = shared.execute_database_ddl(&conn.identity(), &sql) {
                let result = result?;
                shared.metrics.query();
                let pinned = conn
                    .session
                    .as_ref()
                    .and_then(|s| s.schema_revision().map(|r| r.0));
                return send_result(stream, &result, pinned);
            }
            shared.metrics.query();
            let Connection {
                session, router, ..
            } = conn;
            let session = session.as_mut().expect("session checked");
            let router = router.as_mut().expect("router checked");
            // Routed for primary and extra databases alike:
            // consensus serves the primary only (extra databases
            // are refused there), replication logs per database.
            let result = shared.execute_routed(session, router, &sql, &params)?;
            send_result(stream, &result, session.schema_revision().map(|r| r.0))
        }
        msg::CLOSE_PREPARED => {
            let mut r = Reader::new(payload);
            let id = r.u64()?;
            r.finish()?;
            conn.prepared.remove(&id);
            send_ok(stream, "CLOSE_PREPARED", 0, conn)
        }
        msg::BEGIN => {
            let mut r = Reader::new(payload);
            let isolation = r.u8()?;
            r.finish()?;
            let sql = match isolation {
                0 => "BEGIN",
                1 => "BEGIN ISOLATION LEVEL READ COMMITTED",
                2 => "BEGIN ISOLATION LEVEL REPEATABLE READ",
                3 => "BEGIN ISOLATION LEVEL SERIALIZABLE",
                other => {
                    return Err(VaziError::invalid(format!(
                        "unknown isolation code {other} (0=default,1=read committed,2=repeatable read,3=serializable)"
                    )))
                }
            };
            let result = {
                let Connection {
                    session, router, ..
                } = conn;
                let session = session.as_mut().expect("session checked");
                let router = router.as_mut().expect("router checked");
                shared.execute_routed(session, router, sql, &[])?
            };
            send_ok(stream, &result.message, result.rows_affected, conn)
        }
        msg::COMMIT | msg::ROLLBACK => {
            let r = Reader::new(payload);
            r.finish()?;
            let sql = if msg_type == msg::COMMIT {
                "COMMIT"
            } else {
                "ROLLBACK"
            };
            let result = {
                let Connection {
                    session, router, ..
                } = conn;
                let session = session.as_mut().expect("session checked");
                let router = router.as_mut().expect("router checked");
                shared.execute_routed(session, router, sql, &[])?
            };
            send_ok(stream, &result.message, result.rows_affected, conn)
        }
        _ => unreachable!(),
    }
}

fn send_ok(
    stream: &mut ConnStream,
    message: &str,
    rows_affected: u64,
    conn: &Connection,
) -> Result<()> {
    let (pinned, in_txn) = match &conn.session {
        Some(s) => (
            s.schema_revision().map(|r| r.0),
            s.in_transaction()
                || conn
                    .router
                    .as_ref()
                    .map(|router| router.in_buffered_txn())
                    .unwrap_or(false),
        ),
        None => (None, false),
    };
    let mut w = Writer::new();
    w.string(message)
        .u64(rows_affected)
        .opt_u64(pinned)
        .bool(in_txn);
    write_frame(stream, msg::OK, &w.buf)
}

/// Result streaming: RESULT_BEGIN (columns), ROW_BATCH* (<=128 rows
/// each), RESULT_END (rows_affected, message, total rows, pin, txn).
fn send_result(
    stream: &mut ConnStream,
    result: &QueryResult,
    pinned_revision: Option<u64>,
) -> Result<()> {
    let mut w = Writer::new();
    w.u32(result.columns.len() as u32);
    for column in &result.columns {
        w.string(column);
    }
    write_frame(stream, msg::RESULT_BEGIN, &w.buf)?;
    // Batch by rows AND bytes: 128 media rows in one frame would
    // dwarf max_frame; one oversized row still goes alone.
    let mut batch: Vec<&Vec<Value>> = Vec::new();
    let mut batch_bytes = 4usize;
    for row in &result.rows {
        let row_bytes: usize = row
            .iter()
            .map(|v| 4 + vazi_types::encoded_value_len(v))
            .sum();
        if !batch.is_empty()
            && (batch.len() >= ROW_BATCH_SIZE || batch_bytes + row_bytes > ROW_BATCH_MAX_BYTES)
        {
            send_row_batch(stream, &batch)?;
            batch.clear();
            batch_bytes = 4;
        }
        batch.push(row);
        batch_bytes += row_bytes;
    }
    if !batch.is_empty() {
        send_row_batch(stream, &batch)?;
    }
    let mut w = Writer::new();
    w.u64(result.rows_affected)
        .string(&result.message)
        .u64(result.rows.len() as u64)
        .opt_u64(pinned_revision);
    write_frame(stream, msg::RESULT_END, &w.buf)
}

fn send_row_batch(stream: &mut ConnStream, batch: &[&Vec<Value>]) -> Result<()> {
    let mut w = Writer::new();
    w.u32(batch.len() as u32);
    for row in batch {
        w.values(row);
    }
    write_frame(stream, msg::ROW_BATCH, &w.buf)
}

/// Values are re-exported for SDK/test convenience.
pub type WireValue = Value;

#[cfg(test)]
mod security_unit_tests {
    use super::*;

    #[test]
    fn log_fields_cannot_forge_lines() {
        let forged = "user=alice\nts_micros=0 level=info event=admin_created\r\x1b[31m";
        let clean = sanitize_log_fields(forged);
        assert!(!clean.contains('\n') && !clean.contains('\r'));
        assert!(!clean.chars().any(|c| c.is_control()));
        assert!(clean.contains("\\n"), "{clean}");
        // Ordinary fields pass through unchanged.
        assert_eq!(
            sanitize_log_fields("user=alice role=admin"),
            "user=alice role=admin"
        );
    }

    #[test]
    fn config_debug_redacts_secrets() {
        let config = ServerConfig {
            admin_password: Some("admin-secret-value".to_string()),
            encryption_passphrase: Some("passphrase-value".to_string()),
            shard_secret: Some("shard-secret-value".to_string()),
            ..Default::default()
        };
        let debug = format!("{config:?}");
        for secret in [
            "admin-secret-value",
            "passphrase-value",
            "shard-secret-value",
        ] {
            assert!(!debug.contains(secret), "{debug}");
        }
        assert!(debug.contains("<redacted>"), "{debug}");
    }

    #[test]
    fn crl_config_requires_its_ca() {
        let config = ServerConfig {
            tls_client_crl: Some(PathBuf::from("crl.pem")),
            ..Default::default()
        };
        assert!(config.validate().is_err());
        let config = ServerConfig {
            replication_tls_crl: Some(PathBuf::from("crl.pem")),
            ..Default::default()
        };
        assert!(config.validate().is_err());
    }
}
