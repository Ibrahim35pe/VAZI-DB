//! Consensus mode: route server writes through Raft
//! (`vazi-consensus`) instead of executing them locally.
//!
//! Design (see docs/CONSENSUS_HA.md for the operator contract):
//!
//! * Autocommit writes are validated deterministic, role- and
//!   grant-checked on the receiving node, encoded with their bound
//!   parameters and authenticated actor (`sql::encode_command`),
//!   and proposed to the Raft leader (followers forward). The
//!   client is acknowledged only after majority commit + leader
//!   apply; the structured apply result (message, rows_affected,
//!   RETURNING rows) is returned to the client.
//! * Autocommit reads run a ReadIndex-style barrier first
//!   (quorum-confirmed leader commit index, then wait for the
//!   local applied index to cover it) and execute locally with
//!   full fidelity: read-your-writes holds on any node.
//! * Explicit transactions execute locally inside a local
//!   transaction (real results, constraint checks, read-your-
//!   writes) while buffering the encoded write commands. COMMIT
//!   rolls the local transaction back and proposes the buffer as
//!   one atomic Raft batch; the batch applies all-or-nothing on
//!   every node. DDL/GRANT inside an explicit transaction is
//!   rejected clearly (autocommit DDL replicates fine).
//! * Session-local state (TEMP tables, cursors, SET, plain
//!   EXPLAIN, VACUUM/ANALYZE maintenance) stays local and is
//!   never replicated. Statements that cannot replicate safely
//!   (SQL-level PREPARE/EXECUTE, server-path COPY, EXPLAIN
//!   ANALYZE of a write, volatile functions) are rejected with a
//!   clear error — never silently executed locally.
//!
//! Non-consensus mode bypasses all of this: `execute_routed`
//! calls `Session::execute` exactly as before.

use crate::{check_role, log, Identity, ServerConfig, Shared};
use std::collections::{HashMap, HashSet};
use std::net::{SocketAddr, TcpListener};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use vazi_consensus::identity::IdentityConfig;
use vazi_consensus::sql::{
    decode_batch_results, decode_result, encode_command, parse_apply_error, validate_write,
    ReopenConfig, SqlApplier,
};
use vazi_consensus::tls_transport::{
    serve_tls_until, TlsIdentity, TlsPooledTransport, TlsTransportConfig,
};
use vazi_consensus::transport::{serve_pooled_until, split_host_port};
use vazi_consensus::{
    Applier, ClusterConfig, LogIndex, Node, NodeStatus, PoolConfig, PooledTcpTransport,
    ProposeError, ServeConfig, Transport,
};
use vazi_core::{ErrorCode, Result, VaziError};
use vazi_protocol::Role;
use vazi_sql::{parse_all, QueryResult, Session, Statement, VaziDb};
use vazi_types::Value;

/// Encoded-command ceiling: the consensus wire frame cap is
/// 320 MiB; leave headroom for envelope/log framing. A single
/// 128 MiB media value fits; a batch of several may not and is
/// rejected clearly instead of failing mid-replication.
const MAX_ENCODED_COMMAND_BYTES: usize = 300 * 1024 * 1024;

pub(crate) struct ConsensusRuntime {
    node: Node,
    timeout: Duration,
    pub listen_addr: SocketAddr,
    shutdown: Arc<AtomicBool>,
    serve_join: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl ConsensusRuntime {
    pub fn status(&self) -> NodeStatus {
        self.node.status()
    }

    pub fn shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
        // Wake the accept loop so it can observe the flag.
        let _ = std::net::TcpStream::connect(crate::wake_addr(self.listen_addr));
        if let Some(join) = self.serve_join.lock().unwrap().take() {
            let _ = join.join();
        }
        self.node.shutdown();
    }
}

/// Applier wrapper: delegates to `SqlApplier` and, after a
/// snapshot restore swaps the database directory, publishes the
/// new database handle to the server (bumping the generation so
/// long-lived sessions re-open instead of reading the superseded
/// copy).
struct ServerApplier {
    inner: SqlApplier,
    db_handle: Arc<RwLock<Arc<VaziDb>>>,
    generation: Arc<AtomicU64>,
}

impl Applier for ServerApplier {
    fn apply(&mut self, index: LogIndex, command: &[u8]) -> std::result::Result<Vec<u8>, String> {
        self.inner.apply(index, command)
    }
    fn apply_batch(
        &mut self,
        index: LogIndex,
        commands: &[Vec<u8>],
    ) -> std::result::Result<Vec<u8>, String> {
        self.inner.apply_batch(index, commands)
    }
    fn read(&mut self, command: &[u8]) -> std::result::Result<Vec<u8>, String> {
        self.inner.read(command)
    }
    fn snapshot(&mut self) -> std::result::Result<Vec<u8>, String> {
        self.inner.snapshot()
    }
    fn restore(&mut self, payload: &[u8], index: LogIndex) -> std::result::Result<(), String> {
        self.inner.restore(payload, index)?;
        *self.db_handle.write().unwrap() = self.inner.db();
        let generation = self.generation.fetch_add(1, Ordering::SeqCst) + 1;
        log(
            "warn",
            "consensus_snapshot_restored",
            &format!(
                "index={index} db_generation={generation} msg=\"database handle swapped; sessions re-open on next query\""
            ),
        );
        Ok(())
    }
    fn restore_from_snapshot_file(
        &mut self,
        path: &std::path::Path,
        index: LogIndex,
    ) -> std::result::Result<(), String> {
        self.inner.restore_from_snapshot_file(path, index)?;
        *self.db_handle.write().unwrap() = self.inner.db();
        let generation = self.generation.fetch_add(1, Ordering::SeqCst) + 1;
        log(
            "warn",
            "consensus_snapshot_restored",
            &format!(
                "index={index} db_generation={generation} streamed=true msg=\"database handle swapped; sessions re-open on next query\""
            ),
        );
        Ok(())
    }
    fn applied_index(&mut self) -> Option<LogIndex> {
        self.inner.applied_index()
    }
}

/// Parse `1=127.0.0.1:7701,2=node2.example:7702,...` peer lists.
/// Hostnames are accepted (Phase 3 WP-2/WP-9): the pooled
/// transport resolves DNS at connect time and re-resolves on
/// every new connection, so a peer that moves keeps working.
pub(crate) fn parse_consensus_peers(text: &str) -> Result<HashMap<u64, String>> {
    let mut peers = HashMap::new();
    for part in text.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let (id, addr) = part.split_once('=').ok_or_else(|| {
            VaziError::invalid(format!(
                "consensus_peers entry {part:?} is not id=host:port"
            ))
        })?;
        let id: u64 = id
            .trim()
            .parse()
            .map_err(|_| VaziError::invalid(format!("consensus peer id {id:?} is not a number")))?;
        if id == 0 {
            return Err(VaziError::invalid(
                "consensus peer id 0 is reserved for clients",
            ));
        }
        let addr = addr.trim().to_string();
        split_host_port(&addr).map_err(|e| {
            VaziError::invalid(format!(
                "consensus peer address {addr:?} is not host:port: {e}"
            ))
        })?;
        if peers.insert(id, addr).is_some() {
            return Err(VaziError::invalid(format!(
                "consensus peer id {id} listed twice"
            )));
        }
    }
    if peers.is_empty() {
        return Err(VaziError::invalid(
            "consensus_peers must list at least one member (id=host:port,...)",
        ));
    }
    Ok(peers)
}

fn load_consensus_secret(config: &ServerConfig) -> Result<Option<String>> {
    if let Some(path) = &config.consensus_secret_file {
        let secret = std::fs::read_to_string(path).map_err(|e| {
            VaziError::new(
                ErrorCode::Io,
                format!("cannot read consensus_secret_file {}: {e}", path.display()),
            )
        })?;
        let secret = secret.trim_end_matches(['\n', '\r']).to_string();
        if secret.is_empty() {
            return Err(VaziError::invalid("consensus_secret_file is empty"));
        }
        return Ok(Some(secret));
    }
    match std::env::var("VAZI_CONSENSUS_SECRET") {
        Ok(secret) if !secret.is_empty() => Ok(Some(secret)),
        _ => Ok(None),
    }
}

/// Start the Raft node for consensus mode. `db` is the already
/// opened state-machine database (`<data_dir>/db`); Raft state
/// lives in `<data_dir>/raft`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn start_consensus(
    config: &ServerConfig,
    db: Arc<VaziDb>,
    db_handle: Arc<RwLock<Arc<VaziDb>>>,
    generation: Arc<AtomicU64>,
    encryption: Option<vazi_sql::EncryptionKey>,
    database_name: &str,
) -> Result<ConsensusRuntime> {
    let id = config.consensus_id.ok_or_else(|| {
        VaziError::invalid("consensus mode needs consensus_id (config/env/--consensus-id)")
    })?;
    let listen: SocketAddr = config
        .consensus_listen
        .as_deref()
        .ok_or_else(|| {
            VaziError::invalid(
                "consensus mode needs consensus_listen (config/env/--consensus-listen)",
            )
        })?
        .parse()
        .map_err(|_| {
            VaziError::invalid(format!(
                "consensus_listen {:?} is not a socket address (host:port with an IP literal)",
                config.consensus_listen.as_deref().unwrap_or("")
            ))
        })?;
    let peers = parse_consensus_peers(config.consensus_peers.as_deref().ok_or_else(|| {
        VaziError::invalid("consensus mode needs consensus_peers (config/env/--consensus-peers)")
    })?)?;
    // Consensus mTLS identity (WP-9): all three settings or none.
    let tls_parts = [
        config.consensus_tls_cert.is_some(),
        config.consensus_tls_key.is_some(),
        config.consensus_identity_file.is_some(),
    ];
    if tls_parts.iter().any(|set| *set) && !tls_parts.iter().all(|set| *set) {
        return Err(VaziError::invalid(
            "consensus mTLS identity needs all of consensus_tls_cert, consensus_tls_key and consensus_identity_file (or none of them)",
        ));
    }
    let tls_configured = tls_parts.iter().all(|set| *set);
    // Secure default: without the shared secret (and without mTLS
    // identity) the consensus wire is plaintext and
    // unauthenticated (anyone reaching the port can propose
    // writes). That is loopback-only; a non-loopback listen
    // address or peer requires the secret (AEAD-sealed wire) or
    // mTLS identity, unless the operator explicitly opted into
    // insecure remote plaintext. A hostname peer is never trusted
    // to resolve to loopback.
    let consensus_secret = load_consensus_secret(config)?;
    let remote_consensus = !listen.ip().is_loopback()
        || peers.values().any(|addr| {
            split_host_port(addr)
                .map(|(host, _)| !ServerConfig::host_is_loopback(&host))
                .unwrap_or(true)
        });
    if remote_consensus
        && consensus_secret.is_none()
        && !tls_configured
        && !config.allow_insecure_plaintext_remote
    {
        return Err(VaziError::invalid(
            "refusing to start: consensus listen/peer address is not loopback and neither a consensus secret nor consensus mTLS identity is configured, so the consensus wire would be plaintext and unauthenticated. Set VAZI_CONSENSUS_SECRET or consensus_secret_file (same secret on every node), configure consensus_tls_cert/consensus_tls_key/consensus_identity_file, keep consensus on loopback, or explicitly set allow_insecure_plaintext_remote = true on a trusted private network",
        ));
    }
    // Bind first so a port clash fails startup before any client
    // listener accepts writes that cannot replicate.
    let listener = TcpListener::bind(listen).map_err(|e| {
        VaziError::new(
            ErrorCode::Io,
            format!("cannot bind consensus_listen {listen}: {e}"),
        )
    })?;
    let listen_addr = listener.local_addr()?;
    if let Some(own) = peers.get(&id) {
        let (own_host, own_port) = split_host_port(own).unwrap_or_default();
        // An IP-literal own address must match the bind exactly
        // (as before); a hostname own address can only be checked
        // by port here — peers resolve it themselves.
        let mismatch = own_port != 0
            && (own_port != listen_addr.port()
                || (own_host.parse::<std::net::IpAddr>().is_ok()
                    && own.parse::<SocketAddr>().ok() != Some(listen_addr)));
        if mismatch {
            return Err(VaziError::invalid(format!(
                "consensus_peers lists this node as {id}={own}, but consensus_listen is {listen_addr}"
            )));
        }
    }
    let timeout = Duration::from_secs(config.consensus_timeout_secs);
    let mut transport_peers = peers.clone();
    transport_peers.insert(id, listen_addr.to_string());
    // Pooled persistent transport (WP-2/WP-9): DNS hostnames,
    // connection reuse, bounded connections, reconnect backoff.
    // With mTLS identity configured the same pool runs over
    // rustls with fingerprint pinning, and the node enforces the
    // identity registry on every envelope.
    let pool_config = PoolConfig {
        connect_timeout: Duration::from_millis(500),
        io_timeout: timeout + Duration::from_secs(5),
        ..PoolConfig::default()
    };
    let (transport, identity_config, tls_server_config): (
        Arc<dyn Transport>,
        Option<IdentityConfig>,
        Option<Arc<rustls::ServerConfig>>,
    ) = if tls_configured {
        let identity = TlsIdentity::load(
            config.consensus_tls_cert.as_deref().unwrap(),
            config.consensus_tls_key.as_deref().unwrap(),
        )
        .map_err(|e| VaziError::invalid(format!("consensus TLS identity: {e}")))?;
        let identity_config =
            IdentityConfig::from_registry_file(config.consensus_identity_file.clone().unwrap())
                .map_err(|e| VaziError::invalid(format!("consensus identity registry: {e}")))?
                .with_own_fingerprint(identity.fingerprint());
        let mut tls_config =
            TlsTransportConfig::new(identity).with_registry(identity_config.shared_registry());
        tls_config.pool = pool_config;
        let server_config = tls_config
            .server_config()
            .map_err(|e| VaziError::invalid(format!("consensus TLS server config: {e}")))?;
        let transport = TlsPooledTransport::new(transport_peers, tls_config)
            .map_err(|e| VaziError::invalid(format!("consensus TLS transport: {e}")))?;
        (
            transport as Arc<dyn Transport>,
            Some(identity_config),
            Some(server_config),
        )
    } else {
        let transport = PooledTcpTransport::new(transport_peers, pool_config)
            .map_err(|e| VaziError::invalid(format!("consensus transport: {e}")))?;
        (transport as Arc<dyn Transport>, None, None)
    };
    let mut peer_ids: Vec<u64> = peers.keys().copied().collect();
    peer_ids.sort_unstable();
    let mut cfg = ClusterConfig::new(id, peer_ids, config.data_dir.join("raft"));
    cfg.peer_addrs = peers.clone();
    cfg.peer_addrs.insert(id, listen_addr.to_string());
    cfg.election_timeout_min_ms = config.consensus_election_timeout_min_ms;
    cfg.election_timeout_max_ms = config.consensus_election_timeout_max_ms;
    cfg.heartbeat_ms = config.consensus_heartbeat_ms;
    cfg.sync = config.consensus_sync;
    cfg.snapshot_threshold = config.consensus_snapshot_threshold;
    cfg.snapshot_retention = config.consensus_snapshot_retention;
    cfg.identity = identity_config;
    if let Some(secret) = &consensus_secret {
        cfg = cfg
            .with_secret(secret)
            .map_err(|e| VaziError::invalid(format!("consensus secret: {e}")))?;
    } else if tls_configured {
        log(
            "info",
            "consensus_mtls_identity",
            "msg=\"consensus channel is mTLS with per-node identity fingerprints; no shared secret configured (defence-in-depth layer off)\"",
        );
    } else {
        log(
            "warn",
            "consensus_insecure_no_auth",
            "msg=\"SECURITY WARNING: no VAZI_CONSENSUS_SECRET / consensus_secret_file: consensus wire is plaintext and anyone who can reach the consensus port can propose writes; loopback/trusted network only\"",
        );
    }
    let applier = SqlApplier::with_reopen_config(
        db,
        ReopenConfig {
            database_name: Some(database_name.to_string()),
            encryption,
            max_record_bytes: Some(config.max_record_bytes),
        },
    )
    .map_err(|e| VaziError::new(ErrorCode::Io, format!("consensus applier: {e}")))?;
    let joining = !cfg.peers.contains(&id);
    let node = Node::start(
        cfg,
        transport,
        Box::new(ServerApplier {
            inner: applier,
            db_handle,
            generation,
        }),
    )
    .map_err(|e| VaziError::new(ErrorCode::Io, format!("consensus node start: {e}")))?;
    let shutdown = Arc::new(AtomicBool::new(false));
    let serve_shutdown = shutdown.clone();
    let serve_node = node.clone();
    let serve_join = std::thread::spawn(move || match tls_server_config {
        Some(server_config) => serve_tls_until(
            listener,
            serve_node,
            server_config,
            ServeConfig::default(),
            Duration::from_secs(5),
            serve_shutdown,
        ),
        None => serve_pooled_until(listener, serve_node, ServeConfig::default(), serve_shutdown),
    });
    log(
        "info",
        "consensus_listening",
        &format!(
            "node={id} listen={listen_addr} peers={} joining_learner={joining} timeout_secs={} mtls_identity={tls_configured}",
            peers.len(),
            config.consensus_timeout_secs
        ),
    );
    Ok(ConsensusRuntime {
        node,
        timeout,
        listen_addr,
        shutdown,
        serve_join: Mutex::new(Some(serve_join)),
    })
}

// ---------------------------------------------------------------------------
// Per-connection routing state
// ---------------------------------------------------------------------------

struct TxnBuffer {
    /// Encoded write commands, proposed as one atomic batch at
    /// COMMIT. Reads/session statements are not buffered.
    commands: Vec<Vec<u8>>,
    /// (name, commands.len() at savepoint) in creation order.
    savepoints: Vec<(String, usize)>,
    /// A statement failed inside the transaction: only COMMIT
    /// (as rollback), ROLLBACK and ROLLBACK TO SAVEPOINT proceed.
    failed: bool,
    /// PG extended-protocol implicit batch transaction.
    implicit: bool,
}

/// Routing state carried alongside each server session (VZP
/// connection, REST transaction, PG connection, one HTTP query).
pub(crate) struct RouterState {
    buffer: Option<TxnBuffer>,
    /// Database this session runs on (None = primary). Used by
    /// leader-follower replication to log per database.
    database: Option<String>,
    /// Buffered explicit-transaction writes for replication mode.
    pub repl_buffer: Option<crate::replication::ReplTxnBuffer>,
    /// TEMP tables created by this session (lowercase names):
    /// session-local, never replicated.
    temp_tables: HashSet<String>,
    temp_on_commit_drop: HashSet<String>,
    /// Database generation the session was opened against; a
    /// snapshot restore bumps it and the session re-opens.
    generation: u64,
    /// SQL shard-routing session state (inert unless shard
    /// routing is configured; see `shard_wiring`).
    pub(crate) shard: crate::shard_wiring::ShardSessionState,
    client_name: String,
    identity: Option<Identity>,
    revision: Option<u64>,
    allow_retired: bool,
}

impl RouterState {
    pub fn new(
        client_name: &str,
        identity: Option<Identity>,
        revision: Option<u64>,
        allow_retired: bool,
        generation: u64,
    ) -> Self {
        RouterState {
            buffer: None,
            database: None,
            repl_buffer: None,
            temp_tables: HashSet::new(),
            temp_on_commit_drop: HashSet::new(),
            generation,
            shard: crate::shard_wiring::ShardSessionState::default(),
            client_name: client_name.to_string(),
            identity,
            revision,
            allow_retired,
        }
    }

    pub fn in_buffered_txn(&self) -> bool {
        self.buffer.is_some() || self.repl_buffer.is_some() || self.shard.in_txn()
    }

    pub fn with_database(mut self, database: Option<String>) -> Self {
        self.database = database;
        self
    }

    pub fn database(&self) -> Option<&str> {
        self.database.as_deref()
    }

    pub fn identity(&self) -> Option<&Identity> {
        self.identity.as_ref()
    }

    pub fn client_name(&self) -> &str {
        &self.client_name
    }

    pub fn revision(&self) -> Option<u64> {
        self.revision
    }

    pub fn allow_retired(&self) -> bool {
        self.allow_retired
    }

    pub fn has_temp_tables(&self) -> bool {
        !self.temp_tables.is_empty()
    }

    pub fn temp_table_names(&self) -> Vec<String> {
        self.temp_tables.iter().cloned().collect()
    }

    pub fn clear_temp_tables(&mut self) {
        self.temp_tables.clear();
        self.temp_on_commit_drop.clear();
    }

    /// Track session TEMP tables after a local statement (shared
    /// by consensus and replication routing).
    pub fn note_local_statement(&mut self, stmt: &Statement) {
        match stmt {
            Statement::CreateTable {
                name,
                temp: true,
                on_commit_drop,
                ..
            }
            | Statement::CreateTableAs {
                name,
                temp: true,
                on_commit_drop,
                ..
            } => {
                self.temp_tables.insert(name.to_ascii_lowercase());
                if *on_commit_drop {
                    self.temp_on_commit_drop.insert(name.to_ascii_lowercase());
                }
            }
            Statement::DropTable { name, .. } => {
                self.temp_tables.remove(&name.to_ascii_lowercase());
                self.temp_on_commit_drop.remove(&name.to_ascii_lowercase());
            }
            _ => {}
        }
    }

    pub(crate) fn role(&self) -> Role {
        self.identity
            .as_ref()
            .map(|identity| identity.role)
            .unwrap_or(Role::ReadOnly)
    }

    pub(crate) fn actor(&self) -> Option<(&str, bool)> {
        self.identity
            .as_ref()
            .map(|identity| (identity.name.as_str(), identity.role == Role::Admin))
    }
}

#[derive(Debug, PartialEq)]
pub(crate) enum Class {
    Read,
    Write {
        ddl: bool,
    },
    Begin,
    Commit,
    Rollback,
    Savepoint(String),
    ReleaseSavepoint(String),
    RollbackToSavepoint(String),
    /// Session-local execution; `barrier` = catch up to the
    /// leader commit index first (autocommit only).
    Local {
        barrier: bool,
    },
    Reject(String),
}

fn is_ddl(stmt: &Statement) -> bool {
    matches!(
        stmt,
        Statement::CreateTable { .. }
            | Statement::CreateTableAs { .. }
            | Statement::DropTable { .. }
            | Statement::AlterTable { .. }
            | Statement::CreateIndex { .. }
            | Statement::DropIndex { .. }
            | Statement::CreateView { .. }
            | Statement::DropView { .. }
            | Statement::CreateTrigger { .. }
            | Statement::DropTrigger { .. }
            | Statement::CreateSequence { .. }
            | Statement::DropSequence { .. }
            | Statement::AlterSequence { .. }
            | Statement::CreatePartition { .. }
            | Statement::Grant { .. }
            | Statement::Revoke { .. }
            // Schema/policy/function/procedure DDL mutates the
            // catalog exactly like table DDL: it must replicate
            // (consensus) / be refused on a standby (replication),
            // never execute locally only.
            | Statement::CreateSchema { .. }
            | Statement::DropSchema { .. }
            | Statement::CreatePolicy { .. }
            | Statement::DropPolicy { .. }
            | Statement::CreateFunction { .. }
            | Statement::DropFunction { .. }
            | Statement::CreateProcedure { .. }
            | Statement::DropProcedure { .. }
    )
}

pub(crate) fn classify(stmt: &Statement, router: &RouterState) -> Class {
    match stmt {
        Statement::Begin { .. } => Class::Begin,
        Statement::Commit => Class::Commit,
        Statement::Rollback => Class::Rollback,
        Statement::Savepoint(name) => Class::Savepoint(name.clone()),
        Statement::ReleaseSavepoint(name) => Class::ReleaseSavepoint(name.clone()),
        Statement::RollbackToSavepoint(name) => Class::RollbackToSavepoint(name.clone()),
        Statement::Select(_) | Statement::DeclareCursor { .. } => Class::Read,
        Statement::ShowTables
        | Statement::ShowTriggers
        | Statement::ShowGrants(_)
        | Statement::ShowSchemas
        | Statement::ShowPolicies(_)
        | Statement::ShowFunctions
        | Statement::ShowIndexes(_)
        | Statement::ShowForeignKeys(_)
        | Statement::Describe(_) => Class::Local { barrier: true },
        // A procedure body can write: CALL is a replicated write
        // (refused on a replication standby), never local-only.
        Statement::Call { .. } => Class::Write { ddl: false },
        Statement::Explain { analyze, inner, .. } => {
            if *analyze && !matches!(**inner, Statement::Select(_)) {
                Class::Reject(
                    "EXPLAIN ANALYZE of a write is not supported in consensus mode (it would execute locally); run the write itself so it replicates"
                        .to_string(),
                )
            } else if *analyze {
                Class::Read
            } else {
                Class::Local { barrier: true }
            }
        }
        Statement::Prepare { .. } | Statement::ExecutePrepared { .. } | Statement::Deallocate(_) => {
            Class::Reject(
                "SQL-level PREPARE/EXECUTE/DEALLOCATE is not supported in consensus mode; use the protocol-level prepared statements (VZP PREPARE, PG extended protocol) so the statement text is known and can replicate"
                    .to_string(),
            )
        }
        Statement::Copy { .. } => Class::Reject(
            "server-path COPY is not supported in consensus mode (the file exists on one node only); use PG COPY FROM STDIN, which replicates, or INSERT with parameters"
                .to_string(),
        ),
        Statement::CreateTable { name, temp, .. } if *temp => {
            let _ = name;
            Class::Local { barrier: false }
        }
        Statement::CreateTableAs { temp, .. } if *temp => Class::Local { barrier: true },
        Statement::DropTable { name, .. }
            if router.temp_tables.contains(&name.to_ascii_lowercase()) =>
        {
            Class::Local { barrier: false }
        }
        Statement::Insert { table, .. }
        | Statement::Update { table, .. }
        | Statement::Delete { table, .. }
            if router.temp_tables.contains(&table.to_ascii_lowercase()) =>
        {
            // Session-local temp-table DML. Barrier first in
            // autocommit so INSERT..SELECT from permanent tables
            // reads current data.
            Class::Local { barrier: true }
        }
        Statement::Truncate { tables, .. }
            if !tables.is_empty()
                && tables
                    .iter()
                    .all(|t| router.temp_tables.contains(&t.to_ascii_lowercase())) =>
        {
            Class::Local { barrier: false }
        }
        Statement::Insert { .. }
        | Statement::Update { .. }
        | Statement::Delete { .. }
        | Statement::Truncate { .. } => Class::Write { ddl: false },
        _ if is_ddl(stmt) => Class::Write { ddl: true },
        // SET/SHOW config, isolation, cursors fetch/close, VACUUM,
        // ANALYZE (node-local maintenance/statistics), and any
        // future session statement: local execution. VACUUM and
        // ANALYZE change only this node's physical layout/stats,
        // never logical data; see docs.
        _ => Class::Local { barrier: false },
    }
}

/// Identifiers appearing outside string literals/quoted idents,
/// lowercased. Used to refuse replicated writes that reference
/// session TEMP tables (they exist on one node only).
fn bare_identifiers(sql: &str) -> HashSet<String> {
    let mut out = HashSet::new();
    let chars: Vec<char> = sql.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        match chars[i] {
            '\'' => {
                i += 1;
                while i < chars.len() {
                    if chars[i] == '\'' {
                        if chars.get(i + 1) == Some(&'\'') {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            '"' => {
                i += 1;
                while i < chars.len() && chars[i] != '"' {
                    i += 1;
                }
                i += 1;
            }
            '-' if chars.get(i + 1) == Some(&'-') => {
                while i < chars.len() && chars[i] != '\n' {
                    i += 1;
                }
            }
            '/' if chars.get(i + 1) == Some(&'*') => {
                i += 2;
                while i + 1 < chars.len() && !(chars[i] == '*' && chars[i + 1] == '/') {
                    i += 1;
                }
                i = (i + 2).min(chars.len());
            }
            c if c.is_alphabetic() || c == '_' => {
                let start = i;
                while i < chars.len() && (chars[i].is_alphanumeric() || chars[i] == '_') {
                    i += 1;
                }
                out.insert(
                    chars[start..i]
                        .iter()
                        .collect::<String>()
                        .to_ascii_lowercase(),
                );
            }
            _ => i += 1,
        }
    }
    out
}

/// Byte offsets of `;` outside string literals, quoted
/// identifiers and comments (matching the SQL lexer's rules: no
/// dollar-quoting, no E'' backslash escapes).
fn semicolon_positions(sql: &str) -> Vec<usize> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if bytes.get(i + 1) == Some(&b'\'') {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'"' => {
                i += 1;
                while i < bytes.len() && bytes[i] != b'"' {
                    i += 1;
                }
                i += 1;
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                i = (i + 2).min(bytes.len());
            }
            b';' => {
                out.push(i);
                i += 1;
            }
            _ => i += 1,
        }
    }
    out
}

/// Renumber `?` placeholders to `$1, $2, ...` in appearance
/// order (outside literals), continuing the shared counter, so a
/// split statement keeps binding the same parameter vector.
fn renumber_question_params(sql: &str, next: &mut usize) -> String {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' | b'"' => {
                let quote = bytes[i];
                let start = i;
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == quote {
                        if quote == b'\'' && bytes.get(i + 1) == Some(&b'\'') {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
                out.push_str(&sql[start..i.min(sql.len())]);
            }
            b'?' => {
                *next += 1;
                out.push_str(&format!("${next}"));
                i += 1;
            }
            _ => {
                // Copy one UTF-8 char.
                let ch_len = sql[i..].chars().next().map(|c| c.len_utf8()).unwrap_or(1);
                out.push_str(&sql[i..i + ch_len]);
                i += ch_len;
            }
        }
    }
    out
}

/// Split a multi-statement string into single statements for
/// routing. Boundaries are parse-guided: a `;` only ends a
/// statement when the prefix parses as exactly one statement, so
/// CREATE TRIGGER bodies and CASE expressions stay intact.
pub(crate) fn split_statements(sql: &str) -> Result<Vec<String>> {
    let parsed = parse_all(sql)?;
    if parsed.len() == 1 {
        return Ok(vec![sql.trim().trim_end_matches(';').trim().to_string()]);
    }
    let mut parts: Vec<String> = Vec::new();
    let mut start = 0usize;
    for pos in semicolon_positions(sql) {
        if pos < start {
            continue;
        }
        let candidate = &sql[start..=pos];
        if candidate.trim().trim_matches(';').trim().is_empty() {
            start = pos + 1;
            continue;
        }
        if let Ok(stmts) = parse_all(candidate) {
            if stmts.len() == 1 {
                parts.push(candidate.trim().trim_end_matches(';').trim().to_string());
                start = pos + 1;
            }
        }
    }
    let rest = sql[start..].trim();
    if !rest.trim_matches(';').trim().is_empty() {
        parts.push(rest.trim_end_matches(';').trim().to_string());
    }
    if parts.len() != parsed.len() {
        return Err(VaziError::invalid(format!(
            "could not split this multi-statement SQL into {} statements for consensus routing; send statements separately",
            parsed.len()
        )));
    }
    let mut next_param = 0usize;
    Ok(parts
        .iter()
        .map(|part| renumber_question_params(part, &mut next_param))
        .collect())
}

fn propose_error_to_vazi(error: ProposeError) -> VaziError {
    match error {
        ProposeError::Apply(message) => {
            let (code, text) = parse_apply_error(&message);
            let code = code
                .and_then(ErrorCode::from_u32)
                .unwrap_or(ErrorCode::InvalidValue);
            VaziError::new(code, text.to_string())
        }
        ProposeError::Invalid(message) => VaziError::invalid(message),
        ProposeError::NotLeader { leader } => VaziError::new(
            ErrorCode::Io,
            format!(
                "consensus: no leader available{}; write was not committed, retry shortly",
                leader
                    .map(|id| format!(" (last known leader: node {id})"))
                    .unwrap_or_default()
            ),
        ),
        ProposeError::Timeout => VaziError::new(
            ErrorCode::Io,
            "consensus: write did not commit within the timeout; outcome is UNKNOWN (it may still commit) — check before retrying a non-idempotent write",
        ),
        ProposeError::LeadershipLost => VaziError::new(
            ErrorCode::Io,
            "consensus: leadership lost before commit; outcome is UNKNOWN (the write may still commit under a new leader) — check before retrying a non-idempotent write",
        ),
        ProposeError::Transport(message) => {
            VaziError::new(ErrorCode::Io, format!("consensus transport: {message}"))
        }
    }
}

fn result_from_frame(frame: &[u8]) -> QueryResult {
    match decode_result(frame) {
        Some(result) => QueryResult {
            columns: result.columns,
            rows: result.rows,
            rows_affected: result.rows_affected,
            message: result.message,
        },
        None => QueryResult {
            message: String::from_utf8_lossy(frame).into_owned(),
            ..Default::default()
        },
    }
}

impl Shared {
    pub(crate) fn consensus_enabled(&self) -> bool {
        self.consensus.is_some()
    }

    /// Reject mutating endpoints that cannot replicate (schema
    /// migrations lifecycle, evolution gate apply, blob writes)
    /// in consensus mode instead of silently writing locally.
    pub(crate) fn reject_if_consensus(&self, what: &str) -> Result<()> {
        if self.consensus_enabled() {
            return Err(VaziError::new(
                ErrorCode::NotImplemented,
                format!(
                    "{what} is not supported in consensus mode: it would write to this node only and diverge from the cluster. Use replicated SQL (DDL/DML through the query path) instead"
                ),
            ));
        }
        if self.replication_enabled() {
            return Err(VaziError::new(
                ErrorCode::NotImplemented,
                format!(
                    "{what} is not supported in replication mode: it would write to this node only and diverge from the standbys. Use replicated SQL (DDL/DML through the query path) instead"
                ),
            ));
        }
        Ok(())
    }

    /// Read barrier for local catalog/scalar reads in frontends
    /// that bypass `execute_routed` (PG catalog queries). No-op
    /// outside consensus mode or inside a transaction (the
    /// caller checks); errors when no quorum is available
    /// rather than serving stale catalog data.
    pub(crate) fn consensus_read_barrier(&self) -> Result<()> {
        if self.consensus_enabled() {
            self.read_barrier()
        } else {
            Ok(())
        }
    }

    fn runtime(&self) -> &ConsensusRuntime {
        self.consensus
            .as_ref()
            .expect("consensus routing without a runtime")
    }

    /// ReadIndex barrier + wait for local apply. After this,
    /// local reads see every write acknowledged before now.
    fn read_barrier(&self) -> Result<()> {
        let runtime = self.runtime();
        let index = runtime
            .node
            .read_barrier(runtime.timeout)
            .map_err(propose_error_to_vazi)?;
        if !runtime.node.wait_applied(index, runtime.timeout) {
            return Err(VaziError::new(
                ErrorCode::Io,
                format!(
                    "consensus: local node did not apply up to leader commit index {index} within the timeout; refusing a stale read"
                ),
            ));
        }
        Ok(())
    }

    /// Grant pre-check before proposal: plain EXPLAIN runs the
    /// same grant checker as execution (recursing into the inner
    /// statement) without executing the write. Only a permission
    /// denial blocks; other probe failures (e.g. table not yet
    /// applied locally) are decided deterministically at apply
    /// time, where the actor identity is enforced again.
    fn grant_probe(
        &self,
        session: &mut Session,
        router: &RouterState,
        sql: &str,
        params: &[Value],
    ) -> Result<()> {
        let probe_sql = format!("EXPLAIN {}", sql.trim().trim_end_matches(';'));
        if let Err(e) = session.execute(&probe_sql, params) {
            if e.code == ErrorCode::PermissionDenied {
                self.audit(
                    "permission",
                    router
                        .identity
                        .as_ref()
                        .map(|identity| identity.name.as_str())
                        .unwrap_or("unknown"),
                    "grant_denied_pre_proposal",
                    "failure",
                    &e.message,
                );
                return Err(e);
            }
        }
        Ok(())
    }

    fn encode_write(&self, router: &RouterState, sql: &str, params: &[Value]) -> Result<Vec<u8>> {
        validate_write(sql).map_err(VaziError::invalid)?;
        if !router.temp_tables.is_empty() {
            let identifiers = bare_identifiers(sql);
            if let Some(temp) = router
                .temp_tables
                .iter()
                .find(|temp| identifiers.contains(*temp))
            {
                return Err(VaziError::invalid(format!(
                    "replicated write references TEMP table {temp:?}, which exists only in this session on this node; materialise it into a permanent table first"
                )));
            }
        }
        let encoded = encode_command(sql, params, router.actor());
        if encoded.len() > MAX_ENCODED_COMMAND_BYTES {
            return Err(VaziError::new(
                ErrorCode::PayloadTooLarge,
                format!(
                    "encoded consensus command is {} bytes, over the {MAX_ENCODED_COMMAND_BYTES}-byte replication limit; split the write (large media values replicate one row at a time)",
                    encoded.len()
                ),
            ));
        }
        Ok(encoded)
    }

    /// Re-open the session when a snapshot restore swapped the
    /// database under it. An open buffered transaction cannot
    /// survive the swap: it is aborted with a clear error.
    fn refresh_session_if_needed(
        &self,
        session: &mut Session,
        router: &mut RouterState,
    ) -> Result<()> {
        let generation = self.db_generation.load(Ordering::SeqCst);
        if router.generation == generation {
            return Ok(());
        }
        if router.buffer.is_some() {
            router.buffer = None;
            session.disconnect();
            *session = self.open_session_as(
                &router.client_name,
                None,
                router.allow_retired,
                router.identity.as_ref(),
            )?;
            router.generation = generation;
            router.temp_tables.clear();
            router.temp_on_commit_drop.clear();
            return Err(VaziError::new(
                ErrorCode::SerializationFailure,
                "consensus snapshot restore replaced the database during this transaction; transaction aborted, retry",
            ));
        }
        session.disconnect();
        // Re-pin to the head: the old pin may not exist in the
        // restored database. Temp tables/cursors/SET state are
        // lost with the old session (documented).
        *session = self.open_session_as(
            &router.client_name,
            None,
            router.allow_retired,
            router.identity.as_ref(),
        )?;
        router.generation = generation;
        router.temp_tables.clear();
        router.temp_on_commit_drop.clear();
        log(
            "info",
            "consensus_session_reopened",
            &format!("client={} generation={generation}", router.client_name),
        );
        Ok(())
    }

    fn begin_txn(
        &self,
        session: &mut Session,
        router: &mut RouterState,
        begin_sql: &str,
        implicit: bool,
    ) -> Result<QueryResult> {
        if router.buffer.is_some() {
            return Ok(QueryResult {
                message: "WARNING: there is already a transaction in progress".to_string(),
                ..Default::default()
            });
        }
        // Catch up before the snapshot starts so the transaction
        // reads current data on a follower.
        self.read_barrier()?;
        let result = session.execute(begin_sql, &[])?;
        router.buffer = Some(TxnBuffer {
            commands: Vec::new(),
            savepoints: Vec::new(),
            failed: false,
            implicit,
        });
        Ok(result)
    }

    fn commit_txn(&self, session: &mut Session, router: &mut RouterState) -> Result<QueryResult> {
        let Some(buffer) = router.buffer.take() else {
            // COMMIT with no transaction: PostgreSQL warns, no-op.
            if session.in_transaction() {
                return session.execute("COMMIT", &[]);
            }
            return Ok(QueryResult {
                message: "WARNING: there is no transaction in progress".to_string(),
                ..Default::default()
            });
        };
        if buffer.failed {
            let _ = session.execute("ROLLBACK", &[]);
            return Ok(QueryResult {
                message: "ROLLBACK".to_string(),
                ..Default::default()
            });
        }
        if buffer.commands.is_empty() {
            // Read-only / session-only transaction: local commit.
            let result = session.execute("COMMIT", &[])?;
            self.drop_on_commit_temp(session, router);
            return Ok(result);
        }
        let total: usize = buffer.commands.iter().map(|c| c.len()).sum();
        if total > MAX_ENCODED_COMMAND_BYTES {
            let _ = session.execute("ROLLBACK", &[]);
            return Err(VaziError::new(
                ErrorCode::PayloadTooLarge,
                format!(
                    "buffered transaction encodes to {total} bytes, over the {MAX_ENCODED_COMMAND_BYTES}-byte replication limit; transaction rolled back, split it into smaller transactions"
                ),
            ));
        }
        // Discard the local execution, then propose the buffer as
        // one atomic batch. If proposal fails the transaction is
        // gone (COMMIT errors); if apply fails on the leader
        // (e.g. a concurrent transaction committed a conflicting
        // key first) the batch rolled back on every node and the
        // apply error is returned here.
        session.execute("ROLLBACK", &[])?;
        let runtime = self.runtime();
        let frames = runtime
            .node
            .propose_batch(&buffer.commands, runtime.timeout)
            .map_err(propose_error_to_vazi)?;
        let rows_affected = decode_batch_results(&frames)
            .map(|frames| {
                frames
                    .iter()
                    .filter_map(|frame| decode_result(frame))
                    .map(|result| result.rows_affected)
                    .sum()
            })
            .unwrap_or(0);
        self.drop_on_commit_temp(session, router);
        Ok(QueryResult {
            rows_affected,
            message: "COMMIT".to_string(),
            ..Default::default()
        })
    }

    fn drop_on_commit_temp(&self, session: &mut Session, router: &mut RouterState) {
        if router.temp_on_commit_drop.is_empty() {
            return;
        }
        let names: Vec<String> = router.temp_on_commit_drop.drain().collect();
        for name in names {
            let _ = session.execute(&format!("DROP TABLE IF EXISTS \"{name}\""), &[]);
            router.temp_tables.remove(&name);
        }
    }

    fn rollback_txn(&self, session: &mut Session, router: &mut RouterState) -> Result<QueryResult> {
        if router.buffer.take().is_none() && !session.in_transaction() {
            return Ok(QueryResult {
                message: "WARNING: there is no transaction in progress".to_string(),
                ..Default::default()
            });
        }
        session.execute("ROLLBACK", &[])
    }

    /// PG extended-protocol implicit batch: begin buffering (the
    /// batch commits atomically at Sync). No-op inside an
    /// explicit transaction or when consensus is off (the caller
    /// keeps its legacy local BEGIN in that case).
    pub(crate) fn begin_implicit_batch(
        &self,
        session: &mut Session,
        router: &mut RouterState,
    ) -> Result<()> {
        if self.replication_enabled() {
            return self.replication.begin_implicit(self, session, router);
        }
        if self.shard_routing_enabled() && !self.consensus_enabled() {
            return self.shard_begin_implicit(session, router);
        }
        if !self.consensus_enabled() || router.buffer.is_some() {
            return Ok(());
        }
        self.refresh_session_if_needed(session, router)?;
        self.begin_txn(session, router, "BEGIN", true)?;
        Ok(())
    }

    /// End an implicit batch: commit (propose the buffered batch)
    /// or roll back. Returns the commit result so the PG layer
    /// can surface a failed Raft commit at Sync.
    pub(crate) fn end_implicit_batch(
        &self,
        session: &mut Session,
        router: &mut RouterState,
        failed: bool,
    ) -> Result<Option<QueryResult>> {
        if self.replication_enabled() {
            return self.replication.end_implicit(self, session, router, failed);
        }
        if self.shard_routing_enabled() && !self.consensus_enabled() {
            return self.shard_end_implicit(session, router, failed);
        }
        if !self.consensus_enabled() {
            return Ok(None);
        }
        match &router.buffer {
            Some(buffer) if buffer.implicit => {}
            _ => return Ok(None),
        }
        if failed {
            if let Some(buffer) = &mut router.buffer {
                buffer.failed = true;
            }
        }
        self.commit_txn(session, router).map(Some)
    }

    /// The single routed execution entry point for VZP, HTTP
    /// query/transactions and PG `execute_sql`. Role checks run
    /// here (and in callers, for audit parity); grant checks run
    /// pre-proposal and again at apply time under the actor
    /// identity.
    pub(crate) fn execute_routed(
        &self,
        session: &mut Session,
        router: &mut RouterState,
        sql: &str,
        params: &[Value],
    ) -> Result<QueryResult> {
        if self.replication_enabled() {
            return self
                .replication
                .execute_replicated(self, session, router, sql, params);
        }
        if self.shard_routing_enabled() && !self.consensus_enabled() {
            // Shard routing (primary database only; extra
            // databases execute locally inside execute_sharded's
            // caller check below). Startup refuses
            // consensus/replication + sharding combinations.
            if self.shard_applies_to(router) {
                return self.execute_sharded(session, router, sql, params);
            }
            return session.execute(sql, params);
        }
        if !self.consensus_enabled() {
            return session.execute(sql, params);
        }
        self.refresh_session_if_needed(session, router)?;
        let statements = split_statements(sql)?;
        let mut last = QueryResult::default();
        for statement_sql in &statements {
            last = self.execute_one_routed(session, router, statement_sql, params)?;
        }
        Ok(last)
    }

    fn execute_one_routed(
        &self,
        session: &mut Session,
        router: &mut RouterState,
        sql: &str,
        params: &[Value],
    ) -> Result<QueryResult> {
        check_role(router.role(), sql)?;
        let parsed = parse_all(sql)?;
        let stmt = &parsed[0];
        let class = classify(stmt, router);
        // Failed-transaction gate (PostgreSQL semantics): only
        // transaction-ending statements proceed.
        if let Some(buffer) = &router.buffer {
            if buffer.failed
                && !matches!(
                    class,
                    Class::Commit | Class::Rollback | Class::RollbackToSavepoint(_)
                )
            {
                return Err(VaziError::new(
                    ErrorCode::SerializationFailure,
                    "current transaction is aborted, commands ignored until end of transaction block",
                ));
            }
        }
        match class {
            Class::Reject(message) => Err(VaziError::new(ErrorCode::NotImplemented, message)),
            Class::Begin => self.begin_txn(session, router, sql, false),
            Class::Commit => self.commit_txn(session, router),
            Class::Rollback => self.rollback_txn(session, router),
            Class::Savepoint(name) => {
                let result = session.execute(sql, params)?;
                if let Some(buffer) = &mut router.buffer {
                    buffer.savepoints.push((name, buffer.commands.len()));
                }
                Ok(result)
            }
            Class::ReleaseSavepoint(name) => {
                let result = session.execute(sql, params)?;
                if let Some(buffer) = &mut router.buffer {
                    if let Some(pos) = buffer
                        .savepoints
                        .iter()
                        .rposition(|(n, _)| n.eq_ignore_ascii_case(&name))
                    {
                        buffer.savepoints.truncate(pos);
                    }
                }
                Ok(result)
            }
            Class::RollbackToSavepoint(name) => {
                let result = session.execute(sql, params)?;
                if let Some(buffer) = &mut router.buffer {
                    if let Some(pos) = buffer
                        .savepoints
                        .iter()
                        .rposition(|(n, _)| n.eq_ignore_ascii_case(&name))
                    {
                        let len = buffer.savepoints[pos].1;
                        buffer.commands.truncate(len);
                        buffer.savepoints.truncate(pos + 1);
                    }
                    buffer.failed = false;
                }
                Ok(result)
            }
            Class::Read => {
                if router.buffer.is_none() {
                    self.read_barrier()?;
                }
                session.execute(sql, params)
            }
            Class::Local { barrier } => {
                if barrier && router.buffer.is_none() {
                    self.read_barrier()?;
                }
                let result = session.execute(sql, params);
                if result.is_ok() {
                    router.note_local_statement(stmt);
                }
                result
            }
            Class::Write { ddl } => {
                if router.buffer.is_some() {
                    if ddl {
                        return Err(VaziError::new(
                            ErrorCode::NotImplemented,
                            "DDL/GRANT inside an explicit transaction is not supported in consensus mode (the catalog would leak locally before commit); run DDL in autocommit so it replicates as its own entry",
                        ));
                    }
                    // Validate + grant-check before local execution
                    // so a rejected statement never enters the
                    // buffer; then execute locally for real results
                    // and buffer the encoded command for COMMIT.
                    let encoded = self.encode_write(router, sql, params)?;
                    self.grant_probe(session, router, sql, params)?;
                    match session.execute(sql, params) {
                        Ok(result) => {
                            if let Some(buffer) = &mut router.buffer {
                                buffer.commands.push(encoded);
                            }
                            Ok(result)
                        }
                        Err(e) => {
                            if let Some(buffer) = &mut router.buffer {
                                buffer.failed = true;
                            }
                            Err(e)
                        }
                    }
                } else {
                    let encoded = self.encode_write(router, sql, params)?;
                    // Barrier first: grant probe and any local
                    // catalog checks must see current state, and a
                    // minority node fails fast here instead of
                    // appending an entry it cannot commit.
                    self.read_barrier()?;
                    self.grant_probe(session, router, sql, params)?;
                    let runtime = self.runtime();
                    let frame = runtime
                        .node
                        .propose(&encoded, runtime.timeout)
                        .map_err(propose_error_to_vazi)?;
                    let result = result_from_frame(&frame);
                    if ddl && router.revision.is_none() {
                        // The schema head advanced; re-pin this
                        // session to it (explicitly pinned sessions
                        // keep their pin). Wait for local apply so
                        // the new session sees the new schema.
                        let _ = self.read_barrier();
                        if let Ok(fresh) = self.open_session_as(
                            &router.client_name,
                            None,
                            router.allow_retired,
                            router.identity.as_ref(),
                        ) {
                            session.disconnect();
                            *session = fresh;
                            router.temp_tables.clear();
                            router.temp_on_commit_drop.clear();
                        }
                    }
                    Ok(result)
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_multi_statement_with_trigger_and_literals() {
        let sql = "INSERT INTO t VALUES ('a;b'); CREATE TRIGGER trg AFTER INSERT ON t FOR EACH ROW BEGIN UPDATE u SET x = 1; DELETE FROM u WHERE y = 'z;w'; END; SELECT 1";
        let parts = split_statements(sql).unwrap();
        assert_eq!(parts.len(), 3);
        assert!(parts[1].starts_with("CREATE TRIGGER"));
        assert_eq!(parts[2], "SELECT 1");
    }

    #[test]
    fn split_renumbers_question_params() {
        let parts = split_statements("INSERT INTO t VALUES (?); INSERT INTO t VALUES (?)").unwrap();
        assert_eq!(parts[0], "INSERT INTO t VALUES ($1)");
        assert_eq!(parts[1], "INSERT INTO t VALUES ($2)");
    }

    #[test]
    fn parse_peers_validation() {
        assert_eq!(
            parse_consensus_peers("1=127.0.0.1:7701, 2=127.0.0.1:7702")
                .unwrap()
                .len(),
            2
        );
        assert!(parse_consensus_peers("").is_err());
        assert!(parse_consensus_peers("0=127.0.0.1:7701").is_err());
        // Hostnames are accepted now (DNS at connect time);
        // a missing/invalid port is still an error.
        assert!(parse_consensus_peers("1=node2.example:7701").is_ok());
        assert!(parse_consensus_peers("1=host").is_err());
        assert!(parse_consensus_peers("1=host:notaport").is_err());
        assert!(parse_consensus_peers("1=127.0.0.1:7701,1=127.0.0.1:7702").is_err());
    }

    #[test]
    fn classify_replicates_schema_policy_function_procedure_and_call() {
        let router = RouterState::new("test", None, None, false, 0);
        for sql in [
            "CREATE SCHEMA app",
            "DROP SCHEMA app",
            "CREATE POLICY p ON t USING (id = 1)",
            "DROP POLICY p ON t",
            "CREATE FUNCTION f(x BIGINT) RETURNS BIGINT LANGUAGE sql IMMUTABLE AS 'SELECT $1'",
            "DROP FUNCTION f",
            "CREATE PROCEDURE p() BEGIN INSERT INTO t VALUES (1); END",
            "DROP PROCEDURE p",
        ] {
            let stmts = parse_all(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(
                classify(&stmts[0], &router),
                Class::Write { ddl: true },
                "{sql} must replicate as DDL, not execute locally"
            );
        }
        let stmts = parse_all("CALL p()").unwrap();
        assert_eq!(
            classify(&stmts[0], &router),
            Class::Write { ddl: false },
            "CALL must replicate as a write"
        );
    }
}
