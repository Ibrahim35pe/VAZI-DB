//! SQL routing over network shards (phase 3, WP-7; design
//! `docs/PHASE3_DISTRIBUTED_DESIGN.md` §و).
//!
//! What this module is
//! -------------------
//! A routing layer that sits in front of the WP-6 network shard
//! nodes (`vazi-cluster`: `NetworkCluster`, epoch-stamped
//! `ShardMap`) and executes real SQL on the shard-owning nodes with
//! the existing engine (`vazi-sql` `VaziDb`/`Session`) — no mock, no
//! KV emulation of SQL semantics:
//!
//! * **Point routing**: `INSERT` / `UPDATE` / `DELETE` / `SELECT`
//!   whose shard-key value is extractable (INSERT column value, or a
//!   top-level `WHERE shard_key = <const>` conjunct, literal or
//!   bound parameter) go to that shard's owners. Writes go to *all*
//!   owners synchronously, mirroring `NetworkCluster::put`
//!   semantics: acked owners and unavailable owners are both
//!   reported in [`RoutedOutcome`]; a write is acknowledged when at
//!   least one owner applied it, and a hard refusal from any owner
//!   (stale epoch, constraint, …) fails the statement loudly.
//!   Reads try owners in ring order (primary first) and report any
//!   owner skipped as degraded.
//! * **Scatter-gather**: a `SELECT` with no shard-key equality is
//!   fanned out to one owner per shard (primary preferred, replica
//!   fallback reported as degraded), `LIMIT`/`OFFSET` are pushed
//!   down per shard as `limit + offset`, rows are merged, sorted by
//!   the `ORDER BY` keys at the coordinator, then offset/limit are
//!   applied. A row cap (`max_scatter_rows`) bounds unbounded
//!   scatters; exceeding it is an explicit error, never a silent
//!   truncation. `WHERE shard_key IN (...)` scatters only to the
//!   named shards.
//! * **Clear rejections, never wrong results**: cross-shard JOINs,
//!   subqueries/CTEs/unions, cross-shard transactions, multi-row
//!   INSERTs spanning shards, unkeyed `UPDATE`/`DELETE`, updating
//!   the shard-key column, scatter aggregates/`GROUP BY`/`DISTINCT`/
//!   window functions, DDL the router cannot place, and statements
//!   on unregistered (non-sharded) tables are all refused with a
//!   specific error before anything is sent to a node.
//! * **Epoch fencing**: every RPC is stamped with the router's map
//!   epoch. Before first contact with a node at an epoch the router
//!   verifies the node's identity (hello: the node at the address
//!   must report the expected id) and fences it to the epoch,
//!   exactly like `NetworkCluster::ensure_fenced`. A node fenced
//!   past the router's epoch rejects the statement with
//!   `SchemaConflict` (stale map), so a stale router cannot write
//!   after a rebalance cutover.
//! * **Node down = error or reported degradation**: a shard with no
//!   reachable owner fails the statement naming the shard and its
//!   owners (scatter may opt into partial results with
//!   `allow_partial_scatter`, which reports `missing_shards`).
//! * **Transactions**: [`ShardRouterSession`] pins each keyed
//!   statement's shard inside `BEGIN` (persistent connections to
//!   that shard's owners). Writes on one shard commit directly
//!   (legacy path, degradation reported); writes spanning shards
//!   commit through two-phase commit — durable prepare in the
//!   engine (`vazi-txn`), coordinator decision log, idempotent
//!   resolution, recovery re-drive — see
//!   `docs/CROSS_SHARD_2PC_2026-12-22.md`. Pinning an additional
//!   shard requires every owner reachable (no degraded 2PC).
//! * **DDL broadcast**: `CREATE TABLE` for a sharded table (via
//!   [`ShardRouter::create_sharded_table`], which records the shard
//!   key in the router's registry — the admin-side registry the
//!   design chose over changing the catalog format), `DROP TABLE`,
//!   `ALTER TABLE` and `CREATE INDEX` are broadcast to every member
//!   in epoch order; partial failure is reported per node in
//!   `degraded`, never hidden, and re-running the same DDL is the
//!   idempotent retry.
//!
//! Consistency model (honest limits)
//! ---------------------------------
//! Owners of a shard are synchronous replicas, as in WP-6: with all
//! owners up, every write lands on every owner before it is acked,
//! so primary reads are read-your-writes. If an owner is down, a
//! write is acked by the reachable owners and the gap is reported;
//! a later read served by a replica that missed that write can be
//! stale until the owner is repaired (there is no per-shard Raft
//! and no SQL-level read repair in this phase — same boundary the
//! design draws). A hard error from one owner after another owner
//! applied a write is reported as an error naming the owners that
//! did apply it; the router does not pretend atomicity it does not
//! have. Scatter-gather is not a distributed snapshot: shards are
//! read at slightly different times.
//!
//! Wire protocol and the node side
//! -------------------------------
//! WP-6 shard nodes speak KV RPCs only (tags 1..=7 in
//! `vazi-cluster::remote`); there is no SQL-execution RPC yet, and
//! `vazi-server` does not depend on `vazi-cluster`. This module
//! therefore ships both ends of a SQL RPC that reuses the WP-6
//! framing (`[len u32 BE][version u8 = 1][tag u8][secret_len u16
//! BE][secret][fields…]`, error tag 255 carrying the original
//! `ErrorCode`) with new tags that do not collide with WP-6:
//! `16` hello, `17` fence, `18` SQL exec. The node end
//! ([`ShardSqlNode`]) wraps the node's real `VaziDb` (the same
//! `Arc<VaziDb>` a WP-6 `Node` exposes via `Node::db()`), enforces
//! epoch fencing, executes one parsed statement per RPC on a
//! per-connection `Session`, and for a scatter-gather leg filters
//! the result to that shard's rows (the node holds several shards'
//! rows) before applying the coordinator's row window — so neither
//! duplication across legs nor per-shard `OFFSET` can corrupt a
//! merge. That leg materialises the node's matching rows before
//! filtering; a hash-predicate pushdown into the engine is a later
//! optimisation, not a correctness gap. Transport is plaintext
//! TCP with an optional shared secret by default, or mTLS when
//! `shard_tls_ca`/`shard_tls_cert`/`shard_tls_key` are configured
//! (see [`ShardTls`]): the coordinator verifies each node's
//! certificate against the CA and the expected server name, and
//! the node requires a client certificate chaining to the same
//! CA, so a connection without a valid certificate — or with one
//! from another CA — fails the handshake before any frame is
//! read. The shared secret remains available as an additional
//! gate on top. Without shard TLS the channel keeps exactly the
//! limits WP-6 documents (a gate on a trusted network, not
//! encryption). Proof level: loopback / one host.
//!
//! Integration status
//! ----------------------------------------------------------------
//! Wired into the server client path by `crate::shard_wiring`
//! (see that module and `docs/SHARDING_MULTI_DB_POOLING.md` for
//! the full design and honest limits):
//!
//! * Coordinator: `ServerConfig` `shard_members` +
//!   `shard_num_shards` (+ `shard_tables`, epoch, replication
//!   factor, …; config file / env / CLI) build the router with
//!   [`RouterShardMap::build`], which reproduces WP-6 placement
//!   exactly (same `hash64`, ring and `hash64(key) % num_shards`
//!   shard function), so every coordinator with the same config
//!   derives the same map. Client statements on declared tables
//!   route through [`ShardRouterSession`] on VZP/HTTP/PG;
//!   undeclared tables execute locally, unchanged. Membership
//!   changes are config + epoch raise + coordinator restart
//!   today; driving WP-6 online rebalance / [`ShardRouter::
//!   update_map`] from the server is future work (the handle API
//!   `ServerHandle::shard_router` exposes the router meanwhile).
//! * Node: `shard_node_id` + `shard_node_listen` serve the
//!   server's primary database through [`ShardSqlServer`] with
//!   `fence_file = <data_dir>/shard-fence.txt`. Dispatching tags
//!   16..=18 inside `vazi-cluster::remote`'s existing `dispatch`
//!   (sharing the WP-6 node's one fence state) remains the
//!   preferred eventual merge; the fence file is authoritative
//!   in the interim wiring because WP-6 persists on every fence
//!   raise and this endpoint re-reads it per statement.
//! * Registry: declared tables come from config
//!   (`shard_tables`) on every start; column order/types are
//!   learned from broadcast `CREATE TABLE` statements. There is
//!   no separate registry persistence file yet.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use vazi_core::{ErrorCode, Result, VaziError};
use vazi_sql::parser::{
    parse_all, AlterAction, BinaryOp, Expr, Projection, SelectStmt, Statement, UnaryOp,
};
use vazi_sql::{QueryResult, Session, VaziDb};
use vazi_types::{
    Date, Decimal, GeoPoint, Interval, Money, Percentage, Quantity, Time, Timestamp, Timestamptz,
    Uuid, Value,
};

/// Node identifier, same meaning as `vazi_cluster::NodeId`.
pub type NodeId = String;

/// Hard frame cap, identical to WP-6's `MAX_FRAME_BYTES`.
pub const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
const MAX_SECRET_BYTES: usize = 4096;
const MAX_STRING_BYTES: usize = 16 * 1024 * 1024;
const WIRE_VERSION: u8 = 1;

// WP-6 uses tags 1..=7 (hello/put/get/scan/fence/delete/status),
// 0 = ok, 255 = error. SQL routing allocates 16..=18 so both
// protocols can share one dispatch later without renumbering.
const TAG_SQL_HELLO: u8 = 16;
const TAG_SQL_FENCE: u8 = 17;
const TAG_SQL_EXEC: u8 = 18;
/// 2PC participant RPCs (epoch-fenced like exec): prepare the
/// connection session's open transaction under a global id,
/// commit/abort a prepared transaction by global id (idempotent,
/// session-independent), and query its status.
const TAG_SQL_PREPARE: u8 = 19;
const TAG_SQL_COMMIT_PREPARED: u8 = 20;
const TAG_SQL_ABORT_PREPARED: u8 = 21;
const TAG_SQL_PREPARED_STATUS: u8 = 22;
const TAG_OK: u8 = 0;
const TAG_ERROR: u8 = 255;

/// Deterministic 64-bit hash (FNV-1a + splitmix64 finalizer),
/// byte-for-byte the `vazi_cluster::hash64` function: shard
/// placement must agree with WP-6 exactly, so this is a deliberate
/// copy (the crate has no `vazi-cluster` dependency yet), not a
/// re-derivation.
pub fn hash64(data: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in data {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h ^= h >> 30;
    h = h.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

/// Shard of a canonical key string: `hash64(key) % num_shards`,
/// identical to `NetworkCluster::shard_of`. For a TEXT shard key
/// the canonical string is the text itself, so SQL routing and KV
/// routing place the same string on the same shard.
pub fn shard_of(num_shards: u32, canonical_key: &str) -> u32 {
    (hash64(canonical_key.as_bytes()) % num_shards as u64) as u32
}

/// One cluster member: node id + `host:port` address (DNS names are
/// resolved per connection, as in WP-6).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardMember {
    pub id: NodeId,
    pub addr: String,
}

impl ShardMember {
    pub fn new(id: impl Into<String>, addr: impl Into<String>) -> ShardMember {
        ShardMember {
            id: id.into(),
            addr: addr.into(),
        }
    }
}

/// Owners of one shard; `owners[0]` is the primary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardRoute {
    pub shard: u32,
    pub owners: Vec<NodeId>,
}

/// The router's view of the WP-6 shard map: an epoch plus one
/// [`ShardRoute`] per shard, `assignments[shard].shard == shard`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouterShardMap {
    pub epoch: u64,
    pub num_shards: u32,
    pub assignments: Vec<ShardRoute>,
}

impl RouterShardMap {
    /// Build placement exactly as `vazi_cluster::ShardMap::build`
    /// does: a consistent-hash ring with `virtual_nodes` points per
    /// member (`hash64("{node}#{i}")`), shard owners taken clockwise
    /// from `hash64("shard:{shard}")`, first `replication_factor`
    /// distinct nodes. Prefer [`RouterShardMap::from_parts`] with
    /// the live `NetworkCluster` map when one exists; this exists
    /// for standalone deployments and tests.
    pub fn build(
        epoch: u64,
        num_shards: u32,
        replication_factor: usize,
        virtual_nodes: usize,
        members: &[NodeId],
    ) -> Result<RouterShardMap> {
        if num_shards == 0 {
            return Err(VaziError::invalid("num_shards must be >= 1"));
        }
        if replication_factor == 0 {
            return Err(VaziError::invalid("replication_factor must be >= 1"));
        }
        if virtual_nodes == 0 {
            return Err(VaziError::invalid("virtual_nodes must be >= 1"));
        }
        if members.is_empty() {
            return Err(VaziError::invalid("shard map needs at least one member"));
        }
        let mut points: Vec<(u64, NodeId)> = Vec::with_capacity(members.len() * virtual_nodes);
        for node in members {
            for i in 0..virtual_nodes {
                points.push((hash64(format!("{node}#{i}").as_bytes()), node.clone()));
            }
        }
        points.sort();
        let owners_at = |position: u64, rf: usize| -> Vec<NodeId> {
            let start = match points.binary_search_by_key(&position, |p| p.0) {
                Ok(i) => i,
                Err(i) => i % points.len(),
            };
            let mut owners: Vec<NodeId> = Vec::with_capacity(rf);
            for step in 0..points.len() {
                let node = &points[(start + step) % points.len()].1;
                if !owners.contains(node) {
                    owners.push(node.clone());
                    if owners.len() == rf {
                        break;
                    }
                }
            }
            owners
        };
        let assignments = (0..num_shards)
            .map(|shard| ShardRoute {
                shard,
                owners: owners_at(
                    hash64(format!("shard:{shard}").as_bytes()),
                    replication_factor,
                ),
            })
            .collect();
        Ok(RouterShardMap {
            epoch,
            num_shards,
            assignments,
        })
    }

    /// Adopt a map produced elsewhere (the live WP-6
    /// `NetworkCluster::shard_map()`): `assignments` is
    /// `(shard, owners)` per shard. Validated for completeness so a
    /// truncated map fails here, not mid-query.
    pub fn from_parts(
        epoch: u64,
        num_shards: u32,
        assignments: Vec<(u32, Vec<NodeId>)>,
    ) -> Result<RouterShardMap> {
        if num_shards == 0 {
            return Err(VaziError::invalid("num_shards must be >= 1"));
        }
        if assignments.len() != num_shards as usize {
            return Err(VaziError::invalid(format!(
                "shard map has {} assignments for {num_shards} shards",
                assignments.len()
            )));
        }
        let mut routes: Vec<Option<ShardRoute>> = (0..num_shards).map(|_| None).collect();
        for (shard, owners) in assignments {
            if shard >= num_shards {
                return Err(VaziError::invalid(format!(
                    "shard {shard} out of range for {num_shards} shards"
                )));
            }
            if owners.is_empty() {
                return Err(VaziError::invalid(format!(
                    "shard {shard} has no owners in the shard map"
                )));
            }
            if routes[shard as usize].is_some() {
                return Err(VaziError::invalid(format!(
                    "shard {shard} appears twice in the shard map"
                )));
            }
            routes[shard as usize] = Some(ShardRoute { shard, owners });
        }
        let assignments = routes
            .into_iter()
            .collect::<Option<Vec<_>>>()
            .expect("completeness checked above");
        Ok(RouterShardMap {
            epoch,
            num_shards,
            assignments,
        })
    }

    pub fn owners(&self, shard: u32) -> &[NodeId] {
        &self.assignments[shard as usize].owners
    }
}

/// A table registered as sharded: its shard-key column and, when
/// known (recorded from `CREATE TABLE`), its column order, which is
/// what makes column-list-less `INSERT` routable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardedTable {
    pub name: String,
    pub shard_key: String,
    pub columns: Vec<String>,
}

/// mTLS for the shard channel, coordinator side: the client
/// config (CA roots + coordinator client certificate) plus the
/// server name node certificates are verified against. `None`
/// server name = the host part of each member address, so node
/// certificates need that host/IP as a SAN; set a name when every
/// node certificate carries one shared DNS name.
#[derive(Clone)]
pub struct ShardTls {
    client: Arc<rustls::ClientConfig>,
    server_name: Option<String>,
}

impl std::fmt::Debug for ShardTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardTls")
            .field("server_name", &self.server_name)
            .finish_non_exhaustive()
    }
}

impl ShardTls {
    /// Load from PEM files: CA bundle verifying node certificates,
    /// and this coordinator's client certificate + key.
    pub fn load(
        ca_path: &std::path::Path,
        cert_path: &std::path::Path,
        key_path: &std::path::Path,
        server_name: Option<String>,
    ) -> Result<ShardTls> {
        Ok(ShardTls {
            client: crate::tls::load_client_config(ca_path, cert_path, key_path)?,
            server_name,
        })
    }

    fn server_name_for(&self, member: &ShardMember) -> String {
        if let Some(name) = &self.server_name {
            return name.clone();
        }
        member
            .addr
            .rsplit_once(':')
            .map(|(host, _)| {
                host.trim_start_matches('[')
                    .trim_end_matches(']')
                    .to_string()
            })
            .unwrap_or_else(|| member.addr.clone())
    }
}

/// Router tuning. Defaults mirror WP-6 where applicable.
#[derive(Debug, Clone)]
pub struct ShardRouterOptions {
    /// Shared secret presented to shard nodes; `None` = open
    /// (loopback development only, same caveat as WP-6). With
    /// `tls` set it is an additional gate on top of mTLS.
    pub secret: Option<String>,
    /// mTLS to shard nodes; `None` = plaintext TCP (the historical
    /// behaviour, loopback/trusted-network only).
    pub tls: Option<Arc<ShardTls>>,
    /// Connect + per-RPC IO timeout.
    pub rpc_timeout: Duration,
    /// Cap on rows a scatter-gather without `LIMIT` may return;
    /// exceeding it is an explicit error. Default 10_000.
    pub max_scatter_rows: usize,
    /// When true, a scatter with unreachable shards returns the
    /// reachable shards' rows plus `missing_shards` instead of an
    /// error. Default false: partial results are never silent.
    pub allow_partial_scatter: bool,
    /// Coordinator decision log for cross-shard two-phase commit.
    /// `None` = cross-shard transactions refuse to commit (single-
    /// shard transactions keep the legacy path); the server wiring
    /// always sets it under the coordinator's data directory.
    pub decision_log_path: Option<PathBuf>,
    /// Coordinator identity embedded in global transaction ids;
    /// must be unique per coordinator sharing a cluster.
    pub coordinator_id: String,
}

impl Default for ShardRouterOptions {
    fn default() -> Self {
        Self {
            secret: None,
            tls: None,
            rpc_timeout: Duration::from_secs(5),
            max_scatter_rows: 10_000,
            allow_partial_scatter: false,
            decision_log_path: None,
            coordinator_id: "coordinator".to_string(),
        }
    }
}

/// Result of a routed statement: the SQL result plus where it ran
/// and what degraded. `degraded` is empty only when every owner /
/// member that should have answered did.
#[derive(Debug, Clone, Default)]
pub struct RoutedOutcome {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
    pub rows_affected: u64,
    pub message: String,
    /// Map epoch the statement was stamped with.
    pub epoch: u64,
    /// The single shard a point statement routed to, if any.
    pub shard: Option<u32>,
    /// Shards actually contacted (scatter / IN-list).
    pub shards_contacted: Vec<u32>,
    /// Nodes that applied / answered the statement.
    pub acked_nodes: Vec<NodeId>,
    /// Human-readable degradation notes: unavailable owners,
    /// replica fallback, partial DDL, divergence warnings.
    pub degraded: Vec<String>,
    /// Scatter shards with no reachable owner (only non-empty when
    /// `allow_partial_scatter` returned a partial result).
    pub missing_shards: Vec<u32>,
}

impl RoutedOutcome {
    fn from_result(result: QueryResult, epoch: u64) -> RoutedOutcome {
        RoutedOutcome {
            columns: result.columns,
            rows: result.rows,
            rows_affected: result.rows_affected,
            message: result.message,
            epoch,
            ..Default::default()
        }
    }
}

/// Canonical string form of a shard-key value, hashed by
/// [`shard_of`]. Text is itself (so TEXT keys route identically to
/// WP-6 KV keys); integers are decimal, so `5` and `'5'` — which a
/// typed column coerces to one stored form — route to the same
/// shard either way the client wrote the literal. NULL and
/// non-scalar / float-non-integral keys are refused clearly rather
/// than hashed unstably.
pub fn canonical_shard_key(value: &Value) -> Result<String> {
    match value {
        Value::Text(s) | Value::Json(s) | Value::Email(s) | Value::Phone(s) | Value::Enum(s) => {
            Ok(s.clone())
        }
        Value::Bool(b) => Ok(b.to_string()),
        Value::Int16(n) => Ok(n.to_string()),
        Value::Int32(n) => Ok(n.to_string()),
        Value::Int64(n) => Ok(n.to_string()),
        Value::UInt64(n) => Ok(n.to_string()),
        Value::Float64(f) => float_key(*f),
        Value::Float32(f) => float_key(*f as f64),
        Value::Decimal(d) => Ok(decimal_key(*d)),
        Value::Uuid(u) => Ok(uuid_key(u)),
        Value::Date(d) => Ok(format!("date:{}", d.0)),
        Value::Time(t) => Ok(format!("time:{}", t.0)),
        Value::Timestamp(t) => Ok(format!("ts:{}", t.0)),
        Value::Timestamptz(t) => Ok(format!("ts:{}", t.micros_utc)),
        Value::Binary(b) => {
            let mut out = String::with_capacity(4 + b.len() * 2);
            out.push_str("bin:");
            for byte in b {
                out.push_str(&format!("{byte:02x}"));
            }
            Ok(out)
        }
        Value::Null => Err(VaziError::invalid(
            "shard key value is NULL; a NULL key cannot be routed to a shard",
        )),
        other => Err(VaziError::invalid(format!(
            "value of type {} cannot be a shard key; use a text, integer, \
             decimal, boolean, uuid or timestamp key column",
            value_type_name(other)
        ))),
    }
}

fn float_key(f: f64) -> Result<String> {
    if f.is_finite() && f.fract() == 0.0 && f.abs() <= 9_007_199_254_740_992.0 {
        Ok((f as i64).to_string())
    } else {
        Err(VaziError::invalid(format!(
            "shard key value {f} is not an exactly-representable integer; \
             floating-point shard keys are refused rather than hashed unstably"
        )))
    }
}

fn decimal_key(d: Decimal) -> String {
    // Normalise trailing zeros so 1.50 and 1.5 route together.
    let mut scaled = d.scaled;
    let mut scale = d.scale;
    while scale > 0 && scaled % 10 == 0 {
        scaled /= 10;
        scale -= 1;
    }
    if scale == 0 {
        return scaled.to_string();
    }
    let sign = if scaled < 0 { "-" } else { "" };
    let digits = scaled.unsigned_abs().to_string();
    let padded = format!("{:0>width$}", digits, width = scale as usize + 1);
    let split = padded.len() - scale as usize;
    format!("{sign}{}.{}", &padded[..split], &padded[split..])
}

fn uuid_key(u: &Uuid) -> String {
    let b = &u.0;
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7], b[8], b[9], b[10], b[11], b[12],
        b[13], b[14], b[15]
    )
}

fn value_type_name(v: &Value) -> &'static str {
    match v {
        Value::Null => "NULL",
        Value::Bool(_) => "BOOLEAN",
        Value::Int16(_) | Value::Int32(_) | Value::Int64(_) | Value::UInt64(_) => "INTEGER",
        Value::Float64(_) | Value::Float32(_) => "FLOAT",
        Value::Decimal(_) => "DECIMAL",
        Value::Text(_) => "TEXT",
        Value::Binary(_) => "BINARY",
        Value::Uuid(_) => "UUID",
        Value::Json(_) => "JSON",
        Value::Date(_) => "DATE",
        Value::Time(_) => "TIME",
        Value::Timestamp(_) | Value::Timestamptz(_) => "TIMESTAMP",
        Value::Money(_) => "MONEY",
        Value::Percentage(_) => "PERCENTAGE",
        Value::Email(_) => "EMAIL",
        Value::Phone(_) => "PHONE",
        Value::Geo(_) => "GEO",
        Value::Enum(_) => "ENUM",
        Value::Array(_) => "ARRAY",
        Value::Interval(_) => "INTERVAL",
        Value::Length(_) | Value::Weight(_) | Value::Temperature(_) | Value::Duration(_) => {
            "QUANTITY"
        }
    }
}

// ---- wire codec -----------------------------------------------------------
//
// Same framing and field conventions as `vazi-cluster::remote`
// (deliberately re-implemented here: `vazi-server` has no
// `vazi-cluster` dependency yet; the integrator can dedupe when it
// gains one). Decoding rejects trailing bytes and oversized frames;
// unknown tags/versions are errors, never silently ignored.

struct Writer(Vec<u8>);

impl Writer {
    fn u8(&mut self, v: u8) {
        self.0.push(v);
    }
    fn u32(&mut self, v: u32) {
        self.0.extend_from_slice(&v.to_be_bytes());
    }
    fn u64(&mut self, v: u64) {
        self.0.extend_from_slice(&v.to_be_bytes());
    }
    fn i64(&mut self, v: i64) {
        self.0.extend_from_slice(&v.to_be_bytes());
    }
    fn i128(&mut self, v: i128) {
        self.0.extend_from_slice(&v.to_be_bytes());
    }
    fn bytes(&mut self, b: &[u8]) {
        self.u32(b.len() as u32);
        self.0.extend_from_slice(b);
    }
    fn string(&mut self, s: &str) {
        self.bytes(s.as_bytes());
    }
    fn opt_u64(&mut self, v: Option<u64>) {
        match v {
            None => self.u8(0),
            Some(v) => {
                self.u8(1);
                self.u64(v);
            }
        }
    }
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Reader<'a> {
        Reader { buf, pos: 0 }
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.pos + n > self.buf.len() {
            return Err(protocol("truncated frame"));
        }
        let out = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(out)
    }
    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn i32(&mut self) -> Result<i32> {
        Ok(i32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn i128(&mut self) -> Result<i128> {
        Ok(i128::from_be_bytes(self.take(16)?.try_into().unwrap()))
    }
    fn bytes(&mut self) -> Result<Vec<u8>> {
        let len = self.u32()? as usize;
        if len > MAX_FRAME_BYTES {
            return Err(protocol("field exceeds frame cap"));
        }
        Ok(self.take(len)?.to_vec())
    }
    fn string(&mut self) -> Result<String> {
        let bytes = self.bytes()?;
        if bytes.len() > MAX_STRING_BYTES {
            return Err(protocol("string field too large"));
        }
        String::from_utf8(bytes).map_err(|_| protocol("string field is not UTF-8"))
    }
    fn opt_u64(&mut self) -> Result<Option<u64>> {
        match self.u8()? {
            0 => Ok(None),
            1 => Ok(Some(self.u64()?)),
            _ => Err(protocol("bad option tag")),
        }
    }
    fn done(&self) -> Result<()> {
        if self.pos != self.buf.len() {
            return Err(protocol("trailing bytes in frame"));
        }
        Ok(())
    }
}

fn protocol(msg: &str) -> VaziError {
    VaziError::new(
        ErrorCode::ProtocolError,
        format!("shard SQL wire protocol: {msg}"),
    )
}

fn write_frame(stream: &mut (impl Write + ?Sized), payload: &[u8]) -> Result<()> {
    if payload.len() > MAX_FRAME_BYTES {
        return Err(VaziError::new(
            ErrorCode::PayloadTooLarge,
            format!(
                "shard SQL frame of {} bytes exceeds cap {MAX_FRAME_BYTES}",
                payload.len()
            ),
        ));
    }
    stream.write_all(&(payload.len() as u32).to_be_bytes())?;
    stream.write_all(payload)?;
    stream.flush()?;
    Ok(())
}

fn read_frame(stream: &mut (impl Read + ?Sized)) -> Result<Vec<u8>> {
    let mut header = [0u8; 4];
    stream.read_exact(&mut header)?;
    let len = u32::from_be_bytes(header) as usize;
    if len > MAX_FRAME_BYTES {
        return Err(protocol("frame exceeds cap"));
    }
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload)?;
    Ok(payload)
}

fn secret_matches(expected: Option<&str>, presented: &[u8]) -> bool {
    match expected {
        None => true,
        Some(secret) => {
            let secret = secret.as_bytes();
            let mut diff = (secret.len() ^ presented.len()) as u32;
            for i in 0..secret.len().max(presented.len()) {
                let a = secret.get(i).copied().unwrap_or(0);
                let b = presented.get(i).copied().unwrap_or(0);
                diff |= (a ^ b) as u32;
            }
            diff == 0
        }
    }
}

fn error_payload(err: &VaziError) -> Vec<u8> {
    let mut w = Writer(Vec::new());
    w.u8(WIRE_VERSION);
    w.u8(TAG_ERROR);
    w.u32(err.code.as_u32());
    w.string(&err.message);
    w.0
}

fn ok_payload(fill: impl FnOnce(&mut Writer)) -> Vec<u8> {
    let mut w = Writer(Vec::new());
    w.u8(WIRE_VERSION);
    w.u8(TAG_OK);
    fill(&mut w);
    w.0
}

// ---- Value codec ----------------------------------------------------------
//
// Every `vazi_types::Value` variant round-trips; an unknown tag on
// decode is a protocol error, never a guessed value.

fn write_decimal(w: &mut Writer, d: &Decimal) {
    w.i128(d.scaled);
    w.u8(d.scale);
}

fn read_decimal(r: &mut Reader) -> Result<Decimal> {
    Ok(Decimal {
        scaled: r.i128()?,
        scale: r.u8()?,
    })
}

fn write_quantity(w: &mut Writer, q: &Quantity) {
    write_decimal(w, &q.amount);
    w.string(&q.unit);
}

fn read_quantity(r: &mut Reader) -> Result<Quantity> {
    Ok(Quantity {
        amount: read_decimal(r)?,
        unit: r.string()?,
    })
}

fn write_value(w: &mut Writer, v: &Value) {
    match v {
        Value::Null => w.u8(0),
        Value::Bool(b) => {
            w.u8(1);
            w.u8(*b as u8);
        }
        Value::Int16(n) => {
            w.u8(2);
            w.0.extend_from_slice(&n.to_be_bytes());
        }
        Value::Int32(n) => {
            w.u8(3);
            w.0.extend_from_slice(&n.to_be_bytes());
        }
        Value::Int64(n) => {
            w.u8(4);
            w.i64(*n);
        }
        Value::UInt64(n) => {
            w.u8(5);
            w.u64(*n);
        }
        Value::Float64(f) => {
            w.u8(6);
            w.u64(f.to_bits());
        }
        Value::Decimal(d) => {
            w.u8(7);
            write_decimal(w, d);
        }
        Value::Text(s) => {
            w.u8(8);
            w.string(s);
        }
        Value::Binary(b) => {
            w.u8(9);
            w.bytes(b);
        }
        Value::Uuid(u) => {
            w.u8(10);
            w.0.extend_from_slice(&u.0);
        }
        Value::Json(s) => {
            w.u8(11);
            w.string(s);
        }
        Value::Date(d) => {
            w.u8(12);
            w.0.extend_from_slice(&d.0.to_be_bytes());
        }
        Value::Time(t) => {
            w.u8(13);
            w.i64(t.0);
        }
        Value::Timestamp(t) => {
            w.u8(14);
            w.i64(t.0);
        }
        Value::Money(m) => {
            w.u8(15);
            w.i128(m.minor);
            w.0.extend_from_slice(&m.currency);
        }
        Value::Percentage(p) => {
            w.u8(16);
            w.i64(p.0);
        }
        Value::Email(s) => {
            w.u8(17);
            w.string(s);
        }
        Value::Phone(s) => {
            w.u8(18);
            w.string(s);
        }
        Value::Geo(g) => {
            w.u8(19);
            w.u64(g.lat.to_bits());
            w.u64(g.lon.to_bits());
        }
        Value::Float32(f) => {
            w.u8(20);
            w.u32(f.to_bits());
        }
        Value::Enum(s) => {
            w.u8(21);
            w.string(s);
        }
        Value::Array(items) => {
            w.u8(22);
            w.u32(items.len() as u32);
            for item in items {
                write_value(w, item);
            }
        }
        Value::Interval(i) => {
            w.u8(23);
            w.0.extend_from_slice(&i.months.to_be_bytes());
            w.i64(i.micros);
        }
        Value::Timestamptz(t) => {
            w.u8(24);
            w.i64(t.micros_utc);
            w.0.extend_from_slice(&t.offset_minutes.to_be_bytes());
        }
        Value::Length(q) => {
            w.u8(25);
            write_quantity(w, q);
        }
        Value::Weight(q) => {
            w.u8(26);
            write_quantity(w, q);
        }
        Value::Temperature(q) => {
            w.u8(27);
            write_quantity(w, q);
        }
        Value::Duration(q) => {
            w.u8(28);
            write_quantity(w, q);
        }
    }
}

fn read_value(r: &mut Reader, depth: usize) -> Result<Value> {
    if depth > 32 {
        return Err(protocol("value nesting too deep"));
    }
    Ok(match r.u8()? {
        0 => Value::Null,
        1 => Value::Bool(r.u8()? != 0),
        2 => Value::Int16(i16::from_be_bytes(r.take(2)?.try_into().unwrap())),
        3 => Value::Int32(r.i32()?),
        4 => Value::Int64(r.i64()?),
        5 => Value::UInt64(r.u64()?),
        6 => Value::Float64(f64::from_bits(r.u64()?)),
        7 => Value::Decimal(read_decimal(r)?),
        8 => Value::Text(r.string()?),
        9 => Value::Binary(r.bytes()?),
        10 => {
            let mut b = [0u8; 16];
            b.copy_from_slice(r.take(16)?);
            Value::Uuid(Uuid(b))
        }
        11 => Value::Json(r.string()?),
        12 => Value::Date(Date(r.i32()?)),
        13 => Value::Time(Time(r.i64()?)),
        14 => Value::Timestamp(Timestamp(r.i64()?)),
        15 => {
            let minor = r.i128()?;
            let mut currency = [0u8; 3];
            currency.copy_from_slice(r.take(3)?);
            Value::Money(Money { minor, currency })
        }
        16 => Value::Percentage(Percentage(r.i64()?)),
        17 => Value::Email(r.string()?),
        18 => Value::Phone(r.string()?),
        19 => Value::Geo(GeoPoint {
            lat: f64::from_bits(r.u64()?),
            lon: f64::from_bits(r.u64()?),
        }),
        20 => Value::Float32(f32::from_bits(r.u32()?)),
        21 => Value::Enum(r.string()?),
        22 => {
            let count = r.u32()? as usize;
            if count > 1_000_000 {
                return Err(protocol("array value too large"));
            }
            let mut items = Vec::with_capacity(count.min(1024));
            for _ in 0..count {
                items.push(read_value(r, depth + 1)?);
            }
            Value::Array(items)
        }
        23 => Value::Interval(Interval {
            months: r.i32()?,
            micros: r.i64()?,
        }),
        24 => Value::Timestamptz(Timestamptz {
            micros_utc: r.i64()?,
            offset_minutes: i16::from_be_bytes(r.take(2)?.try_into().unwrap()),
        }),
        25 => Value::Length(read_quantity(r)?),
        26 => Value::Weight(read_quantity(r)?),
        27 => Value::Temperature(read_quantity(r)?),
        28 => Value::Duration(read_quantity(r)?),
        other => return Err(protocol(&format!("unknown value tag {other}"))),
    })
}

// ---- merge ordering -------------------------------------------------------
//
// Total order used only to merge scatter-gather rows by their
// ORDER BY keys. NULL placement mirrors the engine's
// `compare_for_sort` (NULLS FIRST for DESC, NULLS LAST for ASC,
// unless explicitly specified). Within one typed column this
// matches engine ordering for the common types; cross-type values
// (which a typed column does not produce) fall back to a fixed
// type rank so the merge is always deterministic.

fn type_rank(v: &Value) -> u8 {
    match v {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::Int16(_)
        | Value::Int32(_)
        | Value::Int64(_)
        | Value::UInt64(_)
        | Value::Float64(_)
        | Value::Float32(_)
        | Value::Decimal(_)
        | Value::Percentage(_) => 2,
        Value::Text(_) | Value::Json(_) | Value::Email(_) | Value::Phone(_) | Value::Enum(_) => 3,
        Value::Binary(_) => 4,
        Value::Uuid(_) => 5,
        Value::Date(_) | Value::Time(_) | Value::Timestamp(_) | Value::Timestamptz(_) => 6,
        Value::Interval(_) => 7,
        Value::Money(_) => 8,
        Value::Geo(_) => 9,
        Value::Array(_) => 10,
        Value::Length(_) | Value::Weight(_) | Value::Temperature(_) | Value::Duration(_) => 11,
    }
}

enum Num {
    Int(i128),
    Dec(Decimal),
    Float(f64),
}

fn as_num(v: &Value) -> Option<Num> {
    Some(match v {
        Value::Int16(n) => Num::Int(*n as i128),
        Value::Int32(n) => Num::Int(*n as i128),
        Value::Int64(n) => Num::Int(*n as i128),
        Value::UInt64(n) => Num::Int(*n as i128),
        Value::Percentage(p) => Num::Int(p.0 as i128),
        Value::Decimal(d) => Num::Dec(*d),
        Value::Float64(f) => Num::Float(*f),
        Value::Float32(f) => Num::Float(*f as f64),
        _ => return None,
    })
}

fn decimal_cmp(a: Decimal, b: Decimal) -> std::cmp::Ordering {
    let lhs = a.scaled.checked_mul(10i128.pow(b.scale as u32));
    let rhs = b.scaled.checked_mul(10i128.pow(a.scale as u32));
    match (lhs, rhs) {
        (Some(l), Some(r)) => l.cmp(&r),
        _ => {
            let fa = a.scaled as f64 / 10f64.powi(a.scale as i32);
            let fb = b.scaled as f64 / 10f64.powi(b.scale as i32);
            fa.total_cmp(&fb)
        }
    }
}

fn num_cmp(a: &Num, b: &Num) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (a, b) {
        (Num::Int(x), Num::Int(y)) => x.cmp(y),
        (Num::Dec(x), Num::Dec(y)) => decimal_cmp(*x, *y),
        (Num::Int(x), Num::Dec(y)) => decimal_cmp(
            Decimal {
                scaled: *x,
                scale: 0,
            },
            *y,
        ),
        (Num::Dec(x), Num::Int(y)) => decimal_cmp(
            *x,
            Decimal {
                scaled: *y,
                scale: 0,
            },
        ),
        _ => {
            let fa = match a {
                Num::Int(x) => *x as f64,
                Num::Dec(d) => d.scaled as f64 / 10f64.powi(d.scale as i32),
                Num::Float(f) => *f,
            };
            let fb = match b {
                Num::Int(y) => *y as f64,
                Num::Dec(d) => d.scaled as f64 / 10f64.powi(d.scale as i32),
                Num::Float(f) => *f,
            };
            if fa.is_nan() && fb.is_nan() {
                Ordering::Equal
            } else if fa.is_nan() {
                Ordering::Greater
            } else if fb.is_nan() {
                Ordering::Less
            } else {
                fa.total_cmp(&fb)
            }
        }
    }
}

fn temporal_micros(v: &Value) -> Option<i128> {
    Some(match v {
        Value::Date(d) => d.0 as i128 * 86_400_000_000,
        Value::Time(t) => t.0 as i128,
        Value::Timestamp(t) => t.0 as i128,
        Value::Timestamptz(t) => t.micros_utc as i128,
        _ => return None,
    })
}

fn string_of(v: &Value) -> Option<&str> {
    match v {
        Value::Text(s) | Value::Json(s) | Value::Email(s) | Value::Phone(s) | Value::Enum(s) => {
            Some(s)
        }
        _ => None,
    }
}

fn quantity_of(v: &Value) -> Option<&Quantity> {
    match v {
        Value::Length(q) | Value::Weight(q) | Value::Temperature(q) | Value::Duration(q) => Some(q),
        _ => None,
    }
}

/// Compare two non-NULL values for the scatter merge.
fn merge_cmp(a: &Value, b: &Value) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    if let (Some(x), Some(y)) = (as_num(a), as_num(b)) {
        return num_cmp(&x, &y);
    }
    if let (Some(x), Some(y)) = (string_of(a), string_of(b)) {
        return x.cmp(y);
    }
    if let (Some(x), Some(y)) = (temporal_micros(a), temporal_micros(b)) {
        return x.cmp(&y);
    }
    match (a, b) {
        (Value::Bool(x), Value::Bool(y)) => x.cmp(y),
        (Value::Binary(x), Value::Binary(y)) => x.cmp(y),
        (Value::Uuid(x), Value::Uuid(y)) => x.0.cmp(&y.0),
        (Value::Interval(x), Value::Interval(y)) => {
            x.months.cmp(&y.months).then(x.micros.cmp(&y.micros))
        }
        (Value::Money(x), Value::Money(y)) => {
            x.currency.cmp(&y.currency).then(x.minor.cmp(&y.minor))
        }
        (Value::Geo(x), Value::Geo(y)) => x.lat.total_cmp(&y.lat).then(x.lon.total_cmp(&y.lon)),
        (Value::Array(x), Value::Array(y)) => {
            for (xi, yi) in x.iter().zip(y.iter()) {
                let ord = merge_cmp_nullable(xi, yi, true, None);
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            x.len().cmp(&y.len())
        }
        _ => match (quantity_of(a), quantity_of(b)) {
            (Some(x), Some(y)) => x.unit.cmp(&y.unit).then(decimal_cmp(x.amount, y.amount)),
            _ => type_rank(a).cmp(&type_rank(b)),
        },
    }
}

fn merge_cmp_nullable(
    a: &Value,
    b: &Value,
    asc: bool,
    nulls_first: Option<bool>,
) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let nf = nulls_first.unwrap_or(!asc);
    match (matches!(a, Value::Null), matches!(b, Value::Null)) {
        (true, true) => Ordering::Equal,
        (true, false) => {
            if nf {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (false, true) => {
            if nf {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (false, false) => {
            let ord = merge_cmp(a, b);
            if asc {
                ord
            } else {
                ord.reverse()
            }
        }
    }
}

// ---- node side ------------------------------------------------------------

/// Options for [`ShardSqlNode`].
#[derive(Debug, Clone, Default)]
pub struct ShardSqlNodeOptions {
    /// Shared secret clients must present; `None` = open
    /// (loopback development only — see module docs). With `tls`
    /// set it is an additional gate on top of mTLS.
    pub secret: Option<String>,
    /// mTLS server config: when set, every connection must
    /// complete a TLS handshake presenting a client certificate
    /// chaining to the configured CA (build it with
    /// `crate::tls::load_server_config_with_client_auth(.., true)`);
    /// plaintext or wrongly-certificated connections are refused
    /// before any frame is read. `None` = plaintext TCP.
    pub tls: Option<Arc<rustls::ServerConfig>>,
    /// Fence sidecar file, WP-6 format (`"{epoch}\n"`, e.g. the
    /// node's `shard-fence.txt`). Loaded at start, re-read before
    /// every statement (so fencing raised through the WP-6 endpoint
    /// on the same node directory is honoured here), and updated —
    /// never lowered — when this endpoint raises the fence.
    pub fence_file: Option<PathBuf>,
}

/// The SQL endpoint of one shard node: wraps the node's real
/// database and answers hello/fence/exec frames. Transport-free —
/// [`ShardSqlNode::handle_frame`] is the seam the integrator can
/// dispatch to from the WP-6 node server; [`ShardSqlServer`] is a
/// standalone TCP server around it for the interim wiring.
pub struct ShardSqlNode {
    id: NodeId,
    db: Arc<VaziDb>,
    secret: Option<String>,
    tls: Option<Arc<rustls::ServerConfig>>,
    fence_file: Option<PathBuf>,
    fenced_epoch: AtomicU64,
}

impl ShardSqlNode {
    pub fn new(
        id: impl Into<String>,
        db: Arc<VaziDb>,
        options: ShardSqlNodeOptions,
    ) -> Result<ShardSqlNode> {
        let mut fence = 0u64;
        if let Some(path) = &options.fence_file {
            if let Some(existing) = load_fence_file(path)? {
                fence = existing;
            }
        }
        Ok(ShardSqlNode {
            id: id.into(),
            db,
            secret: options.secret,
            tls: options.tls,
            fence_file: options.fence_file,
            fenced_epoch: AtomicU64::new(fence),
        })
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    /// True when this node requires mTLS from coordinators.
    pub fn tls_enabled(&self) -> bool {
        self.tls.is_some()
    }

    pub fn db(&self) -> &Arc<VaziDb> {
        &self.db
    }

    /// A fresh engine session for one client connection.
    pub fn new_session(&self) -> Session {
        self.db.session()
    }

    /// Current fence: the in-memory value, raised by whatever the
    /// fence file says (the WP-6 endpoint may have raised it).
    pub fn fenced_epoch(&self) -> u64 {
        let mut fence = self.fenced_epoch.load(Ordering::SeqCst);
        if let Some(path) = &self.fence_file {
            if let Ok(Some(on_disk)) = load_fence_file(path) {
                if on_disk > fence {
                    fence = on_disk;
                    self.fenced_epoch.fetch_max(on_disk, Ordering::SeqCst);
                }
            }
        }
        fence
    }

    /// Raise the fence (never lower it), persisting to the fence
    /// file when configured. Returns the resulting fence.
    pub fn fence(&self, epoch: u64) -> Result<u64> {
        let current = self.fenced_epoch();
        if epoch > current {
            self.fenced_epoch.fetch_max(epoch, Ordering::SeqCst);
            if let Some(path) = &self.fence_file {
                persist_fence_file(path, epoch)?;
            }
        }
        Ok(self.fenced_epoch())
    }

    fn check_epoch(&self, epoch: u64) -> Result<()> {
        let fenced = self.fenced_epoch();
        if epoch < fenced {
            return Err(VaziError::new(
                ErrorCode::SchemaConflict,
                format!(
                    "stale epoch {epoch} fenced on node {} (current epoch {fenced}); \
                     writer holds an outdated shard map",
                    self.id
                ),
            ));
        }
        Ok(())
    }

    /// Handle one request frame on `session` (one session per
    /// connection, so `BEGIN`…`COMMIT` state lives where the
    /// engine keeps it). Always returns a response frame; errors
    /// travel as tag-255 frames carrying the original `ErrorCode`.
    pub fn handle_frame(&self, session: &mut Session, payload: &[u8]) -> Vec<u8> {
        match self.dispatch(session, payload) {
            Ok(bytes) => bytes,
            Err(err) => error_payload(&err),
        }
    }

    fn dispatch(&self, session: &mut Session, payload: &[u8]) -> Result<Vec<u8>> {
        let mut r = Reader::new(payload);
        let version = r.u8()?;
        if version != WIRE_VERSION {
            return Err(VaziError::new(
                ErrorCode::UnsupportedVersion,
                format!("shard SQL wire version {version} not supported (expected {WIRE_VERSION})"),
            ));
        }
        let tag = r.u8()?;
        let secret_len = {
            let b = r.take(2)?;
            u16::from_be_bytes(b.try_into().unwrap()) as usize
        };
        if secret_len > MAX_SECRET_BYTES {
            return Err(protocol("secret field too large"));
        }
        let secret = r.take(secret_len)?;
        if !secret_matches(self.secret.as_deref(), secret) {
            return Err(VaziError::new(
                ErrorCode::AuthenticationFailed,
                format!("shard node {} rejected the presented secret", self.id),
            ));
        }
        match tag {
            TAG_SQL_HELLO => {
                r.done()?;
                let fenced = self.fenced_epoch();
                Ok(ok_payload(|w| {
                    w.string(&self.id);
                    w.u64(fenced);
                }))
            }
            TAG_SQL_FENCE => {
                let epoch = r.u64()?;
                r.done()?;
                let fenced = self.fence(epoch)?;
                Ok(ok_payload(|w| w.u64(fenced)))
            }
            TAG_SQL_EXEC => {
                let epoch = r.u64()?;
                let shard_filter = match r.u8()? {
                    0 => None,
                    1 => Some(ShardFilter {
                        shard: r.u32()?,
                        num_shards: r.u32()?,
                        key_column: r.string()?,
                    }),
                    _ => return Err(protocol("bad shard filter tag")),
                };
                let max_rows = r.opt_u64()?;
                let sql = r.string()?;
                let param_count = r.u32()? as usize;
                if param_count > 100_000 {
                    return Err(protocol("too many bound parameters"));
                }
                let mut params = Vec::with_capacity(param_count.min(1024));
                for _ in 0..param_count {
                    params.push(read_value(&mut r, 0)?);
                }
                r.done()?;
                // Fencing is checked before execution, exactly as
                // WP-6 checks a record's epoch before applying it.
                self.check_epoch(epoch)?;
                let mut statements = parse_all(&sql)?;
                if statements.len() != 1 {
                    return Err(VaziError::invalid(format!(
                        "shard SQL RPC executes exactly one statement, got {}",
                        statements.len()
                    )));
                }
                let mut stmt = statements.remove(0);
                if let Some(filter) = &shard_filter {
                    // Scatter-gather leg: this node holds rows for
                    // several shards (every shard it owns, primary
                    // or replica), so the coordinator's per-shard
                    // query must be filtered to this shard's rows
                    // before any limit is applied — otherwise other
                    // shards' rows consume the window and rows are
                    // duplicated across legs. The key column is
                    // prepended to the projection (ordinals in
                    // ORDER BY shift by one), LIMIT/OFFSET are
                    // cleared (the coordinator applies them after
                    // the merge), and rows are filtered by the same
                    // hash placement the router used.
                    match &mut stmt {
                        Statement::Select(sel) => {
                            sel.projections.insert(
                                0,
                                Projection::Expr(
                                    Expr::Column {
                                        qualifier: None,
                                        name: filter.key_column.clone(),
                                    },
                                    Some("__vazi_shard_key".to_string()),
                                ),
                            );
                            for (expr, _, _) in &mut sel.order_by {
                                match expr {
                                    Expr::Literal(Value::Int64(n)) => *n += 1,
                                    Expr::Literal(Value::Int32(n)) => *n += 1,
                                    _ => {}
                                }
                            }
                            sel.limit = None;
                            sel.offset = None;
                        }
                        _ => return Err(protocol("shard filter sent for a non-SELECT statement")),
                    }
                }
                let mut result = session.execute_statement(stmt, &params)?;
                if let Some(filter) = &shard_filter {
                    if filter.num_shards == 0 {
                        return Err(protocol("shard filter with zero shards"));
                    }
                    if !result.columns.is_empty() {
                        result.columns.remove(0);
                    }
                    let mut kept = Vec::with_capacity(result.rows.len());
                    for mut row in result.rows {
                        if row.is_empty() {
                            return Err(protocol("shard-filtered row without key cell"));
                        }
                        let key = row.remove(0);
                        let canonical = canonical_shard_key(&key).map_err(|e| {
                            VaziError::new(
                                e.code,
                                format!(
                                    "row on node {} has an unroutable shard key \
                                     in column {:?}: {}",
                                    self.id, filter.key_column, e.message
                                ),
                            )
                        })?;
                        if shard_of(filter.num_shards, &canonical) == filter.shard {
                            kept.push(row);
                        }
                    }
                    result.rows = kept;
                    result.rows_affected = result.rows.len() as u64;
                }
                let mut truncated = false;
                if let Some(cap) = max_rows {
                    let cap = cap as usize;
                    if result.rows.len() > cap {
                        result.rows.truncate(cap);
                        truncated = true;
                    }
                }
                let fenced = self.fenced_epoch();
                Ok(ok_payload(|w| {
                    w.u64(fenced);
                    w.u8(truncated as u8);
                    w.u64(result.rows_affected);
                    w.string(&result.message);
                    w.u32(result.columns.len() as u32);
                    for col in &result.columns {
                        w.string(col);
                    }
                    w.u32(result.rows.len() as u32);
                    for row in &result.rows {
                        w.u32(row.len() as u32);
                        for value in row {
                            write_value(w, value);
                        }
                    }
                }))
            }
            TAG_SQL_PREPARE => {
                let epoch = r.u64()?;
                let gid = r.string()?;
                r.done()?;
                self.check_epoch(epoch)?;
                session.prepare_transaction(&gid)?;
                Ok(ok_payload(|w| w.string(&gid)))
            }
            TAG_SQL_COMMIT_PREPARED | TAG_SQL_ABORT_PREPARED => {
                let epoch = r.u64()?;
                let gid = r.string()?;
                r.done()?;
                self.check_epoch(epoch)?;
                if tag == TAG_SQL_COMMIT_PREPARED {
                    self.db.commit_prepared(&gid)?;
                } else {
                    self.db.abort_prepared(&gid)?;
                }
                Ok(ok_payload(|w| w.string(&gid)))
            }
            TAG_SQL_PREPARED_STATUS => {
                let epoch = r.u64()?;
                let gid = r.string()?;
                r.done()?;
                self.check_epoch(epoch)?;
                let code = match self.db.prepared_status(&gid) {
                    vazi_sql::PreparedStatus::Prepared => 0u8,
                    vazi_sql::PreparedStatus::Committed => 1,
                    vazi_sql::PreparedStatus::Aborted => 2,
                    vazi_sql::PreparedStatus::Unknown => 3,
                };
                Ok(ok_payload(|w| w.u8(code)))
            }
            other => Err(protocol(&format!("unknown SQL RPC tag {other}"))),
        }
    }
}

fn load_fence_file(path: &std::path::Path) -> Result<Option<u64>> {
    match std::fs::read_to_string(path) {
        Ok(text) => {
            let epoch: u64 = text.trim().parse().map_err(|_| {
                VaziError::new(
                    ErrorCode::EncodingError,
                    format!("fence file {} does not contain an epoch", path.display()),
                )
            })?;
            Ok(Some(epoch))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

fn persist_fence_file(path: &std::path::Path, epoch: u64) -> Result<()> {
    // Never lower the persisted fence (WP-6 rule).
    if let Some(existing) = load_fence_file(path)? {
        if existing >= epoch {
            return Ok(());
        }
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("txt.tmp");
    {
        let mut file = std::fs::File::create(&tmp)?;
        file.write_all(format!("{epoch}\n").as_bytes())?;
        file.sync_all()?;
    }
    std::fs::rename(&tmp, path)?;
    Ok(())
}

/// Standalone TCP server for a [`ShardSqlNode`] (thread per
/// connection, bounded). The interim wiring until tags 16..=18 are
/// dispatched inside the WP-6 node server; see module docs.
pub struct ShardSqlServer {
    node: Arc<ShardSqlNode>,
    addr: std::net::SocketAddr,
    shutdown: Arc<AtomicBool>,
    accept_thread: Option<std::thread::JoinHandle<()>>,
}

impl ShardSqlServer {
    pub fn start(
        node: Arc<ShardSqlNode>,
        addr: &str,
        max_connections: usize,
        io_timeout: Duration,
    ) -> Result<ShardSqlServer> {
        let listener = TcpListener::bind(addr).map_err(|e| {
            VaziError::new(
                ErrorCode::Io,
                format!("shard SQL node {} cannot bind {addr}: {e}", node.id),
            )
        })?;
        listener.set_nonblocking(true)?;
        let bound = listener.local_addr()?;
        let shutdown = Arc::new(AtomicBool::new(false));
        let active = Arc::new(AtomicUsize::new(0));
        let accept_thread = {
            let node = node.clone();
            let shutdown = shutdown.clone();
            std::thread::spawn(move || loop {
                if shutdown.load(Ordering::SeqCst) {
                    break;
                }
                match listener.accept() {
                    Ok((stream, _peer)) => {
                        if active.load(Ordering::SeqCst) >= max_connections {
                            if node.tls.is_none() {
                                let mut stream = stream;
                                let _ = write_frame(
                                    &mut stream,
                                    &error_payload(&VaziError::new(
                                        ErrorCode::RateLimited,
                                        "shard SQL node connection limit reached",
                                    )),
                                );
                            }
                            // With mTLS there is no plaintext frame
                            // to send; dropping is the refusal.
                            continue;
                        }
                        active.fetch_add(1, Ordering::SeqCst);
                        let node = node.clone();
                        let active = active.clone();
                        std::thread::spawn(move || {
                            serve_sql_connection(stream, &node, io_timeout);
                            active.fetch_sub(1, Ordering::SeqCst);
                        });
                    }
                    Err(_) => std::thread::sleep(Duration::from_millis(10)),
                }
            })
        };
        Ok(ShardSqlServer {
            node,
            addr: bound,
            shutdown,
            accept_thread: Some(accept_thread),
        })
    }

    pub fn addr(&self) -> std::net::SocketAddr {
        self.addr
    }

    pub fn node(&self) -> &Arc<ShardSqlNode> {
        &self.node
    }

    /// Stop accepting new connections. In-flight RPCs finish on
    /// their own threads; dropping the server does the same.
    pub fn shutdown(mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(handle) = self.accept_thread.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for ShardSqlServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(handle) = self.accept_thread.take() {
            let _ = handle.join();
        }
    }
}

fn serve_sql_connection(stream: TcpStream, node: &Arc<ShardSqlNode>, io_timeout: Duration) {
    stream.set_nodelay(true).ok();
    stream.set_read_timeout(Some(io_timeout)).ok();
    stream.set_write_timeout(Some(io_timeout)).ok();
    // With mTLS configured the handshake (including the required
    // client certificate) must succeed before any frame is read;
    // plaintext and wrong-CA connections die here.
    let mut stream = match &node.tls {
        Some(config) => match crate::tls::ConnStream::accept_tls(stream, config.clone()) {
            Ok(s) => s,
            Err(e) => {
                crate::log(
                    "warn",
                    "shard_node_tls_rejected",
                    &format!("node={} error={}", node.id, e.message),
                );
                return;
            }
        },
        None => crate::tls::ConnStream::plain(stream),
    };
    let mut session = node.new_session();
    loop {
        let payload = match read_frame(&mut stream) {
            Ok(p) => p,
            Err(_) => return, // client went away / timed out
        };
        let response = node.handle_frame(&mut session, &payload);
        if write_frame(&mut stream, &response).is_err() {
            return;
        }
    }
}

// ---- client ---------------------------------------------------------------

/// Scatter-gather leg filter: keep only rows whose shard-key
/// column hashes to `shard` of `num_shards` (see node dispatch).
#[derive(Debug, Clone)]
struct ShardFilter {
    shard: u32,
    num_shards: u32,
    key_column: String,
}

/// One node's answer to an exec RPC.
struct NodeExecResult {
    result: QueryResult,
    truncated: bool,
}

/// A connection to one shard node's SQL endpoint. Autocommit
/// routing opens one per RPC (like WP-6); transaction sessions keep
/// theirs open so engine transaction state persists.
struct NodeConn {
    member: ShardMember,
    stream: crate::tls::ClientConnStream,
    secret: Option<String>,
}

impl NodeConn {
    fn connect(
        member: &ShardMember,
        secret: Option<&str>,
        tls: Option<&ShardTls>,
        timeout: Duration,
    ) -> Result<NodeConn> {
        let addrs: Vec<std::net::SocketAddr> = member
            .addr
            .to_socket_addrs()
            .map_err(|e| unavailable(member, &format!("cannot resolve address: {e}")))?
            .collect();
        if addrs.is_empty() {
            return Err(unavailable(member, "address resolved to nothing"));
        }
        let mut last_err = None;
        let mut stream = None;
        for addr in &addrs {
            match TcpStream::connect_timeout(addr, timeout) {
                Ok(s) => {
                    stream = Some(s);
                    break;
                }
                Err(e) => last_err = Some(e),
            }
        }
        let stream = match stream {
            Some(s) => s,
            None => {
                return Err(unavailable(
                    member,
                    &format!(
                        "connect failed: {}",
                        last_err.map(|e| e.to_string()).unwrap_or_default()
                    ),
                ))
            }
        };
        stream.set_nodelay(true).ok();
        stream.set_read_timeout(Some(timeout)).ok();
        stream.set_write_timeout(Some(timeout)).ok();
        let stream = match tls {
            Some(tls) => crate::tls::ClientConnStream::connect_tls(
                stream,
                tls.client.clone(),
                &tls.server_name_for(member),
            )
            .map_err(|e| unavailable(member, &format!("mTLS handshake failed: {}", e.message)))?,
            None => crate::tls::ClientConnStream::plain(stream),
        };
        Ok(NodeConn {
            member: member.clone(),
            stream,
            secret: secret.map(|s| s.to_string()),
        })
    }

    fn rpc(&mut self, tag: u8, fill: impl FnOnce(&mut Writer)) -> Result<Vec<u8>> {
        let mut w = Writer(Vec::new());
        w.u8(WIRE_VERSION);
        w.u8(tag);
        let secret = self.secret.as_deref().unwrap_or("");
        if secret.len() > MAX_SECRET_BYTES {
            return Err(VaziError::invalid("shard secret too long"));
        }
        w.0.extend_from_slice(&(secret.len() as u16).to_be_bytes());
        w.0.extend_from_slice(secret.as_bytes());
        fill(&mut w);
        if w.0.len() > MAX_FRAME_BYTES {
            return Err(VaziError::new(
                ErrorCode::PayloadTooLarge,
                format!(
                    "statement for shard node {} exceeds the {MAX_FRAME_BYTES}-byte RPC frame cap",
                    self.member.id
                ),
            ));
        }
        write_frame(&mut self.stream, &w.0)
            .map_err(|e| unavailable(&self.member, &format!("send failed: {}", e.message)))?;
        let payload = read_frame(&mut self.stream)
            .map_err(|e| unavailable(&self.member, &format!("no response: {}", e.message)))?;
        let mut r = Reader::new(&payload);
        let version = r.u8()?;
        if version != WIRE_VERSION {
            return Err(protocol(&format!(
                "node {} answered wire version {version}",
                self.member.id
            )));
        }
        match r.u8()? {
            TAG_OK => Ok(payload[2..].to_vec()),
            TAG_ERROR => {
                let code = ErrorCode::from_u32(r.u32()?).unwrap_or(ErrorCode::Internal);
                let message = r.string()?;
                Err(VaziError::new(
                    code,
                    format!(
                        "shard node {} at {}: {message}",
                        self.member.id, self.member.addr
                    ),
                ))
            }
            other => Err(protocol(&format!(
                "node {} answered unknown response tag {other}",
                self.member.id
            ))),
        }
    }

    /// Hello + identity check: the node at the address must report
    /// the id we expect, otherwise routing to it would silently
    /// write another node's shards. Returns its fenced epoch.
    fn hello(&mut self) -> Result<u64> {
        let body = self.rpc(TAG_SQL_HELLO, |_| {})?;
        let mut r = Reader::new(&body);
        let id = r.string()?;
        let fenced = r.u64()?;
        r.done()?;
        if id != self.member.id {
            return Err(VaziError::new(
                ErrorCode::ProtocolError,
                format!(
                    "shard node identity mismatch: expected {:?} at {}, \
                     but the node there reports {:?}; refusing to route to it",
                    self.member.id, self.member.addr, id
                ),
            ));
        }
        Ok(fenced)
    }

    fn fence(&mut self, epoch: u64) -> Result<u64> {
        let body = self.rpc(TAG_SQL_FENCE, |w| w.u64(epoch))?;
        let mut r = Reader::new(&body);
        let fenced = r.u64()?;
        r.done()?;
        Ok(fenced)
    }

    fn exec(
        &mut self,
        epoch: u64,
        sql: &str,
        params: &[Value],
        shard_filter: Option<&ShardFilter>,
        max_rows: Option<u64>,
    ) -> Result<NodeExecResult> {
        let body = self.rpc(TAG_SQL_EXEC, |w| {
            w.u64(epoch);
            match shard_filter {
                None => w.u8(0),
                Some(filter) => {
                    w.u8(1);
                    w.u32(filter.shard);
                    w.u32(filter.num_shards);
                    w.string(&filter.key_column);
                }
            }
            w.opt_u64(max_rows);
            w.string(sql);
            w.u32(params.len() as u32);
            for param in params {
                write_value(w, param);
            }
        })?;
        let mut r = Reader::new(&body);
        let _fenced_epoch = r.u64()?;
        let truncated = r.u8()? != 0;
        let rows_affected = r.u64()?;
        let message = r.string()?;
        let col_count = r.u32()? as usize;
        if col_count > 100_000 {
            return Err(protocol("too many result columns"));
        }
        let mut columns = Vec::with_capacity(col_count.min(1024));
        for _ in 0..col_count {
            columns.push(r.string()?);
        }
        let row_count = r.u32()? as usize;
        if row_count > 10_000_000 {
            return Err(protocol("too many result rows"));
        }
        let mut rows = Vec::with_capacity(row_count.min(8192));
        for _ in 0..row_count {
            let cell_count = r.u32()? as usize;
            if cell_count != col_count {
                return Err(protocol("result row width does not match columns"));
            }
            let mut row = Vec::with_capacity(cell_count);
            for _ in 0..cell_count {
                row.push(read_value(&mut r, 0)?);
            }
            rows.push(row);
        }
        r.done()?;
        Ok(NodeExecResult {
            result: QueryResult {
                columns,
                rows,
                rows_affected,
                message,
            },
            truncated,
        })
    }
}

impl NodeConn {
    fn prepare(&mut self, epoch: u64, gid: &str) -> Result<()> {
        self.rpc(TAG_SQL_PREPARE, |w| {
            w.u64(epoch);
            w.string(gid);
        })?;
        Ok(())
    }
    fn resolve_prepared(&mut self, epoch: u64, gid: &str, commit: bool) -> Result<()> {
        let tag = if commit {
            TAG_SQL_COMMIT_PREPARED
        } else {
            TAG_SQL_ABORT_PREPARED
        };
        self.rpc(tag, |w| {
            w.u64(epoch);
            w.string(gid);
        })?;
        Ok(())
    }
}

fn unavailable(member: &ShardMember, why: &str) -> VaziError {
    VaziError::new(
        ErrorCode::Io,
        format!(
            "shard node {} at {} unavailable: {why}",
            member.id, member.addr
        ),
    )
}

/// Transport-level failure (node down/unreachable/timed out), as
/// opposed to an application error the node itself returned. The
/// router degrades around the former and hard-fails on the latter,
/// mirroring `RemoteShardNode::is_unavailable`.
fn is_unavailable(err: &VaziError) -> bool {
    err.code == ErrorCode::Io
}

// ---- statement analysis ---------------------------------------------------
//
// The router parses with the engine's own parser (`vazi-sql`) and
// decides placement from the AST — never from text matching. Every
// shape it cannot place correctly is a specific error here, before
// any node is contacted.

#[derive(Debug, Clone, PartialEq, Eq)]
enum OrderColumn {
    Name(String),
    Ordinal(usize),
}

#[derive(Debug, Clone)]
struct OrderKey {
    column: OrderColumn,
    asc: bool,
    nulls_first: Option<bool>,
}

#[derive(Debug, Clone)]
struct ScatterPlan {
    /// `None` = every shard; `Some` = only these (IN-list).
    shards: Option<Vec<u32>>,
    /// Shard-key column the node filters its leg by.
    shard_key: String,
    limit: Option<u64>,
    offset: u64,
    order_by: Vec<OrderKey>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PlanKind {
    Read,
    Write,
    Ddl,
}

#[derive(Debug, Clone)]
struct Plan {
    kind: PlanKind,
    table: String,
    /// Single-shard placement (point read/write).
    shard: Option<u32>,
    scatter: Option<ScatterPlan>,
}

/// Where a routed write lands, for batch pre-validation (see
/// [`ShardRouter::planned_write`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PlannedWrite {
    Shard(u32),
    /// DDL broadcast to every member.
    Broadcast,
}

fn unsupported(msg: impl Into<String>) -> VaziError {
    VaziError::new(ErrorCode::NotImplemented, msg.into())
}

fn eq_ci(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b)
}

/// Constant-fold an expression the router must know at routing
/// time: literals, bound parameters, negated literals, casts of
/// constants (a cast does not change the canonical key string for
/// the scalar types that can be shard keys). Anything else is not
/// a routing constant.
fn const_value(expr: &Expr, params: &[Value]) -> Option<Value> {
    match expr {
        Expr::Literal(v) => Some(v.clone()),
        Expr::Param(idx) => params.get(*idx).cloned(),
        Expr::Unary {
            op: UnaryOp::Neg,
            expr,
        } => match const_value(expr, params)? {
            Value::Int16(n) => Some(Value::Int64(-(n as i64))),
            Value::Int32(n) => Some(Value::Int64(-(n as i64))),
            Value::Int64(n) => n.checked_neg().map(Value::Int64),
            Value::Float64(f) => Some(Value::Float64(-f)),
            Value::Float32(f) => Some(Value::Float32(-f)),
            Value::Decimal(d) => Some(Value::Decimal(Decimal {
                scaled: -d.scaled,
                scale: d.scale,
            })),
            _ => None,
        },
        Expr::Cast { expr, .. } => const_value(expr, params),
        _ => None,
    }
}

fn const_u64(expr: &Expr, params: &[Value], what: &str) -> Result<u64> {
    match const_value(expr, params) {
        Some(Value::Int16(n)) if n >= 0 => Ok(n as u64),
        Some(Value::Int32(n)) if n >= 0 => Ok(n as u64),
        Some(Value::Int64(n)) if n >= 0 => Ok(n as u64),
        Some(Value::UInt64(n)) => Ok(n),
        _ => Err(VaziError::invalid(format!(
            "{what} must be a non-negative integer literal or bound parameter \
             for shard routing"
        ))),
    }
}

/// Does this expression contain a subquery or window function?
/// Both read data the router has not placed, so both are refused
/// in routed statements.
fn expr_has_unplaced_read(expr: &Expr) -> bool {
    match expr {
        Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists(_) | Expr::Window { .. } => true,
        Expr::Unary { expr, .. } => expr_has_unplaced_read(expr),
        Expr::Binary { left, right, .. } => {
            expr_has_unplaced_read(left) || expr_has_unplaced_read(right)
        }
        Expr::IsNull { expr, .. }
        | Expr::IsDistinct { expr, .. }
        | Expr::IsBool { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Collate { expr, .. }
        | Expr::AtTimeZone { expr, .. } => expr_has_unplaced_read(expr),
        Expr::In { expr, list, .. } => {
            expr_has_unplaced_read(expr) || list.iter().any(expr_has_unplaced_read)
        }
        Expr::Like { expr, pattern, .. } => {
            expr_has_unplaced_read(expr) || expr_has_unplaced_read(pattern)
        }
        Expr::AnyAll { expr, array, .. } => {
            expr_has_unplaced_read(expr) || expr_has_unplaced_read(array)
        }
        Expr::Subscript { expr, index } => {
            expr_has_unplaced_read(expr) || expr_has_unplaced_read(index)
        }
        Expr::Between { expr, lo, hi, .. } => {
            expr_has_unplaced_read(expr) || expr_has_unplaced_read(lo) || expr_has_unplaced_read(hi)
        }
        Expr::Func { args, filter, .. } => {
            args.iter().any(expr_has_unplaced_read)
                || filter
                    .as_deref()
                    .map(expr_has_unplaced_read)
                    .unwrap_or(false)
        }
        Expr::JsonOp { expr, path, .. } => {
            expr_has_unplaced_read(expr) || expr_has_unplaced_read(path)
        }
        Expr::ArrayLiteral(items) => items.iter().any(expr_has_unplaced_read),
        Expr::Case {
            operand,
            whens,
            else_,
        } => {
            operand
                .as_deref()
                .map(expr_has_unplaced_read)
                .unwrap_or(false)
                || whens
                    .iter()
                    .any(|(a, b)| expr_has_unplaced_read(a) || expr_has_unplaced_read(b))
                || else_
                    .as_deref()
                    .map(expr_has_unplaced_read)
                    .unwrap_or(false)
        }
        Expr::Literal(_) | Expr::Default | Expr::Param(_) | Expr::Column { .. } => false,
    }
}

fn check_no_unplaced_reads(exprs: &[&Expr], what: &str) -> Result<()> {
    if exprs.iter().any(|e| expr_has_unplaced_read(e)) {
        return Err(unsupported(format!(
            "{what} with a subquery or window function cannot be shard-routed \
             in this phase: it would read data the router has not placed"
        )));
    }
    Ok(())
}

fn is_key_column(expr: &Expr, table: &ShardedTable, alias: &str) -> bool {
    match expr {
        Expr::Column { qualifier, name } => {
            eq_ci(name, &table.shard_key)
                && match qualifier {
                    None => true,
                    Some(q) => eq_ci(q, &table.name) || eq_ci(q, alias),
                }
        }
        _ => false,
    }
}

enum KeyRoute {
    Single(Value),
    InList(Vec<Value>),
}

/// Find a shard-key equality / IN-list among the top-level AND
/// conjuncts of a WHERE clause. Equalities buried under OR or NOT
/// do not pin a shard and are ignored here (the statement then
/// scatters or is refused, never misrouted).
fn find_key_route(
    where_: Option<&Expr>,
    table: &ShardedTable,
    alias: &str,
    params: &[Value],
) -> Option<KeyRoute> {
    fn conjuncts<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
        match expr {
            Expr::Binary {
                op: BinaryOp::And,
                left,
                right,
            } => {
                conjuncts(left, out);
                conjuncts(right, out);
            }
            other => out.push(other),
        }
    }
    let where_ = where_?;
    let mut parts = Vec::new();
    conjuncts(where_, &mut parts);
    let mut in_list: Option<KeyRoute> = None;
    for part in parts {
        match part {
            Expr::Binary {
                op: BinaryOp::Eq,
                left,
                right,
            } => {
                if is_key_column(left, table, alias) {
                    if let Some(v) = const_value(right, params) {
                        return Some(KeyRoute::Single(v));
                    }
                }
                if is_key_column(right, table, alias) {
                    if let Some(v) = const_value(left, params) {
                        return Some(KeyRoute::Single(v));
                    }
                }
            }
            Expr::In {
                expr,
                list,
                negated,
            } if !negated && is_key_column(expr, table, alias) => {
                let values: Option<Vec<Value>> =
                    list.iter().map(|e| const_value(e, params)).collect();
                if let Some(values) = values {
                    if !values.is_empty() {
                        in_list = Some(KeyRoute::InList(values));
                    }
                }
            }
            _ => {}
        }
    }
    in_list
}

struct RouterInner {
    map: RouterShardMap,
    members: Vec<ShardMember>,
    tables: HashMap<String, ShardedTable>,
}

impl RouterInner {
    fn table(&self, name: &str) -> Result<&ShardedTable> {
        self.tables.get(&name.to_ascii_lowercase()).ok_or_else(|| {
            unsupported(format!(
                "table {name:?} is not a registered sharded table; \
                 the shard router only routes registered tables \
                 (register it with create_sharded_table / register_table, \
                 or send this statement to the local/consensus path)"
            ))
        })
    }

    fn shard_for_value(&self, value: &Value) -> Result<u32> {
        Ok(shard_of(self.map.num_shards, &canonical_shard_key(value)?))
    }

    fn member(&self, id: &str) -> Option<&ShardMember> {
        self.members.iter().find(|m| m.id == id)
    }
}

fn analyze_select(inner: &RouterInner, sel: &SelectStmt, params: &[Value]) -> Result<Plan> {
    if !sel.ctes.is_empty() {
        return Err(unsupported(
            "SELECT with a CTE (WITH ...) cannot be shard-routed in this phase",
        ));
    }
    if !sel.unions.is_empty() {
        return Err(unsupported(
            "SELECT with UNION/INTERSECT/EXCEPT cannot be shard-routed in this phase",
        ));
    }
    if sel.from.func_args.is_some() || sel.from.name.is_empty() {
        return Err(unsupported(
            "SELECT without a plain table FROM cannot be shard-routed",
        ));
    }
    let table = inner.table(&sel.from.name)?.clone();
    if !sel.joins.is_empty() {
        return Err(unsupported(format!(
            "cross-shard JOIN on sharded table {:?} is not supported in this phase \
             (no distributed join; join in the application or co-locate by shard key)",
            table.name
        )));
    }
    if sel.as_of_revision.is_some() || sel.as_of_timestamp_micros.is_some() {
        return Err(unsupported(
            "SELECT ... AS OF (time travel) cannot be shard-routed: \
             revisions are node-local",
        ));
    }
    let mut exprs: Vec<&Expr> = Vec::new();
    for proj in &sel.projections {
        if let Projection::Expr(e, _) = proj {
            exprs.push(e);
        }
    }
    if let Some(w) = &sel.where_ {
        exprs.push(w);
    }
    if let Some(h) = &sel.having {
        exprs.push(h);
    }
    for (e, _, _) in &sel.order_by {
        exprs.push(e);
    }
    check_no_unplaced_reads(&exprs, "SELECT")?;

    match find_key_route(sel.where_.as_ref(), &table, &sel.from.alias, params) {
        Some(KeyRoute::Single(value)) => Ok(Plan {
            kind: PlanKind::Read,
            table: table.name.clone(),
            shard: Some(inner.shard_for_value(&value)?),
            scatter: None,
        }),
        key_route => {
            // Scatter-gather (all shards, or the IN-list's shards).
            if sel.distinct {
                return Err(unsupported(
                    "SELECT DISTINCT without a shard-key equality cannot be \
                     scatter-gathered correctly in this phase (duplicates \
                     across shards); add a shard-key condition",
                ));
            }
            if !sel.group_by.is_empty() || sel.grouping_sets.is_some() || sel.having.is_some() {
                return Err(unsupported(
                    "GROUP BY / HAVING without a shard-key equality cannot be \
                     scatter-gathered in this phase (no distributed aggregation)",
                ));
            }
            let has_aggregate = sel.projections.iter().any(|p| match p {
                Projection::Expr(e, _) => e.is_aggregate(),
                Projection::Star(_) => false,
            }) || sel.order_by.iter().any(|(e, _, _)| e.is_aggregate());
            if has_aggregate {
                return Err(unsupported(
                    "aggregate SELECT without a shard-key equality cannot be \
                     scatter-gathered in this phase (no distributed aggregation); \
                     aggregate per shard in the application",
                ));
            }
            if sel.locking.is_some() {
                return Err(unsupported(
                    "SELECT ... FOR UPDATE/SHARE without a shard-key equality \
                     cannot be scatter-gathered (row locks are node-local)",
                ));
            }
            let mut order_by = Vec::with_capacity(sel.order_by.len());
            for (expr, asc, nulls_first) in &sel.order_by {
                let column = match expr {
                    Expr::Column { name, .. } => OrderColumn::Name(name.clone()),
                    Expr::Literal(Value::Int64(n)) if *n >= 1 => {
                        OrderColumn::Ordinal((*n - 1) as usize)
                    }
                    Expr::Literal(Value::Int32(n)) if *n >= 1 => {
                        OrderColumn::Ordinal((*n - 1) as usize)
                    }
                    _ => {
                        return Err(unsupported(
                            "scatter-gather ORDER BY must name an output column \
                             or ordinal so the coordinator can merge-sort; \
                             project the ordering expression with an alias and \
                             order by that alias",
                        ))
                    }
                };
                order_by.push(OrderKey {
                    column,
                    asc: *asc,
                    nulls_first: *nulls_first,
                });
            }
            let limit = match &sel.limit {
                Some(e) => Some(const_u64(e, params, "LIMIT")?),
                None => None,
            };
            let offset = match &sel.offset {
                Some(e) => const_u64(e, params, "OFFSET")?,
                None => 0,
            };
            let shards = match key_route {
                Some(KeyRoute::InList(values)) => {
                    let mut shards: Vec<u32> = Vec::new();
                    for value in &values {
                        let shard = inner.shard_for_value(value)?;
                        if !shards.contains(&shard) {
                            shards.push(shard);
                        }
                    }
                    shards.sort_unstable();
                    Some(shards)
                }
                _ => None,
            };
            Ok(Plan {
                kind: PlanKind::Read,
                table: table.name.clone(),
                shard: None,
                scatter: Some(ScatterPlan {
                    shards,
                    shard_key: table.shard_key.clone(),
                    limit,
                    offset,
                    order_by,
                }),
            })
        }
    }
}

fn analyze_insert(
    inner: &RouterInner,
    table_name: &str,
    columns: &Option<Vec<String>>,
    rows: &[Vec<Expr>],
    has_select: bool,
    on_conflict_sets_key: bool,
    params: &[Value],
) -> Result<Plan> {
    let table = inner.table(table_name)?.clone();
    if has_select {
        return Err(unsupported(format!(
            "INSERT INTO {:?} ... SELECT cannot be shard-routed in this phase \
             (the source rows' shards are unknown)",
            table.name
        )));
    }
    if rows.is_empty() {
        return Err(VaziError::invalid("INSERT with no rows"));
    }
    if on_conflict_sets_key {
        return Err(unsupported(format!(
            "INSERT ... ON CONFLICT DO UPDATE setting the shard key {:?} \
             would move the row to another shard; not supported",
            table.shard_key
        )));
    }
    let columns: Vec<String> = match columns {
        Some(cols) => cols.clone(),
        None => {
            if table.columns.is_empty() {
                return Err(unsupported(format!(
                    "INSERT INTO {:?} without a column list cannot be routed: \
                     the router does not know the table's column order \
                     (name the columns, or create the table through \
                     create_sharded_table so the order is recorded)",
                    table.name
                )));
            }
            table.columns.clone()
        }
    };
    let key_idx = columns
        .iter()
        .position(|c| eq_ci(c, &table.shard_key))
        .ok_or_else(|| {
            unsupported(format!(
                "INSERT INTO {:?} must include the shard key column {:?} \
                 so the row can be placed on a shard",
                table.name, table.shard_key
            ))
        })?;
    let mut shard: Option<u32> = None;
    for row in rows {
        if row.len() != columns.len() {
            return Err(VaziError::invalid(format!(
                "INSERT row has {} values for {} columns",
                row.len(),
                columns.len()
            )));
        }
        let value = const_value(&row[key_idx], params).ok_or_else(|| {
            unsupported(format!(
                "INSERT shard key {:?} must be a literal or bound parameter \
                 so the row can be placed on a shard",
                table.shard_key
            ))
        })?;
        let row_shard = inner.shard_for_value(&value)?;
        match shard {
            None => shard = Some(row_shard),
            Some(s) if s != row_shard => {
                return Err(unsupported(format!(
                    "multi-row INSERT INTO {:?} spans shards {s} and {row_shard}; \
                     one statement is not split across shards, so it was \
                     refused before anything was written — use one INSERT \
                     per shard inside BEGIN ... COMMIT for an atomic \
                     cross-shard transaction (two-phase commit)",
                    table.name
                )))
            }
            _ => {}
        }
    }
    Ok(Plan {
        kind: PlanKind::Write,
        table: table.name.clone(),
        shard,
        scatter: None,
    })
}

fn analyze_keyed_write(
    inner: &RouterInner,
    table_name: &str,
    alias: &str,
    where_: Option<&Expr>,
    params: &[Value],
    verb: &str,
) -> Result<Plan> {
    let table = inner.table(table_name)?.clone();
    match find_key_route(where_, &table, alias, params) {
        Some(KeyRoute::Single(value)) => Ok(Plan {
            kind: PlanKind::Write,
            table: table.name.clone(),
            shard: Some(inner.shard_for_value(&value)?),
            scatter: None,
        }),
        Some(KeyRoute::InList(_)) => Err(unsupported(format!(
            "{verb} on {:?} with a shard-key IN list may span shards; \
             one statement is not split across shards, so it was \
             refused before anything was written — use one {verb} per \
             shard key value inside BEGIN ... COMMIT for an atomic \
             cross-shard transaction (two-phase commit)",
            table.name
        ))),
        None => Err(unsupported(format!(
            "{verb} on sharded table {:?} without a shard-key equality \
             (WHERE {} = <value>) cannot be routed: the router cannot \
             tell which shard(s) it touches; nothing was written",
            table.name, table.shard_key
        ))),
    }
}

/// Placement decision for one parsed statement. Transaction control
/// and `CREATE TABLE` are handled by the caller (session state /
/// registry) before this is consulted.
fn analyze(inner: &RouterInner, stmt: &Statement, params: &[Value]) -> Result<Plan> {
    match stmt {
        Statement::Select(sel) => analyze_select(inner, sel, params),
        Statement::Insert {
            table,
            columns,
            rows,
            select,
            on_conflict,
            ..
        } => {
            let sets_key = match on_conflict {
                Some(vazi_sql::parser::OnConflict::DoUpdate { sets, .. }) => {
                    let def = inner.table(table)?;
                    sets.iter().any(|(col, _)| eq_ci(col, &def.shard_key))
                }
                _ => false,
            };
            analyze_insert(
                inner,
                table,
                columns,
                rows,
                select.is_some(),
                sets_key,
                params,
            )
        }
        Statement::Update {
            table,
            alias,
            sets,
            from,
            where_,
            ..
        } => {
            let def = inner.table(table)?.clone();
            if !from.is_empty() {
                return Err(unsupported(format!(
                    "UPDATE {:?} ... FROM (cross-shard join) is not supported \
                     in this phase",
                    def.name
                )));
            }
            if sets.iter().any(|(col, _)| eq_ci(col, &def.shard_key)) {
                return Err(unsupported(format!(
                    "UPDATE setting the shard key {:?} would move the row to \
                     another shard; not supported (delete and re-insert instead)",
                    def.shard_key
                )));
            }
            let mut exprs: Vec<&Expr> = sets.iter().map(|(_, e)| e).collect();
            if let Some(w) = where_ {
                exprs.push(w);
            }
            check_no_unplaced_reads(&exprs, "UPDATE")?;
            analyze_keyed_write(
                inner,
                table,
                alias.as_deref().unwrap_or(table),
                where_.as_ref(),
                params,
                "UPDATE",
            )
        }
        Statement::Delete {
            table,
            alias,
            using,
            where_,
            ..
        } => {
            let def = inner.table(table)?.clone();
            if !using.is_empty() {
                return Err(unsupported(format!(
                    "DELETE FROM {:?} USING (cross-shard join) is not supported \
                     in this phase",
                    def.name
                )));
            }
            if let Some(w) = where_ {
                check_no_unplaced_reads(&[w], "DELETE")?;
            }
            analyze_keyed_write(
                inner,
                table,
                alias.as_deref().unwrap_or(table),
                where_.as_ref(),
                params,
                "DELETE",
            )
        }
        Statement::DropTable { name, .. } => {
            let def = inner.table(name)?.clone();
            Ok(Plan {
                kind: PlanKind::Ddl,
                table: def.name,
                shard: None,
                scatter: None,
            })
        }
        Statement::AlterTable { name, action } => {
            let def = inner.table(name)?.clone();
            if let AlterAction::DropColumn { name: column } = action {
                if eq_ci(column, &def.shard_key) {
                    return Err(unsupported(format!(
                        "ALTER TABLE {:?} cannot drop its shard key column {:?}: \
                         routing would have no key; declare a new sharded table instead",
                        def.name, def.shard_key
                    )));
                }
            }
            Ok(Plan {
                kind: PlanKind::Ddl,
                table: def.name,
                shard: None,
                scatter: None,
            })
        }
        Statement::CreateIndex { table, .. } => {
            let def = inner.table(table)?.clone();
            Ok(Plan {
                kind: PlanKind::Ddl,
                table: def.name,
                shard: None,
                scatter: None,
            })
        }
        Statement::CreateTable { name, temp, .. } => {
            if *temp {
                return Err(unsupported(
                    "CREATE TEMP TABLE cannot be shard-routed (temp tables are session-local)",
                ));
            }
            // Registered already (idempotent DDL retry): broadcast.
            // Unregistered: the caller must declare the shard key.
            match inner.tables.get(&name.to_ascii_lowercase()) {
                Some(def) => Ok(Plan {
                    kind: PlanKind::Ddl,
                    table: def.name.clone(),
                    shard: None,
                    scatter: None,
                }),
                None => Err(unsupported(format!(
                    "CREATE TABLE {name:?} through the shard router must declare \
                     its shard key: use create_sharded_table(sql, shard_key_column)"
                ))),
            }
        }
        Statement::Begin { .. }
        | Statement::Commit
        | Statement::Rollback
        | Statement::Savepoint(_)
        | Statement::ReleaseSavepoint(_)
        | Statement::RollbackToSavepoint(_) => Err(unsupported(
            "transaction control needs a shard router session \
             (ShardRouter::session)",
        )),
        other => Err(unsupported(format!(
            "{} cannot be shard-routed in this phase",
            statement_kind_name(other)
        ))),
    }
}

fn statement_kind_name(stmt: &Statement) -> &'static str {
    match stmt {
        Statement::CreateTable { .. } => "CREATE TABLE",
        Statement::CreateTableAs { .. } => "CREATE TABLE AS",
        Statement::Truncate { .. } => "TRUNCATE",
        Statement::CreatePartition { .. } => "CREATE PARTITION",
        Statement::DropTable { .. } => "DROP TABLE",
        Statement::AlterTable { .. } => "ALTER TABLE",
        Statement::CreateIndex { .. } => "CREATE INDEX",
        Statement::DropIndex { .. } => {
            "DROP INDEX (the router cannot tell which table it belongs to)"
        }
        Statement::Insert { .. } => "INSERT",
        Statement::Select(_) => "SELECT",
        Statement::Update { .. } => "UPDATE",
        Statement::Delete { .. } => "DELETE",
        Statement::CreateView { .. } => "CREATE VIEW",
        Statement::DropView { .. } => "DROP VIEW",
        Statement::Vacuum { .. } => "VACUUM",
        Statement::Begin { .. } => "BEGIN",
        Statement::Commit => "COMMIT",
        Statement::Rollback => "ROLLBACK",
        Statement::SetIsolation(_) => "SET TRANSACTION ISOLATION",
        Statement::Explain { .. } => "EXPLAIN",
        Statement::ShowTables => "SHOW TABLES",
        Statement::ShowTriggers => "SHOW TRIGGERS",
        Statement::Describe(_) => "DESCRIBE",
        Statement::Grant { .. } => "GRANT",
        Statement::Revoke { .. } => "REVOKE",
        Statement::ShowGrants(_) => "SHOW GRANTS",
        Statement::CreateTrigger { .. } => "CREATE TRIGGER",
        Statement::DropTrigger { .. } => "DROP TRIGGER",
        Statement::Savepoint(_) => "SAVEPOINT",
        Statement::ReleaseSavepoint(_) => "RELEASE SAVEPOINT",
        Statement::RollbackToSavepoint(_) => "ROLLBACK TO SAVEPOINT",
        Statement::CreateSequence { .. } => "CREATE SEQUENCE",
        Statement::DropSequence { .. } => "DROP SEQUENCE",
        Statement::AlterSequence { .. } => "ALTER SEQUENCE",
        Statement::Prepare { .. } => "PREPARE",
        Statement::ExecutePrepared { .. } => "EXECUTE",
        Statement::Deallocate(_) => "DEALLOCATE",
        Statement::DeclareCursor { .. } => "DECLARE CURSOR",
        Statement::FetchCursor { .. } => "FETCH",
        Statement::CloseCursor(_) => "CLOSE CURSOR",
        Statement::Copy { .. } => "COPY",
        Statement::Analyze(_) => "ANALYZE",
        _ => "this statement",
    }
}

fn parse_one(sql: &str) -> Result<Statement> {
    let mut statements = parse_all(sql)?;
    if statements.len() != 1 {
        return Err(VaziError::invalid(format!(
            "the shard router executes exactly one statement at a time, got {}",
            statements.len()
        )));
    }
    Ok(statements.remove(0))
}

// ---- coordinator decision log (2PC) ---------------------------------------
//
// Append-only, fsynced before the record is acted on:
//   intent    gid + participants, written BEFORE any prepare is
//             sent, so a coordinator crash mid-prepare recovers by
//             presumed-abort (participants that prepared are
//             aborted; presumed-abort outcomes recorded at
//             participants that never saw the gid refuse a late
//             prepare).
//   decision  commit/abort, written after all votes and BEFORE
//             the decision is sent to any participant.
//   done      every participant acked the decision; the gid is
//             closed and recovery skips it.
// Each line carries a CRC32; a torn final line (crash mid-append)
// is ignored on recovery — the record it belonged to was never
// acted on, because acting happens only after fsync returns.

/// One 2PC participant as recorded in the decision log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ParticipantRef {
    /// The coordinator's local database.
    Local,
    /// One shard: every owner is a participant (prepare/commit on
    /// all owners; no degraded ack in 2PC).
    Shard { shard: u32, owners: Vec<NodeId> },
}

impl ParticipantRef {
    fn encode(&self) -> String {
        match self {
            ParticipantRef::Local => "local".to_string(),
            ParticipantRef::Shard { shard, owners } => {
                format!("shard{shard}:{}", owners.join(","))
            }
        }
    }
    fn decode(text: &str) -> Result<ParticipantRef> {
        if text == "local" {
            return Ok(ParticipantRef::Local);
        }
        let rest = text
            .strip_prefix("shard")
            .ok_or_else(|| protocol("decision log: bad participant"))?;
        let (shard, owners) = rest
            .split_once(':')
            .ok_or_else(|| protocol("decision log: bad participant"))?;
        Ok(ParticipantRef::Shard {
            shard: shard
                .parse()
                .map_err(|_| protocol("decision log: bad shard"))?,
            owners: owners.split(',').map(|o| o.to_string()).collect(),
        })
    }
}

/// Per-node global id: one node may own several shards in the
/// same transaction, and each of its engine transactions prepares
/// separately, so the coordinator gid is specialised per node
/// (deterministically, so recovery derives the same id). The
/// local database participant uses the coordinator gid as-is.
pub fn participant_gid(gid: &str, node_id: &str, shard: u32) -> String {
    format!("{gid}-s{shard}-{:016x}", hash64(node_id.as_bytes()))
}

#[derive(Debug, Clone)]
pub(crate) struct InDoubt {
    pub gid: String,
    pub participants: Vec<ParticipantRef>,
    /// None = intent only (presumed abort on recovery).
    pub decision: Option<bool>,
}

pub(crate) struct DecisionLog {
    path: PathBuf,
    coordinator_id: String,
    seq: AtomicU64,
    append_lock: Mutex<()>,
}

impl DecisionLog {
    fn open(path: PathBuf, coordinator_id: String) -> Result<DecisionLog> {
        if coordinator_id.is_empty()
            || coordinator_id.len() > 64
            || !coordinator_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        {
            return Err(VaziError::invalid(format!(
                "invalid shard coordinator id {coordinator_id:?}: \
                 expected 1..=64 chars of [A-Za-z0-9._-]"
            )));
        }
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let log = DecisionLog {
            path,
            coordinator_id,
            seq: AtomicU64::new(0),
            append_lock: Mutex::new(()),
        };
        // Resume the gid sequence past anything already logged.
        let mut max_seq = 0u64;
        for gid in log.all_gids()? {
            if let Some(rest) = gid.strip_prefix(&format!("{}-", log.coordinator_id)) {
                if let Some((seq, _)) = rest.split_once('-') {
                    if let Ok(seq) = seq.parse::<u64>() {
                        max_seq = max_seq.max(seq);
                    }
                }
            }
        }
        log.seq.store(max_seq, Ordering::SeqCst);
        Ok(log)
    }

    fn append(&self, kind: &str, gid: &str, payload: &str) -> Result<()> {
        let _guard = self.append_lock.lock().unwrap();
        let body = format!("v1|{kind}|{gid}|{payload}");
        let line = format!("{body}|{:08x}\n", vazi_core::crc32(body.as_bytes()));
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        file.write_all(line.as_bytes())?;
        file.sync_all()?;
        // Fsync the directory so the file's existence is durable.
        if let Some(parent) = self.path.parent() {
            if !parent.as_os_str().is_empty() {
                if let Ok(dir) = std::fs::File::open(parent) {
                    let _ = dir.sync_all();
                }
            }
        }
        Ok(())
    }

    fn records(&self) -> Result<Vec<(String, String, String)>> {
        let text = match std::fs::read_to_string(&self.path) {
            Ok(text) => text,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        let mut out = Vec::new();
        for line in text.lines() {
            let Some((body, crc)) = line.rsplit_once('|') else {
                continue; // torn tail
            };
            let Ok(crc) = u32::from_str_radix(crc, 16) else {
                continue;
            };
            if vazi_core::crc32(body.as_bytes()) != crc {
                continue; // torn/corrupt line: never acted on
            }
            let parts: Vec<&str> = body.splitn(4, '|').collect();
            if parts.len() == 4 && parts[0] == "v1" {
                out.push((
                    parts[1].to_string(),
                    parts[2].to_string(),
                    parts[3].to_string(),
                ));
            }
        }
        Ok(out)
    }

    fn all_gids(&self) -> Result<Vec<String>> {
        Ok(self.records()?.into_iter().map(|(_, gid, _)| gid).collect())
    }

    /// Write the intent record and return the new global id.
    pub(crate) fn begin(&self, participants: &[ParticipantRef]) -> Result<String> {
        let seq = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
        let rand = {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or(0);
            hash64(&nanos.to_le_bytes()) ^ (std::process::id() as u64) << 32
        };
        let gid = format!("{}-{seq}-{rand:016x}", self.coordinator_id);
        let payload = participants
            .iter()
            .map(|p| p.encode())
            .collect::<Vec<_>>()
            .join(";");
        self.append("intent", &gid, &payload)?;
        Ok(gid)
    }

    pub(crate) fn decide(&self, gid: &str, commit: bool) -> Result<()> {
        self.append("decision", gid, if commit { "commit" } else { "abort" })
    }

    pub(crate) fn done(&self, gid: &str) -> Result<()> {
        self.append("done", gid, "")
    }

    /// Gids with intent but no done, with their decision if any.
    fn in_doubt(&self) -> Result<Vec<InDoubt>> {
        let mut order: Vec<String> = Vec::new();
        let mut map: HashMap<String, InDoubt> = HashMap::new();
        for (kind, gid, payload) in self.records()? {
            match kind.as_str() {
                "intent" => {
                    let participants = payload
                        .split(';')
                        .filter(|p| !p.is_empty())
                        .map(ParticipantRef::decode)
                        .collect::<Result<Vec<_>>>()?;
                    if !map.contains_key(&gid) {
                        order.push(gid.clone());
                    }
                    map.insert(
                        gid.clone(),
                        InDoubt {
                            gid,
                            participants,
                            decision: None,
                        },
                    );
                }
                "decision" => {
                    if let Some(entry) = map.get_mut(&gid) {
                        entry.decision = Some(payload == "commit");
                    }
                }
                "done" => {
                    map.remove(&gid);
                }
                _ => {}
            }
        }
        Ok(order
            .into_iter()
            .filter_map(|gid| map.remove(&gid))
            .collect())
    }

    /// Rewrite the log keeping only in-doubt gids (atomic rename).
    fn compact(&self) -> Result<()> {
        let _guard = self.append_lock.lock().unwrap();
        let doubt = self.in_doubt()?;
        let tmp = self.path.with_extension("log.tmp");
        {
            let mut file = std::fs::File::create(&tmp)?;
            for entry in &doubt {
                let payload = entry
                    .participants
                    .iter()
                    .map(|p| p.encode())
                    .collect::<Vec<_>>()
                    .join(";");
                let body = format!("v1|intent|{}|{payload}", entry.gid);
                file.write_all(
                    format!("{body}|{:08x}\n", vazi_core::crc32(body.as_bytes())).as_bytes(),
                )?;
                if let Some(commit) = entry.decision {
                    let body = format!(
                        "v1|decision|{}|{}",
                        entry.gid,
                        if commit { "commit" } else { "abort" }
                    );
                    file.write_all(
                        format!("{body}|{:08x}\n", vazi_core::crc32(body.as_bytes())).as_bytes(),
                    )?;
                }
            }
            file.sync_all()?;
        }
        std::fs::rename(&tmp, &self.path)?;
        Ok(())
    }
}

/// Outcome of one coordinator recovery pass.
#[derive(Debug, Default)]
pub struct RecoveryReport {
    pub resolved: Vec<String>,
    pub unresolved: Vec<(String, String)>,
}

// ---- router ---------------------------------------------------------------

/// SQL router over the network shard map. Thread-safe; share one
/// router (in an `Arc`) across client connections and call
/// [`ShardRouter::update_map`] after a rebalance.
pub struct ShardRouter {
    inner: RwLock<RouterInner>,
    options: ShardRouterOptions,
    decision_log: Option<DecisionLog>,
    /// Highest epoch each node has been hello-verified and fenced
    /// to by this router instance (WP-6 `fence_confirmed`).
    fence_confirmed: Mutex<HashMap<NodeId, u64>>,
}

impl ShardRouter {
    pub fn new(
        map: RouterShardMap,
        members: Vec<ShardMember>,
        tables: Vec<ShardedTable>,
        options: ShardRouterOptions,
    ) -> Result<ShardRouter> {
        if members.is_empty() {
            return Err(VaziError::invalid(
                "shard router needs at least one member node",
            ));
        }
        let mut seen = std::collections::HashSet::new();
        for member in &members {
            if !seen.insert(member.id.clone()) {
                return Err(VaziError::invalid(format!(
                    "duplicate shard member id {:?}",
                    member.id
                )));
            }
        }
        for route in &map.assignments {
            for owner in &route.owners {
                if !seen.contains(owner) {
                    return Err(VaziError::invalid(format!(
                        "shard {} owner {owner:?} has no member address",
                        route.shard
                    )));
                }
            }
        }
        let mut table_map = HashMap::new();
        for table in tables {
            validate_sharded_table(&table)?;
            table_map.insert(table.name.to_ascii_lowercase(), table);
        }
        let decision_log = match &options.decision_log_path {
            Some(path) => Some(DecisionLog::open(
                path.clone(),
                options.coordinator_id.clone(),
            )?),
            None => None,
        };
        Ok(ShardRouter {
            inner: RwLock::new(RouterInner {
                map,
                members,
                tables: table_map,
            }),
            options,
            decision_log,
            fence_confirmed: Mutex::new(HashMap::new()),
        })
    }

    pub fn epoch(&self) -> u64 {
        self.inner.read().unwrap().map.epoch
    }

    pub fn shard_map(&self) -> RouterShardMap {
        self.inner.read().unwrap().map.clone()
    }

    pub fn members(&self) -> Vec<ShardMember> {
        self.inner.read().unwrap().members.clone()
    }

    /// Registered sharded tables (persist these with the shard map
    /// and restore them through [`ShardRouter::new`]).
    pub fn tables(&self) -> Vec<ShardedTable> {
        let mut tables: Vec<ShardedTable> = self
            .inner
            .read()
            .unwrap()
            .tables
            .values()
            .cloned()
            .collect();
        tables.sort_by(|a, b| a.name.cmp(&b.name));
        tables
    }

    /// Adopt a new shard map after a rebalance. The epoch must not
    /// go backwards, and the same epoch must carry the same
    /// placement — anything else means two coordinators disagree,
    /// which is refused rather than routed on.
    pub fn update_map(&self, map: RouterShardMap, members: Vec<ShardMember>) -> Result<()> {
        let mut inner = self.inner.write().unwrap();
        if map.epoch < inner.map.epoch {
            return Err(VaziError::new(
                ErrorCode::SchemaConflict,
                format!(
                    "refusing shard map epoch {}: router already holds epoch {}",
                    map.epoch, inner.map.epoch
                ),
            ));
        }
        if map.epoch == inner.map.epoch && map.assignments != inner.map.assignments {
            return Err(VaziError::new(
                ErrorCode::SchemaConflict,
                format!(
                    "shard map epoch {} arrived with different placement than \
                     the router already holds; refusing to guess which is right",
                    map.epoch
                ),
            ));
        }
        if map.num_shards != inner.map.num_shards {
            return Err(VaziError::invalid(format!(
                "shard count changed {} -> {}; the shard count is fixed for \
                 the cluster's lifetime",
                inner.map.num_shards, map.num_shards
            )));
        }
        for route in &map.assignments {
            for owner in &route.owners {
                if !members.iter().any(|m| &m.id == owner) {
                    return Err(VaziError::invalid(format!(
                        "shard {} owner {owner:?} has no member address",
                        route.shard
                    )));
                }
            }
        }
        inner.map = map;
        inner.members = members;
        Ok(())
    }

    /// Register a table that already exists on the nodes as
    /// sharded by `shard_key`. `columns` is the table's column
    /// order when known (enables column-list-less INSERT routing);
    /// pass an empty vec if unknown.
    pub fn register_table(&self, name: &str, shard_key: &str, columns: Vec<String>) -> Result<()> {
        let table = ShardedTable {
            name: name.to_string(),
            shard_key: shard_key.to_string(),
            columns,
        };
        validate_sharded_table(&table)?;
        let mut inner = self.inner.write().unwrap();
        if let Some(existing) = inner.tables.get(&name.to_ascii_lowercase()) {
            if !eq_ci(&existing.shard_key, shard_key) {
                return Err(VaziError::new(
                    ErrorCode::SchemaConflict,
                    format!(
                        "table {name:?} is already registered with shard key {:?}; \
                         refusing to re-register it with {shard_key:?}",
                        existing.shard_key
                    ),
                ));
            }
        }
        inner.tables.insert(name.to_ascii_lowercase(), table);
        Ok(())
    }

    pub fn unregister_table(&self, name: &str) -> bool {
        self.inner
            .write()
            .unwrap()
            .tables
            .remove(&name.to_ascii_lowercase())
            .is_some()
    }

    /// Where a shard-key value routes: shard + owners in ring
    /// order. Exposed for integrators/tests; placement is the same
    /// function statement routing uses.
    pub fn route_key(&self, value: &Value) -> Result<(u32, Vec<NodeId>)> {
        let inner = self.inner.read().unwrap();
        let shard = inner.shard_for_value(value)?;
        Ok((shard, inner.map.owners(shard).to_vec()))
    }

    /// Fence every member to the current epoch (hello-verifying
    /// identity first). Run after [`ShardRouter::update_map`] so a
    /// stale router is fenced out everywhere at once, not node by
    /// node on first write. Unreachable members are reported in
    /// `degraded`, not hidden.
    pub fn fence_all_nodes(&self) -> RoutedOutcome {
        let (epoch, members) = {
            let inner = self.inner.read().unwrap();
            (inner.map.epoch, inner.members.clone())
        };
        let results: Vec<(NodeId, Result<()>)> = std::thread::scope(|scope| {
            let handles: Vec<_> = members
                .iter()
                .map(|member| {
                    scope.spawn(move || (member.id.clone(), self.ensure_contact(member, epoch)))
                })
                .collect();
            handles
                .into_iter()
                .map(|h| h.join().expect("fence thread panicked"))
                .collect()
        });
        let mut outcome = RoutedOutcome {
            epoch,
            message: format!("fenced members to epoch {epoch}"),
            ..Default::default()
        };
        for (id, result) in results {
            match result {
                Ok(()) => outcome.acked_nodes.push(id),
                Err(e) => outcome.degraded.push(format!("node {id}: {}", e.message)),
            }
        }
        outcome
    }

    /// Create a sharded table: record `shard_key` in the registry
    /// (with the column order from the DDL) and broadcast the
    /// `CREATE TABLE` to every member. Partial failure is reported
    /// in `degraded` and the table stays registered so the same
    /// call (with `IF NOT EXISTS`) is the idempotent retry; if no
    /// member applied it, the registration is rolled back and the
    /// error returned.
    pub fn create_sharded_table(&self, sql: &str, shard_key: &str) -> Result<RoutedOutcome> {
        let stmt = parse_one(sql)?;
        let (name, columns) = match &stmt {
            Statement::CreateTable {
                name,
                columns,
                temp,
                ..
            } => {
                if *temp {
                    return Err(unsupported(
                        "CREATE TEMP TABLE cannot be a sharded table (temp tables are session-local)",
                    ));
                }
                (
                    name.clone(),
                    columns.iter().map(|c| c.name.clone()).collect::<Vec<_>>(),
                )
            }
            _ => {
                return Err(VaziError::invalid(
                    "create_sharded_table expects a CREATE TABLE statement",
                ))
            }
        };
        if !columns.iter().any(|c| eq_ci(c, shard_key)) {
            return Err(VaziError::invalid(format!(
                "shard key {shard_key:?} is not a column of table {name:?} \
                 (columns: {})",
                columns.join(", ")
            )));
        }
        let already = self
            .inner
            .read()
            .unwrap()
            .tables
            .contains_key(&name.to_ascii_lowercase());
        self.register_table(&name, shard_key, columns)?;
        match self.broadcast_ddl(sql, &[], &name) {
            Ok(outcome) => Ok(outcome),
            Err(e) => {
                if !already {
                    self.unregister_table(&name);
                }
                Err(e)
            }
        }
    }

    /// Execute one statement, routing it by shard key or
    /// scatter-gathering it. See module docs for what is supported
    /// and what is refused, and [`RoutedOutcome`] for how
    /// degradation is reported.
    pub fn execute(&self, sql: &str, params: &[Value]) -> Result<RoutedOutcome> {
        let stmt = parse_one(sql)?;
        let plan = {
            let inner = self.inner.read().unwrap();
            analyze(&inner, &stmt, params)?
        };
        self.execute_plan(&plan, &stmt, sql, params)
    }

    fn execute_plan(
        &self,
        plan: &Plan,
        stmt: &Statement,
        sql: &str,
        params: &[Value],
    ) -> Result<RoutedOutcome> {
        match plan.kind {
            PlanKind::Write => {
                let shard = plan.shard.expect("write plan has a shard");
                self.write_to_owners(shard, sql, params)
            }
            PlanKind::Read => match (&plan.shard, &plan.scatter) {
                (Some(shard), _) => self.read_from_owners(*shard, sql, params),
                (None, Some(scatter)) => self.scatter_gather(scatter, sql, params),
                _ => Err(VaziError::internal("read plan without placement")),
            },
            PlanKind::Ddl => {
                let outcome = self.broadcast_ddl(sql, params, &plan.table)?;
                if matches!(stmt, Statement::DropTable { .. }) && outcome.degraded.is_empty() {
                    self.unregister_table(&plan.table);
                }
                if let Statement::AlterTable { action, .. } = stmt {
                    // At least one member acked (broadcast_ddl errors
                    // otherwise): keep the registry's column order /
                    // shard key / table name in step with the applied
                    // ALTER, or column-list-less INSERT routing keeps
                    // using the pre-ALTER order. Partial application
                    // is already reported in `outcome.degraded`; the
                    // registry follows the acked members so a retry
                    // after repair converges instead of never updating.
                    self.apply_alter_to_registry(&plan.table, action);
                }
                Ok(outcome)
            }
        }
    }

    /// Reflect an applied `ALTER TABLE` in the registry: column
    /// order (ADD/DROP/RENAME COLUMN), the shard key when it is
    /// renamed, and the table name on RENAME TABLE. Unknown column
    /// order (empty, declared in config but never created through
    /// the router) stays unknown except for a rename, which is
    /// still tracked. Idempotent: re-applying the same ALTER (a
    /// retry after partial broadcast) does not duplicate columns.
    fn apply_alter_to_registry(&self, table: &str, action: &AlterAction) {
        let mut inner = self.inner.write().unwrap();
        let key = table.to_ascii_lowercase();
        match action {
            AlterAction::RenameTable { new } => {
                if let Some(mut def) = inner.tables.remove(&key) {
                    def.name = new.clone();
                    inner.tables.insert(new.to_ascii_lowercase(), def);
                }
            }
            AlterAction::AddColumn(spec) => {
                if let Some(def) = inner.tables.get_mut(&key) {
                    if !def.columns.is_empty() && !def.columns.iter().any(|c| eq_ci(c, &spec.name))
                    {
                        def.columns.push(spec.name.clone());
                    }
                }
            }
            AlterAction::DropColumn { name } => {
                if let Some(def) = inner.tables.get_mut(&key) {
                    def.columns.retain(|c| !eq_ci(c, name));
                }
            }
            AlterAction::RenameColumn { old, new } => {
                if let Some(def) = inner.tables.get_mut(&key) {
                    for column in &mut def.columns {
                        if eq_ci(column, old) {
                            *column = new.clone();
                        }
                    }
                    if eq_ci(&def.shard_key, old) {
                        def.shard_key = new.clone();
                    }
                }
            }
            _ => {}
        }
    }

    /// Placement of a routed write/DDL statement, without sending
    /// anything to a node: `Ok(None)` for a routed read. The
    /// server wiring uses this to pre-validate a multi-statement
    /// request before executing any of it, so a request whose
    /// writes span shards (or a shard and the local database) is
    /// refused whole instead of committing its first write and
    /// failing on a later one — autocommit statements are not
    /// atomic across shards (wrap in BEGIN/COMMIT for 2PC). A
    /// statement the router would refuse errors here exactly as
    /// it would at execution.
    pub(crate) fn planned_write(
        &self,
        stmt: &Statement,
        params: &[Value],
    ) -> Result<Option<PlannedWrite>> {
        let inner = self.inner.read().unwrap();
        let plan = analyze(&inner, stmt, params)?;
        Ok(match plan.kind {
            PlanKind::Read => None,
            PlanKind::Write => Some(PlannedWrite::Shard(
                plan.shard.expect("write plan has a shard"),
            )),
            PlanKind::Ddl => Some(PlannedWrite::Broadcast),
        })
    }

    /// A session for explicit single-shard transactions.
    pub fn session(self: &Arc<Self>) -> ShardRouterSession {
        ShardRouterSession {
            router: self.clone(),
            state: SessionState::Idle,
        }
    }

    // -- 2PC coordinator ------------------------------------------------

    pub(crate) fn decision_log(&self) -> Result<&DecisionLog> {
        self.decision_log.as_ref().ok_or_else(|| {
            unsupported(
                "cross-shard transactions need a coordinator decision log \
                 (shard_decision_log); refusing to commit without one — \
                 ROLLBACK is still available",
            )
        })
    }

    pub fn two_phase_enabled(&self) -> bool {
        self.decision_log.is_some()
    }

    /// Resolve one recorded participant by fresh connections
    /// (recovery path; idempotent at every owner).
    fn resolve_participant(
        &self,
        participant: &ParticipantRef,
        gid: &str,
        commit: bool,
        local: Option<&Arc<VaziDb>>,
    ) -> Result<()> {
        match participant {
            ParticipantRef::Local => {
                let db = local.ok_or_else(|| {
                    VaziError::internal(
                        "decision log names the local database but recovery \
                         was called without it",
                    )
                })?;
                if commit {
                    db.commit_prepared(gid)
                } else {
                    db.abort_prepared(gid)
                }
            }
            ParticipantRef::Shard { shard, owners } => {
                let epoch = self.epoch();
                let mut failures = Vec::new();
                for owner in owners {
                    let member = {
                        let inner = self.inner.read().unwrap();
                        inner.member(owner).cloned()
                    };
                    let Some(member) = member else {
                        failures.push(format!("owner {owner} has no member address"));
                        continue;
                    };
                    let result = (|| -> Result<()> {
                        self.ensure_contact(&member, epoch)?;
                        let mut conn = NodeConn::connect(
                            &member,
                            self.options.secret.as_deref(),
                            self.options.tls.as_deref(),
                            self.options.rpc_timeout,
                        )?;
                        conn.resolve_prepared(
                            epoch,
                            &participant_gid(gid, &member.id, *shard),
                            commit,
                        )
                    })();
                    if let Err(e) = result {
                        failures.push(format!("{owner}: {}", e.message));
                    }
                }
                if failures.is_empty() {
                    Ok(())
                } else {
                    Err(VaziError::new(
                        ErrorCode::Io,
                        format!("resolving {gid} failed on [{}]", failures.join("; ")),
                    ))
                }
            }
        }
    }

    /// Re-drive every in-doubt gid in the decision log: intent
    /// without decision aborts (presumed abort), a recorded
    /// decision is re-sent to every participant (idempotent).
    /// Gids whose participants all ack are closed (done +
    /// compaction). Safe to call repeatedly and concurrently with
    /// new transactions (gids are unique; resolution is
    /// idempotent).
    pub fn recover_in_doubt(&self, local: Option<&Arc<VaziDb>>) -> Result<RecoveryReport> {
        let Some(log) = &self.decision_log else {
            return Ok(RecoveryReport::default());
        };
        let mut report = RecoveryReport::default();
        for entry in log.in_doubt()? {
            let commit = entry.decision.unwrap_or(false);
            let mut failures = Vec::new();
            for participant in &entry.participants {
                if let Err(e) = self.resolve_participant(participant, &entry.gid, commit, local) {
                    failures.push(e.message);
                }
            }
            if failures.is_empty() {
                log.done(&entry.gid)?;
                report.resolved.push(entry.gid);
            } else {
                report.unresolved.push((entry.gid, failures.join("; ")));
            }
        }
        if !report.resolved.is_empty() {
            let _ = log.compact();
        }
        Ok(report)
    }

    // -- contact / fencing ------------------------------------------

    /// Before first contact with a node at `epoch` in this router's
    /// lifetime, verify its identity and fence it to `epoch` (it
    /// may have been down during the cutover that raised the
    /// epoch; serving it unfenced would let a stale writer land).
    fn ensure_contact(&self, member: &ShardMember, epoch: u64) -> Result<()> {
        {
            let confirmed = self.fence_confirmed.lock().unwrap();
            if confirmed.get(&member.id).copied().unwrap_or(0) >= epoch {
                return Ok(());
            }
        }
        let mut conn = NodeConn::connect(
            member,
            self.options.secret.as_deref(),
            self.options.tls.as_deref(),
            self.options.rpc_timeout,
        )?;
        let fenced = conn.hello()?;
        if fenced > epoch {
            return Err(VaziError::new(
                ErrorCode::SchemaConflict,
                format!(
                    "shard node {} is fenced to epoch {fenced}, ahead of this \
                     router's map epoch {epoch}; the router holds a stale \
                     shard map and must refresh it before routing",
                    member.id
                ),
            ));
        }
        if fenced < epoch {
            conn.fence(epoch)?;
        }
        self.confirm_fence(&member.id, epoch);
        Ok(())
    }

    fn confirm_fence(&self, id: &str, epoch: u64) {
        let mut confirmed = self.fence_confirmed.lock().unwrap();
        let entry = confirmed.entry(id.to_string()).or_insert(0);
        *entry = (*entry).max(epoch);
    }

    fn exec_on_member(
        &self,
        member: &ShardMember,
        epoch: u64,
        sql: &str,
        params: &[Value],
        shard_filter: Option<&ShardFilter>,
        max_rows: Option<u64>,
    ) -> Result<NodeExecResult> {
        self.ensure_contact(member, epoch)?;
        let mut conn = NodeConn::connect(
            member,
            self.options.secret.as_deref(),
            self.options.tls.as_deref(),
            self.options.rpc_timeout,
        )?;
        conn.exec(epoch, sql, params, shard_filter, max_rows)
    }

    fn owners_of(&self, shard: u32) -> (u64, Vec<ShardMember>, Vec<String>) {
        let inner = self.inner.read().unwrap();
        let mut members = Vec::new();
        let mut missing = Vec::new();
        for owner in inner.map.owners(shard) {
            match inner.member(owner) {
                Some(member) => members.push(member.clone()),
                None => missing.push(format!("owner {owner} has no member address")),
            }
        }
        (inner.map.epoch, members, missing)
    }

    // -- point write --------------------------------------------------

    fn write_to_owners(&self, shard: u32, sql: &str, params: &[Value]) -> Result<RoutedOutcome> {
        let (epoch, owners, missing) = self.owners_of(shard);
        let results: Vec<(NodeId, Result<NodeExecResult>)> = std::thread::scope(|scope| {
            let handles: Vec<_> = owners
                .iter()
                .map(|member| {
                    scope.spawn(move || {
                        (
                            member.id.clone(),
                            self.exec_on_member(member, epoch, sql, params, None, None),
                        )
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|h| h.join().expect("write thread panicked"))
                .collect()
        });
        let mut acked: Vec<(NodeId, NodeExecResult)> = Vec::new();
        let mut degraded: Vec<String> = missing;
        let mut hard_err: Option<VaziError> = None;
        for (id, result) in results {
            match result {
                Ok(r) => acked.push((id, r)),
                Err(e) if is_unavailable(&e) => {
                    degraded.push(format!("owner {id} unavailable: {}", e.message))
                }
                Err(e) => {
                    if hard_err.is_none() {
                        hard_err = Some(e);
                    } else {
                        degraded.push(format!("owner {id} refused: {}", e.message));
                    }
                }
            }
        }
        if let Some(err) = hard_err {
            // An owner answered and refused (stale epoch, constraint,
            // …). If another owner already applied the write, say so
            // plainly — acking would hide divergence, and pretending
            // nothing applied would be just as wrong.
            let applied: Vec<&str> = acked.iter().map(|(id, _)| id.as_str()).collect();
            return Err(VaziError::new(
                err.code,
                format!(
                    "{} (write to shard {shard} was applied on owner(s) [{}] \
                     before this refusal; replicas may have diverged and \
                     need repair)",
                    err.message,
                    applied.join(", ")
                ),
            ));
        }
        if acked.is_empty() {
            return Err(VaziError::new(
                ErrorCode::Io,
                format!(
                    "shard {shard} unavailable: no owner reachable ({}); \
                     write not acknowledged",
                    degraded.join("; ")
                ),
            ));
        }
        // Primary's answer wins (RETURNING rows, rows_affected);
        // disagreement between acked owners is divergence evidence.
        let primary_id = owners.first().map(|m| m.id.clone());
        let chosen = acked
            .iter()
            .position(|(id, _)| Some(id) == primary_id.as_ref())
            .unwrap_or(0);
        let affected = acked[chosen].1.result.rows_affected;
        for (id, r) in &acked {
            if r.result.rows_affected != affected {
                degraded.push(format!(
                    "owner {id} reported {} rows affected, primary reported \
                     {affected}; replicas may have diverged",
                    r.result.rows_affected
                ));
            }
        }
        let acked_nodes: Vec<NodeId> = acked.iter().map(|(id, _)| id.clone()).collect();
        let (_, chosen_result) = acked.into_iter().nth(chosen).unwrap();
        let mut outcome = RoutedOutcome::from_result(chosen_result.result, epoch);
        outcome.shard = Some(shard);
        outcome.shards_contacted = vec![shard];
        outcome.acked_nodes = acked_nodes;
        outcome.degraded = degraded;
        Ok(outcome)
    }

    // -- point read ---------------------------------------------------

    fn read_from_owners(&self, shard: u32, sql: &str, params: &[Value]) -> Result<RoutedOutcome> {
        let (epoch, owners, missing) = self.owners_of(shard);
        let mut degraded = missing;
        let mut last_unavailable: Vec<String> = Vec::new();
        for (idx, member) in owners.iter().enumerate() {
            match self.exec_on_member(member, epoch, sql, params, None, None) {
                Ok(r) => {
                    if idx > 0 {
                        degraded.push(format!(
                            "primary owner {} unavailable; read served by replica {} \
                             (may be stale if it missed a degraded write)",
                            owners[0].id, member.id
                        ));
                    }
                    let mut outcome = RoutedOutcome::from_result(r.result, epoch);
                    outcome.shard = Some(shard);
                    outcome.shards_contacted = vec![shard];
                    outcome.acked_nodes = vec![member.id.clone()];
                    outcome.degraded = degraded;
                    return Ok(outcome);
                }
                Err(e) if is_unavailable(&e) => {
                    last_unavailable.push(format!("{}: {}", member.id, e.message));
                }
                Err(e) => return Err(e),
            }
        }
        Err(VaziError::new(
            ErrorCode::Io,
            format!(
                "shard {shard} unavailable: no owner reachable among [{}] ({}); \
                 refusing to guess the result",
                owners
                    .iter()
                    .map(|m| m.id.as_str())
                    .collect::<Vec<_>>()
                    .join(", "),
                last_unavailable.join("; ")
            ),
        ))
    }

    // -- scatter-gather -------------------------------------------------

    fn scatter_gather(
        &self,
        scatter: &ScatterPlan,
        sql: &str,
        params: &[Value],
    ) -> Result<RoutedOutcome> {
        let (epoch, num_shards) = {
            let inner = self.inner.read().unwrap();
            (inner.map.epoch, inner.map.num_shards)
        };
        let shards: Vec<u32> = match &scatter.shards {
            Some(shards) => shards.clone(),
            None => (0..num_shards).collect(),
        };
        // Per-shard fetch window: with LIMIT, limit+offset rows per
        // shard are sufficient for a correct merge; without, fetch
        // cap+1 so overflow is detected, not truncated silently.
        let fetch: u64 = match scatter.limit {
            Some(limit) => limit.saturating_add(scatter.offset),
            None => (self.options.max_scatter_rows as u64).saturating_add(1),
        };
        struct ShardAnswer {
            shard: u32,
            node: NodeId,
            result: QueryResult,
            truncated: bool,
            degraded: Vec<String>,
        }
        let answers: Vec<std::result::Result<ShardAnswer, (u32, String)>> =
            std::thread::scope(|scope| {
                let handles: Vec<_> = shards
                    .iter()
                    .map(|&shard| {
                        scope.spawn(move || {
                            let (_, owners, missing) = self.owners_of(shard);
                            let mut degraded = missing;
                            let mut reasons: Vec<String> = Vec::new();
                            let filter = ShardFilter {
                                shard,
                                num_shards,
                                key_column: scatter.shard_key.clone(),
                            };
                            for (idx, member) in owners.iter().enumerate() {
                                match self.exec_on_member(
                                    member,
                                    epoch,
                                    sql,
                                    params,
                                    Some(&filter),
                                    Some(fetch),
                                ) {
                                    Ok(r) => {
                                        if idx > 0 {
                                            degraded.push(format!(
                                                "shard {shard}: primary {} unavailable; \
                                                 served by replica {}",
                                                owners[0].id, member.id
                                            ));
                                        }
                                        return Ok(ShardAnswer {
                                            shard,
                                            node: member.id.clone(),
                                            result: r.result,
                                            truncated: r.truncated,
                                            degraded,
                                        });
                                    }
                                    Err(e) if is_unavailable(&e) => {
                                        reasons.push(format!("{}: {}", member.id, e.message));
                                    }
                                    Err(e) => {
                                        return Err((shard, e.message));
                                    }
                                }
                            }
                            Err((
                                shard,
                                format!("no owner reachable ({})", reasons.join("; ")),
                            ))
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .map(|h| h.join().expect("scatter thread panicked"))
                    .collect()
            });

        let mut outcome = RoutedOutcome {
            epoch,
            ..Default::default()
        };
        let mut columns: Option<Vec<String>> = None;
        let mut rows: Vec<Vec<Value>> = Vec::new();
        let mut missing_shards: Vec<u32> = Vec::new();
        let mut missing_reasons: Vec<String> = Vec::new();
        let mut any_truncated = false;
        for answer in answers {
            match answer {
                Ok(answer) => {
                    outcome.shards_contacted.push(answer.shard);
                    outcome.acked_nodes.push(answer.node);
                    outcome.degraded.extend(answer.degraded);
                    any_truncated |= answer.truncated;
                    match &columns {
                        None => columns = Some(answer.result.columns.clone()),
                        Some(existing) if *existing != answer.result.columns => {
                            return Err(VaziError::new(
                                ErrorCode::SchemaConflict,
                                format!(
                                    "shard {} returned columns {:?} but earlier shards \
                                     returned {:?}; node schemas have diverged",
                                    answer.shard, answer.result.columns, existing
                                ),
                            ));
                        }
                        _ => {}
                    }
                    rows.extend(answer.result.rows);
                }
                Err((shard, reason)) => {
                    missing_shards.push(shard);
                    missing_reasons.push(format!("shard {shard}: {reason}"));
                }
            }
        }
        outcome.shards_contacted.sort_unstable();
        if !missing_shards.is_empty() {
            if !self.options.allow_partial_scatter {
                return Err(VaziError::new(
                    ErrorCode::Io,
                    format!(
                        "scatter-gather incomplete: {} of {} shards unreachable ({}); \
                         refusing to return partial results as if complete",
                        missing_shards.len(),
                        shards.len(),
                        missing_reasons.join("; ")
                    ),
                ));
            }
            outcome.missing_shards = missing_shards;
            outcome.degraded.push(format!(
                "partial scatter-gather: missing shard(s) [{}] ({})",
                outcome
                    .missing_shards
                    .iter()
                    .map(|s| s.to_string())
                    .collect::<Vec<_>>()
                    .join(", "),
                missing_reasons.join("; ")
            ));
        }
        if scatter.limit.is_none() && (any_truncated || rows.len() > self.options.max_scatter_rows)
        {
            return Err(VaziError::new(
                ErrorCode::PayloadTooLarge,
                format!(
                    "scatter-gather result exceeds the {}-row cap \
                     (max_scatter_rows); add LIMIT or a shard-key condition",
                    self.options.max_scatter_rows
                ),
            ));
        }
        let columns = columns.unwrap_or_default();
        if !scatter.order_by.is_empty() {
            // Resolve order keys against the actual output columns.
            let mut keys: Vec<(usize, bool, Option<bool>)> =
                Vec::with_capacity(scatter.order_by.len());
            for key in &scatter.order_by {
                let idx = match &key.column {
                    OrderColumn::Ordinal(i) => {
                        if *i >= columns.len() {
                            return Err(VaziError::invalid(format!(
                                "ORDER BY ordinal {} is out of range for {} output columns",
                                i + 1,
                                columns.len()
                            )));
                        }
                        *i
                    }
                    OrderColumn::Name(name) => {
                        columns.iter().position(|c| eq_ci(c, name)).ok_or_else(|| {
                            unsupported(format!(
                                "scatter-gather ORDER BY {name:?} is not an output \
                                 column ({}) so the coordinator cannot merge-sort; \
                                 project it with an alias and order by that alias",
                                columns.join(", ")
                            ))
                        })?
                    }
                };
                keys.push((idx, key.asc, key.nulls_first));
            }
            rows.sort_by(|a, b| {
                for (idx, asc, nulls_first) in &keys {
                    let ord = merge_cmp_nullable(&a[*idx], &b[*idx], *asc, *nulls_first);
                    if ord != std::cmp::Ordering::Equal {
                        return ord;
                    }
                }
                std::cmp::Ordering::Equal
            });
        }
        let offset = scatter.offset as usize;
        if offset > 0 {
            rows = rows.into_iter().skip(offset).collect();
        }
        if let Some(limit) = scatter.limit {
            rows.truncate(limit as usize);
        }
        outcome.columns = columns;
        outcome.rows_affected = rows.len() as u64;
        outcome.rows = rows;
        outcome.message = format!(
            "scatter-gather over {} shard(s) at epoch {epoch}",
            outcome.shards_contacted.len()
        );
        Ok(outcome)
    }

    // -- DDL broadcast ----------------------------------------------------

    fn broadcast_ddl(&self, sql: &str, params: &[Value], table: &str) -> Result<RoutedOutcome> {
        let (epoch, members) = {
            let inner = self.inner.read().unwrap();
            (inner.map.epoch, inner.members.clone())
        };
        let results: Vec<(NodeId, Result<NodeExecResult>)> = std::thread::scope(|scope| {
            let handles: Vec<_> = members
                .iter()
                .map(|member| {
                    scope.spawn(move || {
                        (
                            member.id.clone(),
                            self.exec_on_member(member, epoch, sql, params, None, None),
                        )
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|h| h.join().expect("DDL thread panicked"))
                .collect()
        });
        let mut outcome = RoutedOutcome {
            epoch,
            message: format!("DDL for sharded table {table:?} broadcast at epoch {epoch}"),
            ..Default::default()
        };
        let mut first_err: Option<VaziError> = None;
        for (id, result) in results {
            match result {
                Ok(_) => outcome.acked_nodes.push(id),
                Err(e) => {
                    outcome
                        .degraded
                        .push(format!("node {id} did not apply DDL: {}", e.message));
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
            }
        }
        if outcome.acked_nodes.is_empty() {
            let err = first_err.expect("no acks means at least one error");
            return Err(VaziError::new(
                err.code,
                format!(
                    "DDL for sharded table {table:?} applied on no member ({}); \
                     first error: {}",
                    outcome.degraded.join("; "),
                    err.message
                ),
            ));
        }
        Ok(outcome)
    }
}

fn validate_sharded_table(table: &ShardedTable) -> Result<()> {
    if table.name.is_empty() || table.shard_key.is_empty() {
        return Err(VaziError::invalid(
            "sharded table needs a name and a shard key column",
        ));
    }
    if !table.columns.is_empty() && !table.columns.iter().any(|c| eq_ci(c, &table.shard_key)) {
        return Err(VaziError::invalid(format!(
            "shard key {:?} is not among the columns of table {:?}",
            table.shard_key, table.name
        )));
    }
    Ok(())
}

// ---- transaction session (single- and cross-shard) ------------------------
//
// `BEGIN` is deferred until the first keyed statement names a
// shard; then persistent connections to that shard's owners carry
// BEGIN / statements / COMMIT, so each owner's engine transaction
// sees the same statement stream. A statement for another shard
// pins that shard too (all owners must be reachable to pin a
// second shard — cross-shard atomicity has no degraded mode).
//
// COMMIT with writes on one shard keeps the legacy path (owners
// commit directly; degradation reported). COMMIT with writes on
// several shards runs two-phase commit: intent record in the
// coordinator decision log, PREPARE on every owner of every
// written shard (durable prepare in the engine), decision record
// fsynced, then COMMIT PREPARED everywhere (idempotent). Any vote
// no aborts everywhere. A failure after the decision is recorded
// leaves the gid in-doubt for `recover_in_doubt` — it is reported
// as in-doubt, never as rolled back.

struct Participant {
    epoch: u64,
    conns: Vec<NodeConn>,
    degraded: Vec<String>,
    wrote: bool,
    /// An owner connection was lost mid-transaction: this
    /// participant can no longer prepare, so COMMIT must abort.
    broken: Option<String>,
}

enum SessionState {
    Idle,
    /// BEGIN seen; participants pin lazily per shard.
    Begun {
        participants: std::collections::BTreeMap<u32, Participant>,
        /// (name, shards pinned when the savepoint was created)
        savepoints: Vec<(String, Vec<u32>)>,
    },
}

/// A client session over a [`ShardRouter`]: autocommit statements
/// route exactly like [`ShardRouter::execute`]; explicit
/// transactions may span shards (2PC at COMMIT).
pub struct ShardRouterSession {
    router: Arc<ShardRouter>,
    state: SessionState,
}

impl ShardRouterSession {
    pub fn in_transaction(&self) -> bool {
        !matches!(self.state, SessionState::Idle)
    }

    /// The shard the open transaction is pinned to, when exactly
    /// one shard is pinned.
    pub fn pinned_shard(&self) -> Option<u32> {
        match &self.state {
            SessionState::Begun { participants, .. } if participants.len() == 1 => {
                participants.keys().next().copied()
            }
            _ => None,
        }
    }

    /// Shards pinned by the open transaction.
    pub fn touched_shards(&self) -> Vec<u32> {
        match &self.state {
            SessionState::Begun { participants, .. } => participants.keys().copied().collect(),
            _ => Vec::new(),
        }
    }

    /// Shards the open transaction has written to.
    pub fn wrote_shards(&self) -> Vec<u32> {
        match &self.state {
            SessionState::Begun { participants, .. } => participants
                .iter()
                .filter(|(_, p)| p.wrote)
                .map(|(shard, _)| *shard)
                .collect(),
            _ => Vec::new(),
        }
    }

    pub(crate) fn participant_refs(&self) -> Vec<ParticipantRef> {
        match &self.state {
            SessionState::Begun { participants, .. } => participants
                .iter()
                .filter(|(_, p)| p.wrote)
                .map(|(shard, p)| ParticipantRef::Shard {
                    shard: *shard,
                    owners: p.conns.iter().map(|c| c.member.id.clone()).collect(),
                })
                .collect(),
            _ => Vec::new(),
        }
    }

    pub fn execute(&mut self, sql: &str, params: &[Value]) -> Result<RoutedOutcome> {
        let stmt = parse_one(sql)?;
        match &stmt {
            Statement::Begin { .. } => {
                if self.in_transaction() {
                    return Err(VaziError::invalid(
                        "BEGIN inside an open shard-router transaction",
                    ));
                }
                self.state = SessionState::Begun {
                    participants: Default::default(),
                    savepoints: Vec::new(),
                };
                return Ok(RoutedOutcome {
                    epoch: self.router.epoch(),
                    message: "BEGIN (shards pinned by keyed statements)".to_string(),
                    ..Default::default()
                });
            }
            Statement::Commit => return self.finish_txn(true),
            Statement::Rollback => return self.finish_txn(false),
            Statement::Savepoint(name) => return self.savepoint(name, SavepointOp::Create),
            Statement::ReleaseSavepoint(name) => return self.savepoint(name, SavepointOp::Release),
            Statement::RollbackToSavepoint(name) => {
                return self.savepoint(name, SavepointOp::RollbackTo)
            }
            _ => {}
        }
        if matches!(self.state, SessionState::Idle) {
            return self.router.execute(sql, params);
        }
        let plan = {
            let inner = self.router.inner.read().unwrap();
            analyze(&inner, &stmt, params)?
        };
        if plan.kind == PlanKind::Ddl {
            return Err(unsupported(
                "DDL inside a shard-router transaction is not supported; \
                 run it outside BEGIN/COMMIT",
            ));
        }
        let shard = match plan.shard {
            Some(shard) => shard,
            None => {
                return Err(unsupported(
                    "statement without a shard-key equality inside a \
                     transaction would scatter across shards and could not \
                     see this transaction's own writes; add a shard-key \
                     condition. The statement was not executed; the \
                     transaction is unchanged",
                ))
            }
        };
        let already = match &self.state {
            SessionState::Begun { participants, .. } => participants.contains_key(&shard),
            _ => false,
        };
        if !already {
            // Pinning a second shard is the cross-shard path: all
            // owners must be reachable, no degraded pin.
            let strict = !self.touched_shards().is_empty();
            self.pin(shard, strict)?;
        }
        self.exec_in_txn(shard, sql, params, plan.kind == PlanKind::Write)
    }

    /// Open connections to the shard's owners and BEGIN on each.
    /// In strict mode (pinning an additional shard) every owner
    /// must answer; otherwise unavailable owners are degraded
    /// (legacy single-shard behaviour). A hard refusal rolls the
    /// opened connections back and fails the pin; the statement
    /// that triggered the pin was not executed.
    fn pin(&mut self, shard: u32, strict: bool) -> Result<()> {
        let (epoch, owners, missing) = self.router.owners_of(shard);
        if strict && !missing.is_empty() {
            return Err(VaziError::new(
                ErrorCode::Io,
                format!(
                    "shard {shard} cannot join a cross-shard transaction: {}",
                    missing.join("; ")
                ),
            ));
        }
        let mut conns: Vec<NodeConn> = Vec::new();
        let mut degraded: Vec<String> = missing;
        for member in &owners {
            let opened = (|| -> Result<NodeConn> {
                self.router.ensure_contact(member, epoch)?;
                let mut conn = NodeConn::connect(
                    member,
                    self.router.options.secret.as_deref(),
                    self.router.options.tls.as_deref(),
                    self.router.options.rpc_timeout,
                )?;
                conn.exec(epoch, "BEGIN", &[], None, None)?;
                Ok(conn)
            })();
            match opened {
                Ok(conn) => conns.push(conn),
                Err(e) if is_unavailable(&e) && !strict => {
                    degraded.push(format!(
                        "owner {} unavailable at BEGIN: {}",
                        member.id, e.message
                    ));
                }
                Err(e) => {
                    for conn in &mut conns {
                        let _ = conn.exec(epoch, "ROLLBACK", &[], None, None);
                    }
                    return Err(VaziError::new(
                        e.code,
                        format!(
                            "BEGIN on shard {shard} refused/unavailable at owner {}: {}; \
                             transaction rolled back on the other owners of that shard, \
                             statement not executed",
                            member.id, e.message
                        ),
                    ));
                }
            }
        }
        if conns.is_empty() {
            return Err(VaziError::new(
                ErrorCode::Io,
                format!(
                    "shard {shard} unavailable: no owner reachable for BEGIN ({}); \
                     transaction not started on that shard",
                    degraded.join("; ")
                ),
            ));
        }
        if let SessionState::Begun { participants, .. } = &mut self.state {
            participants.insert(
                shard,
                Participant {
                    epoch,
                    conns,
                    degraded,
                    wrote: false,
                    broken: None,
                },
            );
        }
        Ok(())
    }

    /// Run a statement on one participant's connections: writes go
    /// to every owner connection, reads to the first that answers.
    fn exec_in_txn(
        &mut self,
        shard: u32,
        sql: &str,
        params: &[Value],
        write: bool,
    ) -> Result<RoutedOutcome> {
        let participant = match &mut self.state {
            SessionState::Begun { participants, .. } => participants
                .get_mut(&shard)
                .ok_or_else(|| VaziError::internal("exec_in_txn on unpinned shard"))?,
            _ => return Err(VaziError::internal("exec_in_txn outside a transaction")),
        };
        let epoch = participant.epoch;
        if !write {
            let mut reasons = Vec::new();
            for conn in participant.conns.iter_mut() {
                match conn.exec(epoch, sql, params, None, None) {
                    Ok(r) => {
                        let mut outcome = RoutedOutcome::from_result(r.result, epoch);
                        outcome.shard = Some(shard);
                        outcome.shards_contacted = vec![shard];
                        outcome.acked_nodes = vec![conn.member.id.clone()];
                        outcome.degraded = participant.degraded.clone();
                        return Ok(outcome);
                    }
                    Err(e) if is_unavailable(&e) => {
                        reasons.push(format!("{}: {}", conn.member.id, e.message));
                    }
                    Err(e) => return Err(e),
                }
            }
            return Err(VaziError::new(
                ErrorCode::Io,
                format!(
                    "shard {shard} unavailable inside transaction: {}",
                    reasons.join("; ")
                ),
            ));
        }
        let mut acked: Vec<(NodeId, NodeExecResult)> = Vec::new();
        let mut hard_err: Option<VaziError> = None;
        let mut i = 0;
        while i < participant.conns.len() {
            match participant.conns[i].exec(epoch, sql, params, None, None) {
                Ok(r) => {
                    acked.push((participant.conns[i].member.id.clone(), r));
                    i += 1;
                }
                Err(e) if is_unavailable(&e) => {
                    let lost = participant.conns.remove(i);
                    let note = format!(
                        "owner {} lost mid-transaction: {}; its transaction \
                         rolls back on disconnect",
                        lost.member.id, e.message
                    );
                    participant.degraded.push(note.clone());
                    participant.broken = Some(note);
                }
                Err(e) => {
                    if hard_err.is_none() {
                        hard_err = Some(e);
                    }
                    i += 1;
                }
            }
        }
        if !acked.is_empty() {
            participant.wrote = true;
        }
        if let Some(err) = hard_err {
            return Err(VaziError::new(
                err.code,
                format!(
                    "{} (statement inside transaction on shard {shard} was \
                     applied on owner(s) [{}]; ROLLBACK to abandon the \
                     transaction on all shards)",
                    err.message,
                    acked
                        .iter()
                        .map(|(id, _)| id.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
            ));
        }
        if acked.is_empty() {
            return Err(VaziError::new(
                ErrorCode::Io,
                format!(
                    "shard {shard} unavailable inside transaction: every owner \
                     connection was lost; the transaction cannot commit"
                ),
            ));
        }
        let affected = acked[0].1.result.rows_affected;
        let acked_nodes: Vec<NodeId> = acked.iter().map(|(id, _)| id.clone()).collect();
        let (_, first) = acked.into_iter().next().unwrap();
        let mut outcome = RoutedOutcome::from_result(first.result, epoch);
        outcome.rows_affected = affected;
        outcome.shard = Some(shard);
        outcome.shards_contacted = vec![shard];
        outcome.acked_nodes = acked_nodes;
        outcome.degraded = participant.degraded.clone();
        Ok(outcome)
    }

    fn savepoint(&mut self, name: &str, op: SavepointOp) -> Result<RoutedOutcome> {
        let (participants, savepoints) = match &mut self.state {
            SessionState::Begun {
                participants,
                savepoints,
            } => (participants, savepoints),
            _ => {
                return Err(unsupported(
                    "savepoints need an open shard-router transaction; \
                     issue BEGIN first",
                ))
            }
        };
        let verb = match op {
            SavepointOp::Create => format!("SAVEPOINT {name}"),
            SavepointOp::Release => format!("RELEASE SAVEPOINT {name}"),
            SavepointOp::RollbackTo => format!("ROLLBACK TO SAVEPOINT {name}"),
        };
        match op {
            SavepointOp::Create => {
                for participant in participants.values_mut() {
                    for conn in participant.conns.iter_mut() {
                        conn.exec(participant.epoch, &verb, &[], None, None)?;
                    }
                }
                let shards: Vec<u32> = participants.keys().copied().collect();
                savepoints.push((name.to_string(), shards));
            }
            SavepointOp::Release | SavepointOp::RollbackTo => {
                let pos = savepoints
                    .iter()
                    .rposition(|(n, _)| n.eq_ignore_ascii_case(name))
                    .ok_or_else(|| {
                        VaziError::invalid(format!("savepoint {name:?} does not exist"))
                    })?;
                let at_savepoint = savepoints[pos].1.clone();
                // Participants pinned after the savepoint: rolling
                // back to it undoes their whole transaction.
                let late: Vec<u32> = participants
                    .keys()
                    .copied()
                    .filter(|shard| !at_savepoint.contains(shard))
                    .collect();
                for shard in &at_savepoint {
                    if let Some(participant) = participants.get_mut(shard) {
                        for conn in participant.conns.iter_mut() {
                            conn.exec(participant.epoch, &verb, &[], None, None)?;
                        }
                    }
                }
                if matches!(op, SavepointOp::RollbackTo) {
                    for shard in late {
                        if let Some(mut participant) = participants.remove(&shard) {
                            for conn in participant.conns.iter_mut() {
                                let _ = conn.exec(participant.epoch, "ROLLBACK", &[], None, None);
                            }
                        }
                    }
                    savepoints.truncate(pos + 1);
                } else {
                    savepoints.truncate(pos);
                }
            }
        }
        Ok(RoutedOutcome {
            epoch: self.router.epoch(),
            message: verb,
            ..Default::default()
        })
    }

    /// PREPARE every written participant under `gid` (vote phase).
    /// Read-only participants are rolled back (nothing to prepare).
    /// On any vote no, already-prepared participants stay prepared
    /// for the caller's abort decision.
    pub(crate) fn prepare_all(&mut self, gid: &str) -> Result<()> {
        let participants = match &mut self.state {
            SessionState::Begun { participants, .. } => participants,
            _ => return Err(VaziError::internal("prepare_all outside a transaction")),
        };
        for (shard, participant) in participants.iter_mut() {
            if !participant.wrote {
                for conn in participant.conns.iter_mut() {
                    let _ = conn.exec(participant.epoch, "ROLLBACK", &[], None, None);
                }
                continue;
            }
            if let Some(broken) = &participant.broken {
                return Err(VaziError::new(
                    ErrorCode::Io,
                    format!("shard {shard} cannot prepare (vote no): {broken}"),
                ));
            }
            for conn in participant.conns.iter_mut() {
                conn.prepare(
                    participant.epoch,
                    &participant_gid(gid, &conn.member.id, *shard),
                )
                .map_err(|e| {
                    VaziError::new(
                        e.code,
                        format!(
                            "prepare vote no from shard {shard} owner {}: {}",
                            conn.member.id, e.message
                        ),
                    )
                })?;
            }
        }
        Ok(())
    }

    /// Send the recorded decision to every written participant
    /// over the pinned connections, falling back to fresh
    /// connections per owner (idempotent either way).
    pub(crate) fn resolve_all(&mut self, gid: &str, commit: bool) -> Result<()> {
        let refs = self.participant_refs();
        // Fast path on pinned connections; collect failures and
        // retry those owners fresh (a pinned connection may have
        // died after prepare — the prepared state is durable).
        let mut failures: Vec<String> = Vec::new();
        if let SessionState::Begun { participants, .. } = &mut self.state {
            for (shard, participant) in participants.iter_mut() {
                if !participant.wrote {
                    continue;
                }
                for conn in participant.conns.iter_mut() {
                    if let Err(e) = conn.resolve_prepared(
                        participant.epoch,
                        &participant_gid(gid, &conn.member.id, *shard),
                        commit,
                    ) {
                        failures.push(format!(
                            "shard {shard} owner {}: {}",
                            conn.member.id, e.message
                        ));
                    }
                }
            }
        }
        if failures.is_empty() {
            return Ok(());
        }
        // Fresh-connection retry for every participant (idempotent
        // at owners that already resolved).
        let mut retry_failures = Vec::new();
        for participant in &refs {
            if let Err(e) = self
                .router
                .resolve_participant(participant, gid, commit, None)
            {
                retry_failures.push(e.message);
            }
        }
        if retry_failures.is_empty() {
            Ok(())
        } else {
            Err(VaziError::new(
                ErrorCode::Io,
                format!(
                    "decision for {gid} not confirmed on [{}]; the \
                     transaction is in-doubt and recovery will re-drive it",
                    retry_failures.join("; ")
                ),
            ))
        }
    }

    /// Abandon the open transaction without a decision (rollback
    /// before prepare): ROLLBACK on every pinned connection.
    pub(crate) fn rollback_all(&mut self) {
        if let SessionState::Begun { participants, .. } =
            std::mem::replace(&mut self.state, SessionState::Idle)
        {
            for (_, mut participant) in participants {
                for conn in participant.conns.iter_mut() {
                    let _ = conn.exec(participant.epoch, "ROLLBACK", &[], None, None);
                }
            }
        }
    }

    fn finish_txn(&mut self, commit: bool) -> Result<RoutedOutcome> {
        let verb = if commit { "COMMIT" } else { "ROLLBACK" };
        if matches!(self.state, SessionState::Idle) {
            return Err(VaziError::invalid(format!(
                "{verb} without an open shard-router transaction"
            )));
        }
        let wrote = self.wrote_shards();
        if !commit || wrote.len() <= 1 {
            // Legacy path: rollback always; commit on at most one
            // written shard commits directly on its owners.
            let participants = match std::mem::replace(&mut self.state, SessionState::Idle) {
                SessionState::Begun { participants, .. } => participants,
                _ => Default::default(),
            };
            let mut acked_nodes = Vec::new();
            let mut failures: Vec<String> = Vec::new();
            let mut degraded: Vec<String> = Vec::new();
            let mut epoch = self.router.epoch();
            for (shard, mut participant) in participants {
                epoch = participant.epoch;
                degraded.extend(participant.degraded.clone());
                for conn in participant.conns.iter_mut() {
                    match conn.exec(participant.epoch, verb, &[], None, None) {
                        Ok(_) => acked_nodes.push(conn.member.id.clone()),
                        Err(e) => failures.push(format!(
                            "shard {shard} owner {}: {}",
                            conn.member.id, e.message
                        )),
                    }
                }
            }
            if !failures.is_empty() && commit {
                return Err(VaziError::new(
                    ErrorCode::Io,
                    format!(
                        "COMMIT confirmed by [{}] but failed on [{}]; the \
                         transaction may be committed on the confirmed owners \
                         only and replicas need repair",
                        acked_nodes.join(", "),
                        failures.join("; ")
                    ),
                ));
            }
            degraded.extend(
                failures
                    .iter()
                    .map(|f| format!("{verb} not confirmed: {f}")),
            );
            return Ok(RoutedOutcome {
                epoch,
                shard: wrote.first().copied(),
                shards_contacted: wrote,
                acked_nodes,
                degraded,
                message: verb.to_string(),
                ..Default::default()
            });
        }
        // Cross-shard commit: two-phase commit via the decision log.
        let refs = self.participant_refs();
        let router = Arc::clone(&self.router);
        let log = router.decision_log()?;
        let gid = log.begin(&refs)?;
        if let Err(vote_no) = self.prepare_all(&gid) {
            log.decide(&gid, false)?;
            let abort = self.resolve_all(&gid, false);
            self.state = SessionState::Idle;
            if abort.is_ok() {
                let _ = log.done(&gid);
            }
            return Err(VaziError::new(
                vote_no.code,
                format!(
                    "cross-shard transaction aborted ({}); nothing was \
                     committed on any shard",
                    vote_no.message
                ),
            ));
        }
        log.decide(&gid, true)?;
        let resolved = self.resolve_all(&gid, true);
        self.state = SessionState::Idle;
        match resolved {
            Ok(()) => {
                log.done(&gid)?;
                Ok(RoutedOutcome {
                    epoch: self.router.epoch(),
                    shards_contacted: wrote,
                    message: format!("COMMIT (two-phase, gid {gid})"),
                    ..Default::default()
                })
            }
            Err(e) => Err(e),
        }
    }
}

#[derive(Clone, Copy)]
enum SavepointOp {
    Create,
    Release,
    RollbackTo,
}

impl Drop for ShardRouterSession {
    fn drop(&mut self) {
        // Closing the connections rolls back engine-side for
        // unprepared transactions; prepared state is durable and
        // unaffected. Send explicit ROLLBACK so owners release
        // locks promptly.
        self.rollback_all();
    }
}
