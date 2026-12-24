//! Vazi DB Phase 3: SQL + query engine over the MVCC transaction engine.
//!
//! `VaziDb` owns the MVCC engine and the catalog (persisted in storage);
//! each `Session` is one client connection with its own transaction state
//! and isolation level. Statements outside an explicit transaction run in
//! autocommit mode. A statement error inside an explicit transaction puts
//! it in the aborted state (Postgres-style): further statements fail until
//! COMMIT/ROLLBACK, which rolls back.
//!
//! Phase C: DDL inside an explicit transaction is transactional for
//! rollback/disconnect: the catalog+schema snapshot taken at the first
//! DDL statement is restored on rollback, meta persistence is deferred
//! until COMMIT, and only one session may hold a DDL transaction at a
//! time. DDL isolation: while a DDL transaction is open, every other
//! session (and the public catalog/schema APIs, and new connections'
//! revision pin) reads the committed pre-transaction snapshot; only
//! the owning session sees its uncommitted catalog. Data statements
//! in other sessions keep working against the committed catalog.
//! Remaining limit (documented, not hidden): COMMIT persists meta
//! before the data transaction, so a crash exactly mid-COMMIT can
//! leave DDL applied without its data writes. Autocommit DDL applies
//! and persists immediately, as before.
//!
//! Phase 4: every DDL change also commits an immutable schema revision
//! (see `vazi-schema`). Catalog + schema history persist atomically as
//! one chunked blob in VAZI storage/WAL, so reopening preserves all
//! revisions. `ALTER TABLE .. ALTER COLUMN .. TYPE ..` keeps FieldId and
//! CanonicalPropertyId and flags `transform_required`; stored values are
//! not rewritten (Phase 5 transforms decide conversion).
//!
//! Phase 6: sessions pin a schema revision at connect (`VaziDb::connect`
//! with database/client/protocol contract + lease heartbeat/expiry) and
//! their SQL resolves against that revision's snapshot, with rows
//! projected through registered transforms (see `compat`).
//! Phase 7: declarative migrations with a persisted lifecycle
//! (validate/stage/backfill/activate/drain/retire/rollback, see
//! `migration`). Transform definitions + compatibility config persist in
//! the same meta blob as catalog + schema history.

pub mod adaptive;
pub mod advanced;
pub mod ann;
pub mod changes;
pub mod compat;
pub mod geo;
pub mod grants;
pub mod migration;
pub mod optimizer;
pub mod parallel;
pub mod parser;
pub mod phase_d;
pub mod phase_f;
mod query;
pub mod tiering;
mod value;
pub mod vectorized;

pub use adaptive::{AdaptiveConfig, AdaptiveStats, IndexRecommendation};
pub use ann::AnnInfo;
pub use changes::{ChangeEvent, ChangeOp};
/// Phase 4/5 APIs re-exported for CLI and embedders.
pub use compat::{CompatConfig, CompatRules, ConnectOptions, FieldTransform, LeaseInfo};
pub use migration::{
    parse_manifest, Manifest, Migration, MigrationPlan, MigrationState, ValidationReport,
};
pub use parallel::ParallelConfig;
pub use parser::{parse_all, Statement};
pub use phase_d::{
    branch_info, discard_branch, explain_diff, promote_branch, CompatCheckReport, CompatFinding,
    CompatVerdict, ContractKind, ContractResult, DataContract, FtsHit, GeoHit, Lang,
    MaterializedView, ReplayEntry, ReplayOutcome, ReplayReport, Severity, TranslatedChanges,
    TtlPolicy,
};
pub use tiering::{TableTierInfo, TierReport};
pub use value::format_value;
pub use vazi_schema as schema;
pub use vazi_storage::EncryptionKey;
pub use vazi_storage::WalStats;
pub use vazi_storage::{Tier, TierPolicy, TierStats};
pub use vazi_transform as transform;
pub use vazi_txn::{PreparedInfo, PreparedStatus};

use parser::{AlterAction, ColumnSpec, Expr, SelectStmt};
use query::{
    eval, eval_resolved, execute_select, explain_select, expr_string, materialize, scan_plan,
    select_to_sql, Sources, TablePlan,
};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use vazi_catalog::{Catalog, ColumnDef, NewColumn, TableDef};
use vazi_core::{ErrorCode, Result, TxnId, VaziError};
use vazi_txn::{IndexDef as EngineIndex, Isolation, MvccEngine};
use vazi_types::{Record, Value};

#[derive(Debug, Clone, Default)]
pub struct QueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
    pub rows_affected: u64,
    pub message: String,
}

impl QueryResult {
    fn message(msg: impl Into<String>) -> Self {
        Self {
            message: msg.into(),
            ..Default::default()
        }
    }
    fn affected(n: u64, msg: impl Into<String>) -> Self {
        Self {
            rows_affected: n,
            message: msg.into(),
            ..Default::default()
        }
    }
}

#[derive(Clone)]
pub(crate) struct Meta {
    pub(crate) catalog: Catalog,
    pub(crate) schema: vazi_schema::SchemaStore,
    pub(crate) compat: compat::CompatState,
    /// Phase B table/column grants.
    pub(crate) grants: grants::GrantStore,
}

const META_BLOB_KEY: &str = "evora-meta-v1";
const META_SEPARATOR: &str = "\n@@EVORA-SCHEMA@@\n";
const META_COMPAT_SEPARATOR: &str = "\n@@EVORA-COMPAT@@\n";
const META_GRANTS_SEPARATOR: &str = "\n@@EVORA-GRANTS@@\n";

#[derive(Default)]
pub(crate) struct LeaseRegistry {
    next_id: u64,
    leases: HashMap<u64, LeaseInfo>,
    /// Expiry last written to the lease sidecar per lease id, so
    /// activity renewals only re-persist when the expiry moved
    /// materially (see `touch_lease`).
    persisted_expiry: HashMap<u64, i64>,
}

/// Session leases persist in this sidecar inside the data directory so
/// the revision-retirement guard survives a restart until each lease
/// expires. Writes are crash-safe (temp file + fsync + rename + dir
/// fsync). A corrupt sidecar fails `VaziDb::open` loudly (fail-closed:
/// leases are never silently dropped, which could let a revision retire
/// under a live client). Delete the file manually only when certain no
/// client holds a lease.
const LEASES_FILE: &str = "vazi-leases.txt";

fn lease_hex_encode(text: &str) -> String {
    text.bytes().map(|b| format!("{b:02x}")).collect()
}

fn lease_hex_decode(text: &str) -> Result<String> {
    if !text.len().is_multiple_of(2) {
        return Err(VaziError::encoding("corrupt lease sidecar (hex length)"));
    }
    let mut bytes = Vec::with_capacity(text.len() / 2);
    let raw = text.as_bytes();
    for pair in raw.chunks(2) {
        let hi = (pair[0] as char).to_digit(16);
        let lo = (pair[1] as char).to_digit(16);
        match (hi, lo) {
            (Some(hi), Some(lo)) => bytes.push((hi * 16 + lo) as u8),
            _ => return Err(VaziError::encoding("corrupt lease sidecar (hex)")),
        }
    }
    String::from_utf8(bytes).map_err(|_| VaziError::encoding("corrupt lease sidecar (utf8)"))
}

impl LeaseRegistry {
    fn serialize(&self) -> String {
        let mut out = format!("vazi-leases-v1 next_id={}\n", self.next_id);
        let mut leases: Vec<&LeaseInfo> = self.leases.values().collect();
        leases.sort_by_key(|l| l.id);
        for l in leases {
            out.push_str(&format!(
                "lease {} {} {} {} {} {} {} {} {}\n",
                l.id,
                l.revision
                    .map(|r| r.0.to_string())
                    .unwrap_or_else(|| "-".into()),
                l.expires_at_micros,
                l.connected_at_micros,
                l.last_heartbeat_micros,
                l.protocol_version,
                lease_hex_encode(&l.database),
                lease_hex_encode(&l.client_name),
                lease_hex_encode(&l.client_version),
            ));
        }
        out
    }

    fn deserialize(text: &str) -> Result<Self> {
        let mut lines = text.lines();
        let header = lines
            .next()
            .ok_or_else(|| VaziError::encoding("corrupt lease sidecar (empty)"))?;
        let next_id: u64 = header
            .strip_prefix("vazi-leases-v1 next_id=")
            .and_then(|n| n.trim().parse().ok())
            .ok_or_else(|| VaziError::encoding("corrupt lease sidecar (header)"))?;
        let mut registry = LeaseRegistry {
            next_id,
            leases: HashMap::new(),
            persisted_expiry: HashMap::new(),
        };
        for line in lines {
            if line.trim().is_empty() {
                continue;
            }
            let parts: Vec<&str> = line.split(' ').collect();
            if parts.len() != 10 || parts[0] != "lease" {
                return Err(VaziError::encoding("corrupt lease sidecar (line)"));
            }
            let num = |i: usize| -> Result<i64> {
                parts[i]
                    .parse()
                    .map_err(|_| VaziError::encoding("corrupt lease sidecar (number)"))
            };
            let id: u64 = parts[1]
                .parse()
                .map_err(|_| VaziError::encoding("corrupt lease sidecar (id)"))?;
            let revision = if parts[2] == "-" {
                None
            } else {
                Some(vazi_core::RevisionId(parts[2].parse().map_err(|_| {
                    VaziError::encoding("corrupt lease sidecar (revision)")
                })?))
            };
            let lease = LeaseInfo {
                id,
                database: lease_hex_decode(parts[7])?,
                revision,
                client_name: lease_hex_decode(parts[8])?,
                client_version: lease_hex_decode(parts[9])?,
                protocol_version: parts[6]
                    .parse()
                    .map_err(|_| VaziError::encoding("corrupt lease sidecar (protocol)"))?,
                connected_at_micros: num(4)?,
                last_heartbeat_micros: num(5)?,
                expires_at_micros: num(3)?,
            };
            registry
                .persisted_expiry
                .insert(id, lease.expires_at_micros);
            if registry.leases.insert(id, lease).is_some() {
                return Err(VaziError::encoding("corrupt lease sidecar (duplicate id)"));
            }
        }
        Ok(registry)
    }
}

fn persist_leases_to(dir: &Path, registry: &LeaseRegistry) -> Result<()> {
    use std::io::Write;
    // Unique tmp name (same pattern as phase_d/phase_f saves): the
    // leases lock serializes persists from one VaziDb instance, but
    // two instances/processes on the same directory must not share
    // one tmp path — the first rename would pull it out from under
    // the second writer, failing its connect with ENOENT.
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let tmp = dir.join(format!(
        "{LEASES_FILE}.tmp-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let write_result = (|| -> Result<()> {
        let mut file = std::fs::File::create(&tmp)?;
        file.write_all(registry.serialize().as_bytes())?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&tmp, dir.join(LEASES_FILE))?;
        Ok(())
    })();
    if write_result.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    write_result?;
    // fsync the directory so the rename itself is durable.
    #[cfg(unix)]
    {
        if let Ok(dir_file) = std::fs::File::open(dir) {
            let _ = dir_file.sync_all();
        }
    }
    Ok(())
}

/// Load persisted leases at open, pruning expired ones. Corrupt data is
/// a loud error (fail-closed), never a silent drop.
fn load_leases(dir: &Path) -> Result<LeaseRegistry> {
    let path = dir.join(LEASES_FILE);
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(LeaseRegistry::default()),
        Err(e) => return Err(e.into()),
    };
    let mut registry = LeaseRegistry::deserialize(&text)?;
    let now = vazi_schema::now_micros();
    let before = registry.leases.len();
    registry
        .leases
        .retain(|_, lease| lease.expires_at_micros > now);
    let live: std::collections::HashSet<u64> = registry.leases.keys().copied().collect();
    registry.persisted_expiry.retain(|id, _| live.contains(id));
    if registry.leases.len() != before {
        persist_leases_to(dir, &registry)?;
    }
    Ok(registry)
}

#[derive(Default)]
pub(crate) struct DdlTxnState {
    /// Lease id of the session holding the DDL transaction.
    owner: Option<u64>,
    /// Committed catalog+schema snapshot from when it opened.
    committed: Option<(Catalog, vazi_schema::SchemaStore)>,
    /// Token of the autocommit DDL statement currently executing.
    /// Claimed atomically with the explicit-owner check and held
    /// for the whole statement, so an explicit DDL transaction
    /// cannot open mid-statement and absorb (defer, then commit
    /// or roll back) the autocommit change.
    autocommit_owner: Option<u64>,
    next_autocommit_token: u64,
}

/// RAII release for an autocommit-DDL claim (see
/// [`DdlTxnState::autocommit_owner`]).
pub(crate) struct AutocommitDdlGuard {
    db: Arc<VaziDb>,
    token: u64,
}

impl Drop for AutocommitDdlGuard {
    fn drop(&mut self) {
        let mut state = self.db.ddl_txn.lock().unwrap();
        if state.autocommit_owner == Some(self.token) {
            state.autocommit_owner = None;
        }
    }
}

// ------------------------------------------------------------------
// Two-phase commit sidecar: what the engine prepare does not carry
// (pending change-feed events, FOR UPDATE/SHARE row locks, pinned
// schema revision) is persisted in a blob next to the engine's
// prepared blob, written BEFORE engine prepare so a crash can
// leave at worst an orphan sidecar for a gid that never prepared
// (ignored on recovery). Resolution flushes/discards it; a retry
// of commit_prepared after a crash between engine commit and
// change-log flush still flushes, because the sidecar survives
// until the flush succeeds.
// ------------------------------------------------------------------

const PREPARED_SQL_PREFIX: &str = "__vazi_prepared_sql__/";

fn prepared_sql_key(gid: &str) -> String {
    format!("{PREPARED_SQL_PREFIX}{gid}")
}

struct PreparedSidecar {
    revision: Option<u64>,
    pending: Vec<changes::PendingChange>,
    row_locks: Vec<(u64, u64, parser::LockMode)>,
    shared_holders: Vec<(u64, u64)>,
}

fn sidecar_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
fn sidecar_unhex(text: &str) -> Result<Vec<u8>> {
    if !text.len().is_multiple_of(2) {
        return Err(VaziError::corrupt("prepared sidecar: odd hex"));
    }
    let mut out = Vec::with_capacity(text.len() / 2);
    for pair in text.as_bytes().as_chunks::<2>().0 {
        let hi = (pair[0] as char).to_digit(16);
        let lo = (pair[1] as char).to_digit(16);
        match (hi, lo) {
            (Some(h), Some(l)) => out.push((h * 16 + l) as u8),
            _ => return Err(VaziError::corrupt("prepared sidecar: bad hex")),
        }
    }
    Ok(out)
}

fn encode_sidecar(sidecar: &PreparedSidecar) -> String {
    let mut w: Vec<u8> = Vec::new();
    let u32w = |w: &mut Vec<u8>, v: u32| w.extend_from_slice(&v.to_le_bytes());
    let u64w = |w: &mut Vec<u8>, v: u64| w.extend_from_slice(&v.to_le_bytes());
    let bytesw = |w: &mut Vec<u8>, v: &[u8]| {
        w.extend_from_slice(&(v.len() as u32).to_le_bytes());
        w.extend_from_slice(v);
    };
    w.push(1);
    match sidecar.revision {
        Some(rev) => {
            w.push(1);
            u64w(&mut w, rev);
        }
        None => w.push(0),
    }
    u32w(&mut w, sidecar.pending.len() as u32);
    for change in &sidecar.pending {
        bytesw(&mut w, change.table.as_bytes());
        u64w(&mut w, change.table_id);
        w.push(match change.op {
            changes::ChangeOp::Insert => 0,
            changes::ChangeOp::Update => 1,
            changes::ChangeOp::Delete => 2,
        });
        u64w(&mut w, change.row_id);
        match &change.pk {
            Some((name, value)) => {
                w.push(1);
                bytesw(&mut w, name.as_bytes());
                bytesw(&mut w, &vazi_types::encode_value(value));
            }
            None => w.push(0),
        }
        u32w(&mut w, change.row.len() as u32);
        for (name, value) in &change.row {
            bytesw(&mut w, name.as_bytes());
            bytesw(&mut w, &vazi_types::encode_value(value));
        }
    }
    u32w(&mut w, sidecar.row_locks.len() as u32);
    for (table_id, row_id, mode) in &sidecar.row_locks {
        u64w(&mut w, *table_id);
        u64w(&mut w, *row_id);
        w.push(match mode {
            parser::LockMode::Update => 0,
            parser::LockMode::Share => 1,
        });
    }
    u32w(&mut w, sidecar.shared_holders.len() as u32);
    for (table_id, row_id) in &sidecar.shared_holders {
        u64w(&mut w, *table_id);
        u64w(&mut w, *row_id);
    }
    let crc = vazi_core::crc32(&w);
    w.extend_from_slice(&crc.to_le_bytes());
    sidecar_hex(&w)
}

fn decode_sidecar(text: &str) -> Result<PreparedSidecar> {
    let bytes = sidecar_unhex(text)?;
    if bytes.len() < 5 {
        return Err(VaziError::corrupt("prepared sidecar: too short"));
    }
    let (body, crc_bytes) = bytes.split_at(bytes.len() - 4);
    if vazi_core::crc32(body) != u32::from_le_bytes(crc_bytes.try_into().unwrap()) {
        return Err(VaziError::corrupt("prepared sidecar: CRC mismatch"));
    }
    struct R<'a> {
        buf: &'a [u8],
        pos: usize,
    }
    impl<'a> R<'a> {
        fn take(&mut self, n: usize) -> Result<&'a [u8]> {
            if self.pos + n > self.buf.len() {
                return Err(VaziError::corrupt("prepared sidecar: truncated"));
            }
            let out = &self.buf[self.pos..self.pos + n];
            self.pos += n;
            Ok(out)
        }
        fn u8(&mut self) -> Result<u8> {
            Ok(self.take(1)?[0])
        }
        fn u32(&mut self) -> Result<u32> {
            Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
        }
        fn u64(&mut self) -> Result<u64> {
            Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
        }
        fn bytes(&mut self) -> Result<Vec<u8>> {
            let n = self.u32()? as usize;
            if n > 512 * 1024 * 1024 {
                return Err(VaziError::corrupt("prepared sidecar: field too large"));
            }
            Ok(self.take(n)?.to_vec())
        }
        fn string(&mut self) -> Result<String> {
            String::from_utf8(self.bytes()?)
                .map_err(|_| VaziError::corrupt("prepared sidecar: bad utf8"))
        }
        fn count(&mut self) -> Result<usize> {
            let n = self.u32()? as usize;
            if n > 100_000_000 {
                return Err(VaziError::corrupt("prepared sidecar: count too large"));
            }
            Ok(n)
        }
    }
    let mut r = R { buf: body, pos: 0 };
    if r.u8()? != 1 {
        return Err(VaziError::corrupt("prepared sidecar: unknown version"));
    }
    let revision = match r.u8()? {
        0 => None,
        1 => Some(r.u64()?),
        _ => return Err(VaziError::corrupt("prepared sidecar: bad revision tag")),
    };
    let mut pending = Vec::new();
    for _ in 0..r.count()? {
        let table = r.string()?;
        let table_id = r.u64()?;
        let op = match r.u8()? {
            0 => changes::ChangeOp::Insert,
            1 => changes::ChangeOp::Update,
            2 => changes::ChangeOp::Delete,
            _ => return Err(VaziError::corrupt("prepared sidecar: bad change op")),
        };
        let row_id = r.u64()?;
        let pk = match r.u8()? {
            0 => None,
            1 => {
                let name = r.string()?;
                let value = vazi_types::decode_value(&r.bytes()?)?;
                Some((name, value))
            }
            _ => return Err(VaziError::corrupt("prepared sidecar: bad pk tag")),
        };
        let mut row = Vec::new();
        for _ in 0..r.count()? {
            let name = r.string()?;
            let value = vazi_types::decode_value(&r.bytes()?)?;
            row.push((name, value));
        }
        pending.push(changes::PendingChange {
            table,
            table_id,
            op,
            row_id,
            pk,
            row,
        });
    }
    let mut row_locks = Vec::new();
    for _ in 0..r.count()? {
        let table_id = r.u64()?;
        let row_id = r.u64()?;
        let mode = match r.u8()? {
            0 => parser::LockMode::Update,
            1 => parser::LockMode::Share,
            _ => return Err(VaziError::corrupt("prepared sidecar: bad lock mode")),
        };
        row_locks.push((table_id, row_id, mode));
    }
    let mut shared_holders = Vec::new();
    for _ in 0..r.count()? {
        shared_holders.push((r.u64()?, r.u64()?));
    }
    Ok(PreparedSidecar {
        revision,
        pending,
        row_locks,
        shared_holders,
    })
}

pub struct VaziDb {
    pub(crate) engine: Arc<MvccEngine>,
    pub(crate) meta: Mutex<Meta>,
    pub(crate) leases: Mutex<LeaseRegistry>,
    /// Phase 9 durable change log (see `changes` module docs).
    pub(crate) change_log: changes::ChangeLog,
    /// Phase C DDL-transaction state, guarded by ONE mutex so owner
    /// and committed snapshot change atomically: a finishing
    /// transaction can never clear a successor's snapshot, and a
    /// successor can never claim the slot before the snapshot is
    /// cleared. While `committed` is present, non-owner sessions
    /// and public catalog/schema readers see that snapshot instead
    /// of the live (uncommitted) meta — DDL isolation.
    /// Lock order everywhere: `meta` first, then `ddl_txn`
    /// (persist_meta already runs under the meta lock).
    ddl_txn: Mutex<DdlTxnState>,
    /// Phase D sidecar state (contracts/TTL/materialized views/capture).
    pub(crate) phase_d: Mutex<phase_d::PhaseDState>,
    pub(crate) phase_f: Mutex<phase_f::PhaseFState>,
    pub(crate) max_sessions: std::sync::atomic::AtomicUsize,
    advisory_locks: Mutex<HashMap<i64, u64>>,
    /// Row locks from SELECT .. FOR UPDATE/SHARE, keyed by
    /// (table_id, row_id) -> (owning txn, mode). Released when the
    /// owning transaction ends. No-wait: conflicts error immediately
    /// (or skip with SKIP LOCKED), matching the engine policy.
    row_locks: Mutex<HashMap<(u64, u64), (TxnId, parser::LockMode)>>,
    /// Additional FOR SHARE co-holders per row (the first holder is in
    /// row_locks; co-holders land here so release stays exact).
    row_lock_holders: Mutex<HashMap<(u64, u64), Vec<TxnId>>>,
    /// Table ids of live session TEMP tables (all sessions), so VACUUM
    /// never reclaims their rows and id allocation stays unique.
    temp_table_ids: Mutex<HashSet<u64>>,
    /// Monotonic catalog version, bumped on every catalog mutation
    /// (DDL, ANALYZE, migration activation, branch merge). Plan
    /// cache entries are keyed by it, so DDL invalidates stale
    /// parsed+bound plans in every session.
    catalog_version: std::sync::atomic::AtomicU64,
    /// In-memory extended ANALYZE statistics (min/max, MCV) for the
    /// cost-based optimizer; not persisted (see optimizer module).
    extended_stats: Mutex<Arc<optimizer::ExtendedStats>>,
    database_name: String,
    data_dir: PathBuf,
    /// Adaptive indexing workload/advisor state (see `adaptive`).
    pub(crate) adaptive: Mutex<adaptive::AdaptiveState>,
    /// Per-table access recency for tiered storage (see `tiering`).
    pub(crate) tier_access: Mutex<vazi_storage::AccessTracker>,
}

/// Advanced catalog collections (schemas, RLS policies, routines,
/// vector indexes) are catalog-level objects, not schema-revisioned:
/// any catalog rebuilt from a revision snapshot must carry the live
/// set over, or RLS/routines would silently vanish on merge/rollback.
pub(crate) fn preserve_advanced(from: &Catalog, to: &mut Catalog) {
    to.schemas = from.schemas.clone();
    to.policies = from.policies.clone();
    to.rls_tables = from.rls_tables.clone();
    to.functions = from.functions.clone();
    to.procedures = from.procedures.clone();
    to.vector_indexes = from.vector_indexes.clone();
}

impl VaziDb {
    pub fn open(dir: &Path) -> Result<Arc<Self>> {
        let name = dir
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .filter(|n| !n.is_empty())
            .unwrap_or_else(|| "vazi".to_string());
        Self::open_named(dir, &name)
    }

    /// Open with an explicit logical database name (Phase 8 server config);
    /// `connect` validates the client's database name against it.
    pub fn open_named(dir: &Path, database_name: &str) -> Result<Arc<Self>> {
        // Encryption at rest is opt-in via environment for every entry
        // point (server, CLI, embedded): VAZI_ENCRYPTION_PASSPHRASE or
        // VAZI_ENCRYPTION_KEY_HEX. Unset = plaintext (documented
        // default); set-but-invalid is an error, never silent
        // plaintext. An encrypted database opened without it fails.
        let encryption = vazi_storage::DatabaseConfig::encryption_from_env()?;
        Self::open_named_with_encryption(dir, database_name, encryption)
    }

    /// Open with explicit at-rest encryption (None = plaintext).
    pub fn open_with_encryption(
        dir: &Path,
        encryption: Option<EncryptionKey>,
    ) -> Result<Arc<Self>> {
        let name = dir
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .filter(|n| !n.is_empty())
            .unwrap_or_else(|| "vazi".to_string());
        Self::open_named_with_encryption(dir, &name, encryption)
    }

    pub fn open_named_with_encryption(
        dir: &Path,
        database_name: &str,
        encryption: Option<EncryptionKey>,
    ) -> Result<Arc<Self>> {
        // Media-storage record cap: VAZI_MAX_RECORD_BYTES env or the
        // 256 MiB default (see docs/MEDIA_STORAGE.md).
        let max_record_bytes = vazi_storage::DatabaseConfig::max_record_bytes_from_env()?;
        Self::open_named_with_config(dir, database_name, encryption, max_record_bytes)
    }

    /// Open with explicit at-rest encryption and record-size write
    /// cap (server config `max_record_bytes`; 1..=1 GiB).
    pub fn open_named_with_config(
        dir: &Path,
        database_name: &str,
        encryption: Option<EncryptionKey>,
        max_record_bytes: usize,
    ) -> Result<Arc<Self>> {
        let config = vazi_storage::DatabaseConfig {
            encryption,
            max_record_bytes,
            buffer_pool_pages: vazi_storage::DatabaseConfig::buffer_pool_pages_from_env(),
            wal_compression: vazi_storage::DatabaseConfig::wal_compression_from_env(),
            ..vazi_storage::DatabaseConfig::default()
        };
        let engine = Arc::new(MvccEngine::open_with_config(dir, config)?);
        let database_name = database_name.to_string();
        let (catalog, schema, compat_state, grant_store) =
            if let Some(blob) = engine.try_load_blob(META_BLOB_KEY)? {
                let (cat_text, rest) = blob.split_once(META_SEPARATOR).ok_or_else(|| {
                    VaziError::encoding("corrupt vazi meta blob: missing schema separator")
                })?;
                // Phase 6/7 section is optional so pre-Phase-6 blobs still load.
                let (schema_text, compat_text) = match rest.split_once(META_COMPAT_SEPARATOR) {
                    Some((schema_text, compat_text)) => (schema_text, Some(compat_text)),
                    None => (rest, None),
                };
                // Phase B grants section is optional (older blobs load).
                let (compat_text, grants_text) = match compat_text {
                    Some(text) => match text.split_once(META_GRANTS_SEPARATOR) {
                        Some((compat, grants)) => (Some(compat), Some(grants)),
                        None => (Some(text), None),
                    },
                    None => (None, None),
                };
                (
                    Catalog::deserialize(cat_text)?,
                    vazi_schema::SchemaStore::deserialize(schema_text)?,
                    match compat_text {
                        Some(text) => compat::CompatState::deserialize(text)?,
                        None => compat::CompatState::default(),
                    },
                    match grants_text {
                        Some(text) => grants::GrantStore::deserialize(text)?,
                        None => grants::GrantStore::default(),
                    },
                )
            } else if let Some(text) = engine.load_catalog() {
                // Pre-Phase-4 database: adopt the catalog and start schema
                // history at revision 1 describing it as found.
                let catalog = Catalog::deserialize(&text)?;
                let mut schema = vazi_schema::SchemaStore::new();
                if !catalog.tables.is_empty() {
                    schema.commit_catalog(
                        &catalog,
                        "adopted pre-Phase-4 catalog",
                        vazi_schema::now_micros(),
                    )?;
                }
                (
                    catalog,
                    schema,
                    compat::CompatState::default(),
                    grants::GrantStore::default(),
                )
            } else {
                (
                    Catalog::default(),
                    vazi_schema::SchemaStore::new(),
                    compat::CompatState::default(),
                    grants::GrantStore::default(),
                )
            };
        let change_log = {
            let loader_engine = Arc::clone(&engine);
            changes::ChangeLog::from_disk(
                engine.blob_exists(changes::CHANGES_BLOB_KEY),
                engine.blob_keys_with_prefix(&format!("{}#", changes::CHANGES_BLOB_KEY)),
                Arc::new(move |key: &str| loader_engine.try_load_blob(key)),
            )?
        };
        let db = Arc::new(Self {
            engine,
            meta: Mutex::new(Meta {
                catalog,
                schema,
                compat: compat_state,
                grants: grant_store,
            }),
            leases: Mutex::new(load_leases(dir)?),
            ddl_txn: Mutex::new(DdlTxnState::default()),
            phase_d: Mutex::new(phase_d::PhaseDState::load(dir)?),
            phase_f: Mutex::new(phase_f::PhaseFState::load(dir)?),
            max_sessions: std::sync::atomic::AtomicUsize::new(0),
            advisory_locks: Mutex::new(HashMap::new()),
            row_locks: Mutex::new(HashMap::new()),
            row_lock_holders: Mutex::new(HashMap::new()),
            temp_table_ids: Mutex::new(HashSet::new()),
            catalog_version: std::sync::atomic::AtomicU64::new(1),
            extended_stats: Mutex::new(Arc::new(optimizer::ExtendedStats::new())),
            change_log,
            database_name,
            data_dir: dir.to_path_buf(),
            adaptive: Mutex::new(adaptive::AdaptiveState::default()),
            tier_access: Mutex::new(vazi_storage::AccessTracker::default()),
        });
        // 2PC recovery: re-acquire FOR UPDATE/SHARE locks held by
        // in-doubt prepared transactions (engine locks were
        // restored by the engine itself).
        for info in db.engine.list_prepared() {
            if let Some(text) = db.engine.try_load_blob(&prepared_sql_key(&info.gid))? {
                let sidecar = decode_sidecar(&text)?;
                let mut locks = db.row_locks.lock().unwrap();
                for (table_id, row_id, mode) in sidecar.row_locks {
                    locks.insert((table_id, row_id), (info.txn, mode));
                }
                drop(locks);
                let mut holders = db.row_lock_holders.lock().unwrap();
                for key in sidecar.shared_holders {
                    let entry = holders.entry(key).or_default();
                    if !entry.contains(&info.txn) {
                        entry.push(info.txn);
                    }
                }
            }
        }
        db.sync_indexes();
        Ok(db)
    }

    pub fn dir(&self) -> &Path {
        &self.data_dir
    }

    /// Phase 13: append to the persisted audit log (best-effort here;
    /// admin/backup callers surface errors via vazi_core::audit).
    pub fn audit(&self, category: &str, actor: &str, action: &str, outcome: &str, detail: &str) {
        let _ = vazi_core::audit::append(&self.data_dir, category, actor, action, outcome, detail);
    }

    pub fn engine(&self) -> &Arc<MvccEngine> {
        &self.engine
    }

    /// Claim the autocommit-DDL slot for one statement: the
    /// explicit-owner check and the claim are one atomic step
    /// under the `ddl_txn` lock, and the returned guard holds the
    /// slot until the statement finishes. `begin_ddl_txn` refuses
    /// while the slot is held, so the check-then-execute window
    /// that let an explicit transaction absorb an autocommit
    /// change is closed.
    pub(crate) fn claim_autocommit_ddl(self: &Arc<Self>) -> Result<AutocommitDdlGuard> {
        let mut state = self.ddl_txn.lock().unwrap();
        if state.owner.is_some() {
            return Err(VaziError::new(
                ErrorCode::SchemaConflict,
                "another session holds an open DDL transaction; retry after it commits or rolls back",
            ));
        }
        if state.autocommit_owner.is_some() {
            return Err(VaziError::new(
                ErrorCode::SchemaConflict,
                "another autocommit DDL statement is executing; retry after it finishes",
            ));
        }
        state.next_autocommit_token = state.next_autocommit_token.wrapping_add(1).max(1);
        let token = state.next_autocommit_token;
        state.autocommit_owner = Some(token);
        Ok(AutocommitDdlGuard {
            db: Arc::clone(self),
            token,
        })
    }

    /// Catalog+schema as committed readers see them, read
    /// atomically (meta lock, then ddl_txn lock — the global lock
    /// order): during an open DDL transaction this is the
    /// pre-transaction snapshot, never the owner's uncommitted
    /// meta, and the snapshot/meta pair can never straddle the
    /// transaction opening or closing.
    pub(crate) fn committed_catalog_and_schema(&self) -> (Catalog, vazi_schema::SchemaStore) {
        let meta = self.meta.lock().unwrap();
        let state = self.ddl_txn.lock().unwrap();
        match &state.committed {
            Some((catalog, schema)) => (catalog.clone(), schema.clone()),
            None => (meta.catalog.clone(), meta.schema.clone()),
        }
    }

    /// Active revision as committed readers see it (atomic, see
    /// [`Self::committed_catalog_and_schema`]).
    pub(crate) fn committed_active_revision_id(&self) -> Option<vazi_core::RevisionId> {
        let meta = self.meta.lock().unwrap();
        let state = self.ddl_txn.lock().unwrap();
        match &state.committed {
            Some((_, schema)) => schema.active_id(),
            None => meta.schema.active_id(),
        }
    }

    /// Catalog as committed readers see it: during an open DDL
    /// transaction this is the pre-transaction snapshot, never the
    /// owner's uncommitted catalog.
    pub fn catalog_snapshot(&self) -> Catalog {
        self.committed_catalog_and_schema().0
    }

    /// Current catalog version (see the field docs). Observable via
    /// `SHOW plan_cache`.
    pub fn catalog_version(&self) -> u64 {
        self.catalog_version.load(Ordering::SeqCst)
    }

    pub(crate) fn bump_catalog_version(&self) {
        self.catalog_version.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) fn extended_stats_snapshot(&self) -> Arc<optimizer::ExtendedStats> {
        self.extended_stats.lock().unwrap().clone()
    }

    pub(crate) fn store_extended_stats(
        &self,
        table_id: u64,
        columns: std::collections::HashMap<vazi_core::FieldId, optimizer::ColumnExtStats>,
    ) {
        let mut guard = self.extended_stats.lock().unwrap();
        let mut next = (**guard).clone();
        next.insert(table_id, columns);
        *guard = Arc::new(next);
    }

    // -- Phase 4 schema API -------------------------------------------------

    pub fn schema_store(&self) -> vazi_schema::SchemaStore {
        self.committed_catalog_and_schema().1
    }

    pub fn schema_revisions(&self) -> Vec<vazi_schema::SchemaRevision> {
        self.schema_store()
            .revisions()
            .into_iter()
            .cloned()
            .collect()
    }

    pub fn schema_revision(
        &self,
        id: vazi_core::RevisionId,
    ) -> Result<vazi_schema::SchemaRevision> {
        Ok(self.schema_store().revision(id)?.clone())
    }

    pub fn active_schema_revision(&self) -> Option<vazi_schema::SchemaRevision> {
        self.schema_store().active().cloned()
    }

    pub fn schema_diff(
        &self,
        from: vazi_core::RevisionId,
        to: vazi_core::RevisionId,
    ) -> Result<vazi_schema::SchemaDiff> {
        self.schema_store().diff(from, to)
    }

    pub fn schema_branches(&self) -> Vec<(String, vazi_core::RevisionId)> {
        self.schema_store().branches()
    }

    /// Create an experimental schema branch (metadata only; the live
    /// catalog stays on main until a merge).
    pub fn create_schema_branch(
        &self,
        name: &str,
        from: Option<vazi_core::RevisionId>,
    ) -> Result<vazi_core::RevisionId> {
        let mut guard = self.meta.lock().unwrap();
        let backup = guard.clone();
        let mut schema = guard.schema.clone();
        let head = match schema.create_branch(name, from) {
            Ok(head) => head,
            Err(e) => {
                *guard = backup;
                return Err(e);
            }
        };
        guard.schema = schema;
        if let Err(e) = self.persist_meta(&guard) {
            *guard = backup;
            return Err(e);
        }
        Ok(head)
    }

    pub fn check_schema_merge(&self, branch: &str) -> Result<vazi_schema::CompatibilityReport> {
        self.meta
            .lock()
            .unwrap()
            .schema
            .check_merge(branch, vazi_schema::MAIN_BRANCH)
    }

    /// Merge a schema branch into main if compatible; the live catalog is
    /// rebuilt from the merged revision and both persist atomically.
    /// Conflicting merges change nothing.
    pub fn merge_schema_branch(&self, branch: &str) -> Result<vazi_core::RevisionId> {
        if let Some(reason) = migration::ddl_frozen(&self.meta.lock().unwrap().compat) {
            return Err(VaziError::new(ErrorCode::SchemaConflict, reason));
        }
        let mut guard = self.meta.lock().unwrap();
        let backup = guard.clone();
        let mut schema = guard.schema.clone();
        let head = match schema.merge_branch(
            branch,
            vazi_schema::MAIN_BRANCH,
            vazi_schema::now_micros(),
        ) {
            Ok(head) => head,
            Err(e) => {
                *guard = backup;
                return Err(e);
            }
        };
        let rev = schema.revision(head)?.clone();
        let mut catalog = vazi_schema::catalog_from_revision(&rev, &guard.catalog);
        preserve_advanced(&guard.catalog, &mut catalog);
        let old_index_ids: Vec<u64> = guard.catalog.indexes.iter().map(|i| i.id).collect();
        guard.catalog = catalog;
        guard.schema = schema;
        if let Err(e) = self.persist_meta(&guard) {
            *guard = backup;
            return Err(e);
        }
        let current: Vec<u64> = guard.catalog.indexes.iter().map(|i| i.id).collect();
        drop(guard);
        self.bump_catalog_version();
        for id in old_index_ids {
            if !current.contains(&id) {
                self.engine.unregister_index(id);
            }
        }
        self.sync_indexes();
        Ok(head)
    }

    pub(crate) fn persist_meta(&self, meta: &Meta) -> Result<()> {
        // Phase C DDL transaction: persistence is deferred until the
        // owning session COMMITs (persist current meta) or ROLLBACKs
        // (restore snapshot, then persist). A crash before COMMIT
        // therefore reopens with the pre-transaction catalog.
        if self.ddl_txn.lock().unwrap().owner.is_some() {
            return Ok(());
        }
        self.persist_meta_now(meta)
    }

    pub(crate) fn persist_meta_now(&self, meta: &Meta) -> Result<()> {
        let blob = format!(
            "{}{}{}{}{}{}{}",
            meta.catalog.serialize(),
            META_SEPARATOR,
            meta.schema.serialize(),
            META_COMPAT_SEPARATOR,
            meta.compat.serialize(),
            META_GRANTS_SEPARATOR,
            meta.grants.serialize()
        );
        self.engine.save_blob(META_BLOB_KEY, &blob)
    }

    pub fn database_name(&self) -> &str {
        &self.database_name
    }

    pub(crate) fn active_revision_id(&self) -> Option<vazi_core::RevisionId> {
        self.meta.lock().unwrap().schema.active_id()
    }

    pub(crate) fn revision_exists(&self, revision: vazi_core::RevisionId) -> bool {
        self.meta.lock().unwrap().schema.revision(revision).is_ok()
    }

    pub(crate) fn compat_snapshot(&self) -> compat::CompatState {
        self.meta.lock().unwrap().compat.clone()
    }

    /// Effective canonical revision (stored representation), if any.
    pub fn canonical_revision(&self) -> Option<vazi_core::RevisionId> {
        let meta = self.meta.lock().unwrap();
        meta.compat.effective_canonical(meta.schema.active_id())
    }

    pub fn compat_config(&self) -> CompatConfig {
        self.meta.lock().unwrap().compat.config.clone()
    }

    pub fn set_compat_config(&self, config: CompatConfig) -> Result<()> {
        if config.lease_ttl_millis == 0 {
            return Err(VaziError::invalid("lease_ttl_millis must be > 0"));
        }
        let mut meta = self.meta.lock().unwrap();
        let backup = meta.clone();
        meta.compat.config = config;
        if let Err(e) = self.persist_meta(&meta) {
            *meta = backup;
            return Err(e);
        }
        Ok(())
    }

    /// Registered field transforms (persisted; closes the Phase-5 gap).
    pub fn transforms(&self) -> Vec<FieldTransform> {
        self.meta.lock().unwrap().compat.transforms.clone()
    }

    // -- Phase 6 session registry / leases ----------------------------------

    /// Remove expired leases; returns how many were swept.
    pub fn sweep_expired_leases(&self) -> usize {
        self.sweep_expired_leases_at(vazi_schema::now_micros())
    }

    pub fn sweep_expired_leases_at(&self, now_micros: i64) -> usize {
        let swept_ids: Vec<u64> = {
            let mut registry = self.leases.lock().unwrap();
            let swept: Vec<u64> = registry
                .leases
                .values()
                .filter(|lease| lease.expires_at_micros <= now_micros)
                .map(|lease| lease.id)
                .collect();
            registry
                .leases
                .retain(|_, lease| lease.expires_at_micros > now_micros);
            let live: std::collections::HashSet<u64> = registry.leases.keys().copied().collect();
            registry.persisted_expiry.retain(|id, _| live.contains(id));
            if !swept.is_empty() {
                // Best-effort: on failure the stale leases stay on disk
                // until expiry (fail-closed for retirement).
                let _ = persist_leases_to(&self.data_dir, &registry);
            }
            swept
        };
        // Expired sessions lose their advisory locks with the lease.
        for id in &swept_ids {
            self.release_advisory_locks(*id);
        }
        swept_ids.len()
    }

    /// Active client leases (expired ones are swept first).
    pub fn list_sessions(&self) -> Vec<LeaseInfo> {
        self.sweep_expired_leases();
        let registry = self.leases.lock().unwrap();
        let mut out: Vec<LeaseInfo> = registry.leases.values().cloned().collect();
        out.sort_by_key(|l| l.id);
        out
    }

    pub fn sessions_for_revision(&self, revision: vazi_core::RevisionId) -> Vec<LeaseInfo> {
        self.list_sessions()
            .into_iter()
            .filter(|l| l.revision == Some(revision))
            .collect()
    }

    pub(crate) fn release_lease(&self, lease_id: u64) {
        let mut registry = self.leases.lock().unwrap();
        if registry.leases.remove(&lease_id).is_some() {
            registry.persisted_expiry.remove(&lease_id);
            // Best-effort (also called from Drop): on failure the lease
            // stays on disk until expiry, blocking retirement longer —
            // the fail-closed direction.
            let _ = persist_leases_to(&self.data_dir, &registry);
        }
    }

    /// Retire a serving revision. Blocked while session leases pin it.
    pub fn retire_revision(&self, revision: vazi_core::RevisionId) -> Result<()> {
        // If this revision is the from-side of a serving migration, route
        // through the migration so its lifecycle stays consistent.
        let migration_id = {
            let meta = self.meta.lock().unwrap();
            meta.compat
                .migrations
                .iter()
                .find(|m| {
                    m.manifest.from_revision == revision
                        && matches!(
                            m.state,
                            MigrationState::Serving
                                | MigrationState::Draining
                                | MigrationState::Blocked
                        )
                })
                .map(|m| m.manifest.id.clone())
        };
        match migration_id {
            Some(id) => {
                self.retire_migration(&id)?;
                Ok(())
            }
            None => self.retire_revision_internal(revision, None),
        }
    }

    pub fn checkpoint(&self) -> Result<()> {
        self.engine.checkpoint()
    }

    /// Observable per-index state: entry/page counts and whether the
    /// in-memory tree came from validated on-disk B+Tree pages
    /// (`Disk`/`DiskDelta`) or was rebuilt (`Rebuilt`/`RebuiltCorrupt`).
    pub fn index_stats(&self) -> Vec<vazi_txn::IndexStats> {
        self.engine.all_index_stats()
    }

    // -- Phase 9 change feed ------------------------------------------------

    /// Latest change-log seq (0 = no events yet). This is the resume
    /// token a new subscriber should start from to see only new events.
    pub fn latest_change_seq(&self) -> u64 {
        self.change_log.latest_seq()
    }

    /// Committed change events with `seq > since` (resume token),
    /// optionally filtered by table, oldest first, at most `limit`.
    /// Infallible compatibility API: on a corrupt segment it logs
    /// loudly and returns the events collected before it. Prefer
    /// [`Self::try_changes_since`], which surfaces the error.
    pub fn changes_since(&self, since: u64, table: Option<&str>, limit: usize) -> Vec<ChangeEvent> {
        self.change_log.since(since, table, limit)
    }

    /// Fallible [`Self::changes_since`]: corrupt change-log
    /// segments surface as errors instead of partial results.
    pub fn try_changes_since(
        &self,
        since: u64,
        table: Option<&str>,
        limit: usize,
    ) -> Result<Vec<ChangeEvent>> {
        self.change_log.try_since(since, table, limit)
    }

    /// Grant-filter change events for one identity: restricted
    /// users (and non-admins under strict_permissions) only receive
    /// events on tables/columns they hold SELECT on, so the change
    /// feed cannot bypass table/column grants. Admins and
    /// unrestricted users get the events unchanged (role baseline).
    /// Callers must still advance their resume cursor past filtered
    /// events.
    pub fn filter_changes_for(
        &self,
        user: &str,
        is_admin: bool,
        events: Vec<ChangeEvent>,
    ) -> Vec<ChangeEvent> {
        if is_admin {
            return events;
        }
        let strict = self.catalog_snapshot().strict_permissions;
        let meta = self.meta.lock().unwrap();
        events
            .into_iter()
            .filter(|event| {
                let mut columns: Vec<String> =
                    event.row.iter().map(|(name, _)| name.clone()).collect();
                if let Some((pk, _)) = &event.pk {
                    if !columns.iter().any(|c| c.eq_ignore_ascii_case(pk)) {
                        columns.push(pk.clone());
                    }
                }
                grants::change_event_visible(
                    &meta.grants,
                    strict,
                    user,
                    is_admin,
                    &event.table,
                    &columns,
                )
            })
            .collect()
    }

    /// Like `changes_since` but blocks up to `timeout` for new events
    /// (WebSocket/long-poll subscribers). Same infallible
    /// compatibility contract; prefer
    /// [`Self::try_wait_changes_since`].
    pub fn wait_changes_since(
        &self,
        since: u64,
        table: Option<&str>,
        limit: usize,
        timeout: std::time::Duration,
    ) -> Vec<ChangeEvent> {
        self.change_log.wait_since(since, table, limit, timeout)
    }

    /// Fallible [`Self::wait_changes_since`]: a corrupt change-log
    /// segment is an error, never an empty page that looks like
    /// "no events". Client-facing feeds must use this.
    pub fn try_wait_changes_since(
        &self,
        since: u64,
        table: Option<&str>,
        limit: usize,
        timeout: std::time::Duration,
    ) -> Result<Vec<ChangeEvent>> {
        self.change_log.try_wait_since(since, table, limit, timeout)
    }

    /// Append committed pending changes to the durable log. Called by
    /// sessions right after the data transaction commits.
    pub(crate) fn append_changes(
        &self,
        pending: Vec<changes::PendingChange>,
        revision: Option<vazi_core::RevisionId>,
    ) -> Result<Vec<ChangeEvent>> {
        let commit_seq = self.engine.commit_seq();
        let lsn = self.engine.current_lsn();
        self.change_log.append(
            pending,
            commit_seq,
            lsn,
            revision.map(|r| r.0),
            |key, text| self.engine.save_blob(key, text),
        )
    }

    // ---- two-phase commit resolution ------------------------------

    fn load_sidecar(&self, gid: &str) -> Result<Option<PreparedSidecar>> {
        match self.engine.try_load_blob(&prepared_sql_key(gid))? {
            Some(text) => Ok(Some(decode_sidecar(&text)?)),
            None => Ok(None),
        }
    }

    /// Commit a prepared transaction by global id (coordinator
    /// decision / recovery re-drive). Idempotent. Change-feed
    /// events captured before prepare are flushed here; if a
    /// previous attempt crashed after the engine commit but
    /// before the flush, this retry still flushes them (the
    /// sidecar is only deleted after a successful flush).
    pub fn commit_prepared(&self, gid: &str) -> Result<()> {
        let txn = self
            .engine
            .list_prepared()
            .into_iter()
            .find(|info| info.gid == gid)
            .map(|info| info.txn);
        self.engine.commit_prepared(gid)?;
        if let Some(txn) = txn {
            self.release_txn_locks(txn);
        }
        if let Some(sidecar) = self.load_sidecar(gid)? {
            if !sidecar.pending.is_empty() {
                self.append_changes(sidecar.pending, sidecar.revision.map(vazi_core::RevisionId))?;
            }
            self.engine.delete_blob(&prepared_sql_key(gid))?;
        }
        Ok(())
    }

    /// Abort a prepared transaction by global id. Idempotent;
    /// unknown gids record a presumed-abort outcome.
    pub fn abort_prepared(&self, gid: &str) -> Result<()> {
        let txn = self
            .engine
            .list_prepared()
            .into_iter()
            .find(|info| info.gid == gid)
            .map(|info| info.txn);
        self.engine.abort_prepared(gid)?;
        if let Some(txn) = txn {
            self.release_txn_locks(txn);
        }
        self.engine.delete_blob(&prepared_sql_key(gid))?;
        Ok(())
    }

    pub fn prepared_status(&self, gid: &str) -> PreparedStatus {
        self.engine.prepared_status(gid)
    }

    /// In-doubt prepared transactions on this database.
    pub fn list_prepared(&self) -> Vec<PreparedInfo> {
        self.engine.list_prepared()
    }

    /// Catalog as seen by a session pinned to `revision`: the live
    /// catalog for the active head, otherwise rebuilt from that
    /// revision's snapshot (names/types/defaults as of the revision).
    pub(crate) fn effective_catalog(&self, revision: Option<vazi_core::RevisionId>) -> Catalog {
        let meta = self.meta.lock().unwrap();
        match revision {
            Some(rev) if Some(rev) != meta.schema.active_id() => match meta.schema.revision(rev) {
                Ok(snapshot) => {
                    let mut catalog = vazi_schema::catalog_from_revision(snapshot, &meta.catalog);
                    // Advanced objects are catalog-level (not revisioned),
                    // like views/triggers/FKs: old-revision sessions see
                    // the live set, so RLS cannot be bypassed by pinning
                    // an old revision.
                    preserve_advanced(&meta.catalog, &mut catalog);
                    catalog
                }
                Err(_) => meta.catalog.clone(),
            },
            _ => meta.catalog.clone(),
        }
    }

    /// Default session: pinned to the active head revision (Phase 6),
    /// with a lease. Equivalent to `connect(ConnectOptions::default())`
    /// but infallible for the embedded API.
    pub fn session(self: &Arc<Self>) -> Session {
        self.connect(ConnectOptions::default())
            .expect("default connect cannot fail")
    }

    /// Phase 6 client contract: connect with database name, schema
    /// revision pin, client name/version and protocol version. The
    /// revision must exist and be serving (Active or Serving); retired
    /// revisions are rejected for new sessions unless policy allows them,
    /// drafts never serve, and a draining migration's old revision takes
    /// no new sessions. The session holds a lease (heartbeat/expiry);
    /// its SQL resolves against the pinned revision snapshot.
    pub fn connect(self: &Arc<Self>, options: ConnectOptions) -> Result<Session> {
        if options.protocol_version != compat::PROTOCOL_VERSION {
            return Err(VaziError::new(
                ErrorCode::UnsupportedVersion,
                format!(
                    "protocol version {} is not supported (this server speaks {})",
                    options.protocol_version,
                    compat::PROTOCOL_VERSION
                ),
            ));
        }
        if options.client_name.trim().is_empty() || options.client_version.trim().is_empty() {
            return Err(VaziError::invalid(
                "client_name and client_version are required to connect",
            ));
        }
        if let Some(database) = &options.database {
            if database != &self.database_name {
                return Err(VaziError::new(
                    ErrorCode::UndefinedTable,
                    format!(
                        "database {database:?} does not exist (this is {:?})",
                        self.database_name
                    ),
                ));
            }
        }
        let (pinned, ttl_millis) = {
            // Atomic committed view (meta -> ddl_txn lock order):
            // during an open DDL transaction a new connection pins
            // and validates against the committed schema, never the
            // owner's uncommitted revision, even if the transaction
            // opens or closes concurrently with this connect.
            let meta = self.meta.lock().unwrap();
            let committed_schema = self
                .ddl_txn
                .lock()
                .unwrap()
                .committed
                .as_ref()
                .map(|(_, schema)| schema.clone());
            let schema = committed_schema.as_ref().unwrap_or(&meta.schema);
            let ttl = options
                .lease_ttl_millis
                .unwrap_or(meta.compat.config.lease_ttl_millis);
            if ttl == 0 {
                return Err(VaziError::invalid("lease_ttl_millis must be > 0"));
            }
            let pinned = match options.schema_revision {
                Some(revision) => {
                    let rev = schema.revision(revision)?;
                    match rev.status {
                        vazi_schema::RevisionStatus::Active
                        | vazi_schema::RevisionStatus::Serving => {}
                        vazi_schema::RevisionStatus::Draft => {
                            return Err(VaziError::new(
                                ErrorCode::SchemaConflict,
                                format!(
                                    "schema revision {} is a staged draft and is not serving clients yet",
                                    revision.0
                                ),
                            ))
                        }
                        vazi_schema::RevisionStatus::Retired => {
                            if !options.allow_retired
                                && !meta.compat.config.allow_retired_sessions
                            {
                                return Err(VaziError::new(
                                    ErrorCode::RevisionRetired,
                                    format!(
                                        "schema revision {} is retired and rejects new sessions (policy allow_retired_sessions is off)",
                                        revision.0
                                    ),
                                ));
                            }
                        }
                    }
                    if meta.compat.migrations.iter().any(|m| {
                        m.state == MigrationState::Draining && m.manifest.from_revision == revision
                    }) {
                        return Err(VaziError::new(
                            ErrorCode::RevisionRetired,
                            format!(
                                "schema revision {} is draining and takes no new sessions; connect to the active revision instead",
                                revision.0
                            ),
                        ));
                    }
                    Some(revision)
                }
                None => schema.active_id(),
            };
            (pinned, ttl)
        };
        let now = vazi_schema::now_micros();
        let lease_id = {
            let mut registry = self.leases.lock().unwrap();
            let max = self.max_sessions();
            if max > 0 && registry.leases.len() >= max {
                return Err(VaziError::new(
                    ErrorCode::PermissionDenied,
                    format!("connection limit reached ({max} sessions)"),
                ));
            }
            registry.next_id += 1;
            let id = registry.next_id;
            registry
                .persisted_expiry
                .insert(id, now + (ttl_millis as i64) * 1000);
            registry.leases.insert(
                id,
                LeaseInfo {
                    id,
                    database: self.database_name.clone(),
                    revision: pinned,
                    client_name: options.client_name.clone(),
                    client_version: options.client_version.clone(),
                    protocol_version: options.protocol_version,
                    connected_at_micros: now,
                    last_heartbeat_micros: now,
                    expires_at_micros: now + (ttl_millis as i64) * 1000,
                },
            );
            // Persist before the session exists: if the lease cannot be
            // made durable, fail the connect rather than run unguarded.
            if let Err(e) = persist_leases_to(&self.data_dir, &registry) {
                registry.leases.remove(&id);
                registry.persisted_expiry.remove(&id);
                return Err(e);
            }
            id
        };
        Ok(Session {
            db: self.clone(),
            txn: None,
            default_isolation: Isolation::ReadCommitted,
            doomed: false,
            txn_statements: 0,
            pinned_revision: pinned,
            pending_changes: Vec::new(),
            lease_id: Some(lease_id),
            lease_ttl_millis: ttl_millis,
            client_name: options.client_name,
            client_version: options.client_version,
            identity: None,
            ddl_snapshot: None,
            autocommit_ddl_depth: 0,
            trigger_depth: 0,
            savepoints: Vec::new(),
            prepared: HashMap::new(),
            temp_tables: Vec::new(),
            cursors: HashMap::new(),
            config: HashMap::new(),
            plan_cache: HashMap::new(),
            plan_cache_hits: 0,
            plan_cache_misses: 0,
            plan_cache_invalidations: 0,
            statement_timeout_ms: 0,
            cancel_flag: Arc::new(AtomicBool::new(false)),
            slow_query_ms: 0,
        })
    }

    /// Register every catalog index with the engine. Registration loads
    /// validated on-disk B+Tree pages when current (see
    /// `engine.index_stats` for the observable source per index).
    ///
    /// Infallible by design: callers include database open, DDL that
    /// has already persisted its catalog, and DDL-rollback paths that
    /// cannot return errors, so a registration failure (e.g. a
    /// corrupt version payload) must not wedge or half-apply them.
    /// It is never silent, though: every failure is logged to
    /// stderr and the audit log with the index identity, because an
    /// unregistered index means its uniqueness/lookup guarantees
    /// are not being enforced until a later sync succeeds.
    pub(crate) fn sync_indexes(&self) {
        let mut failures: Vec<String> = Vec::new();
        {
            let meta = self.meta.lock().unwrap();
            for idx in &meta.catalog.indexes {
                // Partial/expression indexes are enforced in the SQL layer;
                // registering them as plain indexes would wrongly reject
                // rows outside the predicate / with distinct expressions.
                if idx.predicate_sql.is_some() || idx.expression_sql.is_some() {
                    continue;
                }
                if let Err(e) = self.engine.try_register_index(EngineIndex {
                    id: idx.id,
                    name: idx.name.clone(),
                    table_id: idx.table_id,
                    fields: idx.field_ids.clone(),
                    unique: idx.unique,
                }) {
                    failures.push(format!(
                        "index {} (id {}, table_id {}, unique={}) failed to register: {}",
                        idx.name, idx.id, idx.table_id, idx.unique, e.message
                    ));
                }
            }
        }
        for failure in &failures {
            eprintln!("vazi: WARNING: sync_indexes: {failure}");
            self.audit("schema", "vazi-sql", "sync_indexes", "failure", failure);
        }
    }

    /// VACUUM: reclaim dead MVCC versions + dropped-table chains, then
    /// compact storage so the data file shrinks and pages are reused.
    pub fn vacuum(&self) -> Result<vazi_txn::VacuumReport> {
        let mut keep: HashSet<u64> = {
            let meta = self.meta.lock().unwrap();
            meta.catalog.tables.iter().map(|t| t.id).collect()
        };
        keep.extend(self.temp_table_ids.lock().unwrap().iter().copied());
        self.engine.vacuum(Some(&keep))
    }

    /// Acquire a FOR UPDATE (exclusive) / FOR SHARE (shared) row lock
    /// for `txn`. Returns Ok(false) only for SKIP LOCKED contention;
    /// otherwise contention is an immediate LockConflict error.
    pub(crate) fn acquire_row_lock(
        &self,
        txn: TxnId,
        table_id: u64,
        row_id: u64,
        mode: parser::LockMode,
        skip_locked: bool,
    ) -> Result<bool> {
        // Co-holders of a shared lock block exclusive acquisition even
        // after the first holder released.
        {
            let holders = self.row_lock_holders.lock().unwrap();
            if let Some(txns) = holders.get(&(table_id, row_id)) {
                if mode == parser::LockMode::Update && txns.iter().any(|t| *t != txn) {
                    return if skip_locked {
                        Ok(false)
                    } else {
                        Err(VaziError::new(
                            ErrorCode::LockConflict,
                            "could not obtain lock on row (locked by another transaction; NOWAIT policy)",
                        ))
                    };
                }
                if mode == parser::LockMode::Share && txns.contains(&txn) {
                    return Ok(true);
                }
            }
        }
        let mut locks = self.row_locks.lock().unwrap();
        match locks.get(&(table_id, row_id)) {
            None => {
                locks.insert((table_id, row_id), (txn, mode));
                Ok(true)
            }
            Some((owner, _)) if *owner == txn => {
                // Upgrade share -> update within the same txn.
                if mode == parser::LockMode::Update {
                    locks.insert((table_id, row_id), (txn, mode));
                }
                Ok(true)
            }
            Some((_, held)) => {
                if mode == parser::LockMode::Share && *held == parser::LockMode::Share {
                    // Shared locks coexist; record this txn too via a
                    // second entry keyed by (table,row) is not possible,
                    // so track co-holders in the same map under a
                    // synthetic row key is wrong. Instead: keep a
                    // Vec-like encoding — see row_lock_holders.
                    drop(locks);
                    return self.acquire_shared_lock(txn, table_id, row_id);
                }
                if skip_locked {
                    Ok(false)
                } else {
                    Err(VaziError::new(
                        ErrorCode::LockConflict,
                        "could not obtain lock on row (locked by another transaction; NOWAIT policy)",
                    ))
                }
            }
        }
    }

    fn acquire_shared_lock(&self, txn: TxnId, table_id: u64, row_id: u64) -> Result<bool> {
        let mut holders = self.row_lock_holders.lock().unwrap();
        let entry = holders.entry((table_id, row_id)).or_default();
        if !entry.contains(&txn) {
            entry.push(txn);
        }
        Ok(true)
    }

    /// Check that `txn` may write a row: another transaction's FOR
    /// UPDATE lock blocks writes; FOR SHARE blocks writes too (that is
    /// its purpose), except the holder's own writes.
    pub(crate) fn check_row_write_lock(
        &self,
        txn: TxnId,
        table_id: u64,
        row_id: u64,
        table_name: &str,
    ) -> Result<()> {
        {
            let locks = self.row_locks.lock().unwrap();
            if let Some((owner, _)) = locks.get(&(table_id, row_id)) {
                if *owner != txn {
                    return Err(VaziError::new(
                        ErrorCode::LockConflict,
                        format!(
                            "row in {table_name} is locked by another transaction (FOR UPDATE/SHARE); retry after it commits"
                        ),
                    ));
                }
            }
        }
        let holders = self.row_lock_holders.lock().unwrap();
        if let Some(txns) = holders.get(&(table_id, row_id)) {
            if txns.iter().any(|t| *t != txn) {
                return Err(VaziError::new(
                    ErrorCode::LockConflict,
                    format!(
                        "row in {table_name} is locked by another transaction (FOR SHARE); retry after it commits"
                    ),
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn release_txn_locks(&self, txn: TxnId) {
        self.row_locks
            .lock()
            .unwrap()
            .retain(|_, (owner, _)| *owner != txn);
        let mut holders = self.row_lock_holders.lock().unwrap();
        for txns in holders.values_mut() {
            txns.retain(|t| *t != txn);
        }
        holders.retain(|_, txns| !txns.is_empty());
    }

    fn alloc_index_id(&self) -> u64 {
        let mut meta = self.meta.lock().unwrap();
        let id = meta.catalog.next_index_id;
        meta.catalog.next_index_id += 1;
        id
    }

    fn release_temp_table_id(&self, table_id: u64) {
        self.temp_table_ids.lock().unwrap().remove(&table_id);
    }

    /// Mutate the catalog atomically: apply to a clone, commit a schema
    /// revision for the change, persist catalog+schema as one blob in
    /// storage/WAL, then swap in and resync engine indexes.
    fn mutate_catalog_msg<T, F>(&self, message: &str, f: F) -> Result<T>
    where
        F: FnOnce(&mut Catalog) -> Result<T>,
    {
        let mut guard = self.meta.lock().unwrap();
        let backup = guard.clone();
        let old_index_ids: Vec<u64> = guard.catalog.indexes.iter().map(|i| i.id).collect();
        let mut next_catalog = guard.catalog.clone();
        let out = match f(&mut next_catalog) {
            Ok(out) => out,
            Err(e) => {
                *guard = backup;
                return Err(e);
            }
        };
        let mut next_schema = guard.schema.clone();
        if let Err(e) =
            next_schema.commit_catalog(&next_catalog, message, vazi_schema::now_micros())
        {
            *guard = backup;
            return Err(e);
        }
        guard.catalog = next_catalog;
        guard.schema = next_schema;
        if let Err(e) = self.persist_meta(&guard) {
            *guard = backup;
            return Err(e);
        }
        let current: Vec<u64> = guard.catalog.indexes.iter().map(|i| i.id).collect();
        drop(guard);
        self.bump_catalog_version();
        for id in old_index_ids {
            if !current.contains(&id) {
                self.engine.unregister_index(id);
            }
        }
        self.sync_indexes();
        Ok(out)
    }
}

struct InsertArgs<'a> {
    table: &'a str,
    columns: Option<Vec<String>>,
    rows: Vec<Vec<Expr>>,
    select: Option<Box<SelectStmt>>,
    returning: Option<Vec<parser::Projection>>,
    on_conflict: Option<parser::OnConflict>,
}

pub(crate) struct TempTable {
    table: TableDef,
    indexes: Vec<vazi_catalog::IndexDef>,
    on_commit_drop: bool,
}

/// One plan-cache entry: parsed statements plus the binding
/// context they were resolved against. `bound_tables` records the
/// (name, table_id) pairs resolved at fill time, so a dropped and
/// recreated table can never silently reuse an old binding (the
/// catalog-version check already forces re-binding; this is the
/// observable record of what was bound).
pub(crate) struct CachedPlan {
    catalog_version: u64,
    pinned_revision: Option<vazi_core::RevisionId>,
    temp_fingerprint: u64,
    #[allow(dead_code)]
    bound_tables: Vec<(String, u64)>,
    statements: Vec<Statement>,
}

pub struct Session {
    db: Arc<VaziDb>,
    txn: Option<TxnId>,
    default_isolation: Isolation,
    doomed: bool,
    txn_statements: usize,
    /// Phase 6: schema revision this session is pinned to.
    pinned_revision: Option<vazi_core::RevisionId>,
    /// Phase 9: row changes captured in the open transaction, flushed
    /// to the durable change log on commit, discarded on rollback.
    pending_changes: Vec<changes::PendingChange>,
    lease_id: Option<u64>,
    lease_ttl_millis: u64,
    client_name: String,
    client_version: String,
    /// Phase B authenticated identity for grant enforcement:
    /// (username, is_admin). None = embedded/local (unrestricted).
    identity: Option<(String, bool)>,
    /// Phase C DDL-transaction snapshot (catalog, schema, pinned
    /// revision) taken at the first DDL statement of an explicit
    /// transaction; restored on rollback/disconnect.
    ddl_snapshot: Option<(
        Catalog,
        vazi_schema::SchemaStore,
        Option<vazi_core::RevisionId>,
    )>,
    /// Nesting depth of autocommit DDL on this session (triggers /
    /// procedures re-entering `execute_statement`); only the
    /// outermost statement claims the autocommit-DDL slot.
    autocommit_ddl_depth: usize,
    /// Phase C trigger recursion depth (hard cap, see fire_triggers).
    trigger_depth: usize,
    savepoints: Vec<(String, phase_f::SavepointState)>,
    prepared: HashMap<String, (Statement, Vec<vazi_catalog::SqlType>)>,
    /// Session TEMP tables: shadow permanent tables of the same name,
    /// dropped on disconnect (and at commit when ON COMMIT DROP).
    temp_tables: Vec<TempTable>,
    cursors: HashMap<String, phase_f::CursorState>,
    config: HashMap<String, String>,
    /// Bounded parsed+bound plan cache: SQL text -> entry keyed by
    /// catalog version + pinned schema revision + temp-table
    /// fingerprint. Any DDL bumps the catalog version, so a stale
    /// entry is detected, counted as an invalidation, and re-parsed
    /// and re-bound instead of being executed. Cleared wholesale at
    /// capacity; observable via SHOW plan_cache.
    plan_cache: HashMap<String, CachedPlan>,
    plan_cache_hits: u64,
    plan_cache_misses: u64,
    plan_cache_invalidations: u64,
    statement_timeout_ms: u64,
    cancel_flag: Arc<AtomicBool>,
    slow_query_ms: u64,
}

impl Drop for Session {
    fn drop(&mut self) {
        if let Some(txn) = self.txn.take() {
            self.db.release_txn_locks(txn);
            let _ = self.db.engine.rollback(txn);
        }
        self.drop_all_temp_tables();
        if let Some(lease_id) = self.lease_id.take() {
            // Advisory locks are session-scoped: dropping the
            // session without disconnect() must not leak them.
            self.db.release_advisory_locks(lease_id);
            self.db.release_lease(lease_id);
        }
    }
}

impl Session {
    /// Set the authenticated identity used for table/column grant
    /// enforcement (server paths). Admins bypass grants.
    pub fn set_identity(&mut self, username: &str, is_admin: bool) {
        self.identity = Some((username.to_string(), is_admin));
    }
    pub fn identity(&self) -> Option<(&str, bool)> {
        self.identity.as_ref().map(|(u, a)| (u.as_str(), *a))
    }
    pub fn set_default_isolation(&mut self, isolation: Isolation) {
        self.default_isolation = isolation;
    }
    pub fn set_statement_timeout_ms(&mut self, ms: u64) {
        self.statement_timeout_ms = ms;
    }
    pub fn statement_timeout_ms(&self) -> u64 {
        self.statement_timeout_ms
    }
    pub fn cancel_handle(&self) -> Arc<AtomicBool> {
        self.cancel_flag.clone()
    }
    pub fn cancel_current_statement(&self) {
        self.cancel_flag.store(true, Ordering::SeqCst);
    }
    pub fn set_slow_query_ms(&mut self, ms: u64) {
        self.slow_query_ms = ms;
    }
    /// Parallel query execution config for this session (see
    /// `crate::parallel`): session `SET parallel_workers` /
    /// `SET parallel_min_rows` values override the
    /// `VAZI_PARALLEL_WORKERS` / `VAZI_PARALLEL_MIN_ROWS`
    /// environment variables and the defaults.
    pub fn parallel_config(&self) -> ParallelConfig {
        ParallelConfig::from_session_config(&self.config)
    }
    /// Set worker count for parallel scans/aggregations on this
    /// session. 0 or 1 disables parallel execution (serial).
    pub fn set_parallel_workers(&mut self, workers: usize) {
        self.config
            .insert("parallel_workers".to_string(), workers.to_string());
    }
    /// Minimum scanned rows before parallel execution is considered
    /// on this session; smaller queries always run serially.
    pub fn set_parallel_min_rows(&mut self, min_rows: usize) {
        self.config
            .insert("parallel_min_rows".to_string(), min_rows.to_string());
    }
    pub fn in_transaction(&self) -> bool {
        self.txn.is_some()
    }

    /// Prepare the open transaction under global id `gid`
    /// (two-phase commit participant vote). On Ok the transaction
    /// is detached from this session and durable: it survives
    /// disconnect/crash/restart with its locks held, and only
    /// `VaziDb::commit_prepared` / `abort_prepared` resolve it.
    /// On validation failure the transaction is aborted (vote
    /// no) and this session has no open transaction.
    pub fn prepare_transaction(&mut self, gid: &str) -> Result<()> {
        vazi_txn::validate_gid(gid)?;
        let txn = self
            .txn
            .ok_or_else(|| VaziError::invalid("PREPARE TRANSACTION with no open transaction"))?;
        if self.doomed {
            self.txn = None;
            self.doomed = false;
            self.pending_changes.clear();
            let _ = self.db.engine.rollback(txn);
            self.db.release_txn_locks(txn);
            self.rollback_ddl_snapshot();
            return Err(VaziError::new(
                ErrorCode::SerializationFailure,
                "current transaction is aborted; it cannot prepare (vote no)",
            ));
        }
        if self.ddl_snapshot.is_some() {
            return Err(VaziError::new(
                ErrorCode::NotImplemented,
                "a transaction containing DDL cannot prepare for two-phase \
                 commit; run DDL outside the cross-shard transaction",
            ));
        }
        if !self.temp_tables.is_empty() {
            return Err(VaziError::new(
                ErrorCode::NotImplemented,
                "a transaction using TEMP tables cannot prepare for \
                 two-phase commit (temp tables are session-local)",
            ));
        }
        // Sidecar first (orphan-safe), then engine prepare.
        let sidecar = PreparedSidecar {
            revision: self.pinned_revision.map(|r| r.0),
            pending: self.pending_changes.clone(),
            row_locks: self
                .db
                .row_locks
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, (owner, _))| *owner == txn)
                .map(|((t, r), (_, mode))| (*t, *r, *mode))
                .collect(),
            shared_holders: self
                .db
                .row_lock_holders
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, txns)| txns.contains(&txn))
                .map(|(key, _)| *key)
                .collect(),
        };
        self.db
            .engine
            .save_blob(&prepared_sql_key(gid), &encode_sidecar(&sidecar))?;
        match self.db.engine.prepare(txn, gid) {
            Ok(()) => {
                self.txn = None;
                self.pending_changes.clear();
                self.savepoints.clear();
                self.cursors.clear();
                Ok(())
            }
            Err(e) => {
                // Vote no: engine aborted the transaction.
                self.txn = None;
                self.pending_changes.clear();
                self.savepoints.clear();
                self.db.release_txn_locks(txn);
                let _ = self.db.engine.delete_blob(&prepared_sql_key(gid));
                Err(e)
            }
        }
    }
    /// Schema revision this session is pinned to (Phase 6).
    pub fn schema_revision(&self) -> Option<vazi_core::RevisionId> {
        self.pinned_revision
    }
    pub fn client_name(&self) -> &str {
        &self.client_name
    }
    pub fn client_version(&self) -> &str {
        &self.client_version
    }
    pub fn lease_id(&self) -> Option<u64> {
        self.lease_id
    }

    /// Renew the session lease. Errors if it already expired (the client
    /// must reconnect and re-pin).
    pub fn heartbeat(&mut self) -> Result<()> {
        self.touch_lease(true)
    }

    fn touch_lease(&mut self, explicit: bool) -> Result<()> {
        let Some(lease_id) = self.lease_id else {
            return Err(VaziError::new(
                ErrorCode::SessionLease,
                "session is disconnected; reconnect to continue",
            ));
        };
        let now = vazi_schema::now_micros();
        let mut registry = self.db.leases.lock().unwrap();
        match registry.leases.get_mut(&lease_id) {
            Some(lease) if lease.expires_at_micros > now => {
                lease.last_heartbeat_micros = now;
                lease.expires_at_micros = now + (self.lease_ttl_millis as i64) * 1000;
                let pin_changed = lease.revision != self.pinned_revision;
                if pin_changed {
                    lease.revision = self.pinned_revision;
                }
                let new_expiry = lease.expires_at_micros;
                let persisted = registry
                    .persisted_expiry
                    .get(&lease_id)
                    .copied()
                    .unwrap_or(0);
                // Activity renewals happen per statement; re-persisting
                // (fsync) on every one would tax the hot path. Persist
                // on explicit heartbeat, pin change, or when expiry has
                // advanced at least 5s beyond the persisted value — so
                // after a crash the guard can end at most ~5s before
                // the true expiry, never silently vanish.
                if (explicit || pin_changed || new_expiry - persisted >= 5_000_000)
                    && persist_leases_to(&self.db.data_dir, &registry).is_ok()
                {
                    registry.persisted_expiry.insert(lease_id, new_expiry);
                }
                Ok(())
            }
            _ => {
                registry.leases.remove(&lease_id);
                registry.persisted_expiry.remove(&lease_id);
                let _ = persist_leases_to(&self.db.data_dir, &registry);
                drop(registry);
                // An expired lease ends the session: its advisory
                // locks must not leak under the dead lease id.
                self.db.release_advisory_locks(lease_id);
                self.lease_id = None;
                Err(VaziError::new(
                    ErrorCode::SessionLease,
                    format!(
                        "session lease expired{}; reconnect and re-pin a schema revision",
                        if explicit { " before heartbeat" } else { "" }
                    ),
                ))
            }
        }
    }

    /// Catalog as this session sees it: TEMP tables shadow permanent
    /// tables/views of the same name.
    fn session_catalog(&self) -> Catalog {
        // DDL isolation: a non-owner session reads the committed
        // pre-transaction catalog while a DDL transaction is open;
        // the owner (ddl_snapshot held) reads the live catalog.
        let mut catalog = if self.ddl_snapshot.is_none() {
            // Atomic committed pair: the catalog/schema a non-owner
            // sees can never straddle a DDL transaction opening.
            let (committed_catalog, committed_schema) = self.db.committed_catalog_and_schema();
            match self.pinned_revision {
                Some(rev) if Some(rev) != committed_schema.active_id() => {
                    match committed_schema.revision(rev) {
                        Ok(snapshot) => {
                            let mut catalog =
                                vazi_schema::catalog_from_revision(snapshot, &committed_catalog);
                            preserve_advanced(&committed_catalog, &mut catalog);
                            catalog
                        }
                        Err(_) => committed_catalog,
                    }
                }
                _ => committed_catalog,
            }
        } else {
            self.db.effective_catalog(self.pinned_revision)
        };
        if !self.temp_tables.is_empty() {
            let mut tables: Vec<TableDef> =
                self.temp_tables.iter().map(|t| t.table.clone()).collect();
            tables.extend(catalog.tables);
            catalog.tables = tables;
            let mut indexes: Vec<vazi_catalog::IndexDef> = self
                .temp_tables
                .iter()
                .flat_map(|t| t.indexes.clone())
                .collect();
            indexes.extend(catalog.indexes);
            catalog.indexes = indexes;
        }
        catalog
    }

    fn temp_table(&self, name: &str) -> Option<&TempTable> {
        self.temp_tables
            .iter()
            .find(|t| t.table.name.eq_ignore_ascii_case(name))
    }

    fn drop_temp_table_at(&mut self, pos: usize) {
        let temp = self.temp_tables.remove(pos);
        for idx in &temp.indexes {
            self.db.engine.unregister_index(idx.id);
        }
        // Remove rows in a short autocommit txn when no txn is open;
        // inside a txn the delete participates in it. Best-effort on
        // disconnect paths: the table id is retired either way and
        // VACUUM reclaims the chains once unregistered.
        let (txn, autocommit) = match self.txn {
            Some(t) => (t, false),
            None => (self.db.engine.begin(Isolation::ReadCommitted), true),
        };
        if let Ok(rows) = self.db.engine.scan(txn, temp.table.id) {
            for (row_id, _) in rows {
                let _ = self.db.engine.delete(txn, temp.table.id, row_id);
            }
        }
        if autocommit {
            let _ = self.db.engine.commit(txn);
        }
        {
            let mut meta = self.db.meta.lock().unwrap();
            let before = meta.catalog.sequences.len();
            meta.catalog
                .sequences
                .retain(|s| s.owned_by.map(|(t, _)| t != temp.table.id).unwrap_or(true));
            if meta.catalog.sequences.len() != before {
                let _ = self.db.persist_meta(&meta);
            }
        }
        self.db.release_temp_table_id(temp.table.id);
    }

    fn drop_all_temp_tables(&mut self) {
        while !self.temp_tables.is_empty() {
            self.drop_temp_table_at(0);
        }
    }

    fn drop_on_commit_temp_tables(&mut self) {
        let mut i = 0;
        while i < self.temp_tables.len() {
            if self.temp_tables[i].on_commit_drop {
                self.drop_temp_table_at(i);
            } else {
                i += 1;
            }
        }
    }

    /// Disconnect: roll back any open transaction and release the lease
    /// (so the pinned revision can retire).
    pub fn disconnect(&mut self) {
        self.savepoints.clear();
        self.cursors.clear();
        self.prepared.clear();
        if let Some(owner) = self.lease_id {
            self.db.release_advisory_locks(owner);
        }
        self.pending_changes.clear();
        if let Some(txn) = self.txn.take() {
            self.db.release_txn_locks(txn);
            let _ = self.db.engine.rollback(txn);
        }
        self.drop_all_temp_tables();
        self.rollback_ddl_snapshot();
        self.doomed = false;
        if let Some(lease_id) = self.lease_id.take() {
            self.db.release_lease(lease_id);
        }
    }

    /// Phase C: claim the single DDL-transaction slot and snapshot
    /// catalog+schema before the first DDL statement of an explicit
    /// transaction. Errors if another session holds it.
    fn begin_ddl_txn(&mut self) -> Result<()> {
        if self.ddl_snapshot.is_some() {
            return Ok(());
        }
        if self.autocommit_ddl_depth > 0 {
            return Err(VaziError::new(
                ErrorCode::SchemaConflict,
                "cannot open a DDL transaction inside an autocommit DDL statement",
            ));
        }
        let me = self.lease_id.unwrap_or(0);
        // Claim + snapshot + publish atomically under meta -> ddl_txn
        // (global lock order): no reader can observe the slot taken
        // without the committed snapshot, or vice versa. Any
        // existing owner is another session (this session holds no
        // snapshot yet), even if lease ids collide at 0.
        let meta = self.db.meta.lock().unwrap();
        let mut state = self.db.ddl_txn.lock().unwrap();
        if state.owner.is_some() {
            return Err(VaziError::new(
                ErrorCode::SchemaConflict,
                "another session holds an open DDL transaction; retry after it commits or rolls back",
            ));
        }
        if state.autocommit_owner.is_some() {
            return Err(VaziError::new(
                ErrorCode::SchemaConflict,
                "an autocommit DDL statement is executing; retry after it finishes",
            ));
        }
        state.owner = Some(me);
        state.committed = Some((meta.catalog.clone(), meta.schema.clone()));
        self.ddl_snapshot = Some((
            meta.catalog.clone(),
            meta.schema.clone(),
            self.pinned_revision,
        ));
        Ok(())
    }

    /// Phase C: COMMIT path for a DDL transaction — persist the current
    /// meta (deferred writes) and release the slot. Called before the
    /// data transaction commits (see module docs for the crash window).
    fn commit_ddl_txn(&mut self) -> Result<()> {
        if self.ddl_snapshot.is_none() {
            return Ok(());
        }
        let me = self.lease_id.unwrap_or(0);
        {
            // Persist, then release owner+snapshot atomically under
            // meta -> ddl_txn: a successor can only claim the slot
            // after both are cleared, so this clear can never wipe
            // a successor's snapshot. On persist failure the state
            // stays intact so the caller can roll back.
            let meta = self.db.meta.lock().unwrap();
            self.db.persist_meta_now(&meta)?;
            let mut state = self.db.ddl_txn.lock().unwrap();
            if state.owner == Some(me) {
                state.owner = None;
                state.committed = None;
            }
        }
        self.ddl_snapshot = None;
        // Other sessions may have cached plans against the
        // committed snapshot; force re-binding against the newly
        // committed catalog.
        self.db.bump_catalog_version();
        Ok(())
    }

    /// Phase C: ROLLBACK/disconnect path — restore the catalog+schema
    /// snapshot, persist it, resync engine indexes, restore the pin.
    fn rollback_ddl_snapshot(&mut self) {
        let Some((catalog, schema, pinned)) = self.ddl_snapshot.take() else {
            return;
        };
        let me = self.lease_id.unwrap_or(0);
        let (old_index_ids, persist_error) = {
            // Restore + persist + release owner/snapshot atomically
            // under meta -> ddl_txn, so no successor snapshot can be
            // wiped and no reader sees a half-restored catalog.
            let mut meta = self.db.meta.lock().unwrap();
            let old: Vec<u64> = meta.catalog.indexes.iter().map(|i| i.id).collect();
            meta.catalog = catalog;
            meta.schema = schema;
            let persist_error = self.db.persist_meta_now(&meta).err();
            let mut state = self.db.ddl_txn.lock().unwrap();
            if state.owner == Some(me) {
                state.owner = None;
                state.committed = None;
            }
            (old, persist_error)
        };
        if let Some(e) = persist_error {
            // In-memory state is already restored; surface via audit
            // (rollback paths here cannot return errors).
            self.db
                .audit("schema", "ddl-rollback", "persist", "failure", &e.message);
            self.pinned_revision = pinned;
            return;
        }
        let current: Vec<u64> = self
            .db
            .meta
            .lock()
            .unwrap()
            .catalog
            .indexes
            .iter()
            .map(|i| i.id)
            .collect();
        for id in old_index_ids {
            if !current.contains(&id) {
                self.db.engine.unregister_index(id);
            }
        }
        self.db.sync_indexes();
        self.db.bump_catalog_version();
        self.pinned_revision = pinned;
        let _ = self.touch_lease(false);
    }

    /// If the database had no revisions at connect time, pin to the
    /// active head on first use.
    fn ensure_pin(&mut self) {
        if self.pinned_revision.is_none() {
            self.pinned_revision = if self.ddl_snapshot.is_none() {
                self.db.committed_active_revision_id()
            } else {
                self.db.active_revision_id()
            };
        }
    }

    /// Execute one or more `;`-separated statements; returns the last result.
    pub fn execute(&mut self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        let started = Instant::now();
        self.cancel_flag.store(false, Ordering::SeqCst);
        phase_f::set_execution_guard(self.statement_timeout_ms, Some(self.cancel_flag.clone()));
        phase_f::set_db_context(&self.db, self.lease_id.unwrap_or(0));
        let result = self.execute_inner(sql, params).and_then(|r| {
            // Memory/result limit (SET max_result_rows): refuse oversized
            // results instead of materialising unbounded rows to clients.
            if let Some(limit) = self
                .config
                .get("max_result_rows")
                .and_then(|v| v.parse::<usize>().ok())
                .filter(|n| *n > 0)
            {
                if r.rows.len() > limit {
                    return Err(VaziError::invalid(format!(
                        "result exceeds max_result_rows ({limit}); add LIMIT or raise the setting"
                    )));
                }
            }
            Ok(r)
        });
        phase_f::clear_db_context();
        phase_f::clear_execution_guard();
        let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
        if self.slow_query_ms > 0 && elapsed_ms >= self.slow_query_ms as f64 {
            self.db.record_slow_query(sql, elapsed_ms, result.is_ok());
        }
        result
    }

    /// Fingerprint of this session's temp tables (names, ids, column
    /// counts): temp DDL is session-local and does not bump the
    /// catalog version, so the plan cache keys on this too.
    fn temp_fingerprint(&self) -> u64 {
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        let mut mix = |bytes: &[u8]| {
            for b in bytes {
                hash ^= *b as u64;
                hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
            }
        };
        for temp in &self.temp_tables {
            mix(temp.table.name.as_bytes());
            mix(&temp.table.id.to_le_bytes());
            mix(&(temp.table.columns.len() as u64).to_le_bytes());
            mix(&(temp.indexes.len() as u64).to_le_bytes());
        }
        hash
    }

    /// Resolve the tables a statement set references against the
    /// current catalog (the "bound" half of the plan cache entry).
    /// Unresolvable names are recorded with id 0; execution produces
    /// the real error, exactly as without the cache.
    fn bind_tables(&self, statements: &[Statement]) -> Vec<(String, u64)> {
        let mut names: Vec<String> = Vec::new();
        for stmt in statements {
            match stmt {
                Statement::Select(select) => {
                    if !select.from.name.is_empty() {
                        names.push(select.from.name.clone());
                    }
                    for join in &select.joins {
                        names.push(join.table.name.clone());
                    }
                }
                Statement::Insert { table, .. }
                | Statement::Update { table, .. }
                | Statement::Delete { table, .. } => names.push(table.clone()),
                _ => {}
            }
        }
        if names.is_empty() {
            return Vec::new();
        }
        let catalog = self.session_catalog();
        names
            .into_iter()
            .map(|name| {
                let id = catalog.table(&name).map(|t| t.id).unwrap_or(0);
                (name, id)
            })
            .collect()
    }

    fn execute_inner(&mut self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        let catalog_version = self.db.catalog_version();
        let temp_fingerprint = self.temp_fingerprint();
        let statements = match self.plan_cache.get(sql) {
            Some(cached)
                if cached.catalog_version == catalog_version
                    && cached.pinned_revision == self.pinned_revision
                    && cached.temp_fingerprint == temp_fingerprint =>
            {
                self.plan_cache_hits += 1;
                cached.statements.clone()
            }
            stale => {
                if stale.is_some() {
                    // Same SQL, older catalog/revision/temp shape:
                    // DDL happened since this plan was bound.
                    self.plan_cache_invalidations += 1;
                }
                self.plan_cache_misses += 1;
                let parsed = parse_all(sql)?;
                if self.plan_cache.len() >= 128 {
                    self.plan_cache.clear();
                }
                let bound_tables = self.bind_tables(&parsed);
                self.plan_cache.insert(
                    sql.to_string(),
                    CachedPlan {
                        catalog_version,
                        pinned_revision: self.pinned_revision,
                        temp_fingerprint,
                        bound_tables,
                        statements: parsed.clone(),
                    },
                );
                parsed
            }
        };
        // Phase D workload capture (SELECTs only, off by default).
        if statements.len() == 1 && matches!(statements[0], Statement::Select(_)) {
            self.db.record_workload(sql);
        }
        let mut last = QueryResult::default();
        for stmt in statements {
            let stmt_for_hooks = stmt.clone();
            match self.execute_statement(stmt, params) {
                Ok(result) => {
                    last = result;
                    // Adaptive indexing observation / tier access
                    // recording (never fails the statement).
                    self.after_statement_hooks(&stmt_for_hooks);
                }
                // Phase D: append a bilingual fix hint (original message
                // and code preserved as a prefix).
                Err(e) => {
                    return Err(phase_d::enrich_error(&self.db, self.pinned_revision, e));
                }
            }
        }
        Ok(last)
    }

    fn ensure_txn(&mut self) -> (TxnId, bool) {
        match self.txn {
            Some(t) => (t, false),
            None => {
                let t = self.db.engine.begin(self.default_isolation);
                self.txn = Some(t);
                self.txn_statements = 0;
                (t, true)
            }
        }
    }

    /// Run `f` inside the session transaction (autocommit if none open).
    fn with_txn<T, F>(&mut self, f: F) -> Result<T>
    where
        F: FnOnce(&mut Session, TxnId, &Catalog) -> Result<T>,
    {
        if self.doomed {
            return Err(VaziError::new(
                ErrorCode::SerializationFailure,
                "current transaction is aborted; commands ignored until end of transaction block",
            ));
        }
        let (txn, autocommit) = self.ensure_txn();
        let catalog = self.session_catalog();
        query::set_current_user(self.identity.as_ref().map(|(u, _)| u.clone()));
        advanced::set_execution_context(
            self.identity.clone(),
            &catalog,
            self.config
                .get("search_path")
                .map(|v| advanced::parse_search_path(v))
                .unwrap_or_else(|| vec!["public".to_string()]),
        );
        query::set_strict_group_by(matches!(
            self.config
                .get("strict_group_by")
                .map(|v| v.to_ascii_lowercase())
                .as_deref(),
            Some("on") | Some("true") | Some("1") | Some("yes")
        ));
        let result = self
            .db
            .engine
            .begin_statement(txn)
            .and_then(|_| f(self, txn, &catalog));
        self.txn_statements += 1;
        match result {
            Ok(out) => {
                if autocommit {
                    self.txn = None;
                    let commit = self.db.engine.commit(txn);
                    self.db.release_txn_locks(txn);
                    commit?;
                    self.flush_pending_changes();
                    self.drop_on_commit_temp_tables();
                }
                Ok(out)
            }
            Err(e) => {
                if autocommit {
                    self.txn = None;
                    // The whole autocommit transaction rolled back, so
                    // the session is not left in aborted state (this
                    // matters for CALL, whose body statements run
                    // inside the caller's autocommit transaction).
                    self.doomed = false;
                    self.pending_changes.clear();
                    let _ = self.db.engine.rollback(txn);
                    self.db.release_txn_locks(txn);
                } else {
                    self.doomed = true;
                }
                Err(e)
            }
        }
    }

    pub fn execute_statement(&mut self, stmt: Statement, params: &[Value]) -> Result<QueryResult> {
        // Phase 6: activity renews the lease; an expired lease must
        // reconnect rather than silently continuing on a stale pin.
        self.touch_lease(false)?;
        self.ensure_pin();
        let mut stmt = stmt;
        if let Some(path) = self.config.get("search_path") {
            let path = advanced::parse_search_path(path);
            let catalog = self.session_catalog();
            advanced::apply_search_path(&catalog, &mut stmt, &path);
        }
        // TEMP table DDL is session-local: no schema revision, no pin
        // requirement, no DDL-transaction slot.
        let is_temp_ddl = match &stmt {
            Statement::CreateTable { temp, .. } => *temp,
            Statement::CreateTableAs { temp, .. } => *temp,
            Statement::DropTable { name, .. } => self.temp_table(name).is_some(),
            Statement::AlterTable { name, .. } => self.temp_table(name).is_some(),
            Statement::CreateIndex { table, .. } => self.temp_table(table).is_some(),
            _ => false,
        };
        let is_ddl = !is_temp_ddl
            && matches!(
                stmt,
                Statement::CreateTable { .. }
                    | Statement::CreateTableAs { .. }
                    | Statement::CreatePartition { .. }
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
                    | Statement::Analyze(_)
                    | Statement::CreateSchema { .. }
                    | Statement::DropSchema { .. }
                    | Statement::CreatePolicy { .. }
                    | Statement::DropPolicy { .. }
                    | Statement::CreateFunction { .. }
                    | Statement::DropFunction { .. }
                    | Statement::CreateProcedure { .. }
                    | Statement::DropProcedure { .. }
            );
        // Phase C transactional DDL: inside an explicit transaction,
        // snapshot + defer persistence. Autocommit DDL claims the
        // autocommit slot atomically (refused while an explicit DDL
        // transaction or another autocommit DDL statement runs) and
        // holds it for the whole statement, so no explicit
        // transaction can open mid-statement and absorb the change
        // under its deferred persistence / rollback snapshot.
        let mut autocommit_guard = None;
        let autocommit_ddl = is_ddl && self.txn.is_none();
        if is_ddl {
            if self.txn.is_some() {
                self.begin_ddl_txn()?;
            } else if self.autocommit_ddl_depth == 0 {
                autocommit_guard = Some(self.db.claim_autocommit_ddl()?);
            }
            if autocommit_ddl {
                self.autocommit_ddl_depth += 1;
            }
        }
        let result = self.execute_statement_checked(stmt, params, is_ddl);
        if autocommit_ddl {
            self.autocommit_ddl_depth -= 1;
        }
        drop(autocommit_guard);
        result
    }

    fn execute_statement_checked(
        &mut self,
        stmt: Statement,
        params: &[Value],
        is_ddl: bool,
    ) -> Result<QueryResult> {
        if is_ddl && self.db.engine.has_prepared() {
            // Schema must not move under an in-doubt prepared
            // transaction (classic 2PC blocking, stated plainly).
            return Err(VaziError::new(
                ErrorCode::SchemaConflict,
                "DDL is blocked while a prepared (two-phase commit)                  transaction is in-doubt on this database; resolve it                  first (commit_prepared / abort_prepared)",
            ));
        }
        if matches!(stmt, Statement::Truncate { .. }) && self.db.engine.has_prepared() {
            return Err(VaziError::new(
                ErrorCode::SchemaConflict,
                "TRUNCATE is blocked while a prepared (two-phase commit)                  transaction is in-doubt on this database",
            ));
        }
        if is_ddl {
            if let Some(reason) = migration::ddl_frozen(&self.db.meta.lock().unwrap().compat) {
                return Err(VaziError::new(ErrorCode::SchemaConflict, reason));
            }
            let head = self.db.active_revision_id();
            // A pin to a revision that no longer exists (its DDL
            // transaction was rolled back by another session) re-pins
            // to the head instead of bricking this session.
            if let Some(pinned) = self.pinned_revision {
                if !self.db.revision_exists(pinned) {
                    self.pinned_revision = head;
                }
            }
            if let (Some(pinned), Some(head)) = (self.pinned_revision, head) {
                if pinned != head {
                    return Err(VaziError::new(
                        ErrorCode::SchemaConflict,
                        format!(
                            "DDL requires a session pinned to the active revision {}; this session is pinned to revision {} (old clients are data-only)",
                            head.0, pinned.0
                        ),
                    ));
                }
            }
        }
        // Phase B grant enforcement (identity sessions only). A
        // statement touching only this session's TEMP tables (and
        // non-table SRFs) needs no grant — but only when nothing
        // inside it can reach permanent data: no subqueries, no
        // table-reading SRFs (graph_traverse/vector_search(_ann),
        // whatever their arguments), no sensitive functions
        // (nextval/setval/advisory locks), in any clause (projections,
        // WHERE, SET, VALUES, RETURNING, ON CONFLICT, SRF arguments,
        // CTAS joins/unions/CTEs, ...). Anything else goes through
        // the grant checker with the session overlay.
        let plain = grants::expr_is_plain;
        let plain_opt = |e: &Option<Expr>| e.as_ref().map(plain).unwrap_or(true);
        let plain_returning = |r: &Option<Vec<parser::Projection>>| {
            r.as_ref()
                .map(|ps| {
                    ps.iter().all(|p| match p {
                        parser::Projection::Star(_) => true,
                        parser::Projection::Expr(e, _) => plain(e),
                    })
                })
                .unwrap_or(true)
        };
        // A table reference is temp-safe when it is one of this
        // session's TEMP tables or a non-table SRF with plain args.
        let ref_temp_safe =
            |r: &parser::TableRef, ctes: &std::collections::HashSet<String>| match &r.func_args {
                Some(args) => {
                    !matches!(
                        r.name.as_str(),
                        "graph_traverse" | "vector_search" | "vector_search_ann"
                    ) && args.iter().all(plain)
                }
                None => {
                    ctes.contains(&r.name.to_ascii_lowercase())
                        || self.temp_table(&r.name).is_some()
                }
            };
        fn select_temp_safe(
            select: &SelectStmt,
            ctes_in: &std::collections::HashSet<String>,
            ref_safe: &dyn Fn(&parser::TableRef, &std::collections::HashSet<String>) -> bool,
            plain: &dyn Fn(&Expr) -> bool,
        ) -> bool {
            let mut ctes = ctes_in.clone();
            for cte in &select.ctes {
                let mut inner = ctes.clone();
                if cte.recursive {
                    inner.insert(cte.name.to_ascii_lowercase());
                }
                if !select_temp_safe(&cte.select, &inner, ref_safe, plain) {
                    return false;
                }
                ctes.insert(cte.name.to_ascii_lowercase());
            }
            if !select
                .unions
                .iter()
                .all(|(_, _, part)| select_temp_safe(part, &ctes, ref_safe, plain))
            {
                return false;
            }
            // FROM-less SELECT (SELECT 1) touches no table.
            let from_safe = select.from.name.is_empty() || ref_safe(&select.from, &ctes);
            from_safe
                && select
                    .joins
                    .iter()
                    .all(|j| ref_safe(&j.table, &ctes) && plain(&j.on))
                && select.projections.iter().all(|p| match p {
                    parser::Projection::Star(_) => true,
                    parser::Projection::Expr(e, _) => plain(e),
                })
                && select.where_.as_ref().map(plain).unwrap_or(true)
                && select.group_by.iter().all(plain)
                && select.having.as_ref().map(plain).unwrap_or(true)
                && select.order_by.iter().all(|(e, _, _)| plain(e))
                && select.limit.as_ref().map(plain).unwrap_or(true)
                && select.offset.as_ref().map(plain).unwrap_or(true)
        }
        let select_safe = |select: &SelectStmt| {
            select_temp_safe(
                select,
                &std::collections::HashSet::new(),
                &ref_temp_safe,
                &plain,
            )
        };
        let column_spec_plain = |c: &ColumnSpec| {
            plain_opt(&c.default)
                && c.check.as_ref().map(|(_, e)| plain(e)).unwrap_or(true)
                && plain_opt(&c.generated)
                && c.references.is_none()
        };
        let temp_owned_stmt = match &stmt {
            Statement::Insert {
                table,
                rows,
                select,
                returning,
                on_conflict,
                ..
            } => {
                self.temp_table(table).is_some()
                    && select.is_none()
                    && rows.iter().flatten().all(plain)
                    && plain_returning(returning)
                    && match on_conflict {
                        None => true,
                        Some(parser::OnConflict::DoNothing { .. }) => true,
                        Some(parser::OnConflict::DoUpdate { sets, where_, .. }) => {
                            sets.iter().all(|(_, e)| plain(e)) && plain_opt(where_)
                        }
                    }
            }
            Statement::Update {
                table,
                sets,
                from,
                where_,
                returning,
                ..
            } => {
                self.temp_table(table).is_some()
                    && from
                        .iter()
                        .all(|t| ref_temp_safe(t, &std::collections::HashSet::new()))
                    && sets.iter().all(|(_, e)| plain(e))
                    && plain_opt(where_)
                    && plain_returning(returning)
            }
            Statement::Delete {
                table,
                using,
                where_,
                returning,
                ..
            } => {
                self.temp_table(table).is_some()
                    && using
                        .iter()
                        .all(|t| ref_temp_safe(t, &std::collections::HashSet::new()))
                    && plain_opt(where_)
                    && plain_returning(returning)
            }
            Statement::Select(select) => {
                // A bare SELECT with no FROM is not temp-owned (the
                // checker still gates sensitive functions in it).
                !select.from.name.is_empty() && select_safe(select)
            }
            Statement::Truncate { tables, .. } => {
                tables.iter().all(|t| self.temp_table(t).is_some())
            }
            Statement::CreateTable {
                temp,
                columns,
                constraints,
                partition_by,
                ..
            } => {
                *temp
                    && partition_by.is_none()
                    && columns.iter().all(column_spec_plain)
                    && constraints.iter().all(|c| match c {
                        parser::TableConstraint::Check { expr, .. } => plain(expr),
                        parser::TableConstraint::ForeignKey { .. } => false,
                        _ => true,
                    })
            }
            Statement::CreateTableAs { temp, select, .. } => *temp && select_safe(select),
            Statement::DropTable { name, .. } => self.temp_table(name).is_some(),
            Statement::AlterTable { name, action } => {
                self.temp_table(name).is_some()
                    && match action {
                        AlterAction::AddColumn(c) => column_spec_plain(c),
                        AlterAction::SetDefault { default, .. } => plain(default),
                        AlterAction::AddConstraint(_) => false,
                        _ => true,
                    }
            }
            Statement::CreateIndex {
                table,
                predicate,
                expression,
                ..
            } => self.temp_table(table).is_some() && plain_opt(predicate) && plain_opt(expression),
            _ => false,
        };
        if !temp_owned_stmt {
            let catalog = self.session_catalog();
            let meta = self.db.meta.lock().unwrap();
            let exempt: std::collections::HashSet<String> = self
                .temp_tables
                .iter()
                .map(|t| t.table.name.to_ascii_lowercase())
                .collect();
            if let Err(e) = grants::check_statement_exempt(
                &meta.grants,
                self.identity(),
                &catalog,
                &stmt,
                &exempt,
            ) {
                drop(meta);
                self.db.audit(
                    "permission",
                    self.identity
                        .as_ref()
                        .map(|(u, _)| u.as_str())
                        .unwrap_or("embedded"),
                    "grant_denied",
                    "failure",
                    &e.message,
                );
                return Err(e);
            }
        }
        let ddl_action = match &stmt {
            Statement::CreateTable { name, .. } => format!("create_table:{name}"),
            Statement::CreateTableAs { name, .. } => format!("create_table_as:{name}"),
            Statement::DropTable { name, .. } => format!("drop_table:{name}"),
            Statement::AlterTable { name, .. } => format!("alter_table:{name}"),
            Statement::CreateIndex { name, .. } => format!("create_index:{name}"),
            Statement::DropIndex { name, .. } => format!("drop_index:{name}"),
            Statement::CreateView { name, .. } => format!("create_view:{name}"),
            Statement::DropView { name, .. } => format!("drop_view:{name}"),
            Statement::CreateTrigger { name, .. } => format!("create_trigger:{name}"),
            Statement::DropTrigger { name, .. } => format!("drop_trigger:{name}"),
            Statement::CreateSequence { name, .. } => format!("create_sequence:{name}"),
            Statement::DropSequence { name, .. } => format!("drop_sequence:{name}"),
            Statement::AlterSequence { name, .. } => format!("alter_sequence:{name}"),
            Statement::Analyze(table) => {
                format!("analyze:{}", table.as_deref().unwrap_or("*"))
            }
            Statement::CreateSchema { name, .. } => format!("create_schema:{name}"),
            Statement::DropSchema { name, .. } => format!("drop_schema:{name}"),
            Statement::CreatePolicy { name, table, .. } => {
                format!("create_policy:{name} on {table}")
            }
            Statement::DropPolicy { name, table, .. } => {
                format!("drop_policy:{name} on {table}")
            }
            Statement::CreateFunction { name, .. } => format!("create_function:{name}"),
            Statement::DropFunction { name, .. } => format!("drop_function:{name}"),
            Statement::CreateProcedure { name, .. } => format!("create_procedure:{name}"),
            Statement::DropProcedure { name, .. } => format!("drop_procedure:{name}"),
            _ => String::new(),
        };
        let result = self.execute_statement_inner(stmt, params);
        if is_ddl {
            // Audit schema changes (action + outcome only, never SQL text
            // or literals, so no secrets can leak into the log).
            self.db.audit(
                "schema",
                &self.client_name.clone(),
                &ddl_action,
                if result.is_ok() { "success" } else { "failure" },
                &format!(
                    "revision={}",
                    self.db
                        .active_revision_id()
                        .map(|r| r.0.to_string())
                        .unwrap_or_else(|| "-".into())
                ),
            );
        }
        if is_ddl && result.is_ok() {
            // Own DDL advances the pin to the new head revision.
            self.pinned_revision = self.db.active_revision_id();
            let _ = self.touch_lease(false);
        }
        result
    }

    fn execute_statement_inner(
        &mut self,
        stmt: Statement,
        params: &[Value],
    ) -> Result<QueryResult> {
        // Install this session's parallel config for the executor
        // (nested statements on the same session reinstall the same
        // values and restore the outer ones).
        let prev = parallel::set_current(self.parallel_config());
        let prev_vec = vectorized::set_current(vectorized::VectorizedConfig::from_session_config(
            &self.config,
        ));
        let prev_ext = optimizer::set_current_extended(Some(self.db.extended_stats_snapshot()));
        let result = self.execute_statement_inner_impl(stmt, params);
        optimizer::restore_current_extended(prev_ext);
        vectorized::restore_current(prev_vec);
        parallel::restore_current(prev);
        result
    }

    fn execute_statement_inner_impl(
        &mut self,
        stmt: Statement,
        params: &[Value],
    ) -> Result<QueryResult> {
        match stmt {
            Statement::Savepoint(name) => self.exec_savepoint(&name),
            Statement::ReleaseSavepoint(name) => self.exec_release_savepoint(&name),
            Statement::RollbackToSavepoint(name) => self.exec_rollback_to_savepoint(&name),
            Statement::Prepare {
                name,
                param_types,
                statement,
            } => {
                self.prepared
                    .insert(name.to_ascii_lowercase(), (*statement, param_types));
                Ok(QueryResult::message("PREPARE"))
            }
            Statement::ExecutePrepared {
                name,
                params: exprs,
            } => {
                let (statement, param_types) = self
                    .prepared
                    .get(&name.to_ascii_lowercase())
                    .cloned()
                    .ok_or_else(|| {
                        VaziError::invalid(format!("prepared statement {name} does not exist"))
                    })?;
                let mut values = Vec::new();
                for expr in &exprs {
                    values.push(eval(expr, None, None, params)?);
                }
                // Declared PREPARE parameter types are enforced, never
                // silently ignored: count must match and each value is
                // coerced to its declared type (NULL stays NULL).
                if !param_types.is_empty() {
                    if values.len() != param_types.len() {
                        return Err(VaziError::invalid(format!(
                            "prepared statement {name} declares {} parameter(s) but {} were supplied",
                            param_types.len(),
                            values.len()
                        )));
                    }
                    for (i, (value, ty)) in values.iter_mut().zip(param_types.iter()).enumerate() {
                        if *value != Value::Null {
                            let col = ColumnDef {
                                field_id: vazi_core::FieldId(0),
                                canonical_id: vazi_core::CanonicalPropertyId(0),
                                name: format!("${}", i + 1),
                                ty: ty.clone(),
                                nullable: true,
                                primary_key: false,
                                unique: false,
                                default: None,
                                default_expr: None,
                                dropped: false,
                                generated_expr: None,
                                identity: false,
                                identity_always: false,
                            };
                            *value = value::coerce(value.clone(), &col).map_err(|e| {
                                VaziError::new(
                                    e.code,
                                    format!(
                                        "parameter ${} of prepared statement {name}: {}",
                                        i + 1,
                                        e.message
                                    ),
                                )
                            })?;
                        }
                    }
                }
                self.execute_statement(statement, &values)
            }
            Statement::Deallocate(name) => {
                if self.prepared.remove(&name.to_ascii_lowercase()).is_none() {
                    return Err(VaziError::invalid(format!(
                        "prepared statement {name} does not exist"
                    )));
                }
                Ok(QueryResult::message("DEALLOCATE"))
            }
            Statement::DeclareCursor { name, select } => {
                self.exec_declare_cursor(&name, &select, params)
            }
            Statement::FetchCursor { name, count, all } => {
                self.exec_fetch_cursor(&name, count, all)
            }
            Statement::CloseCursor(name) => {
                if self.cursors.remove(&name.to_ascii_lowercase()).is_none() {
                    return Err(VaziError::invalid(format!("cursor {name} does not exist")));
                }
                Ok(QueryResult::message("CLOSE"))
            }
            Statement::SetConfig { name, value } => self.exec_set_config(&name, value),
            Statement::ShowConfig(name) => Ok(self.exec_show_config(&name)),
            Statement::Begin { isolation } => {
                if self.txn.is_some() {
                    return Ok(QueryResult::message(
                        "WARNING: there is already a transaction in progress",
                    ));
                }
                let iso = isolation.unwrap_or(self.default_isolation);
                self.txn = Some(self.db.engine.begin(iso));
                self.txn_statements = 0;
                Ok(QueryResult::message("BEGIN"))
            }
            Statement::Commit => {
                self.savepoints.clear();
                match self.txn.take() {
                    Some(txn) => {
                        let doomed = self.doomed;
                        self.doomed = false;
                        if doomed {
                            self.pending_changes.clear();
                            let _ = self.db.engine.rollback(txn);
                            self.db.release_txn_locks(txn);
                            self.rollback_ddl_snapshot();
                            Ok(QueryResult::message("ROLLBACK"))
                        } else {
                            // Meta first, then data (documented crash window).
                            if let Err(e) = self.commit_ddl_txn() {
                                let _ = self.db.engine.rollback(txn);
                                self.db.release_txn_locks(txn);
                                self.rollback_ddl_snapshot();
                                return Err(e);
                            }
                            let commit = self.db.engine.commit(txn);
                            self.db.release_txn_locks(txn);
                            commit?;
                            self.flush_pending_changes();
                            self.drop_on_commit_temp_tables();
                            Ok(QueryResult::message("COMMIT"))
                        }
                    }
                    None => Ok(QueryResult::message(
                        "WARNING: there is no transaction in progress",
                    )),
                }
            }
            Statement::Rollback => {
                self.savepoints.clear();
                match self.txn.take() {
                    Some(txn) => {
                        self.doomed = false;
                        self.pending_changes.clear();
                        let _ = self.db.engine.rollback(txn);
                        self.db.release_txn_locks(txn);
                        self.rollback_ddl_snapshot();
                        Ok(QueryResult::message("ROLLBACK"))
                    }
                    None => Ok(QueryResult::message(
                        "WARNING: there is no transaction in progress",
                    )),
                }
            }
            Statement::SetIsolation(iso) => {
                if self.doomed {
                    return Err(VaziError::new(
                        ErrorCode::SerializationFailure,
                        "current transaction is aborted",
                    ));
                }
                match self.txn {
                    Some(txn) if self.txn_statements == 0 => {
                        self.pending_changes.clear();
                        let _ = self.db.engine.rollback(txn);
                        self.db.release_txn_locks(txn);
                        self.rollback_ddl_snapshot();
                        self.txn = Some(self.db.engine.begin(iso));
                        Ok(QueryResult::message("SET"))
                    }
                    Some(_) => Err(VaziError::invalid(
                        "SET TRANSACTION must be the first statement of a transaction",
                    )),
                    None => {
                        self.default_isolation = iso;
                        Ok(QueryResult::message("SET"))
                    }
                }
            }
            Statement::ShowTables => {
                let catalog = self.session_catalog();
                let mut names: Vec<String> =
                    catalog.tables.iter().map(|t| t.name.clone()).collect();
                names.extend(catalog.views.iter().map(|v| v.name.clone()));
                names.sort();
                Ok(QueryResult {
                    columns: vec!["table".into()],
                    rows_affected: names.len() as u64,
                    rows: names.into_iter().map(|n| vec![Value::Text(n)]).collect(),
                    message: String::new(),
                })
            }
            Statement::ShowTriggers => {
                let catalog = self.session_catalog();
                let rows = catalog
                    .triggers
                    .iter()
                    .map(|t| {
                        vec![
                            Value::Text(t.name.clone()),
                            Value::Text(
                                catalog
                                    .table_by_id(t.table_id)
                                    .map(|tb| tb.name.clone())
                                    .unwrap_or_default(),
                            ),
                            Value::Text(t.timing.clone()),
                            Value::Text(t.event.clone()),
                        ]
                    })
                    .collect::<Vec<_>>();
                Ok(QueryResult {
                    columns: ["trigger", "table", "timing", "event"]
                        .iter()
                        .map(|c| c.to_string())
                        .collect(),
                    rows_affected: rows.len() as u64,
                    rows,
                    message: String::new(),
                })
            }
            Statement::ShowIndexes(table) => {
                // Index metadata straight from the catalog (one row
                // per key column; expression indexes report a NULL
                // column with the expression text). row_count comes
                // from ANALYZE statistics and is NULL until ANALYZE
                // has run — never invented. Added for ODBC
                // SQLStatistics; equally usable from any client.
                let catalog = self.session_catalog();
                let filter_id = match &table {
                    Some(name) => Some(
                        catalog
                            .table(name)
                            .ok_or_else(|| {
                                VaziError::new(
                                    ErrorCode::UndefinedTable,
                                    format!("table {name} does not exist"),
                                )
                            })?
                            .id,
                    ),
                    None => None,
                };
                let mut rows: Vec<Vec<Value>> = Vec::new();
                let mut indexes: Vec<&vazi_catalog::IndexDef> = catalog
                    .indexes
                    .iter()
                    .filter(|ix| filter_id.map(|id| ix.table_id == id).unwrap_or(true))
                    .collect();
                indexes.sort_by(|a, b| {
                    let ta = catalog
                        .table_by_id(a.table_id)
                        .map(|t| t.name.as_str())
                        .unwrap_or("");
                    let tb = catalog
                        .table_by_id(b.table_id)
                        .map(|t| t.name.as_str())
                        .unwrap_or("");
                    ta.cmp(tb).then_with(|| a.name.cmp(&b.name))
                });
                for ix in indexes {
                    let table_def = catalog.table_by_id(ix.table_id);
                    let table_name = table_def.map(|t| t.name.clone()).unwrap_or_default();
                    let row_count = catalog
                        .table_stats
                        .iter()
                        .find(|st| st.table_id == ix.table_id)
                        .map(|st| Value::Int64(st.row_count as i64))
                        .unwrap_or(Value::Null);
                    if ix.expression_sql.is_some() {
                        rows.push(vec![
                            Value::Text(table_name),
                            Value::Text(ix.name.clone()),
                            Value::Bool(ix.unique),
                            Value::Null,
                            Value::Int64(1),
                            Value::Text(ix.expression_sql.clone().unwrap_or_default()),
                            ix.predicate_sql
                                .clone()
                                .map(Value::Text)
                                .unwrap_or(Value::Null),
                            row_count,
                        ]);
                        continue;
                    }
                    for (i, field_id) in ix.field_ids.iter().enumerate() {
                        let column_name = table_def
                            .and_then(|t| t.column_by_field(*field_id))
                            .map(|c| c.name.clone());
                        rows.push(vec![
                            Value::Text(table_name.clone()),
                            Value::Text(ix.name.clone()),
                            Value::Bool(ix.unique),
                            column_name.map(Value::Text).unwrap_or(Value::Null),
                            Value::Int64(i as i64 + 1),
                            Value::Null,
                            ix.predicate_sql
                                .clone()
                                .map(Value::Text)
                                .unwrap_or(Value::Null),
                            row_count.clone(),
                        ]);
                    }
                }
                Ok(QueryResult {
                    columns: [
                        "table",
                        "index",
                        "unique",
                        "column",
                        "seq",
                        "expression",
                        "predicate",
                        "row_count",
                    ]
                    .iter()
                    .map(|c| c.to_string())
                    .collect(),
                    rows_affected: rows.len() as u64,
                    rows,
                    message: String::new(),
                })
            }
            Statement::ShowForeignKeys(table) => {
                // Foreign-key metadata straight from the catalog (one
                // row per key column pair). Added for ODBC
                // SQLForeignKeys; equally usable from any client.
                let catalog = self.session_catalog();
                let filter_id = match &table {
                    Some(name) => Some(
                        catalog
                            .table(name)
                            .ok_or_else(|| {
                                VaziError::new(
                                    ErrorCode::UndefinedTable,
                                    format!("table {name} does not exist"),
                                )
                            })?
                            .id,
                    ),
                    None => None,
                };
                let mut rows: Vec<Vec<Value>> = Vec::new();
                let mut tables: Vec<&vazi_catalog::TableDef> = catalog
                    .tables
                    .iter()
                    .filter(|t| filter_id.map(|id| t.id == id).unwrap_or(true))
                    .collect();
                tables.sort_by(|a, b| a.name.cmp(&b.name));
                for t in tables {
                    for fk in &t.foreign_keys {
                        let ref_table = catalog.table_by_id(fk.ref_table_id);
                        let ref_name = ref_table.map(|rt| rt.name.clone()).unwrap_or_default();
                        for (i, (col_id, ref_id)) in
                            fk.columns.iter().zip(fk.ref_columns.iter()).enumerate()
                        {
                            let column_name = t.column_by_field(*col_id).map(|c| c.name.clone());
                            let ref_column = ref_table
                                .and_then(|rt| rt.column_by_field(*ref_id))
                                .map(|c| c.name.clone());
                            rows.push(vec![
                                Value::Text(t.name.clone()),
                                Value::Text(fk.name.clone()),
                                column_name.map(Value::Text).unwrap_or(Value::Null),
                                Value::Int64(i as i64 + 1),
                                Value::Text(ref_name.clone()),
                                ref_column.map(Value::Text).unwrap_or(Value::Null),
                                Value::Text(fk.on_delete.as_str().to_string()),
                                Value::Text(fk.on_update.as_str().to_string()),
                            ]);
                        }
                    }
                }
                Ok(QueryResult {
                    columns: [
                        "table",
                        "constraint",
                        "column",
                        "seq",
                        "ref_table",
                        "ref_column",
                        "on_delete",
                        "on_update",
                    ]
                    .iter()
                    .map(|c| c.to_string())
                    .collect(),
                    rows_affected: rows.len() as u64,
                    rows,
                    message: String::new(),
                })
            }
            Statement::Describe(name) => {
                let catalog = self.session_catalog();
                if catalog.table(&name).is_none() {
                    if let Some(view) = catalog.view(&name) {
                        let rows = view
                            .columns
                            .iter()
                            .map(|c| {
                                vec![
                                    Value::Text(c.clone()),
                                    Value::Text("view column".into()),
                                    Value::Bool(true),
                                    Value::Bool(false),
                                    Value::Bool(false),
                                    Value::Int64(0),
                                    Value::Null,
                                ]
                            })
                            .collect::<Vec<_>>();
                        return Ok(QueryResult {
                            columns: [
                                "column",
                                "type",
                                "nullable",
                                "primary_key",
                                "unique",
                                "field_id",
                                "default",
                            ]
                            .iter()
                            .map(|s| s.to_string())
                            .collect(),
                            rows_affected: rows.len() as u64,
                            rows,
                            message: format!("view: {}", view.sql),
                        });
                    }
                }
                let table = catalog.table(&name).ok_or_else(|| {
                    VaziError::new(
                        ErrorCode::UndefinedTable,
                        format!("table {name} does not exist"),
                    )
                })?;
                let rows = table
                    .active_columns()
                    .iter()
                    .map(|c| {
                        vec![
                            Value::Text(c.name.clone()),
                            Value::Text(c.ty.display()),
                            Value::Bool(c.nullable),
                            Value::Bool(c.primary_key),
                            Value::Bool(c.unique),
                            Value::Int64(c.field_id.0 as i64),
                            c.default
                                .clone()
                                .map(|v| Value::Text(format_value(&v)))
                                .or_else(|| c.default_expr.clone().map(Value::Text))
                                .unwrap_or(Value::Null),
                        ]
                    })
                    .collect::<Vec<_>>();
                Ok(QueryResult {
                    columns: [
                        "column",
                        "type",
                        "nullable",
                        "primary_key",
                        "unique",
                        "field_id",
                        "default",
                    ]
                    .iter()
                    .map(|s| s.to_string())
                    .collect(),
                    rows_affected: rows.len() as u64,
                    rows,
                    message: String::new(),
                })
            }
            Statement::Grant {
                privileges,
                table,
                grantee,
            } => self.exec_grant_revoke(&privileges, &table, &grantee, true),
            Statement::Revoke {
                privileges,
                table,
                grantee,
            } => self.exec_grant_revoke(&privileges, &table, &grantee, false),
            Statement::ShowGrants(user) => self.exec_show_grants(user.as_deref()),
            Statement::Explain {
                analyze,
                format_json,
                lang,
                inner,
            } => self.explain(*inner, analyze, format_json, lang, params),
            Statement::Select(select) => {
                // Phase D schema time-travel + Phase F row flashback.
                let saved_pin = self.pinned_revision;
                if let Some(rev) = select.as_of_revision {
                    self.db.schema_revision(vazi_core::RevisionId(rev))?;
                    self.pinned_revision = Some(vazi_core::RevisionId(rev));
                }
                let pinned = self.pinned_revision;
                let outcome = self.with_txn(|session, txn, catalog| {
                    if let Some(micros) = select.as_of_timestamp_micros {
                        let sources = session.db.flashback_sources(catalog, &select, micros)?;
                        query::execute_select_env(
                            &session.db,
                            txn,
                            catalog,
                            &select,
                            params,
                            pinned,
                            &sources,
                            0,
                        )
                    } else if catalog
                        .table(&select.from.name)
                        .map(|t| catalog.is_partitioned(t.id))
                        .unwrap_or(false)
                    {
                        let sources = session.db.partition_sources(catalog, &select, txn)?;
                        query::execute_select_env(
                            &session.db,
                            txn,
                            catalog,
                            &select,
                            params,
                            pinned,
                            &sources,
                            0,
                        )
                    } else {
                        execute_select(&session.db, txn, catalog, &select, params, pinned)
                    }
                });
                self.pinned_revision = saved_pin;
                let _ = self.touch_lease(false);
                let (result, _stats) = outcome?;
                Ok(result)
            }
            other => self.with_txn(|session, txn, catalog| {
                session.exec_data_or_ddl(other, txn, catalog, params)
            }),
        }
    }

    fn exec_grant_revoke(
        &mut self,
        privileges: &[(parser::Privilege, Option<Vec<String>>)],
        table: &str,
        grantee: &str,
        is_grant: bool,
    ) -> Result<QueryResult> {
        // Validate table/columns (except the * / ALL TABLES forms).
        if table != "*" {
            let catalog = self.session_catalog();
            let columns = catalog
                .table(table)
                .map(|t| {
                    t.active_columns()
                        .iter()
                        .map(|c| c.name.to_ascii_lowercase())
                        .collect::<Vec<_>>()
                })
                .or_else(|| {
                    catalog
                        .view(table)
                        .map(|v| v.columns.iter().map(|c| c.to_ascii_lowercase()).collect())
                })
                // Sequences are grantable objects too: SELECT on a
                // sequence enables nextval/currval for restricted
                // users, UPDATE enables setval (see grants.rs).
                // They have no columns, so column grants error below.
                .or_else(|| catalog.sequence(table).map(|_| Vec::new()))
                .ok_or_else(|| {
                    VaziError::new(
                        ErrorCode::UndefinedTable,
                        format!("table {table} does not exist"),
                    )
                })?;
            for (_, cols) in privileges {
                if let Some(cols) = cols {
                    for col in cols {
                        if !columns.contains(&col.to_ascii_lowercase()) {
                            return Err(VaziError::new(
                                ErrorCode::UndefinedColumn,
                                format!("column {col} does not exist on {table}"),
                            ));
                        }
                    }
                }
            }
        }
        // Store grants against the resolved stored (schema-qualified)
        // name so checks match however the table was referenced.
        let stored_table = if table == "*" {
            table.to_string()
        } else {
            let catalog = self.session_catalog();
            catalog
                .table(table)
                .map(|t| t.name.clone())
                .or_else(|| catalog.view(table).map(|v| v.name.clone()))
                .or_else(|| catalog.sequence(table).map(|seq| seq.name.clone()))
                .unwrap_or_else(|| table.to_string())
        };
        let mut meta = self.db.meta.lock().unwrap();
        let backup = meta.clone();
        let cleared = if is_grant {
            meta.grants.apply_grant(privileges, &stored_table, grantee);
            false
        } else {
            meta.grants.apply_revoke(privileges, &stored_table, grantee)
        };
        if let Err(e) = self.db.persist_meta(&meta) {
            *meta = backup;
            return Err(e);
        }
        drop(meta);
        self.db.audit(
            "permission",
            self.identity
                .as_ref()
                .map(|(u, _)| u.as_str())
                .unwrap_or("embedded"),
            if is_grant { "grant" } else { "revoke" },
            "success",
            &format!(
                "grantee={grantee} table={table} privileges={}{}",
                privileges
                    .iter()
                    .map(|(p, cols)| match cols {
                        Some(cols) => format!("{}({})", p.as_str(), cols.join(",")),
                        None => p.as_str().to_string(),
                    })
                    .collect::<Vec<_>>()
                    .join(","),
                if cleared {
                    " cleared_restriction=true"
                } else {
                    ""
                }
            ),
        );
        Ok(QueryResult::message(if is_grant {
            "GRANT"
        } else {
            "REVOKE"
        }))
    }

    fn exec_show_grants(&mut self, user: Option<&str>) -> Result<QueryResult> {
        let (viewer, is_admin) = match self.identity() {
            Some((u, admin)) => (u.to_string(), admin),
            None => ("embedded".to_string(), true),
        };
        let target = user.unwrap_or(&viewer).to_ascii_lowercase();
        if !is_admin && target != viewer.to_ascii_lowercase() {
            return Err(VaziError::new(
                ErrorCode::PermissionDenied,
                "SHOW GRANTS for another user requires the admin role",
            ));
        }
        let meta = self.db.meta.lock().unwrap();
        let restricted = meta.grants.restricted_users.contains(&target);
        let mut rows = Vec::new();
        for g in &meta.grants.grants {
            if g.grantee == target || g.grantee == "public" {
                rows.push(vec![
                    Value::Text(g.grantee.clone()),
                    Value::Text(g.table.clone()),
                    Value::Text(g.privilege.as_str().to_string()),
                    Value::Text(
                        g.columns
                            .as_ref()
                            .map(|cols| cols.join(","))
                            .unwrap_or_else(|| "*".into()),
                    ),
                    Value::Bool(restricted),
                ]);
            }
        }
        Ok(QueryResult {
            columns: ["grantee", "table", "privilege", "columns", "restricted"]
                .iter()
                .map(|c| c.to_string())
                .collect(),
            rows_affected: rows.len() as u64,
            rows,
            message: if restricted {
                format!("user {target} is restricted: access requires grants")
            } else {
                format!("user {target} is not restricted: role-baseline access")
            },
        })
    }

    fn explain(
        &mut self,
        inner: Statement,
        analyze: bool,
        format_json: bool,
        lang: Option<String>,
        params: &[Value],
    ) -> Result<QueryResult> {
        // Phase D plain-language lines (EXPLAIN AR|EN ...), prepended to
        // the technical plan so both audiences are served.
        let plain_lines: Vec<String> = match (&lang, &inner) {
            (Some(l), Statement::Select(select)) => {
                let parsed = phase_d::Lang::parse(l)?;
                phase_d::explain_plain_select(select, parsed)
            }
            (Some(l), other) => {
                let parsed = phase_d::Lang::parse(l)?;
                vec![match parsed {
                    phase_d::Lang::En => format!("Plain language: execute {other:?}"),
                    phase_d::Lang::Ar => "بلغة بسيطة: تنفيذ العبارة التالية".to_string(),
                }]
            }
            _ => Vec::new(),
        };
        let catalog = self.session_catalog();
        let plan = match &inner {
            Statement::Select(select) => explain_select(&catalog, select, params)?,
            Statement::Insert {
                table,
                rows,
                select,
                ..
            } => format!(
                "Insert on {table} ({} source)",
                if select.is_some() {
                    "SELECT".to_string()
                } else {
                    format!("{} row(s)", rows.len())
                }
            ),
            Statement::Update {
                table,
                sets,
                where_,
                ..
            } => format!(
                "Update on {table} set [{}]{}",
                sets.iter()
                    .map(|(c, _)| c.clone())
                    .collect::<Vec<_>>()
                    .join(", "),
                where_
                    .as_ref()
                    .map(|w| format!(" filter {}", expr_string(w)))
                    .unwrap_or_default()
            ),
            Statement::Delete { table, where_, .. } => format!(
                "Delete on {table}{}",
                where_
                    .as_ref()
                    .map(|w| format!(" filter {}", expr_string(w)))
                    .unwrap_or_default()
            ),
            other => format!("{other:?}"),
        };
        if format_json && !analyze {
            let json = phase_f::explain_json(&plan, &plain_lines, None, None);
            return Ok(QueryResult {
                columns: vec!["QUERY PLAN".into()],
                rows_affected: 1,
                rows: vec![vec![Value::Text(json)]],
                message: String::new(),
            });
        }
        if !analyze {
            let rows = plain_lines
                .iter()
                .cloned()
                .chain(plan.lines().map(|l| l.to_string()))
                .map(|l| vec![Value::Text(l)])
                .collect::<Vec<_>>();
            return Ok(QueryResult {
                columns: vec!["QUERY PLAN".into()],
                rows_affected: rows.len() as u64,
                rows,
                message: String::new(),
            });
        }
        // EXPLAIN ANALYZE really executes and reports measured numbers.
        let start = Instant::now();
        let (result, stats) = match inner {
            Statement::Select(select) => {
                let pinned = self.pinned_revision;
                self.with_txn(|session, txn, catalog| {
                    execute_select(&session.db, txn, catalog, &select, params, pinned)
                })?
            }
            other => {
                let result = self.execute_statement(other, params)?;
                (result, query::ExecStats::default())
            }
        };
        let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
        let mut lines: Vec<String> = plain_lines;
        lines.extend(plan.lines().map(|s| s.to_string()));
        for scan in &stats.scans {
            lines.push(format!(
                "  -> {} as {} (table {}): examined={} returned={}",
                scan.access, scan.alias, scan.table, scan.examined, scan.returned
            ));
            if !scan.pushed.is_empty() {
                lines.push(format!(
                    "     pushed predicates: {}",
                    scan.pushed.join(" AND ")
                ));
            }
            if !scan.pruned.is_empty() {
                lines.push(format!("     pruned columns: [{}]", scan.pruned.join(", ")));
            }
        }
        for method in &stats.join_methods {
            lines.push(format!("  -> {method}: rows={}", stats.join_rows));
        }
        if stats.groups > 0 {
            lines.push(format!("  -> groups={}", stats.groups));
        }
        if let Some(parallel) = &stats.parallel {
            lines.push(format!(
                "  -> Parallel execution: workers={} chunks={} scanned_rows={} partial_aggregate={} fallback_groups={}",
                parallel.workers,
                parallel.chunks,
                parallel.scanned_rows,
                parallel.partial_aggregate,
                parallel.fallback_groups
            ));
        } else if let Some(note) = &stats.parallel_note {
            lines.push(format!("  -> {note}"));
        }
        if let Some(vec_stats) = &stats.vectorized {
            lines.push(format!(
                "  -> Vectorized execution: chunks={} scanned_rows={} selected_rows={} grouped={}",
                vec_stats.chunks,
                vec_stats.scanned_rows,
                vec_stats.selected_rows,
                vec_stats.grouped
            ));
        }
        lines.push(format!(
            "Execution time: {elapsed_ms:.3} ms, rows returned: {}, rows affected: {}",
            result.rows.len(),
            result.rows_affected
        ));
        if format_json {
            let json = phase_f::explain_json(
                &plan,
                &lines,
                Some(elapsed_ms),
                Some(result.rows.len() as u64),
            );
            return Ok(QueryResult {
                columns: vec!["QUERY PLAN".into()],
                rows_affected: 1,
                rows: vec![vec![Value::Text(json)]],
                message: String::new(),
            });
        }
        let rows = lines
            .into_iter()
            .map(|l| vec![Value::Text(l)])
            .collect::<Vec<_>>();
        Ok(QueryResult {
            columns: vec!["QUERY PLAN".into()],
            rows_affected: rows.len() as u64,
            rows,
            message: String::new(),
        })
    }

    /// Flush captured changes to the durable log after a successful
    /// data commit. A persistence failure here cannot un-commit the
    /// data, so it is logged loudly instead of failing the statement
    /// (see `changes` module docs for the exact durability window).
    fn flush_pending_changes(&mut self) {
        if self.pending_changes.is_empty() {
            return;
        }
        let pending = std::mem::take(&mut self.pending_changes);
        if let Err(e) = self.db.append_changes(pending, self.pinned_revision) {
            eprintln!(
                "level=error event=change_log_append_failed error=\"{e}\" msg=\"data committed but change events were not persisted\""
            );
        }
    }

    fn capture_change(&mut self, table: &TableDef, op: ChangeOp, row_id: u64, record: &Record) {
        // Large media values are redacted to a length+CRC placeholder
        // in the change log (see changes::redact_large_value): the
        // feed must not hex-copy a 128 MiB video on every write.
        let row: Vec<(String, Value)> = table
            .active_columns()
            .iter()
            .map(|c| {
                (
                    c.name.clone(),
                    record
                        .get(c.field_id)
                        .map(changes::redact_large_value)
                        .unwrap_or(Value::Null),
                )
            })
            .collect();
        let pk = table.pk_column().and_then(|c| {
            record
                .get(c.field_id)
                .map(|v| (c.name.clone(), changes::redact_large_value(v)))
        });
        changes::push_pending(
            &mut self.pending_changes,
            changes::PendingChange {
                table: table.name.clone(),
                table_id: table.id,
                op,
                row_id,
                pk,
                row,
            },
        );
    }

    /// Exact stored-name existence (schema-aware): creating
    /// public.users is not blocked by an existing app.users.
    fn exact_relation_exists(catalog: &Catalog, name: &str) -> bool {
        let stored = vazi_catalog::normalize_qualified(name);
        catalog
            .tables
            .iter()
            .any(|t| t.name.eq_ignore_ascii_case(&stored))
            || catalog
                .views
                .iter()
                .any(|v| v.name.eq_ignore_ascii_case(&stored))
    }

    fn exec_data_or_ddl(
        &mut self,
        stmt: Statement,
        txn: TxnId,
        catalog: &Catalog,
        params: &[Value],
    ) -> Result<QueryResult> {
        match stmt {
            Statement::CreateTable {
                name,
                if_not_exists,
                columns,
                constraints,
                partition_by,
                temp,
                on_commit_drop,
            } => {
                if temp {
                    return self.exec_create_temp_table(
                        &name,
                        if_not_exists,
                        &columns,
                        &constraints,
                        on_commit_drop,
                        catalog,
                    );
                }
                if Self::exact_relation_exists(catalog, &name) {
                    if if_not_exists {
                        return Ok(QueryResult::message(format!(
                            "NOTICE: relation {name} already exists, skipping"
                        )));
                    }
                    return Err(VaziError::new(
                        ErrorCode::ConstraintViolation,
                        format!("relation {name} already exists"),
                    ));
                }
                let new_columns = columns
                    .iter()
                    .map(column_spec_to_new)
                    .collect::<Result<Vec<_>>>()?;
                let columns_for_constraints = columns.clone();
                let partition_spec = partition_by.clone();
                let identity_columns = columns.clone();
                self.db
                    .mutate_catalog_msg(&format!("create table {name}"), |cat| {
                        let created = cat.create_table(&name, new_columns)?;
                        apply_identity_options(cat, created.id, &identity_columns)?;
                        if let Some((kind, column)) = &partition_spec {
                            let parent = cat.table(&name).unwrap().clone();
                            if parent.column(column).is_none() {
                                return Err(VaziError::new(
                                    ErrorCode::UndefinedColumn,
                                    format!("partition column {column} does not exist on {name}"),
                                ));
                            }
                            // Spec row: child_table_id 0 until partitions attach.
                            cat.partitions.push(vazi_catalog::PartitionDef {
                                parent_table_id: parent.id,
                                child_table_id: 0,
                                kind: kind.clone(),
                                column: column.clone(),
                                from: None,
                                to: None,
                                values: Vec::new(),
                                default: false,
                            });
                        }
                        // Column-level REFERENCES / CHECK.
                        for col in &columns_for_constraints {
                            if let Some(r) = &col.references {
                                cat.add_foreign_key(
                                    &name,
                                    None,
                                    std::slice::from_ref(&col.name),
                                    &r.table,
                                    &r.column.clone().into_iter().collect::<Vec<_>>(),
                                    r.on_delete,
                                    r.on_update,
                                )?;
                            }
                            if let Some((cname, expr)) = &col.check {
                                cat.add_check(&name, cname.clone(), expr_string(expr))?;
                            }
                        }
                        // Table-level constraints.
                        for constraint in &constraints {
                            match constraint {
                                parser::TableConstraint::PrimaryKey(_) => {}
                                parser::TableConstraint::Unique(cols) if cols.len() > 1 => {
                                    let idx_name = format!("uq_{name}_{}", cols.join("_"));
                                    cat.create_index_multi(&idx_name, &name, cols, true)?;
                                }
                                parser::TableConstraint::Unique(_) => {}
                                parser::TableConstraint::ForeignKey {
                                    name: fk_name,
                                    columns: fk_cols,
                                    ref_table,
                                    ref_columns,
                                    on_delete,
                                    on_update,
                                } => {
                                    cat.add_foreign_key(
                                        &name,
                                        fk_name.clone(),
                                        fk_cols,
                                        ref_table,
                                        ref_columns,
                                        *on_delete,
                                        *on_update,
                                    )?;
                                }
                                parser::TableConstraint::Check {
                                    name: chk_name,
                                    expr,
                                } => {
                                    cat.add_check(&name, chk_name.clone(), expr_string(expr))?;
                                }
                            }
                        }
                        Ok(())
                    })?;
                Ok(QueryResult::message("CREATE TABLE"))
            }
            Statement::CreateTableAs {
                name,
                if_not_exists,
                temp,
                on_commit_drop,
                columns: column_names,
                select,
            } => self.exec_create_table_as(
                &name,
                if_not_exists,
                temp,
                on_commit_drop,
                column_names,
                &select,
                txn,
                catalog,
                params,
            ),
            Statement::Truncate {
                tables,
                restart_identity,
                cascade,
            } => self.exec_truncate(&tables, restart_identity, cascade, txn, catalog),
            Statement::CreatePartition {
                name,
                parent,
                from,
                to,
                values,
                default,
            } => {
                let parent_def = catalog.table(&parent).cloned().ok_or_else(|| {
                    VaziError::new(
                        ErrorCode::UndefinedTable,
                        format!("parent table {parent} does not exist"),
                    )
                })?;
                let spec = catalog
                    .partitions
                    .iter()
                    .find(|p| p.parent_table_id == parent_def.id && p.child_table_id == 0)
                    .cloned()
                    .ok_or_else(|| {
                        VaziError::invalid(format!(
                            "table {parent} is not partitioned (CREATE TABLE .. PARTITION BY .. first)"
                        ))
                    })?;
                if Self::exact_relation_exists(catalog, &name) {
                    return Err(VaziError::new(
                        ErrorCode::ConstraintViolation,
                        format!("relation {name} already exists"),
                    ));
                }
                let eval_const = |expr: &Option<Expr>| -> Result<Option<Value>> {
                    match expr {
                        Some(e) => Ok(Some(query::eval(e, None, None, params)?)),
                        None => Ok(None),
                    }
                };
                let from_v = eval_const(&from)?;
                let to_v = eval_const(&to)?;
                let values_v: Vec<Value> = values
                    .iter()
                    .map(|e| query::eval(e, None, None, params))
                    .collect::<Result<Vec<_>>>()?;
                if spec.kind == "range" && !default && (from_v.is_none() || to_v.is_none()) {
                    return Err(VaziError::invalid(
                        "range partition needs FOR VALUES FROM (..) TO (..)",
                    ));
                }
                if spec.kind == "list" && !default && values_v.is_empty() {
                    return Err(VaziError::invalid(
                        "list partition needs FOR VALUES IN (..)",
                    ));
                }
                let child_columns: Vec<vazi_catalog::NewColumn> = parent_def
                    .active_columns()
                    .iter()
                    .map(|c| vazi_catalog::NewColumn {
                        name: c.name.clone(),
                        ty: c.ty.clone(),
                        nullable: c.nullable,
                        primary_key: c.primary_key,
                        unique: c.unique,
                        default: c.default.clone(),
                        default_expr: c.default_expr.clone(),
                        generated_expr: c.generated_expr.clone(),
                        identity: c.identity,
                        identity_always: c.identity_always,
                    })
                    .collect();
                self.db.mutate_catalog_msg(
                    &format!("create partition {name} of {parent}"),
                    |cat| {
                        let child = cat.create_table(&name, child_columns)?;
                        cat.partitions.push(vazi_catalog::PartitionDef {
                            parent_table_id: parent_def.id,
                            child_table_id: child.id,
                            kind: spec.kind.clone(),
                            column: spec.column.clone(),
                            from: from_v.clone(),
                            to: to_v.clone(),
                            values: values_v.clone(),
                            default,
                        });
                        Ok(())
                    },
                )?;
                Ok(QueryResult::message("CREATE TABLE"))
            }
            Statement::DropTable { name, if_exists } => {
                if let Some(pos) = self
                    .temp_tables
                    .iter()
                    .position(|t| t.table.name.eq_ignore_ascii_case(&name))
                {
                    self.drop_temp_table_at(pos);
                    return Ok(QueryResult::message("DROP TABLE"));
                }
                let table = match catalog.table(&name) {
                    Some(t) => t.clone(),
                    None => {
                        if if_exists {
                            return Ok(QueryResult::message(format!(
                                "NOTICE: table {name} does not exist, skipping"
                            )));
                        }
                        return Err(VaziError::new(
                            ErrorCode::UndefinedTable,
                            format!("table {name} does not exist"),
                        ));
                    }
                };
                // FK references from other tables block the drop.
                for other in &catalog.tables {
                    if other.id == table.id {
                        continue;
                    }
                    for fk in &other.foreign_keys {
                        if fk.ref_table_id == table.id {
                            return Err(VaziError::new(
                                ErrorCode::ConstraintViolation,
                                format!(
                                    "cannot drop table {name}: constraint {} on table {} depends on it",
                                    fk.name, other.name
                                ),
                            ));
                        }
                    }
                }
                self.db
                    .mutate_catalog_msg(&format!("drop table {name}"), |cat| {
                        cat.drop_table(&name)
                    })?;
                Ok(QueryResult::message("DROP TABLE"))
            }
            Statement::AlterTable { name, action } => self.exec_alter(&name, action, txn, catalog),
            Statement::CreateIndex {
                name,
                table,
                columns,
                unique,
                if_not_exists,
                predicate,
                expression,
                include,
                method,
                with_options,
            } => {
                if self.temp_table(&table).is_some() {
                    if method.as_deref().map(|m| m != "btree").unwrap_or(false) {
                        return Err(VaziError::invalid(
                            "vector indexes on TEMP tables are not supported",
                        ));
                    }
                    return self.exec_create_temp_index(
                        &name,
                        &table,
                        &columns,
                        unique,
                        if_not_exists,
                        predicate.as_ref(),
                        expression.as_ref(),
                        &include,
                        txn,
                        catalog,
                        params,
                    );
                }
                if catalog.indexes.iter().any(|i| {
                    i.name
                        .eq_ignore_ascii_case(&vazi_catalog::normalize_qualified(&name))
                }) {
                    if if_not_exists {
                        return Ok(QueryResult::message(format!(
                            "NOTICE: index {name} already exists, skipping"
                        )));
                    }
                    return Err(VaziError::invalid(format!("index {name} already exists")));
                }
                let table_def = catalog.table(&table).ok_or_else(|| {
                    VaziError::new(
                        ErrorCode::UndefinedTable,
                        format!("table {table} does not exist"),
                    )
                })?;
                let mut cols = Vec::new();
                for column in &columns {
                    cols.push(table_def.column(column).cloned().ok_or_else(|| {
                        VaziError::new(
                            ErrorCode::UndefinedColumn,
                            format!("column {column} does not exist on {table}"),
                        )
                    })?);
                }
                for column in &include {
                    table_def.column(column).ok_or_else(|| {
                        VaziError::new(
                            ErrorCode::UndefinedColumn,
                            format!("INCLUDE column {column} does not exist on {table}"),
                        )
                    })?;
                }
                // Vector index (USING vector/hnsw/ivfflat or a pgvector
                // opclass): one VECTOR column, exact-search semantics.
                // The persisted structure is the index definition +
                // deterministic k-means centroids; search stays exact
                // (no approximate pruning is claimed).
                let is_vector_index = matches!(
                    method.as_deref(),
                    Some("vector") | Some("hnsw") | Some("ivfflat")
                );
                let mut vector_def: Option<vazi_catalog::VectorIndexDef> = None;
                if is_vector_index {
                    if unique {
                        return Err(VaziError::invalid(
                            "UNIQUE vector indexes are not supported",
                        ));
                    }
                    if predicate.is_some() || expression.is_some() || !include.is_empty() {
                        return Err(VaziError::invalid(
                            "vector indexes do not support WHERE/INCLUDE/expression keys",
                        ));
                    }
                    if cols.len() != 1 {
                        return Err(VaziError::invalid(
                            "vector indexes need exactly one VECTOR column",
                        ));
                    }
                    let column = &cols[0];
                    let dim = match column.ty {
                        vazi_catalog::SqlType::Vector(dim) => dim,
                        _ => {
                            return Err(VaziError::invalid(format!(
                                "vector index column {} must be VECTOR, got {}",
                                column.name,
                                column.ty.display()
                            )))
                        }
                    };
                    let mut metric = "cosine".to_string();
                    let mut lists: u32 = 16;
                    for (key, value) in &with_options {
                        match key.to_ascii_lowercase().as_str() {
                            "metric" => {
                                metric = match value.to_ascii_lowercase().as_str() {
                                    "cosine" => "cosine".into(),
                                    "l2" | "euclidean" => "l2".into(),
                                    "inner_product" | "ip" | "dot" => "inner_product".into(),
                                    other => {
                                        return Err(VaziError::invalid(format!(
                                            "unknown vector index metric {other}"
                                        )))
                                    }
                                }
                            }
                            "lists" => {
                                lists = value.parse().map_err(|_| {
                                    VaziError::invalid("vector index lists must be a number")
                                })?;
                                if lists == 0 || lists > 4096 {
                                    return Err(VaziError::invalid(
                                        "vector index lists must be between 1 and 4096",
                                    ));
                                }
                            }
                            "m" | "ef_construction" => {
                                // Accepted for pgvector compatibility and
                                // stored implicitly via method; exact
                                // search does not use them.
                                let _: u32 = value.parse().map_err(|_| {
                                    VaziError::invalid(format!(
                                        "vector index option {key} must be a number"
                                    ))
                                })?;
                            }
                            other => {
                                return Err(VaziError::invalid(format!(
                                    "unknown vector index option {other} (metric, lists, m, ef_construction)"
                                )))
                            }
                        }
                    }
                    let rows = self.db.engine.scan(txn, table_def.id)?;
                    let mut vectors = Vec::new();
                    for (_, rec) in &rows {
                        if let Some(value) = rec.get(column.field_id) {
                            if *value != Value::Null {
                                vectors.push(vazi_types::Vector::from_value(value)?);
                            }
                        }
                    }
                    let build_rows = vectors.len() as u64;
                    let dimension = dim.or_else(|| vectors.first().map(|v| v.dim() as u32));
                    let centroids = advanced::build_centroids(&vectors, lists);
                    vector_def = Some(vazi_catalog::VectorIndexDef {
                        index_id: 0, // filled in after catalog creation
                        table_id: table_def.id,
                        field_id: column.field_id,
                        metric,
                        method: method.clone().unwrap_or_else(|| "vector".into()),
                        dimension,
                        lists,
                        centroids,
                        built_row_count: build_rows,
                    });
                } else if !with_options.is_empty() {
                    return Err(VaziError::invalid(
                        "WITH options are only supported for vector indexes",
                    ));
                }
                // Validate predicate/expression references up front.
                for expr in [&predicate, &expression].into_iter().flatten() {
                    let mut refs = Vec::new();
                    expr.column_refs(&mut refs);
                    for (_, col) in refs {
                        if table_def.column(&col).is_none() {
                            return Err(VaziError::new(
                                ErrorCode::UndefinedColumn,
                                format!("column {col} does not exist on {table}"),
                            ));
                        }
                    }
                }
                if unique {
                    let rows = self.db.engine.scan(txn, table_def.id)?;
                    let mut seen = std::collections::HashSet::new();
                    for (_, rec) in rows {
                        if let Some(pred) = &predicate {
                            let row = crate::query::row_ctx(table_def, &rec);
                            let keep = crate::query::eval(pred, Some(&row), None, params)?;
                            if !matches!(keep, Value::Bool(true)) {
                                continue;
                            }
                        }
                        let values: Option<Vec<Value>> = if let Some(expr) = &expression {
                            let row = crate::query::row_ctx(table_def, &rec);
                            let v = crate::query::eval(expr, Some(&row), None, params)?;
                            if v == Value::Null {
                                None
                            } else {
                                Some(vec![v])
                            }
                        } else {
                            cols.iter()
                                .map(|c| rec.get(c.field_id).cloned().filter(|v| *v != Value::Null))
                                .collect()
                        };
                        if let Some(values) = values {
                            let mut key = Vec::new();
                            for v in &values {
                                let c = vazi_txn::canonical_key(v);
                                key.extend_from_slice(&(c.len() as u32).to_le_bytes());
                                key.extend_from_slice(&c);
                            }
                            if !seen.insert(key) {
                                return Err(VaziError::new(
                                    ErrorCode::DuplicateKey,
                                    format!(
                                        "could not create unique index {name}: duplicate key ({})",
                                        values
                                            .iter()
                                            .map(format_value)
                                            .collect::<Vec<_>>()
                                            .join(", ")
                                    ),
                                ));
                            }
                        }
                    }
                }
                let predicate_sql = predicate.as_ref().map(expr_string);
                let expression_sql = expression.as_ref().map(expr_string);
                let include_cols = include.clone();
                // Expression indexes index their referenced columns in the
                // catalog; uniqueness is enforced on the expression value.
                let index_columns: Vec<String> = if columns.is_empty() {
                    let mut refs = Vec::new();
                    if let Some(expr) = &expression {
                        expr.column_refs(&mut refs);
                    }
                    let mut seen = std::collections::HashSet::new();
                    refs.into_iter()
                        .map(|(_, c)| c)
                        .filter(|c| seen.insert(c.clone()))
                        .collect()
                } else {
                    columns.clone()
                };
                if index_columns.is_empty() {
                    return Err(VaziError::invalid(
                        "index needs at least one column or expression",
                    ));
                }
                self.db
                    .mutate_catalog_msg(&format!("create index {name}"), |cat| {
                        let mut def =
                            cat.create_index_multi(&name, &table, &index_columns, unique)?;
                        let include_ids: Vec<vazi_core::FieldId> = {
                            let t = cat.table(&table).unwrap();
                            include_cols
                                .iter()
                                .filter_map(|c| t.column(c).map(|col| col.field_id))
                                .collect()
                        };
                        if let Some(stored) = cat.indexes.iter_mut().find(|i| {
                            i.name
                                .eq_ignore_ascii_case(&vazi_catalog::normalize_qualified(&name))
                        }) {
                            stored.predicate_sql = predicate_sql.clone();
                            stored.expression_sql = expression_sql.clone();
                            stored.include_field_ids = include_ids;
                            def = stored.clone();
                        }
                        if let Some(mut vdef) = vector_def.clone() {
                            vdef.index_id = def.id;
                            cat.vector_indexes.retain(|v| v.index_id != def.id);
                            cat.vector_indexes.push(vdef);
                        }
                        Ok(def)
                    })?;
                Ok(QueryResult::message("CREATE INDEX"))
            }
            Statement::DropIndex { name, if_exists } => {
                for temp in self.temp_tables.iter_mut() {
                    if let Some(pos) = temp
                        .indexes
                        .iter()
                        .position(|i| i.name.eq_ignore_ascii_case(&name))
                    {
                        let idx = temp.indexes.remove(pos);
                        self.db.engine.unregister_index(idx.id);
                        return Ok(QueryResult::message("DROP INDEX"));
                    }
                }
                if catalog.index(&name).is_none() {
                    if if_exists {
                        return Ok(QueryResult::message(format!(
                            "NOTICE: index {name} does not exist, skipping"
                        )));
                    }
                    return Err(VaziError::invalid(format!("index {name} does not exist")));
                }
                self.db
                    .mutate_catalog_msg(&format!("drop index {name}"), |cat| {
                        cat.drop_index(&name)
                    })?;
                Ok(QueryResult::message("DROP INDEX"))
            }
            Statement::CreateView {
                name,
                replace,
                if_not_exists,
                select,
            } => {
                if catalog.views.iter().any(|v| {
                    v.name
                        .eq_ignore_ascii_case(&vazi_catalog::normalize_qualified(&name))
                }) && !replace
                {
                    if if_not_exists {
                        return Ok(QueryResult::message(format!(
                            "NOTICE: view {name} already exists, skipping"
                        )));
                    }
                    return Err(VaziError::invalid(format!("view {name} already exists")));
                }
                if select.locking.is_some() {
                    return Err(VaziError::invalid(
                        "FOR UPDATE/FOR SHARE cannot be stored in a view",
                    ));
                }
                // Validate by executing once against the current snapshot
                // and capture output column names for the catalog.
                let (result, _) = execute_select(
                    &self.db,
                    txn,
                    catalog,
                    &select,
                    params,
                    self.pinned_revision,
                )?;
                let sql = select_to_sql(&select);
                let columns = result.columns.clone();
                self.db
                    .mutate_catalog_msg(&format!("create view {name}"), |cat| {
                        cat.create_view(&name, sql, columns, replace)
                    })?;
                Ok(QueryResult::message("CREATE VIEW"))
            }
            Statement::DropView { name, if_exists } => {
                if catalog.view(&name).is_none() {
                    if if_exists {
                        return Ok(QueryResult::message(format!(
                            "NOTICE: view {name} does not exist, skipping"
                        )));
                    }
                    return Err(VaziError::new(
                        ErrorCode::UndefinedTable,
                        format!("view {name} does not exist"),
                    ));
                }
                self.db
                    .mutate_catalog_msg(&format!("drop view {name}"), |cat| cat.drop_view(&name))?;
                Ok(QueryResult::message("DROP VIEW"))
            }
            Statement::CreateTrigger {
                name,
                replace,
                timing,
                event,
                update_columns,
                for_each_statement,
                table,
                when,
                body,
            } => self.exec_create_trigger(
                &name,
                replace,
                timing,
                event,
                &update_columns,
                for_each_statement,
                &table,
                when,
                &body,
                catalog,
            ),
            Statement::DropTrigger { name, if_exists } => {
                if catalog.trigger(&name).is_none() {
                    if if_exists {
                        return Ok(QueryResult::message(format!(
                            "NOTICE: trigger {name} does not exist, skipping"
                        )));
                    }
                    return Err(VaziError::new(
                        ErrorCode::UndefinedTable,
                        format!("trigger {name} does not exist"),
                    ));
                }
                self.db
                    .mutate_catalog_msg(&format!("drop trigger {name}"), |cat| {
                        cat.drop_trigger(&name).map(|_| ())
                    })?;
                Ok(QueryResult::message("DROP TRIGGER"))
            }
            Statement::TriggerSetNew { .. } => Err(VaziError::invalid(
                "SET NEW.col = .. is only valid inside a trigger body",
            )),
            Statement::TriggerReturn { .. } => Err(VaziError::invalid(
                "RETURN NULL/NEW/OLD is only valid inside a trigger body",
            )),
            Statement::Vacuum { analyze } => {
                let report = self.db.vacuum()?;
                let mut message = format!(
                    "VACUUM versions_removed={} rows_removed={} pages {}->{} bytes {}->{} free_pages={}",
                    report.versions_removed,
                    report.rows_removed,
                    report.pages_before,
                    report.pages_after,
                    report.bytes_before,
                    report.bytes_after,
                    report.free_pages
                );
                if analyze {
                    self.exec_analyze(None, txn, catalog)?;
                    message.push_str(" ANALYZE");
                }
                Ok(QueryResult::message(message))
            }
            Statement::Insert {
                table,
                columns,
                rows,
                select,
                returning,
                on_conflict,
            } => self.exec_insert(
                InsertArgs {
                    table: &table,
                    columns,
                    rows,
                    select,
                    returning,
                    on_conflict,
                },
                txn,
                catalog,
                params,
            ),
            Statement::Update {
                table,
                alias,
                sets,
                from,
                where_,
                returning,
            } => self.exec_update(
                &table, alias, sets, from, where_, returning, txn, catalog, params,
            ),
            Statement::Delete {
                table,
                alias,
                using,
                where_,
                returning,
            } => self.exec_delete(
                &table, alias, using, where_, returning, txn, catalog, params,
            ),
            Statement::CreateSequence {
                name,
                replace,
                if_not_exists,
                start,
                increment,
                min_value,
                max_value,
                cycle,
                cache,
            } => {
                if Self::exact_relation_exists(catalog, &name)
                    && !catalog.sequences.iter().any(|sq| {
                        sq.name
                            .eq_ignore_ascii_case(&vazi_catalog::normalize_qualified(&name))
                    })
                {
                    return Err(VaziError::invalid(format!(
                        "relation {name} already exists"
                    )));
                }
                if catalog.sequences.iter().any(|sq| {
                    sq.name
                        .eq_ignore_ascii_case(&vazi_catalog::normalize_qualified(&name))
                }) && !replace
                {
                    if if_not_exists {
                        return Ok(QueryResult::message(format!(
                            "NOTICE: sequence {name} already exists, skipping"
                        )));
                    }
                    return Err(VaziError::invalid(format!(
                        "sequence {name} already exists"
                    )));
                }
                self.db
                    .mutate_catalog_msg(&format!("create sequence {name}"), |cat| {
                        // OR REPLACE keeps identity ownership so the
                        // column keeps working with the new definition.
                        let owned_by = cat.sequence(&name).and_then(|s| s.owned_by);
                        if replace {
                            let _ = cat.drop_sequence(&name);
                        }
                        cat.create_sequence(vazi_catalog::SequenceDef {
                            name: name.clone(),
                            current: start,
                            start,
                            increment,
                            min_value: min_value.unwrap_or(if increment > 0 {
                                1
                            } else {
                                i64::MIN
                            }),
                            max_value: max_value.unwrap_or(if increment > 0 {
                                i64::MAX
                            } else {
                                -1
                            }),
                            cycle,
                            cache,
                            owned_by,
                            called: false,
                        })
                    })?;
                Ok(QueryResult::message("CREATE SEQUENCE"))
            }
            Statement::DropSequence { name, if_exists } => {
                if catalog.sequence(&name).is_none() {
                    if if_exists {
                        return Ok(QueryResult::message(format!(
                            "NOTICE: sequence {name} does not exist, skipping"
                        )));
                    }
                    return Err(VaziError::invalid(format!(
                        "sequence {name} does not exist"
                    )));
                }
                self.db
                    .mutate_catalog_msg(&format!("drop sequence {name}"), |cat| {
                        cat.drop_sequence(&name)
                    })?;
                Ok(QueryResult::message("DROP SEQUENCE"))
            }
            Statement::AlterSequence {
                name,
                restart,
                increment,
            } => {
                if catalog.sequence(&name).is_none() {
                    return Err(VaziError::invalid(format!(
                        "sequence {name} does not exist"
                    )));
                }
                self.db
                    .mutate_catalog_msg(&format!("alter sequence {name}"), |cat| {
                        let seq = cat.sequence_mut(&name).unwrap();
                        if let Some(value) = restart {
                            seq.current = value;
                            seq.called = false;
                        }
                        if let Some(inc) = increment {
                            if inc == 0 {
                                return Err(VaziError::invalid(
                                    "sequence increment must not be zero",
                                ));
                            }
                            seq.increment = inc;
                        }
                        Ok(())
                    })?;
                Ok(QueryResult::message("ALTER SEQUENCE"))
            }
            Statement::Analyze(table) => self.exec_analyze(table.as_deref(), txn, catalog),
            Statement::Copy {
                table,
                columns,
                to: to_file,
                path,
                format,
                header,
                delimiter,
            } => self.exec_copy(
                &table,
                columns.as_deref(),
                to_file,
                &path,
                &format,
                header,
                delimiter,
                txn,
                catalog,
                params,
            ),
            Statement::CreateSchema {
                name,
                if_not_exists,
            } => {
                if catalog.schema_exists(&name) {
                    if if_not_exists {
                        return Ok(QueryResult::message(format!(
                            "NOTICE: schema {name} already exists, skipping"
                        )));
                    }
                    return Err(VaziError::invalid(format!("schema {name} already exists")));
                }
                self.db
                    .mutate_catalog_msg(&format!("create schema {name}"), |cat| {
                        cat.create_schema(&name)
                    })?;
                Ok(QueryResult::message("CREATE SCHEMA"))
            }
            Statement::DropSchema {
                name,
                if_exists,
                cascade,
            } => {
                if !catalog.schema_exists(&name) {
                    if if_exists {
                        return Ok(QueryResult::message(format!(
                            "NOTICE: schema {name} does not exist, skipping"
                        )));
                    }
                    return Err(VaziError::invalid(format!("schema {name} does not exist")));
                }
                let mut dropped_ids: Vec<u64> = Vec::new();
                let mut dropped_indexes: Vec<u64> = Vec::new();
                self.db
                    .mutate_catalog_msg(&format!("drop schema {name}"), |cat| {
                        dropped_indexes = cat
                            .indexes
                            .iter()
                            .filter(|i| {
                                cat.table_by_id(i.table_id)
                                    .map(|t| {
                                        vazi_catalog::split_qualified(&t.name)
                                            .0
                                            .map(|s| s.eq_ignore_ascii_case(&name))
                                            .unwrap_or(false)
                                    })
                                    .unwrap_or(false)
                            })
                            .map(|i| i.id)
                            .collect();
                        dropped_ids = cat.drop_schema(&name, cascade)?;
                        Ok(())
                    })?;
                for table_id in dropped_ids {
                    for (row_id, _) in self.db.engine.scan(txn, table_id)? {
                        self.db.engine.delete(txn, table_id, row_id)?;
                    }
                }
                for index_id in dropped_indexes {
                    self.db.engine.unregister_index(index_id);
                }
                Ok(QueryResult::message("DROP SCHEMA"))
            }
            Statement::ShowSchemas => {
                let mut names = vec!["public".to_string()];
                names.extend(catalog.schemas.iter().cloned());
                Ok(QueryResult {
                    columns: vec!["schema".into()],
                    rows_affected: names.len() as u64,
                    rows: names.into_iter().map(|n| vec![Value::Text(n)]).collect(),
                    message: String::new(),
                })
            }
            Statement::CreatePolicy {
                name,
                table,
                command,
                roles,
                using,
                check: with_check,
            } => {
                let table_def = catalog.table(&table).cloned().ok_or_else(|| {
                    VaziError::new(
                        ErrorCode::UndefinedTable,
                        format!("table {table} does not exist"),
                    )
                })?;
                if let Some(expr) = &using {
                    advanced::validate_policy_expr(&table_def, expr)?;
                }
                if let Some(expr) = &with_check {
                    advanced::validate_policy_expr(&table_def, expr)?;
                }
                let def = vazi_catalog::PolicyDef {
                    name: name.clone(),
                    table_id: table_def.id,
                    command: command.clone(),
                    roles: roles.clone(),
                    using_sql: using.as_ref().map(expr_string),
                    check_sql: with_check.as_ref().map(expr_string),
                };
                self.db
                    .mutate_catalog_msg(&format!("create policy {name}"), |cat| {
                        cat.create_policy(def.clone())
                    })?;
                Ok(QueryResult::message("CREATE POLICY"))
            }
            Statement::DropPolicy {
                name,
                table,
                if_exists,
            } => {
                let table_def = catalog.table(&table).cloned();
                let exists = table_def
                    .as_ref()
                    .map(|t| {
                        catalog
                            .policies
                            .iter()
                            .any(|p| p.table_id == t.id && p.name.eq_ignore_ascii_case(&name))
                    })
                    .unwrap_or(false);
                if !exists {
                    if if_exists {
                        return Ok(QueryResult::message(format!(
                            "NOTICE: policy {name} on {table} does not exist, skipping"
                        )));
                    }
                    return Err(VaziError::invalid(format!(
                        "policy {name} on {table} does not exist"
                    )));
                }
                let table_id = table_def.unwrap().id;
                self.db
                    .mutate_catalog_msg(&format!("drop policy {name}"), |cat| {
                        cat.drop_policy(&name, table_id)
                    })?;
                Ok(QueryResult::message("DROP POLICY"))
            }
            Statement::ShowPolicies(table) => {
                let filter_id = match &table {
                    Some(name) => Some(
                        catalog
                            .table(name)
                            .ok_or_else(|| {
                                VaziError::new(
                                    ErrorCode::UndefinedTable,
                                    format!("table {name} does not exist"),
                                )
                            })?
                            .id,
                    ),
                    None => None,
                };
                let rows = catalog
                    .policies
                    .iter()
                    .filter(|p| filter_id.map(|id| p.table_id == id).unwrap_or(true))
                    .map(|p| {
                        vec![
                            Value::Text(p.name.clone()),
                            Value::Text(
                                catalog
                                    .table_by_id(p.table_id)
                                    .map(|t| t.name.clone())
                                    .unwrap_or_default(),
                            ),
                            Value::Text(p.command.clone()),
                            Value::Text(p.roles.join(", ")),
                            Value::Text(p.using_sql.clone().unwrap_or_default()),
                            Value::Text(p.check_sql.clone().unwrap_or_default()),
                            Value::Bool(catalog.rls_enabled(p.table_id)),
                        ]
                    })
                    .collect::<Vec<_>>();
                Ok(QueryResult {
                    columns: [
                        "policy",
                        "table",
                        "command",
                        "roles",
                        "using",
                        "with_check",
                        "rls_enabled",
                    ]
                    .iter()
                    .map(|c| c.to_string())
                    .collect(),
                    rows_affected: rows.len() as u64,
                    rows,
                    message: String::new(),
                })
            }
            Statement::CreateFunction {
                name,
                replace,
                args,
                return_type,
                body,
                volatility,
            } => {
                advanced::parse_function_body(&body, &args, &volatility)?;
                let def = vazi_catalog::FunctionDef {
                    name: name.clone(),
                    args: args.clone(),
                    return_type: return_type.clone(),
                    body_sql: body.clone(),
                    volatility: volatility.clone(),
                };
                self.db
                    .mutate_catalog_msg(&format!("create function {name}"), |cat| {
                        cat.create_function(def.clone(), replace)
                    })?;
                Ok(QueryResult::message("CREATE FUNCTION"))
            }
            Statement::DropFunction {
                name,
                arg_types,
                if_exists,
            } => {
                let arity = arg_types.as_ref().map(|a| a.len());
                let exists = catalog.functions.iter().any(|f| {
                    f.name
                        .eq_ignore_ascii_case(&vazi_catalog::normalize_qualified(&name))
                        && arity.map(|a| a == f.args.len()).unwrap_or(true)
                });
                if !exists {
                    if if_exists {
                        return Ok(QueryResult::message(format!(
                            "NOTICE: function {name} does not exist, skipping"
                        )));
                    }
                    return Err(VaziError::invalid(format!(
                        "function {name} does not exist"
                    )));
                }
                self.db
                    .mutate_catalog_msg(&format!("drop function {name}"), |cat| {
                        cat.drop_function(&name, arity)
                    })?;
                Ok(QueryResult::message("DROP FUNCTION"))
            }
            Statement::ShowFunctions => {
                let mut rows: Vec<Vec<Value>> = catalog
                    .functions
                    .iter()
                    .map(|f| {
                        vec![
                            Value::Text(f.name.clone()),
                            Value::Text(
                                f.args
                                    .iter()
                                    .map(|(n, t)| format!("{n} {}", t.display()))
                                    .collect::<Vec<_>>()
                                    .join(", "),
                            ),
                            Value::Text(f.return_type.display()),
                            Value::Text(f.volatility.clone()),
                        ]
                    })
                    .collect();
                rows.extend(catalog.procedures.iter().map(|p| {
                    vec![
                        Value::Text(p.name.clone()),
                        Value::Text(
                            p.args
                                .iter()
                                .map(|(n, t)| format!("{n} {}", t.display()))
                                .collect::<Vec<_>>()
                                .join(", "),
                        ),
                        Value::Text("procedure".into()),
                        Value::Text("volatile".into()),
                    ]
                }));
                Ok(QueryResult {
                    columns: ["function", "arguments", "returns", "volatility"]
                        .iter()
                        .map(|c| c.to_string())
                        .collect(),
                    rows_affected: rows.len() as u64,
                    rows,
                    message: String::new(),
                })
            }
            Statement::CreateProcedure {
                name,
                replace,
                args,
                body,
            } => {
                let statements = match &body {
                    parser::ProcedureBody::SqlText(text) => parser::parse_all(text)?,
                    parser::ProcedureBody::Statements(stmts) => stmts.clone(),
                };
                advanced::validate_procedure_statements(&statements)?;
                let def = vazi_catalog::ProcedureDef {
                    name: name.clone(),
                    args: args.clone(),
                    body: statements.iter().map(statement_to_sql).collect(),
                };
                self.db
                    .mutate_catalog_msg(&format!("create procedure {name}"), |cat| {
                        cat.create_procedure(def.clone(), replace)
                    })?;
                Ok(QueryResult::message("CREATE PROCEDURE"))
            }
            Statement::DropProcedure { name, if_exists } => {
                let exists = catalog.procedures.iter().any(|p| {
                    p.name
                        .eq_ignore_ascii_case(&vazi_catalog::normalize_qualified(&name))
                });
                if !exists {
                    if if_exists {
                        return Ok(QueryResult::message(format!(
                            "NOTICE: procedure {name} does not exist, skipping"
                        )));
                    }
                    return Err(VaziError::invalid(format!(
                        "procedure {name} does not exist"
                    )));
                }
                self.db
                    .mutate_catalog_msg(&format!("drop procedure {name}"), |cat| {
                        cat.drop_procedure(&name)
                    })?;
                Ok(QueryResult::message("DROP PROCEDURE"))
            }
            Statement::Call { name, args } => self.exec_call(&name, &args, txn, catalog, params),
            Statement::ShowStats(table) => {
                let filter_id = match &table {
                    Some(name) => Some(
                        catalog
                            .table(name)
                            .ok_or_else(|| {
                                VaziError::new(
                                    ErrorCode::UndefinedTable,
                                    format!("table {name} does not exist"),
                                )
                            })?
                            .id,
                    ),
                    None => None,
                };
                let mut rows = Vec::new();
                for stats in &catalog.table_stats {
                    if filter_id.map(|id| stats.table_id != id).unwrap_or(false) {
                        continue;
                    }
                    let table_def = catalog.table_by_id(stats.table_id);
                    let table_name = table_def.map(|t| t.name.clone()).unwrap_or_default();
                    for (field_id, distinct_count, null_count) in &stats.columns {
                        let column_name = table_def
                            .and_then(|t| {
                                t.columns
                                    .iter()
                                    .find(|c| c.field_id == *field_id)
                                    .map(|c| c.name.clone())
                            })
                            .unwrap_or_default();
                        rows.push(vec![
                            Value::Text(table_name.clone()),
                            Value::Text(column_name),
                            Value::Int64(stats.row_count as i64),
                            Value::Int64(*null_count as i64),
                            Value::Int64(*distinct_count as i64),
                        ]);
                    }
                }
                Ok(QueryResult {
                    columns: [
                        "table",
                        "column",
                        "row_count",
                        "null_count",
                        "distinct_count",
                    ]
                    .iter()
                    .map(|c| c.to_string())
                    .collect(),
                    rows_affected: rows.len() as u64,
                    message: if rows.is_empty() {
                        "no statistics: run ANALYZE first".into()
                    } else {
                        String::new()
                    },
                    rows,
                })
            }
            other => Err(VaziError::invalid(format!(
                "statement not executable here: {other:?}"
            ))),
        }
    }

    /// CALL a SQL-bodied procedure. Body statements run as the caller
    /// (grants + RLS apply per statement) inside the caller's
    /// transaction; in autocommit mode the whole CALL is one
    /// transaction, so a failing body rolls back completely.
    fn exec_call(
        &mut self,
        name: &str,
        args: &[Expr],
        _txn: TxnId,
        catalog: &Catalog,
        params: &[Value],
    ) -> Result<QueryResult> {
        advanced::enter_call()?;
        let result = self.exec_call_inner(name, args, catalog, params);
        advanced::exit_call();
        result
    }

    fn exec_call_inner(
        &mut self,
        name: &str,
        args: &[Expr],
        catalog: &Catalog,
        params: &[Value],
    ) -> Result<QueryResult> {
        let def = catalog
            .procedure(name)
            .filter(|p| p.args.len() == args.len())
            .cloned()
            .ok_or_else(|| {
                VaziError::invalid(format!(
                    "procedure {name}({} argument(s)) does not exist",
                    args.len()
                ))
            })?;
        let mut values = Vec::with_capacity(args.len());
        for (arg, (_, ty)) in args.iter().zip(&def.args) {
            let value = query::eval(arg, None, None, params)?;
            values.push(advanced::coerce_typed(value, ty, name)?);
        }
        let mut statements = Vec::with_capacity(def.body.len());
        for text in &def.body {
            let parsed = parser::parse_all(text)?;
            for stmt in parsed {
                statements.push(advanced::substitute_in_statement(&stmt, &def.args));
            }
        }
        let own_txn = self.txn.is_none();
        if own_txn {
            self.execute_statement(Statement::Begin { isolation: None }, &[])?;
        }
        let mut last: Option<QueryResult> = None;
        let mut affected: u64 = 0;
        let mut outcome: Result<()> = Ok(());
        for stmt in statements {
            let is_select = matches!(stmt, Statement::Select(_));
            match self.execute_statement(stmt, &values) {
                Ok(result) => {
                    affected += result.rows_affected;
                    if is_select {
                        last = Some(result);
                    }
                }
                Err(e) => {
                    outcome = Err(e);
                    break;
                }
            }
        }
        if own_txn {
            if outcome.is_ok() {
                if let Err(e) = self.execute_statement(Statement::Commit, &[]) {
                    outcome = Err(e);
                }
            } else {
                let _ = self.execute_statement(Statement::Rollback, &[]);
            }
        }
        outcome?;
        match last {
            Some(result) => Ok(result),
            None => Ok(QueryResult {
                columns: Vec::new(),
                rows: Vec::new(),
                rows_affected: affected,
                message: "CALL".into(),
            }),
        }
    }

    /// CREATE TEMP TABLE: built in a cloned overlay catalog (so all
    /// constraint machinery is reused), then extracted into session
    /// state. The permanent catalog only advances its id counters
    /// (persisted, so ids are never reused after a crash) and holds
    /// any identity sequences under internal names.
    fn exec_create_temp_table(
        &mut self,
        name: &str,
        if_not_exists: bool,
        columns: &[ColumnSpec],
        constraints: &[parser::TableConstraint],
        on_commit_drop: bool,
        catalog: &Catalog,
    ) -> Result<QueryResult> {
        if self.temp_table(name).is_some() {
            if if_not_exists {
                return Ok(QueryResult::message(format!(
                    "NOTICE: relation {name} already exists, skipping"
                )));
            }
            return Err(VaziError::new(
                ErrorCode::ConstraintViolation,
                format!("relation {name} already exists"),
            ));
        }
        let internal = format!("__vazi_temp_{}_{}", std::process::id(), name);
        let mut overlay = catalog.clone();
        let mut specs: Vec<ColumnSpec> = columns.to_vec();
        for constraint in constraints {
            if let parser::TableConstraint::PrimaryKey(cols) = constraint {
                for spec in specs.iter_mut() {
                    if cols.iter().any(|c| c.eq_ignore_ascii_case(&spec.name)) {
                        spec.primary_key = true;
                        spec.nullable = false;
                    }
                }
            }
        }
        let new_columns = specs
            .iter()
            .map(column_spec_to_new)
            .collect::<Result<Vec<_>>>()?;
        let created = overlay.create_table(&internal, new_columns)?;
        apply_identity_options(&mut overlay, created.id, &specs)?;
        for col in &specs {
            if let Some(r) = &col.references {
                let ref_table = if r.table.eq_ignore_ascii_case(name) {
                    internal.clone()
                } else {
                    r.table.clone()
                };
                overlay.add_foreign_key(
                    &internal,
                    None,
                    std::slice::from_ref(&col.name),
                    &ref_table,
                    &r.column.clone().into_iter().collect::<Vec<_>>(),
                    r.on_delete,
                    r.on_update,
                )?;
            }
            if let Some((cname, expr)) = &col.check {
                overlay.add_check(&internal, cname.clone(), expr_string(expr))?;
            }
        }
        for constraint in constraints {
            match constraint {
                parser::TableConstraint::PrimaryKey(_) => {}
                parser::TableConstraint::Unique(cols) if cols.len() > 1 => {
                    let idx_name = format!("__temp{}_uq_{}", created.id, cols.join("_"));
                    overlay.create_index_multi(&idx_name, &internal, cols, true)?;
                }
                parser::TableConstraint::Unique(_) => {}
                parser::TableConstraint::ForeignKey {
                    name: fk_name,
                    columns: fk_cols,
                    ref_table,
                    ref_columns,
                    on_delete,
                    on_update,
                } => {
                    let ref_table = if ref_table.eq_ignore_ascii_case(name) {
                        internal.clone()
                    } else {
                        ref_table.clone()
                    };
                    overlay.add_foreign_key(
                        &internal,
                        fk_name.clone(),
                        fk_cols,
                        &ref_table,
                        ref_columns,
                        *on_delete,
                        *on_update,
                    )?;
                }
                parser::TableConstraint::Check {
                    name: chk_name,
                    expr,
                } => {
                    overlay.add_check(&internal, chk_name.clone(), expr_string(expr))?;
                }
            }
        }
        let mut table = overlay
            .tables
            .iter()
            .find(|t| t.id == created.id)
            .cloned()
            .unwrap();
        table.name = name.to_string();
        let mut indexes: Vec<vazi_catalog::IndexDef> = overlay
            .indexes
            .iter()
            .filter(|i| i.table_id == created.id)
            .cloned()
            .collect();
        for idx in indexes.iter_mut() {
            if !idx.name.starts_with("__temp") {
                idx.name = format!("__temp{}_{}", created.id, idx.name);
            }
        }
        {
            let mut meta = self.db.meta.lock().unwrap();
            meta.catalog.next_table_id = meta.catalog.next_table_id.max(overlay.next_table_id);
            meta.catalog.next_field_id = meta.catalog.next_field_id.max(overlay.next_field_id);
            meta.catalog.next_index_id = meta.catalog.next_index_id.max(overlay.next_index_id);
            meta.catalog.next_canonical_id = meta
                .catalog
                .next_canonical_id
                .max(overlay.next_canonical_id);
            for mut seq in overlay
                .sequences
                .iter()
                .filter(|s| s.owned_by.map(|(t, _)| t == created.id).unwrap_or(false))
                .cloned()
            {
                seq.name = format!("__temp{}_{}", created.id, seq.name);
                meta.catalog.sequences.retain(|s| s.name != seq.name);
                meta.catalog.sequences.push(seq);
            }
            self.db.persist_meta(&meta)?;
        }
        self.db.temp_table_ids.lock().unwrap().insert(created.id);
        let mut registered: Vec<u64> = Vec::new();
        for idx in &indexes {
            if idx.predicate_sql.is_none() && idx.expression_sql.is_none() {
                if let Err(e) = self.db.engine.try_register_index(EngineIndex {
                    id: idx.id,
                    name: idx.name.clone(),
                    table_id: idx.table_id,
                    fields: idx.field_ids.clone(),
                    unique: idx.unique,
                }) {
                    // The temp table is not installed in the session
                    // yet: unregister whatever this loop registered
                    // and release the temp-table id, then surface
                    // the failure instead of creating a table whose
                    // indexes silently do not exist.
                    for id in registered {
                        self.db.engine.unregister_index(id);
                    }
                    self.db.release_temp_table_id(created.id);
                    return Err(VaziError::new(
                        e.code,
                        format!(
                            "CREATE TEMP TABLE {name}: index {} (id {}) failed to register: {}",
                            idx.name, idx.id, e.message
                        ),
                    ));
                }
                registered.push(idx.id);
            }
        }
        self.temp_tables.push(TempTable {
            table,
            indexes,
            on_commit_drop,
        });
        Ok(QueryResult::message("CREATE TABLE"))
    }

    #[allow(clippy::too_many_arguments)]
    fn exec_create_temp_index(
        &mut self,
        name: &str,
        table_name: &str,
        columns: &[String],
        unique: bool,
        if_not_exists: bool,
        predicate: Option<&Expr>,
        expression: Option<&Expr>,
        include: &[String],
        txn: TxnId,
        catalog: &Catalog,
        params: &[Value],
    ) -> Result<QueryResult> {
        if catalog.indexes.iter().any(|i| {
            i.name
                .eq_ignore_ascii_case(&vazi_catalog::normalize_qualified(name))
        }) {
            if if_not_exists {
                return Ok(QueryResult::message(format!(
                    "NOTICE: index {name} already exists, skipping"
                )));
            }
            return Err(VaziError::invalid(format!("index {name} already exists")));
        }
        let pos = self
            .temp_tables
            .iter()
            .position(|t| t.table.name.eq_ignore_ascii_case(table_name))
            .unwrap();
        let table = self.temp_tables[pos].table.clone();
        let mut field_ids = Vec::new();
        for column in columns {
            let col = table.column(column).ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedColumn,
                    format!("column {column} does not exist on {table_name}"),
                )
            })?;
            field_ids.push(col.field_id);
        }
        let mut include_ids = Vec::new();
        for column in include {
            let col = table.column(column).ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedColumn,
                    format!("INCLUDE column {column} does not exist on {table_name}"),
                )
            })?;
            include_ids.push(col.field_id);
        }
        if field_ids.is_empty() {
            if let Some(expr) = expression {
                let mut refs = Vec::new();
                expr.column_refs(&mut refs);
                for (_, col_name) in refs {
                    if let Some(col) = table.column(&col_name) {
                        if !field_ids.contains(&col.field_id) {
                            field_ids.push(col.field_id);
                        }
                    }
                }
            }
        }
        if field_ids.is_empty() {
            return Err(VaziError::invalid(
                "index needs at least one column or expression",
            ));
        }
        if unique {
            let rows = self.db.engine.scan(txn, table.id)?;
            let mut seen = std::collections::HashSet::new();
            for (_, rec) in rows {
                if let Some(pred) = predicate {
                    let row = query::row_ctx(&table, &rec);
                    if !matches!(
                        query::eval(pred, Some(&row), None, params)?,
                        Value::Bool(true)
                    ) {
                        continue;
                    }
                }
                let values: Option<Vec<Value>> = if let Some(expr) = expression {
                    let row = query::row_ctx(&table, &rec);
                    let v = query::eval(expr, Some(&row), None, params)?;
                    if v == Value::Null {
                        None
                    } else {
                        Some(vec![v])
                    }
                } else {
                    field_ids
                        .iter()
                        .map(|fid| rec.get(*fid).cloned().filter(|v| *v != Value::Null))
                        .collect()
                };
                if let Some(values) = values {
                    let mut key = Vec::new();
                    for v in &values {
                        let c = vazi_txn::canonical_key(v);
                        key.extend_from_slice(&(c.len() as u32).to_le_bytes());
                        key.extend_from_slice(&c);
                    }
                    if !seen.insert(key) {
                        return Err(VaziError::new(
                            ErrorCode::DuplicateKey,
                            format!("could not create unique index {name}: duplicate key"),
                        ));
                    }
                }
            }
        }
        let def = vazi_catalog::IndexDef {
            id: self.db.alloc_index_id(),
            name: name.to_string(),
            table_id: table.id,
            field_id: field_ids[0],
            field_ids: field_ids.clone(),
            unique,
            predicate_sql: predicate.map(expr_string),
            expression_sql: expression.map(expr_string),
            include_field_ids: include_ids,
        };
        if def.predicate_sql.is_none() && def.expression_sql.is_none() {
            self.db
                .engine
                .try_register_index(EngineIndex {
                    id: def.id,
                    name: def.name.clone(),
                    table_id: def.table_id,
                    fields: def.field_ids.clone(),
                    unique: def.unique,
                })
                .map_err(|e| {
                    VaziError::new(
                        e.code,
                        format!(
                            "CREATE INDEX {name} on temp table {table_name}: index failed to register: {}",
                            e.message
                        ),
                    )
                })?;
        }
        self.temp_tables[pos].indexes.push(def);
        Ok(QueryResult::message("CREATE INDEX"))
    }

    #[allow(clippy::too_many_arguments)]
    fn exec_create_table_as(
        &mut self,
        name: &str,
        if_not_exists: bool,
        temp: bool,
        on_commit_drop: bool,
        column_names: Option<Vec<String>>,
        select: &SelectStmt,
        txn: TxnId,
        catalog: &Catalog,
        params: &[Value],
    ) -> Result<QueryResult> {
        let exists = if temp {
            self.temp_table(name).is_some()
        } else {
            Self::exact_relation_exists(catalog, name)
        };
        if exists {
            if if_not_exists {
                return Ok(QueryResult::message(format!(
                    "NOTICE: relation {name} already exists, skipping"
                )));
            }
            return Err(VaziError::new(
                ErrorCode::ConstraintViolation,
                format!("relation {name} already exists"),
            ));
        }
        if select.locking.is_some() {
            return Err(VaziError::invalid(
                "FOR UPDATE/FOR SHARE is not allowed in CREATE TABLE AS",
            ));
        }
        let (result, _) =
            execute_select(&self.db, txn, catalog, select, params, self.pinned_revision)?;
        let names = match column_names {
            Some(names) => {
                if names.len() != result.columns.len() {
                    return Err(VaziError::invalid(format!(
                        "CREATE TABLE AS declares {} columns but the query returns {}",
                        names.len(),
                        result.columns.len()
                    )));
                }
                names
            }
            None => result.columns.clone(),
        };
        let mut seen = Vec::new();
        for n in &names {
            if seen.iter().any(|x: &String| x.eq_ignore_ascii_case(n)) {
                return Err(VaziError::invalid(format!(
                    "duplicate column name {n} in CREATE TABLE AS"
                )));
            }
            seen.push(n.clone());
        }
        let specs: Vec<ColumnSpec> = names
            .iter()
            .enumerate()
            .map(|(i, col_name)| {
                let ty = result
                    .rows
                    .iter()
                    .map(|row| &row[i])
                    .find(|v| **v != Value::Null)
                    .map(infer_sql_type)
                    .unwrap_or(vazi_catalog::SqlType::Text);
                ColumnSpec {
                    name: col_name.clone(),
                    ty,
                    nullable: true,
                    primary_key: false,
                    unique: false,
                    default: None,
                    references: None,
                    check: None,
                    generated: None,
                    identity: false,
                    identity_always: false,
                    identity_start: None,
                    identity_increment: None,
                }
            })
            .collect();
        let count = result.rows.len() as u64;
        if temp {
            self.exec_create_temp_table(name, false, &specs, &[], on_commit_drop, catalog)?;
        } else {
            let new_columns = specs
                .iter()
                .map(column_spec_to_new)
                .collect::<Result<Vec<_>>>()?;
            self.db
                .mutate_catalog_msg(&format!("create table {name} as select"), |cat| {
                    cat.create_table(name, new_columns).map(|_| ())
                })?;
        }
        if !temp {
            // Own DDL advances the pin so the freshly created table is
            // visible to the insert below (outer DDL handling also does
            // this after the statement).
            self.pinned_revision = self.db.active_revision_id();
        }
        if !result.rows.is_empty() {
            let fresh_catalog = self.session_catalog();
            let rows: Vec<Vec<Expr>> = result
                .rows
                .into_iter()
                .map(|row| row.into_iter().map(Expr::Literal).collect())
                .collect();
            self.exec_insert(
                InsertArgs {
                    table: name,
                    columns: Some(names),
                    rows,
                    select: None,
                    returning: None,
                    on_conflict: None,
                },
                txn,
                &fresh_catalog,
                params,
            )?;
        }
        Ok(QueryResult::affected(count, format!("SELECT {count}")))
    }

    fn exec_truncate(
        &mut self,
        tables: &[String],
        restart_identity: bool,
        cascade: bool,
        txn: TxnId,
        catalog: &Catalog,
    ) -> Result<QueryResult> {
        let mut targets: Vec<TableDef> = Vec::new();
        for name in tables {
            let table = catalog.table(name).cloned().ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedTable,
                    format!("table {name} does not exist"),
                )
            })?;
            if catalog.is_partitioned(table.id) {
                for part in catalog.partitions_of(table.id) {
                    if part.child_table_id != 0 {
                        if let Some(child) =
                            catalog.tables.iter().find(|t| t.id == part.child_table_id)
                        {
                            targets.push(child.clone());
                        }
                    }
                }
            } else {
                targets.push(table);
            }
        }
        // TRUNCATE would bypass row policies: a non-admin identity
        // may not truncate an RLS-enabled table (Postgres denies it
        // too unless the user owns the table / bypasses RLS).
        if let Some((user, false)) = self.identity() {
            for name in tables {
                if let Some(table) = catalog.table(name) {
                    if catalog.rls_enabled(table.id)
                        || catalog
                            .rls_owner(table.id)
                            .map(|owner| catalog.rls_enabled(owner))
                            .unwrap_or(false)
                    {
                        return Err(VaziError::new(
                            ErrorCode::PermissionDenied,
                            format!(
                                "permission denied for table {}: row-level security is enabled (TRUNCATE would bypass policies for user {user})",
                                table.name
                            ),
                        ));
                    }
                }
            }
        }
        loop {
            let mut added = false;
            for other in &catalog.tables {
                if targets.iter().any(|t| t.id == other.id) {
                    continue;
                }
                for fk in &other.foreign_keys {
                    if targets.iter().any(|t| t.id == fk.ref_table_id) {
                        if !cascade {
                            return Err(VaziError::new(
                                ErrorCode::ConstraintViolation,
                                format!(
                                    "cannot truncate table {}: foreign key {} on {} references it (use TRUNCATE .. CASCADE)",
                                    catalog
                                        .table_by_id(fk.ref_table_id)
                                        .map(|t| t.name.clone())
                                        .unwrap_or_default(),
                                    fk.name,
                                    other.name
                                ),
                            ));
                        }
                        targets.push(other.clone());
                        added = true;
                        break;
                    }
                }
            }
            if !added {
                break;
            }
        }
        // Row/statement DELETE triggers do not fire for TRUNCATE
        // (Postgres semantics; there are no TRUNCATE triggers here).
        for table in &targets {
            let rows = self.db.engine.scan(txn, table.id)?;
            for (row_id, record) in rows {
                self.db
                    .check_row_write_lock(txn, table.id, row_id, &table.name)?;
                self.db.engine.delete(txn, table.id, row_id)?;
                self.capture_change(table, ChangeOp::Delete, row_id, &record);
            }
        }
        if restart_identity {
            let ids: Vec<u64> = targets.iter().map(|t| t.id).collect();
            let mut meta = self.db.meta.lock().unwrap();
            let mut changed = false;
            for seq in meta.catalog.sequences.iter_mut() {
                if seq.owned_by.map(|(t, _)| ids.contains(&t)).unwrap_or(false) {
                    seq.current = seq.start;
                    seq.called = false;
                    changed = true;
                }
            }
            if changed {
                self.db.persist_meta(&meta)?;
            }
        }
        Ok(QueryResult::message("TRUNCATE TABLE"))
    }

    fn exec_alter(
        &mut self,
        name: &str,
        action: AlterAction,
        txn: TxnId,
        catalog: &Catalog,
    ) -> Result<QueryResult> {
        if self.temp_table(name).is_some() {
            return self.exec_alter_temp(name, action, txn, catalog);
        }
        let table = catalog.table(name).ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedTable,
                format!("table {name} does not exist"),
            )
        })?;
        match action {
            AlterAction::SetRowLevelSecurity { enabled } => {
                let table_id = table.id;
                self.db.mutate_catalog_msg(
                    &format!(
                        "{} row level security on {name}",
                        if enabled { "enable" } else { "disable" }
                    ),
                    |cat| {
                        cat.set_rls(table_id, enabled);
                        Ok(())
                    },
                )?;
                Ok(QueryResult::message("ALTER TABLE"))
            }
            AlterAction::SetSchema { schema } => {
                let bare = vazi_catalog::split_qualified(&table.name).1.to_string();
                let new_name = if schema.eq_ignore_ascii_case("public") {
                    bare
                } else {
                    format!("{schema}.{bare}")
                };
                let old_name = table.name.clone();
                self.db
                    .mutate_catalog_msg(&format!("set schema {name} to {schema}"), |cat| {
                        cat.check_object_schema(&new_name)?;
                        cat.rename_table(&old_name, &new_name)
                    })?;
                Ok(QueryResult::message("ALTER TABLE"))
            }
            AlterAction::AddColumn(spec) => {
                let new_col = column_spec_to_new(&spec)?;
                let existing = self.db.engine.scan(txn, table.id)?;
                if !new_col.nullable
                    && new_col.default.is_none()
                    && new_col.default_expr.is_none()
                    && !existing.is_empty()
                {
                    return Err(VaziError::new(
                        ErrorCode::ConstraintViolation,
                        format!(
                            "column {} of relation {name} contains null values (NOT NULL without DEFAULT on non-empty table)",
                            new_col.name
                        ),
                    ));
                }
                if (new_col.unique || new_col.primary_key)
                    && existing.len() > 1
                    && new_col
                        .default
                        .as_ref()
                        .map(|v| *v != Value::Null)
                        .unwrap_or(false)
                {
                    return Err(VaziError::new(
                        ErrorCode::DuplicateKey,
                        "adding a unique column with a constant default to a multi-row table would duplicate keys",
                    ));
                }
                let identity_spec = spec.clone();
                let table_id = table.id;
                let def = self.db.mutate_catalog_msg(
                    &format!("add column {name}.{}", new_col.name),
                    |cat| {
                        let def = cat.add_column(name, new_col.clone())?;
                        apply_identity_options(cat, table_id, &[identity_spec])?;
                        Ok(def)
                    },
                )?;
                // Backfill default/identity/generated into existing rows
                // (participates in txn).
                if def.default.is_some()
                    || def.default_expr.is_some()
                    || def.identity
                    || def.generated_expr.is_some()
                {
                    for (row_id, mut rec) in existing {
                        if def.generated_expr.is_none() {
                            let v = default_value_db(&self.db, table, &def)?;
                            rec.fields.insert(def.field_id, value::coerce(v, &def)?);
                        }
                        self.compute_generated(table, &mut rec, &[])?;
                        self.db.engine.update(txn, table.id, row_id, rec)?;
                    }
                }
                Ok(QueryResult::message("ALTER TABLE"))
            }
            AlterAction::RenameColumn { old, new } => {
                // CHECK expressions reference columns by name; renaming a
                // column used by one would silently break it.
                for check in &table.checks {
                    if let Ok(expr) = parser::parse_expr_only(&check.expr_sql) {
                        let mut refs = Vec::new();
                        expr.column_refs(&mut refs);
                        if refs.iter().any(|(_, c)| c.eq_ignore_ascii_case(&old)) {
                            return Err(VaziError::new(
                                ErrorCode::ConstraintViolation,
                                format!(
                                    "cannot rename column {old}: check constraint {} depends on it",
                                    check.name
                                ),
                            ));
                        }
                    }
                }
                self.db
                    .mutate_catalog_msg(&format!("rename column {name}.{old} to {new}"), |cat| {
                        cat.rename_column(name, &old, &new)
                    })?;
                Ok(QueryResult::message("ALTER TABLE"))
            }
            AlterAction::DropColumn { name: col } => {
                if let Some(column) = table.column(&col) {
                    let fid = column.field_id;
                    for fk in &table.foreign_keys {
                        if fk.columns.contains(&fid) {
                            return Err(VaziError::new(
                                ErrorCode::ConstraintViolation,
                                format!(
                                    "cannot drop column {col}: foreign key {} depends on it",
                                    fk.name
                                ),
                            ));
                        }
                    }
                    for other in &catalog.tables {
                        for fk in &other.foreign_keys {
                            if fk.ref_table_id == table.id && fk.ref_columns.contains(&fid) {
                                return Err(VaziError::new(
                                    ErrorCode::ConstraintViolation,
                                    format!(
                                        "cannot drop column {col}: foreign key {} on {} depends on it",
                                        fk.name, other.name
                                    ),
                                ));
                            }
                        }
                    }
                    for check in &table.checks {
                        if let Ok(expr) = parser::parse_expr_only(&check.expr_sql) {
                            let mut refs = Vec::new();
                            expr.column_refs(&mut refs);
                            if refs.iter().any(|(_, c)| c.eq_ignore_ascii_case(&col)) {
                                return Err(VaziError::new(
                                    ErrorCode::ConstraintViolation,
                                    format!(
                                        "cannot drop column {col}: check constraint {} depends on it",
                                        check.name
                                    ),
                                ));
                            }
                        }
                    }
                }
                self.db
                    .mutate_catalog_msg(&format!("drop column {name}.{col}"), |cat| {
                        cat.drop_column(name, &col)
                    })?;
                Ok(QueryResult::message("ALTER TABLE"))
            }
            AlterAction::RenameTable { new } => {
                self.db
                    .mutate_catalog_msg(&format!("rename table {name} to {new}"), |cat| {
                        cat.rename_table(name, &new)
                    })?;
                Ok(QueryResult::message("ALTER TABLE"))
            }
            AlterAction::ChangeColumnType { name: col, ty } => {
                let msg = format!("alter {name}.{col} type to {}", ty.display());
                self.db.mutate_catalog_msg(&msg, |cat| {
                    cat.change_column_type(name, &col, ty.clone())
                })?;
                Ok(QueryResult::message(
                    "ALTER TABLE (identity kept; transform_required flagged in new schema revision, stored values not rewritten)",
                ))
            }
            action @ (AlterAction::AddConstraint(_)
            | AlterAction::DropConstraint { .. }
            | AlterAction::SetNotNull { .. }
            | AlterAction::DropNotNull { .. }
            | AlterAction::SetDefault { .. }
            | AlterAction::DropDefault { .. }) => {
                self.validate_alter_data(table, &action, txn, catalog)?;
                let action_clone = action.clone();
                let table_name = name.to_string();
                self.db
                    .mutate_catalog_msg(&format!("alter table {name}"), |cat| {
                        apply_alter_constraint(cat, &table_name, &action_clone)
                    })?;
                Ok(QueryResult::message("ALTER TABLE"))
            }
        }
    }

    /// Validate existing data before ADD CONSTRAINT / SET NOT NULL.
    fn validate_alter_data(
        &mut self,
        table: &TableDef,
        action: &AlterAction,
        txn: TxnId,
        catalog: &Catalog,
    ) -> Result<()> {
        let rows = self.db.engine.scan(txn, table.id)?;
        match action {
            AlterAction::SetNotNull { name: col } => {
                let column = table.column(col).ok_or_else(|| {
                    VaziError::new(
                        ErrorCode::UndefinedColumn,
                        format!("column {col} does not exist on {}", table.name),
                    )
                })?;
                if rows
                    .iter()
                    .any(|(_, rec)| matches!(rec.get(column.field_id), None | Some(Value::Null)))
                {
                    return Err(VaziError::new(
                        ErrorCode::ConstraintViolation,
                        format!(
                            "column {col} of relation {} contains null values",
                            table.name
                        ),
                    ));
                }
            }
            AlterAction::DropNotNull { name: col } => {
                let column = table.column(col).ok_or_else(|| {
                    VaziError::new(
                        ErrorCode::UndefinedColumn,
                        format!("column {col} does not exist on {}", table.name),
                    )
                })?;
                if column.primary_key {
                    return Err(VaziError::new(
                        ErrorCode::ConstraintViolation,
                        format!("column {col} is a primary key and cannot be nullable"),
                    ));
                }
            }
            AlterAction::SetDefault { name: col, .. } | AlterAction::DropDefault { name: col } => {
                if table.column(col).is_none() {
                    return Err(VaziError::new(
                        ErrorCode::UndefinedColumn,
                        format!("column {col} does not exist on {}", table.name),
                    ));
                }
            }
            AlterAction::AddConstraint(constraint) => match constraint {
                parser::TableConstraint::Check { name: cname, expr } => {
                    let mut refs = Vec::new();
                    expr.column_refs(&mut refs);
                    for (_, col) in refs {
                        if table.column(&col).is_none() {
                            return Err(VaziError::new(
                                ErrorCode::UndefinedColumn,
                                format!("column {col} does not exist on {}", table.name),
                            ));
                        }
                    }
                    for (_, rec) in &rows {
                        let ctx = query::row_ctx(table, rec);
                        let v = eval_resolved(
                            &self.db,
                            txn,
                            catalog,
                            expr,
                            Some(&ctx),
                            None,
                            &[],
                            self.pinned_revision,
                            &Sources::new(),
                        )?;
                        if query::truthy(&v)? == Some(false) {
                            return Err(VaziError::new(
                                ErrorCode::ConstraintViolation,
                                format!(
                                    "check constraint {} is violated by existing data in {}",
                                    cname.as_deref().unwrap_or("(unnamed)"),
                                    table.name
                                ),
                            ));
                        }
                    }
                }
                parser::TableConstraint::PrimaryKey(cols)
                | parser::TableConstraint::Unique(cols) => {
                    let is_pk = matches!(constraint, parser::TableConstraint::PrimaryKey(_));
                    if is_pk && table.pk_column().is_some() {
                        return Err(VaziError::invalid(format!(
                            "table {} already has a primary key",
                            table.name
                        )));
                    }
                    let mut field_ids = Vec::new();
                    for col in cols {
                        let column = table.column(col).ok_or_else(|| {
                            VaziError::new(
                                ErrorCode::UndefinedColumn,
                                format!("column {col} does not exist on {}", table.name),
                            )
                        })?;
                        field_ids.push(column.field_id);
                    }
                    let mut seen = std::collections::HashSet::new();
                    for (_, rec) in &rows {
                        let values: Vec<Value> = field_ids
                            .iter()
                            .map(|fid| rec.get(*fid).cloned().unwrap_or(Value::Null))
                            .collect();
                        if values.contains(&Value::Null) {
                            if is_pk {
                                return Err(VaziError::new(
                                    ErrorCode::ConstraintViolation,
                                    format!(
                                        "primary key columns of {} contain null values",
                                        table.name
                                    ),
                                ));
                            }
                            continue;
                        }
                        let mut key = Vec::new();
                        for v in &values {
                            let c = vazi_txn::canonical_key(v);
                            key.extend_from_slice(&(c.len() as u32).to_le_bytes());
                            key.extend_from_slice(&c);
                        }
                        if !seen.insert(key) {
                            return Err(VaziError::new(
                                ErrorCode::DuplicateKey,
                                format!(
                                    "could not create {} on {}: duplicate key ({})",
                                    if is_pk {
                                        "primary key"
                                    } else {
                                        "unique constraint"
                                    },
                                    table.name,
                                    values
                                        .iter()
                                        .map(format_value)
                                        .collect::<Vec<_>>()
                                        .join(", ")
                                ),
                            ));
                        }
                    }
                }
                parser::TableConstraint::ForeignKey {
                    name: fk_name,
                    columns: fk_cols,
                    ref_table,
                    ref_columns,
                    ..
                } => {
                    // Structural validation (ref key etc.) happens in
                    // add_foreign_key; here validate existing rows.
                    let ref_def = catalog.table(ref_table).cloned().ok_or_else(|| {
                        VaziError::new(
                            ErrorCode::UndefinedTable,
                            format!("referenced table {ref_table} does not exist"),
                        )
                    })?;
                    let ref_cols: Vec<String> = if ref_columns.is_empty() {
                        ref_def
                            .pk_columns()
                            .iter()
                            .map(|c| c.name.clone())
                            .collect()
                    } else {
                        ref_columns.clone()
                    };
                    let mut child_ids = Vec::new();
                    for col in fk_cols {
                        child_ids.push(
                            table
                                .column(col)
                                .ok_or_else(|| {
                                    VaziError::new(
                                        ErrorCode::UndefinedColumn,
                                        format!("column {col} does not exist on {}", table.name),
                                    )
                                })?
                                .field_id,
                        );
                    }
                    let mut ref_ids = Vec::new();
                    for col in &ref_cols {
                        ref_ids.push(
                            ref_def
                                .column(col)
                                .ok_or_else(|| {
                                    VaziError::new(
                                        ErrorCode::UndefinedColumn,
                                        format!("column {col} does not exist on {ref_table}"),
                                    )
                                })?
                                .field_id,
                        );
                    }
                    let parents = self.db.engine.scan(txn, ref_def.id)?;
                    for (_, rec) in &rows {
                        let values: Vec<Value> = child_ids
                            .iter()
                            .map(|fid| rec.get(*fid).cloned().unwrap_or(Value::Null))
                            .collect();
                        if values.contains(&Value::Null) {
                            continue;
                        }
                        let found = parents.iter().any(|(_, parent)| {
                            ref_ids.iter().zip(values.iter()).all(|(fid, v)| {
                                parent
                                    .get(*fid)
                                    .map(|pv| vazi_txn::values_equal(pv, v))
                                    .unwrap_or(false)
                            })
                        });
                        if !found {
                            return Err(VaziError::new(
                                ErrorCode::ConstraintViolation,
                                format!(
                                    "foreign key constraint {} is violated by existing data in {}: key ({}) is not present in {}",
                                    fk_name.as_deref().unwrap_or("(unnamed)"),
                                    table.name,
                                    values
                                        .iter()
                                        .map(format_value)
                                        .collect::<Vec<_>>()
                                        .join(", "),
                                    ref_table
                                ),
                            ));
                        }
                    }
                }
            },
            _ => {}
        }
        Ok(())
    }

    /// ALTER TABLE on a TEMP table: mutate an overlay clone, extract
    /// the temp definition back into session state.
    fn exec_alter_temp(
        &mut self,
        name: &str,
        action: AlterAction,
        txn: TxnId,
        catalog: &Catalog,
    ) -> Result<QueryResult> {
        let pos = self
            .temp_tables
            .iter()
            .position(|t| t.table.name.eq_ignore_ascii_case(name))
            .unwrap();
        let table = self.temp_tables[pos].table.clone();
        let old_index_ids: Vec<u64> = self.temp_tables[pos].indexes.iter().map(|i| i.id).collect();
        let mut overlay = catalog.clone();
        let mut backfill: Option<ColumnDef> = None;
        match &action {
            AlterAction::AddColumn(spec) => {
                let new_col = column_spec_to_new(spec)?;
                let existing = self.db.engine.scan(txn, table.id)?;
                if !new_col.nullable
                    && new_col.default.is_none()
                    && new_col.default_expr.is_none()
                    && !existing.is_empty()
                {
                    return Err(VaziError::new(
                        ErrorCode::ConstraintViolation,
                        format!(
                            "column {} of relation {name} contains null values",
                            new_col.name
                        ),
                    ));
                }
                let def = overlay.add_column(name, new_col)?;
                apply_identity_options(&mut overlay, table.id, std::slice::from_ref(spec))?;
                backfill = Some(def);
            }
            AlterAction::RenameColumn { old, new } => {
                overlay.rename_column(name, old, new)?;
            }
            AlterAction::DropColumn { name: col } => {
                overlay.drop_column(name, col)?;
            }
            AlterAction::RenameTable { new } => {
                if self.temp_table(new).is_some() {
                    return Err(VaziError::invalid(format!("table {new} already exists")));
                }
                // Overlay rename would collide with a shadowed
                // permanent table; rename the temp def directly.
                let t = overlay
                    .tables
                    .iter_mut()
                    .find(|t| t.id == table.id)
                    .unwrap();
                t.name = new.clone();
            }
            AlterAction::ChangeColumnType { name: col, ty } => {
                overlay.change_column_type(name, col, ty.clone())?;
            }
            action @ (AlterAction::AddConstraint(_)
            | AlterAction::DropConstraint { .. }
            | AlterAction::SetNotNull { .. }
            | AlterAction::DropNotNull { .. }
            | AlterAction::SetDefault { .. }
            | AlterAction::DropDefault { .. }) => {
                self.validate_alter_data(&table, action, txn, catalog)?;
                apply_alter_constraint(&mut overlay, name, action)?;
            }
            AlterAction::SetRowLevelSecurity { .. } | AlterAction::SetSchema { .. } => {
                return Err(VaziError::invalid(
                    "row-level security / SET SCHEMA do not apply to TEMP tables",
                ));
            }
        }
        let new_table = overlay
            .tables
            .iter()
            .find(|t| t.id == table.id)
            .cloned()
            .unwrap();
        let new_indexes: Vec<vazi_catalog::IndexDef> = overlay
            .indexes
            .iter()
            .filter(|i| i.table_id == table.id)
            .cloned()
            .collect();
        {
            let mut meta = self.db.meta.lock().unwrap();
            meta.catalog.next_table_id = meta.catalog.next_table_id.max(overlay.next_table_id);
            meta.catalog.next_field_id = meta.catalog.next_field_id.max(overlay.next_field_id);
            meta.catalog.next_index_id = meta.catalog.next_index_id.max(overlay.next_index_id);
            meta.catalog.next_canonical_id = meta
                .catalog
                .next_canonical_id
                .max(overlay.next_canonical_id);
            for mut seq in overlay
                .sequences
                .iter()
                .filter(|s| s.owned_by.map(|(t, _)| t == table.id).unwrap_or(false))
                .cloned()
            {
                if !seq.name.starts_with("__temp") {
                    seq.name = format!("__temp{}_{}", table.id, seq.name);
                }
                meta.catalog.sequences.retain(|s| s.name != seq.name);
                meta.catalog.sequences.push(seq);
            }
            self.db.persist_meta(&meta)?;
        }
        for id in &old_index_ids {
            if !new_indexes.iter().any(|i| i.id == *id) {
                self.db.engine.unregister_index(*id);
            }
        }
        let mut register_error: Option<VaziError> = None;
        for idx in &new_indexes {
            if idx.predicate_sql.is_none() && idx.expression_sql.is_none() {
                if let Err(e) = self.db.engine.try_register_index(EngineIndex {
                    id: idx.id,
                    name: idx.name.clone(),
                    table_id: idx.table_id,
                    fields: idx.field_ids.clone(),
                    unique: idx.unique,
                }) {
                    // Keep registering the rest and install the new
                    // session state below (the catalog-side ids are
                    // already persisted), then surface the first
                    // failure: returning early here would leave the
                    // session describing the pre-ALTER table while
                    // the engine holds a mix of old/new indexes.
                    if register_error.is_none() {
                        register_error = Some(VaziError::new(
                            e.code,
                            format!(
                                "ALTER TABLE {name}: index {} (id {}) failed to register: {}",
                                idx.name, idx.id, e.message
                            ),
                        ));
                    }
                }
            }
        }
        self.temp_tables[pos].table = new_table.clone();
        self.temp_tables[pos].indexes = new_indexes;
        if let Some(e) = register_error {
            return Err(e);
        }
        if let Some(def) = backfill {
            if def.default.is_some()
                || def.default_expr.is_some()
                || def.identity
                || def.generated_expr.is_some()
            {
                let existing = self.db.engine.scan(txn, table.id)?;
                for (row_id, mut rec) in existing {
                    if def.generated_expr.is_none() {
                        let v = default_value_db(&self.db, &new_table, &def)?;
                        rec.fields.insert(def.field_id, value::coerce(v, &def)?);
                    }
                    self.compute_generated(&new_table, &mut rec, &[])?;
                    self.db.engine.update(txn, table.id, row_id, rec)?;
                }
            }
        }
        Ok(QueryResult::message("ALTER TABLE"))
    }

    /// Phase 6 write projection: session-revision row -> canonical stored
    /// row, enforcing compatibility rules + lossy policy for touched fields.
    fn project_write(
        &self,
        table: &TableDef,
        record: Record,
        touched: &HashSet<vazi_core::FieldId>,
    ) -> Result<Record> {
        let compat = self.db.compat_snapshot();
        let canonical = compat.effective_canonical(self.db.active_revision_id());
        let session_revision = self.pinned_revision.or(canonical);
        if let Some(rev) = session_revision {
            compat::check_write(&compat, table.id, &table.name, rev, touched)?;
        }
        match (session_revision, canonical) {
            (Some(session), Some(canon)) if session != canon => compat::project_row(
                &compat,
                table.id,
                &record,
                session,
                canon,
                compat::ProjectionMode::Write,
            ),
            _ => Ok(record),
        }
    }

    /// MVCC write-write conflicts (including concurrent old/new revision
    /// writes to the same canonical property) surface as a clear error;
    /// nothing is silently overwritten (first committer wins / no-wait
    /// row lock). Add revision context to the engine's error.
    fn write_conflict_context(&self, e: VaziError, table: &TableDef) -> VaziError {
        if matches!(
            e.code,
            ErrorCode::LockConflict | ErrorCode::SerializationFailure
        ) {
            VaziError::new(
                e.code,
                format!(
                    "write conflict on {} from schema revision {}: {} (concurrent write to the same row/canonical property; retry the transaction)",
                    table.name,
                    self.pinned_revision
                        .map(|r| r.0.to_string())
                        .unwrap_or_else(|| "-".into()),
                    e.message
                ),
            )
        } else {
            e
        }
    }

    /// Evaluate CHECK constraints against a candidate row image.
    fn enforce_checks(
        &self,
        table: &TableDef,
        record: &Record,
        txn: TxnId,
        catalog: &Catalog,
        params: &[Value],
    ) -> Result<()> {
        if table.checks.is_empty() {
            return Ok(());
        }
        let plan = TablePlan::simple(table.clone(), table.name.clone());
        let ctx = materialize(&plan, record);
        for check in &table.checks {
            let expr = parser::parse_expr_only(&check.expr_sql)?;
            let value = eval_resolved(
                &self.db,
                txn,
                catalog,
                &expr,
                Some(&ctx),
                None,
                params,
                self.pinned_revision,
                &Sources::new(),
            )?;
            if query::truthy(&value)? == Some(false) {
                return Err(VaziError::new(
                    ErrorCode::ConstraintViolation,
                    format!(
                        "new row for relation \"{}\" violates check constraint \"{}\"",
                        table.name, check.name
                    ),
                ));
            }
        }
        Ok(())
    }

    /// FK child-side enforcement: referenced tuple must exist (any NULL
    /// component skips the check, SQL semantics).
    fn enforce_fk_child(
        &self,
        table: &TableDef,
        record: &Record,
        txn: TxnId,
        catalog: &Catalog,
    ) -> Result<()> {
        for fk in &table.foreign_keys {
            let mut values = Vec::new();
            let mut skip = false;
            for fid in &fk.columns {
                match record.get(*fid) {
                    Some(Value::Null) | None => {
                        skip = true;
                        break;
                    }
                    Some(v) => values.push(v.clone()),
                }
            }
            if skip {
                continue;
            }
            let ref_table = catalog
                .tables
                .iter()
                .find(|t| t.id == fk.ref_table_id)
                .ok_or_else(|| {
                    VaziError::internal(format!(
                        "foreign key {} references a dropped table",
                        fk.name
                    ))
                })?;
            let parents = self.db.engine.scan(txn, ref_table.id)?;
            let found = parents.iter().any(|(_, parent)| {
                fk.ref_columns.iter().zip(values.iter()).all(|(fid, v)| {
                    parent
                        .get(*fid)
                        .map(|pv| vazi_txn::values_equal(pv, v))
                        .unwrap_or(false)
                })
            });
            if !found {
                return Err(VaziError::new(
                    ErrorCode::ConstraintViolation,
                    format!(
                        "insert or update on table \"{}\" violates foreign key constraint \"{}\": key ({}) is not present in table \"{}\"",
                        table.name,
                        fk.name,
                        values.iter().map(format_value).collect::<Vec<_>>().join(", "),
                        ref_table.name
                    ),
                ));
            }
        }
        Ok(())
    }

    /// FK parent-side enforcement for DELETE (new_key=None) and for UPDATE
    /// of a referenced key (new_key=Some). Applies RESTRICT / CASCADE /
    /// SET NULL recursively with a cycle guard.
    #[allow(clippy::too_many_arguments, clippy::only_used_in_recursion)]
    fn enforce_fk_parent(
        &mut self,
        table: &TableDef,
        old_record: &Record,
        new_record: Option<&Record>,
        txn: TxnId,
        catalog: &Catalog,
        params: &[Value],
        depth: usize,
    ) -> Result<()> {
        if depth > 32 {
            return Err(VaziError::new(
                ErrorCode::ConstraintViolation,
                "foreign key cascade nesting too deep (cycle?)",
            ));
        }
        for child in &catalog.tables {
            for fk in &child.foreign_keys {
                if fk.ref_table_id != table.id {
                    continue;
                }
                let old_key: Option<Vec<Value>> = fk
                    .ref_columns
                    .iter()
                    .map(|fid| old_record.get(*fid).cloned().filter(|v| *v != Value::Null))
                    .collect();
                let Some(old_key) = old_key else { continue };
                let (action, new_key) = match new_record {
                    None => (fk.on_delete, None),
                    Some(new_rec) => {
                        let new_key: Option<Vec<Value>> = fk
                            .ref_columns
                            .iter()
                            .map(|fid| new_rec.get(*fid).cloned())
                            .collect();
                        let Some(new_key) = new_key else { continue };
                        if new_key
                            .iter()
                            .zip(old_key.iter())
                            .all(|(a, b)| vazi_txn::values_equal(a, b))
                        {
                            continue; // referenced key unchanged
                        }
                        (fk.on_update, Some(new_key))
                    }
                };
                // Find referencing child rows.
                let child_rows = self.db.engine.scan(txn, child.id)?;
                let referencing: Vec<(u64, Record)> = child_rows
                    .into_iter()
                    .filter(|(_, rec)| {
                        fk.columns.iter().zip(old_key.iter()).all(|(fid, v)| {
                            rec.get(*fid)
                                .map(|cv| vazi_txn::values_equal(cv, v))
                                .unwrap_or(false)
                        })
                    })
                    .collect();
                if referencing.is_empty() {
                    continue;
                }
                match action {
                    vazi_catalog::FkAction::Restrict => {
                        return Err(VaziError::new(
                            ErrorCode::ConstraintViolation,
                            format!(
                                "update or delete on table \"{}\" violates foreign key constraint \"{}\" on table \"{}\"",
                                table.name, fk.name, child.name
                            ),
                        ));
                    }
                    vazi_catalog::FkAction::Cascade => {
                        for (row_id, child_rec) in referencing {
                            self.db
                                .check_row_write_lock(txn, child.id, row_id, &child.name)?;
                            match &new_key {
                                None => {
                                    // Recurse: deleting the child may itself
                                    // be referenced by grandchildren.
                                    let child_clone = child.clone();
                                    if !self.fire_triggers(
                                        &child_clone,
                                        parser::TriggerTiming::Before,
                                        parser::TriggerEvent::Delete,
                                        Some(&child_rec),
                                        None,
                                        None,
                                        txn,
                                        catalog,
                                        params,
                                    )? {
                                        return Err(VaziError::new(
                                            ErrorCode::ConstraintViolation,
                                            format!(
                                                "BEFORE DELETE trigger RETURN NULL cannot skip foreign key cascade {} on {}",
                                                fk.name, child.name
                                            ),
                                        ));
                                    }
                                    self.enforce_fk_parent(
                                        &child_clone,
                                        &child_rec,
                                        None,
                                        txn,
                                        catalog,
                                        params,
                                        depth + 1,
                                    )?;
                                    self.db.engine.delete(txn, child.id, row_id)?;
                                    self.capture_change(
                                        &child_clone,
                                        ChangeOp::Delete,
                                        row_id,
                                        &child_rec,
                                    );
                                    self.fire_triggers(
                                        &child_clone,
                                        parser::TriggerTiming::After,
                                        parser::TriggerEvent::Delete,
                                        Some(&child_rec),
                                        None,
                                        None,
                                        txn,
                                        catalog,
                                        params,
                                    )?;
                                }
                                Some(new_key) => {
                                    let mut updated = child_rec.clone();
                                    for (fid, v) in fk.columns.iter().zip(new_key.iter()) {
                                        updated.fields.insert(*fid, v.clone());
                                    }
                                    let child_clone = child.clone();
                                    let fk_cols: Vec<String> = fk
                                        .columns
                                        .iter()
                                        .filter_map(|fid| {
                                            child.column_by_field(*fid).map(|c| c.name.clone())
                                        })
                                        .collect();
                                    if !self.fire_triggers(
                                        &child_clone,
                                        parser::TriggerTiming::Before,
                                        parser::TriggerEvent::Update,
                                        Some(&child_rec),
                                        Some(&mut updated),
                                        Some(&fk_cols),
                                        txn,
                                        catalog,
                                        params,
                                    )? {
                                        return Err(VaziError::new(
                                            ErrorCode::ConstraintViolation,
                                            format!(
                                                "BEFORE UPDATE trigger RETURN NULL cannot skip foreign key cascade {} on {}",
                                                fk.name, child.name
                                            ),
                                        ));
                                    }
                                    self.enforce_fk_parent(
                                        &child_clone,
                                        &child_rec,
                                        Some(&updated),
                                        txn,
                                        catalog,
                                        params,
                                        depth + 1,
                                    )?;
                                    self.db.engine.update(
                                        txn,
                                        child.id,
                                        row_id,
                                        updated.clone(),
                                    )?;
                                    self.capture_change(
                                        &child_clone,
                                        ChangeOp::Update,
                                        row_id,
                                        &updated,
                                    );
                                    self.fire_triggers(
                                        &child_clone,
                                        parser::TriggerTiming::After,
                                        parser::TriggerEvent::Update,
                                        Some(&child_rec),
                                        Some(&mut updated.clone()),
                                        Some(&fk_cols),
                                        txn,
                                        catalog,
                                        params,
                                    )?;
                                }
                            }
                        }
                    }
                    vazi_catalog::FkAction::SetNull | vazi_catalog::FkAction::SetDefault => {
                        // Compute the replacement tuple once.
                        let mut replacement: Vec<Value> = Vec::new();
                        for fid in &fk.columns {
                            let col = child
                                .columns
                                .iter()
                                .find(|c| c.field_id == *fid)
                                .cloned()
                                .ok_or_else(|| {
                                    VaziError::internal("fk column missing from child table")
                                })?;
                            if action == vazi_catalog::FkAction::SetNull {
                                if !col.nullable {
                                    return Err(VaziError::new(
                                        ErrorCode::ConstraintViolation,
                                        format!(
                                            "cannot SET NULL on column {} of {} (NOT NULL) for foreign key {}",
                                            col.name, child.name, fk.name
                                        ),
                                    ));
                                }
                                replacement.push(Value::Null);
                            } else {
                                // SET DEFAULT: column default (dynamic
                                // defaults evaluate, like Postgres);
                                // no default means NULL when nullable,
                                // an error when NOT NULL.
                                let has_default = col.default.is_some()
                                    || col.default_expr.is_some()
                                    || col.identity;
                                if !has_default && !col.nullable {
                                    return Err(VaziError::new(
                                        ErrorCode::ConstraintViolation,
                                        format!(
                                            "cannot SET DEFAULT on column {} of {} for foreign key {}: column is NOT NULL and has no default",
                                            col.name, child.name, fk.name
                                        ),
                                    ));
                                }
                                let v = default_value_db(&self.db, child, &col)?;
                                replacement.push(value::coerce(v, &col)?);
                            }
                        }
                        // Validate the default tuple against the
                        // referenced table's final state: the parent
                        // being deleted does not count; the parent's
                        // new key on UPDATE does.
                        if action == vazi_catalog::FkAction::SetDefault
                            && replacement.iter().all(|v| *v != Value::Null)
                        {
                            let parents = self.db.engine.scan(txn, table.id)?;
                            let matches_tuple = |rec: &Record, tuple: &[Value]| {
                                fk.ref_columns.iter().zip(tuple.iter()).all(|(fid, v)| {
                                    rec.get(*fid)
                                        .map(|pv| vazi_txn::values_equal(pv, v))
                                        .unwrap_or(false)
                                })
                            };
                            let exists = parents.iter().any(|(_, rec)| {
                                matches_tuple(rec, &replacement)
                                    && !(new_key.is_none()
                                        && replacement
                                            .iter()
                                            .zip(old_key.iter())
                                            .all(|(a, b)| vazi_txn::values_equal(a, b)))
                            }) || new_key
                                .as_ref()
                                .map(|nk| {
                                    nk.iter()
                                        .zip(replacement.iter())
                                        .all(|(a, b)| vazi_txn::values_equal(a, b))
                                })
                                .unwrap_or(false);
                            if !exists {
                                return Err(VaziError::new(
                                    ErrorCode::ConstraintViolation,
                                    format!(
                                        "SET DEFAULT for foreign key {} on {} would reference key ({}) which is not present in table {}",
                                        fk.name,
                                        child.name,
                                        replacement
                                            .iter()
                                            .map(format_value)
                                            .collect::<Vec<_>>()
                                            .join(", "),
                                        table.name
                                    ),
                                ));
                            }
                        }
                        let fk_cols: Vec<String> = fk
                            .columns
                            .iter()
                            .filter_map(|fid| child.column_by_field(*fid).map(|c| c.name.clone()))
                            .collect();
                        for (row_id, child_rec) in referencing {
                            self.db
                                .check_row_write_lock(txn, child.id, row_id, &child.name)?;
                            let mut updated = child_rec.clone();
                            for (fid, v) in fk.columns.iter().zip(replacement.iter()) {
                                updated.fields.insert(*fid, v.clone());
                            }
                            if !self.fire_triggers(
                                child,
                                parser::TriggerTiming::Before,
                                parser::TriggerEvent::Update,
                                Some(&child_rec),
                                Some(&mut updated),
                                Some(&fk_cols),
                                txn,
                                catalog,
                                params,
                            )? {
                                return Err(VaziError::new(
                                    ErrorCode::ConstraintViolation,
                                    format!(
                                        "BEFORE UPDATE trigger RETURN NULL cannot skip foreign key action {} on {}",
                                        fk.name, child.name
                                    ),
                                ));
                            }
                            self.enforce_checks(child, &updated, txn, catalog, params)?;
                            self.check_special_unique(
                                child,
                                catalog,
                                &updated,
                                Some(row_id),
                                txn,
                                params,
                            )?;
                            let child_clone = child.clone();
                            self.enforce_fk_parent(
                                &child_clone,
                                &child_rec,
                                Some(&updated),
                                txn,
                                catalog,
                                params,
                                depth + 1,
                            )?;
                            self.db
                                .engine
                                .update(txn, child.id, row_id, updated.clone())?;
                            self.capture_change(child, ChangeOp::Update, row_id, &updated);
                            self.fire_triggers(
                                child,
                                parser::TriggerTiming::After,
                                parser::TriggerEvent::Update,
                                Some(&child_rec),
                                Some(&mut updated.clone()),
                                Some(&fk_cols),
                                txn,
                                catalog,
                                params,
                            )?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Project RETURNING over affected row images.
    #[allow(clippy::too_many_arguments)]
    fn project_returning(
        &self,
        table: &TableDef,
        returning: &[parser::Projection],
        records: &[Record],
        txn: TxnId,
        catalog: &Catalog,
        params: &[Value],
    ) -> Result<(Vec<String>, Vec<Vec<Value>>)> {
        let plan = TablePlan::simple(table.clone(), table.name.clone());
        let mut columns = Vec::new();
        for proj in returning {
            match proj {
                parser::Projection::Star(_) => {
                    for col in table.active_columns() {
                        columns.push(col.name.clone());
                    }
                }
                parser::Projection::Expr(expr, alias) => {
                    columns.push(alias.clone().unwrap_or_else(|| match expr {
                        Expr::Column { name, .. } => name.clone(),
                        other => expr_string(other),
                    }));
                }
            }
        }
        let mut rows = Vec::new();
        for record in records {
            let ctx = materialize(&plan, record);
            let mut row = Vec::new();
            for proj in returning {
                match proj {
                    parser::Projection::Star(_) => {
                        for col in table.active_columns() {
                            row.push(record.get(col.field_id).cloned().unwrap_or(Value::Null));
                        }
                    }
                    parser::Projection::Expr(expr, _) => {
                        row.push(eval_resolved(
                            &self.db,
                            txn,
                            catalog,
                            expr,
                            Some(&ctx),
                            None,
                            params,
                            self.pinned_revision,
                            &Sources::new(),
                        )?);
                    }
                }
            }
            rows.push(row);
        }
        Ok((columns, rows))
    }

    // -----------------------------------------------------------------
    // Phase C row triggers
    // -----------------------------------------------------------------

    #[allow(clippy::too_many_arguments)]
    fn exec_create_trigger(
        &mut self,
        name: &str,
        replace: bool,
        timing: parser::TriggerTiming,
        event: parser::TriggerEvent,
        update_columns: &[String],
        for_each_statement: bool,
        table_name: &str,
        when: Option<Expr>,
        body: &[Statement],
        catalog: &Catalog,
    ) -> Result<QueryResult> {
        use parser::{TriggerEvent, TriggerTiming};
        if self.temp_table(table_name).is_some() {
            return Err(VaziError::invalid(
                "triggers on TEMP tables are not supported",
            ));
        }
        let table = catalog.table(table_name).ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedTable,
                format!("table {table_name} does not exist"),
            )
        })?;
        if catalog.trigger(name).is_some() && !replace {
            return Err(VaziError::new(
                ErrorCode::ConstraintViolation,
                format!("trigger {name} already exists"),
            ));
        }
        if !update_columns.is_empty() {
            if event != TriggerEvent::Update {
                return Err(VaziError::invalid(
                    "UPDATE OF column list is only valid for UPDATE triggers",
                ));
            }
            for col in update_columns {
                if table.column(col).is_none() {
                    return Err(VaziError::new(
                        ErrorCode::UndefinedColumn,
                        format!("column {col} does not exist on {table_name}"),
                    ));
                }
            }
        }
        if for_each_statement && when.is_some() {
            return Err(VaziError::invalid(
                "WHEN is not supported for FOR EACH STATEMENT triggers",
            ));
        }
        // NEW exists for INSERT/UPDATE, OLD for UPDATE/DELETE; SET NEW
        // only in BEFORE INSERT/UPDATE. Validated at creation so a bad
        // trigger fails loudly here, not on first fire.
        let has_new = !for_each_statement && event != TriggerEvent::Delete;
        let has_old = !for_each_statement && event != TriggerEvent::Insert;
        let check_refs = |expr: &Expr| -> Result<()> {
            let mut refs = Vec::new();
            expr.column_refs(&mut refs);
            for (qualifier, column) in refs {
                match qualifier.as_deref() {
                    Some(q) if q.eq_ignore_ascii_case("new") => {
                        if !has_new {
                            return Err(VaziError::invalid(format!(
                                "NEW is not available in a {} trigger",
                                event.as_str().to_uppercase()
                            )));
                        }
                        if table.column(&column).is_none() {
                            return Err(VaziError::new(
                                ErrorCode::UndefinedColumn,
                                format!("column new.{column} does not exist on {table_name}"),
                            ));
                        }
                    }
                    Some(q) if q.eq_ignore_ascii_case("old") => {
                        if !has_old {
                            return Err(VaziError::invalid(format!(
                                "OLD is not available in a {} trigger",
                                event.as_str().to_uppercase()
                            )));
                        }
                        if table.column(&column).is_none() {
                            return Err(VaziError::new(
                                ErrorCode::UndefinedColumn,
                                format!("column old.{column} does not exist on {table_name}"),
                            ));
                        }
                    }
                    _ => {}
                }
            }
            Ok(())
        };
        if let Some(when) = &when {
            check_refs(when)?;
        }
        for stmt in body {
            match stmt {
                Statement::TriggerReturn { null, new } => {
                    if for_each_statement && !null {
                        return Err(VaziError::invalid(
                            "statement triggers may only RETURN NULL (ends the body); RETURN NEW/OLD is row-trigger syntax",
                        ));
                    }
                    if !null && *new && !has_new {
                        return Err(VaziError::invalid(
                            "RETURN NEW is not available in a DELETE trigger",
                        ));
                    }
                    if !null && !*new && !has_old {
                        return Err(VaziError::invalid(
                            "RETURN OLD is not available in an INSERT trigger",
                        ));
                    }
                }
                Statement::TriggerSetNew { column, expr } => {
                    if for_each_statement {
                        return Err(VaziError::invalid(
                            "SET NEW requires a FOR EACH ROW trigger",
                        ));
                    }
                    if timing != TriggerTiming::Before || !has_new {
                        return Err(VaziError::invalid(
                            "SET NEW.col = .. requires a BEFORE INSERT or BEFORE UPDATE trigger",
                        ));
                    }
                    if table.column(column).is_none() {
                        return Err(VaziError::new(
                            ErrorCode::UndefinedColumn,
                            format!("column new.{column} does not exist on {table_name}"),
                        ));
                    }
                    check_refs(expr)?;
                }
                other => {
                    for expr in statement_exprs(other) {
                        check_refs(expr)?;
                    }
                }
            }
        }
        let def = vazi_catalog::TriggerDef {
            name: name.to_string(),
            table_id: table.id,
            timing: timing.as_str().to_string(),
            event: event.as_str().to_string(),
            when_sql: when.as_ref().map(expr_string),
            body_sql: body
                .iter()
                .map(statement_to_sql)
                .collect::<Vec<_>>()
                .join(";\n"),
            for_each_statement,
            update_columns: update_columns.to_vec(),
        };
        // Validation above ran against the current catalog, so a
        // failed CREATE OR REPLACE leaves the old trigger intact; the
        // swap itself is one catalog mutation.
        self.db
            .mutate_catalog_msg(&format!("create trigger {name}"), |cat| {
                if replace {
                    let _ = cat.drop_trigger(name);
                }
                cat.create_trigger(def)
            })?;
        Ok(QueryResult::message("CREATE TRIGGER"))
    }

    /// Fire row triggers for one row image. BEFORE INSERT/UPDATE may
    /// mutate `new` via SET NEW.col. Returns false when a BEFORE row
    /// trigger executed RETURN NULL: the row operation is skipped
    /// (Postgres semantics; later triggers for the row do not fire).
    /// `set_columns` is the UPDATE SET list for UPDATE OF filtering
    /// (None = not an update / all columns considered set).
    #[allow(clippy::too_many_arguments)]
    fn fire_triggers(
        &mut self,
        table: &TableDef,
        timing: parser::TriggerTiming,
        event: parser::TriggerEvent,
        old: Option<&Record>,
        new: Option<&mut Record>,
        set_columns: Option<&[String]>,
        txn: TxnId,
        catalog: &Catalog,
        params: &[Value],
    ) -> Result<bool> {
        let defs: Vec<_> = catalog
            .triggers_for(table.id, timing.as_str(), event.as_str())
            .into_iter()
            .filter(|d| !d.for_each_statement)
            .filter(|d| {
                d.update_columns.is_empty()
                    || set_columns
                        .map(|cols| {
                            d.update_columns
                                .iter()
                                .any(|c| cols.iter().any(|s| s.eq_ignore_ascii_case(c)))
                        })
                        .unwrap_or(true)
            })
            .collect();
        if defs.is_empty() {
            return Ok(true);
        }
        const MAX_TRIGGER_DEPTH: usize = 16;
        if self.trigger_depth >= MAX_TRIGGER_DEPTH {
            return Err(VaziError::invalid(format!(
                "trigger recursion depth exceeded ({MAX_TRIGGER_DEPTH}); \
                 a trigger on {} is firing itself indirectly",
                table.name
            )));
        }
        self.trigger_depth += 1;
        let result = self.fire_triggers_inner(table, &defs, old, new, txn, catalog, params, false);
        self.trigger_depth -= 1;
        result
    }

    /// Fire FOR EACH STATEMENT triggers once per statement (even when
    /// zero rows are affected), Postgres semantics.
    #[allow(clippy::too_many_arguments)]
    fn fire_statement_triggers(
        &mut self,
        table: &TableDef,
        timing: parser::TriggerTiming,
        event: parser::TriggerEvent,
        set_columns: Option<&[String]>,
        txn: TxnId,
        catalog: &Catalog,
        params: &[Value],
    ) -> Result<()> {
        let defs: Vec<_> = catalog
            .triggers_for(table.id, timing.as_str(), event.as_str())
            .into_iter()
            .filter(|d| d.for_each_statement)
            .filter(|d| {
                d.update_columns.is_empty()
                    || set_columns
                        .map(|cols| {
                            d.update_columns
                                .iter()
                                .any(|c| cols.iter().any(|s| s.eq_ignore_ascii_case(c)))
                        })
                        .unwrap_or(true)
            })
            .collect();
        if defs.is_empty() {
            return Ok(());
        }
        const MAX_TRIGGER_DEPTH: usize = 16;
        if self.trigger_depth >= MAX_TRIGGER_DEPTH {
            return Err(VaziError::invalid(format!(
                "trigger recursion depth exceeded ({MAX_TRIGGER_DEPTH})"
            )));
        }
        self.trigger_depth += 1;
        let result = self.fire_triggers_inner(table, &defs, None, None, txn, catalog, params, true);
        self.trigger_depth -= 1;
        result.map(|_| ())
    }

    #[allow(clippy::too_many_arguments)]
    fn fire_triggers_inner(
        &mut self,
        table: &TableDef,
        defs: &[vazi_catalog::TriggerDef],
        old: Option<&Record>,
        mut new: Option<&mut Record>,
        txn: TxnId,
        catalog: &Catalog,
        params: &[Value],
        statement_level: bool,
    ) -> Result<bool> {
        for def in defs {
            if let Some(when_sql) = &def.when_sql {
                let when = parser::parse_expr_only(when_sql)?;
                let ctx = trigger_ctx(table, old, new.as_deref());
                let value = eval_resolved(
                    &self.db,
                    txn,
                    catalog,
                    &when,
                    Some(&ctx),
                    None,
                    params,
                    self.pinned_revision,
                    &Sources::new(),
                )?;
                if query::truthy(&value)? != Some(true) {
                    continue;
                }
            }
            let body = parse_trigger_body(&def.body_sql)?;
            for stmt in body {
                match stmt {
                    Statement::TriggerReturn { null, .. } => {
                        // RETURN ends this trigger's body. RETURN NULL
                        // in a BEFORE row trigger skips the row
                        // operation and stops later row triggers.
                        if null && !statement_level && def.timing == "before" {
                            return Ok(false);
                        }
                        break;
                    }
                    Statement::TriggerSetNew { column, expr } => {
                        let ctx = trigger_ctx(table, old, new.as_deref());
                        let value = eval_resolved(
                            &self.db,
                            txn,
                            catalog,
                            &expr,
                            Some(&ctx),
                            None,
                            params,
                            self.pinned_revision,
                            &Sources::new(),
                        )?;
                        let col = table.column(&column).cloned().ok_or_else(|| {
                            VaziError::new(
                                ErrorCode::UndefinedColumn,
                                format!("column new.{column} does not exist on {}", table.name),
                            )
                        })?;
                        let record = new.as_deref_mut().ok_or_else(|| {
                            VaziError::invalid("SET NEW outside BEFORE INSERT/UPDATE")
                        })?;
                        record
                            .fields
                            .insert(col.field_id, value::coerce(value, &col)?);
                    }
                    Statement::Select(select) => {
                        let select = substitute_new_old_select(&select, table, old, new.as_deref());
                        execute_select(
                            &self.db,
                            txn,
                            catalog,
                            &select,
                            params,
                            self.pinned_revision,
                        )?;
                    }
                    other => {
                        let other = substitute_new_old_statement(other, table, old, new.as_deref());
                        self.exec_data_or_ddl(other, txn, catalog, params)?;
                    }
                }
            }
        }
        Ok(true)
    }

    /// Recompute GENERATED ALWAYS AS (...) STORED columns from the row.
    fn compute_generated(
        &self,
        table: &TableDef,
        record: &mut Record,
        params: &[Value],
    ) -> Result<()> {
        for col in table.active_columns() {
            let Some(sql) = &col.generated_expr else {
                continue;
            };
            let expr = parser::parse_expr_only(sql)?;
            let ctx = query::row_ctx(table, record);
            let value = query::eval(&expr, Some(&ctx), None, params)?;
            record
                .fields
                .insert(col.field_id, value::coerce(value, col)?);
        }
        Ok(())
    }

    /// Unique enforcement for partial/expression indexes (plain unique
    /// indexes are enforced by the engine). JSON-path expression indexes
    /// like ((data ->> 'email')) work through the same path.
    fn check_special_unique(
        &self,
        table: &TableDef,
        catalog: &Catalog,
        record: &Record,
        exclude_row: Option<u64>,
        txn: TxnId,
        params: &[Value],
    ) -> Result<()> {
        let special: Vec<_> = catalog
            .indexes_for_table(table.id)
            .into_iter()
            .filter(|i| i.unique && (i.predicate_sql.is_some() || i.expression_sql.is_some()))
            .collect();
        if special.is_empty() {
            return Ok(());
        }
        let rows = self.db.engine.scan(txn, table.id)?;
        for idx in special {
            let key_of = |rec: &Record| -> Result<Option<Vec<Value>>> {
                if let Some(pred_sql) = &idx.predicate_sql {
                    let pred = parser::parse_expr_only(pred_sql)?;
                    let ctx = query::row_ctx(table, rec);
                    let keep = query::eval(&pred, Some(&ctx), None, params)?;
                    if !matches!(keep, Value::Bool(true)) {
                        return Ok(None);
                    }
                }
                if let Some(expr_sql) = &idx.expression_sql {
                    let expr = parser::parse_expr_only(expr_sql)?;
                    let ctx = query::row_ctx(table, rec);
                    let value = query::eval(&expr, Some(&ctx), None, params)?;
                    return Ok(if value == Value::Null {
                        None
                    } else {
                        Some(vec![value])
                    });
                }
                let values: Option<Vec<Value>> = idx
                    .field_ids
                    .iter()
                    .map(|f| rec.get(*f).cloned().filter(|v| *v != Value::Null))
                    .collect();
                Ok(values)
            };
            let Some(new_key) = key_of(record)? else {
                continue;
            };
            for (row_id, existing) in &rows {
                if Some(*row_id) == exclude_row {
                    continue;
                }
                if let Some(existing_key) = key_of(existing)? {
                    if existing_key.len() == new_key.len()
                        && existing_key
                            .iter()
                            .zip(&new_key)
                            .all(|(a, b)| vazi_txn::values_equal(a, b))
                    {
                        return Err(VaziError::new(
                            ErrorCode::DuplicateKey,
                            format!(
                                "duplicate key value violates unique index {} ({})",
                                idx.name,
                                new_key
                                    .iter()
                                    .map(format_value)
                                    .collect::<Vec<_>>()
                                    .join(", ")
                            ),
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    /// Find the existing row an INSERT would conflict with (ON CONFLICT):
    /// the named target columns, or any PK/plain-unique-index key.
    fn find_conflict(
        &self,
        table: &TableDef,
        catalog: &Catalog,
        record: &Record,
        conflict: &parser::OnConflict,
        txn: TxnId,
    ) -> Result<Option<(u64, Record)>> {
        let target: Option<&Vec<String>> = match conflict {
            parser::OnConflict::DoNothing { target } => target.as_ref(),
            parser::OnConflict::DoUpdate { target, .. } => Some(target),
        };
        let rows = self.db.engine.scan(txn, table.id)?;
        let matches_key = |existing: &Record, fields: &[vazi_core::FieldId]| -> bool {
            fields
                .iter()
                .all(|f| match (record.get(*f), existing.get(*f)) {
                    (Some(a), Some(b)) => *a != Value::Null && vazi_txn::values_equal(a, b),
                    _ => false,
                })
        };
        if let Some(target) = target {
            let fields: Vec<vazi_core::FieldId> = target
                .iter()
                .map(|name| {
                    table.column(name).map(|c| c.field_id).ok_or_else(|| {
                        VaziError::new(
                            ErrorCode::UndefinedColumn,
                            format!("ON CONFLICT column {name} does not exist on {}", table.name),
                        )
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            for (row_id, existing) in rows {
                if matches_key(&existing, &fields) {
                    return Ok(Some((row_id, existing)));
                }
            }
            return Ok(None);
        }
        // No target: PK + plain unique indexes + unique columns.
        let mut key_sets: Vec<Vec<vazi_core::FieldId>> = Vec::new();
        if let Some(pk) = table.pk_column() {
            key_sets.push(vec![pk.field_id]);
        }
        for col in table.active_columns() {
            if col.unique {
                key_sets.push(vec![col.field_id]);
            }
        }
        for idx in catalog.indexes_for_table(table.id) {
            if idx.unique && idx.predicate_sql.is_none() && idx.expression_sql.is_none() {
                key_sets.push(idx.field_ids.clone());
            }
        }
        for (row_id, existing) in rows {
            if key_sets.iter().any(|fields| matches_key(&existing, fields)) {
                return Ok(Some((row_id, existing)));
            }
        }
        Ok(None)
    }

    /// ANALYZE [table]: collect row counts + per-column distinct/null
    /// counts into the catalog; the planner/EXPLAIN use them for cost
    /// estimates (see query::explain_select).
    fn exec_analyze(
        &mut self,
        table: Option<&str>,
        txn: TxnId,
        catalog: &Catalog,
    ) -> Result<QueryResult> {
        let tables: Vec<TableDef> = match table {
            Some(name) => vec![catalog.table(name).cloned().ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedTable,
                    format!("table {name} does not exist"),
                )
            })?],
            None => catalog.tables.clone(),
        };
        let mut stats = Vec::new();
        let mut extended: Vec<(
            u64,
            std::collections::HashMap<vazi_core::FieldId, optimizer::ColumnExtStats>,
        )> = Vec::new();
        for table_def in &tables {
            let rows = self.db.engine.scan(txn, table_def.id)?;
            // Single pass over the rows for every column: exact
            // distinct/null counts (persisted) plus extended
            // min/max/MCV statistics (in-memory, optimizer only).
            struct ColState {
                counts: HashMap<Vec<u8>, (u64, Value)>,
                nulls: u64,
                min: Option<f64>,
                max: Option<f64>,
                all_numeric: bool,
            }
            let active = table_def.active_columns();
            let mut states: Vec<ColState> = active
                .iter()
                .map(|_| ColState {
                    counts: HashMap::new(),
                    nulls: 0,
                    min: None,
                    max: None,
                    all_numeric: true,
                })
                .collect();
            for (_, rec) in &rows {
                for (col, state) in active.iter().zip(states.iter_mut()) {
                    match rec.get(col.field_id) {
                        Some(Value::Null) | None => state.nulls += 1,
                        Some(v) => {
                            let entry = state
                                .counts
                                .entry(vazi_txn::canonical_key(v))
                                .or_insert_with(|| (0, v.clone()));
                            entry.0 += 1;
                            match vazi_txn::as_f64(v) {
                                Some(x)
                                    if matches!(
                                        v,
                                        Value::Int16(_)
                                            | Value::Int32(_)
                                            | Value::Int64(_)
                                            | Value::UInt64(_)
                                            | Value::Float64(_)
                                            | Value::Float32(_)
                                            | Value::Decimal(_)
                                    ) =>
                                {
                                    state.min = Some(state.min.map_or(x, |m: f64| m.min(x)));
                                    state.max = Some(state.max.map_or(x, |m: f64| m.max(x)));
                                }
                                _ => state.all_numeric = false,
                            }
                        }
                    }
                }
            }
            let mut columns = Vec::new();
            let mut ext_columns = std::collections::HashMap::new();
            for (col, state) in active.iter().zip(states) {
                let non_null = rows.len() as u64 - state.nulls;
                columns.push((col.field_id, state.counts.len() as u64, state.nulls));
                let mcv = state
                    .counts
                    .values()
                    .max_by_key(|(count, _)| *count)
                    .filter(|_| non_null > 0)
                    .map(|(count, value)| (value.clone(), *count as f64 / non_null as f64));
                ext_columns.insert(
                    col.field_id,
                    optimizer::ColumnExtStats {
                        min: if state.all_numeric { state.min } else { None },
                        max: if state.all_numeric { state.max } else { None },
                        mcv,
                    },
                );
            }
            extended.push((table_def.id, ext_columns));
            stats.push(vazi_catalog::TableStats {
                table_id: table_def.id,
                row_count: rows.len() as u64,
                analyzed_at_micros: vazi_schema::now_micros(),
                columns,
            });
        }
        let count = stats.len();
        self.db.mutate_catalog_msg("analyze", |cat| {
            for stat in stats {
                cat.table_stats.retain(|s| s.table_id != stat.table_id);
                cat.table_stats.push(stat);
            }
            Ok(())
        })?;
        for (table_id, columns) in extended {
            self.db.store_extended_stats(table_id, columns);
        }
        Ok(QueryResult::message(format!("ANALYZE {count} table(s)")))
    }

    /// COPY table [(cols)] TO/FROM 'path' [WITH (FORMAT csv|tsv|json,
    /// HEADER, DELIMITER 'c')]. Server-side file path (admin statement).
    #[allow(clippy::too_many_arguments)]
    fn exec_copy(
        &mut self,
        table_name: &str,
        columns: Option<&[String]>,
        to_file: bool,
        path: &str,
        format: &str,
        header: bool,
        delimiter: Option<char>,
        txn: TxnId,
        catalog: &Catalog,
        params: &[Value],
    ) -> Result<QueryResult> {
        let table = catalog.table(table_name).ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedTable,
                format!("table {table_name} does not exist"),
            )
        })?;
        let cols: Vec<ColumnDef> = match columns {
            Some(names) => names
                .iter()
                .map(|n| {
                    table.column(n).cloned().ok_or_else(|| {
                        VaziError::new(
                            ErrorCode::UndefinedColumn,
                            format!("column {n} does not exist on {table_name}"),
                        )
                    })
                })
                .collect::<Result<Vec<_>>>()?,
            None => table.active_columns().into_iter().cloned().collect(),
        };
        let delim = delimiter.unwrap_or(if format == "tsv" { '\t' } else { ',' });
        if to_file {
            let rows = self.db.engine.scan(txn, table.id)?;
            let mut out = String::new();
            if format == "json" {
                for (_, rec) in &rows {
                    let mut obj = String::from("{");
                    for (i, col) in cols.iter().enumerate() {
                        if i > 0 {
                            obj.push(',');
                        }
                        let v = rec.get(col.field_id).cloned().unwrap_or(Value::Null);
                        obj.push_str(&format!("{}:{}", json_string(&col.name), value_json(&v)));
                    }
                    obj.push_str("}\n");
                    out.push_str(&obj);
                }
            } else {
                if header {
                    out.push_str(
                        &cols
                            .iter()
                            .map(|c| csv_escape(&c.name, delim))
                            .collect::<Vec<_>>()
                            .join(&delim.to_string()),
                    );
                    out.push('\n');
                }
                for (_, rec) in &rows {
                    let cells: Vec<String> = cols
                        .iter()
                        .map(|col| match rec.get(col.field_id) {
                            Some(Value::Null) | None => String::new(),
                            Some(v) => csv_escape(&format_value(v), delim),
                        })
                        .collect();
                    out.push_str(&cells.join(&delim.to_string()));
                    out.push('\n');
                }
            }
            std::fs::write(path, out)?;
            return Ok(QueryResult::affected(
                rows.len() as u64,
                format!("COPY {}", rows.len()),
            ));
        }
        // FROM: bulk load through the normal insert path (constraints,
        // triggers, change feed all apply).
        let text = std::fs::read_to_string(path)?;
        let mut value_rows: Vec<Vec<Value>> = Vec::new();
        if format == "json" {
            for line in text.lines().filter(|l| !l.trim().is_empty()) {
                let parsed = value::parse_json(line)?;
                let mut row = Vec::new();
                for col in &cols {
                    let v = match &parsed {
                        value::JsonVal::Obj(fields) => fields
                            .iter()
                            .find(|(k, _)| k == &col.name)
                            .map(|(_, v)| json_val_to_value(v))
                            .unwrap_or(Value::Null),
                        _ => {
                            return Err(VaziError::invalid(
                                "COPY FORMAT json expects one JSON object per line",
                            ))
                        }
                    };
                    row.push(v);
                }
                value_rows.push(row);
            }
        } else {
            let mut lines = text.lines();
            if header {
                lines.next();
            }
            for line in lines.filter(|l| !l.is_empty()) {
                let cells = csv_split(line, delim);
                if cells.len() != cols.len() {
                    return Err(VaziError::invalid(format!(
                        "COPY line has {} fields, expected {}: {line}",
                        cells.len(),
                        cols.len()
                    )));
                }
                let mut row = Vec::new();
                for (col, cell) in cols.iter().zip(cells) {
                    row.push(if cell.is_empty() {
                        Value::Null
                    } else {
                        value::coerce(Value::Text(cell), col)?
                    });
                }
                value_rows.push(row);
            }
        }
        let count = value_rows.len() as u64;
        let rows_expr: Vec<Vec<Expr>> = value_rows
            .into_iter()
            .map(|row| row.into_iter().map(Expr::Literal).collect())
            .collect();
        self.exec_insert(
            InsertArgs {
                table: table_name,
                columns: Some(cols.iter().map(|c| c.name.clone()).collect()),
                rows: rows_expr,
                select: None,
                returning: None,
                on_conflict: None,
            },
            txn,
            catalog,
            params,
        )?;
        Ok(QueryResult::affected(count, format!("COPY {count}")))
    }

    fn route_partition(
        &self,
        table: &TableDef,
        catalog: &Catalog,
        record: &Record,
    ) -> Result<TableDef> {
        let parts: Vec<_> = catalog
            .partitions_of(table.id)
            .into_iter()
            .filter(|p| p.child_table_id != 0)
            .collect();
        if parts.is_empty() {
            return Err(VaziError::invalid(format!(
                "no partitions attached to {} yet",
                table.name
            )));
        }
        let column = &parts[0].column;
        let col = table.column(column).ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedColumn,
                format!("partition column {column} missing"),
            )
        })?;
        let value = record.get(col.field_id).cloned().unwrap_or(Value::Null);
        let mut default_child = None;
        for part in &parts {
            if part.default {
                default_child = Some(part.child_table_id);
                continue;
            }
            let matched = if part.kind == "range" {
                let ge_from = match &part.from {
                    Some(from) => value::compare_values(&value, from)
                        .ok()
                        .flatten()
                        .map(|o| o != std::cmp::Ordering::Less)
                        .unwrap_or(false),
                    None => true,
                };
                let lt_to = match &part.to {
                    Some(to) => value::compare_values(&value, to)
                        .ok()
                        .flatten()
                        .map(|o| o == std::cmp::Ordering::Less)
                        .unwrap_or(false),
                    None => true,
                };
                ge_from && lt_to
            } else {
                part.values
                    .iter()
                    .any(|v| vazi_txn::values_equal(v, &value))
            };
            if matched {
                return catalog
                    .tables
                    .iter()
                    .find(|t| t.id == part.child_table_id)
                    .cloned()
                    .ok_or_else(|| VaziError::invalid("partition child missing"));
            }
        }
        match default_child {
            Some(child_id) => catalog
                .tables
                .iter()
                .find(|t| t.id == child_id)
                .cloned()
                .ok_or_else(|| VaziError::invalid("default partition missing")),
            None => Err(VaziError::new(
                ErrorCode::ConstraintViolation,
                format!(
                    "no partition of {} accepts value {} for column {column}",
                    table.name,
                    format_value(&value)
                ),
            )),
        }
    }

    fn exec_insert(
        &mut self,
        args: InsertArgs<'_>,
        txn: TxnId,
        catalog: &Catalog,
        params: &[Value],
    ) -> Result<QueryResult> {
        let InsertArgs {
            table: table_name,
            columns,
            rows,
            select,
            returning,
            on_conflict,
        } = args;
        let table = catalog.table(table_name).ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedTable,
                format!("table {table_name} does not exist"),
            )
        })?;
        let target_columns: Vec<ColumnDef> = match &columns {
            Some(names) => names
                .iter()
                .map(|n| {
                    table.column(n).cloned().ok_or_else(|| {
                        VaziError::new(
                            ErrorCode::UndefinedColumn,
                            format!("column {n} does not exist on {table_name}"),
                        )
                    })
                })
                .collect::<Result<Vec<_>>>()?,
            None => table.active_columns().into_iter().cloned().collect(),
        };
        self.fire_statement_triggers(
            table,
            parser::TriggerTiming::Before,
            parser::TriggerEvent::Insert,
            None,
            txn,
            catalog,
            params,
        )?;
        // Positions supplied as the DEFAULT placeholder: allowed even
        // for GENERATED ALWAYS identity / generated columns (Postgres
        // semantics), unlike explicit values.
        let mut default_masks: Vec<Vec<bool>> = Vec::new();
        let value_rows: Vec<Vec<Value>> = if let Some(select) = select {
            let (result, _) = execute_select(
                &self.db,
                txn,
                catalog,
                &select,
                params,
                self.pinned_revision,
            )?;
            result.rows
        } else {
            let mut out = Vec::new();
            for row in &rows {
                let mut values = Vec::new();
                let mut mask = Vec::new();
                for (i, expr) in row.iter().enumerate() {
                    mask.push(matches!(expr, Expr::Default));
                    if matches!(expr, Expr::Default) {
                        let col = target_columns
                            .get(i)
                            .ok_or_else(|| VaziError::invalid("DEFAULT without a target column"))?;
                        values.push(default_value_db(&self.db, table, col)?);
                    } else {
                        values.push(eval_resolved(
                            &self.db,
                            txn,
                            catalog,
                            expr,
                            None,
                            None,
                            params,
                            self.pinned_revision,
                            &Sources::new(),
                        )?);
                    }
                }
                out.push(values);
                default_masks.push(mask);
            }
            out
        };
        let mut inserted = 0u64;
        let mut images: Vec<Record> = Vec::new();
        // Batch-insert hot path: hoist per-row invariant work out of
        // the loop (touched-field set, trigger presence, RETURNING
        // image retention).
        let touched: HashSet<vazi_core::FieldId> =
            target_columns.iter().map(|c| c.field_id).collect();
        let want_images = returning.is_some();
        let has_before_triggers = catalog
            .triggers
            .iter()
            .any(|t| t.table_id == table.id && t.timing == "before" && t.event == "insert");
        let has_after_triggers = catalog
            .triggers
            .iter()
            .any(|t| t.table_id == table.id && t.timing == "after" && t.event == "insert");
        for (row_idx, values) in value_rows.into_iter().enumerate() {
            let default_mask = default_masks.get(row_idx);
            if values.len() != target_columns.len() {
                return Err(VaziError::invalid(format!(
                    "INSERT has {} expressions for {} target columns",
                    values.len(),
                    target_columns.len()
                )));
            }
            let mut record = Record::new();
            for (pos, (col, value)) in target_columns.iter().zip(values).enumerate() {
                let is_default = default_mask
                    .and_then(|m| m.get(pos))
                    .copied()
                    .unwrap_or(false);
                if col.generated_expr.is_some() && !is_default {
                    return Err(VaziError::invalid(format!(
                        "cannot insert into generated column {}",
                        col.name
                    )));
                }
                if col.identity && col.identity_always && !is_default {
                    return Err(VaziError::invalid(format!(
                        "cannot insert explicit value into GENERATED ALWAYS identity column {}",
                        col.name
                    )));
                }
                if col.generated_expr.is_some() {
                    // DEFAULT placeholder: value computed below.
                    continue;
                }
                record
                    .fields
                    .insert(col.field_id, value::coerce(value, col)?);
            }
            for col in table.active_columns() {
                if col.generated_expr.is_some() {
                    continue;
                }
                if let std::collections::btree_map::Entry::Vacant(e) =
                    record.fields.entry(col.field_id)
                {
                    let v = default_value_db(&self.db, table, col)?;
                    e.insert(value::coerce(v, col)?);
                }
            }
            self.compute_generated(table, &mut record, params)?;
            let mut record = self.project_write(table, record, &touched)?;
            // Phase C: BEFORE triggers may mutate NEW before constraints.
            // RETURN NULL skips this row entirely.
            if has_before_triggers
                && !self.fire_triggers(
                    table,
                    parser::TriggerTiming::Before,
                    parser::TriggerEvent::Insert,
                    None,
                    Some(&mut record),
                    None,
                    txn,
                    catalog,
                    params,
                )?
            {
                continue;
            }
            self.enforce_checks(table, &record, txn, catalog, params)?;
            self.enforce_fk_child(table, &record, txn, catalog)?;
            if let Some(conflict) = &on_conflict {
                if let Some((existing_id, existing)) =
                    self.find_conflict(table, catalog, &record, conflict, txn)?
                {
                    // The conflicting row must be visible under the
                    // UPDATE policy; otherwise ON CONFLICT would leak
                    // its existence / silently skip or update it.
                    if !advanced::rls_row_visible(catalog, table, "update", &existing, params)? {
                        return Err(VaziError::new(
                            ErrorCode::PermissionDenied,
                            format!(
                                "new row violates row-level security policy for table {} (conflicting row is not visible)",
                                table.name
                            ),
                        ));
                    }
                    match conflict {
                        parser::OnConflict::DoNothing { .. } => continue,
                        parser::OnConflict::DoUpdate { sets, where_, .. } => {
                            let mut updated = existing.clone();
                            // EXCLUDED.col = proposed row; plain col = existing.
                            let mut cols: Vec<query::ColVal> = Vec::new();
                            for col in table.active_columns() {
                                cols.push(query::ColVal {
                                    qualifier: std::sync::Arc::from(table.name.as_str()),
                                    name: std::sync::Arc::from(col.name.as_str()),
                                    value: existing
                                        .get(col.field_id)
                                        .cloned()
                                        .unwrap_or(Value::Null),
                                });
                                cols.push(query::ColVal {
                                    qualifier: std::sync::Arc::from("excluded"),
                                    name: std::sync::Arc::from(col.name.as_str()),
                                    value: record.get(col.field_id).cloned().unwrap_or(Value::Null),
                                });
                            }
                            let ctx = query::CtxRow { cols };
                            if let Some(w) = where_ {
                                let v = eval_resolved(
                                    &self.db,
                                    txn,
                                    catalog,
                                    w,
                                    Some(&ctx),
                                    None,
                                    params,
                                    self.pinned_revision,
                                    &Sources::new(),
                                )?;
                                if query::truthy(&v)? != Some(true) {
                                    continue;
                                }
                            }
                            for (name, expr) in sets {
                                let col = table.column(name).ok_or_else(|| {
                                    VaziError::new(
                                        ErrorCode::UndefinedColumn,
                                        format!("column {name} does not exist on {table_name}"),
                                    )
                                })?;
                                if (col.generated_expr.is_some()
                                    || (col.identity && col.identity_always))
                                    && !matches!(expr, Expr::Default)
                                {
                                    return Err(VaziError::invalid(format!(
                                        "cannot update generated/identity column {name}"
                                    )));
                                }
                                let v = if matches!(expr, Expr::Default) {
                                    default_value_db(&self.db, table, col)?
                                } else {
                                    eval_resolved(
                                        &self.db,
                                        txn,
                                        catalog,
                                        expr,
                                        Some(&ctx),
                                        None,
                                        params,
                                        self.pinned_revision,
                                        &Sources::new(),
                                    )?
                                };
                                updated.fields.insert(col.field_id, value::coerce(v, col)?);
                            }
                            self.db
                                .check_row_write_lock(txn, table.id, existing_id, table_name)?;
                            let set_names: Vec<String> =
                                sets.iter().map(|(n, _)| n.clone()).collect();
                            if !self.fire_triggers(
                                table,
                                parser::TriggerTiming::Before,
                                parser::TriggerEvent::Update,
                                Some(&existing),
                                Some(&mut updated),
                                Some(&set_names),
                                txn,
                                catalog,
                                params,
                            )? {
                                continue;
                            }
                            self.compute_generated(table, &mut updated, params)?;
                            advanced::check_rls_write(catalog, table, "update", &updated, params)?;
                            self.enforce_checks(table, &updated, txn, catalog, params)?;
                            self.enforce_fk_child(table, &updated, txn, catalog)?;
                            self.check_special_unique(
                                table,
                                catalog,
                                &updated,
                                Some(existing_id),
                                txn,
                                params,
                            )?;
                            self.db
                                .engine
                                .update(txn, table.id, existing_id, updated.clone())
                                .map_err(|e| self.write_conflict_context(e, table))?;
                            self.capture_change(table, ChangeOp::Update, existing_id, &updated);
                            self.fire_triggers(
                                table,
                                parser::TriggerTiming::After,
                                parser::TriggerEvent::Update,
                                Some(&existing),
                                Some(&mut updated.clone()),
                                Some(&set_names),
                                txn,
                                catalog,
                                params,
                            )?;
                            if want_images {
                                images.push(updated);
                            }
                            inserted += 1;
                            continue;
                        }
                    }
                }
            }
            advanced::check_rls_write(catalog, table, "insert", &record, params)?;
            if catalog.is_partitioned(table.id) {
                let child = self.route_partition(table, catalog, &record)?;
                // Child columns have their own FieldIds; remap by name.
                let mut child_record = Record::new();
                for col in child.active_columns() {
                    let parent_col = table.column(&col.name).unwrap();
                    if let Some(v) = record.get(parent_col.field_id) {
                        child_record.fields.insert(col.field_id, v.clone());
                    }
                }
                self.check_special_unique(&child, catalog, &child_record, None, txn, params)?;
                let row_id = self.db.engine.insert(txn, child.id, child_record.clone())?;
                self.capture_change(&child, ChangeOp::Insert, row_id, &child_record);
                if has_after_triggers {
                    self.fire_triggers(
                        table,
                        parser::TriggerTiming::After,
                        parser::TriggerEvent::Insert,
                        None,
                        Some(&mut record.clone()),
                        None,
                        txn,
                        catalog,
                        params,
                    )?;
                }
                if want_images {
                    images.push(record);
                }
                inserted += 1;
                continue;
            }
            self.check_special_unique(table, catalog, &record, None, txn, params)?;
            let row_id = self.db.engine.insert(txn, table.id, record.clone())?;
            self.capture_change(table, ChangeOp::Insert, row_id, &record);
            if has_after_triggers {
                self.fire_triggers(
                    table,
                    parser::TriggerTiming::After,
                    parser::TriggerEvent::Insert,
                    None,
                    Some(&mut record.clone()),
                    None,
                    txn,
                    catalog,
                    params,
                )?;
            }
            if want_images {
                images.push(record);
            }
            inserted += 1;
        }
        self.fire_statement_triggers(
            table,
            parser::TriggerTiming::After,
            parser::TriggerEvent::Insert,
            None,
            txn,
            catalog,
            params,
        )?;
        match returning {
            Some(projections) => {
                let (columns, rows) =
                    self.project_returning(table, &projections, &images, txn, catalog, params)?;
                Ok(QueryResult {
                    columns,
                    rows,
                    rows_affected: inserted,
                    message: format!("INSERT 0 {inserted}"),
                })
            }
            None => Ok(QueryResult::affected(
                inserted,
                format!("INSERT 0 {inserted}"),
            )),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn scan_for_write_alias(
        &self,
        command: &str,
        table: &TableDef,
        alias: Option<&str>,
        where_: &Option<Expr>,
        txn: TxnId,
        catalog: &Catalog,
        params: &[Value],
    ) -> Result<Vec<(u64, Record)>> {
        // The write target scan applies UPDATE/DELETE row policies.
        let prev_rls = advanced::set_rls_command(command);
        let result = self.scan_for_write_alias_inner(table, alias, where_, txn, catalog, params);
        advanced::restore_rls_command(prev_rls);
        result
    }

    #[allow(clippy::too_many_arguments)]
    fn scan_for_write_alias_inner(
        &self,
        table: &TableDef,
        alias: Option<&str>,
        where_: &Option<Expr>,
        txn: TxnId,
        catalog: &Catalog,
        params: &[Value],
    ) -> Result<Vec<(u64, Record)>> {
        // Reuse the planner with a synthetic SELECT * so UPDATE/DELETE get
        // index selection + pushdown too.
        let select = SelectStmt {
            ctes: Vec::new(),
            unions: Vec::new(),
            distinct: false,
            projections: vec![parser::Projection::Star(None)],
            from: parser::TableRef {
                name: table.name.clone(),
                alias: alias.unwrap_or(&table.name).to_string(),
                func_args: None,
                column_aliases: Vec::new(),
            },
            joins: Vec::new(),
            where_: where_.clone(),
            group_by: Vec::new(),
            grouping_sets: None,
            having: None,
            order_by: Vec::new(),
            limit: None,
            offset: None,
            locking: None,
            as_of_revision: None,
            as_of_timestamp_micros: None,
        };
        let plans = query::build_plans(catalog, &select, params)?;
        let plan: &TablePlan = &plans[0];
        let (rows, _stat) = scan_plan(&self.db, txn, plan, params, self.pinned_revision)?;
        let mut out = Vec::new();
        for (row_id, record) in rows {
            if let Some(w) = where_ {
                let ctx = materialize(plan, &record);
                let value = eval_resolved(
                    &self.db,
                    txn,
                    catalog,
                    w,
                    Some(&ctx),
                    None,
                    params,
                    self.pinned_revision,
                    &Sources::new(),
                )?;
                if query::truthy(&value)? != Some(true) {
                    continue;
                }
            }
            out.push((row_id, record));
        }
        Ok(out)
    }

    /// Materialise UPDATE .. FROM / DELETE .. USING sources as row
    /// contexts (alias-qualified). Cartesian combinations are built by
    /// the caller; first match wins (documented).
    fn materialize_join_sources(
        &mut self,
        refs: &[parser::TableRef],
        txn: TxnId,
        catalog: &Catalog,
        params: &[Value],
    ) -> Result<Vec<Vec<query::CtxRow>>> {
        let mut out = Vec::new();
        for r in refs {
            let select = SelectStmt {
                ctes: Vec::new(),
                unions: Vec::new(),
                distinct: false,
                projections: vec![parser::Projection::Star(None)],
                from: r.clone(),
                joins: Vec::new(),
                where_: None,
                group_by: Vec::new(),
                grouping_sets: None,
                having: None,
                order_by: Vec::new(),
                limit: None,
                offset: None,
                locking: None,
                as_of_revision: None,
                as_of_timestamp_micros: None,
            };
            let (result, _) = execute_select(
                &self.db,
                txn,
                catalog,
                &select,
                params,
                self.pinned_revision,
            )?;
            let rows = result
                .rows
                .into_iter()
                .map(|row| query::CtxRow {
                    cols: result
                        .columns
                        .iter()
                        .zip(row)
                        .map(|(name, value)| query::ColVal {
                            qualifier: std::sync::Arc::from(r.alias.as_str()),
                            name: std::sync::Arc::from(name.as_str()),
                            value,
                        })
                        .collect(),
                })
                .collect();
            out.push(rows);
        }
        Ok(out)
    }

    /// First combination of FROM/USING rows (cartesian, in order) whose
    /// combined context with `target` satisfies `where_` (or the first
    /// combination when there is no WHERE). None = no match.
    #[allow(clippy::too_many_arguments)]
    fn first_join_match(
        &mut self,
        target: &query::CtxRow,
        sources: &[Vec<query::CtxRow>],
        where_: &Option<Expr>,
        txn: TxnId,
        catalog: &Catalog,
        params: &[Value],
    ) -> Result<Option<query::CtxRow>> {
        fn combos(
            sources: &[Vec<query::CtxRow>],
            idx: usize,
            current: &mut Vec<query::ColVal>,
            out: &mut Vec<Vec<query::ColVal>>,
        ) -> Result<()> {
            if idx == sources.len() {
                out.push(current.clone());
                if out.len() > 1_000_000 {
                    return Err(VaziError::invalid(
                        "UPDATE FROM / DELETE USING combination count too large",
                    ));
                }
                return Ok(());
            }
            for row in &sources[idx] {
                let mark = current.len();
                current.extend(row.cols.clone());
                combos(sources, idx + 1, current, out)?;
                current.truncate(mark);
            }
            Ok(())
        }
        let mut all = Vec::new();
        combos(sources, 0, &mut Vec::new(), &mut all)?;
        for extra in all {
            let mut combined = target.clone();
            combined.cols.extend(extra);
            match where_ {
                None => return Ok(Some(combined)),
                Some(w) => {
                    let v = eval_resolved(
                        &self.db,
                        txn,
                        catalog,
                        w,
                        Some(&combined),
                        None,
                        params,
                        self.pinned_revision,
                        &Sources::new(),
                    )?;
                    if query::truthy(&v)? == Some(true) {
                        return Ok(Some(combined));
                    }
                }
            }
        }
        Ok(None)
    }

    #[allow(clippy::too_many_arguments)]
    fn exec_update(
        &mut self,
        table_name: &str,
        alias: Option<String>,
        sets: Vec<(String, Expr)>,
        from: Vec<parser::TableRef>,
        where_: Option<Expr>,
        returning: Option<Vec<parser::Projection>>,
        txn: TxnId,
        catalog: &Catalog,
        params: &[Value],
    ) -> Result<QueryResult> {
        self.exec_update_inner(
            table_name, alias, sets, from, where_, returning, txn, catalog, params, true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn exec_update_inner(
        &mut self,
        table_name: &str,
        alias: Option<String>,
        sets: Vec<(String, Expr)>,
        from: Vec<parser::TableRef>,
        where_: Option<Expr>,
        returning: Option<Vec<parser::Projection>>,
        txn: TxnId,
        catalog: &Catalog,
        params: &[Value],
        statement_triggers: bool,
    ) -> Result<QueryResult> {
        let table = catalog.table(table_name).ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedTable,
                format!("table {table_name} does not exist"),
            )
        })?;
        let set_names: Vec<String> = sets.iter().map(|(n, _)| n.clone()).collect();
        if statement_triggers {
            self.fire_statement_triggers(
                table,
                parser::TriggerTiming::Before,
                parser::TriggerEvent::Update,
                Some(&set_names),
                txn,
                catalog,
                params,
            )?;
        }
        if catalog.is_partitioned(table.id) {
            if !from.is_empty() {
                return Err(VaziError::invalid(
                    "UPDATE .. FROM on a partitioned table is not supported",
                ));
            }
            let mut total = 0u64;
            let mut all_rows = Vec::new();
            let mut columns = Vec::new();
            for part in catalog.partitions_of(table.id) {
                if part.child_table_id == 0 {
                    continue;
                }
                let child = catalog
                    .tables
                    .iter()
                    .find(|t| t.id == part.child_table_id)
                    .unwrap()
                    .clone();
                let r = self.exec_update_inner(
                    &child.name,
                    alias.clone(),
                    sets.clone(),
                    Vec::new(),
                    where_.clone(),
                    returning.clone(),
                    txn,
                    catalog,
                    params,
                    false,
                )?;
                total += r.rows_affected;
                columns = r.columns;
                all_rows.extend(r.rows);
            }
            if statement_triggers {
                self.fire_statement_triggers(
                    table,
                    parser::TriggerTiming::After,
                    parser::TriggerEvent::Update,
                    Some(&set_names),
                    txn,
                    catalog,
                    params,
                )?;
            }
            return Ok(QueryResult {
                columns,
                rows: all_rows,
                rows_affected: total,
                message: format!("UPDATE {total}"),
            });
        }
        let set_columns: Vec<ColumnDef> = sets
            .iter()
            .map(|(name, expr)| {
                let col = table.column(name).cloned().ok_or_else(|| {
                    VaziError::new(
                        ErrorCode::UndefinedColumn,
                        format!("column {name} does not exist on {table_name}"),
                    )
                })?;
                // SET col = DEFAULT is allowed for generated/identity
                // columns (regenerates the value), explicit values not.
                if col.generated_expr.is_some() && !matches!(expr, Expr::Default) {
                    return Err(VaziError::invalid(format!(
                        "cannot update generated column {name}"
                    )));
                }
                if col.identity && col.identity_always && !matches!(expr, Expr::Default) {
                    return Err(VaziError::invalid(format!(
                        "cannot update GENERATED ALWAYS identity column {name}"
                    )));
                }
                Ok(col)
            })
            .collect::<Result<Vec<_>>>()?;
        let from_sources = if from.is_empty() {
            Vec::new()
        } else {
            self.materialize_join_sources(&from, txn, catalog, params)?
        };
        // With FROM, WHERE may reference the joined tables, so the
        // target scan is unfiltered and matching happens per row.
        let rows = if from.is_empty() {
            self.scan_for_write_alias(
                "update",
                table,
                alias.as_deref(),
                &where_,
                txn,
                catalog,
                params,
            )?
        } else {
            self.scan_for_write_alias(
                "update",
                table,
                alias.as_deref(),
                &None,
                txn,
                catalog,
                params,
            )?
        };
        let plan = TablePlan::simple(
            table.clone(),
            alias.clone().unwrap_or_else(|| table.name.clone()),
        );
        let mut updated = 0u64;
        let mut images: Vec<Record> = Vec::new();
        for (row_id, old_record) in rows {
            let mut record = old_record.clone();
            let target_ctx = materialize(&plan, &record);
            let ctx = if from.is_empty() {
                target_ctx
            } else {
                match self.first_join_match(
                    &target_ctx,
                    &from_sources,
                    &where_,
                    txn,
                    catalog,
                    params,
                )? {
                    Some(combined) => combined,
                    None => continue,
                }
            };
            self.db
                .check_row_write_lock(txn, table.id, row_id, table_name)?;
            for (col, (_, expr)) in set_columns.iter().zip(&sets) {
                let v = if matches!(expr, Expr::Default) {
                    default_value_db(&self.db, table, col)?
                } else {
                    eval_resolved(
                        &self.db,
                        txn,
                        catalog,
                        expr,
                        Some(&ctx),
                        None,
                        params,
                        self.pinned_revision,
                        &Sources::new(),
                    )?
                };
                record.fields.insert(col.field_id, value::coerce(v, col)?);
            }
            for col in table.active_columns() {
                record
                    .fields
                    .entry(col.field_id)
                    .or_insert_with(|| col.default.clone().unwrap_or(Value::Null));
            }
            self.compute_generated(table, &mut record, params)?;
            let touched: HashSet<vazi_core::FieldId> =
                set_columns.iter().map(|c| c.field_id).collect();
            let mut record = self.project_write(table, record, &touched)?;
            if !self.fire_triggers(
                table,
                parser::TriggerTiming::Before,
                parser::TriggerEvent::Update,
                Some(&old_record),
                Some(&mut record),
                Some(&set_names),
                txn,
                catalog,
                params,
            )? {
                continue;
            }
            advanced::check_rls_write(catalog, table, "update", &record, params)?;
            self.enforce_checks(table, &record, txn, catalog, params)?;
            self.enforce_fk_child(table, &record, txn, catalog)?;
            self.check_special_unique(table, catalog, &record, Some(row_id), txn, params)?;
            // Parent-side: referenced-key change actions (RESTRICT etc.)
            // run before the row itself changes.
            self.enforce_fk_parent(table, &old_record, Some(&record), txn, catalog, params, 0)?;
            self.db
                .engine
                .update(txn, table.id, row_id, record.clone())
                .map_err(|e| self.write_conflict_context(e, table))?;
            self.capture_change(table, ChangeOp::Update, row_id, &record);
            self.fire_triggers(
                table,
                parser::TriggerTiming::After,
                parser::TriggerEvent::Update,
                Some(&old_record),
                Some(&mut record.clone()),
                Some(&set_names),
                txn,
                catalog,
                params,
            )?;
            images.push(record);
            updated += 1;
        }
        if statement_triggers {
            self.fire_statement_triggers(
                table,
                parser::TriggerTiming::After,
                parser::TriggerEvent::Update,
                Some(&set_names),
                txn,
                catalog,
                params,
            )?;
        }
        match returning {
            Some(projections) => {
                let (columns, rows) =
                    self.project_returning(table, &projections, &images, txn, catalog, params)?;
                Ok(QueryResult {
                    columns,
                    rows,
                    rows_affected: updated,
                    message: format!("UPDATE {updated}"),
                })
            }
            None => Ok(QueryResult::affected(updated, format!("UPDATE {updated}"))),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn exec_delete(
        &mut self,
        table_name: &str,
        alias: Option<String>,
        using: Vec<parser::TableRef>,
        where_: Option<Expr>,
        returning: Option<Vec<parser::Projection>>,
        txn: TxnId,
        catalog: &Catalog,
        params: &[Value],
    ) -> Result<QueryResult> {
        self.exec_delete_inner(
            table_name, alias, using, where_, returning, txn, catalog, params, true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn exec_delete_inner(
        &mut self,
        table_name: &str,
        alias: Option<String>,
        using: Vec<parser::TableRef>,
        where_: Option<Expr>,
        returning: Option<Vec<parser::Projection>>,
        txn: TxnId,
        catalog: &Catalog,
        params: &[Value],
        statement_triggers: bool,
    ) -> Result<QueryResult> {
        let table = catalog.table(table_name).ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedTable,
                format!("table {table_name} does not exist"),
            )
        })?;
        if statement_triggers {
            self.fire_statement_triggers(
                table,
                parser::TriggerTiming::Before,
                parser::TriggerEvent::Delete,
                None,
                txn,
                catalog,
                params,
            )?;
        }
        if catalog.is_partitioned(table.id) {
            if !using.is_empty() {
                return Err(VaziError::invalid(
                    "DELETE .. USING on a partitioned table is not supported",
                ));
            }
            let mut total = 0u64;
            let mut all_rows = Vec::new();
            let mut columns = Vec::new();
            for part in catalog.partitions_of(table.id) {
                if part.child_table_id == 0 {
                    continue;
                }
                let child = catalog
                    .tables
                    .iter()
                    .find(|t| t.id == part.child_table_id)
                    .unwrap()
                    .clone();
                let r = self.exec_delete_inner(
                    &child.name,
                    alias.clone(),
                    Vec::new(),
                    where_.clone(),
                    returning.clone(),
                    txn,
                    catalog,
                    params,
                    false,
                )?;
                total += r.rows_affected;
                columns = r.columns;
                all_rows.extend(r.rows);
            }
            if statement_triggers {
                self.fire_statement_triggers(
                    table,
                    parser::TriggerTiming::After,
                    parser::TriggerEvent::Delete,
                    None,
                    txn,
                    catalog,
                    params,
                )?;
            }
            return Ok(QueryResult {
                columns,
                rows: all_rows,
                rows_affected: total,
                message: format!("DELETE {total}"),
            });
        }
        let touched: HashSet<vazi_core::FieldId> =
            table.active_columns().iter().map(|c| c.field_id).collect();
        // Compatibility gate for deletes (old_writes=false blocks them).
        {
            let compat = self.db.compat_snapshot();
            if let Some(rev) = self
                .pinned_revision
                .or_else(|| compat.effective_canonical(self.db.active_revision_id()))
            {
                compat::check_write(&compat, table.id, &table.name, rev, &touched)?;
            }
        }
        let using_sources = if using.is_empty() {
            Vec::new()
        } else {
            self.materialize_join_sources(&using, txn, catalog, params)?
        };
        let rows = if using.is_empty() {
            self.scan_for_write_alias(
                "delete",
                table,
                alias.as_deref(),
                &where_,
                txn,
                catalog,
                params,
            )?
        } else {
            self.scan_for_write_alias(
                "delete",
                table,
                alias.as_deref(),
                &None,
                txn,
                catalog,
                params,
            )?
        };
        let plan = TablePlan::simple(
            table.clone(),
            alias.clone().unwrap_or_else(|| table.name.clone()),
        );
        let mut deleted = 0u64;
        let mut images: Vec<Record> = Vec::new();
        for (row_id, record) in rows {
            // A cascade from an earlier row in this statement may have
            // already removed this row; skip if it is gone.
            let still_there = self
                .db
                .engine
                .scan(txn, table.id)?
                .iter()
                .any(|(id, _)| *id == row_id);
            if !still_there {
                continue;
            }
            if !using.is_empty() {
                let target_ctx = materialize(&plan, &record);
                if self
                    .first_join_match(&target_ctx, &using_sources, &where_, txn, catalog, params)?
                    .is_none()
                {
                    continue;
                }
            }
            self.db
                .check_row_write_lock(txn, table.id, row_id, table_name)?;
            if !self.fire_triggers(
                table,
                parser::TriggerTiming::Before,
                parser::TriggerEvent::Delete,
                Some(&record),
                None,
                None,
                txn,
                catalog,
                params,
            )? {
                continue;
            }
            self.enforce_fk_parent(table, &record, None, txn, catalog, params, 0)?;
            self.db
                .engine
                .delete(txn, table.id, row_id)
                .map_err(|e| self.write_conflict_context(e, table))?;
            self.capture_change(table, ChangeOp::Delete, row_id, &record);
            self.fire_triggers(
                table,
                parser::TriggerTiming::After,
                parser::TriggerEvent::Delete,
                Some(&record),
                None,
                None,
                txn,
                catalog,
                params,
            )?;
            images.push(record);
            deleted += 1;
        }
        if statement_triggers {
            self.fire_statement_triggers(
                table,
                parser::TriggerTiming::After,
                parser::TriggerEvent::Delete,
                None,
                txn,
                catalog,
                params,
            )?;
        }
        match returning {
            Some(projections) => {
                let (columns, rows) =
                    self.project_returning(table, &projections, &images, txn, catalog, params)?;
                Ok(QueryResult {
                    columns,
                    rows,
                    rows_affected: deleted,
                    message: format!("DELETE {deleted}"),
                })
            }
            None => Ok(QueryResult::affected(deleted, format!("DELETE {deleted}"))),
        }
    }
}

// ---------------------------------------------------------------------------
// Phase C trigger helpers (free functions)
// ---------------------------------------------------------------------------

/// Row context exposing NEW.col / OLD.col to WHEN and SET NEW exprs.
fn trigger_ctx(table: &TableDef, old: Option<&Record>, new: Option<&Record>) -> query::CtxRow {
    let mut cols = Vec::new();
    for (qualifier, record) in [("old", old), ("new", new)] {
        if let Some(record) = record {
            for col in table.active_columns() {
                cols.push(query::ColVal {
                    qualifier: std::sync::Arc::from(qualifier),
                    name: std::sync::Arc::from(col.name.as_str()),
                    value: record
                        .fields
                        .get(&col.field_id)
                        .cloned()
                        .unwrap_or(Value::Null),
                });
            }
        }
    }
    query::CtxRow { cols }
}

/// Re-parse a stored trigger body. Body SQL was rendered by
/// `statement_to_sql` at CREATE TRIGGER time; SET NEW.col = .. is not a
/// top-level statement, so split on top-level semicolons first (string
/// literals are single-quote escaped by expr_string, honoured here).
fn parse_trigger_body(body_sql: &str) -> Result<Vec<Statement>> {
    let mut parts: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut chars = body_sql.chars().peekable();
    let mut in_string = false;
    while let Some(c) = chars.next() {
        if in_string {
            current.push(c);
            if c == '\'' {
                if chars.peek() == Some(&'\'') {
                    current.push(chars.next().unwrap());
                } else {
                    in_string = false;
                }
            }
            continue;
        }
        match c {
            '\'' => {
                in_string = true;
                current.push(c);
            }
            ';' => {
                if !current.trim().is_empty() {
                    parts.push(std::mem::take(&mut current));
                } else {
                    current.clear();
                }
            }
            _ => current.push(c),
        }
    }
    if !current.trim().is_empty() {
        parts.push(current);
    }
    let mut out = Vec::new();
    for part in parts {
        let trimmed = part.trim();
        let lower = trimmed.to_ascii_lowercase();
        if let Some(rest) = lower.strip_prefix("set new.") {
            let _ = rest;
            // SET NEW.<col> = <expr>
            let after = &trimmed["set new.".len()..];
            let (column, expr_sql) = after
                .split_once('=')
                .ok_or_else(|| VaziError::internal("corrupt stored trigger SET NEW"))?;
            out.push(Statement::TriggerSetNew {
                column: column.trim().to_string(),
                expr: parser::parse_expr_only(expr_sql.trim())?,
            });
        } else if lower == "return null" {
            out.push(Statement::TriggerReturn {
                null: true,
                new: false,
            });
        } else if lower == "return new" {
            out.push(Statement::TriggerReturn {
                null: false,
                new: true,
            });
        } else if lower == "return old" {
            out.push(Statement::TriggerReturn {
                null: false,
                new: false,
            });
        } else {
            out.extend(parse_all(trimmed)?);
        }
    }
    Ok(out)
}

/// Render a trigger-body statement back to SQL for catalog storage.
fn statement_to_sql(stmt: &Statement) -> String {
    match stmt {
        Statement::Insert {
            table,
            columns,
            rows,
            select,
            returning,
            on_conflict,
        } => {
            let cols = match columns {
                Some(cols) => format!(" ({})", cols.join(", ")),
                None => String::new(),
            };
            let mut out = format!("INSERT INTO {table}{cols} ");
            if let Some(select) = select {
                out.push_str(&select_to_sql(select));
            } else if columns.as_ref().map(|c| c.is_empty()).unwrap_or(false) {
                out.push_str("DEFAULT VALUES");
            } else {
                out.push_str("VALUES ");
                out.push_str(
                    &rows
                        .iter()
                        .map(|row| {
                            format!(
                                "({})",
                                row.iter().map(expr_string).collect::<Vec<_>>().join(", ")
                            )
                        })
                        .collect::<Vec<_>>()
                        .join(", "),
                );
            }
            match on_conflict {
                Some(parser::OnConflict::DoNothing { target }) => {
                    out.push_str(" ON CONFLICT");
                    if let Some(target) = target {
                        out.push_str(&format!(" ({})", target.join(", ")));
                    }
                    out.push_str(" DO NOTHING");
                }
                Some(parser::OnConflict::DoUpdate {
                    target,
                    sets,
                    where_,
                }) => {
                    out.push_str(&format!(
                        " ON CONFLICT ({}) DO UPDATE SET {}",
                        target.join(", "),
                        sets.iter()
                            .map(|(c, e)| format!("{c} = {}", expr_string(e)))
                            .collect::<Vec<_>>()
                            .join(", ")
                    ));
                    if let Some(w) = where_ {
                        out.push_str(&format!(" WHERE {}", expr_string(w)));
                    }
                }
                None => {}
            }
            if let Some(returning) = returning {
                out.push_str(&format!(" RETURNING {}", projections_to_sql(returning)));
            }
            out
        }
        Statement::Update {
            table,
            alias,
            sets,
            from,
            where_,
            returning,
        } => {
            let mut out = format!("UPDATE {table}");
            if let Some(alias) = alias {
                out.push_str(&format!(" AS {alias}"));
            }
            out.push_str(&format!(
                " SET {}",
                sets.iter()
                    .map(|(col, expr)| format!("{col} = {}", expr_string(expr)))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
            if !from.is_empty() {
                out.push_str(&format!(
                    " FROM {}",
                    from.iter()
                        .map(|t| match &t.func_args {
                            Some(args) => format!(
                                "{}({}) AS {}",
                                t.name,
                                args.iter().map(expr_string).collect::<Vec<_>>().join(", "),
                                t.alias
                            ),
                            None if t.alias != t.name => {
                                format!("{} AS {}", t.name, t.alias)
                            }
                            None => t.name.clone(),
                        })
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
            if let Some(where_) = where_ {
                out.push_str(&format!(" WHERE {}", expr_string(where_)));
            }
            if let Some(returning) = returning {
                out.push_str(&format!(" RETURNING {}", projections_to_sql(returning)));
            }
            out
        }
        Statement::Delete {
            table,
            alias,
            using,
            where_,
            returning,
        } => {
            let mut out = format!("DELETE FROM {table}");
            if let Some(alias) = alias {
                out.push_str(&format!(" AS {alias}"));
            }
            if !using.is_empty() {
                out.push_str(&format!(
                    " USING {}",
                    using
                        .iter()
                        .map(|t| match &t.func_args {
                            Some(args) => format!(
                                "{}({}) AS {}",
                                t.name,
                                args.iter().map(expr_string).collect::<Vec<_>>().join(", "),
                                t.alias
                            ),
                            None if t.alias != t.name => {
                                format!("{} AS {}", t.name, t.alias)
                            }
                            None => t.name.clone(),
                        })
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
            if let Some(where_) = where_ {
                out.push_str(&format!(" WHERE {}", expr_string(where_)));
            }
            if let Some(returning) = returning {
                out.push_str(&format!(" RETURNING {}", projections_to_sql(returning)));
            }
            out
        }
        Statement::TriggerReturn { null, new } => {
            if *null {
                "RETURN NULL".to_string()
            } else if *new {
                "RETURN NEW".to_string()
            } else {
                "RETURN OLD".to_string()
            }
        }
        Statement::Select(select) => select_to_sql(select),
        Statement::Call { name, args } => format!(
            "CALL {name}({})",
            args.iter().map(expr_string).collect::<Vec<_>>().join(", ")
        ),
        Statement::TriggerSetNew { column, expr } => {
            format!("SET NEW.{column} = {}", expr_string(expr))
        }
        other => format!("{other:?}"),
    }
}

fn projections_to_sql(projections: &[parser::Projection]) -> String {
    projections
        .iter()
        .map(|p| match p {
            parser::Projection::Star(None) => "*".to_string(),
            parser::Projection::Star(Some(a)) => format!("{a}.*"),
            parser::Projection::Expr(e, alias) => match alias {
                Some(a) => format!("{} AS {a}", expr_string(e)),
                None => expr_string(e),
            },
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// All expressions inside a trigger-body statement (for NEW/OLD checks).
fn statement_exprs(stmt: &Statement) -> Vec<&Expr> {
    let mut out = Vec::new();
    match stmt {
        Statement::Insert {
            rows,
            select,
            returning,
            on_conflict,
            ..
        } => {
            for row in rows {
                out.extend(row.iter());
            }
            if let Some(select) = select {
                select_exprs(select, &mut out);
            }
            if let Some(parser::OnConflict::DoUpdate { sets, where_, .. }) = on_conflict {
                out.extend(sets.iter().map(|(_, e)| e));
                if let Some(w) = where_ {
                    out.push(w);
                }
            }
            if let Some(returning) = returning {
                for proj in returning {
                    if let parser::Projection::Expr(e, _) = proj {
                        out.push(e);
                    }
                }
            }
        }
        Statement::Update {
            sets,
            from,
            where_,
            returning,
            ..
        } => {
            out.extend(sets.iter().map(|(_, e)| e));
            for t in from {
                if let Some(args) = &t.func_args {
                    out.extend(args.iter());
                }
            }
            if let Some(w) = where_ {
                out.push(w);
            }
            if let Some(returning) = returning {
                for proj in returning {
                    if let parser::Projection::Expr(e, _) = proj {
                        out.push(e);
                    }
                }
            }
        }
        Statement::Delete {
            using,
            where_,
            returning,
            ..
        } => {
            for t in using {
                if let Some(args) = &t.func_args {
                    out.extend(args.iter());
                }
            }
            if let Some(w) = where_ {
                out.push(w);
            }
            if let Some(returning) = returning {
                for proj in returning {
                    if let parser::Projection::Expr(e, _) = proj {
                        out.push(e);
                    }
                }
            }
        }
        Statement::Select(select) => select_exprs(select, &mut out),
        _ => {}
    }
    out
}

fn select_exprs<'a>(select: &'a SelectStmt, out: &mut Vec<&'a Expr>) {
    for proj in &select.projections {
        if let parser::Projection::Expr(e, _) = proj {
            out.push(e);
        }
    }
    for join in &select.joins {
        out.push(&join.on);
    }
    if let Some(w) = &select.where_ {
        out.push(w);
    }
    out.extend(select.group_by.iter());
    if let Some(h) = &select.having {
        out.push(h);
    }
    out.extend(select.order_by.iter().map(|(e, _, _)| e));
    if let Some(sets) = &select.grouping_sets {
        for set in sets {
            out.extend(set.iter());
        }
    }
    for t in std::iter::once(&select.from).chain(select.joins.iter().map(|j| &j.table)) {
        if let Some(args) = &t.func_args {
            out.extend(args.iter());
        }
    }
    for (_, _, part) in &select.unions {
        select_exprs(part, out);
    }
    for cte in &select.ctes {
        select_exprs(&cte.select, out);
    }
}

/// Replace NEW.col / OLD.col references with literal row-image values.
fn substitute_new_old_expr(
    expr: &Expr,
    table: &TableDef,
    old: Option<&Record>,
    new: Option<&Record>,
) -> Expr {
    match expr {
        Expr::Column {
            qualifier: Some(q),
            name,
        } if q.eq_ignore_ascii_case("new") || q.eq_ignore_ascii_case("old") => {
            let record = if q.eq_ignore_ascii_case("new") {
                new
            } else {
                old
            };
            match (record, table.column(name)) {
                (Some(record), Some(col)) => Expr::Literal(
                    record
                        .fields
                        .get(&col.field_id)
                        .cloned()
                        .unwrap_or(Value::Null),
                ),
                _ => Expr::Literal(Value::Null),
            }
        }
        Expr::Unary { op, expr } => Expr::Unary {
            op: *op,
            expr: Box::new(substitute_new_old_expr(expr, table, old, new)),
        },
        Expr::Binary { op, left, right } => Expr::Binary {
            op: *op,
            left: Box::new(substitute_new_old_expr(left, table, old, new)),
            right: Box::new(substitute_new_old_expr(right, table, old, new)),
        },
        Expr::IsNull { expr, negated } => Expr::IsNull {
            expr: Box::new(substitute_new_old_expr(expr, table, old, new)),
            negated: *negated,
        },
        Expr::In {
            expr,
            list,
            negated,
        } => Expr::In {
            expr: Box::new(substitute_new_old_expr(expr, table, old, new)),
            list: list
                .iter()
                .map(|e| substitute_new_old_expr(e, table, old, new))
                .collect(),
            negated: *negated,
        },
        Expr::Like {
            expr,
            pattern,
            negated,
            ilike,
        } => Expr::Like {
            expr: Box::new(substitute_new_old_expr(expr, table, old, new)),
            pattern: Box::new(substitute_new_old_expr(pattern, table, old, new)),
            negated: *negated,
            ilike: *ilike,
        },
        Expr::Between {
            expr,
            lo,
            hi,
            negated,
        } => Expr::Between {
            expr: Box::new(substitute_new_old_expr(expr, table, old, new)),
            lo: Box::new(substitute_new_old_expr(lo, table, old, new)),
            hi: Box::new(substitute_new_old_expr(hi, table, old, new)),
            negated: *negated,
        },
        Expr::Func {
            name,
            args,
            star,
            distinct,
            filter,
            agg_order,
        } => Expr::Func {
            name: name.clone(),
            args: args
                .iter()
                .map(|e| substitute_new_old_expr(e, table, old, new))
                .collect(),
            star: *star,
            distinct: *distinct,
            filter: filter
                .as_ref()
                .map(|f| Box::new(substitute_new_old_expr(f, table, old, new))),
            agg_order: agg_order
                .iter()
                .map(|(e, asc, nf)| (substitute_new_old_expr(e, table, old, new), *asc, *nf))
                .collect(),
        },
        Expr::IsDistinct {
            expr,
            other,
            negated,
        } => Expr::IsDistinct {
            expr: Box::new(substitute_new_old_expr(expr, table, old, new)),
            other: Box::new(substitute_new_old_expr(other, table, old, new)),
            negated: *negated,
        },
        Expr::IsBool {
            expr,
            kind,
            negated,
        } => Expr::IsBool {
            expr: Box::new(substitute_new_old_expr(expr, table, old, new)),
            kind: *kind,
            negated: *negated,
        },
        Expr::AnyAll {
            expr,
            op,
            array,
            all,
        } => Expr::AnyAll {
            expr: Box::new(substitute_new_old_expr(expr, table, old, new)),
            op: *op,
            array: Box::new(substitute_new_old_expr(array, table, old, new)),
            all: *all,
        },
        Expr::Subscript { expr, index } => Expr::Subscript {
            expr: Box::new(substitute_new_old_expr(expr, table, old, new)),
            index: Box::new(substitute_new_old_expr(index, table, old, new)),
        },
        Expr::Case {
            operand,
            whens,
            else_,
        } => Expr::Case {
            operand: operand
                .as_ref()
                .map(|e| Box::new(substitute_new_old_expr(e, table, old, new))),
            whens: whens
                .iter()
                .map(|(a, b)| {
                    (
                        substitute_new_old_expr(a, table, old, new),
                        substitute_new_old_expr(b, table, old, new),
                    )
                })
                .collect(),
            else_: else_
                .as_ref()
                .map(|e| Box::new(substitute_new_old_expr(e, table, old, new))),
        },
        Expr::Subquery(select) => {
            Expr::Subquery(Box::new(substitute_new_old_select(select, table, old, new)))
        }
        Expr::InSubquery {
            expr,
            select,
            negated,
        } => Expr::InSubquery {
            expr: Box::new(substitute_new_old_expr(expr, table, old, new)),
            select: Box::new(substitute_new_old_select(select, table, old, new)),
            negated: *negated,
        },
        Expr::Exists(select) => {
            Expr::Exists(Box::new(substitute_new_old_select(select, table, old, new)))
        }
        Expr::JsonOp {
            expr,
            path,
            as_text,
        } => Expr::JsonOp {
            expr: Box::new(substitute_new_old_expr(expr, table, old, new)),
            path: Box::new(substitute_new_old_expr(path, table, old, new)),
            as_text: *as_text,
        },
        Expr::ArrayLiteral(items) => Expr::ArrayLiteral(
            items
                .iter()
                .map(|e| substitute_new_old_expr(e, table, old, new))
                .collect(),
        ),
        Expr::Cast { expr, ty } => Expr::Cast {
            expr: Box::new(substitute_new_old_expr(expr, table, old, new)),
            ty: ty.clone(),
        },
        Expr::Window {
            name,
            args,
            star,
            partition_by,
            order_by,
            frame,
        } => Expr::Window {
            name: name.clone(),
            args: args
                .iter()
                .map(|e| substitute_new_old_expr(e, table, old, new))
                .collect(),
            star: *star,
            partition_by: partition_by
                .iter()
                .map(|e| substitute_new_old_expr(e, table, old, new))
                .collect(),
            order_by: order_by
                .iter()
                .map(|(e, asc, nf)| (substitute_new_old_expr(e, table, old, new), *asc, *nf))
                .collect(),
            frame: frame.as_ref().map(|frame| {
                let bound = |b: &parser::FrameBound| match b {
                    parser::FrameBound::Preceding(e) => parser::FrameBound::Preceding(Box::new(
                        substitute_new_old_expr(e, table, old, new),
                    )),
                    parser::FrameBound::Following(e) => parser::FrameBound::Following(Box::new(
                        substitute_new_old_expr(e, table, old, new),
                    )),
                    other => other.clone(),
                };
                parser::WindowFrame {
                    kind: frame.kind,
                    start: bound(&frame.start),
                    end: bound(&frame.end),
                    exclusion: frame.exclusion,
                }
            }),
        },
        other => other.clone(),
    }
}

fn substitute_new_old_select(
    select: &SelectStmt,
    table: &TableDef,
    old: Option<&Record>,
    new: Option<&Record>,
) -> SelectStmt {
    let mut out = select.clone();
    for cte in &mut out.ctes {
        cte.select = substitute_new_old_select(&cte.select, table, old, new);
    }
    for proj in &mut out.projections {
        if let parser::Projection::Expr(e, _) = proj {
            *e = substitute_new_old_expr(e, table, old, new);
        }
    }
    for t in std::iter::once(&mut out.from).chain(out.joins.iter_mut().map(|j| &mut j.table)) {
        if let Some(args) = &mut t.func_args {
            for arg in args.iter_mut() {
                *arg = substitute_new_old_expr(arg, table, old, new);
            }
        }
    }
    for join in &mut out.joins {
        join.on = substitute_new_old_expr(&join.on, table, old, new);
    }
    if let Some(w) = &mut out.where_ {
        *w = substitute_new_old_expr(w, table, old, new);
    }
    for g in &mut out.group_by {
        *g = substitute_new_old_expr(g, table, old, new);
    }
    if let Some(sets) = &mut out.grouping_sets {
        for set in sets.iter_mut() {
            for g in set.iter_mut() {
                *g = substitute_new_old_expr(g, table, old, new);
            }
        }
    }
    if let Some(h) = &mut out.having {
        *h = substitute_new_old_expr(h, table, old, new);
    }
    for (e, _, _) in &mut out.order_by {
        *e = substitute_new_old_expr(e, table, old, new);
    }
    for (_, _, part) in &mut out.unions {
        *part = substitute_new_old_select(part, table, old, new);
    }
    out
}

fn substitute_new_old_statement(
    stmt: Statement,
    table: &TableDef,
    old: Option<&Record>,
    new: Option<&Record>,
) -> Statement {
    match stmt {
        Statement::Insert {
            table: t,
            columns,
            rows,
            select,
            returning,
            on_conflict,
        } => Statement::Insert {
            table: t,
            columns,
            rows: rows
                .iter()
                .map(|row| {
                    row.iter()
                        .map(|e| substitute_new_old_expr(e, table, old, new))
                        .collect()
                })
                .collect(),
            select: select.map(|s| Box::new(substitute_new_old_select(&s, table, old, new))),
            returning,
            on_conflict: on_conflict.map(|c| match c {
                parser::OnConflict::DoNothing { target } => {
                    parser::OnConflict::DoNothing { target }
                }
                parser::OnConflict::DoUpdate {
                    target,
                    sets,
                    where_,
                } => parser::OnConflict::DoUpdate {
                    target,
                    sets: sets
                        .into_iter()
                        .map(|(col, e)| (col, substitute_new_old_expr(&e, table, old, new)))
                        .collect(),
                    where_: where_.map(|w| substitute_new_old_expr(&w, table, old, new)),
                },
            }),
        },
        Statement::Update {
            table: t,
            alias,
            sets,
            from,
            where_,
            returning,
        } => Statement::Update {
            table: t,
            alias,
            sets: sets
                .into_iter()
                .map(|(c, e)| (c, substitute_new_old_expr(&e, table, old, new)))
                .collect(),
            from: from
                .into_iter()
                .map(|mut t| {
                    if let Some(args) = &mut t.func_args {
                        for arg in args.iter_mut() {
                            *arg = substitute_new_old_expr(arg, table, old, new);
                        }
                    }
                    t
                })
                .collect(),
            where_: where_.map(|w| substitute_new_old_expr(&w, table, old, new)),
            returning: returning.map(|projs| {
                projs
                    .into_iter()
                    .map(|p| match p {
                        parser::Projection::Expr(e, a) => parser::Projection::Expr(
                            substitute_new_old_expr(&e, table, old, new),
                            a,
                        ),
                        other => other,
                    })
                    .collect()
            }),
        },
        Statement::Delete {
            table: t,
            alias,
            using,
            where_,
            returning,
        } => Statement::Delete {
            table: t,
            alias,
            using: using
                .into_iter()
                .map(|mut t| {
                    if let Some(args) = &mut t.func_args {
                        for arg in args.iter_mut() {
                            *arg = substitute_new_old_expr(arg, table, old, new);
                        }
                    }
                    t
                })
                .collect(),
            where_: where_.map(|w| substitute_new_old_expr(&w, table, old, new)),
            returning: returning.map(|projs| {
                projs
                    .into_iter()
                    .map(|p| match p {
                        parser::Projection::Expr(e, a) => parser::Projection::Expr(
                            substitute_new_old_expr(&e, table, old, new),
                            a,
                        ),
                        other => other,
                    })
                    .collect()
            }),
        },
        other => other,
    }
}

/// Apply identity START WITH / INCREMENT BY to the owned sequence
/// created with the table/column.
fn apply_identity_options(cat: &mut Catalog, table_id: u64, columns: &[ColumnSpec]) -> Result<()> {
    for spec in columns {
        if !spec.identity {
            continue;
        }
        let Some(seq) = cat.sequences.iter_mut().find(|s| {
            s.owned_by.map(|(t, _)| t == table_id).unwrap_or(false)
                && s.name.ends_with(&format!("_{}_seq", spec.name))
        }) else {
            continue;
        };
        if let Some(start) = spec.identity_start {
            seq.start = start;
            seq.current = start;
            seq.called = false;
        }
        if let Some(inc) = spec.identity_increment {
            seq.increment = inc;
        }
        if seq.increment < 0 {
            seq.min_value = i64::MIN;
            if spec.identity_start.is_none() {
                seq.start = -1;
                seq.current = -1;
            }
            seq.max_value = seq.start.max(-1);
        } else {
            seq.min_value = seq.start.min(1);
            seq.max_value = i64::MAX;
        }
    }
    Ok(())
}

/// CTAS column type inference from the first non-NULL value.
/// OBJECT/LocalDate cannot be distinguished from JSON/DATE values, so
/// they infer as JSON/DATE (documented).
fn infer_sql_type(v: &Value) -> vazi_catalog::SqlType {
    use vazi_catalog::SqlType;
    match v {
        Value::Bool(_) => SqlType::Bool,
        Value::Int16(_) => SqlType::Int16,
        Value::Int32(_) => SqlType::Int32,
        Value::Int64(_) => SqlType::Int64,
        Value::UInt64(_) => SqlType::UInt64,
        Value::Float32(_) => SqlType::Float32,
        Value::Float64(_) => SqlType::Float64,
        Value::Decimal(d) => SqlType::Decimal {
            precision: 38,
            scale: d.scale,
        },
        Value::Text(_) | Value::Enum(_) => SqlType::Text,
        Value::Binary(_) => SqlType::Binary,
        Value::Uuid(_) => SqlType::Uuid,
        Value::Json(_) => SqlType::Json,
        Value::Date(_) => SqlType::Date,
        Value::Time(_) => SqlType::Time,
        Value::Timestamp(_) => SqlType::Timestamp,
        Value::Timestamptz(_) => SqlType::Timestamptz,
        Value::Interval(_) => SqlType::Interval,
        Value::Money(m) => SqlType::Money {
            currency: String::from_utf8_lossy(&m.currency).into_owned(),
        },
        Value::Percentage(_) => SqlType::Percentage,
        Value::Email(_) => SqlType::Email,
        Value::Phone(_) => SqlType::Phone,
        Value::Geo(_) => SqlType::Geo,
        Value::Length(q) => SqlType::Length(q.unit.clone()),
        Value::Weight(q) => SqlType::Weight(q.unit.clone()),
        Value::Temperature(q) => SqlType::Temperature(q.unit.clone()),
        Value::Duration(q) => SqlType::Duration(q.unit.clone()),
        Value::Array(items) => SqlType::Array(Box::new(
            items
                .iter()
                .find(|i| **i != Value::Null)
                .map(infer_sql_type)
                .unwrap_or(SqlType::Text),
        )),
        Value::Null => SqlType::Text,
    }
}

fn default_storage(
    expr: &Expr,
    col_name: &str,
    ty: &vazi_catalog::SqlType,
) -> Result<(Option<Value>, Option<String>)> {
    let spec_like = ColumnSpec {
        name: col_name.to_string(),
        ty: ty.clone(),
        nullable: true,
        primary_key: false,
        unique: false,
        default: Some(expr.clone()),
        references: None,
        check: None,
        generated: None,
        identity: false,
        identity_always: false,
        identity_start: None,
        identity_increment: None,
    };
    let new = column_spec_to_new(&spec_like)?;
    Ok((new.default, new.default_expr))
}

/// Catalog-level application of ADD/DROP CONSTRAINT and column
/// NOT NULL / DEFAULT changes. Data validation happens before this
/// (validate_alter_data); structural errors surface here.
fn apply_alter_constraint(cat: &mut Catalog, table_name: &str, action: &AlterAction) -> Result<()> {
    match action {
        AlterAction::AddConstraint(constraint) => match constraint {
            parser::TableConstraint::PrimaryKey(cols) => {
                let table = cat.table(table_name).cloned().ok_or_else(|| {
                    VaziError::new(
                        ErrorCode::UndefinedTable,
                        format!("table {table_name} does not exist"),
                    )
                })?;
                if table.pk_column().is_some() {
                    return Err(VaziError::invalid(format!(
                        "table {table_name} already has a primary key"
                    )));
                }
                let idx_name = format!("pk_{table_name}");
                cat.create_index_multi(&idx_name, table_name, cols, true)?;
                let table = cat.table_mut(table_name).unwrap();
                for col in table.columns.iter_mut() {
                    if cols.iter().any(|c| c.eq_ignore_ascii_case(&col.name)) {
                        col.primary_key = true;
                        col.nullable = false;
                    }
                }
                Ok(())
            }
            parser::TableConstraint::Unique(cols) => {
                let idx_name = format!("uq_{table_name}_{}", cols.join("_"));
                cat.create_index_multi(&idx_name, table_name, cols, true)?;
                if cols.len() == 1 {
                    let table = cat.table_mut(table_name).unwrap();
                    for col in table.columns.iter_mut() {
                        if col.name.eq_ignore_ascii_case(&cols[0]) {
                            col.unique = true;
                        }
                    }
                }
                Ok(())
            }
            parser::TableConstraint::ForeignKey {
                name,
                columns,
                ref_table,
                ref_columns,
                on_delete,
                on_update,
            } => {
                cat.add_foreign_key(
                    table_name,
                    name.clone(),
                    columns,
                    ref_table,
                    ref_columns,
                    *on_delete,
                    *on_update,
                )?;
                Ok(())
            }
            parser::TableConstraint::Check { name, expr } => {
                cat.add_check(table_name, name.clone(), expr_string(expr))?;
                Ok(())
            }
        },
        AlterAction::DropConstraint { name, if_exists } => {
            let table = cat.table_mut(table_name).ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedTable,
                    format!("table {table_name} does not exist"),
                )
            })?;
            if let Some(pos) = table
                .checks
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(name))
            {
                table.checks.remove(pos);
                return Ok(());
            }
            if let Some(pos) = table
                .foreign_keys
                .iter()
                .position(|f| f.name.eq_ignore_ascii_case(name))
            {
                table.foreign_keys.remove(pos);
                return Ok(());
            }
            // Primary-key / unique constraints are backed by indexes
            // named pk_<table> / uq_<table>_<cols> (or a unique index
            // name given directly).
            let table_id = table.id;
            if let Some(pos) = cat.indexes.iter().position(|i| {
                i.table_id == table_id && i.unique && i.name.eq_ignore_ascii_case(name)
            }) {
                let idx = cat.indexes.remove(pos);
                let table = cat.table_mut(table_name).unwrap();
                for col in table.columns.iter_mut() {
                    if idx.field_ids.contains(&col.field_id) {
                        if idx.name.eq_ignore_ascii_case(&format!("pk_{table_name}")) {
                            col.primary_key = false;
                        }
                        if idx.field_ids.len() == 1 {
                            col.unique = false;
                        }
                    }
                }
                return Ok(());
            }
            if name.eq_ignore_ascii_case(&format!("pk_{table_name}")) {
                // Single-column PKs created with the table are backed by
                // an index named pk_<table>_<col>; remove it as well as
                // clearing the column flags.
                let pk_fields: Vec<vazi_core::FieldId> = cat
                    .table(table_name)
                    .map(|t| t.pk_columns().iter().map(|c| c.field_id).collect())
                    .unwrap_or_default();
                if !pk_fields.is_empty() {
                    cat.indexes.retain(|i| {
                        !(i.table_id == table_id
                            && i.unique
                            && i.field_ids == pk_fields
                            && i.name
                                .to_ascii_lowercase()
                                .starts_with(&format!("pk_{}", table_name.to_ascii_lowercase())))
                    });
                    let table = cat.table_mut(table_name).unwrap();
                    for col in table.columns.iter_mut() {
                        col.primary_key = false;
                    }
                    return Ok(());
                }
            }
            if *if_exists {
                return Ok(());
            }
            Err(VaziError::invalid(format!(
                "constraint {name} does not exist on {table_name}"
            )))
        }
        AlterAction::SetNotNull { name: col } => {
            let table = cat.table_mut(table_name).ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedTable,
                    format!("table {table_name} does not exist"),
                )
            })?;
            let column = table
                .columns
                .iter_mut()
                .find(|c| c.name.eq_ignore_ascii_case(col) && !c.dropped)
                .ok_or_else(|| {
                    VaziError::new(
                        ErrorCode::UndefinedColumn,
                        format!("column {col} does not exist on {table_name}"),
                    )
                })?;
            column.nullable = false;
            Ok(())
        }
        AlterAction::DropNotNull { name: col } => {
            let table = cat.table_mut(table_name).ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedTable,
                    format!("table {table_name} does not exist"),
                )
            })?;
            let column = table
                .columns
                .iter_mut()
                .find(|c| c.name.eq_ignore_ascii_case(col) && !c.dropped)
                .ok_or_else(|| {
                    VaziError::new(
                        ErrorCode::UndefinedColumn,
                        format!("column {col} does not exist on {table_name}"),
                    )
                })?;
            if column.primary_key {
                return Err(VaziError::new(
                    ErrorCode::ConstraintViolation,
                    format!("column {col} is a primary key and cannot be nullable"),
                ));
            }
            column.nullable = true;
            Ok(())
        }
        AlterAction::SetDefault { name: col, default } => {
            let ty = cat
                .table(table_name)
                .and_then(|t| t.column(col))
                .map(|c| c.ty.clone())
                .ok_or_else(|| {
                    VaziError::new(
                        ErrorCode::UndefinedColumn,
                        format!("column {col} does not exist on {table_name}"),
                    )
                })?;
            let (default_value, default_expr) = default_storage(default, col, &ty)?;
            let table = cat.table_mut(table_name).unwrap();
            let column = table
                .columns
                .iter_mut()
                .find(|c| c.name.eq_ignore_ascii_case(col) && !c.dropped)
                .unwrap();
            column.default = default_value;
            column.default_expr = default_expr;
            Ok(())
        }
        AlterAction::DropDefault { name: col } => {
            let table = cat.table_mut(table_name).ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedTable,
                    format!("table {table_name} does not exist"),
                )
            })?;
            let column = table
                .columns
                .iter_mut()
                .find(|c| c.name.eq_ignore_ascii_case(col) && !c.dropped)
                .ok_or_else(|| {
                    VaziError::new(
                        ErrorCode::UndefinedColumn,
                        format!("column {col} does not exist on {table_name}"),
                    )
                })?;
            column.default = None;
            column.default_expr = None;
            Ok(())
        }
        _ => Err(VaziError::internal("apply_alter_constraint: wrong action")),
    }
}

fn column_spec_to_new(spec: &ColumnSpec) -> Result<NewColumn> {
    let (default, default_expr) = match &spec.default {
        None => (None, None),
        Some(Expr::Func { name, .. }) if name == "now" || name == "current_timestamp" => {
            (None, Some("now".to_string()))
        }
        Some(Expr::Func { name, .. }) if name == "gen_random_uuid" || name == "uuid" => {
            (None, Some("uuid".to_string()))
        }
        Some(Expr::Func { name, args, .. }) if name == "nextval" && args.len() == 1 => {
            let seq = match &args[0] {
                Expr::Literal(Value::Text(seq)) => seq.clone(),
                _ => {
                    return Err(VaziError::invalid(
                        "DEFAULT nextval('sequence') needs a string literal",
                    ))
                }
            };
            (None, Some(format!("nextval:{seq}")))
        }
        Some(expr) => {
            let raw = eval(expr, None, None, &[]).map_err(|_| {
                VaziError::invalid(
                    "DEFAULT must be a literal, now(), gen_random_uuid() or nextval('seq')",
                )
            })?;
            let temp = ColumnDef {
                field_id: vazi_core::FieldId(0),
                canonical_id: vazi_core::CanonicalPropertyId(0),
                name: spec.name.clone(),
                ty: spec.ty.clone(),
                nullable: true,
                primary_key: false,
                unique: false,
                default: None,
                default_expr: None,
                dropped: false,
                generated_expr: None,
                identity: false,
                identity_always: false,
            };
            (Some(value::coerce(raw, &temp)?), None)
        }
    };
    Ok(NewColumn {
        name: spec.name.clone(),
        ty: spec.ty.clone(),
        nullable: spec.nullable,
        primary_key: spec.primary_key,
        unique: spec.unique,
        default,
        default_expr,
        generated_expr: spec.generated.as_ref().map(expr_string),
        identity: spec.identity,
        identity_always: spec.identity_always,
    })
}

/// Default for a column being filled on write, including identity
/// sequences and DEFAULT nextval('seq') (both advance the sequence;
/// values are not reclaimed on rollback, like PostgreSQL).
fn default_value_db(db: &VaziDb, table: &TableDef, col: &ColumnDef) -> Result<Value> {
    if col.identity {
        let seq = {
            let meta = db.meta.lock().unwrap();
            meta.catalog
                .sequences
                .iter()
                .find(|s| s.owned_by == Some((table.id, col.field_id)))
                .map(|s| s.name.clone())
                .unwrap_or_else(|| format!("{}_{}_seq", table.name, col.name))
        };
        return Ok(Value::Int64(db.nextval(&seq)?));
    }
    if let Some(expr) = &col.default_expr {
        if let Some(seq) = expr.strip_prefix("nextval:") {
            return Ok(Value::Int64(db.nextval(seq)?));
        }
    }
    default_value(col)
}

fn default_value(col: &ColumnDef) -> Result<Value> {
    match (&col.default, &col.default_expr) {
        (Some(v), _) => Ok(v.clone()),
        (None, Some(expr)) if expr == "now" => Ok(Value::Timestamp(value::now_timestamp())),
        (None, Some(expr)) if expr == "uuid" => Ok(Value::Uuid(value::gen_uuid())),
        _ => Ok(Value::Null),
    }
}

// ---------------------------------------------------------------------------
// COPY helpers (Phase F)
// ---------------------------------------------------------------------------

fn json_string(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn value_json(v: &Value) -> String {
    match v {
        Value::Null => "null".into(),
        Value::Bool(b) => b.to_string(),
        Value::Int16(x) => x.to_string(),
        Value::Int32(x) => x.to_string(),
        Value::Int64(x) => x.to_string(),
        Value::UInt64(x) => x.to_string(),
        Value::Float32(x) => x.to_string(),
        Value::Float64(x) => x.to_string(),
        Value::Json(s) => s.clone(),
        Value::Array(items) => format!(
            "[{}]",
            items.iter().map(value_json).collect::<Vec<_>>().join(",")
        ),
        other => json_string(&format_value(other)),
    }
}

fn json_val_to_value(v: &value::JsonVal) -> Value {
    match v {
        value::JsonVal::Null => Value::Null,
        value::JsonVal::Bool(b) => Value::Bool(*b),
        value::JsonVal::Num(n) => n
            .parse::<i64>()
            .map(Value::Int64)
            .unwrap_or_else(|_| Value::Float64(n.parse().unwrap_or(0.0))),
        value::JsonVal::Str(s) => Value::Text(s.clone()),
        value::JsonVal::Arr(items) => Value::Array(items.iter().map(json_val_to_value).collect()),
        value::JsonVal::Obj(_) => Value::Text(format!("{v:?}")),
    }
}

fn csv_escape(cell: &str, delim: char) -> String {
    if cell.contains(delim) || cell.contains('"') || cell.contains('\n') {
        format!("\"{}\"", cell.replace('"', "\"\""))
    } else {
        cell.to_string()
    }
}

fn csv_split(line: &str, delim: char) -> Vec<String> {
    let mut cells = Vec::new();
    let mut cur = String::new();
    let mut chars = line.chars().peekable();
    let mut quoted = false;
    while let Some(c) = chars.next() {
        if quoted {
            if c == '"' {
                if chars.peek() == Some(&'"') {
                    cur.push('"');
                    chars.next();
                } else {
                    quoted = false;
                }
            } else {
                cur.push(c);
            }
        } else if c == '"' && cur.is_empty() {
            quoted = true;
        } else if c == delim {
            cells.push(std::mem::take(&mut cur));
        } else {
            cur.push(c);
        }
    }
    cells.push(cur);
    cells
}
