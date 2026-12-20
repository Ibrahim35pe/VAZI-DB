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
//! time. Limits (documented, not hidden): other sessions see the
//! uncommitted catalog immediately (no DDL isolation), and COMMIT
//! persists meta before the data transaction, so a crash exactly
//! mid-COMMIT can leave DDL applied without its data writes. Autocommit
//! DDL applies and persists immediately, as before.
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

pub mod changes;
pub mod compat;
pub mod grants;
pub mod migration;
pub mod parallel;
pub mod parser;
pub mod phase_d;
pub mod phase_f;
mod query;
mod value;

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
pub use value::format_value;
pub use vazi_schema as schema;
pub use vazi_storage::EncryptionKey;
pub use vazi_transform as transform;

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
}

pub struct VaziDb {
    pub(crate) engine: Arc<MvccEngine>,
    pub(crate) meta: Mutex<Meta>,
    pub(crate) leases: Mutex<LeaseRegistry>,
    /// Phase 9 durable change log (see `changes` module docs).
    pub(crate) change_log: changes::ChangeLog,
    /// Phase C: lease id of the session holding a DDL transaction
    /// (meta persistence deferred until its COMMIT/ROLLBACK).
    ddl_txn_owner: Mutex<Option<u64>>,
    /// Phase D sidecar state (contracts/TTL/materialized views/capture).
    pub(crate) phase_d: Mutex<phase_d::PhaseDState>,
    pub(crate) phase_f: Mutex<phase_f::PhaseFState>,
    pub(crate) max_sessions: std::sync::atomic::AtomicUsize,
    advisory_locks: Mutex<HashMap<i64, u64>>,
    database_name: String,
    data_dir: PathBuf,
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
        // default). An encrypted database opened without it fails.
        let encryption = vazi_storage::DatabaseConfig::encryption_from_env();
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
        let config = vazi_storage::DatabaseConfig {
            encryption,
            ..vazi_storage::DatabaseConfig::default()
        };
        let engine = Arc::new(MvccEngine::open_with_config(dir, config)?);
        let database_name = database_name.to_string();
        let (catalog, schema, compat_state, grant_store) =
            if let Some(blob) = engine.load_blob(META_BLOB_KEY) {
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
        let change_log = changes::ChangeLog::from_segments(
            engine.load_blob(changes::CHANGES_BLOB_KEY).as_deref(),
            &engine.load_blobs_with_prefix(&format!("{}#", changes::CHANGES_BLOB_KEY)),
        )?;
        let db = Arc::new(Self {
            engine,
            meta: Mutex::new(Meta {
                catalog,
                schema,
                compat: compat_state,
                grants: grant_store,
            }),
            leases: Mutex::new(LeaseRegistry::default()),
            ddl_txn_owner: Mutex::new(None),
            phase_d: Mutex::new(phase_d::PhaseDState::load(dir)),
            phase_f: Mutex::new(phase_f::PhaseFState::load(dir)),
            max_sessions: std::sync::atomic::AtomicUsize::new(0),
            advisory_locks: Mutex::new(HashMap::new()),
            change_log,
            database_name,
            data_dir: dir.to_path_buf(),
        });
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

    pub fn catalog_snapshot(&self) -> Catalog {
        self.meta.lock().unwrap().catalog.clone()
    }

    // -- Phase 4 schema API -------------------------------------------------

    pub fn schema_store(&self) -> vazi_schema::SchemaStore {
        self.meta.lock().unwrap().schema.clone()
    }

    pub fn schema_revisions(&self) -> Vec<vazi_schema::SchemaRevision> {
        self.meta
            .lock()
            .unwrap()
            .schema
            .revisions()
            .into_iter()
            .cloned()
            .collect()
    }

    pub fn schema_revision(
        &self,
        id: vazi_core::RevisionId,
    ) -> Result<vazi_schema::SchemaRevision> {
        Ok(self.meta.lock().unwrap().schema.revision(id)?.clone())
    }

    pub fn active_schema_revision(&self) -> Option<vazi_schema::SchemaRevision> {
        self.meta.lock().unwrap().schema.active().cloned()
    }

    pub fn schema_diff(
        &self,
        from: vazi_core::RevisionId,
        to: vazi_core::RevisionId,
    ) -> Result<vazi_schema::SchemaDiff> {
        self.meta.lock().unwrap().schema.diff(from, to)
    }

    pub fn schema_branches(&self) -> Vec<(String, vazi_core::RevisionId)> {
        self.meta.lock().unwrap().schema.branches()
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
        let catalog = vazi_schema::catalog_from_revision(&rev, &guard.catalog);
        let old_index_ids: Vec<u64> = guard.catalog.indexes.iter().map(|i| i.id).collect();
        guard.catalog = catalog;
        guard.schema = schema;
        if let Err(e) = self.persist_meta(&guard) {
            *guard = backup;
            return Err(e);
        }
        let current: Vec<u64> = guard.catalog.indexes.iter().map(|i| i.id).collect();
        drop(guard);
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
        if self.ddl_txn_owner.lock().unwrap().is_some() {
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
        let mut registry = self.leases.lock().unwrap();
        let before = registry.leases.len();
        registry
            .leases
            .retain(|_, lease| lease.expires_at_micros > now_micros);
        before - registry.leases.len()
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
        self.leases.lock().unwrap().leases.remove(&lease_id);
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
    pub fn changes_since(&self, since: u64, table: Option<&str>, limit: usize) -> Vec<ChangeEvent> {
        self.change_log.since(since, table, limit)
    }

    /// Like `changes_since` but blocks up to `timeout` for new events
    /// (WebSocket/long-poll subscribers).
    pub fn wait_changes_since(
        &self,
        since: u64,
        table: Option<&str>,
        limit: usize,
        timeout: std::time::Duration,
    ) -> Vec<ChangeEvent> {
        self.change_log.wait_since(since, table, limit, timeout)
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

    /// Catalog as seen by a session pinned to `revision`: the live
    /// catalog for the active head, otherwise rebuilt from that
    /// revision's snapshot (names/types/defaults as of the revision).
    pub(crate) fn effective_catalog(&self, revision: Option<vazi_core::RevisionId>) -> Catalog {
        let meta = self.meta.lock().unwrap();
        match revision {
            Some(rev) if Some(rev) != meta.schema.active_id() => match meta.schema.revision(rev) {
                Ok(snapshot) => vazi_schema::catalog_from_revision(snapshot, &meta.catalog),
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
            let meta = self.meta.lock().unwrap();
            let ttl = options
                .lease_ttl_millis
                .unwrap_or(meta.compat.config.lease_ttl_millis);
            if ttl == 0 {
                return Err(VaziError::invalid("lease_ttl_millis must be > 0"));
            }
            let pinned = match options.schema_revision {
                Some(revision) => {
                    let rev = meta.schema.revision(revision)?;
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
                None => meta.schema.active_id(),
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
            trigger_depth: 0,
            savepoints: Vec::new(),
            prepared: HashMap::new(),
            cursors: HashMap::new(),
            config: HashMap::new(),
            statement_timeout_ms: 0,
            cancel_flag: Arc::new(AtomicBool::new(false)),
            slow_query_ms: 0,
        })
    }

    /// Register every catalog index with the engine. Registration loads
    /// validated on-disk B+Tree pages when current (see
    /// `engine.index_stats` for the observable source per index).
    pub(crate) fn sync_indexes(&self) {
        let meta = self.meta.lock().unwrap();
        for idx in &meta.catalog.indexes {
            // Partial/expression indexes are enforced in the SQL layer;
            // registering them as plain indexes would wrongly reject
            // rows outside the predicate / with distinct expressions.
            if idx.predicate_sql.is_some() || idx.expression_sql.is_some() {
                continue;
            }
            self.engine.register_index(EngineIndex {
                id: idx.id,
                name: idx.name.clone(),
                table_id: idx.table_id,
                fields: idx.field_ids.clone(),
                unique: idx.unique,
            });
        }
    }

    /// VACUUM: reclaim dead MVCC versions + dropped-table chains, then
    /// compact storage so the data file shrinks and pages are reused.
    pub fn vacuum(&self) -> Result<vazi_txn::VacuumReport> {
        let keep: HashSet<u64> = {
            let meta = self.meta.lock().unwrap();
            meta.catalog.tables.iter().map(|t| t.id).collect()
        };
        self.engine.vacuum(Some(&keep))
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
    /// Phase C trigger recursion depth (hard cap, see fire_triggers).
    trigger_depth: usize,
    savepoints: Vec<(String, phase_f::SavepointState)>,
    prepared: HashMap<String, Statement>,
    cursors: HashMap<String, phase_f::CursorState>,
    config: HashMap<String, String>,
    statement_timeout_ms: u64,
    cancel_flag: Arc<AtomicBool>,
    slow_query_ms: u64,
}

impl Drop for Session {
    fn drop(&mut self) {
        if let Some(lease_id) = self.lease_id.take() {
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
                if lease.revision != self.pinned_revision {
                    lease.revision = self.pinned_revision;
                }
                Ok(())
            }
            _ => {
                registry.leases.remove(&lease_id);
                drop(registry);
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
            let _ = self.db.engine.rollback(txn);
        }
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
        let me = self.lease_id.unwrap_or(0);
        {
            let mut owner = self.db.ddl_txn_owner.lock().unwrap();
            match *owner {
                Some(other) if other != me => {
                    return Err(VaziError::new(
                        ErrorCode::SchemaConflict,
                        "another session holds an open DDL transaction; retry after it commits or rolls back",
                    ));
                }
                _ => *owner = Some(me),
            }
        }
        let meta = self.db.meta.lock().unwrap();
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
        {
            let meta = self.db.meta.lock().unwrap();
            // persist_meta_now bypasses the deferral; on failure the
            // snapshot stays intact so the caller can roll back.
            self.db.persist_meta_now(&meta)?;
        }
        self.ddl_snapshot = None;
        *self.db.ddl_txn_owner.lock().unwrap() = None;
        Ok(())
    }

    /// Phase C: ROLLBACK/disconnect path — restore the catalog+schema
    /// snapshot, persist it, resync engine indexes, restore the pin.
    fn rollback_ddl_snapshot(&mut self) {
        let Some((catalog, schema, pinned)) = self.ddl_snapshot.take() else {
            return;
        };
        let old_index_ids: Vec<u64> = {
            let mut meta = self.db.meta.lock().unwrap();
            let old: Vec<u64> = meta.catalog.indexes.iter().map(|i| i.id).collect();
            meta.catalog = catalog;
            meta.schema = schema;
            *self.db.ddl_txn_owner.lock().unwrap() = None;
            if let Err(e) = self.db.persist_meta_now(&meta) {
                // In-memory state is already restored; surface via audit
                // (rollback paths here cannot return errors).
                drop(meta);
                self.db
                    .audit("schema", "ddl-rollback", "persist", "failure", &e.message);
                self.pinned_revision = pinned;
                return;
            }
            old
        };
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
        self.pinned_revision = pinned;
        let _ = self.touch_lease(false);
    }

    /// If the database had no revisions at connect time, pin to the
    /// active head on first use.
    fn ensure_pin(&mut self) {
        if self.pinned_revision.is_none() {
            self.pinned_revision = self.db.active_revision_id();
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

    fn execute_inner(&mut self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        let statements = parse_all(sql)?;
        // Phase D workload capture (SELECTs only, off by default).
        if statements.len() == 1 && matches!(statements[0], Statement::Select(_)) {
            self.db.record_workload(sql);
        }
        let mut last = QueryResult::default();
        for stmt in statements {
            match self.execute_statement(stmt, params) {
                Ok(result) => last = result,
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
        let catalog = self.db.effective_catalog(self.pinned_revision);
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
                    self.db.engine.commit(txn)?;
                    self.flush_pending_changes();
                }
                Ok(out)
            }
            Err(e) => {
                if autocommit {
                    self.txn = None;
                    self.pending_changes.clear();
                    let _ = self.db.engine.rollback(txn);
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
        let is_ddl = matches!(
            stmt,
            Statement::CreateTable { .. }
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
        );
        if is_ddl {
            // Phase C transactional DDL: inside an explicit transaction,
            // snapshot + defer persistence; autocommit DDL is refused
            // while another session's DDL transaction is open (it would
            // mutate the catalog under deferred persistence).
            if self.txn.is_some() {
                self.begin_ddl_txn()?;
            } else if let Some(owner) = *self.db.ddl_txn_owner.lock().unwrap() {
                if Some(owner) != self.lease_id {
                    return Err(VaziError::new(
                        ErrorCode::SchemaConflict,
                        "another session holds an open DDL transaction; retry after it commits or rolls back",
                    ));
                }
            }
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
        // Phase B grant enforcement (identity sessions only).
        {
            let catalog = self.db.effective_catalog(self.pinned_revision);
            let meta = self.db.meta.lock().unwrap();
            if let Err(e) = grants::check_statement(&meta.grants, self.identity(), &catalog, &stmt)
            {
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
        let result = self.execute_statement_inner_impl(stmt, params);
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
            Statement::Prepare { name, statement } => {
                self.prepared.insert(name.to_ascii_lowercase(), *statement);
                Ok(QueryResult::message("PREPARE"))
            }
            Statement::ExecutePrepared {
                name,
                params: exprs,
            } => {
                let statement = self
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
                            self.db.engine.rollback(txn)?;
                            self.rollback_ddl_snapshot();
                            Ok(QueryResult::message("ROLLBACK"))
                        } else {
                            // Meta first, then data (documented crash window).
                            if let Err(e) = self.commit_ddl_txn() {
                                let _ = self.db.engine.rollback(txn);
                                self.rollback_ddl_snapshot();
                                return Err(e);
                            }
                            self.db.engine.commit(txn)?;
                            self.flush_pending_changes();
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
                        self.db.engine.rollback(txn)?;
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
                        self.db.engine.rollback(txn)?;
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
                let catalog = self.db.effective_catalog(self.pinned_revision);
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
                let catalog = self.db.effective_catalog(self.pinned_revision);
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
            Statement::Describe(name) => {
                let catalog = self.db.effective_catalog(self.pinned_revision);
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
            let catalog = self.db.catalog_snapshot();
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
        let mut meta = self.db.meta.lock().unwrap();
        let backup = meta.clone();
        let cleared = if is_grant {
            meta.grants.apply_grant(privileges, table, grantee);
            false
        } else {
            meta.grants.apply_revoke(privileges, table, grantee)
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
        let catalog = self.db.effective_catalog(self.pinned_revision);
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
        let row: Vec<(String, Value)> = table
            .active_columns()
            .iter()
            .map(|c| {
                (
                    c.name.clone(),
                    record.get(c.field_id).cloned().unwrap_or(Value::Null),
                )
            })
            .collect();
        let pk = table
            .pk_column()
            .and_then(|c| record.get(c.field_id).map(|v| (c.name.clone(), v.clone())));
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
            } => {
                if catalog.table(&name).is_some() || catalog.view(&name).is_some() {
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
                self.db
                    .mutate_catalog_msg(&format!("create table {name}"), |cat| {
                        cat.create_table(&name, new_columns)?;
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
                if catalog.table(&name).is_some() {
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
            } => {
                if catalog.index(&name).is_some() {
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
                        if let Some(stored) = cat.indexes.iter_mut().find(|i| i.name == name) {
                            stored.predicate_sql = predicate_sql.clone();
                            stored.expression_sql = expression_sql.clone();
                            stored.include_field_ids = include_ids;
                            def = stored.clone();
                        }
                        Ok(def)
                    })?;
                Ok(QueryResult::message("CREATE INDEX"))
            }
            Statement::DropIndex { name, if_exists } => {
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
                if catalog.view(&name).is_some() && !replace {
                    if if_not_exists {
                        return Ok(QueryResult::message(format!(
                            "NOTICE: view {name} already exists, skipping"
                        )));
                    }
                    return Err(VaziError::invalid(format!("view {name} already exists")));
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
                timing,
                event,
                table,
                when,
                body,
            } => self.exec_create_trigger(&name, timing, event, &table, when, &body, catalog),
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
            Statement::Vacuum => {
                let report = self.db.vacuum()?;
                Ok(QueryResult::message(format!(
                    "VACUUM versions_removed={} rows_removed={} pages {}->{} bytes {}->{} free_pages={}",
                    report.versions_removed,
                    report.rows_removed,
                    report.pages_before,
                    report.pages_after,
                    report.bytes_before,
                    report.bytes_after,
                    report.free_pages
                )))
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
                sets,
                where_,
                returning,
            } => self.exec_update(&table, sets, where_, returning, txn, catalog, params),
            Statement::Delete {
                table,
                where_,
                returning,
            } => self.exec_delete(&table, where_, returning, txn, catalog, params),
            Statement::CreateSequence {
                name,
                if_not_exists,
                start,
                increment,
                min_value,
                max_value,
                cycle,
                cache,
            } => {
                if catalog.sequence(&name).is_some() {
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
                            owned_by: None,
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
            other => Err(VaziError::invalid(format!(
                "statement not executable here: {other:?}"
            ))),
        }
    }

    fn exec_alter(
        &mut self,
        name: &str,
        action: AlterAction,
        txn: TxnId,
        catalog: &Catalog,
    ) -> Result<QueryResult> {
        let table = catalog.table(name).ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedTable,
                format!("table {name} does not exist"),
            )
        })?;
        match action {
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
                let def = self
                    .db
                    .mutate_catalog_msg(&format!("add column {name}.{}", new_col.name), |cat| {
                        cat.add_column(name, new_col.clone())
                    })?;
                // Backfill default/identity/generated into existing rows
                // (participates in txn).
                if def.default.is_some()
                    || def.default_expr.is_some()
                    || def.identity
                    || def.generated_expr.is_some()
                {
                    for (row_id, mut rec) in existing {
                        if def.generated_expr.is_none() {
                            let v = default_value_db(&self.db, name, &def)?;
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
        }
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
        let plan = TablePlan {
            table: table.clone(),
            alias: table.name.clone(),
            index: None,
            pushed: Vec::new(),
            needed: table.active_columns().into_iter().cloned().collect(),
            pruned: Vec::new(),
            source: None,
        };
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
                            match &new_key {
                                None => {
                                    // Recurse: deleting the child may itself
                                    // be referenced by grandchildren.
                                    let child_clone = child.clone();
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
                                }
                                Some(new_key) => {
                                    let mut updated = child_rec.clone();
                                    for (fid, v) in fk.columns.iter().zip(new_key.iter()) {
                                        updated.fields.insert(*fid, v.clone());
                                    }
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
                                }
                            }
                        }
                    }
                    vazi_catalog::FkAction::SetNull => {
                        for fid in &fk.columns {
                            if let Some(col) = child.columns.iter().find(|c| c.field_id == *fid) {
                                if !col.nullable {
                                    return Err(VaziError::new(
                                        ErrorCode::ConstraintViolation,
                                        format!(
                                            "cannot SET NULL on column {} of {} (NOT NULL) for foreign key {}",
                                            col.name, child.name, fk.name
                                        ),
                                    ));
                                }
                            }
                        }
                        for (row_id, child_rec) in referencing {
                            let mut updated = child_rec.clone();
                            for fid in &fk.columns {
                                updated.fields.insert(*fid, Value::Null);
                            }
                            self.db
                                .engine
                                .update(txn, child.id, row_id, updated.clone())?;
                            self.capture_change(child, ChangeOp::Update, row_id, &updated);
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
        let plan = TablePlan {
            table: table.clone(),
            alias: table.name.clone(),
            index: None,
            pushed: Vec::new(),
            needed: table.active_columns().into_iter().cloned().collect(),
            pruned: Vec::new(),
            source: None,
        };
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
        timing: parser::TriggerTiming,
        event: parser::TriggerEvent,
        table_name: &str,
        when: Option<Expr>,
        body: &[Statement],
        catalog: &Catalog,
    ) -> Result<QueryResult> {
        use parser::{TriggerEvent, TriggerTiming};
        let table = catalog.table(table_name).ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedTable,
                format!("table {table_name} does not exist"),
            )
        })?;
        if catalog.trigger(name).is_some() {
            return Err(VaziError::new(
                ErrorCode::ConstraintViolation,
                format!("trigger {name} already exists"),
            ));
        }
        // NEW exists for INSERT/UPDATE, OLD for UPDATE/DELETE; SET NEW
        // only in BEFORE INSERT/UPDATE. Validated at creation so a bad
        // trigger fails loudly here, not on first fire.
        let has_new = event != TriggerEvent::Delete;
        let has_old = event != TriggerEvent::Insert;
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
                Statement::TriggerSetNew { column, expr } => {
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
        };
        self.db
            .mutate_catalog_msg(&format!("create trigger {name}"), |cat| {
                cat.create_trigger(def)
            })?;
        Ok(QueryResult::message("CREATE TRIGGER"))
    }

    /// Fire row triggers for one row image. BEFORE INSERT/UPDATE may
    /// mutate `new` via SET NEW.col. Body statements run in the same
    /// transaction (their writes roll back with it) and may themselves
    /// fire triggers, up to a hard depth cap.
    #[allow(clippy::too_many_arguments)]
    fn fire_triggers(
        &mut self,
        table: &TableDef,
        timing: parser::TriggerTiming,
        event: parser::TriggerEvent,
        old: Option<&Record>,
        new: Option<&mut Record>,
        txn: TxnId,
        catalog: &Catalog,
        params: &[Value],
    ) -> Result<()> {
        let defs = catalog.triggers_for(table.id, timing.as_str(), event.as_str());
        if defs.is_empty() {
            return Ok(());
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
        let result = self.fire_triggers_inner(table, &defs, old, new, txn, catalog, params);
        self.trigger_depth -= 1;
        result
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
    ) -> Result<()> {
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
        Ok(())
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
        for table_def in &tables {
            let rows = self.db.engine.scan(txn, table_def.id)?;
            let mut columns = Vec::new();
            for col in table_def.active_columns() {
                let mut distinct = std::collections::HashSet::new();
                let mut nulls = 0u64;
                for (_, rec) in &rows {
                    match rec.get(col.field_id) {
                        Some(Value::Null) | None => nulls += 1,
                        Some(v) => {
                            distinct.insert(vazi_txn::canonical_key(v));
                        }
                    }
                }
                columns.push((col.field_id, distinct.len() as u64, nulls));
            }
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
                for expr in row {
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
                out.push(values);
            }
            out
        };
        let mut inserted = 0u64;
        let mut images: Vec<Record> = Vec::new();
        for values in value_rows {
            if values.len() != target_columns.len() {
                return Err(VaziError::invalid(format!(
                    "INSERT has {} expressions for {} target columns",
                    values.len(),
                    target_columns.len()
                )));
            }
            let mut record = Record::new();
            for (col, value) in target_columns.iter().zip(values) {
                if col.generated_expr.is_some() {
                    return Err(VaziError::invalid(format!(
                        "cannot insert into generated column {}",
                        col.name
                    )));
                }
                if col.identity && col.identity_always {
                    return Err(VaziError::invalid(format!(
                        "cannot insert explicit value into GENERATED ALWAYS identity column {}",
                        col.name
                    )));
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
                    let v = default_value_db(&self.db, table_name, col)?;
                    e.insert(value::coerce(v, col)?);
                }
            }
            self.compute_generated(table, &mut record, params)?;
            let touched: HashSet<vazi_core::FieldId> =
                target_columns.iter().map(|c| c.field_id).collect();
            let mut record = self.project_write(table, record, &touched)?;
            // Phase C: BEFORE triggers may mutate NEW before constraints.
            self.fire_triggers(
                table,
                parser::TriggerTiming::Before,
                parser::TriggerEvent::Insert,
                None,
                Some(&mut record),
                txn,
                catalog,
                params,
            )?;
            self.enforce_checks(table, &record, txn, catalog, params)?;
            self.enforce_fk_child(table, &record, txn, catalog)?;
            if let Some(conflict) = &on_conflict {
                if let Some((existing_id, existing)) =
                    self.find_conflict(table, catalog, &record, conflict, txn)?
                {
                    match conflict {
                        parser::OnConflict::DoNothing { .. } => continue,
                        parser::OnConflict::DoUpdate { sets, where_, .. } => {
                            let mut updated = existing.clone();
                            // EXCLUDED.col = proposed row; plain col = existing.
                            let mut cols: Vec<query::ColVal> = Vec::new();
                            for col in table.active_columns() {
                                cols.push(query::ColVal {
                                    qualifier: table.name.clone(),
                                    name: col.name.clone(),
                                    value: existing
                                        .get(col.field_id)
                                        .cloned()
                                        .unwrap_or(Value::Null),
                                });
                                cols.push(query::ColVal {
                                    qualifier: "excluded".to_string(),
                                    name: col.name.clone(),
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
                                if col.generated_expr.is_some()
                                    || (col.identity && col.identity_always)
                                {
                                    return Err(VaziError::invalid(format!(
                                        "cannot update generated/identity column {name}"
                                    )));
                                }
                                let v = eval_resolved(
                                    &self.db,
                                    txn,
                                    catalog,
                                    expr,
                                    Some(&ctx),
                                    None,
                                    params,
                                    self.pinned_revision,
                                    &Sources::new(),
                                )?;
                                updated.fields.insert(col.field_id, value::coerce(v, col)?);
                            }
                            self.compute_generated(table, &mut updated, params)?;
                            self.enforce_checks(table, &updated, txn, catalog, params)?;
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
                            images.push(updated);
                            inserted += 1;
                            continue;
                        }
                    }
                }
            }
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
                images.push(record);
                inserted += 1;
                continue;
            }
            self.check_special_unique(table, catalog, &record, None, txn, params)?;
            let row_id = self.db.engine.insert(txn, table.id, record.clone())?;
            self.capture_change(table, ChangeOp::Insert, row_id, &record);
            self.fire_triggers(
                table,
                parser::TriggerTiming::After,
                parser::TriggerEvent::Insert,
                None,
                Some(&mut record.clone()),
                txn,
                catalog,
                params,
            )?;
            images.push(record);
            inserted += 1;
        }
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

    fn scan_for_write(
        &self,
        table: &TableDef,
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
                alias: table.name.clone(),
            },
            joins: Vec::new(),
            where_: where_.clone(),
            group_by: Vec::new(),
            having: None,
            order_by: Vec::new(),
            limit: None,
            offset: None,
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

    #[allow(clippy::too_many_arguments)]
    fn exec_update(
        &mut self,
        table_name: &str,
        sets: Vec<(String, Expr)>,
        where_: Option<Expr>,
        returning: Option<Vec<parser::Projection>>,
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
        if catalog.is_partitioned(table.id) {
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
                let r = self.exec_update(
                    &child.name,
                    sets.clone(),
                    where_.clone(),
                    returning.clone(),
                    txn,
                    catalog,
                    params,
                )?;
                total += r.rows_affected;
                columns = r.columns;
                all_rows.extend(r.rows);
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
            .map(|(name, _)| {
                let col = table.column(name).cloned().ok_or_else(|| {
                    VaziError::new(
                        ErrorCode::UndefinedColumn,
                        format!("column {name} does not exist on {table_name}"),
                    )
                })?;
                if col.generated_expr.is_some() {
                    return Err(VaziError::invalid(format!(
                        "cannot update generated column {name}"
                    )));
                }
                if col.identity && col.identity_always {
                    return Err(VaziError::invalid(format!(
                        "cannot update GENERATED ALWAYS identity column {name}"
                    )));
                }
                Ok(col)
            })
            .collect::<Result<Vec<_>>>()?;
        let rows = self.scan_for_write(table, &where_, txn, catalog, params)?;
        let plan = TablePlan {
            table: table.clone(),
            alias: table.name.clone(),
            index: None,
            pushed: Vec::new(),
            needed: table.active_columns().into_iter().cloned().collect(),
            pruned: Vec::new(),
            source: None,
        };
        let mut updated = 0u64;
        let mut images: Vec<Record> = Vec::new();
        for (row_id, old_record) in rows {
            let mut record = old_record.clone();
            let ctx = materialize(&plan, &record);
            for (col, (_, expr)) in set_columns.iter().zip(&sets) {
                let v = eval_resolved(
                    &self.db,
                    txn,
                    catalog,
                    expr,
                    Some(&ctx),
                    None,
                    params,
                    self.pinned_revision,
                    &Sources::new(),
                )?;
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
            self.fire_triggers(
                table,
                parser::TriggerTiming::Before,
                parser::TriggerEvent::Update,
                Some(&old_record),
                Some(&mut record),
                txn,
                catalog,
                params,
            )?;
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
                txn,
                catalog,
                params,
            )?;
            images.push(record);
            updated += 1;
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

    fn exec_delete(
        &mut self,
        table_name: &str,
        where_: Option<Expr>,
        returning: Option<Vec<parser::Projection>>,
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
        if catalog.is_partitioned(table.id) {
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
                let r = self.exec_delete(
                    &child.name,
                    where_.clone(),
                    returning.clone(),
                    txn,
                    catalog,
                    params,
                )?;
                total += r.rows_affected;
                columns = r.columns;
                all_rows.extend(r.rows);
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
        let rows = self.scan_for_write(table, &where_, txn, catalog, params)?;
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
            self.fire_triggers(
                table,
                parser::TriggerTiming::Before,
                parser::TriggerEvent::Delete,
                Some(&record),
                None,
                txn,
                catalog,
                params,
            )?;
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
                txn,
                catalog,
                params,
            )?;
            images.push(record);
            deleted += 1;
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
                    qualifier: qualifier.to_string(),
                    name: col.name.clone(),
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
            sets,
            where_,
            returning,
        } => {
            let mut out = format!(
                "UPDATE {table} SET {}",
                sets.iter()
                    .map(|(col, expr)| format!("{col} = {}", expr_string(expr)))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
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
            where_,
            returning,
        } => {
            let mut out = format!("DELETE FROM {table}");
            if let Some(where_) = where_ {
                out.push_str(&format!(" WHERE {}", expr_string(where_)));
            }
            if let Some(returning) = returning {
                out.push_str(&format!(" RETURNING {}", projections_to_sql(returning)));
            }
            out
        }
        Statement::Select(select) => select_to_sql(select),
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
        Statement::Insert { rows, select, .. } => {
            for row in rows {
                out.extend(row.iter());
            }
            if let Some(select) = select {
                select_exprs(select, &mut out);
            }
        }
        Statement::Update {
            sets,
            where_: Some(w),
            ..
        } => {
            out.extend(sets.iter().map(|(_, e)| e));
            out.push(w);
        }
        Statement::Update { sets, .. } => {
            out.extend(sets.iter().map(|(_, e)| e));
        }
        Statement::Delete {
            where_: Some(w), ..
        } => {
            out.push(w);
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
    out.extend(select.order_by.iter().map(|(e, _)| e));
    for (_, part) in &select.unions {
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
        } => Expr::Like {
            expr: Box::new(substitute_new_old_expr(expr, table, old, new)),
            pattern: Box::new(substitute_new_old_expr(pattern, table, old, new)),
            negated: *negated,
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
        Expr::Func { name, args, star } => Expr::Func {
            name: name.clone(),
            args: args
                .iter()
                .map(|e| substitute_new_old_expr(e, table, old, new))
                .collect(),
            star: *star,
        },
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
                .map(|(e, asc)| (substitute_new_old_expr(e, table, old, new), *asc))
                .collect(),
        },
        // Subqueries inside a trigger body keep NEW/OLD unresolved
        // (documented limit); top-level body expressions are covered.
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
    for proj in &mut out.projections {
        if let parser::Projection::Expr(e, _) = proj {
            *e = substitute_new_old_expr(e, table, old, new);
        }
    }
    for join in &mut out.joins {
        join.on = substitute_new_old_expr(&join.on, table, old, new);
    }
    if let Some(w) = &mut out.where_ {
        *w = substitute_new_old_expr(w, table, old, new);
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
            sets,
            where_,
            returning,
        } => Statement::Update {
            table: t,
            sets: sets
                .into_iter()
                .map(|(c, e)| (c, substitute_new_old_expr(&e, table, old, new)))
                .collect(),
            where_: where_.map(|w| substitute_new_old_expr(&w, table, old, new)),
            returning,
        },
        Statement::Delete {
            table: t,
            where_,
            returning,
        } => Statement::Delete {
            table: t,
            where_: where_.map(|w| substitute_new_old_expr(&w, table, old, new)),
            returning,
        },
        other => other,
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
fn default_value_db(db: &VaziDb, table_name: &str, col: &ColumnDef) -> Result<Value> {
    if col.identity {
        let seq = format!("{table_name}_{}_seq", col.name);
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
