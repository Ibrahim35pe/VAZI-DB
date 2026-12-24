//! Server wiring for SQL shard routing: connects the
//! [`crate::shard_router`] library surface to the live client
//! paths (VZP, HTTP query/transactions, PostgreSQL-wire), which
//! all funnel through `Shared::execute_routed`.
//!
//! Design
//! ------
//! * Opt-in only. Routing is enabled by configuring
//!   `shard_members` (+ `shard_num_shards`); with no shard config
//!   every frontend executes locally exactly as before. A server
//!   can also serve its own primary database as a shard node
//!   (`shard_node_id` + `shard_node_listen`), so a deployment is
//!   N node servers + one (or more) coordinator servers, all the
//!   same binary. Coordinator and node roles can coexist in one
//!   process.
//! * Declared tables. Sharded tables are declared in config
//!   (`shard_tables = users:id,orders:user_id`) or registered at
//!   runtime through `ServerHandle::shard_router`. A client
//!   `CREATE TABLE` for a declared table is broadcast to every
//!   member and records the column order in the registry; a
//!   `CREATE TABLE` for an undeclared name creates a local table,
//!   unchanged. Statements on declared tables route through
//!   [`ShardRouterSession`]; statements on any other table execute
//!   on the local session, unchanged. A statement the router
//!   refuses (cross-shard JOIN, unkeyed UPDATE/DELETE, scatter
//!   aggregate, …) is refused to the client — it never falls back
//!   to the local database, which does not hold the sharded data.
//! * Statements that reference a declared table but cannot be
//!   routed (TRUNCATE, GRANT, CREATE VIEW/TRIGGER/POLICY over it,
//!   COPY, EXPLAIN, DESCRIBE, a JOIN/subquery mixing it with local
//!   tables, …) are refused with a specific error instead of
//!   silently running against the coordinator's local database.
//! * Transactions. `BEGIN` opens a managed transaction: a local
//!   engine transaction plus a shard-router session. Writes may
//!   span shards and the local database; COMMIT then runs
//!   two-phase commit (durable prepare at every participant,
//!   coordinator decision log under the data directory,
//!   idempotent resolution, startup recovery re-drive —
//!   `docs/CROSS_SHARD_2PC_2026-12-22.md`). Any statement error
//!   aborts the managed transaction (PostgreSQL semantics): only
//!   COMMIT (as rollback) / ROLLBACK proceed. The PG
//!   extended-protocol implicit batch uses the same managed
//!   transaction. A multi-statement request is pre-validated
//!   whole before any statement executes: autocommit writes
//!   spanning shards (or shard + local), or a refused statement
//!   anywhere, refuse the request with nothing written; the same
//!   writes wrapped in `BEGIN`/`COMMIT` are one atomic
//!   cross-shard transaction.
//! * Auth. Authentication, per-database access and role checks
//!   (read-only / read-write / admin) run at the coordinator
//!   exactly as for local statements, before routing. Table/column
//!   grants are *not* enforced on shard nodes: node sessions run
//!   without a client identity, and the shared shard secret is a
//!   cluster credential, not a per-user one. GRANT/REVOKE on a
//!   sharded table is therefore refused rather than recorded
//!   somewhere it would not be enforced. The shard channel is
//!   plaintext TCP with an optional shared secret (see
//!   `shard_router` module docs): trusted network only.
//! * Scope. Routing applies to the primary database only; extra
//!   named databases (`multidb`) execute locally. Consensus mode
//!   and leader-follower replication are refused in combination
//!   with shard routing/node mode at startup: each of those modes
//!   also claims the write path, and composing them is not proven.
//! * Degradation is surfaced, never hidden: a routed outcome with
//!   unavailable owners / missing scatter shards appends a
//!   `WARNING: shard routing degraded: …` note to the result
//!   message (a PG NoticeResponse on the PG path) and logs it.

use std::sync::Arc;
use std::time::Duration;

use vazi_core::{ErrorCode, Result, VaziError};
use vazi_sql::parser::{AlterAction, Expr, Projection, SelectStmt, Statement};
use vazi_sql::{parse_all, QueryResult, Session};
use vazi_types::Value;

use crate::consensus::{split_statements, RouterState};
use crate::shard_router::{
    ParticipantRef, PlannedWrite, RoutedOutcome, RouterShardMap, ShardMember, ShardRouter,
    ShardRouterOptions, ShardRouterSession, ShardedTable,
};
use crate::{check_role, log, ServerConfig, Shared};

/// Parse `shard_members`: `node-a=host:port,node-b=host:port,...`.
pub fn parse_shard_members(value: &str) -> Result<Vec<ShardMember>> {
    let mut members = Vec::new();
    for part in value.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let (id, addr) = part.split_once('=').ok_or_else(|| {
            VaziError::invalid(format!("shard_members entry {part:?} is not id=host:port"))
        })?;
        let (id, addr) = (id.trim(), addr.trim());
        if id.is_empty() || addr.is_empty() || !addr.contains(':') {
            return Err(VaziError::invalid(format!(
                "shard_members entry {part:?} is not id=host:port"
            )));
        }
        if members.iter().any(|m: &ShardMember| m.id == id) {
            return Err(VaziError::invalid(format!(
                "shard_members lists node {id:?} twice"
            )));
        }
        members.push(ShardMember::new(id, addr));
    }
    if members.is_empty() {
        return Err(VaziError::invalid(
            "shard_members is set but lists no members (expected id=host:port,...)",
        ));
    }
    Ok(members)
}

/// Parse `shard_tables`: `users:id,orders:user_id,...`
/// (table:shard_key_column). Column order is learned from the
/// broadcast `CREATE TABLE`.
pub fn parse_shard_tables(value: &str) -> Result<Vec<ShardedTable>> {
    let mut tables = Vec::new();
    for part in value.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let (name, key) = part.split_once(':').ok_or_else(|| {
            VaziError::invalid(format!(
                "shard_tables entry {part:?} is not table:shard_key_column"
            ))
        })?;
        let (name, key) = (name.trim(), key.trim());
        if name.is_empty() || key.is_empty() {
            return Err(VaziError::invalid(format!(
                "shard_tables entry {part:?} is not table:shard_key_column"
            )));
        }
        if tables
            .iter()
            .any(|t: &ShardedTable| t.name.eq_ignore_ascii_case(name))
        {
            return Err(VaziError::invalid(format!(
                "shard_tables declares table {name:?} twice"
            )));
        }
        tables.push(ShardedTable {
            name: name.to_string(),
            shard_key: key.to_string(),
            columns: Vec::new(),
        });
    }
    Ok(tables)
}

/// Resolve the shared shard secret: env/config field
/// (`VAZI_SHARD_SECRET`) or `shard_secret_file`. Never both.
pub fn resolve_shard_secret(config: &ServerConfig) -> Result<Option<String>> {
    match (&config.shard_secret, &config.shard_secret_file) {
        (Some(_), Some(_)) => Err(VaziError::invalid(
            "set only one of VAZI_SHARD_SECRET and shard_secret_file",
        )),
        (Some(secret), None) => {
            if secret.is_empty() {
                Err(VaziError::invalid("VAZI_SHARD_SECRET is empty"))
            } else {
                Ok(Some(secret.clone()))
            }
        }
        (None, Some(path)) => {
            let text = std::fs::read_to_string(path).map_err(|e| {
                VaziError::new(
                    ErrorCode::Io,
                    format!("cannot read shard_secret_file {}: {e}", path.display()),
                )
            })?;
            let secret = text.trim().to_string();
            if secret.is_empty() {
                return Err(VaziError::invalid(format!(
                    "shard_secret_file {} is empty",
                    path.display()
                )));
            }
            Ok(Some(secret))
        }
        (None, None) => Ok(None),
    }
}

/// Build the coordinator router from config, or `None` when shard
/// routing is not configured (`shard_members` unset). Placement is
/// the deterministic ring build; every coordinator with the same
/// config derives the same map, and `shard_epoch` must be raised
/// (on every coordinator) when membership changes so stale
/// coordinators are fenced out by the nodes.
pub fn build_router(config: &ServerConfig) -> Result<Option<Arc<ShardRouter>>> {
    let Some(members_value) = &config.shard_members else {
        return Ok(None);
    };
    let members = parse_shard_members(members_value)?;
    let tables = match &config.shard_tables {
        Some(value) => parse_shard_tables(value)?,
        None => Vec::new(),
    };
    let member_ids: Vec<String> = members.iter().map(|m| m.id.clone()).collect();
    let map = RouterShardMap::build(
        config.shard_epoch,
        config.shard_num_shards,
        config.shard_replication_factor,
        config.shard_virtual_nodes,
        &member_ids,
    )?;
    let tls = if config.shard_tls_configured() {
        Some(std::sync::Arc::new(crate::shard_router::ShardTls::load(
            config.shard_tls_ca.as_deref().unwrap(),
            config.shard_tls_cert.as_deref().unwrap(),
            config.shard_tls_key.as_deref().unwrap(),
            config.shard_tls_server_name.clone(),
        )?))
    } else {
        None
    };
    let options = ShardRouterOptions {
        tls,
        secret: resolve_shard_secret(config)?,
        rpc_timeout: Duration::from_millis(config.shard_rpc_timeout_ms),
        max_scatter_rows: config.shard_max_scatter_rows,
        allow_partial_scatter: config.shard_allow_partial_scatter,
        decision_log_path: Some(
            config
                .shard_decision_log
                .clone()
                .unwrap_or_else(|| config.data_dir.join("shard-2pc-decisions.log")),
        ),
        coordinator_id: config.shard_coordinator_id.clone().unwrap_or_else(|| {
            // Stable per data directory; operators running several
            // coordinators over one cluster set distinct ids.
            format!(
                "coord-{:016x}",
                crate::shard_router::hash64(config.data_dir.to_string_lossy().as_bytes())
            )
        }),
    };
    Ok(Some(Arc::new(ShardRouter::new(
        map, members, tables, options,
    )?)))
}

/// Per-session shard state carried in [`RouterState`].
#[derive(Default)]
pub(crate) struct ShardSessionState {
    session: Option<ShardRouterSession>,
    in_txn: bool,
    implicit: bool,
    local_wrote: bool,
    shard_wrote: bool,
    failed: bool,
    /// (name, on_shard_side, local_wrote_at_savepoint,
    /// shard_wrote_at_savepoint)
    savepoints: Vec<(String, bool, bool, bool)>,
}

impl ShardSessionState {
    pub(crate) fn in_txn(&self) -> bool {
        self.in_txn
    }
}

impl Shared {
    pub(crate) fn shard_routing_enabled(&self) -> bool {
        self.shard_router.is_some()
    }

    /// Routing applies to the primary database only.
    pub(crate) fn shard_applies_to(&self, router: &RouterState) -> bool {
        self.shard_router.is_some()
            && match router.database() {
                None => true,
                Some(name) => name == self.databases.primary_name(),
            }
    }

    /// (column, type display) pairs for a PG Describe of a
    /// sharded SELECT, derived from the registry (the local
    /// catalog does not hold sharded tables, and probing with
    /// NULL parameters cannot route by shard key). `None` when
    /// the statement is not a plain sharded SELECT or the column
    /// order is not known yet.
    pub(crate) fn shard_describe_columns(
        &self,
        sql: &str,
    ) -> Option<Vec<(String, Option<String>)>> {
        let router = self.shard_router.as_ref()?;
        let statements = parse_all(sql).ok()?;
        let [Statement::Select(sel)] = statements.as_slice() else {
            return None;
        };
        let table = router
            .tables()
            .into_iter()
            .find(|t| t.name.eq_ignore_ascii_case(&sel.from.name))?;
        if table.columns.is_empty() {
            return None;
        }
        let types = self
            .shard_table_columns
            .lock()
            .unwrap()
            .get(&table.name.to_ascii_lowercase())
            .cloned()
            .unwrap_or_default();
        let type_of = |name: &str| {
            types
                .iter()
                .find(|(col, _)| col.eq_ignore_ascii_case(name))
                .map(|(_, ty)| ty.clone())
        };
        let mut columns = Vec::new();
        for projection in &sel.projections {
            match projection {
                Projection::Star(_) => columns.extend(
                    table
                        .columns
                        .iter()
                        .map(|name| (name.clone(), type_of(name))),
                ),
                Projection::Expr(Expr::Column { name, .. }, alias) => {
                    columns.push((alias.clone().unwrap_or_else(|| name.clone()), type_of(name)))
                }
                Projection::Expr(_, Some(alias)) => columns.push((alias.clone(), None)),
                Projection::Expr(_, None) => return None,
            }
        }
        Some(columns)
    }

    /// The shard-routing execution path. Called from
    /// `execute_routed` only when routing is configured for the
    /// primary database and neither consensus nor replication is
    /// active (startup refuses those combinations).
    pub(crate) fn execute_sharded(
        &self,
        session: &mut Session,
        router: &mut RouterState,
        sql: &str,
        params: &[Value],
    ) -> Result<QueryResult> {
        let statements = split_statements(sql)?;
        if statements.len() > 1 {
            // Pre-validate the whole request before executing any
            // of it. Statements otherwise run sequentially, each
            // autocommitting, so a request whose writes span
            // shards (or a shard and the local database) would
            // commit its first write and only then fail or land
            // its second — a partial cross-shard write with no
            // 2PC to make it atomic. Refusing the request whole,
            // before anything executes, keeps "cross-shard writes
            // are refused" true for multi-statement requests too.
            if let Err(e) = self.precheck_batch(router, &statements, params) {
                if router.shard.in_txn {
                    router.shard.failed = true;
                }
                return Err(e);
            }
        }
        let mut last = QueryResult::default();
        for statement_sql in &statements {
            last = self.execute_one_sharded(session, router, statement_sql, params)?;
        }
        Ok(last)
    }

    /// Batch pre-validation for [`Self::execute_sharded`]: every
    /// statement must classify/plan cleanly (a refused statement
    /// anywhere in the request refuses the request before its
    /// earlier writes commit), and all writes in the request must
    /// land on one target — one shard, the local database, or a
    /// DDL broadcast. Reads may touch anything routable. This
    /// does not make a same-target batch atomic (statements still
    /// autocommit sequentially, as in the local engine); it only
    /// prevents partial *cross-target* writes.
    fn precheck_batch(
        &self,
        router: &RouterState,
        statements: &[String],
        params: &[Value],
    ) -> Result<()> {
        let shard_router = self
            .shard_router
            .as_ref()
            .expect("execute_sharded without a router");
        #[derive(PartialEq)]
        enum WriteTarget {
            Local,
            Shard(u32),
            Broadcast,
        }
        impl WriteTarget {
            fn label(&self) -> String {
                match self {
                    WriteTarget::Local => "the coordinator's local database".to_string(),
                    WriteTarget::Shard(shard) => format!("shard {shard}"),
                    WriteTarget::Broadcast => "every shard member (DDL broadcast)".to_string(),
                }
            }
        }
        // A batch wrapped in BEGIN..COMMIT is one managed
        // transaction: cross-shard / local+shard writes inside it
        // commit through two-phase commit, so they are allowed.
        // DDL broadcast mixed with writes stays refused (DDL cannot
        // join the transaction).
        let wrapped_txn = {
            let first = parse_all(&statements[0]).ok();
            let last = parse_all(statements.last().unwrap()).ok();
            matches!(first.as_deref(), Some([Statement::Begin { .. }]))
                && matches!(
                    last.as_deref(),
                    Some([Statement::Commit]) | Some([Statement::Rollback])
                )
        };
        let mut target: Option<WriteTarget> = None;
        for statement_sql in statements {
            check_role(router.role(), statement_sql)?;
            let parsed = parse_all(statement_sql)?;
            let stmt = &parsed[0];
            let write_target = match classify(stmt, shard_router) {
                Target::Reject(message) => {
                    return Err(VaziError::new(ErrorCode::NotImplemented, message))
                }
                Target::Routed => match shard_router.planned_write(stmt, params)? {
                    Some(PlannedWrite::Shard(shard)) => Some(WriteTarget::Shard(shard)),
                    Some(PlannedWrite::Broadcast) => Some(WriteTarget::Broadcast),
                    None => None,
                },
                Target::Local => {
                    if is_write(stmt) {
                        Some(WriteTarget::Local)
                    } else {
                        None
                    }
                }
            };
            if let Some(write_target) = write_target {
                match &target {
                    None => target = Some(write_target),
                    Some(existing) if *existing == write_target => {}
                    Some(existing) => {
                        if wrapped_txn
                            && !matches!(existing, WriteTarget::Broadcast)
                            && !matches!(write_target, WriteTarget::Broadcast)
                        {
                            // One managed transaction: 2PC at COMMIT.
                            continue;
                        }
                        return Err(VaziError::new(
                            ErrorCode::NotImplemented,
                            format!(
                                "multi-statement request writes to both {} and {} \
                                 outside a transaction; autocommit statements are \
                                 not atomic across shards, so the whole request \
                                 was refused before any statement executed and \
                                 nothing was written. Wrap the writes in \
                                 BEGIN ... COMMIT for an atomic cross-shard \
                                 transaction (two-phase commit), or send them \
                                 as separate requests if non-atomic sequencing \
                                 is intended",
                                existing.label(),
                                write_target.label()
                            ),
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    fn execute_one_sharded(
        &self,
        session: &mut Session,
        router: &mut RouterState,
        sql: &str,
        params: &[Value],
    ) -> Result<QueryResult> {
        let shard_router = self
            .shard_router
            .clone()
            .expect("execute_sharded without a router");
        // Role checks run at the coordinator before routing, with
        // the same classification as local execution. (Callers
        // also check; this keeps every frontend honest.)
        check_role(router.role(), sql)?;
        let parsed = parse_all(sql)?;
        let stmt = &parsed[0];
        let result = match stmt {
            Statement::Begin { .. } => self.shard_begin(session, router, sql, false),
            Statement::Commit => self.shard_finish(session, router, true),
            Statement::Rollback => self.shard_finish(session, router, false),
            Statement::Savepoint(name) => {
                self.shard_savepoint(session, router, sql, name, SavepointOp::Create)
            }
            Statement::ReleaseSavepoint(name) => {
                self.shard_savepoint(session, router, sql, name, SavepointOp::Release)
            }
            Statement::RollbackToSavepoint(name) => {
                self.shard_savepoint(session, router, sql, name, SavepointOp::RollbackTo)
            }
            _ => self.shard_statement(session, router, &shard_router, stmt, sql, params),
        };
        if result.is_err() && router.shard.in_txn {
            // PostgreSQL semantics: an error aborts the managed
            // transaction; only COMMIT/ROLLBACK proceed.
            router.shard.failed = true;
        }
        result
    }

    fn shard_statement(
        &self,
        session: &mut Session,
        router: &mut RouterState,
        shard_router: &Arc<ShardRouter>,
        stmt: &Statement,
        sql: &str,
        params: &[Value],
    ) -> Result<QueryResult> {
        if router.shard.in_txn && router.shard.failed {
            return Err(VaziError::new(
                ErrorCode::SerializationFailure,
                "current transaction is aborted, commands ignored until end of transaction block",
            ));
        }
        let write = is_write(stmt);
        match classify(stmt, shard_router) {
            Target::Reject(message) => Err(VaziError::new(ErrorCode::NotImplemented, message)),
            Target::Routed => {
                if router.shard.in_txn && is_ddl(stmt) {
                    return Err(VaziError::new(
                        ErrorCode::NotImplemented,
                        "DDL on a sharded table inside a transaction is not supported; \
                         run it outside BEGIN/COMMIT so it broadcasts to every shard member",
                    ));
                }
                let outcome = self.run_routed(router, shard_router, stmt, sql, params)?;
                if router.shard.in_txn && write {
                    router.shard.shard_wrote = true;
                }
                Ok(self.outcome_result(router, outcome))
            }
            Target::Local => {
                let result = session.execute(sql, params)?;
                router.note_local_statement(stmt);
                if router.shard.in_txn && write {
                    router.shard.local_wrote = true;
                }
                Ok(result)
            }
        }
    }

    fn run_routed(
        &self,
        router: &mut RouterState,
        shard_router: &Arc<ShardRouter>,
        stmt: &Statement,
        sql: &str,
        params: &[Value],
    ) -> Result<RoutedOutcome> {
        // CREATE TABLE for a declared table goes through
        // create_sharded_table so the registry learns the column
        // order (enables column-list-less INSERT routing).
        if let Statement::CreateTable { name, columns, .. } = stmt {
            let key = shard_router
                .tables()
                .into_iter()
                .find(|t| t.name.eq_ignore_ascii_case(name))
                .map(|t| t.shard_key)
                .expect("routed CREATE TABLE is declared");
            let outcome = shard_router.create_sharded_table(sql, &key)?;
            // Remember column types for PG parameter inference /
            // Describe (the local catalog has no sharded tables).
            self.shard_table_columns.lock().unwrap().insert(
                name.to_ascii_lowercase(),
                columns
                    .iter()
                    .map(|col| (col.name.clone(), col.ty.display()))
                    .collect(),
            );
            return Ok(outcome);
        }
        // DROP TABLE: the router unregisters on success; restore
        // the declaration (without columns) so a later CREATE
        // TABLE of the same name broadcasts again instead of
        // silently creating a local table.
        let dropped = match stmt {
            Statement::DropTable { name, .. } => shard_router
                .tables()
                .into_iter()
                .find(|t| t.name.eq_ignore_ascii_case(name)),
            _ => None,
        };
        let state = &mut router.shard;
        if state.session.is_none() {
            state.session = Some(shard_router.session());
        }
        let outcome = state.session.as_mut().unwrap().execute(sql, params)?;
        if let Some(def) = dropped {
            let _ = shard_router.register_table(&def.name, &def.shard_key, Vec::new());
            self.shard_table_columns
                .lock()
                .unwrap()
                .remove(&def.name.to_ascii_lowercase());
        }
        if let Statement::AlterTable { name, action } = stmt {
            // Keep the learned column order/types in step with the
            // applied ALTER (the router registry does the same for
            // column-list-less INSERT routing); forgetting them
            // left PG Describe / parameter inference blind and, in
            // the registry, stale. Unknown stays unknown.
            let mut known = self.shard_table_columns.lock().unwrap();
            match action {
                AlterAction::RenameTable { new } => {
                    if let Some(columns) = known.remove(&name.to_ascii_lowercase()) {
                        known.insert(new.to_ascii_lowercase(), columns);
                    }
                }
                AlterAction::AddColumn(spec) => {
                    if let Some(columns) = known.get_mut(&name.to_ascii_lowercase()) {
                        if !columns
                            .iter()
                            .any(|(c, _)| c.eq_ignore_ascii_case(&spec.name))
                        {
                            columns.push((spec.name.clone(), spec.ty.display()));
                        }
                    }
                }
                AlterAction::DropColumn { name: column } => {
                    if let Some(columns) = known.get_mut(&name.to_ascii_lowercase()) {
                        columns.retain(|(c, _)| !c.eq_ignore_ascii_case(column));
                    }
                }
                AlterAction::RenameColumn { old, new } => {
                    if let Some(columns) = known.get_mut(&name.to_ascii_lowercase()) {
                        for (c, _) in columns.iter_mut() {
                            if c.eq_ignore_ascii_case(old) {
                                *c = new.clone();
                            }
                        }
                    }
                }
                AlterAction::ChangeColumnType { name: column, ty } => {
                    if let Some(columns) = known.get_mut(&name.to_ascii_lowercase()) {
                        for (c, t) in columns.iter_mut() {
                            if c.eq_ignore_ascii_case(column) {
                                *t = ty.display();
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(outcome)
    }

    fn outcome_result(&self, router: &RouterState, outcome: RoutedOutcome) -> QueryResult {
        let mut message = outcome.message;
        let mut notes: Vec<String> = outcome.degraded.clone();
        if !outcome.missing_shards.is_empty() {
            notes.push(format!(
                "scatter result is partial: shard(s) {:?} had no reachable owner",
                outcome.missing_shards
            ));
        }
        if !notes.is_empty() {
            let warning = format!("shard routing degraded: {}", notes.join("; "));
            log(
                "warn",
                "shard_routing_degraded",
                &format!(
                    "actor={} epoch={} shard={:?} notes={}",
                    router
                        .identity()
                        .map(|identity| identity.name.as_str())
                        .unwrap_or("unknown"),
                    outcome.epoch,
                    outcome.shard,
                    notes.join("; ")
                ),
            );
            message = if message.is_empty() {
                format!("WARNING: {warning}")
            } else {
                format!("WARNING: {warning}; {message}")
            };
        }
        QueryResult {
            columns: outcome.columns,
            rows: outcome.rows,
            rows_affected: outcome.rows_affected,
            message,
        }
    }

    pub(crate) fn shard_begin(
        &self,
        session: &mut Session,
        router: &mut RouterState,
        begin_sql: &str,
        implicit: bool,
    ) -> Result<QueryResult> {
        if router.shard.in_txn {
            return Ok(QueryResult {
                message: "WARNING: there is already a transaction in progress".to_string(),
                ..Default::default()
            });
        }
        let shard_router = self
            .shard_router
            .clone()
            .expect("shard_begin without a router");
        let result = session.execute(begin_sql, &[])?;
        let mut shard_session = shard_router.session();
        if let Err(e) = shard_session.execute("BEGIN", &[]) {
            let _ = session.execute("ROLLBACK", &[]);
            return Err(e);
        }
        router.shard = ShardSessionState {
            session: Some(shard_session),
            in_txn: true,
            implicit,
            ..Default::default()
        };
        Ok(result)
    }

    pub(crate) fn shard_finish(
        &self,
        session: &mut Session,
        router: &mut RouterState,
        commit: bool,
    ) -> Result<QueryResult> {
        if !router.shard.in_txn {
            if session.in_transaction() {
                return session.execute(if commit { "COMMIT" } else { "ROLLBACK" }, &[]);
            }
            return Ok(QueryResult {
                message: "WARNING: there is no transaction in progress".to_string(),
                ..Default::default()
            });
        }
        let mut state = std::mem::take(&mut router.shard);
        let do_commit = commit && !state.failed;
        let mut shard_session = state.session.take();
        let wrote_shards = shard_session
            .as_ref()
            .map(|s| s.wrote_shards())
            .unwrap_or_default();
        // Two-phase commit when writes span shards, or shard(s)
        // plus the local database. Everything else keeps the
        // legacy single-side finish.
        let cross = do_commit
            && (wrote_shards.len() > 1 || (state.local_wrote && !wrote_shards.is_empty()));
        if cross {
            return self.shard_finish_two_phase(session, state, shard_session);
        }
        let verb = if do_commit { "COMMIT" } else { "ROLLBACK" };
        let finish_shard = |shard_session: &mut Option<ShardRouterSession>| match shard_session {
            Some(shard_session) => shard_session
                .execute(verb, &[])
                .map(|outcome| outcome.message),
            None => Ok(String::new()),
        };
        if state.shard_wrote && do_commit {
            let outcome_message = finish_shard(&mut shard_session)?;
            let local = session.execute(verb, &[]);
            drop(shard_session);
            match local {
                Ok(_) => Ok(QueryResult {
                    message: if outcome_message.is_empty() {
                        verb.to_string()
                    } else {
                        outcome_message
                    },
                    ..Default::default()
                }),
                Err(e) => Err(VaziError::new(
                    e.code,
                    format!(
                        "shard transaction committed, but the local read-only \
                         transaction failed to commit: {}",
                        e.message
                    ),
                )),
            }
        } else {
            let local = session.execute(verb, &[]);
            let shard = finish_shard(&mut shard_session);
            drop(shard_session);
            let local = local?;
            let shard_message = shard?;
            let message =
                if !shard_message.is_empty() && (state.shard_wrote || shard_message != verb) {
                    shard_message
                } else {
                    local.message
                };
            Ok(QueryResult {
                message,
                ..Default::default()
            })
        }
    }

    /// Cross-shard / local+shard COMMIT via two-phase commit:
    /// intent in the decision log, prepare everywhere (local
    /// session + every owner of every written shard), decision
    /// fsynced, then commit-prepared everywhere. Vote no aborts
    /// everywhere and reports the abort; failure after the
    /// decision reports in-doubt with the gid (recovery re-drives
    /// it), never a fake rollback.
    fn shard_finish_two_phase(
        &self,
        session: &mut Session,
        state: ShardSessionState,
        mut shard_session: Option<ShardRouterSession>,
    ) -> Result<QueryResult> {
        let shard_router = self
            .shard_router
            .clone()
            .expect("two-phase finish without a router");
        let log = shard_router.decision_log()?;
        let mut participants: Vec<ParticipantRef> = Vec::new();
        if state.local_wrote {
            participants.push(ParticipantRef::Local);
        }
        if let Some(shard_session) = &shard_session {
            participants.extend(shard_session.participant_refs());
        }
        let gid = log.begin(&participants)?;
        // Vote phase.
        let mut vote: Result<()> = Ok(());
        if state.local_wrote {
            vote = session.prepare_transaction(&gid);
        }
        if vote.is_ok() {
            if let Some(shard_session) = &mut shard_session {
                vote = shard_session.prepare_all(&gid);
            }
        }
        if let Err(vote_no) = vote {
            log.decide(&gid, false)?;
            let mut abort_failures = Vec::new();
            if state.local_wrote {
                if let Err(e) = self.db().abort_prepared(&gid) {
                    abort_failures.push(format!("local: {}", e.message));
                }
            } else {
                let _ = session.execute("ROLLBACK", &[]);
            }
            if let Some(shard_session) = &mut shard_session {
                if let Err(e) = shard_session.resolve_all(&gid, false) {
                    abort_failures.push(e.message);
                }
            }
            drop(shard_session);
            if abort_failures.is_empty() {
                let _ = log.done(&gid);
                return Err(VaziError::new(
                    vote_no.code,
                    format!(
                        "cross-shard transaction aborted ({}); nothing was \
                         committed on any shard or the local database",
                        vote_no.message
                    ),
                ));
            }
            return Err(VaziError::new(
                ErrorCode::Io,
                format!(
                    "cross-shard transaction aborted ({}) but the abort is \
                     not confirmed on [{}]; gid {gid} is in-doubt and \
                     recovery will re-drive the abort",
                    vote_no.message,
                    abort_failures.join("; ")
                ),
            ));
        }
        // Decision, durable before it is sent anywhere.
        log.decide(&gid, true)?;
        let mut failures = Vec::new();
        if state.local_wrote {
            if let Err(e) = self.db().commit_prepared(&gid) {
                failures.push(format!("local: {}", e.message));
            }
        }
        if let Some(shard_session) = &mut shard_session {
            if let Err(e) = shard_session.resolve_all(&gid, true) {
                failures.push(e.message);
            }
        }
        drop(shard_session);
        if !state.local_wrote {
            // Local side was read-only in this transaction.
            if let Err(e) = session.execute("COMMIT", &[]) {
                failures.push(format!("local read-only transaction: {}", e.message));
            }
        }
        if failures.is_empty() {
            log.done(&gid)?;
            Ok(QueryResult {
                message: format!("COMMIT (two-phase, gid {gid})"),
                ..Default::default()
            })
        } else {
            Err(VaziError::new(
                ErrorCode::Io,
                format!(
                    "cross-shard COMMIT decision is recorded (gid {gid}) but \
                     not confirmed on [{}]; the transaction is in-doubt, \
                     recovery will re-drive the commit — do not retry the \
                     writes as a new transaction",
                    failures.join("; ")
                ),
            ))
        }
    }

    fn shard_savepoint(
        &self,
        session: &mut Session,
        router: &mut RouterState,
        sql: &str,
        name: &str,
        op: SavepointOp,
    ) -> Result<QueryResult> {
        if !router.shard.in_txn {
            return session.execute(sql, &[]);
        }
        if router.shard.failed && !matches!(op, SavepointOp::RollbackTo) {
            return Err(VaziError::new(
                ErrorCode::SerializationFailure,
                "current transaction is aborted, commands ignored until end of transaction block",
            ));
        }
        // Savepoints exist on both sides: local session and every
        // pinned shard participant (participants pinned later roll
        // back whole on ROLLBACK TO, handled by the router session).
        match op {
            SavepointOp::Create => {
                let result = session.execute(sql, &[])?;
                if let Some(shard_session) = &mut router.shard.session {
                    shard_session.execute(sql, &[])?;
                }
                router.shard.savepoints.push((
                    name.to_string(),
                    true,
                    router.shard.local_wrote,
                    router.shard.shard_wrote,
                ));
                Ok(result)
            }
            SavepointOp::Release | SavepointOp::RollbackTo => {
                let pos = router
                    .shard
                    .savepoints
                    .iter()
                    .rposition(|(n, ..)| n.eq_ignore_ascii_case(name));
                let Some(pos) = pos else {
                    return Err(VaziError::invalid(format!(
                        "savepoint {name:?} does not exist"
                    )));
                };
                let result = session.execute(sql, &[])?;
                if let Some(shard_session) = &mut router.shard.session {
                    shard_session.execute(sql, &[])?;
                }
                match op {
                    SavepointOp::Release => router.shard.savepoints.truncate(pos),
                    SavepointOp::RollbackTo => {
                        router.shard.savepoints.truncate(pos + 1);
                        router.shard.failed = false;
                    }
                    SavepointOp::Create => unreachable!(),
                }
                Ok(result)
            }
        }
    }

    pub(crate) fn shard_begin_implicit(
        &self,
        session: &mut Session,
        router: &mut RouterState,
    ) -> Result<()> {
        if !self.shard_applies_to(router) || router.shard.in_txn {
            return Ok(());
        }
        self.shard_begin(session, router, "BEGIN", true)?;
        Ok(())
    }

    /// End a PG implicit batch in shard mode. `Ok(None)` when no
    /// implicit managed transaction is open.
    pub(crate) fn shard_end_implicit(
        &self,
        session: &mut Session,
        router: &mut RouterState,
        failed: bool,
    ) -> Result<Option<QueryResult>> {
        if !router.shard.in_txn || !router.shard.implicit {
            return Ok(None);
        }
        if failed {
            router.shard.failed = true;
        }
        self.shard_finish(session, router, !failed).map(Some)
    }
}

#[derive(Clone, Copy)]
enum SavepointOp {
    Create,
    Release,
    RollbackTo,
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

/// Statements that mutate data/catalog (for the
/// one-writing-side-per-transaction rule). Locking SELECTs count
/// as writes: `FOR UPDATE` on one side plus a write on the other
/// is the same atomicity problem.
fn is_write(stmt: &Statement) -> bool {
    match stmt {
        Statement::Select(sel) => sel.locking.is_some(),
        Statement::Explain { analyze, inner, .. } => *analyze && is_write(inner),
        Statement::Prepare { statement, .. } => is_write(statement),
        _ => {
            is_ddl(stmt)
                || matches!(
                    stmt,
                    Statement::Insert { .. }
                        | Statement::Update { .. }
                        | Statement::Delete { .. }
                        | Statement::Truncate { .. }
                        | Statement::Copy { .. }
                        | Statement::Call { .. }
                        | Statement::ExecutePrepared { .. }
                        | Statement::Vacuum { .. }
                        | Statement::Analyze(_)
                )
        }
    }
}

enum Target {
    Local,
    Routed,
    Reject(String),
}

fn reject_ref(table: &str, what: &str) -> Target {
    Target::Reject(format!(
        "{what} on sharded table {table:?} is not supported through the shard \
         router; it would otherwise run against the coordinator's local database, \
         which does not hold the sharded data"
    ))
}

/// Decide where one statement executes. Anything referencing a
/// declared sharded table either routes or is refused; everything
/// else is local, unchanged.
fn classify(stmt: &Statement, router: &ShardRouter) -> Target {
    let declared = |name: &str| {
        router
            .tables()
            .iter()
            .any(|t| t.name.eq_ignore_ascii_case(name))
    };
    match stmt {
        Statement::Select(sel) => classify_select(sel, &declared),
        Statement::Insert {
            table,
            select,
            rows,
            ..
        } => {
            if declared(table) {
                Target::Routed
            } else if let Some(select) = select {
                match select_refs_declared(select, &declared) {
                    Some(name) => reject_ref(
                        &name,
                        "INSERT INTO a local table SELECTing from a sharded table",
                    ),
                    None => Target::Local,
                }
            } else if let Some(name) = rows
                .iter()
                .flatten()
                .find_map(|expr| expr_refs_declared(expr, &declared))
            {
                reject_ref(&name, "INSERT into a local table reading a sharded table")
            } else {
                Target::Local
            }
        }
        Statement::Update {
            table,
            from,
            sets,
            where_,
            ..
        } => {
            if declared(table) {
                Target::Routed
            } else if let Some(name) = from
                .iter()
                .map(|t| t.name.clone())
                .find(|name| declared(name))
            {
                reject_ref(&name, "UPDATE of a local table FROM a sharded table")
            } else if let Some(name) = sets
                .iter()
                .map(|(_, expr)| expr)
                .chain(where_.iter())
                .find_map(|expr| expr_refs_declared(expr, &declared))
            {
                reject_ref(&name, "UPDATE of a local table reading a sharded table")
            } else {
                Target::Local
            }
        }
        Statement::Delete {
            table,
            using,
            where_,
            ..
        } => {
            if declared(table) {
                Target::Routed
            } else if let Some(name) = using
                .iter()
                .map(|t| t.name.clone())
                .find(|name| declared(name))
            {
                reject_ref(&name, "DELETE from a local table USING a sharded table")
            } else if let Some(name) = where_
                .iter()
                .find_map(|expr| expr_refs_declared(expr, &declared))
            {
                reject_ref(&name, "DELETE from a local table reading a sharded table")
            } else {
                Target::Local
            }
        }
        Statement::CreateTable { name, temp, .. } => {
            if *temp || !declared(name) {
                Target::Local
            } else {
                Target::Routed
            }
        }
        Statement::DropTable { name, .. } | Statement::AlterTable { name, .. } => {
            if declared(name) {
                Target::Routed
            } else {
                Target::Local
            }
        }
        Statement::CreateIndex { table, .. } => {
            if declared(table) {
                Target::Routed
            } else {
                Target::Local
            }
        }
        Statement::Truncate { tables, .. } => match tables.iter().find(|t| declared(t)) {
            Some(name) => Target::Reject(format!(
                "TRUNCATE on sharded table {name:?} is not supported through the \
                 shard router; DROP TABLE it (broadcast) and recreate it, or \
                 DELETE by shard key"
            )),
            None => Target::Local,
        },
        Statement::CreateTableAs { name, select, .. } => {
            if declared(name) {
                reject_ref(name, "CREATE TABLE AS")
            } else if let Some(found) = select_refs_declared(select, &declared) {
                reject_ref(&found, "CREATE TABLE AS SELECTing from a sharded table")
            } else {
                Target::Local
            }
        }
        Statement::CreateView { name, select, .. } => {
            if declared(name) {
                reject_ref(name, "CREATE VIEW")
            } else if let Some(found) = select_refs_declared(select, &declared) {
                Target::Reject(format!(
                    "CREATE VIEW over sharded table {found:?} is not supported: the \
                     view would be stored and read on the coordinator's local \
                     database, which does not hold the sharded data"
                ))
            } else {
                Target::Local
            }
        }
        Statement::DropView { name, .. } => {
            if declared(name) {
                reject_ref(name, "DROP VIEW")
            } else {
                Target::Local
            }
        }
        Statement::Grant { table, .. } | Statement::Revoke { table, .. } => {
            if declared(table) {
                Target::Reject(format!(
                    "GRANT/REVOKE on sharded table {table:?} is not supported: \
                     table grants are not enforced on shard nodes (coordinator \
                     role checks are the access control for sharded tables), so \
                     recording a grant would promise enforcement that does not happen"
                ))
            } else {
                Target::Local
            }
        }
        Statement::ShowGrants(Some(table)) | Statement::Describe(table) => {
            if declared(table) {
                reject_ref(
                    table,
                    if matches!(stmt, Statement::Describe(_)) {
                        "DESCRIBE"
                    } else {
                        "SHOW GRANTS"
                    },
                )
            } else {
                Target::Local
            }
        }
        Statement::CreateTrigger { table, .. } => {
            if declared(table) {
                reject_ref(table, "CREATE TRIGGER")
            } else {
                Target::Local
            }
        }
        Statement::CreatePolicy { table, .. } | Statement::DropPolicy { table, .. } => {
            if declared(table) {
                reject_ref(table, "row-level policy DDL")
            } else {
                Target::Local
            }
        }
        Statement::ShowPolicies(Some(table)) => {
            if declared(table) {
                reject_ref(table, "SHOW POLICIES")
            } else {
                Target::Local
            }
        }
        Statement::Copy { table, .. } => {
            if declared(table) {
                Target::Reject(format!(
                    "COPY on sharded table {table:?} as a SQL statement is not \
                     supported; use the PostgreSQL COPY protocol (COPY {table} \
                     FROM STDIN / TO STDOUT), which routes row by row"
                ))
            } else {
                Target::Local
            }
        }
        Statement::CreatePartition { parent, .. } => {
            if declared(parent) {
                reject_ref(parent, "CREATE PARTITION")
            } else {
                Target::Local
            }
        }
        Statement::Analyze(Some(table))
        | Statement::ShowStats(Some(table))
        | Statement::ShowIndexes(Some(table))
        | Statement::ShowForeignKeys(Some(table)) => {
            if declared(table) {
                reject_ref(table, "ANALYZE/SHOW STATS")
            } else {
                Target::Local
            }
        }
        Statement::Explain { inner, .. } => match classify(inner, router) {
            Target::Local => Target::Local,
            _ => Target::Reject(
                "EXPLAIN of a statement on a sharded table is not supported through \
                 the shard router (the plan lives on the shard nodes); run the \
                 statement itself"
                    .to_string(),
            ),
        },
        Statement::Prepare { statement, .. } => match classify(statement, router) {
            Target::Local => Target::Local,
            _ => Target::Reject(
                "SQL-level PREPARE of a statement on a sharded table is not \
                 supported; use protocol-level prepared statements (VZP PREPARE, \
                 PG extended protocol), whose text routes per execution"
                    .to_string(),
            ),
        },
        Statement::DeclareCursor { select, .. } => match select_refs_declared(select, &declared) {
            Some(name) => reject_ref(&name, "DECLARE CURSOR over a sharded table"),
            None => Target::Local,
        },
        // Everything else (session control, SHOW TABLES, sequences,
        // schemas, functions, CALL, VACUUM, …) is local. SHOW
        // TABLES lists local tables only; declared sharded tables
        // live on the nodes (documented limit).
        _ => Target::Local,
    }
}

fn classify_select(sel: &SelectStmt, declared: &dyn Fn(&str) -> bool) -> Target {
    if declared(&sel.from.name) {
        // The router itself refuses JOINs/CTEs/unions/subqueries
        // with specific errors; let it.
        return Target::Routed;
    }
    match select_refs_declared(sel, declared) {
        Some(name) => Target::Reject(format!(
            "SELECT referencing sharded table {name:?} together with local tables \
             (JOIN, CTE, UNION or subquery) is not supported: there is no \
             distributed join between the coordinator's local database and the \
             shards; query the sharded table on its own"
        )),
        None => Target::Local,
    }
}

/// First declared table referenced anywhere in a SELECT other
/// than as the plain FROM of the outermost select (joins, CTEs,
/// unions, subqueries in expressions).
fn select_refs_declared(sel: &SelectStmt, declared: &dyn Fn(&str) -> bool) -> Option<String> {
    for join in &sel.joins {
        if declared(&join.table.name) {
            return Some(join.table.name.clone());
        }
        if let Some(found) = expr_refs_declared(&join.on, declared) {
            return Some(found);
        }
    }
    for cte in &sel.ctes {
        if let Some(found) = select_all_refs_declared(&cte.select, declared) {
            return Some(found);
        }
    }
    for (_, _, part) in &sel.unions {
        if let Some(found) = select_all_refs_declared(part, declared) {
            return Some(found);
        }
    }
    let mut exprs: Vec<&Expr> = Vec::new();
    for projection in &sel.projections {
        if let Projection::Expr(expr, _) = projection {
            exprs.push(expr);
        }
    }
    if let Some(expr) = &sel.where_ {
        exprs.push(expr);
    }
    if let Some(expr) = &sel.having {
        exprs.push(expr);
    }
    exprs.extend(sel.group_by.iter());
    exprs.extend(sel.order_by.iter().map(|(expr, ..)| expr));
    for expr in exprs {
        if let Some(found) = expr_refs_declared(expr, declared) {
            return Some(found);
        }
    }
    None
}

/// Like [`select_refs_declared`] but also counts the FROM table
/// (for nested selects, where any declared reference is unplaced).
fn select_all_refs_declared(sel: &SelectStmt, declared: &dyn Fn(&str) -> bool) -> Option<String> {
    if declared(&sel.from.name) {
        return Some(sel.from.name.clone());
    }
    select_refs_declared(sel, declared)
}

fn expr_refs_declared(expr: &Expr, declared: &dyn Fn(&str) -> bool) -> Option<String> {
    match expr {
        Expr::Subquery(sel) => select_all_refs_declared(sel, declared),
        Expr::InSubquery { expr, select, .. } => expr_refs_declared(expr, declared)
            .or_else(|| select_all_refs_declared(select, declared)),
        Expr::Exists(sel) => select_all_refs_declared(sel, declared),
        Expr::Unary { expr, .. } => expr_refs_declared(expr, declared),
        Expr::Binary { left, right, .. } => {
            expr_refs_declared(left, declared).or_else(|| expr_refs_declared(right, declared))
        }
        Expr::IsNull { expr, .. }
        | Expr::IsDistinct { expr, .. }
        | Expr::IsBool { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Collate { expr, .. }
        | Expr::AtTimeZone { expr, .. } => expr_refs_declared(expr, declared),
        Expr::In { expr, list, .. } => expr_refs_declared(expr, declared).or_else(|| {
            list.iter()
                .find_map(|item| expr_refs_declared(item, declared))
        }),
        Expr::Like { expr, pattern, .. } => {
            expr_refs_declared(expr, declared).or_else(|| expr_refs_declared(pattern, declared))
        }
        Expr::AnyAll { expr, array, .. } => {
            expr_refs_declared(expr, declared).or_else(|| expr_refs_declared(array, declared))
        }
        Expr::Subscript { expr, index } => {
            expr_refs_declared(expr, declared).or_else(|| expr_refs_declared(index, declared))
        }
        Expr::Between { expr, lo, hi, .. } => expr_refs_declared(expr, declared)
            .or_else(|| expr_refs_declared(lo, declared))
            .or_else(|| expr_refs_declared(hi, declared)),
        Expr::Func { args, filter, .. } => args
            .iter()
            .find_map(|arg| expr_refs_declared(arg, declared))
            .or_else(|| {
                filter
                    .as_deref()
                    .and_then(|f| expr_refs_declared(f, declared))
            }),
        Expr::JsonOp { expr, path, .. } => {
            expr_refs_declared(expr, declared).or_else(|| expr_refs_declared(path, declared))
        }
        Expr::ArrayLiteral(items) => items
            .iter()
            .find_map(|item| expr_refs_declared(item, declared)),
        Expr::Case {
            operand,
            whens,
            else_,
        } => operand
            .as_deref()
            .and_then(|o| expr_refs_declared(o, declared))
            .or_else(|| {
                whens.iter().find_map(|(when, then)| {
                    expr_refs_declared(when, declared)
                        .or_else(|| expr_refs_declared(then, declared))
                })
            })
            .or_else(|| {
                else_
                    .as_deref()
                    .and_then(|e| expr_refs_declared(e, declared))
            }),
        Expr::Window { .. } => None,
        Expr::Literal(_) | Expr::Default | Expr::Param(_) | Expr::Column { .. } => None,
    }
}
