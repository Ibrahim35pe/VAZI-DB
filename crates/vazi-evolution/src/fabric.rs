//! 1. Schema Compatibility Fabric / نسيج توافق المخطط.
//!
//! - **Client Schema Identity**: a [`RegisteredClient`] is a durable
//!   registration (persisted in the evolution sidecar) pinning a named
//!   client generation to one schema revision, with the queries and/or
//!   contracts (`table.column`, `table:*`) it depends on. Sessions for
//!   it are opened through the existing Phase-6 pinning/lease runtime.
//! - **Schema Dependency Graph**: [`DependencyGraph::build`] derives
//!   client → (table, column, FieldId, CanonicalPropertyId) edges from
//!   the registered queries/contracts, resolved against the client's
//!   pinned revision snapshot. A client with no queries/contracts is
//!   conservatively dependent on every active table/column of its
//!   revision. `SELECT *` depends on every active column of the named
//!   tables. Derivation is identifier-based (outside string literals);
//!   it does not execute anything.
//! - **Compatibility Mapper**: [`CompatibilityMapper::execute`] runs a
//!   registered client's SQL pinned to its revision (existing
//!   projection converts values both ways). If that revision has since
//!   retired, the mapper translates table/column identifiers to the
//!   active revision by stable TableId/FieldId and executes against
//!   current storage, failing clearly if a depended-on field no longer
//!   exists. Identifier translation is token-based: qualified
//!   `table.column` first, then column names unique across the pinned
//!   revision; ambiguous unqualified names are left untouched and the
//!   engine's own error surfaces (documented limit).
//! - **Schema Retirement Guard**: retiring a column or revision is
//!   blocked while any registered consumer depends on it (dependents
//!   named); allowed after deregistration. Revision retirement also
//!   goes through the existing lease check in `VaziDb::retire_revision`.
//! - **Compatibility Validator**: pre-activation check of a target
//!   revision across every registered consumer: the consumer's pinned
//!   revision must still serve, or every dependency must exist in the
//!   target (by FieldId) / be covered by an active registered
//!   transform; registered SELECT queries are executed as-of the
//!   consumer's pinned revision; the existing `compat_check` report is
//!   folded in.

use crate::state::{EvolutionLockGuard, EvolutionState};
use crate::{check_id, identifier_tokens, json_escape, now_micros};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use vazi_core::{CanonicalPropertyId, ErrorCode, FieldId, Result, RevisionId, TableId, VaziError};
use vazi_schema::{RevisionStatus, SchemaRevision};
use vazi_sql::{ConnectOptions, QueryResult, Session, VaziDb};

/// Client Schema Identity: one registered client generation.
#[derive(Debug, Clone, PartialEq)]
pub struct RegisteredClient {
    /// Stable registration id, e.g. `mobile-app-v1`.
    pub id: String,
    pub name: String,
    pub version: String,
    /// Pinned schema revision.
    pub revision: u64,
    /// Registered queries the client issues (dependency source).
    pub queries: Vec<String>,
    /// Explicit contracts: `table.column` or `table:*`.
    pub contracts: Vec<String>,
    pub registered_at_micros: i64,
}

impl RegisteredClient {
    pub fn new(id: &str, name: &str, version: &str, revision: u64) -> Self {
        Self {
            id: id.to_string(),
            name: name.to_string(),
            version: version.to_string(),
            revision,
            queries: Vec::new(),
            contracts: Vec::new(),
            registered_at_micros: now_micros(),
        }
    }
    pub fn with_query(mut self, sql: &str) -> Self {
        self.queries.push(sql.to_string());
        self
    }
    pub fn with_contract(mut self, contract: &str) -> Self {
        self.contracts.push(contract.to_string());
        self
    }
}

/// One dependency edge: client → table.column (stable identities).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ClientDependency {
    pub client_id: String,
    pub table: String,
    pub table_id: u64,
    pub column: String,
    pub field_id: u64,
    pub canonical_id: u64,
}

/// Schema Dependency Graph over all registered clients.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct DependencyGraph {
    pub edges: Vec<ClientDependency>,
}

impl DependencyGraph {
    pub fn build(db: &Arc<VaziDb>, clients: &[RegisteredClient]) -> Result<Self> {
        let mut edges = BTreeSet::new();
        for client in clients {
            for dep in derive_dependencies(db, client)? {
                edges.insert(dep);
            }
        }
        Ok(Self {
            edges: edges.into_iter().collect(),
        })
    }

    pub fn dependencies_of(&self, client_id: &str) -> Vec<&ClientDependency> {
        self.edges
            .iter()
            .filter(|e| e.client_id == client_id)
            .collect()
    }

    /// Registered clients depending on `table.column` (by stable
    /// FieldId when `field_id` is given, else by name).
    pub fn dependents_of_column(
        &self,
        table: &str,
        column: &str,
        field_id: Option<u64>,
    ) -> Vec<String> {
        let mut out: Vec<String> = self
            .edges
            .iter()
            .filter(|e| match field_id {
                Some(fid) => e.field_id == fid,
                None => {
                    e.table.eq_ignore_ascii_case(table) && e.column.eq_ignore_ascii_case(column)
                }
            })
            .map(|e| e.client_id.clone())
            .collect();
        out.sort();
        out.dedup();
        out
    }

    pub fn to_json(&self) -> String {
        let items: Vec<String> = self
            .edges
            .iter()
            .map(|e| {
                format!(
                    "{{\"client\":{},\"table\":{},\"table_id\":{},\"column\":{},\"field_id\":{},\"canonical_id\":{}}}",
                    json_escape(&e.client_id),
                    json_escape(&e.table),
                    e.table_id,
                    json_escape(&e.column),
                    e.field_id,
                    e.canonical_id
                )
            })
            .collect();
        format!("{{\"edges\":[{}]}}", items.join(","))
    }

    pub fn render(&self) -> String {
        if self.edges.is_empty() {
            return "dependency graph: no registered client dependencies".to_string();
        }
        let mut lines = vec![format!(
            "dependency graph: {} edge(s) / رسم الاعتماديات: {} حافة",
            self.edges.len(),
            self.edges.len()
        )];
        for e in &self.edges {
            lines.push(format!(
                "  {} -> {}.{} (table:{}, field:{}, canonical:{})",
                e.client_id, e.table, e.column, e.table_id, e.field_id, e.canonical_id
            ));
        }
        lines.join("\n")
    }
}

fn dep(
    client_id: &str,
    table: &vazi_schema::TableSnapshot,
    field: &vazi_schema::FieldSnapshot,
) -> ClientDependency {
    ClientDependency {
        client_id: client_id.to_string(),
        table: table.name.clone(),
        table_id: table.table_id.0,
        column: field.name.clone(),
        field_id: field.field_id.0,
        canonical_id: field.canonical_id.0,
    }
}

/// Derive one client's dependencies from its queries/contracts against
/// its pinned revision snapshot.
pub fn derive_dependencies(
    db: &Arc<VaziDb>,
    client: &RegisteredClient,
) -> Result<Vec<ClientDependency>> {
    let rev = db.schema_revision(RevisionId(client.revision))?;
    let mut out = BTreeSet::new();
    if client.queries.is_empty() && client.contracts.is_empty() {
        // Conservative: no declared surface = depends on everything.
        for table in rev.tables.iter().filter(|t| !t.retired) {
            for field in table.active_fields() {
                out.insert(dep(&client.id, table, field));
            }
        }
        return Ok(out.into_iter().collect());
    }
    for contract in &client.contracts {
        let (table_name, column) = contract.split_once('.').ok_or_else(|| {
            VaziError::invalid(format!(
                "contract {contract:?} must be table.column or table:*"
            ))
        })?;
        let table = rev.table(table_name).ok_or_else(|| {
            VaziError::invalid(format!(
                "contract {contract:?}: table {table_name:?} not in revision {}",
                client.revision
            ))
        })?;
        if column == "*" {
            for field in table.active_fields() {
                out.insert(dep(&client.id, table, field));
            }
        } else {
            let field = table
                .active_fields()
                .into_iter()
                .find(|f| f.name.eq_ignore_ascii_case(column))
                .ok_or_else(|| {
                    VaziError::invalid(format!(
                        "contract {contract:?}: column {column:?} not in {}.{} revision {}",
                        table.name, column, client.revision
                    ))
                })?;
            out.insert(dep(&client.id, table, field));
        }
    }
    for sql in &client.queries {
        let tokens: Vec<String> = identifier_tokens(sql)
            .into_iter()
            .map(|(_, _, t)| t)
            .collect();
        let star = sql.contains('*');
        // Tables named in the query.
        let named_tables: Vec<&vazi_schema::TableSnapshot> = rev
            .tables
            .iter()
            .filter(|t| !t.retired && tokens.iter().any(|tok| tok.eq_ignore_ascii_case(&t.name)))
            .collect();
        for table in &named_tables {
            if star {
                for field in table.active_fields() {
                    out.insert(dep(&client.id, table, field));
                }
                continue;
            }
            for field in table.active_fields() {
                if tokens
                    .iter()
                    .any(|tok| tok.eq_ignore_ascii_case(&field.name))
                {
                    out.insert(dep(&client.id, table, field));
                }
            }
        }
        // Qualified table.column where the table token matched above is
        // already covered; a query naming no known table contributes no
        // edges (the validator executes it and reports the real error).
    }
    Ok(out.into_iter().collect())
}

/// The Fabric facade over one database directory.
pub struct SchemaCompatibilityFabric {
    db: Arc<VaziDb>,
}

impl SchemaCompatibilityFabric {
    pub fn new(db: Arc<VaziDb>) -> Self {
        Self { db }
    }
    pub fn db(&self) -> &Arc<VaziDb> {
        &self.db
    }
    fn dir(&self) -> &Path {
        self.db.dir()
    }

    /// Register (or replace) a client generation. Serialized by the
    /// evolution lock. The pinned revision must exist; dependency
    /// derivation must succeed (bad contracts are rejected here, not
    /// discovered later).
    pub fn register_client(&self, client: RegisteredClient) -> Result<RegisteredClient> {
        check_id("client", &client.id)?;
        if client.name.trim().is_empty() || client.version.trim().is_empty() {
            return Err(VaziError::invalid("client name and version are required"));
        }
        self.db.schema_revision(RevisionId(client.revision))?;
        derive_dependencies(&self.db, &client)?;
        let _lock = EvolutionLockGuard::try_acquire(self.dir(), "fabric-register")?;
        let mut state = EvolutionState::load(self.dir())?;
        state.clients.retain(|c| c.id != client.id);
        state.clients.push(client.clone());
        state.record_op(
            "fabric.register",
            &format!("{} pinned to revision {}", client.id, client.revision),
            "completed",
            &client.name,
            &format!("version {}", client.version),
        );
        state.save(self.dir())?;
        self.db.audit(
            "evolution",
            &client.name,
            "fabric_register_client",
            "success",
            &format!("client={} revision={}", client.id, client.revision),
        );
        Ok(client)
    }

    pub fn deregister_client(&self, client_id: &str) -> Result<bool> {
        let _lock = EvolutionLockGuard::try_acquire(self.dir(), "fabric-deregister")?;
        let mut state = EvolutionState::load(self.dir())?;
        let before = state.clients.len();
        state.clients.retain(|c| c.id != client_id);
        let removed = state.clients.len() != before;
        if removed {
            state.record_op("fabric.deregister", client_id, "completed", "fabric", "");
            state.save(self.dir())?;
        }
        Ok(removed)
    }

    pub fn clients(&self) -> Result<Vec<RegisteredClient>> {
        Ok(EvolutionState::load(self.dir())?.clients)
    }

    pub fn client(&self, client_id: &str) -> Result<RegisteredClient> {
        self.clients()?
            .into_iter()
            .find(|c| c.id == client_id)
            .ok_or_else(|| VaziError::not_found(format!("no registered client {client_id:?}")))
    }

    pub fn dependency_graph(&self) -> Result<DependencyGraph> {
        DependencyGraph::build(&self.db, &self.clients()?)
    }

    /// Open a Phase-6 pinned session for a registered client (lease,
    /// projection — the existing runtime).
    pub fn open_session(&self, client_id: &str) -> Result<Session> {
        let client = self.client(client_id)?;
        self.db.connect(
            ConnectOptions::new(&client.name, &client.version)
                .database(self.db.database_name())
                .revision(RevisionId(client.revision)),
        )
    }

    pub fn retirement_guard(&self) -> RetirementGuard {
        RetirementGuard {
            db: self.db.clone(),
        }
    }

    pub fn validator(&self) -> CompatibilityValidator {
        CompatibilityValidator {
            db: self.db.clone(),
        }
    }

    pub fn mapper(&self) -> CompatibilityMapper {
        CompatibilityMapper {
            db: self.db.clone(),
        }
    }
}

/// Outcome of a retirement check.
#[derive(Debug, Clone, PartialEq)]
pub struct RetirementVerdict {
    pub allowed: bool,
    pub subject: String,
    pub dependents: Vec<String>,
    pub reason_en: String,
    pub reason_ar: String,
}

impl RetirementVerdict {
    pub fn render(&self) -> String {
        format!(
            "{}: {}\n{}: {}",
            if self.allowed { "ALLOWED" } else { "BLOCKED" },
            self.reason_en,
            if self.allowed {
                "مسموح"
            } else {
                "ممنوع"
            },
            self.reason_ar
        )
    }
    fn blocked(subject: String, dependents: Vec<String>) -> Self {
        Self {
            allowed: false,
            reason_en: format!(
                "cannot retire {subject}: registered consumer(s) {} depend on it; \
                 deregister or migrate them first",
                dependents.join(", ")
            ),
            reason_ar: format!(
                "لا يمكن تقاعد {subject}: مستهلكون مسجَّلون يعتمدون عليه ({}); \
                 ألغِ تسجيلهم أو رحّلهم أولًا",
                dependents.join("، ")
            ),
            subject,
            dependents,
        }
    }
    fn allowed(subject: String) -> Self {
        Self {
            allowed: true,
            reason_en: format!("{subject} has no registered dependents; retirement allowed"),
            reason_ar: format!("{subject} بلا مستهلكين مسجَّلين؛ التقاعد مسموح"),
            subject,
            dependents: Vec::new(),
        }
    }
}

/// Schema Retirement Guard.
pub struct RetirementGuard {
    db: Arc<VaziDb>,
}

impl RetirementGuard {
    pub fn new(db: Arc<VaziDb>) -> Self {
        Self { db }
    }

    pub fn check_retire_column(&self, table: &str, column: &str) -> Result<RetirementVerdict> {
        let catalog = self.db.catalog_snapshot();
        let field_id = catalog
            .table(table)
            .and_then(|t| t.column(column))
            .map(|c| c.field_id.0);
        let fabric = SchemaCompatibilityFabric::new(self.db.clone());
        let graph = fabric.dependency_graph()?;
        let dependents = graph.dependents_of_column(table, column, field_id);
        let subject = format!("column {table}.{column}");
        Ok(if dependents.is_empty() {
            RetirementVerdict::allowed(subject)
        } else {
            RetirementVerdict::blocked(subject, dependents)
        })
    }

    pub fn check_retire_revision(&self, revision: u64) -> Result<RetirementVerdict> {
        let fabric = SchemaCompatibilityFabric::new(self.db.clone());
        let dependents: Vec<String> = fabric
            .clients()?
            .into_iter()
            .filter(|c| c.revision == revision)
            .map(|c| c.id)
            .collect();
        let subject = format!("revision {revision}");
        Ok(if dependents.is_empty() {
            RetirementVerdict::allowed(subject)
        } else {
            RetirementVerdict::blocked(subject, dependents)
        })
    }

    /// Drop a column only if no registered consumer depends on it.
    /// Serialized by the evolution lock; fail-closed.
    pub fn retire_column(&self, table: &str, column: &str) -> Result<RetirementVerdict> {
        let _lock = EvolutionLockGuard::try_acquire(self.db.dir(), "fabric-retire-column")?;
        let verdict = self.check_retire_column(table, column)?;
        if !verdict.allowed {
            return Err(VaziError::new(
                ErrorCode::CompatibilityViolation,
                verdict.reason_en.clone(),
            ));
        }
        let mut session = self.db.session();
        let result = session.execute(&format!("ALTER TABLE {table} DROP COLUMN {column}"), &[]);
        session.disconnect();
        result?;
        let mut state = EvolutionState::load(self.db.dir())?;
        state.record_op(
            "fabric.retire_column",
            &format!("{table}.{column}"),
            "completed",
            "fabric",
            "",
        );
        state.save(self.db.dir())?;
        Ok(verdict)
    }

    /// Retire a revision only if no registered consumer is pinned to
    /// it; the existing lease check inside `retire_revision` still
    /// applies on top.
    pub fn retire_revision(&self, revision: u64) -> Result<RetirementVerdict> {
        let _lock = EvolutionLockGuard::try_acquire(self.db.dir(), "fabric-retire-revision")?;
        let verdict = self.check_retire_revision(revision)?;
        if !verdict.allowed {
            return Err(VaziError::new(
                ErrorCode::CompatibilityViolation,
                verdict.reason_en.clone(),
            ));
        }
        self.db.retire_revision(RevisionId(revision))?;
        let mut state = EvolutionState::load(self.db.dir())?;
        state.record_op(
            "fabric.retire_revision",
            &format!("revision {revision}"),
            "completed",
            "fabric",
            "",
        );
        state.save(self.db.dir())?;
        Ok(verdict)
    }
}

/// Per-consumer pre-activation validation outcome.
#[derive(Debug, Clone, PartialEq)]
pub struct ConsumerValidation {
    pub client_id: String,
    pub revision: u64,
    pub ok: bool,
    pub findings: Vec<String>,
}

/// Compatibility Validator report for one target revision.
#[derive(Debug, Clone, PartialEq)]
pub struct ValidationReport {
    pub target_revision: u64,
    pub ok: bool,
    pub consumers: Vec<ConsumerValidation>,
    pub compat_verdict: String,
    pub compat_findings: Vec<String>,
}

impl ValidationReport {
    pub fn render(&self) -> String {
        let mut lines = vec![format!(
            "compatibility validation for revision {}: {} (existing compat_check verdict: {})",
            self.target_revision,
            if self.ok { "OK" } else { "FAILED" },
            self.compat_verdict
        )];
        lines.push(format!(
            "التحقق من التوافق للنسخة {}: {}",
            self.target_revision,
            if self.ok { "ناجح" } else { "فاشل" }
        ));
        for c in &self.consumers {
            lines.push(format!(
                "  consumer {} (revision {}): {}",
                c.client_id,
                c.revision,
                if c.ok { "ok" } else { "BROKEN" }
            ));
            for f in &c.findings {
                lines.push(format!("    - {f}"));
            }
        }
        for f in &self.compat_findings {
            lines.push(format!("  compat: {f}"));
        }
        lines.join("\n")
    }
    pub fn to_json(&self) -> String {
        let consumers: Vec<String> = self
            .consumers
            .iter()
            .map(|c| {
                format!(
                    "{{\"client\":{},\"revision\":{},\"ok\":{},\"findings\":[{}]}}",
                    json_escape(&c.client_id),
                    c.revision,
                    c.ok,
                    c.findings
                        .iter()
                        .map(|f| json_escape(f))
                        .collect::<Vec<_>>()
                        .join(",")
                )
            })
            .collect();
        format!(
            "{{\"target_revision\":{},\"ok\":{},\"compat_verdict\":{},\"consumers\":[{}]}}",
            self.target_revision,
            self.ok,
            json_escape(&self.compat_verdict),
            consumers.join(",")
        )
    }
}

/// Compatibility Validator (pre-activation, all registered consumers).
pub struct CompatibilityValidator {
    db: Arc<VaziDb>,
}

impl CompatibilityValidator {
    pub fn new(db: Arc<VaziDb>) -> Self {
        Self { db }
    }

    /// Validate activating `target` while the given revisions would be
    /// retired as part of activation (`retiring`, may be empty). A
    /// consumer passes if its pinned revision keeps serving, or every
    /// dependency survives in `target` by FieldId / active transform
    /// (so the mapper can translate its requests). Registered SELECT
    /// queries must also execute as-of the pinned revision.
    pub fn validate_activation(&self, target: u64, retiring: &[u64]) -> Result<ValidationReport> {
        let target_rev = self.db.schema_revision(RevisionId(target))?;
        let fabric = SchemaCompatibilityFabric::new(self.db.clone());
        let clients = fabric.clients()?;
        let transforms = self.db.transforms();
        let mut consumers = Vec::new();
        let mut all_ok = true;
        for client in &clients {
            let mut findings = Vec::new();
            let pinned = self.db.schema_revision(RevisionId(client.revision));
            let pinned_serves = match &pinned {
                Ok(rev) => {
                    matches!(rev.status, RevisionStatus::Active | RevisionStatus::Serving)
                        && !retiring.contains(&client.revision)
                }
                Err(e) => {
                    findings.push(format!("pinned revision unreadable: {}", e.message));
                    false
                }
            };
            if !pinned_serves {
                // The consumer must be translatable onto the target.
                match derive_dependencies(&self.db, client) {
                    Ok(deps) => {
                        for d in deps {
                            let in_target = target_rev
                                .field(FieldId(d.field_id))
                                .map(|(t, f)| !t.retired && !f.dropped)
                                .unwrap_or(false);
                            let transform_covers = transforms.iter().any(|t| {
                                t.active && t.canonical_id == CanonicalPropertyId(d.canonical_id)
                            });
                            if !in_target && !transform_covers {
                                findings.push(format!(
                                    "dependency {}.{} (field:{}) does not exist in target revision {} and no active transform covers it; pinned revision {} will not serve",
                                    d.table, d.column, d.field_id, target, client.revision
                                ));
                            }
                        }
                    }
                    Err(e) => findings.push(format!("dependency derivation failed: {}", e.message)),
                }
            }
            // Registered SELECTs must run as-of the pinned revision.
            for sql in &client.queries {
                let trimmed = sql.trim().trim_end_matches(';');
                if trimmed.to_ascii_lowercase().starts_with("select") {
                    if let Err(e) =
                        self.db
                            .query_as_of_revision(trimmed, &[], RevisionId(client.revision))
                    {
                        findings.push(format!(
                            "registered query fails as-of revision {}: {} ({})",
                            client.revision, trimmed, e.message
                        ));
                    }
                }
            }
            let ok = findings.is_empty();
            all_ok &= ok;
            consumers.push(ConsumerValidation {
                client_id: client.id.clone(),
                revision: client.revision,
                ok,
                findings,
            });
        }
        // Fold in the existing compatibility report.
        let (compat_verdict, compat_findings) = match self.db.compat_check(RevisionId(target)) {
            Ok(report) => (
                report.verdict.as_str().to_string(),
                report
                    .findings
                    .iter()
                    .map(|f| format!("[{}] {}", f.severity.as_str(), f.en))
                    .collect(),
            ),
            Err(e) => ("unknown".to_string(), vec![e.message]),
        };
        Ok(ValidationReport {
            target_revision: target,
            ok: all_ok,
            consumers,
            compat_verdict,
            compat_findings,
        })
    }
}

/// Result of a mapped execution, with how it was served.
#[derive(Debug, Clone)]
pub struct MappedExecution {
    pub result: QueryResult,
    /// `pinned` (existing projection) or `translated` (identifiers
    /// rewritten to the active revision by stable identity).
    pub mode: String,
    pub executed_sql: String,
    pub from_revision: u64,
    pub to_revision: Option<u64>,
}

/// Compatibility Mapper.
pub struct CompatibilityMapper {
    db: Arc<VaziDb>,
}

impl CompatibilityMapper {
    pub fn new(db: Arc<VaziDb>) -> Self {
        Self { db }
    }

    /// Map one `table.column` name between revisions by stable
    /// identity. `None` if the field/table no longer exists (or is
    /// dropped/retired) in the target revision.
    pub fn map_field(
        &self,
        from_revision: u64,
        to_revision: u64,
        table: &str,
        column: &str,
    ) -> Result<Option<(String, String, u64)>> {
        let from = self.db.schema_revision(RevisionId(from_revision))?;
        let to = self.db.schema_revision(RevisionId(to_revision))?;
        let Some(from_table) = from.table(table) else {
            return Ok(None);
        };
        let Some(field) = from_table
            .active_fields()
            .into_iter()
            .find(|f| f.name.eq_ignore_ascii_case(column))
        else {
            return Ok(None);
        };
        Ok(match to.field(field.field_id) {
            Some((t, f)) if !t.retired && !f.dropped => {
                Some((t.name.clone(), f.name.clone(), f.field_id.0))
            }
            _ => None,
        })
    }

    /// Translate identifiers in `sql` from `from` revision names to
    /// `to` revision names by TableId/FieldId. Errors naming every
    /// depended-on field that no longer exists in `to`.
    pub fn translate_sql(
        &self,
        sql: &str,
        from: &SchemaRevision,
        to: &SchemaRevision,
    ) -> Result<String> {
        // table name (lower) -> new table name; column name (lower) ->
        // new column name when unique across the from-revision.
        let mut table_map: Vec<(String, String)> = Vec::new();
        let mut column_candidates: Vec<(String, Vec<String>)> = Vec::new();
        let mut missing: Vec<String> = Vec::new();
        for table in from.tables.iter().filter(|t| !t.retired) {
            match to.table_by_id(table.table_id) {
                Some(new_table) if !new_table.retired => {
                    table_map.push((table.name.to_ascii_lowercase(), new_table.name.clone()));
                }
                _ => missing.push(format!("table {}", table.name)),
            }
            for field in table.active_fields() {
                let entry = column_candidates
                    .iter_mut()
                    .find(|(name, _)| *name == field.name.to_ascii_lowercase());
                let mapped = match to.field(field.field_id) {
                    Some((t, f)) if !t.retired && !f.dropped => Some(f.name.clone()),
                    _ => None,
                };
                match entry {
                    Some((_, names)) => {
                        if let Some(name) = mapped {
                            if !names.contains(&name) {
                                names.push(name);
                            }
                        }
                    }
                    None => column_candidates.push((
                        field.name.to_ascii_lowercase(),
                        mapped.into_iter().collect(),
                    )),
                }
            }
        }
        let tokens = identifier_tokens(sql);
        // Only fail for fields the SQL actually references.
        let referenced: BTreeSet<String> = tokens
            .iter()
            .map(|(_, _, t)| t.to_ascii_lowercase())
            .collect();
        for table in from.tables.iter().filter(|t| !t.retired) {
            if referenced.contains(&table.name.to_ascii_lowercase())
                && !table_map
                    .iter()
                    .any(|(old, _)| *old == table.name.to_ascii_lowercase())
            {
                return Err(VaziError::new(
                    ErrorCode::CompatibilityViolation,
                    format!(
                        "cannot translate request: table {} (table:{}) no longer exists in revision {}",
                        table.name, table.table_id.0, to.id.0
                    ),
                ));
            }
            for field in table.active_fields() {
                if referenced.contains(&field.name.to_ascii_lowercase()) {
                    let exists = to
                        .field(field.field_id)
                        .map(|(t, f)| !t.retired && !f.dropped)
                        .unwrap_or(false);
                    if !exists {
                        return Err(VaziError::new(
                            ErrorCode::CompatibilityViolation,
                            format!(
                                "cannot translate request: {}.{} (field:{}) no longer exists in revision {}; a registered consumer still depends on it",
                                table.name, field.name, field.field_id.0, to.id.0
                            ),
                        ));
                    }
                }
            }
        }
        let _ = missing;
        let mut out = String::with_capacity(sql.len());
        let mut cursor = 0;
        for (start, end, token) in tokens {
            out.push_str(&sql[cursor..start]);
            let lower = token.to_ascii_lowercase();
            let replacement = table_map
                .iter()
                .find(|(old, _)| *old == lower)
                .map(|(_, new)| new.clone())
                .or_else(|| {
                    column_candidates
                        .iter()
                        .find(|(old, names)| *old == lower && names.len() == 1)
                        .map(|(_, names)| names[0].clone())
                })
                .unwrap_or(token);
            out.push_str(&replacement);
            cursor = end;
        }
        out.push_str(&sql[cursor..]);
        Ok(out)
    }

    /// Execute SQL for a registered client: pinned session first
    /// (existing projection); if its revision retired, translate to
    /// the active revision and execute against current storage.
    pub fn execute(&self, client_id: &str, sql: &str) -> Result<MappedExecution> {
        let fabric = SchemaCompatibilityFabric::new(self.db.clone());
        let client = fabric.client(client_id)?;
        match fabric.open_session(client_id) {
            Ok(mut session) => {
                let result = session.execute(sql, &[]);
                session.disconnect();
                Ok(MappedExecution {
                    result: result?,
                    mode: "pinned".to_string(),
                    executed_sql: sql.to_string(),
                    from_revision: client.revision,
                    to_revision: Some(client.revision),
                })
            }
            Err(e) if e.code == ErrorCode::RevisionRetired => {
                let from = self.db.schema_revision(RevisionId(client.revision))?;
                let active = self.db.active_schema_revision().ok_or_else(|| {
                    VaziError::new(ErrorCode::RevisionNotFound, "no active schema revision")
                })?;
                let translated = self.translate_sql(sql, &from, &active)?;
                let mut session = self.db.session();
                let result = session.execute(&translated, &[]);
                session.disconnect();
                Ok(MappedExecution {
                    result: result?,
                    mode: "translated".to_string(),
                    executed_sql: translated,
                    from_revision: client.revision,
                    to_revision: Some(active.id.0),
                })
            }
            Err(e) => Err(e),
        }
    }

    /// TableId/FieldId helpers re-exported for callers building maps.
    pub fn identities(
        rev: &SchemaRevision,
        table: &str,
        column: &str,
    ) -> Option<(TableId, FieldId, CanonicalPropertyId)> {
        let t = rev.table(table)?;
        let f = t
            .active_fields()
            .into_iter()
            .find(|f| f.name.eq_ignore_ascii_case(column))?;
        Some((t.table_id, f.field_id, f.canonical_id))
    }
}
