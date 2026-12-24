//! 2. Verified Evolution Gate / بوابة التطوّر المُتحقَّق منها.
//!
//! A dangerous structural change (a migration manifest, or raw DDL
//! statements) is proven first on an isolated copy-on-write branch
//! forked from the real database ([`VaziDb::fork_branch`]):
//!
//! 1. recorded workload queries run on the source (before) — plain
//!    queries at the active revision, registered-client queries pinned
//!    to their client's revision;
//! 2. the change is applied on the branch only (manifest lifecycle
//!    create→validate→stage→activate, or the DDL statements);
//! 3. the same workload replays on the branch (pinned if the revision
//!    still serves there, otherwise translated by the Compatibility
//!    Mapper to the branch's active revision) and before/after results
//!    are compared exactly (rows + shape; a pure column-label rename
//!    via translation is noted, not counted as changed);
//! 4. integrity is checked on the branch: FK violations, NOT NULL
//!    violations, PK/unique duplicates, CHECK violations (a CHECK that
//!    cannot be re-evaluated as a predicate is reported unverifiable,
//!    never silently passed);
//! 5. the Compatibility Validator runs on the branch across all
//!    registered consumers;
//! 6. performance/resource impact is measured (workload wall time
//!    before/after, best of 3 rounds; directory bytes; row counts).
//!
//! The evidence report (JSON + human, Arabic + English summary) is
//! written under `vazi-evolution-evidence/` and summarized in the
//! evolution state. **Fail-closed**: [`VerifiedEvolutionGate::apply`]
//! refuses unless a passing evidence exists, an approval was recorded
//! for that exact evidence, the change hash (change + workload +
//! thresholds) matches, and the baseline revision is still the active
//! head. Approvals are single-use. Replay is read-only (SELECT only,
//! like the existing workload replay); non-SELECT workload entries are
//! skipped and counted, never executed.
//!
//! Honest limits: the branch is a point-in-time fork, so concurrent
//! writes after the fork are not part of the proof (the baseline-
//! revision check catches schema drift, not data drift); perf ratios
//! are only enforced when the baseline workload takes ≥1ms total
//! (below that, timing noise dominates and the report says so);
//! applying a multi-statement DDL change is sequential, not atomic
//! across statements (each statement is its own DDL revision, as in
//! the engine today).

use crate::fabric::{CompatibilityMapper, CompatibilityValidator, SchemaCompatibilityFabric};
use crate::state::{EvidenceSummary, EvolutionLockGuard, EvolutionState, EVIDENCE_DIR};
use crate::{check_id, fnv1a_hex, json_escape, json_f64, now_micros};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;
use vazi_core::{ErrorCode, Result, RevisionId, VaziError};
use vazi_sql::{discard_branch, format_value, ConnectOptions, VaziDb};
use vazi_types::Value;

/// The structural change to prove.
#[derive(Debug, Clone, PartialEq)]
pub enum GateChange {
    /// Declarative migration manifest (YAML-subset or JSON text).
    MigrationManifest(String),
    /// Raw DDL statements, applied in order.
    Sql(Vec<String>),
}

impl GateChange {
    pub fn canonical_text(&self) -> String {
        match self {
            GateChange::MigrationManifest(text) => format!("manifest\n{text}"),
            GateChange::Sql(stmts) => format!("sql\n{}", stmts.join("\n;\n")),
        }
    }
    pub fn kind(&self) -> &'static str {
        match self {
            GateChange::MigrationManifest(_) => "migration-manifest",
            GateChange::Sql(_) => "ddl-sql",
        }
    }
}

/// One recorded workload query to replay. `revision: None` = active
/// head; `Some(r)` = pinned to revision `r` (registered client).
#[derive(Debug, Clone, PartialEq)]
pub struct WorkloadQuery {
    pub sql: String,
    pub revision: Option<u64>,
    pub client_id: Option<String>,
}

impl WorkloadQuery {
    pub fn active(sql: &str) -> Self {
        Self {
            sql: sql.to_string(),
            revision: None,
            client_id: None,
        }
    }
    pub fn pinned(sql: &str, revision: u64, client_id: Option<&str>) -> Self {
        Self {
            sql: sql.to_string(),
            revision: Some(revision),
            client_id: client_id.map(|s| s.to_string()),
        }
    }
}

/// Configurable safety thresholds. Defaults are fail-closed strict.
#[derive(Debug, Clone, PartialEq)]
pub struct GateThresholds {
    pub max_broken_queries: usize,
    pub max_changed_queries: usize,
    /// New integrity violations (after − before) allowed.
    pub max_new_integrity_violations: usize,
    /// After/before workload wall-time ratio ceiling (enforced only
    /// when the baseline round takes ≥1ms; see module docs).
    pub max_perf_regression_ratio: f64,
    /// Branch/source directory-bytes ratio ceiling.
    pub max_size_growth_ratio: f64,
    pub require_validator_ok: bool,
}

impl Default for GateThresholds {
    fn default() -> Self {
        Self {
            max_broken_queries: 0,
            max_changed_queries: 0,
            max_new_integrity_violations: 0,
            max_perf_regression_ratio: 3.0,
            max_size_growth_ratio: 4.0,
            require_validator_ok: true,
        }
    }
}

impl GateThresholds {
    fn canonical_text(&self) -> String {
        format!(
            "broken={} changed={} integrity={} perf={} size={} validator={}",
            self.max_broken_queries,
            self.max_changed_queries,
            self.max_new_integrity_violations,
            self.max_perf_regression_ratio,
            self.max_size_growth_ratio,
            self.require_validator_ok
        )
    }
}

/// One gate evaluation request.
#[derive(Debug, Clone)]
pub struct GateRequest {
    pub id: String,
    pub description: String,
    pub change: GateChange,
    /// Recorded workload. Empty = use every registered client's
    /// queries (pinned) — the recorded real queries of the fabric.
    pub workload: Vec<WorkloadQuery>,
    pub thresholds: GateThresholds,
    pub actor: String,
}

impl GateRequest {
    pub fn new(id: &str, description: &str, change: GateChange) -> Self {
        Self {
            id: id.to_string(),
            description: description.to_string(),
            change,
            workload: Vec::new(),
            thresholds: GateThresholds::default(),
            actor: "gate".to_string(),
        }
    }
    /// Hash binding approval to change + workload + thresholds.
    pub fn change_hash(&self, workload: &[WorkloadQuery]) -> String {
        let mut text = self.change.canonical_text();
        text.push_str("\n--workload--\n");
        for q in workload {
            text.push_str(&format!(
                "{}|{}|{}\n",
                q.revision.map(|r| r.to_string()).unwrap_or_default(),
                q.client_id.as_deref().unwrap_or(""),
                q.sql
            ));
        }
        text.push_str("--thresholds--\n");
        text.push_str(&self.thresholds.canonical_text());
        fnv1a_hex(text.as_bytes())
    }
}

/// Per-query before/after evidence.
#[derive(Debug, Clone, PartialEq)]
pub struct QueryEvidence {
    pub sql: String,
    pub revision: Option<u64>,
    pub client_id: Option<String>,
    /// unchanged | changed | broken | baseline_error | skipped
    pub outcome: String,
    pub detail: String,
    pub rows_before: Option<usize>,
    pub rows_after: Option<usize>,
    pub micros_before: u64,
    pub micros_after: u64,
}

/// Integrity check totals for one database snapshot.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct IntegrityReport {
    pub tables: usize,
    pub rows: u64,
    pub fk_violations: usize,
    pub not_null_violations: usize,
    pub unique_duplicates: usize,
    pub check_violations: usize,
    pub checks_unverifiable: Vec<String>,
    pub details: Vec<String>,
}

impl IntegrityReport {
    pub fn total_violations(&self) -> usize {
        self.fk_violations
            + self.not_null_violations
            + self.unique_duplicates
            + self.check_violations
    }
}

/// The full evidence report for one gate evaluation.
#[derive(Debug, Clone, PartialEq)]
pub struct EvidenceReport {
    pub id: String,
    pub description: String,
    pub change_kind: String,
    pub change_hash: String,
    pub baseline_revision: Option<u64>,
    pub branch_revision: Option<u64>,
    pub passed: bool,
    pub reasons_en: Vec<String>,
    pub reasons_ar: Vec<String>,
    pub apply_error: Option<String>,
    pub queries: Vec<QueryEvidence>,
    pub integrity_before: IntegrityReport,
    pub integrity_after: IntegrityReport,
    pub validator_ok: bool,
    pub validator_detail: String,
    pub workload_micros_before: u64,
    pub workload_micros_after: u64,
    pub perf_ratio: Option<f64>,
    pub perf_enforced: bool,
    pub source_bytes: u64,
    pub branch_bytes: u64,
    pub created_at_micros: i64,
    pub json_path: String,
    pub text_path: String,
}

impl EvidenceReport {
    pub fn broken(&self) -> usize {
        self.queries
            .iter()
            .filter(|q| q.outcome == "broken")
            .count()
    }
    pub fn changed(&self) -> usize {
        self.queries
            .iter()
            .filter(|q| q.outcome == "changed")
            .count()
    }
    pub fn summary_en(&self) -> String {
        format!(
            "gate {}: {} — {} quer(ies), {} broken, {} changed; integrity violations {} -> {}; validator {}; perf ratio {}",
            self.id,
            if self.passed { "PASSED" } else { "BLOCKED" },
            self.queries.len(),
            self.broken(),
            self.changed(),
            self.integrity_before.total_violations(),
            self.integrity_after.total_violations(),
            if self.validator_ok { "ok" } else { "FAILED" },
            self.perf_ratio
                .map(|r| format!("{r:.2}x"))
                .unwrap_or_else(|| "n/a".into())
        )
    }
    pub fn summary_ar(&self) -> String {
        format!(
            "البوابة {}: {} — {} استعلام، {} منكسر، {} متغير؛ مخالفات السلامة {} -> {}؛ المُتحقِّق {}",
            self.id,
            if self.passed {
                "ناجحة"
            } else {
                "ممنوعة"
            },
            self.queries.len(),
            self.broken(),
            self.changed(),
            self.integrity_before.total_violations(),
            self.integrity_after.total_violations(),
            if self.validator_ok {
                "ناجح"
            } else {
                "فاشل"
            }
        )
    }
    pub fn render(&self) -> String {
        let mut lines = vec![
            format!("Verified Evolution Gate evidence: {}", self.id),
            format!("description: {}", self.description),
            format!(
                "change: {} hash={} baseline_revision={} branch_revision={}",
                self.change_kind,
                self.change_hash,
                self.baseline_revision
                    .map(|r| r.to_string())
                    .unwrap_or_else(|| "-".into()),
                self.branch_revision
                    .map(|r| r.to_string())
                    .unwrap_or_else(|| "-".into())
            ),
            self.summary_en(),
            self.summary_ar(),
        ];
        if let Some(err) = &self.apply_error {
            lines.push(format!("apply on branch failed: {err}"));
        }
        for r in &self.reasons_en {
            lines.push(format!("reason: {r}"));
        }
        for r in &self.reasons_ar {
            lines.push(format!("السبب: {r}"));
        }
        for q in &self.queries {
            lines.push(format!(
                "[{}] rev={} client={} rows {:?}->{:?} {}us->{}us {} {}",
                q.outcome,
                q.revision
                    .map(|r| r.to_string())
                    .unwrap_or_else(|| "active".into()),
                q.client_id.as_deref().unwrap_or("-"),
                q.rows_before,
                q.rows_after,
                q.micros_before,
                q.micros_after,
                q.sql.trim(),
                if q.detail.is_empty() {
                    String::new()
                } else {
                    format!("({})", q.detail)
                }
            ));
        }
        lines.push(format!(
            "integrity before: fk={} notnull={} unique_dup={} check={} unverifiable={:?}",
            self.integrity_before.fk_violations,
            self.integrity_before.not_null_violations,
            self.integrity_before.unique_duplicates,
            self.integrity_before.check_violations,
            self.integrity_before.checks_unverifiable
        ));
        lines.push(format!(
            "integrity after: fk={} notnull={} unique_dup={} check={} unverifiable={:?}",
            self.integrity_after.fk_violations,
            self.integrity_after.not_null_violations,
            self.integrity_after.unique_duplicates,
            self.integrity_after.check_violations,
            self.integrity_after.checks_unverifiable
        ));
        for d in &self.integrity_after.details {
            lines.push(format!("integrity: {d}"));
        }
        lines.push(format!("validator: {}", self.validator_detail));
        lines.push(format!(
            "workload time: {}us -> {}us (ratio {}, enforced: {}); bytes {} -> {}",
            self.workload_micros_before,
            self.workload_micros_after,
            self.perf_ratio
                .map(|r| format!("{r:.2}x"))
                .unwrap_or_else(|| "n/a".into()),
            self.perf_enforced,
            self.source_bytes,
            self.branch_bytes
        ));
        lines.join("\n")
    }
    pub fn to_json(&self) -> String {
        let queries: Vec<String> = self
            .queries
            .iter()
            .map(|q| {
                format!(
                    "{{\"sql\":{},\"revision\":{},\"client\":{},\"outcome\":{},\"detail\":{},\"rows_before\":{},\"rows_after\":{},\"micros_before\":{},\"micros_after\":{}}}",
                    json_escape(&q.sql),
                    q.revision.map(|r| r.to_string()).unwrap_or_else(|| "null".into()),
                    q.client_id.as_deref().map(json_escape).unwrap_or_else(|| "null".into()),
                    json_escape(&q.outcome),
                    json_escape(&q.detail),
                    q.rows_before.map(|r| r.to_string()).unwrap_or_else(|| "null".into()),
                    q.rows_after.map(|r| r.to_string()).unwrap_or_else(|| "null".into()),
                    q.micros_before,
                    q.micros_after
                )
            })
            .collect();
        let integrity = |i: &IntegrityReport| {
            format!(
                "{{\"tables\":{},\"rows\":{},\"fk_violations\":{},\"not_null_violations\":{},\"unique_duplicates\":{},\"check_violations\":{},\"checks_unverifiable\":[{}]}}",
                i.tables,
                i.rows,
                i.fk_violations,
                i.not_null_violations,
                i.unique_duplicates,
                i.check_violations,
                i.checks_unverifiable
                    .iter()
                    .map(|c| json_escape(c))
                    .collect::<Vec<_>>()
                    .join(",")
            )
        };
        format!(
            "{{\"id\":{},\"description\":{},\"change_kind\":{},\"change_hash\":{},\"baseline_revision\":{},\"branch_revision\":{},\"passed\":{},\"summary_en\":{},\"summary_ar\":{},\"reasons_en\":[{}],\"reasons_ar\":[{}],\"apply_error\":{},\"queries\":[{}],\"integrity_before\":{},\"integrity_after\":{},\"validator_ok\":{},\"validator_detail\":{},\"workload_micros_before\":{},\"workload_micros_after\":{},\"perf_ratio\":{},\"perf_enforced\":{},\"source_bytes\":{},\"branch_bytes\":{},\"created_at_micros\":{}}}",
            json_escape(&self.id),
            json_escape(&self.description),
            json_escape(&self.change_kind),
            json_escape(&self.change_hash),
            self.baseline_revision.map(|r| r.to_string()).unwrap_or_else(|| "null".into()),
            self.branch_revision.map(|r| r.to_string()).unwrap_or_else(|| "null".into()),
            self.passed,
            json_escape(&self.summary_en()),
            json_escape(&self.summary_ar()),
            self.reasons_en.iter().map(|r| json_escape(r)).collect::<Vec<_>>().join(","),
            self.reasons_ar.iter().map(|r| json_escape(r)).collect::<Vec<_>>().join(","),
            self.apply_error.as_deref().map(json_escape).unwrap_or_else(|| "null".into()),
            queries.join(","),
            integrity(&self.integrity_before),
            integrity(&self.integrity_after),
            self.validator_ok,
            json_escape(&self.validator_detail),
            self.workload_micros_before,
            self.workload_micros_after,
            self.perf_ratio.map(json_f64).unwrap_or_else(|| "null".into()),
            self.perf_enforced,
            self.source_bytes,
            self.branch_bytes,
            self.created_at_micros
        )
    }
}

fn dir_bytes(dir: &Path) -> u64 {
    let mut total = 0;
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                total += dir_bytes(&path);
            } else if let Ok(meta) = entry.metadata() {
                total += meta.len();
            }
        }
    }
    total
}

fn is_select(sql: &str) -> bool {
    vazi_sql::parse_all(sql.trim().trim_end_matches(';'))
        .map(|s| s.len() == 1 && matches!(s[0], vazi_sql::Statement::Select(_)))
        .unwrap_or(false)
}

#[derive(Clone)]
struct QueryRun {
    columns: Vec<String>,
    rows: Vec<Vec<Value>>,
    micros: u64,
    mode: String,
}

/// Run one workload query on `db`: pinned session when a revision is
/// given (mapper translation if that revision retired there), else
/// the active head.
fn run_query(db: &Arc<VaziDb>, q: &WorkloadQuery) -> std::result::Result<QueryRun, String> {
    let started = Instant::now();
    let (result, mode) = match q.revision {
        Some(revision) => {
            let options = ConnectOptions::new(
                q.client_id.as_deref().unwrap_or("gate-replay"),
                env!("CARGO_PKG_VERSION"),
            )
            .database(db.database_name())
            .revision(RevisionId(revision));
            match db.connect(options) {
                Ok(mut session) => {
                    let r = session.execute(&q.sql, &[]);
                    session.disconnect();
                    (r, "pinned".to_string())
                }
                Err(e) if e.code == ErrorCode::RevisionRetired => {
                    let from = db
                        .schema_revision(RevisionId(revision))
                        .map_err(|e| e.message)?;
                    let active = db
                        .active_schema_revision()
                        .ok_or_else(|| "no active revision".to_string())?;
                    let mapper = CompatibilityMapper::new(db.clone());
                    let translated = mapper
                        .translate_sql(&q.sql, &from, &active)
                        .map_err(|e| e.message)?;
                    let mut session = db.session();
                    let r = session.execute(&translated, &[]);
                    session.disconnect();
                    (r, "translated".to_string())
                }
                Err(e) => return Err(e.message),
            }
        }
        None => {
            let mut session = db.session();
            let r = session.execute(&q.sql, &[]);
            session.disconnect();
            (r, "active".to_string())
        }
    };
    let result = result.map_err(|e| e.message)?;
    Ok(QueryRun {
        columns: result.columns,
        rows: result.rows,
        micros: started.elapsed().as_micros() as u64,
        mode,
    })
}

/// Integrity check over a whole database (used for source + branch,
/// and by the twin validator).
pub fn check_integrity(db: &Arc<VaziDb>) -> IntegrityReport {
    let catalog = db.catalog_snapshot();
    let mut report = IntegrityReport {
        tables: catalog.tables.len(),
        ..Default::default()
    };
    // Fetch every table once: table_id -> (column names, rows).
    let mut data: BTreeMap<u64, (Vec<String>, Vec<Vec<Value>>)> = BTreeMap::new();
    let mut session = db.session();
    for table in &catalog.tables {
        let cols: Vec<String> = table
            .active_columns()
            .iter()
            .map(|c| c.name.clone())
            .collect();
        if cols.is_empty() {
            data.insert(table.id, (cols, Vec::new()));
            continue;
        }
        let sql = format!("SELECT {} FROM {}", cols.join(", "), table.name);
        match session.execute(&sql, &[]) {
            Ok(result) => {
                report.rows += result.rows.len() as u64;
                data.insert(table.id, (cols, result.rows));
            }
            Err(e) => report
                .details
                .push(format!("cannot scan {}: {}", table.name, e.message)),
        }
    }
    // CHECK constraints re-evaluated as predicates.
    for table in &catalog.tables {
        for check in &table.checks {
            let sql = format!(
                "SELECT COUNT(*) FROM {} WHERE NOT ({})",
                table.name, check.expr_sql
            );
            match session.execute(&sql, &[]) {
                Ok(result) => {
                    if let Some(Value::Int64(n)) = result.rows.first().and_then(|r| r.first()) {
                        if *n > 0 {
                            report.check_violations += *n as usize;
                            report.details.push(format!(
                                "CHECK {} on {} violated by {} row(s)",
                                check.name, table.name, n
                            ));
                        }
                    }
                }
                Err(e) => report
                    .checks_unverifiable
                    .push(format!("{}.{}: {}", table.name, check.name, e.message)),
            }
        }
    }
    session.disconnect();

    for table in &catalog.tables {
        let Some((cols, rows)) = data.get(&table.id) else {
            continue;
        };
        let idx = |name: &str| cols.iter().position(|c| c.eq_ignore_ascii_case(name));
        for col in table.active_columns() {
            let Some(i) = idx(&col.name) else { continue };
            if !col.nullable {
                let nulls = rows.iter().filter(|r| r[i] == Value::Null).count();
                if nulls > 0 {
                    report.not_null_violations += nulls;
                    report.details.push(format!(
                        "{}.{} has {} NULL(s) in a NOT NULL column",
                        table.name, col.name, nulls
                    ));
                }
            }
            if col.primary_key || col.unique {
                let mut seen: BTreeSet<String> = BTreeSet::new();
                let mut dups = 0;
                for row in rows {
                    if row[i] == Value::Null {
                        continue;
                    }
                    if !seen.insert(format_value(&row[i])) {
                        dups += 1;
                    }
                }
                if dups > 0 {
                    report.unique_duplicates += dups;
                    report.details.push(format!(
                        "{}.{} has {} duplicate value(s) in a {} column",
                        table.name,
                        col.name,
                        dups,
                        if col.primary_key {
                            "PRIMARY KEY"
                        } else {
                            "UNIQUE"
                        }
                    ));
                }
            }
        }
        // Foreign keys.
        for fk in &table.foreign_keys {
            let Some(parent) = catalog.table_by_id(fk.ref_table_id) else {
                report.fk_violations += 1;
                report.details.push(format!(
                    "FK {} on {} references missing table id {}",
                    fk.name, table.name, fk.ref_table_id
                ));
                continue;
            };
            let child_cols: Vec<Option<usize>> = fk
                .columns
                .iter()
                .map(|fid| table.column_by_field(*fid).and_then(|c| idx(&c.name)))
                .collect();
            let Some((parent_cols, parent_rows)) = data.get(&parent.id) else {
                continue;
            };
            let parent_idx: Vec<Option<usize>> = fk
                .ref_columns
                .iter()
                .map(|fid| {
                    parent.column_by_field(*fid).and_then(|c| {
                        parent_cols
                            .iter()
                            .position(|n| n.eq_ignore_ascii_case(&c.name))
                    })
                })
                .collect();
            if child_cols.iter().any(|i| i.is_none()) || parent_idx.iter().any(|i| i.is_none()) {
                report.checks_unverifiable.push(format!(
                    "FK {} on {}: column mapping incomplete",
                    fk.name, table.name
                ));
                continue;
            }
            let parent_keys: BTreeSet<Vec<String>> = parent_rows
                .iter()
                .map(|r| {
                    parent_idx
                        .iter()
                        .map(|i| format_value(&r[i.unwrap()]))
                        .collect()
                })
                .collect();
            let mut violations = 0;
            for row in rows {
                let key: Vec<String> = child_cols
                    .iter()
                    .map(|i| format_value(&row[i.unwrap()]))
                    .collect();
                let has_null = child_cols.iter().any(|i| row[i.unwrap()] == Value::Null);
                if !has_null && !parent_keys.contains(&key) {
                    violations += 1;
                }
            }
            if violations > 0 {
                report.fk_violations += violations;
                report.details.push(format!(
                    "FK {} on {} -> {} violated by {} row(s)",
                    fk.name, table.name, parent.name, violations
                ));
            }
        }
    }
    report
}

fn apply_change(db: &Arc<VaziDb>, change: &GateChange) -> Result<()> {
    match change {
        GateChange::MigrationManifest(text) => {
            let id = db.create_migration(text)?;
            let validation = db.validate_migration(&id)?;
            if !validation.ok {
                return Err(VaziError::new(
                    ErrorCode::SchemaConflict,
                    format!(
                        "migration {id} validation failed: {}",
                        validation.errors.join("; ")
                    ),
                ));
            }
            db.stage_migration(&id, None)?;
            db.activate_migration(&id)?;
            Ok(())
        }
        GateChange::Sql(stmts) => {
            let mut session = db.session();
            let mut result = Ok(());
            for stmt in stmts {
                let trimmed = stmt.trim().trim_end_matches(';');
                if trimmed.is_empty() {
                    continue;
                }
                if let Err(e) = session.execute(trimmed, &[]) {
                    result = Err(e);
                    break;
                }
            }
            session.disconnect();
            result
        }
    }
}

/// The Verified Evolution Gate over one database.
pub struct VerifiedEvolutionGate {
    db: Arc<VaziDb>,
}

impl VerifiedEvolutionGate {
    pub fn new(db: Arc<VaziDb>) -> Self {
        Self { db }
    }

    /// Resolve the effective workload: explicit, or every registered
    /// client's queries pinned to its revision.
    pub fn effective_workload(&self, request: &GateRequest) -> Result<Vec<WorkloadQuery>> {
        if !request.workload.is_empty() {
            return Ok(request.workload.clone());
        }
        let fabric = SchemaCompatibilityFabric::new(self.db.clone());
        let mut out = Vec::new();
        for client in fabric.clients()? {
            for sql in &client.queries {
                out.push(WorkloadQuery::pinned(
                    sql,
                    client.revision,
                    Some(&client.id),
                ));
            }
        }
        Ok(out)
    }

    /// Prove the change on a CoW branch. Does not touch the real
    /// database schema/data. Serialized by the evolution lock.
    pub fn evaluate(&self, request: &GateRequest) -> Result<EvidenceReport> {
        let _lock = EvolutionLockGuard::try_acquire(self.db.dir(), "gate-evaluate")?;
        self.evaluate_locked(request)
    }

    pub(crate) fn evaluate_locked(&self, request: &GateRequest) -> Result<EvidenceReport> {
        check_id("gate evidence", &request.id)?;
        let workload = self.effective_workload(request)?;
        let change_hash = request.change_hash(&workload);
        let baseline_revision = self.db.active_schema_revision().map(|r| r.id.0);
        let source_bytes = dir_bytes(self.db.dir());
        let integrity_before = check_integrity(&self.db);

        // Before: replay on the source (best of 3 rounds for timing).
        let mut before: Vec<Option<std::result::Result<QueryRun, String>>> = Vec::new();
        let mut micros_before_rounds: Vec<u64> = Vec::new();
        for round in 0..3 {
            let mut total = 0u64;
            for q in &workload {
                if !is_select(&q.sql) {
                    if round == 0 {
                        before.push(None);
                    }
                    continue;
                }
                let run = run_query(&self.db, q);
                if let Ok(r) = &run {
                    total += r.micros;
                }
                if round == 0 {
                    before.push(Some(run));
                }
            }
            micros_before_rounds.push(total);
        }
        let workload_micros_before = micros_before_rounds.into_iter().min().unwrap_or(0);

        // Fork the CoW branch and apply there only. The counter
        // makes the directory unique even when two evaluations of
        // the same request id start in the same microsecond on
        // parallel threads — otherwise one evaluation could discard
        // the other's branch mid-flight (session connect then fails
        // with ENOENT on the vanished directory).
        static BRANCH_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let branch_dir: PathBuf = std::env::temp_dir().join(format!(
            "vazi-gate-{}-{}-{}-{}",
            request.id,
            std::process::id(),
            now_micros(),
            BRANCH_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let mut apply_error: Option<String> = None;
        let mut branch_revision: Option<u64> = None;
        let mut queries: Vec<QueryEvidence> = Vec::new();
        let mut integrity_after = IntegrityReport::default();
        let mut validator_ok = false;
        let mut validator_detail = String::new();
        let mut workload_micros_after = 0u64;
        let mut branch_bytes = 0u64;

        let fork_result = self.db.fork_branch(&branch_dir);
        match fork_result {
            Err(e) => apply_error = Some(format!("branch fork failed: {}", e.message)),
            Ok(_) => {
                let branch = VaziDb::open(&branch_dir);
                match branch {
                    Err(e) => apply_error = Some(format!("branch open failed: {}", e.message)),
                    Ok(branch) => {
                        if let Err(e) = apply_change(&branch, &request.change) {
                            apply_error = Some(e.message.clone());
                        }
                        branch_revision = branch.active_schema_revision().map(|r| r.id.0);
                        // After: replay on the branch.
                        let mut after_runs: Vec<Option<std::result::Result<QueryRun, String>>> =
                            Vec::new();
                        let mut micros_after_rounds: Vec<u64> = Vec::new();
                        for round in 0..3 {
                            let mut total = 0u64;
                            for q in &workload {
                                if !is_select(&q.sql) {
                                    if round == 0 {
                                        after_runs.push(None);
                                    }
                                    continue;
                                }
                                let run = run_query(&branch, q);
                                if let Ok(r) = &run {
                                    total += r.micros;
                                }
                                if round == 0 {
                                    after_runs.push(Some(run));
                                }
                            }
                            micros_after_rounds.push(total);
                        }
                        workload_micros_after = micros_after_rounds.into_iter().min().unwrap_or(0);
                        for (i, q) in workload.iter().enumerate() {
                            let b = before.get(i).cloned().unwrap_or(None);
                            let a = after_runs.get(i).cloned().unwrap_or(None);
                            queries.push(compare_query(q, b, a));
                        }
                        integrity_after = check_integrity(&branch);
                        // Validator across registered consumers on branch.
                        if let Some(target) = branch_revision {
                            let retiring: Vec<u64> = self
                                .db
                                .schema_revisions()
                                .iter()
                                .filter(|r| {
                                    matches!(
                                        r.status,
                                        vazi_schema::RevisionStatus::Active
                                            | vazi_schema::RevisionStatus::Serving
                                    )
                                })
                                .filter(|r| {
                                    branch
                                        .schema_revision(r.id)
                                        .map(|br| br.status == vazi_schema::RevisionStatus::Retired)
                                        .unwrap_or(false)
                                })
                                .map(|r| r.id.0)
                                .collect();
                            let validator = CompatibilityValidator::new(branch.clone());
                            match validator.validate_activation(target, &retiring) {
                                Ok(report) => {
                                    validator_ok = report.ok;
                                    validator_detail = report.render();
                                }
                                Err(e) => {
                                    validator_ok = false;
                                    validator_detail = format!("validator error: {}", e.message);
                                }
                            }
                        }
                        branch_bytes = dir_bytes(&branch_dir);
                        drop(branch);
                    }
                }
                if let Err(e) = discard_branch(&branch_dir) {
                    // Never leave evidence ambiguous about cleanup.
                    validator_detail.push_str(&format!(
                        "\nwarning: branch cleanup failed for {}: {}",
                        branch_dir.display(),
                        e.message
                    ));
                }
            }
        }

        // Decide, fail-closed, against thresholds.
        let t = &request.thresholds;
        let broken = queries.iter().filter(|q| q.outcome == "broken").count();
        let changed = queries.iter().filter(|q| q.outcome == "changed").count();
        let new_violations = integrity_after
            .total_violations()
            .saturating_sub(integrity_before.total_violations());
        let perf_ratio = if workload_micros_before > 0 && workload_micros_after > 0 {
            Some(workload_micros_after as f64 / workload_micros_before as f64)
        } else {
            None
        };
        let perf_enforced = workload_micros_before >= 1000;
        let mut reasons_en = Vec::new();
        let mut reasons_ar = Vec::new();
        if let Some(err) = &apply_error {
            reasons_en.push(format!("change failed on the branch: {err}"));
            reasons_ar.push(format!("فشل التغيير على الفرع: {err}"));
        }
        if broken > t.max_broken_queries {
            reasons_en.push(format!(
                "{broken} workload quer(ies) broken (threshold {})",
                t.max_broken_queries
            ));
            reasons_ar.push(format!(
                "{broken} استعلام منكسر (العتبة {})",
                t.max_broken_queries
            ));
        }
        if changed > t.max_changed_queries {
            reasons_en.push(format!(
                "{changed} workload quer(ies) changed results (threshold {})",
                t.max_changed_queries
            ));
            reasons_ar.push(format!(
                "{changed} استعلام تغيّرت نتائجه (العتبة {})",
                t.max_changed_queries
            ));
        }
        if new_violations > t.max_new_integrity_violations {
            reasons_en.push(format!(
                "{new_violations} new integrity violation(s) (threshold {})",
                t.max_new_integrity_violations
            ));
            reasons_ar.push(format!(
                "{new_violations} مخالفة سلامة جديدة (العتبة {})",
                t.max_new_integrity_violations
            ));
        }
        if t.require_validator_ok && !validator_ok {
            reasons_en.push("compatibility validator failed for registered consumers".to_string());
            reasons_ar.push("فشل مُتحقِّق التوافق للمستهلكين المسجَّلين".to_string());
        }
        if perf_enforced {
            if let Some(ratio) = perf_ratio {
                if ratio > t.max_perf_regression_ratio {
                    reasons_en.push(format!(
                        "workload perf regression {ratio:.2}x exceeds threshold {:.2}x",
                        t.max_perf_regression_ratio
                    ));
                    reasons_ar.push(format!(
                        "تراجع أداء عبء العمل {ratio:.2}x يتجاوز العتبة {:.2}x",
                        t.max_perf_regression_ratio
                    ));
                }
            }
        }
        if source_bytes > 0 && branch_bytes as f64 / source_bytes as f64 > t.max_size_growth_ratio {
            reasons_en.push(format!(
                "branch size growth {:.2}x exceeds threshold {:.2}x",
                branch_bytes as f64 / source_bytes as f64,
                t.max_size_growth_ratio
            ));
            reasons_ar.push("نمو حجم الفرع يتجاوز العتبة".to_string());
        }
        let passed = reasons_en.is_empty();

        let evidence_dir = self.db.dir().join(EVIDENCE_DIR);
        std::fs::create_dir_all(&evidence_dir)?;
        let json_path = evidence_dir.join(format!("{}.json", request.id));
        let text_path = evidence_dir.join(format!("{}.txt", request.id));
        let mut report = EvidenceReport {
            id: request.id.clone(),
            description: request.description.clone(),
            change_kind: request.change.kind().to_string(),
            change_hash: change_hash.clone(),
            baseline_revision,
            branch_revision,
            passed,
            reasons_en,
            reasons_ar,
            apply_error,
            queries,
            integrity_before,
            integrity_after,
            validator_ok,
            validator_detail,
            workload_micros_before,
            workload_micros_after,
            perf_ratio,
            perf_enforced,
            source_bytes,
            branch_bytes,
            created_at_micros: now_micros(),
            json_path: json_path.display().to_string(),
            text_path: text_path.display().to_string(),
        };
        std::fs::write(&json_path, report.to_json())?;
        std::fs::write(&text_path, report.render())?;
        report.json_path = json_path.display().to_string();
        report.text_path = text_path.display().to_string();

        let mut state = EvolutionState::load(self.db.dir())?;
        state.evidence.retain(|e| e.id != report.id);
        state.evidence.push(EvidenceSummary {
            id: report.id.clone(),
            description: report.description.clone(),
            passed: report.passed,
            change_hash,
            baseline_revision,
            created_at_micros: report.created_at_micros,
            json_path: report.json_path.clone(),
            text_path: report.text_path.clone(),
        });
        // A fresh evaluation invalidates any earlier approval for it.
        state.approvals.retain(|a| a.evidence_id != report.id);
        state.record_op(
            "gate.evaluate",
            &report.description,
            if report.passed {
                "completed"
            } else {
                "rejected"
            },
            &request.actor,
            &report.summary_en(),
        );
        state.save(self.db.dir())?;
        self.db.audit(
            "evolution",
            &request.actor,
            "gate_evaluate",
            if report.passed { "success" } else { "blocked" },
            &report.summary_en(),
        );
        Ok(report)
    }

    /// Record an approval for a passing evidence report.
    pub fn approve(&self, evidence_id: &str, approver: &str) -> Result<()> {
        let _lock = EvolutionLockGuard::try_acquire(self.db.dir(), "gate-approve")?;
        self.approve_locked(evidence_id, approver)
    }

    pub(crate) fn approve_locked(&self, evidence_id: &str, approver: &str) -> Result<()> {
        let mut state = EvolutionState::load(self.db.dir())?;
        let evidence = state
            .evidence
            .iter()
            .find(|e| e.id == evidence_id)
            .cloned()
            .ok_or_else(|| {
                VaziError::not_found(format!(
                    "no gate evidence {evidence_id:?}; evaluate the change first"
                ))
            })?;
        if !evidence.passed {
            return Err(VaziError::new(
                ErrorCode::CompatibilityViolation,
                format!(
                    "gate evidence {evidence_id:?} did not pass; approval refused (fail-closed)"
                ),
            ));
        }
        state.approvals.retain(|a| a.evidence_id != evidence_id);
        state.approvals.push(crate::state::GateApproval {
            evidence_id: evidence_id.to_string(),
            change_hash: evidence.change_hash.clone(),
            baseline_revision: evidence.baseline_revision,
            approver: approver.to_string(),
            approved_at_micros: now_micros(),
            consumed_at_micros: None,
        });
        state.record_op(
            "gate.approve",
            evidence_id,
            "approved",
            approver,
            &evidence.description,
        );
        state.save(self.db.dir())?;
        Ok(())
    }

    /// Apply the real change — only with a passing evidence, a recorded
    /// approval for the exact change hash, and the baseline revision
    /// still active. Single-use approval. Serialized by the lock.
    pub fn apply(&self, request: &GateRequest) -> Result<()> {
        let _lock = EvolutionLockGuard::try_acquire(self.db.dir(), "gate-apply")?;
        self.apply_locked(request)
    }

    pub(crate) fn apply_locked(&self, request: &GateRequest) -> Result<()> {
        let workload = self.effective_workload(request)?;
        let change_hash = request.change_hash(&workload);
        let mut state = EvolutionState::load(self.db.dir())?;
        let evidence = state
            .evidence
            .iter()
            .find(|e| e.id == request.id)
            .cloned()
            .ok_or_else(|| {
                VaziError::new(
                    ErrorCode::CompatibilityViolation,
                    format!(
                        "activation refused: no gate evidence {:?}; run the gate first",
                        request.id
                    ),
                )
            })?;
        if !evidence.passed {
            return Err(VaziError::new(
                ErrorCode::CompatibilityViolation,
                format!(
                    "activation refused: gate evidence {:?} did not pass (fail-closed)",
                    request.id
                ),
            ));
        }
        if evidence.change_hash != change_hash {
            return Err(VaziError::new(
                ErrorCode::CompatibilityViolation,
                "activation refused: change/workload/thresholds differ from the proven evidence (hash mismatch); re-run the gate",
            ));
        }
        let approval_idx = state
            .approvals
            .iter()
            .position(|a| a.evidence_id == request.id && a.consumed_at_micros.is_none())
            .ok_or_else(|| {
                VaziError::new(
                    ErrorCode::CompatibilityViolation,
                    format!(
                        "activation refused: no (unused) gate approval for {:?}; approve the passing evidence first",
                        request.id
                    ),
                )
            })?;
        if state.approvals[approval_idx].change_hash != change_hash {
            return Err(VaziError::new(
                ErrorCode::CompatibilityViolation,
                "activation refused: approval hash does not match the change",
            ));
        }
        let current = self.db.active_schema_revision().map(|r| r.id.0);
        if evidence.baseline_revision != current {
            return Err(VaziError::new(
                ErrorCode::SchemaConflict,
                format!(
                    "activation refused: schema moved since the proof (baseline {:?}, current {:?}); re-run the gate",
                    evidence.baseline_revision, current
                ),
            ));
        }
        apply_change(&self.db, &request.change)?;
        state.approvals[approval_idx].consumed_at_micros = Some(now_micros());
        state.record_op(
            "gate.apply",
            &request.description,
            "activated",
            &request.actor,
            &format!("evidence {} hash {}", request.id, change_hash),
        );
        state.save(self.db.dir())?;
        self.db.audit(
            "evolution",
            &request.actor,
            "gate_apply",
            "success",
            &format!("evidence={} hash={}", request.id, change_hash),
        );
        Ok(())
    }
}

fn compare_query(
    q: &WorkloadQuery,
    before: Option<std::result::Result<QueryRun, String>>,
    after: Option<std::result::Result<QueryRun, String>>,
) -> QueryEvidence {
    let base = QueryEvidence {
        sql: q.sql.clone(),
        revision: q.revision,
        client_id: q.client_id.clone(),
        outcome: String::new(),
        detail: String::new(),
        rows_before: None,
        rows_after: None,
        micros_before: 0,
        micros_after: 0,
    };
    match (before, after) {
        (None, _) | (_, None) => QueryEvidence {
            outcome: "skipped".into(),
            detail: "replay is read-only (SELECT only)".into(),
            ..base
        },
        (Some(Err(e)), _) => QueryEvidence {
            outcome: "baseline_error".into(),
            detail: format!("failed on source too: {e}"),
            ..base
        },
        (Some(Ok(b)), Some(Err(e))) => QueryEvidence {
            outcome: "broken".into(),
            detail: e,
            rows_before: Some(b.rows.len()),
            micros_before: b.micros,
            ..base
        },
        (Some(Ok(b)), Some(Ok(a))) => {
            let rows_same = b.rows == a.rows;
            let shape_same = b.columns.len() == a.columns.len();
            let labels_same = b.columns == a.columns;
            let (outcome, detail) = if rows_same && shape_same {
                if labels_same {
                    ("unchanged", format!("served {} on branch", a.mode))
                } else {
                    (
                        "unchanged",
                        format!(
                            "rows identical; column labels {:?} -> {:?} via {}",
                            b.columns, a.columns, a.mode
                        ),
                    )
                }
            } else {
                (
                    "changed",
                    format!(
                        "columns {:?} -> {:?}, rows {} -> {}",
                        b.columns,
                        a.columns,
                        b.rows.len(),
                        a.rows.len()
                    ),
                )
            };
            QueryEvidence {
                outcome: outcome.into(),
                detail,
                rows_before: Some(b.rows.len()),
                rows_after: Some(a.rows.len()),
                micros_before: b.micros,
                micros_after: a.micros,
                ..base
            }
        }
    }
}
