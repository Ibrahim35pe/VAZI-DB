//! Self-evolving expansion (wave 2, workstream D) — additions on top of
//! the Compatibility Fabric, Verified Evolution Gate, Privacy Twin and
//! Evolution Coordinator. Nothing here replaces them:
//!
//! 1. **Automatic schema impact analysis** ([`analyze_impact`]): given a
//!    proposed change (add/drop/rename/retype column, add constraint,
//!    set/drop NOT NULL), report affected registered clients/contracts,
//!    registered + supplied queries, views, triggers, indexes, FKs,
//!    CHECKs, generated columns, policies, functions and procedures,
//!    with a breaking / conditional / safe classification (EN/AR).
//!    Dependency derivation reuses the Fabric's dependency graph.
//! 2. **Automatic migration planning** ([`plan_migration`]): ordered
//!    expand → backfill → contract → verify steps generated from the
//!    diff between two revisions (stable-identity diff from
//!    `vazi-schema`), each step carrying a validation query, plus a
//!    branch dry-run ([`dry_run_plan`]) that executes the steps on a
//!    CoW fork and compares the resulting shape with the target.
//! 3. **Shadow migration** ([`shadow_migration`]): impact analysis +
//!    the Gate's branch proof (apply on shadow copy, replay recorded
//!    workload, compare results/perf, integrity, validator). The real
//!    database is untouched; activation is only possible afterwards
//!    through the Coordinator/Gate approval path
//!    ([`activate_shadow`]).
//! 4. **Auto-rollback** ([`activate_with_rollback`]): snapshot (CoW
//!    fork) → Coordinator activation → post-activation verification
//!    (integrity delta, workload replay vs pre-activation results,
//!    compatibility validator, caller assertions). On any failure the
//!    change is automatically rolled back to the snapshot's schema
//!    shape and data: identity-preserving inverse DDL where possible
//!    (rename/retype back; dropped columns restored through the
//!    migration `expose_field` operation so the retained FieldId and
//!    its data become readable again, falling back to re-add +
//!    backfill from the snapshot), added objects dropped, removed
//!    objects recreated, and table data reconciled row-by-row against
//!    the snapshot. Manifest changes first try the engine's own
//!    `rollback_migration` (verified-inverse). Rollback itself is
//!    verified (integrity + replay + assertions) before success is
//!    reported; the snapshot is kept whenever rollback does not fully
//!    verify.
//! 5. **Workload-aware schema recommendations**
//!    ([`recommend_schema_changes`]): denormalize / materialize /
//!    partition / index / type-change / extract-JSON-key suggestions
//!    from recorded workload SQL, validated against the live catalog.
//!    Recommend-only: this module never applies a recommendation.
//!
//! Honest limits: impact derivation is identifier-based (like the
//! Fabric) — a query that names a column only through an alias, a
//! dynamic SQL string, or an unregistered client is invisible to it,
//! which is why destructive changes with no *registered* dependents
//! classify as `Conditional`, never `Safe`. The plan dry-run forks the
//! *current* database; steps already satisfied there are validated and
//! skipped (convergence check), so a plan whose `from` revision is not
//! the active head is proven for shape convergence, not replayed from
//! historical data. Auto-rollback reconciles data to the snapshot:
//! writes that land between activation and a failed verification are
//! reverted too (that is the point of rolling back, but callers should
//! quiesce writers or accept it). Rollback of a dropped *table*
//! recreates it with new identities (retained table slots are not
//! exposable), so clients pinned to the old table identity are not
//! restored by that path — reported in the rollback steps.

use crate::coordinator::EvolutionCoordinator;
use crate::fabric::{CompatibilityValidator, SchemaCompatibilityFabric};
use crate::gate::{check_integrity, EvidenceReport, GateChange, GateRequest, WorkloadQuery};
use crate::state::EvolutionState;
use crate::{check_id, identifier_tokens, json_escape, json_f64, now_micros};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use vazi_catalog::SqlType;
use vazi_core::{ErrorCode, Result, RevisionId, VaziError};
use vazi_sql::{discard_branch, format_value, VaziDb};
use vazi_types::Value;

// ---------------------------------------------------------------------------
// 1. Impact analysis
// ---------------------------------------------------------------------------

/// A proposed structural change to analyze / shadow / plan around.
#[derive(Debug, Clone, PartialEq)]
pub enum ProposedChange {
    AddColumn {
        table: String,
        column: String,
        ty: String,
        nullable: bool,
        default_sql: Option<String>,
    },
    DropColumn {
        table: String,
        column: String,
    },
    RenameColumn {
        table: String,
        old: String,
        new: String,
    },
    RetypeColumn {
        table: String,
        column: String,
        new_ty: String,
    },
    /// `constraint_sql` is the constraint body, e.g.
    /// `CHECK (balance >= 0)`, `UNIQUE (email)`,
    /// `FOREIGN KEY (author_id) REFERENCES authors (id)`.
    AddConstraint {
        table: String,
        name: Option<String>,
        constraint_sql: String,
    },
    SetNotNull {
        table: String,
        column: String,
    },
    DropNotNull {
        table: String,
        column: String,
    },
}

impl ProposedChange {
    pub fn table(&self) -> &str {
        match self {
            Self::AddColumn { table, .. }
            | Self::DropColumn { table, .. }
            | Self::RenameColumn { table, .. }
            | Self::RetypeColumn { table, .. }
            | Self::AddConstraint { table, .. }
            | Self::SetNotNull { table, .. }
            | Self::DropNotNull { table, .. } => table,
        }
    }
    /// The column the change touches, if any (new name for renames is
    /// available via the variant; this returns the existing column).
    pub fn column(&self) -> Option<&str> {
        match self {
            Self::AddColumn { column, .. }
            | Self::DropColumn { column, .. }
            | Self::RetypeColumn { column, .. }
            | Self::SetNotNull { column, .. }
            | Self::DropNotNull { column, .. } => Some(column),
            Self::RenameColumn { old, .. } => Some(old),
            Self::AddConstraint { .. } => None,
        }
    }
    pub fn describe_en(&self) -> String {
        match self {
            Self::AddColumn {
                table,
                column,
                ty,
                nullable,
                default_sql,
            } => format!(
                "add column {table}.{column} {ty}{}{}",
                if *nullable { "" } else { " NOT NULL" },
                default_sql
                    .as_ref()
                    .map(|d| format!(" DEFAULT {d}"))
                    .unwrap_or_default()
            ),
            Self::DropColumn { table, column } => format!("drop column {table}.{column}"),
            Self::RenameColumn { table, old, new } => {
                format!("rename column {table}.{old} to {new}")
            }
            Self::RetypeColumn {
                table,
                column,
                new_ty,
            } => format!("retype column {table}.{column} to {new_ty}"),
            Self::AddConstraint {
                table,
                name,
                constraint_sql,
            } => format!(
                "add constraint {} on {table}: {constraint_sql}",
                name.as_deref().unwrap_or("(unnamed)")
            ),
            Self::SetNotNull { table, column } => format!("set NOT NULL on {table}.{column}"),
            Self::DropNotNull { table, column } => format!("drop NOT NULL on {table}.{column}"),
        }
    }
    pub fn describe_ar(&self) -> String {
        match self {
            Self::AddColumn { table, column, .. } => format!("إضافة عمود {table}.{column}"),
            Self::DropColumn { table, column } => format!("حذف عمود {table}.{column}"),
            Self::RenameColumn { table, old, new } => {
                format!("إعادة تسمية عمود {table}.{old} إلى {new}")
            }
            Self::RetypeColumn {
                table,
                column,
                new_ty,
            } => format!("تغيير نوع عمود {table}.{column} إلى {new_ty}"),
            Self::AddConstraint { table, .. } => format!("إضافة قيد على {table}"),
            Self::SetNotNull { table, column } => {
                format!("فرض NOT NULL على {table}.{column}")
            }
            Self::DropNotNull { table, column } => {
                format!("إلغاء NOT NULL عن {table}.{column}")
            }
        }
    }
    /// The DDL statement that performs this change.
    pub fn to_sql(&self) -> String {
        match self {
            Self::AddColumn {
                table,
                column,
                ty,
                nullable,
                default_sql,
            } => format!(
                "ALTER TABLE {table} ADD COLUMN {column} {ty}{}{}",
                if *nullable { "" } else { " NOT NULL" },
                default_sql
                    .as_ref()
                    .map(|d| format!(" DEFAULT {d}"))
                    .unwrap_or_default()
            ),
            Self::DropColumn { table, column } => {
                format!("ALTER TABLE {table} DROP COLUMN {column}")
            }
            Self::RenameColumn { table, old, new } => {
                format!("ALTER TABLE {table} RENAME COLUMN {old} TO {new}")
            }
            Self::RetypeColumn {
                table,
                column,
                new_ty,
            } => format!("ALTER TABLE {table} ALTER COLUMN {column} TYPE {new_ty}"),
            Self::AddConstraint {
                table,
                name,
                constraint_sql,
            } => match name {
                Some(n) => format!("ALTER TABLE {table} ADD CONSTRAINT {n} {constraint_sql}"),
                None => format!("ALTER TABLE {table} ADD {constraint_sql}"),
            },
            Self::SetNotNull { table, column } => {
                format!("ALTER TABLE {table} ALTER COLUMN {column} SET NOT NULL")
            }
            Self::DropNotNull { table, column } => {
                format!("ALTER TABLE {table} ALTER COLUMN {column} DROP NOT NULL")
            }
        }
    }
}

/// Parse one `ALTER TABLE ...` DDL statement into a [`ProposedChange`].
/// Supports ADD/DROP/RENAME COLUMN, ALTER COLUMN .. TYPE,
/// SET/DROP NOT NULL and ADD [CONSTRAINT name] <body>.
pub fn parse_proposed_change(sql: &str) -> Result<ProposedChange> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let toks: Vec<(usize, usize, String)> = identifier_tokens(trimmed);
    let words: Vec<String> = toks
        .iter()
        .map(|(_, _, t)| t.to_ascii_uppercase())
        .collect();
    let err = |m: &str| VaziError::invalid(format!("cannot parse proposed change {sql:?}: {m}"));
    if words.len() < 4 || words[0] != "ALTER" || words[1] != "TABLE" {
        return Err(err("expected ALTER TABLE <table> ..."));
    }
    let table = toks[2].2.clone();
    let rest = &words[3..];
    let raw_from = |tok_idx: usize| trimmed[toks[tok_idx].0..].trim().to_string();
    match rest.first().map(String::as_str) {
        Some("ADD") => {
            if rest.get(1).map(String::as_str) == Some("COLUMN")
                || (rest.len() > 1
                    && !matches!(
                        rest[1].as_str(),
                        "CONSTRAINT" | "CHECK" | "UNIQUE" | "FOREIGN" | "PRIMARY"
                    ))
            {
                let col_idx = if rest.get(1).map(String::as_str) == Some("COLUMN") {
                    5
                } else {
                    4
                };
                let column = toks
                    .get(col_idx)
                    .map(|t| t.2.clone())
                    .ok_or_else(|| err("ADD COLUMN needs a column name"))?;
                let tail = raw_from(col_idx + 1);
                let upper = tail.to_ascii_uppercase();
                let nullable = !upper.contains("NOT NULL");
                let default_sql = upper.find("DEFAULT").map(|pos| {
                    tail[pos + "DEFAULT".len()..]
                        .trim()
                        .trim_end_matches(';')
                        .to_string()
                });
                let ty = {
                    let mut t = tail.clone();
                    if let Some(pos) = t.to_ascii_uppercase().find("NOT NULL") {
                        t.truncate(pos);
                    }
                    if let Some(pos) = t.to_ascii_uppercase().find("DEFAULT") {
                        t.truncate(pos);
                    }
                    if let Some(pos) = t.to_ascii_uppercase().find(" NULL") {
                        t.truncate(pos);
                    }
                    t.trim().to_string()
                };
                if ty.is_empty() {
                    return Err(err("ADD COLUMN needs a type"));
                }
                Ok(ProposedChange::AddColumn {
                    table,
                    column,
                    ty,
                    nullable,
                    default_sql,
                })
            } else if rest.get(1).map(String::as_str) == Some("CONSTRAINT") {
                let name = toks.get(5).map(|t| t.2.clone());
                let body = raw_from(6);
                if body.is_empty() {
                    return Err(err("ADD CONSTRAINT needs a constraint body"));
                }
                Ok(ProposedChange::AddConstraint {
                    table,
                    name,
                    constraint_sql: body,
                })
            } else {
                Ok(ProposedChange::AddConstraint {
                    table,
                    name: None,
                    constraint_sql: raw_from(4),
                })
            }
        }
        Some("DROP") => {
            let col_idx = if rest.get(1).map(String::as_str) == Some("COLUMN") {
                5
            } else {
                4
            };
            let column = toks
                .get(col_idx)
                .map(|t| t.2.clone())
                .ok_or_else(|| err("DROP COLUMN needs a column name"))?;
            Ok(ProposedChange::DropColumn { table, column })
        }
        Some("RENAME") => {
            // RENAME COLUMN old TO new | RENAME old TO new
            let base = if rest.get(1).map(String::as_str) == Some("COLUMN") {
                5
            } else {
                4
            };
            let old = toks
                .get(base)
                .map(|t| t.2.clone())
                .ok_or_else(|| err("RENAME needs the old column name"))?;
            let new = toks
                .get(base + 2)
                .map(|t| t.2.clone())
                .ok_or_else(|| err("RENAME needs TO <new name>"))?;
            Ok(ProposedChange::RenameColumn { table, old, new })
        }
        Some("ALTER") => {
            // ALTER COLUMN col TYPE ty | SET NOT NULL | DROP NOT NULL
            let base = if rest.get(1).map(String::as_str) == Some("COLUMN") {
                5
            } else {
                4
            };
            let column = toks
                .get(base)
                .map(|t| t.2.clone())
                .ok_or_else(|| err("ALTER COLUMN needs a column name"))?;
            let after: Vec<&str> = words[base + 1..].iter().map(String::as_str).collect();
            if after.contains(&"TYPE") {
                let ty_pos = after.iter().position(|w| *w == "TYPE").unwrap();
                let new_ty = raw_from(base + 1 + ty_pos + 1);
                if new_ty.is_empty() {
                    return Err(err("ALTER COLUMN TYPE needs a type"));
                }
                Ok(ProposedChange::RetypeColumn {
                    table,
                    column,
                    new_ty,
                })
            } else if after.starts_with(&["SET", "NOT", "NULL"]) {
                Ok(ProposedChange::SetNotNull { table, column })
            } else if after.starts_with(&["DROP", "NOT", "NULL"]) {
                Ok(ProposedChange::DropNotNull { table, column })
            } else {
                Err(err("unsupported ALTER COLUMN action"))
            }
        }
        _ => Err(err("unsupported ALTER TABLE action")),
    }
}

/// Breaking vs safe classification of a proposed change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImpactClass {
    /// No registered dependent is harmed and the change is additive /
    /// widening.
    Safe,
    /// Safe for registered/pinned consumers but with a caveat (shape
    /// change for `SELECT *`, writer-side constraint, unknown
    /// unregistered consumers, transform required, ...).
    Conditional,
    /// A registered dependent, view/trigger, or existing data will
    /// break, or the change will fail against current data.
    Breaking,
}

impl ImpactClass {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Safe => "safe",
            Self::Conditional => "conditional",
            Self::Breaking => "breaking",
        }
    }
    pub fn as_str_ar(&self) -> &'static str {
        match self {
            Self::Safe => "آمن",
            Self::Conditional => "مشروط",
            Self::Breaking => "كاسر",
        }
    }
    fn escalate(&mut self, other: ImpactClass) {
        let rank = |c: ImpactClass| match c {
            ImpactClass::Safe => 0,
            ImpactClass::Conditional => 1,
            ImpactClass::Breaking => 2,
        };
        if rank(other) > rank(*self) {
            *self = other;
        }
    }
}

/// One affected registered client and how it is affected.
#[derive(Debug, Clone, PartialEq)]
pub struct AffectedClient {
    pub client_id: String,
    pub revision: u64,
    pub via: Vec<String>,
    pub breaking: bool,
}

/// Full impact report for one proposed change.
#[derive(Debug, Clone, PartialEq)]
pub struct ImpactReport {
    pub change: ProposedChange,
    pub classification: ImpactClass,
    pub affected_clients: Vec<AffectedClient>,
    pub affected_queries: Vec<String>,
    pub affected_views: Vec<String>,
    pub affected_triggers: Vec<String>,
    pub affected_indexes: Vec<String>,
    pub affected_constraints: Vec<String>,
    pub affected_objects: Vec<String>,
    /// Existing rows that would violate the change, when measurable
    /// (CHECK / UNIQUE / NOT NULL / FK pre-validation).
    pub violating_rows: Option<u64>,
    pub findings_en: Vec<String>,
    pub findings_ar: Vec<String>,
}

impl ImpactReport {
    pub fn render(&self) -> String {
        let mut lines = vec![
            format!(
                "impact analysis: {} -> {}",
                self.change.describe_en(),
                self.classification.as_str().to_uppercase()
            ),
            format!(
                "تحليل الأثر: {} -> {}",
                self.change.describe_ar(),
                self.classification.as_str_ar()
            ),
        ];
        for c in &self.affected_clients {
            lines.push(format!(
                "  client {} (revision {}){} via {}",
                c.client_id,
                c.revision,
                if c.breaking { " BREAKING" } else { "" },
                c.via.join("; ")
            ));
        }
        let mut section = |label: &str, items: &[String]| {
            for i in items {
                lines.push(format!("  {label}: {i}"));
            }
        };
        section("query", &self.affected_queries);
        section("view", &self.affected_views);
        section("trigger", &self.affected_triggers);
        section("index", &self.affected_indexes);
        section("constraint", &self.affected_constraints);
        section("object", &self.affected_objects);
        if let Some(n) = self.violating_rows {
            lines.push(format!("  violating existing rows: {n}"));
        }
        for f in &self.findings_en {
            lines.push(format!("  - {f}"));
        }
        for f in &self.findings_ar {
            lines.push(format!("  - {f}"));
        }
        lines.join("\n")
    }
    pub fn to_json(&self) -> String {
        let list = |items: &[String]| {
            items
                .iter()
                .map(|i| json_escape(i))
                .collect::<Vec<_>>()
                .join(",")
        };
        let clients: Vec<String> = self
            .affected_clients
            .iter()
            .map(|c| {
                format!(
                    "{{\"client\":{},\"revision\":{},\"breaking\":{},\"via\":[{}]}}",
                    json_escape(&c.client_id),
                    c.revision,
                    c.breaking,
                    list(&c.via)
                )
            })
            .collect();
        format!(
            "{{\"change\":{},\"sql\":{},\"classification\":{},\"affected_clients\":[{}],\"affected_queries\":[{}],\"affected_views\":[{}],\"affected_triggers\":[{}],\"affected_indexes\":[{}],\"affected_constraints\":[{}],\"affected_objects\":[{}],\"violating_rows\":{},\"findings_en\":[{}],\"findings_ar\":[{}]}}",
            json_escape(&self.change.describe_en()),
            json_escape(&self.change.to_sql()),
            json_escape(self.classification.as_str()),
            clients.join(","),
            list(&self.affected_queries),
            list(&self.affected_views),
            list(&self.affected_triggers),
            list(&self.affected_indexes),
            list(&self.affected_constraints),
            list(&self.affected_objects),
            self.violating_rows
                .map(|n| n.to_string())
                .unwrap_or_else(|| "null".into()),
            list(&self.findings_en),
            list(&self.findings_ar)
        )
    }
}

fn mentions(sql: &str, name: &str) -> bool {
    identifier_tokens(sql)
        .iter()
        .any(|(_, _, t)| t.eq_ignore_ascii_case(name))
}

fn scalar_count(db: &Arc<VaziDb>, sql: &str) -> Option<u64> {
    let mut session = db.session();
    let result = session.execute(sql, &[]);
    session.disconnect();
    match result {
        Ok(r) => match r.rows.first().and_then(|row| row.first()) {
            Some(Value::Int64(n)) if *n >= 0 => Some(*n as u64),
            _ => None,
        },
        Err(_) => None,
    }
}

/// Is `new` a widening of `old` (every old value representable)?
fn is_widening(old: &SqlType, new: &SqlType) -> bool {
    use SqlType::*;
    if old == new {
        return true;
    }
    match (old, new) {
        (Int16, Int32 | Int64 | Float64) => true,
        (Int32, Int64 | Float64) => true,
        (Float32, Float64) => true,
        // Exact decimal widening (BIGINT -> DOUBLE is deliberately
        // absent: integers above 2^53 are not representable).
        (Int16, Decimal { precision, .. }) => *precision >= 5,
        (Int32, Decimal { precision, .. }) => *precision >= 10,
        (Int64, Decimal { precision, .. }) => *precision >= 19,
        (Varchar(a), Varchar(b)) => b >= a,
        (Varchar(_), Text) => true,
        (
            Decimal {
                precision: p1,
                scale: s1,
            },
            Decimal {
                precision: p2,
                scale: s2,
            },
        ) => p2 >= p1 && s2 >= s1,
        _ => false,
    }
}

fn parse_type_loose(raw: &str) -> Option<SqlType> {
    vazi_sql::migration::parse_sql_type(raw).ok()
}

/// Analyze the impact of `change` against registered clients/contracts
/// (Fabric), catalog objects (views/triggers/indexes/FKs/CHECKs/...),
/// registered queries and any extra recorded `workload` queries.
/// Read-only: nothing is applied.
pub fn analyze_impact(
    db: &Arc<VaziDb>,
    change: &ProposedChange,
    workload: &[String],
) -> Result<ImpactReport> {
    let catalog = db.catalog_snapshot();
    let table_name = change.table();
    let table = catalog.table(table_name).ok_or_else(|| {
        VaziError::new(
            ErrorCode::UndefinedTable,
            format!("impact analysis: table {table_name:?} does not exist"),
        )
    })?;
    let fabric = SchemaCompatibilityFabric::new(db.clone());
    let clients = fabric.clients()?;
    let graph = fabric.dependency_graph()?;

    let mut report = ImpactReport {
        change: change.clone(),
        classification: ImpactClass::Safe,
        affected_clients: Vec::new(),
        affected_queries: Vec::new(),
        affected_views: Vec::new(),
        affected_triggers: Vec::new(),
        affected_indexes: Vec::new(),
        affected_constraints: Vec::new(),
        affected_objects: Vec::new(),
        violating_rows: None,
        findings_en: Vec::new(),
        findings_ar: Vec::new(),
    };
    let mut class = ImpactClass::Safe;
    let finding = |en: String, ar: String, report: &mut ImpactReport| {
        report.findings_en.push(en);
        report.findings_ar.push(ar);
    };

    // Columns referenced by the change (existing ones).
    let mut touched_columns: Vec<String> = Vec::new();
    if let Some(c) = change.column() {
        if !matches!(change, ProposedChange::AddColumn { .. }) {
            touched_columns.push(c.to_string());
        }
    }
    if let ProposedChange::AddConstraint { constraint_sql, .. } = change {
        for col in table.active_columns() {
            if mentions(constraint_sql, &col.name) {
                touched_columns.push(col.name.clone());
            }
        }
    }

    // --- affected registered clients -------------------------------------
    let mut affected: BTreeMap<String, AffectedClient> = BTreeMap::new();
    let mark_client = |id: &str,
                       revision: u64,
                       via: String,
                       breaking: bool,
                       affected: &mut BTreeMap<String, AffectedClient>| {
        let entry = affected.entry(id.to_string()).or_insert(AffectedClient {
            client_id: id.to_string(),
            revision,
            via: Vec::new(),
            breaking: false,
        });
        if !entry.via.contains(&via) {
            entry.via.push(via);
        }
        entry.breaking |= breaking;
    };
    for col_name in &touched_columns {
        let field_id = table.column(col_name).map(|c| c.field_id.0);
        for client_id in graph.dependents_of_column(table_name, col_name, field_id) {
            let revision = clients
                .iter()
                .find(|c| c.id == client_id)
                .map(|c| c.revision)
                .unwrap_or(0);
            // Pinned clients keep serving through the Fabric for
            // rename/retype (identity kept); a drop removes the field
            // from the active shape, so translation fails once their
            // revision retires. Constraint/NOT NULL changes break
            // writers, not readers.
            let breaking = matches!(change, ProposedChange::DropColumn { .. });
            mark_client(
                &client_id,
                revision,
                format!("depends on {table_name}.{col_name}"),
                breaking,
                &mut affected,
            );
        }
    }
    // Shape-sensitive clients: SELECT * / table:* / no declared surface
    // on this table see a different row shape after add/drop/rename.
    if matches!(
        change,
        ProposedChange::AddColumn { .. }
            | ProposedChange::DropColumn { .. }
            | ProposedChange::RenameColumn { .. }
    ) {
        for client in &clients {
            let star_query = client
                .queries
                .iter()
                .any(|q| q.contains('*') && mentions(q, table_name));
            let star_contract = client.contracts.iter().any(|c| {
                c.split_once('.')
                    .map(|(t, col)| t.eq_ignore_ascii_case(table_name) && col == "*")
                    .unwrap_or(false)
            });
            let no_surface = client.queries.is_empty() && client.contracts.is_empty();
            if star_query || star_contract || no_surface {
                mark_client(
                    &client.id,
                    client.revision,
                    format!(
                        "row shape of {table_name} changes ({})",
                        if star_query {
                            "SELECT *"
                        } else if star_contract {
                            "contract table:*"
                        } else {
                            "no declared surface: depends on everything"
                        }
                    ),
                    matches!(change, ProposedChange::DropColumn { .. }),
                    &mut affected,
                );
            }
        }
    }
    report.affected_clients = affected.into_values().collect();

    // --- affected queries (registered + supplied workload) ----------------
    let mut queries: Vec<String> = Vec::new();
    for client in &clients {
        for q in &client.queries {
            queries.push(format!("[{}] {}", client.id, q.trim()));
        }
    }
    for q in workload {
        queries.push(format!("[workload] {}", q.trim()));
    }
    for q in queries {
        let sql = q.split_once("] ").map(|x| x.1).unwrap_or(&q);
        let hit = mentions(sql, table_name)
            && (touched_columns.iter().any(|c| mentions(sql, c))
                || (sql.contains('*')
                    && matches!(
                        change,
                        ProposedChange::AddColumn { .. }
                            | ProposedChange::DropColumn { .. }
                            | ProposedChange::RenameColumn { .. }
                    )));
        if hit && !report.affected_queries.contains(&q) {
            report.affected_queries.push(q);
        }
    }

    // --- catalog objects ---------------------------------------------------
    for view in &catalog.views {
        let hit = mentions(&view.sql, table_name)
            && (touched_columns.iter().any(|c| mentions(&view.sql, c))
                || (view.sql.contains('*')
                    && matches!(
                        change,
                        ProposedChange::AddColumn { .. } | ProposedChange::DropColumn { .. }
                    )));
        if hit {
            report.affected_views.push(view.name.clone());
        }
    }
    for trigger in &catalog.triggers {
        if trigger.table_id != table.id {
            continue;
        }
        let hit = touched_columns.iter().any(|c| {
            mentions(&trigger.body_sql, c)
                || trigger
                    .when_sql
                    .as_deref()
                    .map(|w| mentions(w, c))
                    .unwrap_or(false)
                || trigger
                    .update_columns
                    .iter()
                    .any(|u| u.eq_ignore_ascii_case(c))
        });
        if hit {
            report.affected_triggers.push(trigger.name.clone());
        }
    }
    for col_name in &touched_columns {
        if let Some(col) = table.column(col_name) {
            for index in catalog.indexes_for_table(table.id) {
                if index.field_ids.contains(&col.field_id)
                    || index.include_field_ids.contains(&col.field_id)
                {
                    let label = format!("{} on {table_name}", index.name);
                    if !report.affected_indexes.contains(&label) {
                        report.affected_indexes.push(label);
                    }
                }
            }
            for fk in &table.foreign_keys {
                if fk.columns.contains(&col.field_id) {
                    report
                        .affected_constraints
                        .push(format!("FK {} on {table_name}", fk.name));
                }
            }
            for other in &catalog.tables {
                for fk in &other.foreign_keys {
                    if fk.ref_table_id == table.id && fk.ref_columns.contains(&col.field_id) {
                        report.affected_constraints.push(format!(
                            "FK {} on {} referencing {table_name}.{col_name}",
                            fk.name, other.name
                        ));
                    }
                }
            }
            for check in &table.checks {
                if mentions(&check.expr_sql, col_name) {
                    report
                        .affected_constraints
                        .push(format!("CHECK {} on {table_name}", check.name));
                }
            }
            for other_col in table.active_columns() {
                if let Some(expr) = &other_col.generated_expr {
                    if mentions(expr, col_name) {
                        report
                            .affected_objects
                            .push(format!("generated column {table_name}.{}", other_col.name));
                    }
                }
            }
        }
    }
    for policy in &catalog.policies {
        if policy.table_id == table.id
            && touched_columns.iter().any(|c| {
                policy
                    .using_sql
                    .as_deref()
                    .map(|s| mentions(s, c))
                    .unwrap_or(false)
                    || policy
                        .check_sql
                        .as_deref()
                        .map(|s| mentions(s, c))
                        .unwrap_or(false)
            })
        {
            report
                .affected_objects
                .push(format!("RLS policy {} on {table_name}", policy.name));
        }
    }
    for func in &catalog.functions {
        if mentions(&func.body_sql, table_name)
            && touched_columns.iter().any(|c| mentions(&func.body_sql, c))
        {
            report
                .affected_objects
                .push(format!("function {}", func.name));
        }
    }
    for proc in &catalog.procedures {
        if proc
            .body
            .iter()
            .any(|s| mentions(s, table_name) && touched_columns.iter().any(|c| mentions(s, c)))
        {
            report
                .affected_objects
                .push(format!("procedure {}", proc.name));
        }
    }
    report.affected_constraints.sort();
    report.affected_constraints.dedup();
    report.affected_objects.sort();
    report.affected_objects.dedup();

    // --- classification ----------------------------------------------------
    let any_breaking_client = report.affected_clients.iter().any(|c| c.breaking);
    match change {
        ProposedChange::AddColumn {
            column,
            nullable,
            default_sql,
            ..
        } => {
            if table.column(column).is_some() {
                class.escalate(ImpactClass::Breaking);
                finding(
                    format!("column {table_name}.{column} already exists; the change will fail"),
                    format!("العمود {table_name}.{column} موجود أصلًا؛ سيفشل التغيير"),
                    &mut report,
                );
            } else if !nullable && default_sql.is_none() {
                let rows =
                    scalar_count(db, &format!("SELECT COUNT(*) FROM {table_name}")).unwrap_or(0);
                report.violating_rows = Some(rows);
                class.escalate(if rows > 0 {
                    ImpactClass::Breaking
                } else {
                    ImpactClass::Conditional
                });
                finding(
                    format!(
                        "NOT NULL column without default on a table with {rows} row(s); existing writers that omit it will break"
                    ),
                    format!(
                        "عمود NOT NULL بلا قيمة افتراضية على جدول فيه {rows} صف؛ الكتّاب الحاليون الذين لا يرسلونه سينكسرون"
                    ),
                    &mut report,
                );
            } else if !report.affected_clients.is_empty() {
                class.escalate(ImpactClass::Conditional);
                finding(
                    "additive for named-column clients; SELECT */table:* clients see a wider row shape".into(),
                    "إضافة آمنة لمن يسمّي الأعمدة؛ عملاء SELECT * يرون شكل صف أوسع".into(),
                    &mut report,
                );
            } else {
                finding(
                    "additive column; no registered dependent is affected".into(),
                    "عمود إضافي؛ لا مستهلك مسجَّل يتأثر".into(),
                    &mut report,
                );
            }
        }
        ProposedChange::DropColumn { column, .. } => {
            if table.column(column).is_none() {
                class.escalate(ImpactClass::Breaking);
                finding(
                    format!("column {table_name}.{column} does not exist; the change will fail"),
                    format!("العمود {table_name}.{column} غير موجود؛ سيفشل التغيير"),
                    &mut report,
                );
            } else if any_breaking_client
                || !report.affected_views.is_empty()
                || !report.affected_triggers.is_empty()
                || !report.affected_constraints.is_empty()
            {
                class.escalate(ImpactClass::Breaking);
                finding(
                    "registered dependents / views / triggers / constraints use this column; dropping it breaks them (pinned clients only until their revision retires)".into(),
                    "مستهلكون مسجَّلون / عروض / محفزات / قيود تستخدم هذا العمود؛ حذفه يكسرها".into(),
                    &mut report,
                );
            } else {
                class.escalate(ImpactClass::Conditional);
                finding(
                    "no registered dependent uses this column, but unregistered consumers are invisible to impact analysis and the data becomes unreachable from the active shape (retained slot, exposable)".into(),
                    "لا مستهلك مسجَّل يستخدم هذا العمود، لكن المستهلكين غير المسجَّلين غير مرئيين للتحليل".into(),
                    &mut report,
                );
            }
        }
        ProposedChange::RenameColumn { old, new, .. } => {
            if table.column(old).is_none() || table.column(new).is_some() {
                class.escalate(ImpactClass::Breaking);
                finding(
                    format!("rename {table_name}.{old} -> {new} cannot apply (source missing or target exists)"),
                    format!("إعادة التسمية {table_name}.{old} إلى {new} لا يمكن تطبيقها"),
                    &mut report,
                );
            } else if !report.affected_views.is_empty() || !report.affected_triggers.is_empty() {
                class.escalate(ImpactClass::Breaking);
                finding(
                    "views/triggers store SQL text naming the old column and will fail after the rename (verified engine behaviour); recreate them with the new name".into(),
                    "العروض/المحفزات تخزّن نص SQL بالاسم القديم وستفشل بعد إعادة التسمية".into(),
                    &mut report,
                );
            } else if !report.affected_clients.is_empty() {
                class.escalate(ImpactClass::Conditional);
                finding(
                    "identity is kept (same FieldId): pinned registered clients keep serving / are translated by the Fabric mapper; unpinned name-based consumers must switch to the new name".into(),
                    "الهوية محفوظة (نفس FieldId): العملاء المثبَّتون يستمرون؛ غير المثبَّتين يجب أن ينتقلوا للاسم الجديد".into(),
                    &mut report,
                );
            }
        }
        ProposedChange::RetypeColumn { column, new_ty, .. } => {
            match (table.column(column), parse_type_loose(new_ty)) {
                (None, _) => {
                    class.escalate(ImpactClass::Breaking);
                    finding(
                        format!("column {table_name}.{column} does not exist"),
                        format!("العمود {table_name}.{column} غير موجود"),
                        &mut report,
                    );
                }
                (Some(col), Some(new)) if is_widening(&col.ty, &new) => {
                    class.escalate(ImpactClass::Conditional);
                    finding(
                        format!(
                            "widening {} -> {}: values stay representable, but the revision flags transform_required and pinned clients read through projection/transforms",
                            col.ty.display(),
                            new.display()
                        ),
                        format!(
                            "توسيع {} إلى {}: القيم تبقى قابلة للتمثيل لكن يلزم تحويل دلالي",
                            col.ty.display(),
                            new.display()
                        ),
                        &mut report,
                    );
                }
                (Some(col), Some(new)) => {
                    class.escalate(ImpactClass::Breaking);
                    finding(
                        format!(
                            "narrowing/incompatible {} -> {}: stored values may not convert; prove it on a shadow branch with a transform before activating",
                            col.ty.display(),
                            new.display()
                        ),
                        format!(
                            "تضييق/عدم توافق {} إلى {}: القيم المخزنة قد لا تتحول",
                            col.ty.display(),
                            new.display()
                        ),
                        &mut report,
                    );
                }
                (Some(_), None) => {
                    class.escalate(ImpactClass::Conditional);
                    finding(
                        format!("new type {new_ty:?} not recognized by the loose type parser; classification is conservative"),
                        format!("النوع الجديد {new_ty:?} غير معروف للمحلّل؛ التصنيف متحفظ"),
                        &mut report,
                    );
                }
            }
        }
        ProposedChange::AddConstraint { constraint_sql, .. } => {
            let violations = constraint_violations(db, table_name, constraint_sql);
            report.violating_rows = violations;
            match violations {
                Some(n) if n > 0 => {
                    class.escalate(ImpactClass::Breaking);
                    finding(
                        format!("{n} existing row(s) violate the proposed constraint; adding it will fail until the data is fixed"),
                        format!("{n} صف موجود يخالف القيد المقترح؛ إضافته ستفشل حتى تُصلح البيانات"),
                        &mut report,
                    );
                }
                Some(_) => {
                    class.escalate(ImpactClass::Conditional);
                    finding(
                        "no existing row violates the constraint; writers that would violate it start failing (that is the point, but it is a writer-visible change)".into(),
                        "لا صف موجود يخالف القيد؛ الكتابات المخالفة ستبدأ بالفشل".into(),
                        &mut report,
                    );
                }
                None => {
                    class.escalate(ImpactClass::Conditional);
                    finding(
                        "constraint could not be pre-validated against existing data (unsupported shape); prove it on a shadow branch".into(),
                        "تعذّر التحقق المسبق من القيد ضد البيانات الحالية؛ أثبته على فرع ظل".into(),
                        &mut report,
                    );
                }
            }
        }
        ProposedChange::SetNotNull { column, .. } => {
            let nulls = scalar_count(
                db,
                &format!("SELECT COUNT(*) FROM {table_name} WHERE {column} IS NULL"),
            );
            report.violating_rows = nulls;
            match nulls {
                Some(n) if n > 0 => {
                    class.escalate(ImpactClass::Breaking);
                    finding(
                        format!("{n} existing NULL(s) in {table_name}.{column}; SET NOT NULL will fail / break until backfilled"),
                        format!("{n} قيمة NULL موجودة في {table_name}.{column}؛ فرض NOT NULL سيفشل حتى تُملأ"),
                        &mut report,
                    );
                }
                _ => {
                    class.escalate(ImpactClass::Conditional);
                    finding(
                        "no NULLs today; writers omitting the column start failing".into(),
                        "لا قيم NULL اليوم؛ الكتّاب الذين يحذفون العمود سيبدأون بالفشل".into(),
                        &mut report,
                    );
                }
            }
        }
        ProposedChange::DropNotNull { .. } => {
            finding(
                "relaxing a constraint; readers must tolerate NULLs they may not expect".into(),
                "تخفيف قيد؛ القرّاء يجب أن يتحملوا قيم NULL".into(),
                &mut report,
            );
            if !report.affected_clients.is_empty() {
                class.escalate(ImpactClass::Conditional);
            }
        }
    }
    if any_breaking_client {
        class.escalate(ImpactClass::Breaking);
    }
    report.classification = class;
    Ok(report)
}

/// Count existing rows violating a proposed CHECK / UNIQUE / FK
/// constraint body, when its shape is pre-validatable. `None` =
/// cannot pre-validate (never silently reported as zero).
fn constraint_violations(db: &Arc<VaziDb>, table: &str, body: &str) -> Option<u64> {
    let upper = body.to_ascii_uppercase();
    if upper.starts_with("CHECK") {
        let start = body.find('(')?;
        let end = body.rfind(')')?;
        if end <= start {
            return None;
        }
        let expr = &body[start + 1..end];
        return scalar_count(
            db,
            &format!("SELECT COUNT(*) FROM {table} WHERE NOT ({expr})"),
        );
    }
    if upper.starts_with("UNIQUE") {
        let start = body.find('(')?;
        let end = body.rfind(')')?;
        let cols: Vec<&str> = body[start + 1..end]
            .split(',')
            .map(|c| c.trim())
            .filter(|c| !c.is_empty())
            .collect();
        if cols.is_empty() {
            return None;
        }
        let col_list = cols.join(", ");
        let not_null = cols
            .iter()
            .map(|c| format!("{c} IS NOT NULL"))
            .collect::<Vec<_>>()
            .join(" AND ");
        // FROM-subqueries are unsupported; count duplicate groups
        // from the GROUP BY result directly.
        let mut session = db.session();
        let result = session.execute(
            &format!(
                "SELECT {col_list}, COUNT(*) FROM {table} WHERE {not_null} GROUP BY {col_list} HAVING COUNT(*) > 1"
            ),
            &[],
        );
        session.disconnect();
        return result.ok().map(|r| r.rows.len() as u64);
    }
    if upper.starts_with("FOREIGN KEY") {
        // FOREIGN KEY (cols) REFERENCES ref (refcols)
        let toks = identifier_tokens(body);
        let words: Vec<String> = toks
            .iter()
            .map(|(_, _, t)| t.to_ascii_uppercase())
            .collect();
        let ref_pos = words.iter().position(|w| w == "REFERENCES")?;
        let ref_table = toks.get(ref_pos + 1)?.2.clone();
        let child_cols: Vec<String> = {
            let start = body.find('(')?;
            let end = body.find(')')?;
            body[start + 1..end]
                .split(',')
                .map(|c| c.trim().to_string())
                .collect()
        };
        let ref_cols: Vec<String> = {
            let after = &body[body.to_ascii_uppercase().find("REFERENCES")?..];
            let start = after.find('(')?;
            let end = after.rfind(')')?;
            after[start + 1..end]
                .split(',')
                .map(|c| c.trim().to_string())
                .collect()
        };
        if child_cols.len() != ref_cols.len() || child_cols.is_empty() {
            return None;
        }
        let join_cond = child_cols
            .iter()
            .zip(&ref_cols)
            .map(|(c, r)| format!("p.{r} = c.{c}"))
            .collect::<Vec<_>>()
            .join(" AND ");
        let not_null = child_cols
            .iter()
            .map(|c| format!("c.{c} IS NOT NULL"))
            .collect::<Vec<_>>()
            .join(" AND ");
        return scalar_count(
            db,
            &format!(
                "SELECT COUNT(*) FROM {table} c WHERE {not_null} AND NOT EXISTS (SELECT 1 FROM {ref_table} p WHERE {join_cond})"
            ),
        );
    }
    None
}

// ---------------------------------------------------------------------------
// 2. Migration planning (expand -> backfill -> contract -> verify)
// ---------------------------------------------------------------------------

/// Phase of one planned migration step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum PlanPhase {
    Expand,
    Backfill,
    Contract,
    Verify,
}

impl PlanPhase {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Expand => "expand",
            Self::Backfill => "backfill",
            Self::Contract => "contract",
            Self::Verify => "verify",
        }
    }
    pub fn as_str_ar(&self) -> &'static str {
        match self {
            Self::Expand => "توسيع",
            Self::Backfill => "ملء",
            Self::Contract => "تقليص",
            Self::Verify => "تحقق",
        }
    }
}

/// One ordered, validated migration step.
#[derive(Debug, Clone, PartialEq)]
pub struct PlanStep {
    pub phase: PlanPhase,
    /// SQL to execute, or `None` for an operator/verify note step.
    pub sql: Option<String>,
    /// Read-only validation query run after the step in a dry-run;
    /// must succeed (any result) for the step to count as validated.
    pub validation_sql: Option<String>,
    pub description_en: String,
    pub description_ar: String,
    pub safety_en: String,
}

/// An ordered migration plan generated from a revision diff.
#[derive(Debug, Clone, PartialEq)]
pub struct MigrationPlan {
    pub from_revision: u64,
    pub to_revision: u64,
    pub steps: Vec<PlanStep>,
    pub diff_lines: Vec<String>,
}

impl MigrationPlan {
    pub fn render(&self) -> String {
        let mut lines = vec![format!(
            "migration plan revision {} -> {} ({} step(s), expand -> backfill -> contract -> verify)",
            self.from_revision,
            self.to_revision,
            self.steps.len()
        )];
        lines.push(format!(
            "خطة ترحيل من النسخة {} إلى {} ({} خطوة)",
            self.from_revision,
            self.to_revision,
            self.steps.len()
        ));
        for line in &self.diff_lines {
            lines.push(format!("  diff: {line}"));
        }
        for (i, step) in self.steps.iter().enumerate() {
            lines.push(format!(
                "  {}. [{} / {}] {}",
                i + 1,
                step.phase.as_str(),
                step.phase.as_str_ar(),
                step.description_en
            ));
            if let Some(sql) = &step.sql {
                lines.push(format!("     sql: {sql}"));
            }
            if let Some(v) = &step.validation_sql {
                lines.push(format!("     validate: {v}"));
            }
            lines.push(format!("     safety: {}", step.safety_en));
        }
        lines.join("\n")
    }
    pub fn to_json(&self) -> String {
        let steps: Vec<String> = self
            .steps
            .iter()
            .map(|s| {
                format!(
                    "{{\"phase\":{},\"sql\":{},\"validation_sql\":{},\"description_en\":{},\"description_ar\":{},\"safety_en\":{}}}",
                    json_escape(s.phase.as_str()),
                    s.sql.as_deref().map(json_escape).unwrap_or_else(|| "null".into()),
                    s.validation_sql
                        .as_deref()
                        .map(json_escape)
                        .unwrap_or_else(|| "null".into()),
                    json_escape(&s.description_en),
                    json_escape(&s.description_ar),
                    json_escape(&s.safety_en)
                )
            })
            .collect();
        format!(
            "{{\"from_revision\":{},\"to_revision\":{},\"steps\":[{}]}}",
            self.from_revision,
            self.to_revision,
            steps.join(",")
        )
    }
    /// The executable SQL statements, in order (for Gate/shadow use).
    pub fn sql_statements(&self) -> Vec<String> {
        self.steps.iter().filter_map(|s| s.sql.clone()).collect()
    }
}

fn value_literal(v: &Value) -> Option<String> {
    match v {
        Value::Null => Some("NULL".into()),
        Value::Bool(b) => Some(if *b { "TRUE" } else { "FALSE" }.into()),
        Value::Int64(n) => Some(n.to_string()),
        Value::Float64(f) if f.is_finite() => Some(format!("{f}")),
        Value::Text(s) => Some(format!("'{}'", s.replace('\'', "''"))),
        _ => None,
    }
}

fn column_ddl(field: &vazi_schema::FieldSnapshot, force_nullable: bool) -> String {
    let mut ddl = format!("{} {}", field.name, field.ty.display());
    if field.primary_key {
        ddl.push_str(" PRIMARY KEY");
    } else if !field.nullable && !force_nullable {
        ddl.push_str(" NOT NULL");
    }
    if field.unique && !field.primary_key {
        ddl.push_str(" UNIQUE");
    }
    if let Some(default) = &field.default {
        if let Some(lit) = value_literal(default) {
            ddl.push_str(&format!(" DEFAULT {lit}"));
        }
    }
    ddl
}

/// Generate an ordered expand → backfill → contract → verify plan from
/// the stable-identity diff between two revisions of this database.
///
/// Ordering rules (each step validated in [`dry_run_plan`]):
/// added tables/columns first (columns added nullable even when the
/// target is NOT NULL), then backfills (defaults / NOT NULL
/// preparation / type-conversion checks), then contract steps
/// (SET NOT NULL, renames, retypes, drops — destructive steps last,
/// after everything that could still need the old shape), then
/// verification queries. Renames/retypes keep FieldId identity in
/// Vazi, so pinned clients keep serving; they are still placed in the
/// contract phase because unpinned name-based consumers and stored
/// view/trigger SQL must be switched first (see impact analysis).
pub fn plan_migration(
    db: &Arc<VaziDb>,
    from_revision: u64,
    to_revision: u64,
) -> Result<MigrationPlan> {
    let from = db.schema_revision(RevisionId(from_revision))?;
    let to = db.schema_revision(RevisionId(to_revision))?;
    let diff = vazi_schema::diff_revisions(&from, &to);
    let mut expand: Vec<PlanStep> = Vec::new();
    let mut backfill: Vec<PlanStep> = Vec::new();
    let mut contract: Vec<PlanStep> = Vec::new();
    let mut verify: Vec<PlanStep> = Vec::new();

    // Expand: new tables (full target shape), then new columns nullable.
    for (table_id, name) in &diff.added_tables {
        if let Some(table) = to.table_by_id(*table_id) {
            let cols: Vec<String> = table
                .active_fields()
                .iter()
                .map(|f| column_ddl(f, false))
                .collect();
            expand.push(PlanStep {
                phase: PlanPhase::Expand,
                sql: Some(format!("CREATE TABLE {name} ({})", cols.join(", "))),
                validation_sql: Some(format!("SELECT COUNT(*) FROM {name}")),
                description_en: format!("create new table {name}"),
                description_ar: format!("إنشاء جدول جديد {name}"),
                safety_en: "additive; no existing consumer is affected".into(),
            });
        }
    }
    for field in &diff.added_fields {
        if diff
            .added_tables
            .iter()
            .any(|(_, n)| n == &field.table_name)
        {
            continue; // created with the table above
        }
        let target = to
            .table_by_id(field.table_id)
            .and_then(|t| t.field(field.field_id));
        let (nullable, default) = target
            .map(|f| (f.nullable, f.default.clone()))
            .unwrap_or((true, None));
        let default_sql = default.as_ref().and_then(value_literal);
        expand.push(PlanStep {
            phase: PlanPhase::Expand,
            sql: Some(format!(
                "ALTER TABLE {} ADD COLUMN {} {}{}",
                field.table_name,
                field.name,
                field.ty.display(),
                default_sql
                    .as_ref()
                    .map(|d| format!(" DEFAULT {d}"))
                    .unwrap_or_default()
            )),
            validation_sql: Some(format!(
                "SELECT COUNT(*) FROM {} WHERE {} IS NULL",
                field.table_name, field.name
            )),
            description_en: format!(
                "add column {}.{} {} (nullable first)",
                field.table_name,
                field.name,
                field.ty.display()
            ),
            description_ar: format!(
                "إضافة عمود {}.{} (قابل للفراغ أولًا)",
                field.table_name, field.name
            ),
            safety_en: "expand step: old writers keep working, old readers ignore the new column"
                .into(),
        });
        if let Some(lit) = &default_sql {
            backfill.push(PlanStep {
                phase: PlanPhase::Backfill,
                sql: Some(format!(
                    "UPDATE {} SET {} = {lit} WHERE {} IS NULL",
                    field.table_name, field.name, field.name
                )),
                validation_sql: Some(format!(
                    "SELECT COUNT(*) FROM {} WHERE {} IS NULL",
                    field.table_name, field.name
                )),
                description_en: format!(
                    "backfill {}.{} with its default where NULL",
                    field.table_name, field.name
                ),
                description_ar: format!(
                    "ملء {}.{} بالقيمة الافتراضية حيث هو فارغ",
                    field.table_name, field.name
                ),
                safety_en: "idempotent; only NULL rows are touched".into(),
            });
        }
        if !nullable {
            contract.push(PlanStep {
                phase: PlanPhase::Contract,
                sql: Some(format!(
                    "ALTER TABLE {} ALTER COLUMN {} SET NOT NULL",
                    field.table_name, field.name
                )),
                validation_sql: Some(format!(
                    "SELECT COUNT(*) FROM {} WHERE {} IS NULL",
                    field.table_name, field.name
                )),
                description_en: format!("enforce NOT NULL on {}.{}", field.table_name, field.name),
                description_ar: format!("فرض NOT NULL على {}.{}", field.table_name, field.name),
                safety_en: "only after backfill; fails loudly if NULLs remain".into(),
            });
        }
    }
    // Backfill: type-change conversion proof (count rows; conversion
    // itself is the contract-phase retype / a semantic transform).
    for tc in &diff.type_changed_fields {
        backfill.push(PlanStep {
            phase: PlanPhase::Backfill,
            sql: None,
            validation_sql: Some(format!(
                "SELECT COUNT(*) FROM {} WHERE {} IS NOT NULL",
                tc.table_name, tc.name
            )),
            description_en: format!(
                "prove {}.{} values convert {} -> {} (shadow branch + transform if lossy)",
                tc.table_name,
                tc.name,
                tc.old_ty.display(),
                tc.new_ty.display()
            ),
            description_ar: format!(
                "إثبات تحويل قيم {}.{} من {} إلى {}",
                tc.table_name,
                tc.name,
                tc.old_ty.display(),
                tc.new_ty.display()
            ),
            safety_en: "no data rewritten in this step; conversion is proven before it is applied"
                .into(),
        });
    }
    // Contract: renames, retypes, nullability, drops (destructive last).
    for renamed in &diff.renamed_fields {
        contract.push(PlanStep {
            phase: PlanPhase::Contract,
            sql: Some(format!(
                "ALTER TABLE {} RENAME COLUMN {} TO {}",
                renamed.table_name, renamed.old_name, renamed.new_name
            )),
            validation_sql: Some(format!(
                "SELECT COUNT(*) FROM {} WHERE {} IS NOT NULL",
                renamed.table_name, renamed.new_name
            )),
            description_en: format!(
                "rename {}.{} to {} (identity kept)",
                renamed.table_name, renamed.old_name, renamed.new_name
            ),
            description_ar: format!(
                "إعادة تسمية {}.{} إلى {} (الهوية محفوظة)",
                renamed.table_name, renamed.old_name, renamed.new_name
            ),
            safety_en: "pinned clients keep serving by FieldId; switch unpinned consumers and view/trigger SQL first".into(),
        });
    }
    for (table_id, old, new) in &diff.renamed_tables {
        let _ = table_id;
        contract.push(PlanStep {
            phase: PlanPhase::Contract,
            sql: Some(format!("ALTER TABLE {old} RENAME TO {new}")),
            validation_sql: Some(format!("SELECT COUNT(*) FROM {new}")),
            description_en: format!("rename table {old} to {new} (identity kept)"),
            description_ar: format!("إعادة تسمية جدول {old} إلى {new}"),
            safety_en: "pinned clients keep serving by TableId; switch unpinned consumers first"
                .into(),
        });
    }
    for tc in &diff.type_changed_fields {
        contract.push(PlanStep {
            phase: PlanPhase::Contract,
            sql: Some(format!(
                "ALTER TABLE {} ALTER COLUMN {} TYPE {}",
                tc.table_name,
                tc.name,
                tc.new_ty.display()
            )),
            validation_sql: Some(format!(
                "SELECT COUNT(*) FROM {} WHERE {} IS NOT NULL",
                tc.table_name, tc.name
            )),
            description_en: format!(
                "retype {}.{} {} -> {} (identity kept, transform_required)",
                tc.table_name,
                tc.name,
                tc.old_ty.display(),
                tc.new_ty.display()
            ),
            description_ar: format!(
                "تغيير نوع {}.{} من {} إلى {}",
                tc.table_name,
                tc.name,
                tc.old_ty.display(),
                tc.new_ty.display()
            ),
            safety_en: "stored values are not rewritten by the retype; reads go through projection/transforms".into(),
        });
    }
    for field in &diff.nullable_changed_fields {
        let target_nullable = to
            .table_by_id(field.table_id)
            .and_then(|t| t.field(field.field_id))
            .map(|f| f.nullable)
            .unwrap_or(true);
        if diff
            .added_fields
            .iter()
            .any(|f| f.field_id == field.field_id)
        {
            continue;
        }
        contract.push(PlanStep {
            phase: PlanPhase::Contract,
            sql: Some(format!(
                "ALTER TABLE {} ALTER COLUMN {} {}",
                field.table_name,
                field.name,
                if target_nullable {
                    "DROP NOT NULL"
                } else {
                    "SET NOT NULL"
                }
            )),
            validation_sql: Some(format!(
                "SELECT COUNT(*) FROM {} WHERE {} IS NULL",
                field.table_name, field.name
            )),
            description_en: format!(
                "{} NOT NULL on {}.{}",
                if target_nullable { "drop" } else { "set" },
                field.table_name,
                field.name
            ),
            description_ar: format!("تغيير NOT NULL على {}.{}", field.table_name, field.name),
            safety_en: "SET NOT NULL fails loudly while NULLs remain; backfill first".into(),
        });
    }
    for field in &diff.removed_fields {
        if diff
            .removed_tables
            .iter()
            .any(|(_, n)| n == &field.table_name)
        {
            continue;
        }
        contract.push(PlanStep {
            phase: PlanPhase::Contract,
            sql: Some(format!(
                "ALTER TABLE {} DROP COLUMN {}",
                field.table_name, field.name
            )),
            validation_sql: Some(format!("SELECT COUNT(*) FROM {}", field.table_name)),
            description_en: format!("drop column {}.{} (retained slot)", field.table_name, field.name),
            description_ar: format!("حذف عمود {}.{}", field.table_name, field.name),
            safety_en: "destructive step last: only after dependents migrated (impact analysis + retirement guard); slot retained and exposable".into(),
        });
    }
    for (_, name) in &diff.removed_tables {
        contract.push(PlanStep {
            phase: PlanPhase::Contract,
            sql: Some(format!("DROP TABLE {name}")),
            validation_sql: None,
            description_en: format!("drop table {name}"),
            description_ar: format!("حذف جدول {name}"),
            safety_en: "destructive step last; snapshot first (auto-rollback keeps one)".into(),
        });
    }
    // Verify: row counts of every surviving target table.
    for table in to.tables.iter().filter(|t| !t.retired) {
        verify.push(PlanStep {
            phase: PlanPhase::Verify,
            sql: None,
            validation_sql: Some(format!("SELECT COUNT(*) FROM {}", table.name)),
            description_en: format!("verify table {} is readable with target shape", table.name),
            description_ar: format!("التحقق أن جدول {} قابل للقراءة بالشكل المستهدف", table.name),
            safety_en: "read-only".into(),
        });
    }

    let mut steps = expand;
    steps.extend(backfill);
    steps.extend(contract);
    steps.extend(verify);
    Ok(MigrationPlan {
        from_revision,
        to_revision,
        steps,
        diff_lines: diff.describe(),
    })
}

/// Per-step outcome of a plan dry-run.
#[derive(Debug, Clone, PartialEq)]
pub struct PlanStepResult {
    pub index: usize,
    pub phase: PlanPhase,
    pub description_en: String,
    /// executed | already_satisfied | validated | failed
    pub outcome: String,
    pub detail: String,
}

/// Result of dry-running a plan on a shadow branch.
#[derive(Debug, Clone, PartialEq)]
pub struct PlanDryRunReport {
    pub from_revision: u64,
    pub to_revision: u64,
    pub steps: Vec<PlanStepResult>,
    pub shape_matches_target: bool,
    pub shape_differences: Vec<String>,
    pub passed: bool,
}

impl PlanDryRunReport {
    pub fn render(&self) -> String {
        let mut lines = vec![format!(
            "plan dry-run revision {} -> {}: {} (shape matches target: {})",
            self.from_revision,
            self.to_revision,
            if self.passed { "PASSED" } else { "FAILED" },
            self.shape_matches_target
        )];
        for s in &self.steps {
            lines.push(format!(
                "  {}. [{}] {} -> {} {}",
                s.index + 1,
                s.phase.as_str(),
                s.description_en,
                s.outcome,
                if s.detail.is_empty() {
                    String::new()
                } else {
                    format!("({})", s.detail)
                }
            ));
        }
        for d in &self.shape_differences {
            lines.push(format!("  shape difference: {d}"));
        }
        lines.join("\n")
    }
    pub fn to_json(&self) -> String {
        let steps: Vec<String> = self
            .steps
            .iter()
            .map(|s| {
                format!(
                    "{{\"index\":{},\"phase\":{},\"description_en\":{},\"outcome\":{},\"detail\":{}}}",
                    s.index,
                    json_escape(s.phase.as_str()),
                    json_escape(&s.description_en),
                    json_escape(&s.outcome),
                    json_escape(&s.detail)
                )
            })
            .collect();
        format!(
            "{{\"from_revision\":{},\"to_revision\":{},\"passed\":{},\"shape_matches_target\":{},\"steps\":[{}],\"shape_differences\":[{}]}}",
            self.from_revision,
            self.to_revision,
            self.passed,
            self.shape_matches_target,
            steps.join(","),
            self.shape_differences
                .iter()
                .map(|d| json_escape(d))
                .collect::<Vec<_>>()
                .join(",")
        )
    }
}

/// Is this step's SQL already satisfied by the branch's current shape?
/// (Convergence: a dry-run forked from a database that already moved
/// past `from` validates instead of failing on re-apply.)
fn step_already_satisfied(branch: &Arc<VaziDb>, sql: &str) -> bool {
    let Ok(change) = parse_proposed_change(sql) else {
        // CREATE TABLE / DROP TABLE / UPDATE backfill.
        let upper = sql.to_ascii_uppercase();
        let catalog = branch.catalog_snapshot();
        if upper.starts_with("CREATE TABLE") {
            let name = identifier_tokens(sql).get(2).map(|t| t.2.clone());
            return name.map(|n| catalog.table(&n).is_some()).unwrap_or(false);
        }
        if upper.starts_with("DROP TABLE") {
            let name = identifier_tokens(sql).get(2).map(|t| t.2.clone());
            return name.map(|n| catalog.table(&n).is_none()).unwrap_or(false);
        }
        return false;
    };
    let catalog = branch.catalog_snapshot();
    let Some(table) = catalog.table(change.table()) else {
        return matches!(change, ProposedChange::DropColumn { .. });
    };
    match &change {
        ProposedChange::AddColumn { column, ty, .. } => table
            .column(column)
            .map(|c| parse_type_loose(ty).map(|t| t == c.ty).unwrap_or(true))
            .unwrap_or(false),
        ProposedChange::DropColumn { column, .. } => table.column(column).is_none(),
        ProposedChange::RenameColumn { old, new, .. } => {
            table.column(old).is_none() && table.column(new).is_some()
        }
        ProposedChange::RetypeColumn { column, new_ty, .. } => table
            .column(column)
            .map(|c| parse_type_loose(new_ty).map(|t| t == c.ty).unwrap_or(false))
            .unwrap_or(false),
        ProposedChange::SetNotNull { column, .. } => {
            table.column(column).map(|c| !c.nullable).unwrap_or(false)
        }
        ProposedChange::DropNotNull { column, .. } => {
            table.column(column).map(|c| c.nullable).unwrap_or(false)
        }
        ProposedChange::AddConstraint { .. } => false,
    }
}

fn shape_differences(branch: &Arc<VaziDb>, target: &vazi_schema::SchemaRevision) -> Vec<String> {
    let catalog = branch.catalog_snapshot();
    let mut diffs = Vec::new();
    for table in target.tables.iter().filter(|t| !t.retired) {
        match catalog.table(&table.name) {
            None => diffs.push(format!("table {} missing", table.name)),
            Some(current) => {
                for field in table.active_fields() {
                    match current.column(&field.name) {
                        None => diffs.push(format!("column {}.{} missing", table.name, field.name)),
                        Some(col) => {
                            if col.ty != field.ty {
                                diffs.push(format!(
                                    "column {}.{} type {} != target {}",
                                    table.name,
                                    field.name,
                                    col.ty.display(),
                                    field.ty.display()
                                ));
                            }
                            if col.nullable != field.nullable && !field.primary_key {
                                diffs.push(format!(
                                    "column {}.{} nullable={} != target {}",
                                    table.name, field.name, col.nullable, field.nullable
                                ));
                            }
                        }
                    }
                }
                for col in current.active_columns() {
                    if !table
                        .active_fields()
                        .iter()
                        .any(|f| f.name.eq_ignore_ascii_case(&col.name))
                    {
                        diffs.push(format!(
                            "extra column {}.{} not in target",
                            table.name, col.name
                        ));
                    }
                }
            }
        }
    }
    diffs
}

/// Dry-run `plan` on a CoW shadow fork of `db`: execute each step in
/// order (skipping steps already satisfied), run each step's
/// validation query, then compare the branch shape with the plan's
/// target revision shape (by name/type/nullability — branch-local
/// FieldIds legitimately differ). The real database is untouched and
/// the branch is discarded. `target` is the target revision snapshot
/// (from the database the plan was generated on, which may differ
/// from `db` when proving a plan against a fresh copy).
pub fn dry_run_plan_on(
    db: &Arc<VaziDb>,
    plan: &MigrationPlan,
    target: &vazi_schema::SchemaRevision,
) -> Result<PlanDryRunReport> {
    // Counter: parallel dry-runs starting in the same microsecond
    // must not share (and discard) one branch directory.
    static BRANCH_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let branch_dir: PathBuf = std::env::temp_dir().join(format!(
        "vazi-plan-dryrun-{}-{}-{}-{}",
        plan.to_revision,
        std::process::id(),
        now_micros(),
        BRANCH_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    db.fork_branch(&branch_dir)?;
    let result = (|| -> Result<PlanDryRunReport> {
        let branch = VaziDb::open(&branch_dir)?;
        let mut step_results = Vec::new();
        let mut passed = true;
        for (index, step) in plan.steps.iter().enumerate() {
            let (outcome, detail) = match &step.sql {
                Some(sql) if step_already_satisfied(&branch, sql) => {
                    ("already_satisfied".to_string(), String::new())
                }
                Some(sql) => {
                    let mut session = branch.session();
                    let r = session.execute(sql, &[]);
                    session.disconnect();
                    match r {
                        Ok(_) => ("executed".to_string(), String::new()),
                        Err(e) => {
                            passed = false;
                            ("failed".to_string(), e.message)
                        }
                    }
                }
                None => ("validated".to_string(), String::new()),
            };
            let (outcome, detail) = if outcome != "failed" {
                if let Some(validation) = &step.validation_sql {
                    let mut session = branch.session();
                    let r = session.execute(validation, &[]);
                    session.disconnect();
                    match r {
                        Ok(_) => (outcome, detail),
                        Err(e) => {
                            passed = false;
                            (
                                "failed".to_string(),
                                format!("validation {validation:?} failed: {}", e.message),
                            )
                        }
                    }
                } else {
                    (outcome, detail)
                }
            } else {
                (outcome, detail)
            };
            step_results.push(PlanStepResult {
                index,
                phase: step.phase,
                description_en: step.description_en.clone(),
                outcome,
                detail,
            });
        }
        let differences = shape_differences(&branch, target);
        let shape_matches = differences.is_empty();
        Ok(PlanDryRunReport {
            from_revision: plan.from_revision,
            to_revision: plan.to_revision,
            steps: step_results,
            shape_matches_target: shape_matches,
            shape_differences: differences,
            passed: passed && shape_matches,
        })
    })();
    let _ = discard_branch(&branch_dir);
    result
}

/// Dry-run a plan generated from this same database.
pub fn dry_run_plan(db: &Arc<VaziDb>, plan: &MigrationPlan) -> Result<PlanDryRunReport> {
    let target = db.schema_revision(RevisionId(plan.to_revision))?;
    dry_run_plan_on(db, plan, &target)
}

// ---------------------------------------------------------------------------
// 3. Shadow migration + 4. Auto-rollback
// ---------------------------------------------------------------------------

/// Shadow-migration report: impact analysis (when a structured change
/// was supplied) + Gate branch evidence. The real database is
/// untouched by producing this report.
#[derive(Debug, Clone, PartialEq)]
pub struct ShadowReport {
    pub evidence: EvidenceReport,
    pub impact: Option<ImpactReport>,
    /// True only when the shadow proof passed. Activation additionally
    /// requires a recorded approval (Coordinator/Gate path) — there is
    /// no shadow path that skips approval.
    pub ready_for_approval: bool,
    pub detail_en: String,
    pub detail_ar: String,
}

impl ShadowReport {
    pub fn render(&self) -> String {
        let mut lines = vec![self.detail_en.clone(), self.detail_ar.clone()];
        if let Some(impact) = &self.impact {
            lines.push(impact.render());
        }
        lines.push(self.evidence.render());
        lines.join("\n")
    }
    pub fn to_json(&self) -> String {
        format!(
            "{{\"ready_for_approval\":{},\"detail_en\":{},\"detail_ar\":{},\"impact\":{},\"evidence\":{}}}",
            self.ready_for_approval,
            json_escape(&self.detail_en),
            json_escape(&self.detail_ar),
            self.impact
                .as_ref()
                .map(|i| i.to_json())
                .unwrap_or_else(|| "null".into()),
            self.evidence.to_json()
        )
    }
}

/// Run a shadow migration: analyze impact (if `proposed` is given),
/// then prove the change on a shadow CoW branch via the Verified
/// Evolution Gate (recorded-workload replay, result/perf comparison,
/// integrity, compatibility validator). Nothing is applied to the
/// real database; activation afterwards goes through
/// [`activate_shadow`] / the Coordinator, which requires approval.
pub fn shadow_migration(
    db: &Arc<VaziDb>,
    request: &GateRequest,
    proposed: Option<&ProposedChange>,
) -> Result<ShadowReport> {
    let coordinator = EvolutionCoordinator::new(db.clone());
    let workload_sql: Vec<String> = coordinator
        .gate()
        .effective_workload(request)?
        .iter()
        .map(|q| q.sql.clone())
        .collect();
    let impact = match proposed {
        Some(change) => Some(analyze_impact(db, change, &workload_sql)?),
        None => None,
    };
    let evidence = coordinator.submit_gate(request)?;
    let ready = evidence.passed;
    Ok(ShadowReport {
        detail_en: format!(
            "shadow migration {}: {} on shadow branch ({} broken, {} changed, perf ratio {}); real database untouched{}",
            request.id,
            if ready { "PASSED" } else { "BLOCKED" },
            evidence.broken(),
            evidence.changed(),
            evidence
                .perf_ratio
                .map(|r| format!("{r:.2}x"))
                .unwrap_or_else(|| "n/a".into()),
            if ready {
                "; approve the evidence, then activate via the coordinator"
            } else {
                "; activation refused (fail-closed)"
            }
        ),
        detail_ar: format!(
            "ترحيل الظل {}: {} على فرع الظل؛ قاعدة البيانات الحقيقية لم تُمس",
            request.id,
            if ready { "ناجح" } else { "ممنوع" }
        ),
        evidence,
        impact,
        ready_for_approval: ready,
    })
}

/// Post-activation verification specification.
#[derive(Debug, Clone, PartialEq)]
pub struct VerificationSpec {
    /// Workload replayed before and after activation and compared
    /// exactly. Empty = registered clients' queries (pinned), like
    /// the Gate.
    pub workload: Vec<WorkloadQuery>,
    /// Assertion SELECTs: each must return one truthy cell
    /// (TRUE / non-zero number / 'true') after activation.
    pub assertions: Vec<String>,
    pub max_broken_queries: usize,
    pub max_changed_queries: usize,
    pub max_new_integrity_violations: usize,
    pub require_validator_ok: bool,
    /// Keep the pre-activation snapshot even on success (default:
    /// discard it; it is always kept when rollback does not verify).
    pub keep_snapshot: bool,
}

impl Default for VerificationSpec {
    fn default() -> Self {
        Self {
            workload: Vec::new(),
            assertions: Vec::new(),
            max_broken_queries: 0,
            max_changed_queries: 0,
            max_new_integrity_violations: 0,
            require_validator_ok: true,
            keep_snapshot: false,
        }
    }
}

/// Outcome of one verification pass.
#[derive(Debug, Clone, PartialEq)]
pub struct VerificationReport {
    pub passed: bool,
    pub failures_en: Vec<String>,
    pub failures_ar: Vec<String>,
    pub broken_queries: usize,
    pub changed_queries: usize,
    pub integrity_violations_before: usize,
    pub integrity_violations_after: usize,
    pub validator_ok: bool,
    pub assertions_passed: usize,
    pub assertions_total: usize,
}

impl VerificationReport {
    pub fn render(&self) -> String {
        let mut lines = vec![format!(
            "verification: {} (broken {}, changed {}, integrity {} -> {}, validator {}, assertions {}/{})",
            if self.passed { "PASSED" } else { "FAILED" },
            self.broken_queries,
            self.changed_queries,
            self.integrity_violations_before,
            self.integrity_violations_after,
            if self.validator_ok { "ok" } else { "FAILED" },
            self.assertions_passed,
            self.assertions_total
        )];
        for f in &self.failures_en {
            lines.push(format!("  - {f}"));
        }
        for f in &self.failures_ar {
            lines.push(format!("  - {f}"));
        }
        lines.join("\n")
    }
}

/// Result of an activation attempt with auto-rollback.
#[derive(Debug, Clone, PartialEq)]
pub struct ActivationReport {
    pub evidence_id: String,
    /// The change is live and verification passed.
    pub activated: bool,
    /// Verification failed and the database was rolled back to the
    /// pre-activation snapshot (schema shape + data), verified.
    pub rolled_back: bool,
    pub baseline_revision: Option<u64>,
    pub active_revision_after: Option<u64>,
    pub snapshot_path: String,
    pub snapshot_kept: bool,
    pub verification: VerificationReport,
    pub rollback_steps: Vec<String>,
    pub rollback_verification: Option<VerificationReport>,
    pub detail_en: String,
    pub detail_ar: String,
}

impl ActivationReport {
    pub fn render(&self) -> String {
        let mut lines = vec![
            self.detail_en.clone(),
            self.detail_ar.clone(),
            self.verification.render(),
        ];
        for step in &self.rollback_steps {
            lines.push(format!("  rollback: {step}"));
        }
        if let Some(v) = &self.rollback_verification {
            lines.push(format!("rollback {}", v.render()));
        }
        lines.push(format!(
            "snapshot: {} ({})",
            self.snapshot_path,
            if self.snapshot_kept {
                "kept"
            } else {
                "discarded"
            }
        ));
        lines.join("\n")
    }
    pub fn to_json(&self) -> String {
        format!(
            "{{\"evidence_id\":{},\"activated\":{},\"rolled_back\":{},\"baseline_revision\":{},\"active_revision_after\":{},\"snapshot_path\":{},\"snapshot_kept\":{},\"verification_passed\":{},\"rollback_steps\":[{}],\"detail_en\":{},\"detail_ar\":{}}}",
            json_escape(&self.evidence_id),
            self.activated,
            self.rolled_back,
            self.baseline_revision
                .map(|r| r.to_string())
                .unwrap_or_else(|| "null".into()),
            self.active_revision_after
                .map(|r| r.to_string())
                .unwrap_or_else(|| "null".into()),
            json_escape(&self.snapshot_path),
            self.snapshot_kept,
            self.verification.passed,
            self.rollback_steps
                .iter()
                .map(|s| json_escape(s))
                .collect::<Vec<_>>()
                .join(","),
            json_escape(&self.detail_en),
            json_escape(&self.detail_ar)
        )
    }
}

type QueryOutcome = std::result::Result<(Vec<String>, Vec<Vec<Value>>), String>;

fn run_workload(db: &Arc<VaziDb>, workload: &[WorkloadQuery]) -> Vec<QueryOutcome> {
    // Reuse the Gate's semantics via the Fabric mapper for pinned
    // queries is not directly exposed; replicate its contract:
    // pinned session, mapper translation if the revision retired,
    // active session otherwise. SELECT-only (others are errors here
    // and counted broken only if they worked before).
    workload
        .iter()
        .map(|q| {
            let is_select = vazi_sql::parse_all(q.sql.trim().trim_end_matches(';'))
                .map(|s| s.len() == 1 && matches!(s[0], vazi_sql::Statement::Select(_)))
                .unwrap_or(false);
            if !is_select {
                return Err("replay is read-only (SELECT only)".to_string());
            }
            let result = match q.revision {
                Some(revision) => {
                    let options = vazi_sql::ConnectOptions::new(
                        q.client_id.as_deref().unwrap_or("verify-replay"),
                        env!("CARGO_PKG_VERSION"),
                    )
                    .database(db.database_name())
                    .revision(RevisionId(revision));
                    match db.connect(options) {
                        Ok(mut session) => {
                            let r = session.execute(&q.sql, &[]);
                            session.disconnect();
                            r
                        }
                        Err(e) if e.code == ErrorCode::RevisionRetired => {
                            let from = db
                                .schema_revision(RevisionId(revision))
                                .map_err(|e| e.message)?;
                            let active = db
                                .active_schema_revision()
                                .ok_or_else(|| "no active revision".to_string())?;
                            let mapper = crate::fabric::CompatibilityMapper::new(db.clone());
                            let translated = mapper
                                .translate_sql(&q.sql, &from, &active)
                                .map_err(|e| e.message)?;
                            let mut session = db.session();
                            let r = session.execute(&translated, &[]);
                            session.disconnect();
                            r
                        }
                        Err(e) => Err(e),
                    }
                }
                None => {
                    let mut session = db.session();
                    let r = session.execute(&q.sql, &[]);
                    session.disconnect();
                    r
                }
            };
            result.map(|r| (r.columns, r.rows)).map_err(|e| e.message)
        })
        .collect()
}

fn truthy(v: &Value) -> bool {
    match v {
        Value::Bool(b) => *b,
        Value::Int64(n) => *n != 0,
        Value::Float64(f) => *f != 0.0,
        Value::Text(s) => matches!(s.to_ascii_lowercase().as_str(), "true" | "t" | "1" | "yes"),
        _ => false,
    }
}

fn verify_against(
    db: &Arc<VaziDb>,
    spec: &VerificationSpec,
    workload: &[WorkloadQuery],
    before: &[QueryOutcome],
    integrity_before: usize,
) -> VerificationReport {
    let mut failures_en = Vec::new();
    let mut failures_ar = Vec::new();
    let after = run_workload(db, workload);
    let mut broken = 0;
    let mut changed = 0;
    for (i, q) in workload.iter().enumerate() {
        match (&before[i], &after[i]) {
            (Ok(_), Err(e)) => {
                broken += 1;
                failures_en.push(format!("workload query broken: {} ({e})", q.sql.trim()));
                failures_ar.push(format!("استعلام عبء عمل انكسر: {}", q.sql.trim()));
            }
            (Ok((cols_b, rows_b)), Ok((cols_a, rows_a)))
                if rows_b != rows_a || cols_b.len() != cols_a.len() =>
            {
                changed += 1;
                failures_en.push(format!(
                    "workload query changed results: {} (rows {} -> {})",
                    q.sql.trim(),
                    rows_b.len(),
                    rows_a.len()
                ));
                failures_ar.push(format!("استعلام عبء عمل تغيّرت نتائجه: {}", q.sql.trim()));
            }
            _ => {}
        }
    }
    if broken > spec.max_broken_queries {
        failures_en.push(format!(
            "{broken} broken workload quer(ies) exceeds allowance {}",
            spec.max_broken_queries
        ));
        failures_ar.push(format!("{broken} استعلام منكسر يتجاوز المسموح"));
    }
    if changed > spec.max_changed_queries {
        failures_en.push(format!(
            "{changed} changed workload quer(ies) exceeds allowance {}",
            spec.max_changed_queries
        ));
        failures_ar.push(format!("{changed} استعلام متغير يتجاوز المسموح"));
    }
    let integrity_after = check_integrity(db).total_violations();
    if integrity_after > integrity_before + spec.max_new_integrity_violations {
        failures_en.push(format!(
            "integrity violations {integrity_before} -> {integrity_after} exceeds allowance {}",
            spec.max_new_integrity_violations
        ));
        failures_ar.push(format!(
            "مخالفات السلامة {integrity_before} -> {integrity_after} تتجاوز المسموح"
        ));
    }
    let validator_ok = match db.active_schema_revision() {
        Some(active) => CompatibilityValidator::new(db.clone())
            .validate_activation(active.id.0, &[])
            .map(|r| r.ok)
            .unwrap_or(false),
        None => true,
    };
    if spec.require_validator_ok && !validator_ok {
        failures_en.push("compatibility validator failed for registered consumers".into());
        failures_ar.push("فشل مُتحقِّق التوافق للمستهلكين المسجَّلين".into());
    }
    let mut assertions_passed = 0;
    for assertion in &spec.assertions {
        let mut session = db.session();
        let result = session.execute(assertion, &[]);
        session.disconnect();
        let ok = match &result {
            Ok(r) => r
                .rows
                .first()
                .and_then(|row| row.first())
                .map(truthy)
                .unwrap_or(false),
            Err(_) => false,
        };
        if ok {
            assertions_passed += 1;
        } else {
            let detail = match &result {
                Ok(r) => format!(
                    "returned {:?}",
                    r.rows.first().and_then(|row| row.first()).map(format_value)
                ),
                Err(e) => e.message.clone(),
            };
            failures_en.push(format!("assertion failed: {assertion} ({detail})"));
            failures_ar.push(format!("فشل تأكيد التحقق: {assertion}"));
        }
    }
    VerificationReport {
        passed: failures_en.is_empty(),
        failures_en,
        failures_ar,
        broken_queries: broken,
        changed_queries: changed,
        integrity_violations_before: integrity_before,
        integrity_violations_after: integrity_after,
        validator_ok,
        assertions_passed,
        assertions_total: spec.assertions.len(),
    }
}

fn exec_sql(db: &Arc<VaziDb>, sql: &str, params: &[Value]) -> Result<()> {
    let mut session = db.session();
    let result = session.execute(sql, params);
    session.disconnect();
    result.map(|_| ())
}

fn fetch_table(db: &Arc<VaziDb>, table: &str, columns: &[String]) -> Result<Vec<Vec<Value>>> {
    let mut session = db.session();
    let result = session.execute(
        &format!("SELECT {} FROM {}", columns.join(", "), table),
        &[],
    );
    session.disconnect();
    Ok(result?.rows)
}

/// Restore a dropped column with its retained identity via a
/// one-operation migration manifest (`expose_field`). Returns Err if
/// the manifest path is unavailable (caller falls back to re-add).
fn expose_dropped_column(db: &Arc<VaziDb>, table: &str, column: &str) -> Result<()> {
    let active = db
        .active_schema_revision()
        .ok_or_else(|| VaziError::new(ErrorCode::RevisionNotFound, "no active revision"))?;
    let manifest = format!(
        "id: rollback-expose-{}-{}\nfrom_revision: {}\nto_revision: {}\noperations:\n  - type: expose_field\n    table: {table}\n    field: {column}\nverification:\n  require_lossless: true\ncompatibility:\n  old_reads: true\n  old_writes: true\n  new_reads: true\n  new_writes: true\nrollback:\n  policy: verified_inverse_only\n",
        table.replace(|c: char| !c.is_ascii_alphanumeric(), "-"),
        now_micros(),
        active.id.0,
        active.id.0 + 1
    );
    let id = db.create_migration(&manifest)?;
    let validation = db.validate_migration(&id)?;
    if !validation.ok {
        return Err(VaziError::new(
            ErrorCode::SchemaConflict,
            format!(
                "expose manifest validation failed: {}",
                validation.errors.join("; ")
            ),
        ));
    }
    db.stage_migration(&id, None)?;
    db.activate_migration(&id)?;
    Ok(())
}

/// Logically roll `db` back to the snapshot database's schema shape
/// and data. Identity-preserving inverse DDL first, then data
/// reconciliation. Returns the steps taken (including honest notes
/// where identity could not be preserved); individual step failures
/// are recorded, not hidden, and the caller verifies the result.
fn rollback_to_snapshot(db: &Arc<VaziDb>, snapshot: &Arc<VaziDb>) -> Vec<String> {
    let mut steps: Vec<String> = Vec::new();
    let snap_catalog = snapshot.catalog_snapshot();

    // 1. Drop objects added after the snapshot (views/triggers/indexes/
    //    tables), recreate removed views/triggers later.
    {
        let current = db.catalog_snapshot();
        for view in &current.views {
            if !snap_catalog.views.iter().any(|v| v.name == view.name) {
                match exec_sql(db, &format!("DROP VIEW {}", view.name), &[]) {
                    Ok(()) => steps.push(format!("dropped added view {}", view.name)),
                    Err(e) => {
                        steps.push(format!("FAILED dropping view {}: {}", view.name, e.message))
                    }
                }
            }
        }
        for trigger in &current.triggers {
            if !snap_catalog.triggers.iter().any(|t| t.name == trigger.name) {
                match exec_sql(db, &format!("DROP TRIGGER {}", trigger.name), &[]) {
                    Ok(()) => steps.push(format!("dropped added trigger {}", trigger.name)),
                    Err(e) => steps.push(format!(
                        "FAILED dropping trigger {}: {}",
                        trigger.name, e.message
                    )),
                }
            }
        }
        for table in &current.tables {
            if snap_catalog.table(&table.name).is_none()
                && snap_catalog.table_by_id(table.id).is_none()
            {
                match exec_sql(db, &format!("DROP TABLE {}", table.name), &[]) {
                    Ok(()) => steps.push(format!("dropped added table {}", table.name)),
                    Err(e) => steps.push(format!(
                        "FAILED dropping table {}: {}",
                        table.name, e.message
                    )),
                }
            }
        }
    }

    // 2. Per snapshot table: recreate if gone; else inverse column DDL.
    for snap_table in &snap_catalog.tables {
        let current = db.catalog_snapshot();
        // Match by stable table id first (rename-safe), then by name.
        let cur_table = current
            .table_by_id(snap_table.id)
            .or_else(|| current.table(&snap_table.name))
            .cloned();
        let Some(cur_table) = cur_table else {
            // Table was dropped: recreate + reinsert (new identities —
            // retained table slots are not exposable; noted honestly).
            let cols: Vec<String> = snap_table
                .active_columns()
                .iter()
                .map(|c| {
                    let mut ddl = format!("{} {}", c.name, c.ty.display());
                    if c.primary_key {
                        ddl.push_str(" PRIMARY KEY");
                    } else if !c.nullable {
                        ddl.push_str(" NOT NULL");
                    }
                    if c.unique && !c.primary_key {
                        ddl.push_str(" UNIQUE");
                    }
                    ddl
                })
                .collect();
            match exec_sql(
                db,
                &format!("CREATE TABLE {} ({})", snap_table.name, cols.join(", ")),
                &[],
            ) {
                Ok(()) => steps.push(format!(
                    "recreated dropped table {} (new table/field identities; pinned clients of the old identity are not restored)",
                    snap_table.name
                )),
                Err(e) => steps.push(format!(
                    "FAILED recreating table {}: {}",
                    snap_table.name, e.message
                )),
            }
            continue;
        };
        if cur_table.name != snap_table.name {
            match exec_sql(
                db,
                &format!(
                    "ALTER TABLE {} RENAME TO {}",
                    cur_table.name, snap_table.name
                ),
                &[],
            ) {
                Ok(()) => steps.push(format!(
                    "renamed table {} back to {} (identity kept)",
                    cur_table.name, snap_table.name
                )),
                Err(e) => steps.push(format!("FAILED renaming table back: {}", e.message)),
            }
        }
        // Added columns -> drop.
        for col in cur_table.active_columns() {
            if snap_table.column_by_field(col.field_id).is_none()
                && snap_table.column(&col.name).is_none()
            {
                match exec_sql(
                    db,
                    &format!("ALTER TABLE {} DROP COLUMN {}", snap_table.name, col.name),
                    &[],
                ) {
                    Ok(()) => steps.push(format!(
                        "dropped added column {}.{}",
                        snap_table.name, col.name
                    )),
                    Err(e) => steps.push(format!(
                        "FAILED dropping added column {}.{}: {}",
                        snap_table.name, col.name, e.message
                    )),
                }
            }
        }
        // Snapshot columns: restore name/type/nullability or re-add.
        for snap_col in snap_table.active_columns() {
            let current = db.catalog_snapshot();
            let cur = current.table(&snap_table.name).and_then(|t| {
                t.column_by_field(snap_col.field_id)
                    .filter(|c| !c.dropped)
                    .or_else(|| t.column(&snap_col.name))
                    .cloned()
            });
            match cur {
                None => {
                    // Dropped column: expose retained slot (same
                    // FieldId + data) if possible, else re-add and
                    // let data reconciliation backfill it.
                    match expose_dropped_column(db, &snap_table.name, &snap_col.name) {
                        Ok(()) => steps.push(format!(
                            "exposed retained column {}.{} (same FieldId {}, data readable again)",
                            snap_table.name, snap_col.name, snap_col.field_id.0
                        )),
                        Err(e) => {
                            let ddl = format!(
                                "ALTER TABLE {} ADD COLUMN {} {}",
                                snap_table.name,
                                snap_col.name,
                                snap_col.ty.display()
                            );
                            match exec_sql(db, &ddl, &[]) {
                                Ok(()) => steps.push(format!(
                                    "re-added dropped column {}.{} with a NEW FieldId (expose failed: {}); values backfilled from snapshot, pinned clients of the old identity are not restored",
                                    snap_table.name, snap_col.name, e.message
                                )),
                                Err(e2) => steps.push(format!(
                                    "FAILED restoring column {}.{}: {}",
                                    snap_table.name, snap_col.name, e2.message
                                )),
                            }
                        }
                    }
                }
                Some(cur_col) => {
                    if cur_col.name != snap_col.name {
                        match exec_sql(
                            db,
                            &format!(
                                "ALTER TABLE {} RENAME COLUMN {} TO {}",
                                snap_table.name, cur_col.name, snap_col.name
                            ),
                            &[],
                        ) {
                            Ok(()) => steps.push(format!(
                                "renamed {}.{} back to {} (identity kept)",
                                snap_table.name, cur_col.name, snap_col.name
                            )),
                            Err(e) => {
                                steps.push(format!("FAILED renaming column back: {}", e.message))
                            }
                        }
                    }
                    if cur_col.ty != snap_col.ty {
                        match exec_sql(
                            db,
                            &format!(
                                "ALTER TABLE {} ALTER COLUMN {} TYPE {}",
                                snap_table.name,
                                snap_col.name,
                                snap_col.ty.display()
                            ),
                            &[],
                        ) {
                            Ok(()) => steps.push(format!(
                                "retyped {}.{} back {} -> {} (identity kept)",
                                snap_table.name,
                                snap_col.name,
                                cur_col.ty.display(),
                                snap_col.ty.display()
                            )),
                            Err(e) => {
                                steps.push(format!("FAILED retyping column back: {}", e.message))
                            }
                        }
                    }
                    if cur_col.nullable != snap_col.nullable && !snap_col.primary_key {
                        let action = if snap_col.nullable {
                            "DROP NOT NULL"
                        } else {
                            "SET NOT NULL"
                        };
                        // SET NOT NULL may need data reconciliation
                        // first; failures are recorded and retried
                        // after reconciliation by the caller loop.
                        match exec_sql(
                            db,
                            &format!(
                                "ALTER TABLE {} ALTER COLUMN {} {action}",
                                snap_table.name, snap_col.name
                            ),
                            &[],
                        ) {
                            Ok(()) => steps.push(format!(
                                "restored nullability of {}.{} ({action})",
                                snap_table.name, snap_col.name
                            )),
                            Err(e) => steps.push(format!(
                                "nullability restore deferred for {}.{}: {}",
                                snap_table.name, snap_col.name, e.message
                            )),
                        }
                    }
                }
            }
        }
        // Added constraints/indexes on this table -> drop by name.
        let current = db.catalog_snapshot();
        if let Some(cur) = current.table(&snap_table.name) {
            for check in &cur.checks {
                if !snap_table.checks.iter().any(|c| c.name == check.name) {
                    match exec_sql(
                        db,
                        &format!(
                            "ALTER TABLE {} DROP CONSTRAINT {}",
                            snap_table.name, check.name
                        ),
                        &[],
                    ) {
                        Ok(()) => steps.push(format!(
                            "dropped added CHECK {} on {}",
                            check.name, snap_table.name
                        )),
                        Err(e) => steps.push(format!(
                            "FAILED dropping CHECK {}: {}",
                            check.name, e.message
                        )),
                    }
                }
            }
            for fk in &cur.foreign_keys {
                if !snap_table.foreign_keys.iter().any(|f| f.name == fk.name) {
                    match exec_sql(
                        db,
                        &format!(
                            "ALTER TABLE {} DROP CONSTRAINT {}",
                            snap_table.name, fk.name
                        ),
                        &[],
                    ) {
                        Ok(()) => steps.push(format!(
                            "dropped added FK {} on {}",
                            fk.name, snap_table.name
                        )),
                        Err(e) => {
                            steps.push(format!("FAILED dropping FK {}: {}", fk.name, e.message))
                        }
                    }
                }
            }
            for index in current.indexes_for_table(cur.id) {
                let in_snapshot = snap_catalog
                    .indexes_for_table(snap_table.id)
                    .iter()
                    .any(|i| i.name == index.name);
                if !in_snapshot {
                    match exec_sql(db, &format!("DROP INDEX {}", index.name), &[]) {
                        Ok(()) => steps.push(format!("dropped added index {}", index.name)),
                        Err(e) => steps.push(format!(
                            "FAILED dropping index {}: {}",
                            index.name, e.message
                        )),
                    }
                }
            }
        }
    }

    // 3. Data reconciliation per snapshot table.
    for snap_table in &snap_catalog.tables {
        let columns: Vec<String> = snap_table
            .active_columns()
            .iter()
            .map(|c| c.name.clone())
            .collect();
        if columns.is_empty() {
            continue;
        }
        let snap_rows = match fetch_table(snapshot, &snap_table.name, &columns) {
            Ok(rows) => rows,
            Err(e) => {
                steps.push(format!(
                    "FAILED reading snapshot rows of {}: {}",
                    snap_table.name, e.message
                ));
                continue;
            }
        };
        let cur_rows = match fetch_table(db, &snap_table.name, &columns) {
            Ok(rows) => rows,
            Err(e) => {
                steps.push(format!(
                    "FAILED reading current rows of {} for reconciliation: {}",
                    snap_table.name, e.message
                ));
                continue;
            }
        };
        if snap_rows == cur_rows {
            continue;
        }
        let pk_cols: Vec<String> = snap_table
            .pk_columns()
            .iter()
            .map(|c| c.name.clone())
            .collect();
        let placeholders = columns.iter().map(|_| "?").collect::<Vec<_>>().join(", ");
        let insert_sql = format!(
            "INSERT INTO {} ({}) VALUES ({placeholders})",
            snap_table.name,
            columns.join(", ")
        );
        if pk_cols.is_empty() {
            // No key to reconcile by: replace contents wholesale.
            let mut ok = exec_sql(db, &format!("DELETE FROM {}", snap_table.name), &[]).is_ok();
            for row in &snap_rows {
                if exec_sql(db, &insert_sql, row).is_err() {
                    ok = false;
                }
            }
            steps.push(format!(
                "replaced contents of {} from snapshot ({} row(s), no PK to reconcile by){}",
                snap_table.name,
                snap_rows.len(),
                if ok { "" } else { " WITH ERRORS" }
            ));
            continue;
        }
        let pk_idx: Vec<usize> = pk_cols
            .iter()
            .map(|p| columns.iter().position(|c| c == p).unwrap())
            .collect();
        let key = |row: &[Value]| -> Vec<String> {
            pk_idx.iter().map(|i| format_value(&row[*i])).collect()
        };
        let snap_by_key: BTreeMap<Vec<String>, &Vec<Value>> =
            snap_rows.iter().map(|r| (key(r), r)).collect();
        let cur_by_key: BTreeMap<Vec<String>, &Vec<Value>> =
            cur_rows.iter().map(|r| (key(r), r)).collect();
        let where_pk = pk_cols
            .iter()
            .map(|p| format!("{p} = ?"))
            .collect::<Vec<_>>()
            .join(" AND ");
        let (mut inserted, mut updated, mut deleted, mut errors) = (0, 0, 0, 0);
        for (k, row) in &snap_by_key {
            match cur_by_key.get(k) {
                None => {
                    if exec_sql(db, &insert_sql, row).is_ok() {
                        inserted += 1;
                    } else {
                        errors += 1;
                    }
                }
                Some(current) if *current != *row => {
                    let set_cols: Vec<String> = columns
                        .iter()
                        .filter(|c| !pk_cols.contains(c))
                        .map(|c| format!("{c} = ?"))
                        .collect();
                    if set_cols.is_empty() {
                        continue;
                    }
                    let mut params: Vec<Value> = columns
                        .iter()
                        .enumerate()
                        .filter(|(_, c)| !pk_cols.contains(c))
                        .map(|(i, _)| row[i].clone())
                        .collect();
                    params.extend(pk_idx.iter().map(|i| row[*i].clone()));
                    let sql = format!(
                        "UPDATE {} SET {} WHERE {where_pk}",
                        snap_table.name,
                        set_cols.join(", ")
                    );
                    if exec_sql(db, &sql, &params).is_ok() {
                        updated += 1;
                    } else {
                        errors += 1;
                    }
                }
                _ => {}
            }
        }
        for (k, row) in &cur_by_key {
            if !snap_by_key.contains_key(k) {
                let params: Vec<Value> = pk_idx.iter().map(|i| row[*i].clone()).collect();
                if exec_sql(
                    db,
                    &format!("DELETE FROM {} WHERE {where_pk}", snap_table.name),
                    &params,
                )
                .is_ok()
                {
                    deleted += 1;
                } else {
                    errors += 1;
                }
            }
        }
        steps.push(format!(
            "reconciled data of {} to snapshot: {inserted} inserted, {updated} updated, {deleted} deleted{}",
            snap_table.name,
            if errors > 0 {
                format!(", {errors} ERROR(S)")
            } else {
                String::new()
            }
        ));
    }

    // 4. Recreate removed views/triggers; retry deferred NOT NULL.
    {
        let current = db.catalog_snapshot();
        for view in &snap_catalog.views {
            if !current.views.iter().any(|v| v.name == view.name) {
                match exec_sql(
                    db,
                    &format!("CREATE VIEW {} AS {}", view.name, view.sql),
                    &[],
                ) {
                    Ok(()) => steps.push(format!("recreated view {}", view.name)),
                    Err(e) => steps.push(format!(
                        "FAILED recreating view {}: {}",
                        view.name, e.message
                    )),
                }
            }
        }
        for trigger in &snap_catalog.triggers {
            if current.triggers.iter().any(|t| t.name == trigger.name) {
                continue;
            }
            let Some(table) = snap_catalog.table_by_id(trigger.table_id) else {
                continue;
            };
            let update_of = if trigger.update_columns.is_empty() {
                String::new()
            } else {
                format!(" OF {}", trigger.update_columns.join(", "))
            };
            let when = trigger
                .when_sql
                .as_ref()
                .map(|w| format!(" WHEN ({w})"))
                .unwrap_or_default();
            let sql = format!(
                "CREATE TRIGGER {} {} {} ON {}{} FOR EACH {}{} BEGIN {}; END",
                trigger.name,
                trigger.timing.to_ascii_uppercase(),
                trigger.event.to_ascii_uppercase(),
                table.name,
                update_of,
                if trigger.for_each_statement {
                    "STATEMENT"
                } else {
                    "ROW"
                },
                when,
                trigger.body_sql.trim().trim_end_matches(';')
            );
            match exec_sql(db, &sql, &[]) {
                Ok(()) => steps.push(format!("recreated trigger {}", trigger.name)),
                Err(e) => steps.push(format!(
                    "FAILED recreating trigger {}: {}",
                    trigger.name, e.message
                )),
            }
        }
        for snap_table in &snap_catalog.tables {
            for snap_col in snap_table.active_columns() {
                if snap_col.nullable || snap_col.primary_key {
                    continue;
                }
                let current = db.catalog_snapshot();
                let needs = current
                    .table(&snap_table.name)
                    .and_then(|t| t.column(&snap_col.name))
                    .map(|c| c.nullable)
                    .unwrap_or(false);
                if needs {
                    match exec_sql(
                        db,
                        &format!(
                            "ALTER TABLE {} ALTER COLUMN {} SET NOT NULL",
                            snap_table.name, snap_col.name
                        ),
                        &[],
                    ) {
                        Ok(()) => steps.push(format!(
                            "restored NOT NULL on {}.{} after reconciliation",
                            snap_table.name, snap_col.name
                        )),
                        Err(e) => steps.push(format!(
                            "FAILED restoring NOT NULL on {}.{}: {}",
                            snap_table.name, snap_col.name, e.message
                        )),
                    }
                }
            }
        }
    }
    steps
}

fn manifest_id(text: &str) -> Option<String> {
    for line in text.lines() {
        let line = line.trim();
        if let Some(rest) = line.strip_prefix("id:") {
            return Some(rest.trim().trim_matches('"').to_string());
        }
        if let Some(rest) = line.strip_prefix("\"id\"") {
            if let Some((_, value)) = rest.split_once(':') {
                return Some(
                    value
                        .trim()
                        .trim_matches(|c| c == '"' || c == ',' || c == ' ')
                        .to_string(),
                );
            }
        }
    }
    None
}

/// Activate a shadow-proven change through the Coordinator (passing
/// evidence + recorded approval required, enforced by the Gate), then
/// verify; on verification failure automatically roll back to the
/// pre-activation snapshot. See [`activate_with_rollback`].
pub fn activate_shadow(
    db: &Arc<VaziDb>,
    request: &GateRequest,
    spec: &VerificationSpec,
) -> Result<ActivationReport> {
    activate_with_rollback(db, request, spec)
}

/// Snapshot → Coordinator activation → post-activation verification
/// (integrity delta, workload replay vs pre-activation results,
/// compatibility validator, assertions) → automatic rollback to the
/// snapshot on any failure, with rollback itself verified against the
/// same pre-activation baseline. The approval is consumed by the
/// activation attempt either way (single-use, Gate semantics).
pub fn activate_with_rollback(
    db: &Arc<VaziDb>,
    request: &GateRequest,
    spec: &VerificationSpec,
) -> Result<ActivationReport> {
    check_id("gate evidence", &request.id)?;
    let coordinator = EvolutionCoordinator::new(db.clone());
    let workload = if spec.workload.is_empty() {
        coordinator.gate().effective_workload(request)?
    } else {
        spec.workload.clone()
    };
    let baseline_revision = db.active_schema_revision().map(|r| r.id.0);
    let integrity_before = check_integrity(db).total_violations();
    let before = run_workload(db, &workload);

    // Snapshot: sibling CoW fork (never inside the db dir, so forks
    // of the db do not recursively copy snapshots).
    let db_dir = db.dir().to_path_buf();
    let snapshot_path = {
        let parent = db_dir
            .parent()
            .map(|p| p.to_path_buf())
            .unwrap_or_else(|| PathBuf::from("."));
        let name = db_dir
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| "vazi-db".into());
        parent.join(format!(
            "{name}.rollback-snapshot-{}-{}",
            request.id,
            now_micros()
        ))
    };
    db.fork_branch(&snapshot_path)?;

    let activation = coordinator.activate(request);
    if let Err(e) = activation {
        let _ = discard_branch(&snapshot_path);
        return Err(e);
    }

    let verification = verify_against(db, spec, &workload, &before, integrity_before);
    if verification.passed {
        let kept = spec.keep_snapshot;
        if !kept {
            let _ = discard_branch(&snapshot_path);
        }
        record_activation_op(
            db,
            request,
            "activated",
            "post-activation verification passed",
        );
        return Ok(ActivationReport {
            evidence_id: request.id.clone(),
            activated: true,
            rolled_back: false,
            baseline_revision,
            active_revision_after: db.active_schema_revision().map(|r| r.id.0),
            snapshot_path: snapshot_path.display().to_string(),
            snapshot_kept: kept,
            verification,
            rollback_steps: Vec::new(),
            rollback_verification: None,
            detail_en: format!(
                "activated {} via gate evidence {}; post-activation verification passed",
                request.description, request.id
            ),
            detail_ar: format!(
                "تم تفعيل {} عبر أدلة البوابة {}؛ التحقق بعد التفعيل ناجح",
                request.description, request.id
            ),
        });
    }

    // Verification failed: automatic rollback.
    let mut steps: Vec<String> = Vec::new();
    let mut manifest_rolled_back = false;
    if let GateChange::MigrationManifest(text) = &request.change {
        if let Some(id) = manifest_id(text) {
            match db.rollback_migration(&id) {
                Ok(_) => {
                    manifest_rolled_back = true;
                    steps.push(format!(
                        "engine rollback_migration({id}) restored the prior revision head"
                    ));
                }
                Err(e) => steps.push(format!(
                    "engine rollback_migration({id}) unavailable ({}); falling back to snapshot reconciliation",
                    e.message
                )),
            }
        }
    }
    // Always reconcile against the snapshot afterwards: manifest
    // rollback restores schema head/transforms, reconciliation also
    // restores any data written after activation.
    match VaziDb::open(&snapshot_path) {
        Ok(snapshot) => {
            steps.extend(rollback_to_snapshot(db, &snapshot));
            drop(snapshot);
        }
        Err(e) => steps.push(format!(
            "FAILED opening snapshot {}: {}",
            snapshot_path.display(),
            e.message
        )),
    }
    let _ = manifest_rolled_back;
    let rollback_verification = verify_against(db, spec, &workload, &before, integrity_before);
    let rolled_back = rollback_verification.passed;
    let kept = !rolled_back || spec.keep_snapshot;
    if !kept {
        let _ = discard_branch(&snapshot_path);
    }
    record_activation_op(
        db,
        request,
        if rolled_back {
            "rolled-back"
        } else {
            "rollback-failed"
        },
        &format!(
            "post-activation verification failed ({} failure(s)); rollback {}",
            verification.failures_en.len(),
            if rolled_back {
                "verified against pre-activation baseline"
            } else {
                "did NOT verify; snapshot kept"
            }
        ),
    );
    db.audit(
        "evolution",
        &request.actor,
        "auto_rollback",
        if rolled_back { "success" } else { "failed" },
        &format!(
            "evidence={} verification_failures={} snapshot={}",
            request.id,
            verification.failures_en.len(),
            snapshot_path.display()
        ),
    );
    Ok(ActivationReport {
        evidence_id: request.id.clone(),
        activated: false,
        rolled_back,
        baseline_revision,
        active_revision_after: db.active_schema_revision().map(|r| r.id.0),
        snapshot_path: snapshot_path.display().to_string(),
        snapshot_kept: kept,
        verification,
        rollback_steps: steps,
        rollback_verification: Some(rollback_verification),
        detail_en: format!(
            "activation of {} FAILED post-activation verification; automatically rolled back to the pre-activation snapshot (baseline revision {:?}){}",
            request.description,
            baseline_revision,
            if rolled_back {
                "; rollback verified: data restored, workload results identical to pre-activation"
            } else {
                "; WARNING: rollback did not fully verify, snapshot kept for manual recovery"
            }
        ),
        detail_ar: format!(
            "فشل تفعيل {} في التحقق بعد التفعيل؛ تم التراجع تلقائيًا إلى لقطة ما قبل التفعيل{}",
            request.description,
            if rolled_back {
                "؛ التراجع مُتحقَّق منه"
            } else {
                "؛ تحذير: التراجع لم يتحقق بالكامل"
            }
        ),
    })
}

fn record_activation_op(db: &Arc<VaziDb>, request: &GateRequest, status: &str, detail: &str) {
    if let Ok(mut state) = EvolutionState::load(db.dir()) {
        state.record_op(
            "self-evolving.activate",
            &request.description,
            status,
            &request.actor,
            detail,
        );
        let _ = state.save(db.dir());
    }
}

// ---------------------------------------------------------------------------
// 5. Workload-aware schema recommendations (recommend-only)
// ---------------------------------------------------------------------------

/// Kind of schema recommendation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecommendationKind {
    Index,
    Denormalize,
    Materialize,
    Partition,
    TypeChange,
    ExtractJsonKey,
    Projection,
}

impl RecommendationKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Index => "index",
            Self::Denormalize => "denormalize",
            Self::Materialize => "materialize",
            Self::Partition => "partition",
            Self::TypeChange => "type-change",
            Self::ExtractJsonKey => "extract-json-key",
            Self::Projection => "projection",
        }
    }
}

/// One recommend-only schema suggestion.
#[derive(Debug, Clone, PartialEq)]
pub struct SchemaRecommendation {
    pub kind: RecommendationKind,
    pub table: String,
    pub columns: Vec<String>,
    pub score: f64,
    pub occurrences: usize,
    pub reason_en: String,
    pub reason_ar: String,
    /// Suggested DDL / API call for a human to prove through the
    /// Gate. Never executed by this module.
    pub suggested_sql: Option<String>,
}

/// Thresholds for [`recommend_schema_changes`].
#[derive(Debug, Clone, PartialEq)]
pub struct RecommendationOptions {
    /// Minimum pattern occurrences in the workload to recommend.
    pub min_occurrences: usize,
    /// Minimum table rows before partitioning is suggested.
    pub partition_min_rows: u64,
}

impl Default for RecommendationOptions {
    fn default() -> Self {
        Self {
            min_occurrences: 3,
            partition_min_rows: 100_000,
        }
    }
}

/// Recommend-only report.
#[derive(Debug, Clone, PartialEq)]
pub struct SchemaRecommendationReport {
    pub recommendations: Vec<SchemaRecommendation>,
    pub workload_queries: usize,
}

impl SchemaRecommendationReport {
    pub fn render(&self) -> String {
        let mut lines = vec![format!(
            "workload-aware schema recommendations (recommend-only; nothing was applied) from {} recorded quer(ies)",
            self.workload_queries
        )];
        lines.push("توصيات مخطط واعية بعبء العمل (توصية فقط؛ لم يُطبَّق شيء)".to_string());
        if self.recommendations.is_empty() {
            lines.push("no recommendations above threshold".to_string());
        }
        for r in &self.recommendations {
            lines.push(format!(
                "[{}] score={:.1} x{} {}.{} -- {} / {}",
                r.kind.as_str(),
                r.score,
                r.occurrences,
                r.table,
                r.columns.join(","),
                r.reason_en,
                r.reason_ar
            ));
            if let Some(sql) = &r.suggested_sql {
                lines.push(format!("    suggested (prove via gate first): {sql}"));
            }
        }
        lines.join("\n")
    }
    pub fn to_json(&self) -> String {
        let recs: Vec<String> = self
            .recommendations
            .iter()
            .map(|r| {
                format!(
                    "{{\"kind\":{},\"table\":{},\"columns\":[{}],\"score\":{},\"occurrences\":{},\"reason_en\":{},\"reason_ar\":{},\"suggested_sql\":{}}}",
                    json_escape(r.kind.as_str()),
                    json_escape(&r.table),
                    r.columns
                        .iter()
                        .map(|c| json_escape(c))
                        .collect::<Vec<_>>()
                        .join(","),
                    json_f64(r.score),
                    r.occurrences,
                    json_escape(&r.reason_en),
                    json_escape(&r.reason_ar),
                    r.suggested_sql
                        .as_deref()
                        .map(json_escape)
                        .unwrap_or_else(|| "null".into())
                )
            })
            .collect();
        format!(
            "{{\"recommend_only\":true,\"workload_queries\":{},\"recommendations\":[{}]}}",
            self.workload_queries,
            recs.join(",")
        )
    }
}

fn workload_tables(sql: &str, catalog: &vazi_catalog::Catalog) -> Vec<String> {
    let toks: Vec<String> = identifier_tokens(sql)
        .into_iter()
        .map(|(_, _, t)| t)
        .collect();
    let mut out: Vec<String> = Vec::new();
    for w in toks.windows(2) {
        if (w[0].eq_ignore_ascii_case("from") || w[0].eq_ignore_ascii_case("join"))
            && catalog.table(&w[1]).is_some()
            && !out.iter().any(|t| t.eq_ignore_ascii_case(&w[1]))
        {
            out.push(
                catalog
                    .table(&w[1])
                    .map(|t| t.name.clone())
                    .unwrap_or_else(|| w[1].clone()),
            );
        }
    }
    out
}

/// Analyze recorded workload SQL against the live catalog and suggest
/// schema changes: indexes (via the existing advisor), denormalization
/// for hot joins, materialization for repeated aggregates,
/// partitioning for range-filtered large tables, type changes for
/// repeatedly-cast text columns, JSON-key extraction for hot
/// `->>` paths, and projection pruning for `SELECT *` on wide
/// tables. **Recommend-only** — applying anything goes through
/// impact analysis + shadow/Gate like any other change.
pub fn recommend_schema_changes(
    db: &Arc<VaziDb>,
    workload: &[String],
    options: &RecommendationOptions,
) -> Result<SchemaRecommendationReport> {
    let catalog = db.catalog_snapshot();
    let mut recs: Vec<SchemaRecommendation> = Vec::new();
    let min = options.min_occurrences.max(1);

    // Indexes: reuse the existing advisor, validated against catalog.
    let existing: Vec<(String, Vec<String>)> = catalog
        .indexes
        .iter()
        .filter_map(|index| {
            let table = catalog.table_by_id(index.table_id)?;
            let cols: Vec<String> = index
                .field_ids
                .iter()
                .filter_map(|fid| table.column_by_field(*fid).map(|c| c.name.clone()))
                .collect();
            Some((table.name.clone(), cols))
        })
        .collect();
    let advisor = crate::advisor::analyze_workload(workload, &existing);
    for index in advisor.indexes {
        if catalog.table(&index.table).is_none() {
            continue;
        }
        recs.push(SchemaRecommendation {
            kind: RecommendationKind::Index,
            table: index.table,
            columns: index.columns,
            score: index.score,
            occurrences: min,
            reason_en: index.reason_en,
            reason_ar: index.reason_ar,
            suggested_sql: Some(index.ddl),
        });
    }

    // Pattern counters.
    let mut join_pairs: BTreeMap<(String, String), usize> = BTreeMap::new();
    let mut aggregates: BTreeMap<(String, String), usize> = BTreeMap::new();
    let mut range_filters: BTreeMap<(String, String), usize> = BTreeMap::new();
    let mut casts: BTreeMap<(String, String, String), usize> = BTreeMap::new();
    let mut json_keys: BTreeMap<(String, String, String), usize> = BTreeMap::new();
    let mut star_wide: BTreeMap<String, usize> = BTreeMap::new();

    for sql in workload {
        let tables = workload_tables(sql, &catalog);
        if tables.is_empty() {
            continue;
        }
        let upper = sql.to_ascii_uppercase();
        let lower = sql.to_ascii_lowercase();
        if tables.len() >= 2 && upper.contains("JOIN") {
            for pair in tables.windows(2) {
                *join_pairs
                    .entry((pair[0].clone(), pair[1].clone()))
                    .or_default() += 1;
            }
        }
        for table_name in &tables {
            let Some(table) = catalog.table(table_name) else {
                continue;
            };
            if upper.contains("GROUP BY") {
                for col in table.active_columns() {
                    if mentions(sql, &col.name)
                        && (upper.contains("COUNT(")
                            || upper.contains("SUM(")
                            || upper.contains("AVG("))
                    {
                        *aggregates
                            .entry((table_name.clone(), col.name.clone()))
                            .or_default() += 1;
                        break;
                    }
                }
            }
            for col in table.active_columns() {
                let c = col.name.to_ascii_lowercase();
                if lower.contains(&format!("{c} >"))
                    || lower.contains(&format!("{c} <"))
                    || lower.contains(&format!("{c} between"))
                    || lower.contains(&format!(".{c} >"))
                    || lower.contains(&format!(".{c} <"))
                {
                    *range_filters
                        .entry((table_name.clone(), col.name.clone()))
                        .or_default() += 1;
                }
                // CAST(col AS BIGINT/DOUBLE/...) or col::type
                for target in ["bigint", "int", "double", "decimal", "timestamp", "date"] {
                    if lower.contains(&format!("cast({c} as {target}"))
                        || lower.contains(&format!("cast( {c} as {target}"))
                        || lower.contains(&format!("{c}::{target}"))
                        || lower.contains(&format!(".{c}::{target}"))
                    {
                        *casts
                            .entry((table_name.clone(), col.name.clone(), target.to_string()))
                            .or_default() += 1;
                    }
                }
                // col ->> 'key' / col->>'key'
                if matches!(col.ty, SqlType::Json | SqlType::Object) {
                    if let Some(pos) = lower
                        .find(&format!("{c} ->>"))
                        .or_else(|| lower.find(&format!("{c}->>")))
                    {
                        let after = &sql[pos..];
                        if let Some(start) = after.find('\'') {
                            if let Some(end) = after[start + 1..].find('\'') {
                                let key = after[start + 1..start + 1 + end].to_string();
                                if !key.is_empty() {
                                    *json_keys
                                        .entry((table_name.clone(), col.name.clone(), key))
                                        .or_default() += 1;
                                }
                            }
                        }
                    }
                }
            }
            if sql.contains('*') && table.active_columns().len() >= 8 {
                *star_wide.entry(table_name.clone()).or_default() += 1;
            }
        }
    }

    for ((left, right), count) in join_pairs {
        if count < min {
            continue;
        }
        recs.push(SchemaRecommendation {
            kind: RecommendationKind::Denormalize,
            table: left.clone(),
            columns: vec![right.clone()],
            score: count as f64 * 2.0,
            occurrences: count,
            reason_en: format!(
                "{left} is joined with {right} in {count} recorded queries; consider denormalizing the hot {right} attributes into {left} or a materialized join view"
            ),
            reason_ar: format!(
                "يُربط {left} مع {right} في {count} استعلام مسجل؛ فكّر في إلغاء التطبيع أو عرض مادي للربط"
            ),
            suggested_sql: Some(format!(
                "CREATE VIEW {left}_{right}_joined AS SELECT * FROM {left} JOIN {right} ON <join-key> -- then materialize via db.create_materialized_view"
            )),
        });
    }
    for ((table, column), count) in aggregates {
        if count < min {
            continue;
        }
        recs.push(SchemaRecommendation {
            kind: RecommendationKind::Materialize,
            table: table.clone(),
            columns: vec![column.clone()],
            score: count as f64 * 2.0,
            occurrences: count,
            reason_en: format!(
                "repeated GROUP BY aggregate over {table}.{column} ({count} queries); a materialized aggregate view avoids rescanning {table}"
            ),
            reason_ar: format!(
                "تجميع GROUP BY متكرر على {table}.{column} ({count} استعلام)؛ عرض مادي للتجميع يوفّر إعادة المسح"
            ),
            suggested_sql: Some(format!(
                "db.create_materialized_view(\"{table}_by_{column}\", \"SELECT {column}, COUNT(*) AS n FROM {table} GROUP BY {column}\")"
            )),
        });
    }
    for ((table, column), count) in range_filters {
        if count < min {
            continue;
        }
        let rows = scalar_count(db, &format!("SELECT COUNT(*) FROM {table}")).unwrap_or(0);
        if rows >= options.partition_min_rows {
            recs.push(SchemaRecommendation {
                kind: RecommendationKind::Partition,
                table: table.clone(),
                columns: vec![column.clone()],
                score: count as f64 * 1.5,
                occurrences: count,
                reason_en: format!(
                    "{table} has {rows} rows and {count} recorded range filters on {column}; RANGE partitioning by {column} prunes scans (note: uniqueness is per-partition)"
                ),
                reason_ar: format!(
                    "جدول {table} فيه {rows} صف و{count} فلتر مدى على {column}؛ التقسيم بالمدى يقلّل المسح"
                ),
                suggested_sql: Some(format!(
                    "CREATE TABLE {table}_partitioned (...) PARTITION BY RANGE ({column}) -- migrate via expand/backfill/contract plan"
                )),
            });
        } else if rows > 0 {
            recs.push(SchemaRecommendation {
                kind: RecommendationKind::Index,
                table: table.clone(),
                columns: vec![column.clone()],
                score: count as f64,
                occurrences: count,
                reason_en: format!(
                    "{count} recorded range filters on {table}.{column} ({rows} rows, below the {}-row partition threshold); an index is the proportionate step",
                    options.partition_min_rows
                ),
                reason_ar: format!(
                    "{count} فلتر مدى على {table}.{column}؛ الفهرس هو الخطوة المناسبة قبل التقسيم"
                ),
                suggested_sql: Some(format!(
                    "CREATE INDEX idx_{table}_{column} ON {table} ({column})"
                )),
            });
        }
    }
    for ((table, column, target), count) in casts {
        if count < min {
            continue;
        }
        let current_ty = catalog
            .table(&table)
            .and_then(|t| t.column(&column))
            .map(|c| c.ty.clone());
        let already = current_ty
            .as_ref()
            .map(|ty| ty.display().eq_ignore_ascii_case(&target))
            .unwrap_or(false);
        if already {
            continue;
        }
        let target_sql = match target.as_str() {
            "bigint" => "BIGINT",
            "int" => "INT",
            "double" => "DOUBLE",
            "decimal" => "DECIMAL(18,2)",
            "timestamp" => "TIMESTAMP",
            "date" => "DATE",
            _ => "TEXT",
        };
        recs.push(SchemaRecommendation {
            kind: RecommendationKind::TypeChange,
            table: table.clone(),
            columns: vec![column.clone()],
            score: count as f64 * 1.5,
            occurrences: count,
            reason_en: format!(
                "{table}.{column} is cast to {target_sql} in {count} recorded queries; storing it as {target_sql} removes per-row casts (prove conversion on a shadow branch first)"
            ),
            reason_ar: format!(
                "يُحوَّل {table}.{column} إلى {target_sql} في {count} استعلام؛ تخزينه بهذا النوع يلغي التحويل لكل صف"
            ),
            suggested_sql: Some(format!(
                "ALTER TABLE {table} ALTER COLUMN {column} TYPE {target_sql}"
            )),
        });
    }
    for ((table, column, key), count) in json_keys {
        if count < min {
            continue;
        }
        recs.push(SchemaRecommendation {
            kind: RecommendationKind::ExtractJsonKey,
            table: table.clone(),
            columns: vec![column.clone(), key.clone()],
            score: count as f64 * 1.5,
            occurrences: count,
            reason_en: format!(
                "JSON key '{key}' is extracted from {table}.{column} in {count} recorded queries; extract it to a generated column and index it"
            ),
            reason_ar: format!(
                "يُستخرج مفتاح JSON '{key}' من {table}.{column} في {count} استعلام؛ استخرجه إلى عمود مولَّد وفهرسه"
            ),
            suggested_sql: Some(format!(
                "ALTER TABLE {table} ADD COLUMN {column}_{key} TEXT GENERATED ALWAYS AS ({column} ->> '{key}') -- then CREATE INDEX on it"
            )),
        });
    }
    for (table, count) in star_wide {
        if count < min {
            continue;
        }
        let width = catalog
            .table(&table)
            .map(|t| t.active_columns().len())
            .unwrap_or(0);
        recs.push(SchemaRecommendation {
            kind: RecommendationKind::Projection,
            table: table.clone(),
            columns: Vec::new(),
            score: count as f64,
            occurrences: count,
            reason_en: format!(
                "SELECT * on wide table {table} ({width} columns) in {count} recorded queries; name the needed columns or split hot/cold columns"
            ),
            reason_ar: format!(
                "SELECT * على جدول عريض {table} ({width} عمود) في {count} استعلام؛ سمِّ الأعمدة المطلوبة"
            ),
            suggested_sql: None,
        });
    }

    // Dedup identical index suggestions (advisor + range rule).
    let mut seen: BTreeSet<String> = BTreeSet::new();
    recs.retain(|r| {
        seen.insert(format!(
            "{}:{}:{}",
            r.kind.as_str(),
            r.table,
            r.columns.join(",")
        ))
    });
    recs.sort_by(|a, b| {
        b.score
            .partial_cmp(&a.score)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    Ok(SchemaRecommendationReport {
        recommendations: recs,
        workload_queries: workload.len(),
    })
}
