//! Adaptive indexing: workload tracking + an index advisor that can
//! auto-create indexes when (and only when) explicitly enabled.
//!
//! Behaviour contract:
//! - The tracker observes SELECT predicate / join / ORDER BY columns
//!   (bounded: at most [`MAX_TRACKED_COLUMNS`] table-column pairs,
//!   least-recently-seen evicted). Observation is always on and
//!   read-only; it never changes query results or plans by itself.
//! - Recommendations are always available
//!   (`VaziDb::adaptive_recommendations`) — recommend-only is the
//!   default mode.
//! - Auto-creation happens ONLY with `SET adaptive_indexing = on`
//!   (default off, preserving prior behaviour exactly), only outside
//!   an explicit transaction, and is bounded by a benefit threshold,
//!   a cooldown between creations, a maximum number of auto-created
//!   indexes, and a minimum table size. Settings:
//!   `adaptive_index_threshold` (weighted score, default 20),
//!   `adaptive_index_cooldown` (observed SELECTs, default 50),
//!   `adaptive_index_max` (default 8),
//!   `adaptive_index_min_rows` (default 100).
//! - Score = 3*eq + 2*range + 2*join + 1*order + 1*other-predicate
//!   observations. A column that already leads an index (or is a
//!   VECTOR column, or a primary key) is never recommended.
//! - Auto-created indexes are ordinary indexes named
//!   `vazi_auto_<table>_<column>`; the planner uses them like any
//!   other (EXPLAIN shows `Index Scan using vazi_auto_...`), and
//!   `DROP INDEX` removes them. Advisor failures never fail the
//!   user's statement; they are recorded in `adaptive_stats`.

use crate::parser::{BinaryOp, Expr, SelectStmt, Statement};
use crate::{Session, VaziDb};
use std::collections::HashMap;
use vazi_catalog::Catalog;

pub const MAX_TRACKED_COLUMNS: usize = 512;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ColumnUse {
    pub eq: u64,
    pub range: u64,
    pub join: u64,
    pub order: u64,
    pub predicate: u64,
    pub last_seen_seq: u64,
}

impl ColumnUse {
    pub fn score(&self) -> u64 {
        self.eq * 3 + self.range * 2 + self.join * 2 + self.order + self.predicate
    }
    fn total(&self) -> u64 {
        self.eq + self.range + self.join + self.order + self.predicate
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct IndexRecommendation {
    pub table: String,
    pub column: String,
    pub score: u64,
    pub observations: u64,
    pub index_name: String,
    pub reason: String,
}

#[derive(Debug, Clone, Copy)]
pub struct AdaptiveConfig {
    pub enabled: bool,
    pub threshold: u64,
    pub cooldown: u64,
    pub max_auto_indexes: usize,
    pub min_rows: u64,
}

impl Default for AdaptiveConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            threshold: 20,
            cooldown: 50,
            max_auto_indexes: 8,
            min_rows: 100,
        }
    }
}

impl AdaptiveConfig {
    pub fn from_session_config(config: &HashMap<String, String>) -> Self {
        let mut cfg = Self::default();
        if let Some(v) = config.get("adaptive_indexing") {
            cfg.enabled = matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "on" | "true" | "1" | "yes"
            );
        }
        let parse_u64 = |key: &str| config.get(key).and_then(|v| v.trim().parse::<u64>().ok());
        if let Some(v) = parse_u64("adaptive_index_threshold") {
            cfg.threshold = v;
        }
        if let Some(v) = parse_u64("adaptive_index_cooldown") {
            cfg.cooldown = v;
        }
        if let Some(v) = parse_u64("adaptive_index_max") {
            cfg.max_auto_indexes = v as usize;
        }
        if let Some(v) = parse_u64("adaptive_index_min_rows") {
            cfg.min_rows = v;
        }
        cfg
    }
}

#[derive(Debug, Default)]
pub struct AdaptiveState {
    /// (table_id, field_id) -> use counts; names resolved at
    /// recommendation time so renames/drops stay consistent.
    tracked: HashMap<(u64, u64), ColumnUse>,
    pub statement_seq: u64,
    pub auto_created: Vec<String>,
    pub last_create_seq: Option<u64>,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AdaptiveStats {
    pub tracked_columns: usize,
    pub observed_selects: u64,
    pub auto_created: Vec<String>,
    pub last_error: Option<String>,
}

fn sanitize_ident(name: &str) -> String {
    let mut out: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect();
    if out.is_empty()
        || out
            .chars()
            .next()
            .map(|c| c.is_ascii_digit())
            .unwrap_or(false)
    {
        out.insert(0, 'x');
    }
    out.truncate(48);
    out
}

impl AdaptiveState {
    fn record(&mut self, table_id: u64, field_id: u64, kind: &str) {
        if !self.tracked.contains_key(&(table_id, field_id))
            && self.tracked.len() >= MAX_TRACKED_COLUMNS
        {
            if let Some((&victim, _)) = self
                .tracked
                .iter()
                .min_by_key(|(_, use_)| use_.last_seen_seq)
            {
                self.tracked.remove(&victim);
            }
        }
        let entry = self.tracked.entry((table_id, field_id)).or_default();
        match kind {
            "eq" => entry.eq += 1,
            "range" => entry.range += 1,
            "join" => entry.join += 1,
            "order" => entry.order += 1,
            _ => entry.predicate += 1,
        }
        entry.last_seen_seq = self.statement_seq;
    }

    /// Ranked recommendations against the live catalog. `row_count`
    /// supplies current table sizes for the min-rows gate; pass a
    /// closure returning u64::MAX to see size-independent advice.
    pub fn recommendations(
        &self,
        catalog: &Catalog,
        config: &AdaptiveConfig,
        row_count: &dyn Fn(u64) -> u64,
    ) -> Vec<IndexRecommendation> {
        let mut out: Vec<IndexRecommendation> = Vec::new();
        for ((table_id, field_id), use_) in &self.tracked {
            let Some(table) = catalog.table_by_id(*table_id) else {
                continue;
            };
            let Some(column) = table
                .active_columns()
                .into_iter()
                .find(|c| c.field_id.0 == *field_id)
            else {
                continue;
            };
            if column.primary_key {
                continue;
            }
            if matches!(column.ty, vazi_catalog::SqlType::Vector(_)) {
                continue;
            }
            // Already leads an index? Then the planner can use it.
            if catalog
                .indexes_for_table(*table_id)
                .iter()
                .any(|idx| idx.field_ids.first().map(|f| f.0) == Some(*field_id))
            {
                continue;
            }
            let score = use_.score();
            if score < config.threshold {
                continue;
            }
            if row_count(*table_id) < config.min_rows {
                continue;
            }
            out.push(IndexRecommendation {
                table: table.name.clone(),
                column: column.name.clone(),
                score,
                observations: use_.total(),
                index_name: format!(
                    "vazi_auto_{}_{}",
                    sanitize_ident(&table.name),
                    sanitize_ident(&column.name)
                ),
                reason: format!(
                    "eq={} range={} join={} order={} predicate={} over {} observations",
                    use_.eq,
                    use_.range,
                    use_.join,
                    use_.order,
                    use_.predicate,
                    use_.total()
                ),
            });
        }
        out.sort_by(|a, b| b.score.cmp(&a.score).then(a.index_name.cmp(&b.index_name)));
        out
    }

    /// The next index to auto-create, if every gate passes.
    pub fn decide(
        &self,
        catalog: &Catalog,
        config: &AdaptiveConfig,
        row_count: &dyn Fn(u64) -> u64,
    ) -> Option<IndexRecommendation> {
        if !config.enabled {
            return None;
        }
        if self.auto_created.len() >= config.max_auto_indexes {
            return None;
        }
        if let Some(last) = self.last_create_seq {
            if self.statement_seq.saturating_sub(last) < config.cooldown {
                return None;
            }
        }
        self.recommendations(catalog, config, row_count)
            .into_iter()
            .find(|rec| {
                !self.auto_created.contains(&rec.index_name)
                    && catalog.index(&rec.index_name).is_none()
            })
    }

    pub fn stats(&self) -> AdaptiveStats {
        AdaptiveStats {
            tracked_columns: self.tracked.len(),
            observed_selects: self.statement_seq,
            auto_created: self.auto_created.clone(),
            last_error: self.last_error.clone(),
        }
    }
}

/// Resolve a column reference to (table_id, field_id) within the
/// SELECT's plain-table sources. Ambiguous unqualified references
/// (column on several sources) are skipped rather than guessed.
fn resolve_column(
    sources: &[(String, &vazi_catalog::TableDef)],
    qualifier: Option<&str>,
    name: &str,
) -> Option<(u64, u64)> {
    let mut found: Option<(u64, u64)> = None;
    for (alias, table) in sources {
        if let Some(q) = qualifier {
            if !alias.eq_ignore_ascii_case(q) && !table.name.eq_ignore_ascii_case(q) {
                continue;
            }
        }
        if let Some(column) = table.column(name) {
            let hit = (table.id, column.field_id.0);
            if found.is_some() && found != Some(hit) {
                return None; // ambiguous
            }
            found = Some(hit);
        }
    }
    found
}

fn is_const(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(_) | Expr::Param(_))
}

fn observe_expr(
    state: &mut AdaptiveState,
    sources: &[(String, &vazi_catalog::TableDef)],
    expr: &Expr,
    in_join: bool,
) {
    match expr {
        Expr::Binary { op, left, right } => {
            let col_of = |e: &Expr| match e {
                Expr::Column { qualifier, name } => {
                    resolve_column(sources, qualifier.as_deref(), name)
                }
                _ => None,
            };
            match (col_of(left), col_of(right)) {
                (Some((lt, lf)), Some((rt, rf))) => {
                    if lt != rt && *op == BinaryOp::Eq {
                        state.record(lt, lf, "join");
                        state.record(rt, rf, "join");
                    } else {
                        state.record(lt, lf, "predicate");
                        state.record(rt, rf, "predicate");
                    }
                }
                (Some((t, f)), None) if is_const(right) => {
                    let kind = match op {
                        BinaryOp::Eq => "eq",
                        BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge => "range",
                        _ => "predicate",
                    };
                    state.record(
                        t,
                        f,
                        if in_join && kind == "eq" {
                            "join"
                        } else {
                            kind
                        },
                    );
                }
                (None, Some((t, f))) if is_const(left) => {
                    let kind = match op {
                        BinaryOp::Eq => "eq",
                        BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge => "range",
                        _ => "predicate",
                    };
                    state.record(t, f, kind);
                }
                _ => {
                    observe_expr(state, sources, left, in_join);
                    observe_expr(state, sources, right, in_join);
                }
            }
        }
        Expr::Unary { expr, .. } => observe_expr(state, sources, expr, in_join),
        Expr::IsNull { expr, .. } | Expr::IsBool { expr, .. } => {
            if let Expr::Column { qualifier, name } = &**expr {
                if let Some((t, f)) = resolve_column(sources, qualifier.as_deref(), name) {
                    state.record(t, f, "predicate");
                }
            } else {
                observe_expr(state, sources, expr, in_join);
            }
        }
        Expr::In { expr, .. } | Expr::Like { expr, .. } | Expr::Between { expr, .. } => {
            if let Expr::Column { qualifier, name } = &**expr {
                if let Some((t, f)) = resolve_column(sources, qualifier.as_deref(), name) {
                    state.record(t, f, "predicate");
                }
            } else {
                observe_expr(state, sources, expr, in_join);
            }
        }
        Expr::Func { args, .. } => {
            for arg in args {
                observe_expr(state, sources, arg, in_join);
            }
        }
        _ => {}
    }
}

/// Observe one SELECT's predicate/join/order columns.
pub fn observe_select(state: &mut AdaptiveState, catalog: &Catalog, select: &SelectStmt) {
    state.statement_seq += 1;
    let mut sources: Vec<(String, &vazi_catalog::TableDef)> = Vec::new();
    for table_ref in std::iter::once(&select.from).chain(select.joins.iter().map(|j| &j.table)) {
        if table_ref.func_args.is_some() {
            continue;
        }
        if let Some(table) = catalog.table(&table_ref.name) {
            let alias = if table_ref.alias.is_empty() {
                table.name.clone()
            } else {
                table_ref.alias.clone()
            };
            sources.push((alias, table));
        }
    }
    if sources.is_empty() {
        return;
    }
    if let Some(where_) = &select.where_ {
        observe_expr(state, &sources, where_, false);
    }
    for join in &select.joins {
        observe_expr(state, &sources, &join.on, true);
    }
    for (expr, _, _) in &select.order_by {
        if let Expr::Column { qualifier, name } = expr {
            if let Some((t, f)) = resolve_column(&sources, qualifier.as_deref(), name) {
                state.record(t, f, "order");
            }
        }
    }
    for (_, _, part) in &select.unions {
        observe_select(state, catalog, part);
    }
}

impl VaziDb {
    /// Current index recommendations (recommend-only; creating them
    /// is the operator's or the enabled advisor's job). Uses the
    /// default threshold/min-rows unless `config` overrides.
    pub fn adaptive_recommendations(&self, config: &AdaptiveConfig) -> Vec<IndexRecommendation> {
        let catalog = self.catalog_snapshot();
        let engine = self.engine.clone();
        let state = self.adaptive.lock().unwrap();
        state.recommendations(&catalog, config, &|table_id| {
            engine.table_row_count(table_id)
        })
    }

    pub fn adaptive_stats(&self) -> AdaptiveStats {
        self.adaptive.lock().unwrap().stats()
    }
}

impl Session {
    /// Post-statement hooks: workload observation, tier access
    /// recording/promotion, and (only when enabled) adaptive index
    /// creation. Called by `execute_inner` after each successful
    /// statement; failures here never fail the user's statement.
    pub(crate) fn after_statement_hooks(&mut self, stmt: &Statement) {
        // Tier access recording (cheap, bounded) for every statement
        // that touches a table; promotion only when tiered storage
        // is enabled for this session.
        crate::tiering::record_statement_access(self, stmt);
        let Statement::Select(select) = stmt else {
            return;
        };
        let config = AdaptiveConfig::from_session_config(&self.config);
        let catalog = self.db.catalog_snapshot();
        let recommendation = {
            let mut state = self.db.adaptive.lock().unwrap();
            observe_select(&mut state, &catalog, select);
            if config.enabled && self.txn.is_none() {
                let engine = self.db.engine.clone();
                state.decide(&catalog, &config, &|table_id| {
                    engine.table_row_count(table_id)
                })
            } else {
                None
            }
        };
        if let Some(rec) = recommendation {
            let sql = format!(
                "CREATE INDEX {} ON {} ({})",
                rec.index_name, rec.table, rec.column
            );
            let result = crate::parser::parse_all(&sql).and_then(|stmts| {
                let mut last = crate::QueryResult::default();
                for stmt in stmts {
                    last = self.execute_statement(stmt, &[])?;
                }
                Ok(last)
            });
            let mut state = self.db.adaptive.lock().unwrap();
            match result {
                Ok(_) => {
                    state.last_create_seq = Some(state.statement_seq);
                    state.auto_created.push(rec.index_name);
                    state.last_error = None;
                }
                Err(e) => {
                    state.last_error =
                        Some(format!("auto-index {}: {}", rec.index_name, e.message));
                    // Still count it against the cap/cooldown so a
                    // permanently failing creation cannot retry on
                    // every statement.
                    state.last_create_seq = Some(state.statement_seq);
                    state.auto_created.push(rec.index_name);
                }
            }
        }
    }
}
