//! Tiered storage at the SQL layer: per-table access recency,
//! hot/warm/cold classification, demotion of cold tables' version
//! records into compressed cold segments (storage kernel, see
//! `vazi_storage::tiered`), and promotion on access.
//!
//! Behaviour contract:
//! - Access recording is always on (bounded tracker, table ids only)
//!   and read-only with respect to query semantics.
//! - Nothing moves by itself: demotion/promotion happen when the
//!   operator calls [`VaziDb::apply_tier_policy`] (or the explicit
//!   demote/promote methods), or — for promotion only — when a
//!   session with `SET tiered_storage = on` touches a table that has
//!   cold records. Default off preserves prior behaviour (no
//!   surprise checkpoints on the query path).
//! - Reads are transparent either way: MVCC chains stay in memory,
//!   and restart reloads cold records through the storage scan.
//!   Demotion saves data-file space (after the heap pages are
//!   vacuumed/reused) and cold bytes are compressed; it does not
//!   reduce the in-memory chain footprint of a running server —
//!   that limit is stated, not hidden.
//! - A table never accessed in this process classifies Cold only
//!   when the policy is applied with an explicit `now` far past its
//!   first-seen seed; `apply_tier_policy` seeds unknown tables at
//!   `now` on first sight instead of demoting them on no evidence,
//!   unless the caller passes `demote_unseen = true`.

use crate::parser::Statement;
use crate::{Session, VaziDb};
use std::time::{SystemTime, UNIX_EPOCH};
use vazi_storage::{Tier, TierPolicy, TierStats};

pub fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[derive(Debug, Clone, PartialEq)]
pub struct TableTierInfo {
    pub table: String,
    pub tier: Tier,
    pub last_access_secs: Option<u64>,
    pub access_count: u64,
    pub cold_records: usize,
    pub rows: u64,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct TierReport {
    pub demoted_tables: Vec<String>,
    pub promoted_tables: Vec<String>,
    pub demoted_records: usize,
    pub promoted_records: usize,
    pub tables: Vec<TableTierInfo>,
}

impl VaziDb {
    /// Record an access to a table at an explicit time (operator /
    /// test clock; statement hooks use wall time).
    pub fn record_table_access_at(&self, table: &str, now_secs: u64) {
        if let Some(table_def) = self.catalog_snapshot().table(table) {
            self.tier_access
                .lock()
                .unwrap()
                .record(table_def.id, now_secs);
        }
    }

    /// Per-table tier classification under `policy` at `now_secs`.
    pub fn table_tiers(&self, policy: &TierPolicy, now_secs: u64) -> Vec<TableTierInfo> {
        let catalog = self.catalog_snapshot();
        let tracker = self.tier_access.lock().unwrap();
        catalog
            .tables
            .iter()
            .map(|table| {
                let cold_records = self.engine.cold_records_for_table(table.id);
                let last = tracker.last_access(table.id);
                let classified = policy.classify(last, now_secs);
                TableTierInfo {
                    table: table.name.clone(),
                    // A table with cold records that was accessed
                    // recently is mid-promotion: report its access
                    // tier; cold_records shows what remains cold.
                    tier: if cold_records > 0 && classified == Tier::Cold {
                        Tier::Cold
                    } else {
                        classified
                    },
                    last_access_secs: last,
                    access_count: tracker.access_count(table.id),
                    cold_records,
                    rows: self.engine.table_row_count(table.id),
                }
            })
            .collect()
    }

    /// Apply the tier policy at `now_secs`: demote Cold tables,
    /// promote Hot/Warm tables that still have cold records.
    /// Unknown (never-accessed, unseeded) tables are seeded at
    /// `now_secs` and left alone unless `demote_unseen` is true.
    pub fn apply_tier_policy(
        &self,
        policy: &TierPolicy,
        now_secs: u64,
        demote_unseen: bool,
    ) -> vazi_core::Result<TierReport> {
        let catalog = self.catalog_snapshot();
        let mut report = TierReport::default();
        for table in &catalog.tables {
            let (last, _count) = {
                let mut tracker = self.tier_access.lock().unwrap();
                let last = tracker.last_access(table.id);
                if last.is_none() && !demote_unseen {
                    tracker.seed(table.id, now_secs);
                }
                (last, tracker.access_count(table.id))
            };
            if last.is_none() && !demote_unseen {
                continue;
            }
            let tier = policy.classify(last, now_secs);
            let cold_records = self.engine.cold_records_for_table(table.id);
            match tier {
                Tier::Cold if cold_records == 0 => {
                    let demoted = self.engine.demote_table(table.id)?;
                    if demoted > 0 {
                        report.demoted_tables.push(table.name.clone());
                        report.demoted_records += demoted;
                    }
                }
                Tier::Hot | Tier::Warm if cold_records > 0 => {
                    let promoted = self.engine.promote_table(table.id)?;
                    if promoted > 0 {
                        report.promoted_tables.push(table.name.clone());
                        report.promoted_records += promoted;
                    }
                }
                _ => {}
            }
        }
        report.tables = self.table_tiers(policy, now_secs);
        Ok(report)
    }

    /// Explicitly demote one table to the cold tier.
    pub fn demote_table(&self, table: &str) -> vazi_core::Result<usize> {
        let catalog = self.catalog_snapshot();
        let table_def = catalog.table(table).ok_or_else(|| {
            vazi_core::VaziError::new(
                vazi_core::ErrorCode::UndefinedTable,
                format!("table {table} does not exist"),
            )
        })?;
        self.engine.demote_table(table_def.id)
    }

    /// Explicitly promote one table back to the heap.
    pub fn promote_table(&self, table: &str) -> vazi_core::Result<usize> {
        let catalog = self.catalog_snapshot();
        let table_def = catalog.table(table).ok_or_else(|| {
            vazi_core::VaziError::new(
                vazi_core::ErrorCode::UndefinedTable,
                format!("table {table} does not exist"),
            )
        })?;
        self.engine.promote_table(table_def.id)
    }

    pub fn tier_stats(&self) -> TierStats {
        self.engine.tier_stats()
    }

    pub fn wal_stats(&self) -> vazi_storage::WalStats {
        self.engine.wal_stats()
    }
}

/// Tables a statement touches (plain names, for access recording).
fn statement_tables(stmt: &Statement) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    match stmt {
        Statement::Select(select) => {
            for table_ref in
                std::iter::once(&select.from).chain(select.joins.iter().map(|j| &j.table))
            {
                if table_ref.func_args.is_none() && !table_ref.name.is_empty() {
                    out.push(table_ref.name.clone());
                }
            }
            for (_, _, part) in &select.unions {
                out.extend(statement_tables(&Statement::Select(Box::new(part.clone()))));
            }
        }
        Statement::Insert { table, .. }
        | Statement::Update { table, .. }
        | Statement::Delete { table, .. } => out.push(table.clone()),
        Statement::Explain { inner, .. } => out.extend(statement_tables(inner)),
        _ => {}
    }
    out
}

/// Statement hook: record table access; promote cold tables on
/// access only when this session enabled `tiered_storage`.
pub(crate) fn record_statement_access(session: &mut Session, stmt: &Statement) {
    let tables = statement_tables(stmt);
    if tables.is_empty() {
        return;
    }
    let catalog = session.db.catalog_snapshot();
    let now = now_secs();
    let tiering_enabled = matches!(
        session
            .config
            .get("tiered_storage")
            .map(|v| v.trim().to_ascii_lowercase())
            .as_deref(),
        Some("on") | Some("true") | Some("1") | Some("yes")
    );
    let mut promote: Vec<u64> = Vec::new();
    {
        let mut tracker = session.db.tier_access.lock().unwrap();
        for name in &tables {
            if let Some(table) = catalog.table(name) {
                tracker.record(table.id, now);
                if tiering_enabled {
                    promote.push(table.id);
                }
            }
        }
    }
    // Promotion after releasing the tracker lock; failures are
    // recorded via audit and never fail the user's statement (the
    // data remains readable from cold either way).
    for table_id in promote {
        if session.db.engine.cold_records_for_table(table_id) > 0 {
            if let Err(e) = session.db.engine.promote_table(table_id) {
                session.db.audit(
                    "tiered_storage",
                    "promotion",
                    "promote_table",
                    "failure",
                    &e.message,
                );
            }
        }
    }
}
