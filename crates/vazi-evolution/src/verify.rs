//! Branch diff reports + advisor apply-and-verify loop
//! (wave-2 workstream F; see `docs/BRANCHING_VERIFICATION.md`).
//!
//! Two gaps this module closes, building on what already exists
//! (CoW `fork_branch`/`promote_branch`/`discard_branch`, the Verified
//! Evolution Gate's branch proof, and the advisory-only
//! [`crate::advisor`]):
//!
//! 1. [`branch_diff`] — a concrete main-vs-branch report: tables and
//!    indexes added/removed, per-table column changes, per-table row
//!    counts, and integrity totals on both sides. The gate proves a
//!    *change*; this answers "what exactly differs between these two
//!    databases right now", including multi-model tables (JSON /
//!    VECTOR / GEO columns are ordinary columns here).
//! 2. [`verify_index_recommendation`] — the adaptive-intelligence
//!    apply-and-verify loop. The advisor only ever *recommends*;
//!    this function proves a recommendation before anyone applies it:
//!    fork a shadow branch, replay the recorded workload on main and
//!    on the branch (with the suggested index created only there),
//!    require byte-identical results, and accept only if the work
//!    measurably drops (rows examined via `EXPLAIN ANALYZE`, with
//!    median wall time as a secondary signal). Applying to main is
//!    opt-in (`apply_if_verified`) and happens only on acceptance —
//!    a rejected suggestion leaves main untouched.

use crate::advisor::IndexRecommendation;
use crate::gate::{check_integrity, IntegrityReport};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;
use vazi_core::{Result, VaziError};
use vazi_sql::{discard_branch, format_value, VaziDb};
use vazi_types::Value;

// ---------------------------------------------------------------------------
// 1. Branch diff
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq)]
pub struct TableDiff {
    pub table: String,
    pub columns_added: Vec<String>,
    pub columns_removed: Vec<String>,
    /// `"name: OldType -> NewType"` entries.
    pub columns_type_changed: Vec<String>,
    pub rows_main: u64,
    pub rows_branch: u64,
}

impl TableDiff {
    pub fn is_empty(&self) -> bool {
        self.columns_added.is_empty()
            && self.columns_removed.is_empty()
            && self.columns_type_changed.is_empty()
            && self.rows_main == self.rows_branch
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct BranchDiffReport {
    pub tables_added: Vec<String>,
    pub tables_removed: Vec<String>,
    pub indexes_added: Vec<String>,
    pub indexes_removed: Vec<String>,
    /// One entry per table present on both sides (changed or not).
    pub tables: Vec<TableDiff>,
    pub integrity_main: IntegrityReport,
    pub integrity_branch: IntegrityReport,
}

impl BranchDiffReport {
    /// True when schema, indexes and row counts are identical.
    /// (Row *contents* are compared by workload replay in the gate,
    /// not here — see docs for the honest limit.)
    pub fn is_empty(&self) -> bool {
        self.tables_added.is_empty()
            && self.tables_removed.is_empty()
            && self.indexes_added.is_empty()
            && self.indexes_removed.is_empty()
            && self.tables.iter().all(TableDiff::is_empty)
    }

    pub fn render(&self) -> String {
        let mut lines = vec![format!(
            "branch diff: {} table(s) added, {} removed, {} index(es) added, {} removed; integrity violations main={} branch={}",
            self.tables_added.len(),
            self.tables_removed.len(),
            self.indexes_added.len(),
            self.indexes_removed.len(),
            self.integrity_main.total_violations(),
            self.integrity_branch.total_violations(),
        )];
        lines.push(format!(
            "فرق الفرع: {} جدول مضاف، {} محذوف، {} فهرس مضاف، {} محذوف؛ مخالفات السلامة الرئيسي={} الفرع={}",
            self.tables_added.len(),
            self.tables_removed.len(),
            self.indexes_added.len(),
            self.indexes_removed.len(),
            self.integrity_main.total_violations(),
            self.integrity_branch.total_violations(),
        ));
        for t in &self.tables_added {
            lines.push(format!("+ table {t}"));
        }
        for t in &self.tables_removed {
            lines.push(format!("- table {t}"));
        }
        for i in &self.indexes_added {
            lines.push(format!("+ index {i}"));
        }
        for i in &self.indexes_removed {
            lines.push(format!("- index {i}"));
        }
        for t in &self.tables {
            if t.is_empty() {
                continue;
            }
            lines.push(format!(
                "table {}: rows {} -> {}; columns +{:?} -{:?} type-changed {:?}",
                t.table,
                t.rows_main,
                t.rows_branch,
                t.columns_added,
                t.columns_removed,
                t.columns_type_changed
            ));
        }
        if self.is_empty() {
            lines.push("no differences: schema, indexes and row counts match".to_string());
        }
        lines.join("\n")
    }
}

fn row_count(db: &Arc<VaziDb>, table: &str) -> Result<u64> {
    let mut s = db.session();
    let r = s.execute(&format!("SELECT COUNT(*) FROM {table}"), &[]);
    s.disconnect();
    match r?.rows.first().and_then(|row| row.first()) {
        Some(Value::Int64(n)) => Ok((*n).max(0) as u64),
        other => Err(VaziError::invalid(format!(
            "COUNT(*) on {table} returned {other:?}"
        ))),
    }
}

/// Compare two open databases (typically main and a forked branch).
pub fn branch_diff(main: &Arc<VaziDb>, branch: &Arc<VaziDb>) -> Result<BranchDiffReport> {
    let cat_main = main.catalog_snapshot();
    let cat_branch = branch.catalog_snapshot();

    let main_tables: BTreeMap<&str, &vazi_catalog::TableDef> = cat_main
        .tables
        .iter()
        .map(|t| (t.name.as_str(), t))
        .collect();
    let branch_tables: BTreeMap<&str, &vazi_catalog::TableDef> = cat_branch
        .tables
        .iter()
        .map(|t| (t.name.as_str(), t))
        .collect();

    let tables_added: Vec<String> = branch_tables
        .keys()
        .filter(|n| !main_tables.contains_key(**n))
        .map(|n| n.to_string())
        .collect();
    let tables_removed: Vec<String> = main_tables
        .keys()
        .filter(|n| !branch_tables.contains_key(**n))
        .map(|n| n.to_string())
        .collect();

    let main_indexes: Vec<&str> = cat_main.indexes.iter().map(|i| i.name.as_str()).collect();
    let branch_indexes: Vec<&str> = cat_branch.indexes.iter().map(|i| i.name.as_str()).collect();
    let indexes_added: Vec<String> = branch_indexes
        .iter()
        .filter(|n| !main_indexes.contains(n))
        .map(|n| n.to_string())
        .collect();
    let indexes_removed: Vec<String> = main_indexes
        .iter()
        .filter(|n| !branch_indexes.contains(n))
        .map(|n| n.to_string())
        .collect();

    let mut tables = Vec::new();
    for (name, main_table) in &main_tables {
        let Some(branch_table) = branch_tables.get(name) else {
            continue;
        };
        let main_cols: BTreeMap<&str, String> = main_table
            .active_columns()
            .iter()
            .map(|c| (c.name.as_str(), format!("{:?}", c.ty)))
            .collect();
        let branch_cols: BTreeMap<&str, String> = branch_table
            .active_columns()
            .iter()
            .map(|c| (c.name.as_str(), format!("{:?}", c.ty)))
            .collect();
        let columns_added: Vec<String> = branch_cols
            .keys()
            .filter(|n| !main_cols.contains_key(**n))
            .map(|n| n.to_string())
            .collect();
        let columns_removed: Vec<String> = main_cols
            .keys()
            .filter(|n| !branch_cols.contains_key(**n))
            .map(|n| n.to_string())
            .collect();
        let columns_type_changed: Vec<String> = main_cols
            .iter()
            .filter_map(|(col, ty)| {
                branch_cols
                    .get(col)
                    .filter(|branch_ty| *branch_ty != ty)
                    .map(|branch_ty| format!("{col}: {ty} -> {branch_ty}"))
            })
            .collect();
        tables.push(TableDiff {
            table: name.to_string(),
            columns_added,
            columns_removed,
            columns_type_changed,
            rows_main: row_count(main, name)?,
            rows_branch: row_count(branch, name)?,
        });
    }

    Ok(BranchDiffReport {
        tables_added,
        tables_removed,
        indexes_added,
        indexes_removed,
        tables,
        integrity_main: check_integrity(main),
        integrity_branch: check_integrity(branch),
    })
}

// ---------------------------------------------------------------------------
// 2. Advisor apply-and-verify
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AdvisorVerifyOptions {
    /// Timed repetitions per workload query (median is reported).
    pub runs: usize,
    /// Explicit opt-in: create the index on main, but only if the
    /// shadow proof accepts it. Default false = recommend-only.
    pub apply_if_verified: bool,
}

impl Default for AdvisorVerifyOptions {
    fn default() -> Self {
        Self {
            runs: 5,
            apply_if_verified: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct AdvisorVerificationReport {
    pub ddl: String,
    pub accepted: bool,
    /// True only when `apply_if_verified` was set, the proof passed,
    /// and the DDL was executed on main.
    pub applied: bool,
    pub results_identical: bool,
    pub examined_before: u64,
    pub examined_after: u64,
    pub median_micros_before: u64,
    pub median_micros_after: u64,
    pub reason_en: String,
    pub reason_ar: String,
}

impl AdvisorVerificationReport {
    pub fn render(&self) -> String {
        format!(
            "advisor verify {}: {} (applied={}) examined {} -> {}, median {}us -> {}us, results identical={}\n{}\n{}",
            self.ddl,
            if self.accepted { "ACCEPTED" } else { "REJECTED" },
            self.applied,
            self.examined_before,
            self.examined_after,
            self.median_micros_before,
            self.median_micros_after,
            self.results_identical,
            self.reason_en,
            self.reason_ar,
        )
    }
}

struct Measurement {
    fingerprint: String,
    examined: u64,
    median_micros: u64,
}

fn measure(db: &Arc<VaziDb>, workload: &[String], runs: usize) -> Result<Measurement> {
    let mut session = db.session();
    let mut fingerprint = String::new();
    let mut examined: u64 = 0;
    let mut samples: Vec<u64> = Vec::new();
    for sql in workload {
        // Result fingerprint (exact rows, in order).
        let result = session.execute(sql, &[])?;
        for row in &result.rows {
            for cell in row {
                fingerprint.push_str(&format_value(cell));
                fingerprint.push('\u{1f}');
            }
            fingerprint.push('\u{1e}');
        }
        fingerprint.push('\u{1d}');
        // Rows examined, from the engine's own EXPLAIN ANALYZE stats.
        let plan = session.execute(&format!("EXPLAIN ANALYZE {sql}"), &[])?;
        for row in &plan.rows {
            if let Some(Value::Text(line)) = row.first() {
                for token in line.split_whitespace() {
                    if let Some(n) = token.strip_prefix("examined=") {
                        examined += n.parse::<u64>().unwrap_or(0);
                    }
                }
            }
        }
        // Timing: one warmup, then `runs` samples.
        let _ = session.execute(sql, &[])?;
        for _ in 0..runs.max(1) {
            let start = Instant::now();
            let _ = session.execute(sql, &[])?;
            samples.push(start.elapsed().as_micros() as u64);
        }
    }
    session.disconnect();
    samples.sort_unstable();
    let median_micros = samples.get(samples.len() / 2).copied().unwrap_or(0);
    Ok(Measurement {
        fingerprint,
        examined,
        median_micros,
    })
}

/// Prove (or refute) one advisor index recommendation on a shadow
/// branch. Main is modified only when `options.apply_if_verified`
/// is set AND the proof accepts.
pub fn verify_index_recommendation(
    db: &Arc<VaziDb>,
    recommendation: &IndexRecommendation,
    workload: &[String],
    options: AdvisorVerifyOptions,
) -> Result<AdvisorVerificationReport> {
    if workload.is_empty() {
        return Err(VaziError::invalid(
            "advisor verification needs a non-empty recorded workload",
        ));
    }
    for sql in workload {
        let head = sql.trim_start().to_ascii_lowercase();
        if !(head.starts_with("select") || head.starts_with("with")) {
            return Err(VaziError::invalid(format!(
                "advisor verification replays read queries only, got: {sql}"
            )));
        }
    }

    let before = measure(db, workload, options.runs)?;

    // Shadow branch: the suggested index exists only there.
    // Counter: parallel verifications starting in the same
    // microsecond must not share (and remove) one branch directory.
    static BRANCH_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let branch_dir = std::env::temp_dir().join(format!(
        "vazi-advisor-verify-{}-{}-{}",
        std::process::id(),
        crate::now_micros(),
        BRANCH_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&branch_dir);
    db.fork_branch(&branch_dir)?;
    let after = (|| -> Result<Measurement> {
        let branch = VaziDb::open(&branch_dir)?;
        {
            let mut s = branch.session();
            let applied = s.execute(&recommendation.ddl, &[]);
            s.disconnect();
            applied?;
        }
        measure(&branch, workload, options.runs)
    })();
    let _ = discard_branch(&branch_dir);
    let after = after?;

    let results_identical = before.fingerprint == after.fingerprint;
    let examined_improved = after.examined < before.examined;
    // Timing alone is noisy; accept on time only when examined did
    // not get worse and the median at least halved.
    let time_improved = after.examined <= before.examined
        && before.median_micros >= 200
        && after.median_micros * 2 <= before.median_micros;
    let accepted = results_identical && (examined_improved || time_improved);

    let (reason_en, reason_ar) = if !results_identical {
        (
            "rejected: workload results differ with the index; main untouched".to_string(),
            "مرفوض: نتائج عبء العمل تختلف مع الفهرس؛ الرئيسي لم يُمس".to_string(),
        )
    } else if accepted {
        (
            format!(
                "accepted: identical results, rows examined {} -> {}",
                before.examined, after.examined
            ),
            format!(
                "مقبول: نتائج مطابقة، الصفوف المفحوصة {} -> {}",
                before.examined, after.examined
            ),
        )
    } else {
        (
            format!(
                "rejected: no measurable improvement (examined {} -> {}, median {}us -> {}us); main untouched",
                before.examined, after.examined, before.median_micros, after.median_micros
            ),
            format!(
                "مرفوض: لا تحسّن قابل للقياس (المفحوص {} -> {})؛ الرئيسي لم يُمس",
                before.examined, after.examined
            ),
        )
    };

    let mut applied = false;
    if accepted && options.apply_if_verified {
        let mut s = db.session();
        let r = s.execute(&recommendation.ddl, &[]);
        s.disconnect();
        r?;
        applied = true;
    }

    Ok(AdvisorVerificationReport {
        ddl: recommendation.ddl.clone(),
        accepted,
        applied,
        results_identical,
        examined_before: before.examined,
        examined_after: after.examined,
        median_micros_before: before.median_micros,
        median_micros_after: after.median_micros,
        reason_en,
        reason_ar,
    })
}
