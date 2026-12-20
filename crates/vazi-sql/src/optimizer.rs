//! Cost-based optimizer estimates (wave-2 workstream B).
//!
//! Statistics come from `ANALYZE`: the persisted catalog `TableStats`
//! (exact row count, per-column distinct/null counts) plus in-memory
//! extended statistics collected by the same ANALYZE pass (numeric
//! min/max and the most-common value with its frequency, per column).
//! Extended stats live only in this process (see `VaziDb`); after a
//! restart the optimizer falls back to distinct-count selectivity
//! until the next ANALYZE. Nothing here changes results: it only
//! chooses between access paths that return identical rows, and only
//! when statistics exist. Without ANALYZE stats the historical
//! rule-based choice (use a usable index) is preserved exactly, so
//! un-analyzed small tables keep their previous plans.
//!
//! Cost model (arbitrary units, calibrated to this engine, where a
//! sequential scan clones every visible record and an index scan
//! clones only matched records but pays tree descent + row-id sort):
//!
//! * seq scan:   `rows`
//! * index scan: `2 + log2(rows + 1) + est_matched * 1.2`
//!
//! An index therefore wins unless the predicate matches almost the
//! whole table, which is the honest break-even for an in-memory
//! MVCC store that materialises records either way.

use crate::parser::{BinaryOp, Expr};
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;
use vazi_catalog::{Catalog, TableDef};
use vazi_core::FieldId;
use vazi_types::Value;

/// Per-column extended statistics from the last ANALYZE in this
/// process. `mcv` is (value, frequency as a fraction of non-null
/// rows). `min`/`max` are numeric bounds as f64 when every non-null
/// value was numeric.
#[derive(Debug, Clone, Default)]
pub struct ColumnExtStats {
    pub min: Option<f64>,
    pub max: Option<f64>,
    pub mcv: Option<(Value, f64)>,
}

/// table_id -> field_id -> extended stats.
pub type ExtendedStats = HashMap<u64, HashMap<FieldId, ColumnExtStats>>;

thread_local! {
    /// Extended stats snapshot for the statement executing on this
    /// thread (installed by the session entry point, like the
    /// parallel config). Planner code reads it without threading a
    /// new parameter through every call site.
    static CURRENT_EXTENDED: RefCell<Option<Arc<ExtendedStats>>> =
        const { RefCell::new(None) };
}

pub(crate) fn set_current_extended(
    stats: Option<Arc<ExtendedStats>>,
) -> Option<Arc<ExtendedStats>> {
    CURRENT_EXTENDED.with(|c| std::mem::replace(&mut *c.borrow_mut(), stats))
}

pub(crate) fn restore_current_extended(prev: Option<Arc<ExtendedStats>>) {
    CURRENT_EXTENDED.with(|c| *c.borrow_mut() = prev);
}

fn column_ext(table_id: u64, field_id: FieldId) -> Option<ColumnExtStats> {
    CURRENT_EXTENDED.with(|c| {
        c.borrow()
            .as_ref()
            .and_then(|all| all.get(&table_id))
            .and_then(|cols| cols.get(&field_id))
            .cloned()
    })
}

/// Estimated cost/rows for scanning one table with pushed predicates.
#[derive(Debug, Clone)]
pub struct ScanEstimate {
    /// Estimated table row count (ANALYZE), if known.
    pub table_rows: Option<u64>,
    /// Estimated rows after pushed predicates.
    pub est_rows: f64,
    pub seq_cost: f64,
    /// Cost of the candidate index scan, when one is usable and
    /// statistics exist to price it.
    pub index_cost: Option<f64>,
    /// True when statistics exist and seq scan is cheaper than the
    /// candidate index scan (the planner then drops the index).
    pub prefer_seq: bool,
}

fn const_numeric(expr: &Expr, params: &[Value]) -> Option<f64> {
    let v = match expr {
        Expr::Literal(v) => v.clone(),
        Expr::Param(i) => params.get(*i)?.clone(),
        Expr::Unary {
            op: crate::parser::UnaryOp::Neg,
            expr,
        } => {
            return const_numeric(expr, params).map(|x| -x);
        }
        _ => return None,
    };
    vazi_txn::as_f64(&v)
}

fn const_value(expr: &Expr, params: &[Value]) -> Option<Value> {
    match expr {
        Expr::Literal(v) => Some(v.clone()),
        Expr::Param(i) => params.get(*i).cloned(),
        Expr::Unary {
            op: crate::parser::UnaryOp::Neg,
            expr,
        } => match const_value(expr, params)? {
            Value::Int64(x) => Some(Value::Int64(-x)),
            Value::Float64(x) => Some(Value::Float64(-x)),
            _ => None,
        },
        _ => None,
    }
}

/// Selectivity (fraction of rows kept) of one pushed conjunct on
/// `table`, or None when it cannot be estimated from stats.
/// `distinct`/`nulls` are the ANALYZE counts for the column.
fn conjunct_selectivity(
    table: &TableDef,
    conj: &Expr,
    params: &[Value],
    stats: &vazi_catalog::TableStats,
) -> Option<f64> {
    let rows = stats.row_count.max(1) as f64;
    let (col_name, op, const_expr, flipped) = match conj {
        Expr::Binary { op, left, right } => match (&**left, &**right) {
            (Expr::Column { name, .. }, _) => (name.clone(), *op, &**right, false),
            (_, Expr::Column { name, .. }) => (name.clone(), *op, &**left, true),
            _ => return None,
        },
        Expr::IsNull { expr, negated } => {
            if let Expr::Column { name, .. } = &**expr {
                let col = table.column(name)?;
                let (_, _, nulls) = stats.columns.iter().find(|(f, _, _)| *f == col.field_id)?;
                let null_frac = *nulls as f64 / rows;
                return Some(if *negated { 1.0 - null_frac } else { null_frac });
            }
            return None;
        }
        _ => return None,
    };
    let col = table.column(&col_name)?;
    let (_, distinct, nulls) = stats.columns.iter().find(|(f, _, _)| *f == col.field_id)?;
    let non_null_frac = 1.0 - (*nulls as f64 / rows);
    let op = if flipped {
        match op {
            BinaryOp::Lt => BinaryOp::Gt,
            BinaryOp::Le => BinaryOp::Ge,
            BinaryOp::Gt => BinaryOp::Lt,
            BinaryOp::Ge => BinaryOp::Le,
            other => other,
        }
    } else {
        op
    };
    match op {
        BinaryOp::Eq => {
            if col.primary_key || col.unique {
                return Some(1.0 / rows);
            }
            // MCV-aware: a dominant value keeps its real frequency,
            // any other value shares the remainder over distinct-1.
            if let Some(ext) = column_ext(table.id, col.field_id) {
                if let (Some((mcv, freq)), Some(want)) = (&ext.mcv, const_value(const_expr, params))
                {
                    let sel = if vazi_txn::values_equal(mcv, &want) {
                        *freq
                    } else if *distinct > 1 {
                        (1.0 - freq) / (*distinct - 1) as f64
                    } else {
                        0.0
                    };
                    return Some((sel * non_null_frac).clamp(0.0, 1.0));
                }
            }
            if *distinct == 0 {
                return Some(0.0);
            }
            Some((non_null_frac / *distinct as f64).clamp(0.0, 1.0))
        }
        BinaryOp::Ne => {
            if *distinct == 0 {
                return Some(0.0);
            }
            Some((non_null_frac * (1.0 - 1.0 / *distinct as f64)).clamp(0.0, 1.0))
        }
        BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge => {
            // Range selectivity from numeric min/max when ANALYZE
            // collected them in this process; otherwise the classic
            // 1/3 default for an open-ended range.
            if let (Some(ext), Some(bound)) = (
                column_ext(table.id, col.field_id),
                const_numeric(const_expr, params),
            ) {
                if let (Some(min), Some(max)) = (ext.min, ext.max) {
                    if max > min {
                        let frac_below = ((bound - min) / (max - min)).clamp(0.0, 1.0);
                        let sel = match op {
                            BinaryOp::Lt | BinaryOp::Le => frac_below,
                            _ => 1.0 - frac_below,
                        };
                        return Some((sel * non_null_frac).clamp(0.0, 1.0));
                    }
                    // Single distinct numeric value.
                    let sel = match op {
                        BinaryOp::Lt => {
                            if min < bound {
                                1.0
                            } else {
                                0.0
                            }
                        }
                        BinaryOp::Le => {
                            if min <= bound {
                                1.0
                            } else {
                                0.0
                            }
                        }
                        BinaryOp::Gt => {
                            if min > bound {
                                1.0
                            } else {
                                0.0
                            }
                        }
                        _ => {
                            if min >= bound {
                                1.0
                            } else {
                                0.0
                            }
                        }
                    };
                    return Some(sel * non_null_frac);
                }
            }
            Some(non_null_frac / 3.0)
        }
        _ => None,
    }
}

/// Estimate rows/cost for one table scan. `has_index_candidate`
/// prices the index alternative; without ANALYZE stats the estimate
/// is empty and `prefer_seq` is false (legacy rule-based choice).
pub fn estimate_scan(
    catalog: &Catalog,
    table: &TableDef,
    pushed: &[Expr],
    params: &[Value],
    has_index_candidate: bool,
) -> ScanEstimate {
    let stats = catalog
        .table_stats
        .iter()
        .find(|st| st.table_id == table.id);
    let Some(stats) = stats else {
        return ScanEstimate {
            table_rows: None,
            est_rows: 0.0,
            seq_cost: 0.0,
            index_cost: None,
            prefer_seq: false,
        };
    };
    let rows = stats.row_count as f64;
    let mut selectivity = 1.0f64;
    for conj in pushed {
        if let Some(sel) = conjunct_selectivity(table, conj, params, stats) {
            selectivity *= sel;
        }
    }
    let est_rows = (rows * selectivity).max(if stats.row_count > 0 && selectivity > 0.0 {
        1.0
    } else {
        0.0
    });
    let seq_cost = rows.max(1.0);
    let index_cost = if has_index_candidate {
        Some(2.0 + (rows + 1.0).log2() + est_rows * 1.2)
    } else {
        None
    };
    let prefer_seq = index_cost.map(|c| c > seq_cost).unwrap_or(false);
    ScanEstimate {
        table_rows: Some(stats.row_count),
        est_rows,
        seq_cost,
        index_cost,
        prefer_seq,
    }
}

/// Estimated row count for join ordering: ANALYZE stats when present,
/// materialised-source length when the caller supplies it.
pub fn estimated_table_rows(catalog: &Catalog, table_id: u64) -> Option<f64> {
    catalog
        .table_stats
        .iter()
        .find(|st| st.table_id == table_id)
        .map(|st| st.row_count as f64)
}
