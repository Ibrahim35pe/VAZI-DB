//! Vectorized (columnar-chunk) execution for scan+filter+aggregate
//! queries (wave-2 workstream B).
//!
//! Eligible shape, deliberately narrow so semantics can be proven
//! identical to the row executor:
//!
//! * single table, no joins/CTEs/unions/HAVING/DISTINCT/locking/
//!   grouping-sets; GROUP BY at most one plain column;
//! * projections are `count(*|col)`, `sum(col)`, `avg(col)`,
//!   `min(col)`, `max(col)` (plus the group column when grouped);
//! * WHERE is a conjunction of `col <cmp> numeric-const`,
//!   `col IS [NOT] NULL`, or a boolean literal;
//! * ORDER BY, when present, uses literal output positions only
//!   (the shared serial tail then sorts/limits exactly as row path).
//!
//! Execution processes the scanned records in chunks of
//! [`CHUNK_ROWS`]: predicate columns are extracted into typed arrays
//! (i128/f64 + nulls), a selection bitmap is computed per chunk, and
//! aggregate accumulators consume selected values in original row
//! order. Row-order accumulation is what makes float `sum`/`avg`
//! bit-identical to the row path (no reassociation), and integer
//! `sum` reproduces the row path's prefix-overflow error. Anything
//! outside the shape — including a non-numeric value encountered
//! mid-scan — returns `None` and the caller runs the row executor
//! unchanged (fallback, never a different answer).
//!
//! Configuration: `SET vectorized_execution = on|off` (default on)
//! and `SET vectorized_min_rows = N` (default 512) per session.

use crate::parser::{BinaryOp, Expr, Projection, SelectStmt, UnaryOp};
use crate::query::{projection_columns, ProjectedRows, TablePlan};
use crate::value::compare_values;
use std::cell::Cell;
use std::cmp::Ordering;
use std::collections::HashMap;
use vazi_core::{FieldId, Result, VaziError};
use vazi_txn::canonical_key;
use vazi_types::{Record, Value};

pub const CHUNK_ROWS: usize = 1024;
pub const DEFAULT_MIN_ROWS: usize = 512;

#[derive(Debug, Clone, Copy)]
pub struct VectorizedConfig {
    pub enabled: bool,
    pub min_rows: usize,
}

impl Default for VectorizedConfig {
    fn default() -> Self {
        VectorizedConfig {
            enabled: true,
            min_rows: DEFAULT_MIN_ROWS,
        }
    }
}

thread_local! {
    static CURRENT: Cell<Option<VectorizedConfig>> = const { Cell::new(None) };
}

pub(crate) fn set_current(cfg: VectorizedConfig) -> Option<VectorizedConfig> {
    CURRENT.with(|c| c.replace(Some(cfg)))
}

pub(crate) fn restore_current(prev: Option<VectorizedConfig>) {
    CURRENT.with(|c| c.set(prev));
}

pub(crate) fn current() -> VectorizedConfig {
    CURRENT.with(|c| c.get()).unwrap_or_default()
}

impl VectorizedConfig {
    pub fn from_session_config(config: &HashMap<String, String>) -> Self {
        let mut cfg = VectorizedConfig::default();
        if let Some(v) = config.get("vectorized_execution") {
            cfg.enabled = matches!(v.to_ascii_lowercase().as_str(), "on" | "true" | "1" | "yes");
        }
        if let Some(v) = config
            .get("vectorized_min_rows")
            .and_then(|v| v.parse::<usize>().ok())
        {
            cfg.min_rows = v;
        }
        cfg
    }
}

#[derive(Debug, Clone, Default)]
pub struct VectorizedStats {
    pub chunks: usize,
    pub scanned_rows: usize,
    pub selected_rows: usize,
    pub grouped: bool,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Num {
    Null,
    Int(i128),
    Float(f64),
}

fn num_of(v: &Value) -> Option<Num> {
    Some(match v {
        Value::Null => Num::Null,
        Value::Int16(x) => Num::Int(*x as i128),
        Value::Int32(x) => Num::Int(*x as i128),
        Value::Int64(x) => Num::Int(*x as i128),
        Value::UInt64(x) => Num::Int(*x as i128),
        Value::Float64(x) => Num::Float(*x),
        Value::Float32(x) => Num::Float(*x as f64),
        _ => return None,
    })
}

fn num_cmp(a: Num, b: Num) -> Option<Ordering> {
    match (a, b) {
        (Num::Null, _) | (_, Num::Null) => None,
        (Num::Int(x), Num::Int(y)) => Some(x.cmp(&y)),
        (Num::Int(x), Num::Float(y)) => (x as f64).partial_cmp(&y),
        (Num::Float(x), Num::Int(y)) => x.partial_cmp(&(y as f64)),
        (Num::Float(x), Num::Float(y)) => x.partial_cmp(&y),
    }
}

#[derive(Debug, Clone)]
enum Pred {
    Cmp {
        field: FieldId,
        op: BinaryOp,
        bound: Num,
    },
    IsNull {
        field: FieldId,
        negated: bool,
    },
    Const(bool),
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum AggKind {
    CountStar,
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

#[derive(Debug, Clone)]
enum Proj {
    GroupKey,
    Agg {
        kind: AggKind,
        field: Option<FieldId>,
    },
}

struct Plan {
    preds: Vec<Pred>,
    projs: Vec<Proj>,
    group_field: Option<FieldId>,
}

fn resolve_column(plan: &TablePlan, expr: &Expr) -> Option<FieldId> {
    match expr {
        Expr::Column { qualifier, name } => {
            if let Some(q) = qualifier {
                if !q.eq_ignore_ascii_case(&plan.alias) {
                    return None;
                }
            }
            plan.table.column(name).map(|c| c.field_id)
        }
        _ => None,
    }
}

fn const_num(expr: &Expr, params: &[Value]) -> Option<Num> {
    match expr {
        Expr::Literal(v) => num_of(v),
        Expr::Param(i) => params.get(*i).and_then(num_of),
        Expr::Unary {
            op: UnaryOp::Neg,
            expr,
        } => match const_num(expr, params)? {
            Num::Int(x) => Some(Num::Int(-x)),
            Num::Float(x) => Some(Num::Float(-x)),
            Num::Null => Some(Num::Null),
        },
        _ => None,
    }
}

fn conjuncts(expr: &Expr, out: &mut Vec<Expr>) {
    match expr {
        Expr::Binary {
            op: BinaryOp::And,
            left,
            right,
        } => {
            conjuncts(left, out);
            conjuncts(right, out);
        }
        other => out.push(other.clone()),
    }
}

/// Shape check shared by execution and EXPLAIN. Returns the compiled
/// vectorized plan when the query is eligible (row-count threshold
/// and the on/off switch are checked by the caller).
fn compile(select: &SelectStmt, plan: &TablePlan, params: &[Value]) -> Option<Plan> {
    if !select.joins.is_empty()
        || !select.ctes.is_empty()
        || !select.unions.is_empty()
        || select.distinct
        || select.having.is_some()
        || select.grouping_sets.is_some()
        || select.locking.is_some()
        || select.from.name.is_empty()
        || select.from.func_args.is_some()
        || crate::query::strict_group_by()
    {
        return None;
    }
    // ORDER BY literal positions only (shared tail sorts).
    for (expr, _, _) in &select.order_by {
        match expr {
            Expr::Literal(Value::Int64(n))
                if *n >= 1 && (*n as usize) <= select.projections.len() => {}
            _ => return None,
        }
    }
    let group_field = match select.group_by.as_slice() {
        [] => None,
        [only] => Some(resolve_column(plan, only)?),
        _ => return None,
    };
    let mut projs = Vec::new();
    let mut has_agg = false;
    for proj in &select.projections {
        let expr = match proj {
            Projection::Expr(e, _) => e,
            Projection::Star(_) => return None,
        };
        if let Some(gf) = group_field {
            if resolve_column(plan, expr) == Some(gf) {
                projs.push(Proj::GroupKey);
                continue;
            }
        }
        let (name, args, star, distinct, filter, agg_order) = match expr {
            Expr::Func {
                name,
                args,
                star,
                distinct,
                filter,
                agg_order,
            } => (name, args, *star, *distinct, filter, agg_order),
            _ => return None,
        };
        if distinct || filter.is_some() || !agg_order.is_empty() {
            return None;
        }
        let kind = match name.as_str() {
            "count" if star => AggKind::CountStar,
            "count" => AggKind::Count,
            "sum" => AggKind::Sum,
            "avg" => AggKind::Avg,
            "min" => AggKind::Min,
            "max" => AggKind::Max,
            _ => return None,
        };
        let field = if kind == AggKind::CountStar {
            if !args.is_empty() {
                return None;
            }
            None
        } else {
            if args.len() != 1 {
                return None;
            }
            Some(resolve_column(plan, &args[0])?)
        };
        has_agg = true;
        projs.push(Proj::Agg { kind, field });
    }
    if !has_agg && group_field.is_none() {
        return None;
    }
    let mut preds = Vec::new();
    if let Some(where_) = &select.where_ {
        let mut parts = Vec::new();
        conjuncts(where_, &mut parts);
        for part in &parts {
            match part {
                Expr::Literal(Value::Bool(b)) => preds.push(Pred::Const(*b)),
                Expr::IsNull { expr, negated } => preds.push(Pred::IsNull {
                    field: resolve_column(plan, expr)?,
                    negated: *negated,
                }),
                Expr::Binary { op, left, right }
                    if matches!(
                        op,
                        BinaryOp::Eq
                            | BinaryOp::Ne
                            | BinaryOp::Lt
                            | BinaryOp::Le
                            | BinaryOp::Gt
                            | BinaryOp::Ge
                    ) =>
                {
                    if let Some(field) = resolve_column(plan, left) {
                        preds.push(Pred::Cmp {
                            field,
                            op: *op,
                            bound: const_num(right, params)?,
                        });
                    } else {
                        let field = resolve_column(plan, right)?;
                        let flipped = match op {
                            BinaryOp::Lt => BinaryOp::Gt,
                            BinaryOp::Le => BinaryOp::Ge,
                            BinaryOp::Gt => BinaryOp::Lt,
                            BinaryOp::Ge => BinaryOp::Le,
                            other => *other,
                        };
                        preds.push(Pred::Cmp {
                            field,
                            op: flipped,
                            bound: const_num(left, params)?,
                        });
                    }
                }
                _ => return None,
            }
        }
    }
    Some(Plan {
        preds,
        projs,
        group_field,
    })
}

/// Whether EXPLAIN should advertise the vectorized path.
pub fn eligible(select: &SelectStmt, plan: &TablePlan, params: &[Value]) -> bool {
    current().enabled && compile(select, plan, params).is_some()
}

#[derive(Debug, Clone)]
enum Acc {
    CountStar(u64),
    Count(u64),
    /// Integer sum: i128 running total, count, first value (returned
    /// verbatim for a single input, like the row path), and whether
    /// any prefix (from the second value on) left i64 range.
    SumInt {
        sum: i128,
        n: u64,
        first: Option<Value>,
        overflow: bool,
    },
    SumFloat {
        sum: f64,
        n: u64,
        first: Option<Value>,
    },
    Avg {
        sum: f64,
        n: u64,
    },
    MinMax {
        best: Option<Value>,
        is_min: bool,
    },
}

impl Acc {
    fn new(kind: AggKind) -> Acc {
        match kind {
            AggKind::CountStar => Acc::CountStar(0),
            AggKind::Count => Acc::Count(0),
            AggKind::Sum => Acc::SumInt {
                sum: 0,
                n: 0,
                first: None,
                overflow: false,
            },
            AggKind::Avg => Acc::Avg { sum: 0.0, n: 0 },
            AggKind::Min => Acc::MinMax {
                best: None,
                is_min: true,
            },
            AggKind::Max => Acc::MinMax {
                best: None,
                is_min: false,
            },
        }
    }

    /// Feed one selected row's aggregate argument. Returns false to
    /// request fallback to the row executor (unexpected type).
    fn feed(&mut self, value: &Value) -> bool {
        match self {
            Acc::CountStar(n) => {
                *n += 1;
                true
            }
            Acc::Count(n) => {
                if *value != Value::Null {
                    *n += 1;
                }
                true
            }
            Acc::SumInt {
                sum,
                n,
                first,
                overflow,
            } => match num_of(value) {
                Some(Num::Null) => true,
                Some(Num::Int(x)) => {
                    if *n == 0 {
                        *first = Some(value.clone());
                    }
                    *sum += x;
                    *n += 1;
                    if *n >= 2 && i64::try_from(*sum).is_err() {
                        *overflow = true;
                    }
                    true
                }
                Some(Num::Float(x)) => {
                    // Row path switches to f64 addition from here.
                    let (prev_sum, prev_n, prev_first) = (*sum, *n, first.clone());
                    *self = Acc::SumFloat {
                        sum: if prev_n == 0 {
                            x
                        } else if prev_n == 1 {
                            // first + x in f64, as arithmetic() does.
                            vazi_txn::as_f64(prev_first.as_ref().unwrap()).unwrap_or(0.0) + x
                        } else {
                            prev_sum as f64 + x
                        },
                        n: prev_n + 1,
                        first: if prev_n == 0 {
                            Some(value.clone())
                        } else {
                            prev_first
                        },
                    };
                    true
                }
                None => false,
            },
            Acc::SumFloat { sum, n, first } => match num_of(value) {
                Some(Num::Null) => true,
                Some(Num::Int(x)) => {
                    if *n == 0 {
                        *first = Some(value.clone());
                        *sum = x as f64;
                    } else {
                        *sum += x as f64;
                    }
                    *n += 1;
                    true
                }
                Some(Num::Float(x)) => {
                    if *n == 0 {
                        *first = Some(value.clone());
                        *sum = x;
                    } else {
                        *sum += x;
                    }
                    *n += 1;
                    true
                }
                None => false,
            },
            Acc::Avg { sum, n } => match num_of(value) {
                Some(Num::Null) => true,
                Some(Num::Int(x)) => {
                    *sum += x as f64;
                    *n += 1;
                    true
                }
                Some(Num::Float(x)) => {
                    *sum += x;
                    *n += 1;
                    true
                }
                None => false,
            },
            Acc::MinMax { best, is_min } => {
                if *value == Value::Null {
                    return true;
                }
                if num_of(value).is_none() {
                    return false;
                }
                match best {
                    None => *best = Some(value.clone()),
                    Some(current) => match compare_values(value, current) {
                        Ok(Some(ord)) => {
                            if (*is_min && ord == Ordering::Less)
                                || (!*is_min && ord == Ordering::Greater)
                            {
                                *best = Some(value.clone());
                            }
                        }
                        // NaN comparisons: row path keeps current best.
                        Ok(None) => {}
                        Err(_) => return false,
                    },
                }
                true
            }
        }
    }

    fn finish(&self) -> Result<Value> {
        Ok(match self {
            Acc::CountStar(n) | Acc::Count(n) => Value::Int64(*n as i64),
            Acc::SumInt {
                sum,
                n,
                first,
                overflow,
            } => {
                if *n == 0 {
                    Value::Null
                } else if *n == 1 {
                    first.clone().unwrap()
                } else if *overflow {
                    return Err(VaziError::invalid("integer overflow"));
                } else {
                    Value::Int64(
                        i64::try_from(*sum).map_err(|_| VaziError::invalid("integer overflow"))?,
                    )
                }
            }
            Acc::SumFloat { sum, n, first } => {
                if *n == 0 {
                    Value::Null
                } else if *n == 1 {
                    first.clone().unwrap()
                } else {
                    Value::Float64(*sum)
                }
            }
            Acc::Avg { sum, n } => {
                if *n == 0 {
                    Value::Null
                } else {
                    Value::Float64(sum / *n as f64)
                }
            }
            Acc::MinMax { best, .. } => best.clone().unwrap_or(Value::Null),
        })
    }
}

struct GroupState {
    key: Value,
    accs: Vec<Option<Acc>>,
}

fn field_value<'a>(
    plan: &TablePlan,
    record: &'a Record,
    field: FieldId,
) -> std::borrow::Cow<'a, Value> {
    match record.get(field) {
        Some(v) => std::borrow::Cow::Borrowed(v),
        None => {
            let default = plan
                .table
                .column_by_field(field)
                .and_then(|c| c.default.clone())
                .unwrap_or(Value::Null);
            std::borrow::Cow::Owned(default)
        }
    }
}

/// Try the vectorized path over already-scanned rows. `None` means
/// ineligible/fallback: the caller runs the row executor.
#[allow(clippy::type_complexity)]
pub fn try_execute(
    select: &SelectStmt,
    plan: &TablePlan,
    rows: &[(u64, Record)],
    params: &[Value],
) -> Option<Result<(ProjectedRows, Vec<String>, usize, VectorizedStats)>> {
    let cfg = current();
    if !cfg.enabled || rows.len() < cfg.min_rows {
        return None;
    }
    let compiled = compile(select, plan, params)?;
    let agg_kinds: Vec<Option<AggKind>> = compiled
        .projs
        .iter()
        .map(|p| match p {
            Proj::Agg { kind, .. } => Some(*kind),
            Proj::GroupKey => None,
        })
        .collect();
    let new_group = |key: Value| GroupState {
        key,
        accs: agg_kinds.iter().map(|k| k.map(Acc::new)).collect(),
    };
    let mut groups: Vec<GroupState> = Vec::new();
    let mut group_index: HashMap<Vec<u8>, usize> = HashMap::new();
    if compiled.group_field.is_none() {
        groups.push(new_group(Value::Null));
    }
    let mut stats = VectorizedStats {
        grouped: compiled.group_field.is_some(),
        scanned_rows: rows.len(),
        ..Default::default()
    };

    for chunk in rows.chunks(CHUNK_ROWS) {
        stats.chunks += 1;
        // Predicate columns as typed arrays + selection bitmap.
        let mut selected = vec![true; chunk.len()];
        for pred in &compiled.preds {
            match pred {
                Pred::Const(b) => {
                    if !b {
                        selected.iter_mut().for_each(|s| *s = false);
                    }
                }
                Pred::IsNull { field, negated } => {
                    for (i, (_, record)) in chunk.iter().enumerate() {
                        if !selected[i] {
                            continue;
                        }
                        let is_null = *field_value(plan, record, *field) == Value::Null;
                        if is_null == *negated {
                            selected[i] = false;
                        }
                    }
                }
                Pred::Cmp { field, op, bound } => {
                    // Extract the whole column first (batch), then
                    // evaluate the comparison over the array.
                    let mut column: Vec<Num> = Vec::with_capacity(chunk.len());
                    for (_, record) in chunk {
                        {
                            let n = num_of(&field_value(plan, record, *field))?;
                            column.push(n)
                        }
                    }
                    for (i, value) in column.iter().enumerate() {
                        if !selected[i] {
                            continue;
                        }
                        let keep = match num_cmp(*value, *bound) {
                            None => false,
                            Some(ord) => match op {
                                BinaryOp::Eq => ord == Ordering::Equal,
                                BinaryOp::Ne => ord != Ordering::Equal,
                                BinaryOp::Lt => ord == Ordering::Less,
                                BinaryOp::Le => ord != Ordering::Greater,
                                BinaryOp::Gt => ord == Ordering::Greater,
                                _ => ord != Ordering::Less,
                            },
                        };
                        if !keep {
                            selected[i] = false;
                        }
                    }
                }
            }
        }
        // Aggregate argument columns for this chunk, extracted once.
        let agg_columns: Vec<Option<Vec<std::borrow::Cow<'_, Value>>>> = compiled
            .projs
            .iter()
            .map(|p| match p {
                Proj::Agg {
                    field: Some(field), ..
                } => Some(
                    chunk
                        .iter()
                        .map(|(_, record)| field_value(plan, record, *field))
                        .collect(),
                ),
                _ => None,
            })
            .collect();
        for (i, (_, record)) in chunk.iter().enumerate() {
            if !selected[i] {
                continue;
            }
            stats.selected_rows += 1;
            let group_idx = match compiled.group_field {
                None => 0,
                Some(field) => {
                    let key = field_value(plan, record, field).into_owned();
                    let mut hash_key = canonical_key(&key);
                    hash_key.push(0xFF);
                    match group_index.get(&hash_key) {
                        Some(&idx) => idx,
                        None => {
                            let idx = groups.len();
                            group_index.insert(hash_key, idx);
                            groups.push(new_group(key));
                            idx
                        }
                    }
                }
            };
            for (proj_idx, proj) in compiled.projs.iter().enumerate() {
                if let Proj::Agg { kind, .. } = proj {
                    let acc = groups[group_idx].accs[proj_idx].as_mut().unwrap();
                    let fed = if *kind == AggKind::CountStar {
                        acc.feed(&Value::Null)
                    } else {
                        acc.feed(&agg_columns[proj_idx].as_ref().unwrap()[i])
                    };
                    if !fed {
                        return None;
                    }
                }
            }
        }
    }

    let (columns, _aliases) = projection_columns(select, std::slice::from_ref(plan));
    let mut projected: ProjectedRows = Vec::with_capacity(groups.len());
    for group in &groups {
        let mut row = Vec::with_capacity(compiled.projs.len());
        for (proj_idx, proj) in compiled.projs.iter().enumerate() {
            match proj {
                Proj::GroupKey => row.push(group.key.clone()),
                Proj::Agg { .. } => match group.accs[proj_idx].as_ref().unwrap().finish() {
                    Ok(v) => row.push(v),
                    Err(e) => return Some(Err(e)),
                },
            }
        }
        let keys: Vec<Value> = select
            .order_by
            .iter()
            .map(|(expr, _, _)| match expr {
                Expr::Literal(Value::Int64(n)) => {
                    row.get(*n as usize - 1).cloned().unwrap_or(Value::Null)
                }
                _ => Value::Null,
            })
            .collect();
        projected.push((keys, row));
    }
    let group_count = groups.len();
    Some(Ok((projected, columns, group_count, stats)))
}
