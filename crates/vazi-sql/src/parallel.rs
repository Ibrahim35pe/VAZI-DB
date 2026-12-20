//! Parallel query execution for single-table scans.
//!
//! Design (see `docs/PARALLEL_QUERY.md` for the full contract):
//!
//! * Eligible queries are single-table SELECTs (no joins) whose
//!   expressions are pure: no subqueries, no window functions, and no
//!   volatile/session functions (`now()`, `gen_random_uuid()`,
//!   `nextval()`, advisory locks, ...). Anything else runs on the
//!   existing serial path, unchanged.
//! * The scanned rows are split into contiguous chunks. Workers
//!   materialise rows, apply the WHERE filter, and then either project
//!   rows (ungrouped) or build partial groups with partial aggregate
//!   states (grouped). Chunk outputs are merged strictly in chunk
//!   order, so group order, row order and the stable ORDER BY tail see
//!   exactly the serial order: results are byte-identical to serial
//!   execution for every query this module accepts.
//! * Partial aggregates are only finalised from partial states when
//!   that is provably identical to the serial computation: `count`,
//!   `min`/`max`, and `sum`/`avg` over integer values (exact `i128`
//!   accumulation, with serial overflow behaviour reproduced from
//!   prefix extremes; `avg` additionally requires every prefix sum to
//!   be exactly representable in `f64`). `sum`/`avg` over floats,
//!   decimals, money or any other type marks the group as a fallback
//!   group and its aggregates are evaluated serially over the merged
//!   group rows, in original row order, so floating-point association
//!   order never changes.
//! * Error precedence mirrors the serial staged executor: WHERE
//!   errors beat GROUP BY errors, which beat aggregate-argument
//!   errors; aggregate errors are deferred until HAVING / projection /
//!   ORDER BY actually evaluates that aggregate for that group (so a
//!   group filtered out by HAVING, or an aggregate in an untaken CASE
//!   branch, does not error, exactly as serial).
//! * Small inputs stay serial: parallel execution only starts when
//!   the scanned row count reaches `min_rows` (default 8192) and more
//!   than one worker is configured. Workers are capped at 64.
//!
//! Configuration, highest precedence first: `SET parallel_workers` /
//! `SET parallel_min_rows` on the session (alias
//! `max_parallel_workers_per_gather` for the worker count), then the
//! `VAZI_PARALLEL_WORKERS` / `VAZI_PARALLEL_MIN_ROWS` environment
//! variables, then defaults (available parallelism capped at 8,
//! 8192 rows). `parallel_workers = 0` or `1` disables parallelism.

use crate::parser::{Expr, Projection, SelectStmt};
use crate::query::{eval, materialize, project_unit, truthy, CtxRow, ProjectedRows, TablePlan};
use crate::value::compare_values;
use std::cell::Cell;
use std::collections::HashMap;
use std::sync::OnceLock;
use vazi_core::{ErrorCode, Result, VaziError};
use vazi_txn::canonical_key;
use vazi_types::{Record, Value};

/// Internal function name used to defer a partial-aggregate error until
/// the aggregate is actually evaluated. Contains a NUL byte, which the
/// SQL parser can never produce in an identifier, so user SQL cannot
/// forge it.
pub(crate) const PARTIAL_ERROR_FUNC: &str = "\u{0}vazi_partial_error";

const MAX_WORKERS: usize = 64;
pub const DEFAULT_MIN_ROWS: usize = 8192;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParallelConfig {
    /// Worker threads to use. 0 or 1 means serial execution.
    pub workers: usize,
    /// Minimum scanned rows before parallel execution is considered.
    pub min_rows: usize,
}

impl ParallelConfig {
    pub fn effective_workers(&self) -> usize {
        self.workers.min(MAX_WORKERS)
    }
    pub fn enabled(&self) -> bool {
        self.effective_workers() > 1
    }
}

impl Default for ParallelConfig {
    fn default() -> Self {
        static DEFAULT: OnceLock<ParallelConfig> = OnceLock::new();
        *DEFAULT.get_or_init(|| {
            let workers = std::env::var("VAZI_PARALLEL_WORKERS")
                .ok()
                .and_then(|v| v.trim().parse::<usize>().ok())
                .unwrap_or_else(|| {
                    std::thread::available_parallelism()
                        .map(|n| n.get())
                        .unwrap_or(1)
                        .min(8)
                });
            let min_rows = std::env::var("VAZI_PARALLEL_MIN_ROWS")
                .ok()
                .and_then(|v| v.trim().parse::<usize>().ok())
                .unwrap_or(DEFAULT_MIN_ROWS);
            ParallelConfig { workers, min_rows }
        })
    }
}

impl ParallelConfig {
    /// Resolve the effective config for a session: session `SET`
    /// values (stored in the session config map) override the
    /// environment/default config.
    pub fn from_session_config(config: &HashMap<String, String>) -> Self {
        let mut cfg = ParallelConfig::default();
        if let Some(v) = config
            .get("parallel_workers")
            .or_else(|| config.get("max_parallel_workers_per_gather"))
            .and_then(|v| v.parse::<usize>().ok())
        {
            cfg.workers = v;
        }
        if let Some(v) = config
            .get("parallel_min_rows")
            .and_then(|v| v.parse::<usize>().ok())
        {
            cfg.min_rows = v;
        }
        cfg
    }
}

thread_local! {
    static CURRENT: Cell<Option<ParallelConfig>> = const { Cell::new(None) };
}

/// Install `cfg` as this thread's parallel config (session execution
/// entry points do this); returns the previous value for restoration.
pub(crate) fn set_current(cfg: ParallelConfig) -> Option<ParallelConfig> {
    CURRENT.with(|c| c.replace(Some(cfg)))
}

pub(crate) fn restore_current(prev: Option<ParallelConfig>) {
    CURRENT.with(|c| c.set(prev));
}

/// The parallel config for the statement executing on this thread.
pub(crate) fn current() -> ParallelConfig {
    CURRENT.with(|c| c.get()).unwrap_or_default()
}

/// What parallel execution actually did, reported by EXPLAIN ANALYZE.
#[derive(Debug, Clone, Default)]
pub struct ParallelStats {
    pub workers: usize,
    pub chunks: usize,
    pub scanned_rows: usize,
    pub partial_aggregate: bool,
    pub fallback_groups: usize,
}

// ---------------------------------------------------------------------------
// Eligibility
// ---------------------------------------------------------------------------

const VOLATILE_FUNCS: &[&str] = &[
    "now",
    "current_timestamp",
    "gen_random_uuid",
    "uuid",
    "random",
    "nextval",
    "currval",
    "setval",
    "pg_try_advisory_lock",
    "pg_advisory_lock",
    "pg_advisory_unlock",
    "current_date",
    "current_time",
    "localtime",
    "localtimestamp",
    "current_user",
    "session_user",
    "user",
];

/// Pure = safe to evaluate on a worker thread with the same result as
/// serial: no subqueries, no window functions, no volatile or
/// session-state functions.
pub fn expr_is_pure(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(_) | Expr::Param(_) | Expr::Column { .. } => true,
        Expr::Default => false,
        Expr::Unary { expr, .. }
        | Expr::IsNull { expr, .. }
        | Expr::IsBool { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Collate { expr, .. }
        | Expr::AtTimeZone { expr, .. } => expr_is_pure(expr),
        Expr::Binary { left, right, .. }
        | Expr::IsDistinct {
            expr: left,
            other: right,
            ..
        }
        | Expr::AnyAll {
            expr: left,
            array: right,
            ..
        }
        | Expr::Subscript {
            expr: left,
            index: right,
        } => expr_is_pure(left) && expr_is_pure(right),
        Expr::In { expr, list, .. } => expr_is_pure(expr) && list.iter().all(expr_is_pure),
        Expr::Like { expr, pattern, .. } => expr_is_pure(expr) && expr_is_pure(pattern),
        Expr::Between { expr, lo, hi, .. } => {
            expr_is_pure(expr) && expr_is_pure(lo) && expr_is_pure(hi)
        }
        Expr::Func {
            name,
            args,
            distinct,
            filter,
            agg_order,
            ..
        } => {
            // New aggregates and aggregate options are not partialized;
            // only the original five without DISTINCT/FILTER/ORDER BY.
            let agg_ok = !crate::parser::is_aggregate_name(name)
                || (matches!(name.as_str(), "count" | "sum" | "avg" | "min" | "max")
                    && !distinct
                    && filter.is_none()
                    && agg_order.is_empty());
            agg_ok
                && !VOLATILE_FUNCS.contains(&name.as_str())
                && !crate::advanced::is_udf_call(name, args.len())
                && args.iter().all(expr_is_pure)
        }
        Expr::JsonOp { expr, path, .. } => expr_is_pure(expr) && expr_is_pure(path),
        Expr::ArrayLiteral(items) => items.iter().all(expr_is_pure),
        Expr::Case {
            operand,
            whens,
            else_,
        } => {
            operand.as_deref().map(expr_is_pure).unwrap_or(true)
                && whens
                    .iter()
                    .all(|(a, b)| expr_is_pure(a) && expr_is_pure(b))
                && else_.as_deref().map(expr_is_pure).unwrap_or(true)
        }
        Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists(_) | Expr::Window { .. } => {
            false
        }
    }
}

/// Whether this SELECT may run on the parallel path (row-count
/// threshold is checked separately at execution time).
pub(crate) fn eligible(select: &SelectStmt) -> bool {
    if !select.joins.is_empty() || !select.ctes.is_empty() || !select.unions.is_empty() {
        return false;
    }
    if select.from.name.is_empty()
        || select.from.func_args.is_some()
        || select.grouping_sets.is_some()
        || select.locking.is_some()
        || crate::query::strict_group_by()
    {
        return false;
    }
    let projections_pure = select.projections.iter().all(|p| match p {
        Projection::Star(_) => true,
        Projection::Expr(e, _) => expr_is_pure(e),
    });
    projections_pure
        && select.where_.as_ref().map(expr_is_pure).unwrap_or(true)
        && select.group_by.iter().all(expr_is_pure)
        && select.having.as_ref().map(expr_is_pure).unwrap_or(true)
        && select.order_by.iter().all(|(e, _, _)| expr_is_pure(e))
}

// ---------------------------------------------------------------------------
// Error plumbing (VaziError is not Clone; workers return these)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct ErrInfo {
    code: ErrorCode,
    message: String,
}

impl From<&VaziError> for ErrInfo {
    fn from(e: &VaziError) -> Self {
        ErrInfo {
            code: e.code,
            message: e.message.clone(),
        }
    }
}

impl From<VaziError> for ErrInfo {
    fn from(e: VaziError) -> Self {
        ErrInfo {
            code: e.code,
            message: e.message,
        }
    }
}

impl ErrInfo {
    fn into_error(self) -> VaziError {
        VaziError::new(self.code, self.message)
    }
    fn to_expr(&self) -> Expr {
        Expr::Func {
            name: PARTIAL_ERROR_FUNC.to_string(),
            args: vec![Expr::Literal(Value::Text(format!(
                "{}:{}",
                self.code.as_u32(),
                self.message
            )))],
            star: false,
            distinct: false,
            filter: None,
            agg_order: Vec::new(),
        }
    }
}

// ---------------------------------------------------------------------------
// Generic deterministic parallel map over contiguous chunks
// ---------------------------------------------------------------------------

fn chunk_bounds(len: usize, chunks: usize) -> Vec<(usize, usize)> {
    if len == 0 || chunks == 0 {
        return Vec::new();
    }
    let chunks = chunks.min(len);
    let base = len / chunks;
    let extra = len % chunks;
    let mut bounds = Vec::with_capacity(chunks);
    let mut start = 0;
    for i in 0..chunks {
        let size = base + if i < extra { 1 } else { 0 };
        bounds.push((start, start + size));
        start += size;
    }
    bounds
}

fn split_vec<T>(mut items: Vec<T>, chunks: usize) -> Vec<Vec<T>> {
    let bounds = chunk_bounds(items.len(), chunks);
    let mut out: Vec<Vec<T>> = Vec::with_capacity(bounds.len());
    // Drain from the back so earlier bounds stay valid.
    for &(start, end) in bounds.iter().rev() {
        let tail = items.split_off(start);
        debug_assert_eq!(tail.len(), end - start);
        out.push(tail);
    }
    out.reverse();
    out
}

/// Map `f` over `items` on worker threads, preserving input order in
/// the output. Used for scan predicate filtering and compat
/// projection in `query::scan_plan`.
pub(crate) fn parallel_map<T, U, F>(items: Vec<T>, workers: usize, f: &F) -> Vec<Result<U>>
where
    T: Send,
    U: Send,
    F: Fn(T) -> Result<U> + Sync,
{
    if workers <= 1 || items.len() < 2 {
        return items.into_iter().map(f).collect();
    }
    let chunks = split_vec(items, workers * 4);
    let guard = crate::phase_f::guard_snapshot();
    let results: Vec<Vec<Result<U>>> = std::thread::scope(|scope| {
        let handles: Vec<_> = chunks
            .into_iter()
            .map(|chunk| {
                let guard = guard.clone();
                scope.spawn(move || {
                    crate::phase_f::set_guard_snapshot(guard);
                    chunk.into_iter().map(f).collect::<Vec<_>>()
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| {
                h.join()
                    .unwrap_or_else(|_| vec![Err(VaziError::internal("parallel worker panicked"))])
            })
            .collect()
    });
    results.into_iter().flatten().collect()
}

/// Like `parallel_map`, but each item is a whole chunk and `f`
/// returns one value per chunk. Output order = chunk order.
fn parallel_chunks<T, U, F>(chunks: Vec<T>, f: &F) -> Vec<U>
where
    T: Send,
    U: Send,
    F: Fn(T) -> U + Sync,
{
    if chunks.len() <= 1 {
        return chunks.into_iter().map(f).collect();
    }
    let guard = crate::phase_f::guard_snapshot();
    std::thread::scope(|scope| {
        let handles: Vec<_> = chunks
            .into_iter()
            .map(|chunk| {
                let guard = guard.clone();
                scope.spawn(move || {
                    crate::phase_f::set_guard_snapshot(guard);
                    f(chunk)
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().expect("parallel worker panicked"))
            .collect()
    })
}

// ---------------------------------------------------------------------------
// Partial aggregates
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AggKind {
    CountStar,
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

#[derive(Debug, Clone)]
struct AggSpec {
    /// Structural key (Debug form) identifying this aggregate call.
    key: String,
    kind: AggKind,
    arg: Option<Expr>,
    /// Arity errors etc., known before any row is seen. Serial
    /// aggregate evaluation reports these before evaluating arguments.
    pre_error: Option<ErrInfo>,
}

/// Collect the outermost aggregate calls in an expression (aggregates
/// nested inside another aggregate's argument are not collected: the
/// outer call's per-row argument evaluation reproduces the serial
/// "aggregate used outside aggregation" error).
fn collect_aggregates(expr: &Expr, out: &mut Vec<AggSpec>) {
    match expr {
        Expr::Func {
            name,
            args,
            star,
            distinct,
            filter,
            agg_order,
        } if crate::parser::is_aggregate_name(name)
            && matches!(name.as_str(), "count" | "sum" | "avg" | "min" | "max")
            && !distinct
            && filter.is_none()
            && agg_order.is_empty() =>
        {
            let key = format!("{expr:?}");
            if out.iter().any(|s| s.key == key) {
                return;
            }
            let (kind, arg, pre_error) = if name == "count" && *star {
                (AggKind::CountStar, None, None)
            } else if args.len() != 1 {
                (
                    AggKind::Count,
                    None,
                    Some(ErrInfo {
                        code: ErrorCode::InvalidValue,
                        message: format!("{name}() takes one argument"),
                    }),
                )
            } else {
                let kind = match name.as_str() {
                    "count" => AggKind::Count,
                    "sum" => AggKind::Sum,
                    "avg" => AggKind::Avg,
                    "min" => AggKind::Min,
                    _ => AggKind::Max,
                };
                (kind, Some(args[0].clone()), None)
            };
            out.push(AggSpec {
                key,
                kind,
                arg,
                pre_error,
            });
        }
        Expr::Unary { expr, .. }
        | Expr::IsNull { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Collate { expr, .. }
        | Expr::AtTimeZone { expr, .. } => collect_aggregates(expr, out),
        Expr::Binary { left, right, .. } => {
            collect_aggregates(left, out);
            collect_aggregates(right, out);
        }
        Expr::In { expr, list, .. } => {
            collect_aggregates(expr, out);
            for e in list {
                collect_aggregates(e, out);
            }
        }
        Expr::Like { expr, pattern, .. } => {
            collect_aggregates(expr, out);
            collect_aggregates(pattern, out);
        }
        Expr::Between { expr, lo, hi, .. } => {
            collect_aggregates(expr, out);
            collect_aggregates(lo, out);
            collect_aggregates(hi, out);
        }
        Expr::Func { args, .. } => {
            for a in args {
                collect_aggregates(a, out);
            }
        }
        Expr::JsonOp { expr, path, .. } => {
            collect_aggregates(expr, out);
            collect_aggregates(path, out);
        }
        Expr::ArrayLiteral(items) => {
            for e in items {
                collect_aggregates(e, out);
            }
        }
        Expr::Case {
            operand,
            whens,
            else_,
        } => {
            if let Some(e) = operand {
                collect_aggregates(e, out);
            }
            for (a, b) in whens {
                collect_aggregates(a, out);
                collect_aggregates(b, out);
            }
            if let Some(e) = else_ {
                collect_aggregates(e, out);
            }
        }
        _ => {}
    }
}

fn aggregate_specs(select: &SelectStmt) -> Vec<AggSpec> {
    let mut specs = Vec::new();
    for proj in &select.projections {
        if let Projection::Expr(e, _) = proj {
            collect_aggregates(e, &mut specs);
        }
    }
    if let Some(h) = &select.having {
        collect_aggregates(h, &mut specs);
    }
    for (e, _, _) in &select.order_by {
        collect_aggregates(e, &mut specs);
    }
    specs
}

#[derive(Debug, Clone)]
enum AggState {
    Count(u64),
    MinMax {
        best: Option<Value>,
        compare_error: Option<ErrInfo>,
    },
    /// Exact integer accumulation for sum/avg. Prefix extremes let
    /// finalisation reproduce serial behaviour exactly: `sum`
    /// overflow (any prefix of length >= 2 outside i64) and `avg`
    /// f64 exactness (every prefix and value below 2^53).
    IntSum {
        count: u64,
        total: i128,
        prefix_min: i128,
        prefix_max: i128,
        prefix_min2: i128,
        prefix_max2: i128,
        max_abs_prefix: i128,
        max_abs_value: i128,
        first: Option<Value>,
    },
    /// Non-integer input seen: this aggregate must be evaluated
    /// serially over the merged group rows.
    Unsupported,
}

impl AggState {
    fn new(kind: AggKind) -> Self {
        match kind {
            AggKind::CountStar | AggKind::Count => AggState::Count(0),
            AggKind::Min | AggKind::Max => AggState::MinMax {
                best: None,
                compare_error: None,
            },
            AggKind::Sum | AggKind::Avg => AggState::IntSum {
                count: 0,
                total: 0,
                prefix_min: 0,
                prefix_max: 0,
                prefix_min2: 0,
                prefix_max2: 0,
                max_abs_prefix: 0,
                max_abs_value: 0,
                first: None,
            },
        }
    }
}

#[derive(Debug, Clone)]
struct AggPartial {
    state: AggState,
    arg_error: Option<ErrInfo>,
}

impl AggPartial {
    fn new(kind: AggKind) -> Self {
        AggPartial {
            state: AggState::new(kind),
            arg_error: None,
        }
    }

    /// Feed one group row. `value` is the evaluated aggregate
    /// argument (already known non-error); NULLs are skipped by the
    /// caller except for count(*), which is fed via `feed_row`.
    fn feed_value(&mut self, kind: AggKind, value: Value) {
        match &mut self.state {
            AggState::Count(n) => *n += 1,
            AggState::MinMax {
                best,
                compare_error,
            } => match best {
                None => *best = Some(value),
                Some(current) => match compare_values(&value, current) {
                    Ok(Some(ord)) => {
                        let better = (kind == AggKind::Min && ord == std::cmp::Ordering::Less)
                            || (kind == AggKind::Max && ord == std::cmp::Ordering::Greater);
                        if better {
                            *current = value;
                        }
                    }
                    Ok(None) => {}
                    Err(e) => {
                        if compare_error.is_none() {
                            *compare_error = Some(ErrInfo::from(&e));
                        }
                    }
                },
            },
            AggState::IntSum {
                count,
                total,
                prefix_min,
                prefix_max,
                prefix_min2,
                prefix_max2,
                max_abs_prefix,
                max_abs_value,
                first,
            } => {
                let int = match &value {
                    Value::Int16(x) => Some(*x as i128),
                    Value::Int32(x) => Some(*x as i128),
                    Value::Int64(x) => Some(*x as i128),
                    Value::UInt64(x) => Some(*x as i128),
                    _ => None,
                };
                match int {
                    None => self.state = AggState::Unsupported,
                    Some(v) => {
                        if *count == 0 {
                            *first = Some(value);
                            *prefix_min = v;
                            *prefix_max = v;
                        }
                        *count += 1;
                        *total += v;
                        *prefix_min = (*prefix_min).min(*total);
                        *prefix_max = (*prefix_max).max(*total);
                        if *count >= 2 {
                            if *count == 2 {
                                *prefix_min2 = *total;
                                *prefix_max2 = *total;
                            } else {
                                *prefix_min2 = (*prefix_min2).min(*total);
                                *prefix_max2 = (*prefix_max2).max(*total);
                            }
                        }
                        *max_abs_prefix = (*max_abs_prefix).max(total.abs());
                        *max_abs_value = (*max_abs_value).max(v.abs());
                    }
                }
            }
            AggState::Unsupported => {}
        }
    }

    fn merge(&mut self, kind: AggKind, other: AggPartial) {
        if self.arg_error.is_none() {
            self.arg_error = other.arg_error;
        }
        match (&mut self.state, other.state) {
            (AggState::Count(a), AggState::Count(b)) => *a += b,
            (
                AggState::MinMax {
                    best,
                    compare_error,
                },
                AggState::MinMax {
                    best: other_best,
                    compare_error: other_error,
                },
            ) => {
                if compare_error.is_none() {
                    *compare_error = other_error;
                }
                if let Some(candidate) = other_best {
                    match best {
                        None => *best = Some(candidate),
                        Some(current) => match compare_values(&candidate, current) {
                            Ok(Some(ord)) => {
                                let better = (kind == AggKind::Min
                                    && ord == std::cmp::Ordering::Less)
                                    || (kind == AggKind::Max && ord == std::cmp::Ordering::Greater);
                                if better {
                                    *current = candidate;
                                }
                            }
                            Ok(None) => {}
                            Err(e) => {
                                if compare_error.is_none() {
                                    *compare_error = Some(ErrInfo::from(&e));
                                }
                            }
                        },
                    }
                }
            }
            (
                AggState::IntSum {
                    count,
                    total,
                    prefix_min,
                    prefix_max,
                    prefix_min2,
                    prefix_max2,
                    max_abs_prefix,
                    max_abs_value,
                    first,
                },
                AggState::IntSum {
                    count: o_count,
                    total: o_total,
                    prefix_min: o_prefix_min,
                    prefix_max: o_prefix_max,
                    prefix_min2: o_prefix_min2,
                    prefix_max2: o_prefix_max2,
                    max_abs_prefix: _,
                    max_abs_value: o_max_abs_value,
                    first: o_first,
                },
            ) => {
                if o_count > 0 {
                    // Prefixes inside `other` shift by this total.
                    let shifted_min = *total + o_prefix_min;
                    let shifted_max = *total + o_prefix_max;
                    if *count == 0 {
                        *prefix_min = o_prefix_min;
                        *prefix_max = o_prefix_max;
                        *prefix_min2 = o_prefix_min2;
                        *prefix_max2 = o_prefix_max2;
                        *first = o_first;
                    } else {
                        *prefix_min = (*prefix_min).min(shifted_min);
                        *prefix_max = (*prefix_max).max(shifted_max);
                        // Every shifted prefix has global length >= 2
                        // because this side already has >= 1 value.
                        if *count >= 2 {
                            *prefix_min2 = (*prefix_min2).min(shifted_min);
                            *prefix_max2 = (*prefix_max2).max(shifted_max);
                        } else {
                            *prefix_min2 = shifted_min;
                            *prefix_max2 = shifted_max;
                        }
                    }
                    *max_abs_prefix = (*max_abs_prefix)
                        .max(shifted_min.abs())
                        .max(shifted_max.abs());
                    *max_abs_value = (*max_abs_value).max(o_max_abs_value);
                    *count += o_count;
                    *total += o_total;
                }
            }
            (state @ AggState::IntSum { .. }, AggState::Unsupported) => {
                *state = AggState::Unsupported;
            }
            (AggState::Unsupported, _) => {}
            _ => {
                // Kind/state mismatch cannot happen (states are built
                // from the same spec); treat as unsupported rather
                // than guessing.
                self.state = AggState::Unsupported;
            }
        }
    }
}

enum FinalAgg {
    Value(Value),
    Error(ErrInfo),
    Unsupported,
}

fn finalize_agg(spec: &AggSpec, partial: &AggPartial) -> FinalAgg {
    if let Some(e) = &spec.pre_error {
        return FinalAgg::Error(e.clone());
    }
    if let Some(e) = &partial.arg_error {
        return FinalAgg::Error(e.clone());
    }
    match &partial.state {
        AggState::Count(n) => FinalAgg::Value(Value::Int64(*n as i64)),
        AggState::MinMax {
            best,
            compare_error,
        } => {
            if let Some(e) = compare_error {
                return FinalAgg::Error(e.clone());
            }
            FinalAgg::Value(best.clone().unwrap_or(Value::Null))
        }
        AggState::IntSum {
            count,
            total,
            prefix_min2,
            prefix_max2,
            max_abs_prefix,
            max_abs_value,
            first,
            ..
        } => {
            if *count == 0 {
                return FinalAgg::Value(Value::Null);
            }
            match spec.kind {
                AggKind::Sum => {
                    if *count == 1 {
                        // Serial sum of one value is that value as-is
                        // (preserves Int32/UInt64 representation).
                        return FinalAgg::Value(first.clone().unwrap_or(Value::Null));
                    }
                    if *prefix_min2 < i64::MIN as i128 || *prefix_max2 > i64::MAX as i128 {
                        return FinalAgg::Error(ErrInfo {
                            code: ErrorCode::InvalidValue,
                            message: "integer overflow".to_string(),
                        });
                    }
                    FinalAgg::Value(Value::Int64(*total as i64))
                }
                AggKind::Avg => {
                    const EXACT_F64: i128 = 1 << 53;
                    if *max_abs_prefix >= EXACT_F64 || *max_abs_value >= EXACT_F64 {
                        // Serial f64 accumulation could round; let the
                        // serial fallback reproduce it exactly.
                        return FinalAgg::Unsupported;
                    }
                    FinalAgg::Value(Value::Float64(*total as f64 / *count as f64))
                }
                _ => FinalAgg::Unsupported,
            }
        }
        AggState::Unsupported => FinalAgg::Unsupported,
    }
}

/// Replace outermost aggregate calls with their finalised literal (or
/// deferred-error) expression.
fn substitute_aggregates(expr: &Expr, finals: &HashMap<String, Expr>) -> Expr {
    if let Expr::Func { name, .. } = expr {
        if crate::parser::is_aggregate_name(name) {
            if let Some(replacement) = finals.get(&format!("{expr:?}")) {
                return replacement.clone();
            }
            return expr.clone();
        }
    }
    match expr {
        Expr::Unary { op, expr } => Expr::Unary {
            op: *op,
            expr: Box::new(substitute_aggregates(expr, finals)),
        },
        Expr::Binary { op, left, right } => Expr::Binary {
            op: *op,
            left: Box::new(substitute_aggregates(left, finals)),
            right: Box::new(substitute_aggregates(right, finals)),
        },
        Expr::IsNull { expr, negated } => Expr::IsNull {
            expr: Box::new(substitute_aggregates(expr, finals)),
            negated: *negated,
        },
        Expr::In {
            expr,
            list,
            negated,
        } => Expr::In {
            expr: Box::new(substitute_aggregates(expr, finals)),
            list: list
                .iter()
                .map(|e| substitute_aggregates(e, finals))
                .collect(),
            negated: *negated,
        },
        Expr::Like {
            expr,
            pattern,
            negated,
            ilike,
        } => Expr::Like {
            expr: Box::new(substitute_aggregates(expr, finals)),
            pattern: Box::new(substitute_aggregates(pattern, finals)),
            negated: *negated,
            ilike: *ilike,
        },
        Expr::Between {
            expr,
            lo,
            hi,
            negated,
        } => Expr::Between {
            expr: Box::new(substitute_aggregates(expr, finals)),
            lo: Box::new(substitute_aggregates(lo, finals)),
            hi: Box::new(substitute_aggregates(hi, finals)),
            negated: *negated,
        },
        Expr::Func {
            name,
            args,
            star,
            distinct,
            filter,
            agg_order,
        } => Expr::Func {
            name: name.clone(),
            args: args
                .iter()
                .map(|e| substitute_aggregates(e, finals))
                .collect(),
            star: *star,
            distinct: *distinct,
            filter: filter.clone(),
            agg_order: agg_order.clone(),
        },
        Expr::JsonOp {
            expr,
            path,
            as_text,
        } => Expr::JsonOp {
            expr: Box::new(substitute_aggregates(expr, finals)),
            path: Box::new(substitute_aggregates(path, finals)),
            as_text: *as_text,
        },
        Expr::ArrayLiteral(items) => Expr::ArrayLiteral(
            items
                .iter()
                .map(|e| substitute_aggregates(e, finals))
                .collect(),
        ),
        Expr::Cast { expr, ty } => Expr::Cast {
            expr: Box::new(substitute_aggregates(expr, finals)),
            ty: ty.clone(),
        },
        Expr::Collate { expr, name } => Expr::Collate {
            expr: Box::new(substitute_aggregates(expr, finals)),
            name: name.clone(),
        },
        Expr::AtTimeZone { expr, zone } => Expr::AtTimeZone {
            expr: Box::new(substitute_aggregates(expr, finals)),
            zone: zone.clone(),
        },
        Expr::Case {
            operand,
            whens,
            else_,
        } => Expr::Case {
            operand: operand
                .as_ref()
                .map(|e| Box::new(substitute_aggregates(e, finals))),
            whens: whens
                .iter()
                .map(|(a, b)| {
                    (
                        substitute_aggregates(a, finals),
                        substitute_aggregates(b, finals),
                    )
                })
                .collect(),
            else_: else_
                .as_ref()
                .map(|e| Box::new(substitute_aggregates(e, finals))),
        },
        other => other.clone(),
    }
}

// ---------------------------------------------------------------------------
// Parallel SELECT core
// ---------------------------------------------------------------------------

struct PartialGroup {
    key: Vec<u8>,
    rep: Option<CtxRow>,
    rows: Vec<CtxRow>,
    aggs: Vec<AggPartial>,
}

struct ChunkGrouped {
    groups: Vec<PartialGroup>,
    where_error: Option<ErrInfo>,
    group_error: Option<ErrInfo>,
}

struct ChunkProjected {
    rows: ProjectedRows,
    where_error: Option<ErrInfo>,
    proj_error: Option<ErrInfo>,
}

fn passes_where(select: &SelectStmt, row: &CtxRow, params: &[Value]) -> Result<bool> {
    match &select.where_ {
        None => Ok(true),
        Some(where_) => Ok(truthy(&eval(where_, Some(row), None, params)?)? == Some(true)),
    }
}

/// Execute an eligible single-table SELECT in parallel. Returns
/// (projected (sort-keys, row) pairs before ORDER BY/DISTINCT/LIMIT,
/// output columns, group count, stats). The caller applies the same
/// serial tail as the serial executor.
#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_parallel(
    select: &SelectStmt,
    plan: &TablePlan,
    base_rows: Vec<(u64, Record)>,
    params: &[Value],
    cfg: ParallelConfig,
) -> Result<(ProjectedRows, Vec<String>, usize, ParallelStats)> {
    let workers = cfg.effective_workers();
    let scanned_rows = base_rows.len();
    // Up to 4 chunks per worker for load balance, but keep chunks
    // reasonably large (512 rows at the default threshold; smaller
    // when parallel_min_rows is forced down, e.g. in tests).
    let min_chunk = (cfg.min_rows / (workers * 4)).clamp(1, 512);
    let chunk_count = (workers * 4).min(scanned_rows.div_ceil(min_chunk).max(1));
    let chunks = split_vec(base_rows, chunk_count);
    let actual_chunks = chunks.len();

    let has_aggregate = select.projections.iter().any(|p| match p {
        Projection::Expr(e, _) => e.is_aggregate(),
        _ => false,
    }) || select
        .having
        .as_ref()
        .map(|h| h.is_aggregate())
        .unwrap_or(false);
    let grouped = !select.group_by.is_empty() || has_aggregate;
    let (columns, aliases) = crate::query::projection_columns(select, std::slice::from_ref(plan));
    let mut stats = ParallelStats {
        workers,
        chunks: actual_chunks,
        scanned_rows,
        partial_aggregate: false,
        fallback_groups: 0,
    };

    if !grouped {
        // Workers materialise + filter + project their chunk. WHERE
        // errors (serial stage 1) beat projection errors (stage 2)
        // regardless of chunk, so workers keep checking WHERE after
        // a projection error.
        let plan_ref = plan;
        let aliases_ref = &aliases;
        let outputs: Vec<ChunkProjected> = parallel_chunks(chunks, &|chunk| {
            let mut out = ChunkProjected {
                rows: Vec::new(),
                where_error: None,
                proj_error: None,
            };
            for (_, record) in &chunk {
                let row = materialize(plan_ref, record);
                match passes_where(select, &row, params) {
                    Err(e) => {
                        out.where_error = Some(ErrInfo::from(&e));
                        break;
                    }
                    Ok(false) => continue,
                    Ok(true) => {}
                }
                if out.proj_error.is_some() {
                    continue;
                }
                let eval_fn = |e: &Expr,
                               r: Option<&CtxRow>,
                               g: Option<&[CtxRow]>|
                 -> Result<Value> { eval(e, r, g, params) };
                match project_unit(
                    select,
                    std::slice::from_ref(plan_ref),
                    aliases_ref,
                    &row,
                    None,
                    &HashMap::new(),
                    &eval_fn,
                ) {
                    Ok(projected) => out.rows.push(projected),
                    Err(e) => out.proj_error = Some(ErrInfo::from(&e)),
                }
            }
            out
        });
        for out in &outputs {
            if let Some(e) = &out.where_error {
                return Err(e.clone().into_error());
            }
        }
        for out in &outputs {
            if let Some(e) = &out.proj_error {
                return Err(e.clone().into_error());
            }
        }
        let projected = outputs.into_iter().flat_map(|o| o.rows).collect();
        return Ok((projected, columns, 0, stats));
    }

    // Grouped: partial groups + partial aggregates per chunk.
    let specs = aggregate_specs(select);
    stats.partial_aggregate = !specs.is_empty();
    let single_group = select.group_by.is_empty();
    let plan_ref = plan;
    let specs_ref = &specs;
    let outputs: Vec<ChunkGrouped> = parallel_chunks(chunks, &|chunk| {
        let mut out = ChunkGrouped {
            groups: Vec::new(),
            where_error: None,
            group_error: None,
        };
        let mut index: HashMap<Vec<u8>, usize> = HashMap::new();
        if single_group {
            // The single group exists even if WHERE filters every row
            // in this chunk (serial: one unit over the empty set).
            index.insert(Vec::new(), 0);
            out.groups.push(PartialGroup {
                key: Vec::new(),
                rep: None,
                rows: Vec::new(),
                aggs: specs_ref.iter().map(|s| AggPartial::new(s.kind)).collect(),
            });
        }
        for (_, record) in &chunk {
            let row = materialize(plan_ref, record);
            match passes_where(select, &row, params) {
                Err(e) => {
                    out.where_error = Some(ErrInfo::from(&e));
                    break;
                }
                Ok(false) => continue,
                Ok(true) => {}
            }
            if out.group_error.is_some() {
                // Keep scanning for WHERE errors (they win); grouping
                // results no longer matter.
                continue;
            }
            let key = if single_group {
                Vec::new()
            } else {
                let mut key = Vec::new();
                let mut failed = None;
                for g in &select.group_by {
                    match eval(g, Some(&row), None, params) {
                        Ok(v) => {
                            key.extend_from_slice(&canonical_key(&v));
                            key.push(0xFF);
                        }
                        Err(e) => {
                            failed = Some(e);
                            break;
                        }
                    }
                }
                if let Some(e) = failed {
                    out.group_error = Some(ErrInfo::from(&e));
                    continue;
                }
                key
            };
            let pos = match index.get(&key) {
                Some(&pos) => pos,
                None => {
                    let pos = out.groups.len();
                    index.insert(key.clone(), pos);
                    out.groups.push(PartialGroup {
                        key,
                        rep: None,
                        rows: Vec::new(),
                        aggs: specs_ref.iter().map(|s| AggPartial::new(s.kind)).collect(),
                    });
                    pos
                }
            };
            let group = &mut out.groups[pos];
            if group.rep.is_none() {
                group.rep = Some(row.clone());
            }
            // Partial aggregates. Argument errors are recorded per
            // aggregate, not raised: serial raises them only when
            // HAVING/projection evaluates that aggregate.
            for (spec, partial) in specs_ref.iter().zip(group.aggs.iter_mut()) {
                if spec.pre_error.is_some() || partial.arg_error.is_some() {
                    continue;
                }
                if matches!(partial.state, AggState::Unsupported) {
                    continue;
                }
                match spec.kind {
                    AggKind::CountStar => partial.feed_value(spec.kind, Value::Null),
                    _ => {
                        let arg = spec.arg.as_ref().expect("aggregate arg");
                        match eval(arg, Some(&row), None, params) {
                            Ok(Value::Null) => {}
                            Ok(value) => partial.feed_value(spec.kind, value),
                            Err(e) => partial.arg_error = Some(ErrInfo::from(&e)),
                        }
                    }
                }
            }
            group.rows.push(row);
        }
        out
    });

    for out in &outputs {
        if let Some(e) = &out.where_error {
            return Err(e.clone().into_error());
        }
    }
    for out in &outputs {
        if let Some(e) = &out.group_error {
            return Err(e.clone().into_error());
        }
    }

    // Deterministic merge in chunk order: group order is first
    // appearance in the scanned row order, group rows keep original
    // order, partial states merge left to right.
    let mut merged: Vec<PartialGroup> = Vec::new();
    let mut merged_index: HashMap<Vec<u8>, usize> = HashMap::new();
    for out in outputs {
        for group in out.groups {
            match merged_index.get(&group.key) {
                Some(&pos) => {
                    let target = &mut merged[pos];
                    if target.rep.is_none() {
                        target.rep = group.rep;
                    }
                    target.rows.extend(group.rows);
                    for (spec, (dst, src)) in
                        specs.iter().zip(target.aggs.iter_mut().zip(group.aggs))
                    {
                        dst.merge(spec.kind, src);
                    }
                }
                None => {
                    merged_index.insert(group.key.clone(), merged.len());
                    merged.push(group);
                }
            }
        }
    }
    let group_count = merged.len();

    // Finalise partial aggregates; groups with any unsupported
    // aggregate fall back to serial evaluation over merged rows.
    struct FinalGroup {
        rep: CtxRow,
        rows: Vec<CtxRow>,
        subst: Option<HashMap<String, Expr>>,
    }
    let mut finals: Vec<FinalGroup> = Vec::with_capacity(merged.len());
    for group in merged {
        let mut subst: HashMap<String, Expr> = HashMap::new();
        let mut unsupported = false;
        for (spec, partial) in specs.iter().zip(group.aggs.iter()) {
            match finalize_agg(spec, partial) {
                FinalAgg::Value(v) => {
                    subst.insert(spec.key.clone(), Expr::Literal(v));
                }
                FinalAgg::Error(e) => {
                    subst.insert(spec.key.clone(), e.to_expr());
                }
                FinalAgg::Unsupported => unsupported = true,
            }
        }
        if unsupported {
            stats.fallback_groups += 1;
        }
        finals.push(FinalGroup {
            rep: group.rep.unwrap_or_default(),
            rows: group.rows,
            subst: if unsupported { None } else { Some(subst) },
        });
    }

    // HAVING stage (all groups, in group order; parallel over groups
    // balanced by group size, earliest error wins).
    let weights: Vec<usize> = finals.iter().map(|g| g.rows.len().max(1)).collect();
    let kept: Vec<bool> = if let Some(having) = &select.having {
        let results = parallel_over_units(&finals, &weights, workers, &|group| {
            let value = match &group.subst {
                Some(subst) => {
                    let expr = substitute_aggregates(having, subst);
                    eval(&expr, Some(&group.rep), None, params)?
                }
                None => eval(having, Some(&group.rep), Some(&group.rows), params)?,
            };
            truthy(&value).map(|v| v == Some(true))
        });
        let mut kept = Vec::with_capacity(results.len());
        for r in results {
            kept.push(r?);
        }
        kept
    } else {
        vec![true; finals.len()]
    };
    let finals: Vec<FinalGroup> = finals
        .into_iter()
        .zip(kept.iter())
        .filter(|(_, k)| **k)
        .map(|(g, _)| g)
        .collect();
    let weights: Vec<usize> = finals.iter().map(|g| g.rows.len().max(1)).collect();

    // Projection stage, parallel over kept groups.
    let aliases_ref = &aliases;
    let results = parallel_over_units(&finals, &weights, workers, &|group| {
        let eval_fn = |e: &Expr, r: Option<&CtxRow>, g: Option<&[CtxRow]>| -> Result<Value> {
            match &group.subst {
                Some(subst) => {
                    let expr = substitute_aggregates(e, subst);
                    eval(&expr, r, None, params)
                }
                None => eval(e, r, g, params),
            }
        };
        project_unit(
            select,
            std::slice::from_ref(plan),
            aliases_ref,
            &group.rep,
            Some(&group.rows),
            &HashMap::new(),
            &eval_fn,
        )
    });
    let mut projected = Vec::with_capacity(results.len());
    for r in results {
        projected.push(r?);
    }
    Ok((projected, columns, group_count, stats))
}

/// Run `f` over units in parallel, splitting into contiguous ranges
/// balanced by `weights`. Results keep unit order; callers surface
/// the earliest error, matching serial group order.
fn parallel_over_units<T, U, F>(
    units: &[T],
    weights: &[usize],
    workers: usize,
    f: &F,
) -> Vec<Result<U>>
where
    T: Sync,
    U: Send,
    F: Fn(&T) -> Result<U> + Sync,
{
    let total: usize = weights.iter().sum();
    if workers <= 1 || units.len() < 2 || total < 4096 {
        return units.iter().map(f).collect();
    }
    // Contiguous ranges with roughly equal total weight.
    let target = total.div_ceil(workers);
    let mut ranges: Vec<(usize, usize)> = Vec::new();
    let mut start = 0;
    let mut acc = 0usize;
    for (i, w) in weights.iter().enumerate() {
        acc += w;
        if acc >= target && i + 1 < units.len() && ranges.len() + 1 < workers {
            ranges.push((start, i + 1));
            start = i + 1;
            acc = 0;
        }
    }
    ranges.push((start, units.len()));
    let guard = crate::phase_f::guard_snapshot();
    let results: Vec<Vec<Result<U>>> = std::thread::scope(|scope| {
        let handles: Vec<_> = ranges
            .into_iter()
            .map(|(start, end)| {
                let guard = guard.clone();
                let slice = &units[start..end];
                scope.spawn(move || {
                    crate::phase_f::set_guard_snapshot(guard);
                    slice.iter().map(f).collect::<Vec<_>>()
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| {
                h.join()
                    .unwrap_or_else(|_| vec![Err(VaziError::internal("parallel worker panicked"))])
            })
            .collect()
    });
    results.into_iter().flatten().collect()
}

// ---------------------------------------------------------------------------
// Parallel hash join (wave-2 workstream B)
// ---------------------------------------------------------------------------

/// Hash join with partitioned build and probe phases.
///
/// * Build side is split into contiguous chunks; each worker builds a
///   partial hash table and partials are merged in chunk order, so
///   per-key build-row indices stay in original order.
/// * Probe side is split into contiguous chunks; chunk outputs are
///   concatenated in chunk order.
/// * With `build_left = false` (build right, probe left — the serial
///   shape) the output order is therefore byte-identical to the
///   serial hash join, including LEFT JOIN null-extended rows.
/// * With `build_left = true` (inner join only; build the smaller
///   left input, probe right) each output row is tagged with its
///   (left, right) indices and sorted back into serial order before
///   returning, so the result is again identical to serial.
/// * First-error semantics match serial probe order: chunk results
///   are inspected in chunk order and each chunk evaluates rows
///   sequentially. Callers must only pass pure expressions (see
///   `expr_is_pure`); subqueries/volatile functions stay serial.
#[allow(clippy::too_many_arguments)]
pub(crate) fn hash_join(
    left: &[CtxRow],
    right: &[CtxRow],
    left_key: &Expr,
    right_key: &Expr,
    on: &Expr,
    left_outer: bool,
    null_right: &CtxRow,
    params: &[Value],
    workers: usize,
    build_left: bool,
) -> Result<Vec<CtxRow>> {
    debug_assert!(!build_left || !left_outer);
    let (build_rows, build_key) = if build_left {
        (left, left_key)
    } else {
        (right, right_key)
    };
    let hash = build_hash(build_rows, build_key, params, workers)?;
    let probe_len = if build_left { right.len() } else { left.len() };

    // Probe one contiguous range; returns tagged rows.
    let probe_range = |start: usize, end: usize| -> Result<Vec<(usize, usize, CtxRow)>> {
        let mut out = Vec::new();
        for probe_idx in start..end {
            let (probe_row, probe_key) = if build_left {
                (&right[probe_idx], right_key)
            } else {
                (&left[probe_idx], left_key)
            };
            let k = eval(probe_key, Some(probe_row), None, params)?;
            let mut matched = false;
            if k != Value::Null {
                if let Some(idxs) = hash.get(&canonical_key(&k)) {
                    for &build_idx in idxs {
                        let (li, ri) = if build_left {
                            (build_idx, probe_idx)
                        } else {
                            (probe_idx, build_idx)
                        };
                        let mut combined = left[li].clone();
                        combined.cols.extend(right[ri].cols.iter().cloned());
                        if truthy(&eval(on, Some(&combined), None, params)?)? == Some(true) {
                            matched = true;
                            out.push((li, ri, combined));
                        }
                    }
                }
            }
            if !matched && left_outer {
                let mut combined = left[probe_idx].clone();
                combined.cols.extend(null_right.cols.iter().cloned());
                out.push((probe_idx, usize::MAX, combined));
            }
        }
        Ok(out)
    };

    let mut tagged: Vec<(usize, usize, CtxRow)> = Vec::new();
    if workers <= 1 || probe_len < 2 {
        tagged = probe_range(0, probe_len)?;
    } else {
        let bounds = chunk_bounds(probe_len, workers * 4);
        let guard = crate::phase_f::guard_snapshot();
        let results: Vec<Result<Vec<(usize, usize, CtxRow)>>> = std::thread::scope(|scope| {
            let handles: Vec<_> = bounds
                .into_iter()
                .map(|(start, end)| {
                    let guard = guard.clone();
                    let probe_range = &probe_range;
                    scope.spawn(move || {
                        crate::phase_f::set_guard_snapshot(guard);
                        probe_range(start, end)
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|h| {
                    h.join().unwrap_or_else(|_| {
                        Err(VaziError::internal("parallel join worker panicked"))
                    })
                })
                .collect()
        });
        for result in results {
            tagged.extend(result?);
        }
    }
    if build_left {
        // Restore serial (left-major, then right) order.
        tagged.sort_by_key(|(li, ri, _)| (*li, *ri));
    }
    Ok(tagged.into_iter().map(|(_, _, row)| row).collect())
}

fn build_hash(
    rows: &[CtxRow],
    key: &Expr,
    params: &[Value],
    workers: usize,
) -> Result<HashMap<Vec<u8>, Vec<usize>>> {
    let build_range = |start: usize, end: usize| -> Result<HashMap<Vec<u8>, Vec<usize>>> {
        let mut hash: HashMap<Vec<u8>, Vec<usize>> = HashMap::new();
        for (i, row) in rows[start..end].iter().enumerate() {
            let k = eval(key, Some(row), None, params)?;
            if k != Value::Null {
                hash.entry(canonical_key(&k)).or_default().push(start + i);
            }
        }
        Ok(hash)
    };
    if workers <= 1 || rows.len() < 2 {
        return build_range(0, rows.len());
    }
    let bounds = chunk_bounds(rows.len(), workers * 4);
    let guard = crate::phase_f::guard_snapshot();
    let results: Vec<Result<HashMap<Vec<u8>, Vec<usize>>>> = std::thread::scope(|scope| {
        let handles: Vec<_> = bounds
            .into_iter()
            .map(|(start, end)| {
                let guard = guard.clone();
                let build_range = &build_range;
                scope.spawn(move || {
                    crate::phase_f::set_guard_snapshot(guard);
                    build_range(start, end)
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| {
                h.join()
                    .unwrap_or_else(|_| Err(VaziError::internal("parallel join worker panicked")))
            })
            .collect()
    });
    let mut hash: HashMap<Vec<u8>, Vec<usize>> = HashMap::new();
    for result in results {
        for (k, idxs) in result? {
            hash.entry(k).or_default().extend(idxs);
        }
    }
    Ok(hash)
}
