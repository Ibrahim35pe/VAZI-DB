//! Planner + executor for SELECT: index selection, predicate pushdown,
//! projection pruning, nested-loop / hash joins, grouping/aggregates,
//! sorting, DISTINCT, LIMIT/OFFSET, and EXPLAIN plan rendering with
//! measured execution statistics.

use crate::parser::{
    BinaryOp, BoolTest, Expr, FrameBound, FrameExclusion, FrameKind, JoinKind, LockMode, LockWait,
    Projection, SelectStmt, SetOp, UnaryOp,
};
use crate::value::{
    compare_values, format_value, gen_uuid, json_extract_value, like_match, now_timestamp,
    parse_json_path, JsonStep,
};
use crate::{QueryResult, VaziDb};
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use vazi_catalog::{Catalog, ColumnDef, IndexDef as CatIndex, TableDef};
use vazi_core::{ErrorCode, Result, RevisionId, TxnId, VaziError};
use vazi_txn::{canonical_key, IndexBounds};
use vazi_types::{
    convert_quantity, Decimal, Interval, Quantity, Record, Timestamp, Timestamptz, Value,
};

#[derive(Debug, Clone)]
pub struct ColVal {
    /// Shared labels: materialising a row clones two `Arc`s per
    /// column instead of allocating two Strings per column per row.
    pub qualifier: Arc<str>,
    pub name: Arc<str>,
    pub value: Value,
}

#[derive(Debug, Clone, Default)]
pub struct CtxRow {
    pub cols: Vec<ColVal>,
}

impl CtxRow {
    pub fn lookup(&self, qualifier: Option<&str>, name: &str) -> Result<Value> {
        let mut found: Option<&ColVal> = None;
        for c in &self.cols {
            if c.name.eq_ignore_ascii_case(name)
                && qualifier
                    .map(|q| c.qualifier.eq_ignore_ascii_case(q))
                    .unwrap_or(true)
            {
                if found.is_some() {
                    return Err(VaziError::new(
                        ErrorCode::UndefinedColumn,
                        format!("column reference {name} is ambiguous"),
                    ));
                }
                found = Some(c);
            }
        }
        found.map(|c| c.value.clone()).ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedColumn,
                format!(
                    "column {}{} does not exist",
                    qualifier.map(|q| format!("{q}.")).unwrap_or_default(),
                    name
                ),
            )
        })
    }
}

#[derive(Debug, Default, Clone)]
pub struct ScanStat {
    pub alias: String,
    pub table: String,
    pub access: String,
    pub examined: usize,
    pub returned: usize,
    pub pushed: Vec<String>,
    pub pruned: Vec<String>,
}

#[derive(Debug, Default, Clone)]
pub struct ExecStats {
    pub scans: Vec<ScanStat>,
    pub join_methods: Vec<String>,
    pub join_rows: usize,
    pub groups: usize,
    pub rows_returned: usize,
    /// Set when the parallel executor ran (see `crate::parallel`).
    pub parallel: Option<crate::parallel::ParallelStats>,
    /// Why an eligible query stayed serial (EXPLAIN ANALYZE).
    pub parallel_note: Option<String>,
    /// Set when the vectorized aggregate path ran.
    pub vectorized: Option<crate::vectorized::VectorizedStats>,
}

pub fn order_item_string(expr: &Expr, asc: bool, nulls_first: Option<bool>) -> String {
    let mut out = expr_string(expr);
    if !asc {
        out.push_str(" DESC");
    }
    match nulls_first {
        Some(true) => out.push_str(" NULLS FIRST"),
        Some(false) => out.push_str(" NULLS LAST"),
        None => {}
    }
    out
}

pub fn expr_string(expr: &Expr) -> String {
    match expr {
        Expr::Literal(v) => match v {
            Value::Text(s) | Value::Enum(s) => format!("'{}'", s.replace('\'', "''")),
            Value::Json(s) => format!("'{}'", s.replace('\'', "''")),
            Value::Interval(iv) => format!("INTERVAL '{iv}'"),
            Value::Array(items) => format!(
                "ARRAY[{}]",
                items
                    .iter()
                    .map(|v| expr_string(&Expr::Literal(v.clone())))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            other => format_value(other),
        },
        Expr::Param(i) => format!("${}", i + 1),
        Expr::Default => "DEFAULT".to_string(),
        Expr::Column { qualifier, name } => match qualifier {
            Some(q) => format!("{q}.{name}"),
            None => name.clone(),
        },
        Expr::Unary { op, expr } => match op {
            UnaryOp::Neg => format!("(-{})", expr_string(expr)),
            UnaryOp::Not => format!("(NOT {})", expr_string(expr)),
            UnaryOp::BitNot => format!("(~{})", expr_string(expr)),
        },
        Expr::Binary { op, left, right } => {
            let sym = match op {
                BinaryOp::And => "AND",
                BinaryOp::Or => "OR",
                BinaryOp::Eq => "=",
                BinaryOp::Ne => "<>",
                BinaryOp::Lt => "<",
                BinaryOp::Le => "<=",
                BinaryOp::Gt => ">",
                BinaryOp::Ge => ">=",
                BinaryOp::Add => "+",
                BinaryOp::Sub => "-",
                BinaryOp::Mul => "*",
                BinaryOp::Div => "/",
                BinaryOp::Mod => "%",
                BinaryOp::Concat => "||",
                BinaryOp::BitAnd => "&",
                BinaryOp::BitOr => "|",
                BinaryOp::BitXor => "#",
                BinaryOp::Shl => "<<",
                BinaryOp::Shr => ">>",
                BinaryOp::Power => "^",
            };
            format!("({} {sym} {})", expr_string(left), expr_string(right))
        }
        Expr::IsNull { expr, negated } => {
            format!(
                "({} IS {}NULL)",
                expr_string(expr),
                if *negated { "NOT " } else { "" }
            )
        }
        Expr::In {
            expr,
            list,
            negated,
        } => format!(
            "({} {}IN ({}))",
            expr_string(expr),
            if *negated { "NOT " } else { "" },
            list.iter().map(expr_string).collect::<Vec<_>>().join(", ")
        ),
        Expr::Like {
            expr,
            pattern,
            negated,
            ilike,
        } => format!(
            "({} {}{} {})",
            expr_string(expr),
            if *negated { "NOT " } else { "" },
            if *ilike { "ILIKE" } else { "LIKE" },
            expr_string(pattern)
        ),
        Expr::IsDistinct {
            expr,
            other,
            negated,
        } => format!(
            "({} IS {}DISTINCT FROM {})",
            expr_string(expr),
            if *negated { "NOT " } else { "" },
            expr_string(other)
        ),
        Expr::IsBool {
            expr,
            kind,
            negated,
        } => format!(
            "({} IS {}{})",
            expr_string(expr),
            if *negated { "NOT " } else { "" },
            match kind {
                BoolTest::True => "TRUE",
                BoolTest::False => "FALSE",
                BoolTest::Unknown => "UNKNOWN",
            }
        ),
        Expr::AnyAll {
            expr,
            op,
            array,
            all,
        } => format!(
            "({} {} {} ({}))",
            expr_string(expr),
            match op {
                BinaryOp::Eq => "=",
                BinaryOp::Ne => "<>",
                BinaryOp::Lt => "<",
                BinaryOp::Le => "<=",
                BinaryOp::Gt => ">",
                BinaryOp::Ge => ">=",
                _ => "?",
            },
            if *all { "ALL" } else { "ANY" },
            expr_string(array)
        ),
        Expr::Subscript { expr, index } => {
            format!("{}[{}]", expr_string(expr), expr_string(index))
        }
        Expr::Between {
            expr,
            lo,
            hi,
            negated,
        } => format!(
            "({} {}BETWEEN {} AND {})",
            expr_string(expr),
            if *negated { "NOT " } else { "" },
            expr_string(lo),
            expr_string(hi)
        ),
        Expr::Func {
            name,
            args,
            star,
            distinct,
            filter,
            agg_order,
        } => {
            let mut out = if *star {
                format!("{name}(*)")
            } else {
                format!(
                    "{name}({}{}{})",
                    if *distinct { "DISTINCT " } else { "" },
                    args.iter().map(expr_string).collect::<Vec<_>>().join(", "),
                    if agg_order.is_empty() {
                        String::new()
                    } else {
                        format!(
                            " ORDER BY {}",
                            agg_order
                                .iter()
                                .map(|(e, asc, nf)| order_item_string(e, *asc, *nf))
                                .collect::<Vec<_>>()
                                .join(", ")
                        )
                    }
                )
            };
            if let Some(filter) = filter {
                out.push_str(&format!(" FILTER (WHERE {})", expr_string(filter)));
            }
            out
        }
        Expr::Subquery(select) => format!("({})", select_to_sql(select)),
        Expr::InSubquery {
            expr,
            select,
            negated,
        } => format!(
            "({} {}IN ({}))",
            expr_string(expr),
            if *negated { "NOT " } else { "" },
            select_to_sql(select)
        ),
        Expr::Exists(select) => format!("EXISTS ({})", select_to_sql(select)),
        Expr::JsonOp {
            expr,
            path,
            as_text,
        } => format!(
            "({} {} {})",
            expr_string(expr),
            if *as_text { "->>" } else { "->" },
            expr_string(path)
        ),
        Expr::ArrayLiteral(items) => format!(
            "ARRAY[{}]",
            items.iter().map(expr_string).collect::<Vec<_>>().join(", ")
        ),
        Expr::Cast { expr, ty } => format!("CAST({} AS {})", expr_string(expr), ty.display()),
        Expr::Window {
            name,
            args,
            star,
            partition_by,
            order_by,
            frame,
        } => {
            let mut over = String::new();
            if !partition_by.is_empty() {
                over.push_str(&format!(
                    "PARTITION BY {}",
                    partition_by
                        .iter()
                        .map(expr_string)
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
            if !order_by.is_empty() {
                if !over.is_empty() {
                    over.push(' ');
                }
                over.push_str(&format!(
                    "ORDER BY {}",
                    order_by
                        .iter()
                        .map(|(e, asc, nf)| order_item_string(e, *asc, *nf))
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
            if let Some(frame) = frame {
                if !over.is_empty() {
                    over.push(' ');
                }
                let bound = |b: &FrameBound| match b {
                    FrameBound::UnboundedPreceding => "UNBOUNDED PRECEDING".to_string(),
                    FrameBound::UnboundedFollowing => "UNBOUNDED FOLLOWING".to_string(),
                    FrameBound::CurrentRow => "CURRENT ROW".to_string(),
                    FrameBound::Preceding(e) => format!("{} PRECEDING", expr_string(e)),
                    FrameBound::Following(e) => format!("{} FOLLOWING", expr_string(e)),
                };
                over.push_str(&format!(
                    "{} BETWEEN {} AND {}",
                    match frame.kind {
                        FrameKind::Rows => "ROWS",
                        FrameKind::Range => "RANGE",
                        FrameKind::Groups => "GROUPS",
                    },
                    bound(&frame.start),
                    bound(&frame.end)
                ));
                match frame.exclusion {
                    FrameExclusion::NoOthers => {}
                    FrameExclusion::CurrentRow => over.push_str(" EXCLUDE CURRENT ROW"),
                    FrameExclusion::Group => over.push_str(" EXCLUDE GROUP"),
                    FrameExclusion::Ties => over.push_str(" EXCLUDE TIES"),
                }
            }
            if *star {
                format!("{name}(*) OVER ({over})")
            } else {
                format!(
                    "{name}({}) OVER ({over})",
                    args.iter().map(expr_string).collect::<Vec<_>>().join(", ")
                )
            }
        }
        Expr::Case {
            operand,
            whens,
            else_,
        } => {
            let mut out = String::from("CASE");
            if let Some(operand) = operand {
                out.push_str(&format!(" {}", expr_string(operand)));
            }
            for (cond, value) in whens {
                out.push_str(&format!(
                    " WHEN {} THEN {}",
                    expr_string(cond),
                    expr_string(value)
                ));
            }
            if let Some(else_) = else_ {
                out.push_str(&format!(" ELSE {}", expr_string(else_)));
            }
            out.push_str(" END");
            out
        }
        Expr::Collate { expr, name } => format!("{} COLLATE {name}", expr_string(expr)),
        Expr::AtTimeZone { expr, zone } => {
            format!("{} AT TIME ZONE '{zone}'", expr_string(expr))
        }
    }
}

/// Render a select back to SQL (view persistence; also EXPLAIN/debug).
/// Literal strings are single-quote escaped; this is a faithful
/// reconstruction of the parsed AST, not the original text.
pub fn select_to_sql(select: &SelectStmt) -> String {
    let mut out = String::new();
    if !select.ctes.is_empty() {
        out.push_str(if select.ctes.iter().any(|c| c.recursive) {
            "WITH RECURSIVE "
        } else {
            "WITH "
        });
        out.push_str(
            &select
                .ctes
                .iter()
                .map(|cte| {
                    let cols = match &cte.columns {
                        Some(cols) => format!("({})", cols.join(", ")),
                        None => String::new(),
                    };
                    format!("{}{cols} AS ({})", cte.name, select_to_sql(&cte.select))
                })
                .collect::<Vec<_>>()
                .join(", "),
        );
        out.push(' ');
    }
    out.push_str("SELECT ");
    if select.distinct {
        out.push_str("DISTINCT ");
    }
    out.push_str(
        &select
            .projections
            .iter()
            .map(|p| match p {
                Projection::Star(None) => "*".to_string(),
                Projection::Star(Some(a)) => format!("{a}.*"),
                Projection::Expr(e, alias) => match alias {
                    Some(a) => format!("{} AS {a}", expr_string(e)),
                    None => expr_string(e),
                },
            })
            .collect::<Vec<_>>()
            .join(", "),
    );
    if !select.from.name.is_empty() {
        out.push_str(&format!(" FROM {}", table_ref_string(&select.from)));
        for join in &select.joins {
            out.push_str(&format!(
                " {}{} JOIN {}",
                if join.natural { "NATURAL " } else { "" },
                match join.kind {
                    JoinKind::Inner => "INNER",
                    JoinKind::Left => "LEFT",
                    JoinKind::Right => "RIGHT",
                    JoinKind::Full => "FULL",
                    JoinKind::Cross => "CROSS",
                },
                table_ref_string(&join.table)
            ));
            if !join.natural && join.kind != JoinKind::Cross {
                out.push_str(&format!(" ON {}", expr_string(&join.on)));
            }
        }
    }
    if let Some(w) = &select.where_ {
        out.push_str(&format!(" WHERE {}", expr_string(w)));
    }
    if let Some(sets) = &select.grouping_sets {
        out.push_str(&format!(
            " GROUP BY GROUPING SETS ({})",
            sets.iter()
                .map(|set| format!(
                    "({})",
                    set.iter().map(expr_string).collect::<Vec<_>>().join(", ")
                ))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    } else if !select.group_by.is_empty() {
        out.push_str(&format!(
            " GROUP BY {}",
            select
                .group_by
                .iter()
                .map(expr_string)
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    if let Some(h) = &select.having {
        out.push_str(&format!(" HAVING {}", expr_string(h)));
    }
    for (op, all, part) in &select.unions {
        out.push_str(&format!(
            " {}{} ",
            match op {
                SetOp::Union => "UNION",
                SetOp::Intersect => "INTERSECT",
                SetOp::Except => "EXCEPT",
            },
            if *all { " ALL" } else { "" }
        ));
        out.push_str(&select_to_sql(part));
    }
    if !select.order_by.is_empty() {
        out.push_str(&format!(
            " ORDER BY {}",
            select
                .order_by
                .iter()
                .map(|(e, asc, nf)| order_item_string(e, *asc, *nf))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    if let Some(limit) = &select.limit {
        out.push_str(&format!(" LIMIT {}", expr_string(limit)));
    }
    if let Some(offset) = &select.offset {
        out.push_str(&format!(" OFFSET {}", expr_string(offset)));
    }
    if let Some(locking) = &select.locking {
        out.push_str(match locking.mode {
            LockMode::Update => " FOR UPDATE",
            LockMode::Share => " FOR SHARE",
        });
        if !locking.of.is_empty() {
            out.push_str(&format!(" OF {}", locking.of.join(", ")));
        }
        if locking.wait == LockWait::SkipLocked {
            out.push_str(" SKIP LOCKED");
        }
    }
    out
}

fn table_ref_string(t: &crate::parser::TableRef) -> String {
    let mut out = match &t.func_args {
        Some(args) => format!(
            "{}({})",
            t.name,
            args.iter().map(expr_string).collect::<Vec<_>>().join(", ")
        ),
        None => t.name.clone(),
    };
    if t.alias != t.name {
        out.push_str(&format!(" AS {}", t.alias));
    }
    if !t.column_aliases.is_empty() {
        out.push_str(&format!("({})", t.column_aliases.join(", ")));
    }
    out
}

pub fn truthy(v: &Value) -> Result<Option<bool>> {
    match v {
        Value::Bool(b) => Ok(Some(*b)),
        Value::Null => Ok(None),
        other => Err(VaziError::new(
            ErrorCode::TypeMismatch,
            format!("expected boolean, got {other:?}"),
        )),
    }
}

/// Evaluate an expression. `row` is the current row context; `group`, when
/// present, enables aggregate functions over the group's rows.
pub fn eval(
    expr: &Expr,
    row: Option<&CtxRow>,
    group: Option<&[CtxRow]>,
    params: &[Value],
) -> Result<Value> {
    crate::phase_f::check_execution_guard()?;
    match expr {
        Expr::Literal(v) => Ok(v.clone()),
        Expr::Default => Err(VaziError::invalid(
            "DEFAULT is only allowed as an INSERT value or UPDATE assignment",
        )),
        Expr::Param(i) => params
            .get(*i)
            .cloned()
            .ok_or_else(|| VaziError::invalid(format!("parameter ${} was not supplied", i + 1))),
        Expr::Column { qualifier, name } => {
            let row = row.ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedColumn,
                    format!("column {name} referenced with no row context"),
                )
            })?;
            row.lookup(qualifier.as_deref(), name)
        }
        Expr::Unary { op, expr } => {
            let v = eval(expr, row, group, params)?;
            match op {
                UnaryOp::Not => match truthy(&v)? {
                    Some(b) => Ok(Value::Bool(!b)),
                    None => Ok(Value::Null),
                },
                UnaryOp::BitNot => match v {
                    Value::Null => Ok(Value::Null),
                    Value::Int16(x) => Ok(Value::Int64(!(x as i64))),
                    Value::Int32(x) => Ok(Value::Int64(!(x as i64))),
                    Value::Int64(x) => Ok(Value::Int64(!x)),
                    other => Err(VaziError::new(
                        ErrorCode::TypeMismatch,
                        format!("~ needs an integer, got {other:?}"),
                    )),
                },
                UnaryOp::Neg => match v {
                    Value::Null => Ok(Value::Null),
                    Value::Int16(x) => Ok(Value::Int64(-(x as i64))),
                    Value::Int32(x) => Ok(Value::Int64(-(x as i64))),
                    Value::Int64(x) => Ok(Value::Int64(
                        x.checked_neg()
                            .ok_or_else(|| VaziError::invalid("integer overflow"))?,
                    )),
                    Value::Float64(x) => Ok(Value::Float64(-x)),
                    Value::Float32(x) => Ok(Value::Float32(-x)),
                    Value::Interval(iv) => Ok(Value::Interval(Interval {
                        months: iv
                            .months
                            .checked_neg()
                            .ok_or_else(|| VaziError::invalid("interval overflow"))?,
                        micros: iv
                            .micros
                            .checked_neg()
                            .ok_or_else(|| VaziError::invalid("interval overflow"))?,
                    })),
                    Value::Length(q) => Ok(Value::Length(neg_quantity(q)?)),
                    Value::Weight(q) => Ok(Value::Weight(neg_quantity(q)?)),
                    Value::Temperature(q) => Ok(Value::Temperature(neg_quantity(q)?)),
                    Value::Duration(q) => Ok(Value::Duration(neg_quantity(q)?)),
                    Value::Decimal(d) => Ok(Value::Decimal(Decimal {
                        scaled: d
                            .scaled
                            .checked_neg()
                            .ok_or_else(|| VaziError::invalid("decimal overflow"))?,
                        scale: d.scale,
                    })),
                    other => Err(VaziError::new(
                        ErrorCode::TypeMismatch,
                        format!("cannot negate {other:?}"),
                    )),
                },
            }
        }
        Expr::Binary { op, left, right } => eval_binary(*op, left, right, row, group, params),
        Expr::IsNull { expr, negated } => {
            let v = eval(expr, row, group, params)?;
            Ok(Value::Bool((v == Value::Null) != *negated))
        }
        Expr::In {
            expr,
            list,
            negated,
        } => {
            let v = eval(expr, row, group, params)?;
            if v == Value::Null {
                return Ok(Value::Null);
            }
            let mut saw_null = false;
            for item in list {
                let iv = eval(item, row, group, params)?;
                if iv == Value::Null {
                    saw_null = true;
                } else if compare_values(&v, &iv)? == Some(Ordering::Equal) {
                    return Ok(Value::Bool(!negated));
                }
            }
            if saw_null {
                Ok(Value::Null)
            } else {
                Ok(Value::Bool(*negated))
            }
        }
        Expr::Like {
            expr,
            pattern,
            negated,
            ilike,
        } => {
            let v = eval(expr, row, group, params)?;
            let p = eval(pattern, row, group, params)?;
            match (&v, &p) {
                (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                _ => {
                    let (text, pat) = (format_value(&v), format_value(&p));
                    let matched = if *ilike {
                        like_match(&text.to_lowercase(), &pat.to_lowercase())
                    } else {
                        like_match(&text, &pat)
                    };
                    Ok(Value::Bool(matched != *negated))
                }
            }
        }
        Expr::IsDistinct {
            expr,
            other,
            negated,
        } => {
            let a = eval(expr, row, group, params)?;
            let b = eval(other, row, group, params)?;
            let distinct = match (&a, &b) {
                (Value::Null, Value::Null) => false,
                (Value::Null, _) | (_, Value::Null) => true,
                _ => compare_values(&a, &b)? != Some(Ordering::Equal),
            };
            Ok(Value::Bool(distinct != *negated))
        }
        Expr::IsBool {
            expr,
            kind,
            negated,
        } => {
            let v = eval(expr, row, group, params)?;
            let result = match kind {
                BoolTest::True => v == Value::Bool(true),
                BoolTest::False => v == Value::Bool(false),
                BoolTest::Unknown => v == Value::Null,
            };
            Ok(Value::Bool(result != *negated))
        }
        Expr::AnyAll {
            expr,
            op,
            array,
            all,
        } => {
            let needle = eval(expr, row, group, params)?;
            let arr = eval(array, row, group, params)?;
            let items = match &arr {
                Value::Null => return Ok(Value::Null),
                Value::Array(items) => items,
                other => {
                    return Err(VaziError::new(
                        ErrorCode::TypeMismatch,
                        format!(
                            "{} needs an array on the right, got {other:?}",
                            if *all { "ALL" } else { "ANY" }
                        ),
                    ))
                }
            };
            // Postgres NULL semantics: ANY is true on first match, else
            // NULL if any comparison was NULL, else false (empty: false);
            // ALL is false on first non-match, else NULL if any NULL,
            // else true (empty: true).
            let mut saw_null = false;
            for item in items {
                let ord = compare_values(&needle, item)?;
                let matched = match ord {
                    None => {
                        saw_null = true;
                        None
                    }
                    Some(o) => Some(match op {
                        BinaryOp::Eq => o == Ordering::Equal,
                        BinaryOp::Ne => o != Ordering::Equal,
                        BinaryOp::Lt => o == Ordering::Less,
                        BinaryOp::Le => o != Ordering::Greater,
                        BinaryOp::Gt => o == Ordering::Greater,
                        BinaryOp::Ge => o != Ordering::Less,
                        _ => {
                            return Err(VaziError::invalid(
                                "ANY/ALL only supports comparison operators",
                            ))
                        }
                    }),
                };
                match (all, matched) {
                    (false, Some(true)) => return Ok(Value::Bool(true)),
                    (true, Some(false)) => return Ok(Value::Bool(false)),
                    _ => {}
                }
            }
            if saw_null {
                Ok(Value::Null)
            } else {
                Ok(Value::Bool(*all))
            }
        }
        Expr::Subscript { expr, index } => {
            let arr = eval(expr, row, group, params)?;
            let idx = eval(index, row, group, params)?;
            match (&arr, &idx) {
                (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                (Value::Array(items), _) => {
                    let i = match idx {
                        Value::Int16(x) => x as i64,
                        Value::Int32(x) => x as i64,
                        Value::Int64(x) => x,
                        other => {
                            return Err(VaziError::new(
                                ErrorCode::TypeMismatch,
                                format!("array subscript must be an integer, got {other:?}"),
                            ))
                        }
                    };
                    if i < 1 || i as usize > items.len() {
                        Ok(Value::Null)
                    } else {
                        Ok(items[(i - 1) as usize].clone())
                    }
                }
                (other, _) => Err(VaziError::new(
                    ErrorCode::TypeMismatch,
                    format!("subscript needs an array, got {other:?}"),
                )),
            }
        }
        Expr::Between {
            expr,
            lo,
            hi,
            negated,
        } => {
            let v = eval(expr, row, group, params)?;
            let lo = eval(lo, row, group, params)?;
            let hi = eval(hi, row, group, params)?;
            let ge = compare_values(&v, &lo)?;
            let le = compare_values(&v, &hi)?;
            match (ge, le) {
                (Some(a), Some(b)) => Ok(Value::Bool(
                    (a != Ordering::Less && b != Ordering::Greater) != *negated,
                )),
                _ => Ok(Value::Null),
            }
        }
        Expr::Func {
            name,
            args,
            star,
            distinct,
            filter,
            agg_order,
        } => eval_func_opts(
            name,
            args,
            *star,
            *distinct,
            filter.as_deref(),
            agg_order,
            row,
            group,
            params,
        ),
        Expr::JsonOp {
            expr,
            path,
            as_text,
        } => {
            let doc = eval(expr, row, group, params)?;
            let path_value = eval(path, row, group, params)?;
            let step = match &path_value {
                Value::Text(k) | Value::Enum(k) => JsonStep::Key(k.clone()),
                Value::Int64(i) => JsonStep::Index(*i),
                Value::Int32(i) => JsonStep::Index(*i as i64),
                Value::Null => return Ok(Value::Null),
                other => {
                    return Err(VaziError::new(
                        ErrorCode::TypeMismatch,
                        format!("json path must be text or integer, got {other:?}"),
                    ))
                }
            };
            json_extract_value(&doc, &[step], *as_text)
        }
        Expr::ArrayLiteral(items) => {
            let mut values = Vec::with_capacity(items.len());
            for item in items {
                values.push(eval(item, row, group, params)?);
            }
            Ok(Value::Array(values))
        }
        Expr::Cast { expr, ty } => {
            let v = eval(expr, row, group, params)?;
            if v == Value::Null {
                return Ok(Value::Null);
            }
            // CAST numeric -> integer rounds to nearest (Postgres),
            // unlike assignment coercion which rejects fractions.
            let v = match (&v, ty) {
                (
                    Value::Decimal(d),
                    vazi_catalog::SqlType::Int16
                    | vazi_catalog::SqlType::Int32
                    | vazi_catalog::SqlType::Int64
                    | vazi_catalog::SqlType::UInt64,
                ) => {
                    let divisor = 10i128.pow(d.scale as u32);
                    let mut q = d.scaled / divisor;
                    let r = (d.scaled % divisor).abs();
                    if r * 2 >= divisor {
                        q += if d.scaled < 0 { -1 } else { 1 };
                    }
                    Value::Int64(i64::try_from(q).map_err(|_| {
                        VaziError::new(ErrorCode::TypeMismatch, "cast to integer out of range")
                    })?)
                }
                (
                    Value::Float64(f),
                    vazi_catalog::SqlType::Int16
                    | vazi_catalog::SqlType::Int32
                    | vazi_catalog::SqlType::Int64
                    | vazi_catalog::SqlType::UInt64,
                ) => Value::Int64(f.round() as i64),
                (
                    Value::Float32(f),
                    vazi_catalog::SqlType::Int16
                    | vazi_catalog::SqlType::Int32
                    | vazi_catalog::SqlType::Int64
                    | vazi_catalog::SqlType::UInt64,
                ) => Value::Int64(f.round() as i64),
                _ => v,
            };
            let col = ColumnDef {
                field_id: vazi_core::FieldId(0),
                canonical_id: vazi_core::CanonicalPropertyId(0),
                name: "cast".into(),
                ty: ty.clone(),
                nullable: true,
                primary_key: false,
                unique: false,
                default: None,
                default_expr: None,
                dropped: false,
                generated_expr: None,
                identity: false,
                identity_always: false,
            };
            crate::value::coerce(v, &col)
        }
        Expr::Collate { expr, name } => {
            let v = eval(expr, row, group, params)?;
            Ok(match (&v, name.to_ascii_lowercase().as_str()) {
                (Value::Text(t), "ci" | "case_insensitive" | "nocase") => {
                    Value::Text(t.to_lowercase())
                }
                (Value::Text(t), "ar_ci" | "arabic_ci") => {
                    Value::Text(crate::phase_d::tokenize(t).join(" "))
                }
                (_, "binary" | "default" | "c") => v,
                (_, other) => {
                    return Err(VaziError::invalid(format!(
                        "unknown collation {other} (supported: ci, ar_ci, binary)"
                    )))
                }
            })
        }
        Expr::AtTimeZone { expr, zone } => {
            let v = eval(expr, row, group, params)?;
            match v {
                Value::Null => Ok(Value::Null),
                Value::Timestamp(ts) => Ok(Value::Timestamp(vazi_types::Timestamp(
                    ts.0 + zone_offset_micros(zone, ts.0)?,
                ))),
                Value::Timestamptz(ts) => Ok(Value::Timestamp(vazi_types::Timestamp(
                    ts.micros_utc + zone_offset_micros(zone, ts.micros_utc)?,
                ))),
                other => Err(VaziError::new(
                    ErrorCode::TypeMismatch,
                    format!("AT TIME ZONE needs a timestamp, got {other:?}"),
                )),
            }
        }
        Expr::Case {
            operand,
            whens,
            else_,
        } => {
            let operand_value = match operand {
                Some(e) => Some(eval(e, row, group, params)?),
                None => None,
            };
            for (cond, value) in whens {
                let matched = if let Some(expected) = &operand_value {
                    let actual = eval(cond, row, group, params)?;
                    compare_values(expected, &actual)? == Some(Ordering::Equal)
                } else {
                    truthy(&eval(cond, row, group, params)?)? == Some(true)
                };
                if matched {
                    return eval(value, row, group, params);
                }
            }
            match else_ {
                Some(e) => eval(e, row, group, params),
                None => Ok(Value::Null),
            }
        }
        Expr::Window { name, .. } => Err(VaziError::invalid(format!(
            "window function {name}() is only allowed in SELECT projections and ORDER BY"
        ))),
        Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists(_) => Err(VaziError::internal(
            "subquery reached eval unresolved (executor bug)",
        )),
    }
}

fn neg_quantity(q: Quantity) -> Result<Quantity> {
    Ok(Quantity {
        amount: Decimal {
            scaled: q
                .amount
                .scaled
                .checked_neg()
                .ok_or_else(|| VaziError::invalid("quantity overflow"))?,
            scale: q.amount.scale,
        },
        unit: q.unit,
    })
}

/// Interval length in microseconds (months approximated as 30 days,
/// as documented for timestamp arithmetic), checked: a huge
/// interval errors instead of wrapping/panicking.
fn interval_micros(iv: &Interval) -> Result<i64> {
    (iv.months as i64)
        .checked_mul(30 * 86_400_000_000)
        .and_then(|m| iv.micros.checked_add(m))
        .ok_or_else(|| VaziError::invalid("interval overflow"))
}

/// Cap on a single text result built by concatenation/aggregation,
/// so `||` chains and string_agg cannot allocate without bound.
/// (Stored values have their own record cap; this only bounds
/// expression results, generously above the repeat/lpad cap.)
const MAX_TEXT_RESULT_BYTES: usize = 64 * 1024 * 1024;

fn check_text_len(len: usize) -> Result<()> {
    if len > MAX_TEXT_RESULT_BYTES {
        return Err(VaziError::invalid(format!(
            "text result too large (over {MAX_TEXT_RESULT_BYTES} bytes)"
        )));
    }
    Ok(())
}

fn eval_binary(
    op: BinaryOp,
    left: &Expr,
    right: &Expr,
    row: Option<&CtxRow>,
    group: Option<&[CtxRow]>,
    params: &[Value],
) -> Result<Value> {
    match op {
        BinaryOp::And => {
            let l = truthy(&eval(left, row, group, params)?)?;
            if l == Some(false) {
                return Ok(Value::Bool(false));
            }
            let r = truthy(&eval(right, row, group, params)?)?;
            return Ok(match (l, r) {
                (Some(true), Some(true)) => Value::Bool(true),
                (_, Some(false)) => Value::Bool(false),
                _ => Value::Null,
            });
        }
        BinaryOp::Or => {
            let l = truthy(&eval(left, row, group, params)?)?;
            if l == Some(true) {
                return Ok(Value::Bool(true));
            }
            let r = truthy(&eval(right, row, group, params)?)?;
            return Ok(match (l, r) {
                (_, Some(true)) => Value::Bool(true),
                (Some(false), Some(false)) => Value::Bool(false),
                _ => Value::Null,
            });
        }
        _ => {}
    }
    let l = eval(left, row, group, params)?;
    let r = eval(right, row, group, params)?;
    match op {
        BinaryOp::Eq | BinaryOp::Ne | BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge => {
            match compare_values(&l, &r)? {
                None => Ok(Value::Null),
                Some(ord) => Ok(Value::Bool(match op {
                    BinaryOp::Eq => ord == Ordering::Equal,
                    BinaryOp::Ne => ord != Ordering::Equal,
                    BinaryOp::Lt => ord == Ordering::Less,
                    BinaryOp::Le => ord != Ordering::Greater,
                    BinaryOp::Gt => ord == Ordering::Greater,
                    _ => ord != Ordering::Less,
                })),
            }
        }
        BinaryOp::Concat => match (&l, &r) {
            (Value::Array(a), Value::Array(b)) => {
                let mut out = a.clone();
                out.extend(b.clone());
                Ok(Value::Array(out))
            }
            (Value::Array(a), other) => {
                let mut out = a.clone();
                out.push(other.clone());
                Ok(Value::Array(out))
            }
            (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
            _ => {
                let left = format_value(&l);
                let right = format_value(&r);
                check_text_len(left.len().saturating_add(right.len()))?;
                Ok(Value::Text(format!("{left}{right}")))
            }
        },
        BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => {
            arithmetic(op, &l, &r)
        }
        BinaryOp::BitAnd | BinaryOp::BitOr | BinaryOp::BitXor | BinaryOp::Shl | BinaryOp::Shr => {
            let int = |v: &Value| -> Result<Option<i64>> {
                Ok(match v {
                    Value::Null => None,
                    Value::Int16(x) => Some(*x as i64),
                    Value::Int32(x) => Some(*x as i64),
                    Value::Int64(x) => Some(*x),
                    other => {
                        return Err(VaziError::new(
                            ErrorCode::TypeMismatch,
                            format!("bitwise operators need integers, got {other:?}"),
                        ))
                    }
                })
            };
            match (int(&l)?, int(&r)?) {
                (Some(a), Some(b)) => {
                    let out = match op {
                        BinaryOp::BitAnd => a & b,
                        BinaryOp::BitOr => a | b,
                        BinaryOp::BitXor => a ^ b,
                        BinaryOp::Shl | BinaryOp::Shr => {
                            if !(0..64).contains(&b) {
                                return Err(VaziError::invalid(format!(
                                    "shift count {b} out of range 0..64"
                                )));
                            }
                            if op == BinaryOp::Shl {
                                a << b
                            } else {
                                a >> b
                            }
                        }
                        _ => unreachable!(),
                    };
                    Ok(Value::Int64(out))
                }
                _ => Ok(Value::Null),
            }
        }
        BinaryOp::Power => power_values(&l, &r),
        BinaryOp::And | BinaryOp::Or => unreachable!(),
    }
}

/// `a ^ b` / power(a, b): integer^non-negative-integer stays exact
/// Int64 (overflow is an error, never silent wrap); anything else is
/// Float64 (Postgres returns double for ^ on floats).
pub fn power_values(l: &Value, r: &Value) -> Result<Value> {
    if *l == Value::Null || *r == Value::Null {
        return Ok(Value::Null);
    }
    let int = |v: &Value| match v {
        Value::Int16(x) => Some(*x as i64),
        Value::Int32(x) => Some(*x as i64),
        Value::Int64(x) => Some(*x),
        _ => None,
    };
    if let (Some(base), Some(exp)) = (int(l), int(r)) {
        if exp >= 0 {
            if let Ok(e) = u32::try_from(exp) {
                return base.checked_pow(e).map(Value::Int64).ok_or_else(|| {
                    VaziError::invalid("integer overflow in power; cast to DOUBLE for float power")
                });
            }
        }
    }
    match (vazi_txn::as_f64(l), vazi_txn::as_f64(r)) {
        (Some(a), Some(b)) => Ok(Value::Float64(a.powf(b))),
        _ => Err(VaziError::new(
            ErrorCode::TypeMismatch,
            format!("power needs numbers, got {l:?} ^ {r:?}"),
        )),
    }
}

fn arithmetic(op: BinaryOp, l: &Value, r: &Value) -> Result<Value> {
    if *l == Value::Null || *r == Value::Null {
        return Ok(Value::Null);
    }
    // Interval / temporal arithmetic.
    match (l, r) {
        (Value::Interval(a), Value::Interval(b)) => {
            let combine = |x: i64, y: i64| -> Result<i64> {
                match op {
                    BinaryOp::Add => x.checked_add(y),
                    _ => x.checked_sub(y),
                }
                .ok_or_else(|| VaziError::invalid("interval overflow"))
            };
            return Ok(Value::Interval(match op {
                BinaryOp::Add | BinaryOp::Sub => Interval {
                    months: combine(a.months as i64, b.months as i64).and_then(|m| {
                        i32::try_from(m).map_err(|_| VaziError::invalid("interval overflow"))
                    })?,
                    micros: combine(a.micros, b.micros)?,
                },
                _ => {
                    return Err(VaziError::new(
                        ErrorCode::TypeMismatch,
                        "only + and - for intervals",
                    ))
                }
            }));
        }
        (Value::Timestamp(t), Value::Interval(iv)) | (Value::Interval(iv), Value::Timestamp(t))
            if matches!(op, BinaryOp::Add | BinaryOp::Sub) =>
        {
            // Months are approximated as 30 days for timestamp arithmetic
            // (documented; interval storage keeps months exact).
            let delta = interval_micros(iv)?;
            let out = if op == BinaryOp::Add {
                t.0.checked_add(delta)
            } else {
                t.0.checked_sub(delta)
            }
            .ok_or_else(|| VaziError::invalid("timestamp overflow"))?;
            return Ok(Value::Timestamp(Timestamp(out)));
        }
        (Value::Timestamptz(t), Value::Interval(iv))
            if matches!(op, BinaryOp::Add | BinaryOp::Sub) =>
        {
            let delta = interval_micros(iv)?;
            let micros_utc = if op == BinaryOp::Add {
                t.micros_utc.checked_add(delta)
            } else {
                t.micros_utc.checked_sub(delta)
            }
            .ok_or_else(|| VaziError::invalid("timestamp overflow"))?;
            return Ok(Value::Timestamptz(Timestamptz {
                micros_utc,
                offset_minutes: t.offset_minutes,
            }));
        }
        (Value::Timestamp(a), Value::Timestamp(b)) if op == BinaryOp::Sub => {
            return Ok(Value::Interval(Interval {
                months: 0,
                micros: a
                    .0
                    .checked_sub(b.0)
                    .ok_or_else(|| VaziError::invalid("interval overflow"))?,
            }));
        }
        (Value::Timestamptz(a), Value::Timestamptz(b)) if op == BinaryOp::Sub => {
            return Ok(Value::Interval(Interval {
                months: 0,
                micros: a
                    .micros_utc
                    .checked_sub(b.micros_utc)
                    .ok_or_else(|| VaziError::invalid("interval overflow"))?,
            }));
        }
        _ => {}
    }
    // Semantic quantities: +/- within a dimension (result in the left
    // unit), * and / by a plain scalar.
    let quantity_of = |v: &Value| -> Option<(&'static str, Quantity)> {
        Some(match v {
            Value::Length(q) => ("length", q.clone()),
            Value::Weight(q) => ("weight", q.clone()),
            Value::Temperature(q) => ("temperature", q.clone()),
            Value::Duration(q) => ("duration", q.clone()),
            _ => return None,
        })
    };
    let wrap_quantity = |dim: &str, q: Quantity| -> Value {
        match dim {
            "length" => Value::Length(q),
            "weight" => Value::Weight(q),
            "temperature" => Value::Temperature(q),
            _ => Value::Duration(q),
        }
    };
    if let (Some((dim_a, a)), Some((dim_b, b))) = (quantity_of(l), quantity_of(r)) {
        if dim_a != dim_b {
            return Err(VaziError::new(
                ErrorCode::TypeMismatch,
                format!("cannot combine {dim_a} with {dim_b}"),
            ));
        }
        if !matches!(op, BinaryOp::Add | BinaryOp::Sub) {
            return Err(VaziError::new(
                ErrorCode::TypeMismatch,
                "only + and - between quantities of the same dimension",
            ));
        }
        let b_amount = convert_quantity(b.amount, &b.unit, &a.unit)?;
        let scale = a.amount.scale.max(b_amount.scale);
        let rescale = |d: Decimal| -> Result<i128> {
            let factor = 10i128
                .checked_pow((scale - d.scale) as u32)
                .ok_or_else(|| VaziError::invalid("quantity overflow"))?;
            d.scaled
                .checked_mul(factor)
                .ok_or_else(|| VaziError::invalid("quantity overflow"))
        };
        let sa = rescale(a.amount)?;
        let sb = rescale(b_amount)?;
        let scaled = if op == BinaryOp::Add {
            sa.checked_add(sb)
        } else {
            sa.checked_sub(sb)
        }
        .ok_or_else(|| VaziError::invalid("quantity overflow"))?;
        return Ok(wrap_quantity(
            dim_a,
            Quantity {
                amount: Decimal { scaled, scale },
                unit: a.unit.clone(),
            },
        ));
    }
    if let Some((dim, q)) = quantity_of(l) {
        if matches!(op, BinaryOp::Mul | BinaryOp::Div) {
            if let Some(scalar) = vazi_txn::as_f64(r) {
                if op == BinaryOp::Div && scalar == 0.0 {
                    return Err(VaziError::invalid("division by zero"));
                }
                let amount = q.amount.scaled as f64 / 10f64.powi(q.amount.scale as i32);
                let out = if op == BinaryOp::Mul {
                    amount * scalar
                } else {
                    amount / scalar
                };
                return Ok(wrap_quantity(
                    dim,
                    Quantity {
                        amount: Decimal::parse(&format!("{out}"))?,
                        unit: q.unit.clone(),
                    },
                ));
            }
        }
        return Err(VaziError::new(
            ErrorCode::TypeMismatch,
            format!("unsupported {dim} arithmetic"),
        ));
    }
    // Money +/- money (same currency).
    if let (Value::Money(a), Value::Money(b)) = (l, r) {
        if a.currency != b.currency {
            return Err(VaziError::new(
                ErrorCode::TypeMismatch,
                "money currency mismatch in arithmetic",
            ));
        }
        let minor = match op {
            BinaryOp::Add => a
                .minor
                .checked_add(b.minor)
                .ok_or_else(|| VaziError::invalid("money overflow"))?,
            BinaryOp::Sub => a
                .minor
                .checked_sub(b.minor)
                .ok_or_else(|| VaziError::invalid("money overflow"))?,
            _ => {
                return Err(VaziError::new(
                    ErrorCode::TypeMismatch,
                    "only + and - are supported for money",
                ))
            }
        };
        return Ok(Value::Money(vazi_types::Money {
            minor,
            currency: a.currency,
        }));
    }
    let int_of = |v: &Value| -> Option<i128> {
        Some(match v {
            Value::Int16(x) => *x as i128,
            Value::Int32(x) => *x as i128,
            Value::Int64(x) => *x as i128,
            Value::UInt64(x) => *x as i128,
            _ => return None,
        })
    };
    if let (Some(a), Some(b)) = (int_of(l), int_of(r)) {
        let out = match op {
            BinaryOp::Add => a.checked_add(b),
            BinaryOp::Sub => a.checked_sub(b),
            BinaryOp::Mul => a.checked_mul(b),
            BinaryOp::Div => {
                if b == 0 {
                    return Err(VaziError::invalid("division by zero"));
                }
                a.checked_div(b)
            }
            BinaryOp::Mod => {
                if b == 0 {
                    return Err(VaziError::invalid("division by zero"));
                }
                a.checked_rem(b)
            }
            _ => unreachable!(),
        }
        .ok_or_else(|| VaziError::invalid("integer overflow"))?;
        return Ok(Value::Int64(
            i64::try_from(out).map_err(|_| VaziError::invalid("integer overflow"))?,
        ));
    }
    let dec_of = |v: &Value| -> Option<Decimal> {
        Some(match v {
            Value::Decimal(d) => *d,
            Value::Money(m) => Decimal {
                scaled: m.minor,
                scale: 2,
            },
            _ => Decimal {
                scaled: int_of(v)?,
                scale: 0,
            },
        })
    };
    if !matches!(l, Value::Float64(_) | Value::Float32(_))
        && !matches!(r, Value::Float64(_) | Value::Float32(_))
    {
        if let (Some(a), Some(b)) = (dec_of(l), dec_of(r)) {
            let overflow = || VaziError::invalid("decimal overflow");
            let pow10 = |n: u32| 10i128.checked_pow(n).ok_or_else(overflow);
            let out = match op {
                BinaryOp::Add | BinaryOp::Sub => {
                    let scale = a.scale.max(b.scale);
                    let sa = a
                        .scaled
                        .checked_mul(pow10((scale - a.scale) as u32)?)
                        .ok_or_else(overflow)?;
                    let sb = b
                        .scaled
                        .checked_mul(pow10((scale - b.scale) as u32)?)
                        .ok_or_else(overflow)?;
                    Decimal {
                        scaled: if op == BinaryOp::Add {
                            sa.checked_add(sb)
                        } else {
                            sa.checked_sub(sb)
                        }
                        .ok_or_else(overflow)?,
                        scale,
                    }
                }
                BinaryOp::Mul => Decimal {
                    scaled: a.scaled.checked_mul(b.scaled).ok_or_else(overflow)?,
                    scale: a.scale.checked_add(b.scale).ok_or_else(overflow)?,
                },
                BinaryOp::Div => {
                    if b.scaled == 0 {
                        return Err(VaziError::invalid("division by zero"));
                    }
                    // Result scale 6.
                    let scale = 6u8;
                    let numerator = a
                        .scaled
                        .checked_mul(pow10(b.scale as u32 + scale as u32)?)
                        .ok_or_else(overflow)?;
                    let denominator = b
                        .scaled
                        .checked_mul(pow10(a.scale as u32)?)
                        .ok_or_else(overflow)?;
                    Decimal {
                        scaled: numerator.checked_div(denominator).ok_or_else(overflow)?,
                        scale,
                    }
                }
                BinaryOp::Mod => {
                    return Err(VaziError::new(
                        ErrorCode::TypeMismatch,
                        "modulo is only supported for integers",
                    ))
                }
                _ => unreachable!(),
            };
            return Ok(Value::Decimal(out));
        }
    }
    let (a, b) = (
        vazi_txn::as_f64(l).ok_or_else(|| {
            VaziError::new(ErrorCode::TypeMismatch, format!("not numeric: {l:?}"))
        })?,
        vazi_txn::as_f64(r).ok_or_else(|| {
            VaziError::new(ErrorCode::TypeMismatch, format!("not numeric: {r:?}"))
        })?,
    );
    let out = match op {
        BinaryOp::Add => a + b,
        BinaryOp::Sub => a - b,
        BinaryOp::Mul => a * b,
        BinaryOp::Div => {
            if b == 0.0 {
                return Err(VaziError::invalid("division by zero"));
            }
            a / b
        }
        BinaryOp::Mod => a % b,
        _ => unreachable!(),
    };
    Ok(Value::Float64(out))
}

thread_local! {
    /// Authenticated session identity for current_user(); set by the
    /// session executor around each statement. None = embedded local
    /// access, reported as 'vazi'.
    static CURRENT_USER: std::cell::RefCell<Option<String>> =
        const { std::cell::RefCell::new(None) };
}

pub fn set_current_user(user: Option<String>) {
    CURRENT_USER.with(|c| *c.borrow_mut() = user);
}

pub fn eval_func(
    name: &str,
    args: &[Expr],
    star: bool,
    row: Option<&CtxRow>,
    group: Option<&[CtxRow]>,
    params: &[Value],
) -> Result<Value> {
    eval_func_opts(name, args, star, false, None, &[], row, group, params)
}

#[allow(clippy::too_many_arguments)]
fn eval_func_opts(
    name: &str,
    args: &[Expr],
    star: bool,
    distinct: bool,
    filter: Option<&Expr>,
    agg_order: &[(Expr, bool, Option<bool>)],
    row: Option<&CtxRow>,
    group: Option<&[CtxRow]>,
    params: &[Value],
) -> Result<Value> {
    // Deferred partial-aggregate error (parallel executor only; the
    // name contains a NUL byte and cannot come from parsed SQL).
    if name == crate::parallel::PARTIAL_ERROR_FUNC {
        if let Some(Expr::Literal(Value::Text(text))) = args.first() {
            if let Some((code, message)) = text.split_once(':') {
                if let Ok(code) = code.parse::<u32>() {
                    return Err(VaziError::new(
                        ErrorCode::from_u32(code).unwrap_or(ErrorCode::Internal),
                        message.to_string(),
                    ));
                }
            }
        }
        return Err(VaziError::internal("corrupt deferred aggregate error"));
    }
    // Advanced multi-model functions (vector/time-series/document)
    // and first_by/last_by when called outside the aggregate branch
    // below (e.g. in a window-free scalar context they error there).
    if !crate::parser::is_aggregate_name(name) {
        if let Some(result) = crate::advanced::eval_advanced_func(name, args, row, group, params) {
            return result;
        }
    }
    match name {
        "count" | "sum" | "avg" | "min" | "max" | "string_agg" | "array_agg" | "group_concat"
        | "bool_and" | "bool_or" | "every" | "stddev" | "stddev_pop" | "stddev_samp"
        | "variance" | "var_pop" | "var_samp" | "first_by" | "last_by" => {
            let group = group.ok_or_else(|| {
                VaziError::invalid(format!("aggregate {name}() used outside aggregation"))
            })?;
            // FILTER (WHERE ..) then aggregate ORDER BY then DISTINCT,
            // in Postgres order of application for the input rows.
            // Borrow group rows instead of cloning every row for
            // every aggregate evaluation.
            let mut rows: Vec<&CtxRow> = Vec::new();
            for r in group {
                if let Some(filter) = filter {
                    if truthy(&eval(filter, Some(r), None, params)?)? != Some(true) {
                        continue;
                    }
                }
                rows.push(r);
            }
            if !agg_order.is_empty() {
                let mut keyed: Vec<(Vec<Value>, &CtxRow)> = Vec::with_capacity(rows.len());
                for r in rows {
                    let mut keys = Vec::with_capacity(agg_order.len());
                    for (e, _, _) in agg_order {
                        keys.push(eval(e, Some(r), None, params)?);
                    }
                    keyed.push((keys, r));
                }
                let mut sort_err: Option<VaziError> = None;
                keyed.sort_by(|a, b| {
                    if sort_err.is_some() {
                        return Ordering::Equal;
                    }
                    for (i, (_, asc, nf)) in agg_order.iter().enumerate() {
                        match compare_for_sort(&a.0[i], &b.0[i], *asc, *nf) {
                            Ok(Ordering::Equal) => continue,
                            Ok(ord) => return ord,
                            Err(e) => {
                                sort_err = Some(e);
                                return Ordering::Equal;
                            }
                        }
                    }
                    Ordering::Equal
                });
                if let Some(e) = sort_err {
                    return Err(e);
                }
                rows = keyed.into_iter().map(|(_, r)| r).collect();
            }
            if distinct && !star {
                let mut seen: Vec<Vec<Value>> = Vec::new();
                let mut kept: Vec<&CtxRow> = Vec::new();
                for r in rows {
                    let mut tuple = Vec::with_capacity(args.len());
                    for arg in args {
                        tuple.push(eval(arg, Some(r), None, params)?);
                    }
                    let dup = seen.iter().any(|t| {
                        t.len() == tuple.len()
                            && t.iter().zip(&tuple).all(|(a, b)| {
                                (a == &Value::Null && b == &Value::Null)
                                    || compare_values(a, b).ok().flatten() == Some(Ordering::Equal)
                            })
                    });
                    if !dup {
                        seen.push(tuple);
                        kept.push(r);
                    }
                }
                rows = kept;
            }
            if name == "count" && star {
                return Ok(Value::Int64(rows.len() as i64));
            }
            let arity_ok = match name {
                "string_agg" | "first_by" | "last_by" => args.len() == 2,
                "group_concat" => args.len() == 1 || args.len() == 2,
                _ => args.len() == 1,
            };
            if !arity_ok {
                return Err(VaziError::invalid(format!(
                    "{name}() called with {} argument(s)",
                    args.len()
                )));
            }
            // (value, delimiter) pairs; delimiter only for string aggs.
            let mut pairs: Vec<(Value, Option<Value>)> = Vec::new();
            for r in &rows {
                let v = eval(&args[0], Some(*r), None, params)?;
                let delim = if args.len() == 2 {
                    Some(eval(&args[1], Some(*r), None, params)?)
                } else {
                    None
                };
                pairs.push((v, delim));
            }
            let values: Vec<Value> = pairs
                .iter()
                .filter(|(v, _)| *v != Value::Null)
                .map(|(v, _)| v.clone())
                .collect();
            match name {
                "first_by" | "last_by" => {
                    // pairs are (value, key); NULL keys ignored, ties
                    // keep the first row encountered.
                    let mut best: Option<&(Value, Option<Value>)> = None;
                    for pair in &pairs {
                        let key = match &pair.1 {
                            Some(k) if *k != Value::Null => k,
                            _ => continue,
                        };
                        let replace = match best {
                            None => true,
                            Some((_, Some(best_key))) => {
                                let ord = compare_values(key, best_key)?.unwrap_or(Ordering::Equal);
                                if name == "first_by" {
                                    ord == Ordering::Less
                                } else {
                                    ord == Ordering::Greater
                                }
                            }
                            Some(_) => true,
                        };
                        if replace {
                            best = Some(pair);
                        }
                    }
                    Ok(best.map(|(v, _)| v.clone()).unwrap_or(Value::Null))
                }
                "count" => Ok(Value::Int64(values.len() as i64)),
                "sum" => {
                    if values.is_empty() {
                        return Ok(Value::Null);
                    }
                    let mut acc = values[0].clone();
                    for v in &values[1..] {
                        acc = arithmetic(BinaryOp::Add, &acc, v)?;
                    }
                    Ok(acc)
                }
                "avg" => {
                    // AVG returns DOUBLE (documented; CAST for exact).
                    if values.is_empty() {
                        return Ok(Value::Null);
                    }
                    let sum: f64 = values
                        .iter()
                        .map(|v| {
                            vazi_txn::as_f64(v).ok_or_else(|| {
                                VaziError::new(
                                    ErrorCode::TypeMismatch,
                                    format!("avg of non-numeric {v:?}"),
                                )
                            })
                        })
                        .collect::<Result<Vec<_>>>()?
                        .iter()
                        .sum();
                    Ok(Value::Float64(sum / values.len() as f64))
                }
                "min" | "max" => {
                    if values.is_empty() {
                        return Ok(Value::Null);
                    }
                    let mut best = values[0].clone();
                    for v in &values[1..] {
                        let ord = compare_values(v, &best)?.unwrap_or(Ordering::Equal);
                        if (name == "min" && ord == Ordering::Less)
                            || (name == "max" && ord == Ordering::Greater)
                        {
                            best = v.clone();
                        }
                    }
                    Ok(best)
                }
                "string_agg" | "group_concat" => {
                    // NULL inputs ignored; NULL result when none remain.
                    // string_agg: NULL delimiter on a kept row makes the
                    // whole result NULL (Postgres). group_concat defaults
                    // to ',' and a NULL delimiter also yields NULL.
                    let mut parts: Vec<String> = Vec::new();
                    let mut delim: Option<String> = None;
                    for (v, d) in &pairs {
                        if *v == Value::Null {
                            continue;
                        }
                        match d {
                            Some(Value::Null) => return Ok(Value::Null),
                            Some(dv) => delim = Some(format_value(dv)),
                            None => {}
                        }
                        parts.push(format_value(v));
                    }
                    if parts.is_empty() {
                        return Ok(Value::Null);
                    }
                    let delim = delim.as_deref().unwrap_or(",");
                    let total: usize = parts
                        .iter()
                        .map(|p| p.len())
                        .sum::<usize>()
                        .saturating_add(delim.len().saturating_mul(parts.len() - 1));
                    check_text_len(total)?;
                    Ok(Value::Text(parts.join(delim)))
                }
                "array_agg" => {
                    // Postgres: NULLs are included; empty input -> NULL.
                    if pairs.is_empty() {
                        return Ok(Value::Null);
                    }
                    Ok(Value::Array(pairs.into_iter().map(|(v, _)| v).collect()))
                }
                "bool_and" | "bool_or" | "every" => {
                    if values.is_empty() {
                        return Ok(Value::Null);
                    }
                    let mut result = name != "bool_or";
                    for v in &values {
                        match v {
                            Value::Bool(b) => {
                                if name == "bool_or" {
                                    result |= *b;
                                } else {
                                    result &= *b;
                                }
                            }
                            other => {
                                return Err(VaziError::new(
                                    ErrorCode::TypeMismatch,
                                    format!("{name} of non-boolean {other:?}"),
                                ))
                            }
                        }
                    }
                    Ok(Value::Bool(result))
                }
                _ => {
                    // stddev/variance family, Float64 result.
                    let population = matches!(name, "stddev_pop" | "var_pop");
                    let nums: Vec<f64> = values
                        .iter()
                        .map(|v| {
                            vazi_txn::as_f64(v).ok_or_else(|| {
                                VaziError::new(
                                    ErrorCode::TypeMismatch,
                                    format!("{name} of non-numeric {v:?}"),
                                )
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                    let n = nums.len();
                    if n == 0 || (!population && n < 2) {
                        return Ok(Value::Null);
                    }
                    let mean = nums.iter().sum::<f64>() / n as f64;
                    let ss: f64 = nums.iter().map(|x| (x - mean) * (x - mean)).sum();
                    let var = if population {
                        ss / n as f64
                    } else {
                        ss / (n - 1) as f64
                    };
                    Ok(Value::Float64(if name.starts_with("stddev") {
                        var.sqrt()
                    } else {
                        var
                    }))
                }
            }
        }
        "nextval" | "currval" => {
            if args.len() != 1 {
                return Err(VaziError::invalid(format!("{name}() takes one argument")));
            }
            let seq = format_value(&eval(&args[0], row, group, params)?);
            let value = if name == "nextval" {
                crate::phase_f::sql_nextval(&seq)?
            } else {
                crate::phase_f::sql_currval(&seq)?
            };
            Ok(Value::Int64(value))
        }
        "setval" => {
            if args.len() < 2 || args.len() > 3 {
                return Err(VaziError::invalid("setval(sequence, value[, is_called])"));
            }
            let seq = format_value(&eval(&args[0], row, group, params)?);
            let value = match eval(&args[1], row, group, params)? {
                Value::Int64(v) => v,
                Value::Int32(v) => v as i64,
                other => {
                    return Err(VaziError::new(
                        ErrorCode::TypeMismatch,
                        format!("setval value must be integer, got {other:?}"),
                    ))
                }
            };
            let called = if args.len() == 3 {
                matches!(eval(&args[2], row, group, params)?, Value::Bool(true))
            } else {
                true
            };
            Ok(Value::Int64(crate::phase_f::sql_setval(
                &seq, value, called,
            )?))
        }
        "pg_try_advisory_lock" | "pg_advisory_unlock" | "pg_advisory_lock" => {
            if args.len() != 1 {
                return Err(VaziError::invalid(format!("{name}() takes one argument")));
            }
            let key = match eval(&args[0], row, group, params)? {
                Value::Int64(v) => v,
                Value::Int32(v) => v as i64,
                other => {
                    return Err(VaziError::new(
                        ErrorCode::TypeMismatch,
                        format!("advisory lock key must be integer, got {other:?}"),
                    ))
                }
            };
            match name {
                "pg_try_advisory_lock" => {
                    Ok(Value::Bool(crate::phase_f::sql_try_advisory_lock(key)?))
                }
                "pg_advisory_unlock" => Ok(Value::Bool(crate::phase_f::sql_advisory_unlock(key)?)),
                _ => {
                    crate::phase_f::sql_advisory_lock(key)?;
                    Ok(Value::Null)
                }
            }
        }
        "now" | "current_timestamp" => Ok(Value::Timestamp(now_timestamp())),
        "gen_random_uuid" | "uuid" => Ok(Value::Uuid(gen_uuid())),
        "lower" | "upper" | "length" | "len" | "abs" => {
            if args.len() != 1 {
                return Err(VaziError::invalid(format!("{name}() takes one argument")));
            }
            let v = eval(&args[0], row, group, params)?;
            if v == Value::Null {
                return Ok(Value::Null);
            }
            Ok(match name {
                "lower" => Value::Text(format_value(&v).to_lowercase()),
                "upper" => Value::Text(format_value(&v).to_uppercase()),
                "length" | "len" => match &v {
                    Value::Array(items) => Value::Int64(items.len() as i64),
                    _ => Value::Int64(format_value(&v).chars().count() as i64),
                },
                _ => match v {
                    Value::Int64(x) => Value::Int64(
                        x.checked_abs()
                            .ok_or_else(|| VaziError::invalid("integer overflow"))?,
                    ),
                    Value::Int32(x) => Value::Int64((x as i64).abs()),
                    Value::Float64(x) => Value::Float64(x.abs()),
                    Value::Float32(x) => Value::Float32(x.abs()),
                    Value::Decimal(d) => Value::Decimal(Decimal {
                        scaled: d
                            .scaled
                            .checked_abs()
                            .ok_or_else(|| VaziError::invalid("decimal overflow"))?,
                        scale: d.scale,
                    }),
                    other => {
                        return Err(VaziError::new(
                            ErrorCode::TypeMismatch,
                            format!("abs of {other:?}"),
                        ))
                    }
                },
            })
        }
        "json_extract" | "json_extract_path" | "json_extract_path_text" => {
            if args.len() < 2 {
                return Err(VaziError::invalid(format!(
                    "{name}() needs document and path"
                )));
            }
            let doc = eval(&args[0], row, group, params)?;
            if name == "json_extract" && args.len() == 2 {
                let path = eval(&args[1], row, group, params)?;
                let path_text = match &path {
                    Value::Text(s) => s.clone(),
                    Value::Null => return Ok(Value::Null),
                    other => {
                        return Err(VaziError::new(
                            ErrorCode::TypeMismatch,
                            format!("json path must be text, got {other:?}"),
                        ))
                    }
                };
                let steps = parse_json_path(&path_text)?;
                return json_extract_value(&doc, &steps, false);
            }
            let mut steps = Vec::new();
            for arg in &args[1..] {
                match eval(arg, row, group, params)? {
                    // Postgres path functions take text segments; a
                    // numeric segment indexes into arrays.
                    Value::Text(k) => match k.parse::<i64>() {
                        Ok(i) => steps.push(JsonStep::Index(i)),
                        Err(_) => steps.push(JsonStep::Key(k)),
                    },
                    Value::Int64(i) => steps.push(JsonStep::Index(i)),
                    Value::Null => return Ok(Value::Null),
                    other => {
                        return Err(VaziError::new(
                            ErrorCode::TypeMismatch,
                            format!("json path step must be text/integer, got {other:?}"),
                        ))
                    }
                }
            }
            json_extract_value(&doc, &steps, name == "json_extract_path_text")
        }
        "array_length" | "cardinality" => {
            if args.len() != 1 {
                return Err(VaziError::invalid(format!("{name}() takes one argument")));
            }
            match eval(&args[0], row, group, params)? {
                Value::Array(items) => Ok(Value::Int64(items.len() as i64)),
                Value::Null => Ok(Value::Null),
                other => Err(VaziError::new(
                    ErrorCode::TypeMismatch,
                    format!("{name} of {other:?}"),
                )),
            }
        }
        "convert_unit" => {
            // convert_unit(quantity, 'cm') or convert_unit(value,'m','cm')
            if args.len() == 2 {
                let v = eval(&args[0], row, group, params)?;
                let to = match eval(&args[1], row, group, params)? {
                    Value::Text(s) => s,
                    other => {
                        return Err(VaziError::new(
                            ErrorCode::TypeMismatch,
                            format!("unit must be text, got {other:?}"),
                        ))
                    }
                };
                let (dim, q) = match &v {
                    Value::Length(q) => ("length", q.clone()),
                    Value::Weight(q) => ("weight", q.clone()),
                    Value::Temperature(q) => ("temperature", q.clone()),
                    Value::Duration(q) => ("duration", q.clone()),
                    Value::Null => return Ok(Value::Null),
                    other => {
                        return Err(VaziError::new(
                            ErrorCode::TypeMismatch,
                            format!("convert_unit of {other:?}"),
                        ))
                    }
                };
                let converted = q.convert_to(&to)?;
                return Ok(match dim {
                    "length" => Value::Length(converted),
                    "weight" => Value::Weight(converted),
                    "temperature" => Value::Temperature(converted),
                    _ => Value::Duration(converted),
                });
            }
            Err(VaziError::invalid("convert_unit(quantity, 'unit')"))
        }
        "greatest" | "least" => {
            if args.is_empty() {
                return Err(VaziError::invalid(format!("{name}() needs arguments")));
            }
            let mut best: Option<Value> = None;
            for arg in args {
                let v = eval(arg, row, group, params)?;
                if v == Value::Null {
                    return Ok(Value::Null);
                }
                best = Some(match best {
                    None => v,
                    Some(current) => {
                        let ord = compare_values(&v, &current)?.unwrap_or(Ordering::Equal);
                        if (name == "greatest" && ord == Ordering::Greater)
                            || (name == "least" && ord == Ordering::Less)
                        {
                            v
                        } else {
                            current
                        }
                    }
                });
            }
            Ok(best.unwrap_or(Value::Null))
        }
        "nullif" => {
            if args.len() != 2 {
                return Err(VaziError::invalid("nullif() takes two arguments"));
            }
            let a = eval(&args[0], row, group, params)?;
            let b = eval(&args[1], row, group, params)?;
            if compare_values(&a, &b)? == Some(Ordering::Equal) {
                Ok(Value::Null)
            } else {
                Ok(a)
            }
        }
        "concat" | "concat_ws" => {
            let (sep, values) = if name == "concat_ws" {
                if args.is_empty() {
                    return Err(VaziError::invalid("concat_ws() needs a separator"));
                }
                let sep = eval(&args[0], row, group, params)?;
                if sep == Value::Null {
                    return Ok(Value::Null);
                }
                (format_value(&sep), &args[1..])
            } else {
                (String::new(), args)
            };
            let mut parts = Vec::new();
            for arg in values {
                let v = eval(arg, row, group, params)?;
                if v != Value::Null {
                    parts.push(format_value(&v));
                }
            }
            Ok(Value::Text(parts.join(&sep)))
        }
        "substring" | "substr" => {
            if args.len() < 2 || args.len() > 3 {
                return Err(VaziError::invalid("substring(text, start[, length])"));
            }
            let text = eval(&args[0], row, group, params)?;
            let start = eval(&args[1], row, group, params)?;
            if text == Value::Null || start == Value::Null {
                return Ok(Value::Null);
            }
            let start = match start {
                Value::Int64(n) => n,
                Value::Int32(n) => n as i64,
                other => {
                    return Err(VaziError::new(
                        ErrorCode::TypeMismatch,
                        format!("substring start must be integer, got {other:?}"),
                    ))
                }
            };
            let chars: Vec<char> = format_value(&text).chars().collect();
            let from = if start > 0 { (start - 1) as usize } else { 0 };
            let take = if args.len() == 3 {
                match eval(&args[2], row, group, params)? {
                    Value::Int64(n) if n >= 0 => n as usize,
                    Value::Int32(n) if n >= 0 => n as usize,
                    Value::Null => return Ok(Value::Null),
                    other => {
                        return Err(VaziError::new(
                            ErrorCode::TypeMismatch,
                            format!("substring length must be non-negative integer, got {other:?}"),
                        ))
                    }
                }
            } else {
                chars.len()
            };
            Ok(Value::Text(
                chars.into_iter().skip(from).take(take).collect(),
            ))
        }
        "trim" | "ltrim" | "rtrim" => {
            if args.len() != 1 {
                return Err(VaziError::invalid(format!("{name}() takes one argument")));
            }
            let v = eval(&args[0], row, group, params)?;
            if v == Value::Null {
                return Ok(Value::Null);
            }
            let text = format_value(&v);
            Ok(Value::Text(match name {
                "trim" => text.trim().to_string(),
                "ltrim" => text.trim_start().to_string(),
                _ => text.trim_end().to_string(),
            }))
        }
        "coalesce" => {
            for arg in args {
                let v = eval(arg, row, group, params)?;
                if v != Value::Null {
                    return Ok(v);
                }
            }
            Ok(Value::Null)
        }
        "current_date" => {
            let now = now_timestamp().0;
            Ok(Value::Date(vazi_types::Date(
                now.div_euclid(86_400_000_000) as i32,
            )))
        }
        "current_time" | "localtime" => {
            let now = now_timestamp().0;
            Ok(Value::Time(vazi_types::Time(
                now.rem_euclid(86_400_000_000),
            )))
        }
        "localtimestamp" => Ok(Value::Timestamp(now_timestamp())),
        "current_user" | "session_user" | "user" => {
            Ok(Value::Text(CURRENT_USER.with(|c| {
                c.borrow().clone().unwrap_or_else(|| "vazi".to_string())
            })))
        }
        "generate_series" | "unnest" | "graph_traverse" | "vector_search" | "vector_search_ann"
        | "time_buckets" => Err(VaziError::invalid(format!(
            "{name}() is a set-returning function: use it in FROM, e.g. SELECT * FROM {name}(...)"
        ))),
        "round" | "floor" | "ceil" | "ceiling" | "trunc" | "sign" | "sqrt" | "exp" | "ln"
        | "log" | "log10" | "power" | "pow" => {
            let vals: Vec<Value> = args
                .iter()
                .map(|a| eval(a, row, group, params))
                .collect::<Result<Vec<_>>>()?;
            if vals.contains(&Value::Null) {
                return Ok(Value::Null);
            }
            let num = |v: &Value| -> Result<f64> {
                vazi_txn::as_f64(v).ok_or_else(|| {
                    VaziError::new(
                        ErrorCode::TypeMismatch,
                        format!("{name} of non-numeric {v:?}"),
                    )
                })
            };
            match name {
                "power" | "pow" => {
                    if vals.len() != 2 {
                        return Err(VaziError::invalid("power(base, exponent)"));
                    }
                    power_values(&vals[0], &vals[1])
                }
                "log" if vals.len() == 2 => {
                    let (base, x) = (num(&vals[0])?, num(&vals[1])?);
                    if x <= 0.0 || base <= 0.0 || base == 1.0 {
                        return Err(VaziError::invalid(
                            "log(base, x) needs x > 0 and base > 0, base != 1",
                        ));
                    }
                    Ok(Value::Float64(x.log(base)))
                }
                "round" if vals.len() == 2 => {
                    // Exact decimal rounding when input is decimal/int;
                    // float input rounds in float (documented).
                    let places = match &vals[1] {
                        Value::Int64(n) => *n,
                        Value::Int32(n) => *n as i64,
                        other => {
                            return Err(VaziError::new(
                                ErrorCode::TypeMismatch,
                                format!("round places must be integer, got {other:?}"),
                            ))
                        }
                    };
                    match &vals[0] {
                        Value::Decimal(d) => {
                            if places < 0 {
                                // Round left of the decimal point
                                // (Postgres numeric semantics).
                                let whole = round_decimal(*d, 0);
                                let div = 10i128.pow((-places).min(30) as u32);
                                let mut q = whole.scaled / div;
                                if (whole.scaled % div).abs() * 2 >= div {
                                    q += if whole.scaled < 0 { -1 } else { 1 };
                                }
                                Ok(Value::Decimal(Decimal {
                                    scaled: q * div,
                                    scale: 0,
                                }))
                            } else {
                                let target = places.clamp(0, 30) as u8;
                                Ok(Value::Decimal(round_decimal(*d, target)))
                            }
                        }
                        Value::Int64(n) if places < 0 => {
                            let div = 10i128.pow((-places).min(18) as u32);
                            let v = *n as i128;
                            let mut q = v / div;
                            if (v % div).abs() * 2 >= div {
                                q += if v < 0 { -1 } else { 1 };
                            }
                            Ok(Value::Int64((q * div) as i64))
                        }
                        Value::Int64(_) | Value::Int32(_) | Value::Int16(_) => Ok(vals[0].clone()),
                        other => {
                            let x = num(other)?;
                            let f = 10f64.powi(places as i32);
                            Ok(Value::Float64((x * f).round() / f))
                        }
                    }
                }
                _ => {
                    if vals.len() != 1 {
                        return Err(VaziError::invalid(format!("{name}() takes one argument")));
                    }
                    match (name, &vals[0]) {
                        ("round", Value::Decimal(d)) => Ok(Value::Decimal(round_decimal(*d, 0))),
                        ("floor", Value::Decimal(d)) => Ok(Value::Decimal(Decimal {
                            scaled: d.scaled.div_euclid(10i128.pow(d.scale as u32)),
                            scale: 0,
                        })),
                        ("ceil" | "ceiling", Value::Decimal(d)) => {
                            let div = 10i128.pow(d.scale as u32);
                            Ok(Value::Decimal(Decimal {
                                scaled: d.scaled.div_euclid(div)
                                    + if d.scaled.rem_euclid(div) > 0 { 1 } else { 0 },
                                scale: 0,
                            }))
                        }
                        ("trunc", Value::Decimal(d)) => Ok(Value::Decimal(Decimal {
                            scaled: d.scaled / 10i128.pow(d.scale as u32),
                            scale: 0,
                        })),
                        _ => {
                            let x = num(&vals[0])?;
                            let out = match name {
                                "round" => x.round(),
                                "floor" => x.floor(),
                                "ceil" | "ceiling" => x.ceil(),
                                "trunc" => x.trunc(),
                                "sign" => {
                                    if x > 0.0 {
                                        1.0
                                    } else if x < 0.0 {
                                        -1.0
                                    } else {
                                        0.0
                                    }
                                }
                                "sqrt" => {
                                    if x < 0.0 {
                                        return Err(VaziError::invalid(
                                            "sqrt of a negative number",
                                        ));
                                    }
                                    x.sqrt()
                                }
                                "exp" => x.exp(),
                                "ln" => {
                                    if x <= 0.0 {
                                        return Err(VaziError::invalid("ln of non-positive"));
                                    }
                                    x.ln()
                                }
                                "log" | "log10" => {
                                    if x <= 0.0 {
                                        return Err(VaziError::invalid("log of non-positive"));
                                    }
                                    x.log10()
                                }
                                _ => unreachable!(),
                            };
                            // Integral results of round/floor/ceil/trunc on
                            // integer input stay integer.
                            if matches!(name, "round" | "floor" | "ceil" | "ceiling" | "trunc")
                                && matches!(
                                    vals[0],
                                    Value::Int64(_) | Value::Int32(_) | Value::Int16(_)
                                )
                            {
                                Ok(vals[0].clone())
                            } else {
                                Ok(Value::Float64(out))
                            }
                        }
                    }
                }
            }
        }
        "replace" | "left" | "right" | "split_part" | "repeat" | "reverse" | "initcap"
        | "position" | "trim_both" | "trim_leading" | "trim_trailing" | "lpad" | "rpad"
        | "starts_with" => {
            let vals: Vec<Value> = args
                .iter()
                .map(|a| eval(a, row, group, params))
                .collect::<Result<Vec<_>>>()?;
            if vals.contains(&Value::Null) {
                return Ok(Value::Null);
            }
            let text = |v: &Value| format_value(v);
            let int = |v: &Value| -> Result<i64> {
                match v {
                    Value::Int64(n) => Ok(*n),
                    Value::Int32(n) => Ok(*n as i64),
                    Value::Int16(n) => Ok(*n as i64),
                    other => Err(VaziError::new(
                        ErrorCode::TypeMismatch,
                        format!("{name} count must be integer, got {other:?}"),
                    )),
                }
            };
            let arity = |n: usize| -> Result<()> {
                if vals.len() == n {
                    Ok(())
                } else {
                    Err(VaziError::invalid(format!(
                        "{name}() takes {n} argument(s)"
                    )))
                }
            };
            match name {
                "replace" => {
                    arity(3)?;
                    Ok(Value::Text(
                        text(&vals[0]).replace(&text(&vals[1]), &text(&vals[2])),
                    ))
                }
                "left" | "right" => {
                    arity(2)?;
                    let chars: Vec<char> = text(&vals[0]).chars().collect();
                    let n = int(&vals[1])?;
                    // Postgres: negative n drops |n| chars from the
                    // opposite end.
                    let out: String = if name == "left" {
                        if n >= 0 {
                            chars.iter().take(n as usize).collect()
                        } else {
                            let keep = chars.len().saturating_sub((-n) as usize);
                            chars.iter().take(keep).collect()
                        }
                    } else if n >= 0 {
                        let skip = chars.len().saturating_sub(n as usize);
                        chars.iter().skip(skip).collect()
                    } else {
                        let skip = ((-n) as usize).min(chars.len());
                        chars.iter().skip(skip).collect()
                    };
                    Ok(Value::Text(out))
                }
                "split_part" => {
                    arity(3)?;
                    let (s, delim, n) = (text(&vals[0]), text(&vals[1]), int(&vals[2])?);
                    if n == 0 {
                        return Err(VaziError::invalid("split_part field must not be zero"));
                    }
                    if delim.is_empty() {
                        return Ok(Value::Text(if n == 1 || n == -1 {
                            s
                        } else {
                            String::new()
                        }));
                    }
                    let parts: Vec<&str> = s.split(&delim).collect();
                    let idx = if n > 0 {
                        (n - 1) as usize
                    } else {
                        match parts.len().checked_sub((-n) as usize) {
                            Some(i) => i,
                            None => return Ok(Value::Text(String::new())),
                        }
                    };
                    Ok(Value::Text(
                        parts.get(idx).map(|p| p.to_string()).unwrap_or_default(),
                    ))
                }
                "repeat" => {
                    arity(2)?;
                    let n = int(&vals[1])?;
                    if n < 0 {
                        return Ok(Value::Text(String::new()));
                    }
                    let s = text(&vals[0]);
                    if s.len().saturating_mul(n as usize) > 10_000_000 {
                        return Err(VaziError::invalid("repeat result too large"));
                    }
                    Ok(Value::Text(s.repeat(n as usize)))
                }
                "reverse" => {
                    arity(1)?;
                    Ok(Value::Text(text(&vals[0]).chars().rev().collect()))
                }
                "initcap" => {
                    arity(1)?;
                    let mut out = String::new();
                    let mut word_start = true;
                    for c in text(&vals[0]).chars() {
                        if c.is_alphanumeric() {
                            if word_start {
                                out.extend(c.to_uppercase());
                            } else {
                                out.extend(c.to_lowercase());
                            }
                            word_start = false;
                        } else {
                            out.push(c);
                            word_start = true;
                        }
                    }
                    Ok(Value::Text(out))
                }
                "position" => {
                    arity(2)?;
                    // position(haystack, needle) internal order.
                    let (hay, needle) = (text(&vals[0]), text(&vals[1]));
                    if needle.is_empty() {
                        return Ok(Value::Int64(1));
                    }
                    match hay.find(&needle) {
                        Some(byte_idx) => {
                            Ok(Value::Int64(hay[..byte_idx].chars().count() as i64 + 1))
                        }
                        None => Ok(Value::Int64(0)),
                    }
                }
                "starts_with" => {
                    arity(2)?;
                    Ok(Value::Bool(text(&vals[0]).starts_with(&text(&vals[1]))))
                }
                "lpad" | "rpad" => {
                    if vals.len() < 2 || vals.len() > 3 {
                        return Err(VaziError::invalid(format!("{name}(text, length[, fill])")));
                    }
                    let s = text(&vals[0]);
                    let len = int(&vals[1])?;
                    if len <= 0 {
                        return Ok(Value::Text(String::new()));
                    }
                    if len > 10_000_000 {
                        return Err(VaziError::invalid(format!(
                            "{name} result too large (over 10000000 characters)"
                        )));
                    }
                    let len = len as usize;
                    let chars: Vec<char> = s.chars().collect();
                    if chars.len() >= len {
                        return Ok(Value::Text(chars.iter().take(len).collect()));
                    }
                    let fill = if vals.len() == 3 {
                        text(&vals[2])
                    } else {
                        " ".to_string()
                    };
                    if fill.is_empty() {
                        return Ok(Value::Text(s));
                    }
                    let need = len - chars.len();
                    let fill_chars: Vec<char> = fill.chars().collect();
                    let pad: String = (0..need)
                        .map(|i| fill_chars[i % fill_chars.len()])
                        .collect();
                    Ok(Value::Text(if name == "lpad" {
                        format!("{pad}{s}")
                    } else {
                        format!("{s}{pad}")
                    }))
                }
                _ => {
                    // trim_both / trim_leading / trim_trailing(text[, chars])
                    if vals.is_empty() || vals.len() > 2 {
                        return Err(VaziError::invalid("trim(text[, chars])"));
                    }
                    let s = text(&vals[0]);
                    let set: Vec<char> = if vals.len() == 2 {
                        text(&vals[1]).chars().collect()
                    } else {
                        vec![' ']
                    };
                    let pred = |c: char| set.contains(&c);
                    Ok(Value::Text(match name {
                        "trim_both" => s.trim_matches(pred).to_string(),
                        "trim_leading" => s.trim_start_matches(pred).to_string(),
                        _ => s.trim_end_matches(pred).to_string(),
                    }))
                }
            }
        }
        "date_trunc" | "extract" | "date_part" | "age" => {
            let vals: Vec<Value> = args
                .iter()
                .map(|a| eval(a, row, group, params))
                .collect::<Result<Vec<_>>>()?;
            if vals.contains(&Value::Null) {
                return Ok(Value::Null);
            }
            match name {
                "age" => {
                    if vals.is_empty() || vals.len() > 2 {
                        return Err(VaziError::invalid("age(end[, start])"));
                    }
                    let (end, start) = if vals.len() == 2 {
                        (vals[0].clone(), vals[1].clone())
                    } else {
                        (Value::Timestamp(now_timestamp()), vals[0].clone())
                    };
                    age_interval(&end, &start)
                }
                _ => {
                    if vals.len() != 2 {
                        return Err(VaziError::invalid(format!("{name}(field, timestamp)")));
                    }
                    let field = format_value(&vals[0]).to_ascii_lowercase();
                    if name == "date_trunc" {
                        date_trunc(&field, &vals[1])
                    } else {
                        extract_field(&field, &vals[1])
                    }
                }
            }
        }
        "encode" | "decode" => {
            if args.len() != 2 {
                return Err(VaziError::invalid(format!("{name}(data, 'base64'|'hex')")));
            }
            let data = eval(&args[0], row, group, params)?;
            let fmt = eval(&args[1], row, group, params)?;
            if data == Value::Null || fmt == Value::Null {
                return Ok(Value::Null);
            }
            let fmt = format_value(&fmt).to_ascii_lowercase();
            match name {
                "encode" => {
                    let bytes = match &data {
                        Value::Binary(b) => b.clone(),
                        Value::Text(s) => s.as_bytes().to_vec(),
                        other => {
                            return Err(VaziError::new(
                                ErrorCode::TypeMismatch,
                                format!("encode needs binary data, got {other:?}"),
                            ))
                        }
                    };
                    Ok(Value::Text(match fmt.as_str() {
                        "base64" => base64_encode(&bytes),
                        "hex" => bytes.iter().map(|b| format!("{b:02x}")).collect(),
                        other => {
                            return Err(VaziError::invalid(format!(
                                "unsupported encode format {other} (base64, hex)"
                            )))
                        }
                    }))
                }
                _ => {
                    let text = format_value(&data);
                    let bytes = match fmt.as_str() {
                        "base64" => base64_decode(&text)?,
                        "hex" => {
                            let t = text.trim();
                            if !t.len().is_multiple_of(2) {
                                return Err(VaziError::invalid("hex input has odd length"));
                            }
                            let mut out = Vec::with_capacity(t.len() / 2);
                            let bytes = t.as_bytes();
                            for i in (0..bytes.len()).step_by(2) {
                                let pair = std::str::from_utf8(&bytes[i..i + 2])
                                    .map_err(|_| VaziError::invalid("invalid hex input"))?;
                                out.push(
                                    u8::from_str_radix(pair, 16)
                                        .map_err(|_| VaziError::invalid("invalid hex input"))?,
                                );
                            }
                            out
                        }
                        other => {
                            return Err(VaziError::invalid(format!(
                                "unsupported decode format {other} (base64, hex)"
                            )))
                        }
                    };
                    Ok(Value::Binary(bytes))
                }
            }
        }
        "array_append" | "array_prepend" | "array_cat" | "array_to_string" | "string_to_array" => {
            let vals: Vec<Value> = args
                .iter()
                .map(|a| eval(a, row, group, params))
                .collect::<Result<Vec<_>>>()?;
            match name {
                "array_append" | "array_prepend" => {
                    if vals.len() != 2 {
                        return Err(VaziError::invalid(format!("{name}(array, element)")));
                    }
                    let (arr, elem) = if name == "array_append" {
                        (&vals[0], &vals[1])
                    } else {
                        (&vals[1], &vals[0])
                    };
                    match arr {
                        Value::Null => Ok(Value::Array(vec![elem.clone()])),
                        Value::Array(items) => {
                            let mut out = items.clone();
                            if name == "array_append" {
                                out.push(elem.clone());
                            } else {
                                out.insert(0, elem.clone());
                            }
                            Ok(Value::Array(out))
                        }
                        other => Err(VaziError::new(
                            ErrorCode::TypeMismatch,
                            format!("{name} needs an array, got {other:?}"),
                        )),
                    }
                }
                "array_cat" => {
                    if vals.len() != 2 {
                        return Err(VaziError::invalid("array_cat(array, array)"));
                    }
                    match (&vals[0], &vals[1]) {
                        (Value::Null, Value::Null) => Ok(Value::Null),
                        (Value::Null, b) => Ok(b.clone()),
                        (a, Value::Null) => Ok(a.clone()),
                        (Value::Array(a), Value::Array(b)) => {
                            let mut out = a.clone();
                            out.extend(b.clone());
                            Ok(Value::Array(out))
                        }
                        (a, b) => Err(VaziError::new(
                            ErrorCode::TypeMismatch,
                            format!("array_cat needs arrays, got {a:?} and {b:?}"),
                        )),
                    }
                }
                "array_to_string" => {
                    if vals.len() < 2 || vals.len() > 3 {
                        return Err(VaziError::invalid(
                            "array_to_string(array, delimiter[, null_string])",
                        ));
                    }
                    match (&vals[0], &vals[1]) {
                        (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                        (Value::Array(items), delim) => {
                            let null_str = if vals.len() == 3 && vals[2] != Value::Null {
                                Some(format_value(&vals[2]))
                            } else {
                                None
                            };
                            let parts: Vec<String> = items
                                .iter()
                                .filter_map(|v| match v {
                                    Value::Null => null_str.clone(),
                                    other => Some(format_value(other)),
                                })
                                .collect();
                            Ok(Value::Text(parts.join(&format_value(delim))))
                        }
                        (other, _) => Err(VaziError::new(
                            ErrorCode::TypeMismatch,
                            format!("array_to_string needs an array, got {other:?}"),
                        )),
                    }
                }
                _ => {
                    // string_to_array(text, delimiter[, null_string])
                    if vals.len() < 2 || vals.len() > 3 {
                        return Err(VaziError::invalid(
                            "string_to_array(text, delimiter[, null_string])",
                        ));
                    }
                    match (&vals[0], &vals[1]) {
                        (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                        (text, delim) => {
                            let (text, delim) = (format_value(text), format_value(delim));
                            let null_str = if vals.len() == 3 && vals[2] != Value::Null {
                                Some(format_value(&vals[2]))
                            } else {
                                None
                            };
                            let parts: Vec<Value> = if delim.is_empty() {
                                text.chars().map(|c| Value::Text(c.to_string())).collect()
                            } else {
                                text.split(&delim)
                                    .map(|p| {
                                        if Some(p) == null_str.as_deref() {
                                            Value::Null
                                        } else {
                                            Value::Text(p.to_string())
                                        }
                                    })
                                    .collect()
                            };
                            Ok(Value::Array(parts))
                        }
                    }
                }
            }
        }
        other => {
            // User-defined SQL functions (CREATE FUNCTION).
            if let Some(result) = crate::advanced::eval_udf(other, args, row, group, params) {
                return result;
            }
            Err(VaziError::invalid(format!(
                "unknown function {other}() with {} argument(s)",
                args.len()
            )))
        }
    }
}

/// Sort comparison for one ORDER BY key: NULLs last for ASC, first for
/// DESC (Postgres default), overridable with NULLS FIRST/LAST.
pub fn compare_for_sort(
    a: &Value,
    b: &Value,
    asc: bool,
    nulls_first: Option<bool>,
) -> Result<Ordering> {
    let nf = nulls_first.unwrap_or(!asc);
    match (a == &Value::Null, b == &Value::Null) {
        (true, true) => Ok(Ordering::Equal),
        (true, false) => Ok(if nf {
            Ordering::Less
        } else {
            Ordering::Greater
        }),
        (false, true) => Ok(if nf {
            Ordering::Greater
        } else {
            Ordering::Less
        }),
        (false, false) => {
            let ord = compare_values(a, b)?.unwrap_or(Ordering::Equal);
            Ok(if asc { ord } else { ord.reverse() })
        }
    }
}

fn round_decimal(d: Decimal, target_scale: u8) -> Decimal {
    if d.scale <= target_scale {
        return Decimal {
            scaled: d.scaled * 10i128.pow((target_scale - d.scale) as u32),
            scale: target_scale,
        };
    }
    let div = 10i128.pow((d.scale - target_scale) as u32);
    let mut q = d.scaled / div;
    let r = (d.scaled % div).abs();
    if r * 2 >= div {
        q += if d.scaled < 0 { -1 } else { 1 };
    }
    Decimal {
        scaled: q,
        scale: target_scale,
    }
}

fn date_parts(v: &Value) -> Result<(i32, u32, u32, i64)> {
    // (year, month, day, micros within day)
    match v {
        Value::Date(d) => {
            let (y, m, day) = d.to_ymd();
            Ok((y, m, day, 0))
        }
        Value::Timestamp(t) => {
            let days = t.0.div_euclid(86_400_000_000);
            let rem = t.0.rem_euclid(86_400_000_000);
            let (y, m, day) = vazi_types::Date(days as i32).to_ymd();
            Ok((y, m, day, rem))
        }
        Value::Timestamptz(t) => {
            let local = t.micros_utc + t.offset_minutes as i64 * 60_000_000;
            let days = local.div_euclid(86_400_000_000);
            let rem = local.rem_euclid(86_400_000_000);
            let (y, m, day) = vazi_types::Date(days as i32).to_ymd();
            Ok((y, m, day, rem))
        }
        Value::Time(t) => Ok((1970, 1, 1, t.0)),
        other => Err(VaziError::new(
            ErrorCode::TypeMismatch,
            format!("expected date/timestamp, got {other:?}"),
        )),
    }
}

fn date_trunc(field: &str, v: &Value) -> Result<Value> {
    let (y, m, day, micros) = date_parts(v)?;
    let (mut y, mut m, mut day, mut micros) = (y, m, day, micros);
    match field {
        "microseconds" => {}
        "milliseconds" => micros = micros / 1_000 * 1_000,
        "second" | "seconds" => micros = micros / 1_000_000 * 1_000_000,
        "minute" | "minutes" => micros = micros / 60_000_000 * 60_000_000,
        "hour" | "hours" => micros = micros / 3_600_000_000 * 3_600_000_000,
        "day" | "days" => micros = 0,
        "week" | "weeks" => {
            // Monday of the containing week.
            micros = 0;
            let d = vazi_types::Date::from_ymd(y, m, day)?;
            // 1970-01-01 was Thursday; dow Mon=0..Sun=6.
            let dow = (d.0 + 3).rem_euclid(7);
            let monday = vazi_types::Date(d.0 - dow);
            let (yy, mm, dd) = monday.to_ymd();
            y = yy;
            m = mm;
            day = dd;
        }
        "month" | "months" => {
            day = 1;
            micros = 0;
        }
        "quarter" => {
            m = ((m - 1) / 3) * 3 + 1;
            day = 1;
            micros = 0;
        }
        "year" | "years" => {
            m = 1;
            day = 1;
            micros = 0;
        }
        other => {
            return Err(VaziError::invalid(format!(
                "unsupported date_trunc unit {other} (microseconds..year)"
            )))
        }
    }
    let date = vazi_types::Date::from_ymd(y, m, day)?;
    match v {
        Value::Date(_) => Ok(Value::Date(date)),
        _ => Ok(Value::Timestamp(Timestamp(
            date.0 as i64 * 86_400_000_000 + micros,
        ))),
    }
}

fn extract_field(field: &str, v: &Value) -> Result<Value> {
    let (y, m, day, micros) = date_parts(v)?;
    let secs = micros / 1_000_000;
    let out: f64 = match field {
        "year" => y as f64,
        "month" => m as f64,
        "day" => day as f64,
        "quarter" => ((m - 1) / 3 + 1) as f64,
        "hour" => (secs / 3600) as f64,
        "minute" => ((secs % 3600) / 60) as f64,
        "second" => (micros % 60_000_000) as f64 / 1_000_000.0,
        "milliseconds" => (micros % 60_000_000) as f64 / 1_000.0,
        "microseconds" => (micros % 60_000_000) as f64,
        "dow" => {
            let d = vazi_types::Date::from_ymd(y, m, day)?;
            // Sunday=0 .. Saturday=6; epoch day 0 was Thursday.
            (d.0 + 4).rem_euclid(7) as f64
        }
        "isodow" => {
            let d = vazi_types::Date::from_ymd(y, m, day)?;
            ((d.0 + 3).rem_euclid(7) + 1) as f64
        }
        "doy" => {
            let d = vazi_types::Date::from_ymd(y, m, day)?;
            let jan1 = vazi_types::Date::from_ymd(y, 1, 1)?;
            (d.0 - jan1.0 + 1) as f64
        }
        "week" => {
            // ISO week number.
            let d = vazi_types::Date::from_ymd(y, m, day)?;
            let dow = (d.0 + 3).rem_euclid(7); // Mon=0
            let thursday = vazi_types::Date(d.0 - dow + 3);
            let (iso_year, _, _) = thursday.to_ymd();
            let jan1 = vazi_types::Date::from_ymd(iso_year, 1, 1)?;
            let jan1_dow = (jan1.0 + 3).rem_euclid(7);
            let first_thursday = jan1.0 - jan1_dow + 3;
            let first_thursday = if first_thursday < jan1.0 {
                first_thursday + 7
            } else {
                first_thursday
            };
            ((thursday.0 - first_thursday) / 7 + 1) as f64
        }
        "epoch" => match v {
            Value::Timestamp(t) => t.0 as f64 / 1_000_000.0,
            Value::Timestamptz(t) => t.micros_utc as f64 / 1_000_000.0,
            Value::Date(d) => d.0 as f64 * 86_400.0,
            _ => {
                return Err(VaziError::invalid(
                    "extract(epoch) needs a timestamp or date",
                ))
            }
        },
        other => {
            return Err(VaziError::invalid(format!(
                "unsupported extract field {other}"
            )))
        }
    };
    if out.fract() == 0.0 && out.abs() < 9.0e15 {
        Ok(Value::Int64(out as i64))
    } else {
        Ok(Value::Float64(out))
    }
}

/// age(end, start): symbolic years/months/days interval, Postgres-style
/// borrowing (months borrow 30-day... actually the length of the start
/// month; we use the start month's length).
fn age_interval(end: &Value, start: &Value) -> Result<Value> {
    let (ey, em, ed, emicros) = date_parts(end)?;
    let (sy, sm, sd, smicros) = date_parts(start)?;
    let mut years = ey - sy;
    let mut months = em as i32 - sm as i32;
    let mut days = ed as i32 - sd as i32;
    let mut micros = emicros - smicros;
    if micros < 0 {
        micros += 86_400_000_000;
        days -= 1;
    }
    if days < 0 {
        // Borrow the length of the month preceding the end month.
        let (py, pm) = if em == 1 { (ey - 1, 12) } else { (ey, em - 1) };
        let month_len = {
            let first = vazi_types::Date::from_ymd(py, pm, 1)?;
            let (ny, nm) = if pm == 12 { (py + 1, 1) } else { (py, pm + 1) };
            let next = vazi_types::Date::from_ymd(ny, nm, 1)?;
            next.0 - first.0
        };
        days += month_len;
        months -= 1;
    }
    if months < 0 {
        months += 12;
        years -= 1;
    }
    Ok(Value::Interval(Interval {
        months: years * 12 + months,
        micros: days as i64 * 86_400_000_000 + micros,
    }))
}

const B64: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn base64_encode(bytes: &[u8]) -> String {
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = ((b[0] as u32) << 16) | ((b[1] as u32) << 8) | b[2] as u32;
        out.push(B64[(n >> 18) as usize & 63] as char);
        out.push(B64[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            B64[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            B64[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

fn base64_decode(text: &str) -> Result<Vec<u8>> {
    let clean: Vec<u8> = text.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    if !clean.len().is_multiple_of(4) {
        return Err(VaziError::invalid("invalid base64 input length"));
    }
    let val = |b: u8| -> Result<u32> {
        match b {
            b'A'..=b'Z' => Ok((b - b'A') as u32),
            b'a'..=b'z' => Ok((b - b'a' + 26) as u32),
            b'0'..=b'9' => Ok((b - b'0' + 52) as u32),
            b'+' => Ok(62),
            b'/' => Ok(63),
            _ => Err(VaziError::invalid("invalid base64 character")),
        }
    };
    let mut out = Vec::new();
    for (i, chunk) in clean.chunks(4).enumerate() {
        let last = (i + 1) * 4 == clean.len();
        let pad = chunk.iter().filter(|b| **b == b'=').count();
        if pad > 0 && (!last || pad > 2) {
            return Err(VaziError::invalid("invalid base64 padding"));
        }
        let mut n: u32 = 0;
        for (j, b) in chunk.iter().enumerate() {
            n |= if *b == b'=' { 0 } else { val(*b)? } << (18 - 6 * j);
        }
        out.push((n >> 16) as u8);
        if pad < 2 {
            out.push((n >> 8) as u8);
        }
        if pad < 1 {
            out.push(n as u8);
        }
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Planner
// ---------------------------------------------------------------------------

/// Materialised CTE/view/no-FROM source rows.
#[derive(Debug, Clone)]
pub struct Materialized {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
    pub label: String,
}

pub type Sources = HashMap<String, Materialized>;

pub fn synthetic_table(name: &str, columns: &[String]) -> TableDef {
    TableDef {
        id: 0,
        name: name.to_string(),
        columns: columns
            .iter()
            .enumerate()
            .map(|(i, c)| ColumnDef {
                field_id: vazi_core::FieldId(700_000 + i as u64),
                canonical_id: vazi_core::CanonicalPropertyId(0),
                name: c.clone(),
                ty: vazi_catalog::SqlType::Text,
                nullable: true,
                primary_key: false,
                unique: false,
                default: None,
                default_expr: None,
                dropped: false,
                generated_expr: None,
                identity: false,
                identity_always: false,
            })
            .collect(),
        foreign_keys: Vec::new(),
        checks: Vec::new(),
    }
}

pub struct TablePlan {
    pub table: TableDef,
    pub alias: String,
    pub index: Option<(CatIndex, IndexBounds, String)>,
    pub pushed: Vec<Expr>,
    pub needed: Vec<ColumnDef>,
    pub pruned: Vec<String>,
    pub source: Option<Materialized>,
    /// Cost-based estimate from ANALYZE statistics, when present.
    /// `index` is already dropped when the estimate prefers seq scan.
    pub estimate: Option<crate::optimizer::ScanEstimate>,
    /// Pre-shared (qualifier, column) labels parallel to `needed`,
    /// so `materialize` does not allocate strings per row.
    pub col_labels: Vec<(Arc<str>, Arc<str>)>,
}

/// Shared labels for `materialize`, parallel to `needed`.
pub fn col_labels(alias: &str, needed: &[ColumnDef]) -> Vec<(Arc<str>, Arc<str>)> {
    let qualifier: Arc<str> = Arc::from(alias);
    needed
        .iter()
        .map(|col| (qualifier.clone(), Arc::from(col.name.as_str())))
        .collect()
}

impl TablePlan {
    /// Plan over all active columns with no index/pushdown (write
    /// paths, CHECK/RETURNING evaluation).
    pub fn simple(table: TableDef, alias: String) -> TablePlan {
        let needed: Vec<ColumnDef> = table.active_columns().into_iter().cloned().collect();
        let labels = col_labels(&alias, &needed);
        TablePlan {
            table,
            alias,
            index: None,
            pushed: Vec::new(),
            needed,
            pruned: Vec::new(),
            source: None,
            estimate: None,
            col_labels: labels,
        }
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

/// Resolve a column reference to (alias, column) among the FROM tables.
fn resolve_ref(
    qualifier: Option<&str>,
    name: &str,
    tables: &[(String, TableDef)],
) -> Option<(String, ColumnDef)> {
    let mut found = None;
    for (alias, table) in tables {
        if let Some(q) = qualifier {
            if !alias.eq_ignore_ascii_case(q) {
                continue;
            }
        }
        if let Some(col) = table.column(name) {
            if found.is_some() {
                return None; // ambiguous
            }
            found = Some((alias.clone(), col.clone()));
        }
    }
    found
}

fn const_value(expr: &Expr, params: &[Value]) -> Option<Value> {
    match expr {
        Expr::Literal(v) => Some(v.clone()),
        Expr::Param(i) => params.get(*i).cloned(),
        Expr::Unary {
            op: UnaryOp::Neg,
            expr,
        } => match const_value(expr, params)? {
            Value::Int64(x) => Some(Value::Int64(-x)),
            Value::Decimal(d) => Some(Value::Decimal(Decimal {
                scaled: -d.scaled,
                scale: d.scale,
            })),
            _ => None,
        },
        _ => None,
    }
}

/// generate_series / unnest in FROM. Arguments are evaluated once with
/// no row context (no LATERAL): column references error clearly.
fn materialize_from_function(
    catalog: &Catalog,
    r: &crate::parser::TableRef,
    func_args: &[Expr],
    params: &[Value],
) -> Result<Materialized> {
    // graph_traverse/vector_search need db/txn access and are
    // materialised by execute_select_core into sources before
    // planning; reaching here means EXPLAIN (or another plan-only
    // path), where the correct output columns with zero rows is the
    // honest plan-time answer.
    if matches!(
        r.name.as_str(),
        "graph_traverse" | "vector_search" | "vector_search_ann"
    ) {
        if let Some(columns) = crate::advanced::srf_columns(catalog, r) {
            let columns = if r.column_aliases.is_empty() {
                columns
            } else {
                if r.column_aliases.len() != columns.len() {
                    return Err(VaziError::invalid(format!(
                        "{}() returns {} column(s) but {} aliases were given",
                        r.name,
                        columns.len(),
                        r.column_aliases.len()
                    )));
                }
                r.column_aliases.clone()
            };
            return Ok(Materialized {
                columns,
                rows: Vec::new(),
                label: if r.name == "graph_traverse" {
                    "Graph Traverse".into()
                } else if r.name == "vector_search_ann" {
                    "Vector ANN Search".into()
                } else {
                    "Vector Exact Search".into()
                },
            });
        }
        return Err(VaziError::invalid(format!(
            "{}() needs a literal table name as its first argument",
            r.name
        )));
    }
    let mut vals = Vec::with_capacity(func_args.len());
    for arg in func_args {
        let mut refs_out = Vec::new();
        arg.column_refs(&mut refs_out);
        if !refs_out.is_empty() {
            return Err(VaziError::invalid(format!(
                "{}() in FROM cannot reference columns (LATERAL is not supported)",
                r.name
            )));
        }
        vals.push(eval(arg, None, None, params)?);
    }
    let (default_cols, rows): (Vec<String>, Vec<Vec<Value>>) = match r.name.as_str() {
        "generate_series" | "time_buckets" => {
            if vals.len() < 2 || vals.len() > 3 {
                return Err(VaziError::invalid("generate_series(start, stop[, step])"));
            }
            if vals.contains(&Value::Null) {
                return Ok(Materialized {
                    columns: vec!["generate_series".into()],
                    rows: Vec::new(),
                    label: "Function".into(),
                });
            }
            let int = |v: &Value| match v {
                Value::Int64(n) => Some(*n),
                Value::Int32(n) => Some(*n as i64),
                Value::Int16(n) => Some(*n as i64),
                _ => None,
            };
            let rows: Vec<Vec<Value>> = if let (Some(start), Some(stop)) =
                (int(&vals[0]), int(&vals[1]))
            {
                let step = if vals.len() == 3 {
                    int(&vals[2]).ok_or_else(|| {
                        VaziError::invalid("generate_series step must be an integer")
                    })?
                } else {
                    // Postgres default step is +1 (empty when start > stop).
                    1
                };
                if step == 0 {
                    return Err(VaziError::invalid("generate_series step must not be zero"));
                }
                let mut out = Vec::new();
                let mut cur = start;
                loop {
                    if (step > 0 && cur > stop) || (step < 0 && cur < stop) {
                        break;
                    }
                    out.push(vec![Value::Int64(cur)]);
                    if out.len() > 1_000_000 {
                        return Err(VaziError::invalid(
                            "generate_series result too large (over 1,000,000 rows)",
                        ));
                    }
                    match cur.checked_add(step) {
                        Some(next) => cur = next,
                        None => break,
                    }
                }
                out
            } else {
                // Timestamp/date series with an interval step.
                let to_micros = |v: &Value| -> Result<(i64, bool)> {
                    match v {
                        Value::Timestamp(t) => Ok((t.0, false)),
                        Value::Date(d) => Ok((d.0 as i64 * 86_400_000_000, true)),
                        other => Err(VaziError::new(
                            ErrorCode::TypeMismatch,
                            format!("generate_series needs integers or timestamps, got {other:?}"),
                        )),
                    }
                };
                let (start, start_is_date) = to_micros(&vals[0])?;
                let (stop, _) = to_micros(&vals[1])?;
                if vals.len() != 3 {
                    return Err(VaziError::invalid(
                        "generate_series over timestamps needs an interval step",
                    ));
                }
                let step = match &vals[2] {
                    Value::Interval(iv) => interval_micros(iv)?,
                    other => {
                        return Err(VaziError::new(
                            ErrorCode::TypeMismatch,
                            format!("generate_series step must be an interval, got {other:?}"),
                        ))
                    }
                };
                if step == 0 {
                    return Err(VaziError::invalid("generate_series step must not be zero"));
                }
                let mut out = Vec::new();
                let mut cur = start;
                loop {
                    if (step > 0 && cur > stop) || (step < 0 && cur < stop) {
                        break;
                    }
                    out.push(vec![if start_is_date {
                        Value::Date(vazi_types::Date(cur.div_euclid(86_400_000_000) as i32))
                    } else {
                        Value::Timestamp(Timestamp(cur))
                    }]);
                    if out.len() > 1_000_000 {
                        return Err(VaziError::invalid(
                            "generate_series result too large (over 1,000,000 rows)",
                        ));
                    }
                    match cur.checked_add(step) {
                        Some(next) => cur = next,
                        None => break,
                    }
                }
                out
            };
            (vec!["generate_series".to_string()], rows)
        }
        "unnest" => {
            if vals.is_empty() {
                return Err(VaziError::invalid("unnest(array[, array...])"));
            }
            let mut arrays: Vec<Vec<Value>> = Vec::new();
            for v in &vals {
                match v {
                    Value::Array(items) => arrays.push(items.clone()),
                    Value::Null => arrays.push(Vec::new()),
                    other => {
                        return Err(VaziError::new(
                            ErrorCode::TypeMismatch,
                            format!("unnest needs arrays, got {other:?}"),
                        ))
                    }
                }
            }
            let len = arrays.iter().map(|a| a.len()).max().unwrap_or(0);
            let rows: Vec<Vec<Value>> = (0..len)
                .map(|i| {
                    arrays
                        .iter()
                        .map(|a| a.get(i).cloned().unwrap_or(Value::Null))
                        .collect()
                })
                .collect();
            let cols = (0..arrays.len())
                .map(|i| {
                    if i == 0 {
                        "unnest".to_string()
                    } else {
                        format!("unnest_{}", i + 1)
                    }
                })
                .collect();
            (cols, rows)
        }
        other => {
            return Err(VaziError::invalid(format!(
                "function {other}() cannot be used in FROM (supported: generate_series, unnest, graph_traverse, vector_search, vector_search_ann, time_buckets)"
            )))
        }
    };
    let columns = if r.column_aliases.is_empty() {
        default_cols
    } else {
        if r.column_aliases.len() != default_cols.len() {
            return Err(VaziError::invalid(format!(
                "{}() returns {} column(s) but {} aliases were given",
                r.name,
                default_cols.len(),
                r.column_aliases.len()
            )));
        }
        r.column_aliases.clone()
    };
    Ok(Materialized {
        columns,
        rows,
        label: "Function".into(),
    })
}

pub fn build_plans(
    catalog: &Catalog,
    select: &SelectStmt,
    params: &[Value],
) -> Result<Vec<TablePlan>> {
    build_plans_with_sources(catalog, select, params, &Sources::new())
}

pub fn build_plans_with_sources(
    catalog: &Catalog,
    select: &SelectStmt,
    params: &[Value],
    sources: &Sources,
) -> Result<Vec<TablePlan>> {
    let mut refs = vec![select.from.clone()];
    for j in &select.joins {
        refs.push(j.table.clone());
    }
    let mut tables: Vec<(String, TableDef)> = Vec::new();
    let mut plan_sources: Vec<Option<Materialized>> = Vec::new();
    for r in &refs {
        if r.name.is_empty() {
            tables.push((r.alias.clone(), synthetic_table("", &[])));
            plan_sources.push(Some(Materialized {
                columns: Vec::new(),
                rows: vec![Vec::new()],
                label: "Result".into(),
            }));
            continue;
        }
        if let Some(source) = sources
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(&r.name))
            .map(|(_, v)| v.clone())
        {
            tables.push((r.alias.clone(), synthetic_table(&r.name, &source.columns)));
            plan_sources.push(Some(source));
            continue;
        }
        if let Some(func_args) = &r.func_args {
            let source = materialize_from_function(catalog, r, func_args, params)?;
            tables.push((r.alias.clone(), synthetic_table(&r.name, &source.columns)));
            plan_sources.push(Some(source));
            continue;
        }
        let table = catalog.table(&r.name).ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedTable,
                format!("table {} does not exist", r.name),
            )
        })?;
        tables.push((r.alias.clone(), table.clone()));
        plan_sources.push(None);
    }

    // Needed columns (projection pruning): star needs everything.
    let star_all = select
        .projections
        .iter()
        .any(|p| matches!(p, Projection::Star(None)));
    let star_aliases: Vec<String> = select
        .projections
        .iter()
        .filter_map(|p| match p {
            Projection::Star(Some(a)) => Some(a.clone()),
            _ => None,
        })
        .collect();
    let mut all_exprs: Vec<&Expr> = Vec::new();
    for p in &select.projections {
        if let Projection::Expr(e, _) = p {
            all_exprs.push(e);
        }
    }
    if let Some(w) = &select.where_ {
        all_exprs.push(w);
    }
    for j in &select.joins {
        all_exprs.push(&j.on);
    }
    for g in &select.group_by {
        all_exprs.push(g);
    }
    if let Some(h) = &select.having {
        all_exprs.push(h);
    }
    for (e, _, _) in &select.order_by {
        all_exprs.push(e);
    }
    // Phase D developer-experience fix: validate column references at plan
    // time so an unknown/ambiguous column errors even when the table is
    // empty (previously it silently returned zero rows, and the Phase D
    // error hints never fired). ORDER BY/HAVING may reference output
    // aliases. Subquery-internal refs are validated by their own plan.
    {
        let aliases: Vec<String> = select
            .projections
            .iter()
            .filter_map(|p| match p {
                Projection::Expr(_, Some(a)) => Some(a.clone()),
                _ => None,
            })
            .collect();
        // Shallow refs only: subquery-internal columns belong to the
        // subquery's own plan (correlated outer refs are substituted
        // before that plan is built).
        fn shallow_refs(expr: &Expr, out: &mut Vec<(Option<String>, String)>) {
            match expr {
                Expr::Column { qualifier, name } => out.push((qualifier.clone(), name.clone())),
                Expr::Unary { expr, .. }
                | Expr::IsNull { expr, .. }
                | Expr::Cast { expr, .. }
                | Expr::Collate { expr, .. }
                | Expr::AtTimeZone { expr, .. } => shallow_refs(expr, out),
                Expr::Binary { left, right, .. } => {
                    shallow_refs(left, out);
                    shallow_refs(right, out);
                }
                Expr::In { expr, list, .. } => {
                    shallow_refs(expr, out);
                    for e in list {
                        shallow_refs(e, out);
                    }
                }
                Expr::Like { expr, pattern, .. } => {
                    shallow_refs(expr, out);
                    shallow_refs(pattern, out);
                }
                Expr::Between { expr, lo, hi, .. } => {
                    shallow_refs(expr, out);
                    shallow_refs(lo, out);
                    shallow_refs(hi, out);
                }
                Expr::Func {
                    args,
                    filter,
                    agg_order,
                    ..
                } => {
                    for a in args {
                        shallow_refs(a, out);
                    }
                    if let Some(f) = filter {
                        shallow_refs(f, out);
                    }
                    for (a, _, _) in agg_order {
                        shallow_refs(a, out);
                    }
                }
                Expr::JsonOp { expr, path, .. } => {
                    shallow_refs(expr, out);
                    shallow_refs(path, out);
                }
                Expr::Window {
                    args,
                    partition_by,
                    order_by,
                    frame,
                    ..
                } => {
                    for a in args.iter().chain(partition_by) {
                        shallow_refs(a, out);
                    }
                    for (a, _, _) in order_by {
                        shallow_refs(a, out);
                    }
                    if let Some(frame) = frame {
                        for bound in [&frame.start, &frame.end] {
                            match bound {
                                FrameBound::Preceding(e) | FrameBound::Following(e) => {
                                    shallow_refs(e, out)
                                }
                                _ => {}
                            }
                        }
                    }
                }
                Expr::ArrayLiteral(items) => {
                    for a in items {
                        shallow_refs(a, out);
                    }
                }
                Expr::Case {
                    operand,
                    whens,
                    else_,
                } => {
                    if let Some(e) = operand {
                        shallow_refs(e, out);
                    }
                    for (a, b) in whens {
                        shallow_refs(a, out);
                        shallow_refs(b, out);
                    }
                    if let Some(e) = else_ {
                        shallow_refs(e, out);
                    }
                }
                Expr::InSubquery { expr, .. } => shallow_refs(expr, out),
                Expr::IsDistinct { expr, other, .. }
                | Expr::AnyAll {
                    expr, array: other, ..
                } => {
                    shallow_refs(expr, out);
                    shallow_refs(other, out);
                }
                Expr::IsBool { expr, .. } => shallow_refs(expr, out),
                Expr::Subscript { expr, index } => {
                    shallow_refs(expr, out);
                    shallow_refs(index, out);
                }
                Expr::Subquery(_)
                | Expr::Exists(_)
                | Expr::Literal(_)
                | Expr::Param(_)
                | Expr::Default => {}
            }
        }
        let check = |expr: &Expr, allow_alias: bool| -> Result<()> {
            let mut refs_out = Vec::new();
            shallow_refs(expr, &mut refs_out);
            for (qualifier, name) in refs_out {
                if allow_alias
                    && qualifier.is_none()
                    && aliases.iter().any(|a| a.eq_ignore_ascii_case(&name))
                {
                    continue;
                }
                let matches = tables
                    .iter()
                    .filter(|(alias, table)| {
                        qualifier
                            .as_deref()
                            .map(|q| alias.eq_ignore_ascii_case(q))
                            .unwrap_or(true)
                            && table.column(&name).is_some()
                    })
                    .count();
                if matches == 0 {
                    return Err(VaziError::new(
                        ErrorCode::UndefinedColumn,
                        format!(
                            "column {}{} does not exist",
                            qualifier
                                .as_deref()
                                .map(|q| format!("{q}."))
                                .unwrap_or_default(),
                            name
                        ),
                    ));
                }
                if matches > 1 {
                    return Err(VaziError::new(
                        ErrorCode::UndefinedColumn,
                        format!("column reference {name} is ambiguous"),
                    ));
                }
            }
            Ok(())
        };
        for p in &select.projections {
            if let Projection::Expr(e, _) = p {
                check(e, false)?;
            }
        }
        if let Some(w) = &select.where_ {
            check(w, false)?;
        }
        for j in &select.joins {
            check(&j.on, false)?;
        }
        for g in &select.group_by {
            check(g, false)?;
        }
        if let Some(h) = &select.having {
            check(h, true)?;
        }
        for (e, _, _) in &select.order_by {
            check(e, true)?;
        }
    }

    let mut needed_fields: HashMap<String, Vec<vazi_core::FieldId>> = HashMap::new();
    for expr in all_exprs {
        let mut refs_out = Vec::new();
        expr.column_refs(&mut refs_out);
        for (qualifier, name) in refs_out {
            if let Some((alias, col)) = resolve_ref(qualifier.as_deref(), &name, &tables) {
                let entry = needed_fields.entry(alias).or_default();
                if !entry.contains(&col.field_id) {
                    entry.push(col.field_id);
                }
            }
        }
    }

    let mut where_conjuncts = Vec::new();
    if let Some(w) = &select.where_ {
        conjuncts(w, &mut where_conjuncts);
    }

    let mut plans = Vec::new();
    for (plan_idx, (alias, table)) in tables.iter().enumerate() {
        // Predicate pushdown: conjuncts referencing only this table.
        let mut pushed: Vec<Expr> = where_conjuncts
            .iter()
            .filter(|c| {
                let mut refs_out = Vec::new();
                c.column_refs(&mut refs_out);
                !refs_out.is_empty()
                    && refs_out.iter().all(|(q, n)| {
                        resolve_ref(q.as_deref(), n, &tables)
                            .map(|(a, _)| &a == alias)
                            .unwrap_or(false)
                    })
            })
            .cloned()
            .collect();

        // Index selection: best scoring usable conjunct. The
        // cost-based check below may still drop the winner for a
        // sequential scan when ANALYZE statistics say the index
        // predicate matches almost the whole table.
        let mut best: Option<(i32, CatIndex, IndexBounds, String, vazi_core::FieldId)> = None;
        for conj in &pushed {
            if let Expr::Binary { op, left, right } = conj {
                // Normalise to (column, op, const).
                let (col_expr, const_expr, flipped) = match (&**left, &**right) {
                    (Expr::Column { .. }, _) => (left, right, false),
                    (_, Expr::Column { .. }) => (right, left, true),
                    _ => continue,
                };
                let (qualifier, col_name) = match &**col_expr {
                    Expr::Column { qualifier, name } => (qualifier.clone(), name.clone()),
                    _ => unreachable!(),
                };
                let (_, col) = match resolve_ref(qualifier.as_deref(), &col_name, &tables) {
                    Some(x) => x,
                    None => continue,
                };
                let raw = match const_value(const_expr, params) {
                    Some(v) if v != Value::Null => v,
                    _ => continue,
                };
                let bound = match crate::value::coerce(raw, &col) {
                    Ok(v) => v,
                    Err(_) => continue,
                };
                let op = if flipped {
                    match op {
                        BinaryOp::Lt => BinaryOp::Gt,
                        BinaryOp::Le => BinaryOp::Ge,
                        BinaryOp::Gt => BinaryOp::Lt,
                        BinaryOp::Ge => BinaryOp::Le,
                        other => *other,
                    }
                } else {
                    *op
                };
                for idx in catalog.indexes_for_table(table.id) {
                    // Partial/expression indexes are enforced on write and
                    // never used for plain column scans. Vector indexes
                    // serve vector_search, not B-tree range scans.
                    if idx.predicate_sql.is_some()
                        || idx.expression_sql.is_some()
                        || catalog.vector_index(idx.id).is_some()
                    {
                        continue;
                    }
                    if idx.field_ids.first() != Some(&col.field_id) {
                        continue;
                    }
                    let (score, bounds, desc) = match op {
                        BinaryOp::Eq => {
                            // Extend the equality prefix over composite
                            // columns with matching conjuncts.
                            let mut values = vec![bound.clone()];
                            let mut desc = format!("{} = {}", col.name, format_value(&bound));
                            for field in idx.field_ids.iter().skip(1) {
                                let next_col = match table.column_by_field(*field) {
                                    Some(c) => c.clone(),
                                    None => break,
                                };
                                let mut found = None;
                                for other in &pushed {
                                    if let Expr::Binary {
                                        op: BinaryOp::Eq,
                                        left,
                                        right,
                                    } = other
                                    {
                                        for (ce, ve) in [(left, right), (right, left)] {
                                            if let Expr::Column { qualifier, name } = &**ce {
                                                if let Some((_, c)) =
                                                    resolve_ref(qualifier.as_deref(), name, &tables)
                                                {
                                                    if c.field_id == *field {
                                                        if let Some(raw) = const_value(ve, params) {
                                                            if raw != Value::Null {
                                                                found =
                                                                    crate::value::coerce(raw, &c)
                                                                        .ok();
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                                match found {
                                    Some(v) => {
                                        desc.push_str(&format!(
                                            " AND {} = {}",
                                            next_col.name,
                                            format_value(&v)
                                        ));
                                        values.push(v);
                                    }
                                    None => break,
                                }
                            }
                            let prefix_len = values.len() as i32;
                            (
                                (if idx.unique { 3 } else { 2 }) + prefix_len,
                                IndexBounds::Eq(values),
                                desc,
                            )
                        }
                        BinaryOp::Lt | BinaryOp::Le => (
                            1,
                            IndexBounds::Range {
                                lo: None,
                                hi: Some(vec![bound.clone()]),
                            },
                            format!("{} <= {}", col.name, format_value(&bound)),
                        ),
                        BinaryOp::Gt | BinaryOp::Ge => (
                            1,
                            IndexBounds::Range {
                                lo: Some(vec![bound.clone()]),
                                hi: None,
                            },
                            format!("{} >= {}", col.name, format_value(&bound)),
                        ),
                        _ => continue,
                    };
                    if best
                        .as_ref()
                        .map(|(s, _, _, _, _)| score > *s)
                        .unwrap_or(true)
                    {
                        best = Some((score, idx.clone(), bounds, desc, col.field_id));
                    }
                }
            }
        }
        // Combine a second range bound on the same column when
        // present (`id > 1000 AND id <= 2000` must not scan every
        // row above 1000; pushed predicates still re-check exactly).
        let mut index = best.map(|(_, idx, mut bounds, mut desc, field)| {
            if let IndexBounds::Range { lo, hi } = &mut bounds {
                for conj in &pushed {
                    if let Expr::Binary { op, left, right } = conj {
                        let (col_expr, const_expr, flipped) = match (&**left, &**right) {
                            (Expr::Column { .. }, _) => (left, right, false),
                            (_, Expr::Column { .. }) => (right, left, true),
                            _ => continue,
                        };
                        let (qualifier, col_name) = match &**col_expr {
                            Expr::Column { qualifier, name } => (qualifier, name),
                            _ => unreachable!(),
                        };
                        let (_, col) = match resolve_ref(qualifier.as_deref(), col_name, &tables) {
                            Some(x) => x,
                            None => continue,
                        };
                        if col.field_id != field {
                            continue;
                        }
                        let raw = match const_value(const_expr, params) {
                            Some(v) if v != Value::Null => v,
                            _ => continue,
                        };
                        let bound = match crate::value::coerce(raw, &col) {
                            Ok(v) => v,
                            Err(_) => continue,
                        };
                        let op = if flipped {
                            match op {
                                BinaryOp::Lt => BinaryOp::Gt,
                                BinaryOp::Le => BinaryOp::Ge,
                                BinaryOp::Gt => BinaryOp::Lt,
                                BinaryOp::Ge => BinaryOp::Le,
                                other => *other,
                            }
                        } else {
                            *op
                        };
                        match op {
                            BinaryOp::Lt | BinaryOp::Le if hi.is_none() => {
                                desc.push_str(&format!(
                                    " AND {} <= {}",
                                    col.name,
                                    format_value(&bound)
                                ));
                                *hi = Some(vec![bound]);
                            }
                            BinaryOp::Gt | BinaryOp::Ge if lo.is_none() => {
                                desc.push_str(&format!(
                                    " AND {} >= {}",
                                    col.name,
                                    format_value(&bound)
                                ));
                                *lo = Some(vec![bound]);
                            }
                            _ => {}
                        }
                    }
                }
            }
            (idx, bounds, desc)
        });

        let active = table.active_columns();
        let need_all = star_all
            || star_aliases.iter().any(|a| a.eq_ignore_ascii_case(alias))
            || select.joins.iter().any(|j| j.natural);
        let mut needed: Vec<ColumnDef> = if need_all {
            active.iter().map(|c| (*c).clone()).collect()
        } else {
            let fields = needed_fields.get(alias).cloned().unwrap_or_default();
            active
                .iter()
                .filter(|c| fields.contains(&c.field_id))
                .map(|c| (*c).clone())
                .collect()
        };
        // Row-level security: the policy predicate is a pushed scan
        // predicate (applied in scan_plan for table, partition-union
        // and flashback sources alike), and its columns are always
        // materialised even when projection pruning would drop them.
        if plan_sources[plan_idx].is_none() || catalog.is_partitioned(table.id) {
            if let Some(predicate) = crate::advanced::rls_scan_predicate(catalog, table) {
                let mut refs: Vec<(Option<String>, String)> = Vec::new();
                predicate.column_refs(&mut refs);
                for (_, column) in refs {
                    if let Some(col) = table.column(&column) {
                        if !needed.iter().any(|n| n.field_id == col.field_id) {
                            needed.push(col.clone());
                        }
                    }
                }
                pushed.push(predicate);
            }
        }
        let pruned: Vec<String> = active
            .iter()
            .filter(|c| !needed.iter().any(|n| n.field_id == c.field_id))
            .map(|c| c.name.clone())
            .collect();
        // Cost-based access-path choice (only with ANALYZE stats;
        // materialised sources have no index to price).
        let estimate = if plan_sources[plan_idx].is_none() {
            let est =
                crate::optimizer::estimate_scan(catalog, table, &pushed, params, index.is_some());
            if est.prefer_seq {
                index = None;
            }
            if est.table_rows.is_some() {
                Some(est)
            } else {
                None
            }
        } else {
            None
        };
        let labels = col_labels(alias, &needed);
        plans.push(TablePlan {
            table: table.clone(),
            alias: alias.clone(),
            index,
            pushed,
            needed,
            pruned,
            source: plan_sources[plan_idx].clone(),
            estimate,
            col_labels: labels,
        });
    }
    Ok(plans)
}

/// Row context for evaluating expressions against a stored record.
pub fn row_ctx(table: &vazi_catalog::TableDef, record: &Record) -> CtxRow {
    let qualifier: Arc<str> = Arc::from(table.name.as_str());
    CtxRow {
        cols: table
            .active_columns()
            .iter()
            .map(|col| ColVal {
                qualifier: qualifier.clone(),
                name: Arc::from(col.name.as_str()),
                value: record.get(col.field_id).cloned().unwrap_or(Value::Null),
            })
            .collect(),
    }
}

pub fn materialize(plan: &TablePlan, record: &Record) -> CtxRow {
    let cols = plan
        .needed
        .iter()
        .zip(plan.col_labels.iter())
        .map(|(col, (qualifier, name))| ColVal {
            qualifier: qualifier.clone(),
            name: name.clone(),
            value: record
                .get(col.field_id)
                .cloned()
                .or_else(|| col.default.clone())
                .unwrap_or(Value::Null),
        })
        .collect();
    CtxRow { cols }
}

/// Null-extended row for outer joins, reusing the plan's labels.
fn null_row(plan: &TablePlan) -> CtxRow {
    CtxRow {
        cols: plan
            .col_labels
            .iter()
            .map(|(qualifier, name)| ColVal {
                qualifier: qualifier.clone(),
                name: name.clone(),
                value: Value::Null,
            })
            .collect(),
    }
}

/// Parallel pushed-predicate filtering for large scans. Returns
/// `None` when the serial path should run (below threshold, parallel
/// disabled, or a predicate is not pure — subqueries/volatile
/// functions need the serial resolver/session context). Row order
/// and first-error semantics match the serial loop exactly.
fn parallel_filter_pushed(
    plan: &TablePlan,
    rows: Vec<(u64, Record)>,
    params: &[Value],
) -> Option<Result<Vec<(u64, Record)>>> {
    let cfg = crate::parallel::current();
    if !cfg.enabled()
        || rows.len() < cfg.min_rows
        || plan.pushed.is_empty()
        || !plan.pushed.iter().all(crate::parallel::expr_is_pure)
    {
        return None;
    }
    let results =
        crate::parallel::parallel_map(rows, cfg.effective_workers(), &|(row_id, record)| {
            let ctx = materialize(plan, &record);
            for pred in &plan.pushed {
                if truthy(&eval(pred, Some(&ctx), None, params)?)? != Some(true) {
                    return Ok(None);
                }
            }
            Ok(Some((row_id, record)))
        });
    let mut out = Vec::new();
    for result in results {
        match result {
            Ok(Some(row)) => out.push(row),
            Ok(None) => {}
            Err(e) => return Some(Err(e)),
        }
    }
    Some(Ok(out))
}

/// Apply pushed predicates to one record. The effective catalog is
/// resolved once by the caller (only when a predicate actually
/// contains a subquery) instead of being cloned per row.
#[allow(clippy::too_many_arguments)]
fn pushed_keep(
    db: &VaziDb,
    txn: TxnId,
    catalog: Option<&Catalog>,
    plan: &TablePlan,
    record: &Record,
    params: &[Value],
    pinned_revision: Option<RevisionId>,
) -> Result<bool> {
    if plan.pushed.is_empty() {
        return Ok(true);
    }
    let ctx = materialize(plan, record);
    for pred in &plan.pushed {
        let value = match catalog {
            Some(catalog) => eval_resolved(
                db,
                txn,
                catalog,
                pred,
                Some(&ctx),
                None,
                params,
                pinned_revision,
                &Sources::new(),
            )?,
            None => eval(pred, Some(&ctx), None, params)?,
        };
        if truthy(&value)? != Some(true) {
            return Ok(false);
        }
    }
    Ok(true)
}

fn pushed_catalog(
    db: &VaziDb,
    plan: &TablePlan,
    pinned_revision: Option<RevisionId>,
) -> Option<Catalog> {
    if plan.pushed.iter().any(expr_has_subquery) {
        Some(db.effective_catalog(pinned_revision))
    } else {
        None
    }
}

/// Scan one planned table: index scan when usable for this snapshot,
/// otherwise sequential scan. Pushed predicates are applied here.
/// Phase 6: rows are projected from the canonical stored representation
/// into the pinned session revision's representation before predicates /
/// materialisation; index scans (keyed by canonical values) are not used
/// when projection is required for this table.
pub fn scan_plan(
    db: &VaziDb,
    txn: TxnId,
    plan: &TablePlan,
    params: &[Value],
    pinned_revision: Option<RevisionId>,
) -> Result<(Vec<(u64, Record)>, ScanStat)> {
    if let Some(source) = &plan.source {
        let mut stat = ScanStat {
            alias: plan.alias.clone(),
            table: plan.table.name.clone(),
            access: format!("{} Scan on {}", source.label, plan.table.name),
            examined: source.rows.len(),
            returned: 0,
            pushed: plan.pushed.iter().map(expr_string).collect(),
            pruned: plan.pruned.clone(),
        };
        // Parallel materialise + pushed-filter for large pure scans
        // (CTE/view/partition/flashback sources); order and first
        // error match the serial loop below.
        let cfg = crate::parallel::current();
        if cfg.enabled()
            && source.rows.len() >= cfg.min_rows
            && plan.pushed.iter().all(crate::parallel::expr_is_pure)
        {
            let indices: Vec<usize> = (0..source.rows.len()).collect();
            let results = crate::parallel::parallel_map(indices, cfg.effective_workers(), &|i| {
                let row = &source.rows[i];
                let mut record = Record::new();
                for (col, value) in plan.table.columns.iter().zip(row.iter()) {
                    record.fields.insert(col.field_id, value.clone());
                }
                if !plan.pushed.is_empty() {
                    let ctx = materialize(plan, &record);
                    for pred in &plan.pushed {
                        if truthy(&eval(pred, Some(&ctx), None, params)?)? != Some(true) {
                            return Ok(None);
                        }
                    }
                }
                Ok(Some((i as u64 + 1, record)))
            });
            let mut out = Vec::new();
            for result in results {
                if let Some(row) = result? {
                    out.push(row);
                }
            }
            stat.returned = out.len();
            return Ok((out, stat));
        }
        let catalog = pushed_catalog(db, plan, pinned_revision);
        let mut out = Vec::new();
        for (i, row) in source.rows.iter().enumerate() {
            let mut record = Record::new();
            for (col, value) in plan.table.columns.iter().zip(row.iter()) {
                record.fields.insert(col.field_id, value.clone());
            }
            if !pushed_keep(
                db,
                txn,
                catalog.as_ref(),
                plan,
                &record,
                params,
                pinned_revision,
            )? {
                continue;
            }
            out.push((i as u64 + 1, record));
        }
        stat.returned = out.len();
        return Ok((out, stat));
    }
    let compat = db.compat_snapshot();
    let canonical = compat.effective_canonical(db.active_revision_id());
    let session_revision = pinned_revision.or(canonical);
    if let Some(rev) = session_revision {
        crate::compat::check_read(&compat, plan.table.id, &plan.table.name, rev)?;
    }
    let needs_projection = match (session_revision, canonical) {
        (Some(session), Some(canon)) => {
            crate::compat::projection_needed(&compat, plan.table.id, canon, session)
        }
        _ => false,
    };
    let engine = db.engine();
    let mut stat = ScanStat {
        alias: plan.alias.clone(),
        table: plan.table.name.clone(),
        access: String::new(),
        examined: 0,
        returned: 0,
        pushed: plan.pushed.iter().map(expr_string).collect(),
        pruned: plan.pruned.clone(),
    };
    let mut rows_vec: Vec<(u64, Record)>;
    // The B+Tree reflects latest committed state; it can only serve a
    // snapshot that is still current. Older snapshots fall back to a
    // sequential MVCC scan (correctness over speed, shown in EXPLAIN).
    // The currency decision and the tree scan are a single atomic
    // engine call (`index_scan_if_current`): deciding here from
    // `snapshot_seq() >= commit_seq()` and scanning afterwards raced
    // with a concurrent commit, which could remove the key of a row
    // still visible to this snapshot and hide it from the index scan.
    // Under pinned-revision projection the index is still usable when
    // the indexed field itself is not rewritten by the projection
    // (stored canonical values equal pinned values for that field);
    // predicates are re-applied after projection either way.
    let index_field_projected = match (&plan.index, session_revision, canonical) {
        (Some((idx, _, _)), Some(session), Some(canon)) if needs_projection => {
            idx.field_ids.iter().any(|f| {
                crate::compat::index_field_projected(&compat, plan.table.id, *f, canon, session)
            })
        }
        _ => false,
    };
    let index_attempt = match &plan.index {
        Some((idx, bounds, _)) if !index_field_projected => {
            engine.index_scan_if_current(txn, idx.id, bounds)?
        }
        _ => None,
    };
    if let Some((rows, examined)) = index_attempt {
        let (idx, _, desc) = plan.index.as_ref().unwrap();
        stat.examined = examined;
        stat.access = format!(
            "Index Scan using {} on {} ({desc})",
            idx.name, plan.table.name
        );
        // Index order is key order; result order without ORDER BY
        // has always been row-id order, so sort (cheaper than
        // re-inserting every row into a BTreeMap).
        rows_vec = rows;
        rows_vec.sort_by_key(|(row_id, _)| *row_id);
        // Union own uncommitted writes (not in the tree yet).
        let own = engine.own_writes(txn, plan.table.id)?;
        if !own.is_empty() {
            stat.examined += own.len();
            let mut rows_map: BTreeMap<u64, Record> = rows_vec.into_iter().collect();
            for (row_id, record) in own {
                match record {
                    Some(r) => {
                        rows_map.insert(row_id, r);
                    }
                    None => {
                        rows_map.remove(&row_id);
                    }
                }
            }
            rows_vec = rows_map.into_iter().collect();
        }
    } else {
        if let Some((idx, _, _)) = &plan.index {
            stat.access = format!(
                "Seq Scan on {} (index {} not usable: {})",
                plan.table.name,
                idx.name,
                if index_field_projected {
                    "pinned-revision projection required"
                } else {
                    "old snapshot"
                }
            );
        } else {
            stat.access = format!("Seq Scan on {}", plan.table.name);
        }
        let parallel_cfg = crate::parallel::current();
        let rows = engine.scan_with_workers(
            txn,
            plan.table.id,
            parallel_cfg.effective_workers(),
            parallel_cfg.min_rows,
        )?;
        stat.examined = rows.len();
        // Engine scan already returns row-id order.
        rows_vec = rows;
    }
    // Phase 6 projection: canonical stored form -> pinned revision form.
    if needs_projection {
        let (session, canon) = (session_revision.unwrap(), canonical.unwrap());
        let cfg = crate::parallel::current();
        if cfg.enabled() && rows_vec.len() >= cfg.min_rows {
            // Parallel revision projection; order and first error
            // match the serial loop (row-id order).
            let items: Vec<(u64, Record)> = std::mem::take(&mut rows_vec);
            let results = crate::parallel::parallel_map(
                items,
                cfg.effective_workers(),
                &|(row_id, record)| {
                    crate::compat::project_row(
                        &compat,
                        plan.table.id,
                        &record,
                        canon,
                        session,
                        crate::compat::ProjectionMode::Read,
                    )
                    .map(|projected| (row_id, projected))
                },
            );
            let mut projected = Vec::with_capacity(results.len());
            for result in results {
                projected.push(result?);
            }
            rows_vec = projected;
        } else {
            for (_, record) in rows_vec.iter_mut() {
                *record = crate::compat::project_row(
                    &compat,
                    plan.table.id,
                    record,
                    canon,
                    session,
                    crate::compat::ProjectionMode::Read,
                )?;
            }
        }
        stat.access = format!(
            "{} + revision projection rev {} -> rev {}",
            stat.access, canon.0, session.0
        );
    }
    // Apply pushed predicates (parallel for large pure scans).
    let cfg = crate::parallel::current();
    if cfg.enabled()
        && rows_vec.len() >= cfg.min_rows
        && !plan.pushed.is_empty()
        && plan.pushed.iter().all(crate::parallel::expr_is_pure)
    {
        let out = parallel_filter_pushed(plan, rows_vec, params)
            .expect("parallel filter preconditions checked above")?;
        stat.returned = out.len();
        return Ok((out, stat));
    }
    let catalog = pushed_catalog(db, plan, pinned_revision);
    let mut out = Vec::new();
    for (row_id, record) in rows_vec {
        if !pushed_keep(
            db,
            txn,
            catalog.as_ref(),
            plan,
            &record,
            params,
            pinned_revision,
        )? {
            continue;
        }
        out.push((row_id, record));
    }
    stat.returned = out.len();
    Ok((out, stat))
}

fn projection_name(proj: &Projection) -> String {
    match proj {
        Projection::Star(_) => "*".into(),
        Projection::Expr(expr, alias) => {
            if let Some(a) = alias {
                return a.clone();
            }
            match expr {
                Expr::Column { name, .. } => name.clone(),
                Expr::Func { name, .. } => name.clone(),
                other => expr_string(other),
            }
        }
    }
}

/// Projected rows with their ORDER BY keys: (sort keys, row).
pub(crate) type ProjectedRows = Vec<(Vec<Value>, Vec<Value>)>;

/// Expression evaluator used by `project_unit` (serial resolving or
/// parallel plain/substituting).
pub(crate) type EvalFn<'a> = &'a dyn Fn(&Expr, Option<&CtxRow>, Option<&[CtxRow]>) -> Result<Value>;

/// Output column names + projection aliases (shared by the serial
/// and parallel executors).
pub(crate) fn projection_columns(
    select: &SelectStmt,
    plans: &[TablePlan],
) -> (Vec<String>, Vec<Option<String>>) {
    let mut columns: Vec<String> = Vec::new();
    for proj in &select.projections {
        match proj {
            Projection::Star(qualifier) => {
                for plan in plans {
                    if qualifier
                        .as_ref()
                        .map(|q| plan.alias.eq_ignore_ascii_case(q))
                        .unwrap_or(true)
                    {
                        for col in plan.table.active_columns() {
                            columns.push(col.name.clone());
                        }
                    }
                }
            }
            other => columns.push(projection_name(other)),
        }
    }
    let aliases: Vec<Option<String>> = select
        .projections
        .iter()
        .map(|p| match p {
            Projection::Expr(_, a) => a.clone(),
            _ => None,
        })
        .collect();
    (columns, aliases)
}

/// Project one unit (row or group) and compute its ORDER BY keys.
/// `eval_fn` is the serial subquery-resolving evaluator on the serial
/// path and the plain evaluator (with partial-aggregate substitution)
/// on the parallel path; everything else is shared so the two paths
/// cannot drift.
#[allow(clippy::too_many_arguments)]
pub(crate) fn project_unit(
    select: &SelectStmt,
    plans: &[TablePlan],
    aliases: &[Option<String>],
    rep: &CtxRow,
    group: Option<&[CtxRow]>,
    window_values: &HashMap<String, Value>,
    eval_fn: EvalFn<'_>,
) -> Result<(Vec<Value>, Vec<Value>)> {
    let mut out_row = Vec::new();
    for proj in &select.projections {
        match proj {
            Projection::Star(qualifier) => {
                for plan in plans {
                    if qualifier
                        .as_ref()
                        .map(|q| plan.alias.eq_ignore_ascii_case(q))
                        .unwrap_or(true)
                    {
                        for col in plan.table.active_columns() {
                            out_row.push(
                                rep.lookup(Some(&plan.alias), &col.name)
                                    .unwrap_or(Value::Null),
                            );
                        }
                    }
                }
            }
            Projection::Expr(expr, _) => {
                let expr = substitute_windows(expr, window_values);
                out_row.push(eval_fn(&expr, Some(rep), group)?);
            }
        }
    }
    let mut keys = Vec::new();
    for (expr, _, _) in &select.order_by {
        let key = match expr {
            Expr::Literal(Value::Int64(n)) if *n >= 1 && (*n as usize) <= out_row.len() => {
                out_row[*n as usize - 1].clone()
            }
            Expr::Column {
                qualifier: None,
                name,
            } if aliases.iter().any(|a| {
                a.as_ref()
                    .map(|x| x.eq_ignore_ascii_case(name))
                    .unwrap_or(false)
            }) =>
            {
                let idx = aliases
                    .iter()
                    .position(|a| {
                        a.as_ref()
                            .map(|x| x.eq_ignore_ascii_case(name))
                            .unwrap_or(false)
                    })
                    .unwrap();
                // Map projection index to output index (stars expand;
                // alias projections are single-column, count preceding).
                let mut out_idx = 0;
                for (i, p) in select.projections.iter().enumerate() {
                    if i == idx {
                        break;
                    }
                    out_idx += match p {
                        Projection::Star(q) => plans
                            .iter()
                            .filter(|plan| {
                                q.as_ref()
                                    .map(|x| plan.alias.eq_ignore_ascii_case(x))
                                    .unwrap_or(true)
                            })
                            .map(|plan| plan.table.active_columns().len())
                            .sum(),
                        _ => 1,
                    };
                }
                out_row.get(out_idx).cloned().unwrap_or(Value::Null)
            }
            other => {
                let other = substitute_windows(other, window_values);
                eval_fn(&other, Some(rep), group)?
            }
        };
        keys.push(key);
    }
    Ok((keys, out_row))
}

// ---------------------------------------------------------------------------
// Subquery resolution + CTE/UNION/view execution (Phase A)
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
pub fn eval_resolved(
    db: &VaziDb,
    txn: TxnId,
    catalog: &Catalog,
    expr: &Expr,
    row: Option<&CtxRow>,
    group: Option<&[CtxRow]>,
    params: &[Value],
    pinned_revision: Option<RevisionId>,
    sources: &Sources,
) -> Result<Value> {
    // Hot path: no subquery anywhere in the expression means no
    // resolution work and, importantly, no per-row clone of the
    // whole expression tree.
    if !expr_has_subquery(expr) {
        return eval(expr, row, group, params);
    }
    let resolved = resolve_subqueries(
        db,
        txn,
        catalog,
        expr,
        row,
        params,
        pinned_revision,
        sources,
        0,
    )?;
    eval(&resolved, row, group, params)
}

fn expr_has_subquery(expr: &Expr) -> bool {
    match expr {
        Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists(_) => true,
        Expr::Unary { expr, .. }
        | Expr::IsNull { expr, .. }
        | Expr::IsBool { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Collate { expr, .. }
        | Expr::AtTimeZone { expr, .. } => expr_has_subquery(expr),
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
        } => expr_has_subquery(left) || expr_has_subquery(right),
        Expr::In { expr, list, .. } => {
            expr_has_subquery(expr) || list.iter().any(expr_has_subquery)
        }
        Expr::Like { expr, pattern, .. } => expr_has_subquery(expr) || expr_has_subquery(pattern),
        Expr::Between { expr, lo, hi, .. } => {
            expr_has_subquery(expr) || expr_has_subquery(lo) || expr_has_subquery(hi)
        }
        Expr::Func {
            args,
            filter,
            agg_order,
            ..
        } => {
            args.iter().any(expr_has_subquery)
                || filter.as_deref().map(expr_has_subquery).unwrap_or(false)
                || agg_order.iter().any(|(e, _, _)| expr_has_subquery(e))
        }
        Expr::ArrayLiteral(args) => args.iter().any(expr_has_subquery),
        Expr::Window {
            args,
            partition_by,
            order_by,
            ..
        } => {
            args.iter().any(expr_has_subquery)
                || partition_by.iter().any(expr_has_subquery)
                || order_by.iter().any(|(e, _, _)| expr_has_subquery(e))
        }
        Expr::JsonOp { expr, path, .. } => expr_has_subquery(expr) || expr_has_subquery(path),
        Expr::Case {
            operand,
            whens,
            else_,
        } => {
            operand.as_deref().map(expr_has_subquery).unwrap_or(false)
                || whens
                    .iter()
                    .any(|(a, b)| expr_has_subquery(a) || expr_has_subquery(b))
                || else_.as_deref().map(expr_has_subquery).unwrap_or(false)
        }
        Expr::Literal(_) | Expr::Param(_) | Expr::Column { .. } | Expr::Default => false,
    }
}

/// Execute subqueries inside `expr`, substituting correlated outer-column
/// references with the current outer row's values. Uncorrelated
/// subqueries simply execute once per evaluation context.
#[allow(clippy::too_many_arguments)]
pub fn resolve_subqueries(
    db: &VaziDb,
    txn: TxnId,
    catalog: &Catalog,
    expr: &Expr,
    outer: Option<&CtxRow>,
    params: &[Value],
    pinned_revision: Option<RevisionId>,
    sources: &Sources,
    depth: usize,
) -> Result<Expr> {
    if !expr_has_subquery(expr) {
        return Ok(expr.clone());
    }
    if depth > 16 {
        return Err(VaziError::invalid("subquery nesting too deep"));
    }
    let rec = |e: &Expr| {
        resolve_subqueries(
            db,
            txn,
            catalog,
            e,
            outer,
            params,
            pinned_revision,
            sources,
            depth + 1,
        )
    };
    Ok(match expr {
        Expr::Subquery(select) => {
            let select = substitute_outer(select, outer, catalog, sources);
            let (result, _) = execute_select_env(
                db,
                txn,
                catalog,
                &select,
                params,
                pinned_revision,
                sources,
                depth + 1,
            )?;
            if result.columns.len() != 1 {
                return Err(VaziError::invalid(
                    "scalar subquery must return exactly one column",
                ));
            }
            match result.rows.len() {
                0 => Expr::Literal(Value::Null),
                1 => Expr::Literal(result.rows[0][0].clone()),
                _ => {
                    return Err(VaziError::invalid(
                        "scalar subquery returned more than one row",
                    ))
                }
            }
        }
        Expr::InSubquery {
            expr,
            select,
            negated,
        } => {
            let select = substitute_outer(select, outer, catalog, sources);
            let (result, _) = execute_select_env(
                db,
                txn,
                catalog,
                &select,
                params,
                pinned_revision,
                sources,
                depth + 1,
            )?;
            if result.columns.len() != 1 {
                return Err(VaziError::invalid(
                    "IN subquery must return exactly one column",
                ));
            }
            Expr::In {
                expr: Box::new(rec(expr)?),
                list: result
                    .rows
                    .into_iter()
                    .map(|r| Expr::Literal(r[0].clone()))
                    .collect(),
                negated: *negated,
            }
        }
        Expr::Exists(select) => {
            let select = substitute_outer(select, outer, catalog, sources);
            let (result, _) = execute_select_env(
                db,
                txn,
                catalog,
                &select,
                params,
                pinned_revision,
                sources,
                depth + 1,
            )?;
            Expr::Literal(Value::Bool(!result.rows.is_empty()))
        }
        Expr::Unary { op, expr } => Expr::Unary {
            op: *op,
            expr: Box::new(rec(expr)?),
        },
        Expr::Binary { op, left, right } => Expr::Binary {
            op: *op,
            left: Box::new(rec(left)?),
            right: Box::new(rec(right)?),
        },
        Expr::IsNull { expr, negated } => Expr::IsNull {
            expr: Box::new(rec(expr)?),
            negated: *negated,
        },
        Expr::In {
            expr,
            list,
            negated,
        } => Expr::In {
            expr: Box::new(rec(expr)?),
            list: list.iter().map(&rec).collect::<Result<Vec<_>>>()?,
            negated: *negated,
        },
        Expr::Like {
            expr,
            pattern,
            negated,
            ilike,
        } => Expr::Like {
            expr: Box::new(rec(expr)?),
            pattern: Box::new(rec(pattern)?),
            negated: *negated,
            ilike: *ilike,
        },
        Expr::Between {
            expr,
            lo,
            hi,
            negated,
        } => Expr::Between {
            expr: Box::new(rec(expr)?),
            lo: Box::new(rec(lo)?),
            hi: Box::new(rec(hi)?),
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
            args: args.iter().map(&rec).collect::<Result<Vec<_>>>()?,
            star: *star,
            distinct: *distinct,
            filter: match filter {
                Some(f) => Some(Box::new(rec(f)?)),
                None => None,
            },
            agg_order: agg_order
                .iter()
                .map(|(e, asc, nf)| Ok((rec(e)?, *asc, *nf)))
                .collect::<Result<Vec<_>>>()?,
        },
        Expr::IsDistinct {
            expr,
            other,
            negated,
        } => Expr::IsDistinct {
            expr: Box::new(rec(expr)?),
            other: Box::new(rec(other)?),
            negated: *negated,
        },
        Expr::IsBool {
            expr,
            kind,
            negated,
        } => Expr::IsBool {
            expr: Box::new(rec(expr)?),
            kind: *kind,
            negated: *negated,
        },
        Expr::AnyAll {
            expr,
            op,
            array,
            all,
        } => Expr::AnyAll {
            expr: Box::new(rec(expr)?),
            op: *op,
            array: Box::new(rec(array)?),
            all: *all,
        },
        Expr::Subscript { expr, index } => Expr::Subscript {
            expr: Box::new(rec(expr)?),
            index: Box::new(rec(index)?),
        },
        Expr::Case {
            operand,
            whens,
            else_,
        } => Expr::Case {
            operand: match operand {
                Some(e) => Some(Box::new(rec(e)?)),
                None => None,
            },
            whens: whens
                .iter()
                .map(|(a, b)| Ok((rec(a)?, rec(b)?)))
                .collect::<Result<Vec<_>>>()?,
            else_: match else_ {
                Some(e) => Some(Box::new(rec(e)?)),
                None => None,
            },
        },
        Expr::Window {
            name,
            args,
            star,
            partition_by,
            order_by,
            frame,
        } => Expr::Window {
            name: name.clone(),
            args: args.iter().map(&rec).collect::<Result<Vec<_>>>()?,
            star: *star,
            partition_by: partition_by.iter().map(&rec).collect::<Result<Vec<_>>>()?,
            order_by: order_by
                .iter()
                .map(|(e, asc, nf)| Ok((rec(e)?, *asc, *nf)))
                .collect::<Result<Vec<_>>>()?,
            frame: frame.clone(),
        },
        Expr::JsonOp {
            expr,
            path,
            as_text,
        } => Expr::JsonOp {
            expr: Box::new(rec(expr)?),
            path: Box::new(rec(path)?),
            as_text: *as_text,
        },
        Expr::ArrayLiteral(items) => {
            Expr::ArrayLiteral(items.iter().map(&rec).collect::<Result<Vec<_>>>()?)
        }
        Expr::Cast { expr, ty } => Expr::Cast {
            expr: Box::new(rec(expr)?),
            ty: ty.clone(),
        },
        other => other.clone(),
    })
}

/// Replace references to outer-row columns inside a subquery with
/// literals. Qualified refs matching an outer qualifier always bind
/// outer; unqualified refs bind outer only when the subquery's own
/// tables have no such column.
fn substitute_outer(
    select: &SelectStmt,
    outer: Option<&CtxRow>,
    catalog: &Catalog,
    sources: &Sources,
) -> SelectStmt {
    let outer = match outer {
        Some(o) if !o.cols.is_empty() => o,
        _ => return select.clone(),
    };
    let mut own_columns: Vec<String> = Vec::new();
    let mut own_aliases: Vec<String> = Vec::new();
    let mut refs = vec![select.from.clone()];
    for j in &select.joins {
        refs.push(j.table.clone());
    }
    for r in &refs {
        own_aliases.push(r.alias.clone());
        if let Some(t) = catalog.table(&r.name) {
            own_columns.extend(t.active_columns().iter().map(|c| c.name.clone()));
        } else if let Some(src) = sources.get(&r.name) {
            own_columns.extend(src.columns.clone());
        }
    }
    for cte in &select.ctes {
        own_aliases.push(cte.name.clone());
    }
    fn subst_expr(
        expr: &Expr,
        outer: &CtxRow,
        own_columns: &[String],
        own_aliases: &[String],
    ) -> Expr {
        match expr {
            Expr::Column { qualifier, name } => {
                let binds_outer = match qualifier {
                    Some(q) => {
                        !own_aliases.iter().any(|a| a.eq_ignore_ascii_case(q))
                            && outer
                                .cols
                                .iter()
                                .any(|c| c.qualifier.eq_ignore_ascii_case(q))
                    }
                    None => !own_columns.iter().any(|c| c.eq_ignore_ascii_case(name)),
                };
                if binds_outer {
                    if let Ok(v) = outer.lookup(qualifier.as_deref(), name) {
                        return Expr::Literal(v);
                    }
                }
                expr.clone()
            }
            Expr::Unary { op, expr } => Expr::Unary {
                op: *op,
                expr: Box::new(subst_expr(expr, outer, own_columns, own_aliases)),
            },
            Expr::Binary { op, left, right } => Expr::Binary {
                op: *op,
                left: Box::new(subst_expr(left, outer, own_columns, own_aliases)),
                right: Box::new(subst_expr(right, outer, own_columns, own_aliases)),
            },
            Expr::IsNull { expr, negated } => Expr::IsNull {
                expr: Box::new(subst_expr(expr, outer, own_columns, own_aliases)),
                negated: *negated,
            },
            Expr::In {
                expr,
                list,
                negated,
            } => Expr::In {
                expr: Box::new(subst_expr(expr, outer, own_columns, own_aliases)),
                list: list
                    .iter()
                    .map(|e| subst_expr(e, outer, own_columns, own_aliases))
                    .collect(),
                negated: *negated,
            },
            Expr::Like {
                expr,
                pattern,
                negated,
                ilike,
            } => Expr::Like {
                expr: Box::new(subst_expr(expr, outer, own_columns, own_aliases)),
                pattern: Box::new(subst_expr(pattern, outer, own_columns, own_aliases)),
                negated: *negated,
                ilike: *ilike,
            },
            Expr::Between {
                expr,
                lo,
                hi,
                negated,
            } => Expr::Between {
                expr: Box::new(subst_expr(expr, outer, own_columns, own_aliases)),
                lo: Box::new(subst_expr(lo, outer, own_columns, own_aliases)),
                hi: Box::new(subst_expr(hi, outer, own_columns, own_aliases)),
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
                    .map(|e| subst_expr(e, outer, own_columns, own_aliases))
                    .collect(),
                star: *star,
                distinct: *distinct,
                filter: filter
                    .as_ref()
                    .map(|f| Box::new(subst_expr(f, outer, own_columns, own_aliases))),
                agg_order: agg_order
                    .iter()
                    .map(|(e, asc, nf)| (subst_expr(e, outer, own_columns, own_aliases), *asc, *nf))
                    .collect(),
            },
            Expr::IsDistinct {
                expr,
                other,
                negated,
            } => Expr::IsDistinct {
                expr: Box::new(subst_expr(expr, outer, own_columns, own_aliases)),
                other: Box::new(subst_expr(other, outer, own_columns, own_aliases)),
                negated: *negated,
            },
            Expr::IsBool {
                expr,
                kind,
                negated,
            } => Expr::IsBool {
                expr: Box::new(subst_expr(expr, outer, own_columns, own_aliases)),
                kind: *kind,
                negated: *negated,
            },
            Expr::AnyAll {
                expr,
                op,
                array,
                all,
            } => Expr::AnyAll {
                expr: Box::new(subst_expr(expr, outer, own_columns, own_aliases)),
                op: *op,
                array: Box::new(subst_expr(array, outer, own_columns, own_aliases)),
                all: *all,
            },
            Expr::Subscript { expr, index } => Expr::Subscript {
                expr: Box::new(subst_expr(expr, outer, own_columns, own_aliases)),
                index: Box::new(subst_expr(index, outer, own_columns, own_aliases)),
            },
            Expr::Case {
                operand,
                whens,
                else_,
            } => Expr::Case {
                operand: operand
                    .as_ref()
                    .map(|e| Box::new(subst_expr(e, outer, own_columns, own_aliases))),
                whens: whens
                    .iter()
                    .map(|(a, b)| {
                        (
                            subst_expr(a, outer, own_columns, own_aliases),
                            subst_expr(b, outer, own_columns, own_aliases),
                        )
                    })
                    .collect(),
                else_: else_
                    .as_ref()
                    .map(|e| Box::new(subst_expr(e, outer, own_columns, own_aliases))),
            },
            Expr::Window {
                name,
                args,
                star,
                partition_by,
                order_by,
                frame,
            } => Expr::Window {
                name: name.clone(),
                args: args
                    .iter()
                    .map(|e| subst_expr(e, outer, own_columns, own_aliases))
                    .collect(),
                star: *star,
                partition_by: partition_by
                    .iter()
                    .map(|e| subst_expr(e, outer, own_columns, own_aliases))
                    .collect(),
                order_by: order_by
                    .iter()
                    .map(|(e, asc, nf)| (subst_expr(e, outer, own_columns, own_aliases), *asc, *nf))
                    .collect(),
                frame: frame.clone(),
            },
            Expr::JsonOp {
                expr,
                path,
                as_text,
            } => Expr::JsonOp {
                expr: Box::new(subst_expr(expr, outer, own_columns, own_aliases)),
                path: Box::new(subst_expr(path, outer, own_columns, own_aliases)),
                as_text: *as_text,
            },
            Expr::ArrayLiteral(items) => Expr::ArrayLiteral(
                items
                    .iter()
                    .map(|e| subst_expr(e, outer, own_columns, own_aliases))
                    .collect(),
            ),
            Expr::Cast { expr, ty } => Expr::Cast {
                expr: Box::new(subst_expr(expr, outer, own_columns, own_aliases)),
                ty: ty.clone(),
            },
            // Nested subqueries: leave for their own resolution round;
            // outer refs two levels up are substituted when that level
            // resolves against its immediate outer row... except the
            // immediate row will not contain grand-outer columns, so
            // substitute here too via select-level recursion.
            Expr::Subquery(inner) => Expr::Subquery(Box::new(substitute_outer_select(
                inner,
                outer,
                own_columns,
                own_aliases,
            ))),
            Expr::Exists(inner) => Expr::Exists(Box::new(substitute_outer_select(
                inner,
                outer,
                own_columns,
                own_aliases,
            ))),
            Expr::InSubquery {
                expr,
                select,
                negated,
            } => Expr::InSubquery {
                expr: Box::new(subst_expr(expr, outer, own_columns, own_aliases)),
                select: Box::new(substitute_outer_select(
                    select,
                    outer,
                    own_columns,
                    own_aliases,
                )),
                negated: *negated,
            },
            other => other.clone(),
        }
    }
    fn substitute_outer_select(
        select: &SelectStmt,
        outer: &CtxRow,
        own_columns: &[String],
        own_aliases: &[String],
    ) -> SelectStmt {
        let mut out = select.clone();
        for proj in out.projections.iter_mut() {
            if let Projection::Expr(e, _) = proj {
                *e = subst_expr(e, outer, own_columns, own_aliases);
            }
        }
        for join in out.joins.iter_mut() {
            join.on = subst_expr(&join.on, outer, own_columns, own_aliases);
        }
        if let Some(w) = &out.where_ {
            out.where_ = Some(subst_expr(w, outer, own_columns, own_aliases));
        }
        out.group_by = out
            .group_by
            .iter()
            .map(|e| subst_expr(e, outer, own_columns, own_aliases))
            .collect();
        if let Some(h) = &out.having {
            out.having = Some(subst_expr(h, outer, own_columns, own_aliases));
        }
        out.order_by = out
            .order_by
            .iter()
            .map(|(e, asc, nf)| (subst_expr(e, outer, own_columns, own_aliases), *asc, *nf))
            .collect();
        out
    }
    substitute_outer_select(select, outer, &own_columns, &own_aliases)
}

/// Phase C recursive CTE: `WITH RECURSIVE t[(cols)] AS (anchor UNION
/// [ALL] recursive) ..`. The recursive term reads the previous
/// iteration's rows through the CTE name (Postgres working-table
/// semantics). UNION (distinct) dedups against every row produced so
/// far, which also guarantees termination for cyclic data; UNION ALL
/// relies on the recursive term's own termination condition, with hard
/// caps so a runaway recursion errors instead of hanging.
#[allow(clippy::too_many_arguments)]
fn execute_recursive_cte(
    db: &VaziDb,
    txn: TxnId,
    catalog: &Catalog,
    cte: &crate::parser::Cte,
    params: &[Value],
    pinned_revision: Option<RevisionId>,
    sources: &Sources,
    depth: usize,
) -> Result<Materialized> {
    const MAX_ITERATIONS: usize = 10_000;
    const MAX_ROWS: usize = 1_000_000;
    let body = &cte.select;
    if body.unions.len() != 1 {
        return Err(VaziError::invalid(format!(
            "recursive CTE {} must be anchor UNION [ALL] recursive-term",
            cte.name
        )));
    }
    let (op, all, recursive_part) = &body.unions[0];
    if *op != SetOp::Union {
        return Err(VaziError::invalid(format!(
            "recursive CTE {} must use UNION or UNION ALL, not INTERSECT/EXCEPT",
            cte.name
        )));
    }
    let mut anchor = body.clone();
    anchor.unions = Vec::new();
    anchor.ctes = Vec::new();
    let (anchor_result, _) = execute_select_env(
        db,
        txn,
        catalog,
        &anchor,
        params,
        pinned_revision,
        sources,
        depth + 1,
    )?;
    let columns = match &cte.columns {
        Some(cols) => {
            if cols.len() != anchor_result.columns.len() {
                return Err(VaziError::invalid(format!(
                    "recursive CTE {} declares {} columns but its anchor returns {}",
                    cte.name,
                    cols.len(),
                    anchor_result.columns.len()
                )));
            }
            cols.clone()
        }
        None => dedup_columns(&anchor_result.columns),
    };
    let mut accumulated: Vec<Vec<Value>> = Vec::new();
    let mut seen: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
    let mut working: Vec<Vec<Value>> = Vec::new();
    for row in anchor_result.rows {
        if !all && !seen.insert(row_key(&row)) {
            continue;
        }
        accumulated.push(row.clone());
        working.push(row);
    }
    let mut iterations = 0usize;
    while !working.is_empty() {
        iterations += 1;
        if iterations > MAX_ITERATIONS || accumulated.len() > MAX_ROWS {
            return Err(VaziError::invalid(format!(
                "recursive CTE {} exceeded {MAX_ITERATIONS} iterations / {MAX_ROWS} rows;                  add a termination condition to the recursive term",
                cte.name
            )));
        }
        let mut iter_sources = sources.clone();
        iter_sources.insert(
            cte.name.clone(),
            Materialized {
                columns: columns.clone(),
                rows: working,
                label: "CTE".into(),
            },
        );
        let (result, _) = execute_select_env(
            db,
            txn,
            catalog,
            recursive_part,
            params,
            pinned_revision,
            &iter_sources,
            depth + 1,
        )?;
        if result.columns.len() != columns.len() {
            return Err(VaziError::invalid(format!(
                "recursive CTE {}: recursive term returns {} columns, anchor returns {}",
                cte.name,
                result.columns.len(),
                columns.len()
            )));
        }
        let mut next: Vec<Vec<Value>> = Vec::new();
        for row in result.rows {
            if !all && !seen.insert(row_key(&row)) {
                continue;
            }
            accumulated.push(row.clone());
            next.push(row);
        }
        working = next;
    }
    Ok(Materialized {
        columns,
        rows: accumulated,
        label: "CTE".into(),
    })
}

/// Collect distinct window expressions (by rendered SQL) from projections
/// and ORDER BY, in first-seen order.
fn collect_windows(select: &SelectStmt) -> Vec<Expr> {
    fn walk(expr: &Expr, out: &mut Vec<Expr>) {
        match expr {
            Expr::Window { .. } => {
                let key = expr_string(expr);
                if !out.iter().any(|e| expr_string(e) == key) {
                    out.push(expr.clone());
                }
            }
            Expr::Unary { expr, .. }
            | Expr::IsNull { expr, .. }
            | Expr::IsBool { expr, .. }
            | Expr::Cast { expr, .. }
            | Expr::Collate { expr, .. }
            | Expr::AtTimeZone { expr, .. } => walk(expr, out),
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
            } => {
                walk(left, out);
                walk(right, out);
            }
            Expr::Case {
                operand,
                whens,
                else_,
            } => {
                if let Some(e) = operand {
                    walk(e, out);
                }
                for (a, b) in whens {
                    walk(a, out);
                    walk(b, out);
                }
                if let Some(e) = else_ {
                    walk(e, out);
                }
            }
            Expr::In { expr, list, .. } => {
                walk(expr, out);
                for e in list {
                    walk(e, out);
                }
            }
            Expr::Like { expr, pattern, .. } => {
                walk(expr, out);
                walk(pattern, out);
            }
            Expr::Between { expr, lo, hi, .. } => {
                walk(expr, out);
                walk(lo, out);
                walk(hi, out);
            }
            Expr::Func {
                args,
                filter,
                agg_order,
                ..
            } => {
                for e in args {
                    walk(e, out);
                }
                if let Some(f) = filter {
                    walk(f, out);
                }
                for (e, _, _) in agg_order {
                    walk(e, out);
                }
            }
            Expr::ArrayLiteral(args) => {
                for e in args {
                    walk(e, out);
                }
            }
            Expr::JsonOp { expr, path, .. } => {
                walk(expr, out);
                walk(path, out);
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    for proj in &select.projections {
        if let Projection::Expr(e, _) = proj {
            walk(e, &mut out);
        }
    }
    for (e, _, _) in &select.order_by {
        walk(e, &mut out);
    }
    out
}

/// Replace window expressions in `expr` with precomputed literals for one
/// output row (`values` maps rendered window SQL -> value).
fn substitute_windows(expr: &Expr, values: &HashMap<String, Value>) -> Expr {
    match expr {
        Expr::Window { .. } => values
            .get(&expr_string(expr))
            .map(|v| Expr::Literal(v.clone()))
            .unwrap_or_else(|| expr.clone()),
        Expr::Unary { op, expr } => Expr::Unary {
            op: *op,
            expr: Box::new(substitute_windows(expr, values)),
        },
        Expr::Binary { op, left, right } => Expr::Binary {
            op: *op,
            left: Box::new(substitute_windows(left, values)),
            right: Box::new(substitute_windows(right, values)),
        },
        Expr::IsNull { expr, negated } => Expr::IsNull {
            expr: Box::new(substitute_windows(expr, values)),
            negated: *negated,
        },
        Expr::In {
            expr,
            list,
            negated,
        } => Expr::In {
            expr: Box::new(substitute_windows(expr, values)),
            list: list.iter().map(|e| substitute_windows(e, values)).collect(),
            negated: *negated,
        },
        Expr::Like {
            expr,
            pattern,
            negated,
            ilike,
        } => Expr::Like {
            expr: Box::new(substitute_windows(expr, values)),
            pattern: Box::new(substitute_windows(pattern, values)),
            negated: *negated,
            ilike: *ilike,
        },
        Expr::IsDistinct {
            expr,
            other,
            negated,
        } => Expr::IsDistinct {
            expr: Box::new(substitute_windows(expr, values)),
            other: Box::new(substitute_windows(other, values)),
            negated: *negated,
        },
        Expr::IsBool {
            expr,
            kind,
            negated,
        } => Expr::IsBool {
            expr: Box::new(substitute_windows(expr, values)),
            kind: *kind,
            negated: *negated,
        },
        Expr::AnyAll {
            expr,
            op,
            array,
            all,
        } => Expr::AnyAll {
            expr: Box::new(substitute_windows(expr, values)),
            op: *op,
            array: Box::new(substitute_windows(array, values)),
            all: *all,
        },
        Expr::Subscript { expr, index } => Expr::Subscript {
            expr: Box::new(substitute_windows(expr, values)),
            index: Box::new(substitute_windows(index, values)),
        },
        Expr::Case {
            operand,
            whens,
            else_,
        } => Expr::Case {
            operand: operand
                .as_ref()
                .map(|e| Box::new(substitute_windows(e, values))),
            whens: whens
                .iter()
                .map(|(a, b)| (substitute_windows(a, values), substitute_windows(b, values)))
                .collect(),
            else_: else_
                .as_ref()
                .map(|e| Box::new(substitute_windows(e, values))),
        },
        Expr::Between {
            expr,
            lo,
            hi,
            negated,
        } => Expr::Between {
            expr: Box::new(substitute_windows(expr, values)),
            lo: Box::new(substitute_windows(lo, values)),
            hi: Box::new(substitute_windows(hi, values)),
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
            args: args.iter().map(|e| substitute_windows(e, values)).collect(),
            star: *star,
            distinct: *distinct,
            filter: filter
                .as_ref()
                .map(|f| Box::new(substitute_windows(f, values))),
            agg_order: agg_order
                .iter()
                .map(|(e, asc, nf)| (substitute_windows(e, values), *asc, *nf))
                .collect(),
        },
        Expr::JsonOp {
            expr,
            path,
            as_text,
        } => Expr::JsonOp {
            expr: Box::new(substitute_windows(expr, values)),
            path: Box::new(substitute_windows(path, values)),
            as_text: *as_text,
        },
        Expr::ArrayLiteral(items) => Expr::ArrayLiteral(
            items
                .iter()
                .map(|e| substitute_windows(e, values))
                .collect(),
        ),
        Expr::Cast { expr, ty } => Expr::Cast {
            expr: Box::new(substitute_windows(expr, values)),
            ty: ty.clone(),
        },
        other => other.clone(),
    }
}

/// Compare two window ORDER BY key vectors with per-key direction.
/// NULLs sort last for ASC, first for DESC (Postgres default).
fn compare_window_keys_nf(
    a: &[Value],
    b: &[Value],
    dirs: &[bool],
    nulls_first: &[Option<bool>],
) -> Result<Ordering> {
    for (i, asc) in dirs.iter().enumerate() {
        let nf = nulls_first.get(i).copied().flatten();
        let ord = compare_for_sort(&a[i], &b[i], *asc, nf)?;
        if ord != Ordering::Equal {
            return Ok(ord);
        }
    }
    Ok(Ordering::Equal)
}

/// Phase C window functions. Evaluated over the post-WHERE/GROUP/HAVING
/// units (one representative row + optional group per unit), exactly
/// where Postgres evaluates them. Returns, per unit index, a map from
/// rendered window SQL to its value for that row.
///
/// Supported: ROW_NUMBER, RANK, DENSE_RANK, LAG/LEAD(expr[, offset[,
/// default]]), NTILE(n), FIRST_VALUE/LAST_VALUE, and aggregates
/// aggregates as window functions. Default frame is the Postgres
/// default: whole partition without OVER ORDER BY; with ORDER BY,
/// RANGE UNBOUNDED PRECEDING .. CURRENT ROW including peers.
/// Explicit ROWS/RANGE/GROUPS frames with EXCLUDE are honoured.
#[allow(clippy::too_many_arguments)]
fn nth_value_arg(
    db: &VaziDb,
    txn: TxnId,
    catalog: &Catalog,
    expr: &Expr,
    unit: &(CtxRow, Option<Vec<CtxRow>>),
    params: &[Value],
    pinned_revision: Option<RevisionId>,
    sources: &Sources,
) -> Result<usize> {
    let v = eval_resolved(
        db,
        txn,
        catalog,
        expr,
        Some(&unit.0),
        unit.1.as_deref(),
        params,
        pinned_revision,
        sources,
    )?;
    match v {
        Value::Int64(x) if x > 0 => Ok(x as usize),
        Value::Int32(x) if x > 0 => Ok(x as usize),
        other => Err(VaziError::invalid(format!(
            "nth_value() position must be a positive integer, got {other:?}"
        ))),
    }
}

#[allow(clippy::too_many_arguments)]
fn compute_windows(
    db: &VaziDb,
    txn: TxnId,
    catalog: &Catalog,
    windows: &[Expr],
    units: &[(CtxRow, Option<Vec<CtxRow>>)],
    params: &[Value],
    pinned_revision: Option<RevisionId>,
    sources: &Sources,
) -> Result<Vec<HashMap<String, Value>>> {
    let mut per_row: Vec<HashMap<String, Value>> = vec![HashMap::new(); units.len()];
    for window in windows {
        let Expr::Window {
            name,
            args,
            star,
            partition_by,
            order_by,
            frame,
        } = window
        else {
            continue;
        };
        // Partition unit indexes, preserving first-seen partition order.
        let mut partitions: Vec<Vec<usize>> = Vec::new();
        let mut partition_index: HashMap<Vec<u8>, usize> = HashMap::new();
        for (i, (rep, group)) in units.iter().enumerate() {
            let mut key = Vec::new();
            for e in partition_by {
                let v = eval_resolved(
                    db,
                    txn,
                    catalog,
                    e,
                    Some(rep),
                    group.as_deref(),
                    params,
                    pinned_revision,
                    sources,
                )?;
                key.extend_from_slice(&canonical_key(&v));
                key.push(0xFF);
            }
            let idx = *partition_index.entry(key).or_insert_with(|| {
                partitions.push(Vec::new());
                partitions.len() - 1
            });
            partitions[idx].push(i);
        }
        let dirs: Vec<bool> = order_by.iter().map(|(_, asc, _)| *asc).collect();
        let nulls_first: Vec<Option<bool>> = order_by.iter().map(|(_, _, nf)| *nf).collect();
        for partition in partitions {
            // Order keys per unit in this partition.
            let mut keyed: Vec<(usize, Vec<Value>)> = Vec::new();
            for &i in &partition {
                let (rep, group) = &units[i];
                let mut keys = Vec::new();
                for (e, _, _) in order_by {
                    keys.push(eval_resolved(
                        db,
                        txn,
                        catalog,
                        e,
                        Some(rep),
                        group.as_deref(),
                        params,
                        pinned_revision,
                        sources,
                    )?);
                }
                keyed.push((i, keys));
            }
            // Stable sort: ties keep input order (row_number among peers
            // is unspecified in SQL, but deterministic here).
            let mut sort_err: Option<VaziError> = None;
            keyed.sort_by(
                |a, b| match compare_window_keys_nf(&a.1, &b.1, &dirs, &nulls_first) {
                    Ok(o) => o,
                    Err(e) => {
                        if sort_err.is_none() {
                            sort_err = Some(e);
                        }
                        Ordering::Equal
                    }
                },
            );
            if let Some(e) = sort_err {
                return Err(e);
            }
            let n = keyed.len();
            // Peer-group boundaries: peer_end[pos] = last index sharing
            // pos's ORDER BY keys (all rows are peers without ORDER BY).
            let mut peer_end = vec![0usize; n];
            let mut pos = 0;
            while pos < n {
                let mut end = pos;
                while end + 1 < n
                    && compare_window_keys_nf(
                        &keyed[end + 1].1,
                        &keyed[pos].1,
                        &dirs,
                        &nulls_first,
                    )? == Ordering::Equal
                {
                    end += 1;
                }
                for slot in peer_end.iter_mut().take(end + 1).skip(pos) {
                    *slot = end;
                }
                pos = end + 1;
            }
            let mut peer_start = vec![0usize; n];
            let mut group_ord = vec![0usize; n];
            {
                let mut start = 0usize;
                let mut ord = 0usize;
                for p in 0..n {
                    if p > 0 && peer_end[p - 1] < p {
                        start = p;
                        ord += 1;
                    }
                    peer_start[p] = start;
                    group_ord[p] = ord;
                }
            }
            let group_count = if n == 0 { 0 } else { group_ord[n - 1] + 1 };
            // Positions of the explicit frame for row p (empty vec =
            // empty frame). Default frame (None) is handled by the
            // historical code paths below, byte-identical.
            let frame_positions = |p: usize,
                                   eval_bound: &dyn Fn(&Expr) -> Result<Value>|
             -> Result<Vec<usize>> {
                let frame = frame.as_ref().unwrap();
                let offset_int = |e: &Expr| -> Result<i64> {
                    match eval_bound(e)? {
                        Value::Int64(x) if x >= 0 => Ok(x),
                        Value::Int32(x) if x >= 0 => Ok(x as i64),
                        Value::Int16(x) if x >= 0 => Ok(x as i64),
                        Value::Null => {
                            Err(VaziError::invalid("window frame offset must not be NULL"))
                        }
                        other => Err(VaziError::invalid(format!(
                            "window frame offset must be a non-negative integer, got {other:?}"
                        ))),
                    }
                };
                // Range-offset threshold comparison helper.
                let range_bound_pos = |bound: &FrameBound,
                                       is_start: bool|
                 -> Result<Option<usize>> {
                    let (expr, preceding) = match bound {
                        FrameBound::Preceding(e) => (e, true),
                        FrameBound::Following(e) => (e, false),
                        _ => return Ok(None),
                    };
                    if order_by.len() != 1 {
                        return Err(VaziError::invalid(
                            "RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column",
                        ));
                    }
                    let asc = dirs[0];
                    let cur = &keyed[p].1[0];
                    if *cur == Value::Null {
                        // NULL ordering value: offset frame is the peer group.
                        return Ok(Some(if is_start { peer_start[p] } else { peer_end[p] }));
                    }
                    let off = eval_bound(expr)?;
                    if off == Value::Null {
                        return Err(VaziError::invalid("window frame offset must not be NULL"));
                    }
                    // Convert key and offset to a common f64 scale
                    // (numeric value, or microseconds for temporal).
                    let key_num = |v: &Value| -> Result<Option<f64>> {
                        match v {
                            Value::Null => Ok(None),
                            Value::Timestamp(t) => Ok(Some(t.0 as f64)),
                            Value::Timestamptz(t) => Ok(Some(t.micros_utc as f64)),
                            Value::Date(d) => Ok(Some(d.0 as f64 * 86_400_000_000.0)),
                            other => match vazi_txn::as_f64(other) {
                                Some(x) => Ok(Some(x)),
                                None => Err(VaziError::invalid(format!(
                                    "RANGE with offset needs a numeric or date/timestamp ORDER BY column, got {other:?}"
                                ))),
                            },
                        }
                    };
                    let cur_num = key_num(cur)?.unwrap();
                    let off_num = match (&off, cur) {
                        (Value::Interval(iv), Value::Timestamp(_))
                        | (Value::Interval(iv), Value::Timestamptz(_))
                        | (Value::Interval(iv), Value::Date(_)) => {
                            interval_micros(iv)? as f64
                        }
                        (_, Value::Date(_)) => match vazi_txn::as_f64(&off) {
                            // Integer offset on a date = days.
                            Some(x) => x * 86_400_000_000.0,
                            None => {
                                return Err(VaziError::invalid(
                                    "RANGE offset for a date ORDER BY must be an interval or integer days",
                                ))
                            }
                        },
                        _ => match vazi_txn::as_f64(&off) {
                            Some(x) => x,
                            None => {
                                return Err(VaziError::invalid(format!(
                                    "RANGE frame offset must be numeric, got {off:?}"
                                )))
                            }
                        },
                    };
                    if off_num < 0.0 {
                        return Err(VaziError::invalid(
                            "window frame offset must not be negative",
                        ));
                    }
                    // Threshold in key space; direction flips with
                    // ASC/DESC and PRECEDING/FOLLOWING.
                    let sign = if preceding == asc { -1.0 } else { 1.0 };
                    let threshold = cur_num + sign * off_num;
                    // Start bound: first row at-or-after threshold in
                    // sort order. End bound: last row at-or-before it.
                    let mut found: Option<usize> = None;
                    for (pos, item) in keyed.iter().enumerate().take(n) {
                        let Some(k) = key_num(&item.1[0])? else {
                            continue;
                        };
                        let at_or_after = if asc { k >= threshold } else { k <= threshold };
                        let at_or_before = if asc { k <= threshold } else { k >= threshold };
                        if is_start && at_or_after {
                            found = Some(pos);
                            break;
                        }
                        if !is_start && at_or_before {
                            found = Some(pos);
                        }
                    }
                    Ok(found)
                };
                let start_pos: Option<usize> = match (&frame.kind, &frame.start) {
                    (_, FrameBound::UnboundedPreceding) => Some(0),
                    (_, FrameBound::CurrentRow) => Some(match frame.kind {
                        FrameKind::Rows => p,
                        _ => peer_start[p],
                    }),
                    (FrameKind::Rows, FrameBound::Preceding(e)) => {
                        Some(p.saturating_sub(offset_int(e)? as usize))
                    }
                    (FrameKind::Rows, FrameBound::Following(e)) => {
                        match p.checked_add(offset_int(e)? as usize) {
                            Some(pos) if pos < n => Some(pos),
                            _ => None,
                        }
                    }
                    (FrameKind::Groups, FrameBound::Preceding(e)) => {
                        let g = group_ord[p].saturating_sub(offset_int(e)? as usize);
                        (0..n).find(|&pos| group_ord[pos] == g)
                    }
                    (FrameKind::Groups, FrameBound::Following(e)) => {
                        match group_ord[p].checked_add(offset_int(e)? as usize) {
                            Some(g) if g < group_count => (0..n).find(|&pos| group_ord[pos] == g),
                            _ => None,
                        }
                    }
                    (FrameKind::Range, bound) => range_bound_pos(bound, true)?,
                    (_, FrameBound::UnboundedFollowing) => None,
                };
                let end_pos: Option<usize> = match (&frame.kind, &frame.end) {
                    (_, FrameBound::UnboundedFollowing) => Some(n - 1),
                    (_, FrameBound::CurrentRow) => Some(match frame.kind {
                        FrameKind::Rows => p,
                        _ => peer_end[p],
                    }),
                    (FrameKind::Rows, FrameBound::Preceding(e)) => {
                        let off = offset_int(e)? as usize;
                        if off <= p {
                            Some(p - off)
                        } else {
                            None
                        }
                    }
                    (FrameKind::Rows, FrameBound::Following(e)) => {
                        Some(p.saturating_add(offset_int(e)? as usize).min(n - 1))
                    }
                    (FrameKind::Groups, FrameBound::Preceding(e)) => {
                        let off = offset_int(e)? as usize;
                        if off <= group_ord[p] {
                            let g = group_ord[p] - off;
                            (0..n).rev().find(|&pos| group_ord[pos] == g)
                        } else {
                            None
                        }
                    }
                    (FrameKind::Groups, FrameBound::Following(e)) => {
                        let g = group_ord[p]
                            .saturating_add(offset_int(e)? as usize)
                            .min(group_count - 1);
                        (0..n).rev().find(|&pos| group_ord[pos] == g)
                    }
                    (FrameKind::Range, bound) => range_bound_pos(bound, false)?,
                    (_, FrameBound::UnboundedPreceding) => None,
                };
                let (Some(start), Some(end)) = (start_pos, end_pos) else {
                    return Ok(Vec::new());
                };
                if start > end {
                    return Ok(Vec::new());
                }
                let mut positions: Vec<usize> = (start..=end).collect();
                match frame.exclusion {
                    FrameExclusion::NoOthers => {}
                    FrameExclusion::CurrentRow => positions.retain(|&pos| pos != p),
                    FrameExclusion::Group => {
                        positions.retain(|&pos| group_ord[pos] != group_ord[p])
                    }
                    FrameExclusion::Ties => {
                        positions.retain(|&pos| pos == p || group_ord[pos] != group_ord[p])
                    }
                }
                Ok(positions)
            };
            // Argument value per position (for lag/lead/first/last).
            let arg_at = |p: usize| -> Result<Value> {
                if args.is_empty() {
                    return Ok(Value::Null);
                }
                let (rep, group) = &units[keyed[p].0];
                eval_resolved(
                    db,
                    txn,
                    catalog,
                    &args[0],
                    Some(rep),
                    group.as_deref(),
                    params,
                    pinned_revision,
                    sources,
                )
            };
            let mut rank = 1i64;
            let mut dense = 0i64;
            for p in 0..n {
                if p == 0 || peer_end[p - 1] < p {
                    rank = p as i64 + 1;
                    dense += 1;
                }
                let value = match name.as_str() {
                    "row_number" => Value::Int64(p as i64 + 1),
                    "rank" => Value::Int64(rank),
                    "dense_rank" => Value::Int64(dense),
                    "ntile" => {
                        if args.len() != 1 {
                            return Err(VaziError::invalid("ntile() takes one argument"));
                        }
                        let (rep, group) = &units[keyed[p].0];
                        let buckets = eval_resolved(
                            db,
                            txn,
                            catalog,
                            &args[0],
                            Some(rep),
                            group.as_deref(),
                            params,
                            pinned_revision,
                            sources,
                        )?;
                        let buckets = match buckets {
                            Value::Int64(x) if x > 0 => x as usize,
                            other => {
                                return Err(VaziError::invalid(format!(
                                    "ntile() argument must be a positive integer, got {other:?}"
                                )))
                            }
                        };
                        // Postgres distribution: earlier buckets get the
                        // remainder rows, one extra each.
                        let base = n / buckets;
                        let extra = n % buckets;
                        let big_rows = extra * (base + 1);
                        let bucket = if p < big_rows {
                            p / (base + 1)
                        } else {
                            extra + (p - big_rows).checked_div(base).unwrap_or(p - big_rows)
                        };
                        Value::Int64(bucket as i64 + 1)
                    }
                    "lag" | "lead" => {
                        if args.is_empty() || args.len() > 3 {
                            return Err(VaziError::invalid(format!(
                                "{name}() takes 1 to 3 arguments"
                            )));
                        }
                        let (rep, group) = &units[keyed[p].0];
                        let offset = if args.len() >= 2 {
                            match eval_resolved(
                                db,
                                txn,
                                catalog,
                                &args[1],
                                Some(rep),
                                group.as_deref(),
                                params,
                                pinned_revision,
                                sources,
                            )? {
                                Value::Int64(x) if x >= 0 => x as usize,
                                other => {
                                    return Err(VaziError::invalid(format!(
                                    "{name}() offset must be a non-negative integer, got {other:?}"
                                )))
                                }
                            }
                        } else {
                            1
                        };
                        let target = if name == "lag" {
                            p.checked_sub(offset)
                        } else {
                            p.checked_add(offset).filter(|t| *t < n)
                        };
                        match target {
                            Some(t) => arg_at(t)?,
                            None => {
                                if args.len() == 3 {
                                    eval_resolved(
                                        db,
                                        txn,
                                        catalog,
                                        &args[2],
                                        Some(rep),
                                        group.as_deref(),
                                        params,
                                        pinned_revision,
                                        sources,
                                    )?
                                } else {
                                    Value::Null
                                }
                            }
                        }
                    }
                    "first_value" | "last_value" | "nth_value" => {
                        if args.is_empty() || (name == "nth_value" && args.len() != 2) {
                            return Err(VaziError::invalid(format!("{name}() argument count")));
                        }
                        if frame.is_none() {
                            match name.as_str() {
                                "first_value" => arg_at(0)?,
                                // Default frame: LAST_VALUE is the last
                                // peer's value (Postgres semantics).
                                "last_value" => arg_at(peer_end[p])?,
                                _ => {
                                    // NTH_VALUE default frame matches
                                    // aggregates: whole partition, or
                                    // RANGE .. CURRENT ROW with ORDER BY.
                                    let frame_end = if order_by.is_empty() {
                                        n - 1
                                    } else {
                                        peer_end[p]
                                    };
                                    let nth = nth_value_arg(
                                        db,
                                        txn,
                                        catalog,
                                        &args[1],
                                        &units[keyed[p].0],
                                        params,
                                        pinned_revision,
                                        sources,
                                    )?;
                                    if nth >= 1 && nth <= frame_end + 1 {
                                        arg_at(nth - 1)?
                                    } else {
                                        Value::Null
                                    }
                                }
                            }
                        } else {
                            let (rep, group) = &units[keyed[p].0];
                            let positions = frame_positions(p, &|e| {
                                eval_resolved(
                                    db,
                                    txn,
                                    catalog,
                                    e,
                                    Some(rep),
                                    group.as_deref(),
                                    params,
                                    pinned_revision,
                                    sources,
                                )
                            })?;
                            match name.as_str() {
                                "first_value" => match positions.first() {
                                    Some(&pos) => arg_at(pos)?,
                                    None => Value::Null,
                                },
                                "last_value" => match positions.last() {
                                    Some(&pos) => arg_at(pos)?,
                                    None => Value::Null,
                                },
                                _ => {
                                    let nth = nth_value_arg(
                                        db,
                                        txn,
                                        catalog,
                                        &args[1],
                                        &units[keyed[p].0],
                                        params,
                                        pinned_revision,
                                        sources,
                                    )?;
                                    match positions.get(nth - 1) {
                                        Some(&pos) => arg_at(pos)?,
                                        None => Value::Null,
                                    }
                                }
                            }
                        }
                    }
                    _ if crate::parser::is_aggregate_name(name) => {
                        let frame_rows: Vec<CtxRow> = if frame.is_none() {
                            let frame_end = if order_by.is_empty() {
                                n - 1
                            } else {
                                peer_end[p]
                            };
                            keyed[..=frame_end]
                                .iter()
                                .map(|(i, _)| units[*i].0.clone())
                                .collect()
                        } else {
                            let (rep, group) = &units[keyed[p].0];
                            let positions = frame_positions(p, &|e| {
                                eval_resolved(
                                    db,
                                    txn,
                                    catalog,
                                    e,
                                    Some(rep),
                                    group.as_deref(),
                                    params,
                                    pinned_revision,
                                    sources,
                                )
                            })?;
                            positions
                                .iter()
                                .map(|&pos| units[keyed[pos].0].0.clone())
                                .collect()
                        };
                        eval_func(name, args, *star, None, Some(&frame_rows), params)?
                    }
                    other => {
                        return Err(VaziError::invalid(format!(
                            "{other} is not a supported window function"
                        )))
                    }
                };
                per_row[keyed[p].0].insert(expr_string(window), value);
            }
        }
    }
    Ok(per_row)
}

thread_local! {
    /// SET strict_group_by = true (session option; default off keeps
    /// the historical lenient grouping). Set by the session executor.
    static STRICT_GROUP_BY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub fn set_strict_group_by(on: bool) {
    STRICT_GROUP_BY.with(|c| c.set(on));
}

pub fn strict_group_by() -> bool {
    STRICT_GROUP_BY.with(|c| c.get())
}

/// Column references that are NOT inside an aggregate or window
/// function (those are evaluated per-group / per-partition).
fn bare_column_refs(expr: &Expr, out: &mut Vec<(Option<String>, String)>) {
    match expr {
        Expr::Func { name, .. } if crate::parser::is_aggregate_name(name) => {}
        Expr::Window { .. } => {}
        Expr::Column { qualifier, name } => out.push((qualifier.clone(), name.clone())),
        Expr::Literal(_) | Expr::Param(_) | Expr::Default => {}
        Expr::Unary { expr, .. }
        | Expr::IsNull { expr, .. }
        | Expr::IsBool { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Collate { expr, .. }
        | Expr::AtTimeZone { expr, .. } => bare_column_refs(expr, out),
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
        }
        | Expr::Like {
            expr: left,
            pattern: right,
            ..
        }
        | Expr::JsonOp {
            expr: left,
            path: right,
            ..
        } => {
            bare_column_refs(left, out);
            bare_column_refs(right, out);
        }
        Expr::In { expr, list, .. } => {
            bare_column_refs(expr, out);
            for e in list {
                bare_column_refs(e, out);
            }
        }
        Expr::Between { expr, lo, hi, .. } => {
            bare_column_refs(expr, out);
            bare_column_refs(lo, out);
            bare_column_refs(hi, out);
        }
        Expr::Func { args, .. } => {
            for a in args {
                bare_column_refs(a, out);
            }
        }
        Expr::ArrayLiteral(items) => {
            for a in items {
                bare_column_refs(a, out);
            }
        }
        Expr::Case {
            operand,
            whens,
            else_,
        } => {
            if let Some(e) = operand {
                bare_column_refs(e, out);
            }
            for (a, b) in whens {
                bare_column_refs(a, out);
                bare_column_refs(b, out);
            }
            if let Some(e) = else_ {
                bare_column_refs(e, out);
            }
        }
        Expr::InSubquery { expr, .. } => bare_column_refs(expr, out),
        Expr::Subquery(_) | Expr::Exists(_) => {}
    }
}

pub fn execute_select(
    db: &VaziDb,
    txn: TxnId,
    catalog: &Catalog,
    select: &SelectStmt,
    params: &[Value],
    pinned_revision: Option<RevisionId>,
) -> Result<(QueryResult, ExecStats)> {
    execute_select_env(
        db,
        txn,
        catalog,
        select,
        params,
        pinned_revision,
        &Sources::new(),
        0,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn execute_select_env(
    db: &VaziDb,
    txn: TxnId,
    catalog: &Catalog,
    select: &SelectStmt,
    params: &[Value],
    pinned_revision: Option<RevisionId>,
    inherited: &Sources,
    depth: usize,
) -> Result<(QueryResult, ExecStats)> {
    if depth > 16 {
        return Err(VaziError::invalid("view/CTE/subquery nesting too deep"));
    }
    // Materialise CTEs (later CTEs may reference earlier ones).
    let mut sources = inherited.clone();
    for cte in &select.ctes {
        let materialized = if cte.recursive {
            execute_recursive_cte(
                db,
                txn,
                catalog,
                cte,
                params,
                pinned_revision,
                &sources,
                depth,
            )?
        } else {
            let (result, _) = execute_select_env(
                db,
                txn,
                catalog,
                &cte.select,
                params,
                pinned_revision,
                &sources,
                depth + 1,
            )?;
            let columns = match &cte.columns {
                Some(cols) => {
                    if cols.len() != result.columns.len() {
                        return Err(VaziError::invalid(format!(
                            "CTE {} declares {} columns but its query returns {}",
                            cte.name,
                            cols.len(),
                            result.columns.len()
                        )));
                    }
                    cols.clone()
                }
                None => dedup_columns(&result.columns),
            };
            Materialized {
                columns,
                rows: result.rows,
                label: "CTE".into(),
            }
        };
        sources.insert(cte.name.clone(), materialized);
    }
    if select.unions.is_empty() {
        let mut core = select.clone();
        core.ctes = Vec::new();
        return execute_select_core(
            db,
            txn,
            catalog,
            &core,
            params,
            pinned_revision,
            &sources,
            depth,
        );
    }
    // Set operations: INTERSECT binds tighter than UNION/EXCEPT
    // (Postgres precedence); UNION/EXCEPT apply left to right. Each
    // part executes without the outer ORDER BY/LIMIT.
    let mut left = select.clone();
    left.ctes = Vec::new();
    left.unions = Vec::new();
    let order_by = std::mem::take(&mut left.order_by);
    let limit = left.limit.take();
    let offset = left.offset.take();
    let (first_result, mut stats) = execute_select_core(
        db,
        txn,
        catalog,
        &left,
        params,
        pinned_revision,
        &sources,
        depth,
    )?;
    // Group into terms separated by UNION/EXCEPT; INTERSECT chains
    // fold into the current term.
    let mut terms: Vec<(Option<(SetOp, bool)>, QueryResult)> = vec![(None, first_result)];
    for (op, all, part) in &select.unions {
        let (part_result, part_stats) = execute_select_env(
            db,
            txn,
            catalog,
            part,
            params,
            pinned_revision,
            &sources,
            depth + 1,
        )?;
        stats.scans.extend(part_stats.scans);
        if part_result.columns.len() != terms[0].1.columns.len() {
            return Err(VaziError::invalid(format!(
                "{} column count mismatch: {} vs {}",
                match op {
                    SetOp::Union => "UNION",
                    SetOp::Intersect => "INTERSECT",
                    SetOp::Except => "EXCEPT",
                },
                terms[0].1.columns.len(),
                part_result.columns.len()
            )));
        }
        if *op == SetOp::Intersect {
            let current = &mut terms.last_mut().unwrap().1;
            current.rows =
                intersect_rows(std::mem::take(&mut current.rows), part_result.rows, *all);
        } else {
            terms.push((Some((*op, *all)), part_result));
        }
    }
    let mut result = terms.remove(0).1;
    for (op_all, term) in terms {
        let (op, all) = op_all.unwrap();
        result.rows = match (op, all) {
            (SetOp::Union, true) => {
                let mut rows = result.rows;
                rows.extend(term.rows);
                rows
            }
            (SetOp::Union, false) => {
                let mut seen = std::collections::HashSet::new();
                let mut rows: Vec<Vec<Value>> = Vec::new();
                for row in result.rows.into_iter().chain(term.rows) {
                    if seen.insert(row_key(&row)) {
                        rows.push(row);
                    }
                }
                rows
            }
            (SetOp::Except, all) => except_rows(result.rows, term.rows, all),
            (SetOp::Intersect, _) => unreachable!("intersect folded into terms"),
        };
    }
    // Outer ORDER BY / LIMIT / OFFSET over the combined result.
    if !order_by.is_empty() {
        let columns = result.columns.clone();
        let mut keyed: Vec<(Vec<Value>, Vec<Value>)> = Vec::new();
        for row in result.rows {
            let ctx = CtxRow {
                cols: columns
                    .iter()
                    .zip(row.iter())
                    .map(|(name, value)| ColVal {
                        qualifier: Arc::from(""),
                        name: Arc::from(name.as_str()),
                        value: value.clone(),
                    })
                    .collect(),
            };
            let mut keys = Vec::new();
            for (expr, _, _) in &order_by {
                let key = match expr {
                    Expr::Literal(Value::Int64(n)) if *n >= 1 && (*n as usize) <= row.len() => {
                        row[*n as usize - 1].clone()
                    }
                    other => eval_resolved(
                        db,
                        txn,
                        catalog,
                        other,
                        Some(&ctx),
                        None,
                        params,
                        pinned_revision,
                        &sources,
                    )?,
                };
                keys.push(key);
            }
            keyed.push((keys, row));
        }
        let mut sort_err: Option<VaziError> = None;
        keyed.sort_by(|a, b| {
            for (i, (_, asc, nf)) in order_by.iter().enumerate() {
                match compare_for_sort(&a.0[i], &b.0[i], *asc, *nf) {
                    Ok(Ordering::Equal) => continue,
                    Ok(ord) => return ord,
                    Err(e) => {
                        if sort_err.is_none() {
                            sort_err = Some(e);
                        }
                        return Ordering::Equal;
                    }
                }
            }
            Ordering::Equal
        });
        if let Some(e) = sort_err {
            return Err(e);
        }
        result.rows = keyed.into_iter().map(|(_, r)| r).collect();
    }
    let offset_n = match &offset {
        Some(e) => eval(e, None, None, params)
            .ok()
            .and_then(|v| match v {
                Value::Int64(n) if n >= 0 => Some(n as usize),
                _ => None,
            })
            .unwrap_or(0),
        None => 0,
    };
    if offset_n > 0 {
        result.rows = result.rows.into_iter().skip(offset_n).collect();
    }
    if let Some(e) = &limit {
        if let Ok(Value::Int64(n)) = eval(e, None, None, params) {
            if n >= 0 {
                result.rows.truncate(n as usize);
            }
        }
    }
    result.rows_affected = result.rows.len() as u64;
    stats.rows_returned = result.rows.len();
    Ok((result, stats))
}

/// INTERSECT [ALL]: distinct keeps one copy of rows present in both;
/// ALL keeps min(count_left, count_right) copies (multiset).
fn intersect_rows(left: Vec<Vec<Value>>, right: Vec<Vec<Value>>, all: bool) -> Vec<Vec<Value>> {
    let mut right_counts: HashMap<Vec<u8>, usize> = HashMap::new();
    for row in &right {
        *right_counts.entry(row_key(row)).or_default() += 1;
    }
    let mut out = Vec::new();
    let mut emitted: HashMap<Vec<u8>, usize> = HashMap::new();
    for row in left {
        let key = row_key(&row);
        let available = right_counts.get(&key).copied().unwrap_or(0);
        let used = emitted.entry(key).or_default();
        let limit = if all { available } else { available.min(1) };
        if *used < limit {
            *used += 1;
            out.push(row);
        }
    }
    out
}

/// EXCEPT [ALL]: distinct removes every left row present in right
/// (and dedups left); ALL removes one copy per right occurrence.
fn except_rows(left: Vec<Vec<Value>>, right: Vec<Vec<Value>>, all: bool) -> Vec<Vec<Value>> {
    let mut right_counts: HashMap<Vec<u8>, usize> = HashMap::new();
    for row in &right {
        *right_counts.entry(row_key(row)).or_default() += 1;
    }
    let mut out = Vec::new();
    if all {
        for row in left {
            let key = row_key(&row);
            match right_counts.get_mut(&key) {
                Some(count) if *count > 0 => *count -= 1,
                _ => out.push(row),
            }
        }
    } else {
        let mut seen = std::collections::HashSet::new();
        for row in left {
            let key = row_key(&row);
            if !right_counts.contains_key(&key) && seen.insert(key) {
                out.push(row);
            }
        }
    }
    out
}

fn row_key(row: &[Value]) -> Vec<u8> {
    let mut key = Vec::new();
    for v in row {
        let c = canonical_key(v);
        key.extend_from_slice(&(c.len() as u32).to_le_bytes());
        key.extend_from_slice(&c);
    }
    key
}

fn dedup_columns(columns: &[String]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for c in columns {
        if out.iter().any(|x| x.eq_ignore_ascii_case(c)) {
            let mut n = 2;
            loop {
                let candidate = format!("{c}_{n}");
                if !out.iter().any(|x| x.eq_ignore_ascii_case(&candidate)) {
                    out.push(candidate);
                    break;
                }
                n += 1;
            }
        } else {
            out.push(c.clone());
        }
    }
    out
}

/// Cost-based join order for the two-table INNER JOIN case: scan
/// the smaller estimated input first. Only with ANALYZE statistics
/// (or materialised sources) for both sides, never for NATURAL or
/// outer joins, and never when `SELECT *` would change column
/// order. Multi-table join order is left as written (hash build
/// side selection still applies per join); see docs/QUERY_ENGINE.md.
pub(crate) fn should_swap_join(select: &SelectStmt, plans: &[TablePlan]) -> bool {
    if plans.len() != 2 || select.joins.len() != 1 {
        return false;
    }
    let join = &select.joins[0];
    if join.kind != JoinKind::Inner || join.natural || select.locking.is_some() {
        return false;
    }
    if select
        .projections
        .iter()
        .any(|p| matches!(p, Projection::Star(_)))
    {
        return false;
    }
    let est = |plan: &TablePlan| -> Option<f64> {
        if let Some(est) = &plan.estimate {
            Some(est.est_rows)
        } else {
            plan.source.as_ref().map(|src| src.rows.len() as f64)
        }
    };
    match (est(&plans[0]), est(&plans[1])) {
        (Some(left), Some(right)) => right < left,
        _ => false,
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_select_core(
    db: &VaziDb,
    txn: TxnId,
    catalog: &Catalog,
    select: &SelectStmt,
    params: &[Value],
    pinned_revision: Option<RevisionId>,
    inherited: &Sources,
    depth: usize,
) -> Result<(QueryResult, ExecStats)> {
    // A real SELECT (including views/subqueries inside UPDATE/DELETE)
    // sees rows through SELECT policies; only the write target scan
    // uses UPDATE/DELETE policies (see scan_for_write_alias).
    let prev_rls_command = crate::advanced::set_rls_command("select");
    let result = execute_select_core_inner(
        db,
        txn,
        catalog,
        select,
        params,
        pinned_revision,
        inherited,
        depth,
    );
    crate::advanced::restore_rls_command(prev_rls_command);
    result
}

#[allow(clippy::too_many_arguments)]
fn execute_select_core_inner(
    db: &VaziDb,
    txn: TxnId,
    catalog: &Catalog,
    select: &SelectStmt,
    params: &[Value],
    pinned_revision: Option<RevisionId>,
    inherited: &Sources,
    depth: usize,
) -> Result<(QueryResult, ExecStats)> {
    // Expand views referenced by FROM/JOIN into materialised sources.
    let mut sources = inherited.clone();
    let mut refs = vec![select.from.clone()];
    for j in &select.joins {
        refs.push(j.table.clone());
    }
    for r in &refs {
        if r.name.is_empty()
            || catalog.table(&r.name).is_some()
            || sources.keys().any(|k| k.eq_ignore_ascii_case(&r.name))
        {
            continue;
        }
        if let Some(view) = catalog.view(&r.name) {
            let stmts = crate::parser::parse_all(&view.sql)?;
            let view_select = match stmts.into_iter().next() {
                Some(crate::parser::Statement::Select(s)) => *s,
                _ => return Err(VaziError::internal("stored view is not a SELECT")),
            };
            let (result, _) = execute_select_env(
                db,
                txn,
                catalog,
                &view_select,
                params,
                pinned_revision,
                &sources,
                depth + 1,
            )?;
            sources.insert(
                r.name.clone(),
                Materialized {
                    columns: dedup_columns(&result.columns),
                    rows: result.rows,
                    label: "View".into(),
                },
            );
        }
    }
    // Expand graph/vector set-returning functions (they need db/txn
    // access and apply RLS to the tables they scan).
    for r in &refs {
        if r.func_args.is_some()
            && matches!(
                r.name.as_str(),
                "graph_traverse" | "vector_search" | "vector_search_ann"
            )
            && !sources.keys().any(|k| k.eq_ignore_ascii_case(&r.name))
        {
            if let Some(materialized) =
                crate::advanced::materialize_table_srf(db, txn, catalog, r, params)
            {
                sources.insert(r.name.clone(), materialized?);
            }
        }
    }
    let mut plans = build_plans_with_sources(catalog, select, params, &sources)?;
    let mut stats = ExecStats::default();
    if should_swap_join(select, &plans) {
        plans.swap(0, 1);
    }

    // COUNT(*) fast path: a bare `SELECT COUNT(*) FROM t` (optional
    // alias) over one real table with no filter/join/group/order/
    // limit is answered from MVCC version metadata, fetching no
    // row payloads. The scan path materialised every record plus a
    // context row per row; at 10M rows that spike on top of the
    // reopen metadata killed the 2026-12-21 GitHub verify step
    // (Bench run #4). Every condition that could change the count
    // keeps the general path: WHERE/RLS predicates land in
    // plan.pushed, views/CTEs/SRFs in plan.source, time travel in
    // as_of_*, locking in select.locking. A pinned schema revision
    // does not change how many rows exist (projection rewrites
    // fields, not row existence), but the compat read check that
    // scan_plan performs is replicated below. Grants were already
    // checked at statement level.
    let bare_count_star = select.ctes.is_empty()
        && select.unions.is_empty()
        && !select.distinct
        && select.joins.is_empty()
        && select.where_.is_none()
        && select.group_by.is_empty()
        && select.grouping_sets.is_none()
        && select.having.is_none()
        && select.order_by.is_empty()
        && select.limit.is_none()
        && select.offset.is_none()
        && select.as_of_revision.is_none()
        && select.as_of_timestamp_micros.is_none()
        && select.locking.is_none()
        && plans.len() == 1
        && plans[0].source.is_none()
        && plans[0].pushed.is_empty()
        && matches!(
            select.projections.as_slice(),
            [Projection::Expr(
                Expr::Func {
                    name,
                    args,
                    star: true,
                    distinct: false,
                    filter: None,
                    agg_order,
                },
                _
            )] if name == "count" && args.is_empty() && agg_order.is_empty()
        );
    if bare_count_star {
        let plan = &plans[0];
        // Same compat read gate as scan_plan.
        let compat = db.compat_snapshot();
        let canonical = compat.effective_canonical(db.active_revision_id());
        if let Some(rev) = pinned_revision.or(canonical) {
            crate::compat::check_read(&compat, plan.table.id, &plan.table.name, rev)?;
        }
        let count = db.engine().count_visible(txn, plan.table.id)?;
        stats.scans.push(ScanStat {
            alias: plan.alias.clone(),
            table: plan.table.name.clone(),
            access: format!("Metadata Count on {}", plan.table.name),
            examined: count as usize,
            returned: 1,
            pushed: Vec::new(),
            pruned: plan.pruned.clone(),
        });
        stats.rows_returned = 1;
        return Ok((
            QueryResult {
                columns: vec![projection_name(&select.projections[0])],
                rows: vec![vec![Value::Int64(count as i64)]],
                rows_affected: 1,
                message: String::new(),
            },
            stats,
        ));
    }

    // Base scan + joins.
    let (base_rows, stat) = scan_plan(db, txn, &plans[0], params, pinned_revision)?;
    stats.scans.push(stat);

    // Parallel execution for eligible single-table scans at/above the
    // row threshold (see crate::parallel for the exact contract).
    // Everything else continues on the serial path below, unchanged.
    if select.joins.is_empty() && crate::parallel::eligible(select) {
        let parallel_cfg = crate::parallel::current();
        if parallel_cfg.enabled()
            && !base_rows.is_empty()
            && base_rows.len() >= parallel_cfg.min_rows
        {
            let (projected, columns, groups, parallel_stats) = crate::parallel::execute_parallel(
                select,
                &plans[0],
                base_rows,
                params,
                parallel_cfg,
            )?;
            stats.groups = groups;
            stats.parallel = Some(parallel_stats);
            let result = finish_projected(select, projected, columns, params, &mut stats)?;
            return Ok((result, stats));
        }
        stats.parallel_note = Some(if !parallel_cfg.enabled() {
            format!(
                "Parallel execution: serial (parallel_workers={})",
                parallel_cfg.workers
            )
        } else {
            format!(
                "Parallel execution: serial (scanned_rows={} < parallel_min_rows={})",
                base_rows.len(),
                parallel_cfg.min_rows
            )
        });
    }
    // Vectorized columnar-chunk aggregate path (single table,
    // when the parallel executor above did not take the query;
    // narrow shape, exact row-path semantics; see crate::vectorized).
    if select.joins.is_empty() {
        if let Some(outcome) = crate::vectorized::try_execute(select, &plans[0], &base_rows, params)
        {
            let (projected, columns, groups, vec_stats) = outcome?;
            stats.groups = groups;
            stats.vectorized = Some(vec_stats);
            let result = finish_projected(select, projected, columns, params, &mut stats)?;
            return Ok((result, stats));
        }
    }

    let mut rows: Vec<CtxRow> = base_rows
        .iter()
        .map(|(_, rec)| materialize(&plans[0], rec))
        .collect();
    let base_row_ids: Vec<u64> = base_rows.iter().map(|(id, _)| *id).collect();
    let mut left_aliases = vec![plans[0].alias.clone()];

    // NATURAL JOIN: equality on every column name common to the left
    // side and the joined table; no common columns = cross join.
    // (USING was already rewritten to equalities by the parser; both
    // copies of the joined columns remain visible, documented.)
    let mut joins = select.joins.clone();
    for (join_idx, join) in joins.iter_mut().enumerate() {
        if join.natural {
            let right_plan = &plans[join_idx + 1];
            let mut conds: Vec<Expr> = Vec::new();
            for col in right_plan.table.active_columns() {
                for left_plan in &plans[..=join_idx] {
                    if left_plan.table.column(&col.name).is_some() {
                        conds.push(Expr::Binary {
                            op: BinaryOp::Eq,
                            left: Box::new(Expr::Column {
                                qualifier: Some(left_plan.alias.clone()),
                                name: col.name.clone(),
                            }),
                            right: Box::new(Expr::Column {
                                qualifier: Some(right_plan.alias.clone()),
                                name: col.name.clone(),
                            }),
                        });
                        break;
                    }
                }
            }
            join.on = conds
                .into_iter()
                .reduce(|a, b| Expr::Binary {
                    op: BinaryOp::And,
                    left: Box::new(a),
                    right: Box::new(b),
                })
                .unwrap_or(Expr::Literal(Value::Bool(true)));
        }
    }

    for (join_idx, join) in joins.iter().enumerate() {
        let plan = &plans[join_idx + 1];
        let (right_rows, stat) = scan_plan(db, txn, plan, params, pinned_revision)?;
        stats.scans.push(stat);
        let right_ctx: Vec<CtxRow> = right_rows
            .iter()
            .map(|(_, rec)| materialize(plan, rec))
            .collect();

        // Hash join when ON contains an equality between the two sides.
        let mut conj = Vec::new();
        conjuncts(&join.on, &mut conj);
        let mut hash_pair: Option<(Expr, Expr)> = None;
        for c in &conj {
            if let Expr::Binary {
                op: BinaryOp::Eq,
                left,
                right,
            } = c
            {
                let side = |e: &Expr| -> Option<bool> {
                    // true = right table only, false = left side only
                    let mut refs_out = Vec::new();
                    e.column_refs(&mut refs_out);
                    if refs_out.is_empty() {
                        return None;
                    }
                    let mut all_right = true;
                    let mut all_left = true;
                    for (q, n) in &refs_out {
                        match q {
                            Some(q) if q.eq_ignore_ascii_case(&plan.alias) => all_left = false,
                            Some(q) if left_aliases.iter().any(|a| a.eq_ignore_ascii_case(q)) => {
                                all_right = false
                            }
                            _ => {
                                // Unqualified: resolve by column ownership.
                                if plan.table.column(n).is_some() {
                                    all_left = false;
                                } else {
                                    all_right = false;
                                }
                            }
                        }
                    }
                    if all_right {
                        Some(true)
                    } else if all_left {
                        Some(false)
                    } else {
                        None
                    }
                };
                match (side(left), side(right)) {
                    (Some(false), Some(true)) => {
                        hash_pair = Some(((**left).clone(), (**right).clone()));
                        break;
                    }
                    (Some(true), Some(false)) => {
                        hash_pair = Some(((**right).clone(), (**left).clone()));
                        break;
                    }
                    _ => {}
                }
            }
        }

        let null_right = null_row(plan);
        let null_left = CtxRow {
            cols: plans[..=join_idx]
                .iter()
                .flat_map(|plan| null_row(plan).cols)
                .collect(),
        };
        let mut joined = Vec::new();
        let mut matched_right = vec![false; right_ctx.len()];
        if let Some((left_key, right_key)) =
            hash_pair.filter(|_| matches!(join.kind, JoinKind::Inner | JoinKind::Left))
        {
            // Parallel partitioned hash join for large pure inputs,
            // and build-side selection by actual cardinality for
            // inner joins (build the much smaller left input, probe
            // right, restore serial order by index tags). Plain
            // column keys only for the swap, so error precedence is
            // unchanged. Anything else keeps the serial hash join
            // below (subqueries/volatile functions included).
            let parallel_cfg = crate::parallel::current();
            let pure = crate::parallel::expr_is_pure(&left_key)
                && crate::parallel::expr_is_pure(&right_key)
                && crate::parallel::expr_is_pure(&join.on);
            let plain_keys =
                matches!(left_key, Expr::Column { .. }) && matches!(right_key, Expr::Column { .. });
            let build_left = pure
                && plain_keys
                && join.kind == JoinKind::Inner
                && rows.len() >= 64
                && right_ctx.len() >= rows.len().saturating_mul(4);
            let parallel_join = pure
                && parallel_cfg.enabled()
                && rows.len() + right_ctx.len() >= parallel_cfg.min_rows;
            if pure {
                // Pure expressions take the fast hash-join path even
                // serially (plain eval, no subquery resolution);
                // workers=1 keeps it single-threaded. Non-pure
                // expressions keep the serial resolving path below.
                let workers = if parallel_join {
                    parallel_cfg.effective_workers()
                } else {
                    1
                };
                stats.join_methods.push(format!(
                    "Hash Join ({:?}) on {} [build={} probe_rows={} build_rows={} workers={}]",
                    join.kind,
                    expr_string(&join.on),
                    if build_left { "left" } else { "right" },
                    if build_left {
                        right_ctx.len()
                    } else {
                        rows.len()
                    },
                    if build_left {
                        rows.len()
                    } else {
                        right_ctx.len()
                    },
                    workers
                ));
                joined = crate::parallel::hash_join(
                    &rows,
                    &right_ctx,
                    &left_key,
                    &right_key,
                    &join.on,
                    join.kind == JoinKind::Left,
                    &null_right,
                    params,
                    workers,
                    build_left,
                )?;
            } else {
                stats.join_methods.push(format!(
                    "Hash Join ({:?}) on {}",
                    join.kind,
                    expr_string(&join.on)
                ));
                let mut hash: HashMap<Vec<u8>, Vec<usize>> = HashMap::new();
                for (i, r) in right_ctx.iter().enumerate() {
                    let k = eval_resolved(
                        db,
                        txn,
                        catalog,
                        &right_key,
                        Some(r),
                        None,
                        params,
                        pinned_revision,
                        &sources,
                    )?;
                    if k != Value::Null {
                        hash.entry(canonical_key(&k)).or_default().push(i);
                    }
                }
                for l in &rows {
                    let k = eval_resolved(
                        db,
                        txn,
                        catalog,
                        &left_key,
                        Some(l),
                        None,
                        params,
                        pinned_revision,
                        &sources,
                    )?;
                    let mut matched = false;
                    if k != Value::Null {
                        if let Some(idxs) = hash.get(&canonical_key(&k)) {
                            for &i in idxs {
                                let mut combined = l.clone();
                                combined.cols.extend(right_ctx[i].cols.clone());
                                if truthy(&eval_resolved(
                                    db,
                                    txn,
                                    catalog,
                                    &join.on,
                                    Some(&combined),
                                    None,
                                    params,
                                    pinned_revision,
                                    &sources,
                                )?)? == Some(true)
                                {
                                    matched = true;
                                    joined.push(combined);
                                }
                            }
                        }
                    }
                    if !matched && join.kind == JoinKind::Left {
                        let mut combined = l.clone();
                        combined.cols.extend(null_right.cols.clone());
                        joined.push(combined);
                    }
                }
            }
        } else {
            stats.join_methods.push(format!(
                "Nested Loop Join ({:?}) on {}",
                join.kind,
                expr_string(&join.on)
            ));
            for l in &rows {
                let mut matched = false;
                for (ri, r) in right_ctx.iter().enumerate() {
                    let mut combined = l.clone();
                    combined.cols.extend(r.cols.clone());
                    if truthy(&eval_resolved(
                        db,
                        txn,
                        catalog,
                        &join.on,
                        Some(&combined),
                        None,
                        params,
                        pinned_revision,
                        &sources,
                    )?)? == Some(true)
                    {
                        matched = true;
                        matched_right[ri] = true;
                        joined.push(combined);
                    }
                }
                if !matched && matches!(join.kind, JoinKind::Left | JoinKind::Full) {
                    let mut combined = l.clone();
                    combined.cols.extend(null_right.cols.clone());
                    joined.push(combined);
                }
            }
            if matches!(join.kind, JoinKind::Right | JoinKind::Full) {
                for (ri, r) in right_ctx.iter().enumerate() {
                    if !matched_right[ri] {
                        let mut combined = null_left.clone();
                        combined.cols.extend(r.cols.clone());
                        joined.push(combined);
                    }
                }
            }
        }
        stats.join_rows = joined.len();
        rows = joined;
        left_aliases.push(plan.alias.clone());
    }

    // WHERE (full predicate; pushed parts were already applied at scans).
    let mut row_ids: Vec<u64> = if select.joins.is_empty() {
        base_row_ids
    } else {
        Vec::new()
    };
    if let Some(where_) = &select.where_ {
        let mut filtered = Vec::new();
        let mut filtered_ids = Vec::new();
        for (i, row) in rows.into_iter().enumerate() {
            if truthy(&eval_resolved(
                db,
                txn,
                catalog,
                where_,
                Some(&row),
                None,
                params,
                pinned_revision,
                &sources,
            )?)? == Some(true)
            {
                filtered.push(row);
                if i < row_ids.len() {
                    filtered_ids.push(row_ids[i]);
                }
            }
        }
        rows = filtered;
        row_ids = filtered_ids;
    }

    // SELECT ... FOR UPDATE / FOR SHARE: real row locks held by this
    // transaction until commit/rollback (see VaziDb lock registry).
    // Restricted to a single real base table without grouping,
    // aggregates, windows or DISTINCT; anything else errors rather
    // than pretending to lock.
    let mut locking_applied = false;
    if let Some(locking) = &select.locking {
        if !select.joins.is_empty()
            || plans[0].source.is_some()
            || select.from.name.is_empty()
            || !select.group_by.is_empty()
            || select.grouping_sets.is_some()
            || select.having.is_some()
            || select.distinct
            || select.projections.iter().any(|p| match p {
                Projection::Expr(e, _) => e.is_aggregate() || e.has_window(),
                _ => false,
            })
        {
            return Err(VaziError::invalid(
                "FOR UPDATE/FOR SHARE requires a single base table without joins, grouping, aggregates, windows or DISTINCT",
            ));
        }
        if !locking.of.is_empty()
            && !locking.of.iter().any(|n| {
                n.eq_ignore_ascii_case(&plans[0].alias)
                    || n.eq_ignore_ascii_case(&plans[0].table.name)
            })
        {
            return Err(VaziError::invalid(format!(
                "FOR UPDATE OF {} does not name the FROM table {}",
                locking.of.join(", "),
                plans[0].table.name
            )));
        }
        // Candidate order = ORDER BY, then OFFSET, then lock rows
        // until LIMIT is satisfied (SKIP LOCKED skips contended rows,
        // the queue pattern). Without SKIP LOCKED a contended row is
        // an immediate error (engine-wide no-wait policy).
        let mut candidates: Vec<(Vec<Value>, CtxRow, u64)> = Vec::new();
        for (row, id) in rows.into_iter().zip(row_ids.iter()) {
            let mut keys = Vec::new();
            for (expr, _, _) in &select.order_by {
                keys.push(match expr {
                    Expr::Literal(Value::Int64(n))
                        if *n >= 1 && (*n as usize) <= select.projections.len() =>
                    {
                        match &select.projections[*n as usize - 1] {
                            Projection::Expr(e, _) => eval_resolved(
                                db,
                                txn,
                                catalog,
                                e,
                                Some(&row),
                                None,
                                params,
                                pinned_revision,
                                &sources,
                            )?,
                            _ => Value::Null,
                        }
                    }
                    other => eval_resolved(
                        db,
                        txn,
                        catalog,
                        other,
                        Some(&row),
                        None,
                        params,
                        pinned_revision,
                        &sources,
                    )?,
                });
            }
            candidates.push((keys, row, *id));
        }
        let mut sort_err: Option<VaziError> = None;
        candidates.sort_by(|a, b| {
            for (i, (_, asc, nf)) in select.order_by.iter().enumerate() {
                match compare_for_sort(&a.0[i], &b.0[i], *asc, *nf) {
                    Ok(Ordering::Equal) => continue,
                    Ok(ord) => return ord,
                    Err(e) => {
                        if sort_err.is_none() {
                            sort_err = Some(e);
                        }
                        return Ordering::Equal;
                    }
                }
            }
            Ordering::Equal
        });
        if let Some(e) = sort_err {
            return Err(e);
        }
        let offset_n = match &select.offset {
            Some(e) => eval_usize(e, params, "OFFSET")?,
            None => 0,
        };
        let limit_n = match &select.limit {
            Some(e) => Some(eval_usize(e, params, "LIMIT")?),
            None => None,
        };
        let mut locked_rows = Vec::new();
        for (_, row, id) in candidates.into_iter().skip(offset_n) {
            if limit_n.map(|l| locked_rows.len() >= l).unwrap_or(false) {
                break;
            }
            let acquired = db.acquire_row_lock(
                txn,
                plans[0].table.id,
                id,
                locking.mode,
                locking.wait == LockWait::SkipLocked,
            )?;
            if acquired {
                locked_rows.push(row);
            }
        }
        rows = locked_rows;
        locking_applied = true;
    }

    // Grouping / aggregation.
    let has_aggregate = select.projections.iter().any(|p| match p {
        Projection::Expr(e, _) => e.is_aggregate(),
        _ => false,
    }) || select
        .having
        .as_ref()
        .map(|h| h.is_aggregate())
        .unwrap_or(false);
    let grouped = !select.group_by.is_empty() || has_aggregate;

    // Units: (representative row, group rows if grouped)
    let mut units: Vec<(CtxRow, Option<Vec<CtxRow>>)> = Vec::new();
    if grouped {
        if strict_group_by() {
            // Opt-in strictness: bare columns in projections/HAVING/
            // ORDER BY must be grouped. Default stays lenient.
            let mut grouped_refs: Vec<(Option<String>, String)> = Vec::new();
            for g in &select.group_by {
                g.column_refs(&mut grouped_refs);
            }
            let aliases: Vec<String> = select
                .projections
                .iter()
                .filter_map(|p| match p {
                    Projection::Expr(_, Some(a)) => Some(a.clone()),
                    _ => None,
                })
                .collect();
            let check_expr = |expr: &Expr, allow_alias: bool| -> Result<()> {
                let mut refs_out = Vec::new();
                bare_column_refs(expr, &mut refs_out);
                for (qualifier, name) in refs_out {
                    if allow_alias
                        && qualifier.is_none()
                        && aliases.iter().any(|a| a.eq_ignore_ascii_case(&name))
                    {
                        continue;
                    }
                    let grouped = grouped_refs.iter().any(|(gq, gn)| {
                        gn.eq_ignore_ascii_case(&name)
                            && match (qualifier.as_deref(), gq.as_deref()) {
                                (Some(q), Some(g)) => q.eq_ignore_ascii_case(g),
                                _ => true,
                            }
                    });
                    if !grouped {
                        return Err(VaziError::invalid(format!(
                            "column {name} must appear in the GROUP BY clause or be used in an aggregate function (strict_group_by is on)"
                        )));
                    }
                }
                Ok(())
            };
            for p in &select.projections {
                if let Projection::Expr(e, _) = p {
                    check_expr(e, false)?;
                }
            }
            if let Some(h) = &select.having {
                check_expr(h, true)?;
            }
            for (e, _, _) in &select.order_by {
                if !matches!(e, Expr::Literal(Value::Int64(_))) {
                    check_expr(e, true)?;
                }
            }
        }
        let sets: Vec<Vec<Expr>> = match &select.grouping_sets {
            Some(sets) => sets.clone(),
            None => vec![select.group_by.clone()],
        };
        let mut rows = rows;
        for (set_idx, set) in sets.iter().enumerate() {
            // Move rows into groups on the last grouping set instead
            // of cloning every row; earlier sets clone (rare).
            let set_rows: Vec<CtxRow> = if set_idx + 1 == sets.len() {
                std::mem::take(&mut rows)
            } else {
                rows.clone()
            };
            if set.is_empty() && select.grouping_sets.is_none() {
                // Plain aggregate without GROUP BY: one unit even when
                // the input is empty (COUNT(*) = 0).
                stats.groups += 1;
                let rep = set_rows.first().cloned().unwrap_or_default();
                units.push((rep, Some(set_rows)));
                continue;
            }
            let mut order: Vec<Vec<u8>> = Vec::new();
            let mut groups: HashMap<Vec<u8>, Vec<CtxRow>> = HashMap::new();
            if set.is_empty() {
                // Grand-total set: one group even for empty input.
                order.push(Vec::new());
                groups.insert(Vec::new(), Vec::new());
            }
            for row in set_rows {
                let mut key = Vec::new();
                for g in set {
                    let v = eval_resolved(
                        db,
                        txn,
                        catalog,
                        g,
                        Some(&row),
                        None,
                        params,
                        pinned_revision,
                        &sources,
                    )?;
                    key.extend_from_slice(&canonical_key(&v));
                    key.push(0xFF);
                }
                if !groups.contains_key(&key) {
                    order.push(key.clone());
                }
                groups.entry(key).or_default().push(row);
            }
            stats.groups += order.len();
            // Columns not referenced by this grouping set read as NULL
            // in the representative row (GROUPING SETS semantics).
            let mut set_refs: Vec<(Option<String>, String)> = Vec::new();
            for g in set {
                g.column_refs(&mut set_refs);
            }
            for key in order {
                let group_rows = groups.remove(&key).unwrap();
                let mut rep = group_rows.first().cloned().unwrap_or_default();
                if select.grouping_sets.is_some() {
                    for col in rep.cols.iter_mut() {
                        let kept = set_refs.iter().any(|(q, n)| {
                            n.eq_ignore_ascii_case(&col.name)
                                && q.as_deref()
                                    .map(|q| q.eq_ignore_ascii_case(&col.qualifier))
                                    .unwrap_or(true)
                        });
                        if !kept {
                            col.value = Value::Null;
                        }
                    }
                }
                units.push((rep, Some(group_rows)));
            }
        }
        if let Some(having) = &select.having {
            let mut kept = Vec::new();
            for (rep, group) in units {
                let v = eval_resolved(
                    db,
                    txn,
                    catalog,
                    having,
                    Some(&rep),
                    group.as_deref(),
                    params,
                    pinned_revision,
                    &sources,
                )?;
                if truthy(&v)? == Some(true) {
                    kept.push((rep, group));
                }
            }
            units = kept;
        }
    } else {
        units = rows.into_iter().map(|r| (r, None)).collect();
    }

    // Projection + sort keys.
    let (columns, aliases) = projection_columns(select, &plans);

    // Phase C window functions: computed over the units (post
    // WHERE/GROUP/HAVING), substituted as literals during projection.
    let windows = collect_windows(select);
    let window_values = if windows.is_empty() {
        Vec::new()
    } else {
        compute_windows(
            db,
            txn,
            catalog,
            &windows,
            &units,
            params,
            pinned_revision,
            &sources,
        )?
    };
    let empty_window_values: HashMap<String, Value> = HashMap::new();

    let mut projected: Vec<(Vec<Value>, Vec<Value>)> = Vec::new(); // (sort keys, row)
    for (unit_idx, (rep, group)) in units.iter().enumerate() {
        let row_windows = window_values.get(unit_idx).unwrap_or(&empty_window_values);
        let eval_fn = |e: &Expr, r: Option<&CtxRow>, g: Option<&[CtxRow]>| {
            eval_resolved(db, txn, catalog, e, r, g, params, pinned_revision, &sources)
        };
        projected.push(project_unit(
            select,
            &plans,
            &aliases,
            rep,
            group.as_deref(),
            row_windows,
            &eval_fn,
        )?);
    }

    let result = if locking_applied {
        let mut cleared = select.clone();
        cleared.order_by = Vec::new();
        cleared.limit = None;
        cleared.offset = None;
        finish_projected(&cleared, projected, columns, params, &mut stats)?
    } else {
        finish_projected(select, projected, columns, params, &mut stats)?
    };
    Ok((result, stats))
}

/// Serial tail shared by the serial and parallel executors: stable
/// ORDER BY, DISTINCT, OFFSET, LIMIT. Parallel chunk outputs are
/// merged in original row order before this runs, so the stable sort
/// produces exactly the serial result.
fn finish_projected(
    select: &SelectStmt,
    mut projected: ProjectedRows,
    columns: Vec<String>,
    params: &[Value],
    stats: &mut ExecStats,
) -> Result<QueryResult> {
    // ORDER BY (stable; ASC nulls last, DESC nulls first, like Postgres).
    if !select.order_by.is_empty() {
        let mut sort_err: Option<VaziError> = None;
        projected.sort_by(|a, b| {
            for (i, (_, asc, nf)) in select.order_by.iter().enumerate() {
                match compare_for_sort(&a.0[i], &b.0[i], *asc, *nf) {
                    Ok(Ordering::Equal) => continue,
                    Ok(ord) => return ord,
                    Err(e) => {
                        if sort_err.is_none() {
                            sort_err = Some(e);
                        }
                        return Ordering::Equal;
                    }
                }
            }
            Ordering::Equal
        });
        if let Some(e) = sort_err {
            return Err(e);
        }
    }

    let mut out_rows: Vec<Vec<Value>> = projected.into_iter().map(|(_, r)| r).collect();

    if select.distinct {
        let mut seen = std::collections::HashSet::new();
        out_rows.retain(|row| {
            let key: Vec<u8> = row
                .iter()
                .flat_map(|v| {
                    let mut k = canonical_key(v);
                    k.push(0xFF);
                    k
                })
                .collect();
            seen.insert(key)
        });
    }

    let offset = match &select.offset {
        Some(e) => eval_usize(e, params, "OFFSET")?,
        None => 0,
    };
    if offset > 0 {
        out_rows = out_rows.into_iter().skip(offset).collect();
    }
    if let Some(limit_expr) = &select.limit {
        let limit = eval_usize(limit_expr, params, "LIMIT")?;
        out_rows.truncate(limit);
    }

    stats.rows_returned = out_rows.len();
    Ok(QueryResult {
        columns,
        rows_affected: out_rows.len() as u64,
        rows: out_rows,
        message: String::new(),
    })
}

fn eval_usize(expr: &Expr, params: &[Value], what: &str) -> Result<usize> {
    let v = eval(expr, None, None, params)?;
    match v {
        Value::Int64(n) if n >= 0 => Ok(n as usize),
        Value::Int32(n) if n >= 0 => Ok(n as usize),
        other => Err(VaziError::invalid(format!(
            "{what} must be a non-negative integer, got {other:?}"
        ))),
    }
}

/// Render the planned execution tree for EXPLAIN.
pub fn explain_select(catalog: &Catalog, select: &SelectStmt, params: &[Value]) -> Result<String> {
    // CTE/view sources are materialised at execution; EXPLAIN shows the
    // core plan with synthetic sources for them.
    let mut sources = Sources::new();
    for cte in &select.ctes {
        sources.insert(
            cte.name.clone(),
            Materialized {
                columns: Vec::new(),
                rows: Vec::new(),
                label: "CTE".into(),
            },
        );
    }
    let mut refs = vec![select.from.clone()];
    for j in &select.joins {
        refs.push(j.table.clone());
    }
    for r in &refs {
        if catalog.table(&r.name).is_none() {
            if let Some(view) = catalog.view(&r.name) {
                sources.insert(
                    r.name.clone(),
                    Materialized {
                        columns: view.columns.clone(),
                        rows: Vec::new(),
                        label: "View".into(),
                    },
                );
            }
        }
    }
    let mut plans = build_plans_with_sources(catalog, select, params, &sources)?;
    let join_swapped = should_swap_join(select, &plans);
    if join_swapped {
        plans.swap(0, 1);
    }
    // Vectorized aggregate path takes precedence at execution.
    let vectorized_planned = select.joins.is_empty()
        && plans.len() == 1
        && crate::vectorized::eligible(select, &plans[0], params);
    // Parallel plan: shown when the query is eligible and workers are
    // configured, unless ANALYZE statistics prove the table is below
    // the row threshold (then the serial plan below is the real one).
    // Without statistics the choice is made at execution time from
    // the actual scanned row count, and the plan says so.
    let parallel_cfg = crate::parallel::current();
    let estimated_rows = if plans.len() == 1 {
        catalog
            .table_stats
            .iter()
            .find(|st| st.table_id == plans[0].table.id)
            .map(|st| st.row_count)
    } else {
        None
    };
    let parallel_planned = select.joins.is_empty()
        && crate::parallel::eligible(select)
        && parallel_cfg.enabled()
        && estimated_rows
            .map(|rows| rows as usize >= parallel_cfg.min_rows)
            .unwrap_or(true);
    let mut lines = Vec::new();
    if select.limit.is_some() {
        lines.push(format!(
            "Limit {}",
            select.limit.as_ref().map(expr_string).unwrap_or_default()
        ));
    }
    if !select.order_by.is_empty() {
        lines.push(format!(
            "Sort by {}",
            select
                .order_by
                .iter()
                .map(|(e, asc, _)| format!(
                    "{} {}",
                    expr_string(e),
                    if *asc { "ASC" } else { "DESC" }
                ))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    if select.distinct {
        lines.push("Distinct".into());
    }
    if !select.group_by.is_empty() {
        if parallel_planned {
            lines.push(format!(
                "Partial GroupAggregate by {} (per-worker) -> Finalize GroupAggregate",
                select
                    .group_by
                    .iter()
                    .map(expr_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        } else {
            lines.push(format!(
                "GroupAggregate by {}",
                select
                    .group_by
                    .iter()
                    .map(expr_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        if let Some(h) = &select.having {
            lines.push(format!("  Having: {}", expr_string(h)));
        }
    } else if parallel_planned
        && select.projections.iter().any(|p| match p {
            Projection::Expr(e, _) => e.is_aggregate(),
            _ => false,
        })
    {
        lines.push("Partial Aggregate (per-worker) -> Finalize Aggregate".to_string());
    }
    if let Some(w) = &select.where_ {
        lines.push(format!("Filter: {}", expr_string(w)));
    }
    for join in &select.joins {
        lines.push(format!(
            "Join ({:?}) on {} [hash if equality key, else nested loop]",
            join.kind,
            expr_string(&join.on)
        ));
    }
    if plans.len() == 2 && select.joins.len() == 1 {
        let est = |plan: &TablePlan| {
            plan.estimate
                .as_ref()
                .map(|e| format!("{:.1}", e.est_rows))
                .unwrap_or_else(|| "?".to_string())
        };
        lines.push(format!(
            "Join order{}: {} (est rows {}) -> {} (est rows {})",
            if join_swapped {
                " (cost-based, smaller input first)"
            } else {
                ""
            },
            plans[0].alias,
            est(&plans[0]),
            plans[1].alias,
            est(&plans[1])
        ));
    }
    if vectorized_planned {
        lines.push(format!(
            "Vectorized Aggregate (columnar chunks of {}, serial below {} rows; parallel executor takes precedence at/above parallel_min_rows; row-path fallback otherwise)",
            crate::vectorized::CHUNK_ROWS,
            crate::vectorized::current().min_rows
        ));
    }
    if parallel_planned {
        lines.push(format!(
            "Gather Merge (deterministic chunk order, workers={})",
            parallel_cfg.effective_workers()
        ));
    }
    for (plan_idx, plan) in plans.iter().enumerate() {
        let scan_line = match &plan.index {
            Some((idx, _, desc)) => {
                // Index-only when every needed column is in the index
                // (key + INCLUDE) or is the primary key.
                let covered: std::collections::HashSet<_> = idx
                    .field_ids
                    .iter()
                    .chain(idx.include_field_ids.iter())
                    .copied()
                    .collect();
                let index_only = plan
                    .needed
                    .iter()
                    .all(|col| covered.contains(&col.field_id) || col.primary_key);
                format!(
                    "{} using {} on {} as {} ({desc})",
                    if index_only {
                        "Index Only Scan"
                    } else {
                        "Index Scan"
                    },
                    idx.name,
                    plan.table.name,
                    plan.alias
                )
            }
            None => match &plan.source {
                Some(src) => format!(
                    "{} Scan on {} as {}",
                    src.label, plan.table.name, plan.alias
                ),
                None => format!("Seq Scan on {} as {}", plan.table.name, plan.alias),
            },
        };
        if parallel_planned && plan_idx == 0 {
            lines.push(format!(
                "Parallel {} (workers={}, parallel_min_rows={}; serial below threshold)",
                scan_line,
                parallel_cfg.effective_workers(),
                parallel_cfg.min_rows
            ));
        } else {
            lines.push(scan_line);
        }
        if !plan.pushed.is_empty() {
            lines.push(format!(
                "  Pushed predicates: {}",
                plan.pushed
                    .iter()
                    .map(expr_string)
                    .collect::<Vec<_>>()
                    .join(" AND ")
            ));
        }
        if !plan.pruned.is_empty() {
            lines.push(format!(
                "  Projection pruning: skipped columns [{}]",
                plan.pruned.join(", ")
            ));
        }
        // Cost estimate from ANALYZE statistics when available.
        if let Some(est) = &plan.estimate {
            let cost = match est.index_cost {
                Some(index_cost) if plan.index.is_some() => {
                    format!("cost seq={:.1} index={:.1}", est.seq_cost, index_cost)
                }
                Some(index_cost) => format!(
                    "cost seq={:.1} index={:.1} (index rejected by cost)",
                    est.seq_cost, index_cost
                ),
                None => format!("cost seq={:.1}", est.seq_cost),
            };
            lines.push(format!(
                "  Estimated rows: {:.1} (table rows {}, ANALYZE stats; {})",
                est.est_rows,
                est.table_rows.unwrap_or(0),
                cost
            ));
        }
    }
    Ok(lines.join("\n"))
}

/// UTC offset (micros) for a named zone at a UTC instant. Covers the
/// zones VAZI documents, with DST rules for Egypt/EU/US; unknown zones
/// are an error, never a silent UTC fallback.
pub fn zone_offset_micros(zone: &str, utc_micros: i64) -> Result<i64> {
    const HOUR: i64 = 3_600_000_000;
    // Days since epoch -> (year, month, day, weekday) civil conversion.
    let days = utc_micros.div_euclid(86_400_000_000);
    let (year, month, day) = {
        let z = days + 719_468;
        let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
        let doe = z - era * 146_097;
        let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
        let y = yoe + era * 400;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let d = doy - (153 * mp + 2) / 5 + 1;
        let m = if mp < 10 { mp + 3 } else { mp - 9 };
        (if m <= 2 { y + 1 } else { y }, m, d)
    };
    let _ = year;
    // nth/last weekday helpers via day-of-month bounds (approximate DST
    // transition days; transitions occur at night, date-level is enough
    // for wall-clock conversion away from the transition hour).
    let eu_dst =
        (month > 3 && month < 10) || (month == 3 && day >= 25) || (month == 10 && day < 25);
    let us_dst = (month > 3 && month < 11) || (month == 3 && day >= 8) || (month == 11 && day < 1);
    let eg_dst =
        (month > 4 && month < 10) || (month == 4 && day >= 24) || (month == 10 && day < 29);
    let hours = match zone {
        "UTC" | "Etc/UTC" | "GMT" => 0,
        "Africa/Cairo" => {
            if eg_dst {
                3
            } else {
                2
            }
        }
        "Asia/Riyadh" | "Asia/Qatar" | "Asia/Kuwait" => 3,
        "Asia/Dubai" | "Asia/Muscat" => 4,
        "Asia/Karachi" => 5,
        "Asia/Dhaka" => 6,
        "Asia/Bangkok" | "Asia/Jakarta" => 7,
        "Asia/Shanghai" | "Asia/Singapore" | "Asia/Manila" => 8,
        "Asia/Tokyo" | "Asia/Seoul" => 9,
        "Europe/London" => {
            if eu_dst {
                1
            } else {
                0
            }
        }
        "Europe/Paris" | "Europe/Berlin" | "Europe/Madrid" | "Europe/Rome" => {
            if eu_dst {
                2
            } else {
                1
            }
        }
        "Europe/Istanbul" | "Europe/Moscow" => 3,
        "America/New_York" | "America/Toronto" => {
            if us_dst {
                -4
            } else {
                -5
            }
        }
        "America/Chicago" => {
            if us_dst {
                -5
            } else {
                -6
            }
        }
        "America/Denver" => {
            if us_dst {
                -6
            } else {
                -7
            }
        }
        "America/Los_Angeles" => {
            if us_dst {
                -7
            } else {
                -8
            }
        }
        "America/Sao_Paulo" => -3,
        "Australia/Sydney" => 10,
        "Pacific/Auckland" => 12,
        other => {
            return Err(VaziError::invalid(format!(
                "unknown time zone {other} (see docs/PHASE_F.md for supported zones)"
            )))
        }
    };
    Ok(hours * HOUR)
}
