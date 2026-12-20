//! Planner + executor for SELECT: index selection, predicate pushdown,
//! projection pruning, nested-loop / hash joins, grouping/aggregates,
//! sorting, DISTINCT, LIMIT/OFFSET, and EXPLAIN plan rendering with
//! measured execution statistics.

use crate::parser::{BinaryOp, Expr, JoinKind, Projection, SelectStmt, UnaryOp};
use crate::value::{
    compare_values, format_value, gen_uuid, json_extract_value, like_match, now_timestamp,
    parse_json_path, JsonStep,
};
use crate::{QueryResult, VaziDb};
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use vazi_catalog::{Catalog, ColumnDef, IndexDef as CatIndex, TableDef};
use vazi_core::{ErrorCode, Result, RevisionId, TxnId, VaziError};
use vazi_txn::{canonical_key, IndexBounds};
use vazi_types::{
    convert_quantity, Decimal, Interval, Quantity, Record, Timestamp, Timestamptz, Value,
};

#[derive(Debug, Clone)]
pub struct ColVal {
    pub qualifier: String,
    pub name: String,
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
        Expr::Column { qualifier, name } => match qualifier {
            Some(q) => format!("{q}.{name}"),
            None => name.clone(),
        },
        Expr::Unary { op, expr } => match op {
            UnaryOp::Neg => format!("(-{})", expr_string(expr)),
            UnaryOp::Not => format!("(NOT {})", expr_string(expr)),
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
        } => format!(
            "({} {}LIKE {})",
            expr_string(expr),
            if *negated { "NOT " } else { "" },
            expr_string(pattern)
        ),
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
        Expr::Func { name, args, star } => {
            if *star {
                format!("{name}(*)")
            } else {
                format!(
                    "{name}({})",
                    args.iter().map(expr_string).collect::<Vec<_>>().join(", ")
                )
            }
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
                        .map(|(e, asc)| format!(
                            "{}{}",
                            expr_string(e),
                            if *asc { "" } else { " DESC" }
                        ))
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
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
        out.push_str(&format!(" FROM {}", select.from.name));
        if select.from.alias != select.from.name {
            out.push_str(&format!(" AS {}", select.from.alias));
        }
        for join in &select.joins {
            out.push_str(&format!(
                " {} JOIN {}",
                match join.kind {
                    JoinKind::Inner => "INNER",
                    JoinKind::Left => "LEFT",
                },
                join.table.name
            ));
            if join.table.alias != join.table.name {
                out.push_str(&format!(" AS {}", join.table.alias));
            }
            out.push_str(&format!(" ON {}", expr_string(&join.on)));
        }
    }
    if let Some(w) = &select.where_ {
        out.push_str(&format!(" WHERE {}", expr_string(w)));
    }
    if !select.group_by.is_empty() {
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
    for (all, part) in &select.unions {
        out.push_str(if *all { " UNION ALL " } else { " UNION " });
        out.push_str(&select_to_sql(part));
    }
    if !select.order_by.is_empty() {
        out.push_str(&format!(
            " ORDER BY {}",
            select
                .order_by
                .iter()
                .map(|(e, asc)| format!("{}{}", expr_string(e), if *asc { "" } else { " DESC" }))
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
                        months: -iv.months,
                        micros: -iv.micros,
                    })),
                    Value::Length(q) => Ok(Value::Length(neg_quantity(q))),
                    Value::Weight(q) => Ok(Value::Weight(neg_quantity(q))),
                    Value::Temperature(q) => Ok(Value::Temperature(neg_quantity(q))),
                    Value::Duration(q) => Ok(Value::Duration(neg_quantity(q))),
                    Value::Decimal(d) => Ok(Value::Decimal(Decimal {
                        scaled: -d.scaled,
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
        } => {
            let v = eval(expr, row, group, params)?;
            let p = eval(pattern, row, group, params)?;
            match (&v, &p) {
                (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                _ => Ok(Value::Bool(
                    like_match(&format_value(&v), &format_value(&p)) != *negated,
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
        Expr::Func { name, args, star } => eval_func(name, args, *star, row, group, params),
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

fn neg_quantity(q: Quantity) -> Quantity {
    Quantity {
        amount: Decimal {
            scaled: -q.amount.scaled,
            scale: q.amount.scale,
        },
        unit: q.unit,
    }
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
            _ => Ok(Value::Text(format!(
                "{}{}",
                format_value(&l),
                format_value(&r)
            ))),
        },
        BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => {
            arithmetic(op, &l, &r)
        }
        BinaryOp::And | BinaryOp::Or => unreachable!(),
    }
}

fn arithmetic(op: BinaryOp, l: &Value, r: &Value) -> Result<Value> {
    if *l == Value::Null || *r == Value::Null {
        return Ok(Value::Null);
    }
    // Interval / temporal arithmetic.
    match (l, r) {
        (Value::Interval(a), Value::Interval(b)) => {
            return Ok(Value::Interval(match op {
                BinaryOp::Add => Interval {
                    months: a.months + b.months,
                    micros: a.micros + b.micros,
                },
                BinaryOp::Sub => Interval {
                    months: a.months - b.months,
                    micros: a.micros - b.micros,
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
            let sign = if op == BinaryOp::Add { 1 } else { -1 };
            // Months are approximated as 30 days for timestamp arithmetic
            // (documented; interval storage keeps months exact).
            let delta = iv.micros + iv.months as i64 * 30 * 86_400_000_000;
            return Ok(Value::Timestamp(Timestamp(t.0 + sign * delta)));
        }
        (Value::Timestamptz(t), Value::Interval(iv))
            if matches!(op, BinaryOp::Add | BinaryOp::Sub) =>
        {
            let sign = if op == BinaryOp::Add { 1 } else { -1 };
            let delta = iv.micros + iv.months as i64 * 30 * 86_400_000_000;
            return Ok(Value::Timestamptz(Timestamptz {
                micros_utc: t.micros_utc + sign * delta,
                offset_minutes: t.offset_minutes,
            }));
        }
        (Value::Timestamp(a), Value::Timestamp(b)) if op == BinaryOp::Sub => {
            return Ok(Value::Interval(Interval {
                months: 0,
                micros: a.0 - b.0,
            }));
        }
        (Value::Timestamptz(a), Value::Timestamptz(b)) if op == BinaryOp::Sub => {
            return Ok(Value::Interval(Interval {
                months: 0,
                micros: a.micros_utc - b.micros_utc,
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
        let sa = a.amount.scaled * 10i128.pow((scale - a.amount.scale) as u32);
        let sb = b_amount.scaled * 10i128.pow((scale - b_amount.scale) as u32);
        return Ok(wrap_quantity(
            dim_a,
            Quantity {
                amount: Decimal {
                    scaled: if op == BinaryOp::Add {
                        sa + sb
                    } else {
                        sa - sb
                    },
                    scale,
                },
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
            BinaryOp::Add => a.minor + b.minor,
            BinaryOp::Sub => a.minor - b.minor,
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
            let out = match op {
                BinaryOp::Add | BinaryOp::Sub => {
                    let scale = a.scale.max(b.scale);
                    let sa = a.scaled * 10i128.pow((scale - a.scale) as u32);
                    let sb = b.scaled * 10i128.pow((scale - b.scale) as u32);
                    Decimal {
                        scaled: if op == BinaryOp::Add {
                            sa + sb
                        } else {
                            sa - sb
                        },
                        scale,
                    }
                }
                BinaryOp::Mul => Decimal {
                    scaled: a.scaled * b.scaled,
                    scale: a.scale + b.scale,
                },
                BinaryOp::Div => {
                    if b.scaled == 0 {
                        return Err(VaziError::invalid("division by zero"));
                    }
                    // Result scale 6.
                    let scale = 6u8;
                    let numerator = a.scaled * 10i128.pow((b.scale + scale) as u32);
                    let denominator = b.scaled * 10i128.pow(a.scale as u32);
                    Decimal {
                        scaled: numerator / denominator,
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

fn eval_func(
    name: &str,
    args: &[Expr],
    star: bool,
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
    match name {
        "count" | "sum" | "avg" | "min" | "max" => {
            let group = group.ok_or_else(|| {
                VaziError::invalid(format!("aggregate {name}() used outside aggregation"))
            })?;
            if name == "count" && star {
                return Ok(Value::Int64(group.len() as i64));
            }
            if args.len() != 1 {
                return Err(VaziError::invalid(format!("{name}() takes one argument")));
            }
            let mut values = Vec::new();
            for r in group {
                let v = eval(&args[0], Some(r), None, params)?;
                if v != Value::Null {
                    values.push(v);
                }
            }
            match name {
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
                _ => unreachable!(),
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
                    Value::Int64(x) => Value::Int64(x.abs()),
                    Value::Int32(x) => Value::Int64((x as i64).abs()),
                    Value::Float64(x) => Value::Float64(x.abs()),
                    Value::Float32(x) => Value::Float32(x.abs()),
                    Value::Decimal(d) => Value::Decimal(Decimal {
                        scaled: d.scaled.abs(),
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
        other => Err(VaziError::invalid(format!("unknown function {other}()"))),
    }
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
    for (e, _) in &select.order_by {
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
                Expr::Func { args, .. } => {
                    for a in args {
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
                    ..
                } => {
                    for a in args.iter().chain(partition_by) {
                        shallow_refs(a, out);
                    }
                    for (a, _) in order_by {
                        shallow_refs(a, out);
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
                Expr::Subquery(_) | Expr::Exists(_) | Expr::Literal(_) | Expr::Param(_) => {}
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
        for (e, _) in &select.order_by {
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
        let pushed: Vec<Expr> = where_conjuncts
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

        // Index selection: best scoring usable conjunct.
        let mut best: Option<(i32, CatIndex, IndexBounds, String)> = None;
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
                    // never used for plain column scans.
                    if idx.predicate_sql.is_some() || idx.expression_sql.is_some() {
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
                    if best.as_ref().map(|(s, _, _, _)| score > *s).unwrap_or(true) {
                        best = Some((score, idx.clone(), bounds, desc));
                    }
                }
            }
        }
        // Combine a second range bound on the same column when present.
        let index = best.map(|(_, idx, bounds, desc)| (idx, bounds, desc));

        let active = table.active_columns();
        let need_all = star_all || star_aliases.iter().any(|a| a.eq_ignore_ascii_case(alias));
        let needed: Vec<ColumnDef> = if need_all {
            active.iter().map(|c| (*c).clone()).collect()
        } else {
            let fields = needed_fields.get(alias).cloned().unwrap_or_default();
            active
                .iter()
                .filter(|c| fields.contains(&c.field_id))
                .map(|c| (*c).clone())
                .collect()
        };
        let pruned: Vec<String> = active
            .iter()
            .filter(|c| !needed.iter().any(|n| n.field_id == c.field_id))
            .map(|c| c.name.clone())
            .collect();
        plans.push(TablePlan {
            table: table.clone(),
            alias: alias.clone(),
            index,
            pushed,
            needed,
            pruned,
            source: plan_sources[plan_idx].clone(),
        });
    }
    Ok(plans)
}

/// Row context for evaluating expressions against a stored record.
pub fn row_ctx(table: &vazi_catalog::TableDef, record: &Record) -> CtxRow {
    CtxRow {
        cols: table
            .active_columns()
            .iter()
            .map(|col| ColVal {
                qualifier: table.name.clone(),
                name: col.name.clone(),
                value: record.get(col.field_id).cloned().unwrap_or(Value::Null),
            })
            .collect(),
    }
}

pub fn materialize(plan: &TablePlan, record: &Record) -> CtxRow {
    let cols = plan
        .needed
        .iter()
        .map(|col| ColVal {
            qualifier: plan.alias.clone(),
            name: col.name.clone(),
            value: record
                .get(col.field_id)
                .cloned()
                .or_else(|| col.default.clone())
                .unwrap_or(Value::Null),
        })
        .collect();
    CtxRow { cols }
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
        let mut out = Vec::new();
        for (i, row) in source.rows.iter().enumerate() {
            let mut record = Record::new();
            for (col, value) in plan.table.columns.iter().zip(row.iter()) {
                record.fields.insert(col.field_id, value.clone());
            }
            if !plan.pushed.is_empty() {
                let ctx = materialize(plan, &record);
                let catalog = db.effective_catalog(pinned_revision);
                let mut keep = true;
                for pred in &plan.pushed {
                    let resolved = resolve_subqueries(
                        db,
                        txn,
                        &catalog,
                        pred,
                        Some(&ctx),
                        params,
                        pinned_revision,
                        &Sources::new(),
                        0,
                    )?;
                    if truthy(&eval(&resolved, Some(&ctx), None, params)?)? != Some(true) {
                        keep = false;
                        break;
                    }
                }
                if !keep {
                    continue;
                }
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
    let snapshot = engine.snapshot_seq(txn)?;
    let mut stat = ScanStat {
        alias: plan.alias.clone(),
        table: plan.table.name.clone(),
        access: String::new(),
        examined: 0,
        returned: 0,
        pushed: plan.pushed.iter().map(expr_string).collect(),
        pruned: plan.pruned.clone(),
    };
    let mut rows_map: BTreeMap<u64, Record> = BTreeMap::new();
    // The B+Tree reflects latest committed state; it can only serve a
    // snapshot that is still current. Older snapshots fall back to a
    // sequential MVCC scan (correctness over speed, shown in EXPLAIN).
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
    let index_usable =
        plan.index.is_some() && snapshot >= engine.commit_seq() && !index_field_projected;
    if index_usable {
        let (idx, bounds, desc) = plan.index.as_ref().unwrap();
        let (rows, examined) = engine.index_scan(txn, idx.id, bounds)?;
        stat.examined = examined;
        stat.access = format!(
            "Index Scan using {} on {} ({desc})",
            idx.name, plan.table.name
        );
        for (row_id, record) in rows {
            rows_map.insert(row_id, record);
        }
        // Union own uncommitted writes (not in the tree yet).
        for (row_id, record) in engine.own_writes(txn, plan.table.id)? {
            stat.examined += 1;
            match record {
                Some(r) => {
                    rows_map.insert(row_id, r);
                }
                None => {
                    rows_map.remove(&row_id);
                }
            }
        }
    } else {
        if let Some((idx, _, _)) = &plan.index {
            stat.access = format!(
                "Seq Scan on {} (index {} not usable: {})",
                plan.table.name,
                idx.name,
                if needs_projection {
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
        for (row_id, record) in rows {
            rows_map.insert(row_id, record);
        }
    }
    // Phase 6 projection: canonical stored form -> pinned revision form.
    if needs_projection {
        let (session, canon) = (session_revision.unwrap(), canonical.unwrap());
        let cfg = crate::parallel::current();
        if cfg.enabled() && rows_map.len() >= cfg.min_rows {
            // Parallel revision projection; order and first error
            // match the serial loop (BTreeMap iteration order).
            let items: Vec<(u64, Record)> = rows_map.into_iter().collect();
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
            let mut projected = BTreeMap::new();
            for result in results {
                let (row_id, record) = result?;
                projected.insert(row_id, record);
            }
            rows_map = projected;
        } else {
            let mut projected = BTreeMap::new();
            for (row_id, record) in rows_map {
                projected.insert(
                    row_id,
                    crate::compat::project_row(
                        &compat,
                        plan.table.id,
                        &record,
                        canon,
                        session,
                        crate::compat::ProjectionMode::Read,
                    )?,
                );
            }
            rows_map = projected;
        }
        stat.access = format!(
            "{} + revision projection rev {} -> rev {}",
            stat.access, canon.0, session.0
        );
    }
    // Apply pushed predicates (parallel for large pure scans).
    let cfg = crate::parallel::current();
    if cfg.enabled()
        && rows_map.len() >= cfg.min_rows
        && !plan.pushed.is_empty()
        && plan.pushed.iter().all(crate::parallel::expr_is_pure)
    {
        let items: Vec<(u64, Record)> = rows_map.into_iter().collect();
        let out = parallel_filter_pushed(plan, items, params)
            .expect("parallel filter preconditions checked above")?;
        stat.returned = out.len();
        return Ok((out, stat));
    }
    let mut out = Vec::new();
    for (row_id, record) in rows_map {
        if !plan.pushed.is_empty() {
            let ctx = materialize(plan, &record);
            let catalog = db.effective_catalog(pinned_revision);
            let mut keep = true;
            for pred in &plan.pushed {
                let resolved = resolve_subqueries(
                    db,
                    txn,
                    &catalog,
                    pred,
                    Some(&ctx),
                    params,
                    pinned_revision,
                    &Sources::new(),
                    0,
                )?;
                if truthy(&eval(&resolved, Some(&ctx), None, params)?)? != Some(true) {
                    keep = false;
                    break;
                }
            }
            if !keep {
                continue;
            }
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
    for (expr, _) in &select.order_by {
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
        | Expr::Cast { expr, .. }
        | Expr::Collate { expr, .. }
        | Expr::AtTimeZone { expr, .. } => expr_has_subquery(expr),
        Expr::Binary { left, right, .. } => expr_has_subquery(left) || expr_has_subquery(right),
        Expr::In { expr, list, .. } => {
            expr_has_subquery(expr) || list.iter().any(expr_has_subquery)
        }
        Expr::Like { expr, pattern, .. } => expr_has_subquery(expr) || expr_has_subquery(pattern),
        Expr::Between { expr, lo, hi, .. } => {
            expr_has_subquery(expr) || expr_has_subquery(lo) || expr_has_subquery(hi)
        }
        Expr::Func { args, .. } | Expr::ArrayLiteral(args) => args.iter().any(expr_has_subquery),
        Expr::Window {
            args,
            partition_by,
            order_by,
            ..
        } => {
            args.iter().any(expr_has_subquery)
                || partition_by.iter().any(expr_has_subquery)
                || order_by.iter().any(|(e, _)| expr_has_subquery(e))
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
        Expr::Literal(_) | Expr::Param(_) | Expr::Column { .. } => false,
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
        } => Expr::Like {
            expr: Box::new(rec(expr)?),
            pattern: Box::new(rec(pattern)?),
            negated: *negated,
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
        Expr::Func { name, args, star } => Expr::Func {
            name: name.clone(),
            args: args.iter().map(&rec).collect::<Result<Vec<_>>>()?,
            star: *star,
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
            } => Expr::Like {
                expr: Box::new(subst_expr(expr, outer, own_columns, own_aliases)),
                pattern: Box::new(subst_expr(pattern, outer, own_columns, own_aliases)),
                negated: *negated,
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
            Expr::Func { name, args, star } => Expr::Func {
                name: name.clone(),
                args: args
                    .iter()
                    .map(|e| subst_expr(e, outer, own_columns, own_aliases))
                    .collect(),
                star: *star,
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
            .map(|(e, asc)| (subst_expr(e, outer, own_columns, own_aliases), *asc))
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
    let (all, recursive_part) = &body.unions[0];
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
            | Expr::Cast { expr, .. }
            | Expr::Collate { expr, .. }
            | Expr::AtTimeZone { expr, .. } => walk(expr, out),
            Expr::Binary { left, right, .. } => {
                walk(left, out);
                walk(right, out);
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
            Expr::Func { args, .. } | Expr::ArrayLiteral(args) => {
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
    for (e, _) in &select.order_by {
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
        } => Expr::Like {
            expr: Box::new(substitute_windows(expr, values)),
            pattern: Box::new(substitute_windows(pattern, values)),
            negated: *negated,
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
        Expr::Func { name, args, star } => Expr::Func {
            name: name.clone(),
            args: args.iter().map(|e| substitute_windows(e, values)).collect(),
            star: *star,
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
fn compare_window_keys(a: &[Value], b: &[Value], dirs: &[bool]) -> Result<Ordering> {
    for (i, asc) in dirs.iter().enumerate() {
        let (x, y) = (&a[i], &b[i]);
        let ord = match (x == &Value::Null, y == &Value::Null) {
            (true, true) => Ordering::Equal,
            (true, false) => {
                if *asc {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (false, true) => {
                if *asc {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (false, false) => match compare_values(x, y)? {
                Some(o) => {
                    if *asc {
                        o
                    } else {
                        o.reverse()
                    }
                }
                None => Ordering::Equal,
            },
        };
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
/// COUNT/SUM/AVG/MIN/MAX as window functions. Aggregate frame is the
/// Postgres default: whole partition without OVER ORDER BY; with ORDER
/// BY, RANGE UNBOUNDED PRECEDING .. CURRENT ROW including peers (rows
/// whose ORDER BY keys are equal). Explicit frames are rejected by the
/// parser, never silently ignored.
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
        let dirs: Vec<bool> = order_by.iter().map(|(_, asc)| *asc).collect();
        for partition in partitions {
            // Order keys per unit in this partition.
            let mut keyed: Vec<(usize, Vec<Value>)> = Vec::new();
            for &i in &partition {
                let (rep, group) = &units[i];
                let mut keys = Vec::new();
                for (e, _) in order_by {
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
            keyed.sort_by(|a, b| match compare_window_keys(&a.1, &b.1, &dirs) {
                Ok(o) => o,
                Err(e) => {
                    if sort_err.is_none() {
                        sort_err = Some(e);
                    }
                    Ordering::Equal
                }
            });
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
                    && compare_window_keys(&keyed[end + 1].1, &keyed[pos].1, &dirs)?
                        == Ordering::Equal
                {
                    end += 1;
                }
                for slot in peer_end.iter_mut().take(end + 1).skip(pos) {
                    *slot = end;
                }
                pos = end + 1;
            }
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
                        } else if p + offset < n {
                            Some(p + offset)
                        } else {
                            None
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
                    "first_value" => arg_at(0)?,
                    // With the default frame, LAST_VALUE is the last peer's
                    // value (Postgres semantics), not the partition's last.
                    "last_value" => arg_at(peer_end[p])?,
                    "count" | "sum" | "avg" | "min" | "max" => {
                        let frame_end = if order_by.is_empty() {
                            n - 1
                        } else {
                            peer_end[p]
                        };
                        let frame: Vec<CtxRow> = keyed[..=frame_end]
                            .iter()
                            .map(|(i, _)| units[*i].0.clone())
                            .collect();
                        eval_func(name, args, *star, None, Some(&frame), params)?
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
    // UNION [ALL]: each part executes without the outer ORDER BY/LIMIT.
    let mut left = select.clone();
    left.ctes = Vec::new();
    left.unions = Vec::new();
    let order_by = std::mem::take(&mut left.order_by);
    let limit = left.limit.take();
    let offset = left.offset.take();
    let (mut result, mut stats) = execute_select_core(
        db,
        txn,
        catalog,
        &left,
        params,
        pinned_revision,
        &sources,
        depth,
    )?;
    for (all, part) in &select.unions {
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
        if part_result.columns.len() != result.columns.len() {
            return Err(VaziError::invalid(format!(
                "UNION column count mismatch: {} vs {}",
                result.columns.len(),
                part_result.columns.len()
            )));
        }
        if *all {
            result.rows.extend(part_result.rows);
        } else {
            let mut seen: std::collections::HashSet<Vec<u8>> =
                result.rows.iter().map(|r| row_key(r)).collect();
            for row in part_result.rows {
                if seen.insert(row_key(&row)) {
                    result.rows.push(row);
                }
            }
            // UNION (distinct) also dedups within the left side.
            let mut seen2 = std::collections::HashSet::new();
            result.rows.retain(|r| seen2.insert(row_key(r)));
        }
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
                        qualifier: String::new(),
                        name: name.clone(),
                        value: value.clone(),
                    })
                    .collect(),
            };
            let mut keys = Vec::new();
            for (expr, _) in &order_by {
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
        let directions: Vec<bool> = order_by.iter().map(|(_, asc)| *asc).collect();
        let mut sort_err: Option<VaziError> = None;
        keyed.sort_by(|a, b| {
            for (i, asc) in directions.iter().enumerate() {
                let (x, y) = (&a.0[i], &b.0[i]);
                let ord = match (x == &Value::Null, y == &Value::Null) {
                    (true, true) => Ordering::Equal,
                    (true, false) => {
                        if *asc {
                            Ordering::Greater
                        } else {
                            Ordering::Less
                        }
                    }
                    (false, true) => {
                        if *asc {
                            Ordering::Less
                        } else {
                            Ordering::Greater
                        }
                    }
                    (false, false) => match compare_values(x, y) {
                        Ok(Some(o)) => {
                            if *asc {
                                o
                            } else {
                                o.reverse()
                            }
                        }
                        Ok(None) => Ordering::Equal,
                        Err(e) => {
                            if sort_err.is_none() {
                                sort_err = Some(e);
                            }
                            Ordering::Equal
                        }
                    },
                };
                if ord != Ordering::Equal {
                    return ord;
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
    let plans = build_plans_with_sources(catalog, select, params, &sources)?;
    let mut stats = ExecStats::default();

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
    let mut rows: Vec<CtxRow> = base_rows
        .iter()
        .map(|(_, rec)| materialize(&plans[0], rec))
        .collect();
    let mut left_aliases = vec![plans[0].alias.clone()];

    for (join_idx, join) in select.joins.iter().enumerate() {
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

        let null_right = CtxRow {
            cols: plan
                .needed
                .iter()
                .map(|col| ColVal {
                    qualifier: plan.alias.clone(),
                    name: col.name.clone(),
                    value: Value::Null,
                })
                .collect(),
        };
        let mut joined = Vec::new();
        if let Some((left_key, right_key)) = hash_pair {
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
        } else {
            stats.join_methods.push(format!(
                "Nested Loop Join ({:?}) on {}",
                join.kind,
                expr_string(&join.on)
            ));
            for l in &rows {
                let mut matched = false;
                for r in &right_ctx {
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
                        joined.push(combined);
                    }
                }
                if !matched && join.kind == JoinKind::Left {
                    let mut combined = l.clone();
                    combined.cols.extend(null_right.cols.clone());
                    joined.push(combined);
                }
            }
        }
        stats.join_rows = joined.len();
        rows = joined;
        left_aliases.push(plan.alias.clone());
    }

    // WHERE (full predicate; pushed parts were already applied at scans).
    if let Some(where_) = &select.where_ {
        let mut filtered = Vec::new();
        for row in rows {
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
            }
        }
        rows = filtered;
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
        if select.group_by.is_empty() {
            stats.groups = 1;
            let rep = rows.first().cloned().unwrap_or_default();
            units.push((rep, Some(rows)));
        } else {
            let mut order: Vec<Vec<u8>> = Vec::new();
            let mut groups: HashMap<Vec<u8>, Vec<CtxRow>> = HashMap::new();
            for row in rows {
                let mut key = Vec::new();
                for g in &select.group_by {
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
            stats.groups = order.len();
            for key in order {
                let group_rows = groups.remove(&key).unwrap();
                let rep = group_rows.first().cloned().unwrap_or_default();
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

    let result = finish_projected(select, projected, columns, params, &mut stats)?;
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
        let directions: Vec<bool> = select.order_by.iter().map(|(_, asc)| *asc).collect();
        let mut sort_err: Option<VaziError> = None;
        projected.sort_by(|a, b| {
            for (i, asc) in directions.iter().enumerate() {
                let (x, y) = (&a.0[i], &b.0[i]);
                let ord = match (x == &Value::Null, y == &Value::Null) {
                    (true, true) => Ordering::Equal,
                    (true, false) => {
                        if *asc {
                            Ordering::Greater
                        } else {
                            Ordering::Less
                        }
                    }
                    (false, true) => {
                        if *asc {
                            Ordering::Less
                        } else {
                            Ordering::Greater
                        }
                    }
                    (false, false) => match compare_values(x, y) {
                        Ok(Some(o)) => {
                            if *asc {
                                o
                            } else {
                                o.reverse()
                            }
                        }
                        Ok(None) => Ordering::Equal,
                        Err(e) => {
                            if sort_err.is_none() {
                                sort_err = Some(e);
                            }
                            Ordering::Equal
                        }
                    },
                };
                if ord != Ordering::Equal {
                    return ord;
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
    let plans = build_plans_with_sources(catalog, select, params, &sources)?;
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
                .map(|(e, asc)| format!("{} {}", expr_string(e), if *asc { "ASC" } else { "DESC" }))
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
        if let Some(stats) = catalog
            .table_stats
            .iter()
            .find(|st| st.table_id == plan.table.id)
        {
            let mut est_rows = stats.row_count as f64;
            for pred in &plan.pushed {
                if let Expr::Binary {
                    op: BinaryOp::Eq,
                    left,
                    ..
                } = pred
                {
                    if let Expr::Column { name, .. } = &**left {
                        if let Some(col) = plan.table.column(name) {
                            if let Some((_, distinct, _)) =
                                stats.columns.iter().find(|(f, _, _)| *f == col.field_id)
                            {
                                if *distinct > 0 {
                                    est_rows /= *distinct as f64;
                                }
                            }
                        }
                    }
                }
            }
            lines.push(format!(
                "  Estimated rows: {:.1} (table rows {}, ANALYZE stats)",
                est_rows.max(if stats.row_count > 0 { 1.0 } else { 0.0 }),
                stats.row_count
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
