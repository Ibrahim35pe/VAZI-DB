//! Advanced multi-model / security / SQL increments:
//!
//! - VECTOR type helpers, exact cosine/L2/inner-product search
//!   (`vector_search` set-returning function + scalar distance
//!   functions). Search is exact over the table scan; a persisted
//!   vector index records metric/dimension/centroids and its engine
//!   B+Tree entries are maintained on DML, but no approximate pruning
//!   is ever applied silently.
//! - Graph traversal over ordinary edge tables (`graph_traverse`).
//! - Time-series bucketing (`time_bucket`/`date_bin`, `time_buckets`,
//!   `first_by`/`last_by` aggregates).
//! - Document (JSONB-style) operations beyond extraction.
//! - Row-level security policies, enforced for identity sessions in
//!   the planner (SELECT/UPDATE/DELETE scans) and on writes
//!   (INSERT/UPDATE WITH CHECK). Admin identity and embedded
//!   (no-identity) sessions bypass RLS, exactly like table grants.
//! - SQL schemas/namespaces (`schema.name`, search_path rewriting).
//! - SQL-bodied scalar functions and procedures (caller rights,
//!   volatility restrictions enforced at creation).
//!
//! Session state (identity, function registry, search_path, RLS
//! command) is installed per statement by `Session::with_txn`, the
//! same pattern as `current_user` / parallel config.

use crate::parser::{BinaryOp, Expr, Projection, SelectStmt, Statement, TableRef};
use crate::query::{eval, row_ctx, truthy, CtxRow, Materialized};
use crate::value::{format_value, json_to_string, parse_json, parse_json_path, JsonStep, JsonVal};
use crate::VaziDb;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet, VecDeque};
use vazi_catalog::{normalize_qualified, split_qualified, Catalog, FunctionDef, TableDef};
use vazi_core::{ErrorCode, Result, TxnId, VaziError};
use vazi_types::{Date, Interval, Record, Timestamp, Value, Vector};

thread_local! {
    static IDENTITY: RefCell<Option<(String, bool)>> = const { RefCell::new(None) };
    static FUNCTIONS: RefCell<Vec<FunctionDef>> = const { RefCell::new(Vec::new()) };
    static SEARCH_PATH: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    static RLS_COMMAND: RefCell<String> = const { RefCell::new(String::new()) };
    static UDF_DEPTH: RefCell<usize> = const { RefCell::new(0) };
    static CALL_DEPTH: RefCell<usize> = const { RefCell::new(0) };
}

/// Install per-statement execution context. Called by
/// `Session::with_txn` for every statement that touches data.
pub fn set_execution_context(
    identity: Option<(String, bool)>,
    catalog: &Catalog,
    search_path: Vec<String>,
) {
    IDENTITY.with(|c| *c.borrow_mut() = identity);
    FUNCTIONS.with(|c| *c.borrow_mut() = catalog.functions.clone());
    SEARCH_PATH.with(|c| *c.borrow_mut() = search_path);
    RLS_COMMAND.with(|c| *c.borrow_mut() = "select".to_string());
}

pub fn identity() -> Option<(String, bool)> {
    IDENTITY.with(|c| c.borrow().clone())
}

pub fn search_path() -> Vec<String> {
    SEARCH_PATH.with(|c| c.borrow().clone())
}

/// Set the RLS command for scans built while executing UPDATE/DELETE
/// (their USING policies differ from SELECT policies). Returns the
/// previous value for restoration.
pub fn set_rls_command(command: &str) -> String {
    RLS_COMMAND.with(|c| std::mem::replace(&mut *c.borrow_mut(), command.to_string()))
}
pub fn restore_rls_command(previous: String) {
    RLS_COMMAND.with(|c| *c.borrow_mut() = previous);
}
fn rls_command() -> String {
    RLS_COMMAND.with(|c| {
        let value = c.borrow().clone();
        if value.is_empty() {
            "select".to_string()
        } else {
            value
        }
    })
}

// ---------------------------------------------------------------------------
// Row-level security
// ---------------------------------------------------------------------------

/// Whether RLS applies to the current session at all: identity
/// sessions that are not admin. Embedded/no-identity and admin
/// sessions bypass, mirroring grant enforcement.
fn rls_applies() -> Option<String> {
    match identity() {
        Some((user, false)) => Some(user),
        _ => None,
    }
}

/// USING predicate for scanning `table` under the current RLS
/// command, or None when RLS does not restrict this scan. When RLS
/// is enabled and no policy applies to this user/command the
/// predicate is FALSE (default-deny). Permissive policies OR-combine.
pub fn rls_scan_predicate(catalog: &Catalog, table: &TableDef) -> Option<Expr> {
    let user = rls_applies()?;
    let owner = catalog.rls_owner(table.id)?;
    let command = rls_command();
    if command == "insert" {
        return None;
    }
    let mut exprs = Vec::new();
    for policy in catalog.policies_for(owner) {
        if !policy.applies_to(&command, &user) {
            continue;
        }
        let Some(sql) = &policy.using_sql else {
            // No USING clause = unrestricted visibility (Postgres).
            return None;
        };
        match crate::parser::parse_expr_only(sql) {
            Ok(expr) => exprs.push(expr),
            // A stored policy that no longer parses must fail
            // closed, never open.
            Err(_) => return Some(Expr::Literal(Value::Bool(false))),
        }
    }
    if exprs.is_empty() {
        return Some(Expr::Literal(Value::Bool(false)));
    }
    Some(
        exprs
            .into_iter()
            .reduce(|a, b| Expr::Binary {
                op: BinaryOp::Or,
                left: Box::new(a),
                right: Box::new(b),
            })
            .unwrap(),
    )
}

/// WITH CHECK validation for a row being written by INSERT/UPDATE.
/// Errors with PermissionDenied when RLS is enabled, applies to this
/// session, and no applicable policy's check expression is true.
pub fn check_rls_write(
    catalog: &Catalog,
    table: &TableDef,
    command: &str,
    record: &Record,
    params: &[Value],
) -> Result<()> {
    let Some(user) = rls_applies() else {
        return Ok(());
    };
    let Some(owner) = catalog.rls_owner(table.id) else {
        return Ok(());
    };
    let ctx = row_ctx(table, record);
    for policy in catalog.policies_for(owner) {
        if !policy.applies_to(command, &user) {
            continue;
        }
        // WITH CHECK defaults to the USING expression (Postgres);
        // both absent means unrestricted.
        let sql = policy.check_sql.as_ref().or(policy.using_sql.as_ref());
        match sql {
            None => return Ok(()),
            Some(sql) => {
                let expr = crate::parser::parse_expr_only(sql).map_err(|_| {
                    VaziError::new(
                        ErrorCode::PermissionDenied,
                        format!(
                            "row-level security policy {} on {} is invalid; write denied",
                            policy.name, table.name
                        ),
                    )
                })?;
                if truthy(&eval(&expr, Some(&ctx), None, params)?)? == Some(true) {
                    return Ok(());
                }
            }
        }
    }
    Err(VaziError::new(
        ErrorCode::PermissionDenied,
        format!(
            "new row violates row-level security policy for table {} (user {user})",
            table.name
        ),
    ))
}

/// Whether an existing row is visible under UPDATE/DELETE USING
/// policies (used for ON CONFLICT, where the conflicting row must
/// not be silently updated/deleted when invisible).
pub fn rls_row_visible(
    catalog: &Catalog,
    table: &TableDef,
    command: &str,
    record: &Record,
    params: &[Value],
) -> Result<bool> {
    let Some(user) = rls_applies() else {
        return Ok(true);
    };
    let Some(owner) = catalog.rls_owner(table.id) else {
        return Ok(true);
    };
    let ctx = row_ctx(table, record);
    for policy in catalog.policies_for(owner) {
        if !policy.applies_to(command, &user) {
            continue;
        }
        match &policy.using_sql {
            None => return Ok(true),
            Some(sql) => {
                let expr = crate::parser::parse_expr_only(sql).map_err(|_| {
                    VaziError::new(
                        ErrorCode::PermissionDenied,
                        format!("row-level security policy {} is invalid", policy.name),
                    )
                })?;
                if truthy(&eval(&expr, Some(&ctx), None, params)?)? == Some(true) {
                    return Ok(true);
                }
            }
        }
    }
    Ok(false)
}

/// Validate a policy expression at CREATE POLICY time: columns must
/// exist on the table, no subqueries/aggregates/windows (they cannot
/// be evaluated per-row in the scan), no volatile functions.
pub fn validate_policy_expr(table: &TableDef, expr: &Expr) -> Result<()> {
    validate_row_expr(expr, "policy")?;
    let mut refs = Vec::new();
    expr.column_refs(&mut refs);
    for (qualifier, column) in refs {
        if let Some(q) = &qualifier {
            if !q.eq_ignore_ascii_case(&table.name)
                && !q.eq_ignore_ascii_case(split_qualified(&table.name).1)
            {
                return Err(VaziError::invalid(format!(
                    "policy expression qualifier {q} does not match table {}",
                    table.name
                )));
            }
        }
        if table.column(&column).is_none() {
            return Err(VaziError::new(
                ErrorCode::UndefinedColumn,
                format!("column {column} does not exist on {}", table.name),
            ));
        }
    }
    Ok(())
}

const VOLATILE_FUNCS: &[&str] = &[
    "now",
    "current_timestamp",
    "localtimestamp",
    "current_date",
    "current_time",
    "localtime",
    "gen_random_uuid",
    "uuid",
    "random",
    "nextval",
    "currval",
    "setval",
    "pg_try_advisory_lock",
    "pg_advisory_lock",
    "pg_advisory_unlock",
];
const SESSION_FUNCS: &[&str] = &["current_user", "session_user", "user"];

/// Collect function names called anywhere in an expression
/// (including subqueries, which callers reject separately).
pub fn called_functions(expr: &Expr, out: &mut Vec<String>) {
    match expr {
        Expr::Func {
            name,
            args,
            filter,
            agg_order,
            ..
        } => {
            out.push(name.clone());
            for a in args {
                called_functions(a, out);
            }
            if let Some(f) = filter {
                called_functions(f, out);
            }
            for (a, _, _) in agg_order {
                called_functions(a, out);
            }
        }
        Expr::Window {
            name,
            args,
            partition_by,
            order_by,
            ..
        } => {
            out.push(name.clone());
            for a in args.iter().chain(partition_by) {
                called_functions(a, out);
            }
            for (a, _, _) in order_by {
                called_functions(a, out);
            }
        }
        Expr::Unary { expr, .. }
        | Expr::IsNull { expr, .. }
        | Expr::IsBool { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Collate { expr, .. }
        | Expr::AtTimeZone { expr, .. } => called_functions(expr, out),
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
            called_functions(left, out);
            called_functions(right, out);
        }
        Expr::In { expr, list, .. } => {
            called_functions(expr, out);
            for e in list {
                called_functions(e, out);
            }
        }
        Expr::Between { expr, lo, hi, .. } => {
            called_functions(expr, out);
            called_functions(lo, out);
            called_functions(hi, out);
        }
        Expr::ArrayLiteral(items) => {
            for e in items {
                called_functions(e, out);
            }
        }
        Expr::Case {
            operand,
            whens,
            else_,
        } => {
            if let Some(e) = operand {
                called_functions(e, out);
            }
            for (a, b) in whens {
                called_functions(a, out);
                called_functions(b, out);
            }
            if let Some(e) = else_ {
                called_functions(e, out);
            }
        }
        Expr::InSubquery { expr, .. } => called_functions(expr, out),
        Expr::Literal(_)
        | Expr::Param(_)
        | Expr::Default
        | Expr::Column { .. }
        | Expr::Subquery(_)
        | Expr::Exists(_) => {}
    }
}

fn expr_has_subquery(expr: &Expr) -> bool {
    match expr {
        Expr::Subquery(_) | Expr::Exists(_) | Expr::InSubquery { .. } => true,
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
        } => expr_has_subquery(left) || expr_has_subquery(right),
        Expr::In { expr, list, .. } => {
            expr_has_subquery(expr) || list.iter().any(expr_has_subquery)
        }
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
                || agg_order.iter().any(|(a, _, _)| expr_has_subquery(a))
        }
        Expr::Window {
            args,
            partition_by,
            order_by,
            ..
        } => {
            args.iter().chain(partition_by).any(expr_has_subquery)
                || order_by.iter().any(|(a, _, _)| expr_has_subquery(a))
        }
        Expr::ArrayLiteral(items) => items.iter().any(expr_has_subquery),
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
        Expr::Literal(_) | Expr::Param(_) | Expr::Default | Expr::Column { .. } => false,
    }
}

/// Shared validation for per-row expressions (policies, function
/// bodies): no subqueries, aggregates, windows or volatile calls.
fn validate_row_expr(expr: &Expr, what: &str) -> Result<()> {
    if expr_has_subquery(expr) {
        return Err(VaziError::invalid(format!(
            "{what} expression must not contain subqueries"
        )));
    }
    if expr.is_aggregate() || expr.has_window() {
        return Err(VaziError::invalid(format!(
            "{what} expression must not contain aggregate or window functions"
        )));
    }
    let mut funcs = Vec::new();
    called_functions(expr, &mut funcs);
    for name in &funcs {
        let bare = split_qualified(name).1;
        if VOLATILE_FUNCS.contains(&bare) {
            return Err(VaziError::invalid(format!(
                "{what} expression must not call volatile function {bare}()"
            )));
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// SQL-bodied functions and procedures
// ---------------------------------------------------------------------------

/// Replace unqualified column references matching argument names with
/// positional parameters. Named arguments shadow columns (documented;
/// qualify real columns as table.column to disambiguate).
pub fn substitute_named_args(expr: &Expr, args: &[(String, vazi_catalog::SqlType)]) -> Expr {
    match expr {
        Expr::Column {
            qualifier: None,
            name,
        } => {
            if let Some(pos) = args.iter().position(|(n, _)| n.eq_ignore_ascii_case(name)) {
                Expr::Param(pos)
            } else {
                expr.clone()
            }
        }
        Expr::Unary { op, expr } => Expr::Unary {
            op: *op,
            expr: Box::new(substitute_named_args(expr, args)),
        },
        Expr::Binary { op, left, right } => Expr::Binary {
            op: *op,
            left: Box::new(substitute_named_args(left, args)),
            right: Box::new(substitute_named_args(right, args)),
        },
        Expr::IsNull { expr, negated } => Expr::IsNull {
            expr: Box::new(substitute_named_args(expr, args)),
            negated: *negated,
        },
        Expr::IsBool {
            expr,
            kind,
            negated,
        } => Expr::IsBool {
            expr: Box::new(substitute_named_args(expr, args)),
            kind: *kind,
            negated: *negated,
        },
        Expr::IsDistinct {
            expr,
            other,
            negated,
        } => Expr::IsDistinct {
            expr: Box::new(substitute_named_args(expr, args)),
            other: Box::new(substitute_named_args(other, args)),
            negated: *negated,
        },
        Expr::In {
            expr,
            list,
            negated,
        } => Expr::In {
            expr: Box::new(substitute_named_args(expr, args)),
            list: list
                .iter()
                .map(|e| substitute_named_args(e, args))
                .collect(),
            negated: *negated,
        },
        Expr::Like {
            expr,
            pattern,
            negated,
            ilike,
        } => Expr::Like {
            expr: Box::new(substitute_named_args(expr, args)),
            pattern: Box::new(substitute_named_args(pattern, args)),
            negated: *negated,
            ilike: *ilike,
        },
        Expr::AnyAll {
            expr,
            op,
            array,
            all,
        } => Expr::AnyAll {
            expr: Box::new(substitute_named_args(expr, args)),
            op: *op,
            array: Box::new(substitute_named_args(array, args)),
            all: *all,
        },
        Expr::Subscript { expr, index } => Expr::Subscript {
            expr: Box::new(substitute_named_args(expr, args)),
            index: Box::new(substitute_named_args(index, args)),
        },
        Expr::Between {
            expr,
            lo,
            hi,
            negated,
        } => Expr::Between {
            expr: Box::new(substitute_named_args(expr, args)),
            lo: Box::new(substitute_named_args(lo, args)),
            hi: Box::new(substitute_named_args(hi, args)),
            negated: *negated,
        },
        Expr::Func {
            name,
            args: fargs,
            star,
            distinct,
            filter,
            agg_order,
        } => Expr::Func {
            name: name.clone(),
            args: fargs
                .iter()
                .map(|e| substitute_named_args(e, args))
                .collect(),
            star: *star,
            distinct: *distinct,
            filter: filter
                .as_ref()
                .map(|f| Box::new(substitute_named_args(f, args))),
            agg_order: agg_order
                .iter()
                .map(|(e, asc, nf)| (substitute_named_args(e, args), *asc, *nf))
                .collect(),
        },
        Expr::JsonOp {
            expr,
            path,
            as_text,
        } => Expr::JsonOp {
            expr: Box::new(substitute_named_args(expr, args)),
            path: Box::new(substitute_named_args(path, args)),
            as_text: *as_text,
        },
        Expr::ArrayLiteral(items) => Expr::ArrayLiteral(
            items
                .iter()
                .map(|e| substitute_named_args(e, args))
                .collect(),
        ),
        Expr::Cast { expr, ty } => Expr::Cast {
            expr: Box::new(substitute_named_args(expr, args)),
            ty: ty.clone(),
        },
        Expr::Case {
            operand,
            whens,
            else_,
        } => Expr::Case {
            operand: operand
                .as_ref()
                .map(|e| Box::new(substitute_named_args(e, args))),
            whens: whens
                .iter()
                .map(|(a, b)| {
                    (
                        substitute_named_args(a, args),
                        substitute_named_args(b, args),
                    )
                })
                .collect(),
            else_: else_
                .as_ref()
                .map(|e| Box::new(substitute_named_args(e, args))),
        },
        Expr::Collate { expr, name } => Expr::Collate {
            expr: Box::new(substitute_named_args(expr, args)),
            name: name.clone(),
        },
        Expr::AtTimeZone { expr, zone } => Expr::AtTimeZone {
            expr: Box::new(substitute_named_args(expr, args)),
            zone: zone.clone(),
        },
        // Subqueries/windows keep their own scope; procedure bodies
        // substitute inside SELECTs at the statement level instead.
        other => other.clone(),
    }
}

fn substitute_in_select(
    select: &SelectStmt,
    args: &[(String, vazi_catalog::SqlType)],
) -> SelectStmt {
    let mut out = select.clone();
    out.projections = out
        .projections
        .iter()
        .map(|p| match p {
            Projection::Expr(e, alias) => {
                Projection::Expr(substitute_named_args(e, args), alias.clone())
            }
            other => other.clone(),
        })
        .collect();
    out.where_ = out.where_.as_ref().map(|e| substitute_named_args(e, args));
    out.group_by = out
        .group_by
        .iter()
        .map(|e| substitute_named_args(e, args))
        .collect();
    out.having = out.having.as_ref().map(|e| substitute_named_args(e, args));
    out.order_by = out
        .order_by
        .iter()
        .map(|(e, asc, nf)| (substitute_named_args(e, args), *asc, *nf))
        .collect();
    for join in out.joins.iter_mut() {
        join.on = substitute_named_args(&join.on, args);
    }
    out
}

/// Substitute named procedure arguments inside a body statement.
pub fn substitute_in_statement(
    stmt: &Statement,
    args: &[(String, vazi_catalog::SqlType)],
) -> Statement {
    match stmt {
        Statement::Insert {
            table,
            columns,
            rows,
            select,
            returning,
            on_conflict,
        } => Statement::Insert {
            table: table.clone(),
            columns: columns.clone(),
            rows: rows
                .iter()
                .map(|row| row.iter().map(|e| substitute_named_args(e, args)).collect())
                .collect(),
            select: select
                .as_ref()
                .map(|s| Box::new(substitute_in_select(s, args))),
            returning: returning.clone(),
            on_conflict: on_conflict.clone(),
        },
        Statement::Update {
            table,
            alias,
            sets,
            from,
            where_,
            returning,
        } => Statement::Update {
            table: table.clone(),
            alias: alias.clone(),
            sets: sets
                .iter()
                .map(|(n, e)| (n.clone(), substitute_named_args(e, args)))
                .collect(),
            from: from.clone(),
            where_: where_.as_ref().map(|e| substitute_named_args(e, args)),
            returning: returning.clone(),
        },
        Statement::Delete {
            table,
            alias,
            using,
            where_,
            returning,
        } => Statement::Delete {
            table: table.clone(),
            alias: alias.clone(),
            using: using.clone(),
            where_: where_.as_ref().map(|e| substitute_named_args(e, args)),
            returning: returning.clone(),
        },
        Statement::Select(select) => {
            Statement::Select(Box::new(substitute_in_select(select, args)))
        }
        Statement::Call {
            name,
            args: call_args,
        } => Statement::Call {
            name: name.clone(),
            args: call_args
                .iter()
                .map(|e| substitute_named_args(e, args))
                .collect(),
        },
        other => other.clone(),
    }
}

/// Parse a function body: a bare expression or `SELECT <expr>`
/// (single projection, no FROM). Returns the expression with named
/// arguments already substituted to $1..$n.
pub fn parse_function_body(
    body: &str,
    args: &[(String, vazi_catalog::SqlType)],
    volatility: &str,
) -> Result<Expr> {
    let trimmed = body.trim().trim_end_matches(';').trim();
    let expr = if trimmed.to_ascii_lowercase().starts_with("select") {
        let stmts = crate::parser::parse_all(trimmed)?;
        match stmts.into_iter().next() {
            Some(Statement::Select(select))
                if select.from.name.is_empty()
                    && select.joins.is_empty()
                    && select.unions.is_empty()
                    && select.ctes.is_empty()
                    && select.projections.len() == 1 =>
            {
                match &select.projections[0] {
                    Projection::Expr(e, _) => e.clone(),
                    _ => {
                        return Err(VaziError::invalid(
                            "function body SELECT must project one expression",
                        ))
                    }
                }
            }
            _ => {
                return Err(VaziError::invalid(
                    "function body must be one expression or SELECT <expr> (no FROM)",
                ))
            }
        }
    } else {
        crate::parser::parse_expr_only(trimmed)?
    };
    // Volatility restrictions, enforced honestly at creation:
    // IMMUTABLE = no volatile and no session functions; STABLE = no
    // volatile; VOLATILE = anything except subqueries/aggregates.
    if expr_has_subquery(&expr) {
        return Err(VaziError::invalid(
            "function body must not contain subqueries",
        ));
    }
    if expr.is_aggregate() || expr.has_window() {
        return Err(VaziError::invalid(
            "function body must not contain aggregate or window functions",
        ));
    }
    let mut funcs = Vec::new();
    called_functions(&expr, &mut funcs);
    for name in &funcs {
        let bare = split_qualified(name).1;
        if volatility != "volatile" && VOLATILE_FUNCS.contains(&bare) {
            return Err(VaziError::invalid(format!(
                "{volatility} function must not call volatile function {bare}() (declare VOLATILE or remove it)"
            )));
        }
        if volatility == "immutable" && SESSION_FUNCS.contains(&bare) {
            return Err(VaziError::invalid(format!(
                "immutable function must not call session function {bare}() (declare STABLE)"
            )));
        }
    }
    // Unknown column references (not an argument) would fail at call
    // time with no row context; reject them now.
    let substituted = substitute_named_args(&expr, args);
    let mut refs = Vec::new();
    substituted.column_refs(&mut refs);
    if let Some((_, column)) = refs.into_iter().next() {
        return Err(VaziError::invalid(format!(
            "function body references unknown column/argument {column} (arguments: {})",
            args.iter()
                .map(|(n, _)| n.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }
    Ok(substituted)
}

/// Validate procedure body statements at creation: DML/SELECT/CALL
/// only (no DDL, no transaction control -- CALL runs inside the
/// caller's transaction, so the whole call is atomic).
pub fn validate_procedure_statements(stmts: &[Statement]) -> Result<()> {
    if stmts.is_empty() {
        return Err(VaziError::invalid(
            "procedure body must contain at least one statement",
        ));
    }
    for stmt in stmts {
        match stmt {
            Statement::Insert { .. }
            | Statement::Update { .. }
            | Statement::Delete { .. }
            | Statement::Select(_)
            | Statement::Call { .. } => {}
            Statement::Begin { .. } | Statement::Commit | Statement::Rollback => {
                return Err(VaziError::invalid(
                    "transaction control is not allowed in a procedure body (CALL is atomic in the caller's transaction)",
                ))
            }
            other => {
                return Err(VaziError::invalid(format!(
                    "statement not allowed in a procedure body: {other:?} (INSERT/UPDATE/DELETE/SELECT/CALL only)"
                )))
            }
        }
    }
    Ok(())
}

pub fn enter_call() -> Result<()> {
    CALL_DEPTH.with(|c| {
        let mut depth = c.borrow_mut();
        if *depth >= 16 {
            return Err(VaziError::invalid(
                "procedure call nesting too deep (max 16, recursive CALL?)",
            ));
        }
        *depth += 1;
        Ok(())
    })
}
pub fn exit_call() {
    CALL_DEPTH.with(|c| {
        let mut depth = c.borrow_mut();
        *depth = depth.saturating_sub(1);
    });
}

/// Look up a user-defined function by (possibly qualified) name and
/// arity in the current statement's registry, honouring search_path.
fn lookup_function(name: &str, arity: usize) -> Option<FunctionDef> {
    FUNCTIONS.with(|c| {
        let functions = c.borrow();
        let by_name = |candidate: &str| {
            functions
                .iter()
                .find(|f| f.args.len() == arity && f.name.eq_ignore_ascii_case(candidate))
                .cloned()
        };
        if let Some(found) = by_name(&normalize_qualified(name)) {
            return Some(found);
        }
        if split_qualified(name).0.is_none() {
            for schema in search_path() {
                let candidate = if schema.eq_ignore_ascii_case("public") {
                    name.to_string()
                } else {
                    format!("{schema}.{name}")
                };
                if let Some(found) = by_name(&candidate) {
                    return Some(found);
                }
            }
            // Unique bare-name match across schemas.
            let mut matches = functions.iter().filter(|f| {
                f.args.len() == arity && split_qualified(&f.name).1.eq_ignore_ascii_case(name)
            });
            if let Some(first) = matches.next() {
                if matches.next().is_none() {
                    return Some(first.clone());
                }
            }
        }
        None
    })
}

pub fn is_udf_call(name: &str, arity: usize) -> bool {
    lookup_function(name, arity).is_some()
}

/// True when the expression calls a user-defined function (parallel
/// workers have no registry, so such expressions stay serial).
pub fn contains_udf_call(expr: &Expr) -> bool {
    let mut funcs = Vec::new();
    called_functions(expr, &mut funcs);
    // Arity unknown here; check any arity by scanning the registry.
    FUNCTIONS.with(|c| {
        let functions = c.borrow();
        funcs.iter().any(|name| {
            functions.iter().any(|f| {
                f.name.eq_ignore_ascii_case(&normalize_qualified(name))
                    || split_qualified(&f.name)
                        .1
                        .eq_ignore_ascii_case(split_qualified(name).1)
            })
        })
    })
}

/// Evaluate a user-defined function call. Returns None when no such
/// function exists (caller then reports the unknown function).
pub fn eval_udf(
    name: &str,
    arg_exprs: &[Expr],
    row: Option<&CtxRow>,
    group: Option<&[CtxRow]>,
    params: &[Value],
) -> Option<Result<Value>> {
    let def = lookup_function(name, arg_exprs.len())?;
    Some((|| {
        let mut values = Vec::with_capacity(arg_exprs.len());
        for (expr, (arg_name, arg_ty)) in arg_exprs.iter().zip(def.args.iter()) {
            let value = eval(expr, row, group, params)?;
            values.push(coerce_typed(value, arg_ty, arg_name)?);
        }
        UDF_DEPTH.with(|c| {
            let mut depth = c.borrow_mut();
            if *depth >= 32 {
                return Err(VaziError::invalid(
                    "function call nesting too deep (max 32, recursive function?)",
                ));
            }
            *depth += 1;
            Ok(())
        })?;
        let result = (|| {
            let expr = parse_function_body(&def.body_sql, &def.args, &def.volatility)?;
            let value = eval(&expr, None, None, &values)?;
            coerce_typed(value, &def.return_type, &def.name)
        })();
        UDF_DEPTH.with(|c| {
            let mut depth = c.borrow_mut();
            *depth = depth.saturating_sub(1);
        });
        result
    })())
}

pub fn coerce_typed(value: Value, ty: &vazi_catalog::SqlType, name: &str) -> Result<Value> {
    if value == Value::Null {
        return Ok(Value::Null);
    }
    let col = vazi_catalog::ColumnDef {
        field_id: vazi_core::FieldId(0),
        canonical_id: vazi_core::CanonicalPropertyId(0),
        name: name.to_string(),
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
    crate::value::coerce(value, &col)
}

// ---------------------------------------------------------------------------
// Scalar functions: vector, time-series, document
// ---------------------------------------------------------------------------

fn eval_args(
    args: &[Expr],
    row: Option<&CtxRow>,
    group: Option<&[CtxRow]>,
    params: &[Value],
) -> Result<Vec<Value>> {
    args.iter().map(|a| eval(a, row, group, params)).collect()
}

pub(crate) fn text_arg(v: &Value, what: &str) -> Result<String> {
    match v {
        Value::Text(s) => Ok(s.clone()),
        other => Err(VaziError::new(
            ErrorCode::TypeMismatch,
            format!("{what} must be text, got {other:?}"),
        )),
    }
}

pub(crate) fn int_arg(v: &Value, what: &str) -> Result<i64> {
    match v {
        Value::Int64(n) => Ok(*n),
        Value::Int32(n) => Ok(*n as i64),
        Value::Int16(n) => Ok(*n as i64),
        other => Err(VaziError::new(
            ErrorCode::TypeMismatch,
            format!("{what} must be an integer, got {other:?}"),
        )),
    }
}

/// Bucket start for `ts` given a bucket width. Fixed widths align to
/// the Unix epoch (plus optional origin); month/year widths align to
/// the calendar. Timestamptz buckets in its own offset and keeps it.
pub fn time_bucket(width: &Interval, ts: &Value, origin: Option<&Value>) -> Result<Value> {
    let origin_micros = match origin {
        None => 0,
        Some(Value::Timestamp(t)) => t.0,
        Some(Value::Date(d)) => d.0 as i64 * 86_400_000_000,
        Some(Value::Timestamptz(t)) => t.micros_utc,
        Some(other) => {
            return Err(VaziError::new(
                ErrorCode::TypeMismatch,
                format!("time_bucket origin must be a timestamp, got {other:?}"),
            ))
        }
    };
    if width.months != 0 {
        if width.micros != 0 {
            return Err(VaziError::invalid(
                "time_bucket width must be either months/years or a fixed duration, not both",
            ));
        }
        if width.months < 0 {
            return Err(VaziError::invalid("time_bucket width must be positive"));
        }
        if origin.is_some() {
            return Err(VaziError::invalid(
                "time_bucket origin is only supported for fixed-duration widths",
            ));
        }
        let (micros, offset, is_date) = match ts {
            Value::Timestamp(t) => (t.0, None, false),
            Value::Date(d) => (d.0 as i64 * 86_400_000_000, None, true),
            Value::Timestamptz(t) => (
                t.micros_utc + t.offset_minutes as i64 * 60_000_000,
                Some(t.offset_minutes),
                false,
            ),
            other => {
                return Err(VaziError::new(
                    ErrorCode::TypeMismatch,
                    format!("time_bucket needs a timestamp/date, got {other:?}"),
                ))
            }
        };
        let days = micros.div_euclid(86_400_000_000);
        let (year, month, _day) = Date(days as i32).to_ymd();
        let total_months = year as i64 * 12 + (month as i64 - 1);
        let bucket_months = total_months.div_euclid(width.months as i64) * width.months as i64;
        let bucket_year = bucket_months.div_euclid(12) as i32;
        let bucket_month = (bucket_months.rem_euclid(12) + 1) as u32;
        let bucket_date = Date::from_ymd(bucket_year, bucket_month, 1)?;
        let bucket_micros = bucket_date.0 as i64 * 86_400_000_000;
        return Ok(match (offset, is_date) {
            (Some(offset_minutes), _) => Value::Timestamptz(vazi_types::Timestamptz {
                micros_utc: bucket_micros - offset_minutes as i64 * 60_000_000,
                offset_minutes,
            }),
            (None, true) => Value::Date(bucket_date),
            (None, false) => Value::Timestamp(Timestamp(bucket_micros)),
        });
    }
    if width.micros <= 0 {
        return Err(VaziError::invalid("time_bucket width must be positive"));
    }
    let bucket = |micros: i64| {
        origin_micros + (micros - origin_micros).div_euclid(width.micros) * width.micros
    };
    Ok(match ts {
        Value::Timestamp(t) => Value::Timestamp(Timestamp(bucket(t.0))),
        Value::Date(d) => {
            let micros = bucket(d.0 as i64 * 86_400_000_000);
            if micros % 86_400_000_000 == 0 {
                Value::Date(Date((micros / 86_400_000_000) as i32))
            } else {
                Value::Timestamp(Timestamp(micros))
            }
        }
        Value::Timestamptz(t) => {
            // Bucket on the UTC instant; display offset preserved.
            Value::Timestamptz(vazi_types::Timestamptz {
                micros_utc: bucket(t.micros_utc),
                offset_minutes: t.offset_minutes,
            })
        }
        other => {
            return Err(VaziError::new(
                ErrorCode::TypeMismatch,
                format!("time_bucket needs a timestamp/date, got {other:?}"),
            ))
        }
    })
}

fn json_doc(v: &Value) -> Result<JsonVal> {
    match v {
        Value::Json(s) | Value::Text(s) => parse_json(s),
        other => Err(VaziError::new(
            ErrorCode::TypeMismatch,
            format!("expected JSON document, got {other:?}"),
        )),
    }
}

fn value_to_json(v: &Value) -> JsonVal {
    match v {
        Value::Null => JsonVal::Null,
        Value::Bool(b) => JsonVal::Bool(*b),
        Value::Int16(x) => JsonVal::Num(x.to_string()),
        Value::Int32(x) => JsonVal::Num(x.to_string()),
        Value::Int64(x) => JsonVal::Num(x.to_string()),
        Value::UInt64(x) => JsonVal::Num(x.to_string()),
        Value::Float32(x) => JsonVal::Num(x.to_string()),
        Value::Float64(x) => JsonVal::Num(x.to_string()),
        Value::Decimal(d) => JsonVal::Num(d.to_string()),
        Value::Text(s) | Value::Email(s) | Value::Phone(s) | Value::Enum(s) => {
            JsonVal::Str(s.clone())
        }
        Value::Json(s) => parse_json(s).unwrap_or(JsonVal::Str(s.clone())),
        Value::Array(items) => JsonVal::Arr(items.iter().map(value_to_json).collect()),
        other => JsonVal::Str(format_value(other)),
    }
}

fn json_contains(doc: &JsonVal, sub: &JsonVal) -> bool {
    match (doc, sub) {
        (JsonVal::Obj(doc_pairs), JsonVal::Obj(sub_pairs)) => sub_pairs.iter().all(|(k, sv)| {
            doc_pairs
                .iter()
                .find(|(dk, _)| dk == k)
                .map(|(_, dv)| json_contains(dv, sv))
                .unwrap_or(false)
        }),
        (JsonVal::Arr(doc_items), JsonVal::Arr(sub_items)) => sub_items
            .iter()
            .all(|sv| doc_items.iter().any(|dv| json_contains(dv, sv))),
        (JsonVal::Arr(doc_items), other) => doc_items.iter().any(|dv| json_contains(dv, other)),
        (JsonVal::Num(a), JsonVal::Num(b)) => {
            a.parse::<f64>().ok() == b.parse::<f64>().ok() && a.parse::<f64>().is_ok()
        }
        _ => doc == sub,
    }
}

fn json_set_path(
    doc: &mut JsonVal,
    steps: &[JsonStep],
    new_value: JsonVal,
    create_missing: bool,
) -> Result<()> {
    if steps.is_empty() {
        *doc = new_value;
        return Ok(());
    }
    match (&steps[0], doc) {
        (JsonStep::Key(key), JsonVal::Obj(pairs)) => {
            let pos = pairs.iter().position(|(k, _)| k == key);
            match pos {
                Some(i) => {
                    if steps.len() == 1 {
                        pairs[i].1 = new_value;
                        Ok(())
                    } else {
                        json_set_path(&mut pairs[i].1, &steps[1..], new_value, create_missing)
                    }
                }
                None => {
                    if !create_missing {
                        return Ok(());
                    }
                    let mut child = match steps.get(1) {
                        Some(JsonStep::Index(_)) => JsonVal::Arr(Vec::new()),
                        _ => JsonVal::Obj(Vec::new()),
                    };
                    if steps.len() == 1 {
                        child = new_value;
                    } else {
                        json_set_path(&mut child, &steps[1..], new_value, create_missing)?;
                    }
                    pairs.push((key.clone(), child));
                    Ok(())
                }
            }
        }
        (JsonStep::Index(index), JsonVal::Arr(items)) => {
            let idx = if *index < 0 {
                items.len() as i64 + index
            } else {
                *index
            };
            if idx < 0 || idx as usize >= items.len() {
                // Postgres jsonb_set appends/prepends at the ends.
                if create_missing && steps.len() == 1 {
                    if *index < 0 {
                        items.insert(0, new_value);
                    } else {
                        items.push(new_value);
                    }
                }
                return Ok(());
            }
            if steps.len() == 1 {
                items[idx as usize] = new_value;
                Ok(())
            } else {
                json_set_path(
                    &mut items[idx as usize],
                    &steps[1..],
                    new_value,
                    create_missing,
                )
            }
        }
        _ => Ok(()), // path type mismatch: unchanged (Postgres)
    }
}

fn json_delete_path(doc: &mut JsonVal, steps: &[JsonStep]) {
    if steps.is_empty() {
        return;
    }
    match (&steps[0], doc) {
        (JsonStep::Key(key), JsonVal::Obj(pairs)) => {
            if steps.len() == 1 {
                pairs.retain(|(k, _)| k != key);
            } else if let Some((_, child)) = pairs.iter_mut().find(|(k, _)| k == key) {
                json_delete_path(child, &steps[1..]);
            }
        }
        (JsonStep::Index(index), JsonVal::Arr(items)) => {
            let idx = if *index < 0 {
                items.len() as i64 + index
            } else {
                *index
            };
            if idx >= 0 && (idx as usize) < items.len() {
                if steps.len() == 1 {
                    items.remove(idx as usize);
                } else {
                    json_delete_path(&mut items[idx as usize], &steps[1..]);
                }
            }
        }
        _ => {}
    }
}

fn parse_path_arg(v: &Value) -> Result<Vec<JsonStep>> {
    match v {
        Value::Text(s) => {
            // Accept both '$.addr.zip' and Postgres '{addr,zip}'.
            let trimmed = s.trim();
            if trimmed.starts_with('{') && trimmed.ends_with('}') {
                let inner = &trimmed[1..trimmed.len() - 1];
                if inner.trim().is_empty() {
                    return Ok(Vec::new());
                }
                inner
                    .split(',')
                    .map(|part| {
                        let key = part.trim().trim_matches('"');
                        Ok(match key.parse::<i64>() {
                            Ok(i) => JsonStep::Index(i),
                            Err(_) => JsonStep::Key(key.to_string()),
                        })
                    })
                    .collect()
            } else {
                parse_json_path(s)
            }
        }
        Value::Array(items) => items
            .iter()
            .map(|item| match item {
                Value::Text(k) => Ok(match k.parse::<i64>() {
                    Ok(i) => JsonStep::Index(i),
                    Err(_) => JsonStep::Key(k.clone()),
                }),
                Value::Int64(i) => Ok(JsonStep::Index(*i)),
                Value::Int32(i) => Ok(JsonStep::Index(*i as i64)),
                other => Err(VaziError::new(
                    ErrorCode::TypeMismatch,
                    format!("json path element must be text/integer, got {other:?}"),
                )),
            })
            .collect(),
        other => Err(VaziError::new(
            ErrorCode::TypeMismatch,
            format!("json path must be text ('$.a.b') or an array, got {other:?}"),
        )),
    }
}

/// Advanced scalar/aggregate functions. Returns None for names this
/// module does not own (built-ins and UDFs are tried by the caller).
pub fn eval_advanced_func(
    name: &str,
    args: &[Expr],
    row: Option<&CtxRow>,
    group: Option<&[CtxRow]>,
    params: &[Value],
) -> Option<Result<Value>> {
    let bare = split_qualified(name).1;
    // Only unqualified names are built-ins here; schema-qualified
    // calls are user-defined functions.
    if split_qualified(name).0.is_some() {
        return None;
    }
    if !matches!(
        bare,
        "vector"
            | "to_vector"
            | "vector_dim"
            | "vector_dims"
            | "vector_norm"
            | "l2_norm"
            | "vector_normalize"
            | "normalize_vector"
            | "cosine_similarity"
            | "cosine_distance"
            | "l2_distance"
            | "euclidean_distance"
            | "l1_distance"
            | "manhattan_distance"
            | "dot_product"
            | "inner_product"
            | "negative_inner_product"
            | "vector_add"
            | "vector_sub"
            | "vector_scale"
            | "time_bucket"
            | "date_bin"
            | "first_by"
            | "last_by"
            | "jsonb_set"
            | "json_set"
            | "jsonb_delete"
            | "json_delete"
            | "jsonb_delete_path"
            | "jsonb_contains"
            | "jsonb_contained_by"
            | "jsonb_merge"
            | "json_merge"
            | "jsonb_keys"
            | "json_keys"
            | "jsonb_array_length"
            | "json_array_length"
            | "jsonb_typeof"
            | "json_typeof"
            | "jsonb_path_exists"
            | "jsonb_build_object"
            | "json_build_object"
            | "to_jsonb"
            | "to_json"
            | "geo_point"
            | "geo_lat"
            | "geo_lon"
            | "geo_distance_km"
            | "geo_distance"
            | "geo_within_km"
            | "geo_within"
            | "geo_in_bbox"
    ) {
        return None;
    }
    let result = (|| -> Result<Value> {
        match bare {
            // ---- vector ----
            "vector" | "to_vector" => {
                if args.len() != 1 {
                    return Err(VaziError::invalid("vector(value) takes one argument"));
                }
                let v = eval(&args[0], row, group, params)?;
                if v == Value::Null {
                    return Ok(Value::Null);
                }
                Ok(Vector::from_value(&v)?.to_value())
            }
            "vector_dim" | "vector_dims" => {
                let vals = eval_args(args, row, group, params)?;
                if vals.len() != 1 {
                    return Err(VaziError::invalid("vector_dim(vector) takes one argument"));
                }
                if vals[0] == Value::Null {
                    return Ok(Value::Null);
                }
                Ok(Value::Int64(Vector::from_value(&vals[0])?.dim() as i64))
            }
            "vector_norm" | "l2_norm" => {
                let vals = eval_args(args, row, group, params)?;
                if vals.len() != 1 || vals[0] == Value::Null {
                    return Ok(Value::Null);
                }
                Ok(Value::Float64(Vector::from_value(&vals[0])?.norm()))
            }
            "vector_normalize" | "normalize_vector" => {
                let vals = eval_args(args, row, group, params)?;
                if vals.len() != 1 || vals[0] == Value::Null {
                    return Ok(Value::Null);
                }
                Ok(Vector::from_value(&vals[0])?.normalized()?.to_value())
            }
            "cosine_similarity"
            | "cosine_distance"
            | "l2_distance"
            | "euclidean_distance"
            | "l1_distance"
            | "manhattan_distance"
            | "dot_product"
            | "inner_product"
            | "negative_inner_product" => {
                let vals = eval_args(args, row, group, params)?;
                if vals.len() != 2 {
                    return Err(VaziError::invalid(format!(
                        "{bare}(vector, vector) takes two arguments"
                    )));
                }
                if vals.contains(&Value::Null) {
                    return Ok(Value::Null);
                }
                let a = Vector::from_value(&vals[0])?;
                let b = Vector::from_value(&vals[1])?;
                Ok(Value::Float64(match bare {
                    "cosine_similarity" => a.cosine_similarity(&b)?,
                    "cosine_distance" => a.cosine_distance(&b)?,
                    "l2_distance" | "euclidean_distance" => a.l2_distance(&b)?,
                    "l1_distance" | "manhattan_distance" => a.l1_distance(&b)?,
                    "dot_product" | "inner_product" => a.dot(&b)?,
                    _ => -a.dot(&b)?,
                }))
            }
            "vector_add" | "vector_sub" | "vector_scale" => {
                let vals = eval_args(args, row, group, params)?;
                if vals.len() != 2 {
                    return Err(VaziError::invalid(format!(
                        "{bare}(a, b) takes two arguments"
                    )));
                }
                if vals.contains(&Value::Null) {
                    return Ok(Value::Null);
                }
                let a = Vector::from_value(&vals[0])?;
                if bare == "vector_scale" {
                    let factor = vazi_txn::as_f64(&vals[1]).ok_or_else(|| {
                        VaziError::new(
                            ErrorCode::TypeMismatch,
                            "vector_scale factor must be numeric",
                        )
                    })?;
                    return Ok(Vector::new(
                        a.0.iter().map(|x| (*x as f64 * factor) as f32).collect(),
                    )?
                    .to_value());
                }
                let b = Vector::from_value(&vals[1])?;
                if a.dim() != b.dim() {
                    return Err(VaziError::new(
                        ErrorCode::TypeMismatch,
                        format!("vector dimension mismatch: {} vs {}", a.dim(), b.dim()),
                    ));
                }
                Ok(Vector::new(
                    a.0.iter()
                        .zip(&b.0)
                        .map(|(x, y)| if bare == "vector_add" { x + y } else { x - y })
                        .collect(),
                )?
                .to_value())
            }
            // ---- time-series ----
            "time_bucket" | "date_bin" => {
                let vals = eval_args(args, row, group, params)?;
                if vals.len() < 2 || vals.len() > 3 {
                    return Err(VaziError::invalid(
                        "time_bucket(width, timestamp[, origin])",
                    ));
                }
                if vals.contains(&Value::Null) {
                    return Ok(Value::Null);
                }
                let width = match &vals[0] {
                    Value::Interval(iv) => *iv,
                    Value::Text(s) => Interval::parse(s)?,
                    other => {
                        return Err(VaziError::new(
                            ErrorCode::TypeMismatch,
                            format!("time_bucket width must be an interval, got {other:?}"),
                        ))
                    }
                };
                time_bucket(&width, &vals[1], vals.get(2))
            }
            "first_by" | "last_by" => {
                // Aggregate: value at the smallest/largest key
                // (typically time). NULL keys are ignored; ties keep
                // the first row encountered.
                let group = group.ok_or_else(|| {
                    VaziError::invalid(format!("aggregate {bare}() used outside aggregation"))
                })?;
                if args.len() != 2 {
                    return Err(VaziError::invalid(format!(
                        "{bare}(value, key) takes two arguments"
                    )));
                }
                let mut best: Option<(Value, Value)> = None;
                for r in group {
                    let key = eval(&args[1], Some(r), None, params)?;
                    if key == Value::Null {
                        continue;
                    }
                    let value = eval(&args[0], Some(r), None, params)?;
                    let replace = match &best {
                        None => true,
                        Some((best_key, _)) => {
                            let ord = crate::value::compare_values(&key, best_key)?
                                .unwrap_or(std::cmp::Ordering::Equal);
                            if bare == "first_by" {
                                ord == std::cmp::Ordering::Less
                            } else {
                                ord == std::cmp::Ordering::Greater
                            }
                        }
                    };
                    if replace {
                        best = Some((key, value));
                    }
                }
                Ok(best.map(|(_, v)| v).unwrap_or(Value::Null))
            }
            // ---- document ----
            "jsonb_set" | "json_set" => {
                let vals = eval_args(args, row, group, params)?;
                if vals.len() < 3 || vals.len() > 4 {
                    return Err(VaziError::invalid(
                        "jsonb_set(document, path, value[, create_missing])",
                    ));
                }
                if vals[0] == Value::Null {
                    return Ok(Value::Null);
                }
                let mut doc = json_doc(&vals[0])?;
                let steps = parse_path_arg(&vals[1])?;
                let create_missing = vals
                    .get(3)
                    .map(|v| matches!(v, Value::Bool(true)))
                    .unwrap_or(true);
                json_set_path(&mut doc, &steps, value_to_json(&vals[2]), create_missing)?;
                Ok(Value::Json(json_to_string(&doc)))
            }
            "jsonb_delete" | "json_delete" => {
                let vals = eval_args(args, row, group, params)?;
                if vals.len() != 2 {
                    return Err(VaziError::invalid("jsonb_delete(document, key_or_index)"));
                }
                if vals[0] == Value::Null {
                    return Ok(Value::Null);
                }
                let mut doc = json_doc(&vals[0])?;
                let steps = match &vals[1] {
                    Value::Text(k) => vec![JsonStep::Key(k.clone())],
                    Value::Int64(i) => vec![JsonStep::Index(*i)],
                    Value::Int32(i) => vec![JsonStep::Index(*i as i64)],
                    other => {
                        return Err(VaziError::new(
                            ErrorCode::TypeMismatch,
                            format!("jsonb_delete key must be text/integer, got {other:?}"),
                        ))
                    }
                };
                json_delete_path(&mut doc, &steps);
                Ok(Value::Json(json_to_string(&doc)))
            }
            "jsonb_delete_path" => {
                let vals = eval_args(args, row, group, params)?;
                if vals.len() != 2 {
                    return Err(VaziError::invalid("jsonb_delete_path(document, path)"));
                }
                if vals[0] == Value::Null {
                    return Ok(Value::Null);
                }
                let mut doc = json_doc(&vals[0])?;
                let steps = parse_path_arg(&vals[1])?;
                json_delete_path(&mut doc, &steps);
                Ok(Value::Json(json_to_string(&doc)))
            }
            "jsonb_contains" | "jsonb_contained_by" => {
                let vals = eval_args(args, row, group, params)?;
                if vals.len() != 2 {
                    return Err(VaziError::invalid(format!("{bare}(document, subdocument)")));
                }
                if vals.contains(&Value::Null) {
                    return Ok(Value::Null);
                }
                let a = json_doc(&vals[0])?;
                let b = json_doc(&vals[1])?;
                Ok(Value::Bool(if bare == "jsonb_contains" {
                    json_contains(&a, &b)
                } else {
                    json_contains(&b, &a)
                }))
            }
            "jsonb_merge" | "json_merge" => {
                let vals = eval_args(args, row, group, params)?;
                if vals.len() != 2 {
                    return Err(VaziError::invalid("jsonb_merge(document, document)"));
                }
                if vals.contains(&Value::Null) {
                    return Ok(Value::Null);
                }
                let a = json_doc(&vals[0])?;
                let b = json_doc(&vals[1])?;
                // Shallow merge (Postgres ||): right keys win for
                // objects; arrays concatenate; otherwise right wins.
                let merged = match (a, b) {
                    (JsonVal::Obj(mut left), JsonVal::Obj(right)) => {
                        for (k, v) in right {
                            if let Some(slot) = left.iter_mut().find(|(lk, _)| *lk == k) {
                                slot.1 = v;
                            } else {
                                left.push((k, v));
                            }
                        }
                        JsonVal::Obj(left)
                    }
                    (JsonVal::Arr(mut left), JsonVal::Arr(right)) => {
                        left.extend(right);
                        JsonVal::Arr(left)
                    }
                    (JsonVal::Arr(mut left), other) => {
                        left.push(other);
                        JsonVal::Arr(left)
                    }
                    (other, JsonVal::Arr(mut right)) => {
                        right.insert(0, other);
                        JsonVal::Arr(right)
                    }
                    (_, right) => right,
                };
                Ok(Value::Json(json_to_string(&merged)))
            }
            "jsonb_keys" | "json_keys" => {
                let vals = eval_args(args, row, group, params)?;
                if vals.len() != 1 || vals[0] == Value::Null {
                    return Ok(Value::Null);
                }
                match json_doc(&vals[0])? {
                    JsonVal::Obj(pairs) => Ok(Value::Array(
                        pairs.into_iter().map(|(k, _)| Value::Text(k)).collect(),
                    )),
                    _ => Err(VaziError::invalid("jsonb_keys needs a JSON object")),
                }
            }
            "jsonb_array_length" | "json_array_length" => {
                let vals = eval_args(args, row, group, params)?;
                if vals.len() != 1 || vals[0] == Value::Null {
                    return Ok(Value::Null);
                }
                match json_doc(&vals[0])? {
                    JsonVal::Arr(items) => Ok(Value::Int64(items.len() as i64)),
                    _ => Err(VaziError::invalid("jsonb_array_length needs a JSON array")),
                }
            }
            "jsonb_typeof" | "json_typeof" => {
                let vals = eval_args(args, row, group, params)?;
                if vals.len() != 1 || vals[0] == Value::Null {
                    return Ok(Value::Null);
                }
                Ok(Value::Text(
                    match json_doc(&vals[0])? {
                        JsonVal::Null => "null",
                        JsonVal::Bool(_) => "boolean",
                        JsonVal::Num(_) => "number",
                        JsonVal::Str(_) => "string",
                        JsonVal::Arr(_) => "array",
                        JsonVal::Obj(_) => "object",
                    }
                    .to_string(),
                ))
            }
            "jsonb_path_exists" => {
                let vals = eval_args(args, row, group, params)?;
                if vals.len() != 2 || vals.contains(&Value::Null) {
                    return Ok(Value::Null);
                }
                let doc = json_doc(&vals[0])?;
                let steps = parse_path_arg(&vals[1])?;
                Ok(Value::Bool(
                    crate::value::json_extract_steps(&doc, &steps).is_some(),
                ))
            }
            "jsonb_build_object" | "json_build_object" => {
                let vals = eval_args(args, row, group, params)?;
                if vals.len() % 2 != 0 {
                    return Err(VaziError::invalid(
                        "jsonb_build_object needs key/value pairs",
                    ));
                }
                let mut pairs = Vec::new();
                for pair in vals.chunks(2) {
                    pairs.push((
                        text_arg(&pair[0], "jsonb_build_object key")?,
                        value_to_json(&pair[1]),
                    ));
                }
                Ok(Value::Json(json_to_string(&JsonVal::Obj(pairs))))
            }
            "to_jsonb" | "to_json" => {
                let vals = eval_args(args, row, group, params)?;
                if vals.len() != 1 {
                    return Err(VaziError::invalid("to_jsonb(value) takes one argument"));
                }
                if vals[0] == Value::Null {
                    return Ok(Value::Null);
                }
                Ok(Value::Json(json_to_string(&value_to_json(&vals[0]))))
            }
            // ---- geospatial scalars (see crate::geo) ----
            "geo_point" | "geo_lat" | "geo_lon" | "geo_distance_km" | "geo_distance"
            | "geo_within_km" | "geo_within" | "geo_in_bbox" => {
                let vals = eval_args(args, row, group, params)?;
                crate::geo::eval_geo_func(bare, &vals)
                    .expect("geo name list and eval_geo_func agree")
            }
            _ => unreachable!("guarded by name list"),
        }
    })();
    Some(result)
}

// ---------------------------------------------------------------------------
// Set-returning functions over tables: graph_traverse, vector_search
// ---------------------------------------------------------------------------

/// Scan a table (unioning partition children) as row contexts,
/// applying the current session's RLS SELECT predicate. Used by the
/// graph/vector SRFs so they cannot bypass row security.
fn scan_table_ctx(
    db: &VaziDb,
    txn: TxnId,
    catalog: &Catalog,
    table: &TableDef,
    params: &[Value],
) -> Result<Vec<CtxRow>> {
    let predicate = rls_scan_predicate(catalog, table);
    let mut out = Vec::new();
    let mut push_rows = |rows: Vec<(u64, Record)>, source: &TableDef| -> Result<()> {
        for (_, record) in rows {
            // Remap partition-child records onto the parent columns.
            let parent_record = if source.id == table.id {
                record
            } else {
                let mut remapped = Record::new();
                for col in table.active_columns() {
                    if let Some(child_col) = source.column(&col.name) {
                        if let Some(v) = record.get(child_col.field_id) {
                            remapped.fields.insert(col.field_id, v.clone());
                        }
                    }
                }
                remapped
            };
            let ctx = row_ctx(table, &parent_record);
            if let Some(pred) = &predicate {
                if truthy(&eval(pred, Some(&ctx), None, params)?)? != Some(true) {
                    continue;
                }
            }
            out.push(ctx);
        }
        Ok(())
    };
    if catalog.is_partitioned(table.id) {
        for part in catalog.partitions_of(table.id) {
            if part.child_table_id == 0 {
                continue;
            }
            if let Some(child) = catalog.table_by_id(part.child_table_id).cloned() {
                let rows = db.engine().scan(txn, child.id)?;
                push_rows(rows, &child)?;
            }
        }
    } else {
        let rows = db.engine().scan(txn, table.id)?;
        push_rows(rows, table)?;
    }
    Ok(out)
}

pub(crate) fn ctx_value(ctx: &CtxRow, column: &str) -> Value {
    ctx.cols
        .iter()
        .find(|c| c.name.eq_ignore_ascii_case(column))
        .map(|c| c.value.clone())
        .unwrap_or(Value::Null)
}

fn node_key(v: &Value) -> Vec<u8> {
    vazi_txn::canonical_key(v)
}

/// Columns a graph/vector SRF returns, for EXPLAIN/planning without
/// executing it. None when the table argument is not a literal or
/// the table does not exist (execution then errors properly).
pub fn srf_columns(catalog: &Catalog, table_ref: &TableRef) -> Option<Vec<String>> {
    match table_ref.name.as_str() {
        "graph_traverse" => Some(
            ["node", "depth", "path", "parent"]
                .iter()
                .map(|s| s.to_string())
                .collect(),
        ),
        "vector_search" | "vector_search_ann" => {
            let args = table_ref.func_args.as_ref()?;
            let table_name = match args.first() {
                Some(Expr::Literal(Value::Text(s))) => s.clone(),
                _ => return None,
            };
            let table = catalog.table(&table_name)?;
            let mut columns: Vec<String> = table
                .active_columns()
                .iter()
                .map(|c| c.name.clone())
                .collect();
            columns.push("distance".to_string());
            columns.push("similarity".to_string());
            Some(columns)
        }
        _ => None,
    }
}

/// Materialise graph_traverse / vector_search in FROM. Returns None
/// for other function names.
pub fn materialize_table_srf(
    db: &VaziDb,
    txn: TxnId,
    catalog: &Catalog,
    table_ref: &TableRef,
    params: &[Value],
) -> Option<Result<Materialized>> {
    match table_ref.name.as_str() {
        "graph_traverse" => Some(graph_traverse(db, txn, catalog, table_ref, params)),
        "vector_search" => Some(vector_search(db, txn, catalog, table_ref, params)),
        "vector_search_ann" => Some(crate::ann::vector_search_ann_srf(
            db, txn, catalog, table_ref, params,
        )),
        _ => None,
    }
}

pub(crate) fn srf_arg_values(table_ref: &TableRef, params: &[Value]) -> Result<Vec<Value>> {
    let func_args = table_ref.func_args.as_deref().unwrap_or(&[]);
    let mut vals = Vec::with_capacity(func_args.len());
    for arg in func_args {
        let mut refs = Vec::new();
        arg.column_refs(&mut refs);
        if !refs.is_empty() {
            return Err(VaziError::invalid(format!(
                "{}() in FROM cannot reference columns (LATERAL is not supported)",
                table_ref.name
            )));
        }
        vals.push(eval(arg, None, None, params)?);
    }
    Ok(vals)
}

fn resolve_srf_table<'a>(catalog: &'a Catalog, vals: &[Value], func: &str) -> Result<&'a TableDef> {
    let name = match vals.first() {
        Some(Value::Text(s)) => s.clone(),
        _ => {
            return Err(VaziError::invalid(format!(
                "{func}('table', ...) needs the edge/table name as a text literal"
            )))
        }
    };
    catalog.table(&name).ok_or_else(|| {
        VaziError::new(
            ErrorCode::UndefinedTable,
            format!("table {name} does not exist"),
        )
    })
}

/// graph_traverse('edges', 'from_col', 'to_col', start[, max_depth
/// [, direction]]) -- breadth-first traversal over an edge table.
/// direction: 'out' (default), 'in', 'both'. Returns one row per
/// reached node: node, depth, path ('a>b>c' display form), parent.
/// Cycles are safe (each node visited once, shortest depth first).
/// Node values keep their stored type (int/text/uuid/...).
fn graph_traverse(
    db: &VaziDb,
    txn: TxnId,
    catalog: &Catalog,
    table_ref: &TableRef,
    params: &[Value],
) -> Result<Materialized> {
    let vals = srf_arg_values(table_ref, params)?;
    if vals.len() < 4 || vals.len() > 6 {
        return Err(VaziError::invalid(
            "graph_traverse('edges', 'from_col', 'to_col', start[, max_depth[, 'out'|'in'|'both']])",
        ));
    }
    let table = resolve_srf_table(catalog, &vals, "graph_traverse")?;
    let from_col = text_arg(&vals[1], "graph_traverse from_col")?;
    let to_col = text_arg(&vals[2], "graph_traverse to_col")?;
    for col in [&from_col, &to_col] {
        if table.column(col).is_none() {
            return Err(VaziError::new(
                ErrorCode::UndefinedColumn,
                format!("column {col} does not exist on {}", table.name),
            ));
        }
    }
    let start = vals[3].clone();
    if start == Value::Null {
        return Err(VaziError::invalid(
            "graph_traverse start node must not be NULL",
        ));
    }
    let max_depth = if vals.len() >= 5 {
        int_arg(&vals[4], "graph_traverse max_depth")?
    } else {
        10
    };
    if !(0..=1000).contains(&max_depth) {
        return Err(VaziError::invalid(
            "graph_traverse max_depth must be between 0 and 1000",
        ));
    }
    let direction = if vals.len() >= 6 {
        text_arg(&vals[5], "graph_traverse direction")?.to_ascii_lowercase()
    } else {
        "out".to_string()
    };
    if !matches!(direction.as_str(), "out" | "in" | "both") {
        return Err(VaziError::invalid(
            "graph_traverse direction must be 'out', 'in' or 'both'",
        ));
    }
    let rows = scan_table_ctx(db, txn, catalog, table, params)?;
    // Adjacency: node key -> (node value, neighbours in edge order).
    let mut adjacency: HashMap<Vec<u8>, Vec<Value>> = HashMap::new();
    for row in &rows {
        let from = ctx_value(row, &from_col);
        let to = ctx_value(row, &to_col);
        if from == Value::Null || to == Value::Null {
            continue;
        }
        if direction == "out" || direction == "both" {
            adjacency
                .entry(node_key(&from))
                .or_default()
                .push(to.clone());
        }
        if direction == "in" || direction == "both" {
            adjacency
                .entry(node_key(&to))
                .or_default()
                .push(from.clone());
        }
    }
    let columns: Vec<String> = ["node", "depth", "path", "parent"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    let mut out_rows: Vec<Vec<Value>> = Vec::new();
    let mut visited: HashSet<Vec<u8>> = HashSet::new();
    // (node, depth, path values, parent)
    let mut queue: VecDeque<(Value, i64, Vec<Value>, Value)> = VecDeque::new();
    visited.insert(node_key(&start));
    queue.push_back((start.clone(), 0, vec![start], Value::Null));
    while let Some((node, depth, path, parent)) = queue.pop_front() {
        out_rows.push(vec![
            node.clone(),
            Value::Int64(depth),
            Value::Text(path.iter().map(format_value).collect::<Vec<_>>().join(">")),
            parent,
        ]);
        if out_rows.len() > 1_000_000 {
            return Err(VaziError::invalid(
                "graph_traverse result too large (over 1,000,000 nodes)",
            ));
        }
        if depth >= max_depth {
            continue;
        }
        if let Some(neighbours) = adjacency.get(&node_key(&node)) {
            for neighbour in neighbours {
                if visited.insert(node_key(neighbour)) {
                    let mut next_path = path.clone();
                    next_path.push(neighbour.clone());
                    queue.push_back((neighbour.clone(), depth + 1, next_path, node.clone()));
                }
            }
        }
    }
    Ok(Materialized {
        columns: apply_column_aliases(table_ref, columns)?,
        rows: out_rows,
        label: "Graph Traverse".into(),
    })
}

/// vector_search('table', 'vector_col', query, k[, metric]) -- exact
/// top-k nearest neighbours. Returns every table column plus
/// `distance` and `similarity`, ordered by distance ascending
/// (inner_product orders by descending dot product; distance is the
/// negative dot product, pgvector <#> semantics). metric: 'cosine'
/// (default), 'l2', 'inner_product'. When a vector index exists on
/// the column its metric must match the requested metric.
fn vector_search(
    db: &VaziDb,
    txn: TxnId,
    catalog: &Catalog,
    table_ref: &TableRef,
    params: &[Value],
) -> Result<Materialized> {
    let vals = srf_arg_values(table_ref, params)?;
    if vals.len() == 6 {
        // 6th argument = nprobe: opt-in IVF approximate search
        // (see crate::ann). Without it this function stays exact.
        return crate::ann::vector_search_ann_vals(db, txn, catalog, table_ref, &vals, params);
    }
    if vals.len() < 4 || vals.len() > 5 {
        return Err(VaziError::invalid(
            "vector_search('table', 'vector_col', query, k[, 'cosine'|'l2'|'inner_product'[, nprobe]])",
        ));
    }
    let table = resolve_srf_table(catalog, &vals, "vector_search")?;
    let column_name = text_arg(&vals[1], "vector_search vector_col")?;
    let column = table.column(&column_name).ok_or_else(|| {
        VaziError::new(
            ErrorCode::UndefinedColumn,
            format!("column {column_name} does not exist on {}", table.name),
        )
    })?;
    if vals[2] == Value::Null {
        return Err(VaziError::invalid(
            "vector_search query vector must not be NULL",
        ));
    }
    let query = Vector::from_value(&vals[2])?;
    if let vazi_catalog::SqlType::Vector(Some(dim)) = column.ty {
        if query.dim() != dim as usize {
            return Err(VaziError::new(
                ErrorCode::TypeMismatch,
                format!(
                    "query vector dimension {} does not match column {} VECTOR({dim})",
                    query.dim(),
                    column.name
                ),
            ));
        }
    }
    let k = int_arg(&vals[3], "vector_search k")?;
    if !(1..=100_000).contains(&k) {
        return Err(VaziError::invalid(
            "vector_search k must be between 1 and 100000",
        ));
    }
    let metric = if vals.len() >= 5 {
        text_arg(&vals[4], "vector_search metric")?.to_ascii_lowercase()
    } else {
        "cosine".to_string()
    };
    let metric = match metric.as_str() {
        "cosine" => "cosine",
        "l2" | "euclidean" => "l2",
        "inner_product" | "ip" | "dot" => "inner_product",
        other => {
            return Err(VaziError::invalid(format!(
                "unknown vector_search metric {other} (cosine, l2, inner_product)"
            )))
        }
    };
    if let Some(vindex) = catalog.vector_index_for(table.id, column.field_id) {
        if vindex.metric != metric {
            return Err(VaziError::invalid(format!(
                "vector index on {}.{} uses metric {}; vector_search requested {metric}",
                table.name, column.name, vindex.metric
            )));
        }
    }
    let rows = scan_table_ctx(db, txn, catalog, table, params)?;
    let mut scored: Vec<(f64, f64, Vec<Value>)> = Vec::new();
    for row in &rows {
        let raw = ctx_value(row, &column.name);
        if raw == Value::Null {
            continue;
        }
        let candidate = Vector::from_value(&raw)?;
        let (distance, similarity) = match metric {
            "cosine" => (
                query.cosine_distance(&candidate)?,
                query.cosine_similarity(&candidate)?,
            ),
            "l2" => {
                let d = query.l2_distance(&candidate)?;
                (d, 1.0 / (1.0 + d))
            }
            _ => {
                let dot = query.dot(&candidate)?;
                (-dot, dot)
            }
        };
        let mut values: Vec<Value> = table
            .active_columns()
            .iter()
            .map(|c| ctx_value(row, &c.name))
            .collect();
        values.push(Value::Float64(distance));
        values.push(Value::Float64(similarity));
        scored.push((distance, similarity, values));
    }
    scored.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
    scored.truncate(k as usize);
    let mut columns: Vec<String> = table
        .active_columns()
        .iter()
        .map(|c| c.name.clone())
        .collect();
    columns.push("distance".to_string());
    columns.push("similarity".to_string());
    Ok(Materialized {
        columns: apply_column_aliases(table_ref, columns)?,
        rows: scored.into_iter().map(|(_, _, row)| row).collect(),
        label: "Vector Exact Search".into(),
    })
}

pub(crate) fn apply_column_aliases(
    table_ref: &TableRef,
    columns: Vec<String>,
) -> Result<Vec<String>> {
    if table_ref.column_aliases.is_empty() {
        return Ok(columns);
    }
    if table_ref.column_aliases.len() != columns.len() {
        return Err(VaziError::invalid(format!(
            "{}() returns {} column(s) but {} aliases were given",
            table_ref.name,
            columns.len(),
            table_ref.column_aliases.len()
        )));
    }
    Ok(table_ref.column_aliases.clone())
}

/// Deterministic k-means centroids for a vector index build
/// (farthest-point seeding, fixed iterations, no randomness -- the
/// same data always builds the same index). Returns at most `lists`
/// centroids; fewer when there are fewer distinct vectors.
pub fn build_centroids(vectors: &[Vector], lists: u32) -> Vec<Vec<f32>> {
    if vectors.is_empty() || lists == 0 {
        return Vec::new();
    }
    let dim = vectors[0].dim();
    let usable: Vec<&Vector> = vectors.iter().filter(|v| v.dim() == dim).collect();
    if usable.is_empty() {
        return Vec::new();
    }
    let k = (lists as usize).min(usable.len());
    // Farthest-point seeding starting from the first vector.
    let mut centroids: Vec<Vec<f32>> = vec![usable[0].0.clone()];
    while centroids.len() < k {
        let mut best: Option<(&Vector, f64)> = None;
        for candidate in &usable {
            let nearest = centroids
                .iter()
                .map(|c| {
                    c.iter()
                        .zip(&candidate.0)
                        .map(|(a, b)| {
                            let d = *a as f64 - *b as f64;
                            d * d
                        })
                        .sum::<f64>()
                })
                .fold(f64::INFINITY, f64::min);
            if best.map(|(_, d)| nearest > d).unwrap_or(true) {
                best = Some((candidate, nearest));
            }
        }
        match best {
            Some((vector, dist)) if dist > 0.0 => centroids.push(vector.0.clone()),
            _ => break,
        }
    }
    for _ in 0..16 {
        let mut sums = vec![vec![0f64; dim]; centroids.len()];
        let mut counts = vec![0usize; centroids.len()];
        for vector in &usable {
            let mut best_idx = 0;
            let mut best_dist = f64::INFINITY;
            for (i, centroid) in centroids.iter().enumerate() {
                let dist: f64 = centroid
                    .iter()
                    .zip(&vector.0)
                    .map(|(a, b)| {
                        let d = *a as f64 - *b as f64;
                        d * d
                    })
                    .sum();
                if dist < best_dist {
                    best_dist = dist;
                    best_idx = i;
                }
            }
            counts[best_idx] += 1;
            for (j, x) in vector.0.iter().enumerate() {
                sums[best_idx][j] += *x as f64;
            }
        }
        let mut moved = false;
        for i in 0..centroids.len() {
            if counts[i] == 0 {
                continue;
            }
            for j in 0..dim {
                let next = (sums[i][j] / counts[i] as f64) as f32;
                if (next - centroids[i][j]).abs() > 1e-6 {
                    moved = true;
                }
                centroids[i][j] = next;
            }
        }
        if !moved {
            break;
        }
    }
    centroids
}

// ---------------------------------------------------------------------------
// search_path resolution
// ---------------------------------------------------------------------------

/// Resolve an unqualified table/view name against search_path:
/// first schema in the path that contains it wins; `public` means
/// the stored unqualified name. Returns the stored name when it
/// differs from the input. Qualified names and unknown names are
/// returned unchanged (execution errors properly for the latter).
fn resolve_search_path(catalog: &Catalog, name: &str, path: &[String]) -> String {
    if split_qualified(name).0.is_some() || path.is_empty() {
        return name.to_string();
    }
    for schema in path {
        let candidate = if schema.eq_ignore_ascii_case("public") {
            name.to_string()
        } else {
            format!("{schema}.{name}")
        };
        let exists = catalog
            .tables
            .iter()
            .any(|t| t.name.eq_ignore_ascii_case(&candidate))
            || catalog
                .views
                .iter()
                .any(|v| v.name.eq_ignore_ascii_case(&candidate));
        if exists {
            return candidate;
        }
    }
    name.to_string()
}

fn rewrite_table_ref(catalog: &Catalog, table_ref: &mut TableRef, path: &[String]) {
    if table_ref.func_args.is_none() && !table_ref.name.is_empty() {
        table_ref.name = resolve_search_path(catalog, &table_ref.name, path);
    }
}

fn rewrite_select(catalog: &Catalog, select: &mut SelectStmt, path: &[String]) {
    // CTE names shadow tables; do not rewrite references to them.
    let cte_names: Vec<String> = select
        .ctes
        .iter()
        .map(|c| c.name.to_ascii_lowercase())
        .collect();
    for cte in select.ctes.iter_mut() {
        rewrite_select(catalog, &mut cte.select, path);
    }
    if !cte_names.contains(&select.from.name.to_ascii_lowercase()) {
        rewrite_table_ref(catalog, &mut select.from, path);
    }
    for join in select.joins.iter_mut() {
        if !cte_names.contains(&join.table.name.to_ascii_lowercase()) {
            rewrite_table_ref(catalog, &mut join.table, path);
        }
    }
    for (_, _, part) in select.unions.iter_mut() {
        rewrite_select(catalog, part, path);
    }
}

/// Apply the session search_path to a statement's table references.
/// Only unqualified names are rewritten, and only when a schema in
/// the path actually contains the object -- with the default path
/// (public) this is a no-op, preserving historical behaviour.
pub fn apply_search_path(catalog: &Catalog, stmt: &mut Statement, path: &[String]) {
    if path.is_empty() || (path.len() == 1 && path[0].eq_ignore_ascii_case("public")) {
        return;
    }
    match stmt {
        Statement::Select(select) => rewrite_select(catalog, select, path),
        Statement::Insert { table, select, .. } => {
            *table = resolve_search_path(catalog, table, path);
            if let Some(select) = select {
                rewrite_select(catalog, select, path);
            }
        }
        Statement::Update { table, from, .. } => {
            *table = resolve_search_path(catalog, table, path);
            for table_ref in from.iter_mut() {
                rewrite_table_ref(catalog, table_ref, path);
            }
        }
        Statement::Delete { table, using, .. } => {
            *table = resolve_search_path(catalog, table, path);
            for table_ref in using.iter_mut() {
                rewrite_table_ref(catalog, table_ref, path);
            }
        }
        Statement::Truncate { tables, .. } => {
            for table in tables.iter_mut() {
                *table = resolve_search_path(catalog, table, path);
            }
        }
        Statement::Explain { inner, .. } => apply_search_path(catalog, inner, path),
        _ => {}
    }
}

/// Parse a search_path setting value: `app, public` (quotes optional).
pub fn parse_search_path(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(|part| part.trim().trim_matches('"').trim_matches('\'').to_string())
        .filter(|part| !part.is_empty())
        .collect()
}
