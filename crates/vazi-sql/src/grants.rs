//! Phase B table/column-level permissions (GRANT/REVOKE).
//!
//! Model (documented honestly, differs from strict SQL default-deny):
//! - Roles (admin/readwrite/readonly) remain the baseline, enforced by
//!   the server as before. Admins bypass grants.
//! - `GRANT <priv> [(cols)] ON <table|*> TO <user>` makes that user
//!   **restricted**: from then on, every table/column access by that
//!   user needs a matching grant (table-level, or column-level
//!   covering every referenced column). Users with no grants keep
//!   role-baseline access, so existing deployments do not break.
//! - `GRANT ... TO public` adds a grant for everyone without
//!   restricting anyone.
//! - `REVOKE <priv> [(cols)] ON <table> FROM <user>` removes matching
//!   grants (the user stays restricted).
//!   `REVOKE ALL PRIVILEGES ON ALL TABLES FROM <user>` clears all of
//!   the user's grants *and* the restriction (back to role baseline).
//! - Enforcement runs in SQL execution for sessions with an identity
//!   (VZP/REST/PG set it from the authenticated user/token; embedded
//!   sessions without identity are unrestricted, like a local admin).
//! - WHERE/GROUP BY/ORDER BY/RETURNING column references require
//!   SELECT on those columns; UPDATE requires UPDATE on set columns
//!   plus SELECT on referenced columns; DELETE requires a table-level
//!   DELETE grant. Selecting from a view requires grants on the view,
//!   not its underlying tables (owner-rights, like PostgreSQL).
//! - Correlated subquery references resolve against the outer query's
//!   sources when they do not resolve inside the subquery.
//! - Table-reading SRFs (`graph_traverse`, `vector_search`,
//!   `vector_search_ann`) require SELECT on the named table/columns
//!   in SELECT, UPDATE..FROM and DELETE..USING alike; a non-literal
//!   table/column argument is denied for restricted users (it cannot
//!   be checked). Statements touching only session TEMP tables skip
//!   grant checks only when they contain no subquery, table-reading
//!   SRF, or sensitive function anywhere inside.
//! - Sensitive functions: restricted users need a SELECT grant on
//!   the sequence name for `nextval`/`currval` and an UPDATE grant
//!   on it for `setval` (sequences are grantable objects);
//!   `pg_advisory_lock`/`pg_try_advisory_lock`/`pg_advisory_unlock`
//!   are admin-only (no lock privilege exists to grant).
//! - SHOW TABLES/DESCRIBE metadata stays visible to restricted users.
//! - TRUNCATE is admin-only here (like DDL), for restricted and
//!   unrestricted non-admins alike: it is a mass delete with
//!   CASCADE / RESTART IDENTITY, and no TRUNCATE privilege exists to
//!   grant. CALL is not gated here beyond the procedure body's own
//!   statements (each re-checked as it executes); the server role
//!   layer requires readwrite for CALL, since bodies are DML/SELECT
//!   only (validated at CREATE PROCEDURE).
//! - The change feed (REST /v1/changes, WebSocket) filters events
//!   through [`change_event_visible`]: restricted users (and everyone
//!   under strict_permissions) only see events on tables/columns
//!   they hold SELECT on; admins and unrestricted users keep the
//!   role-baseline view they could already SELECT.

use crate::parser::{Expr, Privilege, Projection, SelectStmt, Statement};
use std::collections::HashSet;
use vazi_catalog::Catalog;
use vazi_core::{ErrorCode, Result, VaziError};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Grant {
    pub grantee: String,
    /// Table name (lowercase) or "*" for all tables.
    pub table: String,
    pub privilege: Privilege,
    /// None = table-level; Some(cols) = column-level (lowercase).
    pub columns: Option<Vec<String>>,
}

#[derive(Debug, Clone, Default)]
pub struct GrantStore {
    pub grants: Vec<Grant>,
    /// Users under grant enforcement (see module docs).
    pub restricted_users: HashSet<String>,
}

/// Percent-escape one field for the v2 grant-store format: every byte
/// outside `[A-Za-z0-9_.-]` becomes `%XX`, so names containing spaces,
/// commas, newlines or `%` itself cannot inject extra fields/lines.
/// The empty string encodes as a lone `%` (escape output never
/// contains a lone `%`: a literal `%` becomes `%25`).
fn escape_field(s: &str) -> String {
    if s.is_empty() {
        return "%".into();
    }
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn unescape_field(s: &str) -> Result<String> {
    if s == "%" {
        return Ok(String::new());
    }
    let bytes = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = s.get(i + 1..i + 3).ok_or_else(|| {
                VaziError::encoding(format!("bad escape in grant store field: {s:?}"))
            })?;
            out.push(u8::from_str_radix(hex, 16).map_err(|_| {
                VaziError::encoding(format!("bad escape in grant store field: {s:?}"))
            })?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out)
        .map_err(|_| VaziError::encoding(format!("bad utf8 in grant store field: {s:?}")))
}

/// True when the legacy space/comma format can represent this field
/// unambiguously (no separators, no `%`, non-empty).
fn field_is_legacy_safe(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}

impl GrantStore {
    pub fn serialize(&self) -> String {
        // Legacy format is kept byte-identical when every field is
        // representable in it; otherwise the whole store switches to
        // the escaped v2 format (header line), which older binaries
        // reject loudly instead of mis-parsing separator injection.
        let needs_v2 = self
            .restricted_users
            .iter()
            .any(|u| !field_is_legacy_safe(u))
            || self.grants.iter().any(|g| {
                !field_is_legacy_safe(&g.grantee)
                    || !field_is_legacy_safe(&g.table)
                    || g.columns.as_ref().is_some_and(|cols| {
                        cols.is_empty() || cols.iter().any(|c| !field_is_legacy_safe(c))
                    })
            });
        let mut out = String::new();
        if needs_v2 {
            out.push_str("vazi-grants 2\n");
            for user in &self.restricted_users {
                out.push_str(&format!("restricted {}\n", escape_field(user)));
            }
            for g in &self.grants {
                let columns = match &g.columns {
                    None => "*".to_string(),
                    Some(cols) => format!(
                        "{}:{}",
                        cols.len(),
                        cols.iter()
                            .map(|c| escape_field(c))
                            .collect::<Vec<_>>()
                            .join(",")
                    ),
                };
                out.push_str(&format!(
                    "grant {} {} {} {}\n",
                    escape_field(&g.grantee),
                    escape_field(&g.table),
                    g.privilege.as_str(),
                    columns
                ));
            }
            return out;
        }
        for user in &self.restricted_users {
            out.push_str(&format!("restricted {user}\n"));
        }
        for g in &self.grants {
            out.push_str(&format!(
                "grant {} {} {} {}\n",
                g.grantee,
                g.table,
                g.privilege.as_str(),
                g.columns
                    .as_ref()
                    .map(|cols| cols.join(","))
                    .unwrap_or_else(|| "*".into())
            ));
        }
        out
    }

    pub fn deserialize(text: &str) -> Result<Self> {
        let mut store = GrantStore::default();
        let mut lines = text.lines().peekable();
        if lines.peek() == Some(&"vazi-grants 2") {
            lines.next();
            for line in lines {
                let parts: Vec<&str> = line.split_whitespace().collect();
                match parts.as_slice() {
                    ["restricted", user] => {
                        store.restricted_users.insert(unescape_field(user)?);
                    }
                    ["grant", grantee, table, privilege, columns] => {
                        let columns = if *columns == "*" {
                            None
                        } else {
                            let (count, rest) = columns.split_once(':').ok_or_else(|| {
                                VaziError::encoding(format!("bad grant store columns: {line:?}"))
                            })?;
                            let count: usize = count.parse().map_err(|_| {
                                VaziError::encoding(format!("bad grant store columns: {line:?}"))
                            })?;
                            let cols: Vec<String> = if count == 0 {
                                if !rest.is_empty() {
                                    return Err(VaziError::encoding(format!(
                                        "bad grant store columns: {line:?}"
                                    )));
                                }
                                Vec::new()
                            } else {
                                rest.split(',')
                                    .map(unescape_field)
                                    .collect::<Result<Vec<_>>>()?
                            };
                            if cols.len() != count {
                                return Err(VaziError::encoding(format!(
                                    "bad grant store columns: {line:?}"
                                )));
                            }
                            Some(cols)
                        };
                        store.grants.push(Grant {
                            grantee: unescape_field(grantee)?,
                            table: unescape_field(table)?,
                            privilege: Privilege::parse(privilege).ok_or_else(|| {
                                VaziError::encoding(format!("bad privilege in grant store: {line}"))
                            })?,
                            columns,
                        });
                    }
                    [] => {}
                    _ => {
                        return Err(VaziError::encoding(format!(
                            "bad grant store line: {line:?}"
                        )))
                    }
                }
            }
            return Ok(store);
        }
        for line in lines {
            let parts: Vec<&str> = line.split_whitespace().collect();
            match parts.as_slice() {
                ["restricted", user] => {
                    store.restricted_users.insert(user.to_string());
                }
                ["grant", grantee, table, privilege, columns] => {
                    store.grants.push(Grant {
                        grantee: grantee.to_string(),
                        table: table.to_string(),
                        privilege: Privilege::parse(privilege).ok_or_else(|| {
                            VaziError::encoding(format!("bad privilege in grant store: {line}"))
                        })?,
                        columns: if *columns == "*" {
                            None
                        } else {
                            Some(columns.split(',').map(|c| c.to_string()).collect())
                        },
                    });
                }
                [] => {}
                _ => {
                    return Err(VaziError::encoding(format!(
                        "bad grant store line: {line:?}"
                    )))
                }
            }
        }
        Ok(store)
    }

    pub fn apply_grant(
        &mut self,
        privileges: &[(Privilege, Option<Vec<String>>)],
        table: &str,
        grantee: &str,
    ) {
        let grantee = grantee.to_ascii_lowercase();
        if grantee != "public" {
            self.restricted_users.insert(grantee.clone());
        }
        for (privilege, columns) in privileges {
            let grant = Grant {
                grantee: grantee.clone(),
                table: table.to_ascii_lowercase(),
                privilege: *privilege,
                columns: columns
                    .as_ref()
                    .map(|cols| cols.iter().map(|c| c.to_ascii_lowercase()).collect()),
            };
            if !self.grants.contains(&grant) {
                self.grants.push(grant);
            }
        }
    }

    /// Returns true when this was the clear-all form.
    pub fn apply_revoke(
        &mut self,
        privileges: &[(Privilege, Option<Vec<String>>)],
        table: &str,
        grantee: &str,
    ) -> bool {
        let grantee = grantee.to_ascii_lowercase();
        let table = table.to_ascii_lowercase();
        if table == "*"
            && privileges
                .iter()
                .any(|(p, cols)| *p == Privilege::All && cols.is_none())
        {
            self.grants.retain(|g| g.grantee != grantee);
            self.restricted_users.remove(&grantee);
            return true;
        }
        for (privilege, columns) in privileges {
            let columns: Option<Vec<String>> = columns
                .as_ref()
                .map(|cols| cols.iter().map(|c| c.to_ascii_lowercase()).collect());
            self.grants.retain(|g| {
                let matches = g.grantee == grantee
                    && g.table == table
                    && (g.privilege == *privilege || *privilege == Privilege::All)
                    && match (&g.columns, &columns) {
                        (_, None) => true,
                        (Some(granted), Some(revoked)) => {
                            revoked.iter().all(|c| granted.contains(c))
                        }
                        // Column revoke against a table-level grant:
                        // keep the grant (documented; revoke the
                        // table-level privilege to remove it).
                        (None, Some(_)) => false,
                    };
                !matches
            });
        }
        false
    }

    fn is_restricted(&self, user: &str) -> bool {
        self.restricted_users.contains(&user.to_ascii_lowercase())
    }

    fn allowed(&self, user: &str, privilege: Privilege, table: &str, columns: &[String]) -> bool {
        let user = user.to_ascii_lowercase();
        let table = table.to_ascii_lowercase();
        self.grants.iter().any(|g| {
            (g.grantee == user || g.grantee == "public")
                && (g.table == table || g.table == "*")
                && (g.privilege == privilege || g.privilege == Privilege::All)
                && match &g.columns {
                    None => true,
                    Some(granted) => columns
                        .iter()
                        .all(|c| granted.contains(&c.to_ascii_lowercase())),
                }
        })
    }
}

fn denied(user: &str, privilege: Privilege, table: &str, columns: &[String]) -> VaziError {
    VaziError::new(
        ErrorCode::PermissionDenied,
        format!(
            "permission denied: user {user} has no {} grant on {}({}) (see SHOW GRANTS)",
            privilege.as_str(),
            table,
            columns.join(", ")
        ),
    )
}

fn table_columns(catalog: &Catalog, table: &str) -> Option<Vec<String>> {
    if let Some(t) = catalog.table(table) {
        return Some(
            t.active_columns()
                .iter()
                .map(|c| c.name.to_ascii_lowercase())
                .collect(),
        );
    }
    catalog
        .view(table)
        .map(|v| v.columns.iter().map(|c| c.to_ascii_lowercase()).collect())
}

/// Collect local column refs from an expression, recursing into
/// subqueries as separate selects (checked against their own sources).
/// Side-effecting functions that need their own privilege check
/// (see `Checker::check_sensitive`): (lowercase name, literal first
/// argument when it is a plain string literal).
pub(crate) type SensitiveCall = (String, Option<String>);

pub(crate) const SENSITIVE_FUNCS: &[&str] = &[
    "nextval",
    "currval",
    "setval",
    "pg_advisory_lock",
    "pg_try_advisory_lock",
    "pg_advisory_unlock",
];

fn sensitive_call(name: &str, args: &[Expr]) -> Option<SensitiveCall> {
    let lower = name.to_ascii_lowercase();
    if !SENSITIVE_FUNCS.contains(&lower.as_str()) {
        return None;
    }
    let literal = match args.first() {
        Some(Expr::Literal(vazi_types::Value::Text(t))) => Some(t.clone()),
        _ => None,
    };
    Some((lower, literal))
}

/// True when an expression contains no subquery and no sensitive
/// function call. Used by the TEMP-table fast path in `lib.rs`: a
/// statement touching only session TEMP tables may skip grant checks
/// only when nothing inside it can reach permanent data or a
/// side-effecting function.
pub(crate) fn expr_is_plain(expr: &Expr) -> bool {
    let mut refs = Vec::new();
    let mut subs = Vec::new();
    let mut sensitive = Vec::new();
    expr_refs(expr, &mut refs, &mut subs, &mut sensitive);
    subs.is_empty() && sensitive.is_empty()
}

fn expr_refs(
    expr: &Expr,
    local: &mut Vec<(Option<String>, String)>,
    subqueries: &mut Vec<SelectStmt>,
    sensitive: &mut Vec<SensitiveCall>,
) {
    match expr {
        Expr::Column { qualifier, name } => local.push((qualifier.clone(), name.clone())),
        Expr::Unary { expr, .. } => expr_refs(expr, local, subqueries, sensitive),
        Expr::Binary { left, right, .. } => {
            expr_refs(left, local, subqueries, sensitive);
            expr_refs(right, local, subqueries, sensitive);
        }
        Expr::IsNull { expr, .. } | Expr::IsBool { expr, .. } => {
            expr_refs(expr, local, subqueries, sensitive)
        }
        Expr::IsDistinct { expr, other, .. }
        | Expr::AnyAll {
            expr, array: other, ..
        }
        | Expr::Subscript { expr, index: other } => {
            expr_refs(expr, local, subqueries, sensitive);
            expr_refs(other, local, subqueries, sensitive);
        }
        Expr::In { expr, list, .. } => {
            expr_refs(expr, local, subqueries, sensitive);
            for e in list {
                expr_refs(e, local, subqueries, sensitive);
            }
        }
        Expr::Like { expr, pattern, .. } => {
            expr_refs(expr, local, subqueries, sensitive);
            expr_refs(pattern, local, subqueries, sensitive);
        }
        Expr::Between { expr, lo, hi, .. } => {
            expr_refs(expr, local, subqueries, sensitive);
            expr_refs(lo, local, subqueries, sensitive);
            expr_refs(hi, local, subqueries, sensitive);
        }
        Expr::Func {
            name,
            args,
            filter,
            agg_order,
            ..
        } => {
            if let Some(call) = sensitive_call(name, args) {
                sensitive.push(call);
            }
            for a in args {
                expr_refs(a, local, subqueries, sensitive);
            }
            if let Some(f) = filter {
                expr_refs(f, local, subqueries, sensitive);
            }
            for (a, _, _) in agg_order {
                expr_refs(a, local, subqueries, sensitive);
            }
        }
        Expr::JsonOp { expr, path, .. } => {
            expr_refs(expr, local, subqueries, sensitive);
            expr_refs(path, local, subqueries, sensitive);
        }
        Expr::Cast { expr, .. } => expr_refs(expr, local, subqueries, sensitive),
        Expr::Collate { expr, .. } | Expr::AtTimeZone { expr, .. } => {
            expr_refs(expr, local, subqueries, sensitive)
        }
        Expr::Window {
            name,
            args,
            partition_by,
            order_by,
            frame,
            ..
        } => {
            if let Some(call) = sensitive_call(name, args) {
                sensitive.push(call);
            }
            for a in args.iter().chain(partition_by.iter()) {
                expr_refs(a, local, subqueries, sensitive);
            }
            for (a, _, _) in order_by {
                expr_refs(a, local, subqueries, sensitive);
            }
            if let Some(frame) = frame {
                for bound in [&frame.start, &frame.end] {
                    match bound {
                        crate::parser::FrameBound::Preceding(e)
                        | crate::parser::FrameBound::Following(e) => {
                            expr_refs(e, local, subqueries, sensitive)
                        }
                        _ => {}
                    }
                }
            }
        }
        Expr::ArrayLiteral(items) => {
            for a in items {
                expr_refs(a, local, subqueries, sensitive);
            }
        }
        Expr::Case {
            operand,
            whens,
            else_,
        } => {
            if let Some(e) = operand {
                expr_refs(e, local, subqueries, sensitive);
            }
            for (a, b) in whens {
                expr_refs(a, local, subqueries, sensitive);
                expr_refs(b, local, subqueries, sensitive);
            }
            if let Some(e) = else_ {
                expr_refs(e, local, subqueries, sensitive);
            }
        }
        Expr::InSubquery { expr, select, .. } => {
            expr_refs(expr, local, subqueries, sensitive);
            subqueries.push((**select).clone());
        }
        Expr::Subquery(select) | Expr::Exists(select) => {
            subqueries.push((**select).clone());
        }
        Expr::Literal(_) | Expr::Param(_) | Expr::Default => {}
    }
}

struct Checker<'a> {
    store: &'a GrantStore,
    user: &'a str,
    catalog: &'a Catalog,
    /// Session TEMP table names (lowercase): the session owns them,
    /// so no grant is required on them even when a statement mixes
    /// TEMP tables with subqueries/SRFs that force the full check.
    /// A TEMP table shadows a permanent table of the same name in
    /// the session catalog, so name-based exemption matches what
    /// execution actually resolves.
    exempt: &'a HashSet<String>,
}

impl Checker<'_> {
    fn require(&self, privilege: Privilege, table: &str, columns: &[String]) -> Result<()> {
        // Grants are stored against the resolved schema-qualified
        // name; resolve however the statement referenced the table.
        let stored = self
            .catalog
            .table(table)
            .map(|t| t.name.clone())
            .or_else(|| self.catalog.view(table).map(|v| v.name.clone()))
            .unwrap_or_else(|| table.to_string());
        if self.exempt.contains(&stored.to_ascii_lowercase())
            || self.exempt.contains(&table.to_ascii_lowercase())
        {
            return Ok(());
        }
        if self.store.allowed(self.user, privilege, &stored, columns) {
            Ok(())
        } else {
            Err(denied(self.user, privilege, &stored, columns))
        }
    }

    /// Resolve refs against sources [(alias, table)] and require
    /// `privilege` on each resolved (table, column). Refs that do not
    /// resolve against the inner sources fall back to `outer` (the
    /// enclosing query's sources), so correlated subqueries cannot
    /// read outer columns the user has no grant on. Inner resolution
    /// wins, matching SQL shadowing. Unresolvable refs are left for
    /// the executor to error on.
    fn require_refs(
        &self,
        privilege: Privilege,
        sources: &[(String, String)],
        outer: &[(String, String)],
        refs: &[(Option<String>, String)],
    ) -> Result<()> {
        let resolve = |pool: &[(String, String)],
                       qualifier: &Option<String>,
                       column_lc: &str|
         -> Vec<String> {
            match qualifier {
                Some(q) => pool
                    .iter()
                    .filter(|(alias, table)| {
                        alias.eq_ignore_ascii_case(q) || table.eq_ignore_ascii_case(q)
                    })
                    .map(|(_, table)| table.clone())
                    .collect(),
                None => pool
                    .iter()
                    .filter(|(_, table)| {
                        table_columns(self.catalog, table)
                            .map(|cols| cols.iter().any(|c| c == column_lc))
                            .unwrap_or(false)
                    })
                    .map(|(_, table)| table.clone())
                    .collect(),
            }
        };
        for (qualifier, column) in refs {
            let column_lc = column.to_ascii_lowercase();
            let mut candidates = resolve(sources, qualifier, &column_lc);
            if candidates.is_empty() {
                candidates = resolve(outer, qualifier, &column_lc);
            }
            for table in candidates {
                self.require(privilege, &table, std::slice::from_ref(&column_lc))?;
            }
        }
        Ok(())
    }

    /// Privilege gate for side-effecting functions. Restricted (and
    /// strict-permissions) non-admin users may only advance/read a
    /// sequence they hold a SELECT grant on under the sequence's name
    /// (`GRANT SELECT ON <seq> TO <user>`), may only `setval` a
    /// sequence they hold UPDATE on, and may not take advisory locks
    /// at all (no lock privilege exists to grant; admin-only).
    /// A non-literal sequence name cannot be checked, so it is denied.
    fn check_sensitive(&self, calls: &[SensitiveCall]) -> Result<()> {
        for (name, literal) in calls {
            let deny = |what: String| {
                Err(VaziError::new(
                    ErrorCode::PermissionDenied,
                    format!("permission denied: user {} {what}", self.user),
                ))
            };
            match name.as_str() {
                "nextval" | "currval" => match literal {
                    Some(seq) if self.store.allowed(self.user, Privilege::Select, seq, &[]) => {}
                    Some(seq) => {
                        return deny(format!(
                            "has no SELECT grant on sequence {seq} required for {name}()"
                        ))
                    }
                    None => {
                        return deny(format!(
                            "may not call {name}() with a non-literal sequence name"
                        ))
                    }
                },
                "setval" => match literal {
                    Some(seq) if self.store.allowed(self.user, Privilege::Update, seq, &[]) => {}
                    Some(seq) => {
                        return deny(format!(
                            "has no UPDATE grant on sequence {seq} required for setval()"
                        ))
                    }
                    None => {
                        return deny(
                            "may not call setval() with a non-literal sequence name".into(),
                        )
                    }
                },
                _ => {
                    return deny(format!(
                        "may not call {name}() (advisory locks require the admin role)"
                    ))
                }
            }
        }
        Ok(())
    }

    /// graph_traverse/vector_search(_ann) read a table named by their
    /// first argument: require SELECT on the columns they expose.
    /// A non-literal table/column argument cannot be checked against
    /// grants, so it is denied for restricted users instead of
    /// silently bypassing the check. Argument expressions themselves
    /// are collected for ref/subquery/sensitive checking by the caller.
    fn check_srf(
        &self,
        table_ref: &crate::parser::TableRef,
        refs: &mut Vec<(Option<String>, String)>,
        subqueries: &mut Vec<SelectStmt>,
        sensitive: &mut Vec<SensitiveCall>,
    ) -> Result<()> {
        let Some(func_args) = &table_ref.func_args else {
            return Ok(());
        };
        for arg in func_args {
            expr_refs(arg, refs, subqueries, sensitive);
        }
        let literal = |i: usize| match func_args.get(i) {
            Some(Expr::Literal(vazi_types::Value::Text(s))) => Some(s.clone()),
            _ => None,
        };
        let deny_nonliteral = |what: &str| {
            Err(VaziError::new(
                ErrorCode::PermissionDenied,
                format!(
                    "permission denied: user {} may not call {}() with a non-literal {what} argument",
                    self.user, table_ref.name
                ),
            ))
        };
        match table_ref.name.as_str() {
            "graph_traverse" => {
                let Some(table) = literal(0) else {
                    return deny_nonliteral("table");
                };
                let mut cols = Vec::new();
                for i in [1, 2] {
                    if func_args.get(i).is_some() {
                        match literal(i) {
                            Some(c) => cols.push(c.to_ascii_lowercase()),
                            None => return deny_nonliteral("column"),
                        }
                    }
                }
                self.require(Privilege::Select, &table, &cols)?;
            }
            "vector_search" | "vector_search_ann" => {
                let Some(table) = literal(0) else {
                    return deny_nonliteral("table");
                };
                if func_args.get(1).is_some() && literal(1).is_none() {
                    return deny_nonliteral("column");
                }
                let cols = table_columns(self.catalog, &table).unwrap_or_default();
                self.require(Privilege::Select, &table, &cols)?;
            }
            _ => {}
        }
        Ok(())
    }

    fn check_select(
        &self,
        select: &SelectStmt,
        cte_names: &HashSet<String>,
        outer: &[(String, String)],
    ) -> Result<()> {
        let mut ctes = cte_names.clone();
        for cte in &select.ctes {
            // A recursive CTE references itself; register the name first
            // so the self-reference is not treated as a base table.
            let mut inner = ctes.clone();
            if cte.recursive {
                inner.insert(cte.name.to_ascii_lowercase());
            }
            self.check_select(&cte.select, &inner, outer)?;
            ctes.insert(cte.name.to_ascii_lowercase());
        }
        for (_, _, part) in &select.unions {
            self.check_select(part, &ctes, outer)?;
        }
        let mut sources: Vec<(String, String)> = Vec::new();
        for table_ref in std::iter::once(&select.from).chain(select.joins.iter().map(|j| &j.table))
        {
            if table_ref.func_args.is_none() && !ctes.contains(&table_ref.name.to_ascii_lowercase())
            {
                sources.push((table_ref.alias.clone(), table_ref.name.clone()));
            }
        }
        let mut refs: Vec<(Option<String>, String)> = Vec::new();
        let mut subqueries: Vec<SelectStmt> = Vec::new();
        let mut sensitive: Vec<SensitiveCall> = Vec::new();
        for table_ref in std::iter::once(&select.from).chain(select.joins.iter().map(|j| &j.table))
        {
            self.check_srf(table_ref, &mut refs, &mut subqueries, &mut sensitive)?;
        }
        // Even a bare `SELECT COUNT(*) FROM t` reads the table.
        for (_, table) in &sources {
            if table_columns(self.catalog, table).is_some()
                && !self.exempt.contains(&table.to_ascii_lowercase())
                && !self.store.allowed(self.user, Privilege::Select, table, &[])
            {
                return Err(denied(self.user, Privilege::Select, table, &[]));
            }
        }
        for projection in &select.projections {
            match projection {
                Projection::Star(qualifier) => {
                    for (alias, table) in &sources {
                        if qualifier
                            .as_ref()
                            .map(|q| alias.eq_ignore_ascii_case(q) || table.eq_ignore_ascii_case(q))
                            .unwrap_or(true)
                        {
                            if let Some(cols) = table_columns(self.catalog, table) {
                                self.require(Privilege::Select, table, &cols)?;
                            }
                        }
                    }
                }
                Projection::Expr(expr, _) => {
                    expr_refs(expr, &mut refs, &mut subqueries, &mut sensitive)
                }
            }
        }
        for join in &select.joins {
            expr_refs(&join.on, &mut refs, &mut subqueries, &mut sensitive);
        }
        if let Some(w) = &select.where_ {
            expr_refs(w, &mut refs, &mut subqueries, &mut sensitive);
        }
        for e in &select.group_by {
            expr_refs(e, &mut refs, &mut subqueries, &mut sensitive);
        }
        if let Some(h) = &select.having {
            expr_refs(h, &mut refs, &mut subqueries, &mut sensitive);
        }
        for (e, _, _) in &select.order_by {
            expr_refs(e, &mut refs, &mut subqueries, &mut sensitive);
        }
        if let Some(e) = &select.limit {
            expr_refs(e, &mut refs, &mut subqueries, &mut sensitive);
        }
        if let Some(e) = &select.offset {
            expr_refs(e, &mut refs, &mut subqueries, &mut sensitive);
        }
        self.check_sensitive(&sensitive)?;
        self.require_refs(Privilege::Select, &sources, outer, &refs)?;
        // Subqueries see this select's sources as their outer scope
        // (correlated references), on top of any enclosing scope.
        let mut sub_outer: Vec<(String, String)> = sources.clone();
        sub_outer.extend(outer.iter().cloned());
        for sub in &subqueries {
            self.check_select(sub, &ctes, &sub_outer)?;
        }
        Ok(())
    }

    fn check_returning(&self, table: &str, returning: &Option<Vec<Projection>>) -> Result<()> {
        if let Some(projections) = returning {
            for projection in projections {
                match projection {
                    Projection::Star(_) => {
                        if let Some(cols) = table_columns(self.catalog, table) {
                            self.require(Privilege::Select, table, &cols)?;
                        }
                    }
                    Projection::Expr(expr, _) => {
                        let mut refs = Vec::new();
                        let mut subs = Vec::new();
                        let mut sensitive = Vec::new();
                        expr_refs(expr, &mut refs, &mut subs, &mut sensitive);
                        self.check_sensitive(&sensitive)?;
                        let source = vec![(table.to_string(), table.to_string())];
                        self.require_refs(Privilege::Select, &source, &[], &refs)?;
                        for sub in &subs {
                            self.check_select(sub, &HashSet::new(), &source)?;
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

/// Enforce grants for one statement. `identity` is (username, is_admin);
/// None (embedded/local) and admins are unrestricted. Unrestricted
/// users (no grants ever issued to them) keep role-baseline access.
pub fn check_statement(
    store: &GrantStore,
    identity: Option<(&str, bool)>,
    catalog: &Catalog,
    stmt: &Statement,
) -> Result<()> {
    check_statement_exempt(store, identity, catalog, stmt, &HashSet::new())
}

/// Like [`check_statement`], with session TEMP table names exempt
/// from grant requirements (see `Checker::exempt`).
pub(crate) fn check_statement_exempt(
    store: &GrantStore,
    identity: Option<(&str, bool)>,
    catalog: &Catalog,
    stmt: &Statement,
    exempt: &HashSet<String>,
) -> Result<()> {
    let Some((user, is_admin)) = identity else {
        return Ok(());
    };
    if is_admin {
        return Ok(());
    }
    match stmt {
        Statement::Grant { .. } | Statement::Revoke { .. } => {
            return Err(VaziError::new(
                ErrorCode::PermissionDenied,
                "GRANT/REVOKE requires the admin role",
            ));
        }
        Statement::CreateTable { .. }
        | Statement::DropTable { .. }
        | Statement::AlterTable { .. }
        | Statement::CreateIndex { .. }
        | Statement::DropIndex { .. }
        | Statement::CreateView { .. }
        | Statement::DropView { .. }
        | Statement::CreateTrigger { .. }
        | Statement::DropTrigger { .. }
        | Statement::CreateSequence { .. }
        | Statement::CreatePartition { .. }
        | Statement::DropSequence { .. }
        | Statement::AlterSequence { .. }
        | Statement::Copy { .. }
        | Statement::Analyze(_)
        | Statement::CreateTableAs { .. }
        | Statement::CreateSchema { .. }
        | Statement::DropSchema { .. }
        | Statement::CreatePolicy { .. }
        | Statement::DropPolicy { .. }
        | Statement::CreateFunction { .. }
        | Statement::DropFunction { .. }
        | Statement::CreateProcedure { .. }
        | Statement::DropProcedure { .. }
        | Statement::Truncate { .. }
        | Statement::Vacuum { .. } => {
            return Err(VaziError::new(
                ErrorCode::PermissionDenied,
                "DDL/VACUUM/TRUNCATE requires the admin role",
            ));
        }
        Statement::Explain { inner, .. } => {
            return check_statement_exempt(store, identity, catalog, inner, exempt);
        }
        _ => {}
    }
    if !catalog.strict_permissions && !store.is_restricted(user) {
        return Ok(());
    }
    let checker = Checker {
        store,
        user,
        catalog,
        exempt,
    };
    match stmt {
        Statement::Select(select) => checker.check_select(select, &HashSet::new(), &[]),
        Statement::Insert {
            table,
            columns,
            rows,
            select,
            returning,
            on_conflict,
        } => {
            let cols = match columns {
                Some(cols) => cols.iter().map(|c| c.to_ascii_lowercase()).collect(),
                None => table_columns(catalog, table).unwrap_or_default(),
            };
            checker.require(Privilege::Insert, table, &cols)?;
            let mut refs = Vec::new();
            let mut subs = Vec::new();
            let mut sensitive = Vec::new();
            for row in rows {
                for expr in row {
                    expr_refs(expr, &mut refs, &mut subs, &mut sensitive);
                }
            }
            checker.check_sensitive(&sensitive)?;
            // Literal/param rows have no refs; subqueries still checked.
            for sub in &subs {
                checker.check_select(sub, &HashSet::new(), &[])?;
            }
            if let Some(select) = select {
                checker.check_select(select, &HashSet::new(), &[])?;
            }
            if let Some(crate::parser::OnConflict::DoUpdate { sets, where_, .. }) = on_conflict {
                let set_cols: Vec<String> =
                    sets.iter().map(|(c, _)| c.to_ascii_lowercase()).collect();
                checker.require(Privilege::Update, table, &set_cols)?;
                let mut refs = Vec::new();
                let mut subs = Vec::new();
                let mut sensitive = Vec::new();
                for (_, expr) in sets {
                    expr_refs(expr, &mut refs, &mut subs, &mut sensitive);
                }
                if let Some(w) = where_ {
                    expr_refs(w, &mut refs, &mut subs, &mut sensitive);
                }
                checker.check_sensitive(&sensitive)?;
                let source = vec![(table.clone(), table.clone())];
                checker.require_refs(Privilege::Select, &source, &[], &refs)?;
                for sub in &subs {
                    checker.check_select(sub, &HashSet::new(), &source)?;
                }
            }
            checker.check_returning(table, returning)
        }
        Statement::Update {
            table,
            alias,
            sets,
            from,
            where_,
            returning,
        } => {
            let set_cols: Vec<String> = sets.iter().map(|(c, _)| c.to_ascii_lowercase()).collect();
            checker.require(Privilege::Update, table, &set_cols)?;
            let mut refs = Vec::new();
            let mut subs = Vec::new();
            let mut sensitive = Vec::new();
            for (_, expr) in sets {
                expr_refs(expr, &mut refs, &mut subs, &mut sensitive);
            }
            if let Some(w) = where_ {
                expr_refs(w, &mut refs, &mut subs, &mut sensitive);
            }
            let mut sources = vec![(
                alias.clone().unwrap_or_else(|| table.clone()),
                table.clone(),
            )];
            for t in from {
                if t.func_args.is_none() {
                    sources.push((t.alias.clone(), t.name.clone()));
                    let all = table_columns(catalog, &t.name).unwrap_or_default();
                    if !all.is_empty() {
                        checker.require(Privilege::Select, &t.name, &[])?;
                    }
                } else {
                    // SRF in FROM reads its named table: same check
                    // as in SELECT (non-literal names denied).
                    checker.check_srf(t, &mut refs, &mut subs, &mut sensitive)?;
                }
            }
            checker.check_sensitive(&sensitive)?;
            checker.require_refs(Privilege::Select, &sources, &[], &refs)?;
            for sub in &subs {
                checker.check_select(sub, &HashSet::new(), &sources)?;
            }
            checker.check_returning(table, returning)
        }
        Statement::Delete {
            table,
            alias,
            using,
            where_,
            returning,
        } => {
            // DELETE needs a table-level grant (columns = all).
            let all = table_columns(catalog, table).unwrap_or_default();
            checker.require(Privilege::Delete, table, &all)?;
            let mut refs = Vec::new();
            let mut subs = Vec::new();
            let mut sensitive = Vec::new();
            if let Some(w) = where_ {
                expr_refs(w, &mut refs, &mut subs, &mut sensitive);
            }
            let mut sources = vec![(
                alias.clone().unwrap_or_else(|| table.clone()),
                table.clone(),
            )];
            for t in using {
                if t.func_args.is_none() {
                    sources.push((t.alias.clone(), t.name.clone()));
                    if table_columns(catalog, &t.name).is_some() {
                        checker.require(Privilege::Select, &t.name, &[])?;
                    }
                } else {
                    checker.check_srf(t, &mut refs, &mut subs, &mut sensitive)?;
                }
            }
            checker.check_sensitive(&sensitive)?;
            checker.require_refs(Privilege::Select, &sources, &[], &refs)?;
            for sub in &subs {
                checker.check_select(sub, &HashSet::new(), &sources)?;
            }
            checker.check_returning(table, returning)
        }
        Statement::Prepare { statement, .. } => {
            check_statement_exempt(store, identity, catalog, statement, exempt)
        }
        Statement::DeclareCursor { select, .. } => {
            checker.check_select(select, &HashSet::new(), &[])
        }
        // CALL: no EXECUTE privilege exists; the procedure body's
        // statements re-enter execution and are grant-checked one by
        // one, so a restricted caller can only do through a
        // procedure what their grants already allow directly. (The
        // server role layer additionally requires readwrite.)
        Statement::Call { args, .. } => {
            // Argument expressions are evaluated in the caller's
            // context: subqueries/sensitive calls there are checked
            // even though the body re-checks its own statements.
            let mut refs = Vec::new();
            let mut subs = Vec::new();
            let mut sensitive = Vec::new();
            for arg in args {
                expr_refs(arg, &mut refs, &mut subs, &mut sensitive);
            }
            checker.check_sensitive(&sensitive)?;
            for sub in &subs {
                checker.check_select(sub, &HashSet::new(), &[])?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// May `user` see a change-feed event carrying `columns` of `table`?
/// Admins and unrestricted users (role baseline: they could SELECT
/// the row anyway) see everything. Restricted users — and every
/// non-admin under `strict_permissions` — need a SELECT grant
/// covering every column present in the event row; an event with no
/// row image needs a table-level SELECT grant. This is the filter
/// the REST/WebSocket change feed applies so it cannot bypass
/// table/column grants.
pub fn change_event_visible(
    store: &GrantStore,
    strict_permissions: bool,
    user: &str,
    is_admin: bool,
    table: &str,
    columns: &[String],
) -> bool {
    if is_admin {
        return true;
    }
    if !strict_permissions && !store.is_restricted(user) {
        return true;
    }
    if columns.is_empty() {
        // No row image: only a table-level (or ALL) SELECT grant
        // proves access; a column grant proves nothing here.
        let user_lc = user.to_ascii_lowercase();
        let table_lc = table.to_ascii_lowercase();
        return store.grants.iter().any(|g| {
            (g.grantee == user_lc || g.grantee == "public")
                && (g.table == table_lc || g.table == "*")
                && matches!(g.privilege, Privilege::Select | Privilege::All)
                && g.columns.is_none()
        });
    }
    store.allowed(user, Privilege::Select, table, columns)
}
