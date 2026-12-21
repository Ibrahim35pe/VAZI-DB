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

impl GrantStore {
    pub fn serialize(&self) -> String {
        let mut out = String::new();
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
        for line in text.lines() {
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
fn expr_refs(
    expr: &Expr,
    local: &mut Vec<(Option<String>, String)>,
    subqueries: &mut Vec<SelectStmt>,
) {
    match expr {
        Expr::Column { qualifier, name } => local.push((qualifier.clone(), name.clone())),
        Expr::Unary { expr, .. } => expr_refs(expr, local, subqueries),
        Expr::Binary { left, right, .. } => {
            expr_refs(left, local, subqueries);
            expr_refs(right, local, subqueries);
        }
        Expr::IsNull { expr, .. } | Expr::IsBool { expr, .. } => expr_refs(expr, local, subqueries),
        Expr::IsDistinct { expr, other, .. }
        | Expr::AnyAll {
            expr, array: other, ..
        }
        | Expr::Subscript { expr, index: other } => {
            expr_refs(expr, local, subqueries);
            expr_refs(other, local, subqueries);
        }
        Expr::In { expr, list, .. } => {
            expr_refs(expr, local, subqueries);
            for e in list {
                expr_refs(e, local, subqueries);
            }
        }
        Expr::Like { expr, pattern, .. } => {
            expr_refs(expr, local, subqueries);
            expr_refs(pattern, local, subqueries);
        }
        Expr::Between { expr, lo, hi, .. } => {
            expr_refs(expr, local, subqueries);
            expr_refs(lo, local, subqueries);
            expr_refs(hi, local, subqueries);
        }
        Expr::Func {
            args,
            filter,
            agg_order,
            ..
        } => {
            for a in args {
                expr_refs(a, local, subqueries);
            }
            if let Some(f) = filter {
                expr_refs(f, local, subqueries);
            }
            for (a, _, _) in agg_order {
                expr_refs(a, local, subqueries);
            }
        }
        Expr::JsonOp { expr, path, .. } => {
            expr_refs(expr, local, subqueries);
            expr_refs(path, local, subqueries);
        }
        Expr::Cast { expr, .. } => expr_refs(expr, local, subqueries),
        Expr::Collate { expr, .. } | Expr::AtTimeZone { expr, .. } => {
            expr_refs(expr, local, subqueries)
        }
        Expr::Window {
            args,
            partition_by,
            order_by,
            frame,
            ..
        } => {
            for a in args.iter().chain(partition_by.iter()) {
                expr_refs(a, local, subqueries);
            }
            for (a, _, _) in order_by {
                expr_refs(a, local, subqueries);
            }
            if let Some(frame) = frame {
                for bound in [&frame.start, &frame.end] {
                    match bound {
                        crate::parser::FrameBound::Preceding(e)
                        | crate::parser::FrameBound::Following(e) => {
                            expr_refs(e, local, subqueries)
                        }
                        _ => {}
                    }
                }
            }
        }
        Expr::ArrayLiteral(items) => {
            for a in items {
                expr_refs(a, local, subqueries);
            }
        }
        Expr::Case {
            operand,
            whens,
            else_,
        } => {
            if let Some(e) = operand {
                expr_refs(e, local, subqueries);
            }
            for (a, b) in whens {
                expr_refs(a, local, subqueries);
                expr_refs(b, local, subqueries);
            }
            if let Some(e) = else_ {
                expr_refs(e, local, subqueries);
            }
        }
        Expr::InSubquery { expr, select, .. } => {
            expr_refs(expr, local, subqueries);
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
        if self.store.allowed(self.user, privilege, &stored, columns) {
            Ok(())
        } else {
            Err(denied(self.user, privilege, &stored, columns))
        }
    }

    /// Resolve refs against sources [(alias, table)] and require
    /// `privilege` on each resolved (table, column). Unresolvable refs
    /// are left for the executor to error on.
    fn require_refs(
        &self,
        privilege: Privilege,
        sources: &[(String, String)],
        refs: &[(Option<String>, String)],
    ) -> Result<()> {
        for (qualifier, column) in refs {
            let column_lc = column.to_ascii_lowercase();
            let candidates: Vec<&(String, String)> = match qualifier {
                Some(q) => sources
                    .iter()
                    .filter(|(alias, table)| {
                        alias.eq_ignore_ascii_case(q) || table.eq_ignore_ascii_case(q)
                    })
                    .collect(),
                None => sources
                    .iter()
                    .filter(|(_, table)| {
                        table_columns(self.catalog, table)
                            .map(|cols| cols.contains(&column_lc))
                            .unwrap_or(false)
                    })
                    .collect(),
            };
            for (_, table) in candidates {
                self.require(privilege, table, std::slice::from_ref(&column_lc))?;
            }
        }
        Ok(())
    }

    fn check_select(&self, select: &SelectStmt, cte_names: &HashSet<String>) -> Result<()> {
        let mut ctes = cte_names.clone();
        for cte in &select.ctes {
            // A recursive CTE references itself; register the name first
            // so the self-reference is not treated as a base table.
            let mut inner = ctes.clone();
            if cte.recursive {
                inner.insert(cte.name.to_ascii_lowercase());
            }
            self.check_select(&cte.select, &inner)?;
            ctes.insert(cte.name.to_ascii_lowercase());
        }
        for (_, _, part) in &select.unions {
            self.check_select(part, &ctes)?;
        }
        let mut sources: Vec<(String, String)> = Vec::new();
        for table_ref in std::iter::once(&select.from).chain(select.joins.iter().map(|j| &j.table))
        {
            if table_ref.func_args.is_none() && !ctes.contains(&table_ref.name.to_ascii_lowercase())
            {
                sources.push((table_ref.alias.clone(), table_ref.name.clone()));
            }
        }
        // graph_traverse/vector_search read a table named by a
        // literal argument: require SELECT on the columns they
        // expose, or restricted users could bypass table grants.
        for table_ref in std::iter::once(&select.from).chain(select.joins.iter().map(|j| &j.table))
        {
            if let Some(func_args) = &table_ref.func_args {
                let literal = |i: usize| match func_args.get(i) {
                    Some(Expr::Literal(vazi_types::Value::Text(s))) => Some(s.clone()),
                    _ => None,
                };
                match table_ref.name.as_str() {
                    "graph_traverse" => {
                        if let Some(table) = literal(0) {
                            let cols: Vec<String> = [literal(1), literal(2)]
                                .into_iter()
                                .flatten()
                                .map(|c| c.to_ascii_lowercase())
                                .collect();
                            self.require(Privilege::Select, &table, &cols)?;
                        }
                    }
                    "vector_search" | "vector_search_ann" => {
                        if let Some(table) = literal(0) {
                            let cols = table_columns(self.catalog, &table).unwrap_or_default();
                            self.require(Privilege::Select, &table, &cols)?;
                        }
                    }
                    _ => {}
                }
            }
        }
        // Even a bare `SELECT COUNT(*) FROM t` reads the table.
        for (_, table) in &sources {
            if table_columns(self.catalog, table).is_some()
                && !self.store.allowed(self.user, Privilege::Select, table, &[])
            {
                return Err(denied(self.user, Privilege::Select, table, &[]));
            }
        }
        let mut refs: Vec<(Option<String>, String)> = Vec::new();
        let mut subqueries: Vec<SelectStmt> = Vec::new();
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
                Projection::Expr(expr, _) => expr_refs(expr, &mut refs, &mut subqueries),
            }
        }
        for join in &select.joins {
            expr_refs(&join.on, &mut refs, &mut subqueries);
        }
        if let Some(w) = &select.where_ {
            expr_refs(w, &mut refs, &mut subqueries);
        }
        for e in &select.group_by {
            expr_refs(e, &mut refs, &mut subqueries);
        }
        if let Some(h) = &select.having {
            expr_refs(h, &mut refs, &mut subqueries);
        }
        for (e, _, _) in &select.order_by {
            expr_refs(e, &mut refs, &mut subqueries);
        }
        self.require_refs(Privilege::Select, &sources, &refs)?;
        for sub in &subqueries {
            self.check_select(sub, &ctes)?;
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
                        expr_refs(expr, &mut refs, &mut subs);
                        self.require_refs(
                            Privilege::Select,
                            &[(table.to_string(), table.to_string())],
                            &refs,
                        )?;
                        for sub in &subs {
                            self.check_select(sub, &HashSet::new())?;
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
            return check_statement(store, identity, catalog, inner);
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
    };
    match stmt {
        Statement::Select(select) => checker.check_select(select, &HashSet::new()),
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
            for row in rows {
                for expr in row {
                    expr_refs(expr, &mut refs, &mut subs);
                }
            }
            // Literal/param rows have no refs; subqueries still checked.
            for sub in &subs {
                checker.check_select(sub, &HashSet::new())?;
            }
            if let Some(select) = select {
                checker.check_select(select, &HashSet::new())?;
            }
            if let Some(crate::parser::OnConflict::DoUpdate { sets, where_, .. }) = on_conflict {
                let set_cols: Vec<String> =
                    sets.iter().map(|(c, _)| c.to_ascii_lowercase()).collect();
                checker.require(Privilege::Update, table, &set_cols)?;
                let mut refs = Vec::new();
                let mut subs = Vec::new();
                for (_, expr) in sets {
                    expr_refs(expr, &mut refs, &mut subs);
                }
                if let Some(w) = where_ {
                    expr_refs(w, &mut refs, &mut subs);
                }
                checker.require_refs(
                    Privilege::Select,
                    &[(table.clone(), table.clone())],
                    &refs,
                )?;
                for sub in &subs {
                    checker.check_select(sub, &HashSet::new())?;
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
            for (_, expr) in sets {
                expr_refs(expr, &mut refs, &mut subs);
            }
            if let Some(w) = where_ {
                expr_refs(w, &mut refs, &mut subs);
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
                }
            }
            checker.require_refs(Privilege::Select, &sources, &refs)?;
            for sub in &subs {
                checker.check_select(sub, &HashSet::new())?;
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
            if let Some(w) = where_ {
                expr_refs(w, &mut refs, &mut subs);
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
                }
            }
            checker.require_refs(Privilege::Select, &sources, &refs)?;
            for sub in &subs {
                checker.check_select(sub, &HashSet::new())?;
            }
            checker.check_returning(table, returning)
        }
        Statement::Prepare { statement, .. } => {
            check_statement(store, identity, catalog, statement)
        }
        Statement::DeclareCursor { select, .. } => checker.check_select(select, &HashSet::new()),
        // CALL: no EXECUTE privilege exists; the procedure body's
        // statements re-enter execution and are grant-checked one by
        // one, so a restricted caller can only do through a
        // procedure what their grants already allow directly. (The
        // server role layer additionally requires readwrite.)
        Statement::Call { .. } => Ok(()),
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
