//! Phase C query builder for the Rust SDK (mirrors the TypeScript
//! builder). Builds parameterized SQL (`?` placeholders) — values are
//! never interpolated. Identifiers are validated and operators
//! whitelisted, so output is injection-safe by construction.
//!
//! ```no_run
//! use vazi_rs::query_builder::select;
//! use vazi_rs::Value;
//! let (sql, params) = select("items")
//!     .columns(&["id", "label"])
//!     .where_op("id", ">", Value::Int64(10))
//!     .order_by("id", true)
//!     .limit(20)
//!     .build()
//!     .unwrap();
//! ```

use crate::{Result, Value};
use vazi_core::VaziError;

fn ident(name: &str) -> Result<String> {
    let valid_part = |p: &str| {
        !p.is_empty()
            && p.chars()
                .next()
                .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            && p.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
    };
    let mut parts = name.split('.');
    let ok = match (parts.next(), parts.next(), parts.next()) {
        (Some(a), None, None) => valid_part(a),
        (Some(a), Some(b), None) => valid_part(a) && valid_part(b),
        _ => false,
    };
    if ok {
        Ok(name.to_string())
    } else {
        Err(VaziError::invalid(format!("invalid identifier: {name:?}")))
    }
}

const OPERATORS: &[&str] = &[
    "=", "!=", "<>", "<", "<=", ">", ">=", "LIKE", "IS", "IS NOT",
];

#[derive(Default)]
struct Where {
    conditions: Vec<String>,
    params: Vec<Value>,
}

impl Where {
    fn where_op(&mut self, column: &str, op: &str, value: Value) -> Result<()> {
        let op = op.to_ascii_uppercase();
        if !OPERATORS.contains(&op.as_str()) {
            return Err(VaziError::invalid(format!("unsupported operator: {op}")));
        }
        if value == Value::Null && matches!(op.as_str(), "=" | "!=" | "<>") {
            self.conditions.push(format!(
                "{} IS {}NULL",
                ident(column)?,
                if op == "=" { "" } else { "NOT " }
            ));
            return Ok(());
        }
        self.conditions.push(format!("{} {op} ?", ident(column)?));
        self.params.push(value);
        Ok(())
    }
    fn where_in(&mut self, column: &str, values: Vec<Value>) -> Result<()> {
        if values.is_empty() {
            return Err(VaziError::invalid("where_in needs a non-empty list"));
        }
        let placeholders = vec!["?"; values.len()].join(", ");
        self.conditions
            .push(format!("{} IN ({placeholders})", ident(column)?));
        self.params.extend(values);
        Ok(())
    }
    fn sql(&self) -> String {
        if self.conditions.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", self.conditions.join(" AND "))
        }
    }
}

pub struct SelectBuilder {
    table: String,
    columns: Vec<String>,
    where_: Where,
    order: Vec<String>,
    limit: Option<u64>,
    offset: Option<u64>,
}

pub fn select(table: &str) -> SelectBuilder {
    SelectBuilder {
        table: table.to_string(),
        columns: Vec::new(),
        where_: Where::default(),
        order: Vec::new(),
        limit: None,
        offset: None,
    }
}

impl SelectBuilder {
    pub fn columns(mut self, columns: &[&str]) -> Self {
        self.columns = columns.iter().map(|c| c.to_string()).collect();
        self
    }
    pub fn where_op(mut self, column: &str, op: &str, value: Value) -> Self {
        // Validation errors surface at build() via stored condition;
        // record them as a poison condition build() rejects.
        if let Err(e) = self.where_.where_op(column, op, value) {
            self.where_.conditions.push(format!("\0ERR:{}", e.message));
        }
        self
    }
    pub fn where_eq(self, column: &str, value: Value) -> Self {
        self.where_op(column, "=", value)
    }
    pub fn where_in(mut self, column: &str, values: Vec<Value>) -> Self {
        if let Err(e) = self.where_.where_in(column, values) {
            self.where_.conditions.push(format!("\0ERR:{}", e.message));
        }
        self
    }
    pub fn order_by(mut self, column: &str, ascending: bool) -> Self {
        match ident(column) {
            Ok(col) => self
                .order
                .push(format!("{col}{}", if ascending { "" } else { " DESC" })),
            Err(e) => self.where_.conditions.push(format!("\0ERR:{}", e.message)),
        }
        self
    }
    pub fn limit(mut self, limit: u64) -> Self {
        self.limit = Some(limit);
        self
    }
    pub fn offset(mut self, offset: u64) -> Self {
        self.offset = Some(offset);
        self
    }
    pub fn build(self) -> Result<(String, Vec<Value>)> {
        check_poison(&self.where_)?;
        let columns = if self.columns.is_empty() {
            "*".to_string()
        } else {
            self.columns
                .iter()
                .map(|c| ident(c))
                .collect::<Result<Vec<_>>>()?
                .join(", ")
        };
        let mut sql = format!("SELECT {columns} FROM {}", ident(&self.table)?);
        sql.push_str(&self.where_.sql());
        if !self.order.is_empty() {
            sql.push_str(&format!(" ORDER BY {}", self.order.join(", ")));
        }
        let mut params = self.where_.params;
        if let Some(limit) = self.limit {
            sql.push_str(" LIMIT ?");
            params.push(Value::Int64(limit as i64));
        }
        if let Some(offset) = self.offset {
            sql.push_str(" OFFSET ?");
            params.push(Value::Int64(offset as i64));
        }
        Ok((sql, params))
    }
}

fn check_poison(where_: &Where) -> Result<()> {
    for condition in &where_.conditions {
        if let Some(message) = condition.strip_prefix("\0ERR:") {
            return Err(VaziError::invalid(message.to_string()));
        }
    }
    Ok(())
}

pub struct InsertBuilder {
    table: String,
    columns: Vec<String>,
    rows: Vec<Vec<Value>>,
}

pub fn insert_into(table: &str) -> InsertBuilder {
    InsertBuilder {
        table: table.to_string(),
        columns: Vec::new(),
        rows: Vec::new(),
    }
}

impl InsertBuilder {
    pub fn columns(mut self, columns: &[&str]) -> Self {
        self.columns = columns.iter().map(|c| c.to_string()).collect();
        self
    }
    pub fn values(mut self, row: Vec<Value>) -> Self {
        self.rows.push(row);
        self
    }
    pub fn build(self) -> Result<(String, Vec<Value>)> {
        if self.rows.is_empty() {
            return Err(VaziError::invalid("insert builder needs at least one row"));
        }
        let width = self.rows[0].len();
        if self.rows.iter().any(|r| r.len() != width) {
            return Err(VaziError::invalid("insert rows have differing widths"));
        }
        if !self.columns.is_empty() && self.columns.len() != width {
            return Err(VaziError::invalid(
                "insert column count does not match row width",
            ));
        }
        let cols = if self.columns.is_empty() {
            String::new()
        } else {
            format!(
                " ({})",
                self.columns
                    .iter()
                    .map(|c| ident(c))
                    .collect::<Result<Vec<_>>>()?
                    .join(", ")
            )
        };
        let tuple = format!("({})", vec!["?"; width].join(", "));
        let sql = format!(
            "INSERT INTO {}{cols} VALUES {}",
            ident(&self.table)?,
            vec![tuple; self.rows.len()].join(", ")
        );
        Ok((sql, self.rows.into_iter().flatten().collect()))
    }
}

pub struct UpdateBuilder {
    table: String,
    sets: Vec<(String, Value)>,
    where_: Where,
}

pub fn update(table: &str) -> UpdateBuilder {
    UpdateBuilder {
        table: table.to_string(),
        sets: Vec::new(),
        where_: Where::default(),
    }
}

impl UpdateBuilder {
    pub fn set(mut self, column: &str, value: Value) -> Self {
        self.sets.push((column.to_string(), value));
        self
    }
    pub fn where_op(mut self, column: &str, op: &str, value: Value) -> Self {
        if let Err(e) = self.where_.where_op(column, op, value) {
            self.where_.conditions.push(format!("\0ERR:{}", e.message));
        }
        self
    }
    pub fn where_eq(self, column: &str, value: Value) -> Self {
        self.where_op(column, "=", value)
    }
    pub fn build(self) -> Result<(String, Vec<Value>)> {
        check_poison(&self.where_)?;
        if self.sets.is_empty() {
            return Err(VaziError::invalid("update builder needs at least one SET"));
        }
        let mut params = Vec::new();
        let mut assignments = Vec::new();
        for (column, value) in self.sets {
            assignments.push(format!("{} = ?", ident(&column)?));
            params.push(value);
        }
        let sql = format!(
            "UPDATE {} SET {}{}",
            ident(&self.table)?,
            assignments.join(", "),
            self.where_.sql()
        );
        params.extend(self.where_.params);
        Ok((sql, params))
    }
}

pub struct DeleteBuilder {
    table: String,
    where_: Where,
}

pub fn delete_from(table: &str) -> DeleteBuilder {
    DeleteBuilder {
        table: table.to_string(),
        where_: Where::default(),
    }
}

impl DeleteBuilder {
    pub fn where_op(mut self, column: &str, op: &str, value: Value) -> Self {
        if let Err(e) = self.where_.where_op(column, op, value) {
            self.where_.conditions.push(format!("\0ERR:{}", e.message));
        }
        self
    }
    pub fn where_eq(self, column: &str, value: Value) -> Self {
        self.where_op(column, "=", value)
    }
    pub fn build(self) -> Result<(String, Vec<Value>)> {
        check_poison(&self.where_)?;
        Ok((
            format!("DELETE FROM {}{}", ident(&self.table)?, self.where_.sql()),
            self.where_.params,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_parameterized_sql() {
        let (sql, params) = select("items")
            .columns(&["id", "label"])
            .where_op("id", ">", Value::Int64(10))
            .where_in(
                "team",
                vec![Value::Text("a".into()), Value::Text("b".into())],
            )
            .order_by("id", false)
            .limit(20)
            .build()
            .unwrap();
        assert_eq!(
            sql,
            "SELECT id, label FROM items WHERE id > ? AND team IN (?, ?) ORDER BY id DESC LIMIT ?"
        );
        assert_eq!(params.len(), 4);
        let (sql, params) = insert_into("items")
            .columns(&["id", "label"])
            .values(vec![Value::Int64(1), Value::Text("x".into())])
            .values(vec![Value::Int64(2), Value::Text("y".into())])
            .build()
            .unwrap();
        assert_eq!(sql, "INSERT INTO items (id, label) VALUES (?, ?), (?, ?)");
        assert_eq!(params.len(), 4);
        let (sql, _) = update("items")
            .set("label", Value::Text("z".into()))
            .where_eq("id", Value::Int64(1))
            .build()
            .unwrap();
        assert_eq!(sql, "UPDATE items SET label = ? WHERE id = ?");
        let (sql, _) = delete_from("items")
            .where_eq("id", Value::Null)
            .build()
            .unwrap();
        assert_eq!(sql, "DELETE FROM items WHERE id IS NULL");
    }

    #[test]
    fn rejects_injection_shaped_identifiers_and_operators() {
        assert!(select("items; DROP TABLE users").build().is_err());
        assert!(select("items")
            .where_op("id", "= 1 OR 1", Value::Int64(1))
            .build()
            .is_err());
        assert!(select("items")
            .columns(&["id FROM items; --"])
            .build()
            .is_err());
    }
}
