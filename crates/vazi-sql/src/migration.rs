//! Vazi DB Phase 7: migration engine.
//!
//! A migration is a **declarative manifest** (YAML-subset or JSON, both
//! parsed by code in this crate — zero external crates) describing how one
//! schema revision becomes the next: operations
//! `expose_field` / `rename` / `add` / `drop` / `type_change` with
//! deterministic `transformation.forward` / `inverse` expressions,
//! verification requirements, old/new read/write compatibility rules and a
//! rollback policy.
//!
//! Lifecycle (persisted, invalid transitions rejected):
//! `DRAFT -> VALIDATING -> VALIDATED -> STAGED -> SERVING -> DRAINING ->
//! RETIRED`, plus `FAILED`, `ROLLING_BACK -> ROLLED_BACK`, and `BLOCKED`
//! (with a recorded reason, e.g. rollback of a lossy transform or retire
//! prerequisites unmet — retire itself only errors and stays in
//! SERVING/DRAINING so it can be retried after clients disconnect).
//!
//! * **Validate**: schema/field existence, transform determinism + types,
//!   reversibility classification, lossy policy, compatibility rules.
//! * **Stage**: build the planned catalog + Draft revision (live catalog
//!   untouched) and optionally backfill — materialise transformed values
//!   (and added-column defaults) into stored rows in one MVCC transaction
//!   with recorded progress. After backfill the canonical representation
//!   is the new revision; old pinned sessions keep reading through the
//!   inverse projection. Without backfill projection is lazy both ways.
//! * **Activate/Serving**: live catalog + main head move to the new
//!   revision; the old revision becomes `Serving` — both revisions live.
//! * **Drain**: no new sessions may pin the old revision; remaining leases
//!   are reported.
//! * **Retire**: blocked while leases on the old revision are active, and
//!   until stored values are materialised in the new representation.
//! * **Rollback**: only with a verified inverse for every transform
//!   (lossless / conditionally-lossless / metadata-only) and no active
//!   leases on the new revision; otherwise `BLOCKED` with the reason.
//!   Executes the inverse backfill and restores the old head/catalog.
//!
//! DDL is rejected while a migration is STAGED/SERVING/DRAINING/
//! ROLLING_BACK so the planned catalog can never diverge from live state.

use crate::compat::{
    classify_field_transform, escape, expr_variables, hex, project_row_for_migration, unescape,
    unhex, CompatRules, CompatState, FieldTransform, TransformField,
};
use crate::{Meta, VaziDb};
use std::collections::HashSet;
use vazi_catalog::{Catalog, NewColumn, SqlType};
use vazi_core::{ErrorCode, FieldId, Result, RevisionId, VaziError};
use vazi_schema::{catalog_from_revision, RevisionStatus, SchemaRevision};
use vazi_transform::{Classification, LossyPolicy, TVal};
use vazi_txn::Isolation;
use vazi_types::Value;

// ---------------------------------------------------------------------------
// Manifest model
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrationState {
    Draft,
    Validating,
    Validated,
    Staged,
    Serving,
    Draining,
    Retired,
    Failed,
    RollingBack,
    RolledBack,
    Blocked,
}

impl MigrationState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Draft => "DRAFT",
            Self::Validating => "VALIDATING",
            Self::Validated => "VALIDATED",
            Self::Staged => "STAGED",
            Self::Serving => "SERVING",
            Self::Draining => "DRAINING",
            Self::Retired => "RETIRED",
            Self::Failed => "FAILED",
            Self::RollingBack => "ROLLING_BACK",
            Self::RolledBack => "ROLLED_BACK",
            Self::Blocked => "BLOCKED",
        }
    }
    pub fn parse(s: &str) -> Result<Self> {
        Ok(match s {
            "DRAFT" => Self::Draft,
            "VALIDATING" => Self::Validating,
            "VALIDATED" => Self::Validated,
            "STAGED" => Self::Staged,
            "SERVING" => Self::Serving,
            "DRAINING" => Self::Draining,
            "RETIRED" => Self::Retired,
            "FAILED" => Self::Failed,
            "ROLLING_BACK" => Self::RollingBack,
            "ROLLED_BACK" => Self::RolledBack,
            "BLOCKED" => Self::Blocked,
            other => {
                return Err(VaziError::encoding(format!(
                    "bad migration state {other} in compat store"
                )))
            }
        })
    }
    pub fn allowed_next(&self) -> &'static [MigrationState] {
        use MigrationState::*;
        match self {
            Draft => &[Validating],
            Validating => &[Validated, Failed],
            Validated => &[Validating, Staged, RollingBack],
            Staged => &[Serving, RollingBack, Failed],
            Serving => &[Draining, Retired, RollingBack, Blocked],
            Draining => &[Retired, RollingBack, Blocked],
            Blocked => &[RollingBack, Draining, Retired, Serving],
            RollingBack => &[RolledBack, Blocked, Failed],
            Failed => &[Validating],
            Retired | RolledBack => &[],
        }
    }
    pub fn can_transition_to(&self, next: MigrationState) -> bool {
        self.allowed_next().contains(&next)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpKind {
    ExposeField,
    Rename,
    Add,
    Drop,
    TypeChange,
}

impl OpKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::ExposeField => "expose_field",
            Self::Rename => "rename",
            Self::Add => "add",
            Self::Drop => "drop",
            Self::TypeChange => "type_change",
        }
    }
}

#[derive(Debug, Clone)]
pub struct MigrationOp {
    pub kind: OpKind,
    pub table: String,
    pub field: String,
    pub new_name: Option<String>,
    /// Target type for type_change; column type for add.
    pub new_type: Option<SqlType>,
    pub default_raw: Option<String>,
    pub default_is_string: bool,
    pub nullable: bool,
    pub primary_key: bool,
    pub unique: bool,
    /// Drop: keep the stored slot readable by old clients (default true).
    pub retain_data: bool,
    /// Explicit source field names for a derived add (else inferred from
    /// the forward expression's variables).
    pub sources: Vec<String>,
    pub forward: Option<String>,
    /// Inverse expressions keyed by source field name; a single unnamed
    /// inverse uses the empty key.
    pub inverse: Vec<(String, String)>,
    pub lossy_policy: Option<LossyPolicy>,
}

#[derive(Debug, Clone, Default)]
pub struct VerificationSpec {
    pub require_lossless: bool,
    /// Extra sample values (scalars) for single-field reversibility tests.
    pub samples: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RollbackPolicy {
    /// Rollback only when every transform has a verified inverse.
    #[default]
    VerifiedInverseOnly,
    Forbidden,
}

impl RollbackPolicy {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::VerifiedInverseOnly => "verified_inverse_only",
            Self::Forbidden => "forbidden",
        }
    }
}

#[derive(Debug, Clone)]
pub struct Manifest {
    pub id: String,
    pub description: String,
    pub from_revision: RevisionId,
    /// Expected id of the revision staging will create (optional).
    pub to_revision: Option<RevisionId>,
    pub operations: Vec<MigrationOp>,
    pub verification: VerificationSpec,
    pub compatibility: CompatRules,
    pub rollback_policy: RollbackPolicy,
    /// Materialise transformed values at stage time (default true).
    pub backfill: bool,
    pub lossy_policy: Option<LossyPolicy>,
}

#[derive(Debug, Clone, Default)]
pub struct OpReport {
    pub description: String,
    pub classification: Option<Classification>,
    pub note: String,
}

#[derive(Debug, Clone, Default)]
pub struct ValidationReport {
    pub ok: bool,
    pub errors: Vec<String>,
    pub warnings: Vec<String>,
    pub operations: Vec<OpReport>,
}

impl ValidationReport {
    pub fn describe(&self) -> Vec<String> {
        let mut out = vec![format!(
            "validation: {}",
            if self.ok { "OK" } else { "FAILED" }
        )];
        for op in &self.operations {
            out.push(format!(
                "  {} [{}] {}",
                op.description,
                op.classification
                    .map(|c| c.as_str())
                    .unwrap_or("metadata-only"),
                op.note
            ));
        }
        for w in &self.warnings {
            out.push(format!("  warning: {w}"));
        }
        for e in &self.errors {
            out.push(format!("  error: {e}"));
        }
        out
    }
}

#[derive(Debug, Clone, Default)]
pub struct MigrationProgress {
    pub phase: String,
    pub rows_total: u64,
    pub rows_done: u64,
    /// Chunked-backfill resume cursor (Phase B): rows in tables
    /// before `cursor_table`, and rows with id <= `cursor_row` in
    /// that table, are already processed and skipped on resume
    /// (projection is not assumed idempotent).
    pub cursor_table: u64,
    pub cursor_row: u64,
}

#[derive(Debug, Clone)]
pub struct Migration {
    pub manifest: Manifest,
    pub manifest_text: String,
    pub state: MigrationState,
    /// Revision created at stage time.
    pub to_revision: Option<RevisionId>,
    pub planned_catalog: Option<Catalog>,
    pub validation: Option<ValidationReport>,
    pub history: Vec<(MigrationState, i64, String)>,
    pub progress: MigrationProgress,
    pub blocked_reason: Option<String>,
    pub backfilled: bool,
    pub created_at_micros: i64,
    pub updated_at_micros: i64,
}

impl Migration {
    pub fn status_line(&self) -> String {
        format!(
            "migration {} [{}] rev {} -> {} backfilled={} progress={} {}/{} {}",
            self.manifest.id,
            self.state.as_str(),
            self.manifest.from_revision.0,
            self.to_revision
                .map(|r| r.0.to_string())
                .unwrap_or_else(|| "-".into()),
            self.backfilled,
            if self.progress.phase.is_empty() {
                "-"
            } else {
                &self.progress.phase
            },
            self.progress.rows_done,
            self.progress.rows_total,
            self.blocked_reason
                .as_deref()
                .map(|r| format!("blocked: {r}"))
                .unwrap_or_default(),
        )
    }
}

/// Dry-run plan for a migration (no state change).
#[derive(Debug, Clone)]
pub struct MigrationPlan {
    pub migration_id: String,
    pub from_revision: RevisionId,
    pub to_revision: Option<RevisionId>,
    pub lines: Vec<String>,
    pub validation: ValidationReport,
    pub rollback_feasible: bool,
    pub rollback_note: String,
}

impl MigrationPlan {
    pub fn describe(&self) -> Vec<String> {
        let mut out = vec![format!(
            "plan {}: rev {} -> {}",
            self.migration_id,
            self.from_revision.0,
            self.to_revision
                .map(|r| r.0.to_string())
                .unwrap_or_else(|| "(new)".into())
        )];
        out.extend(self.lines.iter().cloned());
        out.extend(self.validation.describe());
        out.push(format!(
            "rollback: {} ({})",
            if self.rollback_feasible {
                "feasible with verified inverse"
            } else {
                "BLOCKED"
            },
            self.rollback_note
        ));
        out
    }
}

// ---------------------------------------------------------------------------
// Manifest parsing: YAML-subset + JSON, own parsers, zero dependencies
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
enum Node {
    Scalar(String, bool), // value, was-quoted-string
    List(Vec<Node>),
    Map(Vec<(String, Node)>),
}

impl Node {
    fn get(&self, keys: &[&str]) -> Option<&Node> {
        match self {
            Node::Map(entries) => entries
                .iter()
                .find(|(k, _)| keys.iter().any(|want| k.eq_ignore_ascii_case(want)))
                .map(|(_, v)| v),
            _ => None,
        }
    }
    fn as_str(&self) -> Option<&str> {
        match self {
            Node::Scalar(s, _) => Some(s),
            _ => None,
        }
    }
    fn as_bool(&self) -> Option<bool> {
        match self.as_str()?.trim().to_ascii_lowercase().as_str() {
            "true" | "yes" | "1" => Some(true),
            "false" | "no" | "0" => Some(false),
            _ => None,
        }
    }
    fn as_u64(&self) -> Option<u64> {
        self.as_str()?.trim().parse().ok()
    }
    fn as_list(&self) -> Option<&[Node]> {
        match self {
            Node::List(items) => Some(items),
            _ => None,
        }
    }
}

fn manifest_err(msg: impl Into<String>) -> VaziError {
    VaziError::new(
        ErrorCode::SyntaxError,
        format!("migration manifest: {}", msg.into()),
    )
}

// --- JSON -------------------------------------------------------------------

struct JsonParser<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> JsonParser<'a> {
    fn ws(&mut self) {
        while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_whitespace() {
            self.pos += 1;
        }
    }
    fn peek(&mut self) -> Result<u8> {
        self.ws();
        self.bytes
            .get(self.pos)
            .copied()
            .ok_or_else(|| manifest_err("unexpected end of JSON"))
    }
    fn value(&mut self) -> Result<Node> {
        match self.peek()? {
            b'{' => {
                self.pos += 1;
                let mut entries = Vec::new();
                if self.peek()? == b'}' {
                    self.pos += 1;
                    return Ok(Node::Map(entries));
                }
                loop {
                    let key = match self.value()? {
                        Node::Scalar(s, true) => s,
                        _ => return Err(manifest_err("JSON object key must be a string")),
                    };
                    if self.peek()? != b':' {
                        return Err(manifest_err("expected ':' in JSON object"));
                    }
                    self.pos += 1;
                    let val = self.value()?;
                    entries.push((key, val));
                    match self.peek()? {
                        b',' => self.pos += 1,
                        b'}' => {
                            self.pos += 1;
                            break;
                        }
                        c => {
                            return Err(manifest_err(format!("unexpected '{}' in JSON", c as char)))
                        }
                    }
                }
                Ok(Node::Map(entries))
            }
            b'[' => {
                self.pos += 1;
                let mut items = Vec::new();
                if self.peek()? == b']' {
                    self.pos += 1;
                    return Ok(Node::List(items));
                }
                loop {
                    items.push(self.value()?);
                    match self.peek()? {
                        b',' => self.pos += 1,
                        b']' => {
                            self.pos += 1;
                            break;
                        }
                        c => {
                            return Err(manifest_err(format!("unexpected '{}' in JSON", c as char)))
                        }
                    }
                }
                Ok(Node::List(items))
            }
            b'"' => Ok(Node::Scalar(self.string()?, true)),
            _ => {
                let start = self.pos;
                while self.pos < self.bytes.len()
                    && !matches!(self.bytes[self.pos], b',' | b']' | b'}')
                    && !self.bytes[self.pos].is_ascii_whitespace()
                {
                    self.pos += 1;
                }
                let raw = std::str::from_utf8(&self.bytes[start..self.pos])
                    .map_err(|_| manifest_err("invalid UTF-8 in JSON"))?;
                if raw.is_empty() {
                    return Err(manifest_err("unexpected token in JSON"));
                }
                Ok(Node::Scalar(raw.to_string(), false))
            }
        }
    }
    fn string(&mut self) -> Result<String> {
        // self.bytes[self.pos] == '"'
        self.pos += 1;
        let mut out = String::new();
        loop {
            let b = *self
                .bytes
                .get(self.pos)
                .ok_or_else(|| manifest_err("unterminated JSON string"))?;
            self.pos += 1;
            match b {
                b'"' => break,
                b'\\' => {
                    let esc = *self
                        .bytes
                        .get(self.pos)
                        .ok_or_else(|| manifest_err("unterminated JSON escape"))?;
                    self.pos += 1;
                    match esc {
                        b'n' => out.push('\n'),
                        b't' => out.push('\t'),
                        b'r' => out.push('\r'),
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'u' => {
                            let hex = std::str::from_utf8(
                                self.bytes
                                    .get(self.pos..self.pos + 4)
                                    .ok_or_else(|| manifest_err("bad \\u escape in JSON"))?,
                            )
                            .map_err(|_| manifest_err("bad \\u escape in JSON"))?;
                            let code = u32::from_str_radix(hex, 16)
                                .map_err(|_| manifest_err("bad \\u escape in JSON"))?;
                            out.push(char::from_u32(code).unwrap_or('\u{fffd}'));
                            self.pos += 4;
                        }
                        _ => return Err(manifest_err("unknown JSON escape")),
                    }
                }
                _ => {
                    // Reassemble UTF-8: push the full char.
                    let rest = &self.bytes[self.pos - 1..];
                    let s = std::str::from_utf8(rest)
                        .map_err(|_| manifest_err("invalid UTF-8 in JSON string"))?;
                    let ch = s.chars().next().unwrap();
                    out.push(ch);
                    self.pos += ch.len_utf8() - 1;
                }
            }
        }
        Ok(out)
    }
}

// --- YAML subset --------------------------------------------------------------

#[derive(Debug, Clone)]
struct YamlLine {
    indent: usize,
    text: String,
    number: usize,
}

fn yaml_lines(src: &str) -> Vec<YamlLine> {
    let mut out = Vec::new();
    for (i, raw) in src.lines().enumerate() {
        let without_cr = raw.strip_suffix('\r').unwrap_or(raw);
        // Strip comments outside quotes (simple subset rule).
        let mut in_single = false;
        let mut in_double = false;
        let mut cut = without_cr.len();
        let bytes = without_cr.as_bytes();
        for (j, &b) in bytes.iter().enumerate() {
            match b {
                b'\'' if !in_double => in_single = !in_single,
                b'"' if !in_single => in_double = !in_double,
                b'#' if !in_single && !in_double && (j == 0 || bytes[j - 1] == b' ') => {
                    cut = j;
                    break;
                }
                _ => {}
            }
        }
        let line = &without_cr[..cut];
        if line.trim().is_empty() || line.trim() == "---" {
            continue;
        }
        let indent = line.len() - line.trim_start_matches(' ').len();
        out.push(YamlLine {
            indent,
            text: line.trim().to_string(),
            number: i + 1,
        });
    }
    out
}

fn parse_scalar(raw: &str) -> Node {
    let raw = raw.trim();
    if raw.starts_with('[') && raw.ends_with(']') {
        let inner = &raw[1..raw.len() - 1];
        if inner.trim().is_empty() {
            return Node::List(Vec::new());
        }
        return Node::List(
            split_top_level(inner)
                .iter()
                .map(|s| parse_scalar(s))
                .collect(),
        );
    }
    if raw.len() >= 2 && raw.starts_with('"') && raw.ends_with('"') {
        let inner = &raw[1..raw.len() - 1];
        let mut out = String::new();
        let mut chars = inner.chars();
        while let Some(c) = chars.next() {
            if c == '\\' {
                match chars.next() {
                    Some('n') => out.push('\n'),
                    Some('t') => out.push('\t'),
                    Some(other) => out.push(other),
                    None => out.push('\\'),
                }
            } else {
                out.push(c);
            }
        }
        return Node::Scalar(out, true);
    }
    if raw.len() >= 2 && raw.starts_with('\'') && raw.ends_with('\'') {
        return Node::Scalar(raw[1..raw.len() - 1].replace("''", "'"), true);
    }
    Node::Scalar(raw.to_string(), false)
}

fn split_top_level(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut depth = 0i32;
    let mut in_single = false;
    let mut in_double = false;
    let mut current = String::new();
    for c in s.chars() {
        match c {
            '\'' if !in_double => {
                in_single = !in_single;
                current.push(c);
            }
            '"' if !in_single => {
                in_double = !in_double;
                current.push(c);
            }
            '(' | '[' | '{' if !in_single && !in_double => {
                depth += 1;
                current.push(c);
            }
            ')' | ']' | '}' if !in_single && !in_double => {
                depth -= 1;
                current.push(c);
            }
            ',' if depth == 0 && !in_single && !in_double => {
                out.push(current.trim().to_string());
                current = String::new();
            }
            _ => current.push(c),
        }
    }
    if !current.trim().is_empty() {
        out.push(current.trim().to_string());
    }
    out
}

fn split_key_value(text: &str) -> Option<(String, String)> {
    // Find `: ` or trailing `:` outside quotes/brackets.
    let bytes = text.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut depth = 0i32;
    for (i, &b) in bytes.iter().enumerate() {
        match b {
            b'\'' if !in_double => in_single = !in_single,
            b'"' if !in_single => in_double = !in_double,
            b'(' | b'[' | b'{' if !in_single && !in_double => depth += 1,
            b')' | b']' | b'}' if !in_single && !in_double => depth -= 1,
            b':' if !in_single && !in_double && depth == 0 => {
                if i + 1 == bytes.len() {
                    return Some((text[..i].trim().to_string(), String::new()));
                }
                if bytes[i + 1] == b' ' {
                    return Some((
                        text[..i].trim().to_string(),
                        text[i + 2..].trim().to_string(),
                    ));
                }
            }
            _ => {}
        }
    }
    None
}

struct YamlParser {
    lines: Vec<YamlLine>,
    pos: usize,
}

impl YamlParser {
    fn peek(&self) -> Option<&YamlLine> {
        self.lines.get(self.pos)
    }

    fn parse_block(&mut self, indent: usize) -> Result<Node> {
        let Some(line) = self.peek() else {
            return Ok(Node::Scalar(String::new(), false));
        };
        if line.indent < indent {
            return Ok(Node::Scalar(String::new(), false));
        }
        if line.text.starts_with("- ") || line.text == "-" {
            self.parse_list(line.indent)
        } else if split_key_value(&line.text).is_some() {
            self.parse_map(line.indent)
        } else {
            let scalar = parse_scalar(&line.text);
            self.pos += 1;
            Ok(scalar)
        }
    }

    fn parse_list(&mut self, indent: usize) -> Result<Node> {
        let mut items = Vec::new();
        while let Some(line) = self.peek().cloned() {
            if line.indent != indent || !(line.text.starts_with("- ") || line.text == "-") {
                break;
            }
            let rest = line.text[1..].trim().to_string();
            self.pos += 1;
            if rest.is_empty() {
                items.push(self.parse_block(indent + 1)?);
            } else if let Some((key, value)) = split_key_value(&rest) {
                // `- key: value` opens a map whose following keys are
                // indented to align under `key`.
                let map_indent = indent + 2;
                let mut entries = Vec::new();
                entries.push((key, self.value_after_key(&value, map_indent)?));
                while let Some(next) = self.peek().cloned() {
                    if next.indent != map_indent || next.text.starts_with("- ") {
                        break;
                    }
                    let Some((k, v)) = split_key_value(&next.text) else {
                        break;
                    };
                    self.pos += 1;
                    entries.push((k, self.value_after_key(&v, map_indent)?));
                }
                items.push(Node::Map(entries));
            } else {
                items.push(parse_scalar(&rest));
            }
        }
        Ok(Node::List(items))
    }

    fn parse_map(&mut self, indent: usize) -> Result<Node> {
        let mut entries = Vec::new();
        while let Some(line) = self.peek().cloned() {
            if line.indent != indent || line.text.starts_with("- ") {
                break;
            }
            let Some((key, value)) = split_key_value(&line.text) else {
                return Err(manifest_err(format!(
                    "line {}: expected 'key: value', got {:?}",
                    line.number, line.text
                )));
            };
            self.pos += 1;
            entries.push((key, self.value_after_key(&value, indent)?));
        }
        Ok(Node::Map(entries))
    }

    fn value_after_key(&mut self, value: &str, key_indent: usize) -> Result<Node> {
        if value == "|" || value == ">" {
            // Literal block scalar: following more-indented lines.
            let mut parts: Vec<String> = Vec::new();
            while let Some(line) = self.peek().cloned() {
                if line.indent <= key_indent {
                    break;
                }
                parts.push(line.text.clone());
                self.pos += 1;
            }
            return Ok(Node::Scalar(parts.join("\n"), true));
        }
        if !value.is_empty() {
            return Ok(parse_scalar(value));
        }
        match self.peek() {
            Some(next) if next.indent > key_indent => self.parse_block(next.indent),
            Some(next) if next.indent == key_indent && next.text.starts_with("- ") => {
                // YAML allows list items at the key's indentation.
                self.parse_list(key_indent)
            }
            _ => Ok(Node::Scalar(String::new(), false)),
        }
    }
}

// --- Manifest decoding --------------------------------------------------------

pub fn parse_sql_type(raw: &str) -> Result<SqlType> {
    let s = raw.trim();
    let upper = s.to_ascii_uppercase();
    // Money<USD> / MONEY(USD) / MONEY USD
    if let Some(rest) = upper.strip_prefix("MONEY") {
        let cur = rest
            .trim()
            .trim_matches(|c| matches!(c, '(' | ')' | '<' | '>' | ' '))
            .to_string();
        if cur.len() != 3 || !cur.chars().all(|c| c.is_ascii_uppercase()) {
            return Err(manifest_err(format!(
                "money type needs a 3-letter currency, got {raw:?}"
            )));
        }
        return Ok(SqlType::Money { currency: cur });
    }
    if let Some(rest) = upper.strip_prefix("DECIMAL") {
        let inner = rest.trim().trim_matches(|c| matches!(c, '(' | ')'));
        let (p, sc) = match inner.split_once(',') {
            Some((p, sc)) => (
                p.trim()
                    .parse()
                    .map_err(|_| manifest_err("bad DECIMAL precision"))?,
                sc.trim()
                    .parse()
                    .map_err(|_| manifest_err("bad DECIMAL scale"))?,
            ),
            None if inner.is_empty() => (18, 2),
            None => (
                inner
                    .parse()
                    .map_err(|_| manifest_err("bad DECIMAL precision"))?,
                0,
            ),
        };
        return Ok(SqlType::Decimal {
            precision: p,
            scale: sc,
        });
    }
    if upper.starts_with("VARCHAR") || upper.starts_with("CHAR") {
        return Ok(SqlType::Text);
    }
    Ok(match upper.as_str() {
        "BOOLEAN" | "BOOL" => SqlType::Bool,
        "SMALLINT" | "INT16" => SqlType::Int16,
        "INT" | "INTEGER" | "INT32" => SqlType::Int32,
        "BIGINT" | "INT64" => SqlType::Int64,
        "UBIGINT" | "UINT64" => SqlType::UInt64,
        "DOUBLE" | "FLOAT" | "FLOAT64" => SqlType::Float64,
        "REAL" | "FLOAT32" => SqlType::Float32,
        "INTERVAL" => SqlType::Interval,
        "TIMESTAMPTZ" => SqlType::Timestamptz,
        "TEXT" | "STRING" => SqlType::Text,
        "BINARY" | "BLOB" => SqlType::Binary,
        "UUID" => SqlType::Uuid,
        "JSON" => SqlType::Json,
        "OBJECT" => SqlType::Object,
        "LOCALDATE" | "LOCAL_DATE" => SqlType::LocalDate,
        "DATE" => SqlType::Date,
        "TIME" => SqlType::Time,
        "TIMESTAMP" | "DATETIME" => SqlType::Timestamp,
        "PERCENTAGE" | "PERCENT" => SqlType::Percentage,
        "EMAIL" => SqlType::Email,
        "PHONE" => SqlType::Phone,
        "GEO" => SqlType::Geo,
        _ => return Err(manifest_err(format!("unknown type {raw:?}"))),
    })
}

fn parse_lossy_policy(node: &Node) -> Result<Option<LossyPolicy>> {
    let Some(raw) = node.as_str() else {
        return Ok(None);
    };
    let normalized = raw.trim().to_ascii_lowercase().replace('-', "_");
    Ok(Some(match normalized.as_str() {
        "block" => LossyPolicy::Block,
        "old_readonly" | "old_read_only" => LossyPolicy::OldReadonly,
        "retain_original" => LossyPolicy::RetainOriginal,
        "explicit_handling" => LossyPolicy::ExplicitHandling(String::new()),
        other => return Err(manifest_err(format!("unknown lossy_policy {other:?}"))),
    }))
}

fn lossy_policy_with_note(
    op_node: &Node,
    transform_node: Option<&Node>,
    manifest_policy: &Option<LossyPolicy>,
) -> Result<Option<LossyPolicy>> {
    let mut policy = None;
    if let Some(n) = op_node.get(&["lossy_policy", "lossyPolicy"]) {
        policy = parse_lossy_policy(n)?;
    }
    if policy.is_none() {
        if let Some(t) = transform_node {
            if let Some(n) = t.get(&["lossy_policy", "lossyPolicy"]) {
                policy = parse_lossy_policy(n)?;
            }
        }
    }
    if policy.is_none() {
        policy = manifest_policy.clone();
    }
    let note = op_node
        .get(&["lossy_note", "note", "handling"])
        .and_then(|n| n.as_str())
        .or_else(|| {
            transform_node
                .and_then(|t| t.get(&["lossy_note", "note", "handling"]))
                .and_then(|n| n.as_str())
        })
        .unwrap_or("")
        .to_string();
    if let Some(LossyPolicy::ExplicitHandling(existing)) = &mut policy {
        if existing.is_empty() {
            *existing = note;
        }
    }
    Ok(policy)
}

fn parse_op(node: &Node, manifest_policy: &Option<LossyPolicy>) -> Result<MigrationOp> {
    let kind_raw = node
        .get(&["type", "op", "operation", "kind"])
        .and_then(|n| n.as_str())
        .ok_or_else(|| manifest_err("operation is missing 'type'"))?;
    let kind = match kind_raw
        .trim()
        .to_ascii_lowercase()
        .replace('-', "_")
        .as_str()
    {
        "expose_field" | "expose" => OpKind::ExposeField,
        "rename" | "rename_field" | "rename_column" => OpKind::Rename,
        "add" | "add_field" | "add_column" => OpKind::Add,
        "drop" | "drop_field" | "drop_column" => OpKind::Drop,
        "type_change" | "change_type" | "alter_type" | "alter_column_type" => OpKind::TypeChange,
        other => return Err(manifest_err(format!("unknown operation type {other:?}"))),
    };
    let table = node
        .get(&["table"])
        .and_then(|n| n.as_str())
        .ok_or_else(|| manifest_err("operation is missing 'table'"))?
        .to_string();
    let field = node
        .get(&["field", "column", "name", "from"])
        .and_then(|n| n.as_str())
        .ok_or_else(|| manifest_err("operation is missing 'field'"))?
        .to_string();
    let new_name = node
        .get(&["new_name", "to_name", "rename_to"])
        .and_then(|n| n.as_str())
        .map(|s| s.to_string());
    let type_node = node.get(&[
        "new_type",
        "to_type",
        "field_type",
        "column_type",
        "data_type",
    ]);
    let new_type = match type_node.and_then(|n| n.as_str()) {
        Some(raw) => Some(parse_sql_type(raw)?),
        None => None,
    };
    let (default_raw, default_is_string) = match node.get(&["default", "default_value"]) {
        Some(Node::Scalar(s, quoted)) => (Some(s.clone()), *quoted),
        _ => (None, false),
    };
    let transform_node = node.get(&["transformation", "transform"]);
    let forward = transform_node
        .and_then(|t| t.get(&["forward"]))
        .and_then(|n| n.as_str())
        .or_else(|| node.get(&["forward"]).and_then(|n| n.as_str()))
        .map(|s| s.to_string());
    let mut inverse: Vec<(String, String)> = Vec::new();
    let inverse_node = transform_node
        .and_then(|t| t.get(&["inverse"]))
        .or_else(|| node.get(&["inverse"]));
    match inverse_node {
        Some(Node::Scalar(s, _)) => inverse.push((String::new(), s.clone())),
        Some(Node::Map(entries)) => {
            for (k, v) in entries {
                let expr = v
                    .as_str()
                    .ok_or_else(|| manifest_err("inverse expressions must be strings"))?;
                inverse.push((k.clone(), expr.to_string()));
            }
        }
        Some(_) => {
            return Err(manifest_err(
                "inverse must be an expression or a map of field -> expression",
            ))
        }
        None => {}
    }
    let sources = node
        .get(&["sources", "source_fields", "from_fields"])
        .and_then(|n| n.as_list())
        .map(|items| {
            items
                .iter()
                .filter_map(|i| i.as_str().map(|s| s.to_string()))
                .collect()
        })
        .unwrap_or_default();
    Ok(MigrationOp {
        kind,
        table,
        field,
        new_name,
        new_type,
        default_raw,
        default_is_string,
        nullable: node
            .get(&["nullable"])
            .and_then(|n| n.as_bool())
            .unwrap_or(true),
        primary_key: node
            .get(&["primary_key"])
            .and_then(|n| n.as_bool())
            .unwrap_or(false),
        unique: node
            .get(&["unique"])
            .and_then(|n| n.as_bool())
            .unwrap_or(false),
        retain_data: node
            .get(&["retain_data", "retain"])
            .and_then(|n| n.as_bool())
            .unwrap_or(true),
        sources,
        forward,
        inverse,
        lossy_policy: lossy_policy_with_note(node, transform_node, manifest_policy)?,
    })
}

/// Parse a migration manifest (YAML-subset or JSON) into the typed model.
pub fn parse_manifest(text: &str) -> Result<Manifest> {
    let trimmed = text.trim_start();
    let root = if trimmed.starts_with('{') {
        let mut parser = JsonParser {
            bytes: text.as_bytes(),
            pos: 0,
        };
        parser.value()?
    } else {
        let mut parser = YamlParser {
            lines: yaml_lines(text),
            pos: 0,
        };
        parser.parse_block(0)?
    };
    let id = root
        .get(&["id", "name"])
        .and_then(|n| n.as_str())
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| manifest_err("missing 'id'"))?
        .trim()
        .to_string();
    let from_revision = root
        .get(&["from_revision", "from", "source_revision"])
        .and_then(|n| n.as_u64())
        .ok_or_else(|| manifest_err("missing 'from_revision'"))?;
    let to_revision = root
        .get(&["to_revision", "to", "target_revision"])
        .and_then(|n| n.as_u64())
        .map(RevisionId);
    let manifest_policy = match root.get(&["lossy_policy"]) {
        Some(n) => parse_lossy_policy(n)?,
        None => None,
    };
    let operations_node = root
        .get(&["operations", "ops"])
        .ok_or_else(|| manifest_err("missing 'operations'"))?;
    let operation_nodes = operations_node
        .as_list()
        .ok_or_else(|| manifest_err("'operations' must be a list"))?;
    if operation_nodes.is_empty() {
        return Err(manifest_err("'operations' must not be empty"));
    }
    let mut operations = Vec::new();
    for node in operation_nodes {
        operations.push(parse_op(node, &manifest_policy)?);
    }
    let mut verification = VerificationSpec::default();
    if let Some(v) = root.get(&["verification", "verify"]) {
        verification.require_lossless = v
            .get(&["require_lossless", "lossless"])
            .and_then(|n| n.as_bool())
            .unwrap_or(false);
        if let Some(samples) = v.get(&["samples"]).and_then(|n| n.as_list()) {
            verification.samples = samples
                .iter()
                .filter_map(|s| s.as_str().map(|x| x.to_string()))
                .collect();
        }
    }
    let mut compatibility = CompatRules::default();
    if let Some(c) = root.get(&["compatibility", "compat"]) {
        if let Some(b) = c.get(&["old_reads"]).and_then(|n| n.as_bool()) {
            compatibility.old_reads = b;
        }
        if let Some(b) = c.get(&["old_writes"]).and_then(|n| n.as_bool()) {
            compatibility.old_writes = b;
        }
        if let Some(b) = c.get(&["new_reads"]).and_then(|n| n.as_bool()) {
            compatibility.new_reads = b;
        }
        if let Some(b) = c.get(&["new_writes"]).and_then(|n| n.as_bool()) {
            compatibility.new_writes = b;
        }
    }
    let rollback_policy = match root
        .get(&["rollback"])
        .and_then(|r| r.get(&["policy"]).or(Some(r)))
        .and_then(|n| n.as_str())
    {
        Some(raw) => match raw.trim().to_ascii_lowercase().replace('-', "_").as_str() {
            "verified_inverse_only" | "verified_inverse" | "only_verified_inverse" => {
                RollbackPolicy::VerifiedInverseOnly
            }
            "forbidden" | "none" | "never" => RollbackPolicy::Forbidden,
            other => return Err(manifest_err(format!("unknown rollback policy {other:?}"))),
        },
        None => RollbackPolicy::VerifiedInverseOnly,
    };
    Ok(Manifest {
        id,
        description: root
            .get(&["description"])
            .and_then(|n| n.as_str())
            .unwrap_or("")
            .to_string(),
        from_revision: RevisionId(from_revision),
        to_revision,
        operations,
        verification,
        compatibility,
        rollback_policy,
        backfill: root
            .get(&["backfill"])
            .and_then(|n| n.as_bool())
            .unwrap_or(true),
        lossy_policy: manifest_policy,
    })
}

// ---------------------------------------------------------------------------
// Planning: apply operations to a catalog clone, build transforms, validate
// ---------------------------------------------------------------------------

fn default_value_for(op: &MigrationOp, ty: &SqlType) -> Result<Option<Value>> {
    let Some(raw) = &op.default_raw else {
        return Ok(None);
    };
    let raw_value = if op.default_is_string {
        Value::Text(raw.clone())
    } else if raw.eq_ignore_ascii_case("null") {
        Value::Null
    } else if let Ok(i) = raw.trim().parse::<i64>() {
        Value::Int64(i)
    } else if let Ok(d) = vazi_types::Decimal::parse(raw.trim()) {
        Value::Decimal(d)
    } else if let Some(b) = match raw.trim().to_ascii_lowercase().as_str() {
        "true" => Some(true),
        "false" => Some(false),
        _ => None,
    } {
        Value::Bool(b)
    } else {
        Value::Text(raw.clone())
    };
    let temp = vazi_catalog::ColumnDef {
        field_id: FieldId(0),
        canonical_id: vazi_core::CanonicalPropertyId(0),
        name: op.field.clone(),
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
    Ok(Some(crate::value::coerce(raw_value, &temp)?))
}

fn transform_field(col: &vazi_catalog::ColumnDef) -> TransformField {
    TransformField {
        field_id: col.field_id,
        canonical_id: col.canonical_id,
        name: col.name.clone(),
        ty: col.ty.clone(),
    }
}

struct Planned {
    catalog: Catalog,
    transforms: Vec<FieldTransform>,
    report: ValidationReport,
    plan_lines: Vec<String>,
}

fn plan_migration(
    manifest: &Manifest,
    from_revision: &SchemaRevision,
    live_catalog: &Catalog,
    to_revision_placeholder: RevisionId,
    row_counts: &std::collections::HashMap<u64, u64>,
) -> Planned {
    let mut catalog = live_catalog.clone();
    let mut transforms: Vec<FieldTransform> = Vec::new();
    let mut report = ValidationReport {
        ok: true,
        ..Default::default()
    };
    let mut plan_lines: Vec<String> = Vec::new();

    if !manifest.compatibility.old_reads && manifest.compatibility.old_writes {
        report
            .errors
            .push("compatibility old_writes=true with old_reads=false is inconsistent".into());
    }
    if !manifest.compatibility.new_reads && manifest.compatibility.new_writes {
        report
            .errors
            .push("compatibility new_writes=true with new_reads=false is inconsistent".into());
    }
    let extra_samples: Vec<TVal> = manifest
        .verification
        .samples
        .iter()
        .filter_map(|s| {
            s.parse::<i128>()
                .ok()
                .map(TVal::Int)
                .or_else(|| Some(TVal::Text(s.clone())))
        })
        .collect();

    for (idx, op) in manifest.operations.iter().enumerate() {
        let desc = format!(
            "{} {}.{}{}",
            op.kind.as_str(),
            op.table,
            op.field,
            op.new_name
                .as_deref()
                .map(|n| format!(" -> {n}"))
                .unwrap_or_default()
        );
        let mut op_report = OpReport {
            description: desc.clone(),
            classification: None,
            note: String::new(),
        };
        let table_id = catalog.table(&op.table).map(|t| t.id);
        let result: Result<Option<FieldTransform>> = (|| {
            let table_id = table_id.ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedTable,
                    format!(
                        "table {} does not exist in revision {}",
                        op.table, from_revision.id.0
                    ),
                )
            })?;
            match op.kind {
                OpKind::Rename => {
                    let new_name = op.new_name.clone().ok_or_else(|| {
                        manifest_err(format!(
                            "rename of {}.{} needs new_name",
                            op.table, op.field
                        ))
                    })?;
                    let before = catalog
                        .table(&op.table)
                        .and_then(|t| t.column(&op.field).cloned())
                        .ok_or_else(|| {
                            VaziError::new(
                                ErrorCode::UndefinedColumn,
                                format!("column {}.{} does not exist", op.table, op.field),
                            )
                        })?;
                    catalog.rename_column(&op.table, &op.field, &new_name)?;
                    let after = catalog
                        .table(&op.table)
                        .unwrap()
                        .column(&new_name)
                        .unwrap()
                        .clone();
                    plan_lines.push(format!(
                        "rename {}.{} -> {} ({} kept, metadata-only)",
                        op.table, op.field, new_name, before.field_id
                    ));
                    if let Some(forward) = &op.forward {
                        let inverse = op
                            .inverse
                            .first()
                            .map(|(_, e)| (before.field_id, e.clone()))
                            .into_iter()
                            .collect();
                        return Ok(Some(build_transform(
                            manifest,
                            idx,
                            table_id,
                            vec![transform_field(&before)],
                            vec![transform_field(&after)],
                            vec![(after.field_id, forward.clone())],
                            inverse,
                            op,
                            to_revision_placeholder,
                            &extra_samples,
                            &mut report,
                        )));
                    }
                    op_report.classification = Some(Classification::MetadataOnly);
                    op_report.note =
                        "identity kept; old/new names resolve to the same FieldId".into();
                    Ok(None)
                }
                OpKind::ExposeField => {
                    let exposed =
                        catalog.expose_column(&op.table, &op.field, op.new_name.as_deref())?;
                    plan_lines.push(format!(
                        "expose {}.{} as {} (retained slot readable again)",
                        op.table, op.field, exposed.name
                    ));
                    op_report.classification = Some(Classification::MetadataOnly);
                    op_report.note = "retained data exposed; no values rewritten".into();
                    Ok(None)
                }
                OpKind::Drop => {
                    let before = catalog
                        .table(&op.table)
                        .and_then(|t| t.column(&op.field).cloned())
                        .ok_or_else(|| {
                            VaziError::new(
                                ErrorCode::UndefinedColumn,
                                format!("column {}.{} does not exist", op.table, op.field),
                            )
                        })?;
                    catalog.drop_column(&op.table, &op.field)?;
                    if op.retain_data {
                        plan_lines.push(format!(
                            "drop {}.{} (hidden from new clients, retained slot readable by old clients)",
                            op.table, op.field
                        ));
                        op_report.note = "retained for old-revision reads".into();
                    } else {
                        let _ = before.field_id;
                        plan_lines.push(format!(
                            "drop {}.{} WITHOUT retention (slot purged at backfill)",
                            op.table, op.field
                        ));
                        if manifest.compatibility.old_reads {
                            report.errors.push(format!(
                                "drop {}.{} with retain_data=false breaks compatibility old_reads=true; set old_reads=false or retain the data",
                                op.table, op.field
                            ));
                        }
                        op_report.note =
                            "data purged at backfill; old reads lose this field".into();
                    }
                    op_report.classification = Some(Classification::MetadataOnly);
                    Ok(None)
                }
                OpKind::Add => {
                    let ty = op.new_type.clone().ok_or_else(|| {
                        manifest_err(format!("add {}.{} needs field_type", op.table, op.field))
                    })?;
                    let default = default_value_for(op, &ty)?;
                    let rows = row_counts.get(&table_id).copied().unwrap_or(0);
                    if !op.nullable && default.is_none() && op.forward.is_none() && rows > 0 {
                        report.errors.push(format!(
                            "add {}.{} NOT NULL without default/transform on a non-empty table ({rows} rows)",
                            op.table, op.field
                        ));
                    }
                    // Resolve sources before adding (they may be dropped by
                    // a later operation in the same manifest).
                    let source_names: Vec<String> = if !op.sources.is_empty() {
                        op.sources.clone()
                    } else if let Some(forward) = &op.forward {
                        expr_variables(forward)?
                    } else {
                        Vec::new()
                    };
                    let table = catalog.table(&op.table).unwrap().clone();
                    let mut sources: Vec<TransformField> = Vec::new();
                    for name in &source_names {
                        let col = table
                            .columns
                            .iter()
                            .find(|c| c.name.eq_ignore_ascii_case(name))
                            .ok_or_else(|| {
                                VaziError::new(
                                    ErrorCode::UndefinedColumn,
                                    format!("source column {}.{} does not exist", op.table, name),
                                )
                            })?;
                        sources.push(transform_field(col));
                    }
                    let added = catalog.add_column(
                        &op.table,
                        NewColumn {
                            name: op.field.clone(),
                            ty: ty.clone(),
                            nullable: op.nullable,
                            primary_key: op.primary_key,
                            unique: op.unique,
                            default: default.clone(),
                            default_expr: None,
                            generated_expr: None,
                            identity: false,
                            identity_always: false,
                        },
                    )?;
                    plan_lines.push(format!(
                        "add {}.{} {}{}{}",
                        op.table,
                        op.field,
                        ty.display(),
                        default
                            .as_ref()
                            .map(|d| format!(" DEFAULT {}", crate::format_value(d)))
                            .unwrap_or_default(),
                        if op.forward.is_some() {
                            " (derived by transform)"
                        } else {
                            " (old clients read the default)"
                        }
                    ));
                    if let Some(forward) = &op.forward {
                        if sources.is_empty() {
                            return Err(manifest_err(format!(
                                "add {}.{} has a transformation but no source fields",
                                op.table, op.field
                            )));
                        }
                        let inverse = resolve_inverse(op, &sources)?;
                        return Ok(Some(build_transform(
                            manifest,
                            idx,
                            table_id,
                            sources,
                            vec![transform_field(&added)],
                            vec![(added.field_id, forward.clone())],
                            inverse,
                            op,
                            to_revision_placeholder,
                            &extra_samples,
                            &mut report,
                        )));
                    }
                    op_report.classification = Some(Classification::MetadataOnly);
                    op_report.note =
                        "new field; rows written by old clients read the default".into();
                    Ok(None)
                }
                OpKind::TypeChange => {
                    let new_ty = op.new_type.clone().ok_or_else(|| {
                        manifest_err(format!(
                            "type_change {}.{} needs new_type",
                            op.table, op.field
                        ))
                    })?;
                    let before = catalog
                        .table(&op.table)
                        .and_then(|t| t.column(&op.field).cloned())
                        .ok_or_else(|| {
                            VaziError::new(
                                ErrorCode::UndefinedColumn,
                                format!("column {}.{} does not exist", op.table, op.field),
                            )
                        })?;
                    let forward = op.forward.clone().ok_or_else(|| {
                        manifest_err(format!(
                            "type_change {}.{} {} -> {} requires transformation.forward (values are never converted implicitly)",
                            op.table,
                            op.field,
                            before.ty.display(),
                            new_ty.display()
                        ))
                    })?;
                    catalog.change_column_type(&op.table, &op.field, new_ty.clone())?;
                    if let Some(new_name) = &op.new_name {
                        catalog.rename_column(&op.table, &op.field, new_name)?;
                    }
                    // Restore a default in the new type when provided.
                    if let Some(default) = default_value_for(op, &new_ty)? {
                        if let Some(col) = catalog.table_mut(&op.table).and_then(|t| {
                            t.columns.iter_mut().find(|c| c.field_id == before.field_id)
                        }) {
                            col.default = Some(default);
                        }
                    }
                    let after = catalog
                        .table(&op.table)
                        .unwrap()
                        .column_by_field(before.field_id)
                        .unwrap()
                        .clone();
                    plan_lines.push(format!(
                        "type_change {}.{} {} -> {}.{} {} via transform ({} / {} kept)",
                        op.table,
                        op.field,
                        before.ty.display(),
                        op.table,
                        after.name,
                        new_ty.display(),
                        before.field_id,
                        before.canonical_id
                    ));
                    let inverse = op
                        .inverse
                        .first()
                        .map(|(_, e)| (before.field_id, e.clone()))
                        .into_iter()
                        .collect();
                    Ok(Some(build_transform(
                        manifest,
                        idx,
                        table_id,
                        vec![transform_field(&before)],
                        vec![transform_field(&after)],
                        vec![(after.field_id, forward)],
                        inverse,
                        op,
                        to_revision_placeholder,
                        &extra_samples,
                        &mut report,
                    )))
                }
            }
        })();
        match result {
            Ok(Some(transform)) => {
                op_report.classification = Some(transform.classification);
                op_report.note = transform.note.clone();
                transforms.push(transform);
            }
            Ok(None) => {}
            Err(e) => {
                report.errors.push(format!("{desc}: {}", e.message));
                op_report.note = e.message;
            }
        }
        report.operations.push(op_report);
    }

    // Cross-checks that need the whole transform set.
    for t in &transforms {
        match t.classification {
            Classification::NonDeterministic | Classification::Unsupported => {
                report.errors.push(format!(
                    "transform {} is {} and cannot serve",
                    t.id,
                    t.classification.as_str()
                ));
            }
            Classification::Lossy => match &t.lossy_policy {
                LossyPolicy::Block => report.errors.push(format!(
                    "transform {} is lossy and its policy is Block; choose old_readonly, retain_original or explicit_handling",
                    t.id
                )),
                LossyPolicy::ExplicitHandling(note) if note.trim().is_empty() => {
                    report.errors.push(format!(
                        "transform {} is lossy with explicit_handling but no lossy_note describes the handling",
                        t.id
                    ))
                }
                LossyPolicy::OldReadonly if manifest.compatibility.old_writes => {
                    report.warnings.push(format!(
                        "transform {} is lossy with old-readonly policy: old-revision writes to the affected property will be rejected despite compatibility old_writes=true",
                        t.id
                    ));
                }
                _ => {}
            },
            _ => {}
        }
        if manifest.verification.require_lossless
            && !matches!(
                t.classification,
                Classification::Lossless | Classification::MetadataOnly | Classification::Identity
            )
        {
            report.errors.push(format!(
                "verification require_lossless=true but transform {} is {}",
                t.id,
                t.classification.as_str()
            ));
        }
        if t.inverse.is_empty()
            || matches!(
                t.classification,
                Classification::Lossy
                    | Classification::NonDeterministic
                    | Classification::Unsupported
            )
        {
            report.warnings.push(format!(
                "transform {} has no verified inverse ({}): rollback will be BLOCKED",
                t.id,
                t.classification.as_str()
            ));
        }
    }
    report.ok = report.errors.is_empty();
    Planned {
        catalog,
        transforms,
        report,
        plan_lines,
    }
}

fn resolve_inverse(op: &MigrationOp, sources: &[TransformField]) -> Result<Vec<(FieldId, String)>> {
    let mut out = Vec::new();
    for (name, expr) in &op.inverse {
        if name.is_empty() {
            if sources.len() != 1 {
                return Err(manifest_err(format!(
                    "add {}.{} merges {} source fields; inverse must be a map of source field -> expression",
                    op.table,
                    op.field,
                    sources.len()
                )));
            }
            out.push((sources[0].field_id, expr.clone()));
        } else {
            let source = sources
                .iter()
                .find(|s| s.name.eq_ignore_ascii_case(name))
                .ok_or_else(|| {
                    manifest_err(format!(
                        "inverse for unknown source field {name:?} on {}.{}",
                        op.table, op.field
                    ))
                })?;
            out.push((source.field_id, expr.clone()));
        }
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn build_transform(
    manifest: &Manifest,
    idx: usize,
    table_id: u64,
    sources: Vec<TransformField>,
    targets: Vec<TransformField>,
    forward: Vec<(FieldId, String)>,
    inverse: Vec<(FieldId, String)>,
    op: &MigrationOp,
    to_revision: RevisionId,
    extra_samples: &[TVal],
    report: &mut ValidationReport,
) -> FieldTransform {
    let _ = report;
    let outcome = classify_field_transform(&sources, &targets, &forward, &inverse, extra_samples);
    let mut note = outcome.note.clone();
    if let Some(counter) = &outcome.counterexample {
        note = format!("{note}; counterexample: {counter}");
    }
    let canonical_id = targets
        .first()
        .map(|t| t.canonical_id)
        .unwrap_or(sources[0].canonical_id);
    FieldTransform {
        id: format!("{}:op{}", manifest.id, idx + 1),
        migration_id: manifest.id.clone(),
        table_id,
        table_name: op.table.clone(),
        canonical_id,
        from_revision: manifest.from_revision,
        to_revision,
        sources,
        targets,
        forward,
        inverse,
        classification: outcome.classification,
        lossy_policy: op.lossy_policy.clone().unwrap_or_default(),
        compat: manifest.compatibility,
        note,
        active: true,
    }
}

// ---------------------------------------------------------------------------
// Persistence of migrations inside the compat store
// ---------------------------------------------------------------------------

pub(crate) fn serialize_migration(m: &Migration) -> String {
    let mut out = String::new();
    let validation = match &m.validation {
        Some(v) => {
            let mut lines = vec![format!("ok={}", u8::from(v.ok))];
            for op in &v.operations {
                lines.push(format!(
                    "op\t{}\t{}\t{}",
                    op.description,
                    op.classification.map(|c| c.as_str()).unwrap_or("-"),
                    op.note
                ));
            }
            for w in &v.warnings {
                lines.push(format!("warn\t{w}"));
            }
            for e in &v.errors {
                lines.push(format!("err\t{e}"));
            }
            hex(lines.join("\n").as_bytes())
        }
        None => "-".to_string(),
    };
    out.push_str(&format!(
        "migration {} {} {} {} {} {} {} {} {} {} {} {} {}\n",
        escape(&m.manifest.id),
        m.state.as_str(),
        m.to_revision.map(|r| r.0).unwrap_or(0),
        hex(m.manifest_text.as_bytes()),
        m.planned_catalog
            .as_ref()
            .map(|c| hex(c.serialize().as_bytes()))
            .unwrap_or_else(|| "-".into()),
        validation,
        escape(&m.progress.phase),
        m.progress.rows_total,
        m.progress.rows_done,
        u8::from(m.backfilled),
        escape(m.blocked_reason.as_deref().unwrap_or("")),
        m.progress.cursor_table,
        m.progress.cursor_row,
    ));
    // created/updated appended as a second line kind to keep field count stable
    out.push_str(&format!(
        "mhistory {} {} {} {}\n",
        escape(&m.manifest.id),
        m.created_at_micros,
        m.updated_at_micros,
        escape("created/updated")
    ));
    for (state, at, note) in &m.history {
        out.push_str(&format!(
            "mvalidation {} {} {} {}\n",
            escape(&m.manifest.id),
            state.as_str(),
            at,
            escape(note)
        ));
    }
    out
}

pub(crate) fn deserialize_migrations(lines: &[String]) -> Result<Vec<Migration>> {
    let mut migrations: Vec<Migration> = Vec::new();
    let num = |s: &str| -> Result<u64> {
        s.parse()
            .map_err(|_| VaziError::encoding(format!("bad number in migration store: {s}")))
    };
    for line in lines {
        let parts: Vec<&str> = line.split(' ').collect();
        match parts.first().copied() {
            Some("migration") if parts.len() == 12 || parts.len() == 14 => {
                let manifest_text = String::from_utf8(unhex(parts[4])?)
                    .map_err(|_| VaziError::encoding("migration manifest is not UTF-8"))?;
                let manifest = parse_manifest(&manifest_text)?;
                let planned_catalog = if parts[5] == "-" {
                    None
                } else {
                    Some(Catalog::deserialize(
                        &String::from_utf8(unhex(parts[5])?)
                            .map_err(|_| VaziError::encoding("planned catalog is not UTF-8"))?,
                    )?)
                };
                let validation = if parts[6] == "-" {
                    None
                } else {
                    let text = String::from_utf8(unhex(parts[6])?)
                        .map_err(|_| VaziError::encoding("validation report is not UTF-8"))?;
                    let mut report = ValidationReport::default();
                    for l in text.lines() {
                        let fields: Vec<&str> = l.split('\t').collect();
                        match fields.first().copied() {
                            Some("ok=1") => report.ok = true,
                            Some("ok=0") => report.ok = false,
                            Some("op") if fields.len() >= 4 => report.operations.push(OpReport {
                                description: fields[1].to_string(),
                                classification: match fields[2] {
                                    "identity" => Some(Classification::Identity),
                                    "metadata-only" => Some(Classification::MetadataOnly),
                                    "lossless" => Some(Classification::Lossless),
                                    "conditionally-lossless" => {
                                        Some(Classification::ConditionallyLossless)
                                    }
                                    "lossy" => Some(Classification::Lossy),
                                    "non-deterministic" => Some(Classification::NonDeterministic),
                                    "unsupported" => Some(Classification::Unsupported),
                                    _ => None,
                                },
                                note: fields[3..].join("\t"),
                            }),
                            Some("warn") => report.warnings.push(fields[1..].join("\t")),
                            Some("err") => report.errors.push(fields[1..].join("\t")),
                            _ => {}
                        }
                    }
                    Some(report)
                };
                let to_rev = num(parts[3])?;
                migrations.push(Migration {
                    manifest,
                    manifest_text,
                    state: MigrationState::parse(parts[2])?,
                    to_revision: (to_rev != 0).then_some(RevisionId(to_rev)),
                    planned_catalog,
                    validation,
                    history: Vec::new(),
                    progress: MigrationProgress {
                        phase: unescape(parts[7]),
                        rows_total: num(parts[8])?,
                        rows_done: num(parts[9])?,
                        cursor_table: parts.get(12).and_then(|v| v.parse().ok()).unwrap_or(0),
                        cursor_row: parts.get(13).and_then(|v| v.parse().ok()).unwrap_or(0),
                    },
                    backfilled: parts[10] == "1",
                    blocked_reason: {
                        let r = unescape(parts[11]);
                        (!r.is_empty()).then_some(r)
                    },
                    created_at_micros: 0,
                    updated_at_micros: 0,
                });
            }
            Some("mhistory") if parts.len() == 5 => {
                let id = unescape(parts[1]);
                if let Some(m) = migrations.iter_mut().find(|m| m.manifest.id == id) {
                    m.created_at_micros = parts[2].parse().unwrap_or(0);
                    m.updated_at_micros = parts[3].parse().unwrap_or(0);
                }
            }
            Some("mvalidation") if parts.len() == 5 => {
                let id = unescape(parts[1]);
                if let Some(m) = migrations.iter_mut().find(|m| m.manifest.id == id) {
                    m.history.push((
                        MigrationState::parse(parts[2])?,
                        parts[3].parse().unwrap_or(0),
                        unescape(parts[4]),
                    ));
                }
            }
            _ => return Err(VaziError::encoding(format!("bad migration line: {line}"))),
        }
    }
    Ok(migrations)
}

// ---------------------------------------------------------------------------
// Lifecycle on VaziDb
// ---------------------------------------------------------------------------

fn transition(migration: &mut Migration, next: MigrationState, note: &str) -> Result<()> {
    if !migration.state.can_transition_to(next) {
        return Err(VaziError::new(
            ErrorCode::MigrationState,
            format!(
                "migration {} cannot go {} -> {} (allowed: {})",
                migration.manifest.id,
                migration.state.as_str(),
                next.as_str(),
                migration
                    .state
                    .allowed_next()
                    .iter()
                    .map(|s| s.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        ));
    }
    migration.state = next;
    let now = vazi_schema::now_micros();
    migration.updated_at_micros = now;
    migration.history.push((next, now, note.to_string()));
    if next != MigrationState::Blocked {
        migration.blocked_reason = None;
    }
    Ok(())
}

impl VaziDb {
    fn row_counts(&self, catalog: &Catalog) -> std::collections::HashMap<u64, u64> {
        let txn = self.engine.begin(Isolation::ReadCommitted);
        let mut counts = std::collections::HashMap::new();
        for table in &catalog.tables {
            if let Ok(rows) = self.engine.scan(txn, table.id) {
                counts.insert(table.id, rows.len() as u64);
            }
        }
        let _ = self.engine.rollback(txn);
        counts
    }

    fn planned_for(&self, meta: &Meta, manifest: &Manifest) -> Result<Planned> {
        let from_revision = meta.schema.revision(manifest.from_revision)?.clone();
        let placeholder = manifest
            .to_revision
            .unwrap_or(RevisionId(manifest.from_revision.0 + 1));
        let counts = self.row_counts(&meta.catalog);
        Ok(plan_migration(
            manifest,
            &from_revision,
            &meta.catalog,
            placeholder,
            &counts,
        ))
    }

    /// Create a migration in DRAFT from manifest text (YAML-subset/JSON).
    pub fn create_migration(&self, manifest_text: &str) -> Result<String> {
        let manifest = parse_manifest(manifest_text)?;
        let mut meta = self.meta.lock().unwrap();
        if meta.compat.migration(&manifest.id).is_some() {
            return Err(VaziError::new(
                ErrorCode::SchemaConflict,
                format!("migration {} already exists", manifest.id),
            ));
        }
        // from_revision must exist (checked again at validate/stage).
        meta.schema.revision(manifest.from_revision)?;
        let now = vazi_schema::now_micros();
        let id = manifest.id.clone();
        let backup = meta.clone();
        meta.compat.migrations.push(Migration {
            manifest,
            manifest_text: manifest_text.to_string(),
            state: MigrationState::Draft,
            to_revision: None,
            planned_catalog: None,
            validation: None,
            history: vec![(MigrationState::Draft, now, "created".into())],
            progress: MigrationProgress::default(),
            blocked_reason: None,
            backfilled: false,
            created_at_micros: now,
            updated_at_micros: now,
        });
        if let Err(e) = self.persist_meta(&meta) {
            *meta = backup;
            return Err(e);
        }
        Ok(id)
    }

    pub fn migrations(&self) -> Vec<Migration> {
        self.meta.lock().unwrap().compat.migrations.clone()
    }

    pub fn migration(&self, id: &str) -> Result<Migration> {
        self.meta
            .lock()
            .unwrap()
            .compat
            .migration(id)
            .cloned()
            .ok_or_else(|| {
                VaziError::new(
                    ErrorCode::RevisionNotFound,
                    format!("migration {id} does not exist"),
                )
            })
    }

    fn migration_mut_persist<T, F>(&self, id: &str, f: F) -> Result<T>
    where
        F: FnOnce(&mut Meta, &mut Migration) -> Result<T>,
    {
        let mut meta = self.meta.lock().unwrap();
        let pos = meta
            .compat
            .migrations
            .iter()
            .position(|m| m.manifest.id == id)
            .ok_or_else(|| {
                VaziError::new(
                    ErrorCode::RevisionNotFound,
                    format!("migration {id} does not exist"),
                )
            })?;
        // Atomicity: on error restore the whole meta (catalog+schema+
        // compat) so in-memory state never diverges from persisted state.
        let backup = meta.clone();
        let mut migration = meta.compat.migrations.remove(pos);
        let result = f(&mut meta, &mut migration);
        meta.compat.migrations.insert(pos, migration);
        match result {
            Ok(out) => match self.persist_meta(&meta) {
                Ok(()) => Ok(out),
                Err(e) => {
                    // Persist failed: memory must not diverge from
                    // the persisted state.
                    *meta = backup;
                    Err(e)
                }
            },
            Err(e) => {
                *meta = backup;
                Err(e)
            }
        }
    }

    /// Dry-run validation of manifest text against this database,
    /// without creating or persisting a migration. This is what
    /// `vazi migration validate <dir> <manifest-file>` runs: field
    /// spellings/aliases, transform classification and head checks
    /// are verified before anything is stored.
    pub fn validate_manifest_text(&self, manifest_text: &str) -> Result<ValidationReport> {
        let manifest = parse_manifest(manifest_text)?;
        {
            let meta = self.meta.lock().unwrap();
            if meta.compat.migration(&manifest.id).is_some() {
                return Err(VaziError::new(
                    ErrorCode::SchemaConflict,
                    format!(
                        "migration {} already exists; validate it by id instead of by manifest file",
                        manifest.id
                    ),
                ));
            }
        }
        Ok(self.validation_report(&manifest, None))
    }

    fn validation_report(&self, manifest: &Manifest, self_id: Option<&str>) -> ValidationReport {
        let planned_result = {
            let meta = self.meta.lock().unwrap();
            self.planned_for(&meta, manifest)
        };
        let mut report = match planned_result {
            Ok(planned) => planned.report,
            Err(e) => ValidationReport {
                ok: false,
                errors: vec![e.message],
                ..Default::default()
            },
        };
        // Head/status checks.
        {
            let meta = self.meta.lock().unwrap();
            match meta.schema.revision(manifest.from_revision) {
                Ok(rev) => {
                    if rev.status != RevisionStatus::Active {
                        report.errors.push(format!(
                            "from_revision {} is {} (migration must start from the active head)",
                            rev.id.0,
                            rev.status.as_str()
                        ));
                    }
                    if meta.schema.active_id() != Some(manifest.from_revision) {
                        report.errors.push(format!(
                            "from_revision {} is not the active head ({})",
                            manifest.from_revision.0,
                            meta.schema
                                .active_id()
                                .map(|r| r.0.to_string())
                                .unwrap_or_else(|| "none".into())
                        ));
                    }
                }
                Err(e) => report.errors.push(e.message),
            }
            if let Some(to) = manifest.to_revision {
                if meta.schema.revision(to).is_ok() {
                    let staged_here = self_id
                        .and_then(|id| meta.compat.migration(id))
                        .and_then(|m| m.to_revision)
                        == Some(to);
                    if !staged_here {
                        report.errors.push(format!(
                            "to_revision {} already exists; staging creates a new revision",
                            to.0
                        ));
                    }
                }
            }
            // Another migration already in flight from the same revision?
            for other in &meta.compat.migrations {
                if Some(other.manifest.id.as_str()) != self_id
                    && other.manifest.from_revision == manifest.from_revision
                    && matches!(
                        other.state,
                        MigrationState::Staged
                            | MigrationState::Serving
                            | MigrationState::Draining
                            | MigrationState::RollingBack
                    )
                {
                    report.errors.push(format!(
                        "migration {} is already {} from revision {}; finish or roll it back first",
                        other.manifest.id,
                        other.state.as_str(),
                        manifest.from_revision.0
                    ));
                }
            }
        }
        report.ok = report.errors.is_empty();
        report
    }

    /// DRAFT/FAILED/VALIDATED -> VALIDATING -> VALIDATED | FAILED.
    pub fn validate_migration(&self, id: &str) -> Result<ValidationReport> {
        // First transition + persist so VALIDATING is observable in history.
        self.migration_mut_persist(id, |_meta, migration| {
            transition(migration, MigrationState::Validating, "validation started")
        })?;
        let manifest = {
            let meta = self.meta.lock().unwrap();
            meta.compat
                .migration(id)
                .map(|m| m.manifest.clone())
                .ok_or_else(|| {
                    VaziError::new(
                        ErrorCode::RevisionNotFound,
                        format!("migration {id} does not exist"),
                    )
                })?
        };
        let report = self.validation_report(&manifest, Some(id));
        let report_clone = report.clone();
        self.migration_mut_persist(id, |_meta, migration| {
            migration.validation = Some(report_clone.clone());
            if report_clone.ok {
                transition(migration, MigrationState::Validated, "validation passed")
            } else {
                transition(
                    migration,
                    MigrationState::Failed,
                    &format!("validation failed: {}", report_clone.errors.join("; ")),
                )
            }
        })?;
        Ok(report)
    }

    /// Dry-run plan (no state change).
    pub fn plan_migration(&self, id: &str) -> Result<MigrationPlan> {
        let meta = self.meta.lock().unwrap();
        let migration = meta.compat.migration(id).cloned().ok_or_else(|| {
            VaziError::new(
                ErrorCode::RevisionNotFound,
                format!("migration {id} does not exist"),
            )
        })?;
        let planned = self.planned_for(&meta, &migration.manifest)?;
        let (rollback_feasible, rollback_note) =
            rollback_feasibility(&migration.manifest, &planned.transforms);
        let mut lines = planned.plan_lines.clone();
        lines.push(format!(
            "backfill at stage: {}",
            if migration.manifest.backfill {
                "yes (materialise transformed values in one transaction)"
            } else {
                "no (lazy projection both ways; retire requires a later backfill)"
            }
        ));
        lines.push(format!(
            "compatibility: old_reads={} old_writes={} new_reads={} new_writes={}",
            migration.manifest.compatibility.old_reads,
            migration.manifest.compatibility.old_writes,
            migration.manifest.compatibility.new_reads,
            migration.manifest.compatibility.new_writes
        ));
        Ok(MigrationPlan {
            migration_id: id.to_string(),
            from_revision: migration.manifest.from_revision,
            to_revision: migration.to_revision.or(migration.manifest.to_revision),
            lines,
            validation: planned.report,
            rollback_feasible,
            rollback_note,
        })
    }

    /// VALIDATED -> STAGED: planned catalog + Draft revision persisted;
    /// optional backfill materialises transformed values atomically.
    pub fn stage_migration(&self, id: &str, backfill: Option<bool>) -> Result<Migration> {
        let (manifest, planned) = {
            let meta = self.meta.lock().unwrap();
            let migration = meta.compat.migration(id).cloned().ok_or_else(|| {
                VaziError::new(
                    ErrorCode::RevisionNotFound,
                    format!("migration {id} does not exist"),
                )
            })?;
            if migration.state != MigrationState::Validated {
                return Err(VaziError::new(
                    ErrorCode::MigrationState,
                    format!(
                        "migration {id} is {} and cannot be staged (validate it first; allowed from VALIDATED)",
                        migration.state.as_str()
                    ),
                ));
            }
            if meta.schema.active_id() != Some(migration.manifest.from_revision) {
                return Err(VaziError::new(
                    ErrorCode::SchemaConflict,
                    format!(
                        "migration {id} starts from revision {} but the active head moved; re-validate against the current head",
                        migration.manifest.from_revision.0
                    ),
                ));
            }
            let planned = self.planned_for(&meta, &migration.manifest)?;
            (migration.manifest.clone(), planned)
        };
        if !planned.report.ok {
            self.migration_mut_persist(id, |_meta, migration| {
                migration.validation = Some(planned.report.clone());
                transition(
                    migration,
                    MigrationState::Failed,
                    "stage aborted: plan no longer validates",
                )
            })?;
            return Err(VaziError::new(
                ErrorCode::SchemaConflict,
                format!(
                    "migration {id} no longer validates: {}",
                    planned.report.errors.join("; ")
                ),
            ));
        }
        let do_backfill = backfill.unwrap_or(manifest.backfill);
        // Create the Draft revision + register transforms + planned catalog.
        let to_revision = self.migration_mut_persist(id, |meta, migration| {
            if let Some(expected) = manifest.to_revision {
                let next = meta
                    .schema
                    .revisions()
                    .iter()
                    .map(|r| r.id.0)
                    .max()
                    .unwrap_or(0)
                    + 1;
                if expected.0 != next {
                    return Err(VaziError::new(
                        ErrorCode::SchemaConflict,
                        format!(
                            "manifest expects to_revision {} but staging would create {}; update the manifest",
                            expected.0, next
                        ),
                    ));
                }
            }
            let tables = meta
                .schema
                .snapshot_for(manifest.from_revision, &planned.catalog)?;
            let to_revision = meta.schema.commit_draft_snapshot(
                manifest.from_revision,
                tables,
                &format!("migration {} (staged): {}", manifest.id, manifest.description),
                vazi_schema::now_micros(),
            )?;
            // Register transforms with the real to_revision (replace any
            // previous attempt for this migration).
            meta.compat
                .transforms
                .retain(|t| t.migration_id != manifest.id);
            for mut transform in planned.transforms.clone() {
                transform.to_revision = to_revision;
                meta.compat.transforms.push(transform);
            }
            migration.to_revision = Some(to_revision);
            migration.planned_catalog = Some(planned.catalog.clone());
            // Until backfill materialises the new representation, stored
            // values remain in the from-revision form (lazy projection).
            if meta.compat.canonical_revision.is_none() {
                meta.compat.canonical_revision = Some(manifest.from_revision);
            }
            migration.progress = MigrationProgress {
                phase: "staged".into(),
                rows_total: 0,
                rows_done: 0,
                cursor_table: 0,
                cursor_row: 0,
            };
            transition(
                migration,
                MigrationState::Staged,
                &format!("staged draft revision {}", to_revision.0),
            )?;
            Ok(to_revision)
        })?;
        let _ = to_revision;
        if do_backfill {
            self.backfill_migration(id)?;
        }
        self.migration(id)
    }

    /// Materialise transformed values (forward) for a STAGED/SERVING/
    /// DRAINING migration, in one MVCC transaction, with progress.
    pub fn backfill_migration(&self, id: &str) -> Result<MigrationProgress> {
        let migration = self.migration(id)?;
        if !matches!(
            migration.state,
            MigrationState::Staged | MigrationState::Serving | MigrationState::Draining
        ) {
            return Err(VaziError::new(
                ErrorCode::MigrationState,
                format!(
                    "migration {id} is {} and cannot backfill (allowed from STAGED/SERVING/DRAINING)",
                    migration.state.as_str()
                ),
            ));
        }
        if migration.backfilled {
            return Ok(migration.progress.clone());
        }
        let (progress, _) = self.backfill_migration_chunked(id, 500, usize::MAX)?;
        Ok(progress)
    }

    /// Chunked, resumable backfill (Phase B): processes at most
    /// `max_chunks` chunks of `chunk_size` rows; each chunk commits
    /// separately and persists the resume cursor, so an interrupted
    /// backfill (process restart included) resumes where it stopped
    /// without re-transforming processed rows. Returns
    /// (progress, complete). The migration is marked backfilled and
    /// the canonical revision switches only on completion.
    ///
    /// Honest limitation: writes to already-processed rows that land
    /// during a paused chunked backfill are not re-projected; quiesce
    /// writes to affected tables or finish the backfill before
    /// resuming writes.
    pub fn backfill_migration_chunked(
        &self,
        id: &str,
        chunk_size: usize,
        max_chunks: usize,
    ) -> Result<(MigrationProgress, bool)> {
        let migration = self.migration(id)?;
        if migration.backfilled {
            return Ok((migration.progress.clone(), true));
        }
        let (progress, complete) = self.run_backfill(id, true, chunk_size.max(1), max_chunks)?;
        if complete {
            self.migration_mut_persist(id, |meta, migration| {
                migration.backfilled = true;
                migration.progress = progress.clone();
                meta.compat.canonical_revision = migration.to_revision;
                Ok(())
            })?;
        }
        Ok((progress, complete))
    }

    fn run_backfill(
        &self,
        id: &str,
        forward: bool,
        chunk_size: usize,
        max_chunks: usize,
    ) -> Result<(MigrationProgress, bool)> {
        let (manifest, compat_snapshot, planned_catalog, live_catalog) = {
            let meta = self.meta.lock().unwrap();
            let migration = meta.compat.migration(id).cloned().ok_or_else(|| {
                VaziError::new(
                    ErrorCode::RevisionNotFound,
                    format!("migration {id} does not exist"),
                )
            })?;
            (
                migration.manifest.clone(),
                meta.compat.clone(),
                migration.planned_catalog.clone(),
                meta.catalog.clone(),
            )
        };
        // Added-column defaults and drop purges are derived from the
        // revision snapshots + manifest (valid at stage time and after
        // activation alike; re-planning against the live catalog would
        // not be, because the live catalog changes at activation).
        let (added_defaults, purges) = {
            let meta = self.meta.lock().unwrap();
            let from_rev = meta.schema.revision(manifest.from_revision)?.clone();
            let to_rev = meta
                .compat
                .migration(id)
                .and_then(|m| m.to_revision)
                .and_then(|r| meta.schema.revision(r).ok().cloned());
            let mut added_defaults: Vec<(u64, FieldId, Value)> = Vec::new();
            if let Some(to_rev) = &to_rev {
                for table in &to_rev.tables {
                    let from_table = from_rev.table_by_id(table.table_id);
                    for field in &table.fields {
                        let existed = from_table
                            .map(|t| t.field(field.field_id).is_some())
                            .unwrap_or(false);
                        if !existed && !field.dropped {
                            if let Some(default) = &field.default {
                                added_defaults.push((
                                    table.table_id.0,
                                    field.field_id,
                                    default.clone(),
                                ));
                            }
                        }
                    }
                }
            }
            let mut purges: Vec<(u64, FieldId)> = Vec::new();
            for op in &manifest.operations {
                if op.kind == OpKind::Drop && !op.retain_data {
                    if let Some(table) = from_rev.table(&op.table) {
                        if let Some(field) = table
                            .fields
                            .iter()
                            .find(|f| f.name.eq_ignore_ascii_case(&op.field))
                        {
                            purges.push((table.table_id.0, field.field_id));
                        }
                    }
                }
            }
            (added_defaults, purges)
        };
        let _ = &planned_catalog;
        let _ = &live_catalog;
        let mut tables: HashSet<u64> = HashSet::new();
        for t in compat_snapshot
            .transforms
            .iter()
            .filter(|t| t.migration_id == id)
        {
            tables.insert(t.table_id);
        }
        for (table_id, _, _) in &added_defaults {
            tables.insert(*table_id);
        }
        for (table_id, _) in &purges {
            tables.insert(*table_id);
        }
        // Chunked execution with a persisted resume cursor.
        let phase = if forward {
            "backfill"
        } else {
            "inverse-backfill"
        };
        let stored = self.migration(id)?.progress;
        let (mut cursor_table, mut cursor_row, mut done) = if stored.phase == phase {
            (stored.cursor_table, stored.cursor_row, stored.rows_done)
        } else {
            (0, 0, 0)
        };
        let mut sorted_tables: Vec<u64> = tables.into_iter().collect();
        sorted_tables.sort_unstable();
        // Total across affected tables (for progress reporting).
        let mut total = 0u64;
        {
            let txn = self.engine.begin(Isolation::ReadCommitted);
            for table_id in &sorted_tables {
                total += self.engine.scan(txn, *table_id)?.len() as u64;
            }
            let _ = self.engine.rollback(txn);
        }
        let mut chunks_done = 0usize;
        for table_id in &sorted_tables {
            if *table_id < cursor_table {
                continue;
            }
            loop {
                // Collect the next chunk of unprocessed rows.
                let txn = self.engine.begin(Isolation::ReadCommitted);
                let rows = match self.engine.scan(txn, *table_id) {
                    Ok(rows) => rows,
                    Err(e) => {
                        let _ = self.engine.rollback(txn);
                        return Err(e);
                    }
                };
                let start_row = if *table_id == cursor_table {
                    cursor_row
                } else {
                    0
                };
                let chunk: Vec<_> = rows
                    .into_iter()
                    .filter(|(row_id, _)| *row_id > start_row)
                    .take(chunk_size)
                    .collect();
                if chunk.is_empty() {
                    let _ = self.engine.rollback(txn);
                    break;
                }
                if chunks_done >= max_chunks {
                    let _ = self.engine.rollback(txn);
                    let progress = MigrationProgress {
                        phase: phase.into(),
                        rows_total: total,
                        rows_done: done,
                        cursor_table,
                        cursor_row,
                    };
                    return Ok((progress, false));
                }
                let mut last_row = start_row;
                let mut chunk_result: Result<()> = Ok(());
                for (row_id, record) in &chunk {
                    let projected = match project_row_for_migration(
                        &compat_snapshot,
                        id,
                        *table_id,
                        record,
                        forward,
                    ) {
                        Ok(mut projected) => {
                            if forward {
                                for (t, fid, default) in &added_defaults {
                                    if t == table_id && !projected.fields.contains_key(fid) {
                                        projected.fields.insert(*fid, default.clone());
                                    }
                                }
                                for (t, fid) in &purges {
                                    if t == table_id {
                                        projected.fields.remove(fid);
                                    }
                                }
                            }
                            projected
                        }
                        Err(e) => {
                            chunk_result = Err(e);
                            break;
                        }
                    };
                    if projected != *record {
                        if let Err(e) = self.engine.update(txn, *table_id, *row_id, projected) {
                            chunk_result = Err(e);
                            break;
                        }
                    }
                    last_row = *row_id;
                }
                match chunk_result {
                    Ok(()) => {
                        self.engine.commit(txn)?;
                        done += chunk.len() as u64;
                        cursor_table = *table_id;
                        cursor_row = last_row;
                        chunks_done += 1;
                        // Persist cursor after every committed chunk.
                        let progress = MigrationProgress {
                            phase: phase.into(),
                            rows_total: total,
                            rows_done: done,
                            cursor_table,
                            cursor_row,
                        };
                        self.migration_mut_persist(id, |_meta, migration| {
                            migration.progress = progress;
                            Ok(())
                        })?;
                        vazi_core::fault_point("backfill_chunk_committed");
                    }
                    Err(e) => {
                        let _ = self.engine.rollback(txn);
                        return Err(VaziError::new(
                            e.code,
                            format!(
                                "{} backfill for migration {id} failed at table {table_id} row {last_row}; chunk rolled back, earlier chunks stay committed and resume skips them: {}",
                                if forward { "forward" } else { "inverse" },
                                e.message
                            ),
                        ));
                    }
                }
            }
        }
        Ok((
            MigrationProgress {
                phase: phase.into(),
                rows_total: total,
                rows_done: done,
                cursor_table,
                cursor_row,
            },
            true,
        ))
    }

    /// STAGED -> SERVING: both revisions live; old revision is Serving.
    pub fn activate_migration(&self, id: &str) -> Result<Migration> {
        let old_index_ids: Vec<u64>;
        let new_index_ids: Vec<u64>;
        {
            let mut meta = self.meta.lock().unwrap();
            let backup = meta.clone();
            let pos = meta
                .compat
                .migrations
                .iter()
                .position(|m| m.manifest.id == id)
                .ok_or_else(|| {
                    VaziError::new(
                        ErrorCode::RevisionNotFound,
                        format!("migration {id} does not exist"),
                    )
                })?;
            let mut migration = meta.compat.migrations.remove(pos);
            let result = (|| -> Result<()> {
                if migration.state != MigrationState::Staged {
                    return Err(VaziError::new(
                        ErrorCode::MigrationState,
                        format!(
                            "migration {id} is {} and cannot be activated (allowed from STAGED)",
                            migration.state.as_str()
                        ),
                    ));
                }
                let to_revision = migration
                    .to_revision
                    .ok_or_else(|| VaziError::internal("staged migration has no to_revision"))?;
                let planned_catalog = migration.planned_catalog.clone().ok_or_else(|| {
                    VaziError::internal("staged migration has no planned catalog")
                })?;
                meta.schema
                    .activate_revision(to_revision, RevisionStatus::Serving)?;
                meta.catalog = planned_catalog;
                self.bump_catalog_version();
                if migration.backfilled {
                    meta.compat.canonical_revision = Some(to_revision);
                }
                let from_revision = migration.manifest.from_revision;
                transition(
                    &mut migration,
                    MigrationState::Serving,
                    &format!(
                        "activated revision {}; revision {} serving old clients",
                        to_revision.0, from_revision.0
                    ),
                )
            })();
            old_index_ids = Vec::new();
            new_index_ids = meta.catalog.indexes.iter().map(|i| i.id).collect();
            meta.compat.migrations.insert(pos, migration);
            if let Err(e) = result {
                *meta = backup;
                return Err(e);
            }
            vazi_core::fault_point("migration_activation_before_persist");
            if let Err(e) = self.persist_meta(&meta) {
                *meta = backup;
                return Err(e);
            }
        }
        let _ = old_index_ids;
        let _ = new_index_ids;
        self.sync_indexes();
        self.migration(id)
    }

    /// SERVING -> DRAINING: report leases still pinning the old revision.
    pub fn drain_migration(&self, id: &str) -> Result<Vec<crate::compat::LeaseInfo>> {
        let from_revision = self.migration_mut_persist(id, |_meta, migration| {
            transition(
                migration,
                MigrationState::Draining,
                "draining: no new sessions may pin the old revision",
            )?;
            Ok(migration.manifest.from_revision)
        })?;
        Ok(self.sessions_for_revision(from_revision))
    }

    /// SERVING/DRAINING/BLOCKED -> RETIRED. Blocked (error, state kept)
    /// while old-revision leases are active or values are not yet
    /// materialised in the new representation.
    pub fn retire_migration(&self, id: &str) -> Result<Migration> {
        let migration = self.migration(id)?;
        if !matches!(
            migration.state,
            MigrationState::Serving | MigrationState::Draining | MigrationState::Blocked
        ) {
            return Err(VaziError::new(
                ErrorCode::MigrationState,
                format!(
                    "migration {id} is {} and cannot retire (allowed from SERVING/DRAINING)",
                    migration.state.as_str()
                ),
            ));
        }
        self.retire_revision_internal(migration.manifest.from_revision, Some(id))?;
        self.migration(id)
    }

    pub(crate) fn retire_revision_internal(
        &self,
        revision: RevisionId,
        migration_id: Option<&str>,
    ) -> Result<()> {
        let leases = self.sessions_for_revision(revision);
        if !leases.is_empty() {
            let clients: Vec<String> = leases
                .iter()
                .map(|l| format!("{} {} (lease {})", l.client_name, l.client_version, l.id))
                .collect();
            return Err(VaziError::new(
                ErrorCode::SessionLease,
                format!(
                    "revision {} cannot retire: {} active session lease(s) still pin it [{}]; disconnect or let them expire, then retry",
                    revision.0,
                    leases.len(),
                    clients.join(", ")
                ),
            ));
        }
        let mut meta = self.meta.lock().unwrap();
        let backup = meta.clone();
        let rev = meta.schema.revision(revision)?.clone();
        if rev.status == RevisionStatus::Active {
            return Err(VaziError::new(
                ErrorCode::SchemaConflict,
                format!(
                    "revision {} is the active head and cannot retire",
                    revision.0
                ),
            ));
        }
        if rev.status == RevisionStatus::Draft {
            return Err(VaziError::new(
                ErrorCode::SchemaConflict,
                format!(
                    "revision {} is a staged draft; roll back its migration instead of retiring",
                    revision.0
                ),
            ));
        }
        if let Some(mid) = migration_id {
            let migration = meta.compat.migration(mid).cloned().ok_or_else(|| {
                VaziError::new(
                    ErrorCode::RevisionNotFound,
                    format!("migration {mid} does not exist"),
                )
            })?;
            let has_transforms = meta
                .compat
                .transforms
                .iter()
                .any(|t| t.migration_id == mid && t.active);
            if has_transforms && !migration.backfilled {
                return Err(VaziError::new(
                    ErrorCode::CompatibilityViolation,
                    format!(
                        "migration {mid} cannot retire revision {} yet: stored values are still in the old representation (lazy projection); run backfill first so the canonical form is revision {}",
                        revision.0,
                        migration.to_revision.map(|r| r.0).unwrap_or(0)
                    ),
                ));
            }
        }
        let result = (|| -> Result<()> {
            meta.schema
                .set_revision_status(revision, RevisionStatus::Retired)?;
            if let Some(mid) = migration_id {
                if let Some(migration) = meta.compat.migration_mut(mid) {
                    // BLOCKED -> RETIRED and SERVING/DRAINING -> RETIRED are
                    // both in the transition table.
                    transition(
                        migration,
                        MigrationState::Retired,
                        &format!("revision {} retired", revision.0),
                    )?;
                }
            }
            self.persist_meta(&meta)
        })();
        if let Err(e) = result {
            *meta = backup;
            return Err(e);
        }
        Ok(())
    }

    /// Rollback: verified-inverse only, no active new-revision leases,
    /// else BLOCKED with the recorded reason. Executes inverse backfill.
    pub fn rollback_migration(&self, id: &str) -> Result<Migration> {
        let migration = self.migration(id)?;
        if !matches!(
            migration.state,
            MigrationState::Validated
                | MigrationState::Staged
                | MigrationState::Serving
                | MigrationState::Draining
                | MigrationState::Blocked
        ) {
            return Err(VaziError::new(
                ErrorCode::MigrationState,
                format!(
                    "migration {id} is {} and cannot roll back",
                    migration.state.as_str()
                ),
            ));
        }
        // Feasibility gates -> BLOCKED with reason (not a silent failure).
        let transforms: Vec<FieldTransform> = {
            let meta = self.meta.lock().unwrap();
            meta.compat
                .transforms
                .iter()
                .filter(|t| t.migration_id == id && t.active)
                .cloned()
                .collect()
        };
        let (feasible, note) = rollback_feasibility(&migration.manifest, &transforms);
        let mut blocked: Option<String> = None;
        if migration.manifest.rollback_policy == RollbackPolicy::Forbidden {
            blocked = Some("rollback policy is forbidden in the manifest".into());
        } else if !feasible {
            blocked = Some(note.clone());
        } else if let Some(to_revision) = migration.to_revision {
            let leases = self.sessions_for_revision(to_revision);
            if !leases.is_empty() {
                blocked = Some(format!(
                    "{} active session lease(s) pin new revision {} [{}]; disconnect them before rollback",
                    leases.len(),
                    to_revision.0,
                    leases
                        .iter()
                        .map(|l| format!("{} {}", l.client_name, l.client_version))
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
        }
        if let Some(reason) = blocked {
            // Only SERVING/DRAINING/BLOCKED can enter BLOCKED; a staged
            // migration that cannot roll back stays STAGED with the error.
            if matches!(
                migration.state,
                MigrationState::Serving | MigrationState::Draining | MigrationState::Blocked
            ) {
                let reason_clone = reason.clone();
                self.migration_mut_persist(id, |_meta, migration| {
                    if migration.state != MigrationState::Blocked {
                        transition(
                            migration,
                            MigrationState::Blocked,
                            &format!("rollback blocked: {reason_clone}"),
                        )?;
                    }
                    migration.blocked_reason = Some(reason_clone.clone());
                    Ok(())
                })?;
            }
            return Err(VaziError::new(
                ErrorCode::CompatibilityViolation,
                format!("rollback of migration {id} is BLOCKED: {reason}"),
            ));
        }

        let was_serving = matches!(
            migration.state,
            MigrationState::Serving | MigrationState::Draining | MigrationState::Blocked
        );
        self.migration_mut_persist(id, |_meta, migration| {
            transition(migration, MigrationState::RollingBack, "rollback started")
        })?;
        // Inverse backfill only when values were materialised forward.
        if migration.backfilled {
            if let Err(e) = self.run_backfill(id, false, 500, usize::MAX) {
                let message = e.message.clone();
                let _ = self.migration_mut_persist(id, |_meta, migration| {
                    transition(
                        migration,
                        MigrationState::Blocked,
                        &format!("inverse backfill blocked: {message}"),
                    )?;
                    migration.blocked_reason = Some(message.clone());
                    Ok(())
                });
                return Err(e);
            }
        }
        {
            let mut meta = self.meta.lock().unwrap();
            let backup = meta.clone();
            let pos = meta
                .compat
                .migrations
                .iter()
                .position(|m| m.manifest.id == id)
                .unwrap();
            let mut migration = meta.compat.migrations.remove(pos);
            let result = (|| -> Result<()> {
                if let Some(to_revision) = migration.to_revision {
                    if was_serving {
                        meta.schema
                            .restore_head(migration.manifest.from_revision, to_revision)?;
                        let from_rev = meta
                            .schema
                            .revision(migration.manifest.from_revision)?
                            .clone();
                        let mut rebuilt = catalog_from_revision(&from_rev, &meta.catalog);
                        crate::preserve_advanced(&meta.catalog, &mut rebuilt);
                        meta.catalog = rebuilt;
                        self.bump_catalog_version();
                    } else {
                        meta.schema
                            .set_revision_status(to_revision, RevisionStatus::Retired)?;
                    }
                }
                for transform in meta
                    .compat
                    .transforms
                    .iter_mut()
                    .filter(|t| t.migration_id == id)
                {
                    transform.active = false;
                }
                meta.compat.canonical_revision = Some(migration.manifest.from_revision);
                migration.backfilled = false;
                migration.progress.phase = "rolled-back".into();
                transition(
                    &mut migration,
                    MigrationState::RolledBack,
                    "rollback complete; old revision is the active head again",
                )
            })();
            meta.compat.migrations.insert(pos, migration);
            if let Err(e) = result {
                *meta = backup;
                return Err(e);
            }
            if let Err(e) = self.persist_meta(&meta) {
                *meta = backup;
                return Err(e);
            }
        }
        self.sync_indexes();
        self.migration(id)
    }
}

fn rollback_feasibility(manifest: &Manifest, transforms: &[FieldTransform]) -> (bool, String) {
    if manifest.rollback_policy == RollbackPolicy::Forbidden {
        return (false, "rollback policy is forbidden in the manifest".into());
    }
    for t in transforms {
        if t.inverse.is_empty() {
            return (
                false,
                format!(
                    "transform {} ({}) has no inverse expression; only verified-inverse rollback is allowed",
                    t.id,
                    t.classification.as_str()
                ),
            );
        }
        match t.classification {
            Classification::Identity
            | Classification::MetadataOnly
            | Classification::Lossless
            | Classification::ConditionallyLossless => {}
            other => {
                return (
                    false,
                    format!(
                        "transform {} is {} (not a verified inverse); rollback would lose data and is BLOCKED",
                        t.id,
                        other.as_str()
                    ),
                )
            }
        }
    }
    (true, "every transform has a verified inverse".into())
}

/// Is any migration in a state that must freeze DDL?
pub(crate) fn ddl_frozen(state: &CompatState) -> Option<String> {
    state
        .migrations
        .iter()
        .find(|m| {
            matches!(
                m.state,
                MigrationState::Staged
                    | MigrationState::Serving
                    | MigrationState::Draining
                    | MigrationState::RollingBack
            )
        })
        .map(|m| {
            format!(
                "migration {} is {}; DDL is frozen until it retires or rolls back (use a new migration for schema changes)",
                m.manifest.id,
                m.state.as_str()
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn yaml_manifest_section27_shape() {
        let manifest = parse_manifest(
            r#"
id: products-price-money
description: price_cents BIGINT to price Money USD
from_revision: 1
to_revision: 2
operations:
  - type: type-change
    table: products
    field: price_cents
    new_name: price
    new_type: Money<USD>
    transformation:
      forward: "decimal(price_cents) / 100"
      inverse: "to_int_exact(price * 100)"
verification:
  require_lossless: true
compatibility:
  old_reads: true
  old_writes: true
  new_reads: true
  new_writes: true
rollback:
  policy: verified_inverse_only
"#,
        )
        .unwrap();
        assert_eq!(manifest.id, "products-price-money");
        assert_eq!(manifest.from_revision, RevisionId(1));
        assert_eq!(manifest.to_revision, Some(RevisionId(2)));
        assert_eq!(manifest.operations.len(), 1);
        let op = &manifest.operations[0];
        assert_eq!(op.kind, OpKind::TypeChange);
        assert_eq!(
            op.new_type,
            Some(SqlType::Money {
                currency: "USD".into()
            })
        );
        assert_eq!(op.forward.as_deref(), Some("decimal(price_cents) / 100"));
        assert_eq!(
            op.inverse,
            vec![(String::new(), "to_int_exact(price * 100)".to_string())]
        );
        assert!(manifest.verification.require_lossless);
        assert!(manifest.backfill);
    }

    #[test]
    fn json_manifest_and_concat_inverse_map() {
        let manifest = parse_manifest(
            r#"{
              "id": "name-concat",
              "from_revision": 1,
              "operations": [
                {"type": "add", "table": "users", "field": "full_name",
                 "field_type": "TEXT", "lossy_policy": "old-readonly",
                 "transformation": {
                   "forward": "concat(first_name, ' ', last_name)",
                   "inverse": {"first_name": "split_first(full_name, ' ')",
                               "last_name": "split_rest(full_name, ' ')"}}},
                {"type": "drop", "table": "users", "field": "first_name"},
                {"type": "drop", "table": "users", "field": "last_name"}
              ]
            }"#,
        )
        .unwrap();
        assert_eq!(manifest.operations.len(), 3);
        assert_eq!(manifest.operations[0].inverse.len(), 2);
        assert_eq!(
            manifest.operations[0].lossy_policy,
            Some(LossyPolicy::OldReadonly)
        );
    }

    #[test]
    fn state_machine_rejects_invalid_transitions() {
        assert!(MigrationState::Draft.can_transition_to(MigrationState::Validating));
        assert!(!MigrationState::Draft.can_transition_to(MigrationState::Serving));
        assert!(!MigrationState::Retired.can_transition_to(MigrationState::Serving));
        assert!(MigrationState::Serving.can_transition_to(MigrationState::Blocked));
        assert!(MigrationState::Blocked.can_transition_to(MigrationState::RollingBack));
    }
}
