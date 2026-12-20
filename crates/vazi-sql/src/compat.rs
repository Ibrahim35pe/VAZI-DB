//! Vazi DB Phase 6: multi-version compatibility runtime.
//!
//! A client session is **pinned to one schema revision** at connect time
//! (database name, schema_revision, client name/version, protocol version
//! are validated; retired revisions are rejected for new sessions unless
//! policy allows them, drafts are never serving). Sessions hold a lease
//! with heartbeat/expiry in an in-memory registry; a revision cannot be
//! retired while leases on it are active.
//!
//! Stored records are keyed by stable `FieldId` and normalised to the
//! **canonical revision**'s representation (the newest serving revision
//! once a migration backfill has materialised it; before backfill the
//! canonical form is the old revision and projection is lazy). A pinned
//! session's SQL is resolved against *its* revision snapshot (table/field
//! names and types as of that revision, via an effective catalog built
//! from the snapshot) and every row crossing the storage boundary is
//! projected step-by-step through the registered field transforms
//! (forward on old->new, inverse on new->old), mapped by
//! `FieldId`/`CanonicalPropertyId`. Rename needs no transform (same
//! FieldId), added columns read as their default for rows written by old
//! clients, dropped columns stay in the retained slot and remain readable
//! by old clients while hidden from new ones, and type/semantic changes
//! (e.g. `price_cents BIGINT` <-> `price MONEY(USD)`) convert through the
//! registered deterministic transform expressions — exact arithmetic,
//! never rounded silently.
//!
//! Lossy transforms carry an explicit policy: `Block` never reaches
//! serving, `OldReadonly` rejects old-revision writes to the affected
//! canonical property, `RetainOriginal` keeps the original slots and old
//! readers keep seeing them, `ExplicitHandling(note)` allows both sides
//! with best-effort inverse projection. Per-migration compatibility rules
//! (old/new reads/writes) are enforced on table access.
//!
//! Transform definitions and compatibility config are persisted in the
//! catalog meta blob (closing the Phase-5 gap), atomically with catalog +
//! schema history in VAZI storage/WAL. Leases are deliberately
//! in-memory: sessions do not survive a process restart.

use crate::migration::Migration;
use std::collections::{BTreeMap, HashMap, HashSet};
use vazi_catalog::SqlType;
use vazi_core::{CanonicalPropertyId, ErrorCode, FieldId, Result, RevisionId, VaziError};
use vazi_transform::{
    classify, coerce_to_type, eval as transform_eval, parse_expr, sample_values, typecheck,
    Classification, Expr as TExpr, LossyPolicy, OverflowPolicy, Representation, TType, TVal,
    TransformDef,
};
use vazi_types::{Decimal, Record, Value};

/// Wire/client protocol version spoken by this runtime.
pub const PROTOCOL_VERSION: u32 = 1;
/// Default session lease TTL (heartbeat renews; activity renews too).
pub const DEFAULT_LEASE_TTL_MILLIS: u64 = 300_000;

/// Client contract for opening a pinned session (Phase 6).
#[derive(Debug, Clone)]
pub struct ConnectOptions {
    /// Database name; must match the opened database when given.
    pub database: Option<String>,
    /// Schema revision to pin; `None` pins the active head.
    pub schema_revision: Option<RevisionId>,
    pub client_name: String,
    pub client_version: String,
    pub protocol_version: u32,
    /// Lease TTL override; `None` uses the persisted config default.
    pub lease_ttl_millis: Option<u64>,
    /// Policy override: allow pinning a retired revision for this session.
    pub allow_retired: bool,
}

impl Default for ConnectOptions {
    fn default() -> Self {
        Self {
            database: None,
            schema_revision: None,
            client_name: "vazi-rust-session".to_string(),
            client_version: env!("CARGO_PKG_VERSION").to_string(),
            protocol_version: PROTOCOL_VERSION,
            lease_ttl_millis: None,
            allow_retired: false,
        }
    }
}

impl ConnectOptions {
    pub fn new(client_name: &str, client_version: &str) -> Self {
        Self {
            client_name: client_name.to_string(),
            client_version: client_version.to_string(),
            ..Default::default()
        }
    }
    pub fn revision(mut self, revision: RevisionId) -> Self {
        self.schema_revision = Some(revision);
        self
    }
    pub fn database(mut self, database: &str) -> Self {
        self.database = Some(database.to_string());
        self
    }
}

/// One active client lease (session registry entry).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseInfo {
    pub id: u64,
    pub database: String,
    pub revision: Option<RevisionId>,
    pub client_name: String,
    pub client_version: String,
    pub protocol_version: u32,
    pub connected_at_micros: i64,
    pub last_heartbeat_micros: i64,
    pub expires_at_micros: i64,
}

/// Persisted compatibility configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompatConfig {
    /// Allow new sessions to pin retired revisions (default: reject).
    pub allow_retired_sessions: bool,
    pub lease_ttl_millis: u64,
}

impl Default for CompatConfig {
    fn default() -> Self {
        Self {
            allow_retired_sessions: false,
            lease_ttl_millis: DEFAULT_LEASE_TTL_MILLIS,
        }
    }
}

/// Per-migration compatibility rules from the manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompatRules {
    pub old_reads: bool,
    pub old_writes: bool,
    pub new_reads: bool,
    pub new_writes: bool,
}

impl Default for CompatRules {
    fn default() -> Self {
        Self {
            old_reads: true,
            old_writes: true,
            new_reads: true,
            new_writes: true,
        }
    }
}

impl CompatRules {
    fn bits(&self) -> String {
        format!(
            "{}{}{}{}",
            u8::from(self.old_reads),
            u8::from(self.old_writes),
            u8::from(self.new_reads),
            u8::from(self.new_writes)
        )
    }
    fn from_bits(s: &str) -> Result<Self> {
        let b: Vec<char> = s.chars().collect();
        if b.len() != 4 {
            return Err(VaziError::encoding("bad compat rules in compat store"));
        }
        Ok(Self {
            old_reads: b[0] == '1',
            old_writes: b[1] == '1',
            new_reads: b[2] == '1',
            new_writes: b[3] == '1',
        })
    }
}

/// One field participating in a transform (source or target side).
#[derive(Debug, Clone, PartialEq)]
pub struct TransformField {
    pub field_id: FieldId,
    pub canonical_id: CanonicalPropertyId,
    pub name: String,
    pub ty: SqlType,
}

/// A registered, persisted field transformation between two revisions.
/// `sources` are the from-revision fields, `targets` the to-revision
/// fields (same FieldId for a type change, several sources -> one target
/// for a merge/concat, one source -> several targets for a split).
/// `forward` maps target FieldId -> expression over source field names;
/// `inverse` maps source FieldId -> expression over target field names.
#[derive(Debug, Clone, PartialEq)]
pub struct FieldTransform {
    pub id: String,
    pub migration_id: String,
    pub table_id: u64,
    pub table_name: String,
    pub canonical_id: CanonicalPropertyId,
    pub from_revision: RevisionId,
    pub to_revision: RevisionId,
    pub sources: Vec<TransformField>,
    pub targets: Vec<TransformField>,
    pub forward: Vec<(FieldId, String)>,
    pub inverse: Vec<(FieldId, String)>,
    pub classification: Classification,
    pub lossy_policy: LossyPolicy,
    pub compat: CompatRules,
    /// Classification evidence note (counterexample when lossy).
    pub note: String,
    /// Inactive after rollback; kept for history/audit.
    pub active: bool,
}

impl FieldTransform {
    pub fn is_lossy(&self) -> bool {
        self.classification == Classification::Lossy
    }
    pub fn describe(&self) -> String {
        format!(
            "{}: {}.{} (rev {} -> rev {}) [{}] sources=[{}] targets=[{}]",
            self.id,
            self.table_name,
            self.targets
                .iter()
                .map(|t| t.name.clone())
                .collect::<Vec<_>>()
                .join(","),
            self.from_revision.0,
            self.to_revision.0,
            self.classification.as_str(),
            self.sources
                .iter()
                .map(|s| format!("{} {}", s.name, s.ty.display()))
                .collect::<Vec<_>>()
                .join(", "),
            self.targets
                .iter()
                .map(|t| format!("{} {}", t.name, t.ty.display()))
                .collect::<Vec<_>>()
                .join(", "),
        )
    }
}

/// Everything Phase 6/7 persists alongside catalog + schema history.
#[derive(Debug, Clone, Default)]
pub struct CompatState {
    pub config: CompatConfig,
    /// Revision whose representation stored values are normalised to.
    /// `None` = follow the active head (no migration materialised yet).
    pub canonical_revision: Option<RevisionId>,
    pub transforms: Vec<FieldTransform>,
    pub migrations: Vec<Migration>,
}

impl CompatState {
    pub fn effective_canonical(&self, active_head: Option<RevisionId>) -> Option<RevisionId> {
        self.canonical_revision.or(active_head)
    }
    pub fn migration(&self, id: &str) -> Option<&Migration> {
        self.migrations.iter().find(|m| m.manifest.id == id)
    }
    pub fn migration_mut(&mut self, id: &str) -> Option<&mut Migration> {
        self.migrations.iter_mut().find(|m| m.manifest.id == id)
    }
    pub fn active_transforms(&self) -> Vec<&FieldTransform> {
        self.transforms.iter().filter(|t| t.active).collect()
    }
}

// ---------------------------------------------------------------------------
// Type/value conversion between SQL values and transform values
// ---------------------------------------------------------------------------

pub fn sqltype_to_ttype(ty: &SqlType) -> TType {
    match ty {
        SqlType::Bool => TType::Bool,
        SqlType::Int16 | SqlType::Int32 | SqlType::Int64 | SqlType::UInt64 => TType::Int,
        SqlType::Float64 | SqlType::Float32 | SqlType::Decimal { .. } | SqlType::Percentage => {
            TType::Decimal
        }
        SqlType::Money { currency } => TType::Money(currency.clone()),
        SqlType::Length(u)
        | SqlType::Weight(u)
        | SqlType::Temperature(u)
        | SqlType::Duration(u) => TType::Quantity(u.clone()),
        SqlType::Enum(labels) => TType::Enum(labels.clone()),
        SqlType::Text
        | SqlType::Varchar(_)
        | SqlType::Email
        | SqlType::Phone
        | SqlType::Json
        | SqlType::Object => TType::Text,
        _ => TType::Unknown,
    }
}

pub fn value_to_tval(v: &Value) -> Result<TVal> {
    Ok(match v {
        Value::Null => TVal::Null,
        Value::Bool(b) => TVal::Bool(*b),
        Value::Int16(x) => TVal::Int(*x as i128),
        Value::Int32(x) => TVal::Int(*x as i128),
        Value::Int64(x) => TVal::Int(*x as i128),
        Value::UInt64(x) => TVal::Int(*x as i128),
        Value::Decimal(d) => TVal::Decimal(*d),
        Value::Float64(x) => TVal::Decimal(Decimal::parse(&format!("{x}"))?),
        Value::Float32(x) => TVal::Decimal(Decimal::parse(&format!("{x}"))?),
        Value::Enum(s) => TVal::Enum(s.clone()),
        Value::Length(q) | Value::Weight(q) | Value::Temperature(q) | Value::Duration(q) => {
            TVal::Quantity {
                amount: vazi_transform::Rational::from_decimal(q.amount)?,
                unit: q.unit.clone(),
            }
        }
        Value::Percentage(p) => TVal::Decimal(Decimal {
            scaled: p.0 as i128,
            scale: 2,
        }),
        Value::Money(m) => TVal::Money(*m),
        Value::Text(s) | Value::Email(s) | Value::Phone(s) | Value::Json(s) => {
            TVal::Text(s.clone())
        }
        other => {
            return Err(VaziError::new(
                ErrorCode::TransformUnsupported,
                format!("value {other:?} cannot participate in a semantic transform"),
            ))
        }
    })
}

/// Convert a transform result into a stored value of the target SQL type.
/// Money conversion is exact (fractional minor units error, never round).
pub fn tval_to_value(v: TVal, ty: &SqlType, field_name: &str) -> Result<Value> {
    if v == TVal::Null {
        return Ok(Value::Null);
    }
    let v = coerce_to_type(v, &sqltype_to_ttype(ty))?;
    let temp = vazi_catalog::ColumnDef {
        field_id: FieldId(0),
        canonical_id: CanonicalPropertyId(0),
        name: field_name.to_string(),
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
    let raw = match v {
        TVal::Null => Value::Null,
        TVal::Bool(b) => Value::Bool(b),
        TVal::Int(x) => Value::Int64(i64::try_from(x).map_err(|_| {
            VaziError::new(
                ErrorCode::TransformOverflow,
                format!("transform result {x} for {field_name} exceeds BIGINT range"),
            )
        })?),
        TVal::Decimal(d) => Value::Decimal(d),
        TVal::Text(s) | TVal::Enum(s) => Value::Text(s),
        TVal::Money(m) => Value::Money(m),
        TVal::Quantity { amount, unit } => {
            // Semantic column types receive quantities directly; the
            // amount must terminate as a decimal within 18 digits.
            let decimal = amount.to_decimal(18)?;
            let quantity = vazi_types::Quantity::new(decimal, &unit)?;
            match ty {
                SqlType::Length(_) => Value::Length(quantity),
                SqlType::Weight(_) => Value::Weight(quantity),
                SqlType::Temperature(_) => Value::Temperature(quantity),
                SqlType::Duration(_) => Value::Duration(quantity),
                _ => Value::Decimal(decimal),
            }
        }
    };
    // Money from decimal was already exact-checked in coerce_to_type;
    // coerce() here validates currency / email / ranges for the column.
    crate::value::coerce(raw, &temp)
}

fn value_matches_type(v: &Value, ty: &SqlType) -> bool {
    match (v, ty) {
        (Value::Null, _) => true,
        (Value::Bool(_), SqlType::Bool) => true,
        (Value::Int16(_), SqlType::Int16) => true,
        (Value::Int32(_), SqlType::Int32) => true,
        (Value::Int64(_), SqlType::Int64) => true,
        (Value::UInt64(_), SqlType::UInt64) => true,
        (Value::Float64(_), SqlType::Float64) => true,
        (Value::Decimal(_), SqlType::Decimal { .. }) => true,
        (Value::Text(_), SqlType::Text) => true,
        (Value::Binary(_), SqlType::Binary) => true,
        (Value::Uuid(_), SqlType::Uuid) => true,
        (Value::Json(_), SqlType::Json) => true,
        (Value::Json(s), SqlType::Object) => {
            matches!(
                crate::value::parse_json(s),
                Ok(crate::value::JsonVal::Obj(_))
            )
        }
        (Value::Date(_), SqlType::Date) => true,
        (Value::Date(_), SqlType::LocalDate) => true,
        (Value::Time(_), SqlType::Time) => true,
        (Value::Timestamp(_), SqlType::Timestamp) => true,
        (Value::Money(m), SqlType::Money { currency }) => m.currency_str() == *currency,
        (Value::Percentage(_), SqlType::Percentage) => true,
        (Value::Email(_), SqlType::Email) => true,
        (Value::Phone(_), SqlType::Phone) => true,
        (Value::Geo(_), SqlType::Geo) => true,
        (Value::Float32(_), SqlType::Float32) => true,
        (Value::Text(s), SqlType::Varchar(n)) => s.chars().count() <= *n as usize,
        (Value::Array(_), SqlType::Array(_)) => true,
        (Value::Enum(s), SqlType::Enum(labels)) => labels.iter().any(|l| l == s),
        (Value::Interval(_), SqlType::Interval) => true,
        (Value::Timestamptz(_), SqlType::Timestamptz) => true,
        (Value::Length(_), SqlType::Length(_)) => true,
        (Value::Weight(_), SqlType::Weight(_)) => true,
        (Value::Temperature(_), SqlType::Temperature(_)) => true,
        (Value::Duration(_), SqlType::Duration(_)) => true,
        (Value::Array(items), SqlType::Vector(dim)) => {
            dim.map(|d| items.len() == d as usize).unwrap_or(true)
                && items
                    .iter()
                    .all(|i| matches!(i, Value::Float32(_) | Value::Float64(_)))
        }
        _ => false,
    }
}

// ---------------------------------------------------------------------------
// Classification (single-field via Phase-5 engine; multi-field verified here)
// ---------------------------------------------------------------------------

pub struct ClassificationOutcome {
    pub classification: Classification,
    pub note: String,
    pub counterexample: Option<String>,
}

fn expr_is_lossy(expr: &TExpr) -> bool {
    match expr {
        TExpr::Call { name, args } => {
            matches!(
                name.as_str(),
                "concat"
                    | "substring"
                    | "split_first"
                    | "split_rest"
                    | "to_int_trunc"
                    | "lower"
                    | "upper"
                    | "trim"
                    | "enum_map"
            ) || args.iter().any(expr_is_lossy)
        }
        TExpr::Binary { left, right, .. } => expr_is_lossy(left) || expr_is_lossy(right),
        TExpr::Neg(e) | TExpr::Not(e) => expr_is_lossy(e),
        TExpr::Case { whens, else_ } => {
            whens
                .iter()
                .any(|(c, v)| expr_is_lossy(c) || expr_is_lossy(v))
                || else_.as_deref().map(expr_is_lossy).unwrap_or(false)
        }
        _ => false,
    }
}

pub fn expr_variables(src: &str) -> Result<Vec<String>> {
    fn walk(expr: &TExpr, out: &mut Vec<String>) {
        match expr {
            TExpr::Var(name) => {
                if !out.contains(name) {
                    out.push(name.clone());
                }
            }
            TExpr::Binary { left, right, .. } => {
                walk(left, out);
                walk(right, out);
            }
            TExpr::Neg(e) | TExpr::Not(e) => walk(e, out),
            TExpr::Call { args, .. } => args.iter().for_each(|a| walk(a, out)),
            TExpr::Case { whens, else_ } => {
                for (c, v) in whens {
                    walk(c, out);
                    walk(v, out);
                }
                if let Some(e) = else_ {
                    walk(e, out);
                }
            }
            _ => {}
        }
    }
    let expr = parse_expr(src)?;
    let mut out = Vec::new();
    walk(&expr, &mut out);
    Ok(out)
}

fn eval_expr(
    src: &str,
    vars: &HashMap<String, TVal>,
    env: &HashMap<String, TType>,
) -> Result<TVal> {
    let expr = parse_expr(src)?;
    typecheck(&expr, env)?;
    transform_eval(&expr, vars, OverflowPolicy::Reject)
}

/// Classify a field transform: determinism/type validation, static lossy
/// analysis and reversibility property-testing. Single-source/single-
/// target transforms go through the Phase-5 engine; multi-field
/// (merge/split) transforms are verified over sample tuples here.
pub fn classify_field_transform(
    sources: &[TransformField],
    targets: &[TransformField],
    forward: &[(FieldId, String)],
    inverse: &[(FieldId, String)],
    extra_samples: &[TVal],
) -> ClassificationOutcome {
    if forward.is_empty() && inverse.is_empty() {
        return ClassificationOutcome {
            classification: Classification::MetadataOnly,
            note: "metadata-only change (identity kept, values untouched)".into(),
            counterexample: None,
        };
    }
    if sources.len() == 1 && targets.len() == 1 && forward.len() == 1 {
        let from = Representation::new(
            &sources[0].name,
            sources[0].canonical_id,
            sqltype_to_ttype(&sources[0].ty),
        );
        let to = Representation::new(
            &targets[0].name,
            targets[0].canonical_id,
            sqltype_to_ttype(&targets[0].ty),
        );
        let inverse_src = inverse.first().map(|(_, e)| e.as_str());
        match TransformDef::new("field_transform", from, to, &forward[0].1, inverse_src) {
            Ok(def) => {
                let report = classify(&def, extra_samples);
                return ClassificationOutcome {
                    classification: report.classification,
                    note: report.note,
                    counterexample: report
                        .counterexample
                        .map(|(a, b)| format!("{a} -> ... -> {b}")),
                };
            }
            Err(e) => {
                return ClassificationOutcome {
                    classification: if e.code == ErrorCode::NonDeterministicTransform {
                        Classification::NonDeterministic
                    } else {
                        Classification::Unsupported
                    },
                    note: e.message,
                    counterexample: None,
                }
            }
        }
    }
    // Multi-field path.
    let source_env: HashMap<String, TType> = sources
        .iter()
        .map(|s| (s.name.clone(), sqltype_to_ttype(&s.ty)))
        .collect();
    let target_env: HashMap<String, TType> = targets
        .iter()
        .map(|t| (t.name.clone(), sqltype_to_ttype(&t.ty)))
        .collect();
    let mut static_lossy = false;
    for (_, src) in forward.iter().chain(inverse.iter()) {
        match parse_expr(src) {
            Ok(expr) => {
                if expr_is_lossy(&expr) {
                    static_lossy = true;
                }
            }
            Err(e) => {
                return ClassificationOutcome {
                    classification: Classification::Unsupported,
                    note: e.message,
                    counterexample: None,
                }
            }
        }
    }
    for (_, src) in forward {
        if let Err(e) = parse_expr(src).and_then(|e| typecheck(&e, &source_env)) {
            return ClassificationOutcome {
                classification: if e.code == ErrorCode::NonDeterministicTransform {
                    Classification::NonDeterministic
                } else {
                    Classification::Unsupported
                },
                note: e.message,
                counterexample: None,
            };
        }
    }
    for (_, src) in inverse {
        if let Err(e) = parse_expr(src).and_then(|e| typecheck(&e, &target_env)) {
            return ClassificationOutcome {
                classification: if e.code == ErrorCode::NonDeterministicTransform {
                    Classification::NonDeterministic
                } else {
                    Classification::Unsupported
                },
                note: e.message,
                counterexample: None,
            };
        }
    }
    if inverse.is_empty() {
        return ClassificationOutcome {
            classification: Classification::Lossy,
            note: "no inverse provided: reversibility cannot be established".into(),
            counterexample: None,
        };
    }
    // Sample tuples (cartesian, capped) incl. separator-bearing text so
    // concat/split lossiness is found, not assumed.
    let per_source: Vec<Vec<TVal>> = sources
        .iter()
        .map(|s| {
            let mut samples = sample_values(&sqltype_to_ttype(&s.ty));
            samples.truncate(9);
            samples
        })
        .collect();
    let mut tuples: Vec<Vec<TVal>> = vec![Vec::new()];
    for samples in &per_source {
        let mut next = Vec::new();
        for base in &tuples {
            for sample in samples {
                let mut t = base.clone();
                t.push(sample.clone());
                next.push(t);
                if next.len() >= 256 {
                    break;
                }
            }
            if next.len() >= 256 {
                break;
            }
        }
        tuples = next;
    }
    let mut error_samples = 0usize;
    let mut tested = 0usize;
    for tuple in &tuples {
        tested += 1;
        let vars: HashMap<String, TVal> = sources
            .iter()
            .map(|s| s.name.clone())
            .zip(tuple.iter().cloned())
            .collect();
        let mut target_vars: HashMap<String, TVal> = HashMap::new();
        let mut failed = false;
        for (fid, src) in forward {
            let target = targets.iter().find(|t| t.field_id == *fid);
            match eval_expr(src, &vars, &source_env) {
                Ok(v) => {
                    if let Some(t) = target {
                        target_vars.insert(t.name.clone(), v);
                    }
                }
                Err(_) => {
                    failed = true;
                    break;
                }
            }
        }
        if failed {
            error_samples += 1;
            continue;
        }
        for (fid, src) in inverse {
            let source = sources.iter().find(|s| s.field_id == *fid);
            let Some(source) = source else { continue };
            let original = vars.get(&source.name).cloned().unwrap_or(TVal::Null);
            match eval_expr(src, &target_vars, &target_env) {
                Ok(back) => {
                    if !back.semantically_equal(&original) {
                        return ClassificationOutcome {
                            classification: Classification::Lossy,
                            note: format!(
                                "inverse(forward(...)) != original for {} (information is lost)",
                                source.name
                            ),
                            counterexample: Some(format!(
                                "{}={} -> ... -> {}",
                                source.name, original, back
                            )),
                        };
                    }
                }
                Err(_) => error_samples += 1,
            }
        }
    }
    if static_lossy {
        return ClassificationOutcome {
            classification: Classification::Lossy,
            note: "forward/inverse expression contains an information-destroying operation (concat/substring/split/case-fold/truncation)".into(),
            counterexample: None,
        };
    }
    if error_samples > 0 {
        return ClassificationOutcome {
            classification: Classification::ConditionallyLossless,
            note: format!(
                "round-trips exactly whenever it succeeds ({tested} tuples tested, {error_samples} errored instead of losing data)"
            ),
            counterexample: None,
        };
    }
    ClassificationOutcome {
        classification: Classification::Lossless,
        note: format!("round-trip verified over {tested} sample tuples"),
        counterexample: None,
    }
}

// ---------------------------------------------------------------------------
// Row projection between revisions
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProjectionMode {
    Read,
    Write,
}

/// Active transform steps that take a row of `table_id` from representation
/// revision `from` to representation revision `to`, in application order.
fn steps_between(
    state: &CompatState,
    table_id: u64,
    from: RevisionId,
    to: RevisionId,
) -> Vec<(&FieldTransform, bool)> {
    // bool = apply forward (old->new); false = apply inverse (new->old)
    let mut steps: Vec<(&FieldTransform, bool)> = state
        .transforms
        .iter()
        .filter(|t| t.active && t.table_id == table_id)
        .filter_map(|t| {
            if from < to && t.from_revision >= from && t.to_revision <= to {
                Some((t, true))
            } else if from > to && t.to_revision <= from && t.from_revision >= to {
                Some((t, false))
            } else {
                None
            }
        })
        .collect();
    if from < to {
        steps.sort_by_key(|(t, _)| t.from_revision.0);
    } else {
        steps.sort_by_key(|(t, _)| std::cmp::Reverse(t.from_revision.0));
    }
    steps
}

/// True if projecting `table_id` rows from `from` to `to` rewrites
/// `field_id` (so a canonical-keyed index on it cannot serve a pinned
/// session predicate directly). Untransformed fields (e.g. the PK in a
/// price_cents -> Money migration) keep identical stored values in both
/// representations, so their indexes remain usable under projection.
pub fn index_field_projected(
    state: &CompatState,
    table_id: u64,
    field_id: FieldId,
    from: RevisionId,
    to: RevisionId,
) -> bool {
    steps_between(state, table_id, from, to)
        .iter()
        .any(|(t, _)| {
            t.sources
                .iter()
                .chain(t.targets.iter())
                .any(|f| f.field_id == field_id)
        })
}

pub fn projection_needed(
    state: &CompatState,
    table_id: u64,
    from: RevisionId,
    to: RevisionId,
) -> bool {
    from != to && !steps_between(state, table_id, from, to).is_empty()
}

fn apply_step(
    transform: &FieldTransform,
    forward: bool,
    row: &mut BTreeMap<FieldId, Value>,
    mode: ProjectionMode,
) -> Result<()> {
    let (inputs, outputs, exprs) = if forward {
        (&transform.sources, &transform.targets, &transform.forward)
    } else {
        (&transform.targets, &transform.sources, &transform.inverse)
    };
    if exprs.is_empty() {
        return Ok(());
    }
    // Same-slot type change: a value already in the output representation
    // (and not also valid as the input representation) is already
    // converted — this makes backfill + lazy projection idempotent and
    // covers the crash window between data commit and marker persist.
    if transform.sources.len() == 1
        && transform.targets.len() == 1
        && transform.sources[0].field_id == transform.targets[0].field_id
    {
        let fid = transform.sources[0].field_id;
        match row.get(&fid) {
            None | Some(Value::Null) => return Ok(()),
            Some(v) => {
                if value_matches_type(v, &outputs[0].ty) && !value_matches_type(v, &inputs[0].ty) {
                    return Ok(());
                }
            }
        }
    }
    // Retain-original reads: original slots present => old readers keep
    // seeing them; derivation only fills what was never retained.
    if mode == ProjectionMode::Read
        && transform.lossy_policy == LossyPolicy::RetainOriginal
        && outputs
            .iter()
            .all(|o| matches!(row.get(&o.field_id), Some(v) if *v != Value::Null))
    {
        return Ok(());
    }
    let any_input_present = inputs
        .iter()
        .any(|i| matches!(row.get(&i.field_id), Some(v) if *v != Value::Null));
    let any_output_present = outputs
        .iter()
        .any(|o| matches!(row.get(&o.field_id), Some(v) if *v != Value::Null));
    if !any_input_present && any_output_present && mode == ProjectionMode::Read {
        // Nothing to derive from; keep the retained output slot as-is.
        return Ok(());
    }
    let vars: HashMap<String, TVal> = inputs
        .iter()
        .map(|i| {
            let v = row.get(&i.field_id).cloned().unwrap_or(Value::Null);
            Ok((i.name.clone(), value_to_tval(&v)?))
        })
        .collect::<Result<HashMap<_, _>>>()?;
    let env: HashMap<String, TType> = inputs
        .iter()
        .map(|i| (i.name.clone(), sqltype_to_ttype(&i.ty)))
        .collect();
    for (out_fid, src) in exprs {
        let output = outputs
            .iter()
            .find(|o| o.field_id == *out_fid)
            .ok_or_else(|| VaziError::internal("transform output field not in targets"))?;
        let result = eval_expr(src, &vars, &env).map_err(|e| {
            VaziError::new(
                e.code,
                format!(
                    "transform {} on {}.{} failed: {}",
                    transform.id, transform.table_name, output.name, e.message
                ),
            )
        })?;
        row.insert(*out_fid, tval_to_value(result, &output.ty, &output.name)?);
    }
    Ok(())
}

/// Project one stored/session row between representation revisions.
/// Retained slots not visible in the destination revision are preserved in
/// the map (hidden by the effective catalog, never destroyed by reads).
pub fn project_row(
    state: &CompatState,
    table_id: u64,
    record: &Record,
    from: RevisionId,
    to: RevisionId,
    mode: ProjectionMode,
) -> Result<Record> {
    if from == to {
        return Ok(record.clone());
    }
    let mut row = record.fields.clone();
    for (transform, forward) in steps_between(state, table_id, from, to) {
        apply_step(transform, forward, &mut row, mode)?;
    }
    Ok(Record { fields: row })
}

/// Apply only one migration's transforms (backfill / inverse backfill).
pub fn project_row_for_migration(
    state: &CompatState,
    migration_id: &str,
    table_id: u64,
    record: &Record,
    forward: bool,
) -> Result<Record> {
    let mut row = record.fields.clone();
    for transform in state
        .transforms
        .iter()
        .filter(|t| t.migration_id == migration_id && t.table_id == table_id)
    {
        apply_step(transform, forward, &mut row, ProjectionMode::Write)?;
    }
    Ok(Record { fields: row })
}

fn side_of(transform: &FieldTransform, session_revision: RevisionId) -> &'static str {
    if session_revision <= transform.from_revision {
        "old"
    } else {
        "new"
    }
}

/// Enforce per-migration read compatibility for a table access. Rules
/// bind at migration level (so metadata-only migrations count too) and at
/// transform level.
pub fn check_read(
    state: &CompatState,
    table_id: u64,
    table_name: &str,
    session_revision: RevisionId,
) -> Result<()> {
    for m in &state.migrations {
        if !matches!(
            m.state,
            crate::migration::MigrationState::Staged
                | crate::migration::MigrationState::Serving
                | crate::migration::MigrationState::Draining
        ) {
            continue;
        }
        if !m
            .manifest
            .operations
            .iter()
            .any(|op| op.table.eq_ignore_ascii_case(table_name))
        {
            continue;
        }
        let (side, allowed) = if session_revision <= m.manifest.from_revision {
            ("old", m.manifest.compatibility.old_reads)
        } else {
            ("new", m.manifest.compatibility.new_reads)
        };
        if !allowed {
            return Err(VaziError::new(
                ErrorCode::CompatibilityViolation,
                format!(
                    "{side}-revision (rev {}) reads of {table_name} are disabled by migration {} compatibility rules",
                    session_revision.0, m.manifest.id
                ),
            ));
        }
    }
    for t in state
        .transforms
        .iter()
        .filter(|t| t.active && t.table_id == table_id)
    {
        let allowed = if side_of(t, session_revision) == "old" {
            t.compat.old_reads
        } else {
            t.compat.new_reads
        };
        if !allowed {
            return Err(VaziError::new(
                ErrorCode::CompatibilityViolation,
                format!(
                    "{}-revision (rev {}) reads of {} are disabled by migration {} compatibility rules",
                    side_of(t, session_revision),
                    session_revision.0,
                    t.table_name,
                    t.migration_id
                ),
            ));
        }
    }
    Ok(())
}

/// Enforce write compatibility + lossy policy for a write touching
/// `touched` field ids on a table from a pinned session.
pub fn check_write(
    state: &CompatState,
    table_id: u64,
    table_name: &str,
    session_revision: RevisionId,
    touched: &HashSet<FieldId>,
) -> Result<()> {
    // Migration-level rules: old_writes/new_writes=false makes that side
    // read-only for the whole table (transform-level checks below are
    // property-scoped).
    for m in &state.migrations {
        if !matches!(
            m.state,
            crate::migration::MigrationState::Staged
                | crate::migration::MigrationState::Serving
                | crate::migration::MigrationState::Draining
        ) {
            continue;
        }
        if !m
            .manifest
            .operations
            .iter()
            .any(|op| op.table.eq_ignore_ascii_case(table_name))
        {
            continue;
        }
        let (side, allowed) = if session_revision <= m.manifest.from_revision {
            ("old", m.manifest.compatibility.old_writes)
        } else {
            ("new", m.manifest.compatibility.new_writes)
        };
        if !allowed {
            return Err(VaziError::new(
                ErrorCode::CompatibilityViolation,
                format!(
                    "{side}-revision (rev {}) writes to {table_name} are disabled by migration {} compatibility rules ({side}_writes=false)",
                    session_revision.0, m.manifest.id
                ),
            ));
        }
    }
    for t in state
        .transforms
        .iter()
        .filter(|t| t.active && t.table_id == table_id)
    {
        let side = side_of(t, session_revision);
        if side == "old" {
            let touches_source = t.sources.iter().any(|s| touched.contains(&s.field_id));
            if touches_source && !t.compat.old_writes {
                return Err(VaziError::new(
                    ErrorCode::CompatibilityViolation,
                    format!(
                        "old-revision (rev {}) writes to {}.{} are disabled by migration {} compatibility rules (old_writes=false)",
                        session_revision.0,
                        t.table_name,
                        t.sources
                            .iter()
                            .map(|s| s.name.clone())
                            .collect::<Vec<_>>()
                            .join(","),
                        t.migration_id
                    ),
                ));
            }
            if touches_source && t.is_lossy() && t.lossy_policy == LossyPolicy::OldReadonly {
                return Err(VaziError::new(
                    ErrorCode::CompatibilityViolation,
                    format!(
                        "old-revision (rev {}) write to {}.{} rejected: transform {} is lossy with policy old-readonly; the old representation is read-only, write through a rev {} client instead",
                        session_revision.0,
                        t.table_name,
                        t.sources
                            .iter()
                            .map(|s| s.name.clone())
                            .collect::<Vec<_>>()
                            .join(","),
                        t.id,
                        t.to_revision.0
                    ),
                ));
            }
            if touches_source && t.is_lossy() && t.lossy_policy == LossyPolicy::Block {
                return Err(VaziError::new(
                    ErrorCode::LossyTransform,
                    format!(
                        "lossy transform {} has policy Block and must not serve writes",
                        t.id
                    ),
                ));
            }
        } else {
            let touches_target = t.targets.iter().any(|s| touched.contains(&s.field_id));
            if touches_target && !t.compat.new_writes {
                return Err(VaziError::new(
                    ErrorCode::CompatibilityViolation,
                    format!(
                        "new-revision (rev {}) writes to {}.{} are disabled by migration {} compatibility rules (new_writes=false)",
                        session_revision.0,
                        t.table_name,
                        t.targets
                            .iter()
                            .map(|s| s.name.clone())
                            .collect::<Vec<_>>()
                            .join(","),
                        t.migration_id
                    ),
                ));
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Persistence (text form inside the meta blob; percent-escaped fields)
// ---------------------------------------------------------------------------

pub(crate) fn escape(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b':' | b'/') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    if out.is_empty() {
        "-".to_string()
    } else {
        out
    }
}

pub(crate) fn unescape(s: &str) -> String {
    if s == "-" {
        return String::new();
    }
    let bytes = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(b) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(b);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

pub(crate) fn unhex(s: &str) -> Result<Vec<u8>> {
    if s == "-" {
        return Ok(Vec::new());
    }
    if !s.len().is_multiple_of(2) {
        return Err(VaziError::encoding("odd hex in compat store"));
    }
    (0..s.len() / 2)
        .map(|i| {
            u8::from_str_radix(&s[i * 2..i * 2 + 2], 16)
                .map_err(|_| VaziError::encoding("bad hex in compat store"))
        })
        .collect()
}

fn classification_parse(s: &str) -> Result<Classification> {
    Ok(match s {
        "identity" => Classification::Identity,
        "metadata-only" => Classification::MetadataOnly,
        "lossless" => Classification::Lossless,
        "conditionally-lossless" => Classification::ConditionallyLossless,
        "lossy" => Classification::Lossy,
        "non-deterministic" => Classification::NonDeterministic,
        "unsupported" => Classification::Unsupported,
        other => {
            return Err(VaziError::encoding(format!(
                "bad classification {other} in compat store"
            )))
        }
    })
}

fn lossy_policy_parts(policy: &LossyPolicy) -> (&'static str, String) {
    match policy {
        LossyPolicy::Block => ("block", String::new()),
        LossyPolicy::OldReadonly => ("old_readonly", String::new()),
        LossyPolicy::RetainOriginal => ("retain_original", String::new()),
        LossyPolicy::ExplicitHandling(note) => ("explicit_handling", note.clone()),
    }
}

fn lossy_policy_parse(kind: &str, note: &str) -> Result<LossyPolicy> {
    Ok(match kind {
        "block" => LossyPolicy::Block,
        "old_readonly" => LossyPolicy::OldReadonly,
        "retain_original" => LossyPolicy::RetainOriginal,
        "explicit_handling" => LossyPolicy::ExplicitHandling(note.to_string()),
        other => {
            return Err(VaziError::encoding(format!(
                "bad lossy policy {other} in compat store"
            )))
        }
    })
}

impl CompatState {
    pub fn serialize(&self) -> String {
        let mut out = String::from("VAZI-COMPAT 1\n");
        out.push_str(&format!(
            "config {} {}\n",
            u8::from(self.config.allow_retired_sessions),
            self.config.lease_ttl_millis
        ));
        out.push_str(&format!(
            "canonical {}\n",
            self.canonical_revision.map(|r| r.0).unwrap_or(0)
        ));
        for t in &self.transforms {
            let (policy, note) = lossy_policy_parts(&t.lossy_policy);
            out.push_str(&format!(
                "transform {} {} {} {} {} {} {} {} {} {} {} {} {}\n",
                escape(&t.id),
                escape(&t.migration_id),
                t.table_id,
                escape(&t.table_name),
                t.canonical_id.0,
                t.from_revision.0,
                t.to_revision.0,
                t.classification.as_str(),
                policy,
                escape(&note),
                t.compat.bits(),
                u8::from(t.active),
                escape(&t.note),
            ));
            for s in &t.sources {
                out.push_str(&format!(
                    "tsource {} {} {} {} {}\n",
                    escape(&t.id),
                    s.field_id.0,
                    s.canonical_id.0,
                    escape(&s.name),
                    s.ty.encode()
                ));
            }
            for s in &t.targets {
                out.push_str(&format!(
                    "ttarget {} {} {} {} {}\n",
                    escape(&t.id),
                    s.field_id.0,
                    s.canonical_id.0,
                    escape(&s.name),
                    s.ty.encode()
                ));
            }
            for (fid, expr) in &t.forward {
                out.push_str(&format!(
                    "tforward {} {} {}\n",
                    escape(&t.id),
                    fid.0,
                    escape(expr)
                ));
            }
            for (fid, expr) in &t.inverse {
                out.push_str(&format!(
                    "tinverse {} {} {}\n",
                    escape(&t.id),
                    fid.0,
                    escape(expr)
                ));
            }
        }
        for m in &self.migrations {
            out.push_str(&crate::migration::serialize_migration(m));
        }
        out
    }

    pub fn deserialize(text: &str) -> Result<Self> {
        let mut lines = text.lines();
        match lines.next() {
            Some("VAZI-COMPAT 1" | "EVORA-COMPAT 1") => {}
            other => return Err(VaziError::encoding(format!("bad compat header: {other:?}"))),
        }
        let mut state = CompatState::default();
        let num = |s: &str| -> Result<u64> {
            s.parse()
                .map_err(|_| VaziError::encoding(format!("bad number in compat store: {s}")))
        };
        let mut migration_lines: Vec<String> = Vec::new();
        for line in lines {
            let parts: Vec<&str> = line.split(' ').collect();
            match parts.first().copied() {
                Some("config") if parts.len() == 3 => {
                    state.config.allow_retired_sessions = parts[1] == "1";
                    state.config.lease_ttl_millis = num(parts[2])?;
                }
                Some("canonical") if parts.len() == 2 => {
                    let v = num(parts[1])?;
                    state.canonical_revision = (v != 0).then_some(RevisionId(v));
                }
                Some("transform") if parts.len() == 14 => {
                    state.transforms.push(FieldTransform {
                        id: unescape(parts[1]),
                        migration_id: unescape(parts[2]),
                        table_id: num(parts[3])?,
                        table_name: unescape(parts[4]),
                        canonical_id: CanonicalPropertyId(num(parts[5])?),
                        from_revision: RevisionId(num(parts[6])?),
                        to_revision: RevisionId(num(parts[7])?),
                        classification: classification_parse(parts[8])?,
                        lossy_policy: lossy_policy_parse(parts[9], &unescape(parts[10]))?,
                        compat: CompatRules::from_bits(parts[11])?,
                        active: parts[12] == "1",
                        note: unescape(parts[13]),
                        sources: Vec::new(),
                        targets: Vec::new(),
                        forward: Vec::new(),
                        inverse: Vec::new(),
                    });
                }
                Some(kind @ ("tsource" | "ttarget")) if parts.len() == 6 => {
                    let id = unescape(parts[1]);
                    let field = TransformField {
                        field_id: FieldId(num(parts[2])?),
                        canonical_id: CanonicalPropertyId(num(parts[3])?),
                        name: unescape(parts[4]),
                        ty: SqlType::decode(parts[5])?,
                    };
                    let t = state
                        .transforms
                        .iter_mut()
                        .find(|t| t.id == id)
                        .ok_or_else(|| {
                            VaziError::encoding("compat transform field for unknown transform")
                        })?;
                    if kind == "tsource" {
                        t.sources.push(field);
                    } else {
                        t.targets.push(field);
                    }
                }
                Some(kind @ ("tforward" | "tinverse")) if parts.len() == 4 => {
                    let id = unescape(parts[1]);
                    let entry = (FieldId(num(parts[2])?), unescape(parts[3]));
                    let t = state
                        .transforms
                        .iter_mut()
                        .find(|t| t.id == id)
                        .ok_or_else(|| {
                            VaziError::encoding("compat transform expr for unknown transform")
                        })?;
                    if kind == "tforward" {
                        t.forward.push(entry);
                    } else {
                        t.inverse.push(entry);
                    }
                }
                Some("migration") | Some("mhistory") | Some("mvalidation") => {
                    migration_lines.push(line.to_string());
                }
                _ => return Err(VaziError::encoding(format!("bad compat line: {line}"))),
            }
        }
        state.migrations = crate::migration::deserialize_migrations(&migration_lines)?;
        Ok(state)
    }
}
