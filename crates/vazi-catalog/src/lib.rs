//! Vazi DB catalog (Phase 3 foundation for Phase 4 schema evolution).
//!
//! Tables, columns and indexes with **stable FieldIDs**: a column's
//! FieldId is assigned once from a monotonic counter and never reused,
//! even after DROP COLUMN / DROP TABLE. Renaming a column changes only
//! its name here; stored records (keyed by FieldId) are untouched.
//!
//! The catalog serialises to a versioned text form which the SQL layer
//! persists as a record in VAZI storage (see `vazi-txn` catalog record),
//! so it survives checkpoint/crash exactly like user data. DDL itself is
//! non-transactional in this phase (immediate, serialised by the session
//! lock) — documented in docs/FEATURE_STATUS.md.

use vazi_core::{CanonicalPropertyId, ErrorCode, FieldId, Result, TableId, VaziError};
use vazi_types::{decode_value, encode_value, Value};

/// SQL-level column type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SqlType {
    Bool,
    Int16,
    Int32,
    Int64,
    UInt64,
    Float64,
    Decimal {
        precision: u8,
        scale: u8,
    },
    Text,
    Binary,
    Uuid,
    Json,
    Date,
    Time,
    Timestamp,
    Money {
        currency: String,
    },
    Percentage,
    Email,
    Phone,
    Geo,
    Float32,
    Varchar(u32),
    Array(Box<SqlType>),
    Enum(Vec<String>),
    Interval,
    Timestamptz,
    Length(String),
    Weight(String),
    Temperature(String),
    Duration(String),
    /// OBJECT: a JSON object only (arrays/scalars rejected on write).
    /// Stored with the existing JSON value tag; the catalog type name
    /// OBJECT is unknown to older binaries, which fail loudly on load
    /// rather than misreading the column as plain JSON.
    Object,
    /// LOCALDATE: date-only value with no time zone (java.time.LocalDate
    /// semantics). Stored with the existing DATE value tag; catalog name
    /// LOCALDATE is unknown to older binaries (loud failure, no misread).
    LocalDate,
    /// VECTOR[(n)]: dense embedding vector. Stored with the existing
    /// ARRAY value tag (Float32 elements); the catalog type name
    /// VECTOR is unknown to older binaries, which fail loudly on load
    /// rather than misreading the column as a plain array. `Some(n)`
    /// enforces the dimension on every write/cast.
    Vector(Option<u32>),
}

impl SqlType {
    pub fn display(&self) -> String {
        match self {
            SqlType::Bool => "BOOLEAN".into(),
            SqlType::Int16 => "SMALLINT".into(),
            SqlType::Int32 => "INT".into(),
            SqlType::Int64 => "BIGINT".into(),
            SqlType::UInt64 => "UBIGINT".into(),
            SqlType::Float64 => "DOUBLE".into(),
            SqlType::Decimal { precision, scale } => format!("DECIMAL({precision},{scale})"),
            SqlType::Text => "TEXT".into(),
            SqlType::Binary => "BINARY".into(),
            SqlType::Uuid => "UUID".into(),
            SqlType::Json => "JSON".into(),
            SqlType::Date => "DATE".into(),
            SqlType::Time => "TIME".into(),
            SqlType::Timestamp => "TIMESTAMP".into(),
            SqlType::Money { currency } => format!("MONEY({currency})"),
            SqlType::Percentage => "PERCENTAGE".into(),
            SqlType::Email => "EMAIL".into(),
            SqlType::Phone => "PHONE".into(),
            SqlType::Geo => "GEO".into(),
            SqlType::Float32 => "REAL".into(),
            SqlType::Varchar(n) => format!("VARCHAR({n})"),
            SqlType::Array(inner) => format!("{}[]", inner.display()),
            SqlType::Enum(labels) => format!(
                "ENUM({})",
                labels
                    .iter()
                    .map(|l| format!("'{l}'"))
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            SqlType::Interval => "INTERVAL".into(),
            SqlType::Timestamptz => "TIMESTAMPTZ".into(),
            SqlType::Length(u) => format!("LENGTH({u})"),
            SqlType::Weight(u) => format!("WEIGHT({u})"),
            SqlType::Temperature(u) => format!("TEMPERATURE({u})"),
            SqlType::Duration(u) => format!("DURATION({u})"),
            SqlType::Object => "OBJECT".into(),
            SqlType::LocalDate => "LOCALDATE".into(),
            SqlType::Vector(Some(n)) => format!("VECTOR({n})"),
            SqlType::Vector(None) => "VECTOR".into(),
        }
    }
    pub fn encode(&self) -> String {
        match self {
            SqlType::Decimal { precision, scale } => format!("DECIMAL:{precision}:{scale}"),
            SqlType::Money { currency } => format!("MONEY:{}", escape(currency)),
            SqlType::Varchar(n) => format!("VARCHAR:{n}"),
            SqlType::Array(inner) => format!("ARRAY<{}>", inner.encode()),
            SqlType::Enum(labels) => format!(
                "ENUM:{}",
                labels
                    .iter()
                    .map(|l| escape(l))
                    .collect::<Vec<_>>()
                    .join("|")
            ),
            SqlType::Length(u) => format!("LENGTH:{}", escape(u)),
            SqlType::Weight(u) => format!("WEIGHT:{}", escape(u)),
            SqlType::Temperature(u) => format!("TEMPERATURE:{}", escape(u)),
            SqlType::Duration(u) => format!("DURATION:{}", escape(u)),
            SqlType::Vector(Some(n)) => format!("VECTOR:{n}"),
            SqlType::Vector(None) => "VECTOR".into(),
            other => other.display(),
        }
    }
    pub fn decode(s: &str) -> Result<Self> {
        Ok(match s {
            "BOOLEAN" => SqlType::Bool,
            "SMALLINT" => SqlType::Int16,
            "INT" => SqlType::Int32,
            "BIGINT" => SqlType::Int64,
            "UBIGINT" => SqlType::UInt64,
            "DOUBLE" => SqlType::Float64,
            "TEXT" => SqlType::Text,
            "BINARY" => SqlType::Binary,
            "UUID" => SqlType::Uuid,
            "JSON" => SqlType::Json,
            "DATE" => SqlType::Date,
            "TIME" => SqlType::Time,
            "TIMESTAMP" => SqlType::Timestamp,
            "PERCENTAGE" => SqlType::Percentage,
            "EMAIL" => SqlType::Email,
            "PHONE" => SqlType::Phone,
            "GEO" => SqlType::Geo,
            "REAL" => SqlType::Float32,
            "INTERVAL" => SqlType::Interval,
            "TIMESTAMPTZ" => SqlType::Timestamptz,
            "OBJECT" => SqlType::Object,
            "LOCALDATE" | "LOCAL_DATE" => SqlType::LocalDate,
            "VECTOR" => SqlType::Vector(None),
            other => {
                if let Some(rest) = other.strip_prefix("DECIMAL:") {
                    let (p, sc) = rest
                        .split_once(':')
                        .ok_or_else(|| VaziError::encoding("bad decimal type in catalog"))?;
                    SqlType::Decimal {
                        precision: p
                            .parse()
                            .map_err(|_| VaziError::encoding("bad precision"))?,
                        scale: sc.parse().map_err(|_| VaziError::encoding("bad scale"))?,
                    }
                } else if let Some(cur) = other.strip_prefix("MONEY:") {
                    SqlType::Money {
                        currency: unescape(cur),
                    }
                } else if let Some(n) = other.strip_prefix("VARCHAR:") {
                    SqlType::Varchar(
                        n.parse()
                            .map_err(|_| VaziError::encoding("bad varchar length"))?,
                    )
                } else if let Some(inner) = other
                    .strip_prefix("ARRAY<")
                    .and_then(|r| r.strip_suffix('>'))
                {
                    SqlType::Array(Box::new(SqlType::decode(inner)?))
                } else if let Some(labels) = other.strip_prefix("ENUM:") {
                    SqlType::Enum(labels.split('|').map(unescape).collect())
                } else if let Some(u) = other.strip_prefix("LENGTH:") {
                    SqlType::Length(unescape(u))
                } else if let Some(u) = other.strip_prefix("WEIGHT:") {
                    SqlType::Weight(unescape(u))
                } else if let Some(u) = other.strip_prefix("TEMPERATURE:") {
                    SqlType::Temperature(unescape(u))
                } else if let Some(u) = other.strip_prefix("DURATION:") {
                    SqlType::Duration(unescape(u))
                } else if let Some(n) = other.strip_prefix("VECTOR:") {
                    SqlType::Vector(Some(
                        n.parse()
                            .map_err(|_| VaziError::encoding("bad vector dimension"))?,
                    ))
                } else {
                    return Err(VaziError::encoding(format!("unknown catalog type {other}")));
                }
            }
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ColumnDef {
    pub field_id: FieldId,
    /// Canonical property this column represents (Phase 4). Stable across
    /// renames and type changes; never reused for a different property.
    pub canonical_id: CanonicalPropertyId,
    pub name: String,
    pub ty: SqlType,
    pub nullable: bool,
    pub primary_key: bool,
    pub unique: bool,
    pub default: Option<Value>,
    /// Dynamic default: "now" or "uuid".
    pub default_expr: Option<String>,
    pub dropped: bool,
    /// Phase F generated column expression SQL (computed on write).
    pub generated_expr: Option<String>,
    /// Phase F identity column backed by an owned sequence.
    pub identity: bool,
    pub identity_always: bool,
}

/// Column specification before FieldId assignment (from DDL).
#[derive(Debug, Clone)]
pub struct NewColumn {
    pub name: String,
    pub ty: SqlType,
    pub nullable: bool,
    pub primary_key: bool,
    pub unique: bool,
    pub default: Option<Value>,
    pub default_expr: Option<String>,
    pub generated_expr: Option<String>,
    pub identity: bool,
    pub identity_always: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FkAction {
    Restrict,
    Cascade,
    SetNull,
    SetDefault,
}
impl FkAction {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Restrict => "RESTRICT",
            Self::Cascade => "CASCADE",
            Self::SetNull => "SET_NULL",
            Self::SetDefault => "SET_DEFAULT",
        }
    }
    pub fn parse(s: &str) -> Result<Self> {
        Ok(match s {
            "RESTRICT" | "NO_ACTION" => Self::Restrict,
            "CASCADE" => Self::Cascade,
            "SET_NULL" => Self::SetNull,
            "SET_DEFAULT" => Self::SetDefault,
            other => return Err(VaziError::encoding(format!("bad FK action {other}"))),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForeignKeyDef {
    pub name: String,
    pub columns: Vec<FieldId>,
    pub ref_table_id: u64,
    pub ref_columns: Vec<FieldId>,
    pub on_delete: FkAction,
    pub on_update: FkAction,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckDef {
    pub name: String,
    pub expr_sql: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewDef {
    pub name: String,
    pub sql: String,
    pub columns: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TableDef {
    pub id: u64,
    pub name: String,
    pub columns: Vec<ColumnDef>,
    pub foreign_keys: Vec<ForeignKeyDef>,
    pub checks: Vec<CheckDef>,
}

impl TableDef {
    pub fn table_id(&self) -> TableId {
        TableId(self.id)
    }
    pub fn active_columns(&self) -> Vec<&ColumnDef> {
        self.columns.iter().filter(|c| !c.dropped).collect()
    }
    pub fn column(&self, name: &str) -> Option<&ColumnDef> {
        self.columns
            .iter()
            .find(|c| !c.dropped && c.name.eq_ignore_ascii_case(name))
    }
    pub fn column_by_field(&self, field: FieldId) -> Option<&ColumnDef> {
        self.columns.iter().find(|c| c.field_id == field)
    }
    pub fn pk_column(&self) -> Option<&ColumnDef> {
        self.columns.iter().find(|c| c.primary_key && !c.dropped)
    }
    /// All primary-key columns in declaration order (composite PKs).
    pub fn pk_columns(&self) -> Vec<&ColumnDef> {
        self.columns
            .iter()
            .filter(|c| c.primary_key && !c.dropped)
            .collect()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexDef {
    pub id: u64,
    pub name: String,
    pub table_id: u64,
    /// First indexed field (kept for single-column callers).
    pub field_id: FieldId,
    /// All indexed fields in key order (composite indexes).
    pub field_ids: Vec<FieldId>,
    pub unique: bool,
    /// Phase F partial-index predicate SQL.
    pub predicate_sql: Option<String>,
    /// Phase F expression-index expression SQL (single expression;
    /// field_ids contains referenced columns for dependency tracking).
    pub expression_sql: Option<String>,
    /// Phase F included (covering) columns for index-only scans.
    pub include_field_ids: Vec<FieldId>,
}

/// Phase C row trigger definition. `when_sql` / `body_sql` are SQL text
/// re-parsed by vazi-sql at fire time (NEW.col / OLD.col substituted
/// with the row image); the catalog stays parser-free.
#[derive(Debug, Clone, PartialEq)]
pub struct TriggerDef {
    pub name: String,
    pub table_id: u64,
    /// "before" | "after"
    pub timing: String,
    /// "insert" | "update" | "delete"
    pub event: String,
    pub when_sql: Option<String>,
    pub body_sql: String,
    /// Statement-level trigger (FOR EACH STATEMENT): fires once per
    /// statement, even when it affects zero rows. Default false keeps
    /// old catalog records (no triggerx line) row-level.
    pub for_each_statement: bool,
    /// UPDATE OF column list (empty = any column / non-UPDATE event).
    pub update_columns: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SequenceDef {
    pub name: String,
    pub current: i64,
    pub start: i64,
    pub increment: i64,
    pub min_value: i64,
    pub max_value: i64,
    pub cycle: bool,
    pub cache: i64,
    pub owned_by: Option<(u64, FieldId)>,
    pub called: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TableStats {
    pub table_id: u64,
    pub row_count: u64,
    pub analyzed_at_micros: i64,
    /// (field_id, distinct_count, null_count)
    pub columns: Vec<(FieldId, u64, u64)>,
}

/// Declarative partition: child table holding a slice of the parent.
/// kind = "range" (from <= v < to) or "list" (v in values); a default
/// partition catches everything else.
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionDef {
    pub parent_table_id: u64,
    pub child_table_id: u64,
    pub kind: String,
    pub column: String,
    pub from: Option<Value>,
    pub to: Option<Value>,
    pub values: Vec<Value>,
    pub default: bool,
}

/// Row-level-security policy (CREATE POLICY). `command` is one of
/// all/select/insert/update/delete. `roles` empty or containing
/// "public" applies to every identity user. `using_sql` filters rows
/// visible to SELECT/UPDATE/DELETE; `check_sql` validates rows written
/// by INSERT/UPDATE (defaults to the USING expression, Postgres-style).
/// Expressions are SQL text re-parsed by vazi-sql, like triggers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyDef {
    pub name: String,
    pub table_id: u64,
    pub command: String,
    pub roles: Vec<String>,
    pub using_sql: Option<String>,
    pub check_sql: Option<String>,
}

impl PolicyDef {
    pub fn applies_to(&self, command: &str, user: &str) -> bool {
        (self.command == "all" || self.command == command)
            && (self.roles.is_empty()
                || self
                    .roles
                    .iter()
                    .any(|r| r.eq_ignore_ascii_case("public") || r.eq_ignore_ascii_case(user)))
    }
}

/// SQL-bodied scalar function (CREATE FUNCTION .. LANGUAGE sql).
/// `body_sql` is a single expression (or `SELECT <expr>`) over the
/// named arguments / $1..$n. `volatility` is immutable|stable|volatile
/// and is enforced at creation time by vazi-sql.
#[derive(Debug, Clone, PartialEq)]
pub struct FunctionDef {
    pub name: String,
    pub args: Vec<(String, SqlType)>,
    pub return_type: SqlType,
    pub body_sql: String,
    pub volatility: String,
}

/// SQL-bodied procedure (CREATE PROCEDURE .. LANGUAGE sql / BEGIN..END).
/// `body` holds statement SQL texts executed in order by CALL with the
/// call arguments bound as $1..$n (named arguments also substitute).
#[derive(Debug, Clone, PartialEq)]
pub struct ProcedureDef {
    pub name: String,
    pub args: Vec<(String, SqlType)>,
    pub body: Vec<String>,
}

/// Vector index metadata (CREATE INDEX .. USING vector|hnsw|ivfflat).
/// The underlying engine index (same `index_id`) persists B+Tree
/// entries keyed by the vector value and is maintained on DML like any
/// index; `centroids` are deterministic k-means centroids computed at
/// build time and persisted here. Search is exact (see docs); the
/// centroids record the build-time distribution for a future ANN
/// pruner and are never used to skip rows silently.
#[derive(Debug, Clone, PartialEq)]
pub struct VectorIndexDef {
    pub index_id: u64,
    pub table_id: u64,
    pub field_id: FieldId,
    /// cosine | l2 | inner_product
    pub metric: String,
    /// Requested access method: vector | hnsw | ivfflat.
    pub method: String,
    pub dimension: Option<u32>,
    pub lists: u32,
    pub centroids: Vec<Vec<f32>>,
    pub built_row_count: u64,
}

/// Split `schema.name` into (Some(schema), name); unqualified names
/// return (None, name). Only the first dot separates, so a legacy
/// table literally named `a.b.c` keeps `b.c` as its bare name.
pub fn split_qualified(name: &str) -> (Option<&str>, &str) {
    match name.split_once('.') {
        Some((schema, bare)) if !schema.is_empty() && !bare.is_empty() => (Some(schema), bare),
        _ => (None, name),
    }
}

/// Stored form of a possibly-qualified object name: `public.x` is
/// stored as plain `x` (the historical unqualified form), other
/// schemas keep the `schema.x` prefix.
pub fn normalize_qualified(name: &str) -> String {
    match split_qualified(name) {
        (Some(schema), bare) if schema.eq_ignore_ascii_case("public") => bare.to_string(),
        _ => name.to_string(),
    }
}

#[derive(Debug, Clone)]
pub struct Catalog {
    pub tables: Vec<TableDef>,
    pub indexes: Vec<IndexDef>,
    pub views: Vec<ViewDef>,
    pub triggers: Vec<TriggerDef>,
    pub sequences: Vec<SequenceDef>,
    pub table_stats: Vec<TableStats>,
    pub partitions: Vec<PartitionDef>,
    /// Named SQL schemas beyond the implicit `public` (CREATE SCHEMA).
    /// Objects in a schema store their name as `schema.name`.
    pub schemas: Vec<String>,
    pub policies: Vec<PolicyDef>,
    /// Table ids with row-level security enabled.
    pub rls_tables: Vec<u64>,
    pub functions: Vec<FunctionDef>,
    pub procedures: Vec<ProcedureDef>,
    pub vector_indexes: Vec<VectorIndexDef>,
    /// Phase F strict default-deny permission mode.
    pub strict_permissions: bool,
    pub next_table_id: u64,
    pub next_field_id: u64,
    pub next_index_id: u64,
    pub next_canonical_id: u64,
}

impl Default for Catalog {
    fn default() -> Self {
        Self {
            tables: Vec::new(),
            indexes: Vec::new(),
            views: Vec::new(),
            triggers: Vec::new(),
            sequences: Vec::new(),
            table_stats: Vec::new(),
            partitions: Vec::new(),
            schemas: Vec::new(),
            policies: Vec::new(),
            rls_tables: Vec::new(),
            functions: Vec::new(),
            procedures: Vec::new(),
            vector_indexes: Vec::new(),
            strict_permissions: false,
            next_table_id: 1,
            // User FieldIds start at 1000 (system fields live at 900000+).
            next_field_id: 1000,
            next_index_id: 1,
            next_canonical_id: 1,
        }
    }
}

impl Catalog {
    pub fn partitions_of(&self, parent_table_id: u64) -> Vec<&PartitionDef> {
        self.partitions
            .iter()
            .filter(|p| p.parent_table_id == parent_table_id)
            .collect()
    }
    pub fn is_partitioned(&self, table_id: u64) -> bool {
        self.partitions
            .iter()
            .any(|p| p.parent_table_id == table_id)
    }
    /// Resolve a stored object name from a possibly-qualified or
    /// unqualified reference. Exact match wins; `public.x` resolves to
    /// stored `x`; an unqualified `x` resolves to stored `x`, else to
    /// the first `schema.x` in a registered schema (creation order).
    /// Session search_path preference for ambiguous names is applied
    /// by vazi-sql rewriting the statement before execution.
    fn resolve_stored<'a>(
        &self,
        names: impl Iterator<Item = &'a str>,
        name: &str,
    ) -> Option<&'a str> {
        let names: Vec<&str> = names.collect();
        if let Some(found) = names.iter().find(|n| n.eq_ignore_ascii_case(name)) {
            return Some(found);
        }
        let normalized = normalize_qualified(name);
        if normalized != name {
            if let Some(found) = names.iter().find(|n| n.eq_ignore_ascii_case(&normalized)) {
                return Some(found);
            }
        }
        if split_qualified(name).0.is_none() {
            for candidate in &names {
                if let (Some(schema), bare) = split_qualified(candidate) {
                    if bare.eq_ignore_ascii_case(name)
                        && self.schemas.iter().any(|s| s.eq_ignore_ascii_case(schema))
                    {
                        return Some(candidate);
                    }
                }
            }
        }
        None
    }

    pub fn schema_exists(&self, name: &str) -> bool {
        name.eq_ignore_ascii_case("public")
            || self.schemas.iter().any(|s| s.eq_ignore_ascii_case(name))
    }

    pub fn create_schema(&mut self, name: &str) -> Result<()> {
        if name.eq_ignore_ascii_case("public") || self.schema_exists(name) {
            return Err(VaziError::new(
                ErrorCode::ConstraintViolation,
                format!("schema {name} already exists"),
            ));
        }
        if split_qualified(name).0.is_some() {
            return Err(VaziError::invalid(format!(
                "invalid schema name {name:?} (no dots)"
            )));
        }
        self.schemas.push(name.to_string());
        Ok(())
    }

    /// Drop a schema. Without CASCADE it must contain no tables/views/
    /// functions/procedures; with CASCADE those objects are dropped
    /// (table rows are removed by the caller via the returned ids).
    pub fn drop_schema(&mut self, name: &str, cascade: bool) -> Result<Vec<u64>> {
        if name.eq_ignore_ascii_case("public") {
            return Err(VaziError::invalid("cannot drop schema public"));
        }
        let pos = self
            .schemas
            .iter()
            .position(|s| s.eq_ignore_ascii_case(name))
            .ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedTable,
                    format!("schema {name} does not exist"),
                )
            })?;
        let in_schema = |object: &str| {
            split_qualified(object)
                .0
                .map(|s| s.eq_ignore_ascii_case(name))
                .unwrap_or(false)
        };
        let table_ids: Vec<u64> = self
            .tables
            .iter()
            .filter(|t| in_schema(&t.name))
            .map(|t| t.id)
            .collect();
        let has_objects = !table_ids.is_empty()
            || self.views.iter().any(|v| in_schema(&v.name))
            || self.functions.iter().any(|f| in_schema(&f.name))
            || self.procedures.iter().any(|p| in_schema(&p.name))
            || self.sequences.iter().any(|s| in_schema(&s.name));
        if has_objects && !cascade {
            return Err(VaziError::new(
                ErrorCode::ConstraintViolation,
                format!("cannot drop schema {name} because it is not empty (use CASCADE)"),
            ));
        }
        if cascade {
            let names: Vec<String> = self
                .tables
                .iter()
                .filter(|t| in_schema(&t.name))
                .map(|t| t.name.clone())
                .collect();
            // Dependent views go first (in-schema or referencing a
            // table being dropped), or drop_table's dependency check
            // would leave the table behind in a dropped schema.
            self.views.retain(|v| {
                !in_schema(&v.name) && !names.iter().any(|t| view_references_table(&v.sql, t))
            });
            for table_name in names {
                let _ = self.drop_table(&table_name);
            }
            self.functions.retain(|f| !in_schema(&f.name));
            self.procedures.retain(|p| !in_schema(&p.name));
            self.sequences.retain(|s| !in_schema(&s.name));
        }
        self.schemas.remove(pos);
        Ok(table_ids)
    }

    /// Validate that a qualified object name's schema exists.
    pub fn check_object_schema(&self, name: &str) -> Result<()> {
        if let (Some(schema), _) = split_qualified(name) {
            if !self.schema_exists(schema) {
                return Err(VaziError::new(
                    ErrorCode::UndefinedTable,
                    format!("schema {schema} does not exist (CREATE SCHEMA {schema} first)"),
                ));
            }
        }
        Ok(())
    }

    pub fn table(&self, name: &str) -> Option<&TableDef> {
        let stored = self.resolve_stored(self.tables.iter().map(|t| t.name.as_str()), name)?;
        self.tables
            .iter()
            .find(|t| t.name.eq_ignore_ascii_case(stored))
    }
    pub fn table_mut(&mut self, name: &str) -> Option<&mut TableDef> {
        let stored = self
            .resolve_stored(self.tables.iter().map(|t| t.name.as_str()), name)?
            .to_string();
        self.tables
            .iter_mut()
            .find(|t| t.name.eq_ignore_ascii_case(&stored))
    }
    pub fn table_by_id(&self, id: u64) -> Option<&TableDef> {
        self.tables.iter().find(|t| t.id == id)
    }
    pub fn index(&self, name: &str) -> Option<&IndexDef> {
        let stored = self.resolve_stored(self.indexes.iter().map(|i| i.name.as_str()), name)?;
        self.indexes
            .iter()
            .find(|i| i.name.eq_ignore_ascii_case(stored))
    }

    pub fn vector_index(&self, index_id: u64) -> Option<&VectorIndexDef> {
        self.vector_indexes.iter().find(|v| v.index_id == index_id)
    }
    pub fn vector_index_for(&self, table_id: u64, field_id: FieldId) -> Option<&VectorIndexDef> {
        self.vector_indexes
            .iter()
            .find(|v| v.table_id == table_id && v.field_id == field_id)
    }

    pub fn rls_enabled(&self, table_id: u64) -> bool {
        if self.rls_tables.contains(&table_id) {
            return true;
        }
        // Policies defined on a partitioned parent cover its children.
        self.partitions
            .iter()
            .any(|p| p.child_table_id == table_id && self.rls_tables.contains(&p.parent_table_id))
    }
    /// Table id whose policies govern `table_id` (itself, or its
    /// partitioned parent).
    pub fn rls_owner(&self, table_id: u64) -> Option<u64> {
        if self.rls_tables.contains(&table_id) {
            return Some(table_id);
        }
        self.partitions
            .iter()
            .find(|p| p.child_table_id == table_id && self.rls_tables.contains(&p.parent_table_id))
            .map(|p| p.parent_table_id)
    }
    pub fn set_rls(&mut self, table_id: u64, enabled: bool) {
        if enabled {
            if !self.rls_tables.contains(&table_id) {
                self.rls_tables.push(table_id);
            }
        } else {
            self.rls_tables.retain(|id| *id != table_id);
        }
    }
    pub fn policies_for(&self, table_id: u64) -> Vec<&PolicyDef> {
        self.policies
            .iter()
            .filter(|p| p.table_id == table_id)
            .collect()
    }
    pub fn create_policy(&mut self, def: PolicyDef) -> Result<()> {
        if self
            .policies
            .iter()
            .any(|p| p.table_id == def.table_id && p.name.eq_ignore_ascii_case(&def.name))
        {
            return Err(VaziError::new(
                ErrorCode::ConstraintViolation,
                format!("policy {} already exists on this table", def.name),
            ));
        }
        if self.table_by_id(def.table_id).is_none() {
            return Err(VaziError::new(
                ErrorCode::UndefinedTable,
                "policy target table does not exist",
            ));
        }
        self.policies.push(def);
        Ok(())
    }
    pub fn drop_policy(&mut self, name: &str, table_id: u64) -> Result<PolicyDef> {
        let pos = self
            .policies
            .iter()
            .position(|p| p.table_id == table_id && p.name.eq_ignore_ascii_case(name))
            .ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedTable,
                    format!("policy {name} does not exist on this table"),
                )
            })?;
        Ok(self.policies.remove(pos))
    }

    pub fn function(&self, name: &str, arity: usize) -> Option<&FunctionDef> {
        let stored = self.resolve_stored(
            self.functions
                .iter()
                .filter(|f| f.args.len() == arity)
                .map(|f| f.name.as_str()),
            name,
        )?;
        self.functions
            .iter()
            .find(|f| f.args.len() == arity && f.name.eq_ignore_ascii_case(stored))
    }
    pub fn create_function(&mut self, def: FunctionDef, replace: bool) -> Result<()> {
        self.check_object_schema(&def.name)?;
        let stored = normalize_qualified(&def.name);
        if let Some(existing) = self
            .functions
            .iter_mut()
            .find(|f| f.name.eq_ignore_ascii_case(&stored) && f.args.len() == def.args.len())
        {
            if !replace {
                return Err(VaziError::new(
                    ErrorCode::ConstraintViolation,
                    format!(
                        "function {}({}) already exists (use CREATE OR REPLACE)",
                        def.name,
                        def.args.len()
                    ),
                ));
            }
            *existing = FunctionDef {
                name: stored,
                ..def
            };
            return Ok(());
        }
        self.functions.push(FunctionDef {
            name: stored,
            ..def
        });
        Ok(())
    }
    pub fn drop_function(&mut self, name: &str, arity: Option<usize>) -> Result<usize> {
        let stored = self
            .resolve_stored(self.functions.iter().map(|f| f.name.as_str()), name)
            .map(|s| s.to_string());
        let Some(stored) = stored else {
            return Err(VaziError::new(
                ErrorCode::UndefinedTable,
                format!("function {name} does not exist"),
            ));
        };
        let before = self.functions.len();
        self.functions.retain(|f| {
            !(f.name.eq_ignore_ascii_case(&stored)
                && arity.map(|a| f.args.len() == a).unwrap_or(true))
        });
        let dropped = before - self.functions.len();
        if dropped == 0 {
            return Err(VaziError::new(
                ErrorCode::UndefinedTable,
                format!("function {name} with that argument count does not exist"),
            ));
        }
        Ok(dropped)
    }

    pub fn procedure(&self, name: &str) -> Option<&ProcedureDef> {
        let stored = self.resolve_stored(self.procedures.iter().map(|p| p.name.as_str()), name)?;
        self.procedures
            .iter()
            .find(|p| p.name.eq_ignore_ascii_case(stored))
    }
    pub fn create_procedure(&mut self, def: ProcedureDef, replace: bool) -> Result<()> {
        self.check_object_schema(&def.name)?;
        let stored = normalize_qualified(&def.name);
        if let Some(existing) = self
            .procedures
            .iter_mut()
            .find(|p| p.name.eq_ignore_ascii_case(&stored))
        {
            if !replace {
                return Err(VaziError::new(
                    ErrorCode::ConstraintViolation,
                    format!(
                        "procedure {} already exists (use CREATE OR REPLACE)",
                        def.name
                    ),
                ));
            }
            *existing = ProcedureDef {
                name: stored,
                ..def
            };
            return Ok(());
        }
        self.procedures.push(ProcedureDef {
            name: stored,
            ..def
        });
        Ok(())
    }
    pub fn drop_procedure(&mut self, name: &str) -> Result<ProcedureDef> {
        let stored = self
            .resolve_stored(self.procedures.iter().map(|p| p.name.as_str()), name)
            .map(|s| s.to_string())
            .ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedTable,
                    format!("procedure {name} does not exist"),
                )
            })?;
        let pos = self
            .procedures
            .iter()
            .position(|p| p.name.eq_ignore_ascii_case(&stored))
            .unwrap();
        Ok(self.procedures.remove(pos))
    }
    pub fn indexes_for_table(&self, table_id: u64) -> Vec<&IndexDef> {
        self.indexes
            .iter()
            .filter(|i| i.table_id == table_id)
            .collect()
    }

    pub fn trigger(&self, name: &str) -> Option<&TriggerDef> {
        self.triggers
            .iter()
            .find(|t| t.name.eq_ignore_ascii_case(name))
    }

    pub fn triggers_for(&self, table_id: u64, timing: &str, event: &str) -> Vec<TriggerDef> {
        self.triggers
            .iter()
            .filter(|t| t.table_id == table_id && t.timing == timing && t.event == event)
            .cloned()
            .collect()
    }

    pub fn create_trigger(&mut self, def: TriggerDef) -> Result<()> {
        if self.trigger(&def.name).is_some() {
            return Err(VaziError::new(
                ErrorCode::ConstraintViolation,
                format!("trigger {} already exists", def.name),
            ));
        }
        if self.table_by_id(def.table_id).is_none() {
            return Err(VaziError::new(
                ErrorCode::UndefinedTable,
                "trigger target table does not exist",
            ));
        }
        self.triggers.push(def);
        Ok(())
    }

    pub fn drop_trigger(&mut self, name: &str) -> Result<TriggerDef> {
        let pos = self
            .triggers
            .iter()
            .position(|t| t.name.eq_ignore_ascii_case(name))
            .ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedTable,
                    format!("trigger {name} does not exist"),
                )
            })?;
        Ok(self.triggers.remove(pos))
    }

    fn alloc_field(&mut self) -> FieldId {
        let id = FieldId(self.next_field_id);
        self.next_field_id += 1;
        id
    }

    fn alloc_canonical(&mut self) -> CanonicalPropertyId {
        let id = CanonicalPropertyId(self.next_canonical_id);
        self.next_canonical_id += 1;
        id
    }

    fn add_auto_index(&mut self, table_id: u64, table_name: &str, col: &ColumnDef) {
        if col.primary_key || col.unique {
            let prefix = if col.primary_key { "pk" } else { "uq" };
            let name = format!("{prefix}_{table_name}_{}", col.name);
            if self.index(&name).is_none() {
                let id = self.next_index_id;
                self.next_index_id += 1;
                self.indexes.push(IndexDef {
                    id,
                    name,
                    table_id,
                    field_id: col.field_id,
                    field_ids: vec![col.field_id],
                    unique: true,
                    predicate_sql: None,
                    expression_sql: None,
                    include_field_ids: Vec::new(),
                });
            }
        }
    }

    pub fn create_table(&mut self, name: &str, columns: Vec<NewColumn>) -> Result<TableDef> {
        self.check_object_schema(name)?;
        let name = &normalize_qualified(name);
        // Exact-name duplicate check: creating public.users must not be
        // blocked by an existing app.users (and vice versa).
        if self
            .tables
            .iter()
            .any(|t| t.name.eq_ignore_ascii_case(name))
        {
            return Err(VaziError::new(
                ErrorCode::ConstraintViolation,
                format!("table {name} already exists"),
            ));
        }
        if columns.is_empty() {
            return Err(VaziError::invalid("table must have at least one column"));
        }
        let mut seen = Vec::new();
        for c in &columns {
            if seen
                .iter()
                .any(|n: &String| n.eq_ignore_ascii_case(&c.name))
            {
                return Err(VaziError::invalid(format!(
                    "duplicate column name {}",
                    c.name
                )));
            }
            seen.push(c.name.clone());
        }
        let table_id = self.next_table_id;
        self.next_table_id += 1;
        let mut cols = Vec::new();
        for c in columns {
            let field_id = self.alloc_field();
            let canonical_id = self.alloc_canonical();
            cols.push(ColumnDef {
                field_id,
                canonical_id,
                name: c.name,
                ty: c.ty,
                nullable: c.nullable && !c.primary_key,
                primary_key: c.primary_key,
                unique: c.unique,
                default: c.default,
                default_expr: c.default_expr,
                dropped: false,
                generated_expr: c.generated_expr,
                identity: c.identity,
                identity_always: c.identity_always,
            });
        }
        let table = TableDef {
            id: table_id,
            name: name.to_string(),
            columns: cols,
            foreign_keys: Vec::new(),
            checks: Vec::new(),
        };
        let pk_cols: Vec<ColumnDef> = table
            .columns
            .iter()
            .filter(|c| c.primary_key)
            .cloned()
            .collect();
        if pk_cols.len() > 1 {
            // One composite unique index over the whole PK tuple.
            let id = self.next_index_id;
            self.next_index_id += 1;
            self.indexes.push(IndexDef {
                id,
                name: format!("pk_{name}"),
                table_id,
                field_id: pk_cols[0].field_id,
                field_ids: pk_cols.iter().map(|c| c.field_id).collect(),
                unique: true,
                predicate_sql: None,
                expression_sql: None,
                include_field_ids: Vec::new(),
            });
            for col in table.columns.clone() {
                if col.unique && !col.primary_key {
                    self.add_auto_index(table_id, name, &col);
                }
            }
        } else {
            for col in table.columns.clone() {
                self.add_auto_index(table_id, name, &col);
            }
        }
        for col in &table.columns {
            if col.identity {
                self.sequences.push(SequenceDef {
                    name: format!("{name}_{}_seq", col.name),
                    current: 1,
                    start: 1,
                    increment: 1,
                    min_value: 1,
                    max_value: i64::MAX,
                    cycle: false,
                    cache: 1,
                    owned_by: Some((table_id, col.field_id)),
                    called: false,
                });
            }
        }
        self.tables.push(table.clone());
        Ok(table)
    }

    pub fn drop_table(&mut self, name: &str) -> Result<TableDef> {
        let (table_id, stored_name) = self
            .table(name)
            .map(|t| (t.id, t.name.clone()))
            .ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedTable,
                    format!("table {name} does not exist"),
                )
            })?;
        // A view whose SQL references this table blocks the drop
        // (RESTRICT semantics): silently keeping the view would
        // leave a dangling definition that fails/panics on use.
        // Drop the view first, or DROP SCHEMA .. CASCADE.
        if let Some(view) = self
            .views
            .iter()
            .find(|v| view_references_table(&v.sql, &stored_name))
        {
            return Err(VaziError::new(
                ErrorCode::ConstraintViolation,
                format!(
                    "cannot drop table {stored_name}: view {} depends on it (drop the view first)",
                    view.name
                ),
            ));
        }
        let pos = self.tables.iter().position(|t| t.id == table_id).unwrap();
        let table = self.tables.remove(pos);
        // Partition links involving the dropped table (as parent or
        // child) must not dangle: a stale child id makes parent
        // scans look up a missing table. Children survive as plain
        // tables; the parent survives without the dropped child.
        self.partitions
            .retain(|part| part.parent_table_id != table.id && part.child_table_id != table.id);
        self.indexes.retain(|i| i.table_id != table.id);
        self.vector_indexes.retain(|v| v.table_id != table.id);
        self.policies.retain(|p| p.table_id != table.id);
        self.rls_tables.retain(|id| *id != table.id);
        self.triggers.retain(|t| t.table_id != table.id);
        self.sequences
            .retain(|s| s.owned_by.map(|(t, _)| t != table.id).unwrap_or(true));
        self.table_stats.retain(|s| s.table_id != table.id);
        Ok(table)
    }

    pub fn rename_table(&mut self, old: &str, new: &str) -> Result<()> {
        let old_stored = self.table(old).map(|t| t.name.clone()).ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedTable,
                format!("table {old} does not exist"),
            )
        })?;
        // A bare new name keeps the table's schema; a qualified new
        // name moves it (schema must exist). ALTER TABLE .. SET SCHEMA
        // is the explicit spelling of the move.
        let new_stored = if split_qualified(new).0.is_some() {
            self.check_object_schema(new)?;
            normalize_qualified(new)
        } else {
            match split_qualified(&old_stored).0 {
                Some(schema) => format!("{schema}.{new}"),
                None => new.to_string(),
            }
        };
        if self
            .tables
            .iter()
            .any(|t| t.name.eq_ignore_ascii_case(&new_stored) && t.name != old_stored)
        {
            return Err(VaziError::invalid(format!(
                "table {new_stored} already exists"
            )));
        }
        let table = self.table_mut(&old_stored).unwrap();
        table.name = new_stored;
        Ok(())
    }

    pub fn add_column(&mut self, table_name: &str, col: NewColumn) -> Result<ColumnDef> {
        let table_id = self.table(table_name).map(|t| t.id).ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedTable,
                format!("table {table_name} does not exist"),
            )
        })?;
        if self.table(table_name).unwrap().column(&col.name).is_some() {
            return Err(VaziError::invalid(format!(
                "column {} already exists on {table_name}",
                col.name
            )));
        }
        if col.primary_key && self.table(table_name).unwrap().pk_column().is_some() {
            return Err(VaziError::invalid("table already has a primary key"));
        }
        let field_id = self.alloc_field();
        let canonical_id = self.alloc_canonical();
        let def = ColumnDef {
            field_id,
            canonical_id,
            name: col.name,
            ty: col.ty,
            nullable: col.nullable && !col.primary_key,
            primary_key: col.primary_key,
            unique: col.unique,
            default: col.default,
            default_expr: col.default_expr,
            dropped: false,
            generated_expr: col.generated_expr,
            identity: col.identity,
            identity_always: col.identity_always,
        };
        self.table_mut(table_name)
            .unwrap()
            .columns
            .push(def.clone());
        self.add_auto_index(table_id, table_name, &def);
        if def.identity {
            self.sequences.push(SequenceDef {
                name: format!("{table_name}_{}_seq", def.name),
                current: 1,
                start: 1,
                increment: 1,
                min_value: 1,
                max_value: i64::MAX,
                cycle: false,
                cache: 1,
                owned_by: Some((table_id, def.field_id)),
                called: false,
            });
        }
        Ok(def)
    }

    /// Rename keeps the FieldId: stored records are not rewritten.
    pub fn rename_column(&mut self, table_name: &str, old: &str, new: &str) -> Result<FieldId> {
        let table = self.table_mut(table_name).ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedTable,
                format!("table {table_name} does not exist"),
            )
        })?;
        if table.column(new).is_some() {
            return Err(VaziError::invalid(format!("column {new} already exists")));
        }
        let col = table
            .columns
            .iter_mut()
            .find(|c| !c.dropped && c.name.eq_ignore_ascii_case(old))
            .ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedColumn,
                    format!("column {old} does not exist on {table_name}"),
                )
            })?;
        col.name = new.to_string();
        Ok(col.field_id)
    }

    /// Drop marks the column dropped; its FieldId is never reused and old
    /// record data for it is simply ignored by readers.
    pub fn drop_column(&mut self, table_name: &str, name: &str) -> Result<FieldId> {
        let table = self.table_mut(table_name).ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedTable,
                format!("table {table_name} does not exist"),
            )
        })?;
        let col = table
            .columns
            .iter_mut()
            .find(|c| !c.dropped && c.name.eq_ignore_ascii_case(name))
            .ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedColumn,
                    format!("column {name} does not exist on {table_name}"),
                )
            })?;
        col.dropped = true;
        col.primary_key = false;
        col.unique = false;
        let field_id = col.field_id;
        self.indexes.retain(|i| !i.field_ids.contains(&field_id));
        self.sequences
            .retain(|s| s.owned_by.map(|(_, f)| f != field_id).unwrap_or(true));
        Ok(field_id)
    }

    /// Expose a previously dropped (retained) column again (Phase 7
    /// `expose_field`): same FieldId + CanonicalPropertyId, retained slot
    /// data becomes readable again; optional rename.
    pub fn expose_column(
        &mut self,
        table_name: &str,
        name: &str,
        new_name: Option<&str>,
    ) -> Result<ColumnDef> {
        let table = self.table_mut(table_name).ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedTable,
                format!("table {table_name} does not exist"),
            )
        })?;
        if let Some(new) = new_name {
            if table.column(new).is_some() {
                return Err(VaziError::invalid(format!("column {new} already exists")));
            }
        }
        let col = table
            .columns
            .iter_mut()
            .find(|c| c.dropped && c.name.eq_ignore_ascii_case(name))
            .ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedColumn,
                    format!("no dropped/retained column {name} on {table_name} to expose"),
                )
            })?;
        col.dropped = false;
        if let Some(new) = new_name {
            col.name = new.to_string();
        }
        Ok(col.clone())
    }

    /// Change a column's type (Phase 4). Identity is preserved: FieldId and
    /// CanonicalPropertyId do not change; the schema layer flags the field
    /// `transform_required` in the new revision. Stored values are NOT
    /// rewritten here — conversion is a semantic-transform decision.
    pub fn change_column_type(
        &mut self,
        table_name: &str,
        column_name: &str,
        new_ty: SqlType,
    ) -> Result<(ColumnDef, SqlType)> {
        let table = self.table_mut(table_name).ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedTable,
                format!("table {table_name} does not exist"),
            )
        })?;
        let col = table
            .columns
            .iter_mut()
            .find(|c| !c.dropped && c.name.eq_ignore_ascii_case(column_name))
            .ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedColumn,
                    format!("column {column_name} does not exist on {table_name}"),
                )
            })?;
        let old = std::mem::replace(&mut col.ty, new_ty);
        // A default of the old type no longer necessarily fits; drop it
        // rather than silently coercing (documented behaviour).
        col.default = None;
        col.default_expr = None;
        Ok((col.clone(), old))
    }

    pub fn create_index(
        &mut self,
        name: &str,
        table_name: &str,
        column_name: &str,
        unique: bool,
    ) -> Result<IndexDef> {
        self.create_index_multi(name, table_name, &[column_name.to_string()], unique)
    }

    pub fn create_index_multi(
        &mut self,
        name: &str,
        table_name: &str,
        column_names: &[String],
        unique: bool,
    ) -> Result<IndexDef> {
        self.check_object_schema(name)?;
        let stored_name = normalize_qualified(name);
        if self
            .indexes
            .iter()
            .any(|i| i.name.eq_ignore_ascii_case(&stored_name))
        {
            return Err(VaziError::invalid(format!("index {name} already exists")));
        }
        if column_names.is_empty() {
            return Err(VaziError::invalid("index needs at least one column"));
        }
        let table = self.table(table_name).ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedTable,
                format!("table {table_name} does not exist"),
            )
        })?;
        let mut field_ids = Vec::new();
        for column_name in column_names {
            let col = table.column(column_name).ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedColumn,
                    format!("column {column_name} does not exist on {table_name}"),
                )
            })?;
            if field_ids.contains(&col.field_id) {
                return Err(VaziError::invalid(format!(
                    "duplicate column {column_name} in index"
                )));
            }
            field_ids.push(col.field_id);
        }
        let def = IndexDef {
            id: self.next_index_id,
            name: stored_name,
            table_id: table.id,
            field_id: field_ids[0],
            field_ids,
            unique,
            predicate_sql: None,
            expression_sql: None,
            include_field_ids: Vec::new(),
        };
        self.next_index_id += 1;
        self.indexes.push(def.clone());
        Ok(def)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn add_foreign_key(
        &mut self,
        table_name: &str,
        fk_name: Option<String>,
        columns: &[String],
        ref_table_name: &str,
        ref_columns: &[String],
        on_delete: FkAction,
        on_update: FkAction,
    ) -> Result<ForeignKeyDef> {
        let ref_table = self.table(ref_table_name).cloned().ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedTable,
                format!("referenced table {ref_table_name} does not exist"),
            )
        })?;
        let ref_cols: Vec<String> = if ref_columns.is_empty() {
            let pk = ref_table.pk_columns();
            if pk.is_empty() {
                return Err(VaziError::invalid(format!(
                    "referenced table {ref_table_name} has no primary key"
                )));
            }
            pk.iter().map(|c| c.name.clone()).collect()
        } else {
            ref_columns.to_vec()
        };
        if columns.len() != ref_cols.len() {
            return Err(VaziError::invalid(
                "foreign key column count does not match referenced column count",
            ));
        }
        let mut ref_field_ids = Vec::new();
        for rc in &ref_cols {
            let col = ref_table.column(rc).ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedColumn,
                    format!("column {rc} does not exist on {ref_table_name}"),
                )
            })?;
            ref_field_ids.push(col.field_id);
        }
        // Referenced columns must be PK or unique (single or composite).
        let ref_is_key = ref_table
            .pk_columns()
            .iter()
            .map(|c| c.field_id)
            .collect::<Vec<_>>()
            == ref_field_ids
            || (ref_field_ids.len() == 1
                && ref_table
                    .column_by_field(ref_field_ids[0])
                    .map(|c| c.unique || c.primary_key)
                    .unwrap_or(false))
            || self
                .indexes
                .iter()
                .any(|i| i.table_id == ref_table.id && i.unique && i.field_ids == ref_field_ids);
        if !ref_is_key {
            return Err(VaziError::invalid(
                "referenced columns must be a primary key or unique",
            ));
        }
        let table = self.table_mut(table_name).ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedTable,
                format!("table {table_name} does not exist"),
            )
        })?;
        let mut field_ids = Vec::new();
        for c in columns {
            let col = table.column(c).ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedColumn,
                    format!("column {c} does not exist on {table_name}"),
                )
            })?;
            field_ids.push(col.field_id);
        }
        let name = fk_name.unwrap_or_else(|| format!("fk_{table_name}_{}", columns.join("_")));
        if table
            .foreign_keys
            .iter()
            .any(|f| f.name.eq_ignore_ascii_case(&name))
        {
            return Err(VaziError::invalid(format!(
                "constraint {name} already exists"
            )));
        }
        let def = ForeignKeyDef {
            name,
            columns: field_ids,
            ref_table_id: ref_table.id,
            ref_columns: ref_field_ids,
            on_delete,
            on_update,
        };
        table.foreign_keys.push(def.clone());
        Ok(def)
    }

    pub fn add_check(
        &mut self,
        table_name: &str,
        name: Option<String>,
        expr_sql: String,
    ) -> Result<CheckDef> {
        let table = self.table_mut(table_name).ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedTable,
                format!("table {table_name} does not exist"),
            )
        })?;
        let name = name.unwrap_or_else(|| format!("chk_{table_name}_{}", table.checks.len() + 1));
        if table
            .checks
            .iter()
            .any(|c| c.name.eq_ignore_ascii_case(&name))
        {
            return Err(VaziError::invalid(format!(
                "constraint {name} already exists"
            )));
        }
        let def = CheckDef { name, expr_sql };
        table.checks.push(def.clone());
        Ok(def)
    }

    pub fn view(&self, name: &str) -> Option<&ViewDef> {
        let stored = self.resolve_stored(self.views.iter().map(|v| v.name.as_str()), name)?;
        self.views
            .iter()
            .find(|v| v.name.eq_ignore_ascii_case(stored))
    }
    pub fn create_view(
        &mut self,
        name: &str,
        sql: String,
        columns: Vec<String>,
        replace: bool,
    ) -> Result<ViewDef> {
        self.check_object_schema(name)?;
        let name = &normalize_qualified(name);
        if self
            .tables
            .iter()
            .any(|t| t.name.eq_ignore_ascii_case(name))
        {
            return Err(VaziError::invalid(format!(
                "relation {name} already exists as a table"
            )));
        }
        if let Some(existing) = self
            .views
            .iter_mut()
            .find(|v| v.name.eq_ignore_ascii_case(name))
        {
            if !replace {
                return Err(VaziError::invalid(format!("view {name} already exists")));
            }
            existing.sql = sql;
            existing.columns = columns;
            return Ok(existing.clone());
        }
        let def = ViewDef {
            name: name.to_string(),
            sql,
            columns,
        };
        self.views.push(def.clone());
        Ok(def)
    }
    pub fn drop_view(&mut self, name: &str) -> Result<ViewDef> {
        let stored = self
            .view(name)
            .map(|v| v.name.clone())
            .unwrap_or_else(|| name.to_string());
        let pos = self
            .views
            .iter()
            .position(|v| v.name.eq_ignore_ascii_case(&stored))
            .ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedTable,
                    format!("view {name} does not exist"),
                )
            })?;
        Ok(self.views.remove(pos))
    }

    pub fn sequence(&self, name: &str) -> Option<&SequenceDef> {
        let stored = self.resolve_stored(self.sequences.iter().map(|s| s.name.as_str()), name)?;
        self.sequences
            .iter()
            .find(|s| s.name.eq_ignore_ascii_case(stored))
    }
    pub fn sequence_mut(&mut self, name: &str) -> Option<&mut SequenceDef> {
        let stored = self
            .resolve_stored(self.sequences.iter().map(|s| s.name.as_str()), name)?
            .to_string();
        self.sequences
            .iter_mut()
            .find(|s| s.name.eq_ignore_ascii_case(&stored))
    }
    pub fn create_sequence(&mut self, mut seq: SequenceDef) -> Result<SequenceDef> {
        self.check_object_schema(&seq.name)?;
        seq.name = normalize_qualified(&seq.name);
        let exact = |n: &str| n.eq_ignore_ascii_case(&seq.name);
        if self.sequences.iter().any(|s| exact(&s.name))
            || self.tables.iter().any(|t| exact(&t.name))
            || self.views.iter().any(|v| exact(&v.name))
        {
            return Err(VaziError::invalid(format!(
                "relation {} already exists",
                seq.name
            )));
        }
        if seq.increment == 0 {
            return Err(VaziError::invalid("sequence increment must not be zero"));
        }
        self.sequences.push(seq.clone());
        Ok(seq)
    }
    pub fn drop_sequence(&mut self, name: &str) -> Result<SequenceDef> {
        let stored = self
            .sequence(name)
            .map(|s| s.name.clone())
            .unwrap_or_else(|| name.to_string());
        let pos = self
            .sequences
            .iter()
            .position(|s| s.name.eq_ignore_ascii_case(&stored))
            .ok_or_else(|| VaziError::invalid(format!("sequence {name} does not exist")))?;
        Ok(self.sequences.remove(pos))
    }
    pub fn next_sequence_value(&mut self, name: &str) -> Result<i64> {
        let seq = self
            .sequence_mut(name)
            .ok_or_else(|| VaziError::invalid(format!("sequence {name} does not exist")))?;
        if !seq.called {
            seq.called = true;
            return Ok(seq.current);
        }
        let next = seq
            .current
            .checked_add(seq.increment)
            .ok_or_else(|| VaziError::invalid(format!("sequence {name} overflow")))?;
        if next > seq.max_value || next < seq.min_value {
            if seq.cycle {
                seq.current = if seq.increment > 0 {
                    seq.min_value
                } else {
                    seq.max_value
                };
                return Ok(seq.current);
            }
            return Err(VaziError::invalid(format!(
                "sequence {name} reached its limit"
            )));
        }
        seq.current = next;
        Ok(next)
    }

    pub fn drop_index(&mut self, name: &str) -> Result<IndexDef> {
        let stored = self
            .index(name)
            .map(|i| i.name.clone())
            .unwrap_or_else(|| name.to_string());
        let pos = self
            .indexes
            .iter()
            .position(|i| i.name.eq_ignore_ascii_case(&stored))
            .ok_or_else(|| VaziError::invalid(format!("index {name} does not exist")))?;
        let removed = self.indexes.remove(pos);
        self.vector_indexes.retain(|v| v.index_id != removed.id);
        Ok(removed)
    }

    // ------------------------------------------------------------------
    // Serialisation (versioned text; persisted in storage by the caller)
    // ------------------------------------------------------------------

    pub fn serialize(&self) -> String {
        let mut out = String::from("VAZI-CATALOG 5\n");
        out.push_str(&format!(
            "counters {} {} {} {}\n",
            self.next_table_id, self.next_field_id, self.next_index_id, self.next_canonical_id
        ));
        for t in &self.tables {
            out.push_str(&format!("table {} {}\n", t.id, escape(&t.name)));
            for c in &t.columns {
                let default = match &c.default {
                    Some(v) => hex(&encode_value(v)),
                    None => "-".to_string(),
                };
                out.push_str(&format!(
                    "column {} {} {} {} {} {} {} {} {} {} {}\n",
                    t.id,
                    c.field_id.0,
                    c.canonical_id.0,
                    escape(&c.name),
                    c.ty.encode(),
                    u8::from(c.nullable),
                    u8::from(c.primary_key),
                    u8::from(c.unique),
                    u8::from(c.dropped),
                    default,
                    // default_expr is written raw only when the
                    // space-separated format can represent it (no
                    // whitespace, not the "-" sentinel, non-empty);
                    // otherwise "-" here plus an escaped `columndef`
                    // extension line below. A sequence name with a
                    // space in nextval:<seq> used to corrupt the
                    // whole catalog line and fail reopen.
                    c.default_expr
                        .as_deref()
                        .filter(|e| {
                            !e.is_empty() && *e != "-" && !e.chars().any(|ch| ch.is_whitespace())
                        })
                        .unwrap_or("-"),
                ));
                // v5 extension line (older readers reject unknown lines,
                // which is intentional: generated/identity semantics must
                // not be silently dropped by an old binary).
                out.push_str(&format!(
                    "columnx {} {} {} {} {}\n",
                    t.id,
                    c.field_id.0,
                    c.generated_expr
                        .as_deref()
                        .map(escape)
                        .unwrap_or_else(|| "-".into()),
                    u8::from(c.identity),
                    u8::from(c.identity_always),
                ));
                if let Some(expr) = &c.default_expr {
                    if expr.is_empty() || expr == "-" || expr.chars().any(|ch| ch.is_whitespace()) {
                        out.push_str(&format!(
                            "columndef {} {} {}\n",
                            t.id,
                            c.field_id.0,
                            escape(expr)
                        ));
                    }
                }
            }
        }
        for t in &self.tables {
            for fk in &t.foreign_keys {
                out.push_str(&format!(
                    "fk {} {} {} {} {} {} {}\n",
                    t.id,
                    escape(&fk.name),
                    fk.columns
                        .iter()
                        .map(|f| f.0.to_string())
                        .collect::<Vec<_>>()
                        .join(","),
                    fk.ref_table_id,
                    fk.ref_columns
                        .iter()
                        .map(|f| f.0.to_string())
                        .collect::<Vec<_>>()
                        .join(","),
                    fk.on_delete.as_str(),
                    fk.on_update.as_str(),
                ));
            }
            for chk in &t.checks {
                out.push_str(&format!(
                    "check {} {} {}\n",
                    t.id,
                    escape(&chk.name),
                    escape(&chk.expr_sql)
                ));
            }
        }
        for v in &self.views {
            out.push_str(&format!(
                "view {} {} {}\n",
                escape(&v.name),
                escape(&v.sql),
                v.columns
                    .iter()
                    .map(|c| escape(c))
                    .collect::<Vec<_>>()
                    .join(",")
            ));
        }
        for t in &self.triggers {
            out.push_str(&format!(
                "trigger {} {} {} {} {} {}\n",
                escape(&t.name),
                t.table_id,
                t.timing,
                t.event,
                t.when_sql
                    .as_deref()
                    .map(escape)
                    .unwrap_or_else(|| "-".into()),
                escape(&t.body_sql)
            ));
            // Extension line only for non-default triggers, so plain row
            // triggers serialise byte-identically to before and old
            // catalogs load unchanged. Older binaries reject the unknown
            // triggerx line loudly instead of silently downgrading a
            // statement-level / UPDATE OF trigger to a row trigger.
            if t.for_each_statement || !t.update_columns.is_empty() {
                out.push_str(&format!(
                    "triggerx {} {} {}\n",
                    escape(&t.name),
                    u8::from(t.for_each_statement),
                    if t.update_columns.is_empty() {
                        "-".to_string()
                    } else {
                        t.update_columns
                            .iter()
                            .map(|c| escape(c))
                            .collect::<Vec<_>>()
                            .join(",")
                    }
                ));
            }
        }
        for i in &self.indexes {
            out.push_str(&format!(
                "index {} {} {} {} {}\n",
                i.id,
                escape(&i.name),
                i.table_id,
                i.field_ids
                    .iter()
                    .map(|f| f.0.to_string())
                    .collect::<Vec<_>>()
                    .join(","),
                u8::from(i.unique)
            ));
            out.push_str(&format!(
                "indexx {} {} {} {}\n",
                i.id,
                i.predicate_sql
                    .as_deref()
                    .map(escape)
                    .unwrap_or_else(|| "-".into()),
                i.expression_sql
                    .as_deref()
                    .map(escape)
                    .unwrap_or_else(|| "-".into()),
                if i.include_field_ids.is_empty() {
                    "-".to_string()
                } else {
                    i.include_field_ids
                        .iter()
                        .map(|f| f.0.to_string())
                        .collect::<Vec<_>>()
                        .join(",")
                }
            ));
        }
        for seq in &self.sequences {
            out.push_str(&format!(
                "sequence {} {} {} {} {} {} {} {} {} {} {}\n",
                escape(&seq.name),
                seq.current,
                seq.start,
                seq.increment,
                seq.min_value,
                seq.max_value,
                u8::from(seq.cycle),
                seq.cache,
                seq.owned_by
                    .map(|(t, _)| t.to_string())
                    .unwrap_or_else(|| "-".into()),
                seq.owned_by
                    .map(|(_, f)| f.0.to_string())
                    .unwrap_or_else(|| "-".into()),
                u8::from(seq.called),
            ));
        }
        for st in &self.table_stats {
            out.push_str(&format!(
                "stats {} {} {} {}\n",
                st.table_id,
                st.row_count,
                st.analyzed_at_micros,
                if st.columns.is_empty() {
                    "-".to_string()
                } else {
                    st.columns
                        .iter()
                        .map(|(f, d, n)| format!("{}:{d}:{n}", f.0))
                        .collect::<Vec<_>>()
                        .join(",")
                }
            ));
        }
        for part in &self.partitions {
            let enc = |v: &Option<Value>| match v {
                Some(v) => encode_value(v)
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<String>(),
                None => "-".to_string(),
            };
            out.push_str(&format!(
                "partition {} {} {} {} {} {} {} {}\n",
                part.parent_table_id,
                part.child_table_id,
                escape(&part.kind),
                escape(&part.column),
                enc(&part.from),
                enc(&part.to),
                if part.values.is_empty() {
                    "-".to_string()
                } else {
                    part.values
                        .iter()
                        .map(|v| {
                            encode_value(v)
                                .iter()
                                .map(|b| format!("{b:02x}"))
                                .collect::<String>()
                        })
                        .collect::<Vec<_>>()
                        .join(",")
                },
                u8::from(part.default),
            ));
        }
        // Advanced multi-model/security extension lines. Emitted only
        // when the feature is used, so a catalog that never touches
        // schemas/policies/functions/vector indexes serialises
        // byte-identically to before; older binaries reject the
        // unknown lines loudly instead of silently dropping semantics
        // (same policy as columnx/triggerx). Older catalogs without
        // these lines load with empty defaults.
        for schema in &self.schemas {
            out.push_str(&format!("schema {}\n", escape(schema)));
        }
        for table_id in &self.rls_tables {
            out.push_str(&format!("rls {table_id}\n"));
        }
        for policy in &self.policies {
            out.push_str(&format!(
                "policy {} {} {} {} {} {}\n",
                escape(&policy.name),
                policy.table_id,
                escape(&policy.command),
                if policy.roles.is_empty() {
                    "-".to_string()
                } else {
                    policy
                        .roles
                        .iter()
                        .map(|r| escape(r))
                        .collect::<Vec<_>>()
                        .join(",")
                },
                policy
                    .using_sql
                    .as_deref()
                    .map(escape)
                    .unwrap_or_else(|| "-".into()),
                policy
                    .check_sql
                    .as_deref()
                    .map(escape)
                    .unwrap_or_else(|| "-".into()),
            ));
        }
        let encode_args = |args: &[(String, SqlType)]| {
            if args.is_empty() {
                "-".to_string()
            } else {
                args.iter()
                    .map(|(name, ty)| format!("{}:{}", escape(name), ty.encode()))
                    .collect::<Vec<_>>()
                    .join(",")
            }
        };
        for function in &self.functions {
            out.push_str(&format!(
                "function {} {} {} {} {}\n",
                escape(&function.name),
                encode_args(&function.args),
                function.return_type.encode(),
                escape(&function.volatility),
                escape(&function.body_sql),
            ));
        }
        for procedure in &self.procedures {
            out.push_str(&format!(
                "procedure {} {} {}\n",
                escape(&procedure.name),
                encode_args(&procedure.args),
                if procedure.body.is_empty() {
                    "-".to_string()
                } else {
                    procedure
                        .body
                        .iter()
                        .map(|stmt| escape(stmt))
                        .collect::<Vec<_>>()
                        .join("|")
                },
            ));
        }
        for vindex in &self.vector_indexes {
            out.push_str(&format!(
                "vecindex {} {} {} {} {} {} {} {} {}\n",
                vindex.index_id,
                vindex.table_id,
                vindex.field_id.0,
                escape(&vindex.metric),
                escape(&vindex.method),
                vindex
                    .dimension
                    .map(|d| d.to_string())
                    .unwrap_or_else(|| "-".into()),
                vindex.lists,
                vindex.built_row_count,
                if vindex.centroids.is_empty() {
                    "-".to_string()
                } else {
                    vindex
                        .centroids
                        .iter()
                        .map(|centroid| {
                            centroid
                                .iter()
                                .map(|x| format!("{:08x}", x.to_bits()))
                                .collect::<Vec<_>>()
                                .join(".")
                        })
                        .collect::<Vec<_>>()
                        .join(";")
                },
            ));
        }
        out.push_str(&format!(
            "strict_permissions {}\n",
            u8::from(self.strict_permissions)
        ));
        out
    }

    pub fn deserialize(text: &str) -> Result<Self> {
        let mut lines = text.lines();
        // Legacy "EVORA-CATALOG" headers (pre-rename databases) are
        // accepted on read; new catalogs write "VAZI-CATALOG".
        let version = match lines.next() {
            Some("VAZI-CATALOG 1" | "EVORA-CATALOG 1") => 1,
            Some("VAZI-CATALOG 2" | "EVORA-CATALOG 2") => 2,
            Some("VAZI-CATALOG 3" | "EVORA-CATALOG 3") => 3,
            Some("VAZI-CATALOG 4" | "EVORA-CATALOG 4") => 4,
            Some("VAZI-CATALOG 5" | "EVORA-CATALOG 5") => 5,
            other => {
                return Err(VaziError::encoding(format!(
                    "bad catalog header: {other:?}"
                )))
            }
        };
        let mut catalog = Catalog::default();
        for line in lines {
            let parts: Vec<&str> = line.split(' ').collect();
            match parts.first().copied() {
                Some("counters") if parts.len() == 4 || parts.len() == 5 => {
                    catalog.next_table_id = parse_u64(parts[1])?;
                    catalog.next_field_id = parse_u64(parts[2])?;
                    catalog.next_index_id = parse_u64(parts[3])?;
                    if parts.len() == 5 {
                        catalog.next_canonical_id = parse_u64(parts[4])?;
                    }
                }
                Some("table") if parts.len() == 3 => {
                    catalog.tables.push(TableDef {
                        id: parse_u64(parts[1])?,
                        name: unescape(parts[2]),
                        columns: Vec::new(),
                        foreign_keys: Vec::new(),
                        checks: Vec::new(),
                    });
                }
                Some("column")
                    if (version == 1 && parts.len() == 11)
                        || (version >= 2 && parts.len() == 12) =>
                {
                    let table_id = parse_u64(parts[1])?;
                    let field_id = FieldId(parse_u64(parts[2])?);
                    // v1 catalogs predate canonical ids: derive one from the
                    // (already stable, never-reused) FieldId and advance the
                    // counter past it, so identity is preserved on upgrade.
                    let (canonical_id, o) = if version >= 2 {
                        (CanonicalPropertyId(parse_u64(parts[3])?), 1usize)
                    } else {
                        catalog.next_canonical_id = catalog.next_canonical_id.max(field_id.0 + 1);
                        (CanonicalPropertyId(field_id.0), 0usize)
                    };
                    let col = ColumnDef {
                        field_id,
                        canonical_id,
                        name: unescape(parts[3 + o]),
                        ty: SqlType::decode(parts[4 + o])?,
                        nullable: parts[5 + o] == "1",
                        primary_key: parts[6 + o] == "1",
                        unique: parts[7 + o] == "1",
                        dropped: parts[8 + o] == "1",
                        default: if parts[9 + o] == "-" {
                            None
                        } else {
                            Some(decode_value(&unhex(parts[9 + o])?)?)
                        },
                        default_expr: if parts[10 + o] == "-" {
                            None
                        } else {
                            Some(parts[10 + o].to_string())
                        },
                        generated_expr: None,
                        identity: false,
                        identity_always: false,
                    };
                    let table = catalog
                        .tables
                        .iter_mut()
                        .find(|t| t.id == table_id)
                        .ok_or_else(|| VaziError::encoding("catalog column for unknown table"))?;
                    table.columns.push(col);
                }
                Some("fk") if parts.len() == 8 => {
                    let table_id = parse_u64(parts[1])?;
                    let parse_ids = |csv: &str| -> Result<Vec<FieldId>> {
                        csv.split(',').map(|x| parse_u64(x).map(FieldId)).collect()
                    };
                    let fk = ForeignKeyDef {
                        name: unescape(parts[2]),
                        columns: parse_ids(parts[3])?,
                        ref_table_id: parse_u64(parts[4])?,
                        ref_columns: parse_ids(parts[5])?,
                        on_delete: FkAction::parse(parts[6])?,
                        on_update: FkAction::parse(parts[7])?,
                    };
                    let table = catalog
                        .tables
                        .iter_mut()
                        .find(|t| t.id == table_id)
                        .ok_or_else(|| VaziError::encoding("catalog fk for unknown table"))?;
                    table.foreign_keys.push(fk);
                }
                Some("check") if parts.len() == 4 => {
                    let table_id = parse_u64(parts[1])?;
                    let chk = CheckDef {
                        name: unescape(parts[2]),
                        expr_sql: unescape(parts[3]),
                    };
                    let table = catalog
                        .tables
                        .iter_mut()
                        .find(|t| t.id == table_id)
                        .ok_or_else(|| VaziError::encoding("catalog check for unknown table"))?;
                    table.checks.push(chk);
                }
                Some("view") if parts.len() == 4 => {
                    catalog.views.push(ViewDef {
                        name: unescape(parts[1]),
                        sql: unescape(parts[2]),
                        columns: if parts[3].is_empty() {
                            Vec::new()
                        } else {
                            parts[3].split(',').map(unescape).collect()
                        },
                    });
                }
                Some("trigger") if parts.len() == 7 => {
                    catalog.triggers.push(TriggerDef {
                        name: unescape(parts[1]),
                        table_id: parse_u64(parts[2])?,
                        timing: parts[3].to_string(),
                        event: parts[4].to_string(),
                        when_sql: if parts[5] == "-" {
                            None
                        } else {
                            Some(unescape(parts[5]))
                        },
                        body_sql: unescape(parts[6]),
                        for_each_statement: false,
                        update_columns: Vec::new(),
                    });
                }
                Some("triggerx") if parts.len() == 4 => {
                    let name = unescape(parts[1]);
                    let trig = catalog
                        .triggers
                        .iter_mut()
                        .rev()
                        .find(|t| t.name.eq_ignore_ascii_case(&name))
                        .ok_or_else(|| {
                            VaziError::encoding("catalog triggerx for unknown trigger")
                        })?;
                    trig.for_each_statement = parts[2] == "1";
                    trig.update_columns = if parts[3] == "-" {
                        Vec::new()
                    } else {
                        parts[3].split(',').map(unescape).collect()
                    };
                }
                Some("index") if parts.len() == 6 => {
                    let field_ids: Vec<FieldId> = parts[4]
                        .split(',')
                        .map(|x| parse_u64(x).map(FieldId))
                        .collect::<Result<Vec<_>>>()?;
                    catalog.indexes.push(IndexDef {
                        id: parse_u64(parts[1])?,
                        name: unescape(parts[2]),
                        table_id: parse_u64(parts[3])?,
                        field_id: field_ids[0],
                        field_ids,
                        unique: parts[5] == "1",
                        predicate_sql: None,
                        expression_sql: None,
                        include_field_ids: Vec::new(),
                    });
                }
                Some("columnx") if parts.len() == 6 => {
                    let table_id = parse_u64(parts[1])?;
                    let field_id = FieldId(parse_u64(parts[2])?);
                    let table = catalog
                        .tables
                        .iter_mut()
                        .find(|t| t.id == table_id)
                        .ok_or_else(|| VaziError::encoding("catalog columnx for unknown table"))?;
                    let col = table
                        .columns
                        .iter_mut()
                        .find(|c| c.field_id == field_id)
                        .ok_or_else(|| VaziError::encoding("catalog columnx for unknown column"))?;
                    col.generated_expr = if parts[3] == "-" {
                        None
                    } else {
                        Some(unescape(parts[3]))
                    };
                    col.identity = parts[4] == "1";
                    col.identity_always = parts[5] == "1";
                }
                Some("columndef") if parts.len() == 4 => {
                    let table_id = parse_u64(parts[1])?;
                    let field_id = FieldId(parse_u64(parts[2])?);
                    let table = catalog
                        .tables
                        .iter_mut()
                        .find(|t| t.id == table_id)
                        .ok_or_else(|| {
                            VaziError::encoding("catalog columndef for unknown table")
                        })?;
                    let col = table
                        .columns
                        .iter_mut()
                        .find(|c| c.field_id == field_id)
                        .ok_or_else(|| {
                            VaziError::encoding("catalog columndef for unknown column")
                        })?;
                    col.default_expr = Some(unescape(parts[3]));
                }
                Some("indexx") if parts.len() == 5 => {
                    let id = parse_u64(parts[1])?;
                    let idx = catalog
                        .indexes
                        .iter_mut()
                        .find(|i| i.id == id)
                        .ok_or_else(|| VaziError::encoding("catalog indexx for unknown index"))?;
                    idx.predicate_sql = if parts[2] == "-" {
                        None
                    } else {
                        Some(unescape(parts[2]))
                    };
                    idx.expression_sql = if parts[3] == "-" {
                        None
                    } else {
                        Some(unescape(parts[3]))
                    };
                    idx.include_field_ids = if parts[4] == "-" {
                        Vec::new()
                    } else {
                        parts[4]
                            .split(',')
                            .map(|x| parse_u64(x).map(FieldId))
                            .collect::<Result<Vec<_>>>()?
                    };
                }
                Some("sequence") if parts.len() == 12 => {
                    let parse_i64 = |x: &str| {
                        x.parse::<i64>()
                            .map_err(|_| VaziError::encoding("bad sequence number"))
                    };
                    catalog.sequences.push(SequenceDef {
                        name: unescape(parts[1]),
                        current: parse_i64(parts[2])?,
                        start: parse_i64(parts[3])?,
                        increment: parse_i64(parts[4])?,
                        min_value: parse_i64(parts[5])?,
                        max_value: parse_i64(parts[6])?,
                        cycle: parts[7] == "1",
                        cache: parse_i64(parts[8])?,
                        owned_by: if parts[9] == "-" {
                            None
                        } else {
                            Some((parse_u64(parts[9])?, FieldId(parse_u64(parts[10])?)))
                        },
                        called: parts[11] == "1",
                    });
                }
                Some("stats") if parts.len() == 5 => {
                    let columns = if parts[4] == "-" {
                        Vec::new()
                    } else {
                        parts[4]
                            .split(',')
                            .map(|item| {
                                let mut it = item.split(':');
                                Ok((
                                    FieldId(parse_u64(it.next().unwrap_or(""))?),
                                    parse_u64(it.next().unwrap_or(""))?,
                                    parse_u64(it.next().unwrap_or(""))?,
                                ))
                            })
                            .collect::<Result<Vec<_>>>()?
                    };
                    catalog.table_stats.push(TableStats {
                        table_id: parse_u64(parts[1])?,
                        row_count: parse_u64(parts[2])?,
                        analyzed_at_micros: parts[3]
                            .parse()
                            .map_err(|_| VaziError::encoding("bad stats time"))?,
                        columns,
                    });
                }
                Some("partition") if parts.len() == 9 => {
                    let dec = |raw: &str| -> Result<Option<Value>> {
                        if raw == "-" {
                            return Ok(None);
                        }
                        let bytes = (0..raw.len())
                            .step_by(2)
                            .map(|i| {
                                u8::from_str_radix(raw.get(i..i + 2).unwrap_or(""), 16)
                                    .map_err(|_| VaziError::encoding("bad partition value"))
                            })
                            .collect::<Result<Vec<u8>>>()?;
                        Ok(Some(decode_value(&bytes)?))
                    };
                    let values = if parts[7] == "-" {
                        Vec::new()
                    } else {
                        parts[7]
                            .split(',')
                            .map(|raw| dec(raw).map(|v| v.unwrap()))
                            .collect::<Result<Vec<_>>>()?
                    };
                    catalog.partitions.push(PartitionDef {
                        parent_table_id: parse_u64(parts[1])?,
                        child_table_id: parse_u64(parts[2])?,
                        kind: unescape(parts[3]),
                        column: unescape(parts[4]),
                        from: dec(parts[5])?,
                        to: dec(parts[6])?,
                        values,
                        default: parts[8] == "1",
                    });
                }
                Some("schema") if parts.len() == 2 => {
                    catalog.schemas.push(unescape(parts[1]));
                }
                Some("rls") if parts.len() == 2 => {
                    catalog.rls_tables.push(parse_u64(parts[1])?);
                }
                Some("policy") if parts.len() == 7 => {
                    catalog.policies.push(PolicyDef {
                        name: unescape(parts[1]),
                        table_id: parse_u64(parts[2])?,
                        command: unescape(parts[3]),
                        roles: if parts[4] == "-" {
                            Vec::new()
                        } else {
                            parts[4].split(',').map(unescape).collect()
                        },
                        using_sql: if parts[5] == "-" {
                            None
                        } else {
                            Some(unescape(parts[5]))
                        },
                        check_sql: if parts[6] == "-" {
                            None
                        } else {
                            Some(unescape(parts[6]))
                        },
                    });
                }
                Some("function") if parts.len() == 6 => {
                    catalog.functions.push(FunctionDef {
                        name: unescape(parts[1]),
                        args: decode_args(parts[2])?,
                        return_type: SqlType::decode(parts[3])?,
                        volatility: unescape(parts[4]),
                        body_sql: unescape(parts[5]),
                    });
                }
                Some("procedure") if parts.len() == 4 => {
                    catalog.procedures.push(ProcedureDef {
                        name: unescape(parts[1]),
                        args: decode_args(parts[2])?,
                        body: if parts[3] == "-" {
                            Vec::new()
                        } else {
                            parts[3].split('|').map(unescape).collect()
                        },
                    });
                }
                Some("vecindex") if parts.len() == 10 => {
                    let centroids = if parts[9] == "-" {
                        Vec::new()
                    } else {
                        parts[9]
                            .split(';')
                            .map(|centroid| {
                                centroid
                                    .split('.')
                                    .map(|bits| {
                                        u32::from_str_radix(bits, 16).map(f32::from_bits).map_err(
                                            |_| VaziError::encoding("bad vecindex centroid"),
                                        )
                                    })
                                    .collect::<Result<Vec<f32>>>()
                            })
                            .collect::<Result<Vec<Vec<f32>>>>()?
                    };
                    catalog.vector_indexes.push(VectorIndexDef {
                        index_id: parse_u64(parts[1])?,
                        table_id: parse_u64(parts[2])?,
                        field_id: FieldId(parse_u64(parts[3])?),
                        metric: unescape(parts[4]),
                        method: unescape(parts[5]),
                        dimension: if parts[6] == "-" {
                            None
                        } else {
                            Some(
                                parts[6]
                                    .parse()
                                    .map_err(|_| VaziError::encoding("bad vecindex dimension"))?,
                            )
                        },
                        lists: parts[7]
                            .parse()
                            .map_err(|_| VaziError::encoding("bad vecindex lists"))?,
                        built_row_count: parse_u64(parts[8])?,
                        centroids,
                    });
                }
                Some("strict_permissions") if parts.len() == 2 => {
                    catalog.strict_permissions = parts[1] == "1";
                }
                _ => return Err(VaziError::encoding(format!("bad catalog line: {line}"))),
            }
        }
        Ok(catalog)
    }
}

fn decode_args(text: &str) -> Result<Vec<(String, SqlType)>> {
    if text == "-" {
        return Ok(Vec::new());
    }
    text.split(',')
        .map(|arg| {
            let (name, ty) = arg
                .split_once(':')
                .ok_or_else(|| VaziError::encoding("bad function argument in catalog"))?;
            // Type encodings may themselves contain ':' (DECIMAL:18:2);
            // split_once keeps the remainder intact. But the name was
            // escaped, so a ':' inside the name cannot appear raw.
            Ok((unescape(name), SqlType::decode(ty)?))
        })
        .collect()
}

fn parse_u64(s: &str) -> Result<u64> {
    s.parse()
        .map_err(|_| VaziError::encoding(format!("bad number in catalog: {s}")))
}

/// Does view SQL reference `table` (stored, possibly qualified)?
/// Token scan (the catalog cannot parse SQL): a token equal to the
/// qualified name, its unqualified part, or ending in `.<part>`, or
/// the quoted name appearing verbatim. Conservative by design: a
/// false positive only blocks a drop with a clear dependency error,
/// while a false negative would leave a dangling view.
fn view_references_table(sql: &str, table: &str) -> bool {
    let table_lc = table.to_ascii_lowercase();
    let unqualified = table_lc.rsplit('.').next().unwrap_or(&table_lc);
    let sql_lc = sql.to_ascii_lowercase();
    if sql_lc.contains(&format!("\"{table_lc}\"")) || sql_lc.contains(&format!("\"{unqualified}\""))
    {
        return true;
    }
    sql_lc
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '.'))
        .any(|tok| {
            let tok = tok.trim_matches('.');
            tok == table_lc
                || tok == unqualified
                || tok
                    .strip_suffix(unqualified)
                    .map(|prefix| prefix.ends_with('.'))
                    .unwrap_or(false)
        })
}

fn escape(s: &str) -> String {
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

fn unescape(s: &str) -> String {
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

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(s: &str) -> Result<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return Err(VaziError::encoding("odd hex in catalog"));
    }
    (0..s.len() / 2)
        .map(|i| {
            u8::from_str_radix(&s[i * 2..i * 2 + 2], 16)
                .map_err(|_| VaziError::encoding("bad hex in catalog"))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(name: &str, ty: SqlType) -> NewColumn {
        NewColumn {
            name: name.into(),
            ty,
            nullable: true,
            primary_key: false,
            unique: false,
            default: None,
            default_expr: None,
            generated_expr: None,
            identity: false,
            identity_always: false,
        }
    }

    #[test]
    fn field_ids_stable_across_rename_drop_and_reload() {
        let mut cat = Catalog::default();
        let mut id_col = col("id", SqlType::Uuid);
        id_col.primary_key = true;
        let t = cat
            .create_table(
                "users",
                vec![
                    id_col,
                    col("name", SqlType::Text),
                    col(
                        "balance",
                        SqlType::Money {
                            currency: "EGP".into(),
                        },
                    ),
                ],
            )
            .unwrap();
        assert_eq!(t.columns[0].field_id, FieldId(1000));
        assert!(!t.columns[0].nullable, "PK implies NOT NULL");
        assert_eq!(cat.indexes.len(), 1, "auto PK index");
        let name_field = t.columns[1].field_id;
        let renamed = cat.rename_column("users", "name", "full_name").unwrap();
        assert_eq!(renamed, name_field, "rename keeps FieldId");
        let dropped = cat.drop_column("users", "balance").unwrap();
        let added = cat.add_column("users", col("age", SqlType::Int32)).unwrap();
        assert!(added.field_id.0 > dropped.0, "FieldIds never reused");
        // Round-trip through serialisation.
        let text = cat.serialize();
        let cat2 = Catalog::deserialize(&text).unwrap();
        let t2 = cat2.table("users").unwrap();
        assert_eq!(t2.column("full_name").unwrap().field_id, name_field);
        assert!(t2.column("balance").is_none(), "dropped column hidden");
        assert_eq!(cat2.next_field_id, cat.next_field_id);
        assert_eq!(cat2.indexes.len(), 1);
    }

    #[test]
    fn catalog_errors() {
        let mut cat = Catalog::default();
        cat.create_table("t", vec![col("a", SqlType::Int64)])
            .unwrap();
        assert!(cat
            .create_table("t", vec![col("a", SqlType::Int64)])
            .is_err());
        assert!(cat
            .create_table("u", vec![col("a", SqlType::Int64), col("a", SqlType::Text)])
            .is_err());
        assert_eq!(
            cat.drop_table("nope").unwrap_err().code,
            ErrorCode::UndefinedTable
        );
        assert!(Catalog::deserialize("garbage").is_err());
    }

    #[test]
    fn default_expr_with_separators_roundtrips() {
        // A sequence name with a space (nextval:<seq>) used to inject
        // extra fields into the column line and fail reopen.
        let mut cat = Catalog::default();
        let mut id_col = col("id", SqlType::Int64);
        id_col.default_expr = Some("nextval:my seq".into());
        let mut dash_col = col("note", SqlType::Text);
        dash_col.default_expr = Some("-".into());
        cat.create_table("t", vec![id_col, dash_col]).unwrap();
        let text = cat.serialize();
        let cat2 = Catalog::deserialize(&text).unwrap();
        let t = cat2.table("t").unwrap();
        assert_eq!(
            t.column("id").unwrap().default_expr.as_deref(),
            Some("nextval:my seq")
        );
        assert_eq!(t.column("note").unwrap().default_expr.as_deref(), Some("-"));
        // Legacy-safe default_expr stays raw (no columndef line),
        // so older binaries keep reading those catalogs.
        let mut cat = Catalog::default();
        let mut c = col("id", SqlType::Int64);
        c.default_expr = Some("nextval:plain_seq".into());
        cat.create_table("t", vec![c]).unwrap();
        let text = cat.serialize();
        assert!(!text.contains("columndef"));
        let cat2 = Catalog::deserialize(&text).unwrap();
        assert_eq!(
            cat2.table("t")
                .unwrap()
                .column("id")
                .unwrap()
                .default_expr
                .as_deref(),
            Some("nextval:plain_seq")
        );
    }

    #[test]
    fn drop_table_cleans_partitions_and_blocks_on_views() {
        let mut cat = Catalog::default();
        let parent = cat
            .create_table("events", vec![col("id", SqlType::Int64)])
            .unwrap();
        let child = cat
            .create_table("events_2024", vec![col("id", SqlType::Int64)])
            .unwrap();
        cat.partitions.push(PartitionDef {
            parent_table_id: parent.id,
            child_table_id: child.id,
            kind: "range".into(),
            column: "id".into(),
            from: None,
            to: None,
            values: Vec::new(),
            default: false,
        });
        cat.drop_table("events_2024").unwrap();
        assert!(cat.partitions.is_empty(), "partition link must not dangle");
        assert!(cat.table("events").is_some());

        cat.views.push(ViewDef {
            name: "events_view".into(),
            sql: "SELECT id FROM events".into(),
            columns: vec!["id".into()],
        });
        let err = cat.drop_table("events").unwrap_err();
        assert_eq!(err.code, ErrorCode::ConstraintViolation);
        assert!(cat.table("events").is_some(), "blocked drop keeps table");
    }
}
