//! SQL lexer + recursive-descent parser producing an AST.
//! Supported grammar is documented in docs/FEATURE_STATUS.md.

use vazi_catalog::{FkAction, SqlType};
use vazi_core::{ErrorCode, Result, VaziError};
use vazi_txn::Isolation;
use vazi_types::{Decimal, Interval, Value};

#[derive(Debug, Clone)]
pub enum Expr {
    Literal(Value),
    /// DEFAULT placeholder in INSERT VALUES / UPDATE SET (resolved to the
    /// target column's default by the executor; an error elsewhere).
    Default,
    Param(usize),
    Column {
        qualifier: Option<String>,
        name: String,
    },
    Unary {
        op: UnaryOp,
        expr: Box<Expr>,
    },
    Binary {
        op: BinaryOp,
        left: Box<Expr>,
        right: Box<Expr>,
    },
    IsNull {
        expr: Box<Expr>,
        negated: bool,
    },
    In {
        expr: Box<Expr>,
        list: Vec<Expr>,
        negated: bool,
    },
    Like {
        expr: Box<Expr>,
        pattern: Box<Expr>,
        negated: bool,
        ilike: bool,
    },
    /// `a IS [NOT] DISTINCT FROM b` (NULL-safe equality, never NULL).
    IsDistinct {
        expr: Box<Expr>,
        other: Box<Expr>,
        negated: bool,
    },
    /// `a IS [NOT] TRUE/FALSE/UNKNOWN`.
    IsBool {
        expr: Box<Expr>,
        kind: BoolTest,
        negated: bool,
    },
    /// `a <op> ANY/ALL (array_expr)`.
    AnyAll {
        expr: Box<Expr>,
        op: BinaryOp,
        array: Box<Expr>,
        all: bool,
    },
    /// `arr[idx]` (1-based, Postgres semantics).
    Subscript {
        expr: Box<Expr>,
        index: Box<Expr>,
    },
    Between {
        expr: Box<Expr>,
        lo: Box<Expr>,
        hi: Box<Expr>,
        negated: bool,
    },
    Func {
        name: String,
        args: Vec<Expr>,
        star: bool,
        /// Aggregate DISTINCT: `COUNT(DISTINCT x)`.
        distinct: bool,
        /// Aggregate FILTER (WHERE ..) clause.
        filter: Option<Box<Expr>>,
        /// Aggregate ORDER BY (string_agg/array_agg ordering).
        agg_order: Vec<(Expr, bool, Option<bool>)>,
    },
    /// Scalar subquery `(SELECT ...)`.
    Subquery(Box<SelectStmt>),
    InSubquery {
        expr: Box<Expr>,
        select: Box<SelectStmt>,
        negated: bool,
    },
    Exists(Box<SelectStmt>),
    /// JSON extraction `expr -> path` / `expr ->> path`.
    JsonOp {
        expr: Box<Expr>,
        path: Box<Expr>,
        as_text: bool,
    },
    ArrayLiteral(Vec<Expr>),
    Cast {
        expr: Box<Expr>,
        ty: SqlType,
    },
    /// Window function `name(args) OVER ([PARTITION BY ..] [ORDER BY ..])`
    /// (Phase C). Only valid in SELECT projections / ORDER BY.
    Case {
        operand: Option<Box<Expr>>,
        whens: Vec<(Expr, Expr)>,
        else_: Option<Box<Expr>>,
    },
    Window {
        name: String,
        args: Vec<Expr>,
        star: bool,
        partition_by: Vec<Expr>,
        order_by: Vec<(Expr, bool, Option<bool>)>,
        frame: Option<WindowFrame>,
    },
    /// `expr COLLATE name` — comparison collation (ci = case-insensitive,
    /// ar_ci = Arabic-normalised case-insensitive, binary = default).
    Collate {
        expr: Box<Expr>,
        name: String,
    },
    /// `expr AT TIME ZONE 'Zone'` — convert a UTC timestamp to zone wall time.
    AtTimeZone {
        expr: Box<Expr>,
        zone: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOp {
    Neg,
    Not,
    BitNot,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoolTest {
    True,
    False,
    Unknown,
}

/// Explicit window frame: `ROWS|RANGE|GROUPS BETWEEN .. AND .. [EXCLUDE ..]`
/// (or the single-bound shorthand, normalised to BETWEEN bound AND
/// CURRENT ROW at parse time).
#[derive(Debug, Clone)]
pub struct WindowFrame {
    pub kind: FrameKind,
    pub start: FrameBound,
    pub end: FrameBound,
    pub exclusion: FrameExclusion,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameKind {
    Rows,
    Range,
    Groups,
}

#[derive(Debug, Clone)]
pub enum FrameBound {
    UnboundedPreceding,
    UnboundedFollowing,
    CurrentRow,
    Preceding(Box<Expr>),
    Following(Box<Expr>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameExclusion {
    NoOthers,
    CurrentRow,
    Group,
    Ties,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinaryOp {
    And,
    Or,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Concat,
    BitAnd,
    BitOr,
    BitXor,
    Shl,
    Shr,
    Power,
}

impl Expr {
    pub fn is_aggregate(&self) -> bool {
        match self {
            Expr::Func { name, .. } => is_aggregate_name(name),
            Expr::Unary { expr, .. } => expr.is_aggregate(),
            Expr::Binary { left, right, .. } => left.is_aggregate() || right.is_aggregate(),
            Expr::IsNull { expr, .. } => expr.is_aggregate(),
            Expr::IsDistinct { expr, other, .. } => expr.is_aggregate() || other.is_aggregate(),
            Expr::IsBool { expr, .. } => expr.is_aggregate(),
            Expr::AnyAll { expr, array, .. } => expr.is_aggregate() || array.is_aggregate(),
            Expr::Subscript { expr, index } => expr.is_aggregate() || index.is_aggregate(),
            Expr::JsonOp { expr, .. } => expr.is_aggregate(),
            Expr::Cast { expr, .. } => expr.is_aggregate(),
            Expr::Collate { expr, .. } | Expr::AtTimeZone { expr, .. } => expr.is_aggregate(),
            Expr::Case {
                operand,
                whens,
                else_,
            } => {
                operand
                    .as_deref()
                    .map(|e| e.is_aggregate())
                    .unwrap_or(false)
                    || whens
                        .iter()
                        .any(|(a, b)| a.is_aggregate() || b.is_aggregate())
                    || else_.as_deref().map(|e| e.is_aggregate()).unwrap_or(false)
            }
            // A window function (even SUM(..) OVER ..) is evaluated after
            // grouping, never as a group aggregate.
            Expr::Window { .. } => false,
            _ => false,
        }
    }
    /// Collect (qualifier, column) references.
    pub fn column_refs(&self, out: &mut Vec<(Option<String>, String)>) {
        match self {
            Expr::Column { qualifier, name } => out.push((qualifier.clone(), name.clone())),
            Expr::Unary { expr, .. } => expr.column_refs(out),
            Expr::Binary { left, right, .. } => {
                left.column_refs(out);
                right.column_refs(out);
            }
            Expr::IsNull { expr, .. } => expr.column_refs(out),
            Expr::In { expr, list, .. } => {
                expr.column_refs(out);
                for e in list {
                    e.column_refs(out);
                }
            }
            Expr::Like { expr, pattern, .. } => {
                expr.column_refs(out);
                pattern.column_refs(out);
            }
            Expr::IsDistinct { expr, other, .. } => {
                expr.column_refs(out);
                other.column_refs(out);
            }
            Expr::IsBool { expr, .. } => expr.column_refs(out),
            Expr::AnyAll { expr, array, .. } => {
                expr.column_refs(out);
                array.column_refs(out);
            }
            Expr::Subscript { expr, index } => {
                expr.column_refs(out);
                index.column_refs(out);
            }
            Expr::Between { expr, lo, hi, .. } => {
                expr.column_refs(out);
                lo.column_refs(out);
                hi.column_refs(out);
            }
            Expr::Func {
                args,
                filter,
                agg_order,
                ..
            } => {
                for a in args {
                    a.column_refs(out);
                }
                if let Some(f) = filter {
                    f.column_refs(out);
                }
                for (a, _, _) in agg_order {
                    a.column_refs(out);
                }
            }
            Expr::JsonOp { expr, path, .. } => {
                expr.column_refs(out);
                path.column_refs(out);
            }
            Expr::Cast { expr, .. } => expr.column_refs(out),
            Expr::Collate { expr, .. } | Expr::AtTimeZone { expr, .. } => expr.column_refs(out),
            Expr::Window {
                args,
                partition_by,
                order_by,
                frame,
                ..
            } => {
                for a in args {
                    a.column_refs(out);
                }
                for a in partition_by {
                    a.column_refs(out);
                }
                for (a, _, _) in order_by {
                    a.column_refs(out);
                }
                if let Some(frame) = frame {
                    for bound in [&frame.start, &frame.end] {
                        match bound {
                            FrameBound::Preceding(e) | FrameBound::Following(e) => {
                                e.column_refs(out)
                            }
                            _ => {}
                        }
                    }
                }
            }
            Expr::ArrayLiteral(items) => {
                for a in items {
                    a.column_refs(out);
                }
            }
            Expr::Case {
                operand,
                whens,
                else_,
            } => {
                if let Some(e) = operand {
                    e.column_refs(out);
                }
                for (a, b) in whens {
                    a.column_refs(out);
                    b.column_refs(out);
                }
                if let Some(e) = else_ {
                    e.column_refs(out);
                }
            }
            Expr::InSubquery { expr, select, .. } => {
                expr.column_refs(out);
                select_column_refs(select, out);
            }
            Expr::Subquery(select) | Expr::Exists(select) => {
                select_column_refs(select, out);
            }
            Expr::Literal(_) | Expr::Param(_) | Expr::Default => {}
        }
    }
}

/// All column references inside a select (for projection pruning;
/// correlated references to outer tables are included).
pub fn select_column_refs(select: &SelectStmt, out: &mut Vec<(Option<String>, String)>) {
    for cte in &select.ctes {
        select_column_refs(&cte.select, out);
    }
    for proj in &select.projections {
        if let Projection::Expr(e, _) = proj {
            e.column_refs(out);
        }
    }
    for join in &select.joins {
        join.on.column_refs(out);
    }
    if let Some(w) = &select.where_ {
        w.column_refs(out);
    }
    for g in &select.group_by {
        g.column_refs(out);
    }
    if let Some(h) = &select.having {
        h.column_refs(out);
    }
    for (e, _, _) in &select.order_by {
        e.column_refs(out);
    }
    for (_, _, part) in &select.unions {
        select_column_refs(part, out);
    }
}

pub fn is_aggregate_name(name: &str) -> bool {
    matches!(
        name,
        "count"
            | "sum"
            | "avg"
            | "min"
            | "max"
            | "string_agg"
            | "array_agg"
            | "group_concat"
            | "bool_and"
            | "bool_or"
            | "every"
            | "stddev"
            | "stddev_pop"
            | "stddev_samp"
            | "variance"
            | "var_pop"
            | "var_samp"
            | "first_by"
            | "last_by"
    )
}

pub fn is_window_name(name: &str) -> bool {
    matches!(
        name,
        "row_number"
            | "rank"
            | "dense_rank"
            | "lag"
            | "lead"
            | "ntile"
            | "first_value"
            | "last_value"
            | "nth_value"
    ) || is_aggregate_name(name)
}

impl Expr {
    pub fn has_window(&self) -> bool {
        match self {
            Expr::Window { .. } => true,
            Expr::Unary { expr, .. } => expr.has_window(),
            Expr::Binary { left, right, .. } => left.has_window() || right.has_window(),
            Expr::IsNull { expr, .. } => expr.has_window(),
            Expr::In { expr, list, .. } => expr.has_window() || list.iter().any(|e| e.has_window()),
            Expr::Like { expr, pattern, .. } => expr.has_window() || pattern.has_window(),
            Expr::IsDistinct { expr, other, .. } => expr.has_window() || other.has_window(),
            Expr::IsBool { expr, .. } => expr.has_window(),
            Expr::AnyAll { expr, array, .. } => expr.has_window() || array.has_window(),
            Expr::Subscript { expr, index } => expr.has_window() || index.has_window(),
            Expr::Between { expr, lo, hi, .. } => {
                expr.has_window() || lo.has_window() || hi.has_window()
            }
            Expr::Func {
                args,
                filter,
                agg_order,
                ..
            } => {
                args.iter().any(|e| e.has_window())
                    || filter.as_deref().map(|e| e.has_window()).unwrap_or(false)
                    || agg_order.iter().any(|(e, _, _)| e.has_window())
            }
            Expr::JsonOp { expr, path, .. } => expr.has_window() || path.has_window(),
            Expr::Cast { expr, .. } => expr.has_window(),
            Expr::Collate { expr, .. } | Expr::AtTimeZone { expr, .. } => expr.has_window(),
            Expr::ArrayLiteral(items) => items.iter().any(|e| e.has_window()),
            Expr::Case {
                operand,
                whens,
                else_,
            } => {
                operand.as_deref().map(|e| e.has_window()).unwrap_or(false)
                    || whens.iter().any(|(a, b)| a.has_window() || b.has_window())
                    || else_.as_deref().map(|e| e.has_window()).unwrap_or(false)
            }
            _ => false,
        }
    }
}

#[derive(Debug, Clone)]
pub struct RefSpec {
    pub table: String,
    pub column: Option<String>,
    pub on_delete: FkAction,
    pub on_update: FkAction,
}

#[derive(Debug, Clone)]
pub struct ColumnSpec {
    pub name: String,
    pub ty: SqlType,
    pub nullable: bool,
    pub primary_key: bool,
    pub unique: bool,
    pub default: Option<Expr>,
    pub references: Option<RefSpec>,
    pub check: Option<(Option<String>, Expr)>,
    pub generated: Option<Expr>,
    pub identity: bool,
    pub identity_always: bool,
    /// Identity sequence options (START WITH / INCREMENT BY), honoured
    /// by adjusting the owned sequence at CREATE/ADD COLUMN time.
    pub identity_start: Option<i64>,
    pub identity_increment: Option<i64>,
}

#[derive(Debug, Clone)]
pub enum TableConstraint {
    PrimaryKey(Vec<String>),
    Unique(Vec<String>),
    ForeignKey {
        name: Option<String>,
        columns: Vec<String>,
        ref_table: String,
        ref_columns: Vec<String>,
        on_delete: FkAction,
        on_update: FkAction,
    },
    Check {
        name: Option<String>,
        expr: Expr,
    },
}

#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)] // ColumnSpec is the common case
pub enum AlterAction {
    AddColumn(ColumnSpec),
    RenameColumn {
        old: String,
        new: String,
    },
    DropColumn {
        name: String,
    },
    RenameTable {
        new: String,
    },
    /// ALTER TABLE t ALTER COLUMN c [SET DATA] TYPE <type> (Phase 4:
    /// identity kept, transform_required flagged in the new revision).
    ChangeColumnType {
        name: String,
        ty: SqlType,
    },
    AddConstraint(TableConstraint),
    DropConstraint {
        name: String,
        if_exists: bool,
    },
    SetNotNull {
        name: String,
    },
    DropNotNull {
        name: String,
    },
    SetDefault {
        name: String,
        default: Expr,
    },
    DropDefault {
        name: String,
    },
    /// ALTER TABLE t ENABLE/DISABLE ROW LEVEL SECURITY.
    SetRowLevelSecurity {
        enabled: bool,
    },
    /// ALTER TABLE t SET SCHEMA s.
    SetSchema {
        schema: String,
    },
}

#[derive(Debug, Clone)]
pub enum Projection {
    Star(Option<String>),
    Expr(Expr, Option<String>),
}

#[derive(Debug, Clone)]
pub struct TableRef {
    pub name: String,
    pub alias: String,
    /// FROM generate_series(..) / unnest(..): set-returning function args.
    pub func_args: Option<Vec<Expr>>,
    /// Column alias list: `FROM generate_series(1,5) AS t(x)`.
    pub column_aliases: Vec<String>,
}

impl TableRef {
    pub fn plain(name: String, alias: String) -> Self {
        TableRef {
            name,
            alias,
            func_args: None,
            column_aliases: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinKind {
    Inner,
    Left,
    Right,
    Full,
    Cross,
}

#[derive(Debug, Clone)]
pub struct Join {
    pub kind: JoinKind,
    pub table: TableRef,
    pub on: Expr,
    /// NATURAL JOIN: ON is derived from common column names at execution.
    pub natural: bool,
}

#[derive(Debug, Clone)]
pub struct Cte {
    pub name: String,
    /// Explicit output column names `WITH t(a, b) AS ..` (Phase C:
    /// honoured, previously parsed and ignored).
    pub columns: Option<Vec<String>>,
    pub select: SelectStmt,
    /// `WITH RECURSIVE` (Phase C).
    pub recursive: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetOp {
    Union,
    Intersect,
    Except,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockMode {
    Update,
    Share,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockWait {
    /// No-wait conflict error (engine-wide locking policy; documented).
    NoWait,
    SkipLocked,
}

#[derive(Debug, Clone)]
pub struct LockingClause {
    pub mode: LockMode,
    pub wait: LockWait,
    /// OF table names (validated against the FROM table).
    pub of: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct SelectStmt {
    pub ctes: Vec<Cte>,
    pub unions: Vec<(SetOp, bool, SelectStmt)>, // (op, all, part)
    pub distinct: bool,
    pub projections: Vec<Projection>,
    pub from: TableRef,
    pub joins: Vec<Join>,
    pub where_: Option<Expr>,
    pub group_by: Vec<Expr>,
    /// Expanded GROUPING SETS / CUBE / ROLLUP (None = plain GROUP BY).
    /// group_by holds the union of all set expressions for planning.
    pub grouping_sets: Option<Vec<Vec<Expr>>>,
    pub having: Option<Expr>,
    pub order_by: Vec<(Expr, bool, Option<bool>)>, // (expr, ascending)
    pub limit: Option<Expr>,
    pub offset: Option<Expr>,
    /// Phase D schema time-travel: `FROM t AS OF REVISION n`.
    pub as_of_revision: Option<u64>,
    /// Phase F row flashback: `FROM t AS OF TIMESTAMP '...'`.
    pub as_of_timestamp_micros: Option<i64>,
    /// SELECT .. FOR UPDATE / FOR SHARE [NOWAIT | SKIP LOCKED].
    pub locking: Option<LockingClause>,
}

#[derive(Debug, Clone)]
pub enum OnConflict {
    DoNothing {
        target: Option<Vec<String>>,
    },
    DoUpdate {
        target: Vec<String>,
        sets: Vec<(String, Expr)>,
        where_: Option<Expr>,
    },
}

/// CREATE PROCEDURE body: raw SQL text (`AS $$ .. $$`, parsed and
/// validated at creation) or already-parsed statements (`BEGIN .. END`).
#[derive(Debug, Clone)]
pub enum ProcedureBody {
    SqlText(String),
    Statements(Vec<Statement>),
}

#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)] // AST node; boxing every variant hurts ergonomics
pub enum Statement {
    CreateTable {
        name: String,
        if_not_exists: bool,
        columns: Vec<ColumnSpec>,
        constraints: Vec<TableConstraint>,
        partition_by: Option<(String, String)>,
        /// CREATE TEMP/TEMPORARY TABLE (session-scoped).
        temp: bool,
        /// ON COMMIT DROP for temp tables.
        on_commit_drop: bool,
    },
    CreateTableAs {
        name: String,
        if_not_exists: bool,
        temp: bool,
        on_commit_drop: bool,
        columns: Option<Vec<String>>,
        select: Box<SelectStmt>,
    },
    Truncate {
        tables: Vec<String>,
        restart_identity: bool,
        cascade: bool,
    },
    CreatePartition {
        name: String,
        parent: String,
        from: Option<Expr>,
        to: Option<Expr>,
        values: Vec<Expr>,
        default: bool,
    },
    DropTable {
        name: String,
        if_exists: bool,
    },
    AlterTable {
        name: String,
        action: AlterAction,
    },
    CreateIndex {
        name: String,
        table: String,
        columns: Vec<String>,
        unique: bool,
        if_not_exists: bool,
        predicate: Option<Expr>,
        expression: Option<Expr>,
        include: Vec<String>,
        /// Access method: None/btree, or vector|hnsw|ivfflat.
        method: Option<String>,
        /// WITH (key = value, ...) options (metric/lists/m/...).
        with_options: Vec<(String, String)>,
    },
    DropIndex {
        name: String,
        if_exists: bool,
    },
    Insert {
        table: String,
        columns: Option<Vec<String>>,
        rows: Vec<Vec<Expr>>,
        select: Option<Box<SelectStmt>>,
        returning: Option<Vec<Projection>>,
        on_conflict: Option<OnConflict>,
    },
    Select(Box<SelectStmt>),
    Update {
        table: String,
        alias: Option<String>,
        sets: Vec<(String, Expr)>,
        /// UPDATE .. FROM t2, .. (joined source rows).
        from: Vec<TableRef>,
        where_: Option<Expr>,
        returning: Option<Vec<Projection>>,
    },
    Delete {
        table: String,
        alias: Option<String>,
        /// DELETE .. USING t2, ..
        using: Vec<TableRef>,
        where_: Option<Expr>,
        returning: Option<Vec<Projection>>,
    },
    CreateView {
        name: String,
        replace: bool,
        if_not_exists: bool,
        select: Box<SelectStmt>,
    },
    DropView {
        name: String,
        if_exists: bool,
    },
    Vacuum {
        analyze: bool,
    },
    Begin {
        isolation: Option<Isolation>,
    },
    Commit,
    Rollback,
    SetIsolation(Isolation),
    Explain {
        analyze: bool,
        format_json: bool,
        /// Phase D plain-language EXPLAIN: `EXPLAIN AR|EN <stmt>`.
        lang: Option<String>,
        inner: Box<Statement>,
    },
    ShowTables,
    ShowTriggers,
    Describe(String),
    /// Phase B table/column permissions:
    /// `GRANT SELECT, INSERT (a,b) ON [TABLE] t TO user`
    Grant {
        privileges: Vec<(Privilege, Option<Vec<String>>)>,
        table: String,
        grantee: String,
    },
    Revoke {
        privileges: Vec<(Privilege, Option<Vec<String>>)>,
        table: String,
        grantee: String,
    },
    ShowGrants(Option<String>),
    /// Phase C row trigger:
    /// `CREATE TRIGGER name {BEFORE|AFTER} {INSERT|UPDATE|DELETE} ON t
    ///  FOR EACH ROW [WHEN (expr)] BEGIN stmt; .. END`
    CreateTrigger {
        name: String,
        replace: bool,
        timing: TriggerTiming,
        event: TriggerEvent,
        /// UPDATE OF column list (empty = unrestricted).
        update_columns: Vec<String>,
        table: String,
        for_each_statement: bool,
        when: Option<Expr>,
        /// Body statements, stored as SQL text in the catalog and
        /// re-parsed at fire time (NEW.col / OLD.col substituted).
        body: Vec<Statement>,
    },
    DropTrigger {
        name: String,
        if_exists: bool,
    },
    Savepoint(String),
    ReleaseSavepoint(String),
    RollbackToSavepoint(String),
    CreateSequence {
        name: String,
        replace: bool,
        if_not_exists: bool,
        start: i64,
        increment: i64,
        min_value: Option<i64>,
        max_value: Option<i64>,
        cycle: bool,
        cache: i64,
    },
    DropSequence {
        name: String,
        if_exists: bool,
    },
    AlterSequence {
        name: String,
        restart: Option<i64>,
        increment: Option<i64>,
    },
    Prepare {
        name: String,
        param_types: Vec<SqlType>,
        statement: Box<Statement>,
    },
    ExecutePrepared {
        name: String,
        params: Vec<Expr>,
    },
    Deallocate(String),
    DeclareCursor {
        name: String,
        select: Box<SelectStmt>,
    },
    FetchCursor {
        name: String,
        count: Option<usize>,
        all: bool,
    },
    CloseCursor(String),
    Copy {
        table: String,
        columns: Option<Vec<String>>,
        to: bool,
        path: String,
        format: String,
        header: bool,
        delimiter: Option<char>,
    },
    Analyze(Option<String>),
    SetConfig {
        name: String,
        value: Option<String>,
    },
    ShowConfig(String),
    CreateSchema {
        name: String,
        if_not_exists: bool,
    },
    DropSchema {
        name: String,
        if_exists: bool,
        cascade: bool,
    },
    ShowSchemas,
    /// CREATE POLICY name ON t [FOR command] [TO roles]
    /// [USING (expr)] [WITH CHECK (expr)].
    CreatePolicy {
        name: String,
        table: String,
        command: String,
        roles: Vec<String>,
        using: Option<Expr>,
        check: Option<Expr>,
    },
    DropPolicy {
        name: String,
        table: String,
        if_exists: bool,
    },
    ShowPolicies(Option<String>),
    CreateFunction {
        name: String,
        replace: bool,
        args: Vec<(String, SqlType)>,
        return_type: SqlType,
        body: String,
        volatility: String,
    },
    DropFunction {
        name: String,
        arg_types: Option<Vec<SqlType>>,
        if_exists: bool,
    },
    CreateProcedure {
        name: String,
        replace: bool,
        args: Vec<(String, SqlType)>,
        body: ProcedureBody,
    },
    DropProcedure {
        name: String,
        if_exists: bool,
    },
    Call {
        name: String,
        args: Vec<Expr>,
    },
    ShowFunctions,
    ShowStats(Option<String>),
    /// SHOW INDEXES [ON table] — index metadata from the catalog
    /// (added for ODBC SQLStatistics; one row per key column).
    ShowIndexes(Option<String>),
    /// SHOW FOREIGN KEYS [ON table] — FK metadata from the catalog
    /// (added for ODBC SQLForeignKeys; one row per key column).
    ShowForeignKeys(Option<String>),
    /// Only inside a trigger body: `SET NEW.col = expr` (BEFORE triggers).
    TriggerSetNew {
        column: String,
        expr: Expr,
    },
    /// Only inside a trigger body: `RETURN NULL|NEW|OLD`. RETURN NULL in
    /// a BEFORE row trigger skips the row operation; RETURN NEW/OLD
    /// proceeds. Any RETURN ends the body. In AFTER / statement-level
    /// triggers the value is ignored (Postgres semantics) but still
    /// ends the body.
    TriggerReturn {
        null: bool,
        /// true = RETURN NEW, false = RETURN OLD (ignored when null).
        new: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerTiming {
    Before,
    After,
}

impl TriggerTiming {
    pub fn as_str(&self) -> &'static str {
        match self {
            TriggerTiming::Before => "before",
            TriggerTiming::After => "after",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "before" => Some(TriggerTiming::Before),
            "after" => Some(TriggerTiming::After),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerEvent {
    Insert,
    Update,
    Delete,
}

impl TriggerEvent {
    pub fn as_str(&self) -> &'static str {
        match self {
            TriggerEvent::Insert => "insert",
            TriggerEvent::Update => "update",
            TriggerEvent::Delete => "delete",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "insert" => Some(TriggerEvent::Insert),
            "update" => Some(TriggerEvent::Update),
            "delete" => Some(TriggerEvent::Delete),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Privilege {
    Select,
    Insert,
    Update,
    Delete,
    All,
}

impl Privilege {
    pub fn as_str(&self) -> &'static str {
        match self {
            Privilege::Select => "SELECT",
            Privilege::Insert => "INSERT",
            Privilege::Update => "UPDATE",
            Privilege::Delete => "DELETE",
            Privilege::All => "ALL",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "select" => Some(Privilege::Select),
            "insert" => Some(Privilege::Insert),
            "update" => Some(Privilege::Update),
            "delete" => Some(Privilege::Delete),
            "all" => Some(Privilege::All),
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------
// Lexer
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
enum Token {
    Ident(String), // unquoted, folded to lowercase
    QuotedIdent(String),
    Number(String),
    Str(String),
    Param(Option<usize>), // None = ?, Some(n) = $n (1-based)
    Symbol(&'static str),
    Eof,
}

fn lex(sql: &str) -> Result<Vec<Token>> {
    let chars: Vec<char> = sql.chars().collect();
    let mut tokens = Vec::new();
    let mut i = 0;
    let syntax = |msg: &str| VaziError::new(ErrorCode::SyntaxError, msg.to_string());
    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        if c == '-' && chars.get(i + 1) == Some(&'-') {
            while i < chars.len() && chars[i] != '\n' {
                i += 1;
            }
            continue;
        }
        if c == '/' && chars.get(i + 1) == Some(&'*') {
            i += 2;
            while i + 1 < chars.len() && !(chars[i] == '*' && chars[i + 1] == '/') {
                i += 1;
            }
            i = (i + 2).min(chars.len());
            continue;
        }
        match c {
            '\'' => {
                i += 1;
                let mut s = String::new();
                loop {
                    if i >= chars.len() {
                        return Err(syntax("unterminated string literal"));
                    }
                    if chars[i] == '\'' {
                        if chars.get(i + 1) == Some(&'\'') {
                            s.push('\'');
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        s.push(chars[i]);
                        i += 1;
                    }
                }
                tokens.push(Token::Str(s));
            }
            '"' => {
                i += 1;
                let mut s = String::new();
                loop {
                    if i >= chars.len() {
                        return Err(syntax("unterminated quoted identifier"));
                    }
                    if chars[i] == '"' {
                        if chars.get(i + 1) == Some(&'"') {
                            s.push('"');
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        s.push(chars[i]);
                        i += 1;
                    }
                }
                tokens.push(Token::QuotedIdent(s));
            }
            '?' => {
                tokens.push(Token::Param(None));
                i += 1;
            }
            '$' => {
                // Dollar-quoted string: $$...$$ or $tag$...$tag$.
                // $1-style parameters have a digit right after '$'.
                if !chars.get(i + 1).is_some_and(|d| d.is_ascii_digit()) {
                    let mut j = i + 1;
                    while j < chars.len() && (chars[j].is_alphanumeric() || chars[j] == '_') {
                        j += 1;
                    }
                    if chars.get(j) == Some(&'$') {
                        let tag: String = chars[i..=j].iter().collect();
                        let body_start = j + 1;
                        let mut k = body_start;
                        let mut found = None;
                        while k + tag.len() <= chars.len() {
                            if chars[k..k + tag.len()].iter().collect::<String>() == tag {
                                found = Some(k);
                                break;
                            }
                            k += 1;
                        }
                        let end =
                            found.ok_or_else(|| syntax("unterminated dollar-quoted string"))?;
                        tokens.push(Token::Str(chars[body_start..end].iter().collect()));
                        i = end + tag.len();
                        continue;
                    }
                }
                i += 1;
                let start = i;
                while i < chars.len() && chars[i].is_ascii_digit() {
                    i += 1;
                }
                if start == i {
                    return Err(syntax("expected parameter number after $"));
                }
                let n: usize = chars[start..i]
                    .iter()
                    .collect::<String>()
                    .parse()
                    .map_err(|_| syntax("parameter number too large"))?;
                if n == 0 {
                    return Err(syntax("parameter numbering starts at $1"));
                }
                tokens.push(Token::Param(Some(n)));
            }
            '0'..='9' | '.'
                if c.is_ascii_digit() || chars.get(i + 1).is_some_and(|d| d.is_ascii_digit()) =>
            {
                let start = i;
                let mut seen_dot = false;
                while i < chars.len() {
                    let d = chars[i];
                    if d.is_ascii_digit() {
                        i += 1;
                    } else if d == '.' && !seen_dot {
                        seen_dot = true;
                        i += 1;
                    } else if (d == 'e' || d == 'E')
                        && chars
                            .get(i + 1)
                            .is_some_and(|n| n.is_ascii_digit() || *n == '-' || *n == '+')
                    {
                        i += 2;
                        while i < chars.len() && chars[i].is_ascii_digit() {
                            i += 1;
                        }
                        break;
                    } else {
                        break;
                    }
                }
                tokens.push(Token::Number(chars[start..i].iter().collect()));
            }
            '(' | ')' | ',' | ';' | '*' | '+' | '/' | '%' | '=' | '[' | ']' | '&' | '#' | '~'
            | '^' => {
                let sym: &'static str = match c {
                    '(' => "(",
                    ')' => ")",
                    ',' => ",",
                    ';' => ";",
                    '*' => "*",
                    '+' => "+",
                    '/' => "/",
                    '%' => "%",
                    '[' => "[",
                    ']' => "]",
                    '&' => "&",
                    '#' => "#",
                    '~' => "~",
                    '^' => "^",
                    _ => "=",
                };
                tokens.push(Token::Symbol(sym));
                i += 1;
            }
            '-' => {
                if chars.get(i + 1) == Some(&'>') {
                    if chars.get(i + 2) == Some(&'>') {
                        tokens.push(Token::Symbol("->>"));
                        i += 3;
                    } else {
                        tokens.push(Token::Symbol("->"));
                        i += 2;
                    }
                } else {
                    tokens.push(Token::Symbol("-"));
                    i += 1;
                }
            }
            ':' => {
                if chars.get(i + 1) == Some(&':') {
                    tokens.push(Token::Symbol("::"));
                    i += 2;
                } else {
                    return Err(syntax("unexpected character :"));
                }
            }
            '<' | '>' | '!' | '|' | '.' => {
                let two: String = chars[i..(i + 2).min(chars.len())].iter().collect();
                let (sym, len): (&'static str, usize) = match two.as_str() {
                    "<=" => ("<=", 2),
                    ">=" => (">=", 2),
                    "<>" => ("<>", 2),
                    "!=" => ("!=", 2),
                    "||" => ("||", 2),
                    "<<" => ("<<", 2),
                    ">>" => (">>", 2),
                    _ => match c {
                        '<' => ("<", 1),
                        '>' => (">", 1),
                        '.' => (".", 1),
                        '|' => ("|", 1),
                        _ => return Err(syntax(&format!("unexpected character {c}"))),
                    },
                };
                tokens.push(Token::Symbol(sym));
                i += len;
            }
            _ if c.is_alphabetic() || c == '_' => {
                let start = i;
                while i < chars.len() && (chars[i].is_alphanumeric() || chars[i] == '_') {
                    i += 1;
                }
                let word: String = chars[start..i].iter().collect();
                tokens.push(Token::Ident(word.to_lowercase()));
            }
            _ => return Err(syntax(&format!("unexpected character {c:?}"))),
        }
    }
    tokens.push(Token::Eof);
    Ok(tokens)
}

// ---------------------------------------------------------------------------
// Parser
// ---------------------------------------------------------------------------

pub struct Parser {
    tokens: Vec<Token>,
    pos: usize,
    next_param: usize,
    depth: usize,
}

/// Parse a standalone expression (stored CHECK constraints).
pub fn parse_expr_only(sql: &str) -> Result<Expr> {
    let mut parser = Parser {
        tokens: lex(sql)?,
        pos: 0,
        next_param: 0,
        depth: 0,
    };
    let expr = parser.parse_expr()?;
    if parser.peek() != &Token::Eof {
        return Err(parser.err("trailing tokens in expression"));
    }
    Ok(expr)
}

pub fn parse_all(sql: &str) -> Result<Vec<Statement>> {
    let mut parser = Parser {
        tokens: lex(sql)?,
        pos: 0,
        next_param: 0,
        depth: 0,
    };
    let mut out = Vec::new();
    loop {
        while parser.eat_symbol(";") {}
        if parser.peek() == &Token::Eof {
            break;
        }
        out.push(parser.parse_statement()?);
        if !parser.eat_symbol(";") && parser.peek() != &Token::Eof {
            return Err(parser.err("expected ; between statements"));
        }
    }
    if out.is_empty() {
        return Err(VaziError::new(ErrorCode::SyntaxError, "empty statement"));
    }
    Ok(out)
}

impl Parser {
    fn peek(&self) -> &Token {
        &self.tokens[self.pos.min(self.tokens.len() - 1)]
    }
    fn next(&mut self) -> Token {
        let t = self.peek().clone();
        if self.pos < self.tokens.len() - 1 {
            self.pos += 1;
        }
        t
    }
    fn err(&self, msg: &str) -> VaziError {
        VaziError::new(
            ErrorCode::SyntaxError,
            format!("{msg} (near {:?})", self.peek()),
        )
    }
    fn eat_symbol(&mut self, sym: &str) -> bool {
        if self.peek()
            == &Token::Symbol(match sym {
                "(" => "(",
                ")" => ")",
                "," => ",",
                ";" => ";",
                "*" => "*",
                "+" => "+",
                "-" => "-",
                "/" => "/",
                "%" => "%",
                "=" => "=",
                "<" => "<",
                ">" => ">",
                "<=" => "<=",
                ">=" => ">=",
                "<>" => "<>",
                "!=" => "!=",
                "||" => "||",
                "&" => "&",
                "|" => "|",
                "#" => "#",
                "~" => "~",
                "^" => "^",
                "<<" => "<<",
                ">>" => ">>",
                "." => ".",
                "[" => "[",
                "]" => "]",
                "->" => "->",
                "->>" => "->>",
                "::" => "::",
                _ => return false,
            })
        {
            self.next();
            true
        } else {
            false
        }
    }
    fn expect_symbol(&mut self, sym: &str) -> Result<()> {
        if self.eat_symbol(sym) {
            Ok(())
        } else {
            Err(self.err(&format!("expected {sym}")))
        }
    }
    fn eat_kw(&mut self, kw: &str) -> bool {
        if self.peek() == &Token::Ident(kw.to_string()) {
            self.next();
            true
        } else {
            false
        }
    }
    fn expect_kw(&mut self, kw: &str) -> Result<()> {
        if self.eat_kw(kw) {
            Ok(())
        } else {
            Err(self.err(&format!("expected {kw}")))
        }
    }
    fn peek_kw(&self, kw: &str) -> bool {
        self.peek() == &Token::Ident(kw.to_string())
    }
    fn ident(&mut self) -> Result<String> {
        match self.next() {
            Token::Ident(s) | Token::QuotedIdent(s) => Ok(s),
            _ => Err(self.err("expected identifier")),
        }
    }

    /// Possibly schema-qualified object name: `name` or `schema.name`,
    /// returned as one string (`schema.name`).
    fn qualified_ident(&mut self) -> Result<String> {
        let first = self.ident()?;
        if self.eat_symbol(".") {
            let second = self.ident()?;
            Ok(format!("{first}.{second}"))
        } else {
            Ok(first)
        }
    }

    fn parse_statement(&mut self) -> Result<Statement> {
        if self.eat_kw("create") {
            let replace = if self.eat_kw("or") {
                self.expect_kw("replace")?;
                true
            } else {
                false
            };
            let temp = self.eat_kw("temp") || self.eat_kw("temporary");
            if temp {
                if self.eat_kw("unlogged") {
                    return Err(self.err(
                        "UNLOGGED tables are not supported (durability would differ silently)",
                    ));
                }
                self.expect_kw("table")?;
                if replace {
                    return Err(self.err("CREATE OR REPLACE TEMP TABLE is not supported"));
                }
                return self.parse_create_table_temp(true);
            }
            if self.eat_kw("unlogged") {
                return Err(self
                    .err("UNLOGGED tables are not supported (durability would differ silently)"));
            }
            if self.eat_kw("table") {
                if replace {
                    return Err(self.err("CREATE OR REPLACE TABLE is not supported"));
                }
                return self.parse_create_table_temp(false);
            }
            if self.eat_kw("schema") {
                if replace {
                    return Err(self.err("CREATE OR REPLACE SCHEMA is not supported"));
                }
                let if_not_exists = self.parse_if_not_exists()?;
                let name = self.ident()?;
                // CREATE SCHEMA name AUTHORIZATION .. not supported.
                if self.peek_kw("authorization") {
                    return Err(self.err(
                        "CREATE SCHEMA AUTHORIZATION is not supported (schemas have no owner in Vazi)",
                    ));
                }
                return Ok(Statement::CreateSchema {
                    name,
                    if_not_exists,
                });
            }
            if self.eat_kw("policy") {
                if replace {
                    return Err(self.err(
                        "CREATE OR REPLACE POLICY is not supported; DROP POLICY then CREATE POLICY",
                    ));
                }
                return self.parse_create_policy();
            }
            if self.eat_kw("function") {
                return self.parse_create_function(replace);
            }
            if self.eat_kw("procedure") {
                return self.parse_create_procedure(replace);
            }
            if self.eat_kw("view") {
                let if_not_exists = self.parse_if_not_exists()?;
                let name = self.qualified_ident()?;
                self.expect_kw("as")?;
                let select = self.parse_select()?;
                return Ok(Statement::CreateView {
                    name,
                    replace,
                    if_not_exists,
                    select: Box::new(select),
                });
            }
            let unique = self.eat_kw("unique");
            if self.eat_kw("index") {
                return self.parse_create_index(unique);
            }
            if self.eat_kw("sequence") {
                return self.parse_create_sequence(replace);
            }
            if self.eat_kw("trigger") {
                return self.parse_create_trigger(replace);
            }
            return Err(self.err("expected TABLE, VIEW, INDEX, TRIGGER, SCHEMA, POLICY, FUNCTION or PROCEDURE after CREATE"));
        }
        if self.eat_kw("savepoint") {
            return Ok(Statement::Savepoint(self.ident()?));
        }
        if self.eat_kw("release") {
            self.eat_kw("savepoint");
            return Ok(Statement::ReleaseSavepoint(self.ident()?));
        }
        if self.eat_kw("analyze") {
            let table = if matches!(self.peek(), Token::Ident(_)) {
                Some(self.qualified_ident()?)
            } else {
                None
            };
            return Ok(Statement::Analyze(table));
        }
        if self.eat_kw("prepare") {
            let name = self.ident()?;
            // Declared parameter types are enforced at EXECUTE time
            // (count + coercion to each declared type).
            let mut param_types = Vec::new();
            if self.eat_symbol("(") {
                loop {
                    param_types.push(self.parse_type()?);
                    if !self.eat_symbol(",") {
                        break;
                    }
                }
                self.expect_symbol(")")?;
            }
            self.expect_kw("as")?;
            let statement = self.parse_statement()?;
            return Ok(Statement::Prepare {
                name,
                param_types,
                statement: Box::new(statement),
            });
        }
        if self.eat_kw("execute") {
            let name = self.ident()?;
            let mut params = Vec::new();
            if self.eat_symbol("(") {
                if !matches!(self.peek(), Token::Symbol(")")) {
                    loop {
                        params.push(self.parse_expr()?);
                        if !self.eat_symbol(",") {
                            break;
                        }
                    }
                }
                self.expect_symbol(")")?;
            }
            return Ok(Statement::ExecutePrepared { name, params });
        }
        if self.eat_kw("deallocate") {
            self.eat_kw("prepare");
            return Ok(Statement::Deallocate(self.ident()?));
        }
        if self.eat_kw("declare") {
            let name = self.ident()?;
            // Snapshot cursor: only options that match its real semantics
            // are accepted (INSENSITIVE / NO SCROLL / WITHOUT HOLD);
            // BINARY / SCROLL / SENSITIVE / WITH HOLD error explicitly
            // instead of being silently ignored.
            loop {
                if self.eat_kw("insensitive") {
                    continue;
                }
                if self.peek_kw("binary") || self.peek_kw("scroll") || self.peek_kw("sensitive") {
                    return Err(self.err(
                        "only INSENSITIVE NO SCROLL cursors are supported (snapshot cursor)",
                    ));
                }
                if self.eat_kw("no") {
                    self.expect_kw("scroll")?;
                    continue;
                }
                break;
            }
            self.expect_kw("cursor")?;
            if self.eat_kw("with") {
                return Err(self.err(
                    "WITH HOLD cursors are not supported (cursors close at transaction end)",
                ));
            }
            if self.eat_kw("without") {
                self.expect_kw("hold")?;
            }
            self.expect_kw("for")?;
            let select = self.parse_select()?;
            return Ok(Statement::DeclareCursor {
                name,
                select: Box::new(select),
            });
        }
        if self.eat_kw("fetch") || self.eat_kw("move") {
            if self.peek_kw("backward")
                || self.peek_kw("prior")
                || self.peek_kw("first")
                || self.peek_kw("last")
                || self.peek_kw("absolute")
                || self.peek_kw("relative")
            {
                return Err(self.err(
                    "only forward FETCH (NEXT / count / ALL) is supported on snapshot cursors",
                ));
            }
            self.eat_kw("forward");
            let mut count = None;
            let mut all = false;
            if self.eat_kw("all") {
                all = true;
            } else if self.eat_kw("next") {
                count = Some(1);
            } else if let Token::Number(n) = self.peek().clone() {
                self.next();
                count = Some(
                    n.parse::<usize>()
                        .map_err(|_| self.err("bad FETCH count"))?,
                );
            }
            self.eat_kw("from");
            self.eat_kw("in");
            let name = self.ident()?;
            return Ok(Statement::FetchCursor { name, count, all });
        }
        if self.eat_kw("close") {
            return Ok(Statement::CloseCursor(self.ident()?));
        }
        if self.eat_kw("copy") {
            let table = self.qualified_ident()?;
            let columns = if matches!(self.peek(), Token::Symbol("(")) {
                Some(self.parse_ident_list()?)
            } else {
                None
            };
            let to = if self.eat_kw("to") {
                true
            } else {
                self.expect_kw("from")?;
                false
            };
            let path = match self.next() {
                Token::Str(s) => s,
                _ => return Err(self.err("COPY needs a quoted file path")),
            };
            let mut format = "csv".to_string();
            let mut header = false;
            let mut delimiter = None;
            if self.eat_kw("with") {
                self.expect_symbol("(")?;
                loop {
                    if self.eat_kw("format") {
                        format = self.ident()?;
                    } else if self.eat_kw("header") {
                        header = true;
                        // HEADER true/false
                        if self.peek_kw("true") || self.peek_kw("false") {
                            header = self.eat_kw("true");
                            if !header {
                                self.eat_kw("false");
                            }
                        }
                    } else if self.eat_kw("delimiter") {
                        match self.next() {
                            Token::Str(s) => delimiter = s.chars().next(),
                            _ => return Err(self.err("DELIMITER needs a quoted character")),
                        }
                    } else {
                        return Err(self.err("unsupported COPY option"));
                    }
                    if !self.eat_symbol(",") {
                        break;
                    }
                }
                self.expect_symbol(")")?;
            }
            return Ok(Statement::Copy {
                table,
                columns,
                to,
                path,
                format,
                header,
                delimiter,
            });
        }
        if self.eat_kw("vacuum") {
            // Parenthesised options: ANALYZE honoured, FULL rejected.
            let mut analyze = false;
            if self.eat_symbol("(") {
                loop {
                    if self.eat_kw("analyze") {
                        analyze = true;
                    } else if self.peek_kw("full") {
                        return Err(self
                            .err("VACUUM FULL is not supported (plain VACUUM already compacts)"));
                    } else {
                        return Err(self.err("unsupported VACUUM option"));
                    }
                    if !self.eat_symbol(",") {
                        break;
                    }
                }
                self.expect_symbol(")")?;
            }
            if self.eat_kw("analyze") {
                analyze = true;
            }
            if self.peek_kw("full") {
                return Err(
                    self.err("VACUUM FULL is not supported (plain VACUUM already compacts)")
                );
            }
            return Ok(Statement::Vacuum { analyze });
        }
        if self.eat_kw("truncate") {
            self.eat_kw("table");
            let mut tables = vec![self.qualified_ident()?];
            while self.eat_symbol(",") {
                tables.push(self.qualified_ident()?);
            }
            let mut restart_identity = false;
            let mut cascade = false;
            loop {
                if self.eat_kw("restart") {
                    self.expect_kw("identity")?;
                    restart_identity = true;
                } else if self.eat_kw("continue") {
                    self.expect_kw("identity")?;
                    restart_identity = false;
                } else if self.eat_kw("cascade") {
                    cascade = true;
                } else if self.eat_kw("restrict") {
                    cascade = false;
                } else {
                    break;
                }
            }
            return Ok(Statement::Truncate {
                tables,
                restart_identity,
                cascade,
            });
        }
        if self.eat_kw("drop") {
            if self.eat_kw("schema") {
                let if_exists = self.parse_if_exists()?;
                let name = self.ident()?;
                let cascade = if self.eat_kw("cascade") {
                    true
                } else {
                    self.eat_kw("restrict");
                    false
                };
                return Ok(Statement::DropSchema {
                    name,
                    if_exists,
                    cascade,
                });
            }
            if self.eat_kw("policy") {
                let if_exists = self.parse_if_exists()?;
                let name = self.ident()?;
                self.expect_kw("on")?;
                let table = self.qualified_ident()?;
                return Ok(Statement::DropPolicy {
                    name,
                    table,
                    if_exists,
                });
            }
            if self.eat_kw("function") {
                let if_exists = self.parse_if_exists()?;
                let name = self.qualified_ident()?;
                let arg_types = if self.eat_symbol("(") {
                    let mut types = Vec::new();
                    if !matches!(self.peek(), Token::Symbol(")")) {
                        loop {
                            types.push(self.parse_type()?);
                            if !self.eat_symbol(",") {
                                break;
                            }
                        }
                    }
                    self.expect_symbol(")")?;
                    Some(types)
                } else {
                    None
                };
                if self.peek_kw("cascade") || self.peek_kw("restrict") {
                    return Err(self.err("DROP FUNCTION CASCADE/RESTRICT is not supported"));
                }
                return Ok(Statement::DropFunction {
                    name,
                    arg_types,
                    if_exists,
                });
            }
            if self.eat_kw("procedure") {
                let if_exists = self.parse_if_exists()?;
                let name = self.qualified_ident()?;
                // Optional argument-type list is accepted and ignored
                // only when it matches by count at execution? No:
                // procedures are unique by name, so accept and drop it.
                if self.eat_symbol("(") {
                    if !matches!(self.peek(), Token::Symbol(")")) {
                        loop {
                            let _ = self.parse_type()?;
                            if !self.eat_symbol(",") {
                                break;
                            }
                        }
                    }
                    self.expect_symbol(")")?;
                }
                return Ok(Statement::DropProcedure { name, if_exists });
            }
            if self.eat_kw("table") {
                let if_exists = self.parse_if_exists()?;
                let name = self.qualified_ident()?;
                return Ok(Statement::DropTable { name, if_exists });
            }
            if self.eat_kw("index") {
                let if_exists = self.parse_if_exists()?;
                let name = self.qualified_ident()?;
                return Ok(Statement::DropIndex { name, if_exists });
            }
            if self.eat_kw("view") {
                let if_exists = self.parse_if_exists()?;
                let name = self.qualified_ident()?;
                return Ok(Statement::DropView { name, if_exists });
            }
            if self.eat_kw("sequence") {
                let if_exists = self.parse_if_exists()?;
                let name = self.qualified_ident()?;
                return Ok(Statement::DropSequence { name, if_exists });
            }
            if self.eat_kw("trigger") {
                let if_exists = self.parse_if_exists()?;
                let name = self.ident()?;
                // Optional `ON table` (Postgres form) is accepted.
                if self.eat_kw("on") {
                    let _ = self.ident()?;
                }
                return Ok(Statement::DropTrigger { name, if_exists });
            }
            return Err(self.err("expected TABLE, INDEX, VIEW, TRIGGER, SCHEMA, POLICY, FUNCTION or PROCEDURE after DROP"));
        }
        if self.eat_kw("alter") {
            if self.eat_kw("sequence") {
                let name = self.qualified_ident()?;
                let mut restart = None;
                let mut increment = None;
                loop {
                    if self.eat_kw("restart") {
                        self.eat_kw("with");
                        restart = Some(self.signed_i64()?);
                    } else if self.eat_kw("increment") {
                        self.eat_kw("by");
                        increment = Some(self.signed_i64()?);
                    } else {
                        break;
                    }
                }
                return Ok(Statement::AlterSequence {
                    name,
                    restart,
                    increment,
                });
            }
            self.expect_kw("table")?;
            self.eat_kw("if");
            if self.peek_kw("exists") {
                return Err(self.err("ALTER TABLE IF EXISTS is not supported"));
            }
            let name = self.qualified_ident()?;
            if self.eat_kw("enable") || self.eat_kw("disable") {
                let enabled = self.tokens[self.pos - 1] == Token::Ident("enable".to_string());
                self.expect_kw("row")?;
                self.expect_kw("level")?;
                self.expect_kw("security")?;
                return Ok(Statement::AlterTable {
                    name,
                    action: AlterAction::SetRowLevelSecurity { enabled },
                });
            }
            if self.peek_kw("force") || self.peek_kw("no") {
                return Err(self.err(
                    "FORCE ROW LEVEL SECURITY is not supported (admin identity bypasses RLS; see docs/SECURITY_GUIDE.md)",
                ));
            }
            if self.eat_kw("set") {
                if self.eat_kw("schema") {
                    let schema = self.ident()?;
                    return Ok(Statement::AlterTable {
                        name,
                        action: AlterAction::SetSchema { schema },
                    });
                }
                return Err(self.err("expected SCHEMA after ALTER TABLE .. SET"));
            }
            if self.eat_kw("add") {
                if self.peek_kw("constraint")
                    || self.peek_kw("primary")
                    || self.peek_kw("unique")
                    || self.peek_kw("foreign")
                    || self.peek_kw("check")
                {
                    let constraint = self.parse_table_constraint()?;
                    return Ok(Statement::AlterTable {
                        name,
                        action: AlterAction::AddConstraint(constraint),
                    });
                }
                self.eat_kw("column");
                if self.peek_kw("if") {
                    return Err(self.err("ADD COLUMN IF NOT EXISTS is not supported"));
                }
                let col = self.parse_column_spec()?;
                return Ok(Statement::AlterTable {
                    name,
                    action: AlterAction::AddColumn(col),
                });
            }
            if self.eat_kw("rename") {
                if self.eat_kw("column") {
                    let old = self.ident()?;
                    self.expect_kw("to")?;
                    let new = self.ident()?;
                    return Ok(Statement::AlterTable {
                        name,
                        action: AlterAction::RenameColumn { old, new },
                    });
                }
                self.eat_kw("to");
                let new = self.ident()?;
                return Ok(Statement::AlterTable {
                    name,
                    action: AlterAction::RenameTable { new },
                });
            }
            if self.eat_kw("drop") {
                if self.eat_kw("constraint") {
                    let if_exists = self.parse_if_exists()?;
                    let cname = self.ident()?;
                    if self.peek_kw("cascade") || self.peek_kw("restrict") {
                        return Err(self.err("DROP CONSTRAINT CASCADE/RESTRICT is not supported"));
                    }
                    return Ok(Statement::AlterTable {
                        name,
                        action: AlterAction::DropConstraint {
                            name: cname,
                            if_exists,
                        },
                    });
                }
                self.eat_kw("column");
                if self.peek_kw("if") {
                    return Err(self.err("DROP COLUMN IF EXISTS is not supported"));
                }
                let col = self.ident()?;
                return Ok(Statement::AlterTable {
                    name,
                    action: AlterAction::DropColumn { name: col },
                });
            }
            if self.eat_kw("alter") {
                self.eat_kw("column");
                let col = self.ident()?;
                if self.eat_kw("set") {
                    if self.eat_kw("not") {
                        self.expect_kw("null")?;
                        return Ok(Statement::AlterTable {
                            name,
                            action: AlterAction::SetNotNull { name: col },
                        });
                    }
                    if self.eat_kw("default") {
                        let default = self.parse_primary()?;
                        return Ok(Statement::AlterTable {
                            name,
                            action: AlterAction::SetDefault { name: col, default },
                        });
                    }
                    self.eat_kw("data");
                    self.expect_kw("type")?;
                    let ty = self.parse_type()?;
                    return Ok(Statement::AlterTable {
                        name,
                        action: AlterAction::ChangeColumnType { name: col, ty },
                    });
                }
                if self.eat_kw("drop") {
                    if self.eat_kw("not") {
                        self.expect_kw("null")?;
                        return Ok(Statement::AlterTable {
                            name,
                            action: AlterAction::DropNotNull { name: col },
                        });
                    }
                    if self.eat_kw("default") {
                        return Ok(Statement::AlterTable {
                            name,
                            action: AlterAction::DropDefault { name: col },
                        });
                    }
                    return Err(self.err("expected NOT NULL or DEFAULT after ALTER COLUMN .. DROP"));
                }
                self.expect_kw("type")?;
                let ty = self.parse_type()?;
                return Ok(Statement::AlterTable {
                    name,
                    action: AlterAction::ChangeColumnType { name: col, ty },
                });
            }
            return Err(self.err("expected ADD/RENAME/DROP/ALTER after ALTER TABLE"));
        }
        if self.eat_kw("insert") {
            return self.parse_insert();
        }
        if self.peek_kw("select") || self.peek_kw("with") {
            return Ok(Statement::Select(Box::new(self.parse_select()?)));
        }
        if self.eat_kw("update") {
            self.eat_kw("only");
            let table = self.qualified_ident()?;
            let alias = self.parse_optional_alias(&["set"])?;
            self.expect_kw("set")?;
            let mut sets = Vec::new();
            loop {
                // SET (a, b) = (1, 2) row assignment.
                if self.eat_symbol("(") {
                    let mut cols = Vec::new();
                    loop {
                        cols.push(self.ident()?);
                        if !self.eat_symbol(",") {
                            break;
                        }
                    }
                    self.expect_symbol(")")?;
                    self.expect_symbol("=")?;
                    self.expect_symbol("(")?;
                    let mut exprs = Vec::new();
                    loop {
                        exprs.push(self.parse_expr()?);
                        if !self.eat_symbol(",") {
                            break;
                        }
                    }
                    self.expect_symbol(")")?;
                    if cols.len() != exprs.len() {
                        return Err(self.err("SET column/expression count mismatch"));
                    }
                    sets.extend(cols.into_iter().zip(exprs));
                } else {
                    let col = self.ident()?;
                    self.expect_symbol("=")?;
                    let expr = if self.eat_kw("default") {
                        Expr::Default
                    } else {
                        self.parse_expr()?
                    };
                    sets.push((col, expr));
                }
                if !self.eat_symbol(",") {
                    break;
                }
            }
            let mut from = Vec::new();
            let mut extra_where: Vec<Expr> = Vec::new();
            if self.eat_kw("from") {
                self.parse_from_list(&mut from, &mut extra_where)?;
            }
            let mut where_ = if self.eat_kw("where") {
                Some(self.parse_expr()?)
            } else {
                None
            };
            for extra in extra_where {
                where_ = Some(match where_ {
                    Some(w) => Expr::Binary {
                        op: BinaryOp::And,
                        left: Box::new(w),
                        right: Box::new(extra),
                    },
                    None => extra,
                });
            }
            let returning = self.parse_returning()?;
            return Ok(Statement::Update {
                table,
                alias,
                sets,
                from,
                where_,
                returning,
            });
        }
        if self.eat_kw("delete") {
            self.expect_kw("from")?;
            self.eat_kw("only");
            let table = self.qualified_ident()?;
            let alias = self.parse_optional_alias(&["using", "where", "returning"])?;
            let mut using = Vec::new();
            let mut extra_where: Vec<Expr> = Vec::new();
            if self.eat_kw("using") {
                self.parse_from_list(&mut using, &mut extra_where)?;
            }
            let mut where_ = if self.eat_kw("where") {
                Some(self.parse_expr()?)
            } else {
                None
            };
            for extra in extra_where {
                where_ = Some(match where_ {
                    Some(w) => Expr::Binary {
                        op: BinaryOp::And,
                        left: Box::new(w),
                        right: Box::new(extra),
                    },
                    None => extra,
                });
            }
            let returning = self.parse_returning()?;
            return Ok(Statement::Delete {
                table,
                alias,
                using,
                where_,
                returning,
            });
        }
        if self.eat_kw("begin") || (self.eat_kw("start") && self.eat_kw("transaction")) {
            self.eat_kw("transaction");
            self.eat_kw("work");
            let isolation = if self.eat_kw("isolation") {
                self.expect_kw("level")?;
                Some(self.parse_isolation()?)
            } else {
                None
            };
            return Ok(Statement::Begin { isolation });
        }
        if self.eat_kw("commit") {
            self.eat_kw("transaction");
            self.eat_kw("work");
            return Ok(Statement::Commit);
        }
        if self.eat_kw("rollback") {
            self.eat_kw("transaction");
            self.eat_kw("work");
            if self.eat_kw("to") {
                self.eat_kw("savepoint");
                return Ok(Statement::RollbackToSavepoint(self.ident()?));
            }
            return Ok(Statement::Rollback);
        }
        if self.eat_kw("set") {
            if self.eat_kw("transaction") {
                if self.eat_kw("isolation") {
                    self.expect_kw("level")?;
                    return Ok(Statement::SetIsolation(self.parse_isolation()?));
                }
                return Err(self.err("expected ISOLATION LEVEL after SET TRANSACTION"));
            }
            if self.peek_kw("local") {
                return Err(self.err(
                    "SET LOCAL is not supported (settings are session-scoped); use plain SET",
                ));
            }
            self.eat_kw("session");
            let name = self.ident()?;
            let value = if self.eat_symbol("=") || self.eat_kw("to") {
                match self.next() {
                    Token::Str(s) | Token::Ident(s) | Token::Number(s) => Some(s),
                    _ => return Err(self.err("expected SET value")),
                }
            } else {
                None
            };
            return Ok(Statement::SetConfig { name, value });
        }
        if self.eat_kw("explain") {
            let mut format_json = false;
            let mut analyze_option = false;
            if self.eat_symbol("(") {
                loop {
                    if self.eat_kw("analyze") {
                        analyze_option = !self.eat_kw("false");
                        self.eat_kw("true");
                    } else if self.eat_kw("format") {
                        if self.eat_kw("json") {
                            format_json = true;
                        } else if self.eat_kw("text") {
                            format_json = false;
                        } else {
                            return Err(self.err("EXPLAIN FORMAT only supports TEXT and JSON"));
                        }
                    } else if self.peek_kw("costs")
                        || self.peek_kw("verbose")
                        || self.peek_kw("buffers")
                    {
                        // Only an explicit `false` is honoured (it is the
                        // real behaviour); requesting the option errors
                        // instead of being silently ignored.
                        let opt = self.ident()?;
                        if self.eat_kw("false") {
                            // no-op, matches actual output
                        } else {
                            self.eat_kw("true");
                            return Err(self.err(&format!(
                                "EXPLAIN option {} is not supported",
                                opt.to_uppercase()
                            )));
                        }
                    } else {
                        return Err(self.err("unsupported EXPLAIN option"));
                    }
                    if !self.eat_symbol(",") {
                        break;
                    }
                }
                self.expect_symbol(")")?;
            }
            if self.eat_kw("json") {
                format_json = true;
            }
            let analyze = analyze_option || self.eat_kw("analyze");
            // Phase D: EXPLAIN AR|EN|ARABIC|ENGLISH <stmt> adds a
            // plain-language explanation in that language.
            let lang = if self.eat_kw("ar") || self.eat_kw("arabic") {
                Some("ar".to_string())
            } else if self.eat_kw("en") || self.eat_kw("english") {
                Some("en".to_string())
            } else {
                None
            };
            let inner = self.parse_statement()?;
            return Ok(Statement::Explain {
                analyze,
                format_json,
                lang,
                inner: Box::new(inner),
            });
        }
        if self.eat_kw("show") {
            if self.eat_kw("grants") {
                let user = if self.eat_kw("for") {
                    Some(self.ident()?)
                } else {
                    None
                };
                return Ok(Statement::ShowGrants(user));
            }
            if self.eat_kw("triggers") {
                return Ok(Statement::ShowTriggers);
            }
            if self.eat_kw("tables") {
                return Ok(Statement::ShowTables);
            }
            if self.eat_kw("schemas") {
                return Ok(Statement::ShowSchemas);
            }
            if self.eat_kw("policies") {
                let table = if self.eat_kw("on") {
                    Some(self.qualified_ident()?)
                } else {
                    None
                };
                return Ok(Statement::ShowPolicies(table));
            }
            if self.eat_kw("functions") {
                return Ok(Statement::ShowFunctions);
            }
            if self.eat_kw("indexes") {
                let table = if self.eat_kw("on") || matches!(self.peek(), Token::Ident(_)) {
                    Some(self.qualified_ident()?)
                } else {
                    None
                };
                return Ok(Statement::ShowIndexes(table));
            }
            if self.eat_kw("foreign") {
                self.expect_kw("keys")?;
                let table = if self.eat_kw("on") || matches!(self.peek(), Token::Ident(_)) {
                    Some(self.qualified_ident()?)
                } else {
                    None
                };
                return Ok(Statement::ShowForeignKeys(table));
            }
            if self.eat_kw("stats") {
                let table = if matches!(self.peek(), Token::Ident(_)) {
                    Some(self.qualified_ident()?)
                } else {
                    None
                };
                return Ok(Statement::ShowStats(table));
            }
            let name = self.ident()?;
            return Ok(Statement::ShowConfig(name));
        }
        if self.peek_kw("grant") || self.peek_kw("revoke") {
            return self.parse_grant_revoke();
        }
        if self.eat_kw("call") {
            let name = self.qualified_ident()?;
            self.expect_symbol("(")?;
            let mut args = Vec::new();
            if !matches!(self.peek(), Token::Symbol(")")) {
                loop {
                    args.push(self.parse_expr()?);
                    if !self.eat_symbol(",") {
                        break;
                    }
                }
            }
            self.expect_symbol(")")?;
            return Ok(Statement::Call { name, args });
        }
        if self.eat_kw("describe") || self.eat_kw("desc") {
            let name = self.qualified_ident()?;
            return Ok(Statement::Describe(name));
        }
        Err(self.err("unsupported statement"))
    }

    fn parse_optional_alias(&mut self, stop: &[&str]) -> Result<Option<String>> {
        if self.eat_kw("as") {
            return Ok(Some(self.ident()?));
        }
        if let Token::Ident(s) = self.peek().clone() {
            if !stop.contains(&s.as_str()) {
                self.next();
                return Ok(Some(s));
            }
        }
        Ok(None)
    }

    /// Comma-separated table refs with optional JOIN .. ON (ON conditions
    /// are returned as extra WHERE conjuncts; inner joins only here).
    fn parse_from_list(
        &mut self,
        out: &mut Vec<TableRef>,
        extra_where: &mut Vec<Expr>,
    ) -> Result<()> {
        loop {
            out.push(self.parse_table_ref()?);
            loop {
                if self.eat_kw("join") || (self.eat_kw("inner") && self.eat_kw("join")) {
                    out.push(self.parse_table_ref()?);
                    self.expect_kw("on")?;
                    extra_where.push(self.parse_expr()?);
                } else if self.peek_kw("left")
                    || self.peek_kw("right")
                    || self.peek_kw("full")
                    || self.peek_kw("cross")
                {
                    return Err(self
                        .err("outer/cross joins are not supported in UPDATE FROM / DELETE USING"));
                } else {
                    break;
                }
            }
            if !self.eat_symbol(",") {
                break;
            }
        }
        Ok(())
    }

    fn parse_grant_revoke(&mut self) -> Result<Statement> {
        let is_grant = self.eat_kw("grant");
        if !is_grant {
            self.expect_kw("revoke")?;
        }
        let mut privileges = Vec::new();
        loop {
            let name = self.ident()?;
            let privilege = Privilege::parse(&name).ok_or_else(|| {
                self.err("expected SELECT, INSERT, UPDATE, DELETE or ALL PRIVILEGES")
            })?;
            if privilege == Privilege::All {
                self.eat_kw("privileges");
            }
            let columns = if self.peek() == &Token::Symbol("(") {
                Some(self.parse_ident_list()?)
            } else {
                None
            };
            privileges.push((privilege, columns));
            if !self.eat_symbol(",") {
                break;
            }
        }
        self.expect_kw("on")?;
        self.eat_kw("table");
        let table = if self.eat_kw("all") {
            self.expect_kw("tables")?;
            "*".to_string()
        } else if self.eat_symbol("*") {
            "*".to_string()
        } else {
            self.qualified_ident()?
        };
        if is_grant {
            self.expect_kw("to")?;
        } else {
            self.expect_kw("from")?;
        }
        let grantee = self.ident()?;
        if is_grant {
            Ok(Statement::Grant {
                privileges,
                table,
                grantee,
            })
        } else {
            Ok(Statement::Revoke {
                privileges,
                table,
                grantee,
            })
        }
    }

    fn parse_projection_list(&mut self) -> Result<Vec<Projection>> {
        let mut projections = Vec::new();
        loop {
            if self.eat_symbol("*") {
                projections.push(Projection::Star(None));
            } else if let Token::Ident(s) = self.peek().clone() {
                let save = self.pos;
                self.next();
                if self.eat_symbol(".") && self.eat_symbol("*") {
                    projections.push(Projection::Star(Some(s)));
                } else {
                    self.pos = save;
                    projections.push(self.parse_projection()?);
                }
            } else {
                projections.push(self.parse_projection()?);
            }
            if !self.eat_symbol(",") {
                break;
            }
        }
        Ok(projections)
    }

    fn parse_returning(&mut self) -> Result<Option<Vec<Projection>>> {
        if self.eat_kw("returning") {
            Ok(Some(self.parse_projection_list()?))
        } else {
            Ok(None)
        }
    }

    fn parse_ident_list(&mut self) -> Result<Vec<String>> {
        self.expect_symbol("(")?;
        let mut cols = Vec::new();
        loop {
            cols.push(self.ident()?);
            if !self.eat_symbol(",") {
                break;
            }
        }
        self.expect_symbol(")")?;
        Ok(cols)
    }

    fn parse_fk_action(&mut self) -> Result<FkAction> {
        if self.eat_kw("cascade") {
            Ok(FkAction::Cascade)
        } else if self.eat_kw("restrict") {
            Ok(FkAction::Restrict)
        } else if self.eat_kw("no") {
            self.expect_kw("action")?;
            Ok(FkAction::Restrict)
        } else if self.eat_kw("set") {
            if self.eat_kw("null") {
                Ok(FkAction::SetNull)
            } else if self.eat_kw("default") {
                Ok(FkAction::SetDefault)
            } else {
                Err(self.err("expected SET NULL or SET DEFAULT for FK action"))
            }
        } else {
            Err(self.err("expected CASCADE, RESTRICT, NO ACTION, SET NULL or SET DEFAULT"))
        }
    }

    fn parse_fk_actions(&mut self) -> Result<(FkAction, FkAction)> {
        let (mut on_delete, mut on_update) = (FkAction::Restrict, FkAction::Restrict);
        while self.eat_kw("on") {
            if self.eat_kw("delete") {
                on_delete = self.parse_fk_action()?;
            } else if self.eat_kw("update") {
                on_update = self.parse_fk_action()?;
            } else {
                return Err(self.err("expected DELETE or UPDATE after ON"));
            }
        }
        Ok((on_delete, on_update))
    }

    fn parse_if_exists(&mut self) -> Result<bool> {
        if self.eat_kw("if") {
            self.expect_kw("exists")?;
            Ok(true)
        } else {
            Ok(false)
        }
    }
    fn parse_if_not_exists(&mut self) -> Result<bool> {
        if self.eat_kw("if") {
            self.expect_kw("not")?;
            self.expect_kw("exists")?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn parse_isolation(&mut self) -> Result<Isolation> {
        if self.eat_kw("read") {
            if self.eat_kw("committed") {
                return Ok(Isolation::ReadCommitted);
            }
            return Err(self.err("READ UNCOMMITTED is not supported (no dirty reads in VAZI)"));
        }
        if self.eat_kw("repeatable") {
            self.expect_kw("read")?;
            return Ok(Isolation::RepeatableRead);
        }
        if self.eat_kw("serializable") {
            return Ok(Isolation::Serializable);
        }
        Err(self.err("expected isolation level"))
    }

    fn signed_i64(&mut self) -> Result<i64> {
        let neg = self.eat_symbol("-");
        match self.next() {
            Token::Number(n) => {
                let v: i64 = n.parse().map_err(|_| self.err("expected integer"))?;
                Ok(if neg { -v } else { v })
            }
            _ => Err(self.err("expected integer")),
        }
    }

    fn parse_create_sequence(&mut self, replace: bool) -> Result<Statement> {
        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.qualified_ident()?;
        let mut start = 1i64;
        let mut increment = 1i64;
        let mut min_value = None;
        let mut max_value = None;
        let mut cycle = false;
        let mut cache = 1i64;
        loop {
            if self.eat_kw("start") {
                self.eat_kw("with");
                start = self.signed_i64()?;
            } else if self.eat_kw("increment") {
                self.eat_kw("by");
                increment = self.signed_i64()?;
            } else if self.eat_kw("minvalue") {
                min_value = Some(self.signed_i64()?);
            } else if self.eat_kw("maxvalue") {
                max_value = Some(self.signed_i64()?);
            } else if self.eat_kw("no") {
                if self.eat_kw("minvalue") {
                    min_value = None;
                } else if self.eat_kw("maxvalue") {
                    max_value = None;
                } else if self.eat_kw("cycle") {
                    cycle = false;
                } else {
                    return Err(self.err("expected MINVALUE, MAXVALUE or CYCLE after NO"));
                }
            } else if self.eat_kw("cycle") {
                cycle = true;
            } else if self.eat_kw("cache") {
                cache = self.signed_i64()?;
            } else if self.eat_kw("as") {
                // Sequence value type: only integer types are real here.
                match self.parse_type()? {
                    SqlType::Int16 | SqlType::Int32 | SqlType::Int64 => {}
                    other => {
                        return Err(self.err(&format!(
                            "sequence type {} is not supported (integer sequences only)",
                            other.display()
                        )))
                    }
                }
            } else if self.peek_kw("owned") {
                return Err(
                    self.err("CREATE SEQUENCE OWNED BY is not supported; use an identity column")
                );
            } else {
                break;
            }
        }
        if replace && if_not_exists {
            return Err(self.err("CREATE OR REPLACE SEQUENCE cannot use IF NOT EXISTS"));
        }
        Ok(Statement::CreateSequence {
            name,
            replace,
            if_not_exists,
            start,
            increment,
            min_value,
            max_value,
            cycle,
            cache,
        })
    }

    fn parse_on_commit(&mut self, temp: bool) -> Result<bool> {
        if self.eat_kw("on") {
            self.expect_kw("commit")?;
            if !temp {
                return Err(self.err("ON COMMIT only applies to TEMP tables"));
            }
            if self.eat_kw("drop") {
                return Ok(true);
            }
            if self.eat_kw("preserve") {
                self.expect_kw("rows")?;
                return Ok(false);
            }
            if self.eat_kw("delete") {
                self.expect_kw("rows")?;
                return Err(
                    self.err("ON COMMIT DELETE ROWS is not supported (use DROP or PRESERVE ROWS)")
                );
            }
            return Err(self.err("expected DROP or PRESERVE ROWS after ON COMMIT"));
        }
        Ok(false)
    }

    /// One table constraint (also used by ALTER TABLE ADD CONSTRAINT).
    fn parse_table_constraint(&mut self) -> Result<TableConstraint> {
        let constraint_name = if self.eat_kw("constraint") {
            Some(self.ident()?)
        } else {
            None
        };
        if self.eat_kw("primary") {
            self.expect_kw("key")?;
            let cols = self.parse_ident_list()?;
            if constraint_name.is_some() {
                return Err(self
                    .err("named PRIMARY KEY constraints are not supported (name would be lost)"));
            }
            return Ok(TableConstraint::PrimaryKey(cols));
        }
        if self.eat_kw("unique") {
            let cols = self.parse_ident_list()?;
            if constraint_name.is_some() {
                return Err(
                    self.err("named UNIQUE constraints are not supported (name would be lost)")
                );
            }
            return Ok(TableConstraint::Unique(cols));
        }
        if self.eat_kw("foreign") {
            self.expect_kw("key")?;
            let cols = self.parse_ident_list()?;
            self.expect_kw("references")?;
            let ref_table = self.qualified_ident()?;
            let ref_columns = if matches!(self.peek(), Token::Symbol("(")) {
                self.parse_ident_list()?
            } else {
                Vec::new()
            };
            let (on_delete, on_update) = self.parse_fk_actions()?;
            return Ok(TableConstraint::ForeignKey {
                name: constraint_name,
                columns: cols,
                ref_table,
                ref_columns,
                on_delete,
                on_update,
            });
        }
        if self.eat_kw("check") {
            self.expect_symbol("(")?;
            let expr = self.parse_expr()?;
            self.expect_symbol(")")?;
            return Ok(TableConstraint::Check {
                name: constraint_name,
                expr,
            });
        }
        Err(self.err("expected PRIMARY KEY, UNIQUE, FOREIGN KEY or CHECK constraint"))
    }

    fn parse_create_table_temp(&mut self, temp: bool) -> Result<Statement> {
        let if_not_exists = self.parse_if_not_exists()?;
        let name = if temp {
            self.ident()?
        } else {
            self.qualified_ident()?
        };
        // CREATE TABLE t [(cols)] AS SELECT .. / CREATE TABLE t AS TABLE u
        let ctas_columns = if matches!(self.peek(), Token::Symbol("("))
            && self
                .tokens
                .get(self.pos + 1)
                .map(|t| matches!(t, Token::Ident(_)))
                .unwrap_or(false)
        {
            // Ambiguous with column definitions: only a column-name list
            // when followed by AS. Look ahead for `) AS`.
            let mut depth = 0i32;
            let mut j = self.pos;
            let mut is_ctas = false;
            while j < self.tokens.len() {
                match &self.tokens[j] {
                    Token::Symbol("(") => depth += 1,
                    Token::Symbol(")") => {
                        depth -= 1;
                        if depth == 0 {
                            is_ctas = self
                                .tokens
                                .get(j + 1)
                                .map(|t| t == &Token::Ident("as".to_string()))
                                .unwrap_or(false);
                            break;
                        }
                    }
                    Token::Eof => break,
                    _ => {}
                }
                j += 1;
            }
            if is_ctas {
                Some(self.parse_ident_list()?)
            } else {
                None
            }
        } else {
            None
        };
        if ctas_columns.is_some() || self.peek_kw("as") {
            self.expect_kw("as")?;
            let select = if self.eat_kw("table") {
                let t = self.qualified_ident()?;
                SelectStmt {
                    ctes: Vec::new(),
                    unions: Vec::new(),
                    distinct: false,
                    projections: vec![Projection::Star(None)],
                    from: TableRef::plain(t.clone(), t),
                    joins: Vec::new(),
                    where_: None,
                    group_by: Vec::new(),
                    grouping_sets: None,
                    having: None,
                    order_by: Vec::new(),
                    limit: None,
                    offset: None,
                    as_of_revision: None,
                    as_of_timestamp_micros: None,
                    locking: None,
                }
            } else {
                self.parse_select()?
            };
            let on_commit_drop = self.parse_on_commit(temp)?;
            return Ok(Statement::CreateTableAs {
                name,
                if_not_exists,
                temp,
                on_commit_drop,
                columns: ctas_columns,
                select: Box::new(select),
            });
        }
        // CREATE TABLE child PARTITION OF parent FOR VALUES ...
        if self.peek_kw("partition") && temp {
            return Err(self.err("TEMP partitioned tables are not supported"));
        }
        if self.eat_kw("partition") {
            self.expect_kw("of")?;
            let parent = self.qualified_ident()?;
            let mut from = None;
            let mut to = None;
            let mut values = Vec::new();
            let mut default = false;
            if self.eat_kw("default") {
                default = true;
            } else {
                self.expect_kw("for")?;
                self.expect_kw("values")?;
                if self.eat_kw("from") {
                    self.expect_symbol("(")?;
                    from = Some(self.parse_expr()?);
                    self.expect_symbol(")")?;
                    self.expect_kw("to")?;
                    self.expect_symbol("(")?;
                    to = Some(self.parse_expr()?);
                    self.expect_symbol(")")?;
                } else if self.eat_kw("in") {
                    self.expect_symbol("(")?;
                    loop {
                        values.push(self.parse_expr()?);
                        if !self.eat_symbol(",") {
                            break;
                        }
                    }
                    self.expect_symbol(")")?;
                } else {
                    return Err(self.err("expected FROM (..) TO (..) or IN (..) after FOR VALUES"));
                }
            }
            return Ok(Statement::CreatePartition {
                name,
                parent,
                from,
                to,
                values,
                default,
            });
        }
        self.expect_symbol("(")?;
        let mut columns = Vec::new();
        let mut constraints: Vec<TableConstraint> = Vec::new();
        loop {
            if self.peek_kw("constraint")
                || self.peek_kw("primary")
                || self.peek_kw("unique")
                || self.peek_kw("foreign")
                || self.peek_kw("check")
            {
                constraints.push(self.parse_table_constraint()?);
            } else {
                columns.push(self.parse_column_spec()?);
            }
            if !self.eat_symbol(",") {
                break;
            }
        }
        self.expect_symbol(")")?;
        // Apply table-level PK/UNIQUE to column flags (composite PK =
        // several primary_key columns + one composite unique index).
        for constraint in &constraints {
            match constraint {
                TableConstraint::PrimaryKey(cols) => {
                    for pk in cols {
                        let col = columns
                            .iter_mut()
                            .find(|c| c.name.eq_ignore_ascii_case(pk))
                            .ok_or_else(|| self.err("primary key column not in table"))?;
                        col.primary_key = true;
                        col.nullable = false;
                    }
                }
                TableConstraint::Unique(cols) if cols.len() == 1 => {
                    let col = columns
                        .iter_mut()
                        .find(|c| c.name.eq_ignore_ascii_case(&cols[0]))
                        .ok_or_else(|| self.err("unique column not in table"))?;
                    col.unique = true;
                }
                _ => {}
            }
        }
        if temp && self.peek_kw("partition") {
            return Err(self.err("TEMP partitioned tables are not supported"));
        }
        let partition_by = if self.eat_kw("partition") {
            self.expect_kw("by")?;
            let kind = if self.eat_kw("range") {
                "range"
            } else if self.eat_kw("list") {
                "list"
            } else {
                return Err(self.err("expected RANGE or LIST after PARTITION BY"));
            };
            self.expect_symbol("(")?;
            let column = self.ident()?;
            self.expect_symbol(")")?;
            Some((kind.to_string(), column))
        } else {
            None
        };
        let on_commit_drop = self.parse_on_commit(temp)?;
        Ok(Statement::CreateTable {
            name,
            if_not_exists,
            columns,
            constraints,
            partition_by,
            temp,
            on_commit_drop,
        })
    }

    /// Identity sequence options: `(START WITH n INCREMENT BY n
    /// [MINVALUE n|NO MINVALUE] [MAXVALUE n|NO MAXVALUE] [CACHE n]
    /// [CYCLE|NO CYCLE])`. START/INCREMENT are honoured; the rest are
    /// rejected explicitly rather than silently dropped.
    fn parse_identity_options(&mut self, spec: &mut ColumnSpec) -> Result<()> {
        if !self.eat_symbol("(") {
            return Ok(());
        }
        loop {
            if self.eat_symbol(")") {
                return Ok(());
            }
            if self.eat_kw("start") {
                self.eat_kw("with");
                spec.identity_start = Some(self.signed_i64()?);
            } else if self.eat_kw("increment") {
                self.eat_kw("by");
                let inc = self.signed_i64()?;
                if inc == 0 {
                    return Err(self.err("identity INCREMENT must not be zero"));
                }
                spec.identity_increment = Some(inc);
            } else {
                return Err(
                    self.err("only START WITH and INCREMENT BY identity options are supported")
                );
            }
        }
    }

    fn parse_column_spec(&mut self) -> Result<ColumnSpec> {
        let name = self.ident()?;
        // SERIAL family = integer identity column (Postgres shorthand).
        let serial_ty = match self.peek().clone() {
            Token::Ident(t) if t == "serial" || t == "serial4" => Some(SqlType::Int32),
            Token::Ident(t) if t == "bigserial" || t == "serial8" => Some(SqlType::Int64),
            Token::Ident(t) if t == "smallserial" || t == "serial2" => Some(SqlType::Int16),
            _ => None,
        };
        let (ty, serial) = if let Some(ty) = serial_ty {
            self.next();
            (ty, true)
        } else {
            (self.parse_type()?, false)
        };
        let mut spec = ColumnSpec {
            name,
            ty,
            nullable: !serial,
            primary_key: false,
            unique: false,
            default: None,
            references: None,
            check: None,
            generated: None,
            identity: serial,
            identity_always: false,
            identity_start: None,
            identity_increment: None,
        };
        loop {
            if self.eat_kw("primary") {
                self.expect_kw("key")?;
                spec.primary_key = true;
                spec.nullable = false;
            } else if self.eat_kw("not") {
                self.expect_kw("null")?;
                spec.nullable = false;
            } else if self.eat_kw("null") {
                spec.nullable = true;
            } else if self.eat_kw("unique") {
                spec.unique = true;
            } else if self.eat_kw("default") {
                spec.default = Some(self.parse_expr()?);
            } else if self.eat_kw("references") {
                let table = self.qualified_ident()?;
                let column = if self.eat_symbol("(") {
                    let c = self.ident()?;
                    self.expect_symbol(")")?;
                    Some(c)
                } else {
                    None
                };
                let (on_delete, on_update) = self.parse_fk_actions()?;
                spec.references = Some(RefSpec {
                    table,
                    column,
                    on_delete,
                    on_update,
                });
            } else if self.eat_kw("check") {
                self.expect_symbol("(")?;
                let expr = self.parse_expr()?;
                self.expect_symbol(")")?;
                spec.check = Some((None, expr));
            } else if self.eat_kw("generated") {
                if self.eat_kw("always") {
                    if self.eat_kw("as") {
                        if self.eat_kw("identity") {
                            spec.identity = true;
                            spec.identity_always = true;
                            spec.nullable = false;
                            self.parse_identity_options(&mut spec)?;
                        } else {
                            self.expect_symbol("(")?;
                            spec.generated = Some(self.parse_expr()?);
                            self.expect_symbol(")")?;
                            if !self.eat_kw("stored") {
                                return Err(self.err(
                                    "generated columns must be STORED (virtual generated columns are not supported)",
                                ));
                            }
                        }
                    } else {
                        return Err(self.err("expected AS after GENERATED ALWAYS"));
                    }
                } else if self.eat_kw("by") {
                    self.expect_kw("default")?;
                    self.expect_kw("as")?;
                    self.expect_kw("identity")?;
                    spec.identity = true;
                    spec.identity_always = false;
                    spec.nullable = false;
                    self.parse_identity_options(&mut spec)?;
                } else {
                    return Err(self.err("expected ALWAYS or BY DEFAULT after GENERATED"));
                }
            } else if self.eat_kw("collate") {
                // Column collation is not stored, so only the collation
                // that matches actual comparison (binary/default) is
                // accepted; others error instead of being ignored.
                let collation = self.ident()?;
                if !matches!(
                    collation.to_ascii_lowercase().as_str(),
                    "binary" | "default" | "c" | "posix"
                ) {
                    return Err(self.err(&format!(
                        "column COLLATE {collation} is not supported; use expr COLLATE ci|ar_ci in queries"
                    )));
                }
            } else if self.eat_kw("constraint") {
                let cname = self.ident()?;
                if self.eat_kw("check") {
                    self.expect_symbol("(")?;
                    let expr = self.parse_expr()?;
                    self.expect_symbol(")")?;
                    spec.check = Some((Some(cname), expr));
                } else if self.eat_kw("unique") {
                    spec.unique = true;
                } else {
                    return Err(self.err("expected CHECK or UNIQUE after CONSTRAINT name"));
                }
            } else {
                break;
            }
        }
        Ok(spec)
    }

    fn parse_type(&mut self) -> Result<SqlType> {
        let mut ty = self.parse_base_type()?;
        // Array suffixes: INT[], TEXT[][], also ARRAY<INT> handled in base.
        while self.eat_symbol("[") {
            self.expect_symbol("]")?;
            ty = SqlType::Array(Box::new(ty));
        }
        Ok(ty)
    }

    fn parse_unit(&mut self, default: &str) -> Result<String> {
        let raw = if self.eat_symbol("(") {
            let u = match self.next() {
                Token::Ident(s) | Token::Str(s) => s,
                _ => return Err(self.err("expected unit name")),
            };
            self.expect_symbol(")")?;
            u
        } else if self.eat_symbol("<") {
            let u = self.ident()?;
            self.expect_symbol(">")?;
            u
        } else {
            default.to_string()
        };
        vazi_types::normalize_unit(&raw)
            .map(|u| u.to_string())
            .ok_or_else(|| self.err(&format!("unknown unit {raw}")))
    }

    fn parse_base_type(&mut self) -> Result<SqlType> {
        let name = self.ident()?;
        Ok(match name.as_str() {
            "boolean" | "bool" => SqlType::Bool,
            "smallint" | "int2" => SqlType::Int16,
            "int" | "integer" | "int4" => SqlType::Int32,
            "bigint" | "int8" => SqlType::Int64,
            "ubigint" | "uint64" => SqlType::UInt64,
            "real" | "float4" | "float32" => SqlType::Float32,
            "double" | "float8" => {
                self.eat_kw("precision");
                SqlType::Float64
            }
            "float" => {
                if self.eat_symbol("(") {
                    let precision = self.number_u8()?;
                    self.expect_symbol(")")?;
                    if precision <= 24 {
                        SqlType::Float32
                    } else {
                        SqlType::Float64
                    }
                } else {
                    SqlType::Float64
                }
            }
            "decimal" | "numeric" => {
                let (mut precision, mut scale) = (18u8, 2u8);
                if self.eat_symbol("(") {
                    precision = self.number_u8()?;
                    if self.eat_symbol(",") {
                        scale = self.number_u8()?;
                    }
                    self.expect_symbol(")")?;
                }
                SqlType::Decimal { precision, scale }
            }
            "text" => SqlType::Text,
            "varchar" | "char" | "character" => {
                self.eat_kw("varying");
                if self.eat_symbol("(") {
                    let n = self.number_u32()?;
                    self.expect_symbol(")")?;
                    SqlType::Varchar(n)
                } else {
                    SqlType::Text
                }
            }
            "uuid" => SqlType::Uuid,
            "json" | "jsonb" => SqlType::Json,
            "object" => SqlType::Object,
            "localdate" | "local_date" => SqlType::LocalDate,
            "date" => SqlType::Date,
            "time" => SqlType::Time,
            "timestamptz" => SqlType::Timestamptz,
            "timestamp" | "datetime" => {
                if self.eat_kw("with") {
                    self.expect_kw("time")?;
                    self.expect_kw("zone")?;
                    SqlType::Timestamptz
                } else {
                    if self.eat_kw("without") {
                        self.expect_kw("time")?;
                        self.expect_kw("zone")?;
                    }
                    SqlType::Timestamp
                }
            }
            "interval" => SqlType::Interval,
            "enum" => {
                self.expect_symbol("(")?;
                let mut labels = Vec::new();
                loop {
                    match self.next() {
                        Token::Str(s) => labels.push(s),
                        Token::Ident(s) => labels.push(s),
                        _ => return Err(self.err("expected enum label")),
                    }
                    if !self.eat_symbol(",") {
                        break;
                    }
                }
                self.expect_symbol(")")?;
                if labels.is_empty() {
                    return Err(self.err("enum needs at least one label"));
                }
                SqlType::Enum(labels)
            }
            "array" => {
                if self.eat_symbol("<") {
                    let inner = self.parse_type()?;
                    self.expect_symbol(">")?;
                    SqlType::Array(Box::new(inner))
                } else if self.eat_kw("of") {
                    SqlType::Array(Box::new(self.parse_type()?))
                } else {
                    return Err(self.err("expected ARRAY<type>, ARRAY OF type, or type[]"));
                }
            }
            "length" => SqlType::Length(self.parse_unit("m")?),
            "weight" | "mass" => SqlType::Weight(self.parse_unit("kg")?),
            "temperature" => SqlType::Temperature(self.parse_unit("C")?),
            "duration" => SqlType::Duration(self.parse_unit("s")?),
            "money" => {
                let mut currency = "USD".to_string();
                if self.eat_symbol("(") {
                    currency = match self.next() {
                        Token::Ident(s) => s.to_uppercase(),
                        Token::Str(s) => s.to_uppercase(),
                        _ => return Err(self.err("expected currency code in MONEY(...)")),
                    };
                    self.expect_symbol(")")?;
                }
                if currency.len() != 3 {
                    return Err(self.err("MONEY currency must be a 3-letter code"));
                }
                // Reject invented currencies at DDL time (Phase F friction
                // fix) instead of failing later during migration backfill.
                vazi_transform::currency_exponent(&currency).map_err(|_| {
                    self.err(&format!(
                        "unknown currency {currency}: use a known ISO currency or DECIMAL for custom units"
                    ))
                })?;
                SqlType::Money { currency }
            }
            "percentage" | "percent" => SqlType::Percentage,
            "email" => SqlType::Email,
            "phone" => SqlType::Phone,
            "geo" | "geo_point" | "geopoint" | "point" => SqlType::Geo,
            "vector" | "embedding" => {
                let dim = if self.eat_symbol("(") {
                    let n = self.number_u32()?;
                    self.expect_symbol(")")?;
                    if n == 0 || n as usize > vazi_types::MAX_VECTOR_DIM {
                        return Err(self.err(&format!(
                            "VECTOR dimension must be 1..={}",
                            vazi_types::MAX_VECTOR_DIM
                        )));
                    }
                    Some(n)
                } else {
                    None
                };
                SqlType::Vector(dim)
            }
            "binary" | "blob" | "bytea" => SqlType::Binary,
            other => return Err(self.err(&format!("unknown type {other}"))),
        })
    }

    fn number_u8(&mut self) -> Result<u8> {
        match self.next() {
            Token::Number(n) => n.parse().map_err(|_| self.err("expected small integer")),
            _ => Err(self.err("expected number")),
        }
    }

    fn number_u32(&mut self) -> Result<u32> {
        match self.next() {
            Token::Number(n) => n.parse().map_err(|_| self.err("expected integer")),
            _ => Err(self.err("expected number")),
        }
    }

    /// `(name TYPE, name TYPE)` argument list for FUNCTION/PROCEDURE.
    /// Unnamed arguments get synthetic names arg1..argN. Defaults and
    /// OUT/INOUT/VARIADIC modes error explicitly (not silently dropped).
    fn parse_routine_args(&mut self) -> Result<Vec<(String, SqlType)>> {
        self.expect_symbol("(")?;
        let mut args = Vec::new();
        if !matches!(self.peek(), Token::Symbol(")")) {
            loop {
                if self.peek_kw("out") || self.peek_kw("inout") || self.peek_kw("variadic") {
                    return Err(self.err("OUT/INOUT/VARIADIC routine arguments are not supported"));
                }
                self.eat_kw("in");
                // Named (ident type) vs unnamed (type): look ahead --
                // if the next token starts a type and the one after is
                // , or ), it is unnamed.
                let save = self.pos;
                let first = self.ident()?;
                let named = !matches!(self.peek(), Token::Symbol(",") | Token::Symbol(")"))
                    && !matches!(
                        first.as_str(),
                        "boolean"
                            | "bool"
                            | "smallint"
                            | "int2"
                            | "int"
                            | "integer"
                            | "int4"
                            | "bigint"
                            | "int8"
                            | "ubigint"
                            | "uint64"
                            | "real"
                            | "float4"
                            | "float32"
                            | "double"
                            | "float8"
                            | "float"
                            | "decimal"
                            | "numeric"
                            | "text"
                            | "varchar"
                            | "char"
                            | "character"
                            | "uuid"
                            | "json"
                            | "jsonb"
                            | "object"
                            | "localdate"
                            | "local_date"
                            | "date"
                            | "time"
                            | "timestamptz"
                            | "timestamp"
                            | "datetime"
                            | "interval"
                            | "enum"
                            | "array"
                            | "length"
                            | "weight"
                            | "mass"
                            | "temperature"
                            | "duration"
                            | "money"
                            | "percentage"
                            | "percent"
                            | "email"
                            | "phone"
                            | "geo"
                            | "geo_point"
                            | "geopoint"
                            | "point"
                            | "vector"
                            | "embedding"
                            | "binary"
                            | "blob"
                            | "bytea"
                    );
                let (name, ty) = if named {
                    let ty = self.parse_type()?;
                    (first, ty)
                } else {
                    self.pos = save;
                    let ty = self.parse_type()?;
                    (format!("arg{}", args.len() + 1), ty)
                };
                if self.peek_kw("default") || matches!(self.peek(), Token::Symbol("=")) {
                    return Err(self.err("routine argument defaults are not supported"));
                }
                if args
                    .iter()
                    .any(|(n, _): &(String, SqlType)| n.eq_ignore_ascii_case(&name))
                {
                    return Err(self.err(&format!("duplicate argument name {name}")));
                }
                args.push((name, ty));
                if !self.eat_symbol(",") {
                    break;
                }
            }
        }
        self.expect_symbol(")")?;
        Ok(args)
    }

    fn parse_create_policy(&mut self) -> Result<Statement> {
        let name = self.ident()?;
        self.expect_kw("on")?;
        let table = self.qualified_ident()?;
        let mut command = "all".to_string();
        let mut roles: Vec<String> = Vec::new();
        let mut using = None;
        let mut check = None;
        loop {
            if self.eat_kw("for") {
                command = self.ident()?;
                if !matches!(
                    command.as_str(),
                    "all" | "select" | "insert" | "update" | "delete"
                ) {
                    return Err(
                        self.err("policy command must be ALL, SELECT, INSERT, UPDATE or DELETE")
                    );
                }
            } else if self.eat_kw("to") {
                loop {
                    roles.push(self.ident()?);
                    if !self.eat_symbol(",") {
                        break;
                    }
                }
            } else if self.eat_kw("using") {
                self.expect_symbol("(")?;
                using = Some(self.parse_expr()?);
                self.expect_symbol(")")?;
            } else if self.eat_kw("with") {
                self.expect_kw("check")?;
                self.expect_symbol("(")?;
                check = Some(self.parse_expr()?);
                self.expect_symbol(")")?;
            } else if self.peek_kw("as") {
                return Err(self.err(
                    "AS PERMISSIVE/RESTRICTIVE policies are not supported (all policies are permissive, OR-combined)",
                ));
            } else {
                break;
            }
        }
        Ok(Statement::CreatePolicy {
            name,
            table,
            command,
            roles,
            using,
            check,
        })
    }

    fn parse_create_function(&mut self, replace: bool) -> Result<Statement> {
        let name = self.qualified_ident()?;
        let args = self.parse_routine_args()?;
        self.expect_kw("returns")?;
        if self.peek_kw("table") || self.peek_kw("setof") || self.peek_kw("trigger") {
            return Err(self.err(
                "RETURNS TABLE/SETOF/TRIGGER functions are not supported (scalar SQL functions only)",
            ));
        }
        let return_type = self.parse_type()?;
        let mut body: Option<String> = None;
        let mut volatility = "volatile".to_string();
        loop {
            if self.eat_kw("language") {
                let lang = self.ident()?;
                if lang != "sql" {
                    return Err(self.err(&format!(
                        "function language {lang} is not supported (LANGUAGE sql only)"
                    )));
                }
            } else if self.eat_kw("immutable") {
                volatility = "immutable".to_string();
            } else if self.eat_kw("stable") {
                volatility = "stable".to_string();
            } else if self.eat_kw("volatile") {
                volatility = "volatile".to_string();
            } else if self.eat_kw("as") {
                match self.next() {
                    Token::Str(text) => body = Some(text),
                    _ => {
                        return Err(self
                            .err("function body must be a string: AS $$ <expr> $$ or AS '<expr>'"))
                    }
                }
            } else if self.peek_kw("security") || self.peek_kw("cost") || self.peek_kw("rows") {
                return Err(self.err(
                    "SECURITY DEFINER/INVOKER, COST and ROWS function options are not supported (functions always run as the caller)",
                ));
            } else {
                break;
            }
        }
        let body = body.ok_or_else(|| self.err("CREATE FUNCTION needs an AS $$ .. $$ body"))?;
        Ok(Statement::CreateFunction {
            name,
            replace,
            args,
            return_type,
            body,
            volatility,
        })
    }

    fn parse_create_procedure(&mut self, replace: bool) -> Result<Statement> {
        let name = self.qualified_ident()?;
        let args = self.parse_routine_args()?;
        let mut body: Option<ProcedureBody> = None;
        loop {
            if self.eat_kw("language") {
                let lang = self.ident()?;
                if lang != "sql" {
                    return Err(self.err(&format!(
                        "procedure language {lang} is not supported (LANGUAGE sql only)"
                    )));
                }
            } else if self.eat_kw("as") {
                match self.next() {
                    Token::Str(text) => {
                        body = Some(ProcedureBody::SqlText(text));
                    }
                    _ => return Err(self.err(
                        "procedure body must be a string: AS $$ stmt; .. $$ or BEGIN stmt; .. END",
                    )),
                }
            } else if self.eat_kw("begin") {
                let mut stmts = Vec::new();
                loop {
                    while self.eat_symbol(";") {}
                    if self.eat_kw("end") {
                        break;
                    }
                    if self.peek() == &Token::Eof {
                        return Err(self.err("unterminated procedure body (expected END)"));
                    }
                    stmts.push(self.parse_statement()?);
                    if !self.eat_symbol(";") && !self.peek_kw("end") {
                        return Err(self.err("expected ; between procedure body statements"));
                    }
                }
                if stmts.is_empty() {
                    return Err(self.err("procedure body must contain at least one statement"));
                }
                body = Some(ProcedureBody::Statements(stmts));
            } else {
                break;
            }
        }
        let body = body.ok_or_else(|| {
            self.err("CREATE PROCEDURE needs an AS $$ .. $$ body or BEGIN .. END")
        })?;
        Ok(Statement::CreateProcedure {
            name,
            replace,
            args,
            body,
        })
    }

    fn parse_create_index(&mut self, unique: bool) -> Result<Statement> {
        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.qualified_ident()?;
        self.expect_kw("on")?;
        let table = self.qualified_ident()?;
        let mut method = None;
        let mut with_options: Vec<(String, String)> = Vec::new();
        if self.eat_kw("using") {
            let m = self.ident()?;
            if !matches!(m.as_str(), "btree" | "vector" | "hnsw" | "ivfflat") {
                return Err(self.err(&format!(
                    "index method {m} is not supported (btree, vector, hnsw, ivfflat)"
                )));
            }
            method = Some(m);
        }
        // Index elements: column names or one parenthesised expression.
        self.expect_symbol("(")?;
        let mut columns = Vec::new();
        let mut expression = None;
        loop {
            if self.eat_symbol("(") {
                if expression.is_some() || !columns.is_empty() {
                    return Err(self.err("expression indexes support a single expression"));
                }
                expression = Some(self.parse_expr()?);
                self.expect_symbol(")")?;
                self.eat_kw("asc");
                if self.peek_kw("desc") || self.peek_kw("nulls") {
                    return Err(self.err("DESC / NULLS FIRST/LAST index options are not supported"));
                }
            } else {
                columns.push(self.ident()?);
                // pgvector operator class: (embedding vector_cosine_ops)
                if let Token::Ident(opclass) = self.peek().clone() {
                    if opclass.starts_with("vector_") && opclass.ends_with("_ops") {
                        self.next();
                        let metric = match opclass.as_str() {
                            "vector_cosine_ops" => "cosine",
                            "vector_l2_ops" => "l2",
                            "vector_ip_ops" => "inner_product",
                            other => {
                                return Err(self.err(&format!(
                                    "unsupported vector operator class {other} (vector_cosine_ops, vector_l2_ops, vector_ip_ops)"
                                )))
                            }
                        };
                        with_options.push(("metric".to_string(), metric.to_string()));
                        if method.is_none() {
                            method = Some("vector".to_string());
                        }
                    }
                }
                // Index key ordering is not stored: ASC (the real order)
                // is accepted, DESC / NULLS FIRST|LAST error explicitly
                // instead of being silently ignored.
                self.eat_kw("asc");
                if self.peek_kw("desc") {
                    return Err(
                        self.err("DESC index columns are not supported (index keys are ascending)")
                    );
                }
                if self.peek_kw("nulls") {
                    return Err(self.err("NULLS FIRST/LAST index options are not supported"));
                }
                if self.peek_kw("collate") {
                    return Err(self.err("index column COLLATE is not supported"));
                }
            }
            if !self.eat_symbol(",") {
                break;
            }
        }
        self.expect_symbol(")")?;
        let mut include = Vec::new();
        if self.eat_kw("include") {
            include = self.parse_ident_list()?;
        }
        let predicate = if self.eat_kw("where") {
            Some(self.parse_expr()?)
        } else {
            None
        };
        if self.eat_kw("with") {
            self.expect_symbol("(")?;
            loop {
                let key = self.ident()?;
                self.expect_symbol("=")?;
                let value = match self.next() {
                    Token::Str(v) | Token::Ident(v) | Token::Number(v) => v,
                    _ => return Err(self.err("expected index WITH option value")),
                };
                with_options.push((key, value));
                if !self.eat_symbol(",") {
                    break;
                }
            }
            self.expect_symbol(")")?;
        }
        Ok(Statement::CreateIndex {
            name,
            table,
            columns,
            unique,
            if_not_exists,
            predicate,
            expression,
            include,
            method,
            with_options,
        })
    }

    fn parse_insert(&mut self) -> Result<Statement> {
        self.expect_kw("into")?;
        let table = self.qualified_ident()?;
        let columns = if self.eat_symbol("(") {
            let mut cols = Vec::new();
            loop {
                cols.push(self.ident()?);
                if !self.eat_symbol(",") {
                    break;
                }
            }
            self.expect_symbol(")")?;
            Some(cols)
        } else {
            None
        };
        if self.peek_kw("select") || self.peek_kw("with") {
            let select = self.parse_select()?;
            let on_conflict = self.parse_on_conflict()?;
            let returning = self.parse_returning()?;
            return Ok(Statement::Insert {
                table,
                columns,
                rows: Vec::new(),
                select: Some(Box::new(select)),
                returning,
                on_conflict,
            });
        }
        if self.eat_kw("default") {
            self.expect_kw("values")?;
            if columns.is_some() {
                return Err(self.err("INSERT DEFAULT VALUES cannot name columns"));
            }
            let on_conflict = self.parse_on_conflict()?;
            let returning = self.parse_returning()?;
            return Ok(Statement::Insert {
                table,
                columns: Some(Vec::new()),
                rows: vec![Vec::new()],
                select: None,
                returning,
                on_conflict,
            });
        }
        self.expect_kw("values")?;
        let mut rows = Vec::new();
        loop {
            self.expect_symbol("(")?;
            let mut row = Vec::new();
            loop {
                if self.eat_kw("default") {
                    row.push(Expr::Default);
                } else {
                    row.push(self.parse_expr()?);
                }
                if !self.eat_symbol(",") {
                    break;
                }
            }
            self.expect_symbol(")")?;
            rows.push(row);
            if !self.eat_symbol(",") {
                break;
            }
        }
        let on_conflict = self.parse_on_conflict()?;
        let returning = self.parse_returning()?;
        Ok(Statement::Insert {
            table,
            columns,
            rows,
            select: None,
            returning,
            on_conflict,
        })
    }

    fn parse_on_conflict(&mut self) -> Result<Option<OnConflict>> {
        if !self.eat_kw("on") {
            return Ok(None);
        }
        self.expect_kw("conflict")?;
        let target = if matches!(self.peek(), Token::Symbol("(")) {
            Some(self.parse_ident_list()?)
        } else {
            None
        };
        self.expect_kw("do")?;
        if self.eat_kw("nothing") {
            return Ok(Some(OnConflict::DoNothing { target }));
        }
        self.expect_kw("update")?;
        self.expect_kw("set")?;
        let mut sets = Vec::new();
        loop {
            let col = self.ident()?;
            self.expect_symbol("=")?;
            let expr = self.parse_expr()?;
            sets.push((col, expr));
            if !self.eat_symbol(",") {
                break;
            }
        }
        let where_ = if self.eat_kw("where") {
            Some(self.parse_expr()?)
        } else {
            None
        };
        Ok(Some(OnConflict::DoUpdate {
            target: target.ok_or_else(|| {
                self.err("ON CONFLICT DO UPDATE needs a conflict target (columns)")
            })?,
            sets,
            where_,
        }))
    }

    fn parse_create_trigger(&mut self, replace: bool) -> Result<Statement> {
        let name = self.ident()?;
        let timing = if self.eat_kw("before") {
            TriggerTiming::Before
        } else if self.eat_kw("after") {
            TriggerTiming::After
        } else if self.peek_kw("instead") {
            return Err(self.err("INSTEAD OF triggers are not supported"));
        } else {
            return Err(self.err("expected BEFORE or AFTER in CREATE TRIGGER"));
        };
        let mut update_columns = Vec::new();
        let event = if self.eat_kw("insert") {
            TriggerEvent::Insert
        } else if self.eat_kw("update") {
            if self.eat_kw("of") {
                loop {
                    update_columns.push(self.ident()?);
                    if !self.eat_symbol(",") {
                        break;
                    }
                }
            }
            TriggerEvent::Update
        } else if self.eat_kw("delete") {
            TriggerEvent::Delete
        } else if self.peek_kw("truncate") {
            return Err(self.err("TRUNCATE triggers are not supported"));
        } else {
            return Err(self.err("expected INSERT, UPDATE or DELETE in CREATE TRIGGER"));
        };
        if self.peek_kw("or") {
            return Err(self.err(
                "multi-event triggers (INSERT OR UPDATE) are not supported; create one trigger per event",
            ));
        }
        self.expect_kw("on")?;
        let table = self.qualified_ident()?;
        // Default granularity is FOR EACH STATEMENT in Postgres, but
        // Vazi's historical default (no FOR EACH clause) is row-level;
        // that behaviour is preserved for compatibility and documented.
        let mut for_each_statement = false;
        if self.eat_kw("for") {
            self.expect_kw("each")?;
            if self.eat_kw("statement") {
                for_each_statement = true;
            } else if !self.eat_kw("row") {
                return Err(self.err("expected ROW or STATEMENT after FOR EACH"));
            }
        }
        if for_each_statement && !update_columns.is_empty() {
            // Postgres allows UPDATE OF with statement triggers; it fires
            // when the column is named in SET. Supported the same way.
        }
        let when = if self.eat_kw("when") {
            self.expect_symbol("(")?;
            let expr = self.parse_expr()?;
            self.expect_symbol(")")?;
            Some(expr)
        } else {
            None
        };
        self.expect_kw("begin")?;
        let mut body = Vec::new();
        loop {
            while self.eat_symbol(";") {}
            if self.eat_kw("end") {
                break;
            }
            if self.peek() == &Token::Eof {
                return Err(self.err("unterminated trigger body (expected END)"));
            }
            body.push(self.parse_trigger_body_statement()?);
            if !self.eat_symbol(";") && !self.peek_kw("end") {
                return Err(self.err("expected ; between trigger body statements"));
            }
        }
        if body.is_empty() {
            return Err(self.err("trigger body must contain at least one statement"));
        }
        Ok(Statement::CreateTrigger {
            name,
            replace,
            timing,
            event,
            update_columns,
            table,
            for_each_statement,
            when,
            body,
        })
    }

    fn parse_trigger_body_statement(&mut self) -> Result<Statement> {
        // RETURN NULL | NEW | OLD
        if self.eat_kw("return") {
            if self.eat_kw("null") {
                return Ok(Statement::TriggerReturn {
                    null: true,
                    new: false,
                });
            }
            if self.eat_kw("new") {
                return Ok(Statement::TriggerReturn {
                    null: false,
                    new: true,
                });
            }
            if self.eat_kw("old") {
                return Ok(Statement::TriggerReturn {
                    null: false,
                    new: false,
                });
            }
            return Err(self.err("trigger RETURN must be RETURN NULL, RETURN NEW or RETURN OLD"));
        }
        // SET NEW.col = expr  (BEFORE-trigger row mutation)
        if self.peek_kw("set") {
            let save = self.pos;
            self.next();
            if self.eat_kw("new") && self.eat_symbol(".") {
                let column = self.ident()?;
                self.expect_symbol("=")?;
                let expr = self.parse_expr()?;
                return Ok(Statement::TriggerSetNew { column, expr });
            }
            self.pos = save;
        }
        let stmt = self.parse_statement()?;
        match stmt {
            Statement::Insert { .. }
            | Statement::Update { .. }
            | Statement::Delete { .. }
            | Statement::Select(_) => Ok(stmt),
            _ => Err(self.err(
                "trigger body statements must be INSERT, UPDATE, DELETE, SELECT, SET NEW.col = .. or RETURN NULL|NEW|OLD",
            )),
        }
    }

    fn parse_table_ref(&mut self) -> Result<TableRef> {
        // Subquery in FROM: not supported (use a CTE), error explicitly.
        if matches!(self.peek(), Token::Symbol("(")) {
            return Err(
                self.err("subqueries in FROM are not supported; use a CTE (WITH t AS (...))")
            );
        }
        let name = self.qualified_ident()?;
        // Set-returning functions in FROM.
        let func_args = if matches!(
            name.as_str(),
            "generate_series"
                | "unnest"
                | "graph_traverse"
                | "vector_search"
                | "vector_search_ann"
                | "time_buckets"
        ) && matches!(self.peek(), Token::Symbol("("))
        {
            self.expect_symbol("(")?;
            let mut args = Vec::new();
            if !matches!(self.peek(), Token::Symbol(")")) {
                loop {
                    args.push(self.parse_expr()?);
                    if !self.eat_symbol(",") {
                        break;
                    }
                }
            }
            self.expect_symbol(")")?;
            Some(args)
        } else {
            None
        };
        if self.peek_kw("tablesample") {
            return Err(self.err("TABLESAMPLE is not supported"));
        }
        // Phase D: `FROM t AS OF REVISION n` — AS here starts the
        // time-travel clause, not an alias.
        let as_of_ahead = self.peek_kw("as")
            && self
                .tokens
                .get(self.pos + 1)
                .map(|t| t == &Token::Ident("of".to_string()))
                .unwrap_or(false);
        let bare_alias = name.rsplit('.').next().unwrap_or(&name).to_string();
        let alias = if as_of_ahead {
            bare_alias.clone()
        } else if self.eat_kw("as") {
            self.ident()?
        } else if let Token::Ident(s) = self.peek().clone() {
            // Bare alias, unless it's a clause keyword.
            const KEYWORDS: &[&str] = &[
                "where",
                "join",
                "inner",
                "left",
                "right",
                "full",
                "cross",
                "natural",
                "on",
                "using",
                "group",
                "having",
                "order",
                "limit",
                "offset",
                "fetch",
                "union",
                "intersect",
                "except",
                "for",
                "returning",
                "as",
                "window",
            ];
            if KEYWORDS.contains(&s.as_str()) {
                bare_alias.clone()
            } else {
                self.next();
                s
            }
        } else {
            bare_alias.clone()
        };
        // Column alias list: FROM generate_series(1,5) AS t(x), also
        // allowed for plain tables (renames output columns positionally
        // is NOT done for tables — reject there to avoid silent ignore).
        let mut column_aliases = Vec::new();
        if matches!(self.peek(), Token::Symbol("(")) {
            if func_args.is_none() {
                return Err(self.err(
                    "column alias lists are only supported for set-returning functions in FROM",
                ));
            }
            column_aliases = self.parse_ident_list()?;
        }
        Ok(TableRef {
            name,
            alias,
            func_args,
            column_aliases,
        })
    }

    fn parse_order_item(&mut self) -> Result<(Expr, bool, Option<bool>)> {
        let expr = self.parse_expr()?;
        let ascending = if self.eat_kw("desc") {
            false
        } else {
            self.eat_kw("asc");
            true
        };
        let nulls_first = if self.eat_kw("nulls") {
            if self.eat_kw("first") {
                Some(true)
            } else if self.eat_kw("last") {
                Some(false)
            } else {
                return Err(self.err("expected FIRST or LAST after NULLS"));
            }
        } else {
            None
        };
        Ok((expr, ascending, nulls_first))
    }

    fn parse_select(&mut self) -> Result<SelectStmt> {
        let mut ctes = Vec::new();
        if self.eat_kw("with") {
            let recursive = self.eat_kw("recursive");
            loop {
                let name = self.ident()?;
                let columns = if matches!(self.peek(), Token::Symbol("(")) {
                    Some(self.parse_ident_list()?)
                } else {
                    None
                };
                self.expect_kw("as")?;
                // CTE materialisation hints: honour MATERIALIZED (the
                // real behaviour), reject NOT MATERIALIZED explicitly.
                if self.eat_kw("not") {
                    return Err(
                        self.err("CTE NOT MATERIALIZED is not supported (CTEs are materialised)")
                    );
                }
                self.eat_kw("materialized");
                self.expect_symbol("(")?;
                let cte = self.parse_select()?;
                self.expect_symbol(")")?;
                ctes.push(Cte {
                    name,
                    columns,
                    select: cte,
                    recursive,
                });
                if !self.eat_symbol(",") {
                    break;
                }
            }
        }
        let mut stmt = self.parse_select_core()?;
        stmt.ctes = ctes;
        loop {
            let op = if self.eat_kw("union") {
                SetOp::Union
            } else if self.eat_kw("intersect") {
                SetOp::Intersect
            } else if self.eat_kw("except") {
                SetOp::Except
            } else {
                break;
            };
            let all = if self.eat_kw("all") {
                true
            } else {
                self.eat_kw("distinct");
                false
            };
            let part = self.parse_select_core()?;
            stmt.unions.push((op, all, part));
        }
        // ORDER BY / LIMIT / OFFSET bind to the whole (union) result.
        if self.eat_kw("order") {
            self.expect_kw("by")?;
            loop {
                stmt.order_by.push(self.parse_order_item()?);
                if !self.eat_symbol(",") {
                    break;
                }
            }
        }
        loop {
            if self.eat_kw("limit") {
                if self.eat_kw("all") {
                    stmt.limit = None;
                } else {
                    stmt.limit = Some(self.parse_primary()?);
                }
                // LIMIT n, m (MySQL) is not silently reinterpreted.
                if matches!(self.peek(), Token::Symbol(",")) {
                    return Err(
                        self.err("LIMIT offset, count is not supported; use LIMIT .. OFFSET ..")
                    );
                }
            } else if self.eat_kw("offset") {
                stmt.offset = Some(self.parse_primary()?);
                self.eat_kw("row");
                self.eat_kw("rows");
            } else if self.eat_kw("fetch") {
                self.eat_kw("first");
                self.eat_kw("next");
                if matches!(self.peek(), Token::Number(_)) {
                    stmt.limit = Some(self.parse_primary()?);
                } else {
                    stmt.limit = Some(Expr::Literal(Value::Int64(1)));
                }
                self.eat_kw("row");
                self.eat_kw("rows");
                if self.eat_kw("with") {
                    return Err(self.err("FETCH WITH TIES is not supported"));
                }
                self.expect_kw("only")?;
            } else {
                break;
            }
        }
        // Locking clause.
        if self.eat_kw("for") {
            let mode = if self.eat_kw("update") {
                LockMode::Update
            } else if self.eat_kw("share") {
                LockMode::Share
            } else if self.peek_kw("no") || self.peek_kw("key") {
                return Err(self.err(
                    "FOR NO KEY UPDATE / FOR KEY SHARE are not supported (use FOR UPDATE / FOR SHARE)",
                ));
            } else {
                return Err(self.err("expected UPDATE or SHARE after FOR"));
            };
            let mut of = Vec::new();
            if self.eat_kw("of") {
                loop {
                    of.push(self.ident()?);
                    if !self.eat_symbol(",") {
                        break;
                    }
                }
            }
            let wait = if self.eat_kw("nowait") {
                LockWait::NoWait
            } else if self.eat_kw("skip") {
                self.expect_kw("locked")?;
                LockWait::SkipLocked
            } else {
                // Plain FOR UPDATE also conflicts immediately in Vazi
                // (no-wait locking engine-wide); documented, not silent.
                LockWait::NoWait
            };
            if !stmt.unions.is_empty() {
                return Err(
                    self.err("FOR UPDATE/SHARE with UNION/INTERSECT/EXCEPT is not supported")
                );
            }
            stmt.locking = Some(LockingClause { mode, wait, of });
        }
        Ok(stmt)
    }

    /// One GROUP BY element expanded to grouping sets.
    fn parse_grouping_element(&mut self) -> Result<Vec<Vec<Expr>>> {
        if self.eat_symbol("(") {
            if self.eat_symbol(")") {
                return Ok(vec![Vec::new()]);
            }
            let mut exprs = Vec::new();
            loop {
                exprs.push(self.parse_expr()?);
                if !self.eat_symbol(",") {
                    break;
                }
            }
            self.expect_symbol(")")?;
            return Ok(vec![exprs]);
        }
        if self.eat_kw("rollup") {
            self.expect_symbol("(")?;
            let mut exprs = Vec::new();
            loop {
                exprs.push(self.parse_expr()?);
                if !self.eat_symbol(",") {
                    break;
                }
            }
            self.expect_symbol(")")?;
            let mut sets = Vec::new();
            for k in (0..=exprs.len()).rev() {
                sets.push(exprs[..k].to_vec());
            }
            return Ok(sets);
        }
        if self.eat_kw("cube") {
            self.expect_symbol("(")?;
            let mut exprs = Vec::new();
            loop {
                exprs.push(self.parse_expr()?);
                if !self.eat_symbol(",") {
                    break;
                }
            }
            self.expect_symbol(")")?;
            if exprs.len() > 6 {
                return Err(self.err("CUBE supports at most 6 expressions"));
            }
            let mut sets = Vec::new();
            for mask in (0..(1usize << exprs.len())).rev() {
                sets.push(
                    exprs
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| mask & (1 << (exprs.len() - 1 - i)) != 0)
                        .map(|(_, e)| e.clone())
                        .collect(),
                );
            }
            return Ok(sets);
        }
        if self.eat_kw("grouping") {
            self.expect_kw("sets")?;
            self.expect_symbol("(")?;
            let mut sets = Vec::new();
            loop {
                // Each set is `(a, b)`, `()` or a bare expression; nested
                // ROLLUP/CUBE inside GROUPING SETS also works via recursion.
                if self.peek_kw("rollup")
                    || self.peek_kw("cube")
                    || matches!(self.peek(), Token::Symbol("("))
                {
                    sets.extend(self.parse_grouping_element()?);
                } else {
                    sets.push(vec![self.parse_expr()?]);
                }
                if !self.eat_symbol(",") {
                    break;
                }
            }
            self.expect_symbol(")")?;
            return Ok(sets);
        }
        Ok(vec![vec![self.parse_expr()?]])
    }

    fn parse_select_core(&mut self) -> Result<SelectStmt> {
        self.expect_kw("select")?;
        let distinct = self.eat_kw("distinct");
        if distinct && self.peek_kw("on") {
            return Err(self.err("SELECT DISTINCT ON is not supported"));
        }
        self.eat_kw("all");
        if self.peek_kw("from") {
            return Err(self.err("expected projection before FROM"));
        }
        let projections = self.parse_projection_list()?;
        // SELECT without FROM (e.g. SELECT 1, SELECT $1::INT) reads a
        // synthetic one-row source handled by the executor.
        let mut as_of_revision = None;
        let mut as_of_timestamp_micros = None;
        let (from, joins) = if self.eat_kw("from") {
            let from = self.parse_table_ref()?;
            (as_of_revision, as_of_timestamp_micros) = self.parse_as_of()?;
            let mut joins: Vec<Join> = Vec::new();
            let mut prev_alias = from.alias.clone();
            loop {
                // Comma join = cross join.
                if self.eat_symbol(",") {
                    let table = self.parse_table_ref()?;
                    prev_alias = table.alias.clone();
                    joins.push(Join {
                        kind: JoinKind::Cross,
                        table,
                        on: Expr::Literal(Value::Bool(true)),
                        natural: false,
                    });
                    continue;
                }
                let natural = self.eat_kw("natural");
                let kind = if self.eat_kw("join") || (self.eat_kw("inner") && self.eat_kw("join")) {
                    JoinKind::Inner
                } else if self.eat_kw("left") {
                    self.eat_kw("outer");
                    self.expect_kw("join")?;
                    JoinKind::Left
                } else if self.eat_kw("right") {
                    self.eat_kw("outer");
                    self.expect_kw("join")?;
                    JoinKind::Right
                } else if self.eat_kw("full") {
                    self.eat_kw("outer");
                    self.expect_kw("join")?;
                    JoinKind::Full
                } else if self.eat_kw("cross") {
                    self.expect_kw("join")?;
                    JoinKind::Cross
                } else {
                    if natural {
                        return Err(self.err("expected JOIN after NATURAL"));
                    }
                    break;
                };
                let table = self.parse_table_ref()?;
                let right_alias = table.alias.clone();
                let on = if natural {
                    if self.peek_kw("on") || self.peek_kw("using") {
                        return Err(self.err("NATURAL JOIN cannot have ON/USING"));
                    }
                    // Derived from common columns at execution time.
                    Expr::Literal(Value::Bool(true))
                } else if kind == JoinKind::Cross {
                    if self.peek_kw("on") || self.peek_kw("using") {
                        return Err(self.err("CROSS JOIN cannot have ON/USING"));
                    }
                    Expr::Literal(Value::Bool(true))
                } else if self.eat_kw("using") {
                    let cols = self.parse_ident_list()?;
                    let mut expr: Option<Expr> = None;
                    for col in cols {
                        let eq = Expr::Binary {
                            op: BinaryOp::Eq,
                            left: Box::new(Expr::Column {
                                qualifier: Some(prev_alias.clone()),
                                name: col.clone(),
                            }),
                            right: Box::new(Expr::Column {
                                qualifier: Some(right_alias.clone()),
                                name: col,
                            }),
                        };
                        expr = Some(match expr {
                            Some(prev) => Expr::Binary {
                                op: BinaryOp::And,
                                left: Box::new(prev),
                                right: Box::new(eq),
                            },
                            None => eq,
                        });
                    }
                    expr.unwrap_or(Expr::Literal(Value::Bool(true)))
                } else {
                    self.expect_kw("on")?;
                    self.parse_expr()?
                };
                prev_alias = right_alias;
                joins.push(Join {
                    kind,
                    table,
                    on,
                    natural,
                });
            }
            if as_of_revision.is_none() && as_of_timestamp_micros.is_none() {
                (as_of_revision, as_of_timestamp_micros) = self.parse_as_of()?;
            }
            (from, joins)
        } else {
            (TableRef::plain(String::new(), String::new()), Vec::new())
        };
        let where_ = if self.eat_kw("where") {
            Some(self.parse_expr()?)
        } else {
            None
        };
        if self.peek_kw("window") {
            return Err(self.err("named WINDOW clauses are not supported"));
        }
        let mut group_by = Vec::new();
        let mut grouping_sets: Option<Vec<Vec<Expr>>> = None;
        if self.eat_kw("group") {
            self.expect_kw("by")?;
            if self.peek_kw("all") || self.peek_kw("distinct") {
                return Err(self.err("GROUP BY ALL/DISTINCT is not supported"));
            }
            // Cartesian product of element set-lists (PG semantics for
            // GROUP BY a, ROLLUP(b, c) etc.).
            let mut sets: Vec<Vec<Expr>> = vec![Vec::new()];
            let mut saw_sets_syntax = false;
            loop {
                if self.peek_kw("rollup")
                    || self.peek_kw("cube")
                    || self.peek_kw("grouping")
                    || matches!(self.peek(), Token::Symbol("("))
                {
                    saw_sets_syntax = true;
                }
                let element = self.parse_grouping_element()?;
                let mut next = Vec::new();
                for base in &sets {
                    for extra in &element {
                        let mut combined = base.clone();
                        combined.extend(extra.iter().cloned());
                        next.push(combined);
                    }
                }
                if next.len() > 64 {
                    return Err(self.err("too many grouping sets (limit 64)"));
                }
                sets = next;
                if !self.eat_symbol(",") {
                    break;
                }
            }
            // GROUP BY ordinal (GROUP BY 1) resolves to the projection.
            for set in sets.iter_mut() {
                for expr in set.iter_mut() {
                    if let Expr::Literal(Value::Int64(n)) = expr {
                        let idx = *n;
                        if idx >= 1 && (idx as usize) <= projections.len() {
                            if let Projection::Expr(e, _) = &projections[idx as usize - 1] {
                                *expr = e.clone();
                            }
                        }
                    }
                }
            }
            for set in &sets {
                for expr in set {
                    if !group_by
                        .iter()
                        .any(|g: &Expr| format!("{g:?}") == format!("{expr:?}"))
                    {
                        group_by.push(expr.clone());
                    }
                }
            }
            if saw_sets_syntax {
                grouping_sets = Some(sets);
            }
        }
        let having = if self.eat_kw("having") {
            Some(self.parse_expr()?)
        } else {
            None
        };
        Ok(SelectStmt {
            ctes: Vec::new(),
            unions: Vec::new(),
            distinct,
            projections,
            from,
            joins,
            where_,
            group_by,
            grouping_sets,
            having,
            order_by: Vec::new(),
            limit: None,
            offset: None,
            as_of_revision,
            as_of_timestamp_micros,
            locking: None,
        })
    }

    /// Optional `AS OF REVISION <n>` / `AS OF TIMESTAMP '<ts>'`.
    fn parse_as_of(&mut self) -> Result<(Option<u64>, Option<i64>)> {
        let save = self.pos;
        if self.eat_kw("as") {
            if self.eat_kw("of") {
                if self.eat_kw("timestamp") {
                    return match self.next() {
                        Token::Str(text) => {
                            Ok((None, Some(crate::value::parse_timestamp(&text)?.0)))
                        }
                        Token::Number(n) => Ok((
                            None,
                            Some(n.parse::<i64>().map_err(|_| {
                                self.err("expected timestamp micros after AS OF TIMESTAMP")
                            })?),
                        )),
                        _ => Err(self.err("expected quoted timestamp after AS OF TIMESTAMP")),
                    };
                }
                self.expect_kw("revision")?;
                return match self.next() {
                    Token::Number(n) => n
                        .parse::<u64>()
                        .map(|n| (Some(n), None))
                        .map_err(|_| self.err("expected revision number after AS OF REVISION")),
                    _ => Err(self.err("expected revision number after AS OF REVISION")),
                };
            }
            self.pos = save;
        }
        Ok((None, None))
    }

    fn parse_projection(&mut self) -> Result<Projection> {
        let expr = self.parse_expr()?;
        let alias = if self.eat_kw("as") {
            Some(self.ident()?)
        } else if let Token::Ident(s) = self.peek().clone() {
            const KEYWORDS: &[&str] = &[
                "from",
                "where",
                "group",
                "having",
                "order",
                "limit",
                "offset",
                "join",
                "inner",
                "left",
                "on",
                "union",
                "intersect",
                "except",
                "for",
                "fetch",
                "window",
                "returning",
            ];
            if KEYWORDS.contains(&s.as_str()) {
                None
            } else {
                self.next();
                Some(s)
            }
        } else {
            None
        };
        Ok(Projection::Expr(expr, alias))
    }

    // Expression grammar -------------------------------------------------

    pub fn parse_expr(&mut self) -> Result<Expr> {
        // Nesting depth limit: adversarial parentheses/NOT/COALESCE
        // chains must error, not overflow the stack (fuzz-found).
        self.enter_depth()?;
        let result = self.parse_or();
        self.depth -= 1;
        result
    }

    /// Shared recursion budget for every recursive descent path that
    /// does not go through `parse_expr` (NOT / unary / power chains):
    /// each level consumes one unit, so a chain of thousands errors
    /// cleanly instead of overflowing the stack in the parser, the
    /// evaluator, or `Expr` drop.
    fn enter_depth(&mut self) -> Result<()> {
        self.depth += 1;
        if self.depth > 64 {
            self.depth -= 1;
            return Err(self.err("expression nesting too deep (limit 64)"));
        }
        Ok(())
    }

    /// Left-associative binary/postfix chains build a left-deep tree
    /// whose depth equals the chain length; cap the length so eval /
    /// drop recursion stays bounded.
    fn check_chain(&self, len: usize) -> Result<()> {
        if len > 64 {
            return Err(self.err("expression chain too long (limit 64 operators)"));
        }
        Ok(())
    }

    fn parse_or(&mut self) -> Result<Expr> {
        let mut left = self.parse_and()?;
        let mut chain = 0usize;
        while self.eat_kw("or") {
            chain += 1;
            self.check_chain(chain)?;
            let right = self.parse_and()?;
            left = Expr::Binary {
                op: BinaryOp::Or,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> Result<Expr> {
        let mut left = self.parse_not()?;
        let mut chain = 0usize;
        while self.eat_kw("and") {
            chain += 1;
            self.check_chain(chain)?;
            let right = self.parse_not()?;
            left = Expr::Binary {
                op: BinaryOp::And,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_not(&mut self) -> Result<Expr> {
        if self.eat_kw("not") {
            self.enter_depth()?;
            let result = self.parse_not();
            self.depth -= 1;
            return Ok(Expr::Unary {
                op: UnaryOp::Not,
                expr: Box::new(result?),
            });
        }
        self.parse_comparison()
    }

    fn parse_comparison(&mut self) -> Result<Expr> {
        let left = self.parse_bitwise()?;
        if self.eat_kw("is") {
            let negated = self.eat_kw("not");
            if self.eat_kw("null") {
                return Ok(Expr::IsNull {
                    expr: Box::new(left),
                    negated,
                });
            }
            if self.eat_kw("distinct") {
                self.expect_kw("from")?;
                let other = self.parse_bitwise()?;
                return Ok(Expr::IsDistinct {
                    expr: Box::new(left),
                    other: Box::new(other),
                    negated,
                });
            }
            let kind = if self.eat_kw("true") {
                BoolTest::True
            } else if self.eat_kw("false") {
                BoolTest::False
            } else if self.eat_kw("unknown") {
                BoolTest::Unknown
            } else {
                return Err(
                    self.err("expected NULL, DISTINCT FROM, TRUE, FALSE or UNKNOWN after IS")
                );
            };
            return Ok(Expr::IsBool {
                expr: Box::new(left),
                kind,
                negated,
            });
        }
        let negated = if self.peek_kw("not") {
            // NOT IN / NOT LIKE / NOT ILIKE / NOT BETWEEN lookahead
            let save = self.pos;
            self.next();
            if self.peek_kw("in")
                || self.peek_kw("like")
                || self.peek_kw("ilike")
                || self.peek_kw("between")
            {
                true
            } else {
                self.pos = save;
                false
            }
        } else {
            false
        };
        if self.eat_kw("in") {
            self.expect_symbol("(")?;
            if self.peek_kw("select") || self.peek_kw("with") {
                let select = self.parse_select()?;
                self.expect_symbol(")")?;
                return Ok(Expr::InSubquery {
                    expr: Box::new(left),
                    select: Box::new(select),
                    negated,
                });
            }
            let mut list = Vec::new();
            loop {
                list.push(self.parse_expr()?);
                if !self.eat_symbol(",") {
                    break;
                }
            }
            self.expect_symbol(")")?;
            return Ok(Expr::In {
                expr: Box::new(left),
                list,
                negated,
            });
        }
        if self.peek_kw("similar") {
            return Err(self.err("SIMILAR TO is not supported; use LIKE/ILIKE"));
        }
        let like_kind = if self.eat_kw("ilike") {
            Some(true)
        } else if self.eat_kw("like") {
            Some(false)
        } else {
            None
        };
        if let Some(ilike) = like_kind {
            let pattern = self.parse_bitwise()?;
            if self.peek_kw("escape") {
                return Err(self.err("LIKE .. ESCAPE is not supported (backslash is the escape)"));
            }
            return Ok(Expr::Like {
                expr: Box::new(left),
                pattern: Box::new(pattern),
                negated,
                ilike,
            });
        }
        if self.eat_kw("between") {
            let symmetric = self.eat_kw("symmetric");
            if symmetric {
                return Err(self.err("BETWEEN SYMMETRIC is not supported"));
            }
            self.eat_kw("asymmetric");
            let lo = self.parse_bitwise()?;
            self.expect_kw("and")?;
            let hi = self.parse_bitwise()?;
            return Ok(Expr::Between {
                expr: Box::new(left),
                lo: Box::new(lo),
                hi: Box::new(hi),
                negated,
            });
        }
        let op = if self.eat_symbol("=") {
            Some(BinaryOp::Eq)
        } else if self.eat_symbol("<>") || self.eat_symbol("!=") {
            Some(BinaryOp::Ne)
        } else if self.eat_symbol("<=") {
            Some(BinaryOp::Le)
        } else if self.eat_symbol(">=") {
            Some(BinaryOp::Ge)
        } else if self.eat_symbol("<") {
            Some(BinaryOp::Lt)
        } else if self.eat_symbol(">") {
            Some(BinaryOp::Gt)
        } else {
            None
        };
        match op {
            Some(op) => {
                // <op> ANY/ALL/SOME (array)
                let all = if self.eat_kw("any") || self.eat_kw("some") {
                    Some(false)
                } else if self.eat_kw("all") {
                    Some(true)
                } else {
                    None
                };
                if let Some(all) = all {
                    self.expect_symbol("(")?;
                    if self.peek_kw("select") || self.peek_kw("with") {
                        return Err(self.err(
                            "ANY/ALL over a subquery is not supported; use IN (SELECT ..) or ANY(array)",
                        ));
                    }
                    let array = self.parse_expr()?;
                    self.expect_symbol(")")?;
                    return Ok(Expr::AnyAll {
                        expr: Box::new(left),
                        op,
                        array: Box::new(array),
                        all,
                    });
                }
                let right = self.parse_bitwise()?;
                Ok(Expr::Binary {
                    op,
                    left: Box::new(left),
                    right: Box::new(right),
                })
            }
            None => Ok(left),
        }
    }

    /// Bitwise operators (& | # << >>), Postgres precedence below +/-.
    fn parse_bitwise(&mut self) -> Result<Expr> {
        let mut left = self.parse_additive()?;
        let mut chain = 0usize;
        loop {
            chain += 1;
            self.check_chain(chain)?;
            let op = if self.eat_symbol("&") {
                BinaryOp::BitAnd
            } else if self.eat_symbol("|") {
                BinaryOp::BitOr
            } else if self.eat_symbol("#") {
                BinaryOp::BitXor
            } else if self.eat_symbol("<<") {
                BinaryOp::Shl
            } else if self.eat_symbol(">>") {
                BinaryOp::Shr
            } else {
                break;
            };
            let right = self.parse_additive()?;
            left = Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_additive(&mut self) -> Result<Expr> {
        let mut left = self.parse_multiplicative()?;
        let mut chain = 0usize;
        loop {
            chain += 1;
            self.check_chain(chain)?;
            let op = if self.eat_symbol("+") {
                BinaryOp::Add
            } else if self.eat_symbol("-") {
                BinaryOp::Sub
            } else if self.eat_symbol("||") {
                BinaryOp::Concat
            } else {
                break;
            };
            let right = self.parse_multiplicative()?;
            left = Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_multiplicative(&mut self) -> Result<Expr> {
        let mut left = self.parse_unary()?;
        let mut chain = 0usize;
        loop {
            chain += 1;
            self.check_chain(chain)?;
            let op = if self.eat_symbol("*") {
                BinaryOp::Mul
            } else if self.eat_symbol("/") {
                BinaryOp::Div
            } else if self.eat_symbol("%") {
                BinaryOp::Mod
            } else {
                break;
            };
            let right = self.parse_unary()?;
            left = Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_unary(&mut self) -> Result<Expr> {
        if self.eat_symbol("~") {
            self.enter_depth()?;
            let result = self.parse_unary();
            self.depth -= 1;
            return Ok(Expr::Unary {
                op: UnaryOp::BitNot,
                expr: Box::new(result?),
            });
        }
        if self.eat_symbol("-") {
            // -(2^2): power binds tighter than unary minus (Postgres).
            self.enter_depth()?;
            let result = self.parse_power();
            self.depth -= 1;
            let expr = result?;
            // Fold negative numeric literals.
            if let Expr::Literal(Value::Int64(x)) = expr {
                return Ok(Expr::Literal(Value::Int64(-x)));
            }
            if let Expr::Literal(Value::Decimal(d)) = expr {
                return Ok(Expr::Literal(Value::Decimal(Decimal {
                    scaled: -d.scaled,
                    scale: d.scale,
                })));
            }
            return Ok(Expr::Unary {
                op: UnaryOp::Neg,
                expr: Box::new(expr),
            });
        }
        if self.eat_symbol("+") {
            self.enter_depth()?;
            let result = self.parse_unary();
            self.depth -= 1;
            return result;
        }
        self.parse_power()
    }

    /// `^` power, right-associative, binds tighter than unary minus.
    fn parse_power(&mut self) -> Result<Expr> {
        let left = self.parse_postfix()?;
        if self.eat_symbol("^") {
            self.enter_depth()?;
            let result = self.parse_unary();
            self.depth -= 1;
            let right = result?;
            return Ok(Expr::Binary {
                op: BinaryOp::Power,
                left: Box::new(left),
                right: Box::new(right),
            });
        }
        Ok(left)
    }

    /// Postfix JSON extraction and casts: `a -> 'k' ->> 0`, `x::INT`.
    fn parse_postfix(&mut self) -> Result<Expr> {
        let mut expr = self.parse_primary()?;
        let mut chain = 0usize;
        loop {
            chain += 1;
            self.check_chain(chain)?;
            if self.eat_symbol("->>") {
                let path = self.parse_primary()?;
                expr = Expr::JsonOp {
                    expr: Box::new(expr),
                    path: Box::new(path),
                    as_text: true,
                };
            } else if self.eat_symbol("->") {
                let path = self.parse_primary()?;
                expr = Expr::JsonOp {
                    expr: Box::new(expr),
                    path: Box::new(path),
                    as_text: false,
                };
            } else if self.eat_symbol("[") {
                let index = self.parse_expr()?;
                self.expect_symbol("]")?;
                expr = Expr::Subscript {
                    expr: Box::new(expr),
                    index: Box::new(index),
                };
            } else if self.eat_symbol("::") {
                let ty = self.parse_type()?;
                expr = Expr::Cast {
                    expr: Box::new(expr),
                    ty,
                };
            } else if self.eat_kw("collate") {
                let name = self.ident()?;
                expr = Expr::Collate {
                    expr: Box::new(expr),
                    name,
                };
            } else if self.eat_kw("at") {
                self.expect_kw("time")?;
                self.expect_kw("zone")?;
                let zone = match self.next() {
                    Token::Str(s) => s,
                    Token::Ident(s) => s,
                    _ => return Err(self.err("AT TIME ZONE needs a quoted zone name")),
                };
                expr = Expr::AtTimeZone {
                    expr: Box::new(expr),
                    zone,
                };
            } else {
                break;
            }
        }
        Ok(expr)
    }

    fn parse_frame_bound(&mut self) -> Result<FrameBound> {
        if self.eat_kw("unbounded") {
            if self.eat_kw("preceding") {
                return Ok(FrameBound::UnboundedPreceding);
            }
            self.expect_kw("following")?;
            return Ok(FrameBound::UnboundedFollowing);
        }
        if self.eat_kw("current") {
            self.expect_kw("row")?;
            return Ok(FrameBound::CurrentRow);
        }
        let expr = self.parse_additive()?;
        if self.eat_kw("preceding") {
            return Ok(FrameBound::Preceding(Box::new(expr)));
        }
        if self.eat_kw("following") {
            return Ok(FrameBound::Following(Box::new(expr)));
        }
        Err(self.err("expected PRECEDING or FOLLOWING in window frame bound"))
    }

    fn parse_window_frame(
        &mut self,
        func_name: &str,
        order_by: &[(Expr, bool, Option<bool>)],
    ) -> Result<Option<WindowFrame>> {
        let kind = if self.eat_kw("rows") {
            FrameKind::Rows
        } else if self.eat_kw("range") {
            FrameKind::Range
        } else if self.eat_kw("groups") {
            FrameKind::Groups
        } else {
            return Ok(None);
        };
        if !is_aggregate_name(func_name)
            && !matches!(func_name, "first_value" | "last_value" | "nth_value")
        {
            return Err(self.err(&format!("window frame is not allowed for {func_name}()")));
        }
        let (start, end) = if self.eat_kw("between") {
            let start = self.parse_frame_bound()?;
            self.expect_kw("and")?;
            let end = self.parse_frame_bound()?;
            (start, end)
        } else {
            let start = self.parse_frame_bound()?;
            (start, FrameBound::CurrentRow)
        };
        // Bound ordering rules (Postgres).
        let rank = |b: &FrameBound| match b {
            FrameBound::UnboundedPreceding => 0,
            FrameBound::Preceding(_) => 1,
            FrameBound::CurrentRow => 2,
            FrameBound::Following(_) => 3,
            FrameBound::UnboundedFollowing => 4,
        };
        if matches!(start, FrameBound::UnboundedFollowing) {
            return Err(self.err("frame start cannot be UNBOUNDED FOLLOWING"));
        }
        if matches!(end, FrameBound::UnboundedPreceding) {
            return Err(self.err("frame end cannot be UNBOUNDED PRECEDING"));
        }
        if rank(&start) > rank(&end) {
            return Err(self.err("frame starting from following row cannot have preceding rows"));
        }
        if kind == FrameKind::Range {
            let has_offset = matches!(start, FrameBound::Preceding(_) | FrameBound::Following(_))
                || matches!(end, FrameBound::Preceding(_) | FrameBound::Following(_));
            if has_offset && order_by.len() != 1 {
                return Err(self.err(
                    "RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column",
                ));
            }
        }
        let exclusion = if self.eat_kw("exclude") {
            if self.eat_kw("current") {
                self.expect_kw("row")?;
                FrameExclusion::CurrentRow
            } else if self.eat_kw("group") {
                FrameExclusion::Group
            } else if self.eat_kw("ties") {
                FrameExclusion::Ties
            } else if self.eat_kw("no") {
                self.expect_kw("others")?;
                FrameExclusion::NoOthers
            } else {
                return Err(
                    self.err("expected CURRENT ROW, GROUP, TIES or NO OTHERS after EXCLUDE")
                );
            }
        } else {
            FrameExclusion::NoOthers
        };
        Ok(Some(WindowFrame {
            kind,
            start,
            end,
            exclusion,
        }))
    }

    fn parse_primary(&mut self) -> Result<Expr> {
        match self.next() {
            Token::Number(n) => Ok(Expr::Literal(parse_number(&n)?)),
            Token::Str(s) => Ok(Expr::Literal(Value::Text(s))),
            Token::Param(p) => {
                let idx = match p {
                    Some(n) => n - 1,
                    None => {
                        let idx = self.next_param;
                        self.next_param += 1;
                        idx
                    }
                };
                Ok(Expr::Param(idx))
            }
            Token::Symbol("(") => {
                if self.peek_kw("select") || self.peek_kw("with") {
                    let select = self.parse_select()?;
                    self.expect_symbol(")")?;
                    return Ok(Expr::Subquery(Box::new(select)));
                }
                let expr = self.parse_expr()?;
                self.expect_symbol(")")?;
                Ok(expr)
            }
            Token::Ident(name) => match name.as_str() {
                "case" => {
                    let operand = if self.peek_kw("when") {
                        None
                    } else {
                        Some(Box::new(self.parse_expr()?))
                    };
                    let mut whens = Vec::new();
                    while self.eat_kw("when") {
                        let cond = self.parse_expr()?;
                        self.expect_kw("then")?;
                        let value = self.parse_expr()?;
                        whens.push((cond, value));
                    }
                    if whens.is_empty() {
                        return Err(self.err("CASE needs at least one WHEN"));
                    }
                    let else_ = if self.eat_kw("else") {
                        Some(Box::new(self.parse_expr()?))
                    } else {
                        None
                    };
                    self.expect_kw("end")?;
                    Ok(Expr::Case {
                        operand,
                        whens,
                        else_,
                    })
                }
                "exists" if matches!(self.peek(), Token::Symbol("(")) => {
                    self.expect_symbol("(")?;
                    let select = self.parse_select()?;
                    self.expect_symbol(")")?;
                    Ok(Expr::Exists(Box::new(select)))
                }
                "array" if matches!(self.peek(), Token::Symbol("[")) => {
                    self.expect_symbol("[")?;
                    let mut items = Vec::new();
                    if !matches!(self.peek(), Token::Symbol("]")) {
                        loop {
                            items.push(self.parse_expr()?);
                            if !self.eat_symbol(",") {
                                break;
                            }
                        }
                    }
                    self.expect_symbol("]")?;
                    Ok(Expr::ArrayLiteral(items))
                }
                "cast" if matches!(self.peek(), Token::Symbol("(")) => {
                    self.expect_symbol("(")?;
                    let expr = self.parse_expr()?;
                    self.expect_kw("as")?;
                    let ty = self.parse_type()?;
                    self.expect_symbol(")")?;
                    Ok(Expr::Cast {
                        expr: Box::new(expr),
                        ty,
                    })
                }
                "interval" | "date" | "timestamp" | "timestamptz" | "localdate" | "vector"
                    if matches!(self.peek(), Token::Str(_)) =>
                {
                    let text = match self.next() {
                        Token::Str(s) => s,
                        _ => unreachable!(),
                    };
                    Ok(Expr::Literal(match name.as_str() {
                        "interval" => Value::Interval(Interval::parse(&text)?),
                        "date" | "localdate" => Value::Date(crate::value::parse_date(&text)?),
                        "timestamp" => Value::Timestamp(crate::value::parse_timestamp(&text)?),
                        "vector" => vazi_types::Vector::parse(&text)?.to_value(),
                        _ => Value::Timestamptz(crate::value::parse_timestamptz(&text)?),
                    }))
                }
                "null" => Ok(Expr::Literal(Value::Null)),
                "true" => Ok(Expr::Literal(Value::Bool(true))),
                "false" => Ok(Expr::Literal(Value::Bool(false))),
                "current_timestamp" | "now" | "current_date" | "current_time"
                | "localtimestamp" | "current_user" | "session_user" | "user"
                    if !matches!(self.peek(), Token::Symbol("(")) =>
                {
                    Ok(Expr::Func {
                        name: match name.as_str() {
                            "current_timestamp" | "localtimestamp" => "now".into(),
                            other => other.to_string(),
                        },
                        args: Vec::new(),
                        star: false,
                        distinct: false,
                        filter: None,
                        agg_order: Vec::new(),
                    })
                }
                "extract" if matches!(self.peek(), Token::Symbol("(")) => {
                    self.expect_symbol("(")?;
                    let field = self.ident()?;
                    self.expect_kw("from")?;
                    let expr = self.parse_expr()?;
                    self.expect_symbol(")")?;
                    Ok(Expr::Func {
                        name: "extract".into(),
                        args: vec![Expr::Literal(Value::Text(field)), expr],
                        star: false,
                        distinct: false,
                        filter: None,
                        agg_order: Vec::new(),
                    })
                }
                _ => {
                    // Schema-qualified function: pg_catalog.count(..)
                    // (built-in) or app.my_func(..) (user-defined).
                    let mut name = name;
                    if self.peek() == &Token::Symbol(".")
                        && matches!(self.tokens.get(self.pos + 2), Some(Token::Symbol("(")))
                    {
                        self.next(); // .
                        let func = self.ident()?;
                        name = if name == "pg_catalog" {
                            func
                        } else {
                            format!("{name}.{func}")
                        };
                    }
                    if self.eat_symbol("(") {
                        // Special SQL syntax forms.
                        if name == "trim" {
                            let mode = if self.eat_kw("both") {
                                "both"
                            } else if self.eat_kw("leading") {
                                "leading"
                            } else if self.eat_kw("trailing") {
                                "trailing"
                            } else {
                                ""
                            };
                            if !mode.is_empty() {
                                let chars = if self.peek_kw("from") {
                                    Expr::Literal(Value::Text(" ".into()))
                                } else {
                                    self.parse_expr()?
                                };
                                self.expect_kw("from")?;
                                let expr = self.parse_expr()?;
                                self.expect_symbol(")")?;
                                return Ok(Expr::Func {
                                    name: format!("trim_{mode}"),
                                    args: vec![expr, chars],
                                    star: false,
                                    distinct: false,
                                    filter: None,
                                    agg_order: Vec::new(),
                                });
                            }
                        }
                        if name == "substring" {
                            let save = self.pos;
                            let save_param = self.next_param;
                            let expr = self.parse_expr()?;
                            if self.eat_kw("from") {
                                let start = self.parse_expr()?;
                                let mut args = vec![expr, start];
                                if self.eat_kw("for") {
                                    args.push(self.parse_expr()?);
                                }
                                self.expect_symbol(")")?;
                                return Ok(Expr::Func {
                                    name,
                                    args,
                                    star: false,
                                    distinct: false,
                                    filter: None,
                                    agg_order: Vec::new(),
                                });
                            }
                            self.pos = save;
                            self.next_param = save_param;
                        }
                        if name == "position" {
                            let save = self.pos;
                            let save_param = self.next_param;
                            // Additive level: a full expression would
                            // swallow the IN as an IN-list operator.
                            let needle = self.parse_additive()?;
                            if self.eat_kw("in") {
                                let haystack = self.parse_expr()?;
                                self.expect_symbol(")")?;
                                return Ok(Expr::Func {
                                    name,
                                    args: vec![haystack, needle],
                                    star: false,
                                    distinct: false,
                                    filter: None,
                                    agg_order: Vec::new(),
                                });
                            }
                            self.pos = save;
                            self.next_param = save_param;
                        }
                        let distinct = self.eat_kw("distinct");
                        if distinct && !is_aggregate_name(&name) {
                            return Err(self.err(&format!(
                                "DISTINCT is only supported in aggregate functions, not {name}()"
                            )));
                        }
                        self.eat_kw("all");
                        let star = self.eat_symbol("*");
                        if star && distinct {
                            return Err(self.err("COUNT(DISTINCT *) is not supported"));
                        }
                        let mut args = Vec::new();
                        let mut agg_order = Vec::new();
                        if !star && !matches!(self.peek(), Token::Symbol(")")) {
                            loop {
                                if self.peek_kw("order") {
                                    break;
                                }
                                args.push(self.parse_expr()?);
                                if !self.eat_symbol(",") {
                                    break;
                                }
                            }
                            if self.eat_kw("order") {
                                self.expect_kw("by")?;
                                if !is_aggregate_name(&name) {
                                    return Err(self.err(&format!(
                                        "ORDER BY inside {name}() is only supported for aggregates"
                                    )));
                                }
                                loop {
                                    agg_order.push(self.parse_order_item()?);
                                    if !self.eat_symbol(",") {
                                        break;
                                    }
                                }
                            }
                        }
                        self.expect_symbol(")")?;
                        // Aggregate FILTER (WHERE ..)
                        let mut filter = None;
                        if self.eat_kw("filter") {
                            if !is_aggregate_name(&name) {
                                return Err(self.err(&format!(
                                    "FILTER is only supported on aggregate functions, not {name}()"
                                )));
                            }
                            self.expect_symbol("(")?;
                            self.expect_kw("where")?;
                            filter = Some(Box::new(self.parse_expr()?));
                            self.expect_symbol(")")?;
                        }
                        if self.peek_kw("within") {
                            return Err(
                                self.err("WITHIN GROUP ordered-set aggregates are not supported")
                            );
                        }
                        if self.peek_kw("over") {
                            if !is_window_name(&name) {
                                return Err(self.err(&format!("{name} is not a window function")));
                            }
                            if distinct || filter.is_some() || !agg_order.is_empty() {
                                return Err(self.err(
                                    "DISTINCT/FILTER/ORDER BY in a window aggregate is not supported",
                                ));
                            }
                            self.next(); // OVER
                            if !matches!(self.peek(), Token::Symbol("(")) {
                                return Err(self.err("named windows (OVER name) are not supported"));
                            }
                            self.expect_symbol("(")?;
                            let mut partition_by = Vec::new();
                            let mut order_by = Vec::new();
                            if self.eat_kw("partition") {
                                self.expect_kw("by")?;
                                loop {
                                    partition_by.push(self.parse_expr()?);
                                    if !self.eat_symbol(",") {
                                        break;
                                    }
                                }
                            }
                            if self.eat_kw("order") {
                                self.expect_kw("by")?;
                                loop {
                                    order_by.push(self.parse_order_item()?);
                                    if !self.eat_symbol(",") {
                                        break;
                                    }
                                }
                            }
                            let frame = self.parse_window_frame(&name, &order_by)?;
                            self.expect_symbol(")")?;
                            return Ok(Expr::Window {
                                name,
                                args,
                                star,
                                partition_by,
                                order_by,
                                frame,
                            });
                        }
                        if matches!(
                            name.as_str(),
                            "row_number"
                                | "rank"
                                | "dense_rank"
                                | "lag"
                                | "lead"
                                | "ntile"
                                | "first_value"
                                | "last_value"
                                | "nth_value"
                        ) {
                            return Err(self.err(&format!("{name} requires an OVER clause")));
                        }
                        Ok(Expr::Func {
                            name,
                            args,
                            star,
                            distinct,
                            filter,
                            agg_order,
                        })
                    } else if self.eat_symbol(".") {
                        let col = self.ident()?;
                        Ok(Expr::Column {
                            qualifier: Some(name),
                            name: col,
                        })
                    } else {
                        Ok(Expr::Column {
                            qualifier: None,
                            name,
                        })
                    }
                }
            },
            Token::QuotedIdent(name) => {
                if self.eat_symbol(".") {
                    let col = self.ident()?;
                    Ok(Expr::Column {
                        qualifier: Some(name),
                        name: col,
                    })
                } else {
                    Ok(Expr::Column {
                        qualifier: None,
                        name,
                    })
                }
            }
            _ => Err(self.err("expected expression")),
        }
    }
}

fn parse_number(n: &str) -> Result<Value> {
    if n.contains(['e', 'E']) {
        let f: f64 = n
            .parse()
            .map_err(|_| VaziError::new(ErrorCode::SyntaxError, format!("bad number {n}")))?;
        return Ok(Value::Float64(f));
    }
    if n.contains('.') {
        return Ok(Value::Decimal(Decimal::parse(n)?));
    }
    match n.parse::<i64>() {
        Ok(x) => Ok(Value::Int64(x)),
        Err(_) => match n.parse::<u64>() {
            Ok(x) => Ok(Value::UInt64(x)),
            Err(_) => Err(VaziError::new(
                ErrorCode::SyntaxError,
                format!("number out of range {n}"),
            )),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_core_statements() {
        let stmts = parse_all(
            "CREATE TABLE users (id UUID PRIMARY KEY, name TEXT NOT NULL, balance MONEY(EGP) DEFAULT 0, age INT UNIQUE);
             INSERT INTO users (id, name) VALUES (?, 'x'), ($1, 'y');
             SELECT u.name, COUNT(*) AS n FROM users u LEFT JOIN orders o ON o.user_id = u.id
             WHERE u.age >= 18 AND (u.name LIKE 'a%' OR u.balance IS NOT NULL)
             GROUP BY u.name HAVING COUNT(*) > 1 ORDER BY n DESC LIMIT 10 OFFSET 5;",
        )
        .unwrap();
        assert_eq!(stmts.len(), 3);
        match &stmts[0] {
            Statement::CreateTable { columns, .. } => {
                assert_eq!(columns.len(), 4);
                assert!(columns[0].primary_key);
                assert!(!columns[1].nullable);
                assert!(columns[3].unique);
            }
            other => panic!("{other:?}"),
        }
        match &stmts[2] {
            Statement::Select(s) => {
                assert_eq!(s.joins.len(), 1);
                assert_eq!(s.joins[0].kind, JoinKind::Left);
                assert_eq!(s.group_by.len(), 1);
                assert!(s.having.is_some());
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn syntax_errors_are_reported() {
        assert_eq!(
            parse_all("SELEC 1").unwrap_err().code,
            ErrorCode::SyntaxError
        );
        assert!(parse_all("SELECT FROM t").is_err());
        assert!(parse_all("CREATE TABLE t (a NOPE)").is_err());
        assert!(parse_all("").is_err());
    }
}
