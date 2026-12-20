//! SQL lexer + recursive-descent parser producing an AST.
//! Supported grammar is documented in docs/FEATURE_STATUS.md.

use vazi_catalog::{FkAction, SqlType};
use vazi_core::{ErrorCode, Result, VaziError};
use vazi_txn::Isolation;
use vazi_types::{Decimal, Interval, Value};

#[derive(Debug, Clone)]
pub enum Expr {
    Literal(Value),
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
        order_by: Vec<(Expr, bool)>,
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
}

impl Expr {
    pub fn is_aggregate(&self) -> bool {
        match self {
            Expr::Func { name, .. } => is_aggregate_name(name),
            Expr::Unary { expr, .. } => expr.is_aggregate(),
            Expr::Binary { left, right, .. } => left.is_aggregate() || right.is_aggregate(),
            Expr::IsNull { expr, .. } => expr.is_aggregate(),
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
            Expr::Between { expr, lo, hi, .. } => {
                expr.column_refs(out);
                lo.column_refs(out);
                hi.column_refs(out);
            }
            Expr::Func { args, .. } => {
                for a in args {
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
                ..
            } => {
                for a in args {
                    a.column_refs(out);
                }
                for a in partition_by {
                    a.column_refs(out);
                }
                for (a, _) in order_by {
                    a.column_refs(out);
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
            Expr::Literal(_) | Expr::Param(_) => {}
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
    for (e, _) in &select.order_by {
        e.column_refs(out);
    }
    for (_, part) in &select.unions {
        select_column_refs(part, out);
    }
}

pub fn is_aggregate_name(name: &str) -> bool {
    matches!(name, "count" | "sum" | "avg" | "min" | "max")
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
            Expr::Between { expr, lo, hi, .. } => {
                expr.has_window() || lo.has_window() || hi.has_window()
            }
            Expr::Func { args, .. } => args.iter().any(|e| e.has_window()),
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
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinKind {
    Inner,
    Left,
}

#[derive(Debug, Clone)]
pub struct Join {
    pub kind: JoinKind,
    pub table: TableRef,
    pub on: Expr,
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

#[derive(Debug, Clone)]
pub struct SelectStmt {
    pub ctes: Vec<Cte>,
    pub unions: Vec<(bool, SelectStmt)>, // (all, part)
    pub distinct: bool,
    pub projections: Vec<Projection>,
    pub from: TableRef,
    pub joins: Vec<Join>,
    pub where_: Option<Expr>,
    pub group_by: Vec<Expr>,
    pub having: Option<Expr>,
    pub order_by: Vec<(Expr, bool)>, // (expr, ascending)
    pub limit: Option<Expr>,
    pub offset: Option<Expr>,
    /// Phase D schema time-travel: `FROM t AS OF REVISION n`.
    pub as_of_revision: Option<u64>,
    /// Phase F row flashback: `FROM t AS OF TIMESTAMP '...'`.
    pub as_of_timestamp_micros: Option<i64>,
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

#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)] // AST node; boxing every variant hurts ergonomics
pub enum Statement {
    CreateTable {
        name: String,
        if_not_exists: bool,
        columns: Vec<ColumnSpec>,
        constraints: Vec<TableConstraint>,
        partition_by: Option<(String, String)>,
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
        sets: Vec<(String, Expr)>,
        where_: Option<Expr>,
        returning: Option<Vec<Projection>>,
    },
    Delete {
        table: String,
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
    Vacuum,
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
        timing: TriggerTiming,
        event: TriggerEvent,
        table: String,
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
    /// Only inside a trigger body: `SET NEW.col = expr` (BEFORE triggers).
    TriggerSetNew {
        column: String,
        expr: Expr,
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
            '(' | ')' | ',' | ';' | '*' | '+' | '/' | '%' | '=' | '[' | ']' => {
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
                    _ => match c {
                        '<' => ("<", 1),
                        '>' => (">", 1),
                        '.' => (".", 1),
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

    fn parse_statement(&mut self) -> Result<Statement> {
        if self.eat_kw("create") {
            let replace = if self.eat_kw("or") {
                self.expect_kw("replace")?;
                true
            } else {
                false
            };
            if self.eat_kw("table") {
                return self.parse_create_table();
            }
            if self.eat_kw("view") {
                let if_not_exists = self.parse_if_not_exists()?;
                let name = self.ident()?;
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
                if replace {
                    return Err(self.err("CREATE OR REPLACE SEQUENCE is not supported"));
                }
                return self.parse_create_sequence();
            }
            if self.eat_kw("trigger") {
                if replace {
                    return Err(self.err("CREATE OR REPLACE TRIGGER is not supported"));
                }
                return self.parse_create_trigger();
            }
            return Err(self.err("expected TABLE, VIEW, INDEX or TRIGGER after CREATE"));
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
                Some(self.ident()?)
            } else {
                None
            };
            return Ok(Statement::Analyze(table));
        }
        if self.eat_kw("prepare") {
            let name = self.ident()?;
            // Optional parameter type list is accepted and ignored for
            // execution (values are coerced by target columns); types are
            // still parsed so typos surface.
            if self.eat_symbol("(") {
                loop {
                    let _ = self.parse_type()?;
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
            // Accept common cursor options.
            loop {
                if self.eat_kw("binary") || self.eat_kw("insensitive") || self.eat_kw("scroll") {
                    continue;
                }
                if self.eat_kw("no") {
                    self.expect_kw("scroll")?;
                    continue;
                }
                break;
            }
            self.expect_kw("cursor")?;
            self.eat_kw("with");
            self.eat_kw("hold");
            self.eat_kw("without");
            self.eat_kw("hold");
            self.expect_kw("for")?;
            let select = self.parse_select()?;
            return Ok(Statement::DeclareCursor {
                name,
                select: Box::new(select),
            });
        }
        if self.eat_kw("fetch") || self.eat_kw("move") {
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
            let table = self.ident()?;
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
            self.eat_kw("analyze");
            self.eat_kw("full");
            return Ok(Statement::Vacuum);
        }
        if self.eat_kw("drop") {
            if self.eat_kw("table") {
                let if_exists = self.parse_if_exists()?;
                let name = self.ident()?;
                return Ok(Statement::DropTable { name, if_exists });
            }
            if self.eat_kw("index") {
                let if_exists = self.parse_if_exists()?;
                let name = self.ident()?;
                return Ok(Statement::DropIndex { name, if_exists });
            }
            if self.eat_kw("view") {
                let if_exists = self.parse_if_exists()?;
                let name = self.ident()?;
                return Ok(Statement::DropView { name, if_exists });
            }
            if self.eat_kw("sequence") {
                let if_exists = self.parse_if_exists()?;
                let name = self.ident()?;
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
            return Err(self.err("expected TABLE, INDEX, VIEW or TRIGGER after DROP"));
        }
        if self.eat_kw("alter") {
            if self.eat_kw("sequence") {
                let name = self.ident()?;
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
            let name = self.ident()?;
            if self.eat_kw("add") {
                self.eat_kw("column");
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
                self.eat_kw("column");
                let col = self.ident()?;
                return Ok(Statement::AlterTable {
                    name,
                    action: AlterAction::DropColumn { name: col },
                });
            }
            if self.eat_kw("alter") {
                self.eat_kw("column");
                let col = self.ident()?;
                self.eat_kw("set");
                self.eat_kw("data");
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
            let table = self.ident()?;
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
            let returning = self.parse_returning()?;
            return Ok(Statement::Update {
                table,
                sets,
                where_,
                returning,
            });
        }
        if self.eat_kw("delete") {
            self.expect_kw("from")?;
            let table = self.ident()?;
            let where_ = if self.eat_kw("where") {
                Some(self.parse_expr()?)
            } else {
                None
            };
            let returning = self.parse_returning()?;
            return Ok(Statement::Delete {
                table,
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
            self.eat_kw("local");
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
                        analyze_option = true;
                        self.eat_kw("true");
                        self.eat_kw("false");
                    } else if self.eat_kw("format") {
                        format_json = self.eat_kw("json");
                        if !format_json {
                            self.eat_kw("text");
                        }
                    } else if self.eat_kw("costs")
                        || self.eat_kw("verbose")
                        || self.eat_kw("buffers")
                    {
                        self.eat_kw("true");
                        self.eat_kw("false");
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
            let name = self.ident()?;
            return Ok(Statement::ShowConfig(name));
        }
        if self.peek_kw("grant") || self.peek_kw("revoke") {
            return self.parse_grant_revoke();
        }
        if self.eat_kw("describe") || self.eat_kw("desc") {
            let name = self.ident()?;
            return Ok(Statement::Describe(name));
        }
        Err(self.err("unsupported statement"))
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
            self.ident()?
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
            } else {
                Err(self.err("only SET NULL is supported for FK actions"))
            }
        } else {
            Err(self.err("expected CASCADE, RESTRICT, NO ACTION or SET NULL"))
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

    fn parse_create_sequence(&mut self) -> Result<Statement> {
        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.ident()?;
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
                let _ = self.parse_type()?;
            } else {
                break;
            }
        }
        Ok(Statement::CreateSequence {
            name,
            if_not_exists,
            start,
            increment,
            min_value,
            max_value,
            cycle,
            cache,
        })
    }

    fn parse_create_table(&mut self) -> Result<Statement> {
        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.ident()?;
        // CREATE TABLE child PARTITION OF parent FOR VALUES ...
        if self.eat_kw("partition") {
            self.expect_kw("of")?;
            let parent = self.ident()?;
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
            let constraint_name = if self.eat_kw("constraint") {
                Some(self.ident()?)
            } else {
                None
            };
            if self.eat_kw("primary") {
                self.expect_kw("key")?;
                let cols = self.parse_ident_list()?;
                constraints.push(TableConstraint::PrimaryKey(cols));
            } else if self.eat_kw("unique") {
                let cols = self.parse_ident_list()?;
                constraints.push(TableConstraint::Unique(cols));
            } else if self.eat_kw("foreign") {
                self.expect_kw("key")?;
                let cols = self.parse_ident_list()?;
                self.expect_kw("references")?;
                let ref_table = self.ident()?;
                let ref_columns = if matches!(self.peek(), Token::Symbol("(")) {
                    self.parse_ident_list()?
                } else {
                    Vec::new()
                };
                let (on_delete, on_update) = self.parse_fk_actions()?;
                constraints.push(TableConstraint::ForeignKey {
                    name: constraint_name,
                    columns: cols,
                    ref_table,
                    ref_columns,
                    on_delete,
                    on_update,
                });
            } else if self.eat_kw("check") {
                self.expect_symbol("(")?;
                let expr = self.parse_expr()?;
                self.expect_symbol(")")?;
                constraints.push(TableConstraint::Check {
                    name: constraint_name,
                    expr,
                });
            } else if constraint_name.is_some() {
                return Err(self.err(
                    "expected PRIMARY KEY, UNIQUE, FOREIGN KEY or CHECK after CONSTRAINT name",
                ));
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
        Ok(Statement::CreateTable {
            name,
            if_not_exists,
            columns,
            constraints,
            partition_by,
        })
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
                spec.default = Some(self.parse_primary()?);
            } else if self.eat_kw("references") {
                let table = self.ident()?;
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
                            if self.eat_symbol("(") {
                                // Identity sequence options are accepted;
                                // START WITH is honoured by naming only in
                                // this version (documented).
                                let mut depth = 1;
                                while depth > 0 {
                                    match self.next() {
                                        Token::Symbol("(") => depth += 1,
                                        Token::Symbol(")") => depth -= 1,
                                        Token::Eof => {
                                            return Err(self.err("unterminated identity options"))
                                        }
                                        _ => {}
                                    }
                                }
                            }
                        } else {
                            self.expect_symbol("(")?;
                            spec.generated = Some(self.parse_expr()?);
                            self.expect_symbol(")")?;
                            self.eat_kw("stored");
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
                } else {
                    return Err(self.err("expected ALWAYS or BY DEFAULT after GENERATED"));
                }
            } else if self.eat_kw("collate") {
                // Collation name accepted; VAZI compares text by Unicode
                // scalar order unless a *_ci index/expression is used.
                let _ = self.ident()?;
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

    fn parse_create_index(&mut self, unique: bool) -> Result<Statement> {
        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.ident()?;
        self.expect_kw("on")?;
        let table = self.ident()?;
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
            } else {
                columns.push(self.ident()?);
                // Per-column ordering/nulls options accepted.
                self.eat_kw("asc");
                self.eat_kw("desc");
                if self.eat_kw("nulls") {
                    self.eat_kw("first");
                    self.eat_kw("last");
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
        Ok(Statement::CreateIndex {
            name,
            table,
            columns,
            unique,
            if_not_exists,
            predicate,
            expression,
            include,
        })
    }

    fn parse_insert(&mut self) -> Result<Statement> {
        self.expect_kw("into")?;
        let table = self.ident()?;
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
        self.expect_kw("values")?;
        let mut rows = Vec::new();
        loop {
            self.expect_symbol("(")?;
            let mut row = Vec::new();
            loop {
                row.push(self.parse_expr()?);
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

    fn parse_create_trigger(&mut self) -> Result<Statement> {
        let name = self.ident()?;
        let timing = if self.eat_kw("before") {
            TriggerTiming::Before
        } else if self.eat_kw("after") {
            TriggerTiming::After
        } else {
            return Err(self.err("expected BEFORE or AFTER in CREATE TRIGGER"));
        };
        let event = if self.eat_kw("insert") {
            TriggerEvent::Insert
        } else if self.eat_kw("update") {
            // `UPDATE OF col` is not supported (whole-row only).
            if self.peek_kw("of") {
                return Err(self.err("UPDATE OF column triggers are not supported"));
            }
            TriggerEvent::Update
        } else if self.eat_kw("delete") {
            TriggerEvent::Delete
        } else {
            return Err(self.err("expected INSERT, UPDATE or DELETE in CREATE TRIGGER"));
        };
        self.expect_kw("on")?;
        let table = self.ident()?;
        // FOR EACH ROW is the only supported granularity; statement-level
        // triggers are rejected explicitly rather than silently row-level.
        if self.eat_kw("for") {
            self.expect_kw("each")?;
            if !self.eat_kw("row") {
                return Err(self.err(
                    "only FOR EACH ROW triggers are supported (no statement-level triggers)",
                ));
            }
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
            timing,
            event,
            table,
            when,
            body,
        })
    }

    fn parse_trigger_body_statement(&mut self) -> Result<Statement> {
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
                "trigger body statements must be INSERT, UPDATE, DELETE, SELECT or SET NEW.col = ..",
            )),
        }
    }

    fn parse_table_ref(&mut self) -> Result<TableRef> {
        let name = self.ident()?;
        // Phase D: `FROM t AS OF REVISION n` — AS here starts the
        // time-travel clause, not an alias.
        let as_of_ahead = self.peek_kw("as")
            && self
                .tokens
                .get(self.pos + 1)
                .map(|t| t == &Token::Ident("of".to_string()))
                .unwrap_or(false);
        let alias = if as_of_ahead {
            name.clone()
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
                "on",
                "group",
                "having",
                "order",
                "limit",
                "offset",
                "union",
                "returning",
                "as",
            ];
            if KEYWORDS.contains(&s.as_str()) {
                name.clone()
            } else {
                self.next();
                s
            }
        } else {
            name.clone()
        };
        Ok(TableRef { name, alias })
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
        while self.eat_kw("union") {
            let all = if self.eat_kw("all") {
                true
            } else {
                self.eat_kw("distinct");
                false
            };
            let part = self.parse_select_core()?;
            stmt.unions.push((all, part));
        }
        // ORDER BY / LIMIT / OFFSET bind to the whole (union) result.
        if self.eat_kw("order") {
            self.expect_kw("by")?;
            loop {
                let expr = self.parse_expr()?;
                let ascending = if self.eat_kw("desc") {
                    false
                } else {
                    self.eat_kw("asc");
                    true
                };
                stmt.order_by.push((expr, ascending));
                if !self.eat_symbol(",") {
                    break;
                }
            }
        }
        loop {
            if self.eat_kw("limit") {
                stmt.limit = Some(self.parse_primary()?);
            } else if self.eat_kw("offset") {
                stmt.offset = Some(self.parse_primary()?);
            } else {
                break;
            }
        }
        Ok(stmt)
    }

    fn parse_select_core(&mut self) -> Result<SelectStmt> {
        self.expect_kw("select")?;
        let distinct = self.eat_kw("distinct");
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
            let mut joins = Vec::new();
            loop {
                let kind = if self.eat_kw("join") || (self.eat_kw("inner") && self.eat_kw("join")) {
                    JoinKind::Inner
                } else if self.eat_kw("left") {
                    self.eat_kw("outer");
                    self.expect_kw("join")?;
                    JoinKind::Left
                } else {
                    break;
                };
                let table = self.parse_table_ref()?;
                self.expect_kw("on")?;
                let on = self.parse_expr()?;
                joins.push(Join { kind, table, on });
            }
            if as_of_revision.is_none() && as_of_timestamp_micros.is_none() {
                (as_of_revision, as_of_timestamp_micros) = self.parse_as_of()?;
            }
            (from, joins)
        } else {
            (
                TableRef {
                    name: String::new(),
                    alias: String::new(),
                },
                Vec::new(),
            )
        };
        let where_ = if self.eat_kw("where") {
            Some(self.parse_expr()?)
        } else {
            None
        };
        let mut group_by = Vec::new();
        if self.eat_kw("group") {
            self.expect_kw("by")?;
            loop {
                group_by.push(self.parse_expr()?);
                if !self.eat_symbol(",") {
                    break;
                }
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
            having,
            order_by: Vec::new(),
            limit: None,
            offset: None,
            as_of_revision,
            as_of_timestamp_micros,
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
        self.depth += 1;
        if self.depth > 64 {
            self.depth -= 1;
            return Err(self.err("expression nesting too deep (limit 64)"));
        }
        let result = self.parse_or();
        self.depth -= 1;
        result
    }

    fn parse_or(&mut self) -> Result<Expr> {
        let mut left = self.parse_and()?;
        while self.eat_kw("or") {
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
        while self.eat_kw("and") {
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
            let expr = self.parse_not()?;
            return Ok(Expr::Unary {
                op: UnaryOp::Not,
                expr: Box::new(expr),
            });
        }
        self.parse_comparison()
    }

    fn parse_comparison(&mut self) -> Result<Expr> {
        let left = self.parse_additive()?;
        if self.eat_kw("is") {
            let negated = self.eat_kw("not");
            self.expect_kw("null")?;
            return Ok(Expr::IsNull {
                expr: Box::new(left),
                negated,
            });
        }
        let negated = if self.peek_kw("not") {
            // NOT IN / NOT LIKE / NOT BETWEEN lookahead
            let save = self.pos;
            self.next();
            if self.peek_kw("in") || self.peek_kw("like") || self.peek_kw("between") {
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
        if self.eat_kw("like") {
            let pattern = self.parse_additive()?;
            return Ok(Expr::Like {
                expr: Box::new(left),
                pattern: Box::new(pattern),
                negated,
            });
        }
        if self.eat_kw("between") {
            let lo = self.parse_additive()?;
            self.expect_kw("and")?;
            let hi = self.parse_additive()?;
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
                let right = self.parse_additive()?;
                Ok(Expr::Binary {
                    op,
                    left: Box::new(left),
                    right: Box::new(right),
                })
            }
            None => Ok(left),
        }
    }

    fn parse_additive(&mut self) -> Result<Expr> {
        let mut left = self.parse_multiplicative()?;
        loop {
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
        loop {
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
        if self.eat_symbol("-") {
            let expr = self.parse_unary()?;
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
            return self.parse_unary();
        }
        self.parse_postfix()
    }

    /// Postfix JSON extraction and casts: `a -> 'k' ->> 0`, `x::INT`.
    fn parse_postfix(&mut self) -> Result<Expr> {
        let mut expr = self.parse_primary()?;
        loop {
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
                "interval" | "date" | "timestamp" | "timestamptz"
                    if matches!(self.peek(), Token::Str(_)) =>
                {
                    let text = match self.next() {
                        Token::Str(s) => s,
                        _ => unreachable!(),
                    };
                    Ok(Expr::Literal(match name.as_str() {
                        "interval" => Value::Interval(Interval::parse(&text)?),
                        "date" => Value::Date(crate::value::parse_date(&text)?),
                        "timestamp" => Value::Timestamp(crate::value::parse_timestamp(&text)?),
                        _ => Value::Timestamptz(crate::value::parse_timestamptz(&text)?),
                    }))
                }
                "null" => Ok(Expr::Literal(Value::Null)),
                "true" => Ok(Expr::Literal(Value::Bool(true))),
                "false" => Ok(Expr::Literal(Value::Bool(false))),
                "current_timestamp" | "now" if !matches!(self.peek(), Token::Symbol("(")) => {
                    Ok(Expr::Func {
                        name: "now".into(),
                        args: Vec::new(),
                        star: false,
                    })
                }
                _ => {
                    if self.eat_symbol("(") {
                        let star = self.eat_symbol("*");
                        let mut args = Vec::new();
                        if !star && !matches!(self.peek(), Token::Symbol(")")) {
                            loop {
                                args.push(self.parse_expr()?);
                                if !self.eat_symbol(",") {
                                    break;
                                }
                            }
                        }
                        self.expect_symbol(")")?;
                        if self.peek_kw("over") {
                            if !is_window_name(&name) {
                                return Err(self.err(&format!("{name} is not a window function")));
                            }
                            self.next(); // OVER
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
                                    let expr = self.parse_expr()?;
                                    let ascending = if self.eat_kw("desc") {
                                        false
                                    } else {
                                        self.eat_kw("asc");
                                        true
                                    };
                                    order_by.push((expr, ascending));
                                    if !self.eat_symbol(",") {
                                        break;
                                    }
                                }
                            }
                            // Explicit frames are rejected, never ignored:
                            // aggregates use the Postgres default frame.
                            if self.peek_kw("rows")
                                || self.peek_kw("range")
                                || self.peek_kw("groups")
                            {
                                return Err(self.err(
                                    "explicit window frames (ROWS/RANGE/GROUPS) are not supported",
                                ));
                            }
                            self.expect_symbol(")")?;
                            return Ok(Expr::Window {
                                name,
                                args,
                                star,
                                partition_by,
                                order_by,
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
                        ) {
                            return Err(self.err(&format!("{name} requires an OVER clause")));
                        }
                        Ok(Expr::Func { name, args, star })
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
