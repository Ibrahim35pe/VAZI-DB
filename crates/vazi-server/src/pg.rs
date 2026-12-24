//! PostgreSQL wire-protocol frontend: an honest, tested subset so
//! PostgreSQL-shaped clients (psql, drivers using the extended query
//! protocol) can run VAZI SQL. This is NOT PostgreSQL and does not
//! claim full compatibility — see docs/PG_COMPATIBILITY.md for the
//! exact matrix, including every documented deviation.
//!
//! Implemented: startup packet (protocol 3.0), SSLRequest -> TLS
//! upgrade ('S') when TLS is configured ('N' refusal otherwise,
//! GSSENCRequest always 'N'), cleartext-password authentication
//! against VAZI users (md5/scram are not offered), ParameterStatus,
//! BackendKeyData with a unique per-connection pid/secret,
//! CancelRequest that sets the target session's cancellation flag,
//! simple Query ('Q'), the extended query protocol
//! (Parse/Bind/Describe/Execute/Close/Sync/Flush, named and unnamed
//! statements/portals, text + common binary parameter/result
//! formats, Execute max-rows with PortalSuspended, skip-to-Sync error
//! recovery, implicit-transaction rollback of a failed extended
//! batch), COPY ... TO STDOUT / FROM STDIN (text + CSV),
//! LISTEN/UNLISTEN/NOTIFY (process-local, transactional delivery),
//! a documented pg_catalog/information_schema subset, Terminate
//! ('X'), and role enforcement identical to VZP/REST. A plaintext
//! startup is refused when `tls_require` is on or the bind host is
//! non-loopback without the explicit insecure override (no TLS
//! downgrade by omitting SSLRequest).

use crate::consensus::RouterState;
use crate::tls::ConnStream;
use crate::{check_role, log, Identity, Shared};
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use vazi_core::{ErrorCode, Result, VaziError};
use vazi_protocol::{count_parameters, Role};
use vazi_sql::parser::{Expr, Projection, Statement};
use vazi_sql::{format_value, parse_all, QueryResult, Session};
use vazi_types::{Date, Decimal, Interval, Time, Timestamp, Timestamptz, Uuid, Value};

const PROTOCOL_V3: u32 = 196608; // 3.0
const SSL_REQUEST: u32 = 80877103;
const GSSENC_REQUEST: u32 = 80877104;
const CANCEL_REQUEST: u32 = 80877102;
/// Regular message cap: 320 MiB, so a 128 MiB bytea media value in
/// hex text format (256 MiB) fits in one simple-query message.
const MAX_MESSAGE_BYTES: usize = 320 * 1024 * 1024;
/// Startup packets stay small (real PostgreSQL caps them ~10 KiB).
const MAX_STARTUP_BYTES: usize = 64 * 1024;
/// Pre-auth password message cap: passwords are capped at 1024
/// bytes by the auth store, so a larger message is never buffered.
const MAX_PASSWORD_MESSAGE_BYTES: usize = 4096;
/// Per-connection prepared statement / portal bounds.
const MAX_PG_STATEMENTS: usize = 1024;
const MAX_PG_PORTALS: usize = 1024;
/// Total COPY FROM STDIN payload cap (accumulated before insert so a
/// failed COPY inserts nothing).
const MAX_COPY_BYTES: usize = 256 * 1024 * 1024;
/// Idle LISTEN poll interval: notifications are delivered to an idle
/// listener within roughly this long.
const LISTEN_POLL: Duration = Duration::from_millis(100);
/// Microseconds between the Unix epoch and the PostgreSQL epoch
/// (2000-01-01 00:00:00 UTC), for binary date/time/timestamp.
const PG_EPOCH_MICROS: i64 = 946_684_800_000_000;
const PG_EPOCH_DAYS: i32 = 10_957; // 2000-01-01 as Unix days

// ---------------------------------------------------------------------------
// Process-wide registries: cancel keys and LISTEN subscribers.
//
// Keyed so independent servers/databases in one process do not cross
// talk: cancel entries are keyed by the unique (pid, secret) pair
// issued in BackendKeyData; listen subscribers are keyed by
// (database identity, channel). Entries are removed when the owning
// connection ends (see CleanupGuard).
// ---------------------------------------------------------------------------

static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);
static NEXT_BACKEND_PID: AtomicU64 = AtomicU64::new(10_000);

type CancelRegistry = Mutex<HashMap<(i32, i32), Arc<AtomicBool>>>;

fn cancel_registry() -> &'static CancelRegistry {
    static REGISTRY: OnceLock<CancelRegistry> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

#[derive(Clone)]
struct Notification {
    pid: i32,
    channel: String,
    payload: String,
}

type NotifyQueue = Arc<Mutex<VecDeque<Notification>>>;

/// (database identity, channel) -> subscribers (conn id, queue).
#[allow(clippy::type_complexity)]
fn listen_registry() -> &'static Mutex<HashMap<(usize, String), Vec<(u64, NotifyQueue)>>> {
    static REGISTRY: OnceLock<Mutex<HashMap<(usize, String), Vec<(u64, NotifyQueue)>>>> =
        OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

fn publish_notification(db_key: usize, notification: &Notification) {
    let queues: Vec<NotifyQueue> = {
        let registry = listen_registry().lock().unwrap();
        registry
            .get(&(db_key, notification.channel.clone()))
            .map(|subs| subs.iter().map(|(_, q)| q.clone()).collect())
            .unwrap_or_default()
    };
    for queue in queues {
        queue.lock().unwrap().push_back(notification.clone());
    }
}

/// Removes this connection's cancel + listen registry entries on drop,
/// whichever way the connection handler exits.
struct CleanupGuard {
    conn_id: u64,
    pid: i32,
    secret: i32,
}

impl Drop for CleanupGuard {
    fn drop(&mut self) {
        cancel_registry()
            .lock()
            .unwrap()
            .remove(&(self.pid, self.secret));
        let mut registry = listen_registry().lock().unwrap();
        registry.retain(|_, subs| {
            subs.retain(|(id, _)| *id != self.conn_id);
            !subs.is_empty()
        });
    }
}

/// BackendKeyData cancel secret: OS RNG only. `None` = refuse the
/// connection rather than issue a predictable cancel secret (the
/// old time+counter fallback was guessable by anyone who could
/// estimate connection time).
fn random_secret() -> Option<i32> {
    loop {
        let bytes = vazi_protocol::crypto::try_random_bytes(4)?;
        let secret = i32::from_be_bytes(bytes.try_into().ok()?);
        if secret != 0 {
            return Some(secret);
        }
    }
}

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// A PostgreSQL-shaped error to send as ErrorResponse.
#[derive(Debug, Clone)]
struct PgError {
    code: &'static str,
    message: String,
}

impl PgError {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        PgError {
            code,
            message: message.into(),
        }
    }
    fn syntax(message: impl Into<String>) -> Self {
        Self::new("42601", message)
    }
    fn unsupported(message: impl Into<String>) -> Self {
        Self::new("0A000", message)
    }
    fn protocol(message: impl Into<String>) -> Self {
        Self::new("08P01", message)
    }
}

impl From<VaziError> for PgError {
    fn from(error: VaziError) -> Self {
        PgError {
            code: sqlstate(&error),
            message: error.message,
        }
    }
}

impl From<&VaziError> for PgError {
    fn from(error: &VaziError) -> Self {
        PgError {
            code: sqlstate(error),
            message: error.message.clone(),
        }
    }
}

/// Handler failure: a PG error (send ErrorResponse, keep the
/// connection, skip to Sync in extended protocol) or a fatal
/// transport error (close the connection).
enum Flow {
    Pg(PgError),
    Fatal(VaziError),
}

type FlowResult<T> = std::result::Result<T, Flow>;

impl From<PgError> for Flow {
    fn from(error: PgError) -> Self {
        Flow::Pg(error)
    }
}

impl From<VaziError> for Flow {
    fn from(error: VaziError) -> Self {
        Flow::Fatal(error)
    }
}

fn sqlstate(error: &VaziError) -> &'static str {
    let message = error.message.as_str();
    if message.contains("statement cancelled") || message.contains("statement timeout") {
        return "57014"; // query_canceled
    }
    if message.contains("current transaction is aborted") {
        return "25P02"; // in_failed_sql_transaction
    }
    match error.code {
        ErrorCode::SyntaxError => "42601",
        ErrorCode::UndefinedTable => "42P01",
        ErrorCode::UndefinedColumn => "42703",
        ErrorCode::DuplicateKey => "23505",
        ErrorCode::ConstraintViolation => "23514",
        ErrorCode::PermissionDenied => "42501",
        ErrorCode::AuthenticationFailed => "28P01",
        ErrorCode::TypeMismatch | ErrorCode::InvalidValue => "22P02",
        ErrorCode::SerializationFailure | ErrorCode::LockConflict => "40001",
        ErrorCode::NotImplemented => "0A000",
        _ => "XX000",
    }
}

// ---------------------------------------------------------------------------
// Buffered stream: preserves partial messages across read timeouts so
// idle LISTEN polling never loses bytes (plain or TLS).
// ---------------------------------------------------------------------------

struct PgStream {
    inner: ConnStream,
    read_buf: Vec<u8>,
    write_buf: Vec<u8>,
}

enum ReadOutcome {
    Message(u8, Vec<u8>),
    Eof,
    Timeout,
}

impl PgStream {
    fn new(inner: ConnStream) -> Self {
        PgStream {
            inner,
            read_buf: Vec::new(),
            write_buf: Vec::new(),
        }
    }

    fn set_read_timeout(&self, timeout: Option<Duration>) {
        let _ = self.inner.set_read_timeout(timeout);
    }

    fn inner_peer_ip(&self) -> Option<String> {
        self.inner.peer_addr().ok().map(|a| a.ip().to_string())
    }

    fn send(&mut self, kind: u8, payload: &[u8]) {
        self.write_buf.push(kind);
        self.write_buf
            .extend_from_slice(&((payload.len() + 4) as u32).to_be_bytes());
        self.write_buf.extend_from_slice(payload);
    }

    fn flush(&mut self) -> Result<()> {
        if !self.write_buf.is_empty() {
            self.inner.write_all(&self.write_buf)?;
            self.write_buf.clear();
        }
        self.inner.flush()?;
        Ok(())
    }

    /// Try to read one frontend message. `Timeout` means the socket
    /// read timed out with the partial message (if any) preserved in
    /// the buffer; callers may deliver notifications and retry.
    fn read_message(&mut self) -> Result<ReadOutcome> {
        self.read_message_capped(MAX_MESSAGE_BYTES)
    }

    /// `read_message` with a tighter cap (pre-auth password): the
    /// length prefix is rejected before the body is buffered.
    fn read_message_capped(&mut self, cap: usize) -> Result<ReadOutcome> {
        loop {
            if self.read_buf.len() >= 5 {
                let len = u32::from_be_bytes(self.read_buf[1..5].try_into().unwrap()) as usize;
                if !(4..=cap).contains(&len) {
                    return Err(VaziError::new(
                        ErrorCode::ProtocolError,
                        format!("invalid PG message length {len}"),
                    ));
                }
                if self.read_buf.len() > len {
                    let kind = self.read_buf[0];
                    let payload: Vec<u8> = self.read_buf.drain(..len + 1).skip(5).collect();
                    return Ok(ReadOutcome::Message(kind, payload));
                }
            }
            let mut chunk = [0u8; 16384];
            match self.inner.read(&mut chunk) {
                Ok(0) => return Ok(ReadOutcome::Eof),
                Ok(n) => self.read_buf.extend_from_slice(&chunk[..n]),
                Err(e)
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::TimedOut =>
                {
                    return Ok(ReadOutcome::Timeout);
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e.into()),
            }
        }
    }
}

fn push_cstring(out: &mut Vec<u8>, text: &str) {
    out.extend_from_slice(text.as_bytes());
    out.push(0);
}

fn cstring(payload: &[u8]) -> String {
    let end = payload
        .iter()
        .position(|b| *b == 0)
        .unwrap_or(payload.len());
    String::from_utf8_lossy(&payload[..end]).into_owned()
}

/// Cursor over a frontend message payload with bounds checks.
struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Reader { buf, pos: 0 }
    }
    fn remaining(&self) -> usize {
        self.buf.len() - self.pos
    }
    fn bytes(&mut self, n: usize) -> std::result::Result<&'a [u8], PgError> {
        if self.remaining() < n {
            return Err(PgError::protocol("truncated frontend message"));
        }
        let out = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(out)
    }
    fn u8(&mut self) -> std::result::Result<u8, PgError> {
        Ok(self.bytes(1)?[0])
    }
    fn i16(&mut self) -> std::result::Result<i16, PgError> {
        Ok(i16::from_be_bytes(self.bytes(2)?.try_into().unwrap()))
    }
    fn i32(&mut self) -> std::result::Result<i32, PgError> {
        Ok(i32::from_be_bytes(self.bytes(4)?.try_into().unwrap()))
    }
    fn u32(&mut self) -> std::result::Result<u32, PgError> {
        Ok(u32::from_be_bytes(self.bytes(4)?.try_into().unwrap()))
    }
    fn cstring(&mut self) -> std::result::Result<String, PgError> {
        let start = self.pos;
        while self.pos < self.buf.len() && self.buf[self.pos] != 0 {
            self.pos += 1;
        }
        if self.pos >= self.buf.len() {
            return Err(PgError::protocol("unterminated string in frontend message"));
        }
        let text = String::from_utf8_lossy(&self.buf[start..self.pos]).into_owned();
        self.pos += 1; // NUL
        Ok(text)
    }
}

// ---------------------------------------------------------------------------
// Catalog view: plain owned snapshot of the VAZI catalog used for
// parameter-type inference, RowDescription derivation, COPY column
// resolution, and pg_catalog/information_schema emulation.
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct ColInfo {
    name: String,
    /// PostgreSQL type OID this column is reported as.
    oid: u32,
    /// information_schema data_type name.
    data_type: String,
    /// information_schema udt_name / pg_type typname.
    udt_name: String,
    typlen: i16,
    typmod: i32,
    nullable: bool,
    primary_key: bool,
    unique: bool,
    default_text: Option<String>,
    identity: bool,
    generated: bool,
    dropped: bool,
    /// 1-based position among all columns (pg_attribute.attnum).
    attnum: i16,
    field_id: u64,
    char_max_len: Option<i32>,
    numeric_precision: Option<i32>,
    numeric_scale: Option<i32>,
}

#[derive(Clone, Debug)]
struct FkInfo {
    name: String,
    attnums: Vec<i16>,
    ref_table_id: u64,
    ref_field_ids: Vec<u64>,
    ref_attnums: Vec<i16>,
}

#[derive(Clone, Debug)]
struct TableInfo {
    id: u64,
    name: String,
    columns: Vec<ColInfo>,
    foreign_keys: Vec<FkInfo>,
    checks: Vec<(String, String)>,
}

impl TableInfo {
    fn active_columns(&self) -> Vec<&ColInfo> {
        self.columns.iter().filter(|c| !c.dropped).collect()
    }
    fn column(&self, name: &str) -> Option<&ColInfo> {
        self.columns
            .iter()
            .find(|c| !c.dropped && c.name.eq_ignore_ascii_case(name))
    }
    /// Synthetic pg_class OID (stable for the table's lifetime).
    fn oid(&self) -> i64 {
        16_384 + self.id as i64
    }
}

#[derive(Clone, Debug)]
struct IndexInfo {
    id: u64,
    name: String,
    table_id: u64,
    columns: Vec<String>,
    attnums: Vec<i16>,
    unique: bool,
}

#[derive(Clone, Debug)]
struct ViewInfo {
    name: String,
    columns: Vec<String>,
}

#[derive(Clone, Debug, Default)]
struct CatalogView {
    tables: Vec<TableInfo>,
    indexes: Vec<IndexInfo>,
    views: Vec<ViewInfo>,
    sequences: Vec<String>,
}

impl CatalogView {
    fn table(&self, name: &str) -> Option<&TableInfo> {
        // Accept an optional schema qualifier: public.items / items.
        let bare = name.rsplit('.').next().unwrap_or(name);
        self.tables
            .iter()
            .find(|t| t.name.eq_ignore_ascii_case(bare))
    }
    fn table_by_id(&self, id: u64) -> Option<&TableInfo> {
        self.tables.iter().find(|t| t.id == id)
    }
    fn view(&self, name: &str) -> Option<&ViewInfo> {
        let bare = name.rsplit('.').next().unwrap_or(name);
        self.views
            .iter()
            .find(|v| v.name.eq_ignore_ascii_case(bare))
    }
}

/// Map a VAZI catalog type display string (e.g. `DECIMAL(10,2)`,
/// `VARCHAR(50)`, `INT[]`) to PostgreSQL type facts.
#[allow(clippy::type_complexity)]
fn type_info_from_display(
    display: &str,
) -> (
    u32,
    String,
    String,
    i16,
    i32,
    Option<i32>,
    Option<i32>,
    Option<i32>,
) {
    let upper = display.to_ascii_uppercase();
    if let Some(inner) = upper.strip_suffix("[]") {
        let (elem_oid, _, elem_udt, ..) = type_info_from_display(inner);
        let array_oid = array_oid_for(elem_oid).unwrap_or(0);
        return (
            array_oid,
            "ARRAY".to_string(),
            format!("_{elem_udt}"),
            -1,
            -1,
            None,
            None,
            None,
        );
    }
    let base = upper.split('(').next().unwrap_or("").trim();
    let args: Vec<i32> = upper
        .split_once('(')
        .and_then(|(_, rest)| rest.strip_suffix(')'))
        .map(|inside| {
            inside
                .split(',')
                .filter_map(|p| p.trim().parse::<i32>().ok())
                .collect()
        })
        .unwrap_or_default();
    // (oid, data_type, udt_name, typlen)
    let (oid, data_type, udt, typlen): (u32, &str, &str, i16) = match base {
        "BOOLEAN" => (16, "boolean", "bool", 1),
        "SMALLINT" => (21, "smallint", "int2", 2),
        "INT" => (23, "integer", "int4", 4),
        "BIGINT" | "UBIGINT" => (20, "bigint", "int8", 8),
        "REAL" => (700, "real", "float4", 4),
        "DOUBLE" => (701, "double precision", "float8", 8),
        "DECIMAL" | "PERCENTAGE" => (1700, "numeric", "numeric", -1),
        "MONEY" => (1700, "numeric", "numeric", -1),
        "TEXT" | "EMAIL" | "PHONE" | "ENUM" | "GEO" | "LENGTH" | "WEIGHT" | "TEMPERATURE"
        | "DURATION" => (25, "text", "text", -1),
        "VARCHAR" => (1043, "character varying", "varchar", -1),
        "BINARY" => (17, "bytea", "bytea", -1),
        "UUID" => (2950, "uuid", "uuid", 16),
        "JSON" => (114, "json", "json", -1),
        "DATE" => (1082, "date", "date", 4),
        "TIME" => (1083, "time without time zone", "time", 8),
        "TIMESTAMP" => (1114, "timestamp without time zone", "timestamp", 8),
        "TIMESTAMPTZ" => (1184, "timestamp with time zone", "timestamptz", 8),
        "INTERVAL" => (1186, "interval", "interval", 16),
        _ => (25, "text", "text", -1),
    };
    let (typmod, char_len, precision, scale) = match base {
        "VARCHAR" => {
            let n = args.first().copied();
            (n.map(|n| n + 4).unwrap_or(-1), n, None, None)
        }
        "DECIMAL" => {
            let p = args.first().copied();
            let s = args.get(1).copied().unwrap_or(0);
            (
                p.map(|p| ((p << 16) | s) + 4).unwrap_or(-1),
                None,
                p,
                Some(s),
            )
        }
        "SMALLINT" => (-1, None, Some(16), Some(0)),
        "INT" => (-1, None, Some(32), Some(0)),
        "BIGINT" | "UBIGINT" => (-1, None, Some(64), Some(0)),
        "REAL" => (-1, None, Some(24), None),
        "DOUBLE" => (-1, None, Some(53), None),
        _ => (-1, None, None, None),
    };
    (
        oid,
        data_type.to_string(),
        udt.to_string(),
        typlen,
        typmod,
        char_len,
        precision,
        scale,
    )
}

fn array_oid_for(elem_oid: u32) -> Option<u32> {
    Some(match elem_oid {
        16 => 1000,
        17 => 1001,
        18 => 1002,
        19 => 1003,
        20 => 1016,
        21 => 1005,
        23 => 1007,
        25 => 1009,
        26 => 1028,
        700 => 1021,
        701 => 1022,
        1042 => 1014,
        1043 => 1015,
        1082 => 1182,
        1083 => 1183,
        1114 => 1115,
        114 => 199,
        1184 => 1185,
        1186 => 1187,
        1700 => 1231,
        2950 => 2951,
        _ => return None,
    })
}

fn catalog_view(shared: &Shared) -> CatalogView {
    let catalog = shared.db().catalog_snapshot();
    let mut view = CatalogView::default();
    for table in &catalog.tables {
        let mut columns = Vec::new();
        for (i, col) in table.columns.iter().enumerate() {
            let (oid, data_type, udt_name, typlen, typmod, char_len, precision, scale) =
                type_info_from_display(&col.ty.display());
            columns.push(ColInfo {
                name: col.name.clone(),
                oid,
                data_type,
                udt_name,
                typlen,
                typmod,
                nullable: col.nullable,
                primary_key: col.primary_key,
                unique: col.unique,
                default_text: col
                    .default
                    .as_ref()
                    .map(format_value)
                    .or_else(|| col.default_expr.clone()),
                identity: col.identity,
                generated: col.generated_expr.is_some(),
                dropped: col.dropped,
                attnum: (i + 1) as i16,
                field_id: col.field_id.0,
                char_max_len: char_len,
                numeric_precision: precision,
                numeric_scale: scale,
            });
        }
        let resolve = |field_id: u64| -> (String, i16) {
            columns
                .iter()
                .find(|c| c.field_id == field_id)
                .map(|c| (c.name.clone(), c.attnum))
                .unwrap_or_default()
        };
        let mut foreign_keys = Vec::new();
        for fk in &table.foreign_keys {
            let mut attnums = Vec::new();
            for field in &fk.columns {
                attnums.push(resolve(field.0).1);
            }
            // Referenced column names need the referenced table; fill
            // in after all tables are converted (second pass below).
            foreign_keys.push(FkInfo {
                name: fk.name.clone(),
                attnums,
                ref_table_id: fk.ref_table_id,
                ref_field_ids: fk.ref_columns.iter().map(|f| f.0).collect(),
                ref_attnums: Vec::new(),
            });
        }
        view.tables.push(TableInfo {
            id: table.id,
            name: table.name.clone(),
            columns,
            foreign_keys,
            checks: table
                .checks
                .iter()
                .map(|c| (c.name.clone(), c.expr_sql.clone()))
                .collect(),
        });
    }
    // Second pass: resolve FK referenced column names/attnums.
    let tables_snapshot = view.tables.clone();
    for table in &mut view.tables {
        for fk in &mut table.foreign_keys {
            if let Some(ref_table) = tables_snapshot.iter().find(|t| t.id == fk.ref_table_id) {
                let mut attnums = Vec::new();
                for field_id in &fk.ref_field_ids {
                    if let Some(col) = ref_table.columns.iter().find(|c| c.field_id == *field_id) {
                        attnums.push(col.attnum);
                    }
                }
                fk.ref_attnums = attnums;
            }
        }
    }
    for index in &catalog.indexes {
        let (mut cols, mut attnums) = (Vec::new(), Vec::new());
        if let Some(table) = view.table_by_id(index.table_id) {
            for field in &index.field_ids {
                if let Some(col) = table.columns.iter().find(|c| c.field_id == field.0) {
                    cols.push(col.name.clone());
                    attnums.push(col.attnum);
                }
            }
        }
        view.indexes.push(IndexInfo {
            id: index.id,
            name: index.name.clone(),
            table_id: index.table_id,
            columns: cols,
            attnums,
            unique: index.unique,
        });
    }
    // Declared sharded tables live on the shard nodes, not in
    // the local catalog. Surface the ones whose column types
    // were learned from a broadcast CREATE TABLE so PG
    // parameter-type inference and Describe work for routed
    // statements (synthetic ids far above local table ids).
    if let Some(router) = &shared.shard_router {
        let learned = shared.shard_table_columns.lock().unwrap();
        for (index, table) in router.tables().into_iter().enumerate() {
            if view.table(&table.name).is_some() {
                continue;
            }
            let Some(columns) = learned.get(&table.name.to_ascii_lowercase()) else {
                continue;
            };
            let columns = columns
                .iter()
                .enumerate()
                .map(|(i, (name, display))| {
                    let (oid, data_type, udt_name, typlen, typmod, char_len, precision, scale) =
                        type_info_from_display(display);
                    ColInfo {
                        name: name.clone(),
                        oid,
                        data_type,
                        udt_name,
                        typlen,
                        typmod,
                        nullable: true,
                        primary_key: false,
                        unique: false,
                        default_text: None,
                        identity: false,
                        generated: false,
                        dropped: false,
                        attnum: (i + 1) as i16,
                        field_id: 0,
                        char_max_len: char_len,
                        numeric_precision: precision,
                        numeric_scale: scale,
                    }
                })
                .collect();
            view.tables.push(TableInfo {
                id: 900_000 + index as u64,
                name: table.name,
                columns,
                foreign_keys: Vec::new(),
                checks: Vec::new(),
            });
        }
    }
    for v in &catalog.views {
        view.views.push(ViewInfo {
            name: v.name.clone(),
            columns: v.columns.clone(),
        });
    }
    for seq in &catalog.sequences {
        view.sequences.push(seq.name.clone());
    }
    view
}

// ---------------------------------------------------------------------------
// Value encoding/decoding (text + common binary formats)
// ---------------------------------------------------------------------------

fn type_oid_of(value: Option<&Value>) -> u32 {
    match value {
        Some(Value::Bool(_)) => 16,
        Some(Value::Int16(_)) => 21,
        Some(Value::Int32(_)) => 23,
        Some(Value::Int64(_)) | Some(Value::UInt64(_)) => 20,
        Some(Value::Float32(_)) => 700,
        Some(Value::Float64(_)) => 701,
        Some(Value::Decimal(_)) | Some(Value::Money(_)) | Some(Value::Percentage(_)) => 1700,
        Some(Value::Uuid(_)) => 2950,
        Some(Value::Date(_)) => 1082,
        Some(Value::Time(_)) => 1083,
        Some(Value::Timestamp(_)) => 1114,
        Some(Value::Timestamptz(_)) => 1184,
        Some(Value::Json(_)) => 114,
        Some(Value::Binary(_)) => 17,
        Some(Value::Interval(_)) => 1186,
        Some(Value::Array(items)) => items
            .iter()
            .find(|v| **v != Value::Null)
            .map(|v| array_oid_for(type_oid_of(Some(v))).unwrap_or(0))
            .unwrap_or(1009),
        _ => 25,
    }
}

fn typlen_of(oid: u32) -> i16 {
    match oid {
        16 | 18 => 1,
        21 => 2,
        23 | 26 | 700 | 1082 => 4,
        20 | 701 | 1083 | 1114 | 1184 => 8,
        19 => 64,
        2950 | 1186 => 16,
        _ => -1,
    }
}

/// PostgreSQL text-format rendering of a value (bool as t/f,
/// fractional seconds preserved, Infinity spellings).
fn pg_text(value: &Value) -> String {
    match value {
        Value::Bool(b) => if *b { "t" } else { "f" }.to_string(),
        Value::Float64(x) => pg_float_text(*x),
        Value::Float32(x) => pg_float_text(*x as f64),
        Value::Time(t) => format_time_micros(t.0),
        Value::Timestamp(t) => format_timestamp_micros(t.0),
        Value::Timestamptz(t) => {
            let local = t.micros_utc + t.offset_minutes as i64 * 60_000_000;
            let sign = if t.offset_minutes < 0 { '-' } else { '+' };
            let abs = t.offset_minutes.unsigned_abs();
            format!(
                "{}{sign}{:02}:{:02}",
                format_timestamp_micros(local),
                abs / 60,
                abs % 60
            )
        }
        Value::Date(d) => {
            let (y, m, day) = d.to_ymd();
            format!("{y:04}-{m:02}-{day:02}")
        }
        Value::Money(m) => Decimal {
            scaled: m.minor,
            scale: 2,
        }
        .to_string(),
        Value::Percentage(p) => Decimal {
            scaled: p.0 as i128,
            scale: 2,
        }
        .to_string(),
        other => format_value(other),
    }
}

fn pg_float_text(x: f64) -> String {
    if x.is_nan() {
        "NaN".to_string()
    } else if x.is_infinite() {
        if x > 0.0 {
            "Infinity".to_string()
        } else {
            "-Infinity".to_string()
        }
    } else if x.fract() == 0.0 && x.abs() < 1e15 {
        format!("{x:.1}")
    } else {
        x.to_string()
    }
}

fn format_time_micros(micros: i64) -> String {
    let secs = micros.div_euclid(1_000_000);
    let frac = micros.rem_euclid(1_000_000);
    let base = format!(
        "{:02}:{:02}:{:02}",
        secs / 3600,
        (secs % 3600) / 60,
        secs % 60
    );
    if frac == 0 {
        base
    } else {
        let mut digits = format!("{frac:06}");
        while digits.ends_with('0') {
            digits.pop();
        }
        format!("{base}.{digits}")
    }
}

fn format_timestamp_micros(micros: i64) -> String {
    let days = micros.div_euclid(86_400_000_000);
    let rem = micros.rem_euclid(86_400_000_000);
    let (y, m, d) = Date(days as i32).to_ymd();
    format!("{y:04}-{m:02}-{d:02} {}", format_time_micros(rem))
}

fn parse_date_text(text: &str) -> std::result::Result<Date, PgError> {
    let parts: Vec<&str> = text.trim().split('-').collect();
    if parts.len() != 3 {
        return Err(PgError::new(
            "22007",
            format!("invalid input syntax for type date: \"{text}\""),
        ));
    }
    let parse = |s: &str| {
        s.parse::<i32>()
            .map_err(|_| PgError::new("22007", format!("invalid date: \"{text}\"")))
    };
    Date::from_ymd(
        parse(parts[0])?,
        parse(parts[1])? as u32,
        parse(parts[2])? as u32,
    )
    .map_err(|e| PgError::new("22007", e.message))
}

fn parse_time_text(text: &str) -> std::result::Result<Time, PgError> {
    let trimmed = text.trim();
    let (hms, micros) = match trimmed.split_once('.') {
        Some((a, frac)) => {
            let mut digits = frac.to_string();
            while digits.len() < 6 {
                digits.push('0');
            }
            let micros = digits[..6]
                .parse::<u32>()
                .map_err(|_| PgError::new("22007", format!("invalid time: \"{text}\"")))?;
            (a, micros)
        }
        None => (trimmed, 0),
    };
    let parts: Vec<&str> = hms.split(':').collect();
    if parts.len() != 3 {
        return Err(PgError::new(
            "22007",
            format!("invalid input syntax for type time: \"{text}\""),
        ));
    }
    let parse = |s: &str| {
        s.parse::<u32>()
            .map_err(|_| PgError::new("22007", format!("invalid time: \"{text}\"")))
    };
    Time::from_hms_micros(parse(parts[0])?, parse(parts[1])?, parse(parts[2])?, micros)
        .map_err(|e| PgError::new("22007", e.message))
}

fn parse_timestamp_text(text: &str) -> std::result::Result<Timestamp, PgError> {
    let trimmed = text.trim().trim_end_matches('Z');
    let (date_part, time_part) = match trimmed.split_once([' ', 'T']) {
        Some((d, t)) => (d, Some(t)),
        None => (trimmed, None),
    };
    let date = parse_date_text(date_part)?;
    let time = match time_part {
        Some(t) => parse_time_text(t)?,
        None => Time(0),
    };
    Ok(Timestamp(date.0 as i64 * 86_400_000_000 + time.0))
}

fn parse_timestamptz_text(text: &str) -> std::result::Result<Timestamptz, PgError> {
    let trimmed = text.trim();
    let (body, offset_minutes) = if let Some(stripped) = trimmed.strip_suffix(['Z', 'z']) {
        (stripped.trim_end().to_string(), 0i16)
    } else {
        // Trailing +HH[:MM] / -HH[:MM] after the time part.
        let bytes = trimmed.as_bytes();
        let mut found = None;
        for i in (0..bytes.len()).rev() {
            if (bytes[i] == b'+' || bytes[i] == b'-') && i > 10 {
                found = Some(i);
                break;
            }
        }
        match found {
            Some(i) => {
                let sign: i16 = if bytes[i] == b'-' { -1 } else { 1 };
                let off = &trimmed[i + 1..];
                let (hh, mm) = match off.split_once(':') {
                    Some((h, m)) => (h, m),
                    None => (off, "0"),
                };
                let hh: i16 = hh.parse().map_err(|_| {
                    PgError::new("22007", format!("invalid timestamptz: \"{text}\""))
                })?;
                let mm: i16 = mm.parse().map_err(|_| {
                    PgError::new("22007", format!("invalid timestamptz: \"{text}\""))
                })?;
                (trimmed[..i].trim_end().to_string(), sign * (hh * 60 + mm))
            }
            None => (trimmed.to_string(), 0),
        }
    };
    let local = parse_timestamp_text(&body)?;
    Ok(Timestamptz {
        micros_utc: local.0 - offset_minutes as i64 * 60_000_000,
        offset_minutes,
    })
}

fn decode_bytea_text(text: &str) -> std::result::Result<Vec<u8>, PgError> {
    let trimmed = text.trim();
    if let Some(hex) = trimmed.strip_prefix("\\x") {
        if hex.len() % 2 != 0 {
            return Err(PgError::new("22P02", "invalid hex data for bytea"));
        }
        let mut out = Vec::with_capacity(hex.len() / 2);
        let bytes = hex.as_bytes();
        for pair in bytes.chunks(2) {
            let hi = (pair[0] as char).to_digit(16);
            let lo = (pair[1] as char).to_digit(16);
            match (hi, lo) {
                (Some(hi), Some(lo)) => out.push((hi * 16 + lo) as u8),
                _ => return Err(PgError::new("22P02", "invalid hex data for bytea")),
            }
        }
        return Ok(out);
    }
    // Escape format: \\ and \ooo octal.
    let bytes = trimmed.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 1 < bytes.len() {
            if bytes[i + 1] == b'\\' {
                out.push(b'\\');
                i += 2;
                continue;
            }
            if i + 3 < bytes.len()
                && bytes[i + 1..i + 4]
                    .iter()
                    .all(|b| (b'0'..=b'7').contains(b))
            {
                let value = ((bytes[i + 1] - b'0') as u16) * 64
                    + ((bytes[i + 2] - b'0') as u16) * 8
                    + (bytes[i + 3] - b'0') as u16;
                out.push(value as u8);
                i += 4;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    Ok(out)
}

/// Decode a text-format parameter (or COPY field) using its type OID.
/// Unknown/unspecified OIDs stay text; the engine coerces on write.
fn decode_text_param(oid: u32, text: &str) -> std::result::Result<Value, PgError> {
    let invalid = |what: &str| {
        PgError::new(
            "22P02",
            format!("invalid input syntax for type {what}: \"{text}\""),
        )
    };
    Ok(match oid {
        16 => match text.trim().to_ascii_lowercase().as_str() {
            "t" | "true" | "y" | "yes" | "on" | "1" => Value::Bool(true),
            "f" | "false" | "n" | "no" | "off" | "0" => Value::Bool(false),
            _ => return Err(invalid("boolean")),
        },
        21 => Value::Int16(text.trim().parse().map_err(|_| invalid("smallint"))?),
        23 => Value::Int32(text.trim().parse().map_err(|_| invalid("integer"))?),
        20 | 26 => Value::Int64(text.trim().parse().map_err(|_| invalid("bigint"))?),
        700 => Value::Float32(parse_float_text(text).map_err(|_| invalid("real"))? as f32),
        701 => Value::Float64(parse_float_text(text).map_err(|_| invalid("double precision"))?),
        1700 => Value::Decimal(Decimal::parse(text.trim()).map_err(|_| invalid("numeric"))?),
        17 => Value::Binary(decode_bytea_text(text)?),
        2950 => Value::Uuid(Uuid::parse(text.trim()).map_err(|_| invalid("uuid"))?),
        1082 => Value::Date(parse_date_text(text)?),
        1083 => Value::Time(parse_time_text(text)?),
        1114 => Value::Timestamp(parse_timestamp_text(text)?),
        1184 => Value::Timestamptz(parse_timestamptz_text(text)?),
        1186 => Value::Interval(
            Interval::parse(text.trim()).map_err(|e| PgError::new("22007", e.message))?,
        ),
        114 => Value::Json(text.to_string()),
        3802 => Value::Json(text.to_string()),
        1042 => Value::Text(text.trim_end_matches(' ').to_string()),
        _ => Value::Text(text.to_string()),
    })
}

fn parse_float_text(text: &str) -> std::result::Result<f64, ()> {
    match text.trim() {
        "Infinity" | "inf" | "+Infinity" => Ok(f64::INFINITY),
        "-Infinity" | "-inf" => Ok(f64::NEG_INFINITY),
        "NaN" => Ok(f64::NAN),
        other => other.parse::<f64>().map_err(|_| ()),
    }
}

/// PostgreSQL binary numeric: base-10000 digits.
fn encode_numeric_binary(decimal: Decimal) -> Vec<u8> {
    let scale = decimal.scale as i16;
    if decimal.scaled == 0 {
        let mut out = Vec::new();
        out.extend_from_slice(&0i16.to_be_bytes()); // ndigits
        out.extend_from_slice(&0i16.to_be_bytes()); // weight
        out.extend_from_slice(&0i16.to_be_bytes()); // sign
        out.extend_from_slice(&scale.to_be_bytes()); // dscale
        return out;
    }
    let sign: i16 = if decimal.scaled < 0 { 0x4000 } else { 0 };
    // Work with the digit string; group into base-10000 digits aligned
    // so the decimal point falls on a group boundary.
    let digits = decimal.scaled.unsigned_abs().to_string();
    let int_len = digits.len() as i32 - decimal.scale as i32;
    // Pad left so integer part length is a multiple of 4, right so
    // fractional part length is a multiple of 4.
    let int_digits = if int_len > 0 {
        digits[..int_len as usize].to_string()
    } else {
        String::new()
    };
    let frac_digits = if int_len >= 0 {
        digits[int_len as usize..].to_string()
    } else {
        format!("{}{}", "0".repeat((-int_len) as usize), digits)
    };
    let int_padded = format!(
        "{}{}",
        "0".repeat((4 - int_digits.len() % 4) % 4),
        int_digits
    );
    let frac_padded = format!(
        "{}{}",
        frac_digits,
        "0".repeat((4 - frac_digits.len() % 4) % 4)
    );
    let mut groups: Vec<i16> = Vec::new();
    for chunk in int_padded.as_bytes().chunks(4) {
        groups.push(std::str::from_utf8(chunk).unwrap().parse().unwrap_or(0));
    }
    let int_groups = groups.len() as i16;
    for chunk in frac_padded.as_bytes().chunks(4) {
        groups.push(std::str::from_utf8(chunk).unwrap().parse().unwrap_or(0));
    }
    // Strip leading/trailing zero groups; weight = position of the
    // first group relative to the decimal point (weight 0 = units
    // group, i.e. value = sum(digit * 10000^(weight - i))).
    let mut weight = int_groups - 1;
    while groups.first() == Some(&0) {
        groups.remove(0);
        weight -= 1;
    }
    while groups.last() == Some(&0) {
        groups.pop();
    }
    let mut out = Vec::new();
    out.extend_from_slice(&(groups.len() as i16).to_be_bytes());
    out.extend_from_slice(&weight.to_be_bytes());
    out.extend_from_slice(&sign.to_be_bytes());
    out.extend_from_slice(&scale.to_be_bytes());
    for group in groups {
        out.extend_from_slice(&group.to_be_bytes());
    }
    out
}

fn decode_numeric_binary(bytes: &[u8]) -> std::result::Result<Decimal, PgError> {
    if bytes.len() < 8 || !bytes.len().is_multiple_of(2) {
        return Err(PgError::protocol("invalid binary numeric parameter"));
    }
    let read_i16 = |i: usize| i16::from_be_bytes(bytes[i..i + 2].try_into().unwrap());
    let ndigits = read_i16(0) as usize;
    let weight = read_i16(2) as i32;
    let sign = read_i16(4) as u16;
    let dscale = read_i16(6);
    if sign == 0xC000 {
        return Err(PgError::new(
            "0A000",
            "numeric NaN is not supported by VAZI",
        ));
    }
    if bytes.len() != 8 + ndigits * 2 {
        return Err(PgError::protocol("invalid binary numeric parameter length"));
    }
    // Rebuild the decimal string: each group is 4 decimal digits;
    // group i sits at 10000^(weight-i).
    let mut int_part = String::new();
    let mut frac_part = String::new();
    for i in 0..ndigits {
        let group = read_i16(8 + i * 2);
        if !(0..10000).contains(&group) {
            return Err(PgError::protocol("invalid binary numeric digit"));
        }
        let power = weight - i as i32;
        if power >= 0 {
            if int_part.is_empty() && group == 0 {
                continue;
            }
            if int_part.is_empty() {
                int_part.push_str(&group.to_string());
            } else {
                int_part.push_str(&format!("{group:04}"));
            }
            if power == 0 {
                // remaining groups are fractional
            }
        } else {
            // Fill any gap between the point and this group.
            let expected_frac_len = ((-power - 1) * 4) as usize;
            while frac_part.len() < expected_frac_len {
                frac_part.push('0');
            }
            frac_part.push_str(&format!("{group:04}"));
        }
    }
    if int_part.is_empty() {
        int_part.push('0');
    }
    // Trailing integer groups below the last supplied group.
    if ndigits > 0 && weight - (ndigits as i32 - 1) > 0 {
        let missing = (weight - (ndigits as i32 - 1)) as usize;
        for _ in 0..missing {
            int_part.push_str("0000");
        }
    }
    let dscale = dscale.max(0) as usize;
    while frac_part.len() < dscale {
        frac_part.push('0');
    }
    frac_part.truncate(dscale.max(frac_part.trim_end_matches('0').len().min(dscale)));
    // Keep exactly dscale fractional digits (Decimal preserves scale).
    while frac_part.len() < dscale {
        frac_part.push('0');
    }
    let text = if dscale == 0 {
        int_part
    } else {
        format!("{int_part}.{}", &frac_part[..dscale.min(frac_part.len())])
    };
    let mut decimal = Decimal::parse(&text)
        .map_err(|_| PgError::new("22003", "numeric parameter out of VAZI range"))?;
    if sign == 0x4000 {
        decimal.scaled = -decimal.scaled;
    }
    Ok(decimal)
}

/// Decode a binary-format parameter using its type OID.
fn decode_binary_param(oid: u32, bytes: &[u8]) -> std::result::Result<Value, PgError> {
    let bad_len = |what: &str| {
        PgError::protocol(format!(
            "invalid binary parameter length {} for type {what}",
            bytes.len()
        ))
    };
    Ok(match oid {
        16 => {
            if bytes.len() != 1 {
                return Err(bad_len("boolean"));
            }
            Value::Bool(bytes[0] != 0)
        }
        21 => {
            if bytes.len() != 2 {
                return Err(bad_len("smallint"));
            }
            Value::Int16(i16::from_be_bytes(bytes.try_into().unwrap()))
        }
        23 | 26 => {
            if bytes.len() != 4 {
                return Err(bad_len("integer"));
            }
            let v = i32::from_be_bytes(bytes.try_into().unwrap());
            if oid == 26 {
                Value::Int64(v as u32 as i64)
            } else {
                Value::Int32(v)
            }
        }
        20 => {
            if bytes.len() != 8 {
                return Err(bad_len("bigint"));
            }
            Value::Int64(i64::from_be_bytes(bytes.try_into().unwrap()))
        }
        700 => {
            if bytes.len() != 4 {
                return Err(bad_len("real"));
            }
            Value::Float32(f32::from_be_bytes(bytes.try_into().unwrap()))
        }
        701 => {
            if bytes.len() != 8 {
                return Err(bad_len("double precision"));
            }
            Value::Float64(f64::from_be_bytes(bytes.try_into().unwrap()))
        }
        1700 => Value::Decimal(decode_numeric_binary(bytes)?),
        790 => {
            // money: int64 cents. VAZI money needs a currency; carry
            // the amount as numeric (documented).
            if bytes.len() != 8 {
                return Err(bad_len("money"));
            }
            Value::Decimal(Decimal {
                scaled: i64::from_be_bytes(bytes.try_into().unwrap()) as i128,
                scale: 2,
            })
        }
        17 => Value::Binary(bytes.to_vec()),
        2950 => {
            if bytes.len() != 16 {
                return Err(bad_len("uuid"));
            }
            let mut raw = [0u8; 16];
            raw.copy_from_slice(bytes);
            Value::Uuid(Uuid(raw))
        }
        1082 => {
            if bytes.len() != 4 {
                return Err(bad_len("date"));
            }
            let days = i32::from_be_bytes(bytes.try_into().unwrap());
            if days == i32::MAX || days == i32::MIN {
                return Err(PgError::unsupported("date infinity is not supported by VAZI"));
            }
            Value::Date(Date(days + PG_EPOCH_DAYS))
        }
        1083 => {
            if bytes.len() != 8 {
                return Err(bad_len("time"));
            }
            Value::Time(Time(i64::from_be_bytes(bytes.try_into().unwrap())))
        }
        1114 => {
            if bytes.len() != 8 {
                return Err(bad_len("timestamp"));
            }
            let micros = i64::from_be_bytes(bytes.try_into().unwrap());
            if micros == i64::MAX || micros == i64::MIN {
                return Err(PgError::unsupported(
                    "timestamp infinity is not supported by VAZI",
                ));
            }
            Value::Timestamp(Timestamp(micros + PG_EPOCH_MICROS))
        }
        1184 => {
            if bytes.len() != 8 {
                return Err(bad_len("timestamptz"));
            }
            let micros = i64::from_be_bytes(bytes.try_into().unwrap());
            if micros == i64::MAX || micros == i64::MIN {
                return Err(PgError::unsupported(
                    "timestamptz infinity is not supported by VAZI",
                ));
            }
            Value::Timestamptz(Timestamptz {
                micros_utc: micros + PG_EPOCH_MICROS,
                offset_minutes: 0,
            })
        }
        1186 => {
            if bytes.len() != 16 {
                return Err(bad_len("interval"));
            }
            let micros = i64::from_be_bytes(bytes[0..8].try_into().unwrap());
            let days = i32::from_be_bytes(bytes[8..12].try_into().unwrap());
            let months = i32::from_be_bytes(bytes[12..16].try_into().unwrap());
            Value::Interval(Interval {
                months,
                micros: micros + days as i64 * 86_400_000_000,
            })
        }
        3802 => {
            // jsonb binary: 1 version byte + JSON text.
            if bytes.first() != Some(&1) {
                return Err(PgError::protocol("invalid binary jsonb parameter"));
            }
            Value::Json(String::from_utf8_lossy(&bytes[1..]).into_owned())
        }
        25 | 1042 | 1043 | 19 | 18 | 114 | 705 | 0 => {
            Value::Text(String::from_utf8_lossy(bytes).into_owned())
        }
        other => {
            return Err(PgError::unsupported(format!(
                "binary parameter format for type OID {other} is not supported by the VAZI PG frontend; use text format"
            )))
        }
    })
}

/// Encode a value in binary format for the column OID, if supported.
/// `None` means the caller must report text format for the column.
fn encode_binary_value(value: &Value, oid: u32) -> Option<Vec<u8>> {
    Some(match (value, oid) {
        (Value::Bool(b), 16) => vec![u8::from(*b)],
        (Value::Int16(v), 21) => v.to_be_bytes().to_vec(),
        (Value::Int32(v), 23) => v.to_be_bytes().to_vec(),
        (Value::Int64(v), 20) => v.to_be_bytes().to_vec(),
        (Value::UInt64(v), 20) => (*v as i64).to_be_bytes().to_vec(),
        (Value::Int64(v), 23) => i32::try_from(*v).ok()?.to_be_bytes().to_vec(),
        (Value::Int64(v), 21) => i16::try_from(*v).ok()?.to_be_bytes().to_vec(),
        (Value::Int32(v), 20) => (*v as i64).to_be_bytes().to_vec(),
        (Value::Int16(v), 23) => (*v as i32).to_be_bytes().to_vec(),
        (Value::Int16(v), 20) => (*v as i64).to_be_bytes().to_vec(),
        (Value::Int64(v), 26) => (*v as u32).to_be_bytes().to_vec(),
        (Value::Int32(v), 26) => (*v as u32).to_be_bytes().to_vec(),
        (Value::Float32(v), 700) => v.to_be_bytes().to_vec(),
        (Value::Float64(v), 701) => v.to_be_bytes().to_vec(),
        (Value::Float32(v), 701) => (*v as f64).to_be_bytes().to_vec(),
        (Value::Float64(v), 700) => (*v as f32).to_be_bytes().to_vec(),
        (Value::Decimal(d), 1700) => encode_numeric_binary(*d),
        (Value::Money(m), 1700) => encode_numeric_binary(Decimal {
            scaled: m.minor,
            scale: 2,
        }),
        (Value::Percentage(p), 1700) => encode_numeric_binary(Decimal {
            scaled: p.0 as i128,
            scale: 2,
        }),
        (Value::Binary(b), 17) => b.clone(),
        (Value::Uuid(u), 2950) => u.0.to_vec(),
        (Value::Date(d), 1082) => (d.0 - PG_EPOCH_DAYS).to_be_bytes().to_vec(),
        (Value::Time(t), 1083) => t.0.to_be_bytes().to_vec(),
        (Value::Timestamp(t), 1114) => (t.0 - PG_EPOCH_MICROS).to_be_bytes().to_vec(),
        (Value::Timestamptz(t), 1184) => (t.micros_utc - PG_EPOCH_MICROS).to_be_bytes().to_vec(),
        (Value::Interval(iv), 1186) => {
            let mut out = Vec::with_capacity(16);
            out.extend_from_slice(&iv.micros.to_be_bytes());
            out.extend_from_slice(&0i32.to_be_bytes()); // days folded into micros
            out.extend_from_slice(&iv.months.to_be_bytes());
            out
        }
        (Value::Json(s), 3802) => {
            let mut out = vec![1u8];
            out.extend_from_slice(s.as_bytes());
            out
        }
        (_, 25) | (_, 1043) | (_, 1042) | (_, 19) | (_, 114) => pg_text(value).into_bytes(),
        (Value::Text(s), 18) => vec![s.as_bytes().first().copied().unwrap_or(0)],
        _ => return None,
    })
}

/// Can values of this OID be binary-encoded (when the value variant
/// matches)? Used to decide the RowDescription format code before
/// rows are known.
fn oid_binary_capable(oid: u32) -> bool {
    matches!(
        oid,
        16 | 17
            | 18
            | 19
            | 20
            | 21
            | 23
            | 25
            | 26
            | 114
            | 700
            | 701
            | 1042
            | 1043
            | 1082
            | 1083
            | 1114
            | 1184
            | 1186
            | 1700
            | 2950
            | 3802
    )
}

// ---------------------------------------------------------------------------
// Row description / data rows
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct ColDesc {
    name: String,
    oid: u32,
    typlen: i16,
    typmod: i32,
    /// 0 = text, 1 = binary (as reported to the client).
    format: i16,
}

impl ColDesc {
    fn text(name: impl Into<String>, oid: u32) -> Self {
        ColDesc {
            name: name.into(),
            oid,
            typlen: typlen_of(oid),
            typmod: -1,
            format: 0,
        }
    }
}

fn send_row_description(stream: &mut PgStream, columns: &[ColDesc]) {
    let mut payload = Vec::new();
    payload.extend_from_slice(&(columns.len() as i16).to_be_bytes());
    for column in columns {
        push_cstring(&mut payload, &column.name);
        payload.extend_from_slice(&0u32.to_be_bytes()); // table OID unknown
        payload.extend_from_slice(&0i16.to_be_bytes()); // attribute number
        payload.extend_from_slice(&column.oid.to_be_bytes());
        payload.extend_from_slice(&column.typlen.to_be_bytes());
        payload.extend_from_slice(&column.typmod.to_be_bytes());
        payload.extend_from_slice(&column.format.to_be_bytes());
    }
    stream.send(b'T', &payload);
}

fn send_data_row(stream: &mut PgStream, row: &[Value], columns: &[ColDesc]) {
    let mut payload = Vec::new();
    payload.extend_from_slice(&(row.len() as i16).to_be_bytes());
    for (i, value) in row.iter().enumerate() {
        if *value == Value::Null {
            payload.extend_from_slice(&(-1i32).to_be_bytes());
            continue;
        }
        let column = columns.get(i);
        let binary = match column {
            Some(col) if col.format == 1 => encode_binary_value(value, col.oid),
            _ => None,
        };
        match binary {
            Some(bytes) => {
                payload.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                payload.extend_from_slice(&bytes);
            }
            None => {
                let text = pg_text(value);
                payload.extend_from_slice(&(text.len() as i32).to_be_bytes());
                payload.extend_from_slice(text.as_bytes());
            }
        }
    }
    stream.send(b'D', &payload);
}

/// Build column descriptions for a materialised result, applying the
/// client's requested result format codes. Binary is reported only
/// where every non-null value in the column can be binary-encoded
/// for the column OID; otherwise text is reported honestly.
fn describe_result(result: &QueryResult, result_formats: &[i16]) -> Vec<ColDesc> {
    result
        .columns
        .iter()
        .enumerate()
        .map(|(i, name)| {
            let sample = result
                .rows
                .iter()
                .filter_map(|row| row.get(i))
                .find(|v| **v != Value::Null);
            let oid = type_oid_of(sample);
            let requested = requested_format(result_formats, i);
            let format = if requested == 1
                && oid_binary_capable(oid)
                && result.rows.iter().all(|row| match row.get(i) {
                    Some(Value::Null) | None => true,
                    Some(v) => encode_binary_value(v, oid).is_some(),
                }) {
                1
            } else {
                0
            };
            ColDesc {
                name: name.clone(),
                oid,
                typlen: typlen_of(oid),
                typmod: -1,
                format,
            }
        })
        .collect()
}

fn requested_format(result_formats: &[i16], column: usize) -> i16 {
    match result_formats.len() {
        0 => 0,
        1 => result_formats[0],
        _ => result_formats.get(column).copied().unwrap_or(0),
    }
}

/// Apply requested formats to derived descriptions (no rows yet).
fn apply_formats(columns: &mut [ColDesc], result_formats: &[i16]) {
    for (i, column) in columns.iter_mut().enumerate() {
        column.format =
            if requested_format(result_formats, i) == 1 && oid_binary_capable(column.oid) {
                1
            } else {
                0
            };
    }
}

// ---------------------------------------------------------------------------
// Lightweight SQL tokenizer for the intercepted statement forms
// (COPY STDIN/STDOUT, LISTEN/NOTIFY, catalog SELECTs, scalar
// functions). The main VAZI parser handles everything else.
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
enum Tok {
    /// Unquoted identifier/keyword, folded to lowercase.
    Ident(String),
    /// Quoted identifier, case preserved.
    QuotedIdent(String),
    Str(String),
    Number(String),
    Param(usize), // $n, 1-based
    Symbol(String),
}

fn tokenize(sql: &str) -> std::result::Result<Vec<Tok>, PgError> {
    let chars: Vec<char> = sql.chars().collect();
    let mut tokens = Vec::new();
    let mut i = 0;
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
                        return Err(PgError::syntax("unterminated string literal"));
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
                tokens.push(Tok::Str(s));
            }
            '"' => {
                i += 1;
                let mut s = String::new();
                loop {
                    if i >= chars.len() {
                        return Err(PgError::syntax("unterminated quoted identifier"));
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
                tokens.push(Tok::QuotedIdent(s));
            }
            '$' => {
                let mut j = i + 1;
                let mut n = 0usize;
                while j < chars.len() && chars[j].is_ascii_digit() {
                    n = n * 10 + (chars[j] as usize - '0' as usize);
                    j += 1;
                }
                if j > i + 1 {
                    tokens.push(Tok::Param(n));
                    i = j;
                } else {
                    tokens.push(Tok::Symbol("$".to_string()));
                    i += 1;
                }
            }
            c if c.is_ascii_alphabetic() || c == '_' || (c as u32) > 127 => {
                let start = i;
                while i < chars.len()
                    && (chars[i].is_ascii_alphanumeric()
                        || chars[i] == '_'
                        || chars[i] == '$'
                        || (chars[i] as u32) > 127)
                {
                    i += 1;
                }
                let word: String = chars[start..i].iter().collect();
                tokens.push(Tok::Ident(word.to_ascii_lowercase()));
            }
            c if c.is_ascii_digit() => {
                let start = i;
                while i < chars.len() && (chars[i].is_ascii_digit() || chars[i] == '.') {
                    i += 1;
                }
                tokens.push(Tok::Number(chars[start..i].iter().collect()));
            }
            _ => {
                // Two-character operators first.
                let two: String = chars[i..(i + 2).min(chars.len())].iter().collect();
                if ["<>", "!=", "<=", ">=", "::"].contains(&two.as_str()) {
                    tokens.push(Tok::Symbol(two));
                    i += 2;
                } else {
                    tokens.push(Tok::Symbol(c.to_string()));
                    i += 1;
                }
            }
        }
    }
    Ok(tokens)
}

struct TokCursor {
    tokens: Vec<Tok>,
    pos: usize,
}

impl TokCursor {
    fn new(tokens: Vec<Tok>) -> Self {
        TokCursor { tokens, pos: 0 }
    }
    fn peek(&self) -> Option<&Tok> {
        self.tokens.get(self.pos)
    }
    fn next(&mut self) -> Option<Tok> {
        let tok = self.tokens.get(self.pos).cloned();
        if tok.is_some() {
            self.pos += 1;
        }
        tok
    }
    fn at_end(&self) -> bool {
        // A single trailing semicolon is allowed.
        match self.tokens.get(self.pos) {
            None => true,
            Some(Tok::Symbol(s)) if s == ";" => self.pos + 1 >= self.tokens.len(),
            _ => false,
        }
    }
    fn eat_kw(&mut self, kw: &str) -> bool {
        if matches!(self.peek(), Some(Tok::Ident(w)) if w == kw) {
            self.pos += 1;
            true
        } else {
            false
        }
    }
    fn peek_kw(&self, kw: &str) -> bool {
        matches!(self.peek(), Some(Tok::Ident(w)) if w == kw)
    }
    fn expect_kw(&mut self, kw: &str) -> std::result::Result<(), PgError> {
        if self.eat_kw(kw) {
            Ok(())
        } else {
            Err(PgError::syntax(format!("expected {kw}")))
        }
    }
    fn eat_symbol(&mut self, symbol: &str) -> bool {
        if matches!(self.peek(), Some(Tok::Symbol(s)) if s == symbol) {
            self.pos += 1;
            true
        } else {
            false
        }
    }
    fn expect_symbol(&mut self, symbol: &str) -> std::result::Result<(), PgError> {
        if self.eat_symbol(symbol) {
            Ok(())
        } else {
            Err(PgError::syntax(format!("expected '{symbol}'")))
        }
    }
    /// Identifier (quoted preserves case, unquoted already folded).
    fn ident(&mut self) -> std::result::Result<String, PgError> {
        match self.next() {
            Some(Tok::Ident(w)) => Ok(w),
            Some(Tok::QuotedIdent(w)) => Ok(w),
            other => Err(PgError::syntax(format!(
                "expected identifier, got {other:?}"
            ))),
        }
    }
    /// Possibly schema-qualified name: `a.b` or `a`.
    fn qualified_name(&mut self) -> std::result::Result<(Option<String>, String), PgError> {
        let first = self.ident()?;
        if self.eat_symbol(".") {
            let second = self.ident()?;
            Ok((Some(first), second))
        } else {
            Ok((None, first))
        }
    }
}

/// Truncate an identifier/channel to PostgreSQL's 63-byte limit.
fn truncate_ident(name: &str) -> String {
    if name.len() <= 63 {
        return name.to_string();
    }
    let mut end = 63;
    while !name.is_char_boundary(end) {
        end -= 1;
    }
    name[..end].to_string()
}

// ---------------------------------------------------------------------------
// Prepared statements
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct CopySpec {
    table: String,
    columns: Option<Vec<String>>,
    /// COPY (SELECT ...) TO STDOUT source query.
    query: Option<String>,
    to_stdout: bool,
    csv: bool,
    header: bool,
    delimiter: char,
    null_string: Option<String>,
    quote: char,
}

#[derive(Clone, Debug)]
enum ScalarItem {
    Func {
        name: String,
        args: Vec<ScalarArg>,
        alias: Option<String>,
    },
    Literal(Value, Option<String>),
    Param(usize, Option<String>),
}

#[derive(Clone, Debug)]
enum ScalarArg {
    Str(String),
    Number(String),
    Param(usize),
    Bool(bool),
}

#[derive(Clone, Debug)]
enum Kind {
    Empty,
    /// Ordinary VAZI SQL (parsed statement kept for classification,
    /// parameter inference, and RowDescription derivation).
    Sql(Box<Statement>),
    Copy(Box<CopySpec>),
    Listen(String),
    Unlisten(Option<String>),
    Notify {
        channel: String,
        payload: String,
    },
    Catalog(Box<CatalogQuery>),
    Scalar(Vec<ScalarItem>),
    Deallocate(Option<String>),
    DiscardAll,
    Reset(Option<String>),
}

#[derive(Clone)]
struct Prepared {
    sql: String,
    kind: Kind,
    /// Parameter type OIDs declared in Parse (0 = unspecified).
    declared_oids: Vec<u32>,
    param_count: usize,
}

impl Prepared {
    fn is_select_like(&self) -> bool {
        match &self.kind {
            Kind::Catalog(_) | Kind::Scalar(_) => true,
            Kind::Sql(stmt) => matches!(
                **stmt,
                Statement::Select(_)
                    | Statement::ShowTables
                    | Statement::ShowTriggers
                    | Statement::ShowGrants(_)
                    | Statement::ShowConfig(_)
                    | Statement::ShowIndexes(_)
                    | Statement::ShowForeignKeys(_)
                    | Statement::Describe(_)
                    | Statement::Explain { analyze: false, .. }
            ),
            _ => false,
        }
    }

    fn returns_rows(&self) -> bool {
        if self.is_select_like() {
            return true;
        }
        match &self.kind {
            Kind::Sql(stmt) => match &**stmt {
                Statement::Insert { returning, .. }
                | Statement::Update { returning, .. }
                | Statement::Delete { returning, .. } => returning.is_some(),
                _ => false,
            },
            _ => false,
        }
    }
}

/// Functions whose execution has side effects or blocks: a Describe
/// probe must never run a statement containing them.
fn contains_volatile(sql: &str) -> bool {
    let lower = sql.to_ascii_lowercase();
    [
        "nextval",
        "setval",
        "pg_advisory_lock",
        "pg_advisory_xact_lock",
        "pg_try_advisory_lock",
        "pg_notify",
        "set_config",
    ]
    .iter()
    .any(|name| lower.contains(name))
}

fn first_keyword(sql: &str) -> String {
    sql.trim_start()
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase()
}

/// Parse + classify a statement for the PG frontend. Role is checked
/// here (and again at execution for ordinary SQL).
fn prepare_statement(
    shared: &Shared,
    role: Role,
    sql: &str,
    declared_oids: Vec<u32>,
) -> std::result::Result<Prepared, PgError> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    if trimmed.is_empty() {
        return Ok(Prepared {
            sql: String::new(),
            kind: Kind::Empty,
            declared_oids,
            param_count: 0,
        });
    }
    let keyword = first_keyword(trimmed);
    let param_count = count_parameters(trimmed).max(declared_oids.len());
    if param_count > vazi_protocol::MAX_PARAMETERS {
        return Err(PgError::new(
            "54000",
            format!(
                "statement has more than {} parameters",
                vazi_protocol::MAX_PARAMETERS
            ),
        ));
    }
    let make = |kind: Kind| Prepared {
        sql: trimmed.to_string(),
        kind,
        declared_oids: declared_oids.clone(),
        param_count,
    };
    let require_role = |needed: Role| -> std::result::Result<(), PgError> {
        let allowed = match role {
            Role::Admin => true,
            Role::ReadWrite => needed != Role::Admin,
            Role::ReadOnly => needed == Role::ReadOnly,
        };
        if allowed {
            Ok(())
        } else {
            Err(PgError::new(
                "42501",
                format!(
                    "role {} may not run this statement (requires {})",
                    role.as_str(),
                    needed.as_str()
                ),
            ))
        }
    };

    match keyword.as_str() {
        "listen" | "unlisten" | "notify" => {
            require_role(Role::ReadOnly)?;
            let kind = parse_listen_notify(trimmed)?;
            return Ok(make(kind));
        }
        "copy" => {
            if let Some(spec) = parse_copy_std(trimmed)? {
                // File COPY stays an admin VAZI statement; STDIN/STDOUT
                // COPY needs only write/read role (no server files).
                require_role(if spec.to_stdout {
                    Role::ReadOnly
                } else {
                    Role::ReadWrite
                })?;
                return Ok(make(Kind::Copy(Box::new(spec))));
            }
            // Fall through: COPY ... 'path' is ordinary VAZI SQL.
        }
        "deallocate" => {
            require_role(Role::ReadOnly)?;
            let mut cursor = TokCursor::new(tokenize(trimmed)?);
            cursor.expect_kw("deallocate")?;
            cursor.eat_kw("prepare");
            let name = if cursor.eat_kw("all") {
                None
            } else {
                Some(cursor.ident()?)
            };
            if !cursor.at_end() {
                return Err(PgError::syntax("trailing tokens after DEALLOCATE"));
            }
            return Ok(make(Kind::Deallocate(name)));
        }
        "discard" => {
            require_role(Role::ReadOnly)?;
            let mut cursor = TokCursor::new(tokenize(trimmed)?);
            cursor.expect_kw("discard")?;
            if cursor.eat_kw("all") && cursor.at_end() {
                return Ok(make(Kind::DiscardAll));
            }
            return Err(PgError::unsupported(
                "only DISCARD ALL is supported by the VAZI PG frontend",
            ));
        }
        "reset" => {
            require_role(Role::ReadOnly)?;
            let mut cursor = TokCursor::new(tokenize(trimmed)?);
            cursor.expect_kw("reset")?;
            let name = if cursor.eat_kw("all") {
                None
            } else {
                Some(cursor.ident()?)
            };
            if !cursor.at_end() {
                return Err(PgError::syntax("trailing tokens after RESET"));
            }
            return Ok(make(Kind::Reset(name)));
        }
        "select" => {
            if let Some(query) = parse_catalog_select(shared, trimmed)? {
                require_role(Role::ReadOnly)?;
                return Ok(make(Kind::Catalog(Box::new(query))));
            }
            if let Some(items) = parse_scalar_select(trimmed)? {
                require_role(Role::ReadOnly)?;
                return Ok(make(Kind::Scalar(items)));
            }
        }
        _ => {}
    }

    // Ordinary VAZI SQL: exactly one statement in extended protocol;
    // simple query handles multi-statement separately before here.
    let statements = parse_all(trimmed).map_err(PgError::from)?;
    if statements.len() != 1 {
        return Err(PgError::syntax(
            "cannot insert multiple commands into a prepared statement",
        ));
    }
    check_role(role, trimmed).map_err(PgError::from)?;
    Ok(make(Kind::Sql(Box::new(
        statements.into_iter().next().unwrap(),
    ))))
}

fn parse_listen_notify(sql: &str) -> std::result::Result<Kind, PgError> {
    let mut cursor = TokCursor::new(tokenize(sql)?);
    let kind = if cursor.eat_kw("listen") {
        Kind::Listen(truncate_ident(&cursor.ident()?))
    } else if cursor.eat_kw("unlisten") {
        if cursor.eat_symbol("*") {
            Kind::Unlisten(None)
        } else {
            Kind::Unlisten(Some(truncate_ident(&cursor.ident()?)))
        }
    } else if cursor.eat_kw("notify") {
        let channel = truncate_ident(&cursor.ident()?);
        let payload = if cursor.eat_symbol(",") {
            match cursor.next() {
                Some(Tok::Str(s)) => s,
                _ => return Err(PgError::syntax("NOTIFY payload must be a string literal")),
            }
        } else {
            String::new()
        };
        if payload.len() >= 8000 {
            return Err(PgError::new(
                "22023",
                "payload string too long (must be under 8000 bytes)",
            ));
        }
        Kind::Notify { channel, payload }
    } else {
        return Err(PgError::syntax("expected LISTEN, UNLISTEN, or NOTIFY"));
    };
    if !cursor.at_end() {
        return Err(PgError::syntax(
            "trailing tokens after LISTEN/UNLISTEN/NOTIFY",
        ));
    }
    Ok(kind)
}

/// Parse `COPY table [(cols)] TO STDOUT|FROM STDIN [options]` and
/// `COPY (query) TO STDOUT [options]`. Returns `Ok(None)` for the
/// file-path form (ordinary VAZI SQL, admin-only).
fn parse_copy_std(sql: &str) -> std::result::Result<Option<CopySpec>, PgError> {
    let tokens = tokenize(sql)?;
    // Quick check: does it mention STDIN/STDOUT as a bare word?
    let mentions_std = tokens
        .iter()
        .any(|t| matches!(t, Tok::Ident(w) if w == "stdin" || w == "stdout"));
    if !mentions_std {
        return Ok(None);
    }
    // COPY (SELECT ...) TO STDOUT: capture the raw inner SQL, then
    // parse the tail (TO STDOUT + options) as if a dummy table name
    // stood in for the query.
    let mut query = None;
    let tokens = if matches!(tokens.get(1), Some(Tok::Symbol(s)) if s == "(") {
        let (inner, tail) = extract_parenthesised(sql)?;
        query = Some(inner);
        tokenize(&format!("COPY __vazi_copy_query {tail}"))?
    } else {
        tokens
    };
    let mut cursor = TokCursor::new(tokens);
    cursor.expect_kw("copy")?;
    let table: String;
    let mut columns = None;
    if query.is_some() {
        table = cursor.ident()?; // dummy name, replaced by the query
    } else {
        let (schema, name) = cursor.qualified_name()?;
        if let Some(schema) = &schema {
            if !schema.eq_ignore_ascii_case("public") {
                return Err(PgError::new(
                    "3F000",
                    format!("schema \"{schema}\" does not exist (VAZI tables live in public)"),
                ));
            }
        }
        table = name;
        if cursor.eat_symbol("(") {
            let mut cols = vec![cursor.ident()?];
            while cursor.eat_symbol(",") {
                cols.push(cursor.ident()?);
            }
            cursor.expect_symbol(")")?;
            columns = Some(cols);
        }
    }
    let to_stdout = if cursor.eat_kw("to") {
        cursor.expect_kw("stdout")?;
        true
    } else if cursor.eat_kw("from") {
        if query.is_some() {
            return Err(PgError::unsupported(
                "COPY (query) FROM STDIN is not supported; use COPY table FROM STDIN",
            ));
        }
        cursor.expect_kw("stdin")?;
        false
    } else {
        return Err(PgError::syntax("expected TO STDOUT or FROM STDIN in COPY"));
    };
    let mut spec = CopySpec {
        table,
        columns,
        query,
        to_stdout,
        csv: false,
        header: false,
        delimiter: '\t',
        null_string: None,
        quote: '"',
    };
    // Options: WITH ( ... ) or old-style bare options.
    if cursor.eat_kw("with") {
        cursor.expect_symbol("(")?;
        loop {
            if cursor.eat_kw("format") {
                let format = cursor.ident()?;
                match format.as_str() {
                    "text" => spec.csv = false,
                    "csv" => spec.csv = true,
                    "binary" => {
                        return Err(PgError::unsupported(
                            "COPY binary format is not supported by the VAZI PG frontend; use text or csv",
                        ))
                    }
                    other => {
                        return Err(PgError::syntax(format!(
                            "unsupported COPY format \"{other}\""
                        )))
                    }
                }
            } else if cursor.eat_kw("header") {
                spec.header = true;
                if cursor.peek_kw("true") || cursor.peek_kw("false") {
                    spec.header = cursor.eat_kw("true");
                    if !spec.header {
                        cursor.eat_kw("false");
                    }
                }
            } else if cursor.eat_kw("delimiter") {
                spec.delimiter = copy_char_option(&mut cursor, "DELIMITER")?;
            } else if cursor.eat_kw("null") {
                spec.null_string = Some(copy_string_option(&mut cursor, "NULL")?);
            } else if cursor.eat_kw("quote") {
                spec.quote = copy_char_option(&mut cursor, "QUOTE")?;
            } else if cursor.eat_kw("escape") {
                let _ = copy_char_option(&mut cursor, "ESCAPE")?;
            } else if cursor.eat_kw("encoding") {
                let encoding = copy_string_option(&mut cursor, "ENCODING")?;
                if !encoding.eq_ignore_ascii_case("utf8") && !encoding.eq_ignore_ascii_case("utf-8")
                {
                    return Err(PgError::unsupported(format!(
                        "COPY ENCODING '{encoding}' is not supported; VAZI COPY is UTF-8"
                    )));
                }
            } else if cursor.eat_kw("force_quote")
                || cursor.eat_kw("force_not_null")
                || cursor.eat_kw("force_null")
            {
                return Err(PgError::unsupported(
                    "COPY FORCE_QUOTE/FORCE_NOT_NULL/FORCE_NULL are not supported by the VAZI PG frontend",
                ));
            } else {
                return Err(PgError::syntax("unsupported COPY option"));
            }
            if !cursor.eat_symbol(",") {
                break;
            }
        }
        cursor.expect_symbol(")")?;
    } else {
        // Old-style: [CSV] [HEADER] [DELIMITER AS 'x'] [NULL AS 'x']
        // [QUOTE AS 'x'] [ESCAPE AS 'x']
        loop {
            if cursor.eat_kw("csv") {
                spec.csv = true;
            } else if cursor.eat_kw("text") {
                spec.csv = false;
            } else if cursor.eat_kw("header") {
                spec.header = true;
            } else if cursor.eat_kw("delimiter") {
                cursor.eat_kw("as");
                spec.delimiter = copy_char_option(&mut cursor, "DELIMITER")?;
            } else if cursor.eat_kw("null") {
                cursor.eat_kw("as");
                spec.null_string = Some(copy_string_option(&mut cursor, "NULL")?);
            } else if cursor.eat_kw("quote") {
                cursor.eat_kw("as");
                spec.quote = copy_char_option(&mut cursor, "QUOTE")?;
            } else if cursor.eat_kw("escape") {
                cursor.eat_kw("as");
                let _ = copy_char_option(&mut cursor, "ESCAPE")?;
            } else {
                break;
            }
        }
    }
    if spec.csv && spec.delimiter == '\t' {
        spec.delimiter = ',';
    }
    if !cursor.at_end() {
        return Err(PgError::syntax("trailing tokens after COPY"));
    }
    Ok(Some(spec))
}

fn copy_string_option(cursor: &mut TokCursor, name: &str) -> std::result::Result<String, PgError> {
    match cursor.next() {
        Some(Tok::Str(s)) => Ok(s),
        _ => Err(PgError::syntax(format!(
            "COPY {name} needs a quoted string"
        ))),
    }
}

fn copy_char_option(cursor: &mut TokCursor, name: &str) -> std::result::Result<char, PgError> {
    let s = copy_string_option(cursor, name)?;
    // Accept E'...' style escapes written literally: '\t', '\n', ...
    let unescaped = copy_unescape_text(&s);
    let mut chars = unescaped.chars();
    match (chars.next(), chars.next()) {
        (Some(c), None) => Ok(c),
        _ => Err(PgError::syntax(format!(
            "COPY {name} must be a single character"
        ))),
    }
}

/// Extract the inside of the first parenthesised group in `sql`
/// (quote-aware) plus the tail after it — used for COPY (query).
fn extract_parenthesised(sql: &str) -> std::result::Result<(String, String), PgError> {
    let start = sql
        .find('(')
        .ok_or_else(|| PgError::syntax("expected (query) in COPY"))?;
    let chars: Vec<char> = sql.chars().collect();
    let mut depth = 0i32;
    let mut in_string = false;
    let mut i = sql[..start].chars().count();
    let inner_start = i + 1;
    while i < chars.len() {
        let c = chars[i];
        if in_string {
            if c == '\'' {
                if chars.get(i + 1) == Some(&'\'') {
                    i += 1;
                } else {
                    in_string = false;
                }
            }
        } else if c == '\'' {
            in_string = true;
        } else if c == '(' {
            depth += 1;
        } else if c == ')' {
            depth -= 1;
            if depth == 0 {
                let inner: String = chars[inner_start..i].iter().collect();
                let tail: String = chars[i + 1..].iter().collect();
                return Ok((inner, tail));
            }
        }
        i += 1;
    }
    Err(PgError::syntax("unbalanced parentheses in COPY (query)"))
}

// ---------------------------------------------------------------------------
// Scalar-function SELECTs drivers/psql issue on connect
// (SELECT version(), current_database(), pg_backend_pid(), ...).
// Only intercepted when every projection is a known scalar form and
// there is no FROM clause; anything else is ordinary VAZI SQL.
// ---------------------------------------------------------------------------

const SCALAR_FUNCTIONS: &[&str] = &[
    "version",
    "current_database",
    "current_schema",
    "current_user",
    "session_user",
    "user",
    "pg_backend_pid",
    "pg_is_in_recovery",
    "current_setting",
    "set_config",
    "pg_notify",
    "pg_listening_channels",
    "now",
    "clock_timestamp",
    "statement_timestamp",
    "transaction_timestamp",
    "current_timestamp",
    "current_date",
    "pg_postmaster_start_time",
];

fn parse_scalar_select(sql: &str) -> std::result::Result<Option<Vec<ScalarItem>>, PgError> {
    let tokens = tokenize(sql)?;
    // Must contain a known scalar function / bare keyword and no FROM.
    let has_from = tokens
        .iter()
        .any(|t| matches!(t, Tok::Ident(w) if w == "from"));
    if has_from {
        return Ok(None);
    }
    let mentions_scalar = tokens.iter().any(|t| match t {
        Tok::Ident(w) => SCALAR_FUNCTIONS.contains(&w.as_str()),
        _ => false,
    });
    if !mentions_scalar {
        return Ok(None);
    }
    let mut cursor = TokCursor::new(tokens);
    cursor.expect_kw("select")?;
    let mut items = Vec::new();
    loop {
        let item = parse_scalar_item(&mut cursor)?;
        items.push(item);
        if !cursor.eat_symbol(",") {
            break;
        }
    }
    if !cursor.at_end() {
        // Not a pure scalar select after all; let VAZI SQL try.
        return Ok(None);
    }
    Ok(Some(items))
}

fn parse_scalar_item(cursor: &mut TokCursor) -> std::result::Result<ScalarItem, PgError> {
    let mut item = match cursor.next() {
        Some(Tok::Ident(name)) if SCALAR_FUNCTIONS.contains(&name.as_str()) => {
            let mut args = Vec::new();
            if cursor.eat_symbol("(") && !cursor.eat_symbol(")") {
                loop {
                    args.push(match cursor.next() {
                        Some(Tok::Str(s)) => ScalarArg::Str(s),
                        Some(Tok::Number(n)) => ScalarArg::Number(n),
                        Some(Tok::Param(n)) => ScalarArg::Param(n),
                        Some(Tok::Ident(w)) if w == "true" => ScalarArg::Bool(true),
                        Some(Tok::Ident(w)) if w == "false" => ScalarArg::Bool(false),
                        other => {
                            return Err(PgError::syntax(format!(
                                "unsupported argument in scalar function: {other:?}"
                            )))
                        }
                    });
                    if cursor.eat_symbol(",") {
                        continue;
                    }
                    cursor.expect_symbol(")")?;
                    break;
                }
            }
            ScalarItem::Func {
                name,
                args,
                alias: None,
            }
        }
        Some(Tok::Str(s)) => ScalarItem::Literal(Value::Text(s), None),
        Some(Tok::Number(n)) => {
            let value = if let Ok(i) = n.parse::<i64>() {
                Value::Int64(i)
            } else {
                Value::Float64(n.parse().unwrap_or(0.0))
            };
            ScalarItem::Literal(value, None)
        }
        Some(Tok::Param(n)) => ScalarItem::Param(n, None),
        other => {
            return Err(PgError::syntax(format!(
                "unsupported scalar SELECT item: {other:?}"
            )))
        }
    };
    // Optional [AS] alias.
    let alias = if cursor.eat_kw("as")
        || matches!(
            cursor.peek(),
            Some(Tok::Ident(_)) | Some(Tok::QuotedIdent(_))
        ) {
        Some(cursor.ident()?)
    } else {
        None
    };
    match &mut item {
        ScalarItem::Func { alias: a, .. } | ScalarItem::Literal(_, a) | ScalarItem::Param(_, a) => {
            *a = alias
        }
    }
    Ok(item)
}

fn scalar_column_desc(item: &ScalarItem) -> ColDesc {
    match item {
        ScalarItem::Func { name, alias, .. } => {
            let oid = match name.as_str() {
                "pg_backend_pid" => 23,
                "pg_is_in_recovery" => 16,
                "pg_notify" => 2278, // void
                "now"
                | "clock_timestamp"
                | "statement_timestamp"
                | "transaction_timestamp"
                | "current_timestamp"
                | "pg_postmaster_start_time" => 1184,
                "current_date" => 1082,
                _ => 25,
            };
            ColDesc::text(alias.clone().unwrap_or_else(|| name.clone()), oid)
        }
        ScalarItem::Literal(value, alias) => ColDesc::text(
            alias.clone().unwrap_or_else(|| "?column?".to_string()),
            type_oid_of(Some(value)),
        ),
        ScalarItem::Param(_, alias) => {
            ColDesc::text(alias.clone().unwrap_or_else(|| "?column?".to_string()), 25)
        }
    }
}

// ---------------------------------------------------------------------------
// pg_catalog / information_schema subset.
//
// Supported grammar (anything else errors honestly with 0A000):
//   SELECT [DISTINCT] * | col [AS alias] [, ...] | count(*)
//   FROM [pg_catalog.|information_schema.]<relation> [alias]
//   [WHERE col (=|<>|!=|<|>|<=|>=) literal|$n
//          [AND col ... | col IN (...) | col IS [NOT] NULL
//           | col LIKE 'pattern']]
//   [ORDER BY col [ASC|DESC] [, ...]] [LIMIT n|$n] [OFFSET n]
// Relations: information_schema.tables/columns/schemata,
// pg_catalog.pg_class/pg_attribute/pg_namespace/pg_database/
// pg_type/pg_index/pg_constraint/pg_roles/pg_settings.
// Joins and other catalog relations are NOT emulated.
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
enum FilterValue {
    Text(String),
    Param(usize),
    Null,
}

#[derive(Clone, Debug)]
enum CatalogCond {
    Compare {
        column: String,
        op: String,
        value: FilterValue,
    },
    In {
        column: String,
        values: Vec<FilterValue>,
        negated: bool,
    },
    IsNull {
        column: String,
        negated: bool,
    },
    Like {
        column: String,
        pattern: FilterValue,
    },
}

#[derive(Clone, Debug)]
struct CatalogQuery {
    relation: String,                           // e.g. "information_schema.tables"
    projections: Option<Vec<(String, String)>>, // (column, alias); None = *
    count_star: bool,
    distinct: bool,
    conditions: Vec<CatalogCond>,
    order_by: Vec<(String, bool)>, // (column, ascending)
    limit: Option<FilterValue>,
    offset: Option<FilterValue>,
}

const CATALOG_RELATIONS: &[&str] = &[
    "information_schema.tables",
    "information_schema.columns",
    "information_schema.schemata",
    "pg_catalog.pg_class",
    "pg_catalog.pg_attribute",
    "pg_catalog.pg_namespace",
    "pg_catalog.pg_database",
    "pg_catalog.pg_type",
    "pg_catalog.pg_index",
    "pg_catalog.pg_constraint",
    "pg_catalog.pg_roles",
    "pg_catalog.pg_settings",
];

fn parse_catalog_select(
    shared: &Shared,
    sql: &str,
) -> std::result::Result<Option<CatalogQuery>, PgError> {
    let tokens = tokenize(sql)?;
    // Find FROM <relation>.
    let from_pos = tokens
        .iter()
        .position(|t| matches!(t, Tok::Ident(w) if w == "from"));
    let Some(from_pos) = from_pos else {
        return Ok(None);
    };
    let mut probe = TokCursor {
        tokens: tokens.clone(),
        pos: from_pos + 1,
    };
    let (schema, relation) = match probe.qualified_name() {
        Ok(pair) => pair,
        Err(_) => return Ok(None),
    };
    let full = match &schema {
        Some(schema) => format!(
            "{}.{}",
            schema.to_ascii_lowercase(),
            relation.to_ascii_lowercase()
        ),
        None => {
            // Unqualified catalog names resolve via pg_catalog, unless
            // a user table with that name exists.
            let lower = relation.to_ascii_lowercase();
            let candidate = format!("pg_catalog.{lower}");
            let info_candidate = format!("information_schema.{lower}");
            if CATALOG_RELATIONS.contains(&candidate.as_str())
                && catalog_view(shared).table(&lower).is_none()
            {
                candidate
            } else if CATALOG_RELATIONS.contains(&info_candidate.as_str())
                && catalog_view(shared).table(&lower).is_none()
            {
                info_candidate
            } else {
                return Ok(None);
            }
        }
    };
    let schema_name = full.split('.').next().unwrap_or("");
    if schema_name != "pg_catalog" && schema_name != "information_schema" {
        return Ok(None);
    }
    if !CATALOG_RELATIONS.contains(&full.as_str()) {
        return Err(PgError::unsupported(format!(
            "catalog relation {full} is not emulated by the VAZI PG frontend (supported: {}); see docs/PG_COMPATIBILITY.md",
            CATALOG_RELATIONS.join(", ")
        )));
    }

    let mut cursor = TokCursor::new(tokens);
    cursor.expect_kw("select")?;
    let distinct = cursor.eat_kw("distinct");
    // Projections until FROM.
    let mut projections: Option<Vec<(String, String)>> = Some(Vec::new());
    let mut count_star = false;
    loop {
        if cursor.peek_kw("from") {
            break;
        }
        if cursor.eat_symbol("*") {
            projections = None;
        } else if cursor.peek_kw("count") {
            cursor.next();
            cursor.expect_symbol("(")?;
            cursor.expect_symbol("*")?;
            cursor.expect_symbol(")")?;
            count_star = true;
            // Optional alias.
            if cursor.eat_kw("as") || matches!(cursor.peek(), Some(Tok::Ident(w)) if w != "from") {
                let _ = cursor.ident()?;
            }
        } else {
            // [alias.]column [[AS] alias]
            let (qualifier, column) = cursor.qualified_name().map_err(|_| {
                PgError::unsupported(
                    "only plain columns, *, and count(*) are supported in catalog SELECTs on the VAZI PG frontend",
                )
            })?;
            let _ = qualifier;
            let alias = if cursor.eat_kw("as")
                || matches!(cursor.peek(), Some(Tok::Ident(w)) if w != "from")
                || matches!(cursor.peek(), Some(Tok::QuotedIdent(_)))
            {
                cursor.ident()?
            } else {
                column.clone()
            };
            if let Some(list) = &mut projections {
                list.push((column.to_ascii_lowercase(), alias));
            }
        }
        if !cursor.eat_symbol(",") {
            break;
        }
    }
    cursor.expect_kw("from")?;
    let _ = cursor.qualified_name()?; // relation (already validated)
                                      // Optional table alias.
    if cursor.eat_kw("as")
        || matches!(cursor.peek(), Some(Tok::Ident(w))
            if !["where", "order", "limit", "offset", "group", "join", "inner", "left", "right", "cross", "union"].contains(&w.as_str()))
    {
        let _ = cursor.ident()?;
    }
    let mut query = CatalogQuery {
        relation: full,
        projections,
        count_star,
        distinct,
        conditions: Vec::new(),
        order_by: Vec::new(),
        limit: None,
        offset: None,
    };
    if cursor.eat_kw("where") {
        loop {
            query.conditions.push(parse_catalog_cond(&mut cursor)?);
            if cursor.eat_kw("and") {
                continue;
            }
            if cursor.peek_kw("or") {
                return Err(PgError::unsupported(
                    "OR in catalog SELECT WHERE is not supported by the VAZI PG frontend; use AND",
                ));
            }
            break;
        }
    }
    if cursor.eat_kw("order") {
        cursor.expect_kw("by")?;
        loop {
            let (_, column) = cursor.qualified_name()?;
            let ascending = if cursor.eat_kw("desc") {
                false
            } else {
                cursor.eat_kw("asc");
                true
            };
            query
                .order_by
                .push((column.to_ascii_lowercase(), ascending));
            if !cursor.eat_symbol(",") {
                break;
            }
        }
    }
    if cursor.eat_kw("limit") {
        query.limit = Some(parse_filter_value(&mut cursor)?);
    }
    if cursor.eat_kw("offset") {
        query.offset = Some(parse_filter_value(&mut cursor)?);
    }
    if !cursor.at_end() {
        return Err(PgError::unsupported(
            "this catalog SELECT form (joins/grouping/subqueries) is not supported by the VAZI PG frontend; see docs/PG_COMPATIBILITY.md for the supported subset",
        ));
    }
    if query.count_star
        && query
            .projections
            .as_ref()
            .map(|p| !p.is_empty())
            .unwrap_or(false)
    {
        return Err(PgError::unsupported(
            "count(*) combined with other columns is not supported in catalog SELECTs",
        ));
    }
    Ok(Some(query))
}

fn parse_filter_value(cursor: &mut TokCursor) -> std::result::Result<FilterValue, PgError> {
    // Negative numbers.
    let negative = cursor.eat_symbol("-");
    match cursor.next() {
        Some(Tok::Str(s)) if !negative => Ok(FilterValue::Text(s)),
        Some(Tok::Number(n)) => Ok(FilterValue::Text(if negative {
            format!("-{n}")
        } else {
            n
        })),
        Some(Tok::Param(n)) if !negative => Ok(FilterValue::Param(n)),
        Some(Tok::Ident(w)) if w == "true" && !negative => Ok(FilterValue::Text("t".into())),
        Some(Tok::Ident(w)) if w == "false" && !negative => Ok(FilterValue::Text("f".into())),
        Some(Tok::Ident(w)) if w == "null" && !negative => Ok(FilterValue::Null),
        other => Err(PgError::unsupported(format!(
            "unsupported value in catalog SELECT: {other:?} (literals and $n parameters only)"
        ))),
    }
}

fn parse_catalog_cond(cursor: &mut TokCursor) -> std::result::Result<CatalogCond, PgError> {
    // Also allow literal = column (flip).
    if matches!(
        cursor.peek(),
        Some(Tok::Str(_)) | Some(Tok::Number(_)) | Some(Tok::Param(_))
    ) {
        let value = parse_filter_value(cursor)?;
        let op = match cursor.next() {
            Some(Tok::Symbol(s))
                if ["=", "<>", "!=", "<", ">", "<=", ">="].contains(&s.as_str()) =>
            {
                s
            }
            other => {
                return Err(PgError::unsupported(format!(
                    "unsupported catalog SELECT condition near {other:?}"
                )))
            }
        };
        let (_, column) = cursor.qualified_name()?;
        let flipped = match op.as_str() {
            "<" => ">",
            ">" => "<",
            "<=" => ">=",
            ">=" => "<=",
            other => other,
        };
        return Ok(CatalogCond::Compare {
            column: column.to_ascii_lowercase(),
            op: flipped.to_string(),
            value,
        });
    }
    let (_, column) = cursor.qualified_name()?;
    let column = column.to_ascii_lowercase();
    if cursor.eat_kw("is") {
        let negated = cursor.eat_kw("not");
        cursor.expect_kw("null")?;
        return Ok(CatalogCond::IsNull { column, negated });
    }
    let negated = cursor.eat_kw("not");
    if cursor.eat_kw("in") {
        cursor.expect_symbol("(")?;
        let mut values = vec![parse_filter_value(cursor)?];
        while cursor.eat_symbol(",") {
            values.push(parse_filter_value(cursor)?);
        }
        cursor.expect_symbol(")")?;
        return Ok(CatalogCond::In {
            column,
            values,
            negated,
        });
    }
    if negated {
        return Err(PgError::unsupported(
            "NOT in catalog SELECT WHERE is only supported as NOT IN / IS NOT NULL",
        ));
    }
    if cursor.eat_kw("like") || cursor.eat_kw("ilike") {
        let pattern = parse_filter_value(cursor)?;
        return Ok(CatalogCond::Like { column, pattern });
    }
    match cursor.next() {
        Some(Tok::Symbol(op)) if ["=", "<>", "!=", "<", ">", "<=", ">="].contains(&op.as_str()) => {
            let value = parse_filter_value(cursor)?;
            Ok(CatalogCond::Compare { column, op, value })
        }
        other => Err(PgError::unsupported(format!(
            "unsupported catalog SELECT condition near {other:?}"
        ))),
    }
}

// ---------------------------------------------------------------------------
// Catalog relation contents. Each relation exposes a documented
// column subset; SELECT * returns exactly these columns.
// ---------------------------------------------------------------------------

struct CatalogRelation {
    columns: Vec<ColDesc>,
    rows: Vec<Vec<Value>>,
}

fn text_col(name: &str) -> ColDesc {
    ColDesc::text(name, 25)
}
fn name_col(name: &str) -> ColDesc {
    ColDesc::text(name, 19)
}
fn oid_col(name: &str) -> ColDesc {
    ColDesc::text(name, 26)
}
fn int4_col(name: &str) -> ColDesc {
    ColDesc::text(name, 23)
}
fn bool_col(name: &str) -> ColDesc {
    ColDesc::text(name, 16)
}
fn char_col(name: &str) -> ColDesc {
    ColDesc::text(name, 18)
}
fn t(value: &str) -> Value {
    Value::Text(value.to_string())
}

const PUBLIC_NAMESPACE_OID: i64 = 2200;
const PG_CATALOG_NAMESPACE_OID: i64 = 11;
const INFO_SCHEMA_NAMESPACE_OID: i64 = 13_000;

fn catalog_relation(
    shared: &Shared,
    relation: &str,
    username: &str,
    settings: &HashMap<String, String>,
) -> CatalogRelation {
    let view = catalog_view(shared);
    let database = shared.db().database_name().to_string();
    match relation {
        "information_schema.tables" => {
            let columns = vec![
                text_col("table_catalog"),
                text_col("table_schema"),
                text_col("table_name"),
                text_col("table_type"),
                text_col("is_insertable_into"),
                text_col("is_typed"),
            ];
            let mut rows = Vec::new();
            for table in &view.tables {
                rows.push(vec![
                    t(&database),
                    t("public"),
                    t(&table.name),
                    t("BASE TABLE"),
                    t("YES"),
                    t("NO"),
                ]);
            }
            for v in &view.views {
                rows.push(vec![
                    t(&database),
                    t("public"),
                    t(&v.name),
                    t("VIEW"),
                    t("NO"),
                    t("NO"),
                ]);
            }
            CatalogRelation { columns, rows }
        }
        "information_schema.columns" => {
            let columns = vec![
                text_col("table_catalog"),
                text_col("table_schema"),
                text_col("table_name"),
                text_col("column_name"),
                int4_col("ordinal_position"),
                text_col("column_default"),
                text_col("is_nullable"),
                text_col("data_type"),
                int4_col("character_maximum_length"),
                int4_col("character_octet_length"),
                int4_col("numeric_precision"),
                int4_col("numeric_scale"),
                int4_col("datetime_precision"),
                text_col("udt_catalog"),
                text_col("udt_schema"),
                text_col("udt_name"),
                text_col("is_identity"),
                text_col("identity_generation"),
                text_col("is_generated"),
                text_col("is_updatable"),
            ];
            let mut rows = Vec::new();
            for table in &view.tables {
                let mut ordinal = 0;
                for col in table.active_columns() {
                    ordinal += 1;
                    let datetime_precision = match col.oid {
                        1083 | 1114 | 1184 => Value::Int32(6),
                        _ => Value::Null,
                    };
                    rows.push(vec![
                        t(&database),
                        t("public"),
                        t(&table.name),
                        t(&col.name),
                        Value::Int32(ordinal),
                        col.default_text
                            .as_ref()
                            .map(|d| t(d))
                            .unwrap_or(Value::Null),
                        t(if col.nullable { "YES" } else { "NO" }),
                        t(&col.data_type),
                        col.char_max_len.map(Value::Int32).unwrap_or(Value::Null),
                        col.char_max_len
                            .map(|n| Value::Int32(n * 4))
                            .unwrap_or(Value::Null),
                        col.numeric_precision
                            .map(Value::Int32)
                            .unwrap_or(Value::Null),
                        col.numeric_scale.map(Value::Int32).unwrap_or(Value::Null),
                        datetime_precision,
                        t(&database),
                        t("pg_catalog"),
                        t(&col.udt_name),
                        t(if col.identity { "YES" } else { "NO" }),
                        if col.identity {
                            t("BY DEFAULT")
                        } else {
                            Value::Null
                        },
                        t(if col.generated { "ALWAYS" } else { "NEVER" }),
                        t("YES"),
                    ]);
                }
            }
            for v in &view.views {
                for (i, col) in v.columns.iter().enumerate() {
                    rows.push(vec![
                        t(&database),
                        t("public"),
                        t(&v.name),
                        t(col),
                        Value::Int32(i as i32 + 1),
                        Value::Null,
                        t("YES"),
                        t("text"),
                        Value::Null,
                        Value::Null,
                        Value::Null,
                        Value::Null,
                        Value::Null,
                        t(&database),
                        t("pg_catalog"),
                        t("text"),
                        t("NO"),
                        Value::Null,
                        t("NEVER"),
                        t("NO"),
                    ]);
                }
            }
            CatalogRelation { columns, rows }
        }
        "information_schema.schemata" => CatalogRelation {
            columns: vec![
                text_col("catalog_name"),
                text_col("schema_name"),
                text_col("schema_owner"),
            ],
            rows: ["public", "pg_catalog", "information_schema"]
                .iter()
                .map(|schema| vec![t(&database), t(schema), t(username)])
                .collect(),
        },
        "pg_catalog.pg_class" => {
            let columns = vec![
                oid_col("oid"),
                name_col("relname"),
                oid_col("relnamespace"),
                oid_col("reltype"),
                oid_col("reloftype"),
                oid_col("relowner"),
                oid_col("relam"),
                oid_col("relfilenode"),
                oid_col("reltablespace"),
                int4_col("relpages"),
                ColDesc::text("reltuples", 700),
                oid_col("reltoastrelid"),
                bool_col("relhasindex"),
                bool_col("relisshared"),
                char_col("relpersistence"),
                char_col("relkind"),
                int4_col("relnatts"),
                int4_col("relchecks"),
                bool_col("relhasrules"),
                bool_col("relhastriggers"),
                bool_col("relhassubclass"),
                bool_col("relrowsecurity"),
                bool_col("relforcerowsecurity"),
                bool_col("relispopulated"),
                char_col("relreplident"),
                bool_col("relispartition"),
            ];
            let mut rows = Vec::new();
            let mut push_class =
                |oid: i64, name: &str, kind: &str, natts: i32, checks: i32, has_index: bool| {
                    rows.push(vec![
                        Value::Int64(oid),
                        t(name),
                        Value::Int64(PUBLIC_NAMESPACE_OID),
                        Value::Int64(0),
                        Value::Int64(0),
                        Value::Int64(10),
                        Value::Int64(0),
                        Value::Int64(oid),
                        Value::Int64(0),
                        Value::Int32(0),
                        Value::Float32(-1.0),
                        Value::Int64(0),
                        Value::Bool(has_index),
                        Value::Bool(false),
                        t("p"),
                        t(kind),
                        Value::Int32(natts),
                        Value::Int32(checks),
                        Value::Bool(false),
                        Value::Bool(false),
                        Value::Bool(false),
                        Value::Bool(false),
                        Value::Bool(false),
                        Value::Bool(true),
                        t("d"),
                        Value::Bool(false),
                    ]);
                };
            for table in &view.tables {
                let has_index = view.indexes.iter().any(|i| i.table_id == table.id);
                push_class(
                    table.oid(),
                    &table.name,
                    "r",
                    table.active_columns().len() as i32,
                    table.checks.len() as i32,
                    has_index,
                );
            }
            for (i, v) in view.views.iter().enumerate() {
                push_class(
                    300_000 + i as i64,
                    &v.name,
                    "v",
                    v.columns.len() as i32,
                    0,
                    false,
                );
            }
            for index in &view.indexes {
                push_class(
                    400_000 + index.id as i64,
                    &index.name,
                    "i",
                    index.columns.len() as i32,
                    0,
                    false,
                );
            }
            for (i, seq) in view.sequences.iter().enumerate() {
                push_class(500_000 + i as i64, seq, "S", 0, 0, false);
            }
            CatalogRelation { columns, rows }
        }
        "pg_catalog.pg_attribute" => {
            let columns = vec![
                oid_col("attrelid"),
                name_col("attname"),
                oid_col("atttypid"),
                int4_col("attstattarget"),
                int4_col("attlen"),
                int4_col("attnum"),
                int4_col("attndims"),
                int4_col("atttypmod"),
                bool_col("attbyval"),
                char_col("attstorage"),
                char_col("attalign"),
                bool_col("attnotnull"),
                bool_col("atthasdef"),
                char_col("attidentity"),
                char_col("attgenerated"),
                bool_col("attisdropped"),
                bool_col("attislocal"),
                int4_col("attinhcount"),
                oid_col("attcollation"),
            ];
            let mut rows = Vec::new();
            for table in &view.tables {
                for col in &table.columns {
                    rows.push(vec![
                        Value::Int64(table.oid()),
                        t(&col.name),
                        Value::Int64(col.oid as i64),
                        Value::Int32(-1),
                        Value::Int32(col.typlen as i32),
                        Value::Int32(col.attnum as i32),
                        Value::Int32(0),
                        Value::Int32(col.typmod),
                        Value::Bool(col.typlen > 0),
                        t("p"),
                        t("i"),
                        Value::Bool(!col.nullable),
                        Value::Bool(col.default_text.is_some() || col.identity),
                        t(if col.identity { "d" } else { "" }),
                        t(if col.generated { "s" } else { "" }),
                        Value::Bool(col.dropped),
                        Value::Bool(true),
                        Value::Int32(0),
                        Value::Int64(0),
                    ]);
                }
            }
            CatalogRelation { columns, rows }
        }
        "pg_catalog.pg_namespace" => CatalogRelation {
            columns: vec![oid_col("oid"), name_col("nspname"), oid_col("nspowner")],
            rows: vec![
                vec![
                    Value::Int64(PG_CATALOG_NAMESPACE_OID),
                    t("pg_catalog"),
                    Value::Int64(10),
                ],
                vec![
                    Value::Int64(PUBLIC_NAMESPACE_OID),
                    t("public"),
                    Value::Int64(10),
                ],
                vec![
                    Value::Int64(INFO_SCHEMA_NAMESPACE_OID),
                    t("information_schema"),
                    Value::Int64(10),
                ],
            ],
        },
        "pg_catalog.pg_database" => CatalogRelation {
            columns: vec![
                oid_col("oid"),
                name_col("datname"),
                oid_col("datdba"),
                int4_col("encoding"),
                bool_col("datistemplate"),
                bool_col("datallowconn"),
                int4_col("datconnlimit"),
                oid_col("dattablespace"),
            ],
            rows: vec![vec![
                Value::Int64(16_383),
                t(&database),
                Value::Int64(10),
                Value::Int32(6), // UTF8
                Value::Bool(false),
                Value::Bool(true),
                Value::Int32(-1),
                Value::Int64(1663),
            ]],
        },
        "pg_catalog.pg_type" => {
            let columns = vec![
                oid_col("oid"),
                name_col("typname"),
                oid_col("typnamespace"),
                oid_col("typowner"),
                int4_col("typlen"),
                bool_col("typbyval"),
                char_col("typtype"),
                char_col("typcategory"),
                bool_col("typispreferred"),
                bool_col("typisdefined"),
                char_col("typdelim"),
                oid_col("typrelid"),
                oid_col("typelem"),
                oid_col("typarray"),
                bool_col("typnotnull"),
                oid_col("typbasetype"),
                int4_col("typtypmod"),
                int4_col("typndims"),
            ];
            // (oid, typname, typlen, category)
            let types: &[(u32, &str, i32, &str)] = &[
                (16, "bool", 1, "B"),
                (17, "bytea", -1, "U"),
                (18, "char", 1, "S"),
                (19, "name", 64, "S"),
                (20, "int8", 8, "N"),
                (21, "int2", 2, "N"),
                (23, "int4", 4, "N"),
                (25, "text", -1, "S"),
                (26, "oid", 4, "N"),
                (114, "json", -1, "U"),
                (700, "float4", 4, "N"),
                (701, "float8", 8, "N"),
                (790, "money", 8, "N"),
                (1042, "bpchar", -1, "S"),
                (1043, "varchar", -1, "S"),
                (1082, "date", 4, "D"),
                (1083, "time", 8, "D"),
                (1114, "timestamp", 8, "D"),
                (1184, "timestamptz", 8, "D"),
                (1186, "interval", 16, "T"),
                (1700, "numeric", -1, "N"),
                (2278, "void", 4, "P"),
                (2950, "uuid", 16, "U"),
                (3802, "jsonb", -1, "U"),
            ];
            let mut rows = Vec::new();
            for (oid, name, typlen, category) in types {
                rows.push(vec![
                    Value::Int64(*oid as i64),
                    t(name),
                    Value::Int64(PG_CATALOG_NAMESPACE_OID),
                    Value::Int64(10),
                    Value::Int32(*typlen),
                    Value::Bool(*typlen > 0),
                    t("b"),
                    t(category),
                    Value::Bool(false),
                    Value::Bool(true),
                    t(","),
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Int64(array_oid_for(*oid).unwrap_or(0) as i64),
                    Value::Bool(false),
                    Value::Int64(0),
                    Value::Int32(-1),
                    Value::Int32(0),
                ]);
                if let Some(array_oid) = array_oid_for(*oid) {
                    rows.push(vec![
                        Value::Int64(array_oid as i64),
                        t(&format!("_{name}")),
                        Value::Int64(PG_CATALOG_NAMESPACE_OID),
                        Value::Int64(10),
                        Value::Int32(-1),
                        Value::Bool(false),
                        t("b"),
                        t("A"),
                        Value::Bool(false),
                        Value::Bool(true),
                        t(","),
                        Value::Int64(0),
                        Value::Int64(*oid as i64),
                        Value::Int64(0),
                        Value::Bool(false),
                        Value::Int64(0),
                        Value::Int32(-1),
                        Value::Int32(0),
                    ]);
                }
            }
            CatalogRelation { columns, rows }
        }
        "pg_catalog.pg_index" => {
            let columns = vec![
                oid_col("indexrelid"),
                oid_col("indrelid"),
                int4_col("indnatts"),
                int4_col("indnkeyatts"),
                bool_col("indisunique"),
                bool_col("indisprimary"),
                bool_col("indisexclusion"),
                bool_col("indimmediate"),
                bool_col("indisclustered"),
                bool_col("indisvalid"),
                bool_col("indcheckxmin"),
                bool_col("indisready"),
                bool_col("indislive"),
                bool_col("indisreplident"),
                text_col("indkey"),
            ];
            let mut rows = Vec::new();
            for index in &view.indexes {
                let table_oid = view
                    .table_by_id(index.table_id)
                    .map(|tb| tb.oid())
                    .unwrap_or(0);
                rows.push(vec![
                    Value::Int64(400_000 + index.id as i64),
                    Value::Int64(table_oid),
                    Value::Int32(index.columns.len() as i32),
                    Value::Int32(index.columns.len() as i32),
                    Value::Bool(index.unique),
                    Value::Bool(false),
                    Value::Bool(false),
                    Value::Bool(true),
                    Value::Bool(false),
                    Value::Bool(true),
                    Value::Bool(false),
                    Value::Bool(true),
                    Value::Bool(true),
                    Value::Bool(false),
                    t(&index
                        .attnums
                        .iter()
                        .map(|n| n.to_string())
                        .collect::<Vec<_>>()
                        .join(" ")),
                ]);
            }
            // Primary keys appear as unique indexes in PG; VAZI PKs
            // are not catalog indexes, so they are not listed here
            // (pg_constraint carries the p constraint).
            CatalogRelation { columns, rows }
        }
        "pg_catalog.pg_constraint" => {
            let columns = vec![
                oid_col("oid"),
                name_col("conname"),
                oid_col("connamespace"),
                char_col("contype"),
                bool_col("condeferrable"),
                bool_col("condeferred"),
                bool_col("convalidated"),
                oid_col("conrelid"),
                oid_col("contypid"),
                oid_col("conindid"),
                oid_col("conparentid"),
                oid_col("confrelid"),
                char_col("confupdtype"),
                char_col("confdeltype"),
                char_col("confmatchtype"),
                bool_col("conislocal"),
                int4_col("coninhcount"),
                bool_col("connoinherit"),
                text_col("conkey"),
                text_col("confkey"),
            ];
            let mut rows = Vec::new();
            let mut next_oid = 600_000i64;
            let mut push_constraint = |rows: &mut Vec<Vec<Value>>,
                                       name: String,
                                       contype: &str,
                                       conrelid: i64,
                                       confrelid: i64,
                                       conkey: &[i16],
                                       confkey: &[i16]| {
                next_oid += 1;
                rows.push(vec![
                    Value::Int64(next_oid),
                    t(&name),
                    Value::Int64(PUBLIC_NAMESPACE_OID),
                    t(contype),
                    Value::Bool(false),
                    Value::Bool(false),
                    Value::Bool(true),
                    Value::Int64(conrelid),
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Int64(confrelid),
                    t(" "),
                    t(" "),
                    t(" "),
                    Value::Bool(true),
                    Value::Int32(0),
                    Value::Bool(false),
                    t(&conkey
                        .iter()
                        .map(|n| n.to_string())
                        .collect::<Vec<_>>()
                        .join(" ")),
                    if confkey.is_empty() {
                        Value::Null
                    } else {
                        t(&confkey
                            .iter()
                            .map(|n| n.to_string())
                            .collect::<Vec<_>>()
                            .join(" "))
                    },
                ]);
            };
            for table in &view.tables {
                let pk: Vec<i16> = table
                    .columns
                    .iter()
                    .filter(|c| c.primary_key && !c.dropped)
                    .map(|c| c.attnum)
                    .collect();
                if !pk.is_empty() {
                    push_constraint(
                        &mut rows,
                        format!("{}_pkey", table.name),
                        "p",
                        table.oid(),
                        0,
                        &pk,
                        &[],
                    );
                }
                for col in table.active_columns() {
                    if col.unique && !col.primary_key {
                        push_constraint(
                            &mut rows,
                            format!("{}_{}_key", table.name, col.name),
                            "u",
                            table.oid(),
                            0,
                            &[col.attnum],
                            &[],
                        );
                    }
                }
                for fk in &table.foreign_keys {
                    let confrelid = view
                        .table_by_id(fk.ref_table_id)
                        .map(|tb| tb.oid())
                        .unwrap_or(0);
                    push_constraint(
                        &mut rows,
                        fk.name.clone(),
                        "f",
                        table.oid(),
                        confrelid,
                        &fk.attnums,
                        &fk.ref_attnums,
                    );
                }
                for (name, _) in &table.checks {
                    push_constraint(&mut rows, name.clone(), "c", table.oid(), 0, &[], &[]);
                }
            }
            CatalogRelation { columns, rows }
        }
        "pg_catalog.pg_roles" => {
            let columns = vec![
                name_col("rolname"),
                bool_col("rolsuper"),
                bool_col("rolinherit"),
                bool_col("rolcreaterole"),
                bool_col("rolcreatedb"),
                bool_col("rolcanlogin"),
                bool_col("rolreplication"),
                int4_col("rolconnlimit"),
                text_col("rolpassword"),
                ColDesc::text("rolvaliduntil", 1184),
                bool_col("rolbypassrls"),
                oid_col("oid"),
            ];
            let users = shared.auth.list();
            let rows = if users.is_empty() {
                vec![vec![
                    t(username),
                    Value::Bool(true),
                    Value::Bool(true),
                    Value::Bool(true),
                    Value::Bool(true),
                    Value::Bool(true),
                    Value::Bool(false),
                    Value::Int32(-1),
                    t("********"),
                    Value::Null,
                    Value::Bool(true),
                    Value::Int64(10),
                ]]
            } else {
                users
                    .iter()
                    .enumerate()
                    .map(|(i, (name, role))| {
                        let admin = *role == Role::Admin;
                        vec![
                            t(name),
                            Value::Bool(admin),
                            Value::Bool(true),
                            Value::Bool(admin),
                            Value::Bool(admin),
                            Value::Bool(true),
                            Value::Bool(false),
                            Value::Int32(-1),
                            t("********"),
                            Value::Null,
                            Value::Bool(admin),
                            Value::Int64(16_384 + i as i64),
                        ]
                    })
                    .collect()
            };
            CatalogRelation { columns, rows }
        }
        "pg_catalog.pg_settings" => {
            let columns = vec![
                text_col("name"),
                text_col("setting"),
                text_col("unit"),
                text_col("category"),
                text_col("short_desc"),
                text_col("context"),
                text_col("vartype"),
                text_col("source"),
                text_col("min_val"),
                text_col("max_val"),
                text_col("enumvals"),
                text_col("boot_val"),
                text_col("reset_val"),
                bool_col("pending_restart"),
            ];
            let mut names: Vec<&String> = settings.keys().collect();
            names.sort();
            let rows = names
                .iter()
                .map(|name| {
                    let value = settings.get(*name).cloned().unwrap_or_default();
                    vec![
                        t(name),
                        t(&value),
                        Value::Null,
                        t("VAZI"),
                        t("VAZI PG frontend setting"),
                        t("user"),
                        t("string"),
                        t("session"),
                        Value::Null,
                        Value::Null,
                        Value::Null,
                        t(&value),
                        t(&value),
                        Value::Bool(false),
                    ]
                })
                .collect();
            CatalogRelation { columns, rows }
        }
        _ => CatalogRelation {
            columns: Vec::new(),
            rows: Vec::new(),
        },
    }
}

fn resolve_filter_value(
    value: &FilterValue,
    params: &[Value],
) -> std::result::Result<Option<String>, PgError> {
    Ok(match value {
        FilterValue::Text(s) => Some(s.clone()),
        FilterValue::Null => None,
        FilterValue::Param(n) => match params.get(n - 1) {
            Some(Value::Null) | None => None,
            Some(v) => Some(pg_text(v)),
        },
    })
}

/// Compare a catalog cell with a filter string, typed where possible.
fn catalog_compare(cell: &Value, op: &str, filter: &str) -> bool {
    if *cell == Value::Null {
        return false;
    }
    let ordering = match cell {
        Value::Bool(b) => {
            let filter_bool = matches!(filter, "t" | "true" | "1" | "yes" | "on");
            b.cmp(&filter_bool)
        }
        Value::Int16(_) | Value::Int32(_) | Value::Int64(_) | Value::UInt64(_) => {
            let cell_num = pg_text(cell).parse::<i128>().unwrap_or(0);
            match filter.parse::<i128>() {
                Ok(filter_num) => cell_num.cmp(&filter_num),
                Err(_) => return false,
            }
        }
        Value::Float32(_) | Value::Float64(_) => {
            let cell_num = pg_text(cell).parse::<f64>().unwrap_or(0.0);
            match filter.parse::<f64>() {
                Ok(filter_num) => cell_num
                    .partial_cmp(&filter_num)
                    .unwrap_or(std::cmp::Ordering::Equal),
                Err(_) => return false,
            }
        }
        _ => pg_text(cell).as_str().cmp(filter),
    };
    match op {
        "=" => ordering == std::cmp::Ordering::Equal,
        "<>" | "!=" => ordering != std::cmp::Ordering::Equal,
        "<" => ordering == std::cmp::Ordering::Less,
        ">" => ordering == std::cmp::Ordering::Greater,
        "<=" => ordering != std::cmp::Ordering::Greater,
        ">=" => ordering != std::cmp::Ordering::Less,
        _ => false,
    }
}

fn like_match(pattern: &str, value: &str) -> bool {
    // Iterative wildcard match: % = any run, _ = one char.
    let pattern: Vec<char> = pattern.chars().collect();
    let value: Vec<char> = value.chars().collect();
    let (mut p, mut v) = (0usize, 0usize);
    let (mut star_p, mut star_v) = (usize::MAX, 0usize);
    while v < value.len() {
        if p < pattern.len() && (pattern[p] == '_' || pattern[p] == value[v]) {
            p += 1;
            v += 1;
        } else if p < pattern.len() && pattern[p] == '%' {
            star_p = p;
            star_v = v;
            p += 1;
        } else if star_p != usize::MAX {
            p = star_p + 1;
            star_v += 1;
            v = star_v;
        } else {
            return false;
        }
    }
    while p < pattern.len() && pattern[p] == '%' {
        p += 1;
    }
    p == pattern.len()
}

fn execute_catalog_query(
    shared: &Shared,
    query: &CatalogQuery,
    params: &[Value],
    username: &str,
    settings: &HashMap<String, String>,
) -> std::result::Result<QueryResult, PgError> {
    let relation = catalog_relation(shared, &query.relation, username, settings);
    let column_index = |name: &str| -> std::result::Result<usize, PgError> {
        relation
            .columns
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(name))
            .ok_or_else(|| {
                PgError::new(
                    "42703",
                    format!(
                        "column \"{name}\" does not exist on {} (emulated columns: {})",
                        query.relation,
                        relation
                            .columns
                            .iter()
                            .map(|c| c.name.as_str())
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                )
            })
    };
    // Validate referenced columns up front (even with zero rows).
    for cond in &query.conditions {
        match cond {
            CatalogCond::Compare { column, .. }
            | CatalogCond::In { column, .. }
            | CatalogCond::IsNull { column, .. }
            | CatalogCond::Like { column, .. } => {
                column_index(column)?;
            }
        }
    }
    for (column, _) in &query.order_by {
        column_index(column)?;
    }
    if let Some(projections) = &query.projections {
        for (column, _) in projections {
            column_index(column)?;
        }
    }

    let mut rows: Vec<Vec<Value>> = Vec::new();
    for row in &relation.rows {
        let mut keep = true;
        for cond in &query.conditions {
            let matched = match cond {
                CatalogCond::Compare { column, op, value } => {
                    let cell = &row[column_index(column)?];
                    match resolve_filter_value(value, params)? {
                        Some(filter) => catalog_compare(cell, op, &filter),
                        None => false,
                    }
                }
                CatalogCond::In {
                    column,
                    values,
                    negated,
                } => {
                    let cell = &row[column_index(column)?];
                    let mut found = false;
                    for value in values {
                        if let Some(filter) = resolve_filter_value(value, params)? {
                            if catalog_compare(cell, "=", &filter) {
                                found = true;
                                break;
                            }
                        }
                    }
                    found != *negated
                }
                CatalogCond::IsNull { column, negated } => {
                    (row[column_index(column)?] == Value::Null) != *negated
                }
                CatalogCond::Like { column, pattern } => {
                    let cell = &row[column_index(column)?];
                    match resolve_filter_value(pattern, params)? {
                        Some(pattern) => like_match(&pattern, &pg_text(cell)),
                        None => false,
                    }
                }
            };
            if !matched {
                keep = false;
                break;
            }
        }
        if keep {
            rows.push(row.clone());
        }
    }
    if !query.order_by.is_empty() {
        let order: Vec<(usize, bool)> = query
            .order_by
            .iter()
            .map(|(column, asc)| Ok((column_index(column)?, *asc)))
            .collect::<std::result::Result<Vec<_>, PgError>>()?;
        rows.sort_by(|a, b| {
            for (index, ascending) in &order {
                let ord = catalog_compare_order(&a[*index], &b[*index]);
                if ord != std::cmp::Ordering::Equal {
                    return if *ascending { ord } else { ord.reverse() };
                }
            }
            std::cmp::Ordering::Equal
        });
    }
    let offset = match &query.offset {
        Some(value) => resolve_filter_value(value, params)?
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(0),
        None => 0,
    };
    let limit = match &query.limit {
        Some(value) => resolve_filter_value(value, params)?.and_then(|s| s.parse::<usize>().ok()),
        None => None,
    };

    if query.count_star {
        return Ok(QueryResult {
            columns: vec!["count".to_string()],
            rows: vec![vec![Value::Int64(rows.len() as i64)]],
            rows_affected: 1,
            message: String::new(),
        });
    }
    let (columns, projected): (Vec<String>, Vec<Vec<Value>>) = match &query.projections {
        None => (
            relation.columns.iter().map(|c| c.name.clone()).collect(),
            rows,
        ),
        Some(projections) => {
            let indexes: Vec<usize> = projections
                .iter()
                .map(|(column, _)| column_index(column))
                .collect::<std::result::Result<Vec<_>, PgError>>()?;
            (
                projections.iter().map(|(_, alias)| alias.clone()).collect(),
                rows.iter()
                    .map(|row| indexes.iter().map(|i| row[*i].clone()).collect())
                    .collect(),
            )
        }
    };
    let mut projected = projected;
    if query.distinct {
        let mut seen: Vec<Vec<Value>> = Vec::new();
        projected.retain(|row| {
            if seen.contains(row) {
                false
            } else {
                seen.push(row.clone());
                true
            }
        });
    }
    let total = projected.len();
    let projected: Vec<Vec<Value>> = projected
        .into_iter()
        .skip(offset)
        .take(limit.unwrap_or(usize::MAX))
        .collect();
    let _ = total;
    Ok(QueryResult {
        rows_affected: projected.len() as u64,
        columns,
        rows: projected,
        message: String::new(),
    })
}

fn catalog_compare_order(a: &Value, b: &Value) -> std::cmp::Ordering {
    match (a, b) {
        (Value::Null, Value::Null) => std::cmp::Ordering::Equal,
        (Value::Null, _) => std::cmp::Ordering::Greater,
        (_, Value::Null) => std::cmp::Ordering::Less,
        _ => {
            let (ta, tb) = (pg_text(a), pg_text(b));
            match (ta.parse::<i128>(), tb.parse::<i128>()) {
                (Ok(x), Ok(y)) => x.cmp(&y),
                _ => ta.cmp(&tb),
            }
        }
    }
}

/// Column descriptions for a catalog query without executing it.
fn catalog_query_columns(
    shared: &Shared,
    query: &CatalogQuery,
    username: &str,
    settings: &HashMap<String, String>,
) -> std::result::Result<Vec<ColDesc>, PgError> {
    if query.count_star {
        return Ok(vec![ColDesc::text("count", 20)]);
    }
    let relation = catalog_relation(shared, &query.relation, username, settings);
    match &query.projections {
        None => Ok(relation.columns),
        Some(projections) => projections
            .iter()
            .map(|(column, alias)| {
                relation
                    .columns
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(column))
                    .map(|c| ColDesc {
                        name: alias.clone(),
                        ..c.clone()
                    })
                    .ok_or_else(|| {
                        PgError::new(
                            "42703",
                            format!("column \"{column}\" does not exist on {}", query.relation),
                        )
                    })
            })
            .collect(),
    }
}

// ---------------------------------------------------------------------------
// Parameter type resolution: declared OID wins; otherwise infer from
// statement context against the catalog (INSERT target columns,
// UPDATE assignments, WHERE column comparisons, casts, LIMIT);
// otherwise text. Recomputed at Bind time so a statement prepared
// before its table existed still binds with fresh types.
// ---------------------------------------------------------------------------

fn resolve_param_oids(shared: &Shared, prepared: &Prepared) -> Vec<u32> {
    let mut oids: Vec<u32> = (0..prepared.param_count)
        .map(|i| prepared.declared_oids.get(i).copied().unwrap_or(0))
        .collect();
    if let Kind::Sql(stmt) = &prepared.kind {
        let view = catalog_view(shared);
        let mut inferred: HashMap<usize, u32> = HashMap::new();
        infer_statement_params(stmt, &view, &mut inferred);
        for (index, oid) in inferred {
            if index < oids.len() && oids[index] == 0 {
                oids[index] = oid;
            }
        }
    }
    if let Kind::Scalar(items) = &prepared.kind {
        for item in items {
            if let ScalarItem::Func { name, args, .. } = item {
                if name == "pg_notify" || name == "current_setting" || name == "set_config" {
                    for arg in args {
                        if let ScalarArg::Param(n) = arg {
                            if *n >= 1 && *n <= oids.len() && oids[n - 1] == 0 {
                                oids[n - 1] = 25;
                            }
                        }
                    }
                }
            }
        }
    }
    oids.iter()
        .map(|oid| if *oid == 0 { 25 } else { *oid })
        .collect()
}

fn infer_statement_params(
    stmt: &Statement,
    view: &CatalogView,
    inferred: &mut HashMap<usize, u32>,
) {
    match stmt {
        Statement::Insert {
            table,
            columns,
            rows,
            select,
            ..
        } => {
            if let Some(table_info) = view.table(table) {
                let target_columns: Vec<Option<&ColInfo>> = match columns {
                    Some(names) => names.iter().map(|n| table_info.column(n)).collect(),
                    None => table_info.active_columns().into_iter().map(Some).collect(),
                };
                for row in rows {
                    for (i, expr) in row.iter().enumerate() {
                        if let Some(Some(col)) = target_columns.get(i) {
                            infer_expr_param(expr, col.oid, inferred);
                        }
                    }
                }
            }
            if let Some(select) = select {
                infer_select_params(select, view, inferred);
            }
        }
        Statement::Update {
            table,
            sets,
            where_,
            ..
        } => {
            let table_info = view.table(table);
            for (column, expr) in sets {
                if let Some(col) = table_info.and_then(|tb| tb.column(column)) {
                    infer_expr_param(expr, col.oid, inferred);
                }
            }
            if let Some(where_) = where_ {
                let tables: Vec<&TableInfo> = table_info.into_iter().collect();
                infer_where_params(where_, &tables, inferred);
            }
        }
        Statement::Delete {
            table,
            where_: Some(where_),
            ..
        } => {
            let tables: Vec<&TableInfo> = view.table(table).into_iter().collect();
            infer_where_params(where_, &tables, inferred);
        }
        Statement::Select(select) => infer_select_params(select, view, inferred),
        Statement::Explain { inner, .. } => infer_statement_params(inner, view, inferred),
        _ => {}
    }
}

fn select_tables<'a>(
    select: &vazi_sql::parser::SelectStmt,
    view: &'a CatalogView,
) -> Vec<&'a TableInfo> {
    let mut tables = Vec::new();
    if let Some(table) = view.table(&select.from.name) {
        tables.push(table);
    }
    for join in &select.joins {
        if let Some(table) = view.table(&join.table.name) {
            tables.push(table);
        }
    }
    tables
}

fn infer_select_params(
    select: &vazi_sql::parser::SelectStmt,
    view: &CatalogView,
    inferred: &mut HashMap<usize, u32>,
) {
    let tables = select_tables(select, view);
    if let Some(where_) = &select.where_ {
        infer_where_params(where_, &tables, inferred);
    }
    if let Some(having) = &select.having {
        infer_where_params(having, &tables, inferred);
    }
    for join in &select.joins {
        infer_where_params(&join.on, &tables, inferred);
    }
    for expr in [&select.limit, &select.offset].into_iter().flatten() {
        if let Expr::Param(index) = expr {
            inferred.entry(*index).or_insert(20);
        }
    }
    for (_, _, part) in &select.unions {
        infer_select_params(part, view, inferred);
    }
}

/// If `expr` is (or wraps) a parameter, record the expected OID.
fn infer_expr_param(expr: &Expr, oid: u32, inferred: &mut HashMap<usize, u32>) {
    match expr {
        Expr::Param(index) => {
            inferred.entry(*index).or_insert(oid);
        }
        Expr::Cast { expr, ty } => {
            let (cast_oid, ..) = type_info_from_display(&ty.display());
            infer_expr_param(expr, cast_oid, inferred);
        }
        Expr::Unary { expr, .. } => infer_expr_param(expr, oid, inferred),
        _ => {}
    }
}

fn column_oid(tables: &[&TableInfo], qualifier: Option<&str>, name: &str) -> Option<u32> {
    let _ = qualifier;
    for table in tables {
        if let Some(col) = table.column(name) {
            return Some(col.oid);
        }
    }
    None
}

fn infer_where_params(expr: &Expr, tables: &[&TableInfo], inferred: &mut HashMap<usize, u32>) {
    match expr {
        Expr::Binary { left, right, .. } => {
            // column <op> $n  /  $n <op> column
            if let (Expr::Column { qualifier, name }, Expr::Param(index)) = (&**left, &**right) {
                if let Some(oid) = column_oid(tables, qualifier.as_deref(), name) {
                    inferred.entry(*index).or_insert(oid);
                }
            }
            if let (Expr::Param(index), Expr::Column { qualifier, name }) = (&**left, &**right) {
                if let Some(oid) = column_oid(tables, qualifier.as_deref(), name) {
                    inferred.entry(*index).or_insert(oid);
                }
            }
            if let Expr::Cast { expr: inner, ty } = &**left {
                if let Expr::Param(index) = &**inner {
                    let (oid, ..) = type_info_from_display(&ty.display());
                    inferred.entry(*index).or_insert(oid);
                }
            }
            if let Expr::Cast { expr: inner, ty } = &**right {
                if let Expr::Param(index) = &**inner {
                    let (oid, ..) = type_info_from_display(&ty.display());
                    inferred.entry(*index).or_insert(oid);
                }
            }
            infer_where_params(left, tables, inferred);
            infer_where_params(right, tables, inferred);
        }
        Expr::Unary { expr, .. } | Expr::IsNull { expr, .. } => {
            infer_where_params(expr, tables, inferred)
        }
        Expr::In { expr, list, .. } => {
            if let Expr::Column { qualifier, name } = &**expr {
                if let Some(oid) = column_oid(tables, qualifier.as_deref(), name) {
                    for item in list {
                        infer_expr_param(item, oid, inferred);
                    }
                }
            }
            infer_where_params(expr, tables, inferred);
            for item in list {
                infer_where_params(item, tables, inferred);
            }
        }
        Expr::Like { expr, pattern, .. } => {
            infer_where_params(expr, tables, inferred);
            infer_expr_param(pattern, 25, inferred);
        }
        Expr::Between { expr, lo, hi, .. } => {
            if let Expr::Column { qualifier, name } = &**expr {
                if let Some(oid) = column_oid(tables, qualifier.as_deref(), name) {
                    infer_expr_param(lo, oid, inferred);
                    infer_expr_param(hi, oid, inferred);
                }
            }
            infer_where_params(expr, tables, inferred);
            infer_where_params(lo, tables, inferred);
            infer_where_params(hi, tables, inferred);
        }
        Expr::Func { args, .. } => {
            for arg in args {
                infer_where_params(arg, tables, inferred);
            }
        }
        Expr::Cast { expr, ty } => {
            let (oid, ..) = type_info_from_display(&ty.display());
            infer_expr_param(expr, oid, inferred);
        }
        _ => {}
    }
}

// ---------------------------------------------------------------------------
// RowDescription derivation from the catalog (no execution). Used for
// Describe of DML ... RETURNING and as a fallback when a SELECT
// probe is unsafe or fails. Expression projections get a best-effort
// type (function-name map, else text).
// ---------------------------------------------------------------------------

fn derive_row_desc(shared: &Shared, prepared: &Prepared) -> Option<Vec<ColDesc>> {
    let view = catalog_view(shared);
    match &prepared.kind {
        Kind::Sql(stmt) => match &**stmt {
            Statement::Select(select) => derive_select_desc(select, &view),
            Statement::Insert {
                table, returning, ..
            }
            | Statement::Update {
                table, returning, ..
            }
            | Statement::Delete {
                table, returning, ..
            } => {
                let returning = returning.as_ref()?;
                let table_info = view.table(table)?;
                derive_projections(returning, &[table_info], &view)
            }
            Statement::ShowTables => Some(vec![ColDesc::text("table", 25)]),
            Statement::ShowIndexes(_) => Some(vec![
                ColDesc::text("table", 25),
                ColDesc::text("index", 25),
                ColDesc::text("unique", 16),
                ColDesc::text("column", 25),
                ColDesc::text("seq", 20),
                ColDesc::text("expression", 25),
                ColDesc::text("predicate", 25),
                ColDesc::text("row_count", 20),
            ]),
            Statement::ShowForeignKeys(_) => Some(vec![
                ColDesc::text("table", 25),
                ColDesc::text("constraint", 25),
                ColDesc::text("column", 25),
                ColDesc::text("seq", 20),
                ColDesc::text("ref_table", 25),
                ColDesc::text("ref_column", 25),
                ColDesc::text("on_delete", 25),
                ColDesc::text("on_update", 25),
            ]),
            Statement::ShowTriggers => Some(vec![
                ColDesc::text("trigger", 25),
                ColDesc::text("table", 25),
                ColDesc::text("timing", 25),
                ColDesc::text("event", 25),
            ]),
            Statement::Describe(_) => Some(vec![
                ColDesc::text("column", 25),
                ColDesc::text("type", 25),
                ColDesc::text("nullable", 16),
                ColDesc::text("primary_key", 16),
                ColDesc::text("unique", 16),
                ColDesc::text("field_id", 20),
                ColDesc::text("default", 25),
            ]),
            _ => None,
        },
        Kind::Scalar(items) => Some(items.iter().map(scalar_column_desc).collect()),
        _ => None,
    }
}

fn derive_select_desc(
    select: &vazi_sql::parser::SelectStmt,
    view: &CatalogView,
) -> Option<Vec<ColDesc>> {
    if !select.ctes.is_empty() || !select.unions.is_empty() {
        return None;
    }
    let tables = select_tables(select, view);
    if tables.is_empty() {
        // FROM a view: column names known, types unknown (text).
        if let Some(v) = view.view(&select.from.name) {
            let mut columns = Vec::new();
            for projection in &select.projections {
                match projection {
                    Projection::Star(_) => {
                        for name in &v.columns {
                            columns.push(ColDesc::text(name.clone(), 25));
                        }
                    }
                    Projection::Expr(Expr::Column { name, .. }, alias) => {
                        columns.push(ColDesc::text(
                            alias.clone().unwrap_or_else(|| name.clone()),
                            25,
                        ));
                    }
                    Projection::Expr(_, alias) => {
                        columns.push(ColDesc::text(
                            alias.clone().unwrap_or_else(|| "?column?".to_string()),
                            25,
                        ));
                    }
                }
            }
            return Some(columns);
        }
        // SELECT without FROM (literals/params/functions).
        if select.from.name.is_empty() {
            return derive_projections(&select.projections, &[], view);
        }
        return None;
    }
    derive_projections(&select.projections, &tables, view)
}

fn derive_projections(
    projections: &[Projection],
    tables: &[&TableInfo],
    view: &CatalogView,
) -> Option<Vec<ColDesc>> {
    let _ = view;
    let mut columns = Vec::new();
    for projection in projections {
        match projection {
            Projection::Star(qualifier) => {
                let mut matched = false;
                for table in tables {
                    if let Some(q) = qualifier {
                        if !table.name.eq_ignore_ascii_case(q) {
                            continue;
                        }
                    }
                    matched = true;
                    for col in table.active_columns() {
                        columns.push(ColDesc {
                            name: col.name.clone(),
                            oid: col.oid,
                            typlen: col.typlen,
                            typmod: col.typmod,
                            format: 0,
                        });
                    }
                }
                if !matched {
                    return None;
                }
            }
            Projection::Expr(expr, alias) => {
                let (name, oid, typlen, typmod) = derive_expr_desc(expr, tables);
                columns.push(ColDesc {
                    name: alias.clone().unwrap_or(name),
                    oid,
                    typlen,
                    typmod,
                    format: 0,
                });
            }
        }
    }
    Some(columns)
}

fn derive_expr_desc(expr: &Expr, tables: &[&TableInfo]) -> (String, u32, i16, i32) {
    match expr {
        Expr::Column { name, .. } => {
            for table in tables {
                if let Some(col) = table.column(name) {
                    return (col.name.clone(), col.oid, col.typlen, col.typmod);
                }
            }
            (name.clone(), 25, -1, -1)
        }
        Expr::Literal(value) => {
            let oid = type_oid_of(Some(value));
            ("?column?".to_string(), oid, typlen_of(oid), -1)
        }
        Expr::Func { name, .. } => {
            let oid = match name.to_ascii_lowercase().as_str() {
                "count" => 20,
                "avg" => 701,
                "now" | "current_timestamp" => 1184,
                "current_date" => 1082,
                "version" | "current_database" | "current_user" | "session_user" => 25,
                "pg_backend_pid" => 23,
                _ => 25,
            };
            (name.to_ascii_lowercase(), oid, typlen_of(oid), -1)
        }
        Expr::Cast { ty, .. } => {
            let (oid, _, _, typlen, typmod, ..) = type_info_from_display(&ty.display());
            ("?column?".to_string(), oid, typlen, typmod)
        }
        _ => ("?column?".to_string(), 25, -1, -1),
    }
}

// ---------------------------------------------------------------------------
// Connection state and statement execution
// ---------------------------------------------------------------------------

struct Portal {
    prepared: Prepared,
    params: Vec<Value>,
    result_formats: Vec<i16>,
    /// Materialised outcome once executed (Describe portal / first
    /// Execute), so DML never runs twice for one portal.
    cached: Option<std::result::Result<CachedOutcome, PgError>>,
    pos: usize,
    completed: bool,
    /// RowDescription already sent for this portal (formats fixed).
    row_desc: Option<Vec<ColDesc>>,
}

#[derive(Clone)]
struct CachedOutcome {
    result: QueryResult,
    tag: String,
}

enum ListenOp {
    Listen(String),
    Unlisten(Option<String>),
}

struct Conn {
    session: Session,
    /// Consensus routing state (buffered explicit/implicit
    /// transactions); inert when consensus mode is off.
    router: RouterState,
    role: Role,
    username: String,
    database: String,
    pid: i32,
    conn_id: u64,
    db_key: usize,
    statements: HashMap<String, Prepared>,
    portals: HashMap<String, Portal>,
    skipping_to_sync: bool,
    /// An implicit transaction block we opened for an extended-protocol
    /// batch (committed/rolled back at Sync), as PostgreSQL does.
    implicit_txn: bool,
    batch_failed: bool,
    /// Tracked failed-transaction state for ReadyForQuery 'E'.
    txn_failed: bool,
    listen_channels: HashSet<String>,
    notify_queue: NotifyQueue,
    /// NOTIFYs issued inside a transaction, delivered on commit.
    pending_notifies: Vec<Notification>,
    /// LISTEN/UNLISTEN issued inside a transaction, applied on commit.
    pending_listen_ops: Vec<ListenOp>,
    settings: HashMap<String, String>,
    probe_counter: u64,
    started_at: Instant,
}

fn default_settings(database: &str) -> HashMap<String, String> {
    let mut settings = HashMap::new();
    for (name, value) in [
        ("server_version", "15.0 (VAZI pg-compat)"),
        ("server_version_num", "150000"),
        ("server_encoding", "UTF8"),
        ("client_encoding", "UTF8"),
        ("datestyle", "ISO, MDY"),
        ("timezone", "UTC"),
        ("standard_conforming_strings", "on"),
        ("integer_datetimes", "on"),
        ("max_identifier_length", "63"),
        ("default_transaction_isolation", "read committed"),
        ("transaction_isolation", "read committed"),
        ("transaction_read_only", "off"),
        ("application_name", ""),
        ("search_path", "\"$user\", public"),
        ("extra_float_digits", "1"),
        ("bytea_output", "hex"),
        ("lc_messages", "C.UTF-8"),
        ("lc_monetary", "C.UTF-8"),
        ("lc_numeric", "C.UTF-8"),
        ("lc_time", "C.UTF-8"),
        ("max_connections", "100"),
        ("superuser_reserved_connections", "3"),
        ("block_size", "8192"),
        ("segment_size", "131072"),
        ("wal_block_size", "8192"),
        ("wal_segment_size", "16777216"),
        ("data_checksums", "off"),
        ("in_hot_standby", "off"),
        ("default_text_search_config", "pg_catalog.english"),
        ("vazi_database", database),
    ] {
        settings.insert(name.to_string(), value.to_string());
    }
    settings
}

/// Settings reported via ParameterStatus at startup and on SET.
const REPORTED_SETTINGS: &[(&str, &str)] = &[
    ("server_version", "server_version"),
    ("server_encoding", "server_encoding"),
    ("client_encoding", "client_encoding"),
    ("datestyle", "DateStyle"),
    ("timezone", "TimeZone"),
    ("standard_conforming_strings", "standard_conforming_strings"),
    ("integer_datetimes", "integer_datetimes"),
    ("application_name", "application_name"),
    (
        "default_transaction_isolation",
        "default_transaction_isolation",
    ),
    ("in_hot_standby", "in_hot_standby"),
    ("vazi_database", "vazi_database"),
];

impl Conn {
    fn in_explicit_txn(&self) -> bool {
        self.session.in_transaction() && !self.implicit_txn
    }

    fn ready_status(&self) -> u8 {
        if !self.session.in_transaction() {
            b'I'
        } else if self.txn_failed {
            b'E'
        } else {
            b'T'
        }
    }

    /// After a successful statement that ended the transaction,
    /// deliver or discard deferred notifications/listen ops.
    fn on_txn_ended(&mut self, committed: bool) {
        self.txn_failed = false;
        let notifies = std::mem::take(&mut self.pending_notifies);
        let listen_ops = std::mem::take(&mut self.pending_listen_ops);
        if committed {
            for op in listen_ops {
                self.apply_listen_op(op);
            }
            for notification in &notifies {
                publish_notification(self.db_key, notification);
            }
        }
    }

    fn apply_listen_op(&mut self, op: ListenOp) {
        match op {
            ListenOp::Listen(channel) => {
                if self.listen_channels.insert(channel.clone()) {
                    listen_registry()
                        .lock()
                        .unwrap()
                        .entry((self.db_key, channel))
                        .or_default()
                        .push((self.conn_id, self.notify_queue.clone()));
                }
            }
            ListenOp::Unlisten(Some(channel)) => {
                if self.listen_channels.remove(&channel) {
                    let mut registry = listen_registry().lock().unwrap();
                    if let Some(subs) = registry.get_mut(&(self.db_key, channel.clone())) {
                        subs.retain(|(id, _)| *id != self.conn_id);
                        if subs.is_empty() {
                            registry.remove(&(self.db_key, channel));
                        }
                    }
                }
            }
            ListenOp::Unlisten(None) => {
                let channels: Vec<String> = self.listen_channels.drain().collect();
                let mut registry = listen_registry().lock().unwrap();
                for channel in channels {
                    if let Some(subs) = registry.get_mut(&(self.db_key, channel.clone())) {
                        subs.retain(|(id, _)| *id != self.conn_id);
                        if subs.is_empty() {
                            registry.remove(&(self.db_key, channel));
                        }
                    }
                }
            }
        }
    }

    fn queue_or_publish(&mut self, notification: Notification) {
        if self.session.in_transaction() {
            // PostgreSQL delivers NOTIFY only at commit, and
            // duplicates (same channel+payload) within one
            // transaction are folded.
            if !self
                .pending_notifies
                .iter()
                .any(|n| n.channel == notification.channel && n.payload == notification.payload)
            {
                self.pending_notifies.push(notification);
            }
        } else {
            publish_notification(self.db_key, &notification);
        }
    }

    /// Execute ordinary VAZI SQL, tracking transaction transitions
    /// for deferred NOTIFY/LISTEN delivery.
    fn execute_sql(
        &mut self,
        shared: &Shared,
        sql: &str,
        params: &[Value],
    ) -> std::result::Result<QueryResult, PgError> {
        check_role(self.role, sql).map_err(PgError::from)?;
        let was_in_txn = self.session.in_transaction();
        shared.metrics.query();
        // Consensus mode: writes propose to Raft (followers
        // forward), reads barrier-then-local, explicit/implicit
        // transactions buffer and commit as one atomic batch.
        // Off: plain local execution, unchanged.
        let result = shared
            .execute_routed(&mut self.session, &mut self.router, sql, params)
            .map_err(PgError::from)?;
        self.after_sql_success(sql, &result, was_in_txn);
        Ok(result)
    }

    fn after_sql_success(&mut self, sql: &str, result: &QueryResult, was_in_txn: bool) {
        let keyword = first_keyword(sql);
        if keyword == "set" {
            self.note_set_statement(sql);
        }
        if was_in_txn && !self.session.in_transaction() {
            // COMMIT of a doomed transaction reports ROLLBACK.
            let committed = !result.message.starts_with("ROLLBACK") && keyword != "rollback";
            self.implicit_txn = false;
            self.on_txn_ended(committed);
        } else if !self.session.in_transaction() {
            self.txn_failed = false;
        } else {
            // The engine accepted the statement, so its transaction
            // is not in the aborted state (covers ROLLBACK TO
            // SAVEPOINT and errors that never doomed the engine txn,
            // e.g. a Describe probe failure).
            self.txn_failed = false;
        }
    }

    /// Track `SET name = value` for current_setting()/pg_settings and
    /// report GUC changes. The engine already applied its own config.
    fn note_set_statement(&mut self, sql: &str) {
        let tokens = match tokenize(sql) {
            Ok(tokens) => tokens,
            Err(_) => return,
        };
        let mut cursor = TokCursor::new(tokens);
        if !cursor.eat_kw("set") {
            return;
        }
        cursor.eat_kw("local");
        cursor.eat_kw("session");
        let name = match cursor.ident() {
            Ok(name) => name.to_ascii_lowercase(),
            Err(_) => return,
        };
        let value = if cursor.eat_symbol("=") || cursor.eat_kw("to") {
            match cursor.next() {
                Some(Tok::Str(s)) => Some(s),
                Some(Tok::Ident(w)) => Some(w),
                Some(Tok::Number(n)) => Some(n),
                _ => None,
            }
        } else {
            None
        };
        if let Some(value) = value {
            self.settings.insert(name, value);
        }
    }

    fn execute_prepared(
        &mut self,
        shared: &Shared,
        prepared: &Prepared,
        params: &[Value],
    ) -> std::result::Result<CachedOutcome, PgError> {
        match &prepared.kind {
            Kind::Empty => Ok(CachedOutcome {
                result: QueryResult::default(),
                tag: String::new(),
            }),
            Kind::Sql(stmt) => {
                // BEGIN inside our implicit extended-batch transaction
                // converts it to an explicit transaction.
                if matches!(**stmt, Statement::Begin { .. }) && self.implicit_txn {
                    self.implicit_txn = false;
                    return Ok(CachedOutcome {
                        result: QueryResult {
                            message: "BEGIN".to_string(),
                            ..Default::default()
                        },
                        tag: "BEGIN".to_string(),
                    });
                }
                let result = self.execute_sql(shared, &prepared.sql, params)?;
                let tag = command_tag(&prepared.sql, &result);
                Ok(CachedOutcome { result, tag })
            }
            Kind::Catalog(query) => {
                if self.txn_failed && self.in_explicit_txn() {
                    return Err(PgError::new(
                        "25P02",
                        "current transaction is aborted, commands ignored until end of transaction block",
                    ));
                }
                shared.metrics.query();
                if !self.session.in_transaction() {
                    shared.consensus_read_barrier().map_err(PgError::from)?;
                }
                let result =
                    execute_catalog_query(shared, query, params, &self.username, &self.settings)?;
                let tag = format!("SELECT {}", result.rows.len());
                Ok(CachedOutcome { result, tag })
            }
            Kind::Scalar(items) => {
                if self.txn_failed && self.in_explicit_txn() {
                    return Err(PgError::new(
                        "25P02",
                        "current transaction is aborted, commands ignored until end of transaction block",
                    ));
                }
                shared.metrics.query();
                if !self.session.in_transaction() {
                    shared.consensus_read_barrier().map_err(PgError::from)?;
                }
                let result = self.execute_scalar(items, params)?;
                let tag = format!("SELECT {}", result.rows.len());
                Ok(CachedOutcome { result, tag })
            }
            Kind::Listen(channel) => {
                self.check_not_failed_txn()?;
                let op = ListenOp::Listen(channel.clone());
                if self.session.in_transaction() {
                    self.pending_listen_ops.push(op);
                } else {
                    self.apply_listen_op(op);
                }
                Ok(CachedOutcome {
                    result: QueryResult::default(),
                    tag: "LISTEN".to_string(),
                })
            }
            Kind::Unlisten(channel) => {
                self.check_not_failed_txn()?;
                let op = ListenOp::Unlisten(channel.clone());
                if self.session.in_transaction() {
                    self.pending_listen_ops.push(op);
                } else {
                    self.apply_listen_op(op);
                }
                Ok(CachedOutcome {
                    result: QueryResult::default(),
                    tag: "UNLISTEN".to_string(),
                })
            }
            Kind::Notify { channel, payload } => {
                self.check_not_failed_txn()?;
                self.queue_or_publish(Notification {
                    pid: self.pid,
                    channel: channel.clone(),
                    payload: payload.clone(),
                });
                Ok(CachedOutcome {
                    result: QueryResult::default(),
                    tag: "NOTIFY".to_string(),
                })
            }
            Kind::Deallocate(name) => {
                self.check_not_failed_txn()?;
                match name {
                    None => self.statements.clear(),
                    Some(name) => {
                        if self.statements.remove(name).is_none() {
                            // Fall back to SQL-level PREPAREd statements.
                            let sql = format!("DEALLOCATE \"{}\"", name.replace('"', "\"\""));
                            self.execute_sql(shared, &sql, &[])?;
                        }
                    }
                }
                Ok(CachedOutcome {
                    result: QueryResult::default(),
                    tag: "DEALLOCATE".to_string(),
                })
            }
            Kind::DiscardAll => {
                if self.in_explicit_txn() {
                    return Err(PgError::new(
                        "25001",
                        "DISCARD ALL cannot run inside a transaction block",
                    ));
                }
                self.statements.clear();
                self.portals.clear();
                self.apply_listen_op(ListenOp::Unlisten(None));
                self.pending_notifies.clear();
                self.pending_listen_ops.clear();
                self.settings = default_settings(&self.database);
                Ok(CachedOutcome {
                    result: QueryResult::default(),
                    tag: "DISCARD ALL".to_string(),
                })
            }
            Kind::Reset(name) => {
                self.check_not_failed_txn()?;
                let defaults = default_settings(&self.database);
                match name {
                    None => self.settings = defaults,
                    Some(name) => {
                        let key = name.to_ascii_lowercase();
                        match defaults.get(&key) {
                            Some(value) => {
                                self.settings.insert(key, value.clone());
                            }
                            None => {
                                return Err(PgError::new(
                                    "42704",
                                    format!("unrecognized configuration parameter \"{name}\""),
                                ))
                            }
                        }
                    }
                }
                Ok(CachedOutcome {
                    result: QueryResult::default(),
                    tag: "RESET".to_string(),
                })
            }
            Kind::Copy(_) => Err(PgError::unsupported(
                "COPY is executed through the copy sub-protocol, not as a cached portal result",
            )),
        }
    }

    fn check_not_failed_txn(&self) -> std::result::Result<(), PgError> {
        if self.txn_failed && self.in_explicit_txn() {
            Err(PgError::new(
                "25P02",
                "current transaction is aborted, commands ignored until end of transaction block",
            ))
        } else {
            Ok(())
        }
    }

    fn execute_scalar(
        &mut self,
        items: &[ScalarItem],
        params: &[Value],
    ) -> std::result::Result<QueryResult, PgError> {
        // pg_listening_channels() is set-returning: sole projection.
        if items.len() == 1 {
            if let ScalarItem::Func { name, alias, .. } = &items[0] {
                if name == "pg_listening_channels" {
                    let mut channels: Vec<String> = self.listen_channels.iter().cloned().collect();
                    channels.sort();
                    return Ok(QueryResult {
                        columns: vec![alias
                            .clone()
                            .unwrap_or_else(|| "pg_listening_channels".to_string())],
                        rows_affected: channels.len() as u64,
                        rows: channels.into_iter().map(|c| vec![Value::Text(c)]).collect(),
                        message: String::new(),
                    });
                }
            }
        }
        let mut columns = Vec::new();
        let mut row = Vec::new();
        for item in items {
            columns.push(scalar_column_desc(item).name);
            row.push(self.scalar_value(item, params)?);
        }
        Ok(QueryResult {
            columns,
            rows: vec![row],
            rows_affected: 1,
            message: String::new(),
        })
    }

    fn scalar_arg_text(
        &self,
        arg: &ScalarArg,
        params: &[Value],
    ) -> std::result::Result<String, PgError> {
        Ok(match arg {
            ScalarArg::Str(s) => s.clone(),
            ScalarArg::Number(n) => n.clone(),
            ScalarArg::Bool(b) => b.to_string(),
            ScalarArg::Param(n) => match params.get(n - 1) {
                Some(Value::Null) | None => {
                    return Err(PgError::new(
                        "22004",
                        "null value not allowed in this function argument",
                    ))
                }
                Some(v) => pg_text(v),
            },
        })
    }

    fn scalar_value(
        &mut self,
        item: &ScalarItem,
        params: &[Value],
    ) -> std::result::Result<Value, PgError> {
        match item {
            ScalarItem::Literal(value, _) => Ok(value.clone()),
            ScalarItem::Param(n, _) => Ok(params.get(n - 1).cloned().unwrap_or(Value::Null)),
            ScalarItem::Func { name, args, .. } => {
                let arg = |i: usize| -> std::result::Result<String, PgError> {
                    match args.get(i) {
                        Some(arg) => self.scalar_arg_text(arg, params),
                        None => Err(PgError::syntax(format!(
                            "function {name} called with too few arguments"
                        ))),
                    }
                };
                Ok(match name.as_str() {
                    "version" => Value::Text(
                        "PostgreSQL 15.0 (VAZI pg-compat) - Vazi DB, not PostgreSQL".to_string(),
                    ),
                    "current_database" => Value::Text(self.database.clone()),
                    "current_schema" => Value::Text("public".to_string()),
                    "current_user" | "session_user" | "user" => Value::Text(self.username.clone()),
                    "pg_backend_pid" => Value::Int32(self.pid),
                    "pg_is_in_recovery" => Value::Bool(false),
                    "current_setting" => {
                        let setting = arg(0)?.to_ascii_lowercase();
                        let missing_ok = args
                            .get(1)
                            .map(|a| self.scalar_arg_text(a, params))
                            .transpose()?
                            .map(|s| s == "true" || s == "t")
                            .unwrap_or(false);
                        match self.settings.get(&setting) {
                            Some(value) => Value::Text(value.clone()),
                            None if missing_ok => Value::Null,
                            None => {
                                return Err(PgError::new(
                                    "42704",
                                    format!("unrecognized configuration parameter \"{setting}\""),
                                ))
                            }
                        }
                    }
                    "set_config" => {
                        let setting = arg(0)?.to_ascii_lowercase();
                        let value = arg(1)?;
                        // is_local (3rd arg) is accepted; the change
                        // is session-scoped either way (documented).
                        self.settings.insert(setting, value.clone());
                        Value::Text(value)
                    }
                    "pg_notify" => {
                        let channel = truncate_ident(&arg(0)?);
                        let payload = if args.len() > 1 {
                            arg(1)?
                        } else {
                            String::new()
                        };
                        if payload.len() >= 8000 {
                            return Err(PgError::new(
                                "22023",
                                "payload string too long (must be under 8000 bytes)",
                            ));
                        }
                        self.queue_or_publish(Notification {
                            pid: self.pid,
                            channel,
                            payload,
                        });
                        Value::Text(String::new()) // void
                    }
                    "now"
                    | "clock_timestamp"
                    | "statement_timestamp"
                    | "transaction_timestamp"
                    | "current_timestamp" => {
                        let micros = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|d| d.as_micros() as i64)
                            .unwrap_or(0);
                        Value::Timestamptz(Timestamptz {
                            micros_utc: micros,
                            offset_minutes: 0,
                        })
                    }
                    "current_date" => {
                        let days = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|d| (d.as_secs() / 86_400) as i32)
                            .unwrap_or(0);
                        Value::Date(Date(days))
                    }
                    "pg_postmaster_start_time" => {
                        let micros = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|d| d.as_micros() as i64)
                            .unwrap_or(0)
                            - self.started_at.elapsed().as_micros() as i64;
                        Value::Timestamptz(Timestamptz {
                            micros_utc: micros,
                            offset_minutes: 0,
                        })
                    }
                    other => {
                        return Err(PgError::unsupported(format!(
                            "function {other} is not supported by the VAZI PG frontend"
                        )))
                    }
                })
            }
        }
    }
}

fn command_tag(sql: &str, result: &QueryResult) -> String {
    let words: Vec<String> = sql
        .split_whitespace()
        .take(3)
        .map(|w| {
            w.trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                .to_ascii_uppercase()
        })
        .collect();
    let first = words.first().map(|s| s.as_str()).unwrap_or("");
    let second = words.get(1).map(|s| s.as_str()).unwrap_or("");
    match first {
        "SELECT" | "WITH" | "VALUES" | "TABLE" => format!("SELECT {}", result.rows.len()),
        "INSERT" => format!("INSERT 0 {}", result.rows_affected),
        "UPDATE" => format!("UPDATE {}", result.rows_affected),
        "DELETE" => format!("DELETE {}", result.rows_affected),
        "COPY" => format!("COPY {}", result.rows_affected),
        "CREATE" | "DROP" | "ALTER" => {
            // CREATE [UNIQUE] INDEX / CREATE TABLE / DROP TABLE ...
            let object = if second == "UNIQUE" {
                words.get(2).map(|s| s.as_str()).unwrap_or("")
            } else {
                second
            };
            if object.is_empty() {
                first.to_string()
            } else {
                format!("{first} {object}")
            }
        }
        "BEGIN" | "COMMIT" | "ROLLBACK" | "SAVEPOINT" | "RELEASE" | "SET" | "RESET" | "LISTEN"
        | "UNLISTEN" | "NOTIFY" | "VACUUM" | "ANALYZE" | "EXPLAIN" | "SHOW" | "GRANT"
        | "REVOKE" | "PREPARE" | "DEALLOCATE" | "DECLARE" | "FETCH" | "CLOSE" | "DISCARD" => {
            // A doomed COMMIT reports ROLLBACK; a ROLLBACK TO
            // SAVEPOINT reports ROLLBACK.
            if result.message.starts_with("ROLLBACK") {
                "ROLLBACK".to_string()
            } else if first == "FETCH" {
                format!("FETCH {}", result.rows.len())
            } else {
                first.to_string()
            }
        }
        "EXECUTE" => {
            if result.columns.is_empty() {
                format!("EXECUTE {}", result.rows_affected)
            } else {
                format!("SELECT {}", result.rows.len())
            }
        }
        _ => {
            if !result.columns.is_empty() {
                format!("SELECT {}", result.rows.len())
            } else if result.message.is_empty() {
                first.to_string()
            } else {
                result
                    .message
                    .split('(')
                    .next()
                    .unwrap_or(&result.message)
                    .trim()
                    .to_string()
            }
        }
    }
}

// ---------------------------------------------------------------------------
// COPY TO STDOUT / FROM STDIN
// ---------------------------------------------------------------------------

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Resolve COPY target columns against the catalog.
fn copy_columns(shared: &Shared, spec: &CopySpec) -> std::result::Result<Vec<ColInfo>, PgError> {
    let view = catalog_view(shared);
    let table = view.table(&spec.table).ok_or_else(|| {
        PgError::new(
            "42P01",
            format!("relation \"{}\" does not exist", spec.table),
        )
    })?;
    match &spec.columns {
        Some(names) => names
            .iter()
            .map(|name| {
                table.column(name).cloned().ok_or_else(|| {
                    PgError::new(
                        "42703",
                        format!(
                            "column \"{name}\" of relation \"{}\" does not exist",
                            spec.table
                        ),
                    )
                })
            })
            .collect(),
        None => Ok(table.active_columns().into_iter().cloned().collect()),
    }
}

fn copy_escape_text(value: &str, delimiter: char) -> String {
    let mut out = String::with_capacity(value.len());
    for c in value.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\u{0008}' => out.push_str("\\b"),
            '\u{000c}' => out.push_str("\\f"),
            '\u{000b}' => out.push_str("\\v"),
            other if other == delimiter => {
                out.push('\\');
                out.push(other);
            }
            other => out.push(other),
        }
    }
    out
}

fn copy_unescape_text(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut chars = value.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('b') => out.push('\u{0008}'),
            Some('f') => out.push('\u{000c}'),
            Some('v') => out.push('\u{000b}'),
            Some(other) => out.push(other),
            None => out.push('\\'),
        }
    }
    out
}

/// Split a COPY text line on unescaped delimiters (escape sequences
/// are kept intact for copy_unescape_text).
fn split_copy_text_line(line: &str, delimiter: char) -> Vec<String> {
    let mut fields = Vec::new();
    let mut current = String::new();
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\\' {
            current.push(c);
            if let Some(next) = chars.next() {
                current.push(next);
            }
        } else if c == delimiter {
            fields.push(std::mem::take(&mut current));
        } else {
            current.push(c);
        }
    }
    fields.push(current);
    fields
}

fn copy_format_row(spec: &CopySpec, row: &[Value]) -> String {
    let null_marker = spec.null_string.clone().unwrap_or_else(|| {
        if spec.csv {
            String::new()
        } else {
            "\\N".to_string()
        }
    });
    let cells: Vec<String> = row
        .iter()
        .map(|value| {
            if *value == Value::Null {
                return null_marker.clone();
            }
            let text = pg_text(value);
            if spec.csv {
                let needs_quote = text.is_empty()
                    || text.contains(spec.delimiter)
                    || text.contains(spec.quote)
                    || text.contains('\n')
                    || text.contains('\r');
                if needs_quote {
                    format!(
                        "{}{}{}",
                        spec.quote,
                        text.replace(spec.quote, &format!("{}{}", spec.quote, spec.quote)),
                        spec.quote
                    )
                } else {
                    text
                }
            } else {
                copy_escape_text(&text, spec.delimiter)
            }
        })
        .collect();
    cells.join(&spec.delimiter.to_string())
}

/// Parse CSV records (quote-aware, embedded newlines allowed).
/// Returns rows of (field, was_quoted).
fn parse_csv_records(
    data: &str,
    delimiter: char,
    quote: char,
) -> std::result::Result<Vec<Vec<(String, bool)>>, PgError> {
    let chars: Vec<char> = data.chars().collect();
    let mut records = Vec::new();
    let mut record: Vec<(String, bool)> = Vec::new();
    let mut field = String::new();
    let mut quoted = false;
    let mut in_quotes = false;
    let mut i = 0;
    let mut field_started = false;
    while i < chars.len() {
        let c = chars[i];
        if in_quotes {
            if c == quote {
                if chars.get(i + 1) == Some(&quote) {
                    field.push(quote);
                    i += 2;
                } else {
                    in_quotes = false;
                    i += 1;
                }
            } else {
                field.push(c);
                i += 1;
            }
            continue;
        }
        if c == quote && !field_started {
            in_quotes = true;
            quoted = true;
            field_started = true;
            i += 1;
        } else if c == delimiter {
            record.push((std::mem::take(&mut field), quoted));
            quoted = false;
            field_started = false;
            i += 1;
        } else if c == '\n' || c == '\r' {
            if c == '\r' && chars.get(i + 1) == Some(&'\n') {
                i += 1;
            }
            record.push((std::mem::take(&mut field), quoted));
            quoted = false;
            field_started = false;
            records.push(std::mem::take(&mut record));
            i += 1;
        } else {
            field.push(c);
            field_started = true;
            i += 1;
        }
    }
    if in_quotes {
        return Err(PgError::new(
            "22P04",
            "unterminated CSV quoted field in COPY data",
        ));
    }
    if field_started || !record.is_empty() {
        record.push((field, quoted));
        records.push(record);
    }
    Ok(records)
}

/// Convert COPY input data to typed rows. Any error aborts the whole
/// COPY before anything is inserted.
fn copy_parse_input(
    spec: &CopySpec,
    columns: &[ColInfo],
    data: &[u8],
) -> std::result::Result<Vec<Vec<Value>>, PgError> {
    let text = String::from_utf8_lossy(data).into_owned();
    let null_marker = spec.null_string.clone().unwrap_or_else(|| {
        if spec.csv {
            String::new()
        } else {
            "\\N".to_string()
        }
    });
    let mut raw_rows: Vec<Vec<Option<String>>> = Vec::new();
    if spec.csv {
        let mut records = parse_csv_records(&text, spec.delimiter, spec.quote)?;
        if spec.header && !records.is_empty() {
            records.remove(0);
        }
        for record in records {
            if record.len() == 1 && record[0].0.is_empty() && !record[0].1 {
                continue; // blank line
            }
            raw_rows.push(
                record
                    .into_iter()
                    .map(|(field, quoted)| {
                        if !quoted && field == null_marker {
                            None
                        } else {
                            Some(field)
                        }
                    })
                    .collect(),
            );
        }
    } else {
        let mut lines = text.lines();
        if spec.header {
            lines.next();
        }
        for line in lines {
            if line == "\\." {
                break; // end-of-data marker
            }
            if line.is_empty() {
                continue;
            }
            raw_rows.push(
                split_copy_text_line(line, spec.delimiter)
                    .into_iter()
                    .map(|field| {
                        if field == null_marker {
                            None
                        } else {
                            Some(copy_unescape_text(&field))
                        }
                    })
                    .collect(),
            );
        }
    }
    let mut rows = Vec::with_capacity(raw_rows.len());
    for (line_no, raw) in raw_rows.iter().enumerate() {
        if raw.len() != columns.len() {
            return Err(PgError::new(
                "22P04",
                format!(
                    "missing data for column \"{}\" in COPY data line {}: expected {} fields, got {}",
                    columns.get(raw.len()).map(|c| c.name.as_str()).unwrap_or("?"),
                    line_no + 1,
                    columns.len(),
                    raw.len()
                ),
            ));
        }
        let mut row = Vec::with_capacity(columns.len());
        for (col, field) in columns.iter().zip(raw) {
            match field {
                None => row.push(Value::Null),
                Some(text) => row.push(decode_text_param(col.oid, text).map_err(|mut e| {
                    e.message = format!(
                        "{} (COPY data line {}, column {})",
                        e.message,
                        line_no + 1,
                        col.name
                    );
                    e
                })?),
            }
        }
        rows.push(row);
    }
    Ok(rows)
}

impl Conn {
    /// Run COPY TO STDOUT: materialise first so errors precede
    /// CopyOutResponse, then stream CopyData rows.
    fn execute_copy_out(
        &mut self,
        shared: &Shared,
        stream: &mut PgStream,
        spec: &CopySpec,
    ) -> FlowResult<()> {
        let (columns, rows) = if let Some(query) = &spec.query {
            let prepared =
                prepare_statement(shared, self.role, query, Vec::new()).map_err(Flow::Pg)?;
            let outcome = self
                .execute_prepared(shared, &prepared, &[])
                .map_err(Flow::Pg)?;
            (outcome.result.columns.clone(), outcome.result.rows)
        } else {
            let columns = copy_columns(shared, spec).map_err(Flow::Pg)?;
            let select_sql = format!(
                "SELECT {} FROM {}",
                columns
                    .iter()
                    .map(|c| quote_ident(&c.name))
                    .collect::<Vec<_>>()
                    .join(", "),
                quote_ident(&spec.table)
            );
            let result = self
                .execute_sql(shared, &select_sql, &[])
                .map_err(Flow::Pg)?;
            (
                columns.iter().map(|c| c.name.clone()).collect(),
                result.rows,
            )
        };
        // CopyOutResponse
        let mut payload = vec![0u8]; // overall format: text
        payload.extend_from_slice(&(columns.len() as i16).to_be_bytes());
        for _ in &columns {
            payload.extend_from_slice(&0i16.to_be_bytes());
        }
        stream.send(b'H', &payload);
        if spec.header {
            let header_row: Vec<Value> = columns.iter().map(|c| Value::Text(c.clone())).collect();
            let mut line = copy_format_row(spec, &header_row);
            line.push('\n');
            stream.send(b'd', line.as_bytes());
        }
        let count = rows.len();
        let mut batch = String::new();
        for row in &rows {
            batch.push_str(&copy_format_row(spec, row));
            batch.push('\n');
            if batch.len() >= 65_536 {
                stream.send(b'd', batch.as_bytes());
                batch.clear();
                stream.flush()?;
            }
        }
        if !batch.is_empty() {
            stream.send(b'd', batch.as_bytes());
        }
        stream.send(b'c', &[]); // CopyDone
        let mut tag = Vec::new();
        push_cstring(&mut tag, &format!("COPY {count}"));
        stream.send(b'C', &tag);
        Ok(())
    }

    /// Run COPY FROM STDIN: send CopyInResponse, accumulate
    /// CopyData until CopyDone/CopyFail, then insert atomically
    /// (implicit/explicit transaction, or a wrapping transaction in
    /// autocommit simple-query mode).
    fn execute_copy_in(
        &mut self,
        shared: &Shared,
        stream: &mut PgStream,
        spec: &CopySpec,
    ) -> FlowResult<()> {
        let columns = copy_columns(shared, spec).map_err(Flow::Pg)?;
        // CopyInResponse
        let mut payload = vec![0u8];
        payload.extend_from_slice(&(columns.len() as i16).to_be_bytes());
        for _ in &columns {
            payload.extend_from_slice(&0i16.to_be_bytes());
        }
        stream.send(b'G', &payload);
        stream.flush()?;

        let mut data: Vec<u8> = Vec::new();
        let mut last_data_at = Instant::now();
        let fail_message = loop {
            match stream.read_message()? {
                ReadOutcome::Message(b'd', payload) => {
                    last_data_at = Instant::now();
                    if data.len() + payload.len() > MAX_COPY_BYTES {
                        return Err(Flow::Pg(PgError::new(
                            "54000",
                            "COPY data exceeds the VAZI PG frontend limit",
                        )));
                    }
                    data.extend_from_slice(&payload);
                }
                ReadOutcome::Message(b'c', _) => break None,
                ReadOutcome::Message(b'f', payload) => break Some(cstring(&payload)),
                ReadOutcome::Message(b'X', _) => {
                    return Err(Flow::Fatal(VaziError::new(
                        ErrorCode::ProtocolError,
                        "client terminated during COPY",
                    )))
                }
                ReadOutcome::Message(kind, _) => {
                    return Err(Flow::Pg(PgError::protocol(format!(
                        "unexpected message {:?} during COPY FROM STDIN",
                        kind as char
                    ))))
                }
                ReadOutcome::Eof => {
                    return Err(Flow::Fatal(VaziError::new(
                        ErrorCode::ProtocolError,
                        "client disconnected during COPY",
                    )))
                }
                ReadOutcome::Timeout => {
                    // Poll timeouts (LISTEN) retry; the configured
                    // idle timeout still bounds a stalled COPY.
                    if shared
                        .config
                        .read_timeout()
                        .map(|timeout| last_data_at.elapsed() >= timeout)
                        .unwrap_or(false)
                    {
                        return Err(Flow::Fatal(VaziError::new(
                            ErrorCode::Io,
                            "PG connection idle read timeout during COPY",
                        )));
                    }
                    continue;
                }
            }
        };
        if let Some(message) = fail_message {
            return Err(Flow::Pg(PgError::new(
                "57014",
                format!("COPY from stdin failed: {message}"),
            )));
        }

        let rows = copy_parse_input(spec, &columns, &data).map_err(Flow::Pg)?;
        let count = rows.len();

        // Atomic insert: wrap in a transaction when in autocommit.
        // Routed, so in consensus mode the chunk inserts buffer
        // and COMMIT proposes them as one atomic Raft batch.
        let wrap_txn = !self.session.in_transaction();
        if wrap_txn {
            shared
                .execute_routed(&mut self.session, &mut self.router, "BEGIN", &[])
                .map_err(|e| Flow::Pg(PgError::from(e)))?;
        }
        let insert_result = (|| -> std::result::Result<(), PgError> {
            let column_list = columns
                .iter()
                .map(|c| quote_ident(&c.name))
                .collect::<Vec<_>>()
                .join(", ");
            let mut chunk_start = 0;
            while chunk_start < rows.len() {
                let max_rows = (5000 / columns.len().max(1)).clamp(1, 1000);
                let chunk = &rows[chunk_start..(chunk_start + max_rows).min(rows.len())];
                let mut params: Vec<Value> = Vec::with_capacity(chunk.len() * columns.len());
                let mut tuples = Vec::with_capacity(chunk.len());
                for row in chunk {
                    let placeholders: Vec<String> = (0..columns.len())
                        .map(|i| format!("${}", params.len() + i + 1))
                        .collect();
                    tuples.push(format!("({})", placeholders.join(", ")));
                    params.extend(row.iter().cloned());
                }
                let sql = format!(
                    "INSERT INTO {} ({}) VALUES {}",
                    quote_ident(&spec.table),
                    column_list,
                    tuples.join(", ")
                );
                self.execute_sql(shared, &sql, &params)?;
                chunk_start += chunk.len();
            }
            Ok(())
        })();
        match insert_result {
            Ok(()) => {
                if wrap_txn {
                    let was_in_txn = true;
                    let result = shared
                        .execute_routed(&mut self.session, &mut self.router, "COMMIT", &[])
                        .map_err(|e| Flow::Pg(PgError::from(e)))?;
                    self.after_sql_success("COMMIT", &result, was_in_txn);
                }
                let mut tag = Vec::new();
                push_cstring(&mut tag, &format!("COPY {count}"));
                stream.send(b'C', &tag);
                Ok(())
            }
            Err(error) => {
                if wrap_txn {
                    let _ =
                        shared.execute_routed(&mut self.session, &mut self.router, "ROLLBACK", &[]);
                    self.pending_notifies.clear();
                    self.pending_listen_ops.clear();
                    self.txn_failed = false;
                } else if self.in_explicit_txn() {
                    self.txn_failed = true;
                }
                Err(Flow::Pg(error))
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Describe / Execute
// ---------------------------------------------------------------------------

impl Conn {
    /// RowDescription for Describe-statement. SELECT-like statements
    /// are probed with NULL parameters inside a savepoint (when in a
    /// transaction) so Describe has no side effects and cannot doom
    /// the transaction; volatile statements are never probed.
    /// DML/DDL are never executed: RETURNING columns are derived
    /// from the catalog, everything else is NoData.
    fn describe_statement(
        &mut self,
        shared: &Shared,
        prepared: &Prepared,
    ) -> std::result::Result<Option<Vec<ColDesc>>, PgError> {
        match &prepared.kind {
            Kind::Catalog(query) => Ok(Some(catalog_query_columns(
                shared,
                query,
                &self.username,
                &self.settings,
            )?)),
            Kind::Scalar(items) => Ok(Some(items.iter().map(scalar_column_desc).collect())),
            Kind::Sql(_) if prepared.is_select_like() => {
                // Sharded SELECT: the local catalog does not hold
                // the table and a NULL-parameter probe cannot
                // route by shard key, so derive column names from
                // the shard registry (types reported as text).
                if let Some(columns) = shared.shard_describe_columns(&prepared.sql) {
                    return Ok(Some(
                        columns
                            .into_iter()
                            .map(|(name, ty)| {
                                let oid = ty
                                    .as_deref()
                                    .map(|display| type_info_from_display(display).0)
                                    .unwrap_or(25);
                                ColDesc::text(name, oid)
                            })
                            .collect(),
                    ));
                }
                if contains_volatile(&prepared.sql) {
                    return Ok(derive_row_desc(shared, prepared));
                }
                match self.probe_select(shared, prepared) {
                    Ok(columns) => Ok(Some(columns)),
                    Err(error) => match derive_row_desc(shared, prepared) {
                        Some(columns) => Ok(Some(columns)),
                        None => Err(error),
                    },
                }
            }
            Kind::Sql(_) if prepared.returns_rows() => Ok(derive_row_desc(shared, prepared)),
            _ => Ok(None),
        }
    }

    fn probe_select(
        &mut self,
        shared: &Shared,
        prepared: &Prepared,
    ) -> std::result::Result<Vec<ColDesc>, PgError> {
        let null_params = vec![Value::Null; prepared.param_count];
        let derived = derive_row_desc(shared, prepared);
        let result = if self.session.in_transaction() {
            self.probe_counter += 1;
            let savepoint = format!("vazi_pg_probe_{}_{}", self.conn_id, self.probe_counter);
            self.session
                .execute(&format!("SAVEPOINT {savepoint}"), &[])
                .map_err(PgError::from)?;
            let probe = self.execute_sql(shared, &prepared.sql, &null_params);
            match &probe {
                Ok(_) => {
                    let _ = self.session.execute(&format!("RELEASE {savepoint}"), &[]);
                }
                Err(_) => {
                    let _ = self
                        .session
                        .execute(&format!("ROLLBACK TO SAVEPOINT {savepoint}"), &[]);
                    let _ = self.session.execute(&format!("RELEASE {savepoint}"), &[]);
                    // The probe error doomed then un-doomed the txn.
                    self.txn_failed = false;
                }
            }
            probe?
        } else {
            self.execute_sql(shared, &prepared.sql, &null_params)?
        };
        let mut columns = describe_result(&result, &[]);
        // Merge catalog-derived types where the probe saw only NULLs
        // (reported as text) or expression columns.
        if let Some(derived) = derived {
            if derived.len() == columns.len() {
                for (column, derived_col) in columns.iter_mut().zip(derived) {
                    if column.oid == 25 && derived_col.oid != 25 {
                        column.oid = derived_col.oid;
                        column.typlen = derived_col.typlen;
                        column.typmod = derived_col.typmod;
                    }
                }
            }
        }
        Ok(columns)
    }

    /// Ensure a portal's outcome is materialised (executing at most
    /// once), for Describe-portal and Execute.
    fn materialise_portal(
        &mut self,
        shared: &Shared,
        portal_name: &str,
    ) -> std::result::Result<(), PgError> {
        let needs_run = self
            .portals
            .get(portal_name)
            .map(|p| p.cached.is_none())
            .unwrap_or(false);
        if !needs_run {
            return Ok(());
        }
        let (prepared, params) = {
            let portal = self.portals.get(portal_name).unwrap();
            (portal.prepared.clone(), portal.params.clone())
        };
        let outcome = self.execute_prepared(shared, &prepared, &params);
        if let Some(portal) = self.portals.get_mut(portal_name) {
            portal.cached = Some(outcome);
        }
        Ok(())
    }

    fn describe_portal(
        &mut self,
        shared: &Shared,
        stream: &mut PgStream,
        portal_name: &str,
    ) -> FlowResult<()> {
        let prepared = match self.portals.get(portal_name) {
            Some(portal) => portal.prepared.clone(),
            None => {
                return Err(Flow::Pg(PgError::new(
                    "34000",
                    format!("portal \"{portal_name}\" does not exist"),
                )))
            }
        };
        // COPY / LISTEN / NOTIFY / empty / DML-without-RETURNING /
        // DDL / transaction control: NoData, never executed here.
        let describe_only = matches!(
            prepared.kind,
            Kind::Copy(_)
                | Kind::Listen(_)
                | Kind::Unlisten(_)
                | Kind::Notify { .. }
                | Kind::Empty
                | Kind::Deallocate(_)
                | Kind::DiscardAll
                | Kind::Reset(_)
        ) || (matches!(prepared.kind, Kind::Sql(_))
            && !prepared.returns_rows());
        if describe_only {
            stream.send(b'n', &[]);
            return Ok(());
        }
        // DML ... RETURNING: derive if possible so Describe does not
        // execute the write early; otherwise execute-and-cache.
        if matches!(prepared.kind, Kind::Sql(_))
            && !prepared.is_select_like()
            && prepared.returns_rows()
        {
            if let Some(mut columns) = derive_row_desc(shared, &prepared) {
                let formats = self
                    .portals
                    .get(portal_name)
                    .map(|p| p.result_formats.clone())
                    .unwrap_or_default();
                apply_formats(&mut columns, &formats);
                if let Some(portal) = self.portals.get_mut(portal_name) {
                    portal.row_desc = Some(columns.clone());
                }
                send_row_description(stream, &columns);
                return Ok(());
            }
        }
        if contains_volatile(&prepared.sql) && prepared.is_select_like() {
            match derive_row_desc(shared, &prepared) {
                Some(mut columns) => {
                    let formats = self
                        .portals
                        .get(portal_name)
                        .map(|p| p.result_formats.clone())
                        .unwrap_or_default();
                    apply_formats(&mut columns, &formats);
                    if let Some(portal) = self.portals.get_mut(portal_name) {
                        portal.row_desc = Some(columns.clone());
                    }
                    send_row_description(stream, &columns);
                }
                None => stream.send(b'n', &[]),
            }
            return Ok(());
        }
        // Select-like / catalog / scalar: execute-and-cache so the
        // description is exact and Execute streams the same rows.
        self.materialise_portal(shared, portal_name)
            .map_err(Flow::Pg)?;
        let portal = self.portals.get_mut(portal_name).unwrap();
        match &portal.cached {
            Some(Ok(outcome)) => {
                if outcome.result.columns.is_empty() {
                    stream.send(b'n', &[]);
                } else {
                    let mut columns =
                        describe_result(&outcome.result, &portal.result_formats.clone());
                    // Prefer catalog-derived OIDs for all-NULL columns.
                    if let Some(derived) = derive_row_desc(shared, &prepared) {
                        if derived.len() == columns.len() {
                            for (i, (column, derived_col)) in
                                columns.iter_mut().zip(derived.iter()).enumerate()
                            {
                                if column.oid == 25 && derived_col.oid != 25 {
                                    column.oid = derived_col.oid;
                                    column.typlen = derived_col.typlen;
                                    column.typmod = derived_col.typmod;
                                    column.format = if requested_format(&portal.result_formats, i)
                                        == 1
                                        && oid_binary_capable(column.oid)
                                    {
                                        1
                                    } else {
                                        column.format
                                    };
                                }
                            }
                        }
                    }
                    portal.row_desc = Some(columns.clone());
                    send_row_description(stream, &columns);
                }
                Ok(())
            }
            Some(Err(error)) => Err(Flow::Pg(error.clone())),
            None => unreachable!("materialised above"),
        }
    }

    fn execute_portal(
        &mut self,
        shared: &Shared,
        stream: &mut PgStream,
        portal_name: &str,
        max_rows: i32,
    ) -> FlowResult<()> {
        if max_rows < 0 {
            return Err(Flow::Pg(PgError::protocol(
                "Execute max-rows must not be negative",
            )));
        }
        let prepared = match self.portals.get(portal_name) {
            Some(portal) => portal.prepared.clone(),
            None => {
                return Err(Flow::Pg(PgError::new(
                    "34000",
                    format!("portal \"{portal_name}\" does not exist"),
                )))
            }
        };
        // COPY runs its sub-protocol directly (max-rows ignored, as
        // in PostgreSQL).
        if let Kind::Copy(spec) = &prepared.kind {
            let spec = (**spec).clone();
            self.check_not_failed_txn().map_err(Flow::Pg)?;
            if spec.to_stdout {
                return self.execute_copy_out(shared, stream, &spec);
            } else {
                return self.execute_copy_in(shared, stream, &spec);
            }
        }
        if matches!(prepared.kind, Kind::Empty) {
            stream.send(b'I', &[]); // EmptyQueryResponse
            return Ok(());
        }
        // Already-completed portal: no re-execution.
        if self
            .portals
            .get(portal_name)
            .map(|p| p.completed)
            .unwrap_or(false)
        {
            let tag = zero_tag(&prepared);
            let mut payload = Vec::new();
            push_cstring(&mut payload, &tag);
            stream.send(b'C', &payload);
            return Ok(());
        }
        self.materialise_portal(shared, portal_name)
            .map_err(Flow::Pg)?;
        let portal = self.portals.get_mut(portal_name).unwrap();
        let outcome = match &portal.cached {
            Some(Ok(outcome)) => outcome.clone(),
            Some(Err(error)) => return Err(Flow::Pg(error.clone())),
            None => unreachable!("materialised above"),
        };
        if let Some(warning) = outcome.result.message.strip_prefix("WARNING:") {
            send_notice(stream, "WARNING", warning.trim());
        }
        let columns = match &portal.row_desc {
            Some(desc) => desc.clone(),
            None => describe_result(&outcome.result, &portal.result_formats.clone()),
        };
        let total = outcome.result.rows.len();
        let start = portal.pos.min(total);
        let end = if max_rows == 0 {
            total
        } else {
            (start + max_rows as usize).min(total)
        };
        for row in &outcome.result.rows[start..end] {
            send_data_row(stream, row, &columns);
        }
        portal.pos = end;
        let completed = end >= total;
        if end < total {
            stream.send(b's', &[]); // PortalSuspended
        } else {
            portal.completed = true;
            let mut payload = Vec::new();
            push_cstring(&mut payload, &outcome.tag);
            stream.send(b'C', &payload);
        }
        let _ = portal;
        if completed && matches!(first_keyword(&prepared.sql).as_str(), "set" | "reset") {
            self.send_reported_settings(stream);
        }
        Ok(())
    }
}

fn zero_tag(prepared: &Prepared) -> String {
    let keyword = first_keyword(&prepared.sql);
    match keyword.as_str() {
        "insert" => "INSERT 0 0".to_string(),
        "update" => "UPDATE 0".to_string(),
        "delete" => "DELETE 0".to_string(),
        "copy" => "COPY 0".to_string(),
        _ => "SELECT 0".to_string(),
    }
}

fn send_notice(stream: &mut PgStream, severity: &str, message: &str) {
    let mut payload = Vec::new();
    for (field, value) in [
        (b'S', severity),
        (b'V', severity),
        (b'C', "01000"),
        (b'M', message),
    ] {
        payload.push(field);
        push_cstring(&mut payload, value);
    }
    payload.push(0);
    stream.send(b'N', &payload);
}

fn send_error(stream: &mut PgStream, severity: &str, error: &PgError) {
    let mut payload = Vec::new();
    for (field, value) in [
        (b'S', severity),
        (b'V', severity),
        (b'C', error.code),
        (b'M', error.message.as_str()),
    ] {
        payload.push(field);
        push_cstring(&mut payload, value);
    }
    payload.push(0);
    stream.send(b'E', &payload);
}

// ---------------------------------------------------------------------------
// Extended protocol handlers
// ---------------------------------------------------------------------------

impl Conn {
    /// Open the implicit transaction for an extended batch if needed.
    /// In consensus mode this starts a buffered transaction that
    /// proposes as one atomic batch at Sync; a barrier failure
    /// (no quorum) errors the batch instead of writing locally.
    fn begin_extended_batch(&mut self, shared: &Shared) -> FlowResult<()> {
        if shared.consensus_enabled()
            || shared.replication_enabled()
            || shared.shard_routing_enabled()
        {
            if !self.session.in_transaction() && !self.router.in_buffered_txn() {
                shared
                    .begin_implicit_batch(&mut self.session, &mut self.router)
                    .map_err(|e| Flow::Pg(PgError::from(e)))?;
                self.implicit_txn = true;
                self.batch_failed = false;
            }
            return Ok(());
        }
        if !self.session.in_transaction() && self.session.execute("BEGIN", &[]).is_ok() {
            self.implicit_txn = true;
            self.batch_failed = false;
        }
        Ok(())
    }

    /// Sync: commit/roll back the implicit batch transaction, then
    /// ReadyForQuery (notifications first).
    fn handle_sync(&mut self, shared: &Shared, stream: &mut PgStream) -> Result<()> {
        // A failed Raft commit of the implicit batch surfaces as
        // an ErrorResponse before ReadyForQuery, as a failed
        // COMMIT would in PostgreSQL.
        if let Err(error) = self.end_implicit_batch(shared) {
            send_error(stream, "ERROR", &error);
        }
        self.drain_notifications(stream);
        stream.send(b'Z', &[self.ready_status()]);
        stream.flush()
    }

    /// Commit/roll back the implicit extended-batch transaction
    /// without sending ReadyForQuery (Sync adds it; a following
    /// simple Query produces its own).
    fn end_implicit_batch(&mut self, shared: &Shared) -> std::result::Result<(), PgError> {
        self.skipping_to_sync = false;
        if self.implicit_txn {
            let failed = self.batch_failed;
            self.implicit_txn = false;
            self.batch_failed = false;
            if shared.consensus_enabled()
                || shared.replication_enabled()
                || shared.shard_routing_enabled()
            {
                // Commit = propose the buffered batch atomically
                // (consensus/replication) or commit the managed
                // local+shard transaction (shard routing);
                // failure is reported to the client at Sync.
                match shared.end_implicit_batch(&mut self.session, &mut self.router, failed) {
                    Ok(Some(result)) => {
                        let committed = !result.message.starts_with("ROLLBACK");
                        self.on_txn_ended(committed);
                    }
                    Ok(None) => {}
                    Err(e) => {
                        self.on_txn_ended(false);
                        return Err(PgError::from(e));
                    }
                }
            } else if self.session.in_transaction() {
                if failed {
                    let _ = self.session.execute("ROLLBACK", &[]);
                    self.on_txn_ended(false);
                } else {
                    match self.session.execute("COMMIT", &[]) {
                        Ok(result) => {
                            let committed = !result.message.starts_with("ROLLBACK");
                            self.on_txn_ended(committed);
                        }
                        Err(_) => {
                            let _ = self.session.execute("ROLLBACK", &[]);
                            self.on_txn_ended(false);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn drain_notifications(&mut self, stream: &mut PgStream) {
        let pending: Vec<Notification> = {
            let mut queue = self.notify_queue.lock().unwrap();
            queue.drain(..).collect()
        };
        for notification in pending {
            let mut payload = Vec::new();
            payload.extend_from_slice(&notification.pid.to_be_bytes());
            push_cstring(&mut payload, &notification.channel);
            push_cstring(&mut payload, &notification.payload);
            stream.send(b'A', &payload);
        }
    }

    fn handle_parse(
        &mut self,
        shared: &Shared,
        stream: &mut PgStream,
        payload: &[u8],
    ) -> FlowResult<()> {
        let mut reader = Reader::new(payload);
        let name = reader.cstring().map_err(Flow::Pg)?;
        let sql = reader.cstring().map_err(Flow::Pg)?;
        let type_count = reader.i16().map_err(Flow::Pg)?;
        if type_count < 0 {
            return Err(Flow::Pg(PgError::protocol(
                "negative parameter type count in Parse",
            )));
        }
        let mut declared_oids = Vec::new();
        for _ in 0..type_count {
            declared_oids.push(reader.u32().map_err(Flow::Pg)?);
        }
        if !name.is_empty() && self.statements.contains_key(&name) {
            return Err(Flow::Pg(PgError::new(
                "42P05",
                format!("prepared statement \"{name}\" already exists"),
            )));
        }
        if !self.statements.contains_key(&name) && self.statements.len() >= MAX_PG_STATEMENTS {
            return Err(Flow::Pg(PgError::new(
                "54000",
                format!(
                    "too many prepared statements on this connection (limit {MAX_PG_STATEMENTS}); CLOSE some first"
                ),
            )));
        }
        let prepared =
            prepare_statement(shared, self.role, &sql, declared_oids).map_err(Flow::Pg)?;
        self.statements.insert(name, prepared);
        stream.send(b'1', &[]); // ParseComplete
        Ok(())
    }

    fn handle_bind(
        &mut self,
        shared: &Shared,
        stream: &mut PgStream,
        payload: &[u8],
    ) -> FlowResult<()> {
        let mut reader = Reader::new(payload);
        let portal_name = reader.cstring().map_err(Flow::Pg)?;
        let statement_name = reader.cstring().map_err(Flow::Pg)?;
        let format_count = reader.i16().map_err(Flow::Pg)?;
        if format_count < 0 {
            return Err(Flow::Pg(PgError::protocol(
                "negative parameter format count in Bind",
            )));
        }
        let mut param_formats = Vec::new();
        for _ in 0..format_count {
            let format = reader.i16().map_err(Flow::Pg)?;
            if format != 0 && format != 1 {
                return Err(Flow::Pg(PgError::protocol(format!(
                    "invalid parameter format code {format}"
                ))));
            }
            param_formats.push(format);
        }
        let param_count = reader.i16().map_err(Flow::Pg)?;
        if param_count < 0 {
            return Err(Flow::Pg(PgError::protocol(
                "negative parameter count in Bind",
            )));
        }
        let mut raw_params: Vec<Option<Vec<u8>>> = Vec::new();
        for _ in 0..param_count {
            let len = reader.i32().map_err(Flow::Pg)?;
            if len < 0 {
                raw_params.push(None);
            } else {
                raw_params.push(Some(reader.bytes(len as usize).map_err(Flow::Pg)?.to_vec()));
            }
        }
        let result_format_count = reader.i16().map_err(Flow::Pg)?;
        if result_format_count < 0 {
            return Err(Flow::Pg(PgError::protocol(
                "negative result format count in Bind",
            )));
        }
        let mut result_formats = Vec::new();
        for _ in 0..result_format_count {
            let format = reader.i16().map_err(Flow::Pg)?;
            if format != 0 && format != 1 {
                return Err(Flow::Pg(PgError::protocol(format!(
                    "invalid result format code {format}"
                ))));
            }
            result_formats.push(format);
        }

        let prepared = match self.statements.get(&statement_name) {
            Some(prepared) => prepared.clone(),
            None => {
                return Err(Flow::Pg(PgError::new(
                    "26000",
                    format!("prepared statement \"{statement_name}\" does not exist"),
                )))
            }
        };
        if raw_params.len() != prepared.param_count {
            return Err(Flow::Pg(PgError::protocol(format!(
                "bind message supplies {} parameters, but prepared statement \"{statement_name}\" requires {}",
                raw_params.len(),
                prepared.param_count
            ))));
        }
        if !portal_name.is_empty() && self.portals.contains_key(&portal_name) {
            return Err(Flow::Pg(PgError::new(
                "42P03",
                format!("portal \"{portal_name}\" already exists"),
            )));
        }
        if !self.portals.contains_key(&portal_name) && self.portals.len() >= MAX_PG_PORTALS {
            return Err(Flow::Pg(PgError::new(
                "54000",
                format!(
                    "too many portals on this connection (limit {MAX_PG_PORTALS}); CLOSE some first"
                ),
            )));
        }
        let oids = resolve_param_oids(shared, &prepared);
        let mut params = Vec::with_capacity(raw_params.len());
        for (i, raw) in raw_params.iter().enumerate() {
            let format = match param_formats.len() {
                0 => 0,
                1 => param_formats[0],
                n if n == raw_params.len() => param_formats[i],
                _ => {
                    return Err(Flow::Pg(PgError::protocol(
                        "parameter format code count does not match parameter count",
                    )))
                }
            };
            let value = match raw {
                None => Value::Null,
                Some(bytes) if format == 1 => {
                    decode_binary_param(oids[i], bytes).map_err(Flow::Pg)?
                }
                Some(bytes) => {
                    let text = String::from_utf8_lossy(bytes).into_owned();
                    decode_text_param(oids[i], &text).map_err(Flow::Pg)?
                }
            };
            params.push(value);
        }
        self.portals.insert(
            portal_name,
            Portal {
                prepared,
                params,
                result_formats,
                cached: None,
                pos: 0,
                completed: false,
                row_desc: None,
            },
        );
        stream.send(b'2', &[]); // BindComplete
        Ok(())
    }

    fn handle_describe(
        &mut self,
        shared: &Shared,
        stream: &mut PgStream,
        payload: &[u8],
    ) -> FlowResult<()> {
        let mut reader = Reader::new(payload);
        let kind = reader.u8().map_err(Flow::Pg)?;
        let name = reader.cstring().map_err(Flow::Pg)?;
        match kind {
            b'S' => {
                let prepared = match self.statements.get(&name) {
                    Some(prepared) => prepared.clone(),
                    None => {
                        return Err(Flow::Pg(PgError::new(
                            "26000",
                            format!("prepared statement \"{name}\" does not exist"),
                        )))
                    }
                };
                let oids = resolve_param_oids(shared, &prepared);
                let mut payload = Vec::new();
                payload.extend_from_slice(&(oids.len() as i16).to_be_bytes());
                for oid in &oids {
                    payload.extend_from_slice(&oid.to_be_bytes());
                }
                stream.send(b't', &payload); // ParameterDescription
                match self.describe_statement(shared, &prepared) {
                    Ok(Some(columns)) => send_row_description(stream, &columns),
                    Ok(None) => stream.send(b'n', &[]),
                    Err(error) => return Err(Flow::Pg(error)),
                }
                Ok(())
            }
            b'P' => self.describe_portal(shared, stream, &name),
            other => Err(Flow::Pg(PgError::protocol(format!(
                "invalid Describe kind {:?}",
                other as char
            )))),
        }
    }

    fn handle_execute(
        &mut self,
        shared: &Shared,
        stream: &mut PgStream,
        payload: &[u8],
    ) -> FlowResult<()> {
        let mut reader = Reader::new(payload);
        let portal_name = reader.cstring().map_err(Flow::Pg)?;
        let max_rows = reader.i32().map_err(Flow::Pg)?;
        self.execute_portal(shared, stream, &portal_name, max_rows)
    }

    fn handle_close(&mut self, stream: &mut PgStream, payload: &[u8]) -> FlowResult<()> {
        let mut reader = Reader::new(payload);
        let kind = reader.u8().map_err(Flow::Pg)?;
        let name = reader.cstring().map_err(Flow::Pg)?;
        match kind {
            // Closing a nonexistent statement/portal is not an error.
            b'S' => {
                self.statements.remove(&name);
            }
            b'P' => {
                self.portals.remove(&name);
            }
            other => {
                return Err(Flow::Pg(PgError::protocol(format!(
                    "invalid Close kind {:?}",
                    other as char
                ))))
            }
        }
        stream.send(b'3', &[]); // CloseComplete
        Ok(())
    }

    /// Simple Query. A single statement goes through the same
    /// prepared-statement machinery (COPY/LISTEN/catalog included);
    /// multi-statement strings keep the historical VAZI behaviour of
    /// executing all and returning the last result.
    fn handle_simple_query(
        &mut self,
        shared: &Shared,
        stream: &mut PgStream,
        sql: &str,
    ) -> FlowResult<()> {
        let trimmed = sql.trim();
        if trimmed.is_empty() || trimmed.trim_matches(';').trim().is_empty() {
            stream.send(b'I', &[]); // EmptyQueryResponse
            return Ok(());
        }
        // Single-statement fast path (also covers intercepts).
        match prepare_statement(shared, self.role, trimmed, Vec::new()) {
            Ok(prepared) => {
                if let Kind::Copy(spec) = &prepared.kind {
                    let spec = (**spec).clone();
                    self.check_not_failed_txn().map_err(Flow::Pg)?;
                    if spec.to_stdout {
                        return self.execute_copy_out(shared, stream, &spec);
                    } else {
                        return self.execute_copy_in(shared, stream, &spec);
                    }
                }
                if matches!(prepared.kind, Kind::Empty) {
                    stream.send(b'I', &[]);
                    return Ok(());
                }
                let outcome = self
                    .execute_prepared(shared, &prepared, &[])
                    .map_err(Flow::Pg)?;
                if let Some(warning) = outcome.result.message.strip_prefix("WARNING:") {
                    send_notice(stream, "WARNING", warning.trim());
                }
                if !outcome.result.columns.is_empty() {
                    // Simple query always uses text format, but with
                    // exact types where derivation knows them.
                    let mut columns = describe_result(&outcome.result, &[]);
                    if let Some(derived) = derive_row_desc(shared, &prepared) {
                        if derived.len() == columns.len() {
                            for (column, derived_col) in columns.iter_mut().zip(derived.iter()) {
                                if column.oid == 25 && derived_col.oid != 25 {
                                    column.oid = derived_col.oid;
                                    column.typlen = derived_col.typlen;
                                    column.typmod = derived_col.typmod;
                                }
                            }
                        }
                    }
                    if let Kind::Catalog(query) = &prepared.kind {
                        if let Ok(catalog_cols) =
                            catalog_query_columns(shared, query, &self.username, &self.settings)
                        {
                            if catalog_cols.len() == columns.len() {
                                columns = catalog_cols;
                            }
                        }
                    }
                    send_row_description(stream, &columns);
                    for row in &outcome.result.rows {
                        send_data_row(stream, row, &columns);
                    }
                }
                // ParameterStatus updates for SET.
                if first_keyword(trimmed) == "set" || first_keyword(trimmed) == "reset" {
                    self.send_reported_settings(stream);
                }
                let mut payload = Vec::new();
                push_cstring(&mut payload, &outcome.tag);
                stream.send(b'C', &payload);
                Ok(())
            }
            Err(error) => {
                // Multi-statement simple query: parse_all succeeds
                // with >1 statements; prepare_statement rejects it
                // for extended protocol. Fall back to executing the
                // whole string and returning the last result.
                if error.code == "42601" && error.message.contains("multiple commands") {
                    let result = self.execute_sql(shared, trimmed, &[]).map_err(Flow::Pg)?;
                    if !result.columns.is_empty() {
                        let columns = describe_result(&result, &[]);
                        send_row_description(stream, &columns);
                        for row in &result.rows {
                            send_data_row(stream, row, &columns);
                        }
                    }
                    let mut payload = Vec::new();
                    push_cstring(&mut payload, &command_tag(trimmed, &result));
                    stream.send(b'C', &payload);
                    Ok(())
                } else {
                    Err(Flow::Pg(error))
                }
            }
        }
    }

    fn send_reported_settings(&self, stream: &mut PgStream) {
        for (key, reported_name) in REPORTED_SETTINGS {
            if let Some(value) = self.settings.get(*key) {
                let mut payload = Vec::new();
                push_cstring(&mut payload, reported_name);
                push_cstring(&mut payload, value);
                stream.send(b'S', &payload);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Connection handler: startup, authentication, main loop
// ---------------------------------------------------------------------------

pub(crate) fn handle_pg_connection(stream: TcpStream, shared: &Shared) -> Result<()> {
    let _ = stream.set_nodelay(true);
    // The accept loop already capped this socket at the handshake
    // timeout (<=30s): startup + SSLRequest/TLS handshake + password
    // auth run under that cap. The main loop installs the
    // configured idle timeout per message after authentication.
    shared
        .metrics
        .pg_connections_total
        .fetch_add(1, Ordering::Relaxed);

    // --- Startup phase (with optional SSLRequest -> TLS upgrade) ---
    let mut stream = ConnStream::plain(stream);
    let startup_settings: Vec<(String, String)>;
    // Negotiation budget: at most a couple of SSL/GSS requests
    // before the real startup packet. The per-read handshake
    // timeout alone lets a peer repeat SSLRequest forever and
    // hold the connection slot pre-auth.
    let mut negotiation_packets = 0u32;
    let (username, database) = loop {
        negotiation_packets += 1;
        if negotiation_packets > 3 {
            return Ok(());
        }
        let packet = match read_startup_packet(&mut stream)? {
            Some(packet) => packet,
            None => return Ok(()),
        };
        let code = u32::from_be_bytes(packet[0..4].try_into().unwrap());
        match code {
            SSL_REQUEST if shared.tls.is_some() && !stream.is_tls() => {
                stream.write_all(b"S")?;
                stream.flush()?;
                let plain = match stream {
                    ConnStream::Plain(tcp) => tcp,
                    ConnStream::Tls(_) => unreachable!(),
                };
                stream = ConnStream::accept_tls(plain, shared.tls.clone().unwrap())?;
            }
            SSL_REQUEST | GSSENC_REQUEST => {
                stream.write_all(b"N")?;
                stream.flush()?;
            }
            CANCEL_REQUEST => {
                // pid + secret identify the target backend; a wrong
                // secret is silently ignored, as in PostgreSQL.
                if packet.len() >= 12 {
                    let pid = i32::from_be_bytes(packet[4..8].try_into().unwrap());
                    let secret = i32::from_be_bytes(packet[8..12].try_into().unwrap());
                    if let Some(flag) = cancel_registry()
                        .lock()
                        .unwrap()
                        .get(&(pid, secret))
                        .cloned()
                    {
                        flag.store(true, Ordering::SeqCst);
                    }
                }
                return Ok(());
            }
            PROTOCOL_V3 => {
                // No plaintext downgrade: refuse a non-TLS startup
                // when tls_require is on, or when the bind host is
                // non-loopback without the explicit insecure
                // override (TLS is mandatory for remote access even
                // if the client simply omits SSLRequest).
                if !stream.is_tls()
                    && (shared.config.tls_require || !shared.config.plaintext_permitted())
                {
                    let mut pg_stream = PgStream::new(stream);
                    send_error(
                        &mut pg_stream,
                        "FATAL",
                        &PgError::new(
                            "28000",
                            "TLS is required by this server (sslmode=require); plaintext startup refused",
                        ),
                    );
                    let _ = pg_stream.flush();
                    return Ok(());
                }
                let params = parse_startup_params(&packet[4..]);
                let username = params
                    .iter()
                    .find(|(k, _)| k == "user")
                    .map(|(_, v)| v.clone())
                    .unwrap_or_default();
                let database = params
                    .iter()
                    .find(|(k, _)| k == "database")
                    .map(|(_, v)| v.clone())
                    .unwrap_or_else(|| username.clone());
                startup_settings = params;
                break (username, database);
            }
            other => {
                let mut pg_stream = PgStream::new(stream);
                send_error(
                    &mut pg_stream,
                    "FATAL",
                    &PgError::protocol(format!(
                        "unsupported frontend protocol code {other} (VAZI speaks PG protocol 3.0)"
                    )),
                );
                let _ = pg_stream.flush();
                return Ok(());
            }
        }
    };
    let mut stream = PgStream::new(stream);
    if !database.is_empty() && database != shared.db().database_name() {
        send_error(
            &mut stream,
            "FATAL",
            &PgError::new(
                "3D000",
                format!(
                    "database \"{database}\" does not exist (this server serves \"{}\")",
                    shared.db().database_name()
                ),
            ),
        );
        let _ = stream.flush();
        return Ok(());
    }

    // --- Authentication (cleartext; see module docs) ---
    let role = if shared.config.allow_anonymous {
        Role::Admin
    } else {
        let mut msg = Vec::new();
        msg.extend_from_slice(&3u32.to_be_bytes()); // AuthenticationCleartextPassword
        stream.send(b'R', &msg);
        stream.flush()?;
        let (kind, payload) = match stream.read_message_capped(MAX_PASSWORD_MESSAGE_BYTES)? {
            ReadOutcome::Message(kind, payload) => (kind, payload),
            _ => return Ok(()),
        };
        if kind != b'p' {
            send_error(
                &mut stream,
                "FATAL",
                &PgError::protocol("expected password message"),
            );
            let _ = stream.flush();
            return Ok(());
        }
        let password = cstring(&payload);
        let peer_ip = stream.inner_peer_ip();
        match shared
            .auth
            .verify_from(&username, &password, peer_ip.as_deref())
        {
            Ok(role) => {
                shared.audit(
                    "auth",
                    &username,
                    "pg_login",
                    "success",
                    &format!("role={}", role.as_str()),
                );
                role
            }
            Err(e) => {
                // Genuine credential failures only: a rate-limited
                // flood must not flood the audit log.
                if e.code == vazi_core::ErrorCode::AuthenticationFailed {
                    shared.audit("auth", &username, "pg_login", "failure", "");
                }
                shared.metrics.error();
                send_error(
                    &mut stream,
                    "FATAL",
                    &PgError::new(
                        "28P01",
                        format!("password authentication failed for user \"{username}\""),
                    ),
                );
                let _ = stream.flush();
                return Ok(());
            }
        }
    };
    stream.send(b'R', &0u32.to_be_bytes()); // AuthenticationOk

    let identity = crate::Identity {
        name: username.clone(),
        role,
        kind: "user",
    };
    let session = shared.open_session_as("vazi-pg-wire", None, false, Some(&identity))?;

    let conn_id = NEXT_CONN_ID.fetch_add(1, Ordering::SeqCst);
    let pid = NEXT_BACKEND_PID.fetch_add(1, Ordering::SeqCst) as i32;
    let Some(secret) = random_secret() else {
        return Err(VaziError::internal(
            "OS RNG unavailable; refusing PG connection without an unguessable cancel secret",
        ));
    };
    cancel_registry()
        .lock()
        .unwrap()
        .insert((pid, secret), session.cancel_handle());
    let _cleanup = CleanupGuard {
        conn_id,
        pid,
        secret,
    };

    let mut settings = default_settings(shared.db().database_name());
    for (key, value) in &startup_settings {
        let key = key.to_ascii_lowercase();
        if key == "application_name"
            || key == "client_encoding"
            || key == "datestyle"
            || key == "timezone"
        {
            settings.insert(key, value.clone());
        }
    }
    let mut conn = Conn {
        session,
        router: RouterState::new(
            "vazi-pg-wire",
            Some(Identity {
                name: username.clone(),
                role,
                kind: "user",
            }),
            None,
            false,
            shared
                .db_generation
                .load(std::sync::atomic::Ordering::SeqCst),
        ),
        role,
        username: username.clone(),
        database: shared.db().database_name().to_string(),
        pid,
        conn_id,
        db_key: shared.instance_id as usize,
        statements: HashMap::new(),
        portals: HashMap::new(),
        skipping_to_sync: false,
        implicit_txn: false,
        batch_failed: false,
        txn_failed: false,
        listen_channels: HashSet::new(),
        notify_queue: Arc::new(Mutex::new(VecDeque::new())),
        pending_notifies: Vec::new(),
        pending_listen_ops: Vec::new(),
        settings,
        probe_counter: 0,
        started_at: Instant::now(),
    };
    conn.send_reported_settings(&mut stream);
    // BackendKeyData (unique pid + secret for CancelRequest).
    let mut key = Vec::new();
    key.extend_from_slice(&pid.to_be_bytes());
    key.extend_from_slice(&secret.to_be_bytes());
    stream.send(b'K', &key);
    stream.send(b'Z', b"I");
    stream.flush()?;
    log(
        "info",
        "pg_client_connected",
        &format!("user={username} role={}", role.as_str()),
    );

    let result = run_main_loop(shared, &mut stream, &mut conn);
    conn.session.disconnect();
    result
}

fn run_main_loop(shared: &Shared, stream: &mut PgStream, conn: &mut Conn) -> Result<()> {
    // Authenticated: clear the handshake write cap (large results
    // to slow clients); reads are bounded per message below.
    let _ = stream.inner.set_write_timeout(None);
    let config_timeout = shared.config.read_timeout();
    let mut last_message_at = Instant::now();
    loop {
        // Idle LISTEN delivery: poll with a short timeout while
        // subscribed; otherwise block (subject to config timeout).
        let listening = !conn.listen_channels.is_empty();
        stream.set_read_timeout(if listening {
            Some(LISTEN_POLL)
        } else {
            config_timeout
        });
        let (kind, payload) = match stream.read_message()? {
            ReadOutcome::Message(kind, payload) => {
                last_message_at = Instant::now();
                (kind, payload)
            }
            ReadOutcome::Eof => break,
            ReadOutcome::Timeout => {
                // A LISTEN subscription is intentionally idle:
                // notifications are delivered on this loop, so the
                // idle timeout does not kill it (the client proved
                // liveness by subscribing; dead peers surface on
                // notification write).
                if let Some(timeout) = config_timeout {
                    if !listening && last_message_at.elapsed() >= timeout {
                        return Err(VaziError::new(
                            ErrorCode::Io,
                            "PG connection idle read timeout",
                        ));
                    }
                }
                if listening {
                    conn.drain_notifications(stream);
                    stream.flush()?;
                }
                continue;
            }
        };

        if kind == b'X' {
            break; // Terminate, honoured even while skipping to Sync
        }
        // Revocation takes effect on open connections.
        if !shared.identity_still_valid(&crate::Identity {
            name: conn.username.clone(),
            role: conn.role,
            kind: if shared.config.allow_anonymous {
                "anonymous"
            } else {
                "user"
            },
        }) {
            send_error(
                stream,
                "FATAL",
                &PgError::new(
                    "28P01",
                    "identity is no longer valid (user deleted or role changed); reconnect",
                ),
            );
            let _ = stream.flush();
            break;
        }
        if conn.skipping_to_sync && kind != b'S' {
            continue; // discard until Sync, as PostgreSQL does
        }

        let outcome: FlowResult<()> = match kind {
            b'Q' => {
                // A simple query ends any implicit extended batch.
                if let Err(error) = conn.end_implicit_batch(shared) {
                    send_error(stream, "ERROR", &error);
                    conn.drain_notifications(stream);
                    stream.send(b'Z', &[conn.ready_status()]);
                    stream.flush()?;
                    continue;
                }
                let sql = cstring(&payload);
                match conn.handle_simple_query(shared, stream, &sql) {
                    Ok(()) => Ok(()),
                    Err(error) => Err(error),
                }
            }
            b'P' => match conn.begin_extended_batch(shared) {
                Ok(()) => conn.handle_parse(shared, stream, &payload),
                Err(error) => Err(error),
            },
            b'B' => match conn.begin_extended_batch(shared) {
                Ok(()) => conn.handle_bind(shared, stream, &payload),
                Err(error) => Err(error),
            },
            b'D' => match conn.begin_extended_batch(shared) {
                Ok(()) => conn.handle_describe(shared, stream, &payload),
                Err(error) => Err(error),
            },
            b'E' => match conn.begin_extended_batch(shared) {
                Ok(()) => conn.handle_execute(shared, stream, &payload),
                Err(error) => Err(error),
            },
            b'C' => match conn.begin_extended_batch(shared) {
                Ok(()) => conn.handle_close(stream, &payload),
                Err(error) => Err(error),
            },
            b'S' => {
                conn.handle_sync(shared, stream)?;
                continue;
            }
            b'H' => {
                stream.flush()?;
                continue;
            }
            b'd' | b'c' | b'f' => Err(Flow::Pg(PgError::protocol(
                "unexpected COPY data message outside COPY FROM STDIN",
            ))),
            b'F' => Err(Flow::Pg(PgError::unsupported(
                "function-call (fastpath) protocol is not supported by the VAZI PG frontend",
            ))),
            other => Err(Flow::Pg(PgError::protocol(format!(
                "unknown frontend message type {:?}",
                other as char
            )))),
        };

        match outcome {
            Ok(()) => {
                if kind == b'Q' {
                    conn.drain_notifications(stream);
                    stream.send(b'Z', &[conn.ready_status()]);
                }
                stream.flush()?;
            }
            Err(Flow::Pg(error)) => {
                shared.metrics.error();
                if conn.in_explicit_txn() {
                    conn.txn_failed = true;
                }
                if conn.implicit_txn {
                    conn.batch_failed = true;
                }
                send_error(stream, "ERROR", &error);
                if kind == b'Q' {
                    conn.drain_notifications(stream);
                    stream.send(b'Z', &[conn.ready_status()]);
                } else {
                    // Extended protocol: skip until Sync.
                    conn.skipping_to_sync = true;
                }
                stream.flush()?;
            }
            Err(Flow::Fatal(error)) => {
                let _ = stream.flush();
                return Err(error);
            }
        }
    }
    Ok(())
}

fn read_startup_packet(stream: &mut ConnStream) -> Result<Option<Vec<u8>>> {
    let mut len_buf = [0u8; 4];
    match stream.read_exact(&mut len_buf) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let len = u32::from_be_bytes(len_buf) as usize;
    if !(8..=MAX_STARTUP_BYTES).contains(&len) {
        return Err(VaziError::new(
            ErrorCode::ProtocolError,
            format!("invalid PG startup packet length {len}"),
        ));
    }
    let mut packet = vec![0u8; len - 4];
    stream.read_exact(&mut packet)?;
    Ok(Some(packet))
}

fn parse_startup_params(payload: &[u8]) -> Vec<(String, String)> {
    let mut params = Vec::new();
    let mut parts = payload.split(|b| *b == 0);
    loop {
        let key = match parts.next() {
            Some(key) if !key.is_empty() => String::from_utf8_lossy(key).into_owned(),
            _ => break,
        };
        let value = match parts.next() {
            Some(value) => String::from_utf8_lossy(value).into_owned(),
            None => break,
        };
        params.push((key, value));
    }
    params
}
