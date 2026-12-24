//! SQL state machine: each replicated entry is one SQL write
//! statement (legacy plain SQL, or SQL2-encoded with bound
//! parameters and the authenticated actor — see `encode_command`),
//! applied to the node's local `VaziDb` in the same
//! transaction that advances the applied-index watermark, so a
//! restart replay never applies a statement twice.
//!
//! Determinism rules (enforced at apply time on every node, and
//! pre-checked by `validate_write` for clients):
//! * exactly one statement per entry;
//! * no SELECT / SHOW / EXPLAIN / transaction control — writes only;
//! * no volatile functions (`now()`, `gen_random_uuid()`, `random()`,
//!   sequences, advisory locks, ...): they would diverge across
//!   nodes. This also rejects `DEFAULT now()` in CREATE TABLE.
//!
//! The watermark lives in a local table `_vazi_consensus_applied`
//! (reserved name; do not drop or modify it).
//!
//! Batch entries apply all statements plus the watermark advance
//! in one local transaction (all-or-nothing). Snapshots are a
//! consistent hot copy of the database directory (`fork_branch`:
//! checkpoint under the engine lock) packed into one archive;
//! restore unpacks it beside the live directory, verifies it
//! opens, then swaps directories and reopens. The superseded
//! directory is kept as one `<db>.pre-snapshot-*` sibling (older
//! ones pruned). Callers holding an old `Arc<VaziDb>` from
//! `SqlApplier::db()` keep reading the superseded copy after a
//! restore and must re-fetch `db()`.

use crate::{local_apply_error, Applier, LogIndex};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use vazi_sql::{format_value, parse_all, Session, Statement, VaziDb};

pub const WATERMARK_TABLE: &str = "_vazi_consensus_applied";

/// Uniqueness for restore staging/backup directory names (the
/// timestamp alone can collide across rapid restores/processes).
static RESTORE_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Bare volatile/session keywords: the parser evaluates these
/// without parentheses, so any word-boundary occurrence in a
/// replicated write would diverge across nodes (clock or session
/// identity differs per node).
const VOLATILE_KEYWORDS: &[&str] = &[
    "current_timestamp",
    "current_date",
    "current_time",
    "localtime",
    "localtimestamp",
    "current_user",
    "session_user",
    "user",
];

/// Volatile functions: word-boundary name followed by `(`,
/// allowing whitespace in between (`now ()` is still `now()`).
const VOLATILE_FUNCTIONS: &[&str] = &[
    "now",
    "clock_timestamp",
    "statement_timestamp",
    "transaction_timestamp",
    "timeofday",
    "gen_random_uuid",
    "uuid",
    "random",
    "setseed",
    "nextval",
    "currval",
    "lastval",
    "setval",
    "pg_try_advisory_lock",
    "pg_advisory_lock",
    "pg_advisory_unlock",
    "txid_current",
    "pg_backend_pid",
    "version",
];

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$'
}

/// First volatile token in `lower` (already lowercased), if any.
/// Word-boundary aware: `snow()`, `my_user`, `current_datelike`
/// are identifiers, not volatile tokens. (Occurrences inside
/// string literals are still rejected — a pre-existing,
/// conservative false positive.)
fn find_volatile_token(lower: &str) -> Option<&'static str> {
    let bytes = lower.as_bytes();
    let boundary_before = |i: usize| i == 0 || !is_ident_byte(bytes[i - 1]);
    for token in VOLATILE_KEYWORDS {
        let mut from = 0;
        while let Some(rel) = lower[from..].find(token) {
            let i = from + rel;
            let end = i + token.len();
            if boundary_before(i) && (end == bytes.len() || !is_ident_byte(bytes[end])) {
                return Some(token);
            }
            from = i + 1;
        }
    }
    for token in VOLATILE_FUNCTIONS {
        let mut from = 0;
        while let Some(rel) = lower[from..].find(token) {
            let i = from + rel;
            let mut end = i + token.len();
            if boundary_before(i) {
                while end < bytes.len() && bytes[end].is_ascii_whitespace() {
                    end += 1;
                }
                if end < bytes.len() && bytes[end] == b'(' {
                    return Some(token);
                }
            }
            from = i + 1;
        }
    }
    None
}

/// Validate that `sql` is a single deterministic write statement
/// suitable for replication.
pub fn validate_write(sql: &str) -> Result<(), String> {
    let lower = sql.to_ascii_lowercase();
    if let Some(token) = find_volatile_token(&lower) {
        return Err(format!(
            "volatile token {token} is not allowed in replicated writes (would diverge across nodes)"
        ));
    }
    if lower.contains(WATERMARK_TABLE) {
        return Err(format!("{WATERMARK_TABLE} is reserved for consensus"));
    }
    let statements = parse_all(sql).map_err(|e| e.message.clone())?;
    if statements.len() != 1 {
        return Err(format!(
            "replicated write must be exactly one statement, got {}",
            statements.len()
        ));
    }
    match &statements[0] {
        Statement::Select(_)
        | Statement::Begin { .. }
        | Statement::Commit
        | Statement::Rollback
        | Statement::Explain { .. }
        | Statement::ShowTables
        | Statement::ShowTriggers
        | Statement::ShowGrants(_)
        | Statement::ShowConfig(_)
        | Statement::ShowIndexes(_)
        | Statement::ShowForeignKeys(_)
        | Statement::Describe(_)
        | Statement::SetConfig { .. }
        | Statement::SetIsolation(_)
        | Statement::Savepoint(_)
        | Statement::ReleaseSavepoint(_)
        | Statement::RollbackToSavepoint(_)
        | Statement::Prepare { .. }
        | Statement::ExecutePrepared { .. }
        | Statement::Deallocate(_)
        | Statement::DeclareCursor { .. }
        | Statement::FetchCursor { .. }
        | Statement::CloseCursor(_)
        | Statement::Vacuum { .. }
        | Statement::Copy { .. }
        | Statement::Analyze(_)
        | Statement::TriggerSetNew { .. } => Err(
            "only write statements (DDL/DML) can be replicated; reads and session statements cannot"
                .to_string(),
        ),
        _ => Ok(()),
    }
}

/// Validate a read: exactly one SELECT (SHOW/DESCRIBE also allowed).
pub fn validate_read(sql: &str) -> Result<(), String> {
    let statements = parse_all(sql).map_err(|e| e.message.clone())?;
    if statements.len() != 1 {
        return Err("read must be exactly one statement".to_string());
    }
    match &statements[0] {
        Statement::Select(_)
        | Statement::ShowTables
        | Statement::ShowTriggers
        | Statement::ShowIndexes(_)
        | Statement::ShowForeignKeys(_)
        | Statement::Describe(_) => Ok(()),
        _ => Err("only SELECT reads are supported on the consensus read path".to_string()),
    }
}

// ---------------------------------------------------------------------------
// Command encoding (SQL2): one replicated write with bound parameters
// and the authenticated actor, so parameterized writes replicate
// safely (values travel as typed `Value` encodings, never inlined
// into SQL text) and grant enforcement at apply time uses the same
// identity on every node.
//
//   [magic "\0VAZI-SQL2\0"][version u8 = 1][flags u8]
//   flags bit0: actor present; bit1: actor is admin
//   [actor_len u32 LE][actor utf8]            (if present)
//   [sql_len u32 LE][sql utf8]
//   [param_count u32 LE]([len u32 LE][vazi_types::encode_value])*
//
// Backward compatibility: a command without the magic is a legacy
// plain-SQL command (no parameters, no actor: applies as the
// embedded session, unrestricted, exactly as before). Old log
// entries and the consensus-node client keep working. The actor is
// *asserted by the proposer*: the vazi-server integration fills it
// from its authenticated identity after role/grant pre-checks, and
// anyone holding the cluster secret could assert any actor — but
// they could already propose unrestricted legacy writes, so this
// grants no new power. Treat the secret as cluster-admin.
//
// Result encoding (RES1), returned for SQL2 commands so callers get
// message / rows_affected / RETURNING rows with types intact:
//   [magic "\0VAZI-RES1\0"][msg_len u32][msg][rows_affected u64]
//   [col_count u32]([len u32][col])*
//   [row_count u32]([val_count u32]([len u32][encode_value])*)*
// Legacy commands keep the historical text result
// ("<message> rows_affected=<n>", batches joined with "\n").
// A batch containing any SQL2 command returns BRES1:
//   [magic "\0VAZI-BRES1\0"][count u32]([len u32][result frame])*
// where each frame is a RES1 result or legacy text.
//
// Apply errors carry the SQL error code in a marker prefix
// ("VAZIERR:<code>:<message>") so server frontends can map them to
// their native error surface; `parse_apply_error` strips it.
// ---------------------------------------------------------------------------

const SQL2_MAGIC: &[u8] = b"\x00VAZI-SQL2\x00";
const RES1_MAGIC: &[u8] = b"\x00VAZI-RES1\x00";
const BRES1_MAGIC: &[u8] = b"\x00VAZI-BRES1\x00";
const APPLY_ERROR_PREFIX: &str = "VAZIERR:";

/// One decoded replicated SQL command.
#[derive(Debug, Clone, PartialEq)]
pub struct SqlCommand {
    pub sql: String,
    pub params: Vec<vazi_types::Value>,
    /// Authenticated actor asserted by the proposer (see above).
    pub actor: Option<String>,
    pub actor_is_admin: bool,
    /// True for legacy plain-SQL commands (no params/actor).
    pub legacy: bool,
}

/// Encode a parameterized write (or read) with its actor for
/// replication. See the encoding notes above.
pub fn encode_command(
    sql: &str,
    params: &[vazi_types::Value],
    actor: Option<(&str, bool)>,
) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(SQL2_MAGIC);
    out.push(1); // version
    let mut flags = 0u8;
    if actor.is_some() {
        flags |= 1;
    }
    if actor.map(|(_, admin)| admin).unwrap_or(false) {
        flags |= 2;
    }
    out.push(flags);
    if let Some((name, _)) = actor {
        out.extend_from_slice(&(name.len() as u32).to_le_bytes());
        out.extend_from_slice(name.as_bytes());
    }
    out.extend_from_slice(&(sql.len() as u32).to_le_bytes());
    out.extend_from_slice(sql.as_bytes());
    out.extend_from_slice(&(params.len() as u32).to_le_bytes());
    for param in params {
        let encoded = vazi_types::encode_value(param);
        out.extend_from_slice(&(encoded.len() as u32).to_le_bytes());
        out.extend_from_slice(&encoded);
    }
    out
}

struct CmdReader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> CmdReader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        if self.pos + n > self.data.len() {
            return Err("truncated consensus SQL command".to_string());
        }
        let out = &self.data[self.pos..self.pos + n];
        self.pos += n;
        Ok(out)
    }
    fn u8(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> Result<u32, String> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64, String> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn bytes(&mut self) -> Result<&'a [u8], String> {
        let len = self.u32()? as usize;
        self.take(len)
    }
    fn text(&mut self) -> Result<String, String> {
        String::from_utf8(self.bytes()?.to_vec())
            .map_err(|_| "consensus SQL command field is not UTF-8".to_string())
    }
    fn done(&self) -> Result<(), String> {
        if self.pos != self.data.len() {
            return Err("trailing bytes in consensus SQL command".to_string());
        }
        Ok(())
    }
}

/// Decode a replicated command: SQL2 (params + actor) or legacy
/// plain SQL.
pub fn decode_command(command: &[u8]) -> Result<SqlCommand, String> {
    let Some(rest) = command.strip_prefix(SQL2_MAGIC) else {
        let sql = std::str::from_utf8(command)
            .map_err(|_| "replicated command is not UTF-8 SQL".to_string())?;
        return Ok(SqlCommand {
            sql: sql.to_string(),
            params: Vec::new(),
            actor: None,
            actor_is_admin: false,
            legacy: true,
        });
    };
    let mut r = CmdReader { data: rest, pos: 0 };
    let version = r.u8()?;
    if version != 1 {
        return Err(format!(
            "unsupported consensus SQL command version {version}"
        ));
    }
    let flags = r.u8()?;
    let actor = if flags & 1 != 0 {
        Some(r.text()?)
    } else {
        None
    };
    let sql = r.text()?;
    let param_count = r.u32()? as usize;
    if param_count > 1_000_000 {
        return Err("consensus SQL command has too many parameters".to_string());
    }
    let mut params = Vec::with_capacity(param_count);
    for _ in 0..param_count {
        let encoded = r.bytes()?;
        params.push(
            vazi_types::decode_value(encoded)
                .map_err(|e| format!("bad parameter value in consensus command: {}", e.message))?,
        );
    }
    r.done()?;
    Ok(SqlCommand {
        sql,
        params,
        actor,
        actor_is_admin: flags & 2 != 0,
        legacy: false,
    })
}

/// Structured apply result for SQL2 commands (see RES1 above).
#[derive(Debug, Clone, PartialEq)]
pub struct SqlResult {
    pub message: String,
    pub rows_affected: u64,
    pub columns: Vec<String>,
    pub rows: Vec<Vec<vazi_types::Value>>,
}

fn encode_result(result: &SqlResult) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(RES1_MAGIC);
    out.extend_from_slice(&(result.message.len() as u32).to_le_bytes());
    out.extend_from_slice(result.message.as_bytes());
    out.extend_from_slice(&result.rows_affected.to_le_bytes());
    out.extend_from_slice(&(result.columns.len() as u32).to_le_bytes());
    for column in &result.columns {
        out.extend_from_slice(&(column.len() as u32).to_le_bytes());
        out.extend_from_slice(column.as_bytes());
    }
    out.extend_from_slice(&(result.rows.len() as u32).to_le_bytes());
    for row in &result.rows {
        out.extend_from_slice(&(row.len() as u32).to_le_bytes());
        for value in row {
            let encoded = vazi_types::encode_value(value);
            out.extend_from_slice(&(encoded.len() as u32).to_le_bytes());
            out.extend_from_slice(&encoded);
        }
    }
    out
}

/// Decode a RES1 result; `None` for legacy text results.
pub fn decode_result(bytes: &[u8]) -> Option<SqlResult> {
    let rest = bytes.strip_prefix(RES1_MAGIC)?;
    let mut r = CmdReader { data: rest, pos: 0 };
    let message = r.text().ok()?;
    let rows_affected = r.u64().ok()?;
    let col_count = r.u32().ok()? as usize;
    let mut columns = Vec::with_capacity(col_count.min(100_000));
    for _ in 0..col_count {
        columns.push(r.text().ok()?);
    }
    let row_count = r.u32().ok()? as usize;
    let mut rows = Vec::with_capacity(row_count.min(100_000));
    for _ in 0..row_count {
        let val_count = r.u32().ok()? as usize;
        let mut row = Vec::with_capacity(val_count.min(100_000));
        for _ in 0..val_count {
            row.push(vazi_types::decode_value(r.bytes().ok()?).ok()?);
        }
        rows.push(row);
    }
    r.done().ok()?;
    Some(SqlResult {
        message,
        rows_affected,
        columns,
        rows,
    })
}

fn encode_batch_results(frames: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(BRES1_MAGIC);
    out.extend_from_slice(&(frames.len() as u32).to_le_bytes());
    for frame in frames {
        out.extend_from_slice(&(frame.len() as u32).to_le_bytes());
        out.extend_from_slice(frame);
    }
    out
}

/// Decode a BRES1 batch result into per-command frames (each RES1
/// or legacy text); `None` if not a BRES1 frame.
pub fn decode_batch_results(bytes: &[u8]) -> Option<Vec<Vec<u8>>> {
    let rest = bytes.strip_prefix(BRES1_MAGIC)?;
    let mut r = CmdReader { data: rest, pos: 0 };
    let count = r.u32().ok()? as usize;
    let mut frames = Vec::with_capacity(count.min(100_000));
    for _ in 0..count {
        frames.push(r.bytes().ok()?.to_vec());
    }
    r.done().ok()?;
    Some(frames)
}

/// Encode an apply error with its SQL error code preserved.
pub fn encode_apply_error(error: &vazi_core::VaziError) -> String {
    format!(
        "{APPLY_ERROR_PREFIX}{}:{}",
        error.code.as_u32(),
        error.message
    )
}

/// Parse an apply error: `(Some(code), message)` when the code
/// marker is present, `(None, original)` otherwise.
pub fn parse_apply_error(message: &str) -> (Option<u32>, &str) {
    if let Some(rest) = message.strip_prefix(APPLY_ERROR_PREFIX) {
        if let Some((code, text)) = rest.split_once(':') {
            if let Ok(code) = code.parse::<u32>() {
                return (Some(code), text);
            }
        }
    }
    (None, message)
}

/// How to reopen the database after a snapshot restore swaps the
/// directory: logical name, at-rest encryption and record cap must
/// match the original open, or the restored handle silently
/// changes identity/limits. Defaults: the opened database's name,
/// no explicit encryption (env-derived, as `VaziDb::open`), and
/// the default record cap. The server integration sets all three
/// from its config.
#[derive(Clone, Default)]
pub struct ReopenConfig {
    pub database_name: Option<String>,
    pub encryption: Option<vazi_sql::EncryptionKey>,
    pub max_record_bytes: Option<usize>,
}

pub struct SqlApplier {
    db: Mutex<Arc<VaziDb>>,
    session: Mutex<Session>,
    reopen: ReopenConfig,
}

impl SqlApplier {
    pub fn new(db: Arc<VaziDb>) -> Result<Self, String> {
        Self::with_reopen_config(db, ReopenConfig::default())
    }

    pub fn with_reopen_config(db: Arc<VaziDb>, reopen: ReopenConfig) -> Result<Self, String> {
        let mut session = db.session();
        session
            .execute(
                &format!(
                    "CREATE TABLE IF NOT EXISTS {WATERMARK_TABLE} \
                     (id BIGINT PRIMARY KEY, applied_index BIGINT NOT NULL)"
                ),
                &[],
            )
            .map_err(|e| e.message.clone())?;
        session
            .execute(
                &format!("INSERT INTO {WATERMARK_TABLE} VALUES (1, 0) ON CONFLICT (id) DO NOTHING"),
                &[],
            )
            .map_err(|e| e.message.clone())?;
        Ok(SqlApplier {
            db: Mutex::new(db),
            session: Mutex::new(session),
            reopen,
        })
    }

    pub fn open(dir: &Path) -> Result<Self, String> {
        let db = VaziDb::open(dir).map_err(|e| e.message.clone())?;
        Self::new(db)
    }

    /// Current database handle. Re-fetch after a snapshot restore:
    /// a previously returned handle points at the superseded
    /// directory copy.
    pub fn db(&self) -> Arc<VaziDb> {
        self.db.lock().unwrap().clone()
    }

    fn reopen_db(&self, dir: &Path) -> Result<Arc<VaziDb>, String> {
        let name = self
            .reopen
            .database_name
            .clone()
            .unwrap_or_else(|| self.db().database_name().to_string());
        let max_record_bytes = self
            .reopen
            .max_record_bytes
            .unwrap_or(vazi_core::DEFAULT_MAX_RECORD_BYTES);
        VaziDb::open_named_with_config(dir, &name, self.reopen.encryption.clone(), max_record_bytes)
            .map_err(|e| e.message.clone())
    }

    fn watermark(session: &mut Session) -> Result<u64, String> {
        let result = session
            .execute(
                &format!("SELECT applied_index FROM {WATERMARK_TABLE} WHERE id = 1"),
                &[],
            )
            .map_err(|e| e.message.clone())?;
        match result.rows.first().and_then(|row| row.first()) {
            Some(vazi_types::Value::Int64(n)) if *n >= 0 => Ok(*n as u64),
            other => Err(format!("corrupt consensus watermark: {other:?}")),
        }
    }

    /// Execute one decoded command inside the caller's transaction,
    /// with the actor identity set for grant enforcement (legacy
    /// commands: embedded session, unrestricted). The caller
    /// switches identity to the consensus admin for the watermark
    /// update so a restricted actor needs no grant on the reserved
    /// watermark table.
    fn execute_command(
        session: &mut Session,
        command: &SqlCommand,
    ) -> Result<vazi_sql::QueryResult, vazi_core::VaziError> {
        validate_write(&command.sql).map_err(vazi_core::VaziError::invalid)?;
        if let Some(actor) = &command.actor {
            session.set_identity(actor, command.actor_is_admin);
        }
        session.execute(&command.sql, &command.params)
    }

    fn result_frame(command: &SqlCommand, result: &vazi_sql::QueryResult) -> Vec<u8> {
        if command.legacy {
            format!("{} rows_affected={}", result.message, result.rows_affected).into_bytes()
        } else {
            encode_result(&SqlResult {
                message: result.message.clone(),
                rows_affected: result.rows_affected,
                columns: result.columns.clone(),
                rows: result.rows.clone(),
            })
        }
    }

    /// Shared apply path for single commands and atomic batches:
    /// all commands plus the watermark advance in ONE local
    /// transaction. Any failure rolls everything back and advances
    /// the watermark past the entry in its own transaction (the
    /// entry is committed in the log; it must fail identically on
    /// every node and never wedge replay).
    /// True when `code` describes this node's local condition
    /// (IO, corruption, resources, contention) rather than a
    /// property of the statement: another node may apply the same
    /// entry fine, so this node must stall and retry instead of
    /// recording a failure and advancing past it (see
    /// `crate::LOCAL_APPLY_ERROR_PREFIX`).
    fn is_local_error(code: vazi_core::ErrorCode) -> bool {
        use vazi_core::ErrorCode::*;
        matches!(
            code,
            Io | PageCorrupt
                | WalCorrupt
                | RecoveryFailed
                | BufferPoolExhausted
                | Internal
                | LockConflict
                | SerializationFailure
                | RateLimited
                | RecordTooLarge
                | PayloadTooLarge
                | NotImplemented
                | ProtocolError
                | SessionLease
                | RevisionRetired
                | TxnNotFound
                | TxnAlreadyFinished
                | TransactionNotFound
        )
    }

    fn apply_commands(
        &mut self,
        index: LogIndex,
        commands: &[SqlCommand],
        batch: bool,
    ) -> Result<Vec<u8>, String> {
        let mut session = self.session.lock().unwrap();
        // Re-pin to the schema head: replicated DDL advances the
        // active revision, and this session must resolve against it.
        *session = self.db().session();
        // Watermark/BEGIN failures are local infrastructure
        // errors: stall and retry, never skip the entry.
        let watermark = Self::watermark(&mut session)
            .map_err(|e| local_apply_error(format!("watermark read failed: {e}")))?;
        if watermark >= index {
            return Ok(b"already applied".to_vec());
        }
        session
            .execute("BEGIN", &[])
            .map_err(|e| local_apply_error(format!("BEGIN failed: {}", e.message)))?;
        let mut frames: Vec<Vec<u8>> = Vec::with_capacity(commands.len());
        let mut outcome: Result<(), vazi_core::VaziError> = Ok(());
        for command in commands {
            match Self::execute_command(&mut session, command) {
                Ok(result) => frames.push(Self::result_frame(command, &result)),
                Err(e) => {
                    outcome = Err(e);
                    break;
                }
            }
        }
        match outcome {
            Ok(()) => {
                // Watermark update as the consensus admin identity:
                // the actor's grants must not gate bookkeeping.
                session.set_identity("vazi-consensus", true);
                let update = session.execute(
                    &format!("UPDATE {WATERMARK_TABLE} SET applied_index = {index} WHERE id = 1"),
                    &[],
                );
                match update {
                    Ok(_) => {
                        // COMMIT failure is ambiguous, but the
                        // watermark rides in the same transaction:
                        // retrying re-checks it and either finds
                        // the entry applied or replays it whole.
                        session.execute("COMMIT", &[]).map_err(|e| {
                            local_apply_error(format!("COMMIT failed: {}", e.message))
                        })?;
                        if batch && commands.iter().any(|c| !c.legacy) {
                            Ok(encode_batch_results(&frames))
                        } else if batch {
                            Ok(frames.join(&b"\n"[..]))
                        } else {
                            Ok(frames.into_iter().next().unwrap_or_default())
                        }
                    }
                    Err(e) => {
                        let _ = session.execute("ROLLBACK", &[]);
                        Err(local_apply_error(format!(
                            "watermark update failed: {}",
                            e.message
                        )))
                    }
                }
            }
            Err(e) => {
                let _ = session.execute("ROLLBACK", &[]);
                if Self::is_local_error(e.code) {
                    // Local failure: do not advance the watermark
                    // or record a result — stall and retry. The
                    // entry is committed and applies elsewhere;
                    // skipping it here would diverge this node.
                    return Err(local_apply_error(encode_apply_error(&e)));
                }
                // Deterministic SQL rejection: identical on every
                // node. Advance the watermark past the failed
                // entry in its own transaction. If even that
                // fails locally, stall instead (retry re-runs the
                // statement, fails deterministically again, and
                // retries the advance).
                *session = self.db().session();
                let advance = (|| -> Result<(), vazi_core::VaziError> {
                    session.execute("BEGIN", &[])?;
                    session.execute(
                        &format!(
                            "UPDATE {WATERMARK_TABLE} SET applied_index = {index} WHERE id = 1"
                        ),
                        &[],
                    )?;
                    session.execute("COMMIT", &[])?;
                    Ok(())
                })();
                if let Err(e2) = advance {
                    let _ = session.execute("ROLLBACK", &[]);
                    return Err(local_apply_error(format!(
                        "watermark advance past deterministic failure failed: {}",
                        e2.message
                    )));
                }
                Err(encode_apply_error(&e))
            }
        }
    }
}

impl SqlApplier {
    /// Advance the watermark past `index` in its own transaction
    /// (for deterministic failures that never entered
    /// `apply_commands`). Local failures stall via
    /// `LOCAL_APPLY_ERROR_PREFIX`.
    fn advance_watermark_past(&mut self, index: LogIndex) -> Result<(), String> {
        let mut session = self.session.lock().unwrap();
        *session = self.db().session();
        let watermark = Self::watermark(&mut session)
            .map_err(|e| local_apply_error(format!("watermark read failed: {e}")))?;
        if watermark >= index {
            return Ok(());
        }
        let advance = (|| -> Result<(), vazi_core::VaziError> {
            session.execute("BEGIN", &[])?;
            session.execute(
                &format!("UPDATE {WATERMARK_TABLE} SET applied_index = {index} WHERE id = 1"),
                &[],
            )?;
            session.execute("COMMIT", &[])?;
            Ok(())
        })();
        if let Err(e) = advance {
            let _ = session.execute("ROLLBACK", &[]);
            return Err(local_apply_error(format!(
                "watermark advance failed: {}",
                e.message
            )));
        }
        Ok(())
    }

    /// Replace the database with the snapshot archive: unpack
    /// beside the live directory, verify it opens and carries a
    /// watermark, swap directories, reopen (with the configured
    /// name/encryption/record cap), and pin the watermark to
    /// `index` (snapshot may cover leader no-op entries past the
    /// watermark). The superseded directory is kept as the single
    /// newest `<db>.pre-snapshot-*` sibling.
    fn restore_with(
        &mut self,
        index: LogIndex,
        unpack: impl FnOnce(&Path) -> Result<(), String>,
    ) -> Result<(), String> {
        let current = self.db();
        let db_dir = current.dir().to_path_buf();
        let parent = db_dir
            .parent()
            .map(|p| p.to_path_buf())
            .unwrap_or_else(|| PathBuf::from("."));
        let base_name = db_dir
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| "db".to_string());
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let unique = format!(
            "{stamp}-{}-{}",
            std::process::id(),
            RESTORE_COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
        );
        let staging = parent.join(format!(".{base_name}.snapshot-staging-{unique}"));
        let unpacked = (|| -> Result<(), String> {
            std::fs::create_dir_all(&staging).map_err(|e| e.to_string())?;
            unpack(&staging)?;
            // Verify before swapping anything live.
            let probe = self.reopen_db(&staging)?;
            let mut session = probe.session();
            let has_watermark = session
                .execute(
                    &format!("SELECT applied_index FROM {WATERMARK_TABLE} WHERE id = 1"),
                    &[],
                )
                .is_ok();
            session.disconnect();
            drop(session);
            drop(probe);
            if !has_watermark {
                return Err("snapshot database has no consensus watermark table".to_string());
            }
            Ok(())
        })();
        if let Err(e) = unpacked {
            let _ = std::fs::remove_dir_all(&staging);
            return Err(e);
        }
        // Swap: live -> pre-snapshot backup, staging -> live.
        let backup = parent.join(format!("{base_name}.pre-snapshot-{unique}"));
        // Drop our session first so no session state pins the old
        // database; external Arc holders keep the old inode, which
        // is documented on `db()`.
        {
            let mut session = self.session.lock().unwrap();
            session.disconnect();
        }
        if db_dir.exists() {
            std::fs::rename(&db_dir, &backup).map_err(|e| {
                let _ = std::fs::remove_dir_all(&staging);
                format!("move superseded database aside: {e}")
            })?;
        }
        if let Err(e) = std::fs::rename(&staging, &db_dir) {
            // Roll the old directory back into place.
            let _ = std::fs::rename(&backup, &db_dir);
            return Err(format!("install snapshot database: {e}"));
        }
        let reopened = match self.reopen_db(&db_dir) {
            Ok(db) => db,
            Err(e) => {
                // Put the superseded directory back and reopen it
                // so the applier is never left pointing at a
                // database that does not open.
                let failed = parent.join(format!("{base_name}.snapshot-failed-{unique}"));
                let _ = std::fs::rename(&db_dir, &failed);
                let _ = std::fs::rename(&backup, &db_dir);
                if let Ok(db) = self.reopen_db(&db_dir) {
                    *self.db.lock().unwrap() = db;
                }
                return Err(format!("reopen restored database: {e}"));
            }
        };
        // Ensure watermark table exists and pin it to the snapshot
        // index (never move it backwards). A failure here must not
        // leave the applier half-swapped (live path restored, db
        // handle still on the superseded copy): roll the whole
        // swap back, exactly like a reopen failure.
        #[allow(clippy::redundant_closure_call)]
        let pinned = (|| -> Result<(), String> {
            let mut session = reopened.session();
            let result = (|| -> Result<(), String> {
                session
                    .execute(
                        &format!(
                            "CREATE TABLE IF NOT EXISTS {WATERMARK_TABLE} \
                             (id BIGINT PRIMARY KEY, applied_index BIGINT NOT NULL)"
                        ),
                        &[],
                    )
                    .map_err(|e| e.message.clone())?;
                session
                    .execute(
                        &format!(
                            "INSERT INTO {WATERMARK_TABLE} VALUES (1, 0) \
                             ON CONFLICT (id) DO NOTHING"
                        ),
                        &[],
                    )
                    .map_err(|e| e.message.clone())?;
                let current_watermark = Self::watermark(&mut session)?;
                if current_watermark < index {
                    session
                        .execute(
                            &format!(
                                "UPDATE {WATERMARK_TABLE} SET applied_index = {index} \
                                 WHERE id = 1"
                            ),
                            &[],
                        )
                        .map_err(|e| e.message.clone())?;
                }
                Ok(())
            })();
            session.disconnect();
            result
        })();
        if let Err(e) = pinned {
            drop(reopened);
            let failed = parent.join(format!("{base_name}.snapshot-failed-{unique}"));
            let _ = std::fs::rename(&db_dir, &failed);
            let _ = std::fs::rename(&backup, &db_dir);
            if let Ok(db) = self.reopen_db(&db_dir) {
                *self.session.lock().unwrap() = db.session();
                *self.db.lock().unwrap() = db;
            }
            return Err(format!("pin watermark on restored database: {e}"));
        }
        *self.db.lock().unwrap() = reopened.clone();
        {
            let mut session = self.session.lock().unwrap();
            *session = reopened.session();
        }
        drop(current);
        prune_pre_snapshot_dirs(&parent, &base_name, &backup);
        Ok(())
    }

    /// WP-4: write a consistent snapshot archive (same format as
    /// the `Applier::snapshot` payload) directly to `path`,
    /// streaming file contents with bounded memory instead of
    /// returning the whole archive in RAM. Written via a temp
    /// file, fsynced, then renamed. Pair with
    /// `crate::snapshot::write_snapshot_envelope_file` and
    /// `StreamSender` for a fully bounded snapshot pipeline.
    /// Returns the archive length in bytes.
    pub fn snapshot_archive_to_file(&mut self, path: &Path) -> Result<u64, String> {
        use std::io::Write;
        let db = self.db();
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let fork_dir = std::env::temp_dir().join(format!(
            "vazi-consensus-snapshot-{}-{stamp}",
            std::process::id()
        ));
        let parent = path.parent().unwrap_or_else(|| Path::new("."));
        let tmp = parent.join(format!(".snapshot-archive.tmp-{}", std::process::id()));
        let result = (|| -> Result<u64, String> {
            db.fork_branch(&fork_dir).map_err(|e| e.message.clone())?;
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("create {}: {e}", parent.display()))?;
            let mut out = std::fs::File::create(&tmp)
                .map_err(|e| format!("create snapshot archive tmp: {e}"))?;
            let len = archive_dir_to_writer(&fork_dir, &mut out)?;
            out.flush()
                .and_then(|_| out.sync_all())
                .map_err(|e| format!("fsync snapshot archive: {e}"))?;
            drop(out);
            std::fs::rename(&tmp, path).map_err(|e| format!("rename snapshot archive: {e}"))?;
            Ok(len)
        })();
        let _ = std::fs::remove_dir_all(&fork_dir);
        if result.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
        result
    }

    /// WP-4: restore from a snapshot archive *file* (the payload
    /// format of `Applier::snapshot`), streaming the unpack with
    /// bounded memory. Same verify-then-swap semantics as
    /// `restore`; the live database is untouched on failure.
    pub fn restore_archive_from_file(
        &mut self,
        path: &Path,
        index: LogIndex,
    ) -> Result<(), String> {
        let len = std::fs::metadata(path)
            .map_err(|e| format!("stat snapshot archive {}: {e}", path.display()))?
            .len();
        let file = std::fs::File::open(path)
            .map_err(|e| format!("open snapshot archive {}: {e}", path.display()))?;
        self.restore_with(index, move |staging| {
            unarchive_dir_from_reader(file, staging, Some(len))
        })
    }

    /// WP-4: restore from an installed snapshot envelope file
    /// (`snapshots/snapshot-<index>.snap`, e.g. produced by
    /// `StreamReceiver::finish`), streaming the payload unpack
    /// with bounded memory. The envelope is checksum-verified
    /// before anything live is touched, and its index must match
    /// `index`.
    pub fn restore_snapshot_file(
        &mut self,
        envelope_path: &Path,
        index: LogIndex,
    ) -> Result<(), String> {
        use std::io::Read;
        let (meta, file, payload_len) = crate::snapshot::open_snapshot_payload(envelope_path)?;
        if meta.last_included_index != index {
            return Err(format!(
                "snapshot file {} is for index {}, not {index}",
                envelope_path.display(),
                meta.last_included_index
            ));
        }
        self.restore_with(index, move |staging| {
            unarchive_dir_from_reader(file.take(payload_len), staging, Some(payload_len))
        })
    }
}

impl Applier for SqlApplier {
    fn apply(&mut self, index: LogIndex, command: &[u8]) -> Result<Vec<u8>, String> {
        let command = match decode_command(command) {
            Ok(command) => command,
            Err(e) => {
                // Undecodable entry: deterministic on every node.
                // Advance the watermark so a restart replay does
                // not diverge from the in-memory last_applied.
                self.advance_watermark_past(index)?;
                return Err(e);
            }
        };
        self.apply_commands(index, &[command], false)
    }

    /// Atomic batch: every statement validated and executed with
    /// its parameters/actor, plus the watermark advance, in ONE
    /// local transaction. Any failure rolls the whole batch back
    /// (no partial effects on any node).
    fn apply_batch(&mut self, index: LogIndex, commands: &[Vec<u8>]) -> Result<Vec<u8>, String> {
        let decoded: Vec<SqlCommand> = match commands
            .iter()
            .map(|command| decode_command(command))
            .collect::<Result<_, _>>()
        {
            Ok(decoded) => decoded,
            Err(e) => {
                self.advance_watermark_past(index)?;
                return Err(e);
            }
        };
        self.apply_commands(index, &decoded, true)
    }

    fn applied_index(&mut self) -> Option<LogIndex> {
        let mut session = self.db().session();
        Self::watermark(&mut session).ok()
    }

    /// Consistent hot copy of the database directory packed as one
    /// archive. The watermark table rides along inside the copy.
    fn snapshot(&mut self) -> Result<Vec<u8>, String> {
        let db = self.db();
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let fork_dir = std::env::temp_dir().join(format!(
            "vazi-consensus-snapshot-{}-{stamp}",
            std::process::id()
        ));
        let result = (|| {
            db.fork_branch(&fork_dir).map_err(|e| e.message.clone())?;
            archive_dir(&fork_dir)
        })();
        let _ = std::fs::remove_dir_all(&fork_dir);
        result
    }

    fn restore(&mut self, payload: &[u8], index: LogIndex) -> Result<(), String> {
        self.restore_with(index, |staging| unarchive_dir(payload, staging))
    }

    /// Streamed InstallSnapshot: unpack from the installed
    /// envelope file with bounded memory (WP-4/WP-9).
    fn restore_from_snapshot_file(
        &mut self,
        path: &std::path::Path,
        index: LogIndex,
    ) -> Result<(), String> {
        self.restore_snapshot_file(path, index)
    }

    fn read(&mut self, command: &[u8]) -> Result<Vec<u8>, String> {
        let command = decode_command(command)?;
        validate_read(&command.sql)?;
        let mut session = self.session.lock().unwrap();
        *session = self.db().session();
        if let Some(actor) = &command.actor {
            session.set_identity(actor, command.actor_is_admin);
        }
        let result = session
            .execute(&command.sql, &command.params)
            .map_err(|e| encode_apply_error(&e))?;
        if command.legacy {
            let mut out = result.columns.join("\t");
            out.push('\n');
            for row in &result.rows {
                out.push_str(&row.iter().map(format_value).collect::<Vec<_>>().join("\t"));
                out.push('\n');
            }
            Ok(out.into_bytes())
        } else {
            Ok(encode_result(&SqlResult {
                message: result.message,
                rows_affected: result.rows_affected,
                columns: result.columns,
                rows: result.rows,
            }))
        }
    }
}

// ---------------------------------------------------------------------------
// Database-directory archive for snapshots:
// [magic "VAZIDBARC1"][count u32][path_len u32][path][len u64][bytes]...
// Paths are relative, `/`-separated; unpacking rejects absolute
// paths and `..` components. The branch marker file is excluded.
// ---------------------------------------------------------------------------

const ARCHIVE_MAGIC: &[u8; 10] = b"VAZIDBARC1";
const BRANCH_MARKER: &str = "evora-branch.txt";

fn collect_files(dir: &Path, base: &Path, out: &mut Vec<PathBuf>) -> Result<(), String> {
    let mut entries: Vec<PathBuf> = std::fs::read_dir(dir)
        .map_err(|e| format!("read {}: {e}", dir.display()))?
        .flatten()
        .map(|e| e.path())
        .collect();
    entries.sort();
    for path in entries {
        let file_type = std::fs::symlink_metadata(&path)
            .map_err(|e| e.to_string())?
            .file_type();
        if file_type.is_dir() {
            collect_files(&path, base, out)?;
        } else if file_type.is_file() {
            let rel = path.strip_prefix(base).unwrap_or(&path);
            if rel.to_string_lossy() == BRANCH_MARKER {
                continue;
            }
            out.push(path);
        }
        // Symlinks and special files are not part of a VAZI
        // database directory and are skipped.
    }
    Ok(())
}

fn archive_dir(dir: &Path) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    archive_dir_to_writer(dir, &mut out)?;
    Ok(out)
}

/// Streaming archive writer (WP-4): identical format to
/// `archive_dir`, but file contents are copied in 64 KiB pieces
/// so a multi-hundred-MiB database never sits in RAM. Returns
/// bytes written.
fn archive_dir_to_writer(dir: &Path, out: &mut impl std::io::Write) -> Result<u64, String> {
    let mut files = Vec::new();
    collect_files(dir, dir, &mut files)?;
    let mut written: u64 = 0;
    let mut write = |out: &mut dyn std::io::Write, bytes: &[u8]| -> Result<(), String> {
        out.write_all(bytes)
            .map_err(|e| format!("write snapshot archive: {e}"))?;
        written += bytes.len() as u64;
        Ok(())
    };
    write(out, ARCHIVE_MAGIC)?;
    write(out, &(files.len() as u32).to_le_bytes())?;
    let mut buf = vec![0u8; 64 * 1024];
    for path in &files {
        let rel = path
            .strip_prefix(dir)
            .map_err(|e| e.to_string())?
            .to_string_lossy()
            .replace('\\', "/");
        let len = std::fs::metadata(path)
            .map_err(|e| format!("stat {}: {e}", path.display()))?
            .len();
        write(out, &(rel.len() as u32).to_le_bytes())?;
        write(out, rel.as_bytes())?;
        write(out, &len.to_le_bytes())?;
        let mut file =
            std::fs::File::open(path).map_err(|e| format!("read {}: {e}", path.display()))?;
        let mut copied: u64 = 0;
        loop {
            use std::io::Read;
            let n = file
                .read(&mut buf)
                .map_err(|e| format!("read {}: {e}", path.display()))?;
            if n == 0 {
                break;
            }
            write(out, &buf[..n])?;
            copied += n as u64;
        }
        if copied != len {
            return Err(format!(
                "{} changed size while archiving ({copied} of {len} bytes)",
                path.display()
            ));
        }
    }
    Ok(written)
}

fn unarchive_dir(payload: &[u8], dest: &Path) -> Result<(), String> {
    unarchive_dir_from_reader(
        std::io::Cursor::new(payload),
        dest,
        Some(payload.len() as u64),
    )
}

/// Streaming archive reader (WP-4): identical format and path
/// safety checks to the original in-RAM unpack, but each file is
/// copied in bounded pieces. `archive_len`, when known, makes
/// truncation and trailing bytes exact errors; without it, any
/// byte after the last file is trailing garbage.
fn unarchive_dir_from_reader(
    reader: impl std::io::Read,
    dest: &Path,
    archive_len: Option<u64>,
) -> Result<(), String> {
    struct Counting<R> {
        inner: R,
        read: u64,
    }
    impl<R: std::io::Read> std::io::Read for Counting<R> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let n = self.inner.read(buf)?;
            self.read += n as u64;
            Ok(n)
        }
    }
    let mut reader = Counting {
        inner: reader,
        read: 0,
    };
    fn take<R: std::io::Read>(reader: &mut Counting<R>, n: usize) -> Result<Vec<u8>, String> {
        use std::io::Read;
        let mut buf = vec![0u8; n];
        reader
            .read_exact(&mut buf)
            .map_err(|_| "snapshot archive truncated".to_string())?;
        Ok(buf)
    }
    if take(&mut reader, 10)? != ARCHIVE_MAGIC {
        return Err("snapshot payload is not a VAZI database archive".to_string());
    }
    let count = u32::from_le_bytes(take(&mut reader, 4)?.try_into().unwrap()) as usize;
    if count > 100_000 {
        return Err("snapshot archive has too many files".to_string());
    }
    for _ in 0..count {
        let path_len = u32::from_le_bytes(take(&mut reader, 4)?.try_into().unwrap()) as usize;
        if path_len == 0 || path_len > 4096 {
            return Err("snapshot archive path length implausible".to_string());
        }
        let rel = String::from_utf8(take(&mut reader, path_len)?)
            .map_err(|_| "snapshot archive path is not UTF-8".to_string())?;
        // Reject Windows forms too: backslash separators, drive
        // letters and alternate-data-stream colons (`C:\x`,
        // `file:stream`), and `.` components — on Windows these
        // escape or alias outside `dest` even though they look
        // like plain relative paths on Unix.
        if rel.starts_with('/')
            || rel.contains('\\')
            || rel
                .split('/')
                .any(|part| part == ".." || part == "." || part.is_empty() || part.contains(':'))
        {
            return Err(format!(
                "snapshot archive path {rel:?} is not a safe relative path"
            ));
        }
        let len = u64::from_le_bytes(take(&mut reader, 8)?.try_into().unwrap());
        if let Some(total) = archive_len {
            if reader.read + len > total {
                return Err("snapshot archive truncated".to_string());
            }
        }
        let target = dest.join(&rel);
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
        let mut file = std::fs::File::create(&target)
            .map_err(|e| format!("write {}: {e}", target.display()))?;
        let copied = {
            use std::io::Read;
            std::io::copy(&mut (&mut reader).take(len), &mut file)
                .map_err(|e| format!("write {}: {e}", target.display()))?
        };
        if copied != len {
            return Err("snapshot archive truncated".to_string());
        }
    }
    match archive_len {
        Some(total) => {
            if reader.read != total {
                return Err("trailing bytes in snapshot archive".to_string());
            }
        }
        None => {
            use std::io::Read;
            let mut extra = [0u8; 1];
            if reader.read(&mut extra).map_err(|e| e.to_string())? != 0 {
                return Err("trailing bytes in snapshot archive".to_string());
            }
        }
    }
    Ok(())
}

/// Keep only the newest `<base>.pre-snapshot-*` sibling.
fn prune_pre_snapshot_dirs(parent: &Path, base_name: &str, keep: &Path) {
    let prefix = format!("{base_name}.pre-snapshot-");
    if let Ok(entries) = std::fs::read_dir(parent) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with(&prefix) && entry.path() != keep {
                let _ = std::fs::remove_dir_all(entry.path());
            }
        }
    }
}

#[cfg(test)]
mod command_encoding_tests {
    use super::*;
    use vazi_types::Value;

    #[test]
    fn sql2_round_trip_params_and_actor() {
        let params = vec![
            Value::Int64(-42),
            Value::Text("x'); DROP TABLE t; --".to_string()),
            Value::Binary(vec![0, 1, 2, 255]),
            Value::Bool(true),
            Value::Null,
            Value::Float64(1.5),
            Value::Array(vec![Value::Int64(1), Value::Text("a".to_string())]),
        ];
        let encoded = encode_command(
            "INSERT INTO t VALUES ($1, $2, $3, $4, $5, $6, $7)",
            &params,
            Some(("alice", false)),
        );
        let decoded = decode_command(&encoded).unwrap();
        assert!(!decoded.legacy);
        assert_eq!(decoded.actor.as_deref(), Some("alice"));
        assert!(!decoded.actor_is_admin);
        assert_eq!(decoded.params, params);
        // The hostile text stayed a parameter, never SQL text.
        assert!(!decoded.sql.contains("DROP"));
    }

    #[test]
    fn legacy_plain_sql_still_decodes() {
        let decoded = decode_command(b"INSERT INTO t VALUES (1)").unwrap();
        assert!(decoded.legacy);
        assert!(decoded.params.is_empty());
        assert!(decoded.actor.is_none());
    }

    #[test]
    fn result_and_batch_round_trip() {
        let result = SqlResult {
            message: "INSERT".to_string(),
            rows_affected: 1,
            columns: vec!["id".to_string()],
            rows: vec![vec![Value::Int64(7)]],
        };
        let frame = encode_result(&result);
        assert_eq!(decode_result(&frame), Some(result));
        assert_eq!(decode_result(b"INSERT rows_affected=1"), None);
        let batch = encode_batch_results(&[frame.clone(), b"legacy".to_vec()]);
        assert_eq!(
            decode_batch_results(&batch),
            Some(vec![frame, b"legacy".to_vec()])
        );
    }

    #[test]
    fn apply_error_code_round_trip() {
        let error = vazi_core::VaziError::new(vazi_core::ErrorCode::DuplicateKey, "dup");
        let encoded = encode_apply_error(&error);
        let (code, message) = parse_apply_error(&encoded);
        assert_eq!(code, Some(4001));
        assert_eq!(message, "dup");
        assert_eq!(parse_apply_error("plain"), (None, "plain"));
    }

    #[test]
    fn truncated_sql2_is_rejected() {
        let encoded = encode_command("INSERT INTO t VALUES ($1)", &[Value::Int64(1)], None);
        assert!(decode_command(&encoded[..encoded.len() - 2]).is_err());
    }

    #[test]
    fn volatile_tokens_all_variants_rejected() {
        for sql in [
            "INSERT INTO t VALUES (now())",
            "INSERT INTO t VALUES (now ())",
            "INSERT INTO t VALUES (CURRENT_DATE)",
            "INSERT INTO t VALUES (current_time)",
            "INSERT INTO t VALUES (localtime)",
            "INSERT INTO t VALUES (localtimestamp)",
            "INSERT INTO t VALUES (current_user)",
            "INSERT INTO t VALUES (session_user)",
            "INSERT INTO t VALUES (user)",
            "INSERT INTO t VALUES (current_timestamp)",
            "INSERT INTO t VALUES (random ())",
        ] {
            assert!(validate_write(sql).is_err(), "volatile accepted: {sql}");
        }
        // Identifiers merely containing the names are fine.
        for sql in [
            "INSERT INTO snow VALUES (1)",
            "INSERT INTO t (my_user, current_datelike) VALUES (1, 2)",
            "INSERT INTO users VALUES (1)",
        ] {
            assert!(
                validate_write(sql).is_ok(),
                "false positive: {sql}: {:?}",
                validate_write(sql)
            );
        }
    }

    #[test]
    fn local_vs_deterministic_error_classification() {
        use vazi_core::ErrorCode::*;
        for code in [
            Io,
            PageCorrupt,
            WalCorrupt,
            BufferPoolExhausted,
            Internal,
            LockConflict,
        ] {
            assert!(SqlApplier::is_local_error(code), "{code:?} must stall");
        }
        for code in [
            SyntaxError,
            UndefinedTable,
            ConstraintViolation,
            DuplicateKey,
            PermissionDenied,
        ] {
            assert!(!SqlApplier::is_local_error(code), "{code:?} must advance");
        }
    }

    #[test]
    fn archive_windows_paths_rejected() {
        fn archive_with_path(rel: &str) -> Vec<u8> {
            let mut out = Vec::new();
            out.extend_from_slice(ARCHIVE_MAGIC);
            out.extend_from_slice(&1u32.to_le_bytes());
            out.extend_from_slice(&(rel.len() as u32).to_le_bytes());
            out.extend_from_slice(rel.as_bytes());
            out.extend_from_slice(&1u64.to_le_bytes());
            out.push(b'x');
            out
        }
        let dest =
            std::env::temp_dir().join(format!("vazi-archive-winpath-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dest);
        std::fs::create_dir_all(&dest).unwrap();
        for rel in [
            "..\\evil",
            "C:\\evil",
            "file:stream",
            "./x",
            "a/./b",
            "/abs",
            "../x",
        ] {
            assert!(
                unarchive_dir(&archive_with_path(rel), &dest).is_err(),
                "unsafe archive path accepted: {rel}"
            );
        }
        assert!(unarchive_dir(&archive_with_path("ok/file.txt"), &dest).is_ok());
        let _ = std::fs::remove_dir_all(&dest);
    }
}
