//! SQL state machine: each replicated entry is one SQL write
//! statement, applied to the node's local `VaziDb` in the same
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

use crate::{Applier, LogIndex};
use std::path::Path;
use std::sync::{Arc, Mutex};
use vazi_sql::{format_value, parse_all, Session, Statement, VaziDb};

pub const WATERMARK_TABLE: &str = "_vazi_consensus_applied";

const VOLATILE_TOKENS: &[&str] = &[
    "now(",
    "current_timestamp",
    "gen_random_uuid(",
    "uuid(",
    "random(",
    "nextval(",
    "currval(",
    "setval(",
    "pg_try_advisory_lock(",
    "pg_advisory_lock(",
    "pg_advisory_unlock(",
];

/// Validate that `sql` is a single deterministic write statement
/// suitable for replication.
pub fn validate_write(sql: &str) -> Result<(), String> {
    let lower = sql.to_ascii_lowercase();
    for token in VOLATILE_TOKENS {
        if lower.contains(token) {
            return Err(format!(
                "volatile function {token}...) is not allowed in replicated writes (would diverge across nodes)"
            ));
        }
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
        | Statement::Vacuum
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
        | Statement::Describe(_) => Ok(()),
        _ => Err("only SELECT reads are supported on the consensus read path".to_string()),
    }
}

pub struct SqlApplier {
    db: Arc<VaziDb>,
    session: Mutex<Session>,
}

impl SqlApplier {
    pub fn new(db: Arc<VaziDb>) -> Result<Self, String> {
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
            db,
            session: Mutex::new(session),
        })
    }

    pub fn open(dir: &Path) -> Result<Self, String> {
        let db = VaziDb::open(dir).map_err(|e| e.message.clone())?;
        Self::new(db)
    }

    pub fn db(&self) -> Arc<VaziDb> {
        self.db.clone()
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
}

impl Applier for SqlApplier {
    fn apply(&mut self, index: LogIndex, command: &[u8]) -> Result<Vec<u8>, String> {
        let sql = std::str::from_utf8(command)
            .map_err(|_| "replicated command is not UTF-8 SQL".to_string())?;
        let mut session = self.session.lock().unwrap();
        // Re-pin to the schema head: replicated DDL advances the
        // active revision, and this session must resolve against it.
        *session = self.db.session();
        if Self::watermark(&mut session)? >= index {
            return Ok(b"already applied".to_vec());
        }
        // Validate on every node: a bad entry committed by a buggy or
        // malicious leader must fail identically everywhere and still
        // advance the watermark so the log does not wedge.
        let validation = validate_write(sql);
        session
            .execute("BEGIN", &[])
            .map_err(|e| e.message.clone())?;
        let outcome = match validation {
            Ok(()) => session.execute(sql, &[]),
            Err(message) => Err(vazi_core::VaziError::invalid(message)),
        };
        match outcome {
            Ok(result) => {
                let update = session.execute(
                    &format!("UPDATE {WATERMARK_TABLE} SET applied_index = {index} WHERE id = 1"),
                    &[],
                );
                match update {
                    Ok(_) => {
                        session
                            .execute("COMMIT", &[])
                            .map_err(|e| e.message.clone())?;
                        Ok(
                            format!("{} rows_affected={}", result.message, result.rows_affected)
                                .into_bytes(),
                        )
                    }
                    Err(e) => {
                        let _ = session.execute("ROLLBACK", &[]);
                        Err(format!("watermark update failed: {}", e.message))
                    }
                }
            }
            Err(e) => {
                let _ = session.execute("ROLLBACK", &[]);
                // Advance the watermark past the failed entry in its
                // own transaction: the entry is committed in the log
                // and must not be retried forever.
                session
                    .execute("BEGIN", &[])
                    .map_err(|e2| e2.message.clone())?;
                session
                    .execute(
                        &format!(
                            "UPDATE {WATERMARK_TABLE} SET applied_index = {index} WHERE id = 1"
                        ),
                        &[],
                    )
                    .map_err(|e2| e2.message.clone())?;
                session
                    .execute("COMMIT", &[])
                    .map_err(|e2| e2.message.clone())?;
                Err(e.message.clone())
            }
        }
    }

    fn read(&mut self, command: &[u8]) -> Result<Vec<u8>, String> {
        let sql = std::str::from_utf8(command)
            .map_err(|_| "read command is not UTF-8 SQL".to_string())?;
        validate_read(sql)?;
        let mut session = self.session.lock().unwrap();
        *session = self.db.session();
        let result = session.execute(sql, &[]).map_err(|e| e.message.clone())?;
        let mut out = result.columns.join("\t");
        out.push('\n');
        for row in &result.rows {
            out.push_str(&row.iter().map(format_value).collect::<Vec<_>>().join("\t"));
            out.push('\n');
        }
        Ok(out.into_bytes())
    }
}
