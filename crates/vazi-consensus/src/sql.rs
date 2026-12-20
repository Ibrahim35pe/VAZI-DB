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

use crate::{Applier, LogIndex};
use std::path::{Path, PathBuf};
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
        | Statement::Describe(_) => Ok(()),
        _ => Err("only SELECT reads are supported on the consensus read path".to_string()),
    }
}

pub struct SqlApplier {
    db: Mutex<Arc<VaziDb>>,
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
            db: Mutex::new(db),
            session: Mutex::new(session),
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
        *session = self.db().session();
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

    /// Atomic batch: every statement validated, then all statements
    /// plus the watermark advance in ONE local transaction. Any
    /// failure rolls the whole batch back (no partial effects on
    /// any node) and advances the watermark past the entry so the
    /// log does not wedge.
    fn apply_batch(&mut self, index: LogIndex, commands: &[Vec<u8>]) -> Result<Vec<u8>, String> {
        let mut statements: Vec<String> = Vec::with_capacity(commands.len());
        for command in commands {
            statements.push(
                std::str::from_utf8(command)
                    .map_err(|_| "replicated command is not UTF-8 SQL".to_string())?
                    .to_string(),
            );
        }
        let mut session = self.session.lock().unwrap();
        *session = self.db().session();
        if Self::watermark(&mut session)? >= index {
            return Ok(b"already applied".to_vec());
        }
        let validation = statements
            .iter()
            .map(|sql| validate_write(sql))
            .collect::<Result<Vec<()>, String>>();
        session
            .execute("BEGIN", &[])
            .map_err(|e| e.message.clone())?;
        let outcome: Result<Vec<String>, String> = match validation {
            Err(message) => Err(message),
            Ok(_) => {
                let mut messages = Vec::new();
                let mut result = Ok(());
                for sql in &statements {
                    match session.execute(sql, &[]) {
                        Ok(r) => messages
                            .push(format!("{} rows_affected={}", r.message, r.rows_affected)),
                        Err(e) => {
                            result = Err(e.message.clone());
                            break;
                        }
                    }
                }
                result.map(|()| messages)
            }
        };
        match outcome {
            Ok(messages) => {
                let update = session.execute(
                    &format!("UPDATE {WATERMARK_TABLE} SET applied_index = {index} WHERE id = 1"),
                    &[],
                );
                match update {
                    Ok(_) => {
                        session
                            .execute("COMMIT", &[])
                            .map_err(|e| e.message.clone())?;
                        Ok(messages.join("\n").into_bytes())
                    }
                    Err(e) => {
                        let _ = session.execute("ROLLBACK", &[]);
                        Err(format!("watermark update failed: {}", e.message))
                    }
                }
            }
            Err(message) => {
                let _ = session.execute("ROLLBACK", &[]);
                session
                    .execute("BEGIN", &[])
                    .map_err(|e| e.message.clone())?;
                session
                    .execute(
                        &format!(
                            "UPDATE {WATERMARK_TABLE} SET applied_index = {index} WHERE id = 1"
                        ),
                        &[],
                    )
                    .map_err(|e| e.message.clone())?;
                session
                    .execute("COMMIT", &[])
                    .map_err(|e| e.message.clone())?;
                Err(message)
            }
        }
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

    /// Replace the database with the snapshot archive: unpack
    /// beside the live directory, verify it opens and carries a
    /// watermark, swap directories, reopen, and pin the watermark
    /// to `index` (snapshot may cover leader no-op entries past
    /// the watermark). The superseded directory is kept as the
    /// single newest `<db>.pre-snapshot-*` sibling.
    fn restore(&mut self, payload: &[u8], index: LogIndex) -> Result<(), String> {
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
        let staging = parent.join(format!(".{base_name}.snapshot-staging-{stamp}"));
        let unpacked = (|| -> Result<(), String> {
            std::fs::create_dir_all(&staging).map_err(|e| e.to_string())?;
            unarchive_dir(payload, &staging)?;
            // Verify before swapping anything live.
            let probe = VaziDb::open(&staging).map_err(|e| e.message.clone())?;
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
        let backup = parent.join(format!("{base_name}.pre-snapshot-{stamp}"));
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
        let reopened = match VaziDb::open(&db_dir) {
            Ok(db) => db,
            Err(e) => {
                // Put the superseded directory back and reopen it
                // so the applier is never left pointing at a
                // database that does not open.
                let failed = parent.join(format!("{base_name}.snapshot-failed-{stamp}"));
                let _ = std::fs::rename(&db_dir, &failed);
                let _ = std::fs::rename(&backup, &db_dir);
                if let Ok(db) = VaziDb::open(&db_dir) {
                    *self.db.lock().unwrap() = db;
                }
                return Err(format!("reopen restored database: {}", e.message));
            }
        };
        // Ensure watermark table exists and pin it to the snapshot
        // index (never move it backwards).
        {
            let mut session = reopened.session();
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
                        "INSERT INTO {WATERMARK_TABLE} VALUES (1, 0) ON CONFLICT (id) DO NOTHING"
                    ),
                    &[],
                )
                .map_err(|e| e.message.clone())?;
            let current_watermark = Self::watermark(&mut session)?;
            if current_watermark < index {
                session
                    .execute(
                        &format!(
                            "UPDATE {WATERMARK_TABLE} SET applied_index = {index} WHERE id = 1"
                        ),
                        &[],
                    )
                    .map_err(|e| e.message.clone())?;
            }
            session.disconnect();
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

    fn read(&mut self, command: &[u8]) -> Result<Vec<u8>, String> {
        let sql = std::str::from_utf8(command)
            .map_err(|_| "read command is not UTF-8 SQL".to_string())?;
        validate_read(sql)?;
        let mut session = self.session.lock().unwrap();
        *session = self.db().session();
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
    let mut files = Vec::new();
    collect_files(dir, dir, &mut files)?;
    let mut out = Vec::new();
    out.extend_from_slice(ARCHIVE_MAGIC);
    out.extend_from_slice(&(files.len() as u32).to_le_bytes());
    for path in &files {
        let rel = path
            .strip_prefix(dir)
            .map_err(|e| e.to_string())?
            .to_string_lossy()
            .replace('\\', "/");
        let bytes = std::fs::read(path).map_err(|e| format!("read {}: {e}", path.display()))?;
        out.extend_from_slice(&(rel.len() as u32).to_le_bytes());
        out.extend_from_slice(rel.as_bytes());
        out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
        out.extend_from_slice(&bytes);
    }
    Ok(out)
}

fn unarchive_dir(payload: &[u8], dest: &Path) -> Result<(), String> {
    let mut pos = 0usize;
    let take = |payload: &[u8], pos: &mut usize, n: usize| -> Result<Vec<u8>, String> {
        if *pos + n > payload.len() {
            return Err("snapshot archive truncated".to_string());
        }
        let out = payload[*pos..*pos + n].to_vec();
        *pos += n;
        Ok(out)
    };
    if take(payload, &mut pos, 10)? != ARCHIVE_MAGIC {
        return Err("snapshot payload is not a VAZI database archive".to_string());
    }
    let count = u32::from_le_bytes(take(payload, &mut pos, 4)?.try_into().unwrap()) as usize;
    if count > 100_000 {
        return Err("snapshot archive has too many files".to_string());
    }
    for _ in 0..count {
        let path_len = u32::from_le_bytes(take(payload, &mut pos, 4)?.try_into().unwrap()) as usize;
        if path_len == 0 || path_len > 4096 {
            return Err("snapshot archive path length implausible".to_string());
        }
        let rel = String::from_utf8(take(payload, &mut pos, path_len)?)
            .map_err(|_| "snapshot archive path is not UTF-8".to_string())?;
        if rel.starts_with('/') || rel.split('/').any(|part| part == ".." || part.is_empty()) {
            return Err(format!(
                "snapshot archive path {rel:?} is not a safe relative path"
            ));
        }
        let len = u64::from_le_bytes(take(payload, &mut pos, 8)?.try_into().unwrap()) as usize;
        let bytes = take(payload, &mut pos, len)?;
        let target = dest.join(&rel);
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
        std::fs::write(&target, &bytes).map_err(|e| format!("write {}: {e}", target.display()))?;
    }
    if pos != payload.len() {
        return Err("trailing bytes in snapshot archive".to_string());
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
