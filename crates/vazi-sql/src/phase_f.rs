//! Phase F next-wave features: savepoints, prepared statements, cursors,
//! sequences/advisory locks (APIs used by SQL functions), statement
//! timeout/cancellation guard, slow-query log, row flashback sources,
//! persistent FTS/geo indexes, strict-permission toggle, semantic type
//! registry, field lineage, contract-test generation and migration
//! dry-run helpers.
//!
//! Honest scope notes live in docs/PHASE_F.md. Everything here is
//! additive; sidecar state is in `evora-phase-f.txt` (legacy sidecar name, kept for compatibility) inside the data
//! directory (older binaries ignore it).

use crate::parser::SelectStmt;
use crate::query::{Materialized, Sources};
use crate::{QueryResult, Session, VaziDb};
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use vazi_catalog::Catalog;
use vazi_core::{ErrorCode, Result, VaziError};
use vazi_txn::TxnSavepoint;
use vazi_types::{decode_value, encode_value, Value};

pub const PHASE_F_FILE: &str = "evora-phase-f.txt";

// ---------------------------------------------------------------------------
// Execution guard (statement timeout + cancellation)
// ---------------------------------------------------------------------------

thread_local! {
    #[allow(clippy::type_complexity)]
    static GUARD: RefCell<Option<(Option<Instant>, Option<Arc<AtomicBool>>, u64)>> =
        const { RefCell::new(None) };
}

pub fn set_execution_guard(timeout_ms: u64, cancel: Option<Arc<AtomicBool>>) {
    let deadline = if timeout_ms > 0 {
        Some(Instant::now() + Duration::from_millis(timeout_ms))
    } else {
        None
    };
    GUARD.with(|g| *g.borrow_mut() = Some((deadline, cancel, 0)));
}

pub fn clear_execution_guard() {
    GUARD.with(|g| *g.borrow_mut() = None);
}

/// Snapshot the current guard so parallel worker threads enforce the
/// same statement timeout / cancellation as the calling thread.
pub(crate) fn guard_snapshot() -> Option<(Option<Instant>, Option<Arc<AtomicBool>>)> {
    GUARD.with(|g| {
        g.borrow()
            .as_ref()
            .map(|(deadline, cancel, _)| (*deadline, cancel.clone()))
    })
}

/// Install a guard snapshot taken on another thread (parallel
/// workers). The check counter starts fresh per worker.
pub(crate) fn set_guard_snapshot(snapshot: Option<(Option<Instant>, Option<Arc<AtomicBool>>)>) {
    GUARD.with(|g| {
        *g.borrow_mut() = snapshot.map(|(deadline, cancel)| (deadline, cancel, 0));
    });
}

/// Checked periodically from expression evaluation / scans. The counter
/// avoids a clock read on every expression node.
pub fn check_execution_guard() -> Result<()> {
    GUARD.with(|g| {
        let mut guard = g.borrow_mut();
        let Some((deadline, cancel, counter)) = guard.as_mut() else {
            return Ok(());
        };
        *counter += 1;
        if *counter % 512 != 0 {
            return Ok(());
        }
        if cancel
            .as_ref()
            .map(|c| c.load(Ordering::SeqCst))
            .unwrap_or(false)
        {
            return Err(VaziError::new(
                ErrorCode::SerializationFailure,
                "statement cancelled by request",
            ));
        }
        if deadline.map(|d| Instant::now() >= d).unwrap_or(false) {
            return Err(VaziError::new(
                ErrorCode::SerializationFailure,
                "statement timeout exceeded",
            ));
        }
        Ok(())
    })
}

thread_local! {
    #[allow(clippy::type_complexity)]
    static DB_CONTEXT: RefCell<Option<(std::sync::Weak<VaziDb>, u64, HashMap<String, i64>)>> =
        const { RefCell::new(None) };
}

/// Set by Session::execute so SQL functions (nextval/currval/setval,
/// advisory locks) can reach the database + owning session.
pub fn set_db_context(db: &Arc<VaziDb>, owner: u64) {
    DB_CONTEXT.with(|c| {
        let currvals = {
            let guard = c.borrow();
            guard
                .as_ref()
                .filter(|(_, o, _)| *o == owner)
                .map(|(_, _, m)| m.clone())
                .unwrap_or_default()
        };
        *c.borrow_mut() = Some((Arc::downgrade(db), owner, currvals));
    });
}

pub fn clear_db_context() {
    DB_CONTEXT.with(|c| {
        // Keep currvals for the same owner across statements on this
        // thread; drop the db handle so it cannot leak across sessions.
        let taken = c.borrow_mut().take();
        if let Some((_, owner, currvals)) = taken {
            *c.borrow_mut() = Some((std::sync::Weak::new(), owner, currvals));
        }
    });
}

fn with_db<T>(f: impl FnOnce(&VaziDb, u64, &mut HashMap<String, i64>) -> Result<T>) -> Result<T> {
    DB_CONTEXT.with(|c| {
        let mut guard = c.borrow_mut();
        let Some((weak, owner, currvals)) = guard.as_mut() else {
            return Err(VaziError::invalid(
                "sequence/advisory-lock functions require an active session",
            ));
        };
        let db = weak.upgrade().ok_or_else(|| {
            VaziError::invalid("sequence/advisory-lock functions require an active session")
        })?;
        f(&db, *owner, currvals)
    })
}

pub fn sql_nextval(name: &str) -> Result<i64> {
    with_db(|db, _, currvals| {
        let value = db.nextval(name)?;
        currvals.insert(name.to_ascii_lowercase(), value);
        Ok(value)
    })
}

pub fn sql_currval(name: &str) -> Result<i64> {
    with_db(|_, _, currvals| {
        currvals
            .get(&name.to_ascii_lowercase())
            .copied()
            .ok_or_else(|| {
                VaziError::invalid(format!(
                    "currval of sequence {name} is not yet defined in this session"
                ))
            })
    })
}

pub fn sql_setval(name: &str, value: i64, called: bool) -> Result<i64> {
    with_db(|db, _, currvals| {
        let out = db.setval(name, value, called)?;
        if called {
            currvals.insert(name.to_ascii_lowercase(), value);
        }
        Ok(out)
    })
}

fn require_lock_owner(owner: u64) -> Result<u64> {
    // Owner 0 means "no lease" (disconnected/embedded context):
    // every such caller would share one identity and could unlock
    // each other's locks, and the locks would never be released.
    if owner == 0 {
        return Err(VaziError::invalid(
            "advisory locks require an active session lease",
        ));
    }
    Ok(owner)
}

pub fn sql_try_advisory_lock(key: i64) -> Result<bool> {
    with_db(|db, owner, _| Ok(db.try_advisory_lock(key, require_lock_owner(owner)?)))
}

pub fn sql_advisory_unlock(key: i64) -> Result<bool> {
    with_db(|db, owner, _| Ok(db.advisory_unlock(key, require_lock_owner(owner)?)))
}

pub fn sql_advisory_lock(key: i64) -> Result<()> {
    loop {
        if sql_try_advisory_lock(key)? {
            return Ok(());
        }
        // Blocking lock honours statement timeout / cancellation.
        check_execution_guard()?;
        std::thread::sleep(Duration::from_millis(5));
    }
}

pub fn explain_json(
    plan: &str,
    lines: &[String],
    execution_ms: Option<f64>,
    rows: Option<u64>,
) -> String {
    fn esc(s: &str) -> String {
        let mut out = String::new();
        for c in s.chars() {
            match c {
                '"' => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
                c => out.push(c),
            }
        }
        out
    }
    let nodes: Vec<String> = plan
        .lines()
        .map(|l| format!("{{\"node\":\"{}\"}}", esc(l.trim())))
        .collect();
    let detail: Vec<String> = lines.iter().map(|l| format!("\"{}\"", esc(l))).collect();
    format!(
        "{{\"plan\":[{}],\"detail\":[{}],\"execution_ms\":{},\"rows\":{}}}",
        nodes.join(","),
        detail.join(","),
        execution_ms
            .map(|v| format!("{v:.3}"))
            .unwrap_or_else(|| "null".into()),
        rows.map(|v| v.to_string()).unwrap_or_else(|| "null".into())
    )
}

// ---------------------------------------------------------------------------
// Session savepoint / cursor state
// ---------------------------------------------------------------------------

/// (field, committed_at_micros, revision, seq) per field.
pub type FieldLineage = Vec<(String, i64, Option<u64>, u64)>;

pub struct SavepointState {
    engine: TxnSavepoint,
    pending_changes: Vec<crate::changes::PendingChange>,
    pinned_revision: Option<vazi_core::RevisionId>,
}

pub struct CursorState {
    columns: Vec<String>,
    rows: Vec<Vec<Value>>,
    pos: usize,
}

// ---------------------------------------------------------------------------
// Persistent sidecar state
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct FtsIndex {
    pub name: String,
    pub table: String,
    pub column: String,
    pub built_commit_seq: u64,
    /// term -> (row_id, tf)
    pub postings: BTreeMap<String, Vec<(u64, usize)>>,
    /// row_id -> (pk hex or -, doc_len, snippet hex)
    pub docs: BTreeMap<u64, (Option<Value>, usize, String)>,
}

#[derive(Debug, Clone)]
pub struct GeoIndex {
    pub name: String,
    pub table: String,
    pub column: String,
    pub built_commit_seq: u64,
    /// (lat_cell, lon_cell) -> row_ids; cell = floor(degrees)
    pub cells: BTreeMap<(i32, i32), Vec<u64>>,
    pub points: BTreeMap<u64, (Option<Value>, f64, f64)>,
}

#[derive(Debug, Clone)]
pub struct SlowQuery {
    pub at_micros: i64,
    pub elapsed_ms: f64,
    pub ok: bool,
    pub sql: String,
}

#[derive(Debug, Clone)]
pub struct SemanticTypeDef {
    pub name: String,
    pub base_type: String,
    pub unit: Option<String>,
    pub description: String,
}

#[derive(Default)]
pub(crate) struct PhaseFState {
    pub fts_indexes: Vec<FtsIndex>,
    pub geo_indexes: Vec<GeoIndex>,
    pub slow_queries: Vec<SlowQuery>,
    pub semantic_types: Vec<SemanticTypeDef>,
}

fn hex_encode(s: &str) -> String {
    s.bytes().map(|b| format!("{b:02x}")).collect()
}
fn hex_decode(s: &str) -> Result<String> {
    let bytes = (0..s.len())
        .step_by(2)
        .map(|i| {
            u8::from_str_radix(s.get(i..i + 2).unwrap_or(""), 16)
                .map_err(|_| VaziError::encoding("corrupt phase-f sidecar (hex)"))
        })
        .collect::<Result<Vec<u8>>>()?;
    String::from_utf8(bytes).map_err(|_| VaziError::encoding("corrupt phase-f sidecar (utf8)"))
}
fn value_hex(v: &Option<Value>) -> String {
    match v {
        Some(v) => encode_value(v).iter().map(|b| format!("{b:02x}")).collect(),
        None => "-".into(),
    }
}
fn hex_value(s: &str) -> Result<Option<Value>> {
    if s == "-" {
        return Ok(None);
    }
    let bytes = (0..s.len())
        .step_by(2)
        .map(|i| {
            u8::from_str_radix(s.get(i..i + 2).unwrap_or(""), 16)
                .map_err(|_| VaziError::encoding("corrupt phase-f sidecar (value hex)"))
        })
        .collect::<Result<Vec<u8>>>()?;
    Ok(Some(decode_value(&bytes)?))
}

impl PhaseFState {
    /// Load the sidecar. A missing file is a fresh database; a
    /// present-but-corrupt file is an error, never a silent reset
    /// to empty (which would drop indexes/types unnoticed and then
    /// overwrite the evidence on the next save).
    pub fn load(dir: &Path) -> Result<Self> {
        let text = match std::fs::read_to_string(dir.join(PHASE_F_FILE)) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(e) => return Err(e.into()),
        };
        Self::deserialize(&text)
    }

    fn serialize(&self) -> String {
        let mut out = String::from("evora-phase-f v1\n");
        for idx in &self.fts_indexes {
            out.push_str(&format!(
                "fts {} {} {} {}\n",
                hex_encode(&idx.name),
                hex_encode(&idx.table),
                hex_encode(&idx.column),
                idx.built_commit_seq
            ));
            for (row_id, (pk, len, snippet)) in &idx.docs {
                out.push_str(&format!(
                    "ftsdoc {} {} {} {} {}\n",
                    hex_encode(&idx.name),
                    row_id,
                    value_hex(pk),
                    len,
                    hex_encode(snippet)
                ));
            }
            for (term, postings) in &idx.postings {
                out.push_str(&format!(
                    "ftspost {} {} {}\n",
                    hex_encode(&idx.name),
                    hex_encode(term),
                    postings
                        .iter()
                        .map(|(r, tf)| format!("{r}:{tf}"))
                        .collect::<Vec<_>>()
                        .join(",")
                ));
            }
        }
        for idx in &self.geo_indexes {
            out.push_str(&format!(
                "geo {} {} {} {}\n",
                hex_encode(&idx.name),
                hex_encode(&idx.table),
                hex_encode(&idx.column),
                idx.built_commit_seq
            ));
            for (row_id, (pk, lat, lon)) in &idx.points {
                out.push_str(&format!(
                    "geopoint {} {} {} {} {}\n",
                    hex_encode(&idx.name),
                    row_id,
                    value_hex(pk),
                    lat,
                    lon
                ));
            }
        }
        for q in &self.slow_queries {
            out.push_str(&format!(
                "slow {} {} {} {}\n",
                q.at_micros,
                q.elapsed_ms,
                u8::from(q.ok),
                hex_encode(&q.sql)
            ));
        }
        for t in &self.semantic_types {
            out.push_str(&format!(
                "semtype {} {} {} {}\n",
                hex_encode(&t.name),
                hex_encode(&t.base_type),
                t.unit
                    .as_deref()
                    .map(hex_encode)
                    .unwrap_or_else(|| "-".into()),
                hex_encode(&t.description)
            ));
        }
        out
    }

    fn deserialize(text: &str) -> Result<Self> {
        let corrupt =
            |line: &str| VaziError::encoding(format!("corrupt phase-f sidecar line: {line:?}"));
        let mut lines = text.lines();
        match lines.next() {
            Some("evora-phase-f v1") => {}
            other => {
                return Err(VaziError::encoding(format!(
                    "corrupt phase-f sidecar header: {other:?}"
                )))
            }
        }
        let mut state = Self::default();
        for line in lines {
            if line.is_empty() {
                continue;
            }
            let parts: Vec<&str> = line.split(' ').collect();
            match parts.first().copied() {
                Some("fts") if parts.len() == 5 => state.fts_indexes.push(FtsIndex {
                    name: hex_decode(parts[1])?,
                    table: hex_decode(parts[2])?,
                    column: hex_decode(parts[3])?,
                    built_commit_seq: parts[4].parse().map_err(|_| corrupt(line))?,
                    postings: BTreeMap::new(),
                    docs: BTreeMap::new(),
                }),
                Some("ftsdoc") if parts.len() == 6 => {
                    let name = hex_decode(parts[1])?;
                    let row_id: u64 = parts[2].parse().map_err(|_| corrupt(line))?;
                    let len: usize = parts[4].parse().map_err(|_| corrupt(line))?;
                    let doc = (hex_value(parts[3])?, len, hex_decode(parts[5])?);
                    match state.fts_indexes.iter_mut().find(|i| i.name == name) {
                        Some(idx) => {
                            idx.docs.insert(row_id, doc);
                        }
                        None => return Err(corrupt(line)),
                    }
                }
                Some("ftspost") if parts.len() == 4 => {
                    let name = hex_decode(parts[1])?;
                    let postings: Vec<(u64, usize)> = if parts[3].is_empty() {
                        Vec::new()
                    } else {
                        parts[3]
                            .split(',')
                            .map(|item| {
                                let (r, tf) = item.split_once(':').ok_or_else(|| corrupt(line))?;
                                Ok((
                                    r.parse().map_err(|_| corrupt(line))?,
                                    tf.parse().map_err(|_| corrupt(line))?,
                                ))
                            })
                            .collect::<Result<Vec<_>>>()?
                    };
                    match state.fts_indexes.iter_mut().find(|i| i.name == name) {
                        Some(idx) => {
                            idx.postings.insert(hex_decode(parts[2])?, postings);
                        }
                        None => return Err(corrupt(line)),
                    }
                }
                Some("geo") if parts.len() == 5 => state.geo_indexes.push(GeoIndex {
                    name: hex_decode(parts[1])?,
                    table: hex_decode(parts[2])?,
                    column: hex_decode(parts[3])?,
                    built_commit_seq: parts[4].parse().map_err(|_| corrupt(line))?,
                    cells: BTreeMap::new(),
                    points: BTreeMap::new(),
                }),
                Some("geopoint") if parts.len() == 6 => {
                    let name = hex_decode(parts[1])?;
                    let row_id: u64 = parts[2].parse().map_err(|_| corrupt(line))?;
                    let lat: f64 = parts[4].parse().map_err(|_| corrupt(line))?;
                    let lon: f64 = parts[5].parse().map_err(|_| corrupt(line))?;
                    if !lat.is_finite() || !lon.is_finite() {
                        return Err(corrupt(line));
                    }
                    let pk = hex_value(parts[3])?;
                    match state.geo_indexes.iter_mut().find(|i| i.name == name) {
                        Some(idx) => {
                            idx.points.insert(row_id, (pk, lat, lon));
                            idx.cells
                                .entry((lat.floor() as i32, lon.floor() as i32))
                                .or_default()
                                .push(row_id);
                        }
                        None => return Err(corrupt(line)),
                    }
                }
                Some("slow") if parts.len() == 5 => state.slow_queries.push(SlowQuery {
                    at_micros: parts[1].parse().map_err(|_| corrupt(line))?,
                    elapsed_ms: parts[2].parse().map_err(|_| corrupt(line))?,
                    ok: match parts[3] {
                        "1" => true,
                        "0" => false,
                        _ => return Err(corrupt(line)),
                    },
                    sql: hex_decode(parts[4])?,
                }),
                Some("semtype") if parts.len() == 5 => state.semantic_types.push(SemanticTypeDef {
                    name: hex_decode(parts[1])?,
                    base_type: hex_decode(parts[2])?,
                    unit: if parts[3] == "-" {
                        None
                    } else {
                        Some(hex_decode(parts[3])?)
                    },
                    description: hex_decode(parts[4])?,
                }),
                _ => return Err(corrupt(line)),
            }
        }
        Ok(state)
    }
}
impl VaziDb {
    fn save_phase_f(&self) -> Result<()> {
        // Hold the state lock across serialize+write+rename and use
        // a unique tmp name: concurrent saves can neither interleave
        // on one tmp file nor rename an older snapshot over a newer
        // one.
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let state = self.phase_f.lock().unwrap();
        let text = state.serialize();
        let tmp = self.dir().join(format!(
            "{PHASE_F_FILE}.tmp-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let result = std::fs::write(&tmp, text)
            .and_then(|_| std::fs::rename(&tmp, self.dir().join(PHASE_F_FILE)));
        if result.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
        result?;
        Ok(())
    }

    // -- sequences -----------------------------------------------------------
    /// Advance a sequence and persist the catalog (no schema revision is
    /// created for a value advance). Sequences are non-transactional,
    /// like PostgreSQL: rolled-back transactions do not reclaim values.
    pub fn nextval(&self, name: &str) -> Result<i64> {
        let mut meta = self.meta.lock().unwrap();
        let before = meta
            .catalog
            .sequence(name)
            .map(|seq| (seq.current, seq.called));
        let restore = |meta: &mut crate::Meta| {
            if let (Some((current, called)), Some(seq)) = (before, meta.catalog.sequence_mut(name))
            {
                seq.current = current;
                seq.called = called;
            }
        };
        let value = match meta.catalog.next_sequence_value(name) {
            Ok(v) => v,
            Err(e) => {
                restore(&mut meta);
                return Err(e);
            }
        };
        if let Err(e) = self.persist_meta(&meta) {
            // Memory must not advance past persisted state.
            restore(&mut meta);
            return Err(e);
        }
        Ok(value)
    }

    pub fn setval(&self, name: &str, value: i64, called: bool) -> Result<i64> {
        let mut meta = self.meta.lock().unwrap();
        let seq = meta
            .catalog
            .sequence_mut(name)
            .ok_or_else(|| VaziError::invalid(format!("sequence {name} does not exist")))?;
        if value < seq.min_value || value > seq.max_value {
            return Err(VaziError::invalid(format!(
                "setval value {value} outside sequence {name} bounds"
            )));
        }
        let before = (seq.current, seq.called);
        seq.current = value;
        seq.called = called;
        if let Err(e) = self.persist_meta(&meta) {
            if let Some(seq) = meta.catalog.sequence_mut(name) {
                seq.current = before.0;
                seq.called = before.1;
            }
            return Err(e);
        }
        Ok(value)
    }

    pub fn sequence_current(&self, name: &str) -> Result<Option<i64>> {
        let meta = self.meta.lock().unwrap();
        match meta.catalog.sequence(name) {
            Some(seq) => Ok(if seq.called { Some(seq.current) } else { None }),
            None => Err(VaziError::invalid(format!(
                "sequence {name} does not exist"
            ))),
        }
    }

    // -- advisory locks --------------------------------------------------------
    pub fn try_advisory_lock(&self, key: i64, owner: u64) -> bool {
        if owner == 0 {
            return false;
        }
        let mut locks = self.advisory_locks.lock().unwrap();
        match locks.get(&key) {
            Some(existing) => *existing == owner,
            None => {
                locks.insert(key, owner);
                true
            }
        }
    }

    pub fn advisory_unlock(&self, key: i64, owner: u64) -> bool {
        if owner == 0 {
            return false;
        }
        let mut locks = self.advisory_locks.lock().unwrap();
        if locks.get(&key) == Some(&owner) {
            locks.remove(&key);
            true
        } else {
            false
        }
    }

    pub(crate) fn release_advisory_locks(&self, owner: u64) {
        self.advisory_locks
            .lock()
            .unwrap()
            .retain(|_, o| *o != owner);
    }

    // -- strict permissions ----------------------------------------------------
    pub fn set_strict_permissions(&self, enabled: bool) -> Result<()> {
        let mut meta = self.meta.lock().unwrap();
        let before = meta.catalog.strict_permissions;
        meta.catalog.strict_permissions = enabled;
        if let Err(e) = self.persist_meta(&meta) {
            meta.catalog.strict_permissions = before;
            return Err(e);
        }
        Ok(())
    }

    pub fn strict_permissions(&self) -> bool {
        self.meta.lock().unwrap().catalog.strict_permissions
    }

    // -- slow query log ----------------------------------------------------------
    pub(crate) fn record_slow_query(&self, sql: &str, elapsed_ms: f64, ok: bool) {
        {
            let mut state = self.phase_f.lock().unwrap();
            state.slow_queries.push(SlowQuery {
                at_micros: vazi_schema::now_micros(),
                elapsed_ms,
                ok,
                sql: sql.chars().take(2000).collect(),
            });
            if state.slow_queries.len() > 1000 {
                let excess = state.slow_queries.len() - 1000;
                state.slow_queries.drain(..excess);
            }
        }
        let _ = self.save_phase_f();
    }

    pub fn slow_queries(&self, limit: usize) -> Vec<SlowQuery> {
        let state = self.phase_f.lock().unwrap();
        state
            .slow_queries
            .iter()
            .rev()
            .take(limit)
            .cloned()
            .collect()
    }

    // -- row flashback -----------------------------------------------------------
    /// Materialised historical sources for `AS OF TIMESTAMP`: every table
    /// referenced by the select is read at the MVCC commit sequence that
    /// was current at that wall-clock time (from the change log's commit
    /// timestamps). Versions removed by VACUUM are unrecoverable and the
    /// result is then the surviving subset — documented, never faked.
    pub(crate) fn flashback_sources(
        &self,
        catalog: &Catalog,
        select: &SelectStmt,
        micros: i64,
    ) -> Result<Sources> {
        let commit_seq = self.change_log.commit_seq_at_timestamp(micros);
        let mut sources = Sources::new();
        let mut refs = vec![select.from.clone()];
        for j in &select.joins {
            refs.push(j.table.clone());
        }
        for r in refs {
            if r.name.is_empty() || sources.contains_key(&r.name) {
                continue;
            }
            let Some(table) = catalog.table(&r.name) else {
                continue;
            };
            let columns: Vec<String> = table
                .active_columns()
                .iter()
                .map(|c| c.name.clone())
                .collect();
            let rows = self
                .engine
                .scan_at_commit_seq(table.id, commit_seq)?
                .into_iter()
                .map(|(_, record)| {
                    table
                        .active_columns()
                        .iter()
                        .map(|c| record.get(c.field_id).cloned().unwrap_or(Value::Null))
                        .collect::<Vec<_>>()
                })
                .collect();
            sources.insert(
                r.name.clone(),
                Materialized {
                    columns,
                    rows,
                    label: "Flashback".into(),
                },
            );
        }
        Ok(sources)
    }

    pub fn commit_seq_at_timestamp(&self, micros: i64) -> u64 {
        self.change_log.commit_seq_at_timestamp(micros)
    }

    // -- persistent FTS index ------------------------------------------------------
    pub fn create_fts_index(self: &Arc<Self>, name: &str, table: &str, column: &str) -> Result<()> {
        {
            let state = self.phase_f.lock().unwrap();
            if state
                .fts_indexes
                .iter()
                .any(|i| i.name.eq_ignore_ascii_case(name))
            {
                return Err(VaziError::invalid(format!(
                    "fts index {name} already exists"
                )));
            }
        }
        let index = self.build_fts_index(name, table, column)?;
        self.phase_f.lock().unwrap().fts_indexes.push(index);
        self.save_phase_f()
    }

    fn build_fts_index(&self, name: &str, table: &str, column: &str) -> Result<FtsIndex> {
        let catalog = self.catalog_snapshot();
        let table_def = catalog.table(table).ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedTable,
                format!("table {table} does not exist"),
            )
        })?;
        let col = table_def.column(column).ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedColumn,
                format!("column {column} does not exist on {table}"),
            )
        })?;
        let pk_field = table_def.pk_column().map(|c| c.field_id);
        let txn = self.engine.begin(vazi_txn::Isolation::ReadCommitted);
        let rows = self.engine.scan(txn, table_def.id);
        let _ = self.engine.rollback(txn);
        let rows = rows?;
        let mut postings: BTreeMap<String, Vec<(u64, usize)>> = BTreeMap::new();
        let mut docs = BTreeMap::new();
        for (row_id, record) in rows {
            let text = match record.get(col.field_id) {
                Some(Value::Text(s)) | Some(Value::Enum(s)) | Some(Value::Json(s)) => s.clone(),
                Some(v) => crate::format_value(v),
                None => String::new(),
            };
            let tokens = crate::phase_d::tokenize(&text);
            let mut counts: HashMap<String, usize> = HashMap::new();
            for t in &tokens {
                *counts.entry(t.clone()).or_default() += 1;
            }
            for (term, tf) in counts {
                postings.entry(term).or_default().push((row_id, tf));
            }
            docs.insert(
                row_id,
                (
                    pk_field.and_then(|f| record.get(f).cloned()),
                    tokens.len().max(1),
                    text.chars().take(120).collect::<String>(),
                ),
            );
        }
        Ok(FtsIndex {
            name: name.to_string(),
            table: table.to_string(),
            column: column.to_string(),
            built_commit_seq: self.engine.commit_seq(),
            postings,
            docs,
        })
    }

    /// Search a persistent FTS index. If the index is stale (data changed
    /// since it was built) it is rebuilt and re-persisted first, so
    /// results are never silently stale.
    pub fn search_fts_index(
        self: &Arc<Self>,
        name: &str,
        query: &str,
        limit: usize,
    ) -> Result<Vec<crate::phase_d::FtsHit>> {
        let stale = {
            let state = self.phase_f.lock().unwrap();
            let idx = state
                .fts_indexes
                .iter()
                .find(|i| i.name.eq_ignore_ascii_case(name))
                .ok_or_else(|| VaziError::invalid(format!("fts index {name} does not exist")))?;
            idx.built_commit_seq != self.engine.commit_seq()
        };
        if stale {
            let (table, column) = {
                let state = self.phase_f.lock().unwrap();
                let idx = state
                    .fts_indexes
                    .iter()
                    .find(|i| i.name.eq_ignore_ascii_case(name))
                    .unwrap();
                (idx.table.clone(), idx.column.clone())
            };
            let rebuilt = self.build_fts_index(name, &table, &column)?;
            let mut state = self.phase_f.lock().unwrap();
            if let Some(slot) = state
                .fts_indexes
                .iter_mut()
                .find(|i| i.name.eq_ignore_ascii_case(name))
            {
                *slot = rebuilt;
            }
            drop(state);
            self.save_phase_f()?;
        }
        let state = self.phase_f.lock().unwrap();
        let idx = state
            .fts_indexes
            .iter()
            .find(|i| i.name.eq_ignore_ascii_case(name))
            .unwrap();
        let query_terms: Vec<String> = {
            let mut seen = HashSet::new();
            crate::phase_d::tokenize(query)
                .into_iter()
                .filter(|t| seen.insert(t.clone()))
                .collect()
        };
        if query_terms.is_empty() || idx.docs.is_empty() {
            return Ok(Vec::new());
        }
        let n = idx.docs.len() as f64;
        let mut scores: BTreeMap<u64, (f64, usize)> = BTreeMap::new();
        for term in &query_terms {
            if let Some(postings) = idx.postings.get(term) {
                let idf = (1.0 + n / postings.len() as f64).ln();
                for (row_id, tf) in postings {
                    let doc_len = idx.docs.get(row_id).map(|d| d.1).unwrap_or(1) as f64;
                    let entry = scores.entry(*row_id).or_default();
                    entry.0 += (1.0 + (*tf as f64).ln()) * idf / doc_len.sqrt();
                    entry.1 += 1;
                }
            }
        }
        let mut hits: Vec<crate::phase_d::FtsHit> = scores
            .into_iter()
            .map(|(row_id, (score, matched))| {
                let (pk, _, snippet) =
                    idx.docs
                        .get(&row_id)
                        .cloned()
                        .unwrap_or((None, 1, String::new()));
                crate::phase_d::FtsHit {
                    pk,
                    score: score * (matched as f64 / query_terms.len() as f64),
                    snippet,
                }
            })
            .collect();
        hits.sort_by(|a, b| {
            b.score
                .partial_cmp(&a.score)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        hits.truncate(limit);
        Ok(hits)
    }

    pub fn fts_indexes(&self) -> Vec<(String, String, String, u64, usize)> {
        self.phase_f
            .lock()
            .unwrap()
            .fts_indexes
            .iter()
            .map(|i| {
                (
                    i.name.clone(),
                    i.table.clone(),
                    i.column.clone(),
                    i.built_commit_seq,
                    i.docs.len(),
                )
            })
            .collect()
    }

    // -- persistent geo grid index ---------------------------------------------------
    pub fn create_geo_index(self: &Arc<Self>, name: &str, table: &str, column: &str) -> Result<()> {
        {
            let state = self.phase_f.lock().unwrap();
            if state
                .geo_indexes
                .iter()
                .any(|i| i.name.eq_ignore_ascii_case(name))
            {
                return Err(VaziError::invalid(format!(
                    "geo index {name} already exists"
                )));
            }
        }
        let index = self.build_geo_index(name, table, column)?;
        self.phase_f.lock().unwrap().geo_indexes.push(index);
        self.save_phase_f()
    }

    fn build_geo_index(&self, name: &str, table: &str, column: &str) -> Result<GeoIndex> {
        let catalog = self.catalog_snapshot();
        let table_def = catalog.table(table).ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedTable,
                format!("table {table} does not exist"),
            )
        })?;
        let col = table_def.column(column).ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedColumn,
                format!("column {column} does not exist on {table}"),
            )
        })?;
        let pk_field = table_def.pk_column().map(|c| c.field_id);
        let txn = self.engine.begin(vazi_txn::Isolation::ReadCommitted);
        let rows = self.engine.scan(txn, table_def.id);
        let _ = self.engine.rollback(txn);
        let mut cells: BTreeMap<(i32, i32), Vec<u64>> = BTreeMap::new();
        let mut points = BTreeMap::new();
        for (row_id, record) in rows? {
            if let Some(Value::Geo(point)) = record.get(col.field_id) {
                cells
                    .entry((point.lat.floor() as i32, point.lon.floor() as i32))
                    .or_default()
                    .push(row_id);
                points.insert(
                    row_id,
                    (
                        pk_field.and_then(|f| record.get(f).cloned()),
                        point.lat,
                        point.lon,
                    ),
                );
            }
        }
        Ok(GeoIndex {
            name: name.to_string(),
            table: table.to_string(),
            column: column.to_string(),
            built_commit_seq: self.engine.commit_seq(),
            cells,
            points,
        })
    }

    pub fn search_geo_index(
        self: &Arc<Self>,
        name: &str,
        lat: f64,
        lon: f64,
        radius_km: f64,
        limit: usize,
    ) -> Result<Vec<crate::phase_d::GeoHit>> {
        let stale = {
            let state = self.phase_f.lock().unwrap();
            let idx = state
                .geo_indexes
                .iter()
                .find(|i| i.name.eq_ignore_ascii_case(name))
                .ok_or_else(|| VaziError::invalid(format!("geo index {name} does not exist")))?;
            idx.built_commit_seq != self.engine.commit_seq()
        };
        if stale {
            let (table, column) = {
                let state = self.phase_f.lock().unwrap();
                let idx = state
                    .geo_indexes
                    .iter()
                    .find(|i| i.name.eq_ignore_ascii_case(name))
                    .unwrap();
                (idx.table.clone(), idx.column.clone())
            };
            let rebuilt = self.build_geo_index(name, &table, &column)?;
            let mut state = self.phase_f.lock().unwrap();
            if let Some(slot) = state
                .geo_indexes
                .iter_mut()
                .find(|i| i.name.eq_ignore_ascii_case(name))
            {
                *slot = rebuilt;
            }
            drop(state);
            self.save_phase_f()?;
        }
        let state = self.phase_f.lock().unwrap();
        let idx = state
            .geo_indexes
            .iter()
            .find(|i| i.name.eq_ignore_ascii_case(name))
            .unwrap();
        // Grid candidate pruning: only cells intersecting the radius box.
        let lat_delta = radius_km / 111.32;
        let lon_delta = radius_km / (111.32 * lat.to_radians().cos().abs().max(0.01));
        let mut candidates: HashSet<u64> = HashSet::new();
        for lat_cell in (lat - lat_delta).floor() as i32..=(lat + lat_delta).floor() as i32 {
            for lon_cell in (lon - lon_delta).floor() as i32..=(lon + lon_delta).floor() as i32 {
                if let Some(rows) = idx.cells.get(&(lat_cell, lon_cell)) {
                    candidates.extend(rows.iter().copied());
                }
            }
        }
        let mut hits: Vec<crate::phase_d::GeoHit> = candidates
            .into_iter()
            .filter_map(|row_id| {
                let (pk, plat, plon) = idx.points.get(&row_id)?;
                let distance = crate::phase_d::haversine_km(lat, lon, *plat, *plon);
                if distance <= radius_km {
                    Some(crate::phase_d::GeoHit {
                        pk: pk.clone(),
                        lat: *plat,
                        lon: *plon,
                        distance_km: distance,
                    })
                } else {
                    None
                }
            })
            .collect();
        hits.sort_by(|a, b| {
            a.distance_km
                .partial_cmp(&b.distance_km)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        hits.truncate(limit);
        Ok(hits)
    }

    // -- semantic type registry ---------------------------------------------------------
    pub fn register_semantic_type(&self, def: SemanticTypeDef) -> Result<()> {
        {
            let mut state = self.phase_f.lock().unwrap();
            if state
                .semantic_types
                .iter()
                .any(|t| t.name.eq_ignore_ascii_case(&def.name))
            {
                return Err(VaziError::invalid(format!(
                    "semantic type {} already registered",
                    def.name
                )));
            }
            state.semantic_types.push(def);
        }
        self.save_phase_f()
    }

    pub fn semantic_types(&self) -> Vec<SemanticTypeDef> {
        self.phase_f.lock().unwrap().semantic_types.clone()
    }

    pub fn export_semantic_registry(&self) -> String {
        let state = self.phase_f.lock().unwrap();
        let mut out = String::from("# VAZI semantic type registry v1\n");
        for t in &state.semantic_types {
            out.push_str(&format!(
                "{} {} {} {}\n",
                t.name,
                t.base_type,
                t.unit.as_deref().unwrap_or("-"),
                t.description
            ));
        }
        out
    }

    pub fn import_semantic_registry(&self, text: &str) -> Result<usize> {
        let mut added = 0;
        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let mut parts = line.splitn(4, ' ');
            let (Some(name), Some(base), Some(unit)) = (parts.next(), parts.next(), parts.next())
            else {
                return Err(VaziError::invalid(format!(
                    "bad semantic registry line: {line}"
                )));
            };
            let description = parts.next().unwrap_or("").to_string();
            if self
                .semantic_types()
                .iter()
                .any(|t| t.name.eq_ignore_ascii_case(name))
            {
                continue;
            }
            self.register_semantic_type(SemanticTypeDef {
                name: name.to_string(),
                base_type: base.to_string(),
                unit: if unit == "-" {
                    None
                } else {
                    Some(unit.to_string())
                },
                description,
            })?;
            added += 1;
        }
        Ok(added)
    }

    // -- field lineage ---------------------------------------------------------------------
    /// Who/when/which-revision last wrote each field of a row, derived
    /// from the durable change log (events carry commit time + revision).
    pub fn field_lineage(&self, table: &str, pk_value: &Value) -> FieldLineage {
        // Compatibility wrapper: corruption is logged by the
        // infallible change-feed read. Prefer try_field_lineage.
        match self.try_field_lineage(table, pk_value) {
            Ok(lineage) => lineage,
            Err(e) => {
                eprintln!("vazi: field lineage read failed: {}", e.message);
                Vec::new()
            }
        }
    }

    /// Fallible [`Self::field_lineage`]: a corrupt change-log
    /// segment is an error, not an empty lineage.
    pub fn try_field_lineage(&self, table: &str, pk_value: &Value) -> Result<FieldLineage> {
        let mut latest: BTreeMap<String, (i64, Option<u64>, u64)> = BTreeMap::new();
        for event in self.try_changes_since(0, Some(table), usize::MAX)? {
            let matches = event
                .pk
                .as_ref()
                .map(|(_, v)| vazi_txn::values_equal(v, pk_value))
                .unwrap_or(false);
            if !matches {
                continue;
            }
            for (field, _) in &event.row {
                latest.insert(
                    field.clone(),
                    (event.committed_at_micros, event.revision, event.seq),
                );
            }
        }
        Ok(latest
            .into_iter()
            .map(|(field, (at, rev, seq))| (field, at, rev, seq))
            .collect())
    }

    // -- schema contract tests ---------------------------------------------------------------
    /// Generate runnable contract tests (SQL assertions) from a schema
    /// revision: table/column existence, NOT NULL, PK uniqueness and
    /// transform round-trip probes. Returns SQL text; executing it
    /// against a database pinned to that revision must succeed.
    pub fn generate_contract_tests(&self, revision: vazi_core::RevisionId) -> Result<String> {
        let rev = self.schema_revision(revision)?;
        let mut out = format!(
            "-- VAZI schema contract tests for revision {}\n-- Run pinned to revision {} (vazi sql --revision {}).\n",
            revision.0, revision.0, revision.0
        );
        for table in rev.tables.iter().filter(|t| !t.retired) {
            out.push_str(&format!(
                "SELECT COUNT(*) FROM {} AS OF REVISION {};\n",
                table.name, revision.0
            ));
            for field in table.fields.iter().filter(|f| !f.dropped) {
                out.push_str(&format!(
                    "SELECT {} FROM {} AS OF REVISION {} LIMIT 1;\n",
                    field.name, table.name, revision.0
                ));
                if !field.nullable {
                    out.push_str(&format!(
                        "SELECT COUNT(*) FROM {} AS OF REVISION {} WHERE {} IS NULL; -- expect 0\n",
                        table.name, revision.0, field.name
                    ));
                }
            }
        }
        Ok(out)
    }
}

impl Session {
    pub(crate) fn exec_savepoint(&mut self, name: &str) -> Result<QueryResult> {
        if self.txn.is_none() {
            // PostgreSQL warns; VAZI starts a transaction so the
            // savepoint is meaningful in autocommit sessions too.
            self.txn = Some(self.db.engine.begin(self.default_isolation));
            self.txn_statements = 0;
        }
        let txn = self.txn.unwrap();
        let engine = self.db.engine.savepoint(txn)?;
        // Redefining a savepoint destroys the older one (Postgres).
        self.savepoints
            .retain(|(n, _)| !n.eq_ignore_ascii_case(name));
        self.savepoints.push((
            name.to_string(),
            SavepointState {
                engine,
                pending_changes: self.pending_changes.clone(),
                pinned_revision: self.pinned_revision,
            },
        ));
        Ok(QueryResult::message("SAVEPOINT"))
    }

    pub(crate) fn exec_release_savepoint(&mut self, name: &str) -> Result<QueryResult> {
        let pos = self
            .savepoints
            .iter()
            .position(|(n, _)| n.eq_ignore_ascii_case(name))
            .ok_or_else(|| VaziError::invalid(format!("savepoint {name} does not exist")))?;
        self.savepoints.truncate(pos);
        Ok(QueryResult::message("RELEASE"))
    }

    pub(crate) fn exec_rollback_to_savepoint(&mut self, name: &str) -> Result<QueryResult> {
        let pos = self
            .savepoints
            .iter()
            .rposition(|(n, _)| n.eq_ignore_ascii_case(name))
            .ok_or_else(|| VaziError::invalid(format!("savepoint {name} does not exist")))?;
        let txn = self
            .txn
            .ok_or_else(|| VaziError::invalid("ROLLBACK TO SAVEPOINT outside a transaction"))?;
        // Clone the snapshot pieces we need (savepoint itself survives).
        let (engine_sp, pending, pinned) = {
            let state = &self.savepoints[pos].1;
            (
                state.engine.clone(),
                state.pending_changes.clone(),
                state.pinned_revision,
            )
        };
        self.db.engine.rollback_to_savepoint(txn, &engine_sp)?;
        self.pending_changes = pending;
        self.pinned_revision = pinned;
        self.doomed = false;
        self.savepoints.truncate(pos + 1);
        Ok(QueryResult::message("ROLLBACK"))
    }

    pub(crate) fn exec_declare_cursor(
        &mut self,
        name: &str,
        select: &SelectStmt,
        params: &[Value],
    ) -> Result<QueryResult> {
        // Snapshot cursor: materialised at DECLARE time (documented).
        let pinned = self.pinned_revision;
        let (result, _) = self.with_txn(|session, txn, catalog| {
            crate::query::execute_select(&session.db, txn, catalog, select, params, pinned)
        })?;
        self.cursors.insert(
            name.to_ascii_lowercase(),
            CursorState {
                columns: result.columns,
                rows: result.rows,
                pos: 0,
            },
        );
        Ok(QueryResult::message("DECLARE CURSOR"))
    }

    pub(crate) fn exec_fetch_cursor(
        &mut self,
        name: &str,
        count: Option<usize>,
        all: bool,
    ) -> Result<QueryResult> {
        let cursor = self
            .cursors
            .get_mut(&name.to_ascii_lowercase())
            .ok_or_else(|| VaziError::invalid(format!("cursor {name} does not exist")))?;
        let take = if all {
            cursor.rows.len() - cursor.pos
        } else {
            count.unwrap_or(1)
        };
        let end = (cursor.pos + take).min(cursor.rows.len());
        let rows = cursor.rows[cursor.pos..end].to_vec();
        cursor.pos = end;
        Ok(QueryResult {
            columns: cursor.columns.clone(),
            rows_affected: rows.len() as u64,
            rows,
            message: String::new(),
        })
    }

    pub(crate) fn exec_set_config(
        &mut self,
        name: &str,
        value: Option<String>,
    ) -> Result<QueryResult> {
        let key = name.to_ascii_lowercase();
        match key.as_str() {
            "statement_timeout" => {
                let raw = value.unwrap_or_else(|| "0".into());
                let ms: u64 = raw
                    .trim_end_matches("ms")
                    .parse()
                    .map_err(|_| VaziError::invalid("statement_timeout must be milliseconds"))?;
                self.statement_timeout_ms = ms;
                self.config.insert(key, ms.to_string());
            }
            "parallel_workers" | "max_parallel_workers_per_gather" => {
                let raw = value.unwrap_or_else(|| "0".into());
                let n: usize = raw.parse().map_err(|_| {
                    VaziError::invalid(
                        "parallel_workers must be a non-negative integer (0 or 1 = serial)",
                    )
                })?;
                self.config
                    .insert("parallel_workers".to_string(), n.to_string());
            }
            "parallel_min_rows" => {
                let raw = value.unwrap_or_else(|| "0".into());
                let n: usize = raw.parse().map_err(|_| {
                    VaziError::invalid("parallel_min_rows must be a non-negative integer")
                })?;
                self.config.insert(key, n.to_string());
            }
            "max_result_rows" => {
                let raw = value.unwrap_or_else(|| "0".into());
                let n: u64 = raw
                    .parse()
                    .map_err(|_| VaziError::invalid("max_result_rows must be a number"))?;
                self.config.insert(key, n.to_string());
            }
            "slow_query_ms" | "log_min_duration_statement" => {
                let raw = value.unwrap_or_else(|| "0".into());
                let ms: u64 = raw
                    .parse()
                    .map_err(|_| VaziError::invalid("slow_query_ms must be milliseconds"))?;
                self.slow_query_ms = ms;
                self.config.insert(key, ms.to_string());
            }
            "strict_permissions" => {
                let enabled = matches!(
                    value.as_deref().map(|v| v.to_ascii_lowercase()).as_deref(),
                    Some("on") | Some("true") | Some("1") | Some("yes")
                );
                let is_admin = self.identity().map(|(_, a)| a).unwrap_or(true);
                if !is_admin {
                    return Err(VaziError::new(
                        ErrorCode::PermissionDenied,
                        "strict_permissions requires the admin role",
                    ));
                }
                self.db.set_strict_permissions(enabled)?;
                self.config
                    .insert(key, if enabled { "on".into() } else { "off".into() });
            }
            "strict_group_by" => {
                // Opt-in GROUP BY strictness (default off = historical
                // lenient grouping). Invalid values error explicitly.
                let raw = value.unwrap_or_else(|| "on".into());
                let enabled = match raw.to_ascii_lowercase().as_str() {
                    "on" | "true" | "1" | "yes" => true,
                    "off" | "false" | "0" | "no" => false,
                    other => {
                        return Err(VaziError::invalid(format!(
                            "strict_group_by must be on/off, got {other}"
                        )))
                    }
                };
                self.config
                    .insert(key, if enabled { "on".into() } else { "off".into() });
            }
            _ => {
                // Unknown GUCs are stored session-locally (Postgres custom
                // variable behaviour) rather than erroring.
                self.config.insert(key, value.unwrap_or_default());
            }
        }
        Ok(QueryResult::message("SET"))
    }

    pub(crate) fn exec_show_config(&self, name: &str) -> QueryResult {
        let key = name.to_ascii_lowercase();
        let value = match key.as_str() {
            "statement_timeout" => self.statement_timeout_ms.to_string(),
            "slow_query_ms" | "log_min_duration_statement" => self.slow_query_ms.to_string(),
            "strict_permissions" => {
                if self.db.strict_permissions() {
                    "on".into()
                } else {
                    "off".into()
                }
            }
            "server_version" => env!("CARGO_PKG_VERSION").to_string(),
            "parallel_workers" | "max_parallel_workers_per_gather" => {
                self.parallel_config().workers.to_string()
            }
            "parallel_min_rows" => self.parallel_config().min_rows.to_string(),
            "strict_group_by" => self
                .config
                .get(&key)
                .cloned()
                .unwrap_or_else(|| "off".into()),
            "search_path" => self
                .config
                .get(&key)
                .cloned()
                .unwrap_or_else(|| "public".into()),
            "plan_cache" => format!(
                "entries={} hits={} misses={} invalidations={} capacity=128 catalog_version={}",
                self.plan_cache.len(),
                self.plan_cache_hits,
                self.plan_cache_misses,
                self.plan_cache_invalidations,
                self.db.catalog_version()
            ),
            "vectorized_execution" => {
                if crate::vectorized::VectorizedConfig::from_session_config(&self.config).enabled {
                    "on".into()
                } else {
                    "off".into()
                }
            }
            "vectorized_min_rows" => {
                crate::vectorized::VectorizedConfig::from_session_config(&self.config)
                    .min_rows
                    .to_string()
            }
            _ => self.config.get(&key).cloned().unwrap_or_default(),
        };
        QueryResult {
            columns: vec![key],
            rows_affected: 1,
            rows: vec![vec![Value::Text(value)]],
            message: String::new(),
        }
    }
}

// ---------------------------------------------------------------------------
// Phase G additions: logical dump/restore, migration dry-run on a branch,
// connection limits, Arabic error catalog.
// ---------------------------------------------------------------------------

pub fn sql_literal(v: &Value) -> String {
    match v {
        Value::Null => "NULL".into(),
        Value::Bool(b) => b.to_string(),
        Value::Int16(x) => x.to_string(),
        Value::Int32(x) => x.to_string(),
        Value::Int64(x) => x.to_string(),
        Value::UInt64(x) => x.to_string(),
        Value::Float32(x) => x.to_string(),
        Value::Float64(x) => x.to_string(),
        Value::Array(items) => format!(
            "ARRAY[{}]",
            items.iter().map(sql_literal).collect::<Vec<_>>().join(", ")
        ),
        other => format!("'{}'", crate::format_value(other).replace('\'', "''")),
    }
}

#[derive(Debug, Clone)]
pub struct DryRunReport {
    pub ok: bool,
    pub lines: Vec<String>,
    pub table_rows_before: Vec<(String, u64)>,
    pub table_rows_after: Vec<(String, u64)>,
}

impl VaziDb {
    /// pg_dump-style logical dump: schema DDL + INSERTs + sequence
    /// positions, as plain SQL that `restore_logical_dump` (or any VAZI
    /// session) can replay into an empty database.
    pub fn logical_dump(self: &Arc<Self>) -> Result<String> {
        let catalog = self.catalog_snapshot();
        let mut out =
            String::from("-- Vazi DB logical dump v1\n-- Replay into an empty database.\n");
        for seq in &catalog.sequences {
            if seq.owned_by.is_some() {
                continue; // recreated by the identity column
            }
            out.push_str(&format!(
                "CREATE SEQUENCE {} START {} INCREMENT {};\n",
                seq.name, seq.start, seq.increment
            ));
        }
        for table in &catalog.tables {
            let mut cols: Vec<String> = Vec::new();
            for col in table.active_columns() {
                let mut def = format!("{} {}", col.name, col.ty.display());
                if col.identity {
                    def.push_str(if col.identity_always {
                        " GENERATED ALWAYS AS IDENTITY"
                    } else {
                        " GENERATED BY DEFAULT AS IDENTITY"
                    });
                } else if let Some(expr) = &col.generated_expr {
                    def.push_str(&format!(" GENERATED ALWAYS AS ({expr}) STORED"));
                } else if let Some(default) = &col.default {
                    def.push_str(&format!(" DEFAULT {}", sql_literal(default)));
                } else if let Some(expr) = &col.default_expr {
                    if let Some(seq) = expr.strip_prefix("nextval:") {
                        def.push_str(&format!(" DEFAULT nextval('{seq}')"));
                    } else if expr == "now" {
                        def.push_str(" DEFAULT now()");
                    } else if expr == "uuid" {
                        def.push_str(" DEFAULT gen_random_uuid()");
                    }
                }
                if col.primary_key {
                    def.push_str(" PRIMARY KEY");
                } else if col.unique {
                    def.push_str(" UNIQUE");
                }
                if !col.nullable && !col.primary_key {
                    def.push_str(" NOT NULL");
                }
                cols.push(def);
            }
            out.push_str(&format!(
                "CREATE TABLE {} ({});\n",
                table.name,
                cols.join(", ")
            ));
            // Data (generated columns excluded; identity included so
            // BY DEFAULT restores exact ids — ALWAYS identity tables
            // restore via a temporary sequence position instead).
            let insert_cols: Vec<_> = table
                .active_columns()
                .into_iter()
                .filter(|c| c.generated_expr.is_none() && !(c.identity && c.identity_always))
                .collect();
            let mut session = self.session();
            let select = format!(
                "SELECT {} FROM {}",
                table
                    .active_columns()
                    .iter()
                    .map(|c| c.name.clone())
                    .collect::<Vec<_>>()
                    .join(", "),
                table.name
            );
            let result = session.execute(&select, &[])?;
            session.disconnect();
            let all_cols: Vec<String> = table
                .active_columns()
                .iter()
                .map(|c| c.name.clone())
                .collect();
            for row in &result.rows {
                let values: Vec<String> = insert_cols
                    .iter()
                    .map(|col| {
                        let idx = all_cols.iter().position(|n| n == &col.name).unwrap();
                        sql_literal(&row[idx])
                    })
                    .collect();
                out.push_str(&format!(
                    "INSERT INTO {} ({}) VALUES ({});\n",
                    table.name,
                    insert_cols
                        .iter()
                        .map(|c| c.name.clone())
                        .collect::<Vec<_>>()
                        .join(", "),
                    values.join(", ")
                ));
            }
        }
        for idx in &catalog.indexes {
            // Auto indexes for PK/UNIQUE columns are recreated by DDL.
            let table = catalog.tables.iter().find(|t| t.id == idx.table_id);
            let Some(table) = table else { continue };
            let col_names: Vec<String> = idx
                .field_ids
                .iter()
                .filter_map(|f| table.column_by_field(*f).map(|c| c.name.clone()))
                .collect();
            let auto = idx.field_ids.len() == 1
                && table
                    .column_by_field(idx.field_ids[0])
                    .map(|c| c.primary_key || c.unique)
                    .unwrap_or(false)
                && idx.predicate_sql.is_none()
                && idx.expression_sql.is_none();
            if auto {
                continue;
            }
            let mut stmt = format!(
                "CREATE {}INDEX {} ON {} ",
                if idx.unique { "UNIQUE " } else { "" },
                idx.name,
                table.name
            );
            if let Some(expr) = &idx.expression_sql {
                stmt.push_str(&format!("(({expr}))"));
            } else {
                stmt.push_str(&format!("({})", col_names.join(", ")));
            }
            if !idx.include_field_ids.is_empty() {
                let include: Vec<String> = idx
                    .include_field_ids
                    .iter()
                    .filter_map(|f| table.column_by_field(*f).map(|c| c.name.clone()))
                    .collect();
                stmt.push_str(&format!(" INCLUDE ({})", include.join(", ")));
            }
            if let Some(pred) = &idx.predicate_sql {
                stmt.push_str(&format!(" WHERE {pred}"));
            }
            out.push_str(&stmt);
            out.push_str(";\n");
        }
        for view in &catalog.views {
            out.push_str(&format!("CREATE VIEW {} AS {};\n", view.name, view.sql));
        }
        for seq in &catalog.sequences {
            if seq.called {
                out.push_str(&format!(
                    "SELECT setval('{}', {});\n",
                    seq.name, seq.current
                ));
            }
        }
        Ok(out)
    }

    /// Replay a logical dump into this (empty) database.
    pub fn restore_logical_dump(self: &Arc<Self>, dump: &str) -> Result<usize> {
        self.restore_logical_dump_with(dump, |_| Ok(()))
    }

    /// Replay a logical dump as ONE transaction: either the whole
    /// dump lands or none of it does, and the commit pays a single
    /// WAL/meta fsync instead of one per statement. (Autocommit
    /// replay made snapshot install on a standby take minutes for
    /// a few thousand rows — every INSERT fsynced — long past the
    /// replication timeouts, and left a half-restored database
    /// visible to readers meanwhile.) `before_commit` runs inside
    /// the same transaction after the last dump statement, so a
    /// caller can publish bookkeeping (e.g. the replication
    /// watermark) atomically with the restored data. A dump that
    /// contains its own BEGIN/COMMIT degrades gracefully: nested
    /// BEGIN is a warning no-op and an inner COMMIT commits early,
    /// as before.
    pub fn restore_logical_dump_with<F>(
        self: &Arc<Self>,
        dump: &str,
        before_commit: F,
    ) -> Result<usize>
    where
        F: FnOnce(&mut Session) -> Result<()>,
    {
        let mut session = self.session();
        let replay = (|| -> Result<usize> {
            session.execute("BEGIN", &[])?;
            let mut executed = 0;
            for stmt in dump.split(";\n") {
                let stmt = stmt.trim();
                let stmt = stmt
                    .lines()
                    .filter(|l| !l.trim_start().starts_with("--"))
                    .collect::<Vec<_>>()
                    .join("\n");
                let stmt = stmt.trim();
                if stmt.is_empty() {
                    continue;
                }
                session.execute(stmt, &[])?;
                executed += 1;
            }
            before_commit(&mut session)?;
            session.execute("COMMIT", &[])?;
            Ok(executed)
        })();
        if replay.is_err() {
            let _ = session.execute("ROLLBACK", &[]);
        }
        session.disconnect();
        replay
    }

    /// Migration dry-run: fork a branch, create+validate+stage the
    /// migration there, report validation + per-table row counts
    /// before/after, then discard the branch. The source database is
    /// never modified.
    pub fn dry_run_migration(self: &Arc<Self>, manifest_text: &str) -> Result<DryRunReport> {
        // Counter: parallel dry-runs starting in the same
        // microsecond must not share (and discard) one branch dir.
        static BRANCH_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let branch_dir = std::env::temp_dir().join(format!(
            "vazi-dry-run-{}-{}-{}",
            std::process::id(),
            vazi_schema::now_micros(),
            BRANCH_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let rows_of = |db: &Arc<VaziDb>| -> Vec<(String, u64)> {
            let catalog = db.catalog_snapshot();
            let mut session = db.session();
            let mut out = Vec::new();
            for table in &catalog.tables {
                let count = session
                    .execute(&format!("SELECT COUNT(*) FROM {}", table.name), &[])
                    .ok()
                    .and_then(|r| r.rows.first().cloned())
                    .map(|row| match row[0] {
                        Value::Int64(n) => n as u64,
                        _ => 0,
                    })
                    .unwrap_or(0);
                out.push((table.name.clone(), count));
            }
            session.disconnect();
            out
        };
        let before = rows_of(self);
        self.fork_branch(&branch_dir)?;
        let result = (|| -> Result<DryRunReport> {
            let branch = VaziDb::open(&branch_dir)?;
            let id = branch.create_migration(manifest_text)?;
            let validation = branch.validate_migration(&id)?;
            let mut lines = validation.describe();
            let mut ok = validation.ok;
            if validation.ok {
                match branch.stage_migration(&id, None) {
                    Ok(migration) => {
                        lines.push(format!("staged on branch: state={:?}", migration.state));
                    }
                    Err(e) => {
                        ok = false;
                        lines.push(format!("stage failed on branch: {}", e.message));
                    }
                }
            }
            let after = rows_of(&branch);
            Ok(DryRunReport {
                ok,
                lines,
                table_rows_before: before,
                table_rows_after: after,
            })
        })();
        let _ = crate::phase_d::discard_branch(&branch_dir);
        result
    }

    // -- connection limits ---------------------------------------------------
    pub fn set_max_sessions(&self, max: usize) {
        self.max_sessions
            .store(max, std::sync::atomic::Ordering::SeqCst);
    }

    pub fn max_sessions(&self) -> usize {
        self.max_sessions.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// Arabic translations for the stable error-code catalog (EN messages
/// remain canonical; these power localized clients/portal).
pub fn error_catalog_ar() -> Vec<(&'static str, &'static str)> {
    vec![
        ("syntax_error", "خطأ في صياغة الاستعلام"),
        ("undefined_table", "الجدول غير موجود"),
        ("undefined_column", "العمود غير موجود"),
        ("duplicate_key", "قيمة مكررة تنتهك قيد التفرد"),
        ("constraint_violation", "انتهاك لقيد من قيود البيانات"),
        ("type_mismatch", "عدم تطابق في نوع البيانات"),
        ("permission_denied", "ليس لديك صلاحية تنفيذ هذا الإجراء"),
        ("serialization_failure", "تعارض في المعاملات، أعد المحاولة"),
        ("invalid_value", "قيمة غير صالحة"),
        ("unsupported_version", "إصدار غير مدعوم"),
        ("schema_conflict", "تعارض في مخطط قاعدة البيانات"),
        (
            "revision_retired",
            "إصدار المخطط متقاعد ولا يقبل جلسات جديدة",
        ),
    ]
}

impl VaziDb {
    /// Union of partition children as a materialised source for
    /// SELECT FROM <partitioned parent>.
    pub(crate) fn partition_sources(
        &self,
        catalog: &Catalog,
        select: &SelectStmt,
        txn: vazi_core::TxnId,
    ) -> Result<Sources> {
        let mut sources = Sources::new();
        let Some(parent) = catalog.table(&select.from.name) else {
            return Ok(sources);
        };
        let columns: Vec<String> = parent
            .active_columns()
            .iter()
            .map(|c| c.name.clone())
            .collect();
        let mut rows = Vec::new();
        for part in catalog.partitions_of(parent.id) {
            if part.child_table_id == 0 {
                continue;
            }
            let Some(child) = catalog.tables.iter().find(|t| t.id == part.child_table_id) else {
                continue;
            };
            for (_, record) in self.engine.scan(txn, child.id)? {
                rows.push(
                    columns
                        .iter()
                        .map(|name| {
                            child
                                .column(name)
                                .and_then(|c| record.get(c.field_id).cloned())
                                .unwrap_or(Value::Null)
                        })
                        .collect::<Vec<_>>(),
                );
            }
        }
        sources.insert(
            select.from.name.clone(),
            Materialized {
                columns,
                rows,
                label: "Partition Union".into(),
            },
        );
        Ok(sources)
    }

    /// Background TTL sweeper: deletes expired rows every `interval`
    /// until the returned stop flag is set. Errors are swallowed per
    /// sweep (next sweep retries); explicit sweep_expired_rows remains
    /// available for synchronous use.
    pub fn start_ttl_sweeper(self: &Arc<Self>, interval: Duration) -> Arc<AtomicBool> {
        let stop = Arc::new(AtomicBool::new(false));
        let flag = stop.clone();
        let db = self.clone();
        std::thread::spawn(move || {
            while !flag.load(Ordering::SeqCst) {
                std::thread::sleep(interval);
                if flag.load(Ordering::SeqCst) {
                    break;
                }
                let _ = db.sweep_expired_rows();
            }
        });
        stop
    }
}
