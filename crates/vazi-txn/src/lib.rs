//! Vazi DB Phase 2: MVCC transaction engine over the Phase-1 heap.
//!
//! Model
//! -----
//! Every row version is a heap record carrying system fields
//! (kind/table_id/row_id/xmin/xmin_seq/xmax/xmax_seq) plus the user fields
//! keyed by stable `FieldId`. A version is visible to a snapshot with
//! commit-sequence `S` iff `xmin_seq <= S` and (`xmax_seq` is absent or
//! `xmax_seq > S`). Updates create a new version and stamp the old
//! version's `xmax`; deletes only stamp `xmax`.
//!
//! Writes are buffered in the transaction's write set and materialised at
//! commit as ONE Phase-1 storage transaction, so the WAL contains
//! Begin/Put/Delete/Commit frames and recovery replays the version writes
//! iff the Commit frame was fsynced. Uncommitted versions therefore never
//! reach the heap or WAL-visible state: no dirty reads, atomic commit,
//! crash-during-commit resolves to all-or-nothing via WAL replay.
//! Rollback of a write transaction writes Begin/Abort WAL frames.
//!
//! Isolation (exact guarantees)
//! ---------------------------
//! - READ COMMITTED: snapshot refreshed at each statement boundary
//!   (`begin_statement`). No dirty reads; non-repeatable reads and lost
//!   updates based on stale application reads are possible (as in SQL RC).
//! - REPEATABLE READ: one snapshot for the whole transaction (stable
//!   reads, no phantoms within the snapshot). Write-write conflicts are
//!   first-committer-wins: updating/deleting a row whose latest committed
//!   version changed after the snapshot aborts with SerializationFailure.
//! - SERIALIZABLE (SSI-lite / optimistic validation): RR snapshot plus
//!   read-set validation at commit for write transactions. Point reads are
//!   validated per row; scans/index scans are validated conservatively at
//!   table granularity (any version in a scanned table committed after the
//!   snapshot aborts the committer). This prevents write skew and phantoms
//!   for the validated read set, at the cost of false-positive aborts when
//!   a concurrent transaction touched an unrelated row of a scanned table.
//!   Read-only serializable transactions always commit (snapshot is
//!   consistent). It is NOT full SSI predicate locking; the guarantee is
//!   exactly the validation rule above.
//!
//! Locking / deadlock: row write locks and unique-key locks are try-locks
//! (no-wait). A conflicting writer fails immediately with LockConflict and
//! its transaction is doomed (must roll back); because nothing ever waits,
//! deadlock is impossible by construction. Retry is the caller's job.
//!
//! Phase A: `vacuum` garbage-collects versions no active snapshot can
//! see (and dropped-table chains when given the live table set), then
//! compacts storage. Indexes are composite-capable and persist as
//! on-disk B+Tree pages (see vazi-storage); registration loads them
//! from disk when their stamp is current, delta-applies newer rows, or
//! rebuilds — `index_stats` reports which. Single process (threads OK
//! via `Arc<MvccEngine>`).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::Mutex;
use vazi_core::{ErrorCode, FieldId, RecordId, Result, TxnId, VaziError};
use vazi_storage::{BPlusTree, Database, DatabaseConfig};
use vazi_types::{encode_composite_key, encode_sortable_key, Decimal, Record, Value};

// System field ids inside version/catalog heap records (user FieldIds are
// assigned by the catalog from 1000 upward, far below these).
const F_KIND: FieldId = FieldId(900_000);
const F_TABLE: FieldId = FieldId(900_001);
const F_ROW: FieldId = FieldId(900_002);
const F_XMIN: FieldId = FieldId(900_003);
const F_XMIN_SEQ: FieldId = FieldId(900_004);
const F_XMAX: FieldId = FieldId(900_005);
const F_XMAX_SEQ: FieldId = FieldId(900_006);
const F_CATALOG_TEXT: FieldId = FieldId(900_010);
const F_BLOB_KEY: FieldId = FieldId(900_020);
const F_BLOB_SEQ: FieldId = FieldId(900_021);
const F_BLOB_DATA: FieldId = FieldId(900_022);
const KIND_VERSION: i64 = 1;
const KIND_CATALOG: i64 = 2;
const KIND_BLOB: i64 = 3;
/// Blob chunk size in bytes (chunked on char boundaries). Was 3000
/// bytes from before overflow pages existed; with overflow chains a
/// chunk record may span pages, so 512 KiB keeps catalog/change-log
/// blobs at a sane record count (a 256 MiB blob is 512 records, not
/// ~89k). Old blobs with small chunks load unchanged — chunk size is
/// a write-side choice, sequence order is the format.
const BLOB_CHUNK_BYTES: usize = 512 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Isolation {
    ReadCommitted,
    RepeatableRead,
    Serializable,
}

impl Isolation {
    pub fn parse(s: &str) -> Result<Self> {
        match s.to_ascii_uppercase().replace(['-', '_'], " ").trim() {
            "READ COMMITTED" | "RC" => Ok(Self::ReadCommitted),
            "REPEATABLE READ" | "RR" => Ok(Self::RepeatableRead),
            "SERIALIZABLE" | "SER" => Ok(Self::Serializable),
            other => Err(VaziError::invalid(format!(
                "unknown isolation level: {other}"
            ))),
        }
    }
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::ReadCommitted => "READ COMMITTED",
            Self::RepeatableRead => "REPEATABLE READ",
            Self::Serializable => "SERIALIZABLE",
        }
    }
}

/// Secondary index definition registered with the engine. The catalog owns
/// these definitions; the engine maintains the B+Tree and unique checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexDef {
    pub id: u64,
    pub name: String,
    pub table_id: u64,
    /// Indexed fields in key order (composite indexes supported).
    pub fields: Vec<FieldId>,
    pub unique: bool,
}

/// How an index tree was obtained at registration (Phase A honesty:
/// disk-loaded vs rebuilt is observable, never claimed blindly).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexSource {
    /// Loaded from validated on-disk B+Tree pages, stamp current.
    Disk,
    /// Loaded from disk, then rows changed since the stamp re-applied.
    DiskDelta,
    /// No usable persisted pages; built by scanning version chains.
    Rebuilt,
    /// Persisted pages failed validation/checksum; rebuilt from heap.
    RebuiltCorrupt,
}

#[derive(Debug, Clone)]
pub struct IndexStats {
    pub id: u64,
    pub name: String,
    pub entries: usize,
    pub pages: usize,
    pub source: IndexSource,
    pub stamp: u64,
    pub persisted: bool,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct VacuumReport {
    pub versions_removed: usize,
    pub rows_removed: usize,
    pub pages_before: u64,
    pub pages_after: u64,
    pub bytes_before: u64,
    pub bytes_after: u64,
    pub free_pages: usize,
}

#[derive(Debug, Clone)]
pub enum IndexBounds {
    /// Equality on a key prefix (all fields for a full-key lookup).
    Eq(Vec<Value>),
    /// Range on a key prefix: lo/hi are prefix tuples.
    Range {
        lo: Option<Vec<Value>>,
        hi: Option<Vec<Value>>,
    },
}

/// Equality-canonical key: numeric values that are mathematically equal
/// (1, 1.0, 1.00) map to the same key; other values use the sortable key.
pub fn canonical_key(v: &Value) -> Vec<u8> {
    match v {
        Value::Int16(x) => canonical_decimal(Decimal {
            scaled: *x as i128,
            scale: 0,
        }),
        Value::Int32(x) => canonical_decimal(Decimal {
            scaled: *x as i128,
            scale: 0,
        }),
        Value::Int64(x) => canonical_decimal(Decimal {
            scaled: *x as i128,
            scale: 0,
        }),
        Value::UInt64(x) => canonical_decimal(Decimal {
            scaled: *x as i128,
            scale: 0,
        }),
        Value::Decimal(d) => canonical_decimal(*d),
        Value::Money(m) => {
            let mut k = b"money:".to_vec();
            k.extend_from_slice(&m.currency);
            k.extend_from_slice(&m.minor.to_le_bytes());
            k
        }
        Value::Float32(x) => match Decimal::parse(&format!("{x}")) {
            Ok(d) => canonical_decimal(d),
            Err(_) => encode_sortable_key(v),
        },
        Value::Array(items) => {
            let mut k = b"array:".to_vec();
            for it in items {
                let c = canonical_key(it);
                k.extend_from_slice(&(c.len() as u32).to_le_bytes());
                k.extend_from_slice(&c);
            }
            k
        }
        other => encode_sortable_key(other),
    }
}

fn canonical_decimal(mut d: Decimal) -> Vec<u8> {
    while d.scale > 0 && d.scaled % 10 == 0 {
        d.scaled /= 10;
        d.scale -= 1;
    }
    if d.scaled == 0 {
        d.scale = 0;
    }
    let mut k = b"num:".to_vec();
    k.extend_from_slice(&d.scaled.to_le_bytes());
    k.push(d.scale);
    k
}

pub fn values_equal(a: &Value, b: &Value) -> bool {
    if a == b {
        return true;
    }
    // Floats compare numerically against ints/decimals.
    let fa = as_f64(a);
    let fb = as_f64(b);
    if let (Some(x), Some(y)) = (fa, fb) {
        if matches!(a, Value::Float64(_) | Value::Float32(_))
            || matches!(b, Value::Float64(_) | Value::Float32(_))
        {
            return x == y;
        }
    }
    canonical_key(a) == canonical_key(b)
}

pub fn as_f64(v: &Value) -> Option<f64> {
    Some(match v {
        Value::Int16(x) => *x as f64,
        Value::Int32(x) => *x as f64,
        Value::Int64(x) => *x as f64,
        Value::UInt64(x) => *x as f64,
        Value::Float64(x) => *x,
        Value::Float32(x) => *x as f64,
        Value::Length(q) | Value::Weight(q) | Value::Temperature(q) | Value::Duration(q) => {
            let d = q.base_amount();
            d.scaled as f64 / 10f64.powi(d.scale as i32)
        }
        Value::Decimal(d) => d.scaled as f64 / 10f64.powi(d.scale as i32),
        Value::Money(m) => m.minor as f64 / 100.0,
        Value::Percentage(p) => p.as_f64(),
        _ => return None,
    })
}

#[derive(Debug, Clone)]
struct Version {
    heap_id: RecordId,
    xmin: TxnId,
    xmin_seq: u64,
    xmax: Option<TxnId>,
    xmax_seq: Option<u64>,
    data: Record,
}

impl Version {
    fn visible_at(&self, snapshot_seq: u64) -> bool {
        self.xmin_seq <= snapshot_seq && self.xmax_seq.map(|s| s > snapshot_seq).unwrap_or(true)
    }
    fn encode(&self, table_id: u64, row_id: u64) -> Record {
        let mut rec = self.data.clone();
        rec.fields.insert(F_KIND, Value::Int64(KIND_VERSION));
        rec.fields.insert(F_TABLE, Value::UInt64(table_id));
        rec.fields.insert(F_ROW, Value::UInt64(row_id));
        rec.fields.insert(F_XMIN, Value::UInt64(self.xmin.0));
        rec.fields.insert(F_XMIN_SEQ, Value::UInt64(self.xmin_seq));
        rec.fields
            .insert(F_XMAX, Value::UInt64(self.xmax.map(|t| t.0).unwrap_or(0)));
        rec.fields
            .insert(F_XMAX_SEQ, Value::UInt64(self.xmax_seq.unwrap_or(0)));
        rec
    }
}

#[derive(Debug, Clone)]
enum WriteOp {
    Insert(Record),
    Update(Record),
    Delete,
}

/// Opaque savepoint snapshot (Phase F). Restoring it rewinds buffered
/// writes/read sets/locks and clears doom, matching SQL
/// ROLLBACK TO SAVEPOINT for data statements.
#[derive(Debug, Clone)]
pub struct TxnSavepoint {
    snapshot_seq: u64,
    writes: BTreeMap<(u64, u64), WriteOp>,
    read_rows: HashSet<(u64, u64)>,
    read_tables: HashSet<u64>,
    row_locks: Vec<(u64, u64)>,
    key_locks: Vec<(u64, u64, Vec<u8>)>,
}

struct TxnState {
    isolation: Isolation,
    snapshot_seq: u64,
    writes: BTreeMap<(u64, u64), WriteOp>,
    read_rows: HashSet<(u64, u64)>,
    read_tables: HashSet<u64>,
    doomed: Option<String>,
}

struct IndexState {
    def: IndexDef,
    tree: BPlusTree<Vec<u8>, Vec<u64>>,
    source: IndexSource,
    stamp: u64,
    persisted: bool,
}

/// Composite index key for a row, or None when any component is
/// NULL/missing (NULLs are not indexed; unique treats them as distinct).
fn index_key(data: &Record, fields: &[FieldId]) -> Option<Vec<u8>> {
    let mut values = Vec::with_capacity(fields.len());
    for f in fields {
        match data.get(*f) {
            Some(v) if *v != Value::Null => values.push(v.clone()),
            _ => return None,
        }
    }
    Some(encode_composite_key(&values))
}

fn index_values(data: &Record, fields: &[FieldId]) -> Option<Vec<Value>> {
    let mut values = Vec::with_capacity(fields.len());
    for f in fields {
        match data.get(*f) {
            Some(v) if *v != Value::Null => values.push(v.clone()),
            _ => return None,
        }
    }
    Some(values)
}

fn tuples_equal(a: &[Value], b: &[Value]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(x, y)| values_equal(x, y))
}

struct Inner {
    db: Database,
    /// (table_id,row_id) -> versions ordered by xmin_seq ascending.
    chains: BTreeMap<(u64, u64), Vec<Version>>,
    txns: HashMap<TxnId, TxnState>,
    row_locks: HashMap<(u64, u64), TxnId>,
    key_locks: HashMap<(u64, u64, Vec<u8>), TxnId>,
    indexes: HashMap<u64, IndexState>,
    catalog_heap_id: Option<RecordId>,
    catalog_text: Option<String>,
    /// key -> (chunk heap ids in seq order, reassembled text)
    blobs: BTreeMap<String, (Vec<RecordId>, String)>,
    next_txn: u64,
    next_row: u64,
    commit_seq: u64,
}

pub struct MvccEngine {
    inner: Mutex<Inner>,
}

fn get_u64(rec: &Record, f: FieldId) -> Option<u64> {
    match rec.get(f) {
        Some(Value::UInt64(x)) => Some(*x),
        Some(Value::Int64(x)) => u64::try_from(*x).ok(),
        _ => None,
    }
}

impl MvccEngine {
    pub fn open(dir: &Path) -> Result<Self> {
        Self::open_with_config(dir, DatabaseConfig::default())
    }

    pub fn open_with_config(dir: &Path, config: DatabaseConfig) -> Result<Self> {
        let mut db = Database::open_with_config(dir, config)?;
        let heap = db.scan()?;
        let mut chains: BTreeMap<(u64, u64), Vec<Version>> = BTreeMap::new();
        let mut catalog_heap_id = None;
        let mut catalog_text = None;
        let mut blob_chunks: BTreeMap<String, Vec<(u64, RecordId, String)>> = BTreeMap::new();
        let mut next_txn = 1u64;
        let mut next_row = 1u64;
        let mut commit_seq = 0u64;
        for (heap_id, mut rec) in heap {
            match rec.get(F_KIND) {
                Some(Value::Int64(KIND_VERSION)) => {
                    let table_id = get_u64(&rec, F_TABLE).unwrap_or(0);
                    let row_id = get_u64(&rec, F_ROW).unwrap_or(0);
                    let xmin = TxnId(get_u64(&rec, F_XMIN).unwrap_or(0));
                    let xmin_seq = get_u64(&rec, F_XMIN_SEQ).unwrap_or(0);
                    let xmax_raw = get_u64(&rec, F_XMAX).unwrap_or(0);
                    let xmax_seq_raw = get_u64(&rec, F_XMAX_SEQ).unwrap_or(0);
                    for f in [
                        F_KIND, F_TABLE, F_ROW, F_XMIN, F_XMIN_SEQ, F_XMAX, F_XMAX_SEQ,
                    ] {
                        rec.fields.remove(&f);
                    }
                    next_txn = next_txn.max(xmin.0 + 1).max(xmax_raw + 1);
                    next_row = next_row.max(row_id + 1);
                    commit_seq = commit_seq.max(xmin_seq).max(xmax_seq_raw);
                    chains.entry((table_id, row_id)).or_default().push(Version {
                        heap_id,
                        xmin,
                        xmin_seq,
                        xmax: (xmax_raw != 0).then_some(TxnId(xmax_raw)),
                        xmax_seq: (xmax_seq_raw != 0).then_some(xmax_seq_raw),
                        data: rec,
                    });
                }
                Some(Value::Int64(KIND_CATALOG)) => {
                    catalog_heap_id = Some(heap_id);
                    if let Some(Value::Text(t)) = rec.get(F_CATALOG_TEXT) {
                        catalog_text = Some(t.clone());
                    }
                }
                Some(Value::Int64(KIND_BLOB)) => {
                    if let (Some(Value::Text(key)), Some(seq), Some(Value::Text(data))) = (
                        rec.get(F_BLOB_KEY),
                        get_u64(&rec, F_BLOB_SEQ),
                        rec.get(F_BLOB_DATA),
                    ) {
                        blob_chunks.entry(key.clone()).or_default().push((
                            seq,
                            heap_id,
                            data.clone(),
                        ));
                    }
                }
                _ => { /* legacy Phase-1 record: preserved in heap, not MVCC-visible */ }
            }
        }
        for chain in chains.values_mut() {
            chain.sort_by_key(|v| v.xmin_seq);
        }
        let mut blobs: BTreeMap<String, (Vec<RecordId>, String)> = BTreeMap::new();
        for (key, mut chunks) in blob_chunks {
            chunks.sort_by_key(|(seq, _, _)| *seq);
            let ids: Vec<RecordId> = chunks.iter().map(|(_, id, _)| *id).collect();
            let text: String = chunks.into_iter().map(|(_, _, data)| data).collect();
            blobs.insert(key, (ids, text));
        }
        Ok(Self {
            inner: Mutex::new(Inner {
                db,
                chains,
                txns: HashMap::new(),
                row_locks: HashMap::new(),
                key_locks: HashMap::new(),
                indexes: HashMap::new(),
                catalog_heap_id,
                catalog_text,
                blobs,
                next_txn,
                next_row,
                commit_seq,
            }),
        })
    }

    pub fn commit_seq(&self) -> u64 {
        self.inner.lock().unwrap().commit_seq
    }
    pub fn active_txns(&self) -> usize {
        self.inner.lock().unwrap().txns.len()
    }
    /// WAL size in bytes (Phase 9 metrics).
    pub fn wal_bytes(&self) -> u64 {
        self.inner.lock().unwrap().db.wal_bytes()
    }
    /// Latest WAL LSN (Phase 9 metrics/change feed).
    pub fn current_lsn(&self) -> u64 {
        self.inner.lock().unwrap().db.current_lsn()
    }
    /// WAL write-reduction counters (frames, compression, fsyncs).
    pub fn wal_stats(&self) -> vazi_storage::WalStats {
        self.inner.lock().unwrap().db.wal_stats()
    }
    /// Cold-tier state of the storage kernel.
    pub fn tier_stats(&self) -> vazi_storage::TierStats {
        self.inner.lock().unwrap().db.tier_stats()
    }
    /// Live row count of a table (latest committed versions).
    pub fn table_row_count(&self, table_id: u64) -> u64 {
        let inner = self.inner.lock().unwrap();
        inner
            .chains
            .iter()
            .filter(|((t, _), chain)| {
                *t == table_id && chain.last().map(|v| v.xmax_seq.is_none()).unwrap_or(false)
            })
            .count() as u64
    }
    /// Heap record ids backing a table's version chains.
    fn heap_ids_for_table(inner: &Inner, table_id: u64) -> Vec<vazi_core::RecordId> {
        inner
            .chains
            .iter()
            .filter(|((t, _), _)| *t == table_id)
            .flat_map(|(_, chain)| chain.iter().map(|v| v.heap_id))
            .collect()
    }
    /// Demote a table's version records to the compressed cold tier
    /// (see `vazi_storage::tiered`). In-memory chains are untouched,
    /// so reads stay transparent; restart reloads from cold.
    pub fn demote_table(&self, table_id: u64) -> Result<usize> {
        let mut inner = self.inner.lock().unwrap();
        let ids = Self::heap_ids_for_table(&inner, table_id);
        inner.db.demote_records(&ids)
    }
    /// Promote a table's cold version records back to the heap.
    pub fn promote_table(&self, table_id: u64) -> Result<usize> {
        let mut inner = self.inner.lock().unwrap();
        let ids = Self::heap_ids_for_table(&inner, table_id);
        inner.db.promote_records(&ids)
    }
    /// How many of a table's version records are currently cold.
    pub fn cold_records_for_table(&self, table_id: u64) -> usize {
        let inner = self.inner.lock().unwrap();
        Self::heap_ids_for_table(&inner, table_id)
            .iter()
            .filter(|id| inner.db.is_cold(**id))
            .count()
    }
    pub fn load_catalog(&self) -> Option<String> {
        self.inner.lock().unwrap().catalog_text.clone()
    }

    /// Persist the (opaque, catalog-owned) catalog text as a heap record in
    /// its own WAL-committed storage transaction.
    pub fn save_catalog(&self, text: &str) -> Result<()> {
        let mut inner = self.inner.lock().unwrap();
        let rec = Record::new()
            .set(F_KIND, Value::Int64(KIND_CATALOG))
            .set(F_CATALOG_TEXT, Value::Text(text.to_string()));
        let txn = inner.db.begin()?;
        let result = match inner.catalog_heap_id {
            Some(id) => inner.db.update(txn, id, rec).map(|_| id),
            None => inner.db.put(txn, rec),
        };
        match result {
            Ok(id) => {
                inner.db.commit(txn)?;
                inner.catalog_heap_id = Some(id);
                inner.catalog_text = Some(text.to_string());
                Ok(())
            }
            Err(e) => {
                let _ = inner.db.abort(txn);
                Err(e)
            }
        }
    }

    /// All blobs whose key starts with `prefix`, sorted by key
    /// (Phase 13 segmented change log: one blob per append segment).
    pub fn load_blobs_with_prefix(&self, prefix: &str) -> Vec<(String, String)> {
        let inner = self.inner.lock().unwrap();
        inner
            .blobs
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, (_, text))| (key.clone(), text.clone()))
            .collect()
    }

    pub fn load_blob(&self, key: &str) -> Option<String> {
        self.inner
            .lock()
            .unwrap()
            .blobs
            .get(key)
            .map(|(_, text)| text.clone())
    }

    /// Persist an opaque text blob of any size as chunked heap records in
    /// ONE WAL-committed storage transaction (old chunks deleted, new
    /// chunks put, atomic). Phase 4 uses this for catalog+schema-history,
    /// which outgrows a single page quickly.
    pub fn save_blob(&self, key: &str, text: &str) -> Result<()> {
        let mut chunks: Vec<String> = Vec::new();
        let mut rest = text;
        while !rest.is_empty() {
            let mut end = BLOB_CHUNK_BYTES.min(rest.len());
            while end > 0 && !rest.is_char_boundary(end) {
                end -= 1;
            }
            if end == 0 {
                end = rest.len();
            }
            chunks.push(rest[..end].to_string());
            rest = &rest[end..];
        }
        if chunks.is_empty() {
            chunks.push(String::new());
        }
        let mut inner = self.inner.lock().unwrap();
        let old_ids: Vec<RecordId> = inner
            .blobs
            .get(key)
            .map(|(ids, _)| ids.clone())
            .unwrap_or_default();
        let txn = inner.db.begin()?;
        let mut new_ids = Vec::new();
        let mut result: Result<()> = Ok(());
        for id in &old_ids {
            if let Err(e) = inner.db.delete(txn, *id) {
                result = Err(e);
                break;
            }
        }
        if result.is_ok() {
            for (seq, chunk) in chunks.iter().enumerate() {
                let rec = Record::new()
                    .set(F_KIND, Value::Int64(KIND_BLOB))
                    .set(F_BLOB_KEY, Value::Text(key.to_string()))
                    .set(F_BLOB_SEQ, Value::UInt64(seq as u64))
                    .set(F_BLOB_DATA, Value::Text(chunk.clone()));
                match inner.db.put(txn, rec) {
                    Ok(id) => new_ids.push(id),
                    Err(e) => {
                        result = Err(e);
                        break;
                    }
                }
            }
        }
        match result {
            Ok(()) => {
                inner.db.commit(txn)?;
                inner
                    .blobs
                    .insert(key.to_string(), (new_ids, text.to_string()));
                Ok(())
            }
            Err(e) => {
                let _ = inner.db.abort(txn);
                Err(e)
            }
        }
    }

    /// Checkpoint: persist every index's B+Tree pages (stamped with the
    /// current commit sequence), then flush + truncate the WAL. An index
    /// whose keys are too large for a page stays in-memory only and is
    /// reported as not persisted in `index_stats` — checkpoint itself
    /// does not fail for derived data.
    pub fn checkpoint(&self) -> Result<()> {
        let mut inner = self.inner.lock().unwrap();
        persist_all_indexes(&mut inner);
        inner.db.checkpoint()
    }

    /// Hot backup snapshot (Phase B): checkpoint, then copy
    /// `data.vazi` + `wal.log` into `dest_dir` **while holding the
    /// engine lock**, so no commit or buffer-pool writeback can tear
    /// the copy. Writers block for the duration of the file copy —
    /// that is the consistency/availability trade-off, stated plainly.
    /// Returns the base LSN captured in the snapshot. The caller adds
    /// manifest/checksums/auth files around it.
    pub fn hot_snapshot(&self, dest_dir: &std::path::Path) -> Result<u64> {
        let mut inner = self.inner.lock().unwrap();
        persist_all_indexes(&mut inner);
        inner.db.checkpoint()?;
        let base_lsn = inner.db.current_lsn();
        std::fs::create_dir_all(dest_dir)?;
        for name in ["data.vazi", "wal.log"] {
            let src = inner.db.dir().join(name);
            if src.exists() {
                std::fs::copy(&src, dest_dir.join(name))?;
            }
        }
        Ok(base_lsn)
    }

    pub fn is_encrypted(&self) -> bool {
        self.inner.lock().unwrap().db.is_encrypted()
    }

    pub fn index_stats(&self, id: u64) -> Option<IndexStats> {
        let inner = self.inner.lock().unwrap();
        inner.indexes.get(&id).map(|idx| IndexStats {
            id,
            name: idx.def.name.clone(),
            entries: idx.tree.len(),
            pages: inner.db.index_page_count(id),
            source: idx.source,
            stamp: idx.stamp,
            persisted: idx.persisted,
        })
    }

    pub fn all_index_stats(&self) -> Vec<IndexStats> {
        let inner = self.inner.lock().unwrap();
        let mut out: Vec<IndexStats> = inner
            .indexes
            .values()
            .map(|idx| IndexStats {
                id: idx.def.id,
                name: idx.def.name.clone(),
                entries: idx.tree.len(),
                pages: inner.db.index_page_count(idx.def.id),
                source: idx.source,
                stamp: idx.stamp,
                persisted: idx.persisted,
            })
            .collect();
        out.sort_by_key(|s| s.id);
        out
    }

    /// MVCC vacuum: drop versions no active snapshot can see
    /// (xmax_seq <= horizon, horizon = oldest active snapshot or the
    /// current commit sequence), drop chains of tables not in
    /// `keep_tables` when given (dropped tables), then compact storage
    /// (file shrinks, free pages reused) and re-persist indexes.
    pub fn vacuum(&self, keep_tables: Option<&HashSet<u64>>) -> Result<VacuumReport> {
        let mut inner = self.inner.lock().unwrap();
        let horizon = inner
            .txns
            .values()
            .map(|t| t.snapshot_seq)
            .min()
            .unwrap_or(inner.commit_seq);
        let mut heap_ids: Vec<RecordId> = Vec::new();
        let mut rows_removed = 0usize;
        let keys: Vec<(u64, u64)> = inner.chains.keys().copied().collect();
        for key in keys {
            let drop_table = keep_tables
                .map(|keep| !keep.contains(&key.0))
                .unwrap_or(false);
            let chain = inner.chains.get_mut(&key).unwrap();
            let before = chain.len();
            chain.retain(|v| {
                let dead = drop_table || v.xmax_seq.map(|s| s <= horizon).unwrap_or(false);
                if dead {
                    heap_ids.push(v.heap_id);
                }
                !dead
            });
            if chain.is_empty() && before > 0 {
                rows_removed += 1;
            }
        }
        inner.chains.retain(|_, chain| !chain.is_empty());
        let versions_removed = heap_ids.len();
        if !heap_ids.is_empty() {
            let stxn = inner.db.begin()?;
            let mut result: Result<()> = Ok(());
            for heap_id in &heap_ids {
                // Heap record may already be gone if a previous vacuum
                // crashed after the storage commit; tolerate that.
                if let Err(e) = inner.db.delete(stxn, *heap_id) {
                    if e.code != ErrorCode::RecordNotFound {
                        result = Err(e);
                        break;
                    }
                }
            }
            match result {
                Ok(()) => inner.db.commit(stxn)?,
                Err(e) => {
                    let _ = inner.db.abort(stxn);
                    return Err(e);
                }
            }
        }
        let stats = inner.db.vacuum()?;
        persist_all_indexes(&mut inner);
        inner.db.checkpoint()?;
        Ok(VacuumReport {
            versions_removed,
            rows_removed,
            pages_before: stats.pages_before,
            pages_after: stats.pages_after,
            bytes_before: stats.bytes_before,
            bytes_after: stats.bytes_after,
            free_pages: stats.free_pages,
        })
    }

    /// Drop without checkpoint: WAL-committed work survives, the rest is
    /// lost — the simulated-crash path.
    pub fn simulate_crash(self) {
        let inner = self.inner.into_inner().unwrap();
        inner.db.simulate_crash();
    }

    // ------------------------------------------------------------------
    // Index registration / maintenance
    // ------------------------------------------------------------------

    /// Register an index: load its validated on-disk B+Tree pages when
    /// they exist (applying only rows changed since the page stamp),
    /// otherwise build from version chains and persist the pages so the
    /// next open loads from disk. Re-registering an identical index is
    /// a no-op (catalog sync calls this for every index on each DDL).
    pub fn register_index(&self, def: IndexDef) {
        let mut inner = self.inner.lock().unwrap();
        if let Some(existing) = inner.indexes.get(&def.id) {
            if existing.def == def {
                return;
            }
        }
        let commit_seq = inner.commit_seq;
        let mut tree: BPlusTree<Vec<u8>, Vec<u64>> = BPlusTree::new(64);
        let (source, stamp) = match inner.db.load_index(def.id) {
            Ok(Some(persisted)) if persisted.stamp <= commit_seq => {
                for (key, rows) in &persisted.entries {
                    tree.insert(key.clone(), rows.clone());
                }
                if persisted.stamp == commit_seq {
                    (IndexSource::Disk, persisted.stamp)
                } else {
                    // Delta catch-up: rows touched after the stamp.
                    let touched: Vec<u64> = inner
                        .chains
                        .iter()
                        .filter(|((t, _), chain)| {
                            *t == def.table_id
                                && chain.iter().any(|v| {
                                    v.xmin_seq > persisted.stamp
                                        || v.xmax_seq.map(|s| s > persisted.stamp).unwrap_or(false)
                                })
                        })
                        .map(|((_, row), _)| *row)
                        .collect();
                    for row_id in &touched {
                        remove_row_from_tree(&mut tree, *row_id);
                        if let Some(chain) = inner.chains.get(&(def.table_id, *row_id)) {
                            if let Some(v) = latest_committed(chain) {
                                if let Some(key) = index_key(&v.data, &def.fields) {
                                    let mut rows = tree.search(&key).cloned().unwrap_or_default();
                                    if !rows.contains(row_id) {
                                        rows.push(*row_id);
                                        tree.insert(key, rows);
                                    }
                                }
                            }
                        }
                    }
                    (IndexSource::DiskDelta, persisted.stamp)
                }
            }
            Ok(_) => {
                build_tree_from_chains(&inner, &def, &mut tree);
                (IndexSource::Rebuilt, commit_seq)
            }
            Err(_) => {
                build_tree_from_chains(&inner, &def, &mut tree);
                (IndexSource::RebuiltCorrupt, commit_seq)
            }
        };
        let needs_persist = source != IndexSource::Disk;
        let def_id = def.id;
        inner.indexes.insert(
            def.id,
            IndexState {
                def,
                tree,
                source,
                stamp,
                persisted: !needs_persist,
            },
        );
        if needs_persist {
            persist_one_index(&mut inner, def_id);
            let _ = inner.db.flush();
        }
    }

    pub fn unregister_index(&self, id: u64) {
        let mut inner = self.inner.lock().unwrap();
        if inner.indexes.remove(&id).is_some() {
            let _ = inner.db.drop_index_pages(id);
            let _ = inner.db.flush();
        }
    }

    pub fn indexes_for_table(&self, table_id: u64) -> Vec<IndexDef> {
        let inner = self.inner.lock().unwrap();
        let mut out: Vec<IndexDef> = inner
            .indexes
            .values()
            .filter(|i| i.def.table_id == table_id)
            .map(|i| i.def.clone())
            .collect();
        out.sort_by_key(|d| d.id);
        out
    }

    // ------------------------------------------------------------------
    // Transaction lifecycle
    // ------------------------------------------------------------------

    pub fn begin(&self, isolation: Isolation) -> TxnId {
        let mut inner = self.inner.lock().unwrap();
        let id = TxnId(inner.next_txn);
        inner.next_txn += 1;
        let snapshot_seq = inner.commit_seq;
        inner.txns.insert(
            id,
            TxnState {
                isolation,
                snapshot_seq,
                writes: BTreeMap::new(),
                read_rows: HashSet::new(),
                read_tables: HashSet::new(),
                doomed: None,
            },
        );
        id
    }

    /// Statement boundary: READ COMMITTED takes a fresh snapshot.
    pub fn begin_statement(&self, txn: TxnId) -> Result<()> {
        let mut inner = self.inner.lock().unwrap();
        let seq = inner.commit_seq;
        let state = txn_mut(&mut inner, txn)?;
        check_doomed(state)?;
        if state.isolation == Isolation::ReadCommitted {
            state.snapshot_seq = seq;
        }
        Ok(())
    }

    pub fn snapshot_seq(&self, txn: TxnId) -> Result<u64> {
        let inner = self.inner.lock().unwrap();
        inner
            .txns
            .get(&txn)
            .map(|t| t.snapshot_seq)
            .ok_or_else(|| txn_not_found(txn))
    }

    pub fn isolation_of(&self, txn: TxnId) -> Result<Isolation> {
        let inner = self.inner.lock().unwrap();
        inner
            .txns
            .get(&txn)
            .map(|t| t.isolation)
            .ok_or_else(|| txn_not_found(txn))
    }

    pub fn savepoint(&self, txn: TxnId) -> Result<TxnSavepoint> {
        let inner = self.inner.lock().unwrap();
        let state = inner.txns.get(&txn).ok_or_else(|| txn_not_found(txn))?;
        Ok(TxnSavepoint {
            snapshot_seq: state.snapshot_seq,
            writes: state.writes.clone(),
            read_rows: state.read_rows.clone(),
            read_tables: state.read_tables.clone(),
            row_locks: inner
                .row_locks
                .iter()
                .filter(|(_, owner)| **owner == txn)
                .map(|(k, _)| *k)
                .collect(),
            key_locks: inner
                .key_locks
                .iter()
                .filter(|(_, owner)| **owner == txn)
                .map(|(k, _)| k.clone())
                .collect(),
        })
    }

    pub fn rollback_to_savepoint(&self, txn: TxnId, savepoint: &TxnSavepoint) -> Result<()> {
        let mut inner = self.inner.lock().unwrap();
        if !inner.txns.contains_key(&txn) {
            return Err(txn_not_found(txn));
        }
        release_locks(&mut inner, txn);
        for key in &savepoint.row_locks {
            inner.row_locks.insert(*key, txn);
        }
        for key in &savepoint.key_locks {
            inner.key_locks.insert(key.clone(), txn);
        }
        let state = txn_mut(&mut inner, txn)?;
        state.snapshot_seq = savepoint.snapshot_seq;
        state.writes = savepoint.writes.clone();
        state.read_rows = savepoint.read_rows.clone();
        state.read_tables = savepoint.read_tables.clone();
        state.doomed = None;
        Ok(())
    }

    /// Historical scan at an MVCC commit sequence (Phase F flashback).
    /// Versions removed by VACUUM are gone; callers must label that.
    pub fn scan_at_commit_seq(&self, table_id: u64, commit_seq: u64) -> Vec<(u64, Record)> {
        let inner = self.inner.lock().unwrap();
        let mut out = Vec::new();
        for ((t, row_id), chain) in &inner.chains {
            if *t != table_id {
                continue;
            }
            if let Some(v) = chain.iter().rev().find(|v| v.visible_at(commit_seq)) {
                out.push((*row_id, v.data.clone()));
            }
        }
        out
    }

    pub fn rollback(&self, txn: TxnId) -> Result<()> {
        let mut inner = self.inner.lock().unwrap();
        let state = inner.txns.remove(&txn).ok_or_else(|| txn_not_found(txn))?;
        release_locks(&mut inner, txn);
        if !state.writes.is_empty() {
            // WAL Begin/Abort frames for the aborted write transaction.
            let stxn = inner.db.begin()?;
            inner.db.abort(stxn)?;
        }
        Ok(())
    }

    pub fn commit(&self, txn: TxnId) -> Result<()> {
        let mut inner = self.inner.lock().unwrap();
        let state = match inner.txns.remove(&txn) {
            Some(s) => s,
            None => return Err(txn_not_found(txn)),
        };
        let result = commit_inner(&mut inner, txn, &state);
        release_locks(&mut inner, txn);
        result
    }

    // ------------------------------------------------------------------
    // Reads
    // ------------------------------------------------------------------

    pub fn get(&self, txn: TxnId, table_id: u64, row_id: u64) -> Result<Option<Record>> {
        let mut inner = self.inner.lock().unwrap();
        let (snapshot, own) = {
            let state = txn_mut(&mut inner, txn)?;
            check_doomed(state)?;
            if state.isolation == Isolation::Serializable {
                state.read_rows.insert((table_id, row_id));
            }
            (
                state.snapshot_seq,
                state.writes.get(&(table_id, row_id)).cloned(),
            )
        };
        Ok(match own {
            Some(WriteOp::Insert(r)) | Some(WriteOp::Update(r)) => Some(r),
            Some(WriteOp::Delete) => None,
            None => inner
                .chains
                .get(&(table_id, row_id))
                .and_then(|chain| chain.iter().rev().find(|v| v.visible_at(snapshot)))
                .map(|v| v.data.clone()),
        })
    }

    /// Snapshot scan of one table with own writes overlaid, row_id order.
    pub fn scan(&self, txn: TxnId, table_id: u64) -> Result<Vec<(u64, Record)>> {
        let mut inner = self.inner.lock().unwrap();
        let (snapshot, own) = {
            let state = txn_mut(&mut inner, txn)?;
            check_doomed(state)?;
            if state.isolation == Isolation::Serializable {
                state.read_tables.insert(table_id);
            }
            (state.snapshot_seq, own_writes_of(state, table_id))
        };
        let mut out: BTreeMap<u64, Record> = BTreeMap::new();
        for ((t, row_id), chain) in &inner.chains {
            if *t != table_id {
                continue;
            }
            if let Some(v) = chain.iter().rev().find(|v| v.visible_at(snapshot)) {
                out.insert(*row_id, v.data.clone());
            }
        }
        apply_own(&mut out, own);
        Ok(out.into_iter().collect())
    }

    /// Snapshot scan like `scan`, but record cloning is split across
    /// worker threads when the visible row count reaches `min_rows`
    /// and `workers > 1`. Result (row_id order, own-write overlay,
    /// serializable read-set recording) is identical to `scan`.
    /// The engine lock is held while workers clone, so concurrent
    /// transactions wait for the clone either way; parallelism only
    /// shortens that wall time.
    pub fn scan_with_workers(
        &self,
        txn: TxnId,
        table_id: u64,
        workers: usize,
        min_rows: usize,
    ) -> Result<Vec<(u64, Record)>> {
        let mut inner = self.inner.lock().unwrap();
        let (snapshot, own) = {
            let state = txn_mut(&mut inner, txn)?;
            check_doomed(state)?;
            if state.isolation == Isolation::Serializable {
                state.read_tables.insert(table_id);
            }
            (state.snapshot_seq, own_writes_of(state, table_id))
        };
        // Visible versions in row_id order (chains is a BTreeMap keyed
        // by (table_id, row_id)).
        let mut visible: Vec<(u64, &Record)> = Vec::new();
        for ((t, row_id), chain) in &inner.chains {
            if *t != table_id {
                continue;
            }
            if let Some(v) = chain.iter().rev().find(|v| v.visible_at(snapshot)) {
                visible.push((*row_id, &v.data));
            }
        }
        let cloned: Vec<(u64, Record)> = if workers <= 1 || visible.len() < min_rows {
            visible
                .into_iter()
                .map(|(row_id, record)| (row_id, record.clone()))
                .collect()
        } else {
            let chunk_count = (workers * 4).min(visible.len());
            let chunk_size = visible.len().div_ceil(chunk_count);
            let chunks: Vec<&[(u64, &Record)]> = visible.chunks(chunk_size).collect();
            let parts: Vec<Vec<(u64, Record)>> = std::thread::scope(|scope| {
                let handles: Vec<_> = chunks
                    .into_iter()
                    .map(|chunk| {
                        scope.spawn(move || {
                            chunk
                                .iter()
                                .map(|(row_id, record)| (*row_id, (*record).clone()))
                                .collect::<Vec<_>>()
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .map(|h| h.join().expect("scan clone worker panicked"))
                    .collect()
            });
            parts.into_iter().flatten().collect()
        };
        if own.is_empty() {
            return Ok(cloned);
        }
        let mut out: BTreeMap<u64, Record> = cloned.into_iter().collect();
        apply_own(&mut out, own);
        Ok(out.into_iter().collect())
    }

    /// Index candidate lookup. Returns visible rows plus how many index
    /// entries were examined. Own uncommitted writes are NOT in the tree;
    /// callers union `own_writes` and re-apply their predicate.
    pub fn index_scan(
        &self,
        txn: TxnId,
        index_id: u64,
        bounds: &IndexBounds,
    ) -> Result<(Vec<(u64, Record)>, usize)> {
        let mut inner = self.inner.lock().unwrap();
        let snapshot = {
            let state = txn_mut(&mut inner, txn)?;
            check_doomed(state)?;
            state.snapshot_seq
        };
        let (table_id, candidates) = {
            let idx = inner.indexes.get(&index_id).ok_or_else(|| {
                VaziError::new(
                    ErrorCode::KeyNotFound,
                    format!("index {index_id} not registered"),
                )
            })?;
            let prefix_end = |mut key: Vec<u8>| {
                key.push(0xFF);
                key
            };
            let rows: Vec<u64> = match bounds {
                IndexBounds::Eq(values) => {
                    let key = encode_composite_key(values);
                    if values.len() >= idx.def.fields.len() {
                        idx.tree.search(&key).cloned().unwrap_or_default()
                    } else {
                        idx.tree
                            .range(&key, &prefix_end(key.clone()))
                            .into_iter()
                            .flat_map(|(_, rows)| rows)
                            .collect()
                    }
                }
                IndexBounds::Range { lo, hi } => {
                    let start = lo
                        .as_ref()
                        .map(|v| encode_composite_key(v))
                        .unwrap_or_default();
                    let end = hi
                        .as_ref()
                        .map(|v| prefix_end(encode_composite_key(v)))
                        .unwrap_or_else(|| vec![0xFF]);
                    idx.tree
                        .range(&start, &end)
                        .into_iter()
                        .flat_map(|(_, rows)| rows)
                        .collect()
                }
            };
            (idx.def.table_id, rows)
        };
        {
            let state = txn_mut(&mut inner, txn)?;
            if state.isolation == Isolation::Serializable {
                // Conservative phantom protection for predicate reads.
                state.read_tables.insert(table_id);
            }
        }
        let examined = candidates.len();
        let mut out = Vec::new();
        for row_id in candidates {
            if let Some(chain) = inner.chains.get(&(table_id, row_id)) {
                if let Some(v) = chain.iter().rev().find(|v| v.visible_at(snapshot)) {
                    out.push((row_id, v.data.clone()));
                }
            }
        }
        Ok((out, examined))
    }

    pub fn own_writes(&self, txn: TxnId, table_id: u64) -> Result<Vec<(u64, Option<Record>)>> {
        let inner = self.inner.lock().unwrap();
        let state = inner.txns.get(&txn).ok_or_else(|| txn_not_found(txn))?;
        Ok(own_writes_of(state, table_id)
            .into_iter()
            .map(|(row, op)| {
                (
                    row,
                    match op {
                        WriteOp::Insert(r) | WriteOp::Update(r) => Some(r),
                        WriteOp::Delete => None,
                    },
                )
            })
            .collect())
    }

    /// Version chain introspection (tests / diagnostics):
    /// (xmin, xmin_seq, xmax, xmax_seq) per version.
    pub fn version_chain(
        &self,
        table_id: u64,
        row_id: u64,
    ) -> Vec<(u64, u64, Option<u64>, Option<u64>)> {
        let inner = self.inner.lock().unwrap();
        inner
            .chains
            .get(&(table_id, row_id))
            .map(|chain| {
                chain
                    .iter()
                    .map(|v| (v.xmin.0, v.xmin_seq, v.xmax.map(|t| t.0), v.xmax_seq))
                    .collect()
            })
            .unwrap_or_default()
    }

    // ------------------------------------------------------------------
    // Writes
    // ------------------------------------------------------------------

    pub fn insert(&self, txn: TxnId, table_id: u64, data: Record) -> Result<u64> {
        let mut inner = self.inner.lock().unwrap();
        {
            let state = txn_mut(&mut inner, txn)?;
            check_doomed(state)?;
        }
        check_unique_and_lock(&mut inner, txn, table_id, None, &data)?;
        let row_id = inner.next_row;
        inner.next_row += 1;
        inner.row_locks.insert((table_id, row_id), txn);
        txn_mut(&mut inner, txn)?
            .writes
            .insert((table_id, row_id), WriteOp::Insert(data));
        Ok(row_id)
    }

    pub fn update(&self, txn: TxnId, table_id: u64, row_id: u64, data: Record) -> Result<()> {
        let mut inner = self.inner.lock().unwrap();
        let snapshot = {
            let state = txn_mut(&mut inner, txn)?;
            check_doomed(state)?;
            state.snapshot_seq
        };
        // Own insert/update: just replace buffered data.
        let own_kind = txn_mut(&mut inner, txn)?
            .writes
            .get(&(table_id, row_id))
            .map(|op| matches!(op, WriteOp::Insert(_)));
        match own_kind {
            Some(true) => {
                check_unique_and_lock(&mut inner, txn, table_id, Some(row_id), &data)?;
                txn_mut(&mut inner, txn)?
                    .writes
                    .insert((table_id, row_id), WriteOp::Insert(data));
                return Ok(());
            }
            Some(false) => {
                // own update or delete
                let is_delete = matches!(
                    txn_mut(&mut inner, txn)?.writes.get(&(table_id, row_id)),
                    Some(WriteOp::Delete)
                );
                if is_delete {
                    return Err(VaziError::not_found(format!("row {row_id} deleted in txn")));
                }
                check_unique_and_lock(&mut inner, txn, table_id, Some(row_id), &data)?;
                txn_mut(&mut inner, txn)?
                    .writes
                    .insert((table_id, row_id), WriteOp::Update(data));
                return Ok(());
            }
            None => {}
        }
        acquire_row_lock(&mut inner, txn, table_id, row_id)?;
        check_write_target(&inner, txn, table_id, row_id, snapshot)?;
        check_unique_and_lock(&mut inner, txn, table_id, Some(row_id), &data)?;
        txn_mut(&mut inner, txn)?
            .writes
            .insert((table_id, row_id), WriteOp::Update(data));
        Ok(())
    }

    pub fn delete(&self, txn: TxnId, table_id: u64, row_id: u64) -> Result<()> {
        let mut inner = self.inner.lock().unwrap();
        let snapshot = {
            let state = txn_mut(&mut inner, txn)?;
            check_doomed(state)?;
            state.snapshot_seq
        };
        let own = txn_mut(&mut inner, txn)?
            .writes
            .get(&(table_id, row_id))
            .cloned();
        match own {
            Some(WriteOp::Insert(_)) => {
                txn_mut(&mut inner, txn)?.writes.remove(&(table_id, row_id));
                return Ok(());
            }
            Some(WriteOp::Update(_)) => {
                txn_mut(&mut inner, txn)?
                    .writes
                    .insert((table_id, row_id), WriteOp::Delete);
                return Ok(());
            }
            Some(WriteOp::Delete) => {
                return Err(VaziError::not_found(format!(
                    "row {row_id} already deleted"
                )))
            }
            None => {}
        }
        acquire_row_lock(&mut inner, txn, table_id, row_id)?;
        check_write_target(&inner, txn, table_id, row_id, snapshot)?;
        // Lock unique keys of the row being deleted so a concurrent insert
        // of the same key conflicts instead of racing the delete.
        if let Some(chain) = inner.chains.get(&(table_id, row_id)) {
            if let Some(v) = chain.iter().rev().find(|v| v.visible_at(snapshot)) {
                let data = v.data.clone();
                lock_unique_keys(&mut inner, txn, table_id, &data)?;
            }
        }
        txn_mut(&mut inner, txn)?
            .writes
            .insert((table_id, row_id), WriteOp::Delete);
        Ok(())
    }
}

fn txn_not_found(txn: TxnId) -> VaziError {
    VaziError::new(
        ErrorCode::TxnNotFound,
        format!("transaction {} not active", txn.0),
    )
}

fn txn_mut(inner: &mut Inner, txn: TxnId) -> Result<&mut TxnState> {
    inner.txns.get_mut(&txn).ok_or_else(|| txn_not_found(txn))
}

fn check_doomed(state: &TxnState) -> Result<()> {
    match &state.doomed {
        Some(msg) => Err(VaziError::new(
            ErrorCode::SerializationFailure,
            format!("transaction aborted: {msg}; roll back"),
        )),
        None => Ok(()),
    }
}

fn doom(inner: &mut Inner, txn: TxnId, msg: String) {
    if let Some(state) = inner.txns.get_mut(&txn) {
        state.doomed = Some(msg);
    }
}

fn release_locks(inner: &mut Inner, txn: TxnId) {
    inner.row_locks.retain(|_, owner| *owner != txn);
    inner.key_locks.retain(|_, owner| *owner != txn);
}

fn own_writes_of(state: &TxnState, table_id: u64) -> Vec<(u64, WriteOp)> {
    state
        .writes
        .iter()
        .filter(|((t, _), _)| *t == table_id)
        .map(|((_, row), op)| (*row, op.clone()))
        .collect()
}

fn apply_own(out: &mut BTreeMap<u64, Record>, own: Vec<(u64, WriteOp)>) {
    for (row_id, op) in own {
        match op {
            WriteOp::Insert(r) | WriteOp::Update(r) => {
                out.insert(row_id, r);
            }
            WriteOp::Delete => {
                out.remove(&row_id);
            }
        }
    }
}

/// Latest committed version if the row is alive in the latest state.
fn latest_committed(chain: &[Version]) -> Option<&Version> {
    chain.last().filter(|v| v.xmax_seq.is_none())
}

fn acquire_row_lock(inner: &mut Inner, txn: TxnId, table_id: u64, row_id: u64) -> Result<()> {
    match inner.row_locks.get(&(table_id, row_id)) {
        Some(owner) if *owner != txn => {
            let msg = format!(
                "row {row_id} in table {table_id} is locked by transaction {} (no-wait)",
                owner.0
            );
            doom(inner, txn, msg.clone());
            Err(VaziError::new(ErrorCode::LockConflict, msg))
        }
        _ => {
            inner.row_locks.insert((table_id, row_id), txn);
            Ok(())
        }
    }
}

/// The row must be visible at the snapshot AND still be the latest
/// committed version (first-committer-wins).
fn check_write_target(
    inner: &Inner,
    _txn: TxnId,
    table_id: u64,
    row_id: u64,
    snapshot: u64,
) -> Result<()> {
    let chain = inner.chains.get(&(table_id, row_id)).ok_or_else(|| {
        VaziError::not_found(format!("row {row_id} in table {table_id} does not exist"))
    })?;
    let visible = chain.iter().rev().find(|v| v.visible_at(snapshot));
    match visible {
        None => {
            // Exists but not in snapshot: inserted after snapshot, or
            // deleted before it.
            if chain.last().map(|v| v.xmin_seq > snapshot).unwrap_or(false) {
                Err(VaziError::new(
                    ErrorCode::SerializationFailure,
                    format!("row {row_id} was inserted by a concurrent transaction"),
                ))
            } else {
                Err(VaziError::not_found(format!(
                    "row {row_id} not visible in snapshot"
                )))
            }
        }
        Some(v) => {
            if v.xmax_seq.is_some() {
                Err(VaziError::new(
                    ErrorCode::SerializationFailure,
                    format!(
                        "write-write conflict on row {row_id}: changed by transaction {} after snapshot (first-committer-wins)",
                        v.xmax.map(|t| t.0).unwrap_or(0)
                    ),
                ))
            } else {
                Ok(())
            }
        }
    }
}

fn unique_indexes(inner: &Inner, table_id: u64) -> Vec<IndexDef> {
    inner
        .indexes
        .values()
        .filter(|i| i.def.table_id == table_id && i.def.unique)
        .map(|i| i.def.clone())
        .collect()
}

fn lock_unique_keys(inner: &mut Inner, txn: TxnId, table_id: u64, data: &Record) -> Result<()> {
    for def in unique_indexes(inner, table_id) {
        if let Some(values) = index_values(data, &def.fields) {
            let mut canonical = Vec::new();
            for v in &values {
                let c = canonical_key(v);
                canonical.extend_from_slice(&(c.len() as u32).to_le_bytes());
                canonical.extend_from_slice(&c);
            }
            let key = (table_id, def.id, canonical);
            match inner.key_locks.get(&key) {
                Some(owner) if *owner != txn => {
                    let msg = format!(
                        "unique key on {} locked by transaction {} (no-wait)",
                        def.name, owner.0
                    );
                    doom(inner, txn, msg.clone());
                    return Err(VaziError::new(ErrorCode::LockConflict, msg));
                }
                _ => {
                    inner.key_locks.insert(key, txn);
                }
            }
        }
    }
    Ok(())
}

/// Candidate rows that could duplicate `values` on unique index `def`:
/// B+Tree lookup (tree = latest committed state), except when a float
/// component makes numeric equality cross sortable-key types.
fn unique_candidates(inner: &Inner, def: &IndexDef, table_id: u64, values: &[Value]) -> Vec<u64> {
    if values
        .iter()
        .any(|v| matches!(v, Value::Float64(_) | Value::Float32(_)))
    {
        inner
            .chains
            .keys()
            .filter(|(t, _)| *t == table_id)
            .map(|(_, row_id)| *row_id)
            .collect()
    } else {
        inner
            .indexes
            .get(&def.id)
            .and_then(|idx| idx.tree.search(&encode_composite_key(values)).cloned())
            .unwrap_or_default()
    }
}

fn check_unique_and_lock(
    inner: &mut Inner,
    txn: TxnId,
    table_id: u64,
    self_row: Option<u64>,
    data: &Record,
) -> Result<()> {
    for def in unique_indexes(inner, table_id) {
        let values = match index_values(data, &def.fields) {
            Some(v) => v,
            None => continue,
        };
        for row_id in unique_candidates(inner, &def, table_id, &values) {
            if Some(row_id) == self_row {
                continue;
            }
            if let Some(chain) = inner.chains.get(&(table_id, row_id)) {
                if let Some(v) = latest_committed(chain) {
                    if let Some(other) = index_values(&v.data, &def.fields) {
                        if tuples_equal(&other, &values) {
                            return Err(VaziError::new(
                                ErrorCode::DuplicateKey,
                                format!("duplicate key on unique index {}: {values:?}", def.name),
                            ));
                        }
                    }
                }
            }
        }
        if let Some(state) = inner.txns.get(&txn) {
            for ((t, row_id), op) in &state.writes {
                if *t != table_id || Some(*row_id) == self_row {
                    continue;
                }
                if let WriteOp::Insert(r) | WriteOp::Update(r) = op {
                    if let Some(other) = index_values(r, &def.fields) {
                        if tuples_equal(&other, &values) {
                            return Err(VaziError::new(
                                ErrorCode::DuplicateKey,
                                format!(
                                    "duplicate key on unique index {} within transaction: {values:?}",
                                    def.name
                                ),
                            ));
                        }
                    }
                }
            }
        }
    }
    lock_unique_keys(inner, txn, table_id, data)
}

fn build_tree_from_chains(inner: &Inner, def: &IndexDef, tree: &mut BPlusTree<Vec<u8>, Vec<u64>>) {
    for ((table_id, row_id), chain) in &inner.chains {
        if *table_id != def.table_id {
            continue;
        }
        if let Some(v) = latest_committed(chain) {
            if let Some(key) = index_key(&v.data, &def.fields) {
                let mut rows = tree.search(&key).cloned().unwrap_or_default();
                if !rows.contains(row_id) {
                    rows.push(*row_id);
                    tree.insert(key, rows);
                }
            }
        }
    }
}

fn remove_row_from_tree(tree: &mut BPlusTree<Vec<u8>, Vec<u64>>, row_id: u64) {
    let keys: Vec<Vec<u8>> = tree
        .iter_all()
        .into_iter()
        .filter(|(_, rows)| rows.contains(&row_id))
        .map(|(k, _)| k)
        .collect();
    for key in keys {
        if let Some(rows) = tree.search(&key).cloned() {
            let rows: Vec<u64> = rows.into_iter().filter(|r| *r != row_id).collect();
            if rows.is_empty() {
                tree.delete(&key);
            } else {
                tree.insert(key, rows);
            }
        }
    }
}

fn persist_one_index(inner: &mut Inner, id: u64) {
    let (entries, stamp) = match inner.indexes.get(&id) {
        Some(idx) => (idx.tree.iter_all(), inner.commit_seq),
        None => return,
    };
    match inner.db.persist_index(id, &entries, stamp) {
        Ok(_) => {
            if let Some(idx) = inner.indexes.get_mut(&id) {
                idx.persisted = true;
                idx.stamp = stamp;
            }
        }
        Err(_) => {
            if let Some(idx) = inner.indexes.get_mut(&id) {
                idx.persisted = false;
            }
        }
    }
}

fn persist_all_indexes(inner: &mut Inner) {
    let ids: Vec<u64> = inner.indexes.keys().copied().collect();
    for id in ids {
        persist_one_index(inner, id);
    }
}

fn commit_inner(inner: &mut Inner, txn: TxnId, state: &TxnState) -> Result<()> {
    if let Some(msg) = &state.doomed {
        return Err(VaziError::new(
            ErrorCode::SerializationFailure,
            format!("transaction aborted: {msg}"),
        ));
    }
    if state.writes.is_empty() {
        return Ok(()); // read-only: snapshot was consistent, nothing to log
    }

    // SERIALIZABLE read-set validation (SSI-lite, see module docs).
    if state.isolation == Isolation::Serializable {
        for (table_id, row_id) in &state.read_rows {
            if let Some(chain) = inner.chains.get(&(*table_id, *row_id)) {
                if chain.iter().any(|v| {
                    v.xmin_seq > state.snapshot_seq
                        || v.xmax_seq.map(|s| s > state.snapshot_seq).unwrap_or(false)
                }) {
                    return Err(VaziError::new(
                        ErrorCode::SerializationFailure,
                        format!(
                            "serializable validation failed: row {row_id} in table {table_id} changed after snapshot"
                        ),
                    ));
                }
            }
        }
        for table_id in &state.read_tables {
            let changed =
                inner
                    .chains
                    .iter()
                    .filter(|((t, _), _)| t == table_id)
                    .any(|(_, chain)| {
                        chain.iter().any(|v| {
                            v.xmin_seq > state.snapshot_seq
                                || v.xmax_seq.map(|s| s > state.snapshot_seq).unwrap_or(false)
                        })
                    });
            if changed {
                return Err(VaziError::new(
                    ErrorCode::SerializationFailure,
                    format!(
                        "serializable validation failed: table {table_id} changed after snapshot (conservative table-level read validation)"
                    ),
                ));
            }
        }
    }

    // Write-write validation (first-committer-wins) + unique revalidation.
    for ((table_id, row_id), op) in &state.writes {
        if matches!(op, WriteOp::Update(_) | WriteOp::Delete) {
            check_write_target(inner, txn, *table_id, *row_id, state.snapshot_seq)?;
        }
        if let WriteOp::Insert(data) | WriteOp::Update(data) = op {
            for def in unique_indexes(inner, *table_id) {
                if let Some(values) = index_values(data, &def.fields) {
                    for other_row in unique_candidates(inner, &def, *table_id, &values) {
                        if other_row == *row_id {
                            continue;
                        }
                        if let Some(chain) = inner.chains.get(&(*table_id, other_row)) {
                            if let Some(v) = latest_committed(chain) {
                                if let Some(other) = index_values(&v.data, &def.fields) {
                                    if tuples_equal(&other, &values) {
                                        return Err(VaziError::new(
                                            ErrorCode::DuplicateKey,
                                            format!(
                                                "duplicate key on unique index {} at commit: {values:?}",
                                                def.name
                                            ),
                                        ));
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    // Materialise as ONE storage transaction: WAL Begin/Put.../Commit,
    // fsync on commit, then heap apply. Crash before the commit frame is
    // durable => WAL replay discards everything (atomicity).
    let seq = inner.commit_seq + 1;
    let stxn = inner.db.begin()?;
    // ((table,row), old version stamped xmax, new version)
    type VersionChange = ((u64, u64), Option<Version>, Option<Version>);
    let mut new_versions: Vec<VersionChange> = Vec::new();
    let mut apply = |inner: &mut Inner| -> Result<()> {
        for ((table_id, row_id), op) in &state.writes {
            let old = inner
                .chains
                .get(&(*table_id, *row_id))
                .and_then(|chain| chain.last().cloned());
            match op {
                WriteOp::Insert(data) => {
                    let mut v = Version {
                        heap_id: RecordId(0),
                        xmin: txn,
                        xmin_seq: seq,
                        xmax: None,
                        xmax_seq: None,
                        data: data.clone(),
                    };
                    v.heap_id = inner.db.put(stxn, v.encode(*table_id, *row_id))?;
                    new_versions.push(((*table_id, *row_id), None, Some(v)));
                }
                WriteOp::Update(data) => {
                    let mut old_v =
                        old.ok_or_else(|| VaziError::internal("update target vanished at commit"))?;
                    old_v.xmax = Some(txn);
                    old_v.xmax_seq = Some(seq);
                    inner
                        .db
                        .update(stxn, old_v.heap_id, old_v.encode(*table_id, *row_id))?;
                    let mut v = Version {
                        heap_id: RecordId(0),
                        xmin: txn,
                        xmin_seq: seq,
                        xmax: None,
                        xmax_seq: None,
                        data: data.clone(),
                    };
                    v.heap_id = inner.db.put(stxn, v.encode(*table_id, *row_id))?;
                    new_versions.push(((*table_id, *row_id), Some(old_v), Some(v)));
                }
                WriteOp::Delete => {
                    let mut old_v =
                        old.ok_or_else(|| VaziError::internal("delete target vanished at commit"))?;
                    old_v.xmax = Some(txn);
                    old_v.xmax_seq = Some(seq);
                    inner
                        .db
                        .update(stxn, old_v.heap_id, old_v.encode(*table_id, *row_id))?;
                    new_versions.push(((*table_id, *row_id), Some(old_v), None));
                }
            }
        }
        inner.db.commit(stxn)
    };
    if let Err(e) = apply(inner) {
        let _ = inner.db.abort(stxn);
        return Err(e);
    }

    // WAL commit is durable: now publish versions + maintain indexes.
    inner.commit_seq = seq;
    for ((table_id, row_id), old_v, new_v) in new_versions {
        let chain = inner.chains.entry((table_id, row_id)).or_default();
        if let Some(old_v) = &old_v {
            if let Some(last) = chain.last_mut() {
                last.xmax = old_v.xmax;
                last.xmax_seq = old_v.xmax_seq;
            }
        }
        if let Some(v) = &new_v {
            chain.push(v.clone());
        }
        // Index maintenance for this table.
        let defs: Vec<IndexDef> = inner
            .indexes
            .values()
            .filter(|i| i.def.table_id == table_id)
            .map(|i| i.def.clone())
            .collect();
        for def in defs {
            if let Some(idx) = inner.indexes.get_mut(&def.id) {
                if let Some(old_v) = &old_v {
                    if let Some(key) = index_key(&old_v.data, &def.fields) {
                        {
                            if let Some(rows) = idx.tree.search(&key).cloned() {
                                let rows: Vec<u64> =
                                    rows.into_iter().filter(|r| *r != row_id).collect();
                                if rows.is_empty() {
                                    idx.tree.delete(&key);
                                } else {
                                    idx.tree.insert(key, rows);
                                }
                            }
                        }
                    }
                }
                if let Some(new_v) = &new_v {
                    if let Some(key) = index_key(&new_v.data, &def.fields) {
                        {
                            let mut rows = idx.tree.search(&key).cloned().unwrap_or_default();
                            if !rows.contains(&row_id) {
                                rows.push(row_id);
                                idx.tree.insert(key, rows);
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::Arc;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("vazi-txn-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }
    fn rec(v: i64) -> Record {
        Record::new().set(FieldId(1000), Value::Int64(v))
    }
    fn val(r: &Record) -> i64 {
        match r.get(FieldId(1000)) {
            Some(Value::Int64(x)) => *x,
            other => panic!("unexpected {other:?}"),
        }
    }
    fn seed(engine: &MvccEngine, v: i64) -> u64 {
        let t = engine.begin(Isolation::ReadCommitted);
        let row = engine.insert(t, 1, rec(v)).unwrap();
        engine.commit(t).unwrap();
        row
    }

    #[test]
    fn dirty_read_prevented_and_atomic_rollback() {
        let engine = MvccEngine::open(&temp_dir("dirty")).unwrap();
        let row = seed(&engine, 10);
        let t1 = engine.begin(Isolation::ReadCommitted);
        engine.update(t1, 1, row, rec(99)).unwrap();
        let t2 = engine.begin(Isolation::ReadCommitted);
        assert_eq!(
            val(&engine.get(t2, 1, row).unwrap().unwrap()),
            10,
            "no dirty read"
        );
        engine.rollback(t1).unwrap();
        engine.begin_statement(t2).unwrap();
        assert_eq!(val(&engine.get(t2, 1, row).unwrap().unwrap()), 10);
        engine.commit(t2).unwrap();
        // Rollback of insert leaves nothing.
        let t3 = engine.begin(Isolation::ReadCommitted);
        let r2 = engine.insert(t3, 1, rec(5)).unwrap();
        engine.rollback(t3).unwrap();
        let t4 = engine.begin(Isolation::ReadCommitted);
        assert!(engine.get(t4, 1, r2).unwrap().is_none());
        assert_eq!(engine.scan(t4, 1).unwrap().len(), 1);
        engine.commit(t4).unwrap();
    }

    #[test]
    fn repeatable_read_stable_vs_read_committed_fresh() {
        let engine = MvccEngine::open(&temp_dir("rr")).unwrap();
        let row = seed(&engine, 1);
        let rr = engine.begin(Isolation::RepeatableRead);
        let rc = engine.begin(Isolation::ReadCommitted);
        assert_eq!(val(&engine.get(rr, 1, row).unwrap().unwrap()), 1);
        // Concurrent committed update + insert.
        let w = engine.begin(Isolation::ReadCommitted);
        engine.update(w, 1, row, rec(2)).unwrap();
        engine.insert(w, 1, rec(3)).unwrap();
        engine.commit(w).unwrap();
        // RR: same snapshot even at a new statement; no phantom.
        engine.begin_statement(rr).unwrap();
        assert_eq!(val(&engine.get(rr, 1, row).unwrap().unwrap()), 1);
        assert_eq!(engine.scan(rr, 1).unwrap().len(), 1);
        // RC: fresh statement snapshot sees both changes.
        engine.begin_statement(rc).unwrap();
        assert_eq!(val(&engine.get(rc, 1, row).unwrap().unwrap()), 2);
        assert_eq!(engine.scan(rc, 1).unwrap().len(), 2);
        engine.commit(rr).unwrap();
        engine.commit(rc).unwrap();
        // Version chain carries xmin/xmax.
        let chain = engine.version_chain(1, row);
        assert_eq!(chain.len(), 2);
        assert!(
            chain[0].2.is_some() && chain[0].3.is_some(),
            "old version xmax stamped"
        );
        assert!(chain[1].2.is_none());
    }

    #[test]
    fn lost_update_detected_rr_and_lock_conflict_no_wait() {
        let engine = Arc::new(MvccEngine::open(&temp_dir("lost")).unwrap());
        let row = seed(&engine, 100);
        // Two RR txns read 100; both try to write based on it.
        let t1 = engine.begin(Isolation::RepeatableRead);
        let t2 = engine.begin(Isolation::RepeatableRead);
        assert_eq!(val(&engine.get(t1, 1, row).unwrap().unwrap()), 100);
        assert_eq!(val(&engine.get(t2, 1, row).unwrap().unwrap()), 100);
        engine.update(t1, 1, row, rec(90)).unwrap();
        // t2's write hits t1's row lock: immediate LockConflict, no waiting
        // (deadlock impossible), t2 doomed.
        let err = engine.update(t2, 1, row, rec(80)).unwrap_err();
        assert_eq!(err.code, ErrorCode::LockConflict);
        engine.rollback(t2).unwrap();
        engine.commit(t1).unwrap();
        // Retry after commit with a stale RR snapshot taken before t1:
        let t3 = engine.begin(Isolation::RepeatableRead);
        let w = engine.begin(Isolation::ReadCommitted);
        engine.update(w, 1, row, rec(70)).unwrap();
        engine.commit(w).unwrap();
        // t3 snapshot still sees 90; its update must fail first-committer-wins.
        assert_eq!(val(&engine.get(t3, 1, row).unwrap().unwrap()), 90);
        let err = engine.update(t3, 1, row, rec(60)).unwrap_err();
        assert_eq!(err.code, ErrorCode::SerializationFailure);
        engine.rollback(t3).unwrap();
        let t4 = engine.begin(Isolation::ReadCommitted);
        assert_eq!(val(&engine.get(t4, 1, row).unwrap().unwrap()), 70);
        engine.commit(t4).unwrap();
    }

    #[test]
    fn serializable_write_skew_aborts() {
        let engine = MvccEngine::open(&temp_dir("ser")).unwrap();
        // Two accounts; invariant: sum >= 0. Each txn reads both, withdraws
        // from a different one. RR would allow write skew; SER must abort one.
        let a = seed(&engine, 100);
        let b = seed(&engine, 100);
        let t1 = engine.begin(Isolation::Serializable);
        let t2 = engine.begin(Isolation::Serializable);
        assert_eq!(engine.scan(t1, 1).unwrap().len(), 2);
        assert_eq!(engine.scan(t2, 1).unwrap().len(), 2);
        engine.update(t1, 1, a, rec(-50)).unwrap();
        engine.update(t2, 1, b, rec(-50)).unwrap();
        engine.commit(t1).unwrap();
        let err = engine.commit(t2).unwrap_err();
        assert_eq!(err.code, ErrorCode::SerializationFailure);
        // Same shape under RR commits both (documented difference).
        let t3 = engine.begin(Isolation::RepeatableRead);
        let t4 = engine.begin(Isolation::RepeatableRead);
        engine.scan(t3, 1).unwrap();
        engine.scan(t4, 1).unwrap();
        engine.update(t3, 1, a, rec(0)).unwrap();
        engine.update(t4, 1, b, rec(0)).unwrap();
        engine.commit(t3).unwrap();
        engine.commit(t4).unwrap();
    }

    #[test]
    fn threaded_concurrent_inserts_and_counter() {
        let engine = Arc::new(MvccEngine::open(&temp_dir("threads")).unwrap());
        let counter = seed(&engine, 0);
        let mut handles = Vec::new();
        for n in 0..8 {
            let e = engine.clone();
            handles.push(std::thread::spawn(move || {
                for i in 0..25 {
                    let t = e.begin(Isolation::ReadCommitted);
                    e.insert(t, 2, rec(n * 1000 + i)).unwrap();
                    e.commit(t).unwrap();
                }
                // Increment counter with retry on conflict.
                for _ in 0..10 {
                    loop {
                        let t = e.begin(Isolation::RepeatableRead);
                        let cur = val(&e.get(t, 1, counter).unwrap().unwrap());
                        match e.update(t, 1, counter, rec(cur + 1)) {
                            Ok(()) => match e.commit(t) {
                                Ok(()) => break,
                                Err(_) => continue,
                            },
                            Err(_) => {
                                let _ = e.rollback(t);
                                std::thread::yield_now();
                            }
                        }
                    }
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        let t = engine.begin(Isolation::ReadCommitted);
        assert_eq!(engine.scan(t, 2).unwrap().len(), 200);
        assert_eq!(val(&engine.get(t, 1, counter).unwrap().unwrap()), 80);
        engine.commit(t).unwrap();
    }

    #[test]
    fn crash_during_commit_recovery() {
        let dir = temp_dir("crashcommit");
        let (kept, lost);
        {
            let engine = MvccEngine::open(&dir).unwrap();
            kept = seed(&engine, 1);
            // Committed update, no checkpoint: must survive via WAL.
            let t = engine.begin(Isolation::ReadCommitted);
            engine.update(t, 1, kept, rec(2)).unwrap();
            engine.commit(t).unwrap();
            // In-flight (uncommitted) insert at crash: must vanish.
            let t = engine.begin(Isolation::ReadCommitted);
            lost = engine.insert(t, 1, rec(3)).unwrap();
            engine.simulate_crash();
        }
        let engine = MvccEngine::open(&dir).unwrap();
        let t = engine.begin(Isolation::ReadCommitted);
        assert_eq!(val(&engine.get(t, 1, kept).unwrap().unwrap()), 2);
        assert!(engine.get(t, 1, lost).unwrap().is_none());
        assert_eq!(engine.version_chain(1, kept).len(), 2);
        engine.commit(t).unwrap();
        // Checkpoint + reopen keeps versions.
        engine.checkpoint().unwrap();
        drop(engine);
        let engine = MvccEngine::open(&dir).unwrap();
        let t = engine.begin(Isolation::ReadCommitted);
        assert_eq!(val(&engine.get(t, 1, kept).unwrap().unwrap()), 2);
        engine.commit(t).unwrap();
    }

    #[test]
    fn unique_index_enforced_and_index_scan() {
        let engine = MvccEngine::open(&temp_dir("unique")).unwrap();
        engine.register_index(IndexDef {
            id: 1,
            name: "uq_v".into(),
            table_id: 1,
            fields: vec![FieldId(1000)],
            unique: true,
        });
        let r1 = seed(&engine, 7);
        seed(&engine, 8);
        let t = engine.begin(Isolation::ReadCommitted);
        let err = engine.insert(t, 1, rec(7)).unwrap_err();
        assert_eq!(err.code, ErrorCode::DuplicateKey);
        engine.rollback(t).unwrap();
        let t = engine.begin(Isolation::ReadCommitted);
        let (rows, examined) = engine
            .index_scan(t, 1, &IndexBounds::Eq(vec![Value::Int64(7)]))
            .unwrap();
        assert_eq!(examined, 1);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, r1);
        let (rows, _) = engine
            .index_scan(
                t,
                1,
                &IndexBounds::Range {
                    lo: Some(vec![Value::Int64(7)]),
                    hi: Some(vec![Value::Int64(8)]),
                },
            )
            .unwrap();
        assert_eq!(rows.len(), 2);
        engine.commit(t).unwrap();
        // After delete commits, the key is free again.
        let t = engine.begin(Isolation::ReadCommitted);
        engine.delete(t, 1, r1).unwrap();
        engine.commit(t).unwrap();
        seed(&engine, 7);
    }
    #[test]
    fn composite_index_unique_ordering_and_disk_reload() {
        let dir = temp_dir("composite");
        let def = IndexDef {
            id: 5,
            name: "uq_ab".into(),
            table_id: 1,
            fields: vec![FieldId(1000), FieldId(1001)],
            unique: true,
        };
        let rec2 = |a: i64, b: &str| {
            Record::new()
                .set(FieldId(1000), Value::Int64(a))
                .set(FieldId(1001), Value::Text(b.into()))
        };
        {
            let engine = MvccEngine::open(&dir).unwrap();
            engine.register_index(def.clone());
            for (a, b) in [(1, "b"), (1, "a"), (2, "a"), (1, "c")] {
                let t = engine.begin(Isolation::ReadCommitted);
                engine.insert(t, 1, rec2(a, b)).unwrap();
                engine.commit(t).unwrap();
            }
            // Duplicate tuple rejected; same first component alone is fine.
            let t = engine.begin(Isolation::ReadCommitted);
            assert_eq!(
                engine.insert(t, 1, rec2(1, "a")).unwrap_err().code,
                ErrorCode::DuplicateKey
            );
            engine.rollback(t).unwrap();
            // Prefix scan a=1 returns rows in composite (a,b) order.
            let t = engine.begin(Isolation::ReadCommitted);
            let (rows, _) = engine
                .index_scan(t, 5, &IndexBounds::Eq(vec![Value::Int64(1)]))
                .unwrap();
            let bs: Vec<String> = rows
                .iter()
                .map(|(_, r)| match r.get(FieldId(1001)) {
                    Some(Value::Text(x)) => x.clone(),
                    _ => panic!(),
                })
                .collect();
            assert_eq!(bs, vec!["a", "b", "c"]);
            engine.commit(t).unwrap();
            engine.checkpoint().unwrap();
        }
        // Reopen: tree must come from validated disk pages, not a rebuild.
        let engine = MvccEngine::open(&dir).unwrap();
        engine.register_index(def.clone());
        let stats = engine.index_stats(5).unwrap();
        assert_eq!(
            stats.source,
            IndexSource::Disk,
            "index must load from disk pages after checkpoint+reopen"
        );
        assert_eq!(stats.entries, 4);
        assert!(stats.pages >= 1 && stats.persisted);
        let t = engine.begin(Isolation::ReadCommitted);
        let (rows, examined) = engine
            .index_scan(
                t,
                5,
                &IndexBounds::Eq(vec![Value::Int64(1), Value::Text("b".into())]),
            )
            .unwrap();
        assert_eq!((rows.len(), examined), (1, 1));
        engine.commit(t).unwrap();
        // Write after checkpoint, crash without checkpoint: reopen loads
        // disk pages + delta-applies the newer row.
        let t = engine.begin(Isolation::ReadCommitted);
        engine.insert(t, 1, rec2(3, "z")).unwrap();
        engine.commit(t).unwrap();
        engine.simulate_crash();
        let engine = MvccEngine::open(&dir).unwrap();
        engine.register_index(def);
        let stats = engine.index_stats(5).unwrap();
        assert_eq!(stats.source, IndexSource::DiskDelta);
        assert_eq!(stats.entries, 5);
    }

    #[test]
    fn vacuum_reclaims_versions_but_respects_active_snapshot() {
        let dir = temp_dir("mvcc-vacuum");
        let engine = MvccEngine::open(&dir).unwrap();
        let row = seed(&engine, 1);
        for v in 2..=20 {
            let t = engine.begin(Isolation::ReadCommitted);
            engine.update(t, 1, row, rec(v)).unwrap();
            engine.commit(t).unwrap();
        }
        assert_eq!(engine.version_chain(1, row).len(), 20);
        // An active RR snapshot still needs the version it sees.
        let reader = engine.begin(Isolation::RepeatableRead);
        let t = engine.begin(Isolation::ReadCommitted);
        engine.update(t, 1, row, rec(99)).unwrap();
        engine.commit(t).unwrap();
        let report = engine.vacuum(None).unwrap();
        assert!(
            report.versions_removed >= 18,
            "old versions reclaimed: {report:?}"
        );
        assert_eq!(
            val(&engine.get(reader, 1, row).unwrap().unwrap()),
            20,
            "active snapshot version preserved"
        );
        engine.commit(reader).unwrap();
        let report = engine.vacuum(None).unwrap();
        assert!(report.versions_removed >= 1);
        assert_eq!(engine.version_chain(1, row).len(), 1);
        let t = engine.begin(Isolation::ReadCommitted);
        assert_eq!(val(&engine.get(t, 1, row).unwrap().unwrap()), 99);
        engine.commit(t).unwrap();
    }
}
