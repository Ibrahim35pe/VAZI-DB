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
//! Concurrency (Phase 2): readers run concurrently under an
//! `RwLock` read lock and never wait on a committing writer's
//! fsync (commit validates/plans briefly under the write lock,
//! applies WAL under a separate storage mutex, then publishes
//! under the write lock — all-or-nothing visibility). A write gate
//! serialises durable-state mutations; lock order is
//! write_gate -> inner -> db, never inverted (see `MvccEngine`).
//!
//! Phase A: `vacuum` garbage-collects versions no active snapshot can
//! see (and dropped-table chains when given the live table set), then
//! compacts storage. Indexes are composite-capable and persist as
//! on-disk B+Tree pages (see vazi-storage); registration loads them
//! from disk when their stamp is current, delta-applies newer rows, or
//! rebuilds — `index_stats` reports which. Single process (threads OK
//! via `Arc<MvccEngine>`).

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex, RwLock};
use vazi_core::{crc32, ErrorCode, FieldId, RecordId, Result, TxnId, VaziError};
use vazi_storage::{BPlusTree, Database, DatabaseConfig};
use vazi_types::{
    decode_record, decode_record_fields, encode_composite_key, encode_record, encode_sortable_key,
    Decimal, Record, Value,
};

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

/// Outcome of one bounded `vacuum_step` call.
#[derive(Debug, Clone, Copy, Default)]
pub struct VacuumStepReport {
    pub versions_removed: usize,
    pub rows_removed: usize,
    /// True when no dead versions remain (at the horizon observed).
    pub done: bool,
}

/// Index scan outcome: `(row_id, visible record)` pairs plus how many
/// entries were examined to produce them.
pub type IndexScanResult = (Vec<(u64, Record)>, usize);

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
    let a_float = matches!(a, Value::Float64(_) | Value::Float32(_));
    let b_float = matches!(b, Value::Float64(_) | Value::Float32(_));
    if a_float && b_float {
        return as_f64(a) == as_f64(b);
    }
    if a_float || b_float {
        // Float vs exact numeric: compare exactly, never through
        // f64 — Int64(9007199254740993) used to equal
        // Float64(9007199254740992.0) because both round to the
        // same f64, producing false duplicates / false PK matches.
        // The float side converts via its shortest round-trip
        // decimal (0.1f64 == Decimal 0.1, as before); the other
        // side is exact. A float too large/small for Decimal
        // cannot equal any i128-backed numeric.
        return match (exact_decimal(a), exact_decimal(b)) {
            (Some(x), Some(y)) => canonical_decimal(x) == canonical_decimal(y),
            _ => false,
        };
    }
    canonical_key(a) == canonical_key(b)
}

/// Exact decimal form of a numeric value, for float comparisons.
fn exact_decimal(v: &Value) -> Option<Decimal> {
    Some(match v {
        Value::Int16(x) => Decimal {
            scaled: *x as i128,
            scale: 0,
        },
        Value::Int32(x) => Decimal {
            scaled: *x as i128,
            scale: 0,
        },
        Value::Int64(x) => Decimal {
            scaled: *x as i128,
            scale: 0,
        },
        Value::UInt64(x) => Decimal {
            scaled: *x as i128,
            scale: 0,
        },
        Value::Decimal(d) => *d,
        Value::Money(m) => Decimal {
            scaled: m.minor,
            scale: 2,
        },
        Value::Percentage(p) => Decimal {
            scaled: p.0 as i128,
            scale: 2,
        },
        Value::Length(q) | Value::Weight(q) | Value::Temperature(q) | Value::Duration(q) => {
            q.base_amount()
        }
        Value::Float32(x) if x.is_finite() => Decimal::parse(&format!("{x}")).ok()?,
        Value::Float64(x) if x.is_finite() => Decimal::parse(&format!("{x}")).ok()?,
        _ => return None,
    })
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

/// One row version's MVCC metadata. The payload lives only in the
/// heap record `heap_id` (plus a bounded engine cache); it is fetched
/// through the storage buffer pool when a read actually needs it
/// (lazy versions — see docs/LAZY_VERSIONS_DESIGN.md). Visibility is
/// decided from this metadata alone, before any fetch.
#[derive(Debug, Clone)]
struct Version {
    heap_id: RecordId,
    xmin: TxnId,
    xmin_seq: u64,
    xmax: Option<TxnId>,
    xmax_seq: Option<u64>,
}

impl Version {
    fn visible_at(&self, snapshot_seq: u64) -> bool {
        self.xmin_seq <= snapshot_seq && self.xmax_seq.map(|s| s > snapshot_seq).unwrap_or(true)
    }
    fn encode(&self, table_id: u64, row_id: u64, data: &Record) -> Record {
        let mut rec = data.clone();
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

/// Versions of one row, oldest first. The common single-version row
/// is stored inline (no Vec allocation per row — metadata footprint
/// is the remaining RAM ceiling after lazy versions).
#[derive(Debug, Clone)]
enum Chain {
    One(Version),
    Many(Vec<Version>),
}

impl Chain {
    fn iter(&self) -> std::slice::Iter<'_, Version> {
        match self {
            Chain::One(v) => std::slice::from_ref(v).iter(),
            Chain::Many(vs) => vs.iter(),
        }
    }
    fn last(&self) -> Option<&Version> {
        match self {
            Chain::One(v) => Some(v),
            Chain::Many(vs) => vs.last(),
        }
    }
    fn last_mut(&mut self) -> Option<&mut Version> {
        match self {
            Chain::One(v) => Some(v),
            Chain::Many(vs) => vs.last_mut(),
        }
    }
    fn push(&mut self, v: Version) {
        match self {
            Chain::One(first) => {
                let first = first.clone();
                *self = Chain::Many(vec![first, v]);
            }
            Chain::Many(vs) => vs.push(v),
        }
    }
    fn len(&self) -> usize {
        match self {
            Chain::One(_) => 1,
            Chain::Many(vs) => vs.len(),
        }
    }
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Keep versions for which `keep` returns true; returns how many
    /// were removed. Normalises back to `One` when one survives.
    fn retain(&mut self, mut keep: impl FnMut(&Version) -> bool) -> usize {
        let before = self.len();
        match self {
            Chain::One(v) => {
                if !keep(v) {
                    *self = Chain::Many(Vec::new());
                }
            }
            Chain::Many(vs) => {
                vs.retain(|v| keep(v));
                if vs.len() == 1 {
                    *self = Chain::One(vs[0].clone());
                }
            }
        }
        before - self.len()
    }
}

/// Bounded cache of fetched version payloads, keyed by heap record
/// id (ids are never reused). Eviction is oldest-inserted first;
/// capacity 0 disables caching. This is a leaf lock: never held
/// while acquiring write_gate/inner/db.
struct VersionCache {
    map: HashMap<RecordId, (Arc<Record>, usize)>,
    order: VecDeque<RecordId>,
    /// Record-count capacity (env VAZI_VERSION_CACHE_RECORDS).
    capacity: usize,
    /// Byte capacity (env VAZI_VERSION_CACHE_BYTES, default
    /// 64 MiB): a count bound alone lets 16384 cached 256 MiB
    /// media records claim unbounded RAM.
    capacity_bytes: usize,
    total_bytes: usize,
}

impl VersionCache {
    fn from_env() -> Self {
        let capacity = std::env::var("VAZI_VERSION_CACHE_RECORDS")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|n| *n <= 1_000_000)
            .unwrap_or(16384);
        let capacity_bytes = std::env::var("VAZI_VERSION_CACHE_BYTES")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|n| *n <= 4 * 1024 * 1024 * 1024)
            .unwrap_or(64 * 1024 * 1024);
        Self {
            map: HashMap::new(),
            order: VecDeque::new(),
            capacity,
            capacity_bytes,
            total_bytes: 0,
        }
    }
    fn get(&self, id: RecordId) -> Option<Arc<Record>> {
        self.map.get(&id).map(|(rec, _)| Arc::clone(rec))
    }
    fn insert(&mut self, id: RecordId, record: Arc<Record>) {
        if self.capacity == 0 || self.capacity_bytes == 0 || self.map.contains_key(&id) {
            return;
        }
        let bytes = vazi_types::encoded_record_len(&record);
        if bytes > self.capacity_bytes {
            return; // a single record bigger than the budget is never cached
        }
        while self.map.len() >= self.capacity || self.total_bytes + bytes > self.capacity_bytes {
            match self.order.pop_front() {
                Some(old) => {
                    if let Some((_, old_bytes)) = self.map.remove(&old) {
                        self.total_bytes -= old_bytes;
                    }
                    // Stale order entries (purged ids) are skipped.
                }
                None => break,
            }
        }
        self.total_bytes += bytes;
        self.map.insert(id, (record, bytes));
        self.order.push_back(id);
    }
    fn purge(&mut self, ids: &[RecordId]) {
        if ids.is_empty() {
            return;
        }
        let dead: HashSet<RecordId> = ids.iter().copied().collect();
        for id in ids {
            if let Some((_, bytes)) = self.map.remove(id) {
                self.total_bytes -= bytes;
            }
        }
        // The order queue must not leak purged ids: it used to grow
        // without bound across vacuum cycles.
        self.order.retain(|id| !dead.contains(id));
    }
    #[cfg(test)]
    fn len(&self) -> usize {
        self.map.len()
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
    /// Owning transaction: a savepoint may only be rolled back
    /// within the transaction that created it.
    txn: TxnId,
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
    /// Serializable read sets behind their own mutexes (interior
    /// mutability): read paths hold only `inner.read()`, so recording
    /// a read must not need `&mut TxnState`. These are leaf locks —
    /// held only for one insert/clone/iterate, never while acquiring
    /// write_gate/inner/db.
    read_rows: Mutex<HashSet<(u64, u64)>>,
    read_tables: Mutex<HashSet<u64>>,
    doomed: Option<String>,
}

/// A durable prepared transaction (two-phase commit participant
/// state). Persisted as a blob (`__vazi_prepared__/<gid>`, hex of
/// the binary form below, CRC32-checked) in one WAL-committed
/// storage transaction at prepare time; reconstructed on open with
/// its locks re-acquired, so a participant that crashes or
/// restarts while in-doubt still honours the coordinator's
/// decision. Resolution replaces the prepared blob with an
/// outcome blob (`__vazi_prepared_outcome__/<gid>`) in the SAME
/// storage transaction that applies (commit) or discards (abort)
/// the writes, which is what makes commit/abort idempotent and
/// crash-safe at every point.
struct PreparedState {
    txn: TxnId,
    isolation: Isolation,
    snapshot_seq: u64,
    writes: BTreeMap<(u64, u64), WriteOp>,
    read_rows: HashSet<(u64, u64)>,
    read_tables: HashSet<u64>,
    row_locks: Vec<(u64, u64)>,
    key_locks: Vec<(u64, u64, Vec<u8>)>,
}

/// Public view of one in-doubt prepared transaction.
#[derive(Debug, Clone)]
pub struct PreparedInfo {
    pub gid: String,
    pub txn: TxnId,
    pub snapshot_seq: u64,
    pub write_count: usize,
    pub tables: Vec<u64>,
}

/// Resolution state of a global transaction id at this participant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreparedStatus {
    Prepared,
    Committed,
    Aborted,
    Unknown,
}

const PREPARED_BLOB_PREFIX: &str = "__vazi_prepared__/";
const PREPARED_OUTCOME_PREFIX: &str = "__vazi_prepared_outcome__/";

/// Global ids become blob keys: keep them to a safe, bounded set.
pub fn validate_gid(gid: &str) -> Result<()> {
    if gid.is_empty()
        || gid.len() > 200
        || !gid
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(VaziError::invalid(format!(
            "invalid global transaction id {gid:?}: expected 1..=200 chars of [A-Za-z0-9._-]"
        )));
    }
    Ok(())
}

fn prepared_blob_key(gid: &str) -> String {
    format!("{PREPARED_BLOB_PREFIX}{gid}")
}
fn prepared_outcome_key(gid: &str) -> String {
    format!("{PREPARED_OUTCOME_PREFIX}{gid}")
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push_str(&format!("{b:02x}"));
    }
    out
}
fn hex_decode(text: &str) -> Result<Vec<u8>> {
    if !text.len().is_multiple_of(2) {
        return Err(VaziError::corrupt("prepared blob: odd hex length"));
    }
    let mut out = Vec::with_capacity(text.len() / 2);
    let bytes = text.as_bytes();
    for pair in bytes.as_chunks::<2>().0 {
        let hi = (pair[0] as char).to_digit(16);
        let lo = (pair[1] as char).to_digit(16);
        match (hi, lo) {
            (Some(h), Some(l)) => out.push((h * 16 + l) as u8),
            _ => return Err(VaziError::corrupt("prepared blob: bad hex")),
        }
    }
    Ok(out)
}

struct BinWriter(Vec<u8>);
impl BinWriter {
    fn u8(&mut self, v: u8) {
        self.0.push(v);
    }
    fn u32(&mut self, v: u32) {
        self.0.extend_from_slice(&v.to_le_bytes());
    }
    fn u64(&mut self, v: u64) {
        self.0.extend_from_slice(&v.to_le_bytes());
    }
    fn bytes(&mut self, v: &[u8]) {
        self.u32(v.len() as u32);
        self.0.extend_from_slice(v);
    }
}
struct BinReader<'a> {
    buf: &'a [u8],
    pos: usize,
}
impl<'a> BinReader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.pos + n > self.buf.len() {
            return Err(VaziError::corrupt("prepared blob: truncated"));
        }
        let out = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(out)
    }
    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn bytes(&mut self) -> Result<Vec<u8>> {
        let n = self.u32()? as usize;
        if n > 512 * 1024 * 1024 {
            return Err(VaziError::corrupt("prepared blob: field too large"));
        }
        Ok(self.take(n)?.to_vec())
    }
    fn count(&mut self) -> Result<usize> {
        let n = self.u32()? as usize;
        if n > 100_000_000 {
            return Err(VaziError::corrupt("prepared blob: count too large"));
        }
        Ok(n)
    }
}

fn encode_prepared(state: &PreparedState) -> String {
    let mut w = BinWriter(Vec::new());
    w.u8(1); // format version
    w.u64(state.txn.0);
    w.u8(match state.isolation {
        Isolation::ReadCommitted => 0,
        Isolation::RepeatableRead => 1,
        Isolation::Serializable => 2,
    });
    w.u64(state.snapshot_seq);
    w.u32(state.writes.len() as u32);
    for ((table_id, row_id), op) in &state.writes {
        w.u64(*table_id);
        w.u64(*row_id);
        match op {
            WriteOp::Insert(rec) => {
                w.u8(0);
                w.bytes(&encode_record(rec));
            }
            WriteOp::Update(rec) => {
                w.u8(1);
                w.bytes(&encode_record(rec));
            }
            WriteOp::Delete => w.u8(2),
        }
    }
    w.u32(state.read_rows.len() as u32);
    for (t, r) in &state.read_rows {
        w.u64(*t);
        w.u64(*r);
    }
    w.u32(state.read_tables.len() as u32);
    for t in &state.read_tables {
        w.u64(*t);
    }
    w.u32(state.row_locks.len() as u32);
    for (t, r) in &state.row_locks {
        w.u64(*t);
        w.u64(*r);
    }
    w.u32(state.key_locks.len() as u32);
    for (t, idx, key) in &state.key_locks {
        w.u64(*t);
        w.u64(*idx);
        w.bytes(key);
    }
    let crc = crc32(&w.0);
    w.u32(crc);
    hex_encode(&w.0)
}

fn decode_prepared(text: &str) -> Result<PreparedState> {
    let bytes = hex_decode(text)?;
    if bytes.len() < 5 {
        return Err(VaziError::corrupt("prepared blob: too short"));
    }
    let (body, crc_bytes) = bytes.split_at(bytes.len() - 4);
    let stored = u32::from_le_bytes(crc_bytes.try_into().unwrap());
    if crc32(body) != stored {
        return Err(VaziError::corrupt("prepared blob: CRC mismatch"));
    }
    let mut r = BinReader { buf: body, pos: 0 };
    if r.u8()? != 1 {
        return Err(VaziError::corrupt("prepared blob: unknown format version"));
    }
    let txn = TxnId(r.u64()?);
    let isolation = match r.u8()? {
        0 => Isolation::ReadCommitted,
        1 => Isolation::RepeatableRead,
        2 => Isolation::Serializable,
        _ => return Err(VaziError::corrupt("prepared blob: bad isolation")),
    };
    let snapshot_seq = r.u64()?;
    let mut writes = BTreeMap::new();
    for _ in 0..r.count()? {
        let table_id = r.u64()?;
        let row_id = r.u64()?;
        let op = match r.u8()? {
            0 => WriteOp::Insert(decode_record(&r.bytes()?)?),
            1 => WriteOp::Update(decode_record(&r.bytes()?)?),
            2 => WriteOp::Delete,
            _ => return Err(VaziError::corrupt("prepared blob: bad write op")),
        };
        writes.insert((table_id, row_id), op);
    }
    let mut read_rows = HashSet::new();
    for _ in 0..r.count()? {
        read_rows.insert((r.u64()?, r.u64()?));
    }
    let mut read_tables = HashSet::new();
    for _ in 0..r.count()? {
        read_tables.insert(r.u64()?);
    }
    let mut row_locks = Vec::new();
    for _ in 0..r.count()? {
        row_locks.push((r.u64()?, r.u64()?));
    }
    let mut key_locks = Vec::new();
    for _ in 0..r.count()? {
        let t = r.u64()?;
        let idx = r.u64()?;
        let key = r.bytes()?;
        key_locks.push((t, idx, key));
    }
    if r.pos != body.len() {
        return Err(VaziError::corrupt("prepared blob: trailing bytes"));
    }
    Ok(PreparedState {
        txn,
        isolation,
        snapshot_seq,
        writes,
        read_rows,
        read_tables,
        row_locks,
        key_locks,
    })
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

/// Does a full composite index key fall inside `bounds`, using exactly
/// the encoded-key ranges the tree lookup uses (prefix bounds are
/// `[encode(prefix), encode(prefix) + 0xFF]`, inclusive)? This is the
/// test a visible version's key must pass for the row to be an index
/// match at a snapshot, independent of what the latest committed key
/// (the one in the tree) is.
fn index_bounds_match(key: &[u8], field_count: usize, bounds: &IndexBounds) -> bool {
    fn prefix_end(mut key: Vec<u8>) -> Vec<u8> {
        key.push(0xFF);
        key
    }
    match bounds {
        IndexBounds::Eq(values) => {
            let bound = encode_composite_key(values);
            if values.len() >= field_count {
                key == bound.as_slice()
            } else {
                key >= bound.as_slice() && key <= prefix_end(bound).as_slice()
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
            key >= start.as_slice() && key <= end.as_slice()
        }
    }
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
    /// (table_id,row_id) -> versions ordered by xmin_seq ascending.
    chains: BTreeMap<(u64, u64), Chain>,
    txns: HashMap<TxnId, TxnState>,
    row_locks: HashMap<(u64, u64), TxnId>,
    key_locks: HashMap<(u64, u64, Vec<u8>), TxnId>,
    indexes: HashMap<u64, IndexState>,
    /// Durable prepared (2PC in-doubt) transactions by global id.
    /// Their row/key locks stay in the lock maps under the original
    /// TxnId until commit_prepared/abort_prepared resolves them.
    prepared: HashMap<String, PreparedState>,
    catalog_heap_id: Option<RecordId>,
    catalog_text: Option<String>,
    /// key -> chunk heap ids in seq order (text fetched lazily on
    /// load_blob; retaining every blob's text — change-log segments
    /// above all — was a second RAM ceiling)
    blobs: BTreeMap<String, Vec<RecordId>>,
    next_txn: u64,
    next_row: u64,
    commit_seq: u64,
}

/// Key range covering exactly one table's chains in the BTreeMap,
/// so table scans are O(table) not O(database) (Phase 2).
fn table_range(table_id: u64) -> std::ops::RangeInclusive<(u64, u64)> {
    (table_id, 0)..=(table_id, u64::MAX)
}

pub struct MvccEngine {
    /// Serialises every operation that mutates durable state or the
    /// index registry: commit, vacuum/vacuum_step, checkpoint,
    /// hot_snapshot, register/unregister_index, save_catalog,
    /// save_blob, demote/promote, rollback-with-writes. Buffering
    /// writes (insert/update/delete) and all reads do NOT take it,
    /// so they proceed while a commit fsyncs.
    write_gate: Mutex<()>,
    /// MVCC state (chains, txns, locks, indexes, catalog/blob cache).
    /// Readers take `read()` and run concurrently; only state
    /// mutation (begin, buffering writes, commit validate/publish,
    /// vacuum pruning, ...) takes `write()`, briefly.
    inner: RwLock<Inner>,
    /// Storage kernel, separate so commit's WAL apply + fsync runs
    /// under this lock alone — readers never wait on fsync. Every
    /// `Database` access in this crate goes through this mutex
    /// (metrics included), which is also what makes hot_snapshot's
    /// file copy safe while holding it: no buffer-pool writeback
    /// can run concurrently.
    //
    // LOCK ORDER (fixed, never inverted):
    //   write_gate  ->  inner  ->  db
    // A lock may be released and a later one taken on its own
    // (e.g. commit drops `inner` before taking `db` for fsync, then
    // re-takes `inner` to publish after releasing `db`), but while
    // holding one lock only locks to its right may be acquired.
    // TxnState read-set mutexes are leaves below all three.
    db: Mutex<Database>,
    /// Bounded payload cache for lazy versions (leaf lock, see
    /// `VersionCache`).
    cache: Mutex<VersionCache>,
}

fn strip_system_fields(rec: &mut Record) {
    for f in [
        F_KIND, F_TABLE, F_ROW, F_XMIN, F_XMIN_SEQ, F_XMAX, F_XMAX_SEQ,
    ] {
        rec.fields.remove(&f);
    }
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
        // Chains are built inline (Chain::One for the common
        // single-version row) instead of a Vec per row that is
        // converted afterwards: at 10M rows the Vec-per-row form
        // meant 10M heap allocations held simultaneously during
        // reopen, on top of the storage index.
        let mut raw_chains: BTreeMap<(u64, u64), Chain> = BTreeMap::new();
        let mut catalog_heap_id = None;
        let mut catalog_text = None;
        let mut blob_chunks: BTreeMap<String, Vec<(u64, RecordId)>> = BTreeMap::new();
        let mut next_txn = 1u64;
        let mut next_row = 1u64;
        let mut commit_seq = 0u64;
        // Metadata-only streaming scan (lazy versions): decode just
        // the system fields of each heap record and skip payloads
        // without allocating them, so open retains no row data.
        // Catalog text is wanted explicitly (small engine state);
        // blob chunk text is NOT — only key/seq metadata, text is
        // fetched on demand by load_blob.
        const WANTED: &[FieldId] = &[
            F_KIND,
            F_TABLE,
            F_ROW,
            F_XMIN,
            F_XMIN_SEQ,
            F_XMAX,
            F_XMAX_SEQ,
            F_CATALOG_TEXT,
            F_BLOB_KEY,
            F_BLOB_SEQ,
        ];
        db.scan_each_encoded(|heap_id, encoded| {
            let rec = decode_record_fields(encoded, WANTED)?;
            match rec.get(F_KIND) {
                Some(Value::Int64(KIND_VERSION)) => {
                    let table_id = get_u64(&rec, F_TABLE).unwrap_or(0);
                    let row_id = get_u64(&rec, F_ROW).unwrap_or(0);
                    let xmin = TxnId(get_u64(&rec, F_XMIN).unwrap_or(0));
                    let xmin_seq = get_u64(&rec, F_XMIN_SEQ).unwrap_or(0);
                    let xmax_raw = get_u64(&rec, F_XMAX).unwrap_or(0);
                    let xmax_seq_raw = get_u64(&rec, F_XMAX_SEQ).unwrap_or(0);
                    next_txn = next_txn.max(xmin.0 + 1).max(xmax_raw + 1);
                    next_row = next_row.max(row_id + 1);
                    commit_seq = commit_seq.max(xmin_seq).max(xmax_seq_raw);
                    let version = Version {
                        heap_id,
                        xmin,
                        xmin_seq,
                        xmax: (xmax_raw != 0).then_some(TxnId(xmax_raw)),
                        xmax_seq: (xmax_seq_raw != 0).then_some(xmax_seq_raw),
                    };
                    match raw_chains.entry((table_id, row_id)) {
                        std::collections::btree_map::Entry::Vacant(e) => {
                            e.insert(Chain::One(version));
                        }
                        std::collections::btree_map::Entry::Occupied(mut e) => {
                            e.get_mut().push(version);
                        }
                    }
                }
                Some(Value::Int64(KIND_CATALOG)) => {
                    catalog_heap_id = Some(heap_id);
                    if let Some(Value::Text(t)) = rec.get(F_CATALOG_TEXT) {
                        catalog_text = Some(t.clone());
                    }
                }
                Some(Value::Int64(KIND_BLOB)) => {
                    if let (Some(Value::Text(key)), Some(seq)) =
                        (rec.get(F_BLOB_KEY), get_u64(&rec, F_BLOB_SEQ))
                    {
                        blob_chunks
                            .entry(key.clone())
                            .or_default()
                            .push((seq, heap_id));
                    }
                }
                _ => { /* legacy Phase-1 record: preserved in heap, not MVCC-visible */ }
            }
            Ok(())
        })?;
        // Heap scan order is not xmin_seq order; only multi-version
        // chains need sorting (single-version rows are already
        // final, which is the overwhelmingly common case).
        let mut chains = raw_chains;
        for chain in chains.values_mut() {
            if let Chain::Many(vs) = chain {
                vs.sort_by_key(|v| v.xmin_seq);
            }
        }
        let mut blobs: BTreeMap<String, Vec<RecordId>> = BTreeMap::new();
        for (key, mut chunks) in blob_chunks {
            chunks.sort_by_key(|(seq, _)| *seq);
            blobs.insert(key, chunks.into_iter().map(|(_, id)| id).collect());
        }
        // 2PC recovery: reconstruct in-doubt prepared transactions
        // and re-acquire their locks before serving anything. A
        // corrupt prepared blob fails the open loudly — silently
        // dropping it would break a coordinator decision this
        // participant already voted for.
        let mut prepared: HashMap<String, PreparedState> = HashMap::new();
        let mut row_locks: HashMap<(u64, u64), TxnId> = HashMap::new();
        let mut key_locks: HashMap<(u64, u64, Vec<u8>), TxnId> = HashMap::new();
        for (key, ids) in &blobs {
            let Some(gid) = key.strip_prefix(PREPARED_BLOB_PREFIX) else {
                continue;
            };
            let mut text = String::new();
            for id in ids {
                let rec = db.fetch_record(*id)?.ok_or_else(|| {
                    VaziError::corrupt(format!(
                        "prepared transaction {gid}: chunk record {} missing",
                        id.0
                    ))
                })?;
                match rec.get(F_BLOB_DATA) {
                    Some(Value::Text(chunk)) => text.push_str(chunk),
                    _ => {
                        return Err(VaziError::corrupt(format!(
                            "prepared transaction {gid}: chunk record {} has no payload",
                            id.0
                        )))
                    }
                }
            }
            let state = decode_prepared(&text).map_err(|e| {
                VaziError::corrupt(format!("prepared transaction {gid}: {}", e.message))
            })?;
            next_txn = next_txn.max(state.txn.0 + 1);
            for lock in &state.row_locks {
                row_locks.insert(*lock, state.txn);
            }
            for lock in &state.key_locks {
                key_locks.insert(lock.clone(), state.txn);
            }
            prepared.insert(gid.to_string(), state);
        }
        Ok(Self {
            write_gate: Mutex::new(()),
            db: Mutex::new(db),
            cache: Mutex::new(VersionCache::from_env()),
            inner: RwLock::new(Inner {
                chains,
                txns: HashMap::new(),
                row_locks,
                key_locks,
                indexes: HashMap::new(),
                prepared,
                catalog_heap_id,
                catalog_text,
                blobs,
                next_txn,
                next_row,
                commit_seq,
            }),
        })
    }

    /// Fetch one version payload by heap id: bounded cache first,
    /// then the storage buffer pool (no cold promotion). System
    /// fields are stripped, matching the record shape reads have
    /// always returned. A missing heap record for a live version is
    /// corruption and is reported, never faked.
    fn fetch_version(&self, heap_id: RecordId) -> Result<Arc<Record>> {
        if let Some(hit) = self.cache.lock().unwrap().get(heap_id) {
            return Ok(hit);
        }
        let mut rec = self
            .db
            .lock()
            .unwrap()
            .fetch_record(heap_id)?
            .ok_or_else(|| {
                VaziError::corrupt(format!(
                    "version heap record {} missing from storage",
                    heap_id.0
                ))
            })?;
        strip_system_fields(&mut rec);
        let arc = Arc::new(rec);
        self.cache.lock().unwrap().insert(heap_id, Arc::clone(&arc));
        Ok(arc)
    }

    /// Batch fetch in argument order. `fill_cache` is for point /
    /// index-candidate reads; full scans pass false so a table scan
    /// does not churn the bounded cache (the buffer pool still
    /// caches pages).
    fn fetch_versions(&self, heap_ids: &[RecordId], fill_cache: bool) -> Result<Vec<Arc<Record>>> {
        let mut out: Vec<Option<Arc<Record>>> = Vec::with_capacity(heap_ids.len());
        let mut misses: Vec<(usize, RecordId)> = Vec::new();
        {
            let cache = self.cache.lock().unwrap();
            for (i, id) in heap_ids.iter().enumerate() {
                match cache.get(*id) {
                    Some(hit) => out.push(Some(hit)),
                    None => {
                        out.push(None);
                        misses.push((i, *id));
                    }
                }
            }
        }
        if !misses.is_empty() {
            let miss_ids: Vec<RecordId> = misses.iter().map(|(_, id)| *id).collect();
            let fetched = self.db.lock().unwrap().fetch_records(&miss_ids)?;
            let mut cache = self.cache.lock().unwrap();
            for ((i, id), rec) in misses.into_iter().zip(fetched) {
                let mut rec = rec.ok_or_else(|| {
                    VaziError::corrupt(format!("version heap record {} missing from storage", id.0))
                })?;
                strip_system_fields(&mut rec);
                let arc = Arc::new(rec);
                if fill_cache {
                    cache.insert(id, Arc::clone(&arc));
                }
                out[i] = Some(arc);
            }
        }
        Ok(out.into_iter().map(|r| r.unwrap()).collect())
    }

    /// Owned batch fetch for full scans: no cache lookup, no Arc,
    /// no extra clone — storage returns owned records directly.
    fn fetch_owned(&self, heap_ids: &[RecordId]) -> Result<Vec<Record>> {
        let fetched = self.db.lock().unwrap().fetch_records(heap_ids)?;
        let mut out = Vec::with_capacity(fetched.len());
        for (id, rec) in heap_ids.iter().zip(fetched) {
            let mut rec = rec.ok_or_else(|| {
                VaziError::corrupt(format!("version heap record {} missing from storage", id.0))
            })?;
            strip_system_fields(&mut rec);
            out.push(rec);
        }
        Ok(out)
    }

    pub fn commit_seq(&self) -> u64 {
        self.inner.read().unwrap().commit_seq
    }
    pub fn active_txns(&self) -> usize {
        self.inner.read().unwrap().txns.len()
    }
    /// WAL size in bytes (Phase 9 metrics).
    pub fn wal_bytes(&self) -> u64 {
        self.db.lock().unwrap().wal_bytes()
    }
    /// Latest WAL LSN (Phase 9 metrics/change feed).
    pub fn current_lsn(&self) -> u64 {
        self.db.lock().unwrap().current_lsn()
    }
    /// WAL write-reduction counters (frames, compression, fsyncs).
    pub fn wal_stats(&self) -> vazi_storage::WalStats {
        self.db.lock().unwrap().wal_stats()
    }
    /// Cold-tier state of the storage kernel.
    pub fn tier_stats(&self) -> vazi_storage::TierStats {
        self.db.lock().unwrap().tier_stats()
    }
    /// Live row count of a table (latest committed versions).
    pub fn table_row_count(&self, table_id: u64) -> u64 {
        let inner = self.inner.read().unwrap();
        inner
            .chains
            .range(table_range(table_id))
            .filter(|(_, chain)| chain.last().map(|v| v.xmax_seq.is_none()).unwrap_or(false))
            .count() as u64
    }
    /// Rows of a table visible to `txn` (snapshot + own writes),
    /// counted from version metadata only — no payload is fetched.
    /// This is what makes `SELECT COUNT(*) FROM t` O(metadata)
    /// instead of materialising every row: at 10M rows the scan
    /// path built 10M records plus context rows on top of the
    /// reopen metadata, which is the memory spike that killed the
    /// 2026-12-21 GitHub verify step (run #4). Semantics match
    /// `scan`: serializable read-set recording, doomed check, and
    /// own insert/update/delete overlay.
    pub fn count_visible(&self, txn: TxnId, table_id: u64) -> Result<u64> {
        let inner = self.inner.read().unwrap();
        let state = inner.txns.get(&txn).ok_or_else(|| txn_not_found(txn))?;
        check_doomed(state)?;
        if state.isolation == Isolation::Serializable {
            state.read_tables.lock().unwrap().insert(table_id);
        }
        let snapshot = state.snapshot_seq;
        let mut count: i64 = 0;
        for ((_, row_id), chain) in inner.chains.range(table_range(table_id)) {
            let visible = chain.iter().rev().any(|v| v.visible_at(snapshot));
            // Own writes overlay the snapshot exactly as in scan.
            let present = match state.writes.get(&(table_id, *row_id)) {
                Some(WriteOp::Insert(_)) | Some(WriteOp::Update(_)) => true,
                Some(WriteOp::Delete) => false,
                None => visible,
            };
            if present {
                count += 1;
            }
        }
        // Own inserts of rows with no committed chain yet.
        for ((t, row_id), op) in &state.writes {
            if *t == table_id
                && matches!(op, WriteOp::Insert(_) | WriteOp::Update(_))
                && !inner.chains.contains_key(&(table_id, *row_id))
            {
                count += 1;
            }
        }
        Ok(count.max(0) as u64)
    }
    /// Heap record ids backing a table's version chains.
    fn heap_ids_for_table(inner: &Inner, table_id: u64) -> Vec<vazi_core::RecordId> {
        inner
            .chains
            .range(table_range(table_id))
            .flat_map(|(_, chain)| chain.iter().map(|v| v.heap_id))
            .collect()
    }
    /// Demote a table's version records to the compressed cold tier
    /// (see `vazi_storage::tiered`). In-memory chains are untouched,
    /// so reads stay transparent; restart reloads from cold.
    pub fn demote_table(&self, table_id: u64) -> Result<usize> {
        let _gate = self.write_gate.lock().unwrap();
        let ids = {
            let inner = self.inner.read().unwrap();
            Self::heap_ids_for_table(&inner, table_id)
        };
        // Gate held: no commit/vacuum can retire these heap ids
        // between collecting them and demoting.
        self.db.lock().unwrap().demote_records(&ids)
    }
    /// Promote a table's cold version records back to the heap.
    pub fn promote_table(&self, table_id: u64) -> Result<usize> {
        let _gate = self.write_gate.lock().unwrap();
        let ids = {
            let inner = self.inner.read().unwrap();
            Self::heap_ids_for_table(&inner, table_id)
        };
        self.db.lock().unwrap().promote_records(&ids)
    }
    /// How many of a table's version records are currently cold.
    pub fn cold_records_for_table(&self, table_id: u64) -> usize {
        let inner = self.inner.read().unwrap();
        let ids = Self::heap_ids_for_table(&inner, table_id);
        // inner -> db, per the fixed lock order.
        let db = self.db.lock().unwrap();
        ids.iter().filter(|id| db.is_cold(**id)).count()
    }
    pub fn load_catalog(&self) -> Option<String> {
        self.inner.read().unwrap().catalog_text.clone()
    }

    /// Persist the (opaque, catalog-owned) catalog text as a heap record in
    /// its own WAL-committed storage transaction.
    pub fn save_catalog(&self, text: &str) -> Result<()> {
        let _gate = self.write_gate.lock().unwrap();
        let catalog_heap_id = self.inner.read().unwrap().catalog_heap_id;
        let rec = Record::new()
            .set(F_KIND, Value::Int64(KIND_CATALOG))
            .set(F_CATALOG_TEXT, Value::Text(text.to_string()));
        let id = {
            let mut db = self.db.lock().unwrap();
            let txn = db.begin()?;
            let result = match catalog_heap_id {
                Some(id) => db.update(txn, id, rec).map(|_| id),
                None => db.put(txn, rec),
            };
            match result {
                Ok(id) => {
                    db.commit(txn)?;
                    id
                }
                Err(e) => {
                    let _ = db.abort(txn);
                    return Err(e);
                }
            }
        };
        // db released before inner.write (lock order).
        let mut inner = self.inner.write().unwrap();
        inner.catalog_heap_id = Some(id);
        inner.catalog_text = Some(text.to_string());
        Ok(())
    }

    /// All blobs whose key starts with `prefix`, sorted by key
    /// (Phase 13 segmented change log: one blob per append segment).
    /// Materialises each matching blob's text — callers that only
    /// need the key set should use `blob_keys_with_prefix`.
    /// Corrupt blobs are skipped loudly (see `load_blob`); use
    /// `try_load_blobs_with_prefix` to fail on corruption.
    pub fn load_blobs_with_prefix(&self, prefix: &str) -> Vec<(String, String)> {
        self.blob_keys_with_prefix(prefix)
            .into_iter()
            .filter_map(|key| self.load_blob(&key).map(|text| (key, text)))
            .collect()
    }

    /// Fallible [`Self::load_blobs_with_prefix`]: the first corrupt
    /// blob is an error, never silently skipped.
    pub fn try_load_blobs_with_prefix(&self, prefix: &str) -> Result<Vec<(String, String)>> {
        let mut out = Vec::new();
        for key in self.blob_keys_with_prefix(prefix) {
            if let Some(text) = self.try_load_blob(&key)? {
                out.push((key, text));
            }
        }
        Ok(out)
    }

    /// Keys of blobs starting with `prefix`, sorted, without
    /// fetching any blob text.
    pub fn blob_keys_with_prefix(&self, prefix: &str) -> Vec<String> {
        self.inner
            .read()
            .unwrap()
            .blobs
            .keys()
            .filter(|key| key.starts_with(prefix))
            .cloned()
            .collect()
    }

    pub fn blob_exists(&self, key: &str) -> bool {
        self.inner.read().unwrap().blobs.contains_key(key)
    }

    /// Fetch a blob's text from its heap chunks (lazy: text is not
    /// retained in RAM). `Ok(None)` only when the key is absent; a
    /// present-but-unreadable chunk (missing record, missing text
    /// payload, storage error) is corruption and returns `Err` —
    /// it used to `panic!`, turning data corruption into a process
    /// crash on paths like database open and change-log reads.
    pub fn try_load_blob(&self, key: &str) -> Result<Option<String>> {
        let Some(ids) = self.inner.read().unwrap().blobs.get(key).cloned() else {
            return Ok(None);
        };
        let mut db = self.db.lock().unwrap();
        let mut text = String::new();
        for id in ids {
            match db.fetch_record(id) {
                Ok(Some(rec)) => match rec.get(F_BLOB_DATA) {
                    Some(Value::Text(chunk)) => text.push_str(chunk),
                    _ => {
                        return Err(VaziError::corrupt(format!(
                            "blob {key}: chunk record {} has no text payload (corrupt database)",
                            id.0
                        )))
                    }
                },
                Ok(None) => {
                    return Err(VaziError::corrupt(format!(
                        "blob {key}: chunk record {} missing from storage (corrupt database)",
                        id.0
                    )))
                }
                Err(e) => {
                    return Err(VaziError::new(
                        e.code,
                        format!(
                            "blob {key}: cannot fetch chunk record {}: {}",
                            id.0, e.message
                        ),
                    ))
                }
            }
        }
        Ok(Some(text))
    }

    /// Compatibility wrapper over [`Self::try_load_blob`] for
    /// callers where a corrupt blob has a safe fallback (derived
    /// ANN assignments rebuild; diagnostics report absence).
    /// Corruption is logged loudly and reported as absence —
    /// never a panic. Callers without a safe fallback (meta blob,
    /// change log) must use `try_load_blob` and propagate.
    pub fn load_blob(&self, key: &str) -> Option<String> {
        match self.try_load_blob(key) {
            Ok(value) => value,
            Err(e) => {
                eprintln!("vazi: load_blob({key}) failed: {}", e.message);
                None
            }
        }
    }

    /// Persist an opaque text blob of any size as chunked heap records in
    /// ONE WAL-committed storage transaction (old chunks deleted, new
    /// chunks put, atomic). Phase 4 uses this for catalog+schema-history,
    /// which outgrows a single page quickly.
    pub fn save_blob(&self, key: &str, text: &str) -> Result<()> {
        let _gate = self.write_gate.lock().unwrap();
        self.save_blob_locked(key, text)
    }

    /// Delete a blob durably (one WAL-committed storage
    /// transaction). Deleting an absent key is a no-op.
    pub fn delete_blob(&self, key: &str) -> Result<()> {
        let _gate = self.write_gate.lock().unwrap();
        let old_ids: Vec<RecordId> = self
            .inner
            .read()
            .unwrap()
            .blobs
            .get(key)
            .cloned()
            .unwrap_or_default();
        if old_ids.is_empty() {
            return Ok(());
        }
        {
            let mut db = self.db.lock().unwrap();
            let txn = db.begin()?;
            let mut result: Result<()> = Ok(());
            for id in &old_ids {
                if let Err(e) = db.delete(txn, *id) {
                    result = Err(e);
                    break;
                }
            }
            match result {
                Ok(()) => db.commit(txn)?,
                Err(e) => {
                    let _ = db.abort(txn);
                    return Err(e);
                }
            }
        }
        self.inner.write().unwrap().blobs.remove(key);
        Ok(())
    }

    /// `save_blob` with the write gate already held (prepare /
    /// resolution paths compose blob writes with version writes).
    fn save_blob_locked(&self, key: &str, text: &str) -> Result<()> {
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
        let old_ids: Vec<RecordId> = self
            .inner
            .read()
            .unwrap()
            .blobs
            .get(key)
            .cloned()
            .unwrap_or_default();
        let new_ids = {
            let mut db = self.db.lock().unwrap();
            let txn = db.begin()?;
            let mut new_ids = Vec::new();
            let mut result: Result<()> = Ok(());
            for id in &old_ids {
                if let Err(e) = db.delete(txn, *id) {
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
                    match db.put(txn, rec) {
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
                    db.commit(txn)?;
                    new_ids
                }
                Err(e) => {
                    let _ = db.abort(txn);
                    return Err(e);
                }
            }
        };
        self.inner
            .write()
            .unwrap()
            .blobs
            .insert(key.to_string(), new_ids);
        Ok(())
    }

    /// Checkpoint: persist every index's B+Tree pages (stamped with the
    /// current commit sequence), then flush + truncate the WAL. An index
    /// whose keys are too large for a page stays in-memory only and is
    /// reported as not persisted in `index_stats` — checkpoint itself
    /// does not fail for derived data.
    pub fn checkpoint(&self) -> Result<()> {
        let _gate = self.write_gate.lock().unwrap();
        self.persist_indexes_releasing_inner();
        self.db.lock().unwrap().checkpoint()
    }

    /// Persist unpersisted indexes without holding `inner` across
    /// storage I/O: collect entries under `inner.read()`, write
    /// pages under the `db` lock, then stamp flags under
    /// `inner.write()`. Caller must hold the write gate, which
    /// keeps commit_seq and the trees stable across the phases.
    fn persist_indexes_releasing_inner(&self) {
        // (index id, tree entries, commit_seq stamp)
        type PendingIndex = (u64, Vec<(Vec<u8>, Vec<u64>)>, u64);
        let pending: Vec<PendingIndex> = {
            let inner = self.inner.read().unwrap();
            inner
                .indexes
                .values()
                .filter(|idx| !idx.persisted)
                .map(|idx| (idx.def.id, idx.tree.iter_all(), inner.commit_seq))
                .collect()
        };
        if pending.is_empty() {
            return;
        }
        let results: Vec<(u64, bool, u64)> = {
            let mut db = self.db.lock().unwrap();
            pending
                .iter()
                .map(|(id, entries, stamp)| {
                    (*id, db.persist_index(*id, entries, *stamp).is_ok(), *stamp)
                })
                .collect()
        };
        let mut inner = self.inner.write().unwrap();
        for (id, ok, stamp) in results {
            if let Some(idx) = inner.indexes.get_mut(&id) {
                idx.persisted = ok;
                if ok {
                    idx.stamp = stamp;
                }
            }
        }
    }

    /// Hot backup snapshot (Phase B): checkpoint, then copy
    /// `data.vazi` + `wal.log` + the cold tier (`cold/` manifest
    /// and segments) into `dest_dir`, fsyncing every copied file
    /// and directory. The write gate blocks commits and every
    /// other durable-state mutation for the whole copy, and the
    /// `db` lock is held while copying, so no buffer-pool
    /// writeback (all storage access goes through that mutex) can
    /// tear the copy. `inner` is released before the copy, so
    /// readers and write-buffering proceed throughout. Returns
    /// the base LSN captured in the snapshot. The caller adds
    /// manifest/checksums/auth files around it — note callers
    /// that enumerate snapshot files (backup manifest `files=`,
    /// checksums, encryption) must include `cold/*` too, or a
    /// restore-by-list will drop the cold tier again.
    pub fn hot_snapshot(&self, dest_dir: &std::path::Path) -> Result<u64> {
        let _gate = self.write_gate.lock().unwrap();
        self.persist_indexes_releasing_inner();
        let mut db = self.db.lock().unwrap();
        db.checkpoint()?;
        let base_lsn = db.current_lsn();
        let src_dir = db.dir().to_path_buf();
        std::fs::create_dir_all(dest_dir)?;
        // Copy + fsync one file: a snapshot that only exists in
        // the page cache is not a backup.
        fn copy_synced(src: &std::path::Path, dst: &std::path::Path) -> Result<()> {
            std::fs::copy(src, dst)?;
            std::fs::File::open(dst)?.sync_all()?;
            Ok(())
        }
        for name in ["data.vazi", "wal.log"] {
            let src = src_dir.join(name);
            if src.exists() {
                copy_synced(&src, &dest_dir.join(name))?;
            }
        }
        // Cold tier: records demoted out of the heap exist ONLY in
        // cold/ segments + manifest; omitting them (the old
        // behaviour) made every hot backup of a tiered database
        // silently lose those records on restore.
        let cold_src = src_dir.join("cold");
        // The destination cold tier must match the source exactly:
        // stale segments from an earlier snapshot into the same
        // dest would otherwise resurrect demoted-away records.
        let cold_dst = dest_dir.join("cold");
        if cold_dst.is_dir() {
            std::fs::remove_dir_all(&cold_dst)?;
        }
        if cold_src.is_dir() {
            std::fs::create_dir_all(&cold_dst)?;
            for entry in std::fs::read_dir(&cold_src)? {
                let entry = entry?;
                if entry.file_type()?.is_file() {
                    copy_synced(&entry.path(), &cold_dst.join(entry.file_name()))?;
                }
            }
            vazi_storage::sync_dir(&cold_dst)?;
        }
        vazi_storage::sync_dir(dest_dir)?;
        // Keep the db lock (and with it, exclusion of writeback)
        // until the copy is complete.
        drop(db);
        Ok(base_lsn)
    }

    pub fn is_encrypted(&self) -> bool {
        self.db.lock().unwrap().is_encrypted()
    }

    pub fn index_stats(&self, id: u64) -> Option<IndexStats> {
        let inner = self.inner.read().unwrap();
        let idx = inner.indexes.get(&id)?;
        let stats = IndexStats {
            id,
            name: idx.def.name.clone(),
            entries: idx.tree.len(),
            pages: 0,
            source: idx.source,
            stamp: idx.stamp,
            persisted: idx.persisted,
        };
        // inner -> db, per the fixed lock order.
        let pages = self.db.lock().unwrap().index_page_count(id);
        Some(IndexStats { pages, ..stats })
    }

    pub fn all_index_stats(&self) -> Vec<IndexStats> {
        let inner = self.inner.read().unwrap();
        let mut out: Vec<IndexStats> = inner
            .indexes
            .values()
            .map(|idx| IndexStats {
                id: idx.def.id,
                name: idx.def.name.clone(),
                entries: idx.tree.len(),
                pages: 0,
                source: idx.source,
                stamp: idx.stamp,
                persisted: idx.persisted,
            })
            .collect();
        // inner -> db, per the fixed lock order.
        let db = self.db.lock().unwrap();
        for stats in &mut out {
            stats.pages = db.index_page_count(stats.id);
        }
        out.sort_by_key(|s| s.id);
        out
    }

    /// MVCC vacuum: drop versions no active snapshot can see
    /// (xmax_seq <= horizon, horizon = oldest active snapshot or the
    /// current commit sequence), drop chains of tables not in
    /// `keep_tables` when given (dropped tables), then compact storage
    /// (file shrinks, free pages reused) and re-persist indexes.
    pub fn vacuum(&self, keep_tables: Option<&HashSet<u64>>) -> Result<VacuumReport> {
        let _gate = self.write_gate.lock().unwrap();
        // Collect dead versions WITHOUT pruning: if the storage
        // delete fails, in-memory chains must stay untouched so
        // the vacuum can be retried (the old order pruned chains
        // first; a failed delete left heap records whose versions
        // memory had forgotten, resurrecting them on reopen).
        // Same order vacuum_step already used.
        let (dead, rows_removed) = {
            let inner = self.inner.read().unwrap();
            // Prepared (in-doubt) snapshots pin versions exactly
            // like active transactions.
            let horizon = inner
                .txns
                .values()
                .map(|t| t.snapshot_seq)
                .chain(inner.prepared.values().map(|t| t.snapshot_seq))
                .min()
                .unwrap_or(inner.commit_seq);
            let mut dead: Vec<((u64, u64), RecordId)> = Vec::new();
            let mut rows_removed = 0usize;
            for (key, chain) in &inner.chains {
                // Never reclaim a table an in-doubt prepared
                // transaction has writes for.
                let prepared_table = inner
                    .prepared
                    .values()
                    .any(|p| p.writes.keys().any(|(t, _)| *t == key.0));
                let drop_table = !prepared_table
                    && keep_tables
                        .map(|keep| !keep.contains(&key.0))
                        .unwrap_or(false);
                let mut survivors = 0usize;
                for v in chain.iter() {
                    let is_dead = drop_table || v.xmax_seq.map(|s| s <= horizon).unwrap_or(false);
                    if is_dead {
                        dead.push((*key, v.heap_id));
                    } else {
                        survivors += 1;
                    }
                }
                if survivors == 0 && !chain.is_empty() {
                    rows_removed += 1;
                }
            }
            (dead, rows_removed)
        };
        let heap_ids: Vec<RecordId> = dead.iter().map(|(_, id)| *id).collect();
        let versions_removed = heap_ids.len();
        // Delete heap records durably first. The gate excludes
        // commits throughout, so the collected set cannot change
        // under us; readers keep seeing the (invisible-at-their-
        // snapshot) versions until the prune below.
        let stats = {
            let mut db = self.db.lock().unwrap();
            if !heap_ids.is_empty() {
                let stxn = db.begin()?;
                let mut result: Result<()> = Ok(());
                for heap_id in &heap_ids {
                    // Heap record may already be gone if a previous vacuum
                    // crashed after the storage commit; tolerate that.
                    if let Err(e) = db.delete(stxn, *heap_id) {
                        if e.code != ErrorCode::RecordNotFound {
                            result = Err(e);
                            break;
                        }
                    }
                }
                match result {
                    Ok(()) => db.commit(stxn)?,
                    Err(e) => {
                        let _ = db.abort(stxn);
                        return Err(e);
                    }
                }
            }
            db.vacuum()?
        };
        // Storage delete + compaction succeeded: now prune memory.
        {
            let mut inner = self.inner.write().unwrap();
            let dead_ids: HashSet<RecordId> = heap_ids.iter().copied().collect();
            let mut touched: Vec<(u64, u64)> = dead.iter().map(|(key, _)| *key).collect();
            touched.sort_unstable();
            touched.dedup();
            for key in touched {
                if let Some(chain) = inner.chains.get_mut(&key) {
                    chain.retain(|v| !dead_ids.contains(&v.heap_id));
                }
            }
            inner.chains.retain(|_, chain| !chain.is_empty());
        }
        self.cache.lock().unwrap().purge(&heap_ids);
        self.persist_indexes_releasing_inner();
        self.db.lock().unwrap().checkpoint()?;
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

    /// Bounded incremental vacuum (Phase 2): prune at most
    /// `max_versions` dead versions (xmax_seq <= horizon, horizon as
    /// in `vacuum`, so active snapshots keep every version they can
    /// see) and delete their heap records in one storage
    /// transaction. No full-file rewrite, no checkpoint, no index
    /// re-persist (trees hold only latest-committed keys, which dead
    /// versions never are). Call repeatedly until `done`.
    ///
    /// Order is collect -> delete storage -> prune memory: if the
    /// storage delete fails, in-memory chains are untouched, so the
    /// step can simply be retried. The write gate is held
    /// throughout, so chains cannot change between collect and
    /// prune (buffering writes add no versions; commits wait).
    pub fn vacuum_step(&self, max_versions: usize) -> Result<VacuumStepReport> {
        let _gate = self.write_gate.lock().unwrap();
        let (dead, done) = {
            let inner = self.inner.read().unwrap();
            // Prepared (in-doubt) snapshots pin versions exactly
            // like active transactions.
            let horizon = inner
                .txns
                .values()
                .map(|t| t.snapshot_seq)
                .chain(inner.prepared.values().map(|t| t.snapshot_seq))
                .min()
                .unwrap_or(inner.commit_seq);
            let mut dead: Vec<((u64, u64), RecordId)> = Vec::new();
            let mut done = true;
            'scan: for (key, chain) in &inner.chains {
                for v in chain.iter() {
                    if v.xmax_seq.map(|s| s <= horizon).unwrap_or(false) {
                        if dead.len() >= max_versions {
                            done = false;
                            break 'scan;
                        }
                        dead.push((*key, v.heap_id));
                    }
                }
            }
            (dead, done)
        };
        if dead.is_empty() {
            return Ok(VacuumStepReport {
                versions_removed: 0,
                rows_removed: 0,
                done,
            });
        }
        {
            let mut db = self.db.lock().unwrap();
            let stxn = db.begin()?;
            let mut result: Result<()> = Ok(());
            for (_, heap_id) in &dead {
                if let Err(e) = db.delete(stxn, *heap_id) {
                    if e.code != ErrorCode::RecordNotFound {
                        result = Err(e);
                        break;
                    }
                }
            }
            match result {
                Ok(()) => db.commit(stxn)?,
                Err(e) => {
                    let _ = db.abort(stxn);
                    return Err(e);
                }
            }
        }
        // Storage delete is durable; now prune exactly those versions.
        let mut inner = self.inner.write().unwrap();
        let dead_ids: HashSet<RecordId> = dead.iter().map(|(_, id)| *id).collect();
        let mut versions_removed = 0usize;
        let mut rows_removed = 0usize;
        let mut touched: Vec<(u64, u64)> = dead.iter().map(|(key, _)| *key).collect();
        touched.sort_unstable();
        touched.dedup();
        for key in touched {
            if let Some(chain) = inner.chains.get_mut(&key) {
                let before = chain.len();
                chain.retain(|v| !dead_ids.contains(&v.heap_id));
                versions_removed += before - chain.len();
                if chain.is_empty() && before > 0 {
                    rows_removed += 1;
                }
            }
        }
        inner.chains.retain(|_, chain| !chain.is_empty());
        drop(inner);
        let dead_heap: Vec<RecordId> = dead.iter().map(|(_, id)| *id).collect();
        self.cache.lock().unwrap().purge(&dead_heap);
        Ok(VacuumStepReport {
            versions_removed,
            rows_removed,
            done,
        })
    }

    /// Drop without checkpoint: WAL-committed work survives, the rest is
    /// lost — the simulated-crash path.
    pub fn simulate_crash(self) {
        let db = self.db.into_inner().unwrap();
        db.simulate_crash();
    }

    // ------------------------------------------------------------------
    // Index registration / maintenance
    // ------------------------------------------------------------------

    /// Register an index: load its validated on-disk B+Tree pages when
    /// they exist (applying only rows changed since the page stamp),
    /// otherwise build from version chains and persist the pages so the
    /// next open loads from disk. Re-registering an identical index is
    /// a no-op (catalog sync calls this for every index on each DDL).
    /// Infallible wrapper for catalog-sync callers: a corrupt
    /// version payload is logged loudly and the index is left
    /// unregistered (previous state untouched) instead of
    /// panicking while holding the engine locks — a panic there
    /// poisoned every mutex and wedged the process. Callers that
    /// can propagate should use [`Self::try_register_index`].
    pub fn register_index(&self, def: IndexDef) {
        if let Err(e) = self.try_register_index(def) {
            eprintln!("vazi: WARNING: index registration failed: {}", e.message);
        }
    }

    pub fn try_register_index(&self, def: IndexDef) -> Result<()> {
        let _gate = self.write_gate.lock().unwrap();
        {
            // Catalog sync re-registers every index on each DDL;
            // the identical-def no-op must not block readers.
            let inner = self.inner.read().unwrap();
            if let Some(existing) = inner.indexes.get(&def.id) {
                if existing.def == def {
                    return Ok(());
                }
            }
        }
        let mut inner = self.inner.write().unwrap();
        let mut db = self.db.lock().unwrap();
        if let Some(existing) = inner.indexes.get(&def.id) {
            if existing.def == def {
                return Ok(());
            }
        }
        let commit_seq = inner.commit_seq;
        let mut tree: BPlusTree<Vec<u8>, Vec<u64>> = BPlusTree::new(64);
        let (source, stamp) = match db.load_index(def.id) {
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
                        .range(table_range(def.table_id))
                        .filter(|(_, chain)| {
                            chain.iter().any(|v| {
                                v.xmin_seq > persisted.stamp
                                    || v.xmax_seq.map(|s| s > persisted.stamp).unwrap_or(false)
                            })
                        })
                        .map(|((_, row), _)| *row)
                        .collect();
                    for row_id in &touched {
                        // Remove only under keys this row's versions ever had
                        // (was: full tree scan per touched row = O(n^2) reopen).
                        if let Some(chain) = inner.chains.get(&(def.table_id, *row_id)) {
                            let mut old_keys: Vec<Vec<u8>> = Vec::new();
                            for v in chain.iter() {
                                let data = fetch_for_index(&mut db, v.heap_id)?;
                                if let Some(k) = index_key(&data, &def.fields) {
                                    if !old_keys.contains(&k) {
                                        old_keys.push(k);
                                    }
                                }
                            }
                            for k in old_keys {
                                remove_row_from_key(&mut tree, &k, *row_id);
                            }
                        }
                        if let Some(chain) = inner.chains.get(&(def.table_id, *row_id)) {
                            if let Some(v) = latest_committed(chain) {
                                let data = fetch_for_index(&mut db, v.heap_id)?;
                                if let Some(key) = index_key(&data, &def.fields) {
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
                build_tree_from_chains(&inner, &def, &mut tree, &mut db)?;
                (IndexSource::Rebuilt, commit_seq)
            }
            Err(_) => {
                build_tree_from_chains(&inner, &def, &mut tree, &mut db)?;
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
            persist_one_index(&mut inner, &mut db, def_id);
            let _ = db.flush();
        }
        Ok(())
    }

    pub fn unregister_index(&self, id: u64) {
        let _gate = self.write_gate.lock().unwrap();
        let removed = self.inner.write().unwrap().indexes.remove(&id).is_some();
        if removed {
            let mut db = self.db.lock().unwrap();
            let _ = db.drop_index_pages(id);
            let _ = db.flush();
        }
    }

    pub fn indexes_for_table(&self, table_id: u64) -> Vec<IndexDef> {
        let inner = self.inner.read().unwrap();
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
        let mut inner = self.inner.write().unwrap();
        let id = TxnId(inner.next_txn);
        inner.next_txn += 1;
        let snapshot_seq = inner.commit_seq;
        inner.txns.insert(
            id,
            TxnState {
                isolation,
                snapshot_seq,
                writes: BTreeMap::new(),
                read_rows: Mutex::new(HashSet::new()),
                read_tables: Mutex::new(HashSet::new()),
                doomed: None,
            },
        );
        id
    }

    /// Statement boundary: READ COMMITTED takes a fresh snapshot.
    pub fn begin_statement(&self, txn: TxnId) -> Result<()> {
        let mut inner = self.inner.write().unwrap();
        let seq = inner.commit_seq;
        let state = txn_mut(&mut inner, txn)?;
        check_doomed(state)?;
        if state.isolation == Isolation::ReadCommitted {
            state.snapshot_seq = seq;
        }
        Ok(())
    }

    pub fn snapshot_seq(&self, txn: TxnId) -> Result<u64> {
        let inner = self.inner.read().unwrap();
        inner
            .txns
            .get(&txn)
            .map(|t| t.snapshot_seq)
            .ok_or_else(|| txn_not_found(txn))
    }

    pub fn isolation_of(&self, txn: TxnId) -> Result<Isolation> {
        let inner = self.inner.read().unwrap();
        inner
            .txns
            .get(&txn)
            .map(|t| t.isolation)
            .ok_or_else(|| txn_not_found(txn))
    }

    pub fn savepoint(&self, txn: TxnId) -> Result<TxnSavepoint> {
        let inner = self.inner.read().unwrap();
        let state = inner.txns.get(&txn).ok_or_else(|| txn_not_found(txn))?;
        let read_rows = state.read_rows.lock().unwrap().clone();
        let read_tables = state.read_tables.lock().unwrap().clone();
        Ok(TxnSavepoint {
            txn,
            snapshot_seq: state.snapshot_seq,
            writes: state.writes.clone(),
            read_rows,
            read_tables,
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
        // A savepoint belongs to its creating transaction: rolling
        // another transaction back to it used to transplant its
        // writes and STEAL its row/key locks (HashMap overwrite).
        if savepoint.txn != txn {
            return Err(VaziError::invalid(format!(
                "savepoint belongs to transaction {}, not {}",
                savepoint.txn.0, txn.0
            )));
        }
        let mut inner = self.inner.write().unwrap();
        if !inner.txns.contains_key(&txn) {
            return Err(txn_not_found(txn));
        }
        // Even within the owning transaction, a lock the savepoint
        // held may have been released by an earlier rollback and
        // re-acquired by someone else; re-rolling-back must not
        // steal it. Check before mutating anything.
        for key in &savepoint.row_locks {
            if let Some(owner) = inner.row_locks.get(key) {
                if *owner != txn {
                    return Err(VaziError::new(
                        ErrorCode::LockConflict,
                        format!(
                            "savepoint row lock {key:?} is now held by transaction {}",
                            owner.0
                        ),
                    ));
                }
            }
        }
        for key in &savepoint.key_locks {
            if let Some(owner) = inner.key_locks.get(key) {
                if *owner != txn {
                    return Err(VaziError::new(
                        ErrorCode::LockConflict,
                        format!("savepoint key lock is now held by transaction {}", owner.0),
                    ));
                }
            }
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
        *state.read_rows.lock().unwrap() = savepoint.read_rows.clone();
        *state.read_tables.lock().unwrap() = savepoint.read_tables.clone();
        state.doomed = None;
        Ok(())
    }

    /// Historical scan at an MVCC commit sequence (Phase F flashback).
    /// Versions removed by VACUUM are gone; callers must label that.
    pub fn scan_at_commit_seq(&self, table_id: u64, commit_seq: u64) -> Result<Vec<(u64, Record)>> {
        // Hold the read lock across the fetch: no active transaction
        // protects these versions from a concurrent vacuum, and
        // vacuum pruning needs `inner.write()`.
        let inner = self.inner.read().unwrap();
        let mut visible: Vec<(u64, RecordId)> = Vec::new();
        for ((_, row_id), chain) in inner.chains.range(table_range(table_id)) {
            if let Some(v) = chain.iter().rev().find(|v| v.visible_at(commit_seq)) {
                visible.push((*row_id, v.heap_id));
            }
        }
        let heap_ids: Vec<RecordId> = visible.iter().map(|(_, id)| *id).collect();
        let records = self.fetch_owned(&heap_ids)?;
        Ok(visible
            .into_iter()
            .zip(records)
            .map(|((row_id, _), rec)| (row_id, rec))
            .collect())
    }

    pub fn rollback(&self, txn: TxnId) -> Result<()> {
        // Rollback-with-writes takes the write gate (its WAL
        // Begin/Abort frames must not interleave with a commit's
        // storage transaction); read-only rollback needs no gate.
        let has_writes = {
            let inner = self.inner.read().unwrap();
            let state = inner.txns.get(&txn).ok_or_else(|| txn_not_found(txn))?;
            !state.writes.is_empty()
        };
        let mut gate = if has_writes {
            Some(self.write_gate.lock().unwrap())
        } else {
            None
        };
        let state = {
            let mut inner = self.inner.write().unwrap();
            let state = inner.txns.remove(&txn).ok_or_else(|| txn_not_found(txn))?;
            release_locks(&mut inner, txn);
            state
        };
        if !state.writes.is_empty() {
            if gate.is_none() {
                // Writes appeared between the peek and removal
                // (concurrent use of the same txn); still serialise.
                gate = Some(self.write_gate.lock().unwrap());
            }
            // WAL Begin/Abort frames for the aborted write transaction.
            let mut db = self.db.lock().unwrap();
            let stxn = db.begin()?;
            db.abort(stxn)?;
        }
        drop(gate);
        Ok(())
    }

    /// Commit under the write gate, in three phases so readers
    /// never wait on fsync:
    /// 1. validate + build the change plan under `inner.write()`
    ///    (brief; the txn leaves the registry here, its row/key
    ///    locks stay held until publish or failure);
    /// 2. apply to storage + WAL fsync under the `db` lock alone —
    ///    readers and write-buffering proceed concurrently. Other
    ///    transactions may buffer writes meanwhile; correctness is
    ///    preserved because their own commit revalidates under the
    ///    gate after this commit publishes (first-committer-wins,
    ///    unique revalidation, serializable read-set validation),
    ///    and this committer's locks still block conflicting
    ///    buffering with LockConflict exactly as before;
    /// 3. publish (commit_seq, chains, indexes) under
    ///    `inner.write()`, then release locks. Readers therefore
    ///    see either all of this commit or none of it.
    ///
    /// On any storage error the storage transaction is aborted,
    /// nothing is published, locks are released, and the error
    /// propagates (atomicity via WAL replay, as before).
    ///
    /// Deliberately NO group-commit coalescing: batching several
    /// committers behind one fsync would need a queue whose
    /// validation/publish ordering interacts with first-committer-
    /// wins and serializable validation; the gate already bounds
    /// fsync to one committer at a time, and correctness comes
    /// first.
    pub fn commit(&self, txn: TxnId) -> Result<()> {
        let _gate = self.write_gate.lock().unwrap();
        // Phase 1: validate + plan.
        let (seq, mut plan) = {
            let mut inner = self.inner.write().unwrap();
            let state = match inner.txns.remove(&txn) {
                Some(s) => s,
                None => return Err(txn_not_found(txn)),
            };
            if let Err(e) = validate_commit(&inner, txn, &state, &|id| self.fetch_version(id)) {
                release_locks(&mut inner, txn);
                return Err(e);
            }
            if state.writes.is_empty() {
                release_locks(&mut inner, txn);
                return Ok(()); // read-only: snapshot was consistent
            }
            let seq = inner.commit_seq + 1;
            let plan = build_commit_plan(&inner, txn, seq, state.writes);
            (seq, plan)
        };
        // Phase 2: storage apply + fsync, db lock only.
        let applied = {
            let mut db = self.db.lock().unwrap();
            apply_commit_plan(&mut db, &mut plan, &[], None)
        };
        if let Err(e) = applied {
            let mut inner = self.inner.write().unwrap();
            release_locks(&mut inner, txn);
            return Err(e);
        }
        // Phase 3: publish.
        let mut inner = self.inner.write().unwrap();
        publish_commit(&mut inner, seq, plan);
        release_locks(&mut inner, txn);
        Ok(())
    }

    // ------------------------------------------------------------------
    // Two-phase commit (durable prepare)
    // ------------------------------------------------------------------

    /// Prepare `txn` under global id `gid`: validate exactly as
    /// commit would (doom, serializable read-set, first-committer-
    /// wins, unique), then persist the write set + locks durably
    /// and detach the transaction from its session. After this
    /// returns Ok the participant MUST honour a later
    /// `commit_prepared(gid)` — across disconnect, crash and
    /// restart — and its locks keep conflicting writers out until
    /// resolution. Validation failure aborts the transaction
    /// (locks released, nothing persisted): that is the vote-no
    /// path. Preparing a read-only transaction is allowed and
    /// resolves trivially.
    pub fn prepare(&self, txn: TxnId, gid: &str) -> Result<()> {
        validate_gid(gid)?;
        let _gate = self.write_gate.lock().unwrap();
        let state = {
            let mut inner = self.inner.write().unwrap();
            if inner.prepared.contains_key(gid) {
                return Err(VaziError::invalid(format!(
                    "global transaction {gid} is already prepared"
                )));
            }
            if inner.blobs.contains_key(&prepared_outcome_key(gid)) {
                return Err(VaziError::invalid(format!(
                    "global transaction {gid} already has a recorded outcome; \
                     global ids are never reused"
                )));
            }
            let state = match inner.txns.remove(&txn) {
                Some(s) => s,
                None => return Err(txn_not_found(txn)),
            };
            if let Err(e) = validate_commit(&inner, txn, &state, &|id| self.fetch_version(id)) {
                release_locks(&mut inner, txn);
                return Err(e);
            }
            PreparedState {
                txn,
                isolation: state.isolation,
                snapshot_seq: state.snapshot_seq,
                writes: state.writes,
                read_rows: state.read_rows.into_inner().unwrap(),
                read_tables: state.read_tables.into_inner().unwrap(),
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
            }
        };
        let text = encode_prepared(&state);
        if let Err(e) = self.save_blob_locked(&prepared_blob_key(gid), &text) {
            // Nothing durable: the transaction is aborted rather
            // than left half-prepared (vote-no semantics).
            let mut inner = self.inner.write().unwrap();
            release_locks(&mut inner, txn);
            return Err(e);
        }
        self.inner
            .write()
            .unwrap()
            .prepared
            .insert(gid.to_string(), state);
        Ok(())
    }

    /// Commit a prepared transaction. Idempotent: a second call
    /// after a recorded commit is Ok; after a recorded abort it
    /// errors; an unknown gid errors (a commit decision for a
    /// transaction this participant never prepared cannot be
    /// honoured and must surface, never fake success). Applying
    /// the writes and recording the outcome are one storage
    /// transaction, so crash at any point resolves cleanly.
    pub fn commit_prepared(&self, gid: &str) -> Result<()> {
        validate_gid(gid)?;
        let _gate = self.write_gate.lock().unwrap();
        let removed = {
            let mut inner = self.inner.write().unwrap();
            inner.prepared.remove(gid).map(|state| {
                let ids = inner
                    .blobs
                    .get(&prepared_blob_key(gid))
                    .cloned()
                    .unwrap_or_default();
                (state, ids)
            })
        };
        let (state, prepared_chunk_ids) = match removed {
            Some(pair) => pair,
            None => {
                return match self.prepared_outcome_locked(gid) {
                    Some(true) => Ok(()),
                    Some(false) => Err(VaziError::new(
                        ErrorCode::SerializationFailure,
                        format!(
                            "global transaction {gid} was aborted; \
                                 it cannot be committed"
                        ),
                    )),
                    None => Err(VaziError::new(
                        ErrorCode::TxnNotFound,
                        format!(
                            "global transaction {gid} is not prepared here \
                                 and has no recorded outcome"
                        ),
                    )),
                }
            }
        };
        let txn = state.txn;
        let (seq, mut plan) = {
            let inner = self.inner.read().unwrap();
            let seq = inner.commit_seq + 1;
            let plan = build_commit_plan(&inner, txn, seq, state.writes.clone());
            (seq, plan)
        };
        let applied = {
            let mut db = self.db.lock().unwrap();
            apply_commit_plan(
                &mut db,
                &mut plan,
                &prepared_chunk_ids,
                Some((&prepared_outcome_key(gid), "committed")),
            )
        };
        let outcome_ids = match applied {
            Ok(ids) => ids,
            Err(e) => {
                // Still in-doubt: restore and let the coordinator
                // retry; locks were never released.
                self.inner
                    .write()
                    .unwrap()
                    .prepared
                    .insert(gid.to_string(), state);
                return Err(e);
            }
        };
        let mut inner = self.inner.write().unwrap();
        inner.blobs.remove(&prepared_blob_key(gid));
        inner.blobs.insert(prepared_outcome_key(gid), outcome_ids);
        publish_commit(&mut inner, seq, plan);
        release_locks(&mut inner, txn);
        Ok(())
    }

    /// Abort a prepared transaction. Idempotent, and an unknown
    /// gid records an aborted outcome (presumed-abort): a prepare
    /// that arrives later under the same gid is then refused, so
    /// an abort decision can never be overtaken. Aborting after a
    /// recorded commit errors.
    pub fn abort_prepared(&self, gid: &str) -> Result<()> {
        validate_gid(gid)?;
        let _gate = self.write_gate.lock().unwrap();
        let removed = {
            let mut inner = self.inner.write().unwrap();
            inner.prepared.remove(gid).map(|state| {
                let ids = inner
                    .blobs
                    .get(&prepared_blob_key(gid))
                    .cloned()
                    .unwrap_or_default();
                (state, ids)
            })
        };
        match removed {
            Some((state, prepared_chunk_ids)) => {
                let txn = state.txn;
                let applied = {
                    let mut db = self.db.lock().unwrap();
                    apply_commit_plan(
                        &mut db,
                        &mut [],
                        &prepared_chunk_ids,
                        Some((&prepared_outcome_key(gid), "aborted")),
                    )
                };
                let outcome_ids = match applied {
                    Ok(ids) => ids,
                    Err(e) => {
                        self.inner
                            .write()
                            .unwrap()
                            .prepared
                            .insert(gid.to_string(), state);
                        return Err(e);
                    }
                };
                let mut inner = self.inner.write().unwrap();
                inner.blobs.remove(&prepared_blob_key(gid));
                inner.blobs.insert(prepared_outcome_key(gid), outcome_ids);
                release_locks(&mut inner, txn);
                Ok(())
            }
            None => match self.prepared_outcome_locked(gid) {
                Some(false) => Ok(()),
                Some(true) => Err(VaziError::new(
                    ErrorCode::SerializationFailure,
                    format!(
                        "global transaction {gid} was committed; \
                         it cannot be aborted"
                    ),
                )),
                None => {
                    self.save_blob_locked(&prepared_outcome_key(gid), "aborted")?;
                    Ok(())
                }
            },
        }
    }

    /// Recorded outcome: Some(true)=committed, Some(false)=aborted.
    /// Caller holds the write gate (or accepts a racy read).
    fn prepared_outcome_locked(&self, gid: &str) -> Option<bool> {
        let text = self.try_load_blob(&prepared_outcome_key(gid)).ok()??;
        match text.trim() {
            "committed" => Some(true),
            "aborted" => Some(false),
            _ => None,
        }
    }

    pub fn prepared_status(&self, gid: &str) -> PreparedStatus {
        if self.inner.read().unwrap().prepared.contains_key(gid) {
            return PreparedStatus::Prepared;
        }
        match self.prepared_outcome_locked(gid) {
            Some(true) => PreparedStatus::Committed,
            Some(false) => PreparedStatus::Aborted,
            None => PreparedStatus::Unknown,
        }
    }

    /// All in-doubt prepared transactions (coordinator recovery /
    /// operator inspection).
    pub fn list_prepared(&self) -> Vec<PreparedInfo> {
        let inner = self.inner.read().unwrap();
        let mut out: Vec<PreparedInfo> = inner
            .prepared
            .iter()
            .map(|(gid, state)| {
                let mut tables: Vec<u64> = state.writes.keys().map(|(t, _)| *t).collect();
                tables.sort_unstable();
                tables.dedup();
                PreparedInfo {
                    gid: gid.clone(),
                    txn: state.txn,
                    snapshot_seq: state.snapshot_seq,
                    write_count: state.writes.len(),
                    tables,
                }
            })
            .collect();
        out.sort_by(|a, b| a.gid.cmp(&b.gid));
        out
    }

    pub fn has_prepared(&self) -> bool {
        !self.inner.read().unwrap().prepared.is_empty()
    }

    // ------------------------------------------------------------------
    // Reads
    // ------------------------------------------------------------------

    pub fn get(&self, txn: TxnId, table_id: u64, row_id: u64) -> Result<Option<Record>> {
        let inner = self.inner.read().unwrap();
        let (snapshot, own) = {
            let state = inner.txns.get(&txn).ok_or_else(|| txn_not_found(txn))?;
            check_doomed(state)?;
            if state.isolation == Isolation::Serializable {
                state.read_rows.lock().unwrap().insert((table_id, row_id));
            }
            (
                state.snapshot_seq,
                state.writes.get(&(table_id, row_id)).cloned(),
            )
        };
        // Choose the visible version from metadata under the lock,
        // then fetch its payload after releasing it (the active
        // snapshot protects it from vacuum; see vacuum horizon).
        let heap_id = match &own {
            None => inner
                .chains
                .get(&(table_id, row_id))
                .and_then(|chain| chain.iter().rev().find(|v| v.visible_at(snapshot)))
                .map(|v| v.heap_id),
            _ => None,
        };
        drop(inner);
        Ok(match own {
            Some(WriteOp::Insert(r)) | Some(WriteOp::Update(r)) => Some(r),
            Some(WriteOp::Delete) => None,
            None => match heap_id {
                Some(id) => Some((*self.fetch_version(id)?).clone()),
                None => None,
            },
        })
    }

    /// Snapshot scan of one table with own writes overlaid, row_id order.
    pub fn scan(&self, txn: TxnId, table_id: u64) -> Result<Vec<(u64, Record)>> {
        let inner = self.inner.read().unwrap();
        let (snapshot, own) = {
            let state = inner.txns.get(&txn).ok_or_else(|| txn_not_found(txn))?;
            check_doomed(state)?;
            if state.isolation == Isolation::Serializable {
                state.read_tables.lock().unwrap().insert(table_id);
            }
            (state.snapshot_seq, own_writes_of(state, table_id))
        };
        let mut visible: Vec<(u64, RecordId)> = Vec::new();
        for ((_, row_id), chain) in inner.chains.range(table_range(table_id)) {
            if let Some(v) = chain.iter().rev().find(|v| v.visible_at(snapshot)) {
                visible.push((*row_id, v.heap_id));
            }
        }
        drop(inner);
        let heap_ids: Vec<RecordId> = visible.iter().map(|(_, id)| *id).collect();
        let records = self.fetch_owned(&heap_ids)?;
        let mut out: BTreeMap<u64, Record> = visible
            .into_iter()
            .zip(records)
            .map(|((row_id, _), rec)| (row_id, rec))
            .collect();
        apply_own(&mut out, own);
        Ok(out.into_iter().collect())
    }

    /// Snapshot scan like `scan`, but record cloning is split across
    /// worker threads when the visible row count reaches `min_rows`
    /// and `workers > 1`. Result (row_id order, own-write overlay,
    /// serializable read-set recording) is identical to `scan`.
    /// Visible versions are collected as `Arc<Record>` under
    /// `inner.read()` and cloned in parallel while still holding
    /// that read lock: other readers are never blocked by it, only
    /// state mutation waits for the clone to finish.
    pub fn scan_with_workers(
        &self,
        txn: TxnId,
        table_id: u64,
        workers: usize,
        min_rows: usize,
    ) -> Result<Vec<(u64, Record)>> {
        let inner = self.inner.read().unwrap();
        let (snapshot, own) = {
            let state = inner.txns.get(&txn).ok_or_else(|| txn_not_found(txn))?;
            check_doomed(state)?;
            if state.isolation == Isolation::Serializable {
                state.read_tables.lock().unwrap().insert(table_id);
            }
            (state.snapshot_seq, own_writes_of(state, table_id))
        };
        // Visible versions in row_id order (chains is a BTreeMap keyed
        // by (table_id, row_id)); payloads are fetched lazily after
        // releasing the lock, then cloned (in parallel when large).
        let mut visible_ids: Vec<(u64, RecordId)> = Vec::new();
        for ((_, row_id), chain) in inner.chains.range(table_range(table_id)) {
            if let Some(v) = chain.iter().rev().find(|v| v.visible_at(snapshot)) {
                visible_ids.push((*row_id, v.heap_id));
            }
        }
        drop(inner);
        let heap_ids: Vec<RecordId> = visible_ids.iter().map(|(_, id)| *id).collect();
        let records = self.fetch_versions(&heap_ids, false)?;
        let visible: Vec<(u64, Arc<Record>)> = visible_ids
            .into_iter()
            .zip(records)
            .map(|((row_id, _), rec)| (row_id, rec))
            .collect();
        let cloned: Vec<(u64, Record)> = if workers <= 1 || visible.len() < min_rows {
            visible
                .into_iter()
                .map(|(row_id, record)| (row_id, (*record).clone()))
                .collect()
        } else {
            let chunk_count = (workers * 4).min(visible.len());
            let chunk_size = visible.len().div_ceil(chunk_count);
            let chunks: Vec<&[(u64, Arc<Record>)]> = visible.chunks(chunk_size).collect();
            let parts: Vec<Vec<(u64, Record)>> = std::thread::scope(|scope| {
                let handles: Vec<_> = chunks
                    .into_iter()
                    .map(|chunk| {
                        scope.spawn(move || {
                            chunk
                                .iter()
                                .map(|(row_id, record)| (*row_id, (**record).clone()))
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

    /// Index lookup consistent with the transaction's MVCC snapshot.
    /// Returns visible rows whose *visible version's* index key matches
    /// `bounds`, plus how many entries were examined. Own uncommitted
    /// writes are NOT in the tree; callers union `own_writes` and
    /// re-apply their predicate.
    ///
    /// The B+Tree holds only the latest committed key per row, so for a
    /// snapshot older than the latest commit the tree alone is neither
    /// sound nor complete: a row updated into the searched key after
    /// the snapshot is a candidate whose visible version does not match
    /// (filtered by re-checking the visible version's key), and a row
    /// updated away from — or deleted out of — the searched key after
    /// the snapshot is missing from the tree although its visible
    /// version matches (recovered by supplementing from the version
    /// chains). Both checks happen under the same `inner.read()`
    /// acquisition as the tree lookup; commit publish needs
    /// `inner.write()`, so no commit can interleave between them.
    /// The supplement is O(table chains) and only runs for stale
    /// snapshots; `index_scan_if_current` lets callers that prefer a
    /// plain sequential scan for stale snapshots avoid it.
    pub fn index_scan(
        &self,
        txn: TxnId,
        index_id: u64,
        bounds: &IndexBounds,
    ) -> Result<IndexScanResult> {
        Ok(self
            .index_scan_inner(txn, index_id, bounds, false)?
            .expect("unconditional index scan always runs"))
    }

    /// Like `index_scan`, but only when the transaction's snapshot is
    /// still current (`snapshot_seq >= commit_seq`) at the moment the
    /// `inner` read lock is taken; otherwise returns `Ok(None)` and the
    /// caller must fall back (e.g. to a sequential MVCC scan).
    ///
    /// The currency decision and the tree scan are one atomic step
    /// under that read lock (commit publish needs `inner.write()`). Checking `snapshot_seq >= commit_seq`
    /// through separate calls and scanning afterwards races with a
    /// concurrent commit: the commit can remove the key of a row that
    /// is still visible to the snapshot, hiding it from the index
    /// scan. That check-then-scan pattern must not be reintroduced.
    pub fn index_scan_if_current(
        &self,
        txn: TxnId,
        index_id: u64,
        bounds: &IndexBounds,
    ) -> Result<Option<IndexScanResult>> {
        self.index_scan_inner(txn, index_id, bounds, true)
    }

    fn index_scan_inner(
        &self,
        txn: TxnId,
        index_id: u64,
        bounds: &IndexBounds,
        only_if_current: bool,
    ) -> Result<Option<IndexScanResult>> {
        let inner = self.inner.read().unwrap();
        let snapshot = {
            let state = inner.txns.get(&txn).ok_or_else(|| txn_not_found(txn))?;
            check_doomed(state)?;
            state.snapshot_seq
        };
        let (table_id, fields, candidates) = {
            let idx = inner.indexes.get(&index_id).ok_or_else(|| {
                VaziError::new(
                    ErrorCode::KeyNotFound,
                    format!("index {index_id} not registered"),
                )
            })?;
            if only_if_current && snapshot < inner.commit_seq {
                return Ok(None);
            }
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
            (idx.def.table_id, idx.def.fields.clone(), rows)
        };
        {
            let state = inner.txns.get(&txn).ok_or_else(|| txn_not_found(txn))?;
            if state.isolation == Isolation::Serializable {
                // Conservative phantom protection for predicate reads.
                state.read_tables.lock().unwrap().insert(table_id);
            }
        }
        let mut examined = candidates.len();
        let candidate_set: HashSet<u64> = candidates.iter().copied().collect();
        // Visible version per candidate (metadata only), chosen
        // under the same read lock as the tree lookup so no commit
        // can interleave; payloads are fetched after releasing it
        // (the active snapshot protects them from vacuum).
        let mut to_fetch: Vec<(u64, RecordId)> = Vec::new();
        let mut seen: HashSet<u64> = HashSet::new();
        for row_id in candidates {
            if !seen.insert(row_id) {
                continue;
            }
            if let Some(chain) = inner.chains.get(&(table_id, row_id)) {
                if let Some(v) = chain.iter().rev().find(|v| v.visible_at(snapshot)) {
                    to_fetch.push((row_id, v.heap_id));
                }
            }
        }
        let stale = snapshot < inner.commit_seq;
        if stale {
            // Stale snapshot: rows whose visible version matches but
            // whose latest committed key no longer does (updated away
            // or deleted after the snapshot) are absent from the tree.
            // Recover them from the version chains, still under the
            // same read lock, so the result equals a table scan filtered
            // by the bounds at this snapshot.
            for ((_, row_id), chain) in inner.chains.range(table_range(table_id)) {
                if candidate_set.contains(row_id) {
                    continue;
                }
                examined += 1;
                if let Some(v) = chain.iter().rev().find(|v| v.visible_at(snapshot)) {
                    to_fetch.push((*row_id, v.heap_id));
                }
            }
        }
        drop(inner);
        // (visible key, row_id, record); the key only orders the
        // supplemented stale-snapshot result deterministically.
        // Fetch in batches so a stale-snapshot supplement over a
        // large table does not materialise every payload at once.
        let mut out: Vec<(Vec<u8>, u64, Record)> = Vec::new();
        for chunk in to_fetch.chunks(1024) {
            let heap_ids: Vec<RecordId> = chunk.iter().map(|(_, id)| *id).collect();
            let records = self.fetch_versions(&heap_ids, chunk.len() <= 64)?;
            for ((row_id, _), rec) in chunk.iter().zip(records) {
                if let Some(key) = index_key(&rec, &fields) {
                    if index_bounds_match(&key, fields.len(), bounds) {
                        out.push((key, *row_id, (*rec).clone()));
                    }
                }
            }
        }
        if stale {
            out.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
        }
        Ok(Some((
            out.into_iter().map(|(_, row_id, r)| (row_id, r)).collect(),
            examined,
        )))
    }

    pub fn own_writes(&self, txn: TxnId, table_id: u64) -> Result<Vec<(u64, Option<Record>)>> {
        let inner = self.inner.read().unwrap();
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
        let inner = self.inner.read().unwrap();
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
        let mut inner = self.inner.write().unwrap();
        {
            let state = txn_mut(&mut inner, txn)?;
            check_doomed(state)?;
        }
        check_unique_and_lock(&mut inner, txn, table_id, None, &data, &|id| {
            self.fetch_version(id)
        })?;
        let row_id = inner.next_row;
        inner.next_row += 1;
        inner.row_locks.insert((table_id, row_id), txn);
        txn_mut(&mut inner, txn)?
            .writes
            .insert((table_id, row_id), WriteOp::Insert(data));
        Ok(row_id)
    }

    pub fn update(&self, txn: TxnId, table_id: u64, row_id: u64, data: Record) -> Result<()> {
        let mut inner = self.inner.write().unwrap();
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
                check_unique_and_lock(&mut inner, txn, table_id, Some(row_id), &data, &|id| {
                    self.fetch_version(id)
                })?;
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
                check_unique_and_lock(&mut inner, txn, table_id, Some(row_id), &data, &|id| {
                    self.fetch_version(id)
                })?;
                txn_mut(&mut inner, txn)?
                    .writes
                    .insert((table_id, row_id), WriteOp::Update(data));
                return Ok(());
            }
            None => {}
        }
        acquire_row_lock(&mut inner, txn, table_id, row_id)?;
        check_write_target(&inner, txn, table_id, row_id, snapshot)?;
        check_unique_and_lock(&mut inner, txn, table_id, Some(row_id), &data, &|id| {
            self.fetch_version(id)
        })?;
        txn_mut(&mut inner, txn)?
            .writes
            .insert((table_id, row_id), WriteOp::Update(data));
        Ok(())
    }

    pub fn delete(&self, txn: TxnId, table_id: u64, row_id: u64) -> Result<()> {
        let mut inner = self.inner.write().unwrap();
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
                let heap_id = v.heap_id;
                let data = self.fetch_version(heap_id)?;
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
fn latest_committed(chain: &Chain) -> Option<&Version> {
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
            .range(table_range(table_id))
            .map(|((_, row_id), _)| *row_id)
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
    fetch: &dyn Fn(RecordId) -> Result<Arc<Record>>,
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
                    let other_data = fetch(v.heap_id)?;
                    if let Some(other) = index_values(&other_data, &def.fields) {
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

/// Fetch a payload during index registration. An unreadable live
/// version is storage corruption and returns a corrupt error —
/// never a panic (the caller holds the engine locks; panicking
/// poisoned them) and never a silently incomplete index (which
/// would break unique enforcement).
fn fetch_for_index(db: &mut Database, heap_id: RecordId) -> Result<Record> {
    match db.fetch_record(heap_id) {
        Ok(Some(mut rec)) => {
            strip_system_fields(&mut rec);
            Ok(rec)
        }
        Ok(None) => Err(VaziError::corrupt(format!(
            "index build: version heap record {} missing from storage (corrupt database)",
            heap_id.0
        ))),
        Err(e) => Err(VaziError::new(
            e.code,
            format!(
                "index build: cannot fetch version heap record {}: {}",
                heap_id.0, e.message
            ),
        )),
    }
}

fn build_tree_from_chains(
    inner: &Inner,
    def: &IndexDef,
    tree: &mut BPlusTree<Vec<u8>, Vec<u64>>,
    db: &mut Database,
) -> Result<()> {
    for ((_, row_id), chain) in inner.chains.range(table_range(def.table_id)) {
        if let Some(v) = latest_committed(chain) {
            let data = fetch_for_index(db, v.heap_id)?;
            if let Some(key) = index_key(&data, &def.fields) {
                let mut rows = tree.search(&key).cloned().unwrap_or_default();
                if !rows.contains(row_id) {
                    rows.push(*row_id);
                    tree.insert(key, rows);
                }
            }
        }
    }
    Ok(())
}

fn remove_row_from_key(tree: &mut BPlusTree<Vec<u8>, Vec<u64>>, key: &[u8], row_id: u64) {
    // In place: posting lists on low-cardinality keys can hold
    // thousands of row ids; cloning + re-inserting per write made
    // index maintenance O(list length) in allocations.
    let now_empty = match tree.get_mut(&key.to_vec()) {
        Some(rows) => {
            rows.retain(|r| *r != row_id);
            rows.is_empty()
        }
        None => false,
    };
    if now_empty {
        tree.delete(&key.to_vec());
    }
}

fn persist_one_index(inner: &mut Inner, db: &mut Database, id: u64) {
    let (entries, stamp) = match inner.indexes.get(&id) {
        Some(idx) => (idx.tree.iter_all(), inner.commit_seq),
        None => return,
    };
    match db.persist_index(id, &entries, stamp) {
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

/// Commit phase 1a (under `inner.write()`, gate held): doom check,
/// serializable read-set validation, write-write validation
/// (first-committer-wins), unique revalidation. Read-only commits
/// pass trivially once the doom check has run.
fn validate_commit(
    inner: &Inner,
    txn: TxnId,
    state: &TxnState,
    fetch: &dyn Fn(RecordId) -> Result<Arc<Record>>,
) -> Result<()> {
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
        for (table_id, row_id) in state.read_rows.lock().unwrap().iter() {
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
        for table_id in state.read_tables.lock().unwrap().iter() {
            let changed = inner
                .chains
                .range(table_range(*table_id))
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
                                let other_data = fetch(v.heap_id)?;
                                if let Some(other) = index_values(&other_data, &def.fields) {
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
    Ok(())
}

/// One planned version change. New versions get their heap_id in
/// phase 2; `old_data` is fetched in phase 2 (for the xmax stamp
/// rewrite and index-key removal at publish) — payloads are not
/// retained in chains after publish (lazy versions).
struct VersionChange {
    key: (u64, u64),
    old: Option<Version>,
    old_data: Option<Record>,
    new: Option<(Version, Record)>,
    /// Separates update/delete (target must exist) from insert.
    old_required: bool,
}

/// Commit phase 1b (under `inner.write()`, gate held): snapshot the
/// old versions to stamp and build the new versions, consuming the
/// buffered writes. Validation has already run, so update/delete
/// targets exist; a missing target here is an internal error
/// surfaced in phase 2 exactly as before (plan carries no old
/// version and apply rejects it) — see apply_commit_plan.
fn build_commit_plan(
    inner: &Inner,
    txn: TxnId,
    seq: u64,
    writes: BTreeMap<(u64, u64), WriteOp>,
) -> Vec<VersionChange> {
    let mut plan = Vec::with_capacity(writes.len());
    for ((table_id, row_id), op) in writes {
        let old = inner
            .chains
            .get(&(table_id, row_id))
            .and_then(|chain| chain.last().cloned());
        let stamp = |old: Option<Version>| {
            old.map(|mut o| {
                o.xmax = Some(txn);
                o.xmax_seq = Some(seq);
                o
            })
        };
        let new_version = |data: Record| {
            (
                Version {
                    heap_id: RecordId(0),
                    xmin: txn,
                    xmin_seq: seq,
                    xmax: None,
                    xmax_seq: None,
                },
                data,
            )
        };
        let change = match op {
            WriteOp::Insert(data) => VersionChange {
                key: (table_id, row_id),
                old: None,
                old_data: None,
                new: Some(new_version(data)),
                old_required: false,
            },
            WriteOp::Update(data) => VersionChange {
                key: (table_id, row_id),
                old: stamp(old),
                old_data: None,
                new: Some(new_version(data)),
                old_required: true,
            },
            WriteOp::Delete => VersionChange {
                key: (table_id, row_id),
                old: stamp(old),
                old_data: None,
                new: None,
                old_required: true,
            },
        };
        plan.push(change);
    }
    plan
}

/// Commit phase 2 (`db` lock only, gate held, no `inner` lock):
/// materialise the plan as ONE storage transaction — WAL
/// Begin/Put.../Commit, fsync on commit, then heap apply. Crash
/// before the commit frame is durable => WAL replay discards
/// everything (atomicity). Any error aborts the storage
/// transaction; the caller publishes nothing and releases locks.
/// Chunk records for one blob value (same layout `save_blob`
/// writes), for composing a blob write into a larger storage
/// transaction.
fn blob_chunk_records(key: &str, text: &str) -> Vec<Record> {
    let mut chunks: Vec<&str> = Vec::new();
    let mut rest = text;
    while !rest.is_empty() {
        let mut end = BLOB_CHUNK_BYTES.min(rest.len());
        while end > 0 && !rest.is_char_boundary(end) {
            end -= 1;
        }
        if end == 0 {
            end = rest.len();
        }
        chunks.push(&rest[..end]);
        rest = &rest[end..];
    }
    if chunks.is_empty() {
        chunks.push("");
    }
    chunks
        .iter()
        .enumerate()
        .map(|(seq, chunk)| {
            Record::new()
                .set(F_KIND, Value::Int64(KIND_BLOB))
                .set(F_BLOB_KEY, Value::Text(key.to_string()))
                .set(F_BLOB_SEQ, Value::UInt64(seq as u64))
                .set(F_BLOB_DATA, Value::Text(chunk.to_string()))
        })
        .collect()
}

/// `blob_delete` / `blob_put` compose a blob replacement into the
/// same storage transaction as the version writes (2PC resolution:
/// applying the writes and recording the outcome are atomic, so a
/// crash can never leave applied-but-unrecorded or
/// recorded-but-unapplied state). Returns the new blob chunk ids.
fn apply_commit_plan(
    db: &mut Database,
    plan: &mut [VersionChange],
    blob_delete: &[RecordId],
    blob_put: Option<(&str, &str)>,
) -> Result<Vec<RecordId>> {
    let stxn = db.begin()?;
    let mut new_blob_ids: Vec<RecordId> = Vec::new();
    let mut apply = |db: &mut Database, new_blob_ids: &mut Vec<RecordId>| -> Result<()> {
        for change in plan.iter_mut() {
            let (table_id, row_id) = change.key;
            if change.old.is_none() && change.old_required {
                return Err(VaziError::internal(
                    "update/delete target vanished at commit",
                ));
            }
            if let Some(old) = &change.old {
                // Fetch the old payload to rewrite its heap record
                // with the xmax stamp (payload itself unchanged).
                let mut old_data = db.fetch_record(old.heap_id)?.ok_or_else(|| {
                    VaziError::corrupt(format!(
                        "version heap record {} missing from storage",
                        old.heap_id.0
                    ))
                })?;
                strip_system_fields(&mut old_data);
                db.update(stxn, old.heap_id, old.encode(table_id, row_id, &old_data))?;
                change.old_data = Some(old_data);
            }
            if let Some((v, data)) = &mut change.new {
                v.heap_id = db.put(stxn, v.encode(table_id, row_id, data))?;
            }
        }
        for id in blob_delete {
            db.delete(stxn, *id)?;
        }
        if let Some((key, text)) = blob_put {
            for rec in blob_chunk_records(key, text) {
                new_blob_ids.push(db.put(stxn, rec)?);
            }
        }
        db.commit(stxn)
    };
    if let Err(e) = apply(db, &mut new_blob_ids) {
        let _ = db.abort(stxn);
        return Err(e);
    }
    Ok(new_blob_ids)
}

/// Commit phase 3 (under `inner.write()`, gate held): WAL commit is
/// durable, so publish versions + maintain indexes atomically with
/// respect to readers (they hold `inner.read()`).
fn publish_commit(inner: &mut Inner, seq: u64, plan: Vec<VersionChange>) {
    inner.commit_seq = seq;
    // Index defs per table, resolved once per commit instead of
    // scanning/cloning the whole index registry for every row.
    let mut defs_cache: std::collections::HashMap<u64, Vec<IndexDef>> =
        std::collections::HashMap::new();
    for change in plan {
        let (table_id, row_id) = change.key;
        match inner.chains.entry((table_id, row_id)) {
            std::collections::btree_map::Entry::Occupied(mut e) => {
                let chain = e.get_mut();
                if let Some(old_v) = &change.old {
                    if let Some(last) = chain.last_mut() {
                        last.xmax = old_v.xmax;
                        last.xmax_seq = old_v.xmax_seq;
                    }
                }
                if let Some((v, _)) = &change.new {
                    chain.push(v.clone());
                }
            }
            std::collections::btree_map::Entry::Vacant(e) => {
                if let Some((v, _)) = &change.new {
                    e.insert(Chain::One(v.clone()));
                }
            }
        }
        // Index maintenance for this table.
        let defs = defs_cache.entry(table_id).or_insert_with(|| {
            inner
                .indexes
                .values()
                .filter(|i| i.def.table_id == table_id)
                .map(|i| i.def.clone())
                .collect()
        });
        for def in defs.clone() {
            if let Some(idx) = inner.indexes.get_mut(&def.id) {
                idx.persisted = false; // tree changed; checkpoint must rewrite
                if let Some(old_data) = &change.old_data {
                    if let Some(key) = index_key(old_data, &def.fields) {
                        remove_row_from_key(&mut idx.tree, &key, row_id);
                    }
                }
                if let Some((_, new_data)) = &change.new {
                    if let Some(key) = index_key(new_data, &def.fields) {
                        match idx.tree.get_mut(&key) {
                            Some(rows) => {
                                if !rows.contains(&row_id) {
                                    rows.push(row_id);
                                }
                            }
                            None => {
                                idx.tree.insert(key, vec![row_id]);
                            }
                        }
                    }
                }
            }
        }
    }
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

    fn register_value_index(engine: &MvccEngine) {
        engine.register_index(IndexDef {
            id: 1,
            name: "idx_v".into(),
            table_id: 1,
            fields: vec![FieldId(1000)],
            unique: false,
        });
    }

    fn index_values_at(engine: &MvccEngine, txn: TxnId, bounds: &IndexBounds) -> Vec<i64> {
        let (rows, _) = engine.index_scan(txn, 1, bounds).unwrap();
        let mut values: Vec<i64> = rows.iter().map(|(_, r)| val(r)).collect();
        values.sort_unstable();
        values
    }

    /// Regression (index/snapshot race): the B+Tree holds only the
    /// latest committed keys. A snapshot older than a commit that
    /// updated the indexed key away — or deleted the row — must still
    /// find the row through the index, exactly as a table scan does.
    #[test]
    fn index_scan_old_snapshot_sees_row_updated_away_or_deleted() {
        for delete in [false, true] {
            let engine = MvccEngine::open(&temp_dir(if delete {
                "idx-old-del"
            } else {
                "idx-old-upd"
            }))
            .unwrap();
            register_value_index(&engine);
            let row = seed(&engine, 30);
            seed(&engine, 40);

            let reader = engine.begin(Isolation::RepeatableRead);
            let writer = engine.begin(Isolation::ReadCommitted);
            if delete {
                engine.delete(writer, 1, row).unwrap();
            } else {
                engine.update(writer, 1, row, rec(31)).unwrap();
            }
            engine.commit(writer).unwrap();

            // Table scan at the old snapshot still sees age=30.
            let table: Vec<i64> = engine
                .scan(reader, 1)
                .unwrap()
                .iter()
                .map(|(_, r)| val(r))
                .filter(|v| *v == 30)
                .collect();
            assert_eq!(table, vec![30], "delete={delete}");
            // Index scan at the same snapshot must agree.
            assert_eq!(
                index_values_at(&engine, reader, &IndexBounds::Eq(vec![Value::Int64(30)])),
                vec![30],
                "delete={delete}: visible row hidden by index"
            );
            assert_eq!(
                index_values_at(
                    &engine,
                    reader,
                    &IndexBounds::Range {
                        lo: Some(vec![Value::Int64(30)]),
                        hi: Some(vec![Value::Int64(30)]),
                    },
                ),
                vec![30],
                "delete={delete}: range bounds"
            );
            // And the new key must not leak into the old snapshot.
            assert_eq!(
                index_values_at(&engine, reader, &IndexBounds::Eq(vec![Value::Int64(31)])),
                Vec::<i64>::new(),
                "delete={delete}"
            );
            engine.commit(reader).unwrap();

            // Fresh snapshot sees the committed state via the index.
            let fresh = engine.begin(Isolation::ReadCommitted);
            assert_eq!(
                index_values_at(&engine, fresh, &IndexBounds::Eq(vec![Value::Int64(30)])),
                Vec::<i64>::new(),
                "delete={delete}"
            );
            if !delete {
                assert_eq!(
                    index_values_at(&engine, fresh, &IndexBounds::Eq(vec![Value::Int64(31)])),
                    vec![31]
                );
            }
            engine.commit(fresh).unwrap();
        }
    }

    /// The mirror image: rows inserted — or updated into the searched
    /// key — after the snapshot must not appear through the index for
    /// that snapshot, and an uncommitted insert must not appear at all.
    #[test]
    fn index_scan_old_snapshot_hides_inserted_or_updated_into() {
        let engine = MvccEngine::open(&temp_dir("idx-old-ins")).unwrap();
        register_value_index(&engine);
        let row = seed(&engine, 31);

        let reader = engine.begin(Isolation::RepeatableRead);

        // Uncommitted insert: invisible to a concurrent fresh reader.
        let writer = engine.begin(Isolation::ReadCommitted);
        engine.insert(writer, 1, rec(30)).unwrap();
        let concurrent = engine.begin(Isolation::ReadCommitted);
        assert_eq!(
            index_values_at(
                &engine,
                concurrent,
                &IndexBounds::Eq(vec![Value::Int64(30)])
            ),
            Vec::<i64>::new(),
            "uncommitted row leaked through index"
        );
        engine.commit(concurrent).unwrap();
        engine.commit(writer).unwrap();

        // Committed after the reader's snapshot: still invisible to it,
        // visible to a fresh snapshot.
        assert_eq!(
            index_values_at(&engine, reader, &IndexBounds::Eq(vec![Value::Int64(30)])),
            Vec::<i64>::new(),
            "row committed after snapshot leaked through index"
        );
        let fresh = engine.begin(Isolation::ReadCommitted);
        assert_eq!(
            index_values_at(&engine, fresh, &IndexBounds::Eq(vec![Value::Int64(30)])),
            vec![30]
        );
        engine.commit(fresh).unwrap();

        // Update into the searched key after the snapshot: the old
        // snapshot must keep seeing the old value under its old key
        // only (no duplicate under the new key).
        let writer = engine.begin(Isolation::ReadCommitted);
        engine.update(writer, 1, row, rec(30)).unwrap();
        engine.commit(writer).unwrap();
        assert_eq!(
            index_values_at(&engine, reader, &IndexBounds::Eq(vec![Value::Int64(30)])),
            Vec::<i64>::new()
        );
        assert_eq!(
            index_values_at(&engine, reader, &IndexBounds::Eq(vec![Value::Int64(31)])),
            vec![31]
        );
        engine.commit(reader).unwrap();
    }

    /// `index_scan_if_current` is the atomic decide-and-scan the SQL
    /// layer uses: current snapshot scans the tree, a snapshot made
    /// stale by a concurrent commit declines (caller seq-scans)
    /// instead of scanning a tree that no longer matches it.
    #[test]
    fn index_scan_if_current_declines_stale_snapshot() {
        let engine = MvccEngine::open(&temp_dir("idx-if-current")).unwrap();
        register_value_index(&engine);
        let row = seed(&engine, 30);
        let bounds = IndexBounds::Eq(vec![Value::Int64(30)]);

        let reader = engine.begin(Isolation::RepeatableRead);
        let (rows, examined) = engine
            .index_scan_if_current(reader, 1, &bounds)
            .unwrap()
            .expect("current snapshot uses the index");
        assert_eq!((rows.len(), examined), (1, 1));
        assert_eq!(rows[0].0, row);

        // Concurrent commit moves the row out of the key; the reader's
        // snapshot is now stale and the index must decline atomically.
        let writer = engine.begin(Isolation::ReadCommitted);
        engine.update(writer, 1, row, rec(31)).unwrap();
        engine.commit(writer).unwrap();
        assert!(
            engine
                .index_scan_if_current(reader, 1, &bounds)
                .unwrap()
                .is_none(),
            "stale snapshot must not scan the latest-committed tree"
        );
        // The unconditional scan still answers for the old snapshot.
        assert_eq!(index_values_at(&engine, reader, &bounds), vec![30]);
        engine.commit(reader).unwrap();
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
    /// Readers scanning while a writer commits whole generations:
    /// every scan must see exactly one generation (all rows equal),
    /// never a torn mix, and readers are not blocked into errors.
    #[test]
    fn concurrent_readers_during_writer_commits() {
        let engine = Arc::new(MvccEngine::open(&temp_dir("conc-readers")).unwrap());
        let rows: Vec<u64> = (0..16).map(|_| seed(&engine, 0)).collect();
        let barrier = Arc::new(std::sync::Barrier::new(5));
        let mut handles = Vec::new();
        for _ in 0..4 {
            let e = engine.clone();
            let b = barrier.clone();
            handles.push(std::thread::spawn(move || {
                b.wait();
                for _ in 0..60 {
                    let t = e.begin(Isolation::ReadCommitted);
                    let scanned = e.scan(t, 1).unwrap();
                    assert_eq!(scanned.len(), 16);
                    let gen = val(&scanned[0].1);
                    assert!((0..=30).contains(&gen), "generation {gen}");
                    assert!(
                        scanned.iter().all(|(_, r)| val(r) == gen),
                        "torn scan: mixed generations"
                    );
                    e.commit(t).unwrap();
                }
            }));
        }
        let e = engine.clone();
        let b = barrier.clone();
        handles.push(std::thread::spawn(move || {
            b.wait();
            for gen in 1..=30 {
                let t = e.begin(Isolation::ReadCommitted);
                for row in &rows {
                    e.update(t, 1, *row, rec(gen)).unwrap();
                }
                e.commit(t).unwrap();
            }
        }));
        for h in handles {
            h.join().unwrap();
        }
        let t = engine.begin(Isolation::ReadCommitted);
        assert!(engine.scan(t, 1).unwrap().iter().all(|(_, r)| val(r) == 30));
        engine.commit(t).unwrap();
    }

    /// Point reads inside one RR snapshot racing generation commits:
    /// all rows read in the snapshot belong to one generation —
    /// a commit is never partially visible.
    #[test]
    fn concurrent_commit_never_partially_visible() {
        let engine = Arc::new(MvccEngine::open(&temp_dir("conc-atomic")).unwrap());
        let rows: Vec<u64> = (0..16).map(|_| seed(&engine, 0)).collect();
        let barrier = Arc::new(std::sync::Barrier::new(5));
        let mut handles = Vec::new();
        for _ in 0..4 {
            let e = engine.clone();
            let b = barrier.clone();
            let rows = rows.clone();
            handles.push(std::thread::spawn(move || {
                b.wait();
                for _ in 0..60 {
                    let t = e.begin(Isolation::RepeatableRead);
                    let values: Vec<i64> = rows
                        .iter()
                        .map(|row| val(&e.get(t, 1, *row).unwrap().unwrap()))
                        .collect();
                    assert!(
                        values.iter().all(|v| *v == values[0]),
                        "partial commit visible: {values:?}"
                    );
                    e.commit(t).unwrap();
                }
            }));
        }
        let e = engine.clone();
        let b = barrier.clone();
        handles.push(std::thread::spawn(move || {
            b.wait();
            for gen in 1..=30 {
                let t = e.begin(Isolation::ReadCommitted);
                for row in &rows {
                    e.update(t, 1, *row, rec(gen)).unwrap();
                }
                e.commit(t).unwrap();
            }
        }));
        for h in handles {
            h.join().unwrap();
        }
    }

    #[test]
    fn vacuum_step_bounded_and_respects_active_snapshot() {
        let engine = MvccEngine::open(&temp_dir("vacuum-step")).unwrap();
        let row = seed(&engine, 0);
        for v in 1..=9 {
            let t = engine.begin(Isolation::ReadCommitted);
            engine.update(t, 1, row, rec(v)).unwrap();
            engine.commit(t).unwrap();
        }
        // Reader snapshot sees v=9; later updates must not let the
        // step prune that version.
        let reader = engine.begin(Isolation::RepeatableRead);
        for v in 10..=12 {
            let t = engine.begin(Isolation::ReadCommitted);
            engine.update(t, 1, row, rec(v)).unwrap();
            engine.commit(t).unwrap();
        }
        assert_eq!(engine.version_chain(1, row).len(), 13);
        // Zero budget: nothing removed, not done (9 dead versions).
        let report = engine.vacuum_step(0).unwrap();
        assert_eq!((report.versions_removed, report.done), (0, false));
        // Bounded steps: 4 + 4 + 1, then done.
        let report = engine.vacuum_step(4).unwrap();
        assert_eq!((report.versions_removed, report.done), (4, false));
        let report = engine.vacuum_step(4).unwrap();
        assert_eq!((report.versions_removed, report.done), (4, false));
        let report = engine.vacuum_step(4).unwrap();
        assert_eq!((report.versions_removed, report.done), (1, true));
        assert_eq!(engine.version_chain(1, row).len(), 4);
        assert_eq!(
            val(&engine.get(reader, 1, row).unwrap().unwrap()),
            9,
            "active snapshot version preserved by vacuum_step"
        );
        engine.commit(reader).unwrap();
        // Horizon advances: the rest but the live version goes.
        let report = engine.vacuum_step(100).unwrap();
        assert_eq!((report.versions_removed, report.done), (3, true));
        assert_eq!(engine.version_chain(1, row).len(), 1);
        let t = engine.begin(Isolation::ReadCommitted);
        assert_eq!(val(&engine.get(t, 1, row).unwrap().unwrap()), 12);
        engine.commit(t).unwrap();
        // Idempotent when nothing is dead.
        let report = engine.vacuum_step(100).unwrap();
        assert_eq!((report.versions_removed, report.done), (0, true));
    }

    #[test]
    fn lazy_versions_reopen_fetch_and_bounded_cache() {
        let dir = temp_dir("lazy-reopen");
        let rows: Vec<u64> = {
            let engine = MvccEngine::open(&dir).unwrap();
            engine.register_index(IndexDef {
                id: 77,
                name: "lazy_unique".into(),
                table_id: 1,
                fields: vec![FieldId(1000)],
                unique: true,
            });
            let t = engine.begin(Isolation::ReadCommitted);
            let mut rows = Vec::new();
            for v in 0..50i64 {
                rows.push(engine.insert(t, 1, rec(v)).unwrap());
            }
            engine.commit(t).unwrap();
            engine.checkpoint().unwrap();
            rows
        };
        // Reopen: chains are metadata only; payloads fetch lazily.
        let engine = MvccEngine::open(&dir).unwrap();
        assert_eq!(engine.cache.lock().unwrap().len(), 0);
        // Tiny cache: eviction must never change results.
        engine.cache.lock().unwrap().capacity = 4;
        let t = engine.begin(Isolation::ReadCommitted);
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(val(&engine.get(t, 1, *row).unwrap().unwrap()), i as i64);
        }
        assert!(engine.cache.lock().unwrap().len() <= 4);
        assert_eq!(engine.scan(t, 1).unwrap().len(), 50);
        engine.commit(t).unwrap();
        // Unique enforcement after reopen fetches candidate payloads.
        engine.register_index(IndexDef {
            id: 77,
            name: "lazy_unique".into(),
            table_id: 1,
            fields: vec![FieldId(1000)],
            unique: true,
        });
        let t = engine.begin(Isolation::ReadCommitted);
        let err = engine.insert(t, 1, rec(7)).unwrap_err();
        assert_eq!(err.code, ErrorCode::DuplicateKey);
        engine.rollback(t).unwrap();
        // Old snapshot still fetches the pre-update version.
        let rr = engine.begin(Isolation::RepeatableRead);
        let w = engine.begin(Isolation::ReadCommitted);
        engine.update(w, 1, rows[3], rec(300)).unwrap();
        engine.commit(w).unwrap();
        assert_eq!(val(&engine.get(rr, 1, rows[3]).unwrap().unwrap()), 3);
        engine.commit(rr).unwrap();
        let t = engine.begin(Isolation::ReadCommitted);
        assert_eq!(val(&engine.get(t, 1, rows[3]).unwrap().unwrap()), 300);
        engine.commit(t).unwrap();
    }
    #[test]
    fn corrupt_blob_is_an_error_not_a_panic() {
        let engine = MvccEngine::open(&temp_dir("blob-corrupt")).unwrap();
        engine.save_blob("good", "hello").unwrap();
        assert_eq!(
            engine.try_load_blob("good").unwrap().as_deref(),
            Some("hello")
        );
        assert_eq!(engine.try_load_blob("absent").unwrap(), None);
        // Simulate corruption: blob index points at a chunk record
        // that does not exist in storage.
        engine
            .inner
            .write()
            .unwrap()
            .blobs
            .insert("broken".to_string(), vec![RecordId(999_999)]);
        let err = engine.try_load_blob("broken").unwrap_err();
        assert_eq!(err.code, ErrorCode::PageCorrupt);
        assert!(err.message.contains("broken"), "{}", err.message);
        // The compatibility wrapper reports absence, never panics.
        assert_eq!(engine.load_blob("broken"), None);
        // Prefix load: fallible variant errors, wrapper skips loudly.
        assert!(engine.try_load_blobs_with_prefix("b").is_err());
        assert!(engine.load_blobs_with_prefix("b").is_empty());
        assert_eq!(engine.load_blobs_with_prefix("g").len(), 1);
    }
    #[test]
    fn values_equal_float_precision_no_false_duplicate() {
        // 2^53+1 is not representable in f64; it must not equal 2^53.
        assert!(!values_equal(
            &Value::Int64(9_007_199_254_740_993),
            &Value::Float64(9_007_199_254_740_992.0)
        ));
        assert!(values_equal(
            &Value::Int64(9_007_199_254_740_992),
            &Value::Float64(9_007_199_254_740_992.0)
        ));
        assert!(!values_equal(
            &Value::Decimal(Decimal::parse("9007199254740993").unwrap()),
            &Value::Float64(9_007_199_254_740_992.0)
        ));
        // Ordinary float/decimal equality is preserved.
        assert!(values_equal(
            &Value::Float64(0.1),
            &Value::Decimal(Decimal::parse("0.1").unwrap())
        ));
        assert!(values_equal(&Value::Float64(1.5), &Value::Float32(1.5)));
        assert!(!values_equal(
            &Value::Float64(f64::NAN),
            &Value::Float64(f64::NAN)
        ));
        assert!(!values_equal(&Value::Float64(1e40), &Value::Int64(1)));
    }

    #[test]
    fn version_cache_byte_bound_and_purge_order() {
        let mut cache = VersionCache {
            map: HashMap::new(),
            order: VecDeque::new(),
            capacity: 1000,
            capacity_bytes: 4096,
            total_bytes: 0,
        };
        let big = || Arc::new(Record::new().set(FieldId(1000), Value::Text("x".repeat(1000))));
        for i in 1..=20u64 {
            cache.insert(RecordId(i), big());
        }
        assert!(cache.total_bytes <= 4096, "bytes {}", cache.total_bytes);
        assert!(cache.len() < 20);
        assert_eq!(cache.order.len(), cache.len());
        // Purge removes order entries too (no unbounded leak).
        let ids: Vec<RecordId> = cache.map.keys().copied().collect();
        cache.purge(&ids);
        assert_eq!(cache.len(), 0);
        assert_eq!(cache.order.len(), 0);
        assert_eq!(cache.total_bytes, 0);
        // A record larger than the whole budget is never cached.
        cache.insert(
            RecordId(99),
            Arc::new(Record::new().set(FieldId(1000), Value::Text("y".repeat(100_000)))),
        );
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn savepoint_bound_to_owning_txn_and_cannot_steal_locks() {
        let engine = MvccEngine::open(&temp_dir("savepoint-bind")).unwrap();
        let row = seed(&engine, 1);
        let t1 = engine.begin(Isolation::ReadCommitted);
        let sp0 = engine.savepoint(t1).unwrap();
        engine.update(t1, 1, row, rec(2)).unwrap();
        let sp1 = engine.savepoint(t1).unwrap();
        // Another transaction cannot roll back to t1's savepoint.
        let t2 = engine.begin(Isolation::ReadCommitted);
        assert!(engine.rollback_to_savepoint(t2, &sp1).is_err());
        // t1 still owns the row lock.
        assert!(engine.update(t2, 1, row, rec(3)).is_err());
        // Release via sp0, t2 acquires, then re-rolling t1 to sp1
        // must not steal t2's lock.
        engine.rollback_to_savepoint(t1, &sp0).unwrap();
        engine.rollback(t2).unwrap(); // doomed by the lock conflict
        let t2 = engine.begin(Isolation::ReadCommitted);
        engine.update(t2, 1, row, rec(3)).unwrap();
        assert!(engine.rollback_to_savepoint(t1, &sp1).is_err());
        engine.rollback(t1).unwrap();
        engine.commit(t2).unwrap();
        let t3 = engine.begin(Isolation::ReadCommitted);
        assert_eq!(val(&engine.get(t3, 1, row).unwrap().unwrap()), 3);
        engine.commit(t3).unwrap();
    }

    #[test]
    fn hot_snapshot_includes_cold_tier() {
        let dir = temp_dir("hot-cold");
        let engine = MvccEngine::open(&dir).unwrap();
        let row = seed(&engine, 42);
        // Demote the version record to the cold tier.
        let heap_id = engine
            .inner
            .read()
            .unwrap()
            .chains
            .get(&(1, row))
            .unwrap()
            .last()
            .unwrap()
            .heap_id;
        engine
            .db
            .lock()
            .unwrap()
            .demote_records(&[heap_id])
            .unwrap();
        assert!(engine.db.lock().unwrap().is_cold(heap_id));
        let dest = temp_dir("hot-cold-dest");
        engine.hot_snapshot(&dest).unwrap();
        assert!(dest.join("cold/manifest").exists(), "cold manifest missing");
        drop(engine);
        // The snapshot opens standalone and the cold row reads back.
        let restored = MvccEngine::open(&dest).unwrap();
        let t = restored.begin(Isolation::ReadCommitted);
        assert_eq!(val(&restored.get(t, 1, row).unwrap().unwrap()), 42);
        restored.commit(t).unwrap();
    }

    #[test]
    fn index_build_corruption_is_error_not_panic() {
        let engine = MvccEngine::open(&temp_dir("index-corrupt")).unwrap();
        let row = seed(&engine, 7);
        let heap_id = engine
            .inner
            .read()
            .unwrap()
            .chains
            .get(&(1, row))
            .unwrap()
            .last()
            .unwrap()
            .heap_id;
        // Delete the version's heap record behind the engine's back.
        {
            let mut db = engine.db.lock().unwrap();
            let stxn = db.begin().unwrap();
            db.delete(stxn, heap_id).unwrap();
            db.commit(stxn).unwrap();
        }
        let def = IndexDef {
            id: 99,
            name: "idx".into(),
            table_id: 1,
            fields: vec![FieldId(1000)],
            unique: false,
        };
        let err = engine.try_register_index(def).unwrap_err();
        assert_eq!(err.code, ErrorCode::PageCorrupt);
        // Locks are not poisoned: the engine still works.
        let row2 = seed(&engine, 8);
        let t = engine.begin(Isolation::ReadCommitted);
        assert_eq!(val(&engine.get(t, 1, row2).unwrap().unwrap()), 8);
        engine.commit(t).unwrap();
    }

    #[test]
    fn prepared_survives_crash_and_commits_idempotently() {
        let dir = temp_dir("prepared-commit");
        let row;
        let new_row;
        {
            let engine = MvccEngine::open(&dir).unwrap();
            row = seed(&engine, 10);
            let t = engine.begin(Isolation::ReadCommitted);
            engine.update(t, 1, row, rec(99)).unwrap();
            new_row = engine.insert(t, 1, rec(7)).unwrap();
            engine.prepare(t, "gid-commit-1").unwrap();
            assert_eq!(
                engine.prepared_status("gid-commit-1"),
                PreparedStatus::Prepared
            );
            // Not visible before the decision.
            let r = engine.begin(Isolation::ReadCommitted);
            assert_eq!(val(&engine.get(r, 1, row).unwrap().unwrap()), 10);
            assert!(engine.get(r, 1, new_row).unwrap().is_none());
            engine.commit(r).unwrap();
            // Locks held while in-doubt.
            let w = engine.begin(Isolation::ReadCommitted);
            assert!(engine.update(w, 1, row, rec(1)).is_err());
            engine.rollback(w).unwrap();
            engine.simulate_crash();
        }
        // Recovery: in-doubt reconstructed, locks re-acquired.
        let engine = MvccEngine::open(&dir).unwrap();
        assert_eq!(engine.list_prepared().len(), 1);
        let w = engine.begin(Isolation::ReadCommitted);
        assert!(engine.update(w, 1, row, rec(1)).is_err());
        engine.rollback(w).unwrap();
        engine.commit_prepared("gid-commit-1").unwrap();
        // Idempotent retry + abort-after-commit refused.
        engine.commit_prepared("gid-commit-1").unwrap();
        assert!(engine.abort_prepared("gid-commit-1").is_err());
        assert_eq!(
            engine.prepared_status("gid-commit-1"),
            PreparedStatus::Committed
        );
        let r = engine.begin(Isolation::ReadCommitted);
        assert_eq!(val(&engine.get(r, 1, row).unwrap().unwrap()), 99);
        assert_eq!(val(&engine.get(r, 1, new_row).unwrap().unwrap()), 7);
        engine.commit(r).unwrap();
        // Outcome survives another crash; gid cannot be reused.
        engine.simulate_crash();
        let engine = MvccEngine::open(&dir).unwrap();
        assert_eq!(
            engine.prepared_status("gid-commit-1"),
            PreparedStatus::Committed
        );
        engine.commit_prepared("gid-commit-1").unwrap();
        let t = engine.begin(Isolation::ReadCommitted);
        engine.insert(t, 1, rec(1)).unwrap();
        assert!(engine.prepare(t, "gid-commit-1").is_err());
    }

    #[test]
    fn prepared_abort_and_presumed_abort() {
        let dir = temp_dir("prepared-abort");
        let row;
        {
            let engine = MvccEngine::open(&dir).unwrap();
            row = seed(&engine, 10);
            let t = engine.begin(Isolation::ReadCommitted);
            engine.update(t, 1, row, rec(99)).unwrap();
            engine.prepare(t, "gid-abort-1").unwrap();
            engine.simulate_crash();
        }
        let engine = MvccEngine::open(&dir).unwrap();
        engine.abort_prepared("gid-abort-1").unwrap();
        engine.abort_prepared("gid-abort-1").unwrap();
        assert!(engine.commit_prepared("gid-abort-1").is_err());
        let r = engine.begin(Isolation::ReadCommitted);
        assert_eq!(val(&engine.get(r, 1, row).unwrap().unwrap()), 10);
        engine.commit(r).unwrap();
        // Locks released after abort.
        let w = engine.begin(Isolation::ReadCommitted);
        engine.update(w, 1, row, rec(11)).unwrap();
        engine.commit(w).unwrap();
        // Presumed abort: unknown gid records an outcome that
        // refuses a late prepare under the same gid.
        engine.abort_prepared("gid-never-prepared").unwrap();
        assert_eq!(
            engine.prepared_status("gid-never-prepared"),
            PreparedStatus::Aborted
        );
        let t = engine.begin(Isolation::ReadCommitted);
        engine.insert(t, 1, rec(1)).unwrap();
        assert!(engine.prepare(t, "gid-never-prepared").is_err());
        // Commit of a truly unknown gid errors, never fakes success.
        assert!(engine.commit_prepared("gid-unknown").is_err());
    }

    #[test]
    fn prepare_validation_failure_is_vote_no() {
        let dir = temp_dir("prepared-voteno");
        let engine = MvccEngine::open(&dir).unwrap();
        let row = seed(&engine, 10);
        // Serializable txn reads the row; a concurrent commit then
        // changes it, so prepare-time validation must fail.
        let t = engine.begin(Isolation::Serializable);
        assert_eq!(val(&engine.get(t, 1, row).unwrap().unwrap()), 10);
        let w = engine.begin(Isolation::ReadCommitted);
        engine.update(w, 1, row, rec(20)).unwrap();
        engine.commit(w).unwrap();
        engine.insert(t, 1, rec(30)).unwrap();
        assert!(engine.prepare(t, "gid-vote-no").is_err());
        assert_eq!(
            engine.prepared_status("gid-vote-no"),
            PreparedStatus::Unknown
        );
        assert!(engine.list_prepared().is_empty());
    }
}
