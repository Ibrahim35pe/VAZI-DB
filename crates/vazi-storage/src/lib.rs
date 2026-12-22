//! Vazi DB storage kernel: heap record store over slotted pages,
//! buffer pool, WAL-backed transactions, checkpoint and crash recovery.
//!
//! Phase A additions:
//! - **Overflow pages**: records whose encoding exceeds one page store a
//!   29-byte stub in the heap slot (`rid | 0xFF | total_len | first_page |
//!   crc32`) and the encoded bytes in a chain of Overflow pages
//!   (8112 payload bytes each). Write cap is configurable
//!   ([`DatabaseConfig::max_record_bytes`], default
//!   [`MAX_RECORD_BYTES`] = 256 MiB, hard cap 1 GiB — media storage:
//!   images/audio/video in `BINARY` columns, see
//!   `docs/MEDIA_STORAGE.md`); larger records are rejected, never
//!   truncated. WAL frames carry the
//!   whole record, so crash recovery replays overflow writes exactly like
//!   inline writes; the stub CRC + per-page checksums detect corruption.
//! - **Vacuum/compaction**: generation-based rewrite. Live records are
//!   written to a new generation of heap/overflow pages, flushed, then the
//!   meta page generation is swapped (the atomic commit point), old pages
//!   are freed and trailing free pages truncated so the file shrinks. A
//!   crash before the swap leaves the old generation intact; a crash
//!   after leaves the new generation complete. Two passes run so the
//!   second pass reuses the pages freed by the first and the file
//!   actually shrinks in one VACUUM. Free pages are reused by later
//!   allocations (heap, overflow and index pages share the free list).
//! - **Persistent B+Tree index pages**: bulk-loaded Index pages (leaves
//!   linked in key order, internal separator levels, root flagged, every
//!   page checksummed, root carries entry count + stream CRC + the
//!   commit-sequence stamp the pages reflect). Loading validates
//!   structure/order/count/CRC; any mismatch (including a checksum-
//!   corrupt index page, which is quarantined at open instead of
//!   aborting it) makes the caller rebuild from the heap — indexes are
//!   derived data, heap/overflow corruption still aborts the open.
//!
//! Disk-full contract: page and WAL frame writes are all-or-nothing
//! (reserve-before-extend, rollback/restore on partial write — see
//! `buffer_pool`); a torn trailing partial page is truncated at open
//! only after every complete page CRC-verifies, with WAL replay
//! restoring committed work; a commit whose heap apply hits a full
//! disk stays durable in the WAL, defers its apply, and lands whole
//! after space is freed or on reopen. Errors surface as clean
//! "disk full: ..." messages; prior commits stay intact.
//!
//! - **Dual meta (superblock)**: the meta page exists twice inside
//!   `data.vazi` — the primary at page 0 and an alternate copy on a
//!   dedicated page pointed to from the meta image — each carrying
//!   a monotonically increasing meta sequence and the whole-page
//!   CRC32. Every meta persist (checkpoint, vacuum generation swap,
//!   open-time heal/upgrade) writes the alternate copy first,
//!   fsyncs, then the primary, and fsyncs again, so a crash or torn
//!   write can damage at most one copy; open picks the valid copy
//!   with the highest sequence, recovers from the healthy one, and
//!   rewrites (heals) the damaged/stale copy. Both copies corrupt
//!   is a loud open failure, never a silent reset. Legacy
//!   single-meta databases (zero sequence/marker) open as-is and
//!   are upgraded in place at open by allocating the alternate
//!   page (reusing a free page when one exists); the alternate
//!   lives inside `data.vazi`, so existing backups (data + WAL)
//!   carry both copies and old backups restore as legacy databases
//!   that upgrade again. The data directory is fsynced when the
//!   database files are created and after the renames that install
//!   converted data/WAL files.
//!
//! Durability contract (unchanged): `commit` fsyncs the WAL Commit frame
//! before applying to heap pages; recovery replays committed WAL ops
//! idempotently and discards uncommitted work; `checkpoint` flushes
//! pages, persists meta, then truncates the WAL. Dropping without
//! checkpoint simulates a crash. Single-writer, and one process per
//! data directory enforced by an advisory flock (`dir_lock`):
//! a second process opening the same directory fails naming the
//! holder pid; in-process double-open remains tolerated
//! (reference-counted) for embedded use.

pub mod btree;
pub mod buffer_pool;
pub mod dir_lock;
pub mod page;
pub mod tiered;

pub use dir_lock::DataDirLock;
pub use tiered::{AccessTracker, ColdStore, Tier, TierPolicy, TierStats};
pub use vazi_wal::codec;
pub use vazi_wal::WalStats;

use buffer_pool::{read_enc_header, BufferPool, BufferPoolStats, EncHeader, PageManager};
use page::PageType;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use vazi_core::{
    crc32, ErrorCode, PageId, RecordId, Result, TxnId, VaziError, DEFAULT_MAX_RECORD_BYTES,
    PAGE_SIZE,
};
use vazi_crypto::{AeadKey, Argon2Params};
use vazi_types::{decode_record, encode_record, encoded_record_len, Record};
use vazi_wal::{replay_each_with_key, CommitTracker, WalOp, WalWriter};

pub use btree::{BPlusTree, UniqueIndex};

const META_NEXT_RECORD: usize = 64;
const META_NEXT_TXN: usize = 72;
const META_CHECKPOINT_LSN: usize = 80;
const META_GENERATION: usize = 88;
/// Dual-meta fields (zero in legacy single-meta databases):
/// meta sequence (superblock generation, +1 per persist), the
/// alternate meta page id, then the marker at
/// `page::DUAL_META_MARKER_OFFSET` (112). All covered by the
/// whole-page CRC32.
const META_SEQUENCE: usize = 96;
const META_ALT_PAGE: usize = 104;

/// One parsed, checksum-verified meta copy.
#[derive(Debug, Clone, Copy)]
struct MetaCopy {
    page_id: PageId,
    sequence: u64,
    alt_page: u64,
    has_marker: bool,
    next_record_id: u64,
    next_txn_id: u64,
    checkpoint_lsn: u64,
    generation: u64,
}

impl MetaCopy {
    fn same_fields(&self, other: &MetaCopy) -> bool {
        self.sequence == other.sequence
            && self.next_record_id == other.next_record_id
            && self.next_txn_id == other.next_txn_id
            && self.checkpoint_lsn == other.checkpoint_lsn
            && self.generation == other.generation
    }
}

/// Dual-meta state of an open database (see module docs).
#[derive(Debug, Clone)]
pub struct MetaStatus {
    /// Sequence of the newest durable meta persist.
    pub sequence: u64,
    /// Page holding the alternate meta copy, if allocated.
    pub alt_page: Option<u64>,
    /// This open recovered from the alternate copy because the
    /// primary was corrupt/torn or older.
    pub recovered_from_alt: bool,
    /// Open-time heal/upgrade failure, if any. The database still
    /// opened from the healthy copy; the next checkpoint retries
    /// the persist and surfaces the error there (before any WAL
    /// truncation) if it still fails.
    pub heal_error: Option<String>,
}

/// Default cap on one record's encoded size (overflow chains
/// included): 256 MiB, so a 128 MiB `BINARY` media value plus the
/// row's other columns fits. (Before media storage this was a fixed
/// 64 MiB hard cap.) Configure per database with
/// [`DatabaseConfig::max_record_bytes`] / `VAZI_MAX_RECORD_BYTES`,
/// up to [`HARD_MAX_RECORD_BYTES`].
pub const MAX_RECORD_BYTES: usize = DEFAULT_MAX_RECORD_BYTES;
/// Absolute cap no configuration may exceed (1 GiB). Read paths
/// enforce only this, so lowering the write cap never strands
/// existing large records.
pub use vazi_core::HARD_MAX_RECORD_BYTES;
const OVERFLOW_MARKER: u8 = 0xFF;
const OVERFLOW_DATA_OFFSET: usize = 80;
const OVERFLOW_CHUNK: usize = PAGE_SIZE - OVERFLOW_DATA_OFFSET;
const INDEX_BODY_OFFSET: usize = 128;

/// How the at-rest encryption key is supplied (Phase B, opt-in).
/// Plaintext remains the default; enabling encryption on an existing
/// plaintext database is an explicit offline conversion
/// ([`Database::encrypt_existing`]), never a silent mode switch.
#[derive(Clone)]
pub enum EncryptionKey {
    /// Operator passphrase; the key is derived with Argon2id using the
    /// salt + parameters stored in the data-file header (new databases
    /// get a fresh random salt and OWASP parameters).
    Passphrase(String),
    /// Raw 256-bit key from a secret manager/KMS.
    RawKey(AeadKey),
}

impl std::fmt::Debug for EncryptionKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EncryptionKey::Passphrase(_) => f.write_str("EncryptionKey::Passphrase(<redacted>)"),
            EncryptionKey::RawKey(_) => f.write_str("EncryptionKey::RawKey(<redacted>)"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct DatabaseConfig {
    /// Buffer pool capacity in pages (8192 bytes each).
    pub buffer_pool_pages: usize,
    /// Encryption at rest (data pages + WAL). None = plaintext.
    pub encryption: Option<EncryptionKey>,
    /// Argon2id parameters for deriving the key of a *new* encrypted
    /// database (existing databases use their stored parameters).
    pub encryption_kdf_params: Argon2Params,
    /// Write cap on one record's encoded size in bytes (media
    /// storage). Default [`MAX_RECORD_BYTES`] (256 MiB); must be
    /// 1..=[`HARD_MAX_RECORD_BYTES`] (1 GiB). Existing records above
    /// a lowered cap stay readable.
    pub max_record_bytes: usize,
    /// Compress large WAL Put frames (kind 7) when it shrinks them.
    /// Default true; `VAZI_WAL_COMPRESSION=off` disables via
    /// [`DatabaseConfig::wal_compression_from_env`]. Replay accepts
    /// compressed frames regardless of this setting.
    pub wal_compression: bool,
}

impl Default for DatabaseConfig {
    fn default() -> Self {
        Self {
            buffer_pool_pages: 1024,
            encryption: None,
            encryption_kdf_params: Argon2Params::default(),
            max_record_bytes: MAX_RECORD_BYTES,
            wal_compression: true,
        }
    }
}

impl DatabaseConfig {
    /// Encryption from the environment: `VAZI_ENCRYPTION_PASSPHRASE`
    /// or `VAZI_ENCRYPTION_KEY_HEX` (64 hex chars). Used by the server
    /// and CLI so every entry point opens an encrypted database the
    /// same way. `Ok(None)` only when neither is set (plaintext,
    /// documented default). A variable that IS set but invalid
    /// (empty passphrase, malformed/short hex key) is an explicit
    /// error — never a silent fall-back to plaintext, which would
    /// quietly create/open an unencrypted database the operator
    /// believed was encrypted.
    pub fn encryption_from_env() -> Result<Option<EncryptionKey>> {
        Self::parse_encryption_env(
            std::env::var("VAZI_ENCRYPTION_PASSPHRASE").ok().as_deref(),
            std::env::var("VAZI_ENCRYPTION_KEY_HEX").ok().as_deref(),
        )
    }

    /// Pure parser behind [`DatabaseConfig::encryption_from_env`]
    /// (unit-testable without touching process env).
    pub fn parse_encryption_env(
        passphrase: Option<&str>,
        key_hex: Option<&str>,
    ) -> Result<Option<EncryptionKey>> {
        if let Some(pass) = passphrase {
            if pass.is_empty() {
                return Err(VaziError::invalid(
                    "VAZI_ENCRYPTION_PASSPHRASE is set but empty; unset it for plaintext or set a real passphrase",
                ));
            }
            return Ok(Some(EncryptionKey::Passphrase(pass.to_string())));
        }
        if let Some(hex) = key_hex {
            if hex.trim().is_empty() {
                return Err(VaziError::invalid(
                    "VAZI_ENCRYPTION_KEY_HEX is set but empty; unset it for plaintext or set a 64-hex-char key",
                ));
            }
            let key = vazi_crypto::key_from_hex(hex).map_err(|e| {
                VaziError::invalid(format!(
                    "VAZI_ENCRYPTION_KEY_HEX is set but invalid ({}); refusing to fall back to plaintext",
                    e.message
                ))
            })?;
            return Ok(Some(EncryptionKey::RawKey(key)));
        }
        Ok(None)
    }

    /// Record-size write cap from `VAZI_MAX_RECORD_BYTES` (bytes),
    /// or the 256 MiB default when unset. An invalid or
    /// out-of-range value is an error, never silently ignored —
    /// a typo must not quietly shrink or unbound media storage.
    pub fn max_record_bytes_from_env() -> Result<usize> {
        Self::parse_max_record_bytes(std::env::var("VAZI_MAX_RECORD_BYTES").ok().as_deref())
    }

    pub fn parse_max_record_bytes(value: Option<&str>) -> Result<usize> {
        let Some(value) = value.map(str::trim).filter(|v| !v.is_empty()) else {
            return Ok(MAX_RECORD_BYTES);
        };
        let parsed: usize = value.parse().map_err(|_| {
            VaziError::invalid(format!(
                "VAZI_MAX_RECORD_BYTES must be a byte count, got {value:?}"
            ))
        })?;
        Self::validate_max_record_bytes(parsed)
    }

    /// WAL frame compression from `VAZI_WAL_COMPRESSION`
    /// (`off`/`false`/`0`/`no` disables; anything else, including
    /// unset, keeps the default on).
    /// Buffer pool capacity from `VAZI_BUFFER_POOL_PAGES` (default
    /// 1024 pages = 8 MiB since lazy versions made the pool the
    /// payload cache; Phase 2 made it tunable).
    /// Invalid/out-of-range values fall back to the default.
    pub fn buffer_pool_pages_from_env() -> usize {
        std::env::var("VAZI_BUFFER_POOL_PAGES")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|n| (16..=1_048_576).contains(n))
            .unwrap_or(1024)
    }

    pub fn wal_compression_from_env() -> bool {
        !matches!(
            std::env::var("VAZI_WAL_COMPRESSION")
                .map(|v| v.trim().to_ascii_lowercase())
                .as_deref(),
            Ok("off") | Ok("false") | Ok("0") | Ok("no")
        )
    }

    pub fn validate_max_record_bytes(value: usize) -> Result<usize> {
        if value == 0 || value > HARD_MAX_RECORD_BYTES {
            return Err(VaziError::invalid(format!(
                "max_record_bytes must be 1..={HARD_MAX_RECORD_BYTES}, got {value}"
            )));
        }
        Ok(value)
    }
}

/// True if `<dir>/data.vazi` is an encrypted-at-rest database.
pub fn is_encrypted(dir: &Path) -> bool {
    read_enc_header(&dir.join("data.vazi"))
        .map(|h| h.is_some())
        .unwrap_or(false)
}

#[derive(Debug, Clone, Copy, Default)]
pub struct VacuumStats {
    pub pages_before: u64,
    pub pages_after: u64,
    pub records: usize,
    pub free_pages: usize,
    pub bytes_before: u64,
    pub bytes_after: u64,
}

/// A validated on-disk index image loaded from Index pages.
#[derive(Debug, Clone)]
pub struct PersistedIndex {
    pub entries: Vec<(Vec<u8>, Vec<u64>)>,
    pub stamp: u64,
    pub pages: usize,
}

#[derive(Debug, Clone, Copy)]
struct IndexPageInfo {
    index_id: u64,
    stamp: u64,
    level: u32,
    is_root: bool,
}

enum StagedOp {
    /// Encoded record bytes: encoded once in `put`/`update`, shared
    /// by the WAL frame and heap apply — no record clone, no
    /// re-encode at commit (matters at 128 MiB).
    Put {
        record_id: RecordId,
        encoded: Vec<u8>,
    },
    Delete {
        record_id: RecordId,
    },
}

pub struct Database {
    /// Multi-process data-directory lock (see `dir_lock`): held for
    /// the life of this handle; a second *process* opening the same
    /// directory fails with the holder pid instead of corrupting it.
    _dir_lock: DataDirLock,
    dir: PathBuf,
    pool: BufferPool,
    wal: WalWriter,
    /// RecordId -> (page, slot)
    index: HashMap<RecordId, (PageId, u16)>,
    heap_pages: Vec<PageId>,
    free_pages: Vec<PageId>,
    /// Mirror of `free_pages` for O(1) membership: freeing a
    /// 16k-page overflow chain must not be O(n^2) list scans.
    free_page_set: HashSet<PageId>,
    /// Configured record-size write cap (see DatabaseConfig).
    max_record_bytes: usize,
    /// index_id -> its Index pages
    index_pages: HashMap<u64, Vec<PageId>>,
    index_info: HashMap<PageId, IndexPageInfo>,
    /// Index pages quarantined at open for checksum corruption.
    corrupt_index_pages: Vec<PageId>,
    generation: u64,
    /// Dual meta: sequence of the last meta persist whose
    /// alternate copy is durable, the alternate copy's page, and
    /// how this open resolved the two copies.
    meta_sequence: u64,
    alt_meta_page: Option<PageId>,
    meta_recovered_from_alt: bool,
    meta_heal_error: Option<String>,
    next_record_id: u64,
    next_txn_id: u64,
    txns: HashMap<TxnId, Vec<StagedOp>>,
    checkpoint_lsn: u64,
    /// Cold-tier segment store (see `tiered`): records demoted out
    /// of the heap into compressed segments. Empty (and file-free)
    /// until the first demotion.
    cold: ColdStore,
    /// While true, cold-manifest removals are in-memory only and the
    /// caller persists once at a safe point (WAL replay
    /// reconciliation, vacuum generation swap, promotion flush).
    cold_deferred: bool,
    /// Point reads (`get`) promote cold records back to the heap.
    /// Bulk `scan` never promotes (it is the engine's load path).
    promote_on_access: bool,
    /// Record-level access recency for tier classification.
    access: AccessTracker,
    /// Committed ops whose heap apply failed after the WAL Commit
    /// frame was already fsynced (disk full while allocating /
    /// writing heap pages). The commit is durable in the WAL and
    /// replays whole on reopen; in this process the ops are retried
    /// before the next commit/checkpoint/flush (and best-effort on
    /// reads) so they land once space is freed. Checkpoint must
    /// never truncate the WAL while this is non-empty.
    pending_apply: Vec<StagedOp>,
    /// Set when WAL recovery stopped at corruption (see
    /// `vazi_wal::ReplaySummary`): what was discarded and whether
    /// committed work after the corrupt frame was unreachable.
    /// `None` on a clean or plain torn-tail recovery.
    wal_corruption_warning: Option<String>,
}

/// fsync a directory so a rename inside it is durable (Unix; a
/// no-op elsewhere, where std cannot open directories portably).
pub fn sync_dir(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        std::fs::File::open(dir)
            .and_then(|f| f.sync_all())
            .map_err(|e| vazi_wal::io_context("syncing data directory", e))?;
    }
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

/// Rewrite `data.vazi` from one key to another (encrypt / decrypt /
/// rotate-key), crash-safely: the new file is written to a temp
/// file, fsynced, and fully verified (every page re-read and
/// authenticated under the *new* key) before an atomic rename over
/// the old file, followed by a directory fsync. A crash at any
/// point before the rename leaves the old file — and the old key —
/// fully valid; the temp file is ignored/removed by the next
/// conversion. The caller must hold the data-directory lock and
/// have checkpointed first (so the WAL carries no frames the new
/// key could not read).
fn convert_data_file(
    dir: &Path,
    from_key: Option<AeadKey>,
    to_key: Option<AeadKey>,
    to_header: Option<EncHeader>,
) -> Result<u64> {
    let data_path = dir.join("data.vazi");
    let tmp_path = dir.join("data.vazi.convert.tmp");
    let _ = std::fs::remove_file(&tmp_path);
    let result = (|| -> Result<u64> {
        let mut src = PageManager::open_with_key(&data_path, from_key, None)?;
        let mut dst = PageManager::open_with_key(&tmp_path, to_key.clone(), to_header)?;
        let pages = src.page_count();
        for pid in 0..pages {
            let id = PageId(pid);
            let img = src.read_page_unverified(id)?;
            let allocated = dst.allocate_page()?;
            debug_assert_eq!(allocated, id);
            if !page::is_zero_page(&img) {
                dst.write_page(id, &img)?;
            }
        }
        dst.sync()?;
        drop(dst);
        drop(src);
        // Verify the temp file end-to-end under the new key before
        // it becomes the database: header key-check plus every page
        // AEAD-opened and checksum-verified.
        let mut check = PageManager::open_with_key(&tmp_path, to_key, None)?;
        if check.page_count() != pages {
            return Err(VaziError::corrupt(format!(
                "converted data file has {} pages, expected {pages}",
                check.page_count()
            )));
        }
        for pid in 0..pages {
            check.read_page(PageId(pid))?;
        }
        drop(check);
        std::fs::rename(&tmp_path, &data_path)
            .map_err(|e| vazi_wal::io_context("installing converted data file", e))?;
        sync_dir(dir)?;
        Ok(pages)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp_path);
    }
    result
}

/// Replace `wal.log` with a fresh empty WAL for `key` (header only
/// when encrypted), via temp file + fsync + atomic rename. Only
/// valid right after a checkpoint, when the WAL holds no frames.
fn reset_wal_file(dir: &Path, key: Option<&AeadKey>) -> Result<()> {
    let wal_path = dir.join("wal.log");
    let tmp_path = dir.join("wal.log.convert.tmp");
    let _ = std::fs::remove_file(&tmp_path);
    let result = (|| -> Result<()> {
        {
            let mut tmp = std::fs::File::create(&tmp_path)
                .map_err(|e| vazi_wal::io_context("creating fresh WAL file", e))?;
            if key.is_some() {
                use std::io::Write as _;
                tmp.write_all(vazi_wal::ENC_WAL_HEADER)
                    .map_err(|e| vazi_wal::io_context("writing fresh WAL header", e))?;
            }
            tmp.sync_all()
                .map_err(|e| vazi_wal::io_context("syncing fresh WAL file", e))?;
        }
        std::fs::rename(&tmp_path, &wal_path)
            .map_err(|e| vazi_wal::io_context("installing fresh WAL file", e))?;
        sync_dir(dir)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp_path);
    }
    result
}

/// Resolve an [`EncryptionKey`] to the concrete AEAD key for an
/// existing encrypted data file (passphrases derive via the stored
/// salt/params) and verify it against the header key-check. Pure
/// read: a wrong key fails here before anything is modified.
fn resolve_existing_key(dir: &Path, encryption: &EncryptionKey) -> Result<AeadKey> {
    let header = read_enc_header(&dir.join("data.vazi"))?
        .ok_or_else(|| VaziError::invalid("database is not encrypted"))?;
    let key = match encryption {
        EncryptionKey::RawKey(key) => key.clone(),
        EncryptionKey::Passphrase(pass) => {
            vazi_crypto::derive_key(pass, &header.salt, header.params)?
        }
    };
    header.verify_key(&key)?;
    Ok(key)
}

/// Fresh (key, header) pair for writing an encrypted data file:
/// new random salt every time, so passphrase rotation re-salts even
/// when the passphrase itself is unchanged.
fn fresh_key_and_header(encryption: &EncryptionKey) -> Result<(AeadKey, EncHeader)> {
    let salt = vazi_crypto::random_bytes(16)?;
    let params = Argon2Params::default();
    let key = match encryption {
        EncryptionKey::RawKey(key) => key.clone(),
        EncryptionKey::Passphrase(pass) => vazi_crypto::derive_key(pass, &salt, params)?,
    };
    Ok((key, EncHeader::new(salt, params)))
}

/// Read and verify one meta copy. Returns the parsed copy, or the
/// reason it is unusable (zero page, checksum/AEAD failure, wrong
/// type, missing dual-meta marker when `require_marker` — the
/// alternate copy must carry the marker; the primary may be a
/// legacy single-meta page without one).
fn read_meta_candidate(
    pool: &mut BufferPool,
    page_id: PageId,
    require_marker: bool,
) -> (Option<MetaCopy>, Option<String>) {
    let img = match pool.fetch_unverified(page_id) {
        Ok(img) => img,
        Err(e) => return (None, Some(e.message)),
    };
    if page::is_zero_page(&img) {
        return (None, Some(format!("page {} is a zero page", page_id.0)));
    }
    if let Err(e) = page::verify(&img, page_id) {
        return (None, Some(e.message));
    }
    if !matches!(page::page_type(&img), Ok(PageType::Meta)) {
        return (None, Some(format!("page {} is not a meta page", page_id.0)));
    }
    let has_marker = page::has_dual_meta_marker(&img);
    if require_marker && !has_marker {
        return (
            None,
            Some(format!(
                "page {}: meta page without dual-meta marker",
                page_id.0
            )),
        );
    }
    (
        Some(MetaCopy {
            page_id,
            sequence: read_u64(&img, META_SEQUENCE),
            alt_page: read_u64(&img, META_ALT_PAGE),
            has_marker,
            next_record_id: read_u64(&img, META_NEXT_RECORD),
            next_txn_id: read_u64(&img, META_NEXT_TXN),
            checkpoint_lsn: read_u64(&img, META_CHECKPOINT_LSN),
            generation: read_u64(&img, META_GENERATION),
        }),
        None,
    )
}

/// Fresh database whose first meta flush tore (disk full during
/// creation): every page is zero, so no checkpointed data exists
/// and the meta copies can be reinitialized (WAL replay then
/// restores any committed work). A zero/corrupt meta over nonzero
/// pages with no healthy alternate copy is real corruption.
fn all_pages_zero(pool: &mut BufferPool) -> bool {
    for pid in 0..pool.page_count() {
        match pool.fetch_unverified(PageId(pid)) {
            Ok(img) if page::is_zero_page(&img) => {}
            _ => return false,
        }
    }
    true
}

impl Database {
    pub fn open(dir: &Path) -> Result<Self> {
        Self::open_with_config(dir, DatabaseConfig::default())
    }

    pub fn open_with_config(dir: &Path, config: DatabaseConfig) -> Result<Self> {
        let max_record_bytes = DatabaseConfig::validate_max_record_bytes(config.max_record_bytes)?;
        // Track creation so the data directory can be fsynced once
        // the database files exist (a created file whose directory
        // entry was never synced can vanish in a power loss even
        // though its contents were fsynced).
        let dir_existed = dir.exists();
        let files_existed = dir.join("data.vazi").exists() && dir.join("wal.log").exists();
        std::fs::create_dir_all(dir)?;
        // One process per data directory (see dir_lock). Acquired
        // before touching any file; released when the last handle
        // in this process drops, or by the kernel on process death.
        let dir_lock = DataDirLock::acquire(dir)?;
        let legacy_files_existed = ["data", "users", "tokens"]
            .iter()
            .any(|name| dir.join(format!("{name}.evora")).exists());
        vazi_core::migrate_legacy_data_files_checked(dir)?;
        if legacy_files_existed {
            // The legacy rename(s) above must be durable before
            // anything else relies on the new names.
            sync_dir(dir)?;
        }
        let data_path = dir.join("data.vazi");
        let wal_path = dir.join("wal.log");

        // Resolve encryption: existing header wins for salt/params;
        // a fresh encrypted database gets a new random salt.
        let (key, new_header): (Option<AeadKey>, Option<EncHeader>) = match &config.encryption {
            None => (None, None),
            Some(EncryptionKey::RawKey(key)) => {
                let fresh = read_enc_header(&data_path)?.is_none()
                    && std::fs::metadata(&data_path).map(|m| m.len()).unwrap_or(0) == 0;
                let header = if fresh {
                    Some(EncHeader::new(
                        vazi_crypto::random_bytes(16)?,
                        config.encryption_kdf_params,
                    ))
                } else {
                    None
                };
                (Some(key.clone()), header)
            }
            Some(EncryptionKey::Passphrase(passphrase)) => match read_enc_header(&data_path)? {
                Some(header) => {
                    let key = vazi_crypto::derive_key(passphrase, &header.salt, header.params)?;
                    (Some(key), None)
                }
                None => {
                    let salt = vazi_crypto::random_bytes(16)?;
                    let key =
                        vazi_crypto::derive_key(passphrase, &salt, config.encryption_kdf_params)?;
                    (
                        Some(key),
                        Some(EncHeader::new(salt, config.encryption_kdf_params)),
                    )
                }
            },
        };
        // Streaming recovery, pass 1: scan the WAL frame by frame
        // collecting only the summary and the committed-transaction
        // set. Recovery memory no longer grows with WAL size (the
        // old path read the whole file and materialised every
        // decoded entry before applying any of them). Pass 2 below
        // re-scans and applies committed ops one at a time.
        let mut commit_tracker = CommitTracker::new();
        let replayed = replay_each_with_key(&wal_path, key.as_ref(), &mut |entry| {
            commit_tracker.observe(&entry);
        })?;
        // Corruption is not a routine torn tail: say so loudly and
        // keep the warning on the handle for callers to surface.
        // Recovery still proceeds with the valid prefix (refusing
        // to open would strand the recoverable committed work),
        // but discarded bytes are never silent.
        let wal_corruption_warning = replayed.corruption_offset.map(|offset| {
            let msg = format!(
                "WAL corruption at offset {offset}: discarding {} byte(s) from there{}; \
                 committed transactions after that point could not be recovered — \
                 restore from backup if data is missing",
                replayed.discarded_bytes,
                if replayed.mid_file_corruption {
                    " (mid-file: later frames exist but are unreachable)"
                } else {
                    ""
                }
            );
            eprintln!("vazi: WARNING: {msg}");
            msg
        });
        let pm = PageManager::open_with_key(&data_path, key.clone(), new_header)?;
        let mut pool = BufferPool::new(pm, config.buffer_pool_pages);

        let mut next_record_id: u64 = 1;
        let mut next_txn_id: u64 = 1;
        let mut checkpoint_lsn: u64 = 0;
        let mut generation: u64 = 0;
        let mut heap_pages: Vec<PageId> = Vec::new();
        let mut free_pages: Vec<PageId> = Vec::new();
        let mut index_pages: HashMap<u64, Vec<PageId>> = HashMap::new();
        let mut index_info: HashMap<PageId, IndexPageInfo> = HashMap::new();
        let mut corrupt_index_pages: Vec<PageId> = Vec::new();
        let mut index: HashMap<RecordId, (PageId, u16)> = HashMap::new();
        // Overflow stubs found during scan, validated after the scan
        // (chains may live on later pages).
        let mut stubs: Vec<(RecordId, u64, PageId, u32)> = Vec::new();

        // Dual-meta resolution (see module docs): pick the valid
        // copy with the highest sequence; heal/upgrade afterwards
        // if a copy is missing, corrupt, or stale.
        let meta_sequence: u64;
        let alt_meta_page: Option<PageId>;
        let mut meta_recovered_from_alt = false;
        let mut meta_needs_heal = false;
        if pool.page_count() == 0 {
            // Fresh database: primary page 0 + alternate page 1,
            // alternate written (and synced) before the primary.
            let meta_id = pool.allocate_page()?;
            debug_assert_eq!(meta_id, PageId(0));
            let alt_id = pool.allocate_page()?;
            alt_meta_page = Some(alt_id);
            meta_sequence = 1;
            pool.write(
                alt_id,
                build_meta_image(
                    alt_id,
                    next_record_id,
                    next_txn_id,
                    checkpoint_lsn,
                    generation,
                    meta_sequence,
                    alt_id.0,
                ),
            )?;
            pool.flush_page(alt_id)?;
            pool.sync()?;
            pool.write(
                PageId(0),
                build_meta_image(
                    PageId(0),
                    next_record_id,
                    next_txn_id,
                    checkpoint_lsn,
                    generation,
                    meta_sequence,
                    alt_id.0,
                ),
            )?;
            pool.flush_all()?;
        } else {
            let (primary, primary_err) = read_meta_candidate(&mut pool, PageId(0), false);
            let pointed_alt = primary
                .as_ref()
                .map(|m| m.alt_page)
                .filter(|&a| a != 0 && a < pool.page_count())
                .map(PageId);
            let (mut alt, mut alt_err) = match pointed_alt {
                Some(alt_id) => read_meta_candidate(&mut pool, alt_id, true),
                None => (None, None),
            };
            // The primary is unreadable (so its alt pointer is
            // lost), or it claims dual-meta but the pointed copy
            // is unusable: scan for alternate copies by marker.
            let primary_claims_dual = primary.as_ref().map(|m| m.has_marker).unwrap_or(false);
            if primary.is_none() || (primary_claims_dual && alt.is_none()) {
                for pid in 1..pool.page_count() {
                    if pointed_alt == Some(PageId(pid)) {
                        continue;
                    }
                    let (candidate, _) = read_meta_candidate(&mut pool, PageId(pid), true);
                    if let Some(candidate) = candidate {
                        if alt.map(|a| candidate.sequence > a.sequence).unwrap_or(true) {
                            alt = Some(candidate);
                            alt_err = None;
                        }
                    }
                }
            }
            match (primary, alt) {
                (Some(p), Some(a)) => {
                    if a.sequence > p.sequence {
                        meta_recovered_from_alt = true;
                        meta_needs_heal = true;
                        meta_sequence = a.sequence;
                        next_record_id = a.next_record_id.max(1);
                        next_txn_id = a.next_txn_id.max(1);
                        checkpoint_lsn = a.checkpoint_lsn;
                        generation = a.generation;
                    } else {
                        meta_needs_heal = p.sequence != a.sequence || !p.same_fields(&a);
                        meta_sequence = p.sequence;
                        next_record_id = p.next_record_id.max(1);
                        next_txn_id = p.next_txn_id.max(1);
                        checkpoint_lsn = p.checkpoint_lsn;
                        generation = p.generation;
                    }
                    alt_meta_page = Some(a.page_id);
                }
                (Some(p), None) => {
                    // Legacy single-meta database, or the alternate
                    // copy is corrupt/missing: open from the primary
                    // and upgrade/heal after the scan + WAL replay.
                    meta_needs_heal = true;
                    meta_sequence = p.sequence;
                    next_record_id = p.next_record_id.max(1);
                    next_txn_id = p.next_txn_id.max(1);
                    checkpoint_lsn = p.checkpoint_lsn;
                    generation = p.generation;
                    // Keep a corrupt pointed page as the alternate
                    // slot so the heal overwrites it in place.
                    alt_meta_page = pointed_alt;
                }
                (None, Some(a)) => {
                    meta_recovered_from_alt = true;
                    meta_needs_heal = true;
                    meta_sequence = a.sequence;
                    next_record_id = a.next_record_id.max(1);
                    next_txn_id = a.next_txn_id.max(1);
                    checkpoint_lsn = a.checkpoint_lsn;
                    generation = a.generation;
                    alt_meta_page = Some(a.page_id);
                }
                (None, None) => {
                    if !all_pages_zero(&mut pool) {
                        return Err(VaziError::corrupt(format!(
                            "both meta copies are corrupt/unreadable (primary: {};                              alternate: {}); refusing to open — restore from backup",
                            primary_err.unwrap_or_else(|| "missing".to_string()),
                            alt_err.unwrap_or_else(|| "missing".to_string()),
                        )));
                    }
                    // Fresh database whose first meta flush tore:
                    // every page is zero, no checkpointed data can
                    // exist; reinitialize both copies (WAL replay
                    // below restores any committed work).
                    let alt_id = if pool.page_count() >= 2 {
                        PageId(1)
                    } else {
                        pool.allocate_page()?
                    };
                    alt_meta_page = Some(alt_id);
                    meta_sequence = 1;
                    pool.write(
                        alt_id,
                        build_meta_image(
                            alt_id,
                            next_record_id,
                            next_txn_id,
                            checkpoint_lsn,
                            generation,
                            meta_sequence,
                            alt_id.0,
                        ),
                    )?;
                    pool.flush_page(alt_id)?;
                    pool.sync()?;
                    pool.write(
                        PageId(0),
                        build_meta_image(
                            PageId(0),
                            next_record_id,
                            next_txn_id,
                            checkpoint_lsn,
                            generation,
                            meta_sequence,
                            alt_id.0,
                        ),
                    )?;
                    pool.flush_all()?;
                    // Remaining zero pages are classified free by
                    // the scan below.
                }
            }
        }
        {
            for pid in 1..pool.page_count() {
                let page_id = PageId(pid);
                if alt_meta_page == Some(page_id) {
                    continue; // alternate meta copy, resolved above
                }
                let img = match pool.fetch(page_id) {
                    Ok(img) => {
                        pool.unpin(page_id);
                        img
                    }
                    Err(e) if e.code == ErrorCode::PageCorrupt => {
                        // Derived index pages may be quarantined and
                        // rebuilt; anything else aborts the open.
                        let raw = match pool.fetch_unverified(page_id) {
                            Ok(raw) => raw,
                            Err(_) => return Err(e),
                        };
                        // A corrupt stale alternate meta copy (not
                        // the resolved one) is reclaimable: the
                        // resolved copy already proved the meta.
                        if matches!(page::page_type(&raw), Ok(PageType::Meta))
                            && page::has_dual_meta_marker(&raw)
                        {
                            free_pages.push(page_id);
                            pool.invalidate(page_id);
                            continue;
                        }
                        if !page::is_zero_page(&raw)
                            && matches!(page::page_type(&raw), Ok(PageType::Index))
                        {
                            corrupt_index_pages.push(page_id);
                            free_pages.push(page_id);
                            pool.invalidate(page_id);
                            continue;
                        }
                        return Err(e);
                    }
                    Err(e) => return Err(e),
                };
                if page::is_zero_page(&img) {
                    free_pages.push(page_id);
                    continue;
                }
                match page::page_type(&img)? {
                    PageType::Heap => {
                        if page::page_generation(&img) != generation {
                            free_pages.push(page_id); // dead vacuum generation
                            continue;
                        }
                        heap_pages.push(page_id);
                        for (slot, payload) in page::live_records(&img) {
                            if payload.len() < 8 {
                                return Err(VaziError::corrupt(format!(
                                    "page {pid} slot {slot}: payload too short"
                                )));
                            }
                            let rid =
                                RecordId(u64::from_le_bytes(payload[0..8].try_into().unwrap()));
                            if is_overflow_stub(&payload) {
                                let (total, first, crc) = parse_stub(&payload)?;
                                stubs.push((rid, total, first, crc));
                            } else {
                                decode_record(&payload[8..])?;
                            }
                            index.insert(rid, (page_id, slot));
                            next_record_id = next_record_id.max(rid.0 + 1);
                        }
                    }
                    PageType::Overflow => {
                        if page::page_generation(&img) != generation {
                            free_pages.push(page_id);
                        }
                        // Current-generation overflow pages are reached
                        // through stubs; unreferenced ones (crash after
                        // free-marking was lost) are reclaimed by vacuum.
                    }
                    PageType::Index => {
                        let info = parse_index_header(&img);
                        index_pages.entry(info.index_id).or_default().push(page_id);
                        index_info.insert(page_id, info);
                    }
                    PageType::Free => free_pages.push(page_id),
                    PageType::Meta => {
                        // A stale alternate copy left by a crash
                        // during heal/relocation: reclaimable.
                        // A marker-less meta page is not ours.
                        if page::has_dual_meta_marker(&img) {
                            free_pages.push(page_id);
                        } else {
                            return Err(VaziError::corrupt(format!(
                                "page {pid}: unexpected meta page in scan"
                            )));
                        }
                    }
                }
            }
        }

        next_record_id = next_record_id.max(replayed.max_record_id + 1);
        next_txn_id = next_txn_id.max(replayed.max_txn + 1);

        let cold_key = key.clone();
        let mut wal = WalWriter::open_with_key(
            &wal_path,
            replayed.max_lsn.max(checkpoint_lsn),
            replayed.valid_len,
            key,
        )?;
        wal.set_compression_enabled(config.wal_compression);
        let cold = ColdStore::open(dir, cold_key.clone())?;
        // Record ids must never be reused, including cold-only ids.
        for rid in cold.record_ids() {
            next_record_id = next_record_id.max(rid.0 + 1);
        }

        let free_page_set: HashSet<PageId> = free_pages.iter().copied().collect();
        let mut db = Self {
            _dir_lock: dir_lock,
            dir: dir.to_path_buf(),
            pool,
            wal,
            index,
            heap_pages,
            free_pages,
            free_page_set,
            max_record_bytes,
            index_pages,
            index_info,
            corrupt_index_pages,
            generation,
            meta_sequence,
            alt_meta_page,
            meta_recovered_from_alt,
            meta_heal_error: None,
            next_record_id,
            next_txn_id,
            txns: HashMap::new(),
            checkpoint_lsn,
            cold,
            cold_deferred: true, // until WAL replay reconciliation below
            promote_on_access: true,
            access: AccessTracker::default(),
            pending_apply: Vec::new(),
            wal_corruption_warning,
        };

        // Validate overflow chains now that the pool is usable. A stub
        // whose chain is missing/corrupt is real data corruption —
        // unless a committed WAL op for that record is about to replay
        // and rewrite it (crash between overflow writeback and heap
        // writeback), in which case replay below fixes it.
        // Pass 2 (streaming): apply committed ops one frame at a
        // time, collecting the rewritten record ids the stub
        // validation and cold reconciliation below need. Applying
        // before stub validation is safe: a rewritten record's old
        // stub is skipped via wal_rewrites, and untouched stubs
        // still validate against their original chains.
        let mut wal_rewrites: HashSet<RecordId> = HashSet::new();
        let mut apply_error: Option<VaziError> = None;
        {
            let committed = &commit_tracker;
            let rewrites = &mut wal_rewrites;
            let err_slot = &mut apply_error;
            let db_ref = &mut db;
            replay_each_with_key(&wal_path, cold_key.as_ref(), &mut |entry| {
                // Position matters: only ops inside an incarnation
                // a Commit frame closes apply (not ops after a
                // Commit/Abort for the same txn id).
                if err_slot.is_some() || !committed.is_committed_op(&entry) {
                    return;
                }
                let applied = match &entry.op {
                    WalOp::Put { record_id, record } => {
                        rewrites.insert(*record_id);
                        db_ref.apply_put(*record_id, record)
                    }
                    WalOp::Delete { record_id } => {
                        rewrites.insert(*record_id);
                        db_ref.apply_delete(*record_id)
                    }
                    _ => Ok(()),
                };
                if let Err(e) = applied {
                    *err_slot = Some(e);
                }
            })?;
        }
        if let Some(e) = apply_error {
            return Err(e);
        }
        for (rid, total, first, crc) in stubs {
            if wal_rewrites.contains(&rid) {
                continue;
            }
            let bytes = db.read_overflow_chain(first, total)?;
            if crc32(&bytes) != crc {
                return Err(VaziError::corrupt(format!(
                    "record {}: overflow chain CRC mismatch",
                    rid.0
                )));
            }
            decode_record(&bytes)?;
        }

        // Cold-tier reconciliation: a cold entry that is also in the
        // heap (crash mid-demotion/promotion) or was rewritten by WAL
        // replay (crash after a committed update/delete of a cold
        // record, before its manifest removal landed) is stale — the
        // heap/WAL state wins. Dropping it here is what prevents a
        // deleted cold record from resurrecting after restart.
        let stale_cold: Vec<RecordId> = db
            .cold
            .record_ids()
            .into_iter()
            .filter(|rid| db.index.contains_key(rid) || wal_rewrites.contains(rid))
            .collect();
        db.cold.remove_many(&stale_cold, false)?;
        db.cold.flush_manifest()?;
        db.cold_deferred = false;
        // Dual-meta heal/upgrade: rewrite both copies from the
        // resolved state (legacy databases gain their alternate
        // copy here; a corrupt/stale copy is repaired). Best
        // effort at open — the healthy copy already proved the
        // database, and failing the open over a full disk would
        // strand readable data; the next checkpoint retries the
        // persist and surfaces the error before truncating the
        // WAL. checkpoint_lsn is unchanged and the WAL is not
        // touched, so replay stays idempotent either way.
        if meta_needs_heal {
            if let Err(e) = db.persist_meta(db.checkpoint_lsn, db.generation) {
                db.meta_heal_error = Some(e.message);
            }
        }
        if !dir_existed || !files_existed {
            // Database files were created by this open: make their
            // directory entries durable.
            sync_dir(dir)?;
        }
        Ok(db)
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }
    pub fn record_count(&self) -> usize {
        self.index.len() + self.cold.len()
    }
    /// WAL write-reduction counters for this handle (see
    /// `vazi_wal::WalStats`): frames, compressed frames, bytes
    /// written/saved, fsyncs.
    pub fn wal_stats(&self) -> WalStats {
        self.wal.stats()
    }
    /// Cold-tier state (see `tiered`).
    pub fn tier_stats(&self) -> TierStats {
        self.cold.stats()
    }
    pub fn is_cold(&self, record_id: RecordId) -> bool {
        self.cold.contains(record_id)
    }
    pub fn cold_record_ids(&self) -> Vec<RecordId> {
        self.cold.record_ids()
    }
    pub fn set_promote_on_access(&mut self, enabled: bool) {
        self.promote_on_access = enabled;
    }
    /// Record an access to a heap/cold record for tier
    /// classification (caller-supplied clock, seconds).
    pub fn record_access(&mut self, record_id: RecordId, now_secs: u64) {
        self.access.record(record_id.0, now_secs);
    }
    pub fn record_tier(&self, record_id: RecordId, policy: &TierPolicy, now_secs: u64) -> Tier {
        if self.cold.contains(record_id) {
            return Tier::Cold;
        }
        policy.classify(self.access.last_access(record_id.0), now_secs)
    }
    /// Configured record-size write cap in bytes.
    pub fn max_record_bytes(&self) -> usize {
        self.max_record_bytes
    }
    pub fn checkpoint_lsn(&self) -> u64 {
        self.checkpoint_lsn
    }
    /// Dual-meta (superblock) state: sequence, alternate copy
    /// page, whether this open recovered from the alternate copy,
    /// and any open-time heal/upgrade error.
    pub fn meta_status(&self) -> MetaStatus {
        MetaStatus {
            sequence: self.meta_sequence,
            alt_page: self.alt_meta_page.map(|p| p.0),
            recovered_from_alt: self.meta_recovered_from_alt,
            heal_error: self.meta_heal_error.clone(),
        }
    }
    /// Torn trailing partial-page bytes truncated during open
    /// recovery (0 = clean data file). Nonzero means a previous
    /// write tore (disk full / kill mid-write), every complete page
    /// CRC-verified, and WAL replay restored the committed work.
    pub fn recovered_torn_bytes(&self) -> u64 {
        self.pool.recovered_torn_bytes()
    }
    /// Committed ops still waiting for heap apply after a disk-full
    /// failure (see `pending_apply`); 0 in normal operation.
    pub fn pending_apply_count(&self) -> usize {
        self.pending_apply.len()
    }
    /// Warning recorded when this open's WAL recovery stopped at
    /// corruption and discarded bytes (see the field docs). `None`
    /// means clean recovery or a plain torn tail.
    pub fn wal_corruption_warning(&self) -> Option<&str> {
        self.wal_corruption_warning.as_deref()
    }
    /// Offline conversion: encrypt an existing plaintext database in
    /// place (Phase B). Checkpoints first (so the WAL is empty), then
    /// rewrites every page sealed into a temp file, verifies it, and
    /// atomically renames it over `data.vazi`; the WAL is reset to a
    /// fresh encrypted (header-only) file. The server must be
    /// stopped — the data-directory lock enforces that against other
    /// processes. Returns page count.
    pub fn encrypt_existing(dir: &Path, encryption: &EncryptionKey) -> Result<u64> {
        let _lock = DataDirLock::acquire_exclusive(dir, "encrypt the database")?;
        if is_encrypted(dir) {
            return Err(VaziError::invalid("database is already encrypted"));
        }
        {
            let mut db = Database::open(dir)?;
            // Cold segments must not stay plaintext under an
            // encrypted database: promote everything to the heap
            // (which the conversion then seals) first.
            db.promote_all_cold()?;
            db.checkpoint()?;
        }
        let (key, header) = fresh_key_and_header(encryption)?;
        let pages = convert_data_file(dir, None, Some(key.clone()), Some(header))?;
        reset_wal_file(dir, Some(&key))?;
        Ok(pages)
    }

    /// Offline conversion back to plaintext (requires the current
    /// passphrase/key; verified before anything is modified). Same
    /// checkpoint + verified atomic-rewrite discipline.
    pub fn decrypt_existing(dir: &Path, encryption: &EncryptionKey) -> Result<u64> {
        let _lock = DataDirLock::acquire_exclusive(dir, "decrypt the database")?;
        if !is_encrypted(dir) {
            return Err(VaziError::invalid("database is not encrypted"));
        }
        // Verify the supplied key first: a wrong key must fail
        // without modifying any file.
        let key = resolve_existing_key(dir, encryption)?;
        let config = DatabaseConfig {
            encryption: Some(encryption.clone()),
            ..DatabaseConfig::default()
        };
        {
            let mut db = Database::open_with_config(dir, config)?;
            db.promote_all_cold()?;
            db.checkpoint()?;
        }
        let pages = convert_data_file(dir, Some(key), None, None)?;
        reset_wal_file(dir, None)?;
        Ok(pages)
    }

    /// Offline encryption key rotation: re-encrypt the data file
    /// (and reset the WAL) from `old` to `new` — passphrase to
    /// passphrase, passphrase to raw key, raw key to passphrase, or
    /// raw to raw. A fresh KDF salt is generated, so even rotating
    /// to the same passphrase produces a new derived key.
    ///
    /// Crash safety: the old key is verified read-only first (a
    /// wrong old key fails without modifying data or WAL), then the
    /// database is checkpointed under the old key (committed work
    /// moves into the data file; the WAL becomes header-only), the
    /// new data file is written to a temp file, fsynced and fully
    /// verified under the new key, and only then atomically renamed
    /// over the old file (directory fsynced). A crash before the
    /// rename leaves the old key fully valid; a crash after it
    /// leaves the new key valid and a header-only WAL either key
    /// could open. Finally the database is reopened under the new
    /// key and its record count checked against the pre-rotation
    /// count before success is returned. The server must be stopped
    /// (enforced by the data-directory lock). Returns page count.
    pub fn rotate_key(dir: &Path, old: &EncryptionKey, new: &EncryptionKey) -> Result<u64> {
        let _lock = DataDirLock::acquire_exclusive(dir, "rotate the encryption key")?;
        if !is_encrypted(dir) {
            return Err(VaziError::invalid(
                "database is not encrypted; use `vazi database encrypt` first (rotation needs an existing key)",
            ));
        }
        // 1. Verify the old key without modifying anything.
        let old_key = resolve_existing_key(dir, old)?;
        // Also authenticate the WAL under the old key (read-only
        // replay) so a mismatched WAL fails before the checkpoint.
        vazi_wal::replay_each_with_key(&dir.join("wal.log"), Some(&old_key), &mut |_| {})?;
        // 2. Checkpoint under the old key: all committed work lands
        //    in the data file, WAL restarts header-only.
        let records_before = {
            let config = DatabaseConfig {
                encryption: Some(old.clone()),
                ..DatabaseConfig::default()
            };
            let mut db = Database::open_with_config(dir, config)?;
            // Cold segments are sealed under the old key; promote to
            // the heap so the conversion re-seals everything under
            // the new key (demotion can re-tier afterwards).
            db.promote_all_cold()?;
            db.checkpoint()?;
            db.record_count()
        };
        // 3. Convert data file to the new key (temp + verify +
        //    atomic rename), then reset the WAL for the new key.
        let (new_key, header) = fresh_key_and_header(new)?;
        let pages = convert_data_file(dir, Some(old_key), Some(new_key.clone()), Some(header))?;
        reset_wal_file(dir, Some(&new_key))?;
        // 4. Reopen under the new key and prove the data survived.
        let config = DatabaseConfig {
            encryption: Some(new.clone()),
            ..DatabaseConfig::default()
        };
        let db = Database::open_with_config(dir, config)?;
        if db.record_count() != records_before {
            return Err(VaziError::corrupt(format!(
                "key rotation verification failed: {} records before, {} after (database is on the new key; restore from backup if this persists)",
                records_before,
                db.record_count()
            )));
        }
        drop(db);
        Ok(pages)
    }

    pub fn is_encrypted(&self) -> bool {
        self.wal.is_encrypted()
    }
    pub fn wal_bytes(&self) -> u64 {
        self.wal.len_bytes()
    }
    pub fn current_lsn(&self) -> u64 {
        self.wal.current_lsn()
    }
    pub fn buffer_pool_stats(&self) -> BufferPoolStats {
        self.pool.stats()
    }
    pub fn page_count(&self) -> u64 {
        self.pool.page_count()
    }
    pub fn data_file_bytes(&self) -> u64 {
        self.pool.page_count() * PAGE_SIZE as u64
    }
    pub fn free_page_count(&self) -> usize {
        self.free_pages.len()
    }
    /// Index pages quarantined at open because their checksum failed.
    pub fn corrupt_index_pages(&self) -> &[PageId] {
        &self.corrupt_index_pages
    }

    // ------------------------------------------------------------------
    // Transactions
    // ------------------------------------------------------------------

    pub fn begin(&mut self) -> Result<TxnId> {
        let txn = TxnId(self.next_txn_id);
        self.next_txn_id += 1;
        self.wal.append(txn, &WalOp::Begin)?;
        self.txns.insert(txn, Vec::new());
        Ok(txn)
    }

    fn staged_mut(&mut self, txn: TxnId) -> Result<&mut Vec<StagedOp>> {
        self.txns.get_mut(&txn).ok_or_else(|| {
            VaziError::new(
                ErrorCode::TxnNotFound,
                format!("transaction {} not active", txn.0),
            )
        })
    }

    /// Write-path size check against the configured cap. Uses the
    /// allocation-free encoded length: checking a 128 MiB media
    /// value must not copy it.
    fn check_record_size(&self, record: &Record) -> Result<usize> {
        let len = encoded_record_len(record);
        if len > self.max_record_bytes {
            return Err(VaziError::new(
                ErrorCode::RecordTooLarge,
                format!(
                    "record of {} bytes exceeds the {}-byte max_record_bytes limit \
                     (raise VAZI_MAX_RECORD_BYTES / max_record_bytes, hard cap {})",
                    len, self.max_record_bytes, HARD_MAX_RECORD_BYTES
                ),
            ));
        }
        Ok(len)
    }

    pub fn put(&mut self, txn: TxnId, record: Record) -> Result<RecordId> {
        self.check_record_size(&record)?;
        if !self.txns.contains_key(&txn) {
            return Err(VaziError::new(
                ErrorCode::TxnNotFound,
                format!("transaction {} not active", txn.0),
            ));
        }
        let record_id = RecordId(self.next_record_id);
        self.next_record_id += 1;
        let encoded = encode_record(&record);
        self.wal.append_put_encoded(txn, record_id, &encoded)?;
        self.staged_mut(txn)?
            .push(StagedOp::Put { record_id, encoded });
        Ok(record_id)
    }

    pub fn update(&mut self, txn: TxnId, record_id: RecordId, record: Record) -> Result<()> {
        self.check_record_size(&record)?;
        // Validate the transaction BEFORE appending to the WAL: an
        // unknown txn used to write a Put frame and only then fail
        // in staged_mut, polluting the WAL with an orphan op.
        if !self.txns.contains_key(&txn) {
            return Err(VaziError::new(
                ErrorCode::TxnNotFound,
                format!("transaction {} not active", txn.0),
            ));
        }
        if !self.exists_visible(txn, record_id) {
            return Err(VaziError::not_found(format!(
                "record {} does not exist",
                record_id.0
            )));
        }
        let encoded = encode_record(&record);
        self.wal.append_put_encoded(txn, record_id, &encoded)?;
        self.staged_mut(txn)?
            .push(StagedOp::Put { record_id, encoded });
        Ok(())
    }

    pub fn delete(&mut self, txn: TxnId, record_id: RecordId) -> Result<()> {
        if !self.txns.contains_key(&txn) {
            return Err(VaziError::new(
                ErrorCode::TxnNotFound,
                format!("transaction {} not active", txn.0),
            ));
        }
        if !self.exists_visible(txn, record_id) {
            return Err(VaziError::not_found(format!(
                "record {} does not exist",
                record_id.0
            )));
        }
        self.wal.append(txn, &WalOp::Delete { record_id })?;
        self.staged_mut(txn)?.push(StagedOp::Delete { record_id });
        Ok(())
    }

    fn exists_visible(&self, txn: TxnId, record_id: RecordId) -> bool {
        if let Some(ops) = self.txns.get(&txn) {
            for op in ops.iter().rev() {
                match op {
                    StagedOp::Put { record_id: id, .. } if *id == record_id => return true,
                    StagedOp::Delete { record_id: id } if *id == record_id => return false,
                    _ => {}
                }
            }
        }
        self.index.contains_key(&record_id) || self.cold.contains(record_id)
    }

    /// Apply committed ops in order. On failure (disk full while
    /// allocating/writing heap pages) the failed op and everything
    /// after it are stashed in `pending_apply` for retry — the WAL
    /// Commit frame is already durable, so the transaction is
    /// whole-or-absent exactly as replay would make it, and a
    /// reopen applies it in full. Apply is idempotent per op
    /// (put replaces, delete removes), so retrying a partially
    /// applied op is safe; overflow pages allocated by a failed
    /// attempt leak until vacuum, never corrupt.
    fn apply_committed(&mut self, ops: Vec<StagedOp>) -> Result<()> {
        let mut iter = ops.into_iter();
        while let Some(op) = iter.next() {
            let result = match &op {
                StagedOp::Put { record_id, encoded } => self.apply_put_encoded(*record_id, encoded),
                StagedOp::Delete { record_id } => self.apply_delete(*record_id),
            };
            if let Err(e) = result {
                let mut pending = vec![op];
                pending.extend(iter);
                // Older pending ops (from an earlier failed commit)
                // must apply first to preserve commit order.
                pending.splice(0..0, std::mem::take(&mut self.pending_apply));
                self.pending_apply = pending;
                return Err(VaziError::new(
                    e.code,
                    format!(
                        "{} (the commit is durable in the WAL and will be applied                          in full after space is freed or the database is reopened;                          prior commits are intact)",
                        e.message
                    ),
                ));
            }
        }
        Ok(())
    }

    /// Retry any committed-but-unapplied ops (disk-full deferral).
    /// Called before commit/checkpoint/flush so ordering and WAL
    /// truncation stay safe; propagates the error while the disk
    /// is still full.
    fn drain_pending_apply(&mut self) -> Result<()> {
        if self.pending_apply.is_empty() {
            return Ok(());
        }
        let ops = std::mem::take(&mut self.pending_apply);
        self.apply_committed(ops)
    }

    pub fn commit(&mut self, txn: TxnId) -> Result<()> {
        if !self.txns.contains_key(&txn) {
            return Err(VaziError::new(
                ErrorCode::TxnNotFound,
                format!("transaction {} not active", txn.0),
            ));
        }
        // Earlier committed ops apply first (commit order). While
        // the disk is still full this fails cleanly and the
        // transaction stays active for retry/abort.
        self.drain_pending_apply()?;
        let ops = self.txns.remove(&txn).unwrap();
        // WAL-first: Commit frame appended and fsynced before any
        // heap apply. If the append/sync fails (disk full), the
        // partial frame was rolled back by the WAL writer and the
        // transaction is restored as active so the caller can
        // retry the commit or abort it — nothing was acknowledged.
        // (If sync failed after the frame bytes landed, a reopen
        // may still replay the commit whole; absent-or-whole.)
        if let Err(e) = self
            .wal
            .append(txn, &WalOp::Commit)
            .and_then(|_| self.wal.sync())
        {
            self.txns.insert(txn, ops);
            return Err(e);
        }
        self.apply_committed(ops)
    }

    /// Group commit: commit several storage transactions with ONE
    /// WAL fsync. All Commit frames are appended, the WAL is synced
    /// once, then every transaction's ops are applied in argument
    /// order. Durability is identical to committing each separately
    /// (no transaction is acknowledged before the sync that covers
    /// its Commit frame); the saving is fsyncs: N committers, 1 sync
    /// (observable via `wal_stats().syncs`). An empty batch is a
    /// no-op with no sync. All transactions must be active and
    /// distinct, validated before anything is appended.
    ///
    /// Honest limit: the MVCC engine above this layer serialises
    /// commits under its lock and materialises one storage
    /// transaction per MVCC commit, so SQL-level concurrent
    /// committers do not yet coalesce into one batch automatically;
    /// this API is the batching primitive for callers that hold
    /// several storage transactions (and SQL commits still benefit
    /// from WAL frame compression).
    pub fn commit_batch(&mut self, txns: &[TxnId]) -> Result<()> {
        if txns.is_empty() {
            return Ok(());
        }
        let mut seen = HashSet::new();
        for txn in txns {
            if !seen.insert(*txn) || !self.txns.contains_key(txn) {
                return Err(VaziError::new(
                    ErrorCode::TxnNotFound,
                    format!("transaction {} not active (or duplicated in batch)", txn.0),
                ));
            }
        }
        self.drain_pending_apply()?;
        let mut batches: Vec<(TxnId, Vec<StagedOp>)> = Vec::with_capacity(txns.len());
        for txn in txns {
            batches.push((*txn, self.txns.remove(txn).unwrap()));
        }
        // Append every Commit frame, then one sync. A disk-full
        // failure rolls the partial frame back in the WAL writer;
        // restore all transactions as active for retry/abort.
        let append_result = (|| -> Result<()> {
            for (txn, _) in &batches {
                self.wal.append(*txn, &WalOp::Commit)?;
            }
            self.wal.sync()
        })();
        if let Err(e) = append_result {
            for (txn, ops) in batches {
                self.txns.insert(txn, ops);
            }
            return Err(e);
        }
        let ops: Vec<StagedOp> = batches.into_iter().flat_map(|(_, ops)| ops).collect();
        self.apply_committed(ops)
    }

    pub fn abort(&mut self, txn: TxnId) -> Result<()> {
        if self.txns.remove(&txn).is_none() {
            return Err(VaziError::new(
                ErrorCode::TxnNotFound,
                format!("transaction {} not active", txn.0),
            ));
        }
        // The transaction is already gone in memory; if the Abort
        // frame cannot be appended (disk full) the error surfaces
        // but replay still discards the uncommitted ops.
        self.wal.append(txn, &WalOp::Abort)?;
        Ok(())
    }

    pub fn insert(&mut self, record: Record) -> Result<RecordId> {
        let txn = self.begin()?;
        match self.put(txn, record) {
            Ok(id) => {
                self.commit(txn)?;
                Ok(id)
            }
            Err(e) => {
                let _ = self.abort(txn);
                Err(e)
            }
        }
    }

    pub fn update_record(&mut self, record_id: RecordId, record: Record) -> Result<()> {
        let txn = self.begin()?;
        match self.update(txn, record_id, record) {
            Ok(()) => self.commit(txn),
            Err(e) => {
                let _ = self.abort(txn);
                Err(e)
            }
        }
    }

    pub fn delete_record(&mut self, record_id: RecordId) -> Result<()> {
        let txn = self.begin()?;
        match self.delete(txn, record_id) {
            Ok(()) => self.commit(txn),
            Err(e) => {
                let _ = self.abort(txn);
                Err(e)
            }
        }
    }

    fn decode_payload(&mut self, payload: &[u8], record_id: RecordId) -> Result<Record> {
        if payload.len() < 8
            || RecordId(u64::from_le_bytes(payload[0..8].try_into().unwrap())) != record_id
        {
            return Err(VaziError::corrupt(format!(
                "record {}: slot payload id mismatch",
                record_id.0
            )));
        }
        if is_overflow_stub(payload) {
            let (total, first, crc) = parse_stub(payload)?;
            let bytes = self.read_overflow_chain(first, total)?;
            if crc32(&bytes) != crc {
                return Err(VaziError::corrupt(format!(
                    "record {}: overflow chain CRC mismatch",
                    record_id.0
                )));
            }
            decode_record(&bytes)
        } else {
            decode_record(&payload[8..])
        }
    }

    /// Encoded record bytes behind a heap slot payload (resolving an
    /// overflow stub), validating the slot's record id and the
    /// overflow CRC exactly as `decode_payload` does.
    fn payload_encoded(&mut self, payload: &[u8], record_id: RecordId) -> Result<Vec<u8>> {
        if payload.len() < 8
            || RecordId(u64::from_le_bytes(payload[0..8].try_into().unwrap())) != record_id
        {
            return Err(VaziError::corrupt(format!(
                "record {}: slot payload id mismatch",
                record_id.0
            )));
        }
        if is_overflow_stub(payload) {
            let (total, first, crc) = parse_stub(payload)?;
            let bytes = self.read_overflow_chain(first, total)?;
            if crc32(&bytes) != crc {
                return Err(VaziError::corrupt(format!(
                    "record {}: overflow chain CRC mismatch",
                    record_id.0
                )));
            }
            Ok(bytes)
        } else {
            Ok(payload[8..].to_vec())
        }
    }

    pub fn get(&mut self, record_id: RecordId) -> Result<Option<Record>> {
        self.get_inner(record_id, self.promote_on_access)
    }

    /// Fetch one record through the buffer pool WITHOUT promoting a
    /// cold-tier record back to the heap (lazy versions): a read
    /// must not turn into a heap write + manifest flush. Explicit
    /// promotion stays available via `promote_records`.
    pub fn fetch_record(&mut self, record_id: RecordId) -> Result<Option<Record>> {
        self.get_inner(record_id, false)
    }

    /// Batch form of [`Database::fetch_record`], in argument order.
    /// Heap records are grouped by page so each buffer-pool page is
    /// pinned once per batch (table scans fetch thousands of rows
    /// from the same pages); cold records fetch individually and
    /// are not promoted.
    pub fn fetch_records(&mut self, record_ids: &[RecordId]) -> Result<Vec<Option<Record>>> {
        let _ = self.drain_pending_apply();
        let mut out: Vec<Option<Record>> = Vec::with_capacity(record_ids.len());
        out.resize_with(record_ids.len(), || None);
        let mut by_page: std::collections::BTreeMap<PageId, Vec<(usize, u16, RecordId)>> =
            std::collections::BTreeMap::new();
        for (i, rid) in record_ids.iter().enumerate() {
            if self.cold.contains(*rid) {
                let encoded = self
                    .cold
                    .fetch(*rid)?
                    .ok_or_else(|| VaziError::corrupt("cold index without segment entry"))?;
                out[i] = Some(decode_record(&encoded)?);
            } else if let Some((page_id, slot)) = self.index.get(rid).copied() {
                by_page.entry(page_id).or_default().push((i, slot, *rid));
            }
        }
        for (page_id, slots) in by_page {
            let payloads: Vec<(usize, RecordId, Option<Vec<u8>>)> =
                self.pool.with_pinned(page_id, |img| {
                    slots
                        .iter()
                        .map(|(i, slot, rid)| {
                            (*i, *rid, page::get_record(img, *slot).map(|p| p.to_vec()))
                        })
                        .collect()
                })?;
            for (i, rid, payload) in payloads {
                match payload {
                    Some(payload) => out[i] = Some(self.decode_payload(&payload, rid)?),
                    None => {
                        return Err(VaziError::corrupt(format!(
                            "record {}: index points at dead slot",
                            rid.0
                        )));
                    }
                }
            }
        }
        Ok(out)
    }

    fn get_inner(&mut self, record_id: RecordId, promote_cold: bool) -> Result<Option<Record>> {
        // Best-effort: land any disk-full-deferred committed ops
        // now that space may have been freed. While still full,
        // prior committed data stays readable.
        let _ = self.drain_pending_apply();
        if self.cold.contains(record_id) {
            // Transparent cold read: decompress (and decrypt) the
            // segment payload. With promotion enabled the record
            // moves back to the heap: heap write + page flush BEFORE
            // the manifest entry is dropped, so a crash cannot lose
            // it (both-copies state reconciles at open).
            let encoded = self
                .cold
                .fetch(record_id)?
                .ok_or_else(|| VaziError::corrupt("cold index without segment entry"))?;
            let record = decode_record(&encoded)?;
            if promote_cold {
                let was_deferred = self.cold_deferred;
                self.cold_deferred = true;
                let result = self.apply_put_encoded(record_id, &encoded);
                self.cold_deferred = was_deferred;
                result?;
                self.pool.flush_all()?;
                self.cold.flush_manifest()?;
                self.cold.note_promotion();
            }
            return Ok(Some(record));
        }
        let (page_id, slot) = match self.index.get(&record_id) {
            Some(loc) => *loc,
            None => return Ok(None),
        };
        let result = self.pool.with_pinned(page_id, |img| {
            page::get_record(img, slot).map(|payload| payload.to_vec())
        })?;
        match result {
            Some(payload) => Ok(Some(self.decode_payload(&payload, record_id)?)),
            None => Err(VaziError::corrupt(format!(
                "record {}: index points at dead slot",
                record_id.0
            ))),
        }
    }

    /// All committed records, ordered by RecordId.
    pub fn scan(&mut self) -> Result<Vec<(RecordId, Record)>> {
        let mut out = Vec::with_capacity(self.index.len());
        self.scan_each(|rid, rec| {
            out.push((rid, rec));
            Ok(())
        })?;
        out.sort_by_key(|(rid, _)| rid.0);
        Ok(out)
    }

    /// Streaming scan (Phase 2): decode and hand over one record at a
    /// time, page by page, instead of materialising every payload and
    /// then every record (the old `scan` peaked at both copies at
    /// once — the engine-open path paid that on every restart).
    /// Order is page order for heap records, then cold-tier records;
    /// callers needing RecordId order sort themselves (as `scan`
    /// does). Cold records are decompressed transparently and not
    /// promoted.
    pub fn scan_each<F: FnMut(RecordId, Record) -> Result<()>>(&mut self, mut f: F) -> Result<()> {
        let _ = self.drain_pending_apply();
        let mut by_page: std::collections::BTreeMap<PageId, Vec<(u16, RecordId)>> =
            std::collections::BTreeMap::new();
        for (rid, (page_id, slot)) in &self.index {
            by_page.entry(*page_id).or_default().push((*slot, *rid));
        }
        for (page_id, mut slots) in by_page {
            slots.sort();
            let img = self.pool.fetch(page_id)?;
            // Decode while the page image is in hand; collect first so
            // the callback cannot observe a half-decoded page on error
            // mid-page any differently than `scan` did.
            let mut decoded: Vec<(RecordId, Record)> = Vec::with_capacity(slots.len());
            let mut result: Result<()> = Ok(());
            for (slot, rid) in slots {
                match page::get_record(&img, slot) {
                    Some(payload) => match self.decode_payload(payload, rid) {
                        Ok(rec) => decoded.push((rid, rec)),
                        Err(e) => {
                            result = Err(e);
                            break;
                        }
                    },
                    None => {
                        result = Err(VaziError::corrupt(format!(
                            "record {}: index points at dead slot",
                            rid.0
                        )));
                        break;
                    }
                }
            }
            self.pool.unpin(page_id);
            result?;
            for (rid, rec) in decoded {
                f(rid, rec)?;
            }
        }
        for rid in self.cold.record_ids() {
            if let Some(encoded) = self.cold.fetch(rid)? {
                f(rid, decode_record(&encoded)?)?;
            }
        }
        Ok(())
    }

    /// Streaming scan over encoded record bytes (lazy versions):
    /// like `scan_each`, but the callback receives the encoded
    /// record (`vazi_types::encode_record` form) so callers can
    /// extract metadata fields without materialising every payload
    /// record. Overflow chains are resolved and CRC-checked; cold
    /// records are decompressed and not promoted.
    pub fn scan_each_encoded<F: FnMut(RecordId, &[u8]) -> Result<()>>(
        &mut self,
        mut f: F,
    ) -> Result<()> {
        let _ = self.drain_pending_apply();
        let mut by_page: std::collections::BTreeMap<PageId, Vec<(u16, RecordId)>> =
            std::collections::BTreeMap::new();
        for (rid, (page_id, slot)) in &self.index {
            by_page.entry(*page_id).or_default().push((*slot, *rid));
        }
        for (page_id, mut slots) in by_page {
            slots.sort();
            // Non-overflow records are handed to the callback as a
            // slice of the pinned page image (no payload copy);
            // overflow stubs are collected and resolved after unpin.
            let mut stubs: Vec<(RecordId, Vec<u8>)> = Vec::new();
            let result = self.pool.with_pinned(page_id, |img| {
                for (slot, rid) in &slots {
                    match page::get_record(img, *slot) {
                        Some(payload) => {
                            if payload.len() < 8
                                || RecordId(u64::from_le_bytes(payload[0..8].try_into().unwrap()))
                                    != *rid
                            {
                                return Err(VaziError::corrupt(format!(
                                    "record {}: slot payload id mismatch",
                                    rid.0
                                )));
                            }
                            if is_overflow_stub(payload) {
                                stubs.push((*rid, payload.to_vec()));
                            } else {
                                f(*rid, &payload[8..])?;
                            }
                        }
                        None => {
                            return Err(VaziError::corrupt(format!(
                                "record {}: index points at dead slot",
                                rid.0
                            )));
                        }
                    }
                }
                Ok(())
            })?;
            result?;
            for (rid, payload) in stubs {
                let encoded = self.payload_encoded(&payload, rid)?;
                f(rid, &encoded)?;
            }
        }
        for rid in self.cold.record_ids() {
            if let Some(encoded) = self.cold.fetch(rid)? {
                f(rid, &encoded)?;
            }
        }
        Ok(())
    }

    // ------------------------------------------------------------------
    // Tiered storage: demote / promote
    // ------------------------------------------------------------------

    /// Demote heap records to the cold tier: write them compressed
    /// into a cold segment (durable), remove their heap slots, then
    /// checkpoint so the heap state and WAL truncation are durable.
    /// Requires no active storage transactions (like vacuum).
    /// Records not in the heap (missing or already cold) are skipped.
    /// Returns how many records were demoted.
    pub fn demote_records(&mut self, record_ids: &[RecordId]) -> Result<usize> {
        if !self.txns.is_empty() {
            return Err(VaziError::invalid(
                "tier demotion requires no active storage transactions",
            ));
        }
        let mut batch: Vec<(RecordId, Vec<u8>)> = Vec::new();
        for rid in record_ids {
            if !self.index.contains_key(rid) {
                continue;
            }
            if let Some(record) = self.get(*rid)? {
                batch.push((*rid, encode_record(&record)));
            }
        }
        if batch.is_empty() {
            return Ok(0);
        }
        let demoted = self.cold.demote_batch(&batch)?;
        for (rid, _) in &batch {
            self.apply_delete_heap(*rid)?;
        }
        // Flush heap-slot removals and truncate the WAL: after this,
        // recovery sees heap-without-record + cold manifest, never a
        // WAL Put that would resurrect the heap copy as authoritative
        // (reconciliation would still handle it, at the cost of the
        // demotion).
        self.checkpoint()?;
        Ok(demoted)
    }

    /// Demote every heap record whose tracked access recency
    /// classifies Cold under `policy` at `now_secs`. Records with no
    /// tracked access are NOT demoted here (no evidence); the SQL
    /// layer seeds table access and demotes by table instead.
    pub fn demote_cold_candidates(&mut self, policy: &TierPolicy, now_secs: u64) -> Result<usize> {
        let candidates: Vec<RecordId> = self
            .index
            .keys()
            .copied()
            .filter(|rid| {
                self.access
                    .last_access(rid.0)
                    .map(|last| policy.classify(Some(last), now_secs) == Tier::Cold)
                    .unwrap_or(false)
            })
            .collect();
        self.demote_records(&candidates)
    }

    /// Promote cold records back to the heap (durable ordering:
    /// heap writes, page flush, then manifest removal). Returns how
    /// many were promoted.
    pub fn promote_records(&mut self, record_ids: &[RecordId]) -> Result<usize> {
        let mut promoted = 0usize;
        let was_deferred = self.cold_deferred;
        self.cold_deferred = true;
        let mut result: Result<()> = Ok(());
        for rid in record_ids {
            if !self.cold.contains(*rid) {
                continue;
            }
            match self.cold.fetch(*rid) {
                Ok(Some(encoded)) => {
                    if let Err(e) = self.apply_put_encoded(*rid, &encoded) {
                        result = Err(e);
                        break;
                    }
                    promoted += 1;
                }
                Ok(None) => {}
                Err(e) => {
                    result = Err(e);
                    break;
                }
            }
        }
        self.cold_deferred = was_deferred;
        result?;
        if promoted > 0 {
            self.pool.flush_all()?;
            self.cold.flush_manifest()?;
            for _ in 0..promoted {
                self.cold.note_promotion();
            }
        }
        Ok(promoted)
    }

    pub fn promote_all_cold(&mut self) -> Result<usize> {
        let ids = self.cold.record_ids();
        self.promote_records(&ids)
    }

    // ------------------------------------------------------------------
    // Checkpoint / vacuum / crash simulation
    // ------------------------------------------------------------------

    pub fn checkpoint(&mut self) -> Result<()> {
        // Never truncate the WAL under an active transaction: its
        // Begin/Put/Delete frames live only in the WAL, so
        // truncating them and later appending just a Commit frame
        // would lose the whole transaction on crash (replay would
        // see a Commit with no ops, and the heap apply is not yet
        // flushed). Refuse, like vacuum/demotion; the caller
        // commits or aborts first, then checkpoints.
        if !self.txns.is_empty() {
            return Err(VaziError::invalid(format!(
                "checkpoint requires no active storage transactions ({} active); \
                 commit or abort them first",
                self.txns.len()
            )));
        }
        // Never truncate the WAL over committed-but-unapplied ops
        // (disk-full deferral): apply them first, or fail cleanly
        // with the WAL intact for reopen/retry.
        self.drain_pending_apply()?;
        let checkpoint_lsn = self.wal.current_lsn();
        // Heap/index pages durable BEFORE the meta claims this
        // checkpoint LSN. Disk full here: dirty pages stay dirty,
        // the WAL is not truncated, and checkpoint_lsn does not
        // advance — retry after freeing space, or reopen and
        // replay the WAL.
        self.pool.flush_all()?;
        // Dual-meta persist: alternate copy, fsync, primary,
        // fsync. A failure leaves at least one valid copy and the
        // WAL untruncated.
        self.persist_meta(checkpoint_lsn, self.generation)?;
        self.checkpoint_lsn = checkpoint_lsn;
        // Crash here: pages flushed, WAL not yet truncated — recovery
        // must replay the WAL idempotently over the checkpointed pages.
        vazi_core::fault_point("checkpoint_after_flush");
        self.wal.truncate()?;
        Ok(())
    }

    /// Allocate (or reuse a free page for) the alternate meta copy
    /// if this database does not have one yet — the legacy
    /// upgrade path. The page is only claimed in memory here; it
    /// becomes the alternate copy when `persist_meta` writes it
    /// and then points the primary at it, so a crash in between
    /// leaves a zero/free/stale-marker page the next open
    /// reclaims and retries.
    fn ensure_alt_meta_page(&mut self) -> Result<PageId> {
        if let Some(alt) = self.alt_meta_page {
            return Ok(alt);
        }
        let alt = self.allocate_reuse()?;
        self.alt_meta_page = Some(alt);
        Ok(alt)
    }

    /// Persist both meta copies with a fresh sequence: alternate
    /// copy first, fsync, then the primary, fsync. A crash or torn
    /// write at any point leaves at least one valid copy — the old
    /// primary, or the new alternate (whose higher sequence wins
    /// at open). Callers must have flushed the data pages the new
    /// meta describes first, and must not truncate the WAL until
    /// this returns Ok.
    fn persist_meta(&mut self, checkpoint_lsn: u64, generation: u64) -> Result<()> {
        let alt = self.ensure_alt_meta_page()?;
        let sequence = self.meta_sequence.wrapping_add(1).max(1);
        let alt_image = build_meta_image(
            alt,
            self.next_record_id,
            self.next_txn_id,
            checkpoint_lsn,
            generation,
            sequence,
            alt.0,
        );
        self.pool.write(alt, alt_image)?;
        self.pool.flush_page(alt)?;
        self.pool.sync()?;
        // The alternate copy is durable with the new sequence from
        // here on, even if the primary write below fails: advance
        // the in-memory sequence so a retry never reuses it for
        // different fields.
        self.meta_sequence = sequence;
        let primary_image = build_meta_image(
            PageId(0),
            self.next_record_id,
            self.next_txn_id,
            checkpoint_lsn,
            generation,
            sequence,
            alt.0,
        );
        self.pool.write(PageId(0), primary_image)?;
        self.pool.flush_page(PageId(0))?;
        self.pool.sync()?;
        Ok(())
    }

    /// Flush dirty pages + fsync without truncating the WAL (index-page
    /// persistence point).
    pub fn flush(&mut self) -> Result<()> {
        self.drain_pending_apply()?;
        self.pool.flush_all()
    }

    pub fn simulate_crash(self) {
        drop(self);
    }

    /// Compact the heap: rewrite live records into a fresh page
    /// generation, free the old pages, truncate trailing free pages.
    /// Index pages are preserved. Requires no active storage
    /// transactions. Crash-safe per the module docs.
    pub fn vacuum(&mut self) -> Result<VacuumStats> {
        if !self.txns.is_empty() {
            return Err(VaziError::invalid(
                "vacuum requires no active storage transactions",
            ));
        }
        let pages_before = self.page_count();
        let bytes_before = self.data_file_bytes();
        // Durable starting point: WAL replay must not resurrect
        // pre-vacuum heap state after the generation swap.
        self.checkpoint()?;
        let records = self.scan()?;
        let n_records = records.len();
        // Vacuum rewrites every live record (cold included, via scan)
        // into the new heap generation: it promotes the cold tier.
        // Manifest removal must wait until the generation swap is
        // durable, so defer it across the passes.
        let was_deferred = self.cold_deferred;
        self.cold_deferred = true;
        let mut pass_result: Result<()> = Ok(());
        for _ in 0..2 {
            if let Err(e) = self.vacuum_pass(&records) {
                pass_result = Err(e);
                break;
            }
        }
        self.cold_deferred = was_deferred;
        pass_result?;
        self.cold.flush_manifest()?;
        self.checkpoint()?;
        Ok(VacuumStats {
            pages_before,
            pages_after: self.page_count(),
            records: n_records,
            free_pages: self.free_pages.len(),
            bytes_before,
            bytes_after: self.data_file_bytes(),
        })
    }

    fn vacuum_pass(&mut self, records: &[(RecordId, Record)]) -> Result<()> {
        let new_gen = self.generation + 1;
        // Snapshot every piece of in-memory state the pass mutates
        // before the meta swap. A failure mid-rewrite (disk full
        // allocating new-generation pages is the realistic one)
        // used to leave generation switched and the index cleared/
        // partial in memory: a later checkpoint would then persist
        // that partial generation and truncate the WAL, making the
        // loss durable. Old-generation pages are untouched until
        // the swap, so restoring this snapshot makes the failed
        // pass a no-op in memory as well as on disk. Pages written
        // for the aborted generation become orphans (reused via
        // the restored free list, which invalidates before reuse,
        // or reclaimed by the next vacuum/open generation scan).
        let saved_generation = self.generation;
        let saved_index = self.index.clone();
        let saved_heap = self.heap_pages.clone();
        let saved_free = self.free_pages.clone();
        let saved_free_set = self.free_page_set.clone();
        let saved_cold = self.cold.snapshot_entries();
        let old_heap = saved_heap.clone();
        let pre_swap = (|db: &mut Self| -> Result<Vec<PageId>> {
            // Overflow pages of the old generation are found by
            // scanning: every page that is not meta/index/free/
            // old-heap and holds a current-generation overflow
            // image is old-generation data.
            let index_page_set: HashSet<PageId> =
                db.index_pages.values().flatten().copied().collect();
            let free_set: HashSet<PageId> = db.free_pages.iter().copied().collect();
            let mut old_overflow: Vec<PageId> = Vec::new();
            for pid in 1..db.page_count() {
                let page_id = PageId(pid);
                if index_page_set.contains(&page_id)
                    || free_set.contains(&page_id)
                    || old_heap.contains(&page_id)
                {
                    continue;
                }
                let img = db.pool.fetch(page_id)?;
                db.pool.unpin(page_id);
                if !page::is_zero_page(&img)
                    && matches!(page::page_type(&img), Ok(PageType::Overflow))
                    && page::page_generation(&img) == db.generation
                {
                    old_overflow.push(page_id);
                }
            }
            // Write the new generation. Allocation reuses free
            // pages first, then appends; old-generation pages are
            // untouched until swap.
            db.generation = new_gen;
            db.heap_pages.clear();
            db.index.clear();
            for (rid, record) in records {
                db.apply_put(*rid, record)?;
            }
            // New generation durable BEFORE the meta swap. The swap
            // itself is the dual-meta persist: alternate copy first
            // (fsync), then primary (fsync) — a crash in between
            // recovers the new generation from the alternate copy,
            // and the old-generation pages are still on disk either
            // way until freed below. If persist fails after the
            // alternate copy landed, reopen may pick the (complete,
            // flushed) new generation, while this handle restores
            // the old one and a later checkpoint re-persists it
            // with a higher sequence — old pages are still intact
            // either way, so both resolutions are consistent.
            db.pool.flush_all()?;
            db.persist_meta(db.checkpoint_lsn, new_gen)?;
            Ok(old_overflow)
        })(self);
        let old_overflow = match pre_swap {
            Ok(old_overflow) => old_overflow,
            Err(e) => {
                self.generation = saved_generation;
                self.index = saved_index;
                self.heap_pages = saved_heap;
                self.free_pages = saved_free;
                self.free_page_set = saved_free_set;
                self.cold.restore_entries(saved_cold);
                return Err(e);
            }
        };

        // Free old-generation pages and truncate trailing free pages.
        for page_id in old_heap.into_iter().chain(old_overflow) {
            self.free_page(page_id)?;
        }
        // An alternate meta page near the tail (e.g. appended by
        // the legacy upgrade) would block truncation: relocate it
        // into a lower free page first. Order matters — new copy
        // durable and primary repointed before the old copy page
        // is freed, so a crash leaves a valid pair (plus at most
        // a stale marker page the next open reclaims).
        if let Some(alt) = self.alt_meta_page {
            let blocks_truncation =
                alt.0 + 1 == self.page_count() || self.free_pages.iter().any(|p| p.0 > alt.0);
            let lower_free = self
                .free_pages
                .iter()
                .filter(|p| p.0 < alt.0)
                .min_by_key(|p| p.0)
                .copied();
            if blocks_truncation {
                if let Some(low) = lower_free {
                    self.free_pages.retain(|p| *p != low);
                    self.free_page_set.remove(&low);
                    self.pool.invalidate(low);
                    self.alt_meta_page = Some(low);
                    self.persist_meta(self.checkpoint_lsn, new_gen)?;
                    self.free_page(alt)?;
                }
            }
        }
        self.truncate_trailing_free()?;
        self.pool.flush_all()?;
        Ok(())
    }

    fn truncate_trailing_free(&mut self) -> Result<()> {
        let free_set: HashSet<PageId> = self.free_pages.iter().copied().collect();
        let mut new_count = self.page_count();
        while new_count > 1 && free_set.contains(&PageId(new_count - 1)) {
            new_count -= 1;
        }
        if new_count < self.page_count() {
            self.pool.truncate_to(new_count)?;
            self.free_pages.retain(|p| p.0 < new_count);
            self.free_page_set.retain(|p| p.0 < new_count);
        }
        Ok(())
    }

    // ------------------------------------------------------------------
    // Page allocation / freeing
    // ------------------------------------------------------------------

    fn allocate_reuse(&mut self) -> Result<PageId> {
        // Lowest free page first: keeps live data toward the front so
        // vacuum can truncate the tail.
        while let Some(pos) = self
            .free_pages
            .iter()
            .enumerate()
            .min_by_key(|(_, p)| p.0)
            .map(|(i, _)| i)
        {
            let page_id = self.free_pages.swap_remove(pos);
            self.free_page_set.remove(&page_id);
            if page_id.0 < self.page_count() && page_id.0 != 0 {
                self.pool.invalidate(page_id);
                return Ok(page_id);
            }
        }
        self.pool.allocate_page()
    }

    /// Allocate `n` pages, reusing the lowest free pages first.
    /// One sort of the free list instead of n min-scans: a 128 MiB
    /// overflow chain is ~16.5k pages.
    fn allocate_reuse_many(&mut self, n: usize) -> Result<Vec<PageId>> {
        let mut out: Vec<PageId> = Vec::with_capacity(n);
        if !self.free_pages.is_empty() && n > 1 {
            self.free_pages.sort_unstable_by_key(|p| p.0);
            let mut kept: Vec<PageId> = Vec::new();
            for page_id in std::mem::take(&mut self.free_pages) {
                if out.len() < n && page_id.0 != 0 && page_id.0 < self.page_count() {
                    self.free_page_set.remove(&page_id);
                    self.pool.invalidate(page_id);
                    out.push(page_id);
                } else if page_id.0 != 0 && page_id.0 < self.page_count() {
                    kept.push(page_id);
                } else {
                    self.free_page_set.remove(&page_id);
                }
            }
            self.free_pages = kept;
        }
        while out.len() < n {
            out.push(self.allocate_reuse()?);
        }
        Ok(out)
    }

    fn free_page(&mut self, page_id: PageId) -> Result<()> {
        if page_id.0 == 0 {
            return Ok(());
        }
        self.heap_pages.retain(|p| *p != page_id);
        self.index_info.remove(&page_id);
        for pages in self.index_pages.values_mut() {
            pages.retain(|p| *p != page_id);
        }
        let img = page::new_page(page_id, PageType::Free);
        self.pool.write(page_id, img)?;
        if self.free_page_set.insert(page_id) {
            self.free_pages.push(page_id);
        }
        Ok(())
    }

    // ------------------------------------------------------------------
    // Overflow chains
    // ------------------------------------------------------------------

    fn write_overflow_chain(&mut self, encoded: &[u8]) -> Result<PageId> {
        // Chunked page-by-page through the buffer pool (8112 bytes
        // per page); the encoded record itself is already in RAM —
        // see docs/MEDIA_STORAGE.md for the honest memory model.
        let n_pages = encoded.len().div_ceil(OVERFLOW_CHUNK);
        let page_ids = self.allocate_reuse_many(n_pages)?;
        for (i, (chunk, page_id)) in encoded.chunks(OVERFLOW_CHUNK).zip(&page_ids).enumerate() {
            let mut img = page::new_page(*page_id, PageType::Overflow);
            page::set_page_generation(&mut img, self.generation);
            page::set_page_lsn(&mut img, self.wal.current_lsn());
            let next = page_ids.get(i + 1).map(|p| p.0).unwrap_or(0);
            img[64..72].copy_from_slice(&next.to_le_bytes());
            img[72..76].copy_from_slice(&(chunk.len() as u32).to_le_bytes());
            img[OVERFLOW_DATA_OFFSET..OVERFLOW_DATA_OFFSET + chunk.len()].copy_from_slice(chunk);
            self.pool.write(*page_id, img)?;
        }
        Ok(page_ids[0])
    }

    fn read_overflow_chain(&mut self, first: PageId, total: u64) -> Result<Vec<u8>> {
        if total > HARD_MAX_RECORD_BYTES as u64 {
            return Err(VaziError::corrupt(format!(
                "overflow chain length {total} exceeds limit"
            )));
        }
        // Bound by what the file could actually hold, and grow as
        // pages are read: `total` comes from a stub and must not
        // force a hard-cap-sized allocation up front.
        if total > self.page_count().saturating_mul(OVERFLOW_CHUNK as u64) {
            return Err(VaziError::corrupt(format!(
                "overflow chain length {total} exceeds data file capacity"
            )));
        }
        let mut out = Vec::with_capacity((total as usize).min(1024 * 1024));
        let mut current = first;
        let mut seen: HashSet<PageId> = HashSet::new();
        while current.0 != 0 {
            if !seen.insert(current) {
                return Err(VaziError::corrupt("overflow chain cycle"));
            }
            if current.0 >= self.page_count() {
                return Err(VaziError::corrupt(format!(
                    "overflow page {} out of range",
                    current.0
                )));
            }
            let img = self.pool.fetch(current)?;
            self.pool.unpin(current);
            if page::is_zero_page(&img) || page::page_type(&img)? != PageType::Overflow {
                return Err(VaziError::corrupt(format!(
                    "overflow page {} has wrong type",
                    current.0
                )));
            }
            let next = read_u64(&img, 64);
            let len = u32::from_le_bytes(img[72..76].try_into().unwrap()) as usize;
            if len > OVERFLOW_CHUNK {
                return Err(VaziError::corrupt(format!(
                    "overflow page {} chunk too large",
                    current.0
                )));
            }
            out.extend_from_slice(&img[OVERFLOW_DATA_OFFSET..OVERFLOW_DATA_OFFSET + len]);
            if out.len() > total as usize {
                return Err(VaziError::corrupt("overflow chain longer than stub length"));
            }
            current = PageId(next);
        }
        if out.len() != total as usize {
            return Err(VaziError::corrupt(format!(
                "overflow chain truncated: {} of {total} bytes",
                out.len()
            )));
        }
        Ok(out)
    }

    fn free_overflow_chain(&mut self, first: PageId) -> Result<()> {
        let mut current = first;
        let mut seen: HashSet<PageId> = HashSet::new();
        while current.0 != 0 && seen.insert(current) && current.0 < self.page_count() {
            let img = match self.pool.fetch(current) {
                Ok(img) => {
                    self.pool.unpin(current);
                    img
                }
                Err(_) => break,
            };
            if page::is_zero_page(&img) || !matches!(page::page_type(&img), Ok(PageType::Overflow))
            {
                break; // already freed / reused; nothing to reclaim
            }
            let next = PageId(read_u64(&img, 64));
            self.free_page(current)?;
            current = next;
        }
        Ok(())
    }

    // ------------------------------------------------------------------
    // Heap apply (commit + WAL replay + vacuum rewrite)
    // ------------------------------------------------------------------

    fn apply_put(&mut self, record_id: RecordId, record: &Record) -> Result<()> {
        // Apply path (commit, WAL replay, vacuum): enforce only the
        // hard cap. A record already committed under a higher
        // configured cap must replay/rewrite even if the cap was
        // lowered since; the write cap is checked in put/update.
        let len = encoded_record_len(record);
        if len > HARD_MAX_RECORD_BYTES {
            return Err(VaziError::new(
                ErrorCode::RecordTooLarge,
                format!(
                    "record of {len} bytes exceeds the {HARD_MAX_RECORD_BYTES}-byte hard limit"
                ),
            ));
        }
        let encoded = encode_record(record);
        self.apply_put_encoded(record_id, &encoded)
    }

    fn apply_put_encoded(&mut self, record_id: RecordId, encoded: &[u8]) -> Result<()> {
        // A write to a cold record promotes it: drop the cold entry
        // (persisted unless deferred; crash before the manifest
        // lands is reconciled at open via WAL replay).
        if self.cold.contains(record_id) {
            self.cold.remove_many(&[record_id], !self.cold_deferred)?;
        }
        // Remove previous version first (update / idempotent replay),
        // freeing its overflow chain for reuse.
        if let Some((old_page, old_slot)) = self.index.get(&record_id).copied() {
            let mut img = self.pool.fetch(old_page)?;
            let old_payload = page::get_record(&img, old_slot).map(|p| p.to_vec());
            page::delete_record(&mut img, old_slot);
            let write_result = self.pool.write(old_page, img);
            self.pool.unpin(old_page);
            write_result?;
            self.index.remove(&record_id);
            if let Some(payload) = old_payload {
                if is_overflow_stub(&payload) {
                    if let Ok((_, first, _)) = parse_stub(&payload) {
                        self.free_overflow_chain(first)?;
                    }
                }
            }
        }

        let payload: Vec<u8> = if encoded.len() + 8 <= page::max_payload() {
            let mut payload = Vec::with_capacity(8 + encoded.len());
            payload.extend_from_slice(&record_id.0.to_le_bytes());
            payload.extend_from_slice(encoded);
            payload
        } else {
            let first = self.write_overflow_chain(encoded)?;
            let mut payload = Vec::with_capacity(29);
            payload.extend_from_slice(&record_id.0.to_le_bytes());
            payload.push(OVERFLOW_MARKER);
            payload.extend_from_slice(&(encoded.len() as u64).to_le_bytes());
            payload.extend_from_slice(&first.0.to_le_bytes());
            payload.extend_from_slice(&crc32(encoded).to_le_bytes());
            payload
        };

        // Append pattern: try only the last heap page, then allocate
        // (reusing a free page when one exists). Holes in older pages
        // are reclaimed by vacuum, not by scanning (quadratic otherwise).
        if let Some(page_id) = self.heap_pages.last().copied() {
            let mut img = self.pool.fetch(page_id)?;
            if page::is_zero_page(&img) {
                img = page::new_page(page_id, PageType::Heap);
                page::set_page_generation(&mut img, self.generation);
            }
            if let Some(slot) = page::insert_record(&mut img, &payload) {
                page::set_page_lsn(&mut img, self.wal.current_lsn());
                let write_result = self.pool.write(page_id, img);
                self.pool.unpin(page_id);
                write_result?;
                self.index.insert(record_id, (page_id, slot));
                return Ok(());
            }
            self.pool.unpin(page_id);
        }

        let page_id = self.allocate_reuse()?;
        self.heap_pages.push(page_id);
        let mut img = page::new_page(page_id, PageType::Heap);
        page::set_page_generation(&mut img, self.generation);
        let slot = page::insert_record(&mut img, &payload).ok_or_else(|| {
            VaziError::new(
                ErrorCode::RecordTooLarge,
                "record stub does not fit in empty page",
            )
        })?;
        page::set_page_lsn(&mut img, self.wal.current_lsn());
        self.pool.write(page_id, img)?;
        self.index.insert(record_id, (page_id, slot));
        Ok(())
    }

    fn apply_delete(&mut self, record_id: RecordId) -> Result<()> {
        if self.cold.contains(record_id) {
            self.cold.remove_many(&[record_id], !self.cold_deferred)?;
        }
        self.apply_delete_heap(record_id)
    }

    fn apply_delete_heap(&mut self, record_id: RecordId) -> Result<()> {
        if let Some((page_id, slot)) = self.index.get(&record_id).copied() {
            let mut img = self.pool.fetch(page_id)?;
            let old_payload = page::get_record(&img, slot).map(|p| p.to_vec());
            page::delete_record(&mut img, slot);
            page::set_page_lsn(&mut img, self.wal.current_lsn());
            let write_result = self.pool.write(page_id, img);
            self.pool.unpin(page_id);
            write_result?;
            self.index.remove(&record_id);
            if let Some(payload) = old_payload {
                if is_overflow_stub(&payload) {
                    if let Ok((_, first, _)) = parse_stub(&payload) {
                        self.free_overflow_chain(first)?;
                    }
                }
            }
        }
        Ok(())
    }

    // ------------------------------------------------------------------
    // Persistent B+Tree index pages
    // ------------------------------------------------------------------

    pub fn index_page_count(&self, index_id: u64) -> usize {
        self.index_pages
            .get(&index_id)
            .map(|v| v.len())
            .unwrap_or(0)
    }

    /// Stamp of the persisted pages for `index_id`, if a root exists.
    pub fn persisted_index_stamp(&self, index_id: u64) -> Option<u64> {
        self.index_pages
            .get(&index_id)?
            .iter()
            .filter_map(|p| self.index_info.get(p))
            .find(|info| info.is_root)
            .map(|info| info.stamp)
    }

    /// Bulk-load `entries` (sorted by key) into Index pages stamped with
    /// `stamp`, replacing any previous pages for this index. Caller
    /// flushes/checkpoints for durability. Keys too large for one page
    /// are rejected (the in-memory tree remains authoritative).
    pub fn persist_index(
        &mut self,
        index_id: u64,
        entries: &[(Vec<u8>, Vec<u64>)],
        stamp: u64,
    ) -> Result<usize> {
        let capacity = PAGE_SIZE - INDEX_BODY_OFFSET;
        // Split row lists so every leaf entry fits one page.
        let mut leaf_entries: Vec<(Vec<u8>, Vec<u64>)> = Vec::new();
        for (key, rows) in entries {
            if key.len() + 16 > capacity {
                return Err(VaziError::new(
                    ErrorCode::RecordTooLarge,
                    format!(
                        "index key of {} bytes too large to persist on one page",
                        key.len()
                    ),
                ));
            }
            let max_rows = (capacity - key.len() - 8) / 8;
            if rows.is_empty() {
                leaf_entries.push((key.clone(), Vec::new()));
            } else {
                for chunk in rows.chunks(max_rows.max(1)) {
                    leaf_entries.push((key.clone(), chunk.to_vec()));
                }
            }
        }
        let stream_crc = index_stream_crc(entries);
        let total = entries.len() as u64;

        // Pack leaves.
        let mut leaves: Vec<Vec<(Vec<u8>, Vec<u64>)>> = Vec::new();
        let mut current: Vec<(Vec<u8>, Vec<u64>)> = Vec::new();
        let mut used = 0usize;
        for entry in leaf_entries {
            let size = 8 + entry.0.len() + entry.1.len() * 8;
            if used + size > capacity && !current.is_empty() {
                leaves.push(std::mem::take(&mut current));
                used = 0;
            }
            used += size;
            current.push(entry);
        }
        if !current.is_empty() || leaves.is_empty() {
            leaves.push(current);
        }

        // Allocate leaf pages first so next_leaf links are known.
        let mut level_nodes: Vec<(PageId, Vec<u8>)> = Vec::new(); // (page, first key)
        let leaf_page_ids: Vec<PageId> = (0..leaves.len())
            .map(|_| self.allocate_reuse())
            .collect::<Result<Vec<_>>>()?;
        for (i, (leaf, page_id)) in leaves.iter().zip(&leaf_page_ids).enumerate() {
            let next_leaf = leaf_page_ids.get(i + 1).map(|p| p.0).unwrap_or(0);
            let is_root = leaves.len() == 1;
            let img = build_index_page(
                *page_id,
                index_id,
                stamp,
                0,
                is_root,
                total,
                stream_crc,
                next_leaf,
                &IndexPageBody::Leaf(leaf),
            );
            self.pool.write(*page_id, img)?;
            level_nodes.push((
                *page_id,
                leaf.first().map(|e| e.0.clone()).unwrap_or_default(),
            ));
        }
        let mut all_pages: Vec<PageId> = leaf_page_ids.clone();
        let mut level = 0u32;
        while level_nodes.len() > 1 {
            level += 1;
            // Group children into internal nodes.
            let mut groups: Vec<Vec<(PageId, Vec<u8>)>> = Vec::new();
            let mut group: Vec<(PageId, Vec<u8>)> = Vec::new();
            let mut used = 0usize;
            for node in level_nodes {
                let size = 12 + node.1.len();
                if used + size > capacity && group.len() > 1 {
                    groups.push(std::mem::take(&mut group));
                    used = 0;
                }
                used += size;
                group.push(node);
            }
            if !group.is_empty() {
                groups.push(group);
            }
            let is_root_level = groups.len() == 1;
            let mut next_level: Vec<(PageId, Vec<u8>)> = Vec::new();
            for group in groups {
                let page_id = self.allocate_reuse()?;
                let first_child = group[0].0;
                let separators: Vec<(Vec<u8>, PageId)> = group[1..]
                    .iter()
                    .map(|(pid, key)| (key.clone(), *pid))
                    .collect();
                let img = build_index_page(
                    page_id,
                    index_id,
                    stamp,
                    level,
                    is_root_level,
                    total,
                    stream_crc,
                    first_child.0,
                    &IndexPageBody::Internal(&separators),
                );
                self.pool.write(page_id, img)?;
                all_pages.push(page_id);
                next_level.push((page_id, group[0].1.clone()));
            }
            level_nodes = next_level;
        }

        // Free previous pages only after the new image is written.
        let old_pages = self
            .index_pages
            .insert(index_id, all_pages.clone())
            .unwrap_or_default();
        for page_id in &all_pages {
            let img = self.pool.fetch(*page_id)?;
            self.pool.unpin(*page_id);
            self.index_info.insert(*page_id, parse_index_header(&img));
        }
        for page_id in old_pages {
            if !all_pages.contains(&page_id) {
                self.free_page(page_id)?;
            }
        }
        Ok(all_pages.len())
    }

    /// Load and validate persisted index pages. `Ok(None)` = no pages;
    /// `Err` = pages exist but failed validation (caller rebuilds).
    pub fn load_index(&mut self, index_id: u64) -> Result<Option<PersistedIndex>> {
        let pages = match self.index_pages.get(&index_id) {
            Some(p) if !p.is_empty() => p.clone(),
            _ => return Ok(None),
        };
        let root = pages
            .iter()
            .find(|p| self.index_info.get(p).map(|i| i.is_root).unwrap_or(false))
            .copied()
            .ok_or_else(|| VaziError::corrupt(format!("index {index_id}: no root page")))?;
        let stamp = self.index_info[&root].stamp;

        // Traverse internal levels down to leaves in key order.
        let mut leaves: Vec<PageId> = Vec::new();
        let stack: Vec<(PageId, u32)> = vec![(root, 0)];
        let mut visited: HashSet<PageId> = HashSet::new();
        // Iterative DFS preserving order: use explicit ordered walk.
        fn walk(
            db: &mut Database,
            page_id: PageId,
            depth: u32,
            visited: &mut HashSet<PageId>,
            leaves: &mut Vec<PageId>,
        ) -> Result<(u64, u32)> {
            if depth > 32 || !visited.insert(page_id) {
                return Err(VaziError::corrupt("index tree cycle or too deep"));
            }
            let img = db.pool.fetch(page_id)?;
            db.pool.unpin(page_id);
            if page::page_type(&img)? != PageType::Index {
                return Err(VaziError::corrupt(format!(
                    "index page {} wrong type",
                    page_id.0
                )));
            }
            let header = parse_index_header(&img);
            let (total, crc, link, body) = parse_index_body(&img)?;
            match body {
                IndexPageBodyOwned::Leaf(_) => {
                    if header.level != 0 {
                        return Err(VaziError::corrupt("index leaf at nonzero level"));
                    }
                    leaves.push(page_id);
                }
                IndexPageBodyOwned::Internal(separators) => {
                    let mut children = vec![PageId(link)];
                    children.extend(separators.iter().map(|(_, pid)| *pid));
                    for child in children {
                        walk(db, child, depth + 1, visited, leaves)?;
                    }
                }
            }
            Ok((total, crc))
        }
        let (total, stream_crc) = walk(self, root, 0, &mut visited, &mut leaves)?;
        let _ = stack;

        let mut entries: Vec<(Vec<u8>, Vec<u64>)> = Vec::new();
        for (i, leaf_id) in leaves.iter().enumerate() {
            let img = self.pool.fetch(*leaf_id)?;
            self.pool.unpin(*leaf_id);
            let (_, _, next_leaf, body) = parse_index_body(&img)?;
            let expected_next = leaves.get(i + 1).map(|p| p.0).unwrap_or(0);
            if next_leaf != expected_next {
                return Err(VaziError::corrupt("index leaf chain link mismatch"));
            }
            if let IndexPageBodyOwned::Leaf(leaf_entries) = body {
                for (key, rows) in leaf_entries {
                    match entries.last_mut() {
                        Some((last_key, last_rows)) if *last_key == key => {
                            last_rows.extend(rows);
                        }
                        Some((last_key, _)) if key < *last_key => {
                            return Err(VaziError::corrupt("index entries out of order"));
                        }
                        _ => entries.push((key, rows)),
                    }
                }
            }
        }
        if entries.len() as u64 != total {
            return Err(VaziError::corrupt(format!(
                "index {index_id}: entry count {} != root total {total}",
                entries.len()
            )));
        }
        if index_stream_crc(&entries) != stream_crc {
            return Err(VaziError::corrupt(format!(
                "index {index_id}: stream CRC mismatch"
            )));
        }
        Ok(Some(PersistedIndex {
            entries,
            stamp,
            pages: pages.len(),
        }))
    }

    pub fn drop_index_pages(&mut self, index_id: u64) -> Result<()> {
        if let Some(pages) = self.index_pages.remove(&index_id) {
            for page_id in pages {
                self.free_page(page_id)?;
            }
        }
        Ok(())
    }
}

fn is_overflow_stub(payload: &[u8]) -> bool {
    payload.len() == 29 && payload[8] == OVERFLOW_MARKER
}

fn parse_stub(payload: &[u8]) -> Result<(u64, PageId, u32)> {
    if !is_overflow_stub(payload) {
        return Err(VaziError::corrupt("malformed overflow stub"));
    }
    let total = u64::from_le_bytes(payload[9..17].try_into().unwrap());
    let first = PageId(u64::from_le_bytes(payload[17..25].try_into().unwrap()));
    let crc = u32::from_le_bytes(payload[25..29].try_into().unwrap());
    Ok((total, first, crc))
}

fn write_meta(
    meta: &mut [u8],
    next_record: u64,
    next_txn: u64,
    checkpoint_lsn: u64,
    generation: u64,
    sequence: u64,
    alt_page: u64,
) {
    meta[META_NEXT_RECORD..META_NEXT_RECORD + 8].copy_from_slice(&next_record.to_le_bytes());
    meta[META_NEXT_TXN..META_NEXT_TXN + 8].copy_from_slice(&next_txn.to_le_bytes());
    meta[META_CHECKPOINT_LSN..META_CHECKPOINT_LSN + 8]
        .copy_from_slice(&checkpoint_lsn.to_le_bytes());
    meta[META_GENERATION..META_GENERATION + 8].copy_from_slice(&generation.to_le_bytes());
    meta[META_SEQUENCE..META_SEQUENCE + 8].copy_from_slice(&sequence.to_le_bytes());
    meta[META_ALT_PAGE..META_ALT_PAGE + 8].copy_from_slice(&alt_page.to_le_bytes());
    meta[page::DUAL_META_MARKER_OFFSET..page::DUAL_META_MARKER_OFFSET + 8]
        .copy_from_slice(page::DUAL_META_MARKER);
}

/// A complete meta page image for copy `page_id` (checksum is
/// finalized by the page manager on write).
#[allow(clippy::too_many_arguments)]
fn build_meta_image(
    page_id: PageId,
    next_record: u64,
    next_txn: u64,
    checkpoint_lsn: u64,
    generation: u64,
    sequence: u64,
    alt_page: u64,
) -> Vec<u8> {
    let mut img = page::new_page(page_id, PageType::Meta);
    write_meta(
        &mut img,
        next_record,
        next_txn,
        checkpoint_lsn,
        generation,
        sequence,
        alt_page,
    );
    page::set_page_lsn(&mut img, checkpoint_lsn);
    img
}

fn read_u64(buf: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(buf[offset..offset + 8].try_into().unwrap())
}

// ---------------------------------------------------------------------------
// Index page encoding. Body at offset 64:
// index_id u64 | stamp u64 | level u32 | is_root u8 | pad 3 |
// total_entries u64 | stream_crc u32 | pad 4 | link u64
// (next_leaf for leaves, first_child for internal) | entry_count u32
// Entries at INDEX_BODY_OFFSET (128).
// Leaf entry: key_len u32 | key | row_count u32 | rows u64*
// Internal entry: key_len u32 | key | child u64
// ---------------------------------------------------------------------------

enum IndexPageBody<'a> {
    Leaf(&'a [(Vec<u8>, Vec<u64>)]),
    Internal(&'a [(Vec<u8>, PageId)]),
}

enum IndexPageBodyOwned {
    Leaf(Vec<(Vec<u8>, Vec<u64>)>),
    Internal(Vec<(Vec<u8>, PageId)>),
}

fn parse_index_header(img: &[u8]) -> IndexPageInfo {
    IndexPageInfo {
        index_id: read_u64(img, 64),
        stamp: read_u64(img, 72),
        level: u32::from_le_bytes(img[80..84].try_into().unwrap()),
        is_root: img[84] != 0,
    }
}

#[allow(clippy::too_many_arguments)]
fn build_index_page(
    page_id: PageId,
    index_id: u64,
    stamp: u64,
    level: u32,
    is_root: bool,
    total: u64,
    stream_crc: u32,
    link: u64,
    body: &IndexPageBody,
) -> Vec<u8> {
    let mut img = page::new_page(page_id, PageType::Index);
    img[64..72].copy_from_slice(&index_id.to_le_bytes());
    img[72..80].copy_from_slice(&stamp.to_le_bytes());
    img[80..84].copy_from_slice(&level.to_le_bytes());
    img[84] = u8::from(is_root);
    img[88..96].copy_from_slice(&total.to_le_bytes());
    img[96..100].copy_from_slice(&stream_crc.to_le_bytes());
    img[104..112].copy_from_slice(&link.to_le_bytes());
    let mut pos = INDEX_BODY_OFFSET;
    let count = match body {
        IndexPageBody::Leaf(entries) => {
            for (key, rows) in *entries {
                img[pos..pos + 4].copy_from_slice(&(key.len() as u32).to_le_bytes());
                pos += 4;
                img[pos..pos + key.len()].copy_from_slice(key);
                pos += key.len();
                img[pos..pos + 4].copy_from_slice(&(rows.len() as u32).to_le_bytes());
                pos += 4;
                for row in rows {
                    img[pos..pos + 8].copy_from_slice(&row.to_le_bytes());
                    pos += 8;
                }
            }
            entries.len()
        }
        IndexPageBody::Internal(separators) => {
            for (key, child) in *separators {
                img[pos..pos + 4].copy_from_slice(&(key.len() as u32).to_le_bytes());
                pos += 4;
                img[pos..pos + key.len()].copy_from_slice(key);
                pos += key.len();
                img[pos..pos + 8].copy_from_slice(&child.0.to_le_bytes());
                pos += 8;
            }
            separators.len()
        }
    };
    img[112..116].copy_from_slice(&(count as u32).to_le_bytes());
    img
}

fn parse_index_body(img: &[u8]) -> Result<(u64, u32, u64, IndexPageBodyOwned)> {
    let header = parse_index_header(img);
    let total = read_u64(img, 88);
    let stream_crc = u32::from_le_bytes(img[96..100].try_into().unwrap());
    let link = read_u64(img, 104);
    let count = u32::from_le_bytes(img[112..116].try_into().unwrap()) as usize;
    let mut pos = INDEX_BODY_OFFSET;
    let take = |pos: &mut usize, n: usize| -> Result<&[u8]> {
        if *pos + n > PAGE_SIZE {
            return Err(VaziError::corrupt("index page entry overruns page"));
        }
        let s = &img[*pos..*pos + n];
        *pos += n;
        Ok(s)
    };
    // Count fields are untrusted page input: every entry needs
    // bytes inside this one page, so bound counts by page capacity
    // before allocating (a crafted count used to pre-allocate
    // gigabytes from an 8 KiB page).
    let body_capacity = PAGE_SIZE - INDEX_BODY_OFFSET;
    if count > body_capacity / 8 {
        return Err(VaziError::corrupt("index page entry count out of bounds"));
    }
    let body = if header.level == 0 {
        let mut entries = Vec::with_capacity(count);
        for _ in 0..count {
            let klen = u32::from_le_bytes(take(&mut pos, 4)?.try_into().unwrap()) as usize;
            let key = take(&mut pos, klen)?.to_vec();
            let rcount = u32::from_le_bytes(take(&mut pos, 4)?.try_into().unwrap()) as usize;
            if rcount > (PAGE_SIZE - pos) / 8 {
                return Err(VaziError::corrupt("index page row count out of bounds"));
            }
            let mut rows = Vec::with_capacity(rcount);
            for _ in 0..rcount {
                rows.push(u64::from_le_bytes(take(&mut pos, 8)?.try_into().unwrap()));
            }
            entries.push((key, rows));
        }
        IndexPageBodyOwned::Leaf(entries)
    } else {
        let mut separators = Vec::with_capacity(count);
        for _ in 0..count {
            let klen = u32::from_le_bytes(take(&mut pos, 4)?.try_into().unwrap()) as usize;
            let key = take(&mut pos, klen)?.to_vec();
            let child = u64::from_le_bytes(take(&mut pos, 8)?.try_into().unwrap());
            separators.push((key, PageId(child)));
        }
        IndexPageBodyOwned::Internal(separators)
    };
    Ok((total, stream_crc, link, body))
}

fn index_stream_crc(entries: &[(Vec<u8>, Vec<u64>)]) -> u32 {
    let mut buf = Vec::new();
    for (key, rows) in entries {
        buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
        buf.extend_from_slice(key);
        buf.extend_from_slice(&(rows.len() as u32).to_le_bytes());
        for row in rows {
            buf.extend_from_slice(&row.to_le_bytes());
        }
    }
    crc32(&buf)
}

#[cfg(test)]
mod tests {
    use super::*;
    use vazi_core::FieldId;
    use vazi_types::Value;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("vazi-db-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    fn rec(name: &str, n: i64) -> Record {
        Record::new()
            .set(FieldId(1), Value::Text(name.to_string()))
            .set(FieldId(2), Value::Int64(n))
    }

    #[test]
    fn encryption_env_invalid_is_error_never_plaintext() {
        // Neither set: plaintext (documented default).
        assert!(DatabaseConfig::parse_encryption_env(None, None)
            .unwrap()
            .is_none());
        // Valid passphrase / valid raw key.
        assert!(matches!(
            DatabaseConfig::parse_encryption_env(Some("pw"), None).unwrap(),
            Some(EncryptionKey::Passphrase(_))
        ));
        let hex = "ab".repeat(32);
        assert!(matches!(
            DatabaseConfig::parse_encryption_env(None, Some(&hex)).unwrap(),
            Some(EncryptionKey::RawKey(_))
        ));
        // Set-but-invalid: explicit error, NOT silent plaintext.
        for (pass, key) in [
            (Some(""), None),
            (None, Some("")),
            (None, Some("   ")),
            (None, Some("not-hex")),
            (None, Some("abcd")),
            (None, Some(&"zz".repeat(32))),
        ] {
            assert!(
                DatabaseConfig::parse_encryption_env(pass, key).is_err(),
                "pass={pass:?} key={key:?} must error"
            );
        }
    }

    #[test]
    fn max_record_bytes_defaults_config_and_lowered_cap_reads() {
        // Media storage defaults: 256 MiB write cap, 1 GiB hard cap.
        assert_eq!(MAX_RECORD_BYTES, 256 * 1024 * 1024);
        assert_eq!(HARD_MAX_RECORD_BYTES, 1024 * 1024 * 1024);
        assert_eq!(DatabaseConfig::default().max_record_bytes, MAX_RECORD_BYTES);
        assert_eq!(
            DatabaseConfig::parse_max_record_bytes(None).unwrap(),
            MAX_RECORD_BYTES
        );
        assert_eq!(
            DatabaseConfig::parse_max_record_bytes(Some(" 134217728 ")).unwrap(),
            128 * 1024 * 1024
        );
        assert!(DatabaseConfig::parse_max_record_bytes(Some("0")).is_err());
        assert!(DatabaseConfig::parse_max_record_bytes(Some("banana")).is_err());
        assert!(
            DatabaseConfig::parse_max_record_bytes(Some("2147483648")).is_err(),
            "above the 1 GiB hard cap must be rejected"
        );

        let dir = temp_dir("maxrecord");
        let big = Record::new().set(FieldId(1), Value::Binary(vec![9u8; 2 * 1024 * 1024]));
        let id;
        {
            // A lowered 1 MiB cap rejects the 2 MiB record...
            let config = DatabaseConfig {
                max_record_bytes: 1024 * 1024,
                ..DatabaseConfig::default()
            };
            let mut db = Database::open_with_config(&dir, config).unwrap();
            assert_eq!(db.max_record_bytes(), 1024 * 1024);
            let err = db.insert(big.clone()).unwrap_err();
            assert_eq!(err.code, ErrorCode::RecordTooLarge);
        }
        {
            // ...the default cap accepts it (no checkpoint: WAL only).
            let mut db = Database::open(&dir).unwrap();
            id = db.insert(big.clone()).unwrap();
        }
        {
            // Reopening with the lowered cap still reads/replays the
            // existing record; only new oversized writes are refused.
            let config = DatabaseConfig {
                max_record_bytes: 1024 * 1024,
                ..DatabaseConfig::default()
            };
            let mut db = Database::open_with_config(&dir, config).unwrap();
            assert_eq!(db.get(id).unwrap(), Some(big.clone()));
            assert_eq!(
                db.update_record(id, big).unwrap_err().code,
                ErrorCode::RecordTooLarge
            );
            db.update_record(id, rec("small", 1)).unwrap();
            assert_eq!(db.get(id).unwrap(), Some(rec("small", 1)));
        }
    }

    #[test]
    fn crud_and_reopen_after_checkpoint() {
        let dir = temp_dir("crud");
        let mut db = Database::open(&dir).unwrap();
        let a = db.insert(rec("alpha", 1)).unwrap();
        let b = db.insert(rec("beta", 2)).unwrap();
        assert_eq!(db.get(a).unwrap(), Some(rec("alpha", 1)));
        db.update_record(a, rec("alpha2", 11)).unwrap();
        assert_eq!(db.get(a).unwrap(), Some(rec("alpha2", 11)));
        db.delete_record(b).unwrap();
        assert_eq!(db.get(b).unwrap(), None);
        assert_eq!(db.record_count(), 1);
        db.checkpoint().unwrap();
        drop(db);

        let mut db = Database::open(&dir).unwrap();
        assert_eq!(db.get(a).unwrap(), Some(rec("alpha2", 11)));
        assert_eq!(db.record_count(), 1);
        // RecordIds are never reused after reopen.
        let c = db.insert(rec("gamma", 3)).unwrap();
        assert!(c.0 > b.0);
    }

    #[test]
    fn crash_recovery_committed_restored_uncommitted_discarded() {
        let dir = temp_dir("crash");
        let (committed, deleted, uncommitted);
        {
            let mut db = Database::open(&dir).unwrap();
            committed = db.insert(rec("committed", 1)).unwrap();
            deleted = db.insert(rec("to-delete", 2)).unwrap();
            db.checkpoint().unwrap();
            // After checkpoint: one committed update+delete, no checkpoint.
            db.update_record(committed, rec("committed-v2", 100))
                .unwrap();
            db.delete_record(deleted).unwrap();
            // Uncommitted transaction in flight at crash time.
            let txn = db.begin().unwrap();
            uncommitted = db.put(txn, rec("uncommitted", 3)).unwrap();
            // Also an aborted txn.
            let txn2 = db.begin().unwrap();
            let aborted = db.put(txn2, rec("aborted", 4)).unwrap();
            db.abort(txn2).unwrap();
            assert_ne!(aborted, uncommitted);
            db.simulate_crash(); // dirty heap pages lost; WAL must restore
        }
        let mut db = Database::open(&dir).unwrap();
        assert_eq!(
            db.get(committed).unwrap(),
            Some(rec("committed-v2", 100)),
            "committed update must survive crash via WAL replay"
        );
        assert_eq!(
            db.get(deleted).unwrap(),
            None,
            "committed delete must survive"
        );
        assert_eq!(
            db.get(uncommitted).unwrap(),
            None,
            "uncommitted insert must be discarded"
        );
        assert_eq!(db.record_count(), 1);
    }

    #[test]
    fn crash_before_any_checkpoint_recovers_from_wal_alone() {
        let dir = temp_dir("crash-nockpt");
        let ids: Vec<RecordId>;
        {
            let mut db = Database::open(&dir).unwrap();
            ids = (0..20)
                .map(|i| db.insert(rec(&format!("r{i}"), i)).unwrap())
                .collect();
            db.simulate_crash();
        }
        let mut db = Database::open(&dir).unwrap();
        assert_eq!(db.record_count(), 20);
        for (i, id) in ids.iter().enumerate() {
            assert_eq!(db.get(*id).unwrap(), Some(rec(&format!("r{i}"), i as i64)));
        }
    }

    #[test]
    fn corruption_in_data_file_is_detected_on_open() {
        let dir = temp_dir("corrupt");
        {
            let mut db = Database::open(&dir).unwrap();
            for i in 0..10 {
                db.insert(rec(&format!("r{i}"), i)).unwrap();
            }
            db.checkpoint().unwrap();
        }
        // Flip a byte inside the first heap page (page 1 is the
        // alternate meta copy now, whose corruption recovers).
        let data_path = dir.join("data.vazi");
        let mut data = std::fs::read(&data_path).unwrap();
        assert!(data.len() >= 2 * vazi_core::PAGE_SIZE);
        let heap_page = (1..data.len() / vazi_core::PAGE_SIZE)
            .find(|&pg| data[pg * vazi_core::PAGE_SIZE + 12] == 1)
            .expect("a heap page exists");
        data[heap_page * vazi_core::PAGE_SIZE + 500] ^= 0xFF;
        std::fs::write(&data_path, &data).unwrap();

        let err = Database::open(&dir).err().expect("open must fail");
        assert_eq!(err.code, ErrorCode::PageCorrupt);
    }

    #[test]
    fn large_insert_10k_records() {
        let dir = temp_dir("large10k");
        let mut db = Database::open(&dir).unwrap();
        let txn = db.begin().unwrap();
        let mut ids = Vec::with_capacity(10_000);
        for i in 0..10_000i64 {
            ids.push(
                db.put(
                    txn,
                    Record::new()
                        .set(FieldId(1), Value::Int64(i))
                        .set(FieldId(2), Value::Text(format!("record-{i}"))),
                )
                .unwrap(),
            );
        }
        db.commit(txn).unwrap();
        assert_eq!(db.record_count(), 10_000);
        for i in [0i64, 1, 4999, 9999] {
            let got = db.get(ids[i as usize]).unwrap().unwrap();
            assert_eq!(got.get(FieldId(1)), Some(&Value::Int64(i)));
        }
        db.checkpoint().unwrap();
        drop(db);
        let mut db = Database::open(&dir).unwrap();
        assert_eq!(db.record_count(), 10_000);
        assert_eq!(db.scan().unwrap().len(), 10_000);
    }

    #[test]
    fn small_buffer_pool_still_correct() {
        let dir = temp_dir("smallpool");
        let config = DatabaseConfig {
            buffer_pool_pages: 4,
            ..DatabaseConfig::default()
        };
        let mut db = Database::open_with_config(&dir, config.clone()).unwrap();
        let txn = db.begin().unwrap();
        for i in 0..2000i64 {
            db.put(txn, rec(&format!("r{i}"), i)).unwrap();
        }
        db.commit(txn).unwrap();
        assert_eq!(db.record_count(), 2000);
        assert!(db.buffer_pool_stats().evictions > 0);
        db.checkpoint().unwrap();
        drop(db);
        let db = Database::open_with_config(&dir, config).unwrap();
        assert_eq!(db.record_count(), 2000);
    }

    #[test]
    fn overflow_records_roundtrip_update_delete_and_crash() {
        let dir = temp_dir("overflow");
        let big_text = "x".repeat(100_000);
        let big_bin: Vec<u8> = (0..1_000_000u32).map(|i| (i % 251) as u8).collect();
        let (a, b);
        {
            let mut db = Database::open(&dir).unwrap();
            a = db
                .insert(Record::new().set(FieldId(1), Value::Text(big_text.clone())))
                .unwrap();
            b = db
                .insert(Record::new().set(FieldId(1), Value::Binary(big_bin.clone())))
                .unwrap();
            assert_eq!(
                db.get(a).unwrap().unwrap().get(FieldId(1)),
                Some(&Value::Text(big_text.clone()))
            );
            assert_eq!(
                db.get(b).unwrap().unwrap().get(FieldId(1)),
                Some(&Value::Binary(big_bin.clone()))
            );
            db.checkpoint().unwrap();
            // Update big -> small -> big, delete, all after checkpoint so
            // crash recovery must replay overflow writes from the WAL.
            db.update_record(a, rec("small", 1)).unwrap();
            db.update_record(
                a,
                Record::new().set(FieldId(1), Value::Text("y".repeat(50_000))),
            )
            .unwrap();
            db.delete_record(b).unwrap();
            db.simulate_crash();
        }
        let mut db = Database::open(&dir).unwrap();
        assert_eq!(
            db.get(a).unwrap().unwrap().get(FieldId(1)),
            Some(&Value::Text("y".repeat(50_000)))
        );
        assert_eq!(db.get(b).unwrap(), None);
        // Scan sees the overflow record too; reopen after checkpoint.
        assert_eq!(db.scan().unwrap().len(), 1);
        db.checkpoint().unwrap();
        drop(db);
        let mut db = Database::open(&dir).unwrap();
        assert_eq!(
            db.get(a).unwrap().unwrap().get(FieldId(1)),
            Some(&Value::Text("y".repeat(50_000)))
        );
    }

    #[test]
    fn vacuum_shrinks_file_and_reuses_pages() {
        let dir = temp_dir("vacuum");
        let mut db = Database::open(&dir).unwrap();
        let mut ids = Vec::new();
        for i in 0..200 {
            ids.push(
                db.insert(rec(&format!("row-{i}-{}", "z".repeat(200)), i))
                    .unwrap(),
            );
        }
        // Churn: many updates append new versions/pages, deletes hole out.
        for round in 0..10 {
            for (i, id) in ids.iter().enumerate() {
                db.update_record(
                    *id,
                    rec(&format!("v{round}-{i}-{}", "z".repeat(200)), i as i64),
                )
                .unwrap();
            }
        }
        for id in ids.iter().skip(10) {
            db.delete_record(*id).unwrap();
        }
        db.checkpoint().unwrap();
        let before = db.data_file_bytes();
        let stats = db.vacuum().unwrap();
        assert_eq!(stats.records, 10);
        assert!(
            stats.bytes_after < before,
            "vacuum must shrink: {} !< {}",
            stats.bytes_after,
            before
        );
        assert_eq!(db.record_count(), 10);
        for (i, id) in ids.iter().take(10).enumerate() {
            assert!(db.get(*id).unwrap().is_some(), "row {i} lost in vacuum");
        }
        // Freed pages are reused: inserting again does not grow the file
        // beyond a couple of pages.
        let after_vacuum = db.data_file_bytes();
        for i in 0..50 {
            db.insert(rec(&format!("new-{i}-{}", "z".repeat(200)), i))
                .unwrap();
        }
        assert!(db.data_file_bytes() <= after_vacuum + 4 * 8192);
        db.checkpoint().unwrap();
        drop(db);
        let db = Database::open(&dir).unwrap();
        assert_eq!(db.record_count(), 60);
    }

    #[test]
    fn persistent_index_pages_load_and_corruption_quarantine() {
        let dir = temp_dir("diskindex");
        let entries: Vec<(Vec<u8>, Vec<u64>)> = (0..5000u64)
            .map(|i| (format!("key-{i:06}").into_bytes(), vec![i]))
            .collect();
        {
            let mut db = Database::open(&dir).unwrap();
            db.insert(rec("anchor", 1)).unwrap();
            let pages = db.persist_index(7, &entries, 42).unwrap();
            assert!(
                pages > 2,
                "5000 entries need multiple B+Tree pages, got {pages}"
            );
            db.checkpoint().unwrap();
        }
        {
            let mut db = Database::open(&dir).unwrap();
            let loaded = db.load_index(7).unwrap().expect("index pages persisted");
            assert_eq!(loaded.stamp, 42);
            assert_eq!(loaded.entries, entries);
            assert!(db.corrupt_index_pages().is_empty());
        }
        // Corrupt one index page: open quarantines it (derived data),
        // load then fails validation so the caller rebuilds.
        let data_path = dir.join("data.vazi");
        let mut data = std::fs::read(&data_path).unwrap();
        // Find an Index page (type byte 2 at offset 12) and flip a byte.
        let mut flipped = false;
        for page in 1..data.len() / 8192 {
            if data[page * 8192 + 12] == 2 {
                data[page * 8192 + 400] ^= 0xFF;
                flipped = true;
                break;
            }
        }
        assert!(flipped);
        std::fs::write(&data_path, &data).unwrap();
        let mut db = Database::open(&dir).unwrap();
        assert_eq!(db.corrupt_index_pages().len(), 1);
        assert!(db.load_index(7).is_err() || db.load_index(7).unwrap().is_none());
        // Heap data is untouched.
        assert_eq!(db.record_count(), 1);
    }

    #[test]
    fn txn_visibility_and_abort() {
        let dir = temp_dir("txnvis");
        let mut db = Database::open(&dir).unwrap();
        let txn = db.begin().unwrap();
        let id = db.put(txn, rec("pending", 1)).unwrap();
        assert_eq!(db.get(id).unwrap(), None, "uncommitted not visible");
        db.commit(txn).unwrap();
        assert_eq!(db.get(id).unwrap(), Some(rec("pending", 1)));
        let txn = db.begin().unwrap();
        db.delete(txn, id).unwrap();
        db.abort(txn).unwrap();
        assert_eq!(db.get(id).unwrap(), Some(rec("pending", 1)));
    }

    #[test]
    fn encrypted_at_rest_roundtrip_wrong_key_tamper_and_conversion() {
        let dir = temp_dir("encrypted");
        let config = DatabaseConfig {
            encryption: Some(EncryptionKey::Passphrase("correct-passphrase".into())),
            encryption_kdf_params: Argon2Params::fast_for_tests(),
            ..DatabaseConfig::default()
        };
        {
            let mut db = Database::open_with_config(&dir, config.clone()).unwrap();
            assert!(db.is_encrypted());
            let txn = db.begin().unwrap();
            db.put(txn, rec("top-secret-name", 42)).unwrap();
            db.commit(txn).unwrap();
            // No checkpoint: the record lives in the encrypted WAL.
        }
        assert!(is_encrypted(&dir));
        for name in ["data.vazi", "wal.log"] {
            let raw = std::fs::read(dir.join(name)).unwrap();
            assert!(
                !raw.windows(15).any(|w| w == b"top-secret-name"),
                "{name} leaks plaintext"
            );
        }
        // No passphrase and wrong passphrase both fail closed.
        assert!(Database::open(&dir).is_err());
        let wrong = DatabaseConfig {
            encryption: Some(EncryptionKey::Passphrase("wrong-passphrase".into())),
            ..config.clone()
        };
        assert!(Database::open_with_config(&dir, wrong).is_err());
        // Correct passphrase: WAL replay + read works.
        {
            let mut db = Database::open_with_config(&dir, config.clone()).unwrap();
            assert_eq!(db.record_count(), 1);
            let rows = db.scan().unwrap();
            assert_eq!(rows.len(), 1);
            db.checkpoint().unwrap();
        }
        // Tamper with a data page byte: open must fail (AEAD), not
        // silently return corrupted plaintext.
        let data_path = dir.join("data.vazi");
        let mut raw = std::fs::read(&data_path).unwrap();
        let pos = raw.len() - 100;
        raw[pos] ^= 1;
        std::fs::write(&data_path, &raw).unwrap();
        assert!(Database::open_with_config(&dir, config.clone()).is_err());
        raw[pos] ^= 1;
        std::fs::write(&data_path, &raw).unwrap();
        // Decrypt back to plaintext, then re-encrypt (offline conversion).
        Database::decrypt_existing(
            &dir,
            &EncryptionKey::Passphrase("correct-passphrase".into()),
        )
        .unwrap();
        assert!(!is_encrypted(&dir));
        {
            let db = Database::open(&dir).unwrap();
            assert_eq!(db.record_count(), 1);
        }
        Database::encrypt_existing(
            &dir,
            &EncryptionKey::Passphrase("correct-passphrase".into()),
        )
        .unwrap();
        assert!(is_encrypted(&dir));
        // Conversion used default KDF params; passphrase still opens it.
        let db = Database::open_with_config(&dir, config).unwrap();
        assert_eq!(db.record_count(), 1);
    }

    #[test]
    fn rotate_key_passphrase_to_passphrase_to_raw_and_back() {
        let dir = temp_dir("rotate");
        let open_with = |encryption: EncryptionKey| {
            Database::open_with_config(
                &dir,
                DatabaseConfig {
                    encryption: Some(encryption),
                    encryption_kdf_params: Argon2Params::fast_for_tests(),
                    ..DatabaseConfig::default()
                },
            )
        };
        let pass1 = || EncryptionKey::Passphrase("first-passphrase".into());
        let pass2 = || EncryptionKey::Passphrase("second-passphrase".into());
        {
            let mut db = open_with(pass1()).unwrap();
            db.insert(rec("alpha", 1)).unwrap();
            db.insert(rec("beta", 2)).unwrap();
            // No checkpoint: committed rows live in the encrypted WAL,
            // so rotation must cover WAL state too (via checkpoint).
        }
        // Wrong old key: fails and modifies neither data nor WAL.
        let data_before = std::fs::read(dir.join("data.vazi")).unwrap();
        let wal_before = std::fs::read(dir.join("wal.log")).unwrap();
        assert!(Database::rotate_key(
            &dir,
            &EncryptionKey::Passphrase("not-the-passphrase".into()),
            &pass2(),
        )
        .is_err());
        assert_eq!(std::fs::read(dir.join("data.vazi")).unwrap(), data_before);
        assert_eq!(std::fs::read(dir.join("wal.log")).unwrap(), wal_before);

        // Passphrase -> passphrase.
        Database::rotate_key(&dir, &pass1(), &pass2()).unwrap();
        assert!(open_with(pass1()).is_err(), "old passphrase must fail");
        {
            let mut db = open_with(pass2()).unwrap();
            assert_eq!(db.record_count(), 2);
            db.insert(rec("gamma", 3)).unwrap();
        }
        // Passphrase -> raw key.
        let raw = vazi_crypto::key_from_hex(&"ab".repeat(32)).unwrap();
        Database::rotate_key(&dir, &pass2(), &EncryptionKey::RawKey(raw.clone())).unwrap();
        assert!(open_with(pass2()).is_err(), "old passphrase must fail");
        {
            let db = open_with(EncryptionKey::RawKey(raw.clone())).unwrap();
            assert_eq!(db.record_count(), 3);
        }
        // Raw key -> passphrase.
        Database::rotate_key(
            &dir,
            &EncryptionKey::RawKey(raw),
            &EncryptionKey::Passphrase("third-passphrase".into()),
        )
        .unwrap();
        let db = open_with(EncryptionKey::Passphrase("third-passphrase".into())).unwrap();
        assert_eq!(db.record_count(), 3);
        drop(db);
        // Plaintext databases cannot rotate.
        Database::decrypt_existing(&dir, &EncryptionKey::Passphrase("third-passphrase".into()))
            .unwrap();
        assert!(Database::rotate_key(&dir, &pass1(), &pass2()).is_err());
    }
    // ---------------------------------------------------------------
    // Dual meta (superblock): corrupt/torn copy recovery, both
    // copies corrupt, legacy single-meta upgrade.
    // ---------------------------------------------------------------

    fn dual_meta_db(dir: &Path, rows: i64) -> (Vec<RecordId>, u64, u64) {
        let mut db = Database::open(dir).unwrap();
        let ids: Vec<RecordId> = (0..rows)
            .map(|i| db.insert(rec(&format!("row-{i}"), i)).unwrap())
            .collect();
        db.checkpoint().unwrap();
        let status = db.meta_status();
        assert!(status.sequence >= 1, "meta sequence must advance");
        assert!(status.heal_error.is_none());
        let alt = status.alt_page.expect("alternate meta page allocated");
        assert_ne!(alt, 0);
        drop(db);
        (ids, alt, status.sequence)
    }

    fn assert_rows(db: &mut Database, ids: &[RecordId]) {
        assert!(db.record_count() >= ids.len());
        for (i, id) in ids.iter().enumerate() {
            assert_eq!(
                db.get(*id).unwrap(),
                Some(rec(&format!("row-{i}"), i as i64)),
                "row {i} lost"
            );
        }
    }

    #[test]
    fn dual_meta_each_copy_corrupt_or_torn_recovers_with_data() {
        // Each copy independently: single-byte corruption and a
        // torn write (half the page garbage / zeroed). The healthy
        // copy must open the database with all data, heal the bad
        // copy, and record ids must not be reused afterwards.
        for (name, damage_primary, torn) in [
            ("primary-corrupt", true, false),
            ("primary-torn", true, true),
            ("alt-corrupt", false, false),
            ("alt-torn", false, true),
        ] {
            let dir = temp_dir(&format!("dualmeta-{name}"));
            let (ids, alt, _seq) = dual_meta_db(&dir, 20);
            let data_path = dir.join("data.vazi");
            let mut data = std::fs::read(&data_path).unwrap();
            let page = if damage_primary { 0 } else { alt as usize };
            if torn {
                // Torn write: first half of the page never landed
                // (zeros) over a garbage second half.
                for b in &mut data[page * 8192..page * 8192 + 4096] {
                    *b = 0;
                }
                for b in &mut data[page * 8192 + 4096..(page + 1) * 8192] {
                    *b = 0xAB;
                }
            } else {
                data[page * 8192 + 500] ^= 0xFF;
            }
            std::fs::write(&data_path, &data).unwrap();

            let mut db = Database::open(&dir)
                .unwrap_or_else(|e| panic!("{name}: open must recover, got {e:?}"));
            assert_eq!(
                db.meta_status().recovered_from_alt,
                damage_primary,
                "{name}: recovery source"
            );
            assert!(
                db.meta_status().heal_error.is_none(),
                "{name}: heal must succeed"
            );
            assert_rows(&mut db, &ids);
            let new_id = db.insert(rec("after-recovery", 999)).unwrap();
            assert!(
                ids.iter().all(|id| new_id.0 > id.0),
                "{name}: record id reused after recovery"
            );
            db.checkpoint().unwrap();
            drop(db);

            // The damaged copy was healed: now damage the *other*
            // copy and the database must still open with the data.
            let mut data = std::fs::read(&data_path).unwrap();
            let other = if damage_primary { alt as usize } else { 0 };
            data[other * 8192 + 500] ^= 0xFF;
            std::fs::write(&data_path, &data).unwrap();
            let mut db = Database::open(&dir)
                .unwrap_or_else(|e| panic!("{name}: healed copy must recover, got {e:?}"));
            assert_rows(&mut db, &ids);
            assert_eq!(db.record_count(), ids.len() + 1);
        }
    }

    #[test]
    fn dual_meta_both_copies_corrupt_fails_clearly_and_untouched() {
        let dir = temp_dir("dualmeta-both-corrupt");
        let (_ids, alt, _seq) = dual_meta_db(&dir, 10);
        let data_path = dir.join("data.vazi");
        let mut data = std::fs::read(&data_path).unwrap();
        data[500] ^= 0xFF; // primary
        data[alt as usize * 8192 + 500] ^= 0xFF; // alternate
        std::fs::write(&data_path, &data).unwrap();
        let wal_before = std::fs::read(dir.join("wal.log")).unwrap();

        let err = Database::open(&dir).err().expect("open must fail");
        assert_eq!(err.code, ErrorCode::PageCorrupt);
        assert!(
            err.message.contains("both meta copies"),
            "error must name both copies, got: {}",
            err.message
        );
        // No silent reset/repair: files byte-for-byte untouched.
        assert_eq!(std::fs::read(&data_path).unwrap(), data);
        assert_eq!(std::fs::read(dir.join("wal.log")).unwrap(), wal_before);
    }

    #[test]
    fn legacy_single_meta_opens_and_upgrades_without_loss() {
        // Build a current database, then rewrite it into the old
        // single-meta format: drop the alternate page, renumber
        // the remaining pages, and zero the dual-meta fields in
        // page 0 (sequence / alt pointer / marker) exactly as a
        // pre-dual-meta file looks.
        let dir = temp_dir("dualmeta-legacy");
        let (ids, alt, _seq) = dual_meta_db(&dir, 20);
        let data_path = dir.join("data.vazi");
        let data = std::fs::read(&data_path).unwrap();
        let pages = data.len() / 8192;
        let mut legacy: Vec<u8> = Vec::new();
        for pg in 0..pages {
            if pg as u64 == alt {
                continue; // no second copy in the old format
            }
            let mut img = data[pg * 8192..(pg + 1) * 8192].to_vec();
            let new_id = (legacy.len() / 8192) as u64;
            img[4..12].copy_from_slice(&new_id.to_le_bytes());
            if pg == 0 {
                for b in &mut img[96..120] {
                    *b = 0; // sequence + alt pointer + marker
                }
            }
            page::finalize_checksum(&mut img);
            legacy.extend_from_slice(&img);
        }
        std::fs::write(&data_path, &legacy).unwrap();
        assert!(
            !legacy[112..120].windows(8).any(|w| w == b"VAZMETA2"),
            "legacy fixture must have no dual-meta marker in page 0"
        );

        // Opens as-is, data intact, and is upgraded in place.
        let mut db = Database::open(&dir).unwrap();
        assert_rows(&mut db, &ids);
        let status = db.meta_status();
        assert!(!status.recovered_from_alt);
        assert!(status.heal_error.is_none(), "upgrade heal: {status:?}");
        assert!(status.alt_page.is_some(), "alternate copy created");
        assert!(status.sequence >= 1);
        let new_id = db.insert(rec("after-upgrade", 1000)).unwrap();
        assert!(ids.iter().all(|id| new_id.0 > id.0));
        db.checkpoint().unwrap();
        drop(db);

        // The upgrade is real: corrupting the primary now recovers
        // from the alternate copy with every row.
        let mut data = std::fs::read(&data_path).unwrap();
        data[500] ^= 0xFF;
        std::fs::write(&data_path, &data).unwrap();
        let mut db = Database::open(&dir).unwrap();
        assert!(db.meta_status().recovered_from_alt);
        assert_rows(&mut db, &ids);
        assert_eq!(db.record_count(), ids.len() + 1);
    }

    #[test]
    fn legacy_upgrade_alt_at_tail_does_not_block_vacuum_shrink() {
        // The upgrade appends the alternate copy at the tail when
        // no free page exists; vacuum must relocate it instead of
        // letting it block file truncation forever.
        let dir = temp_dir("dualmeta-legacy-vacuum");
        let mut db = Database::open(&dir).unwrap();
        let mut ids = Vec::new();
        for i in 0..200 {
            ids.push(
                db.insert(rec(&format!("row-{i}-{}", "z".repeat(200)), i))
                    .unwrap(),
            );
        }
        db.checkpoint().unwrap();
        let alt = db.meta_status().alt_page.unwrap();
        drop(db);
        // Simulate legacy: strip dual-meta fields and free the
        // alternate page (old format had no second copy).
        let data_path = dir.join("data.vazi");
        let mut data = std::fs::read(&data_path).unwrap();
        for b in &mut data[96..120] {
            *b = 0;
        }
        let mut primary = data[0..8192].to_vec();
        page::finalize_checksum(&mut primary);
        data[0..8192].copy_from_slice(&primary);
        // Occupy the old alternate slot with an empty heap page so
        // the upgrade has no free page to reuse and must append
        // the new alternate copy at the tail.
        let generation = u64::from_le_bytes(data[88..96].try_into().unwrap());
        let mut heap = page::new_page(PageId(alt), PageType::Heap);
        page::set_page_generation(&mut heap, generation);
        page::finalize_checksum(&mut heap);
        data[alt as usize * 8192..(alt as usize + 1) * 8192].copy_from_slice(&heap);
        std::fs::write(&data_path, &data).unwrap();

        let mut db = Database::open(&dir).unwrap();
        assert_eq!(db.record_count(), 200);
        assert!(db.meta_status().alt_page.is_some(), "upgraded");
        assert_eq!(
            db.meta_status().alt_page,
            Some(db.page_count() - 1),
            "alternate copy appended at the tail"
        );
        for id in ids.iter().skip(10) {
            db.delete_record(*id).unwrap();
        }
        db.checkpoint().unwrap();
        let before = db.data_file_bytes();
        let stats = db.vacuum().unwrap();
        assert!(
            stats.bytes_after < before,
            "vacuum must shrink after legacy upgrade: {} !< {}",
            stats.bytes_after,
            before
        );
        assert_eq!(db.record_count(), 10);
        drop(db);
        let mut db = Database::open(&dir).unwrap();
        assert_eq!(db.record_count(), 10);
        for id in ids.iter().take(10) {
            assert!(db.get(*id).unwrap().is_some());
        }
    }
    #[test]
    fn dual_meta_encrypted_each_copy_corrupt_recovers() {
        // Sealed copies: AEAD failure on one copy recovers from
        // the other (the alternate is found by marker scan when
        // the primary slot is unreadable).
        let dir = temp_dir("dualmeta-encrypted");
        let config = DatabaseConfig {
            encryption: Some(EncryptionKey::Passphrase("dual-meta-pass".into())),
            encryption_kdf_params: Argon2Params::fast_for_tests(),
            ..DatabaseConfig::default()
        };
        let ids: Vec<RecordId>;
        {
            let mut db = Database::open_with_config(&dir, config.clone()).unwrap();
            ids = (0..10)
                .map(|i| db.insert(rec(&format!("row-{i}"), i)).unwrap())
                .collect();
            db.checkpoint().unwrap();
            assert_eq!(db.meta_status().alt_page, Some(1));
        }
        // Encrypted layout: 256-byte header, then 8220-byte slots.
        let data_path = dir.join("data.vazi");
        for (slot, from_alt) in [(0usize, true), (1usize, false)] {
            let mut raw = std::fs::read(&data_path).unwrap();
            raw[256 + slot * 8220 + 100] ^= 0xFF;
            std::fs::write(&data_path, &raw).unwrap();
            let mut db = Database::open_with_config(&dir, config.clone())
                .unwrap_or_else(|e| panic!("slot {slot} corrupt must recover: {e:?}"));
            assert_eq!(db.meta_status().recovered_from_alt, from_alt);
            assert_rows(&mut db, &ids);
            db.checkpoint().unwrap();
        }
    }
    #[test]
    fn checkpoint_refuses_active_txn_and_unknown_txn_writes_no_wal() {
        let dir = temp_dir("checkpoint-active");
        let mut db = Database::open(&dir).unwrap();
        let id = db.insert(rec("a", 1)).unwrap();
        db.checkpoint().unwrap();

        // Unknown txn update/delete: error BEFORE any WAL append.
        let wal_before = db.wal_bytes();
        assert!(db.update(TxnId(999), id, rec("b", 2)).is_err());
        assert!(db.delete(TxnId(999), id).is_err());
        assert_eq!(db.wal_bytes(), wal_before, "orphan WAL frames written");

        // Checkpoint during an active txn would truncate its
        // Begin/Put frames; it must refuse and leave the WAL whole,
        // so the commit that follows survives a crash.
        let txn = db.begin().unwrap();
        let id2 = db.put(txn, rec("c", 3)).unwrap();
        assert!(db.checkpoint().is_err());
        db.commit(txn).unwrap();
        db.simulate_crash();
        let mut db = Database::open(&dir).unwrap();
        assert!(db.get(id).unwrap().is_some());
        assert!(
            db.get(id2).unwrap().is_some(),
            "commit after refused checkpoint lost"
        );
        db.checkpoint().unwrap();
    }

    #[test]
    fn failed_vacuum_pass_restores_in_memory_state() {
        // Disk-full during the new-generation rewrite/flush must
        // leave generation, index, heap and cold entries exactly
        // as before — a later checkpoint must not persist a
        // partial generation.
        let dir = temp_dir("vacuum-fail");
        let mut db = Database::open(&dir).unwrap();
        let mut ids = Vec::new();
        for i in 0..20 {
            ids.push(db.insert(rec(&format!("r{i}"), i)).unwrap());
        }
        db.demote_records(&[ids[0]]).unwrap();
        assert!(db.is_cold(ids[0]));
        db.checkpoint().unwrap();
        let records = db.scan().unwrap();
        let generation_before = db.generation;
        let count_before = db.record_count();

        db.cold_deferred = true;
        db.pool.set_write_budget_for_tests(Some(0));
        let result = db.vacuum_pass(&records);
        db.pool.set_write_budget_for_tests(None);
        db.cold_deferred = false;
        assert!(result.is_err(), "vacuum pass should fail on ENOSPC");
        assert_eq!(db.generation, generation_before);
        assert_eq!(db.record_count(), count_before);
        assert!(db.is_cold(ids[0]), "cold entry lost by failed vacuum");
        for id in &ids {
            assert!(db.get(*id).unwrap().is_some(), "record {} lost", id.0);
        }
        // Checkpoint after the failure persists the OLD complete
        // state; reopen proves nothing was truncated away.
        db.checkpoint().unwrap();
        drop(db);
        let mut db = Database::open(&dir).unwrap();
        assert_eq!(db.record_count(), count_before);
        assert_eq!(db.scan().unwrap().len(), count_before);
    }

    #[test]
    fn wal_mid_corruption_surfaces_warning_and_recovers_prefix() {
        let dir = temp_dir("wal-midcorrupt");
        {
            let mut db = Database::open(&dir).unwrap();
            db.insert(rec("a", 1)).unwrap();
            db.insert(rec("b", 2)).unwrap();
            db.insert(rec("c", 3)).unwrap();
            // No checkpoint: all three live only in the WAL.
        }
        // Corrupt a byte early in the WAL (first frames), leaving
        // later committed frames unreachable.
        let wal_path = dir.join("wal.log");
        let mut data = std::fs::read(&wal_path).unwrap();
        data[20] ^= 0xFF;
        std::fs::write(&wal_path, &data).unwrap();
        let db = Database::open(&dir).unwrap();
        let warning = db
            .wal_corruption_warning()
            .expect("corruption must surface, not silently truncate");
        assert!(warning.contains("corruption"), "{warning}");
    }
}
