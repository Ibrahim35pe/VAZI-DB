//! Vazi DB Phase 1: write-ahead log.
//!
//! Frame format: `[payload_len u32][crc32 u32][payload]`
//! Payload: `[lsn u64][txn u64][kind u8][body...]`
//! Kinds: 1=Begin, 2=Put(record_id u64 + encoded record), 3=Delete(record_id),
//! 4=Commit, 5=Abort, 6=Checkpoint(checkpoint_lsn u64),
//! 7=CompressedPut(record_id u64 + original_len u32 + original_crc32 u32 +
//! LZ77-compressed encoded record, see [`codec`]).
//!
//! WAL write reduction: Put payloads of at least 256 bytes are stored
//! compressed (kind 7) whenever compression actually shrinks them;
//! incompressible payloads stay kind 2, so the WAL never grows from
//! compression. Compression happens on the plaintext before optional
//! AEAD sealing. Old WAL files (kinds 1-6 only) replay unchanged; a
//! kind-7 frame needs this version or newer to replay. Disable with
//! [`WalWriter::set_compression_enabled`] (storage exposes it as
//! `DatabaseConfig::wal_compression` / `VAZI_WAL_COMPRESSION=off`).
//!
//! Phase B encryption at rest (opt-in): when a key is supplied the file
//! starts with a 16-byte `EVORA-ENC-WAL1` header (legacy magic, kept for compatibility) and every frame payload
//! is ChaCha20-Poly1305 sealed (AAD = frame byte offset, so frames
//! cannot be reordered/transplanted). CRC still covers the sealed
//! bytes for torn-tail detection; a CRC-valid frame that fails AEAD is
//! tampering or a wrong key and replay fails closed with an error.
//!
//! Durability rule: a transaction is committed iff its Commit frame has been
//! appended AND fsynced. Replay stops at the first torn/corrupt tail frame
//! (crash mid-append) and reports how many bytes were valid; committed
//! transactions before that point are returned in LSN order, uncommitted
//! operations are discarded by the caller using the commit set.

pub mod codec;

use vazi_core::{crc32, ErrorCode, Lsn, RecordId, Result, TxnId, VaziError, MAX_WAL_FRAME_BYTES};
use vazi_crypto::AeadKey;

/// Header marking an encrypted WAL file (16 bytes).
pub const ENC_WAL_HEADER: &[u8; 16] = b"EVORA-ENC-WAL1\0\0";

fn wal_aad(offset: u64) -> Vec<u8> {
    let mut aad = b"evora-wal-frame:".to_vec();
    aad.extend_from_slice(&offset.to_le_bytes());
    aad
}

/// True if `e` is an out-of-space condition: ENOSPC (disk full),
/// EFBIG (file-size limit, e.g. RLIMIT_FSIZE / quota-style caps) or
/// EDQUOT on Unix; ERROR_DISK_FULL / ERROR_HANDLE_DISK_FULL on
/// Windows. `ErrorKind::StorageFull` covers the same ground where
/// the platform maps it.
pub fn is_disk_full(e: &std::io::Error) -> bool {
    if e.kind() == std::io::ErrorKind::StorageFull {
        return true;
    }
    #[cfg(unix)]
    {
        matches!(e.raw_os_error(), Some(28) | Some(27) | Some(122))
    }
    #[cfg(windows)]
    {
        matches!(e.raw_os_error(), Some(112) | Some(39))
    }
    #[cfg(not(any(unix, windows)))]
    {
        false
    }
}

/// Map an I/O error to a clean client-facing error. Out-of-space
/// failures say so plainly ("disk full: ...") instead of leaking a
/// bare OS error, and keep the original OS message (including
/// "os error 27/28") for operators. Callers must have rolled the
/// partial write back before using this: the message promises no
/// partial frame/page was left behind and prior commits are intact.
pub fn io_context(context: &str, e: std::io::Error) -> VaziError {
    if is_disk_full(&e) {
        VaziError::new(
            ErrorCode::Io,
            format!(
                "disk full: {context} failed: {e}; the partial write was rolled back, \
                 prior commits are intact, and the operation can be retried after space is freed"
            ),
        )
    } else {
        VaziError::new(ErrorCode::Io, format!("{context} failed: {e}"))
    }
}

/// True if the file at `path` starts with the encrypted-WAL header.
pub fn is_encrypted_wal(path: &Path) -> bool {
    let mut buf = [0u8; 16];
    match File::open(path).and_then(|mut f| f.read_exact(&mut buf)) {
        Ok(()) => &buf == ENC_WAL_HEADER,
        Err(_) => false,
    }
}
use std::collections::HashSet;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use vazi_types::{decode_record, encode_record, encoded_record_len, Record};

#[derive(Debug, Clone, PartialEq)]
pub enum WalOp {
    Begin,
    Put { record_id: RecordId, record: Record },
    Delete { record_id: RecordId },
    Commit,
    Abort,
    Checkpoint { up_to_lsn: Lsn },
}

#[derive(Debug, Clone, PartialEq)]
pub struct WalEntry {
    pub lsn: Lsn,
    pub txn: TxnId,
    pub op: WalOp,
}

fn encode_payload(lsn: Lsn, txn: TxnId, op: &WalOp) -> Vec<u8> {
    // Pre-size exactly: a 128 MiB media record must not be copied
    // through Vec growth doublings on its way to the WAL.
    let capacity = 17
        + match op {
            WalOp::Put { record, .. } => 8 + encoded_record_len(record),
            WalOp::Delete { .. } | WalOp::Checkpoint { .. } => 8,
            _ => 0,
        };
    let mut payload = Vec::with_capacity(capacity);
    payload.extend_from_slice(&lsn.0.to_le_bytes());
    payload.extend_from_slice(&txn.0.to_le_bytes());
    match op {
        WalOp::Begin => payload.push(1),
        WalOp::Put { record_id, record } => {
            payload.push(2);
            payload.extend_from_slice(&record_id.0.to_le_bytes());
            payload.extend_from_slice(&encode_record(record));
        }
        WalOp::Delete { record_id } => {
            payload.push(3);
            payload.extend_from_slice(&record_id.0.to_le_bytes());
        }
        WalOp::Commit => payload.push(4),
        WalOp::Abort => payload.push(5),
        WalOp::Checkpoint { up_to_lsn } => {
            payload.push(6);
            payload.extend_from_slice(&up_to_lsn.0.to_le_bytes());
        }
    }
    payload
}

fn decode_payload(p: &[u8]) -> Result<WalEntry> {
    if p.len() < 17 {
        return Err(VaziError::new(
            vazi_core::ErrorCode::WalCorrupt,
            "wal payload too short",
        ));
    }
    let lsn = Lsn(u64::from_le_bytes(p[0..8].try_into().unwrap()));
    let txn = TxnId(u64::from_le_bytes(p[8..16].try_into().unwrap()));
    let op = match p[16] {
        1 => WalOp::Begin,
        2 => {
            if p.len() < 25 {
                return Err(VaziError::new(
                    vazi_core::ErrorCode::WalCorrupt,
                    "wal put too short",
                ));
            }
            let record_id = RecordId(u64::from_le_bytes(p[17..25].try_into().unwrap()));
            let record = decode_record(&p[25..])?;
            WalOp::Put { record_id, record }
        }
        3 => {
            if p.len() < 25 {
                return Err(VaziError::new(
                    vazi_core::ErrorCode::WalCorrupt,
                    "wal delete too short",
                ));
            }
            WalOp::Delete {
                record_id: RecordId(u64::from_le_bytes(p[17..25].try_into().unwrap())),
            }
        }
        7 => {
            // CompressedPut: record_id + original_len + original_crc32
            // + LZ77 bytes of the encoded record.
            if p.len() < 33 {
                return Err(VaziError::new(
                    vazi_core::ErrorCode::WalCorrupt,
                    "wal compressed put too short",
                ));
            }
            let record_id = RecordId(u64::from_le_bytes(p[17..25].try_into().unwrap()));
            let original_len = u32::from_le_bytes(p[25..29].try_into().unwrap()) as usize;
            let original_crc = u32::from_le_bytes(p[29..33].try_into().unwrap());
            if original_len > MAX_WAL_FRAME_BYTES {
                return Err(VaziError::new(
                    vazi_core::ErrorCode::WalCorrupt,
                    "wal compressed put original length exceeds frame limit",
                ));
            }
            let encoded = codec::decompress(&p[33..], original_len).map_err(|e| {
                VaziError::new(
                    vazi_core::ErrorCode::WalCorrupt,
                    format!("wal compressed put does not decode: {}", e.message),
                )
            })?;
            if crc32(&encoded) != original_crc {
                return Err(VaziError::new(
                    vazi_core::ErrorCode::WalCorrupt,
                    "wal compressed put CRC mismatch after decompression",
                ));
            }
            let record = decode_record(&encoded)?;
            WalOp::Put { record_id, record }
        }
        4 => WalOp::Commit,
        5 => WalOp::Abort,
        6 => {
            if p.len() < 25 {
                return Err(VaziError::new(
                    vazi_core::ErrorCode::WalCorrupt,
                    "wal checkpoint too short",
                ));
            }
            WalOp::Checkpoint {
                up_to_lsn: Lsn(u64::from_le_bytes(p[17..25].try_into().unwrap())),
            }
        }
        other => {
            return Err(VaziError::new(
                vazi_core::ErrorCode::WalCorrupt,
                format!("unknown wal op kind {other}"),
            ))
        }
    };
    Ok(WalEntry { lsn, txn, op })
}

/// Result of scanning a WAL file.
#[derive(Debug, Default)]
pub struct ReplayResult {
    pub entries: Vec<WalEntry>,
    /// Byte offset just past the last valid frame.
    pub valid_len: u64,
    /// True if scanning stopped before EOF (torn tail or corruption).
    pub torn_tail: bool,
    /// Bytes from `valid_len` to EOF that recovery discards.
    pub discarded_bytes: u64,
    /// Offset of the first corrupt frame, when the stop was
    /// corruption rather than a plain torn tail (incomplete final
    /// frame). A complete frame with a bad CRC, a CRC-valid frame
    /// that does not decode, or an over-limit length is corruption:
    /// a crash mid-append cannot produce those.
    pub corruption_offset: Option<u64>,
    /// True when corruption is NOT at the tail: valid-looking bytes
    /// follow the corrupt frame, so committed transactions after it
    /// exist in the file but cannot be recovered by replay. This
    /// must be surfaced loudly, never treated as a routine torn
    /// tail (which is exactly what silently truncating it did).
    pub mid_file_corruption: bool,
    pub max_lsn: u64,
    pub max_txn: u64,
    pub max_record_id: u64,
}

impl ReplayResult {
    /// Transactions with a Commit record that validly closes an
    /// open incarnation (see [`CommitTracker`]).
    pub fn committed_txns(&self) -> HashSet<TxnId> {
        let mut tracker = CommitTracker::new();
        for entry in &self.entries {
            tracker.observe(entry);
        }
        tracker.committed_txns()
    }
    /// Put/Delete ops that belong to a committed incarnation, in
    /// LSN order. Ops after their transaction's Commit/Abort (or
    /// after an Abort that a later Commit tries to resurrect) are
    /// NOT included: position relative to Commit/Abort matters.
    pub fn committed_ops(&self) -> Vec<&WalEntry> {
        let mut tracker = CommitTracker::new();
        for entry in &self.entries {
            tracker.observe(entry);
        }
        self.entries
            .iter()
            .filter(|e| tracker.is_committed_op(e))
            .collect()
    }
}

/// Tracks transaction incarnations across a WAL scan so replay
/// applies exactly the ops a Commit frame closes.
///
/// State per txn id: an incarnation opens at Begin (or implicitly
/// at its first op, for segments that start mid-transaction) and
/// closes at Commit (its ops count) or Abort (its ops are
/// discarded). Ops arriving after Commit/Abort belong to no
/// incarnation and never apply, even if a later Commit for the
/// same id appears; a later Begin starts a fresh incarnation that
/// needs its own Commit. The old set-based replay applied every
/// Put/Delete whose txn id had a Commit anywhere in the file,
/// including ops written after the Commit or after an Abort.
#[derive(Debug, Default)]
pub struct CommitTracker {
    /// txn -> LSN the open incarnation started after (0 = implicit).
    open: std::collections::HashMap<TxnId, u64>,
    /// txn -> incarnation closed by Abort/Commit with no new Begin:
    /// further ops are orphans until a Begin reopens the id.
    closed: HashSet<TxnId>,
    /// (txn, start_lsn_exclusive, commit_lsn) per committed incarnation.
    committed: Vec<(TxnId, u64, u64)>,
}

impl CommitTracker {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn observe(&mut self, entry: &WalEntry) {
        match entry.op {
            WalOp::Begin => {
                self.closed.remove(&entry.txn);
                self.open.entry(entry.txn).or_insert(entry.lsn.0);
            }
            WalOp::Put { .. } | WalOp::Delete { .. } => {
                if !self.closed.contains(&entry.txn) {
                    self.open.entry(entry.txn).or_insert(0);
                }
            }
            WalOp::Commit => {
                if let Some(start) = self.open.remove(&entry.txn) {
                    self.committed.push((entry.txn, start, entry.lsn.0));
                }
                // A Commit with no open incarnation (duplicate, or
                // after Abort) commits nothing.
                self.closed.insert(entry.txn);
            }
            WalOp::Abort => {
                self.open.remove(&entry.txn);
                self.closed.insert(entry.txn);
            }
            WalOp::Checkpoint { .. } => {}
        }
    }
    /// True if `entry` is a Put/Delete inside a committed incarnation.
    pub fn is_committed_op(&self, entry: &WalEntry) -> bool {
        matches!(entry.op, WalOp::Put { .. } | WalOp::Delete { .. })
            && self.committed.iter().any(|(txn, start, commit)| {
                *txn == entry.txn && entry.lsn.0 > *start && entry.lsn.0 < *commit
            })
    }
    pub fn committed_txns(&self) -> HashSet<TxnId> {
        self.committed.iter().map(|(txn, _, _)| *txn).collect()
    }
    /// Number of committed incarnations observed.
    pub fn committed_count(&self) -> usize {
        self.committed.len()
    }
}

/// Scan a WAL file without modifying it. A missing file replays as empty.
pub fn replay(path: &Path) -> Result<ReplayResult> {
    replay_with_key(path, None)
}

/// Summary of a streaming WAL scan (everything [`ReplayResult`]
/// carries except the entries themselves).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ReplaySummary {
    pub valid_len: u64,
    pub torn_tail: bool,
    /// See [`ReplayResult::discarded_bytes`].
    pub discarded_bytes: u64,
    /// See [`ReplayResult::corruption_offset`].
    pub corruption_offset: Option<u64>,
    /// See [`ReplayResult::mid_file_corruption`].
    pub mid_file_corruption: bool,
    pub max_lsn: u64,
    pub max_txn: u64,
    pub max_record_id: u64,
    pub entries: u64,
}

/// Like [`replay`], for an encrypted WAL. Opening an encrypted WAL
/// without a key (or a plaintext WAL with one) is an error, never a
/// silent fallback.
///
/// The file is scanned frame by frame (see
/// [`replay_each_with_key`]); the raw file is never materialised.
/// The returned entries still are — callers recovering a large WAL
/// should stream with `replay_each_with_key` instead.
pub fn replay_with_key(path: &Path, key: Option<&AeadKey>) -> Result<ReplayResult> {
    let mut entries = Vec::new();
    let summary = replay_each_with_key(path, key, &mut |entry| entries.push(entry))?;
    Ok(ReplayResult {
        entries,
        valid_len: summary.valid_len,
        torn_tail: summary.torn_tail,
        discarded_bytes: summary.discarded_bytes,
        corruption_offset: summary.corruption_offset,
        mid_file_corruption: summary.mid_file_corruption,
        max_lsn: summary.max_lsn,
        max_txn: summary.max_txn,
        max_record_id: summary.max_record_id,
    })
}

/// Streaming WAL scan: reads one frame at a time and hands each
/// decoded entry to `on_entry`, so peak memory is one frame
/// (bounded by `MAX_WAL_FRAME_BYTES`) plus whatever the callback
/// retains — never the whole file. Previously `replay_with_key`
/// did `read_to_end` on the entire WAL before parsing, so recovery
/// memory grew with WAL size on top of the decoded entries.
///
/// Semantics are identical to [`replay_with_key`]: stop at the
/// first torn/corrupt tail frame, fail closed on AEAD errors.
pub fn replay_each_with_key(
    path: &Path,
    key: Option<&AeadKey>,
    on_entry: &mut dyn FnMut(WalEntry),
) -> Result<ReplaySummary> {
    scan_frames(path, key, &mut |entry, _start, _end| {
        on_entry(entry);
        true
    })
}

/// Frame scanner behind [`replay_each_with_key`] and
/// [`frame_ranges`]: callback receives (entry, frame_start,
/// frame_end) and returns false to stop scanning early.
fn scan_frames(
    path: &Path,
    key: Option<&AeadKey>,
    on_entry: &mut dyn FnMut(WalEntry, u64, u64) -> bool,
) -> Result<ReplaySummary> {
    use std::io::BufReader;
    let mut summary = ReplaySummary::default();
    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(summary),
        Err(e) => return Err(e.into()),
    };
    let file_len = file.metadata().map(|m| m.len()).unwrap_or(0);
    let mut reader = BufReader::with_capacity(64 * 1024, file);
    // Peek the first 16 bytes for the encrypted header without
    // consuming plaintext frame bytes.
    let mut head = [0u8; 16];
    let mut head_len = 0usize;
    while head_len < 16 {
        match reader.read(&mut head[head_len..]) {
            Ok(0) => break,
            Ok(n) => head_len += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e.into()),
        }
    }
    let encrypted = head_len == 16 && &head == ENC_WAL_HEADER;
    if encrypted && key.is_none() {
        return Err(VaziError::new(
            ErrorCode::AuthenticationFailed,
            "WAL is encrypted but no encryption key/passphrase was supplied (set VAZI_ENCRYPTION_PASSPHRASE)",
        ));
    }
    if !encrypted && key.is_some() && head_len > 0 {
        return Err(VaziError::new(
            ErrorCode::AuthenticationFailed,
            "encryption key supplied but WAL is plaintext; refusing to mix (convert the database first)",
        ));
    }
    // Bytes already read that belong to the frame stream.
    let mut pending: Vec<u8> = if encrypted {
        Vec::new()
    } else {
        head[..head_len].to_vec()
    };
    let mut pos: u64 = if encrypted { 16 } else { 0 };
    summary.valid_len = pos;
    // Record a corrupt-frame stop: `frame_end` is where the bad
    // frame would end if its length is believable (None when it is
    // not). Bytes beyond that point mean later frames exist that
    // replay cannot reach: mid-file corruption, not a torn tail.
    macro_rules! corrupt_stop {
        ($frame_end:expr) => {{
            summary.torn_tail = true;
            summary.corruption_offset = Some(pos);
            summary.discarded_bytes = file_len.saturating_sub(pos);
            summary.mid_file_corruption = match $frame_end {
                Some(end) => end < file_len,
                None => file_len > pos + 8,
            };
            break;
        }};
    }
    macro_rules! torn_stop {
        () => {{
            summary.torn_tail = true;
            summary.discarded_bytes = file_len.saturating_sub(pos);
            break;
        }};
    }
    let mut header = [0u8; 8];
    loop {
        // Frame header: 8 bytes, partly from `pending` at first.
        let mut got = 0usize;
        if !pending.is_empty() {
            let take = pending.len().min(8);
            header[..take].copy_from_slice(&pending[..take]);
            pending.drain(..take);
            got = take;
        }
        while got < 8 {
            match reader.read(&mut header[got..]) {
                Ok(0) => break,
                Ok(n) => got += n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e.into()),
            }
        }
        if got == 0 {
            break; // clean EOF at a frame boundary
        }
        if got < 8 {
            torn_stop!();
        }
        let len = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
        let expected_crc = u32::from_le_bytes(header[4..].try_into().unwrap());
        if len > MAX_WAL_FRAME_BYTES {
            corrupt_stop!(Option::<u64>::None);
        }
        if pos + 8 + len as u64 > file_len {
            // Header promises more payload than the file holds:
            // crash mid-append. Checked against the real file size
            // BEFORE allocating, so an untrusted length field
            // cannot force a huge allocation.
            torn_stop!();
        }
        // Bounded initial capacity; the read loop grows it only as
        // bytes actually arrive.
        let mut payload = Vec::with_capacity(len.min(64 * 1024));
        if !pending.is_empty() {
            let take = pending.len().min(len);
            payload.extend_from_slice(&pending[..take]);
            pending.drain(..take);
        }
        // Read exactly `len` payload bytes; a short read is a torn
        // tail (crash mid-append), not an error.
        let mut short = false;
        while payload.len() < len {
            let want = len - payload.len();
            let start = payload.len();
            payload.resize(start + want.min(64 * 1024), 0);
            match reader.read(&mut payload[start..]) {
                Ok(0) => {
                    payload.truncate(start);
                    short = true;
                    break;
                }
                Ok(n) => payload.truncate(start + n),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {
                    payload.truncate(start);
                    continue;
                }
                Err(e) => return Err(e.into()),
            }
        }
        if short || payload.len() < len {
            torn_stop!();
        }
        if crc32(&payload) != expected_crc {
            corrupt_stop!(Some(pos + 8 + len as u64));
        }
        let plain;
        let payload_ref: &[u8] = match key {
            Some(key) => {
                plain = vazi_crypto::open(key, &wal_aad(pos), &payload).map_err(|e| {
                    VaziError::new(
                        e.code,
                        format!("encrypted WAL frame at offset {pos} failed authentication (wrong key or tampering): {}", e.message),
                    )
                })?;
                &plain[..]
            }
            None => &payload[..],
        };
        match decode_payload(payload_ref) {
            Ok(entry) => {
                summary.max_lsn = summary.max_lsn.max(entry.lsn.0);
                summary.max_txn = summary.max_txn.max(entry.txn.0);
                if let WalOp::Put { record_id, .. } | WalOp::Delete { record_id } = entry.op {
                    summary.max_record_id = summary.max_record_id.max(record_id.0);
                }
                summary.entries += 1;
                let frame_start = pos;
                pos += 8 + len as u64;
                summary.valid_len = pos;
                if !on_entry(entry, frame_start, pos) {
                    break;
                }
            }
            Err(_) => {
                // CRC-valid but undecodable: bytes are as written,
                // so this is corruption/tampering, not a torn tail.
                corrupt_stop!(Some(pos + 8 + len as u64));
            }
        }
    }
    Ok(summary)
}

/// Frame byte ranges with their LSNs (for PITR filtering / archiving).
/// Works for plaintext and encrypted WALs (key required for the latter).
pub fn frame_ranges(path: &Path, key: Option<&AeadKey>) -> Result<Vec<(u64, usize, usize)>> {
    // Streamed frame by frame like replay; previously this read
    // the whole WAL into memory first. A missing file is an error
    // here, as before (`fs::read` propagated NotFound).
    if !path.exists() {
        return Err(std::io::Error::from(std::io::ErrorKind::NotFound).into());
    }
    let mut frames: Vec<(u64, usize, usize)> = Vec::new();
    scan_frames(path, key, &mut |entry, start, end| {
        // LSNs strictly increase within a segment; a
        // non-increasing LSN means the scan raced a checkpoint
        // truncate + rewrite — stop before the mixed-in frames,
        // matching frames_in_snapshot.
        if let Some((prev_lsn, _, _)) = frames.last() {
            if entry.lsn.0 <= *prev_lsn {
                return false;
            }
        }
        frames.push((entry.lsn.0, start as usize, end as usize));
        true
    })?;
    Ok(frames)
}

/// Complete, verified frames in a WAL byte snapshot: `(lsn, start,
/// end)` per frame. Parsing stops at the first incomplete or
/// CRC-mismatched frame (a torn tail from a crash, or a frame a
/// concurrent writer has only partially appended), so the returned
/// frames are always whole — this is what WAL archiving snapshots,
/// never archiving a partial frame. A CRC-valid encrypted frame
/// that fails AEAD is tampering or a wrong key and is an error,
/// never silently truncated away.
pub fn frames_in_snapshot(data: &[u8], key: Option<&AeadKey>) -> Result<Vec<(u64, usize, usize)>> {
    let encrypted = data.len() >= 16 && &data[..16] == ENC_WAL_HEADER;
    if encrypted && key.is_none() {
        return Err(VaziError::new(
            ErrorCode::AuthenticationFailed,
            "WAL is encrypted; a key/passphrase is required to inspect frame LSNs",
        ));
    }
    if !encrypted && key.is_some() && !data.is_empty() {
        return Err(VaziError::new(
            ErrorCode::AuthenticationFailed,
            "encryption key supplied but WAL is plaintext; refusing to mix (convert the database first)",
        ));
    }
    let mut frames = Vec::new();
    let mut pos = if encrypted { 16usize } else { 0usize };
    while pos < data.len() {
        if data.len() - pos < 8 {
            break; // partial frame header: torn/partial tail
        }
        let len = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap()) as usize;
        let expected_crc = u32::from_le_bytes(data[pos + 4..pos + 8].try_into().unwrap());
        if len > MAX_WAL_FRAME_BYTES || pos + 8 + len > data.len() {
            break; // frame not fully appended yet
        }
        let payload = &data[pos + 8..pos + 8 + len];
        if crc32(payload) != expected_crc {
            break; // torn tail: stop before it, like recovery
        }
        let plain;
        let payload = match key {
            Some(key) if encrypted => {
                plain = vazi_crypto::open(key, &wal_aad(pos as u64), payload).map_err(|e| {
                    VaziError::new(
                        e.code,
                        format!(
                            "encrypted WAL frame at offset {pos} failed authentication (wrong key or tampering): {}",
                            e.message
                        ),
                    )
                })?;
                &plain[..]
            }
            _ => payload,
        };
        if payload.len() < 8 {
            break;
        }
        let lsn = u64::from_le_bytes(payload[0..8].try_into().unwrap());
        // LSNs strictly increase within a segment. A non-increasing
        // LSN means the snapshot raced a checkpoint truncate +
        // rewrite; stop before the mixed-in frames rather than
        // archiving a Frankenstein segment.
        if let Some((prev_lsn, _, _)) = frames.last() {
            if lsn <= *prev_lsn {
                break;
            }
        }
        frames.push((lsn, pos, pos + 8 + len));
        pos += 8 + len;
    }
    Ok(frames)
}

/// Summary of the archivable prefix of a WAL snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalSnapshot {
    pub first_lsn: u64,
    pub last_lsn: u64,
    /// Byte length of the complete-frame prefix (including the
    /// 16-byte header for encrypted WALs). Archiving copies exactly
    /// `data[..valid_len]`.
    pub valid_len: usize,
    pub frames: usize,
}

/// The archivable prefix of `data`, or `None` when it holds no
/// complete frame (empty / header-only / only a torn tail).
pub fn snapshot_range(data: &[u8], key: Option<&AeadKey>) -> Result<Option<WalSnapshot>> {
    let frames = frames_in_snapshot(data, key)?;
    Ok(match (frames.first(), frames.last()) {
        (Some(first), Some(last)) => Some(WalSnapshot {
            first_lsn: first.0,
            last_lsn: last.0,
            valid_len: last.2,
            frames: frames.len(),
        }),
        _ => None,
    })
}

/// Observable WAL write-reduction counters for one writer session
/// (reset on open; they describe this process's appends, not the
/// whole file history).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WalStats {
    /// Frames appended through this writer.
    pub frames_written: u64,
    /// Frames stored compressed (kind 7).
    pub compressed_frames: u64,
    /// Bytes actually written to the file, frame headers included
    /// (for encrypted WALs this is the sealed size).
    pub bytes_written: u64,
    /// Payload bytes that would have been written without
    /// compression (frame headers excluded, pre-sealing).
    pub logical_payload_bytes: u64,
    /// `logical - stored` payload bytes saved by compression.
    pub bytes_saved_by_compression: u64,
    /// fsyncs issued through this writer (commit syncs, checkpoint
    /// truncate, encrypted-header creation).
    pub syncs: u64,
}

/// Minimum Put payload size considered for compression; below this
/// the token overhead and CPU are not worth it.
const COMPRESS_MIN_PAYLOAD: usize = 256;

/// Sequential WAL appender. `append` buffers in the OS; `sync` fsyncs.
/// Commit path must call `sync` before acknowledging the transaction.
pub struct WalWriter {
    file: File,
    path: PathBuf,
    next_lsn: u64,
    key: Option<AeadKey>,
    /// Byte offset of the next frame (AAD binding for encrypted frames).
    offset: u64,
    compression_enabled: bool,
    stats: WalStats,
    /// Test-only fault injection: after this many more bytes are
    /// written, frame writes fail with ENOSPC mid-write (a partial
    /// write, like RLIMIT_FSIZE / a full disk), so tests can prove
    /// the rollback path without process-wide rlimits.
    #[cfg(test)]
    write_budget: Option<u64>,
}

impl WalWriter {
    /// Open (creating if needed), truncating any torn tail found by replay,
    /// and continuing LSNs after `max_lsn_seen`.
    pub fn open(path: &Path, max_lsn_seen: u64, valid_len: u64) -> Result<Self> {
        Self::open_with_key(path, max_lsn_seen, valid_len, None)
    }

    pub fn open_with_key(
        path: &Path,
        max_lsn_seen: u64,
        valid_len: u64,
        key: Option<AeadKey>,
    ) -> Result<Self> {
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)?;
        let file_len = file.metadata()?.len();
        if file_len > valid_len {
            // Torn tail from a crash / disk-full partial append:
            // replay already proved the prefix up to valid_len.
            file.set_len(valid_len)
                .map_err(|e| io_context("truncating torn WAL tail", e))?;
        }
        let mut offset = valid_len;
        if key.is_some() && offset == 0 {
            // Fresh encrypted WAL: write the header first. A partial
            // header write (disk full) is rolled back to empty so a
            // retry after freeing space starts clean.
            let write_header = |file: &mut File| -> std::io::Result<()> {
                file.seek(SeekFrom::Start(0))?;
                file.write_all(ENC_WAL_HEADER)?;
                file.sync_all()
            };
            if let Err(e) = write_header(&mut file) {
                let _ = file.set_len(0);
                return Err(io_context("writing encrypted WAL header", e));
            }
            offset = ENC_WAL_HEADER.len() as u64;
        }
        file.seek(SeekFrom::Start(offset))?;
        Ok(Self {
            file,
            path: path.to_path_buf(),
            next_lsn: max_lsn_seen + 1,
            key,
            offset,
            compression_enabled: true,
            stats: WalStats::default(),
            #[cfg(test)]
            write_budget: None,
        })
    }

    /// Append a Put frame from an already-encoded record, without
    /// owning/cloning the `Record` (media path: the storage kernel
    /// encodes once and stages those bytes for heap apply).
    pub fn append_put_encoded(
        &mut self,
        txn: TxnId,
        record_id: RecordId,
        encoded_record: &[u8],
    ) -> Result<Lsn> {
        let lsn = Lsn(self.next_lsn);
        let mut payload = Vec::with_capacity(25 + encoded_record.len());
        payload.extend_from_slice(&lsn.0.to_le_bytes());
        payload.extend_from_slice(&txn.0.to_le_bytes());
        payload.push(2);
        payload.extend_from_slice(&record_id.0.to_le_bytes());
        payload.extend_from_slice(encoded_record);
        self.append_payload(payload)
    }

    pub fn append(&mut self, txn: TxnId, op: &WalOp) -> Result<Lsn> {
        let lsn = Lsn(self.next_lsn);
        let payload = encode_payload(lsn, txn, op);
        self.append_payload(payload)
    }

    /// Enable/disable Put-frame compression (default on). Turning it
    /// off restores the exact pre-compression frame format.
    pub fn set_compression_enabled(&mut self, enabled: bool) {
        self.compression_enabled = enabled;
    }
    pub fn compression_enabled(&self) -> bool {
        self.compression_enabled
    }
    pub fn stats(&self) -> WalStats {
        self.stats
    }

    fn append_payload(&mut self, payload: Vec<u8>) -> Result<Lsn> {
        let lsn = Lsn(self.next_lsn);
        let logical_len = payload.len() as u64;
        // Compress large Put payloads (kind 2 -> kind 7) when it
        // actually shrinks them; never grow the WAL. Stats are only
        // counted once the frame is durably appended below, so a
        // rolled-back frame never inflates them.
        let mut compressed_saved: u64 = 0;
        let payload = if self.compression_enabled
            && payload.len() >= COMPRESS_MIN_PAYLOAD
            && payload.get(16) == Some(&2)
        {
            let body = &payload[25..];
            let compressed = codec::compress(body);
            if compressed.len() + 8 < body.len() {
                compressed_saved = (body.len() - compressed.len() - 8) as u64;
                let mut out = Vec::with_capacity(33 + compressed.len());
                out.extend_from_slice(&payload[..16]); // lsn + txn
                out.push(7);
                out.extend_from_slice(&payload[17..25]); // record_id
                out.extend_from_slice(&(body.len() as u32).to_le_bytes());
                out.extend_from_slice(&crc32(body).to_le_bytes());
                out.extend_from_slice(&compressed);
                out
            } else {
                payload
            }
        } else {
            payload
        };
        let payload = match &self.key {
            Some(key) => vazi_crypto::seal(key, &wal_aad(self.offset), &payload)?,
            None => payload,
        };
        if payload.len() > MAX_WAL_FRAME_BYTES {
            return Err(VaziError::new(
                ErrorCode::RecordTooLarge,
                format!(
                    "WAL frame payload of {} bytes exceeds the {}-byte limit",
                    payload.len(),
                    MAX_WAL_FRAME_BYTES
                ),
            ));
        }
        // All-or-nothing frame append: header and payload are
        // written in parts (no second whole-frame copy of a large
        // media record), but if any part fails part-way — disk full
        // / file-size limit mid-frame — the file is truncated back
        // to the last good offset and repositioned there. Without
        // the rollback the torn bytes would sit mid-file and every
        // later frame in this process would be unreachable by
        // replay (which stops at the first torn frame), silently
        // losing later commits. LSN/offset/stats advance only on
        // success, so the caller can retry the same append after
        // space is freed.
        let frame_start = self.offset;
        let write_frame = |writer: &mut Self| -> std::io::Result<()> {
            writer.file.seek(SeekFrom::Start(frame_start))?;
            writer.write_part(&(payload.len() as u32).to_le_bytes())?;
            writer.write_part(&crc32(&payload).to_le_bytes())?;
            writer.write_part(&payload)
        };
        if let Err(e) = write_frame(self) {
            // Best-effort rollback; shrinking a file cannot itself
            // hit the space limit that caused the failure.
            let _ = self.file.set_len(frame_start);
            let _ = self.file.seek(SeekFrom::Start(frame_start));
            return Err(io_context("appending WAL frame", e));
        }
        self.offset += 8 + payload.len() as u64;
        self.stats.logical_payload_bytes += logical_len;
        if compressed_saved > 0 {
            self.stats.compressed_frames += 1;
            self.stats.bytes_saved_by_compression += compressed_saved;
        }
        self.stats.frames_written += 1;
        self.stats.bytes_written += 8 + payload.len() as u64;
        self.next_lsn += 1;
        Ok(lsn)
    }

    /// One part of a frame write (see `write_budget` fault injection).
    fn write_part(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        #[cfg(test)]
        if let Some(budget) = self.write_budget {
            if (bytes.len() as u64) > budget {
                // Write the prefix that fits, then fail like a full
                // disk: a genuinely partial write on disk.
                if budget > 0 {
                    self.file.write_all(&bytes[..budget as usize])?;
                }
                self.write_budget = Some(0);
                return Err(std::io::Error::from_raw_os_error(28)); // ENOSPC
            }
            self.write_budget = Some(budget - bytes.len() as u64);
        }
        self.file.write_all(bytes)
    }

    pub fn sync(&mut self) -> Result<()> {
        vazi_core::fault_point("before_wal_fsync");
        // fdatasync: flushes data + the metadata needed to read it
        // (file size for appends) without forcing unrelated metadata
        // (mtime) to disk on every commit (Phase 2). Durability of
        // appended frames is identical; truncate/header paths keep
        // sync_all.
        self.file
            .sync_data()
            .map_err(|e| io_context("syncing WAL", e))?;
        self.stats.syncs += 1;
        vazi_core::fault_point("after_wal_fsync");
        Ok(())
    }

    /// Current WAL file length in bytes (tracked offset, no syscall).
    pub fn len_bytes(&self) -> u64 {
        self.offset
    }

    pub fn current_lsn(&self) -> u64 {
        self.next_lsn - 1
    }

    /// After a successful checkpoint the WAL restarts empty; LSNs keep
    /// increasing (they are never reused).
    pub fn truncate(&mut self) -> Result<()> {
        // Encrypted WALs keep their header across checkpoints.
        let keep = if self.key.is_some() {
            ENC_WAL_HEADER.len() as u64
        } else {
            0
        };
        self.file
            .set_len(keep)
            .map_err(|e| io_context("truncating WAL at checkpoint", e))?;
        self.file.seek(SeekFrom::Start(keep))?;
        self.offset = keep;
        self.file
            .sync_all()
            .map_err(|e| io_context("syncing WAL after checkpoint truncate", e))?;
        self.stats.syncs += 1;
        Ok(())
    }

    pub fn is_encrypted(&self) -> bool {
        self.key.is_some()
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vazi_core::FieldId;
    use vazi_types::Value;

    fn temp_wal(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("vazi-wal-test-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("wal.log")
    }

    fn rec(v: i64) -> Record {
        Record::new().set(FieldId(1), Value::Int64(v))
    }

    #[test]
    fn append_replay_committed_vs_uncommitted() {
        let path = temp_wal("basic");
        let _ = std::fs::remove_file(&path);
        let mut w = WalWriter::open(&path, 0, 0).unwrap();
        w.append(TxnId(1), &WalOp::Begin).unwrap();
        w.append(
            TxnId(1),
            &WalOp::Put {
                record_id: RecordId(1),
                record: rec(10),
            },
        )
        .unwrap();
        w.append(TxnId(1), &WalOp::Commit).unwrap();
        w.append(TxnId(2), &WalOp::Begin).unwrap();
        w.append(
            TxnId(2),
            &WalOp::Put {
                record_id: RecordId(2),
                record: rec(20),
            },
        )
        .unwrap();
        // txn 2 never commits (crash)
        w.sync().unwrap();
        drop(w);

        let r = replay(&path).unwrap();
        assert!(!r.torn_tail);
        assert_eq!(r.entries.len(), 5);
        let ops = r.committed_ops();
        assert_eq!(ops.len(), 1);
        assert_eq!(r.max_record_id, 2);
        // LSNs strictly increasing from 1
        for (i, e) in r.entries.iter().enumerate() {
            assert_eq!(e.lsn.0, i as u64 + 1);
        }
    }

    #[test]
    fn torn_tail_is_detected_and_truncated_on_open() {
        let path = temp_wal("torn");
        let _ = std::fs::remove_file(&path);
        let mut w = WalWriter::open(&path, 0, 0).unwrap();
        w.append(TxnId(1), &WalOp::Commit).unwrap();
        w.sync().unwrap();
        drop(w);
        // Simulate crash mid-append: partial frame bytes.
        let mut f = OpenOptions::new().append(true).open(&path).unwrap();
        f.write_all(&[200, 0, 0, 0, 1, 2]).unwrap();
        drop(f);

        let r = replay(&path).unwrap();
        assert!(r.torn_tail);
        assert_eq!(r.entries.len(), 1);

        let mut w2 = WalWriter::open(&path, r.max_lsn, r.valid_len).unwrap();
        let lsn = w2.append(TxnId(2), &WalOp::Commit).unwrap();
        assert_eq!(lsn.0, 2, "LSN must continue, never reuse");
        w2.sync().unwrap();
        drop(w2);
        let r2 = replay(&path).unwrap();
        assert_eq!(r2.entries.len(), 2);
        assert!(!r2.torn_tail);
    }

    #[test]
    fn corrupted_frame_stops_replay() {
        let path = temp_wal("corrupt");
        let _ = std::fs::remove_file(&path);
        let mut w = WalWriter::open(&path, 0, 0).unwrap();
        w.append(TxnId(1), &WalOp::Commit).unwrap();
        w.append(TxnId(2), &WalOp::Commit).unwrap();
        w.sync().unwrap();
        drop(w);
        let mut data = std::fs::read(&path).unwrap();
        let last = data.len() - 1;
        data[last] ^= 0xFF;
        std::fs::write(&path, &data).unwrap();
        let r = replay(&path).unwrap();
        assert!(r.torn_tail);
        assert_eq!(r.entries.len(), 1, "corrupt frame must not be replayed");
    }

    #[test]
    fn encrypted_wal_roundtrip_wrong_key_and_tamper() {
        let path = temp_wal("encrypted");
        let _ = std::fs::remove_file(&path);
        let key = vazi_crypto::derive_key(
            "wal-passphrase",
            b"0123456789abcdef",
            vazi_crypto::Argon2Params::fast_for_tests(),
        )
        .unwrap();
        let mut w = WalWriter::open_with_key(&path, 0, 0, Some(key.clone())).unwrap();
        w.append(TxnId(1), &WalOp::Begin).unwrap();
        w.append(
            TxnId(1),
            &WalOp::Put {
                record_id: RecordId(1),
                record: Record::new().set(FieldId(1), Value::Text("top-secret-value".into())),
            },
        )
        .unwrap();
        w.append(TxnId(1), &WalOp::Commit).unwrap();
        w.sync().unwrap();
        drop(w);
        assert!(is_encrypted_wal(&path));
        let raw = std::fs::read(&path).unwrap();
        assert!(!raw.windows(16).any(|w| w == b"top-secret-value"));
        // No key / wrong key fail closed.
        assert!(replay(&path).is_err());
        let wrong = vazi_crypto::derive_key(
            "wal-passphrase-2",
            b"0123456789abcdef",
            vazi_crypto::Argon2Params::fast_for_tests(),
        )
        .unwrap();
        assert!(replay_with_key(&path, Some(&wrong)).is_err());
        let r = replay_with_key(&path, Some(&key)).unwrap();
        assert_eq!(r.committed_ops().len(), 1);
        assert_eq!(frame_ranges(&path, Some(&key)).unwrap().len(), 3);
        // Tamper with a sealed byte and fix the CRC: AEAD still rejects.
        let mut tampered = raw.clone();
        let pos = 16 + 8 + 20;
        tampered[pos] ^= 1;
        let len = u32::from_le_bytes(tampered[16..20].try_into().unwrap()) as usize;
        let crc = crc32(&tampered[24..24 + len]);
        tampered[20..24].copy_from_slice(&crc.to_le_bytes());
        std::fs::write(&path, &tampered).unwrap();
        assert!(replay_with_key(&path, Some(&key)).is_err());
    }

    #[test]
    fn compressed_put_frames_shrink_wal_and_replay_exactly() {
        // Compressible records: repeated text payload.
        let make_record = |i: i64| {
            Record::new().set(FieldId(1), Value::Int64(i)).set(
                FieldId(2),
                Value::Text(format!(
                    "status=active city=cairo note={} {}",
                    "repeated payload text ".repeat(20),
                    i
                )),
            )
        };
        let write_all = |name: &str, compression: bool| -> (PathBuf, WalStats) {
            let path = temp_wal(name);
            let _ = std::fs::remove_file(&path);
            let mut w = WalWriter::open(&path, 0, 0).unwrap();
            w.set_compression_enabled(compression);
            for i in 0..200i64 {
                let txn = TxnId((i + 1) as u64);
                w.append(txn, &WalOp::Begin).unwrap();
                w.append(
                    txn,
                    &WalOp::Put {
                        record_id: RecordId((i + 1) as u64),
                        record: make_record(i),
                    },
                )
                .unwrap();
                w.append(txn, &WalOp::Commit).unwrap();
                w.sync().unwrap();
            }
            let stats = w.stats();
            drop(w);
            (path, stats)
        };
        let (raw_path, raw) = write_all("compress-off", false);
        let (zip_path, zip) = write_all("compress-on", true);
        let raw_len = std::fs::metadata(&raw_path).unwrap().len();
        let zip_len = std::fs::metadata(&zip_path).unwrap().len();
        eprintln!(
            "WAL compression: raw {raw_len} bytes vs compressed {zip_len} bytes              ({} compressed frames, {} bytes saved, {} syncs each)",
            zip.compressed_frames, zip.bytes_saved_by_compression, zip.syncs
        );
        assert_eq!(raw.compressed_frames, 0);
        assert_eq!(zip.compressed_frames, 200);
        assert!(zip_len * 2 < raw_len, "raw {raw_len} zip {zip_len}");
        assert_eq!(raw.syncs, 200);
        assert_eq!(zip.syncs, 200);
        assert_eq!(zip.bytes_written, zip_len);
        // Replay is exact: same committed records either way.
        let r_raw = replay(&raw_path).unwrap();
        let r_zip = replay(&zip_path).unwrap();
        assert!(!r_zip.torn_tail);
        assert_eq!(r_raw.entries, r_zip.entries);
        assert_eq!(r_zip.committed_ops().len(), 200);
    }

    #[test]
    fn incompressible_put_stays_uncompressed() {
        let path = temp_wal("incompressible");
        let _ = std::fs::remove_file(&path);
        let mut rng = codec::XorShift64::new(99);
        let blob: Vec<u8> = (0..4096).map(|_| (rng.next_u64() >> 24) as u8).collect();
        let mut w = WalWriter::open(&path, 0, 0).unwrap();
        w.append(
            TxnId(1),
            &WalOp::Put {
                record_id: RecordId(1),
                record: Record::new().set(FieldId(1), Value::Binary(blob)),
            },
        )
        .unwrap();
        w.append(TxnId(1), &WalOp::Commit).unwrap();
        w.sync().unwrap();
        assert_eq!(w.stats().compressed_frames, 0);
        assert_eq!(w.stats().bytes_saved_by_compression, 0);
        drop(w);
        assert_eq!(replay(&path).unwrap().committed_ops().len(), 1);
    }

    #[test]
    fn snapshot_range_excludes_partial_and_torn_tail() {
        let path = temp_wal("snapshot");
        let _ = std::fs::remove_file(&path);
        let mut w = WalWriter::open(&path, 0, 0).unwrap();
        w.append(TxnId(1), &WalOp::Begin).unwrap();
        w.append(TxnId(1), &WalOp::Commit).unwrap();
        w.sync().unwrap();
        drop(w);
        let complete = std::fs::read(&path).unwrap();
        let snap = snapshot_range(&complete, None).unwrap().unwrap();
        assert_eq!((snap.first_lsn, snap.last_lsn, snap.frames), (1, 2, 2));
        assert_eq!(snap.valid_len, complete.len());

        // Partially appended next frame (header claims more than is
        // there): excluded, snapshot unchanged.
        let mut partial = complete.clone();
        partial.extend_from_slice(&[200, 0, 0, 0, 1, 2, 3]);
        assert_eq!(snapshot_range(&partial, None).unwrap().unwrap(), snap);
        // Torn frame: full length present but CRC wrong: excluded.
        let mut torn = complete.clone();
        let payload = [9u8; 17];
        torn.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        torn.extend_from_slice(&0u32.to_le_bytes()); // wrong CRC
        torn.extend_from_slice(&payload);
        assert_eq!(snapshot_range(&torn, None).unwrap().unwrap(), snap);
        // Empty and header-only snapshots archive nothing.
        assert_eq!(snapshot_range(&[], None).unwrap(), None);
        assert_eq!(
            snapshot_range(ENC_WAL_HEADER, None).unwrap_err().code,
            ErrorCode::AuthenticationFailed
        );
    }

    #[test]
    fn disk_full_mid_frame_rolls_back_and_retry_succeeds() {
        // Fault-injected partial write: the Put frame is torn
        // mid-payload by ENOSPC. The append must fail with a clean
        // disk-full error, leave the file at the last good offset
        // (no torn bytes mid-file), and a retry after "space is
        // freed" must land at that offset so replay sees every
        // frame — the pre-fix behaviour left torn bytes that made
        // all later frames unreachable.
        let path = temp_wal("diskfull");
        let _ = std::fs::remove_file(&path);
        let mut w = WalWriter::open(&path, 0, 0).unwrap();
        w.append(TxnId(1), &WalOp::Begin).unwrap();
        w.append(
            TxnId(1),
            &WalOp::Put {
                record_id: RecordId(1),
                record: rec(10),
            },
        )
        .unwrap();
        w.append(TxnId(1), &WalOp::Commit).unwrap();
        w.sync().unwrap();
        let good_len = std::fs::metadata(&path).unwrap().len();

        w.write_budget = Some(10); // header + 2 payload bytes, then ENOSPC
        let err = w
            .append(
                TxnId(2),
                &WalOp::Put {
                    record_id: RecordId(2),
                    record: Record::new().set(FieldId(1), Value::Text("x".repeat(500))),
                },
            )
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::Io);
        assert!(
            err.message.contains("disk full"),
            "clean disk-full error, got: {}",
            err.message
        );
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            good_len,
            "partial frame must be truncated back to the last good offset"
        );
        assert_eq!(w.current_lsn(), 3, "failed append must not consume an LSN");

        // Space freed: the same append now succeeds in place.
        w.write_budget = None;
        w.append(TxnId(2), &WalOp::Begin).unwrap();
        w.append(
            TxnId(2),
            &WalOp::Put {
                record_id: RecordId(2),
                record: rec(20),
            },
        )
        .unwrap();
        w.append(TxnId(2), &WalOp::Commit).unwrap();
        w.sync().unwrap();
        drop(w);

        let r = replay(&path).unwrap();
        assert!(!r.torn_tail, "no torn bytes may remain mid-file");
        assert_eq!(r.committed_ops().len(), 2, "both commits replay");
        assert_eq!(r.max_record_id, 2);
    }
    #[test]
    fn streaming_replay_matches_collecting_replay() {
        // Many frames (incl. a large compressible put and a torn
        // tail): the streaming scan must produce identical entries
        // and summary to the collecting replay, frame by frame.
        let path = temp_wal("streaming");
        let _ = std::fs::remove_file(&path);
        let mut w = WalWriter::open(&path, 0, 0).unwrap();
        for i in 0..500i64 {
            let txn = TxnId((i + 1) as u64);
            w.append(txn, &WalOp::Begin).unwrap();
            w.append(
                txn,
                &WalOp::Put {
                    record_id: RecordId((i + 1) as u64),
                    record: Record::new()
                        .set(FieldId(1), Value::Int64(i))
                        .set(FieldId(2), Value::Text("payload ".repeat(50))),
                },
            )
            .unwrap();
            w.append(txn, &WalOp::Commit).unwrap();
        }
        w.sync().unwrap();
        drop(w);
        // Torn tail after the last complete frame.
        let mut f = OpenOptions::new().append(true).open(&path).unwrap();
        f.write_all(&[200, 0, 0, 0, 1, 2]).unwrap();
        drop(f);

        let collected = replay(&path).unwrap();
        let mut streamed: Vec<WalEntry> = Vec::new();
        let summary = replay_each_with_key(&path, None, &mut |e| streamed.push(e)).unwrap();
        assert_eq!(streamed, collected.entries);
        assert_eq!(summary.entries, 1500);
        assert_eq!(summary.valid_len, collected.valid_len);
        assert!(summary.torn_tail && collected.torn_tail);
        assert_eq!(summary.max_lsn, collected.max_lsn);
        assert_eq!(summary.max_record_id, 500);
        // frame_ranges agrees with the snapshot parser and the
        // ranges tile the valid prefix exactly.
        let ranges = frame_ranges(&path, None).unwrap();
        let data = std::fs::read(&path).unwrap();
        assert_eq!(ranges, frames_in_snapshot(&data, None).unwrap());
        assert_eq!(ranges.len(), 1500);
        assert_eq!(ranges.last().unwrap().2 as u64, collected.valid_len);
        for pair in ranges.windows(2) {
            assert_eq!(pair[0].2, pair[1].1, "frames tile without gaps");
        }
    }
    #[test]
    fn mid_file_corruption_is_distinguished_from_torn_tail() {
        // Three committed txns; corrupt a payload byte of the
        // MIDDLE frame. Replay must stop there, classify it as
        // mid-file corruption (later committed frames exist but
        // are unreachable), and report discarded bytes — not pass
        // it off as a routine torn tail.
        let path = temp_wal("midcorrupt");
        let _ = std::fs::remove_file(&path);
        let mut w = WalWriter::open(&path, 0, 0).unwrap();
        for txn in 1..=3u64 {
            w.append(TxnId(txn), &WalOp::Begin).unwrap();
            w.append(
                TxnId(txn),
                &WalOp::Put {
                    record_id: RecordId(txn),
                    record: rec(txn as i64),
                },
            )
            .unwrap();
            w.append(TxnId(txn), &WalOp::Commit).unwrap();
        }
        w.sync().unwrap();
        drop(w);
        let ranges = frame_ranges(&path, None).unwrap();
        let mut data = std::fs::read(&path).unwrap();
        let file_len = data.len() as u64;
        // Frame 4 (index 3) is txn 2's Begin; flip a payload byte.
        let (start, end) = (ranges[3].1, ranges[3].2);
        data[end - 1] ^= 0xFF;
        std::fs::write(&path, &data).unwrap();

        let r = replay(&path).unwrap();
        assert!(r.torn_tail);
        assert_eq!(r.corruption_offset, Some(start as u64));
        assert!(r.mid_file_corruption, "later frames follow the bad one");
        assert_eq!(r.discarded_bytes, file_len - start as u64);
        assert_eq!(r.committed_ops().len(), 1, "only txn 1 recovers");

        // Contrast: a genuinely torn tail (partial final frame)
        // is not corruption.
        let path2 = temp_wal("tornonly");
        let _ = std::fs::remove_file(&path2);
        let mut w = WalWriter::open(&path2, 0, 0).unwrap();
        w.append(TxnId(1), &WalOp::Commit).unwrap();
        w.sync().unwrap();
        drop(w);
        let mut f = OpenOptions::new().append(true).open(&path2).unwrap();
        f.write_all(&[200, 0, 0, 0, 1, 2]).unwrap();
        drop(f);
        let r2 = replay(&path2).unwrap();
        assert!(r2.torn_tail);
        assert_eq!(r2.corruption_offset, None);
        assert!(!r2.mid_file_corruption);
        assert_eq!(r2.discarded_bytes, 6);
    }

    #[test]
    fn ops_after_commit_or_abort_do_not_apply() {
        // Position matters: a Put after Commit, a Put after Abort
        // followed by a Commit for the same id, and a duplicate
        // Commit must not resurrect/apply those ops. A fresh
        // Begin reopens the id and its ops apply on its Commit.
        let path = temp_wal("position");
        let _ = std::fs::remove_file(&path);
        let mut w = WalWriter::open(&path, 0, 0).unwrap();
        let put = |w: &mut WalWriter, txn: u64, rid: u64| {
            w.append(
                TxnId(txn),
                &WalOp::Put {
                    record_id: RecordId(rid),
                    record: rec(rid as i64),
                },
            )
            .unwrap();
        };
        w.append(TxnId(1), &WalOp::Begin).unwrap();
        put(&mut w, 1, 1);
        w.append(TxnId(1), &WalOp::Commit).unwrap();
        put(&mut w, 1, 2); // after Commit: orphan
        w.append(TxnId(1), &WalOp::Commit).unwrap(); // duplicate
        w.append(TxnId(2), &WalOp::Begin).unwrap();
        put(&mut w, 2, 3);
        w.append(TxnId(2), &WalOp::Abort).unwrap();
        put(&mut w, 2, 4); // after Abort: orphan
        w.append(TxnId(2), &WalOp::Commit).unwrap(); // cannot resurrect
        w.append(TxnId(2), &WalOp::Begin).unwrap(); // fresh incarnation
        put(&mut w, 2, 5);
        w.append(TxnId(2), &WalOp::Commit).unwrap();
        w.sync().unwrap();
        drop(w);

        let r = replay(&path).unwrap();
        let applied: Vec<u64> = r
            .committed_ops()
            .iter()
            .map(|e| match e.op {
                WalOp::Put { record_id, .. } => record_id.0,
                _ => 0,
            })
            .collect();
        assert_eq!(applied, vec![1, 5]);
    }
}
