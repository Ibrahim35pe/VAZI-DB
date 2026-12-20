//! Vazi DB Phase 1: write-ahead log.
//!
//! Frame format: `[payload_len u32][crc32 u32][payload]`
//! Payload: `[lsn u64][txn u64][kind u8][body...]`
//! Kinds: 1=Begin, 2=Put(record_id u64 + encoded record), 3=Delete(record_id),
//! 4=Commit, 5=Abort, 6=Checkpoint(checkpoint_lsn u64).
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

use vazi_core::{crc32, ErrorCode, Lsn, RecordId, Result, TxnId, VaziError, MAX_WAL_FRAME_BYTES};
use vazi_crypto::AeadKey;

/// Header marking an encrypted WAL file (16 bytes).
pub const ENC_WAL_HEADER: &[u8; 16] = b"EVORA-ENC-WAL1\0\0";

fn wal_aad(offset: u64) -> Vec<u8> {
    let mut aad = b"evora-wal-frame:".to_vec();
    aad.extend_from_slice(&offset.to_le_bytes());
    aad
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
    /// True if a torn/corrupt tail was found (expected after a crash).
    pub torn_tail: bool,
    pub max_lsn: u64,
    pub max_txn: u64,
    pub max_record_id: u64,
}

impl ReplayResult {
    /// Transactions that have a Commit record.
    pub fn committed_txns(&self) -> HashSet<TxnId> {
        self.entries
            .iter()
            .filter(|e| e.op == WalOp::Commit)
            .map(|e| e.txn)
            .collect()
    }
    /// Put/Delete ops belonging to committed transactions, in LSN order.
    pub fn committed_ops(&self) -> Vec<&WalEntry> {
        let committed = self.committed_txns();
        self.entries
            .iter()
            .filter(|e| {
                committed.contains(&e.txn)
                    && matches!(e.op, WalOp::Put { .. } | WalOp::Delete { .. })
            })
            .collect()
    }
}

/// Scan a WAL file without modifying it. A missing file replays as empty.
pub fn replay(path: &Path) -> Result<ReplayResult> {
    replay_with_key(path, None)
}

/// Like [`replay`], for an encrypted WAL. Opening an encrypted WAL
/// without a key (or a plaintext WAL with one) is an error, never a
/// silent fallback.
pub fn replay_with_key(path: &Path, key: Option<&AeadKey>) -> Result<ReplayResult> {
    let mut result = ReplayResult::default();
    let mut file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(result),
        Err(e) => return Err(e.into()),
    };
    let mut data = Vec::new();
    file.read_to_end(&mut data)?;
    let encrypted = data.len() >= 16 && &data[..16] == ENC_WAL_HEADER;
    if encrypted && key.is_none() {
        return Err(VaziError::new(
            ErrorCode::AuthenticationFailed,
            "WAL is encrypted but no encryption key/passphrase was supplied (set VAZI_ENCRYPTION_PASSPHRASE)",
        ));
    }
    if !encrypted && key.is_some() && !data.is_empty() {
        return Err(VaziError::new(
            ErrorCode::AuthenticationFailed,
            "encryption key supplied but WAL is plaintext; refusing to mix (convert the database first)",
        ));
    }
    let mut pos = if encrypted { 16usize } else { 0usize };
    result.valid_len = pos as u64;
    while pos < data.len() {
        if data.len() - pos < 8 {
            result.torn_tail = true;
            break;
        }
        let len = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap()) as usize;
        let expected_crc = u32::from_le_bytes(data[pos + 4..pos + 8].try_into().unwrap());
        if len > MAX_WAL_FRAME_BYTES || pos + 8 + len > data.len() {
            result.torn_tail = true;
            break;
        }
        let payload = &data[pos + 8..pos + 8 + len];
        if crc32(payload) != expected_crc {
            result.torn_tail = true;
            break;
        }
        let plain;
        let payload = match key {
            Some(key) => {
                plain = vazi_crypto::open(key, &wal_aad(pos as u64), payload).map_err(|e| {
                    VaziError::new(
                        e.code,
                        format!("encrypted WAL frame at offset {pos} failed authentication (wrong key or tampering): {}", e.message),
                    )
                })?;
                &plain[..]
            }
            None => payload,
        };
        match decode_payload(payload) {
            Ok(entry) => {
                result.max_lsn = result.max_lsn.max(entry.lsn.0);
                result.max_txn = result.max_txn.max(entry.txn.0);
                if let WalOp::Put { record_id, .. } | WalOp::Delete { record_id } = entry.op {
                    result.max_record_id = result.max_record_id.max(record_id.0);
                }
                result.entries.push(entry);
                pos += 8 + len;
                result.valid_len = pos as u64;
            }
            Err(_) => {
                result.torn_tail = true;
                break;
            }
        }
    }
    Ok(result)
}

/// Frame byte ranges with their LSNs (for PITR filtering / archiving).
/// Works for plaintext and encrypted WALs (key required for the latter).
pub fn frame_ranges(path: &Path, key: Option<&AeadKey>) -> Result<Vec<(u64, usize, usize)>> {
    let data = std::fs::read(path)?;
    frames_in_snapshot(&data, key)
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

/// Sequential WAL appender. `append` buffers in the OS; `sync` fsyncs.
/// Commit path must call `sync` before acknowledging the transaction.
pub struct WalWriter {
    file: File,
    path: PathBuf,
    next_lsn: u64,
    key: Option<AeadKey>,
    /// Byte offset of the next frame (AAD binding for encrypted frames).
    offset: u64,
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
            file.set_len(valid_len)?;
        }
        let mut offset = valid_len;
        if key.is_some() && offset == 0 {
            // Fresh encrypted WAL: write the header first.
            file.seek(SeekFrom::Start(0))?;
            file.write_all(ENC_WAL_HEADER)?;
            file.sync_all()?;
            offset = ENC_WAL_HEADER.len() as u64;
        }
        file.seek(SeekFrom::Start(offset))?;
        Ok(Self {
            file,
            path: path.to_path_buf(),
            next_lsn: max_lsn_seen + 1,
            key,
            offset,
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

    fn append_payload(&mut self, payload: Vec<u8>) -> Result<Lsn> {
        let lsn = Lsn(self.next_lsn);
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
        // Header and payload written in parts: no second whole-frame
        // copy of a large media record.
        self.file.write_all(&(payload.len() as u32).to_le_bytes())?;
        self.file.write_all(&crc32(&payload).to_le_bytes())?;
        self.file.write_all(&payload)?;
        self.offset += 8 + payload.len() as u64;
        self.next_lsn += 1;
        Ok(lsn)
    }

    pub fn sync(&mut self) -> Result<()> {
        vazi_core::fault_point("before_wal_fsync");
        self.file.sync_all()?;
        vazi_core::fault_point("after_wal_fsync");
        Ok(())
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
        self.file.set_len(keep)?;
        self.file.seek(SeekFrom::Start(keep))?;
        self.offset = keep;
        self.file.sync_all()?;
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
}
