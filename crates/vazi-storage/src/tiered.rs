//! Tiered storage: hot / warm / cold classification by access
//! recency, with a compressed cold segment store.
//!
//! Model: every heap record lives in exactly one tier.
//! - **Hot** — in the heap pages (and, at the SQL layer, in the MVCC
//!   in-memory chains). Recently accessed.
//! - **Warm** — still in the heap pages, but not accessed recently;
//!   classification only, no movement. Warm is the buffer zone that
//!   stops a single quiet period from demoting data straight to cold.
//! - **Cold** — moved out of the heap into compressed segment files
//!   under `<dir>/cold/` (`seg-<n>.bin` + a `manifest` mapping record
//!   id -> segment/offset/lengths/CRC). Reads decompress
//!   transparently; a point read promotes the record back to the heap
//!   (see `Database::get`), and the SQL layer promotes whole tables
//!   on access (`VaziDb::apply_tier_policy` / access recording).
//!
//! Crash ordering (enforced by `Database`, relied on here):
//! demotion writes the segment file, fsyncs it, atomically rewrites
//! the manifest (tmp + fsync + rename + dir fsync), and only then
//! removes heap slots and checkpoints. Promotion writes the heap,
//! flushes pages, and only then removes the manifest entry. A crash
//! in either window leaves the record in both places; `Database::open`
//! reconciles by dropping cold entries that are also in the heap or
//! were rewritten by WAL replay, so no record is lost or resurrected.
//!
//! Encryption: when the database is encrypted at rest, cold payloads
//! are sealed with the same AEAD key (AAD binds the record id) after
//! compression, so demotion never writes plaintext to disk. Opening a
//! cold store whose manifest contains encrypted entries without a key
//! (or plaintext entries with one) fails closed.

use std::collections::BTreeMap;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use vazi_core::{crc32, ErrorCode, RecordId, Result, VaziError};
use vazi_crypto::AeadKey;
use vazi_wal::codec;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Tier {
    Hot,
    Warm,
    Cold,
}

impl Tier {
    pub fn as_str(&self) -> &'static str {
        match self {
            Tier::Hot => "hot",
            Tier::Warm => "warm",
            Tier::Cold => "cold",
        }
    }
}

/// Recency thresholds for classification. Ages are seconds since the
/// last recorded access. Defaults: warm after 1 hour, cold after
/// 24 hours. A never-accessed object is classified by its creation /
/// first-seen time when the tracker knows it, otherwise Cold (it has
/// demonstrably not been touched in this process's lifetime — the
/// caller decides whether that is enough evidence to demote).
#[derive(Debug, Clone, Copy)]
pub struct TierPolicy {
    pub warm_after_secs: u64,
    pub cold_after_secs: u64,
}

impl Default for TierPolicy {
    fn default() -> Self {
        Self {
            warm_after_secs: 3600,
            cold_after_secs: 86_400,
        }
    }
}

impl TierPolicy {
    pub fn classify(&self, last_access_secs: Option<u64>, now_secs: u64) -> Tier {
        match last_access_secs {
            None => Tier::Cold,
            Some(last) => {
                let age = now_secs.saturating_sub(last);
                if age >= self.cold_after_secs {
                    Tier::Cold
                } else if age >= self.warm_after_secs {
                    Tier::Warm
                } else {
                    Tier::Hot
                }
            }
        }
    }
}

/// Bounded access tracker keyed by an opaque id (table id at the SQL
/// layer, record id at the storage layer). Records access count and
/// last-access time (caller-supplied clock, seconds — tests drive it
/// deterministically; production passes wall time).
#[derive(Debug, Clone)]
pub struct AccessTracker {
    entries: BTreeMap<u64, (u64, u64)>, // id -> (count, last_access_secs)
    capacity: usize,
}

impl Default for AccessTracker {
    fn default() -> Self {
        Self::new(100_000)
    }
}

impl AccessTracker {
    pub fn new(capacity: usize) -> Self {
        Self {
            entries: BTreeMap::new(),
            capacity: capacity.max(1),
        }
    }

    pub fn record(&mut self, id: u64, now_secs: u64) {
        if !self.entries.contains_key(&id) && self.entries.len() >= self.capacity {
            // Evict the least-recently-accessed entry (bounded scan;
            // only on insert into a full tracker).
            if let Some((&victim, _)) = self.entries.iter().min_by_key(|(_, (_, last))| *last) {
                self.entries.remove(&victim);
            }
        }
        let entry = self.entries.entry(id).or_insert((0, now_secs));
        entry.0 += 1;
        entry.1 = entry.1.max(now_secs);
    }

    /// Seed an id as first seen at `now_secs` without counting an
    /// access (e.g. table creation), so classification has a baseline.
    pub fn seed(&mut self, id: u64, now_secs: u64) {
        self.entries.entry(id).or_insert((0, now_secs));
    }

    pub fn last_access(&self, id: u64) -> Option<u64> {
        self.entries.get(&id).map(|(_, last)| *last)
    }
    pub fn access_count(&self, id: u64) -> u64 {
        self.entries.get(&id).map(|(count, _)| *count).unwrap_or(0)
    }
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    pub fn forget(&mut self, id: u64) {
        self.entries.remove(&id);
    }
    /// All tracked ids classified under `policy` at `now_secs`.
    pub fn classify_all(&self, policy: &TierPolicy, now_secs: u64) -> Vec<(u64, Tier)> {
        self.entries
            .iter()
            .map(|(id, (_, last))| (*id, policy.classify(Some(*last), now_secs)))
            .collect()
    }
}

#[derive(Debug, Clone, Copy)]
struct ColdRef {
    segment: u64,
    offset: u64,
    stored_len: u32,
    original_len: u32,
    original_crc: u32,
    compressed: bool,
    encrypted: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TierStats {
    pub cold_records: u64,
    pub cold_segments: u64,
    /// Bytes occupied by cold segment files (stored form).
    pub cold_stored_bytes: u64,
    /// Bytes the cold records occupied uncompressed.
    pub cold_original_bytes: u64,
    /// Records demoted / promoted through this handle (session).
    pub demotions: u64,
    pub promotions: u64,
    /// Transparent cold reads served through this handle (session).
    pub cold_reads: u64,
}

impl TierStats {
    /// Stored/original ratio in percent (100 = no saving).
    pub fn cold_ratio_percent(&self) -> u64 {
        if self.cold_original_bytes == 0 {
            return 100;
        }
        self.cold_stored_bytes * 100 / self.cold_original_bytes
    }
}

const MANIFEST_NAME: &str = "manifest";
const MANIFEST_HEADER: &str = "vazi-cold-v1";

fn cold_aad(record_id: RecordId) -> Vec<u8> {
    let mut aad = b"vazi-cold-record:".to_vec();
    aad.extend_from_slice(&record_id.0.to_le_bytes());
    aad
}

/// Compressed cold segment store. Payloads are opaque encoded-record
/// bytes; `Database` owns the heap/manifest crash ordering.
pub struct ColdStore {
    dir: PathBuf,
    key: Option<AeadKey>,
    entries: BTreeMap<RecordId, ColdRef>,
    next_segment: u64,
    demotions: u64,
    promotions: u64,
    cold_reads: u64,
}

impl ColdStore {
    /// Open (creating `<dir>/cold/` lazily on first demotion — a
    /// database that never tiers pays nothing and gains no files).
    /// A missing manifest means an empty store. Unreferenced segment
    /// files (crash between segment write and manifest rewrite) are
    /// removed best-effort.
    pub fn open(db_dir: &Path, key: Option<AeadKey>) -> Result<Self> {
        let dir = db_dir.join("cold");
        let manifest_path = dir.join(MANIFEST_NAME);
        let mut entries: BTreeMap<RecordId, ColdRef> = BTreeMap::new();
        let mut next_segment: u64 = 1;
        if manifest_path.exists() {
            let text = std::fs::read_to_string(&manifest_path)?;
            let mut lines = text.lines();
            match lines.next() {
                Some(MANIFEST_HEADER) => {}
                _ => {
                    return Err(VaziError::corrupt(
                        "cold manifest: bad header (not a vazi-cold-v1 manifest)",
                    ))
                }
            }
            for line in lines {
                let parts: Vec<&str> = line.split_whitespace().collect();
                match parts.first().copied() {
                    Some("next_segment") if parts.len() == 2 => {
                        next_segment = parts[1]
                            .parse()
                            .map_err(|_| VaziError::corrupt("cold manifest: bad next_segment"))?;
                    }
                    Some("rec") if parts.len() == 9 => {
                        let parse_u64 = |i: usize| -> Result<u64> {
                            parts[i]
                                .parse()
                                .map_err(|_| VaziError::corrupt("cold manifest: bad number"))
                        };
                        let rid = RecordId(parse_u64(1)?);
                        let entry = ColdRef {
                            segment: parse_u64(2)?,
                            offset: parse_u64(3)?,
                            stored_len: parse_u64(4)? as u32,
                            original_len: parse_u64(5)? as u32,
                            original_crc: u32::from_str_radix(parts[6], 16)
                                .map_err(|_| VaziError::corrupt("cold manifest: bad crc"))?,
                            compressed: parts[7] == "1",
                            encrypted: parts[8] == "1",
                        };
                        if entry.encrypted && key.is_none() {
                            return Err(VaziError::new(
                                ErrorCode::AuthenticationFailed,
                                "cold tier is encrypted but no encryption key/passphrase was supplied",
                            ));
                        }
                        if !entry.encrypted && key.is_some() {
                            return Err(VaziError::new(
                                ErrorCode::AuthenticationFailed,
                                "encryption key supplied but cold tier is plaintext; refusing to mix (convert the database first)",
                            ));
                        }
                        entries.insert(rid, entry);
                    }
                    Some("") | None => {}
                    _ => {
                        return Err(VaziError::corrupt(format!(
                            "cold manifest: bad line {line:?}"
                        )))
                    }
                }
            }
            // Verify referenced segments exist; a manifest pointing at
            // a missing segment is corruption, not an empty tier.
            let referenced: std::collections::HashSet<u64> =
                entries.values().map(|e| e.segment).collect();
            for segment in &referenced {
                if !dir.join(format!("seg-{segment}.bin")).exists() {
                    return Err(VaziError::corrupt(format!(
                        "cold manifest references missing segment seg-{segment}.bin"
                    )));
                }
            }
            // Best-effort removal of orphan segments from crashed
            // demotions (written but never manifested).
            if let Ok(read) = std::fs::read_dir(&dir) {
                for item in read.flatten() {
                    let name = item.file_name().to_string_lossy().into_owned();
                    if let Some(id) = name
                        .strip_prefix("seg-")
                        .and_then(|rest| rest.strip_suffix(".bin"))
                        .and_then(|num| num.parse::<u64>().ok())
                    {
                        if !referenced.contains(&id) {
                            let _ = std::fs::remove_file(item.path());
                        }
                    }
                }
            }
        }
        Ok(Self {
            dir,
            key,
            entries,
            next_segment,
            demotions: 0,
            promotions: 0,
            cold_reads: 0,
        })
    }

    pub fn contains(&self, record_id: RecordId) -> bool {
        self.entries.contains_key(&record_id)
    }
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    pub fn record_ids(&self) -> Vec<RecordId> {
        self.entries.keys().copied().collect()
    }

    pub fn stats(&self) -> TierStats {
        let segments: std::collections::HashSet<u64> =
            self.entries.values().map(|e| e.segment).collect();
        TierStats {
            cold_records: self.entries.len() as u64,
            cold_segments: segments.len() as u64,
            cold_stored_bytes: self.entries.values().map(|e| e.stored_len as u64).sum(),
            cold_original_bytes: self.entries.values().map(|e| e.original_len as u64).sum(),
            demotions: self.demotions,
            promotions: self.promotions,
            cold_reads: self.cold_reads,
        }
    }

    fn persist_manifest(&self) -> Result<()> {
        std::fs::create_dir_all(&self.dir)?;
        let mut text = String::from(MANIFEST_HEADER);
        text.push('\n');
        text.push_str(&format!("next_segment {}\n", self.next_segment));
        for (rid, e) in &self.entries {
            text.push_str(&format!(
                "rec {} {} {} {} {} {:08x} {} {}\n",
                rid.0,
                e.segment,
                e.offset,
                e.stored_len,
                e.original_len,
                e.original_crc,
                u8::from(e.compressed),
                u8::from(e.encrypted)
            ));
        }
        let tmp = self.dir.join("manifest.tmp");
        {
            let mut file = std::fs::File::create(&tmp)?;
            file.write_all(text.as_bytes())?;
            file.sync_all()?;
        }
        std::fs::rename(&tmp, self.dir.join(MANIFEST_NAME))?;
        crate::sync_dir(&self.dir)?;
        // Also fsync the parent so the cold/ directory entry itself
        // is durable on first creation.
        if let Some(parent) = self.dir.parent() {
            crate::sync_dir(parent)?;
        }
        Ok(())
    }

    /// Demote a batch of encoded records into one new compressed
    /// segment. Durable (segment + manifest fsynced) on return; the
    /// caller then removes heap slots. Records already cold are
    /// skipped. Returns how many were newly demoted.
    pub fn demote_batch(&mut self, records: &[(RecordId, Vec<u8>)]) -> Result<usize> {
        let fresh: Vec<&(RecordId, Vec<u8>)> = records
            .iter()
            .filter(|(rid, _)| !self.entries.contains_key(rid))
            .collect();
        if fresh.is_empty() {
            return Ok(0);
        }
        std::fs::create_dir_all(&self.dir)?;
        let segment = self.next_segment;
        let seg_path = self.dir.join(format!("seg-{segment}.bin"));
        let mut new_entries: Vec<(RecordId, ColdRef)> = Vec::with_capacity(fresh.len());
        {
            let mut file = std::fs::File::create(&seg_path)?;
            let mut offset: u64 = 0;
            for (rid, encoded) in &fresh {
                let (compressed, stored) = codec::compress_if_smaller(encoded);
                let (encrypted, stored) = match &self.key {
                    Some(key) => (true, vazi_crypto::seal(key, &cold_aad(*rid), &stored)?),
                    None => (false, stored),
                };
                file.write_all(&stored)?;
                new_entries.push((
                    *rid,
                    ColdRef {
                        segment,
                        offset,
                        stored_len: stored.len() as u32,
                        original_len: encoded.len() as u32,
                        original_crc: crc32(encoded),
                        compressed,
                        encrypted,
                    },
                ));
                offset += stored.len() as u64;
            }
            file.sync_all()?;
        }
        crate::sync_dir(&self.dir)?;
        self.next_segment += 1;
        let count = new_entries.len();
        for (rid, entry) in new_entries {
            self.entries.insert(rid, entry);
        }
        if let Err(e) = self.persist_manifest() {
            // Manifest did not land: the segment is an orphan (cleaned
            // on next open) and in-memory state must not claim these
            // records are cold.
            for (rid, _) in &fresh {
                self.entries.remove(rid);
            }
            return Err(e);
        }
        self.demotions += count as u64;
        Ok(count)
    }

    /// Fetch one cold record's encoded bytes, transparently
    /// decrypting/decompressing and verifying the original CRC.
    pub fn fetch(&mut self, record_id: RecordId) -> Result<Option<Vec<u8>>> {
        let Some(entry) = self.entries.get(&record_id).copied() else {
            return Ok(None);
        };
        let seg_path = self.dir.join(format!("seg-{}.bin", entry.segment));
        let mut file = std::fs::File::open(&seg_path)?;
        file.seek(SeekFrom::Start(entry.offset))?;
        let mut stored = vec![0u8; entry.stored_len as usize];
        file.read_exact(&mut stored)?;
        let plain = if entry.encrypted {
            let key = self.key.as_ref().ok_or_else(|| {
                VaziError::new(
                    ErrorCode::AuthenticationFailed,
                    "cold record is encrypted but no key is available",
                )
            })?;
            vazi_crypto::open(key, &cold_aad(record_id), &stored)?
        } else {
            stored
        };
        let encoded = if entry.compressed {
            codec::decompress(&plain, entry.original_len as usize).map_err(|e| {
                VaziError::corrupt(format!(
                    "cold record {} does not decompress: {}",
                    record_id.0, e.message
                ))
            })?
        } else {
            plain
        };
        if encoded.len() != entry.original_len as usize || crc32(&encoded) != entry.original_crc {
            return Err(VaziError::corrupt(format!(
                "cold record {} CRC mismatch",
                record_id.0
            )));
        }
        self.cold_reads += 1;
        Ok(Some(encoded))
    }

    /// Remove entries (promotion / delete / reconciliation). With
    /// `persist`, the manifest rewrite is durable on return and
    /// now-unreferenced segment files are removed best-effort.
    /// Returns how many entries were actually removed.
    pub fn remove_many(&mut self, ids: &[RecordId], persist: bool) -> Result<usize> {
        let mut removed = 0usize;
        for id in ids {
            if self.entries.remove(id).is_some() {
                removed += 1;
            }
        }
        if removed == 0 {
            return Ok(0);
        }
        if persist {
            self.persist_manifest()?;
            self.delete_unreferenced_segments();
        }
        Ok(removed)
    }

    /// Persist the current in-memory manifest (after deferred
    /// removals during WAL replay reconciliation).
    pub fn flush_manifest(&mut self) -> Result<()> {
        if self.entries.is_empty() && !self.dir.join(MANIFEST_NAME).exists() {
            return Ok(()); // never tiered: stay file-free
        }
        self.persist_manifest()?;
        self.delete_unreferenced_segments();
        Ok(())
    }

    fn delete_unreferenced_segments(&self) {
        let referenced: std::collections::HashSet<u64> =
            self.entries.values().map(|e| e.segment).collect();
        if let Ok(read) = std::fs::read_dir(&self.dir) {
            for item in read.flatten() {
                let name = item.file_name().to_string_lossy().into_owned();
                if let Some(id) = name
                    .strip_prefix("seg-")
                    .and_then(|rest| rest.strip_suffix(".bin"))
                    .and_then(|num| num.parse::<u64>().ok())
                {
                    if !referenced.contains(&id) {
                        let _ = std::fs::remove_file(item.path());
                    }
                }
            }
        }
    }

    pub fn note_promotion(&mut self) {
        self.promotions += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classification_thresholds() {
        let policy = TierPolicy {
            warm_after_secs: 100,
            cold_after_secs: 1000,
        };
        assert_eq!(policy.classify(Some(950), 1000), Tier::Hot);
        assert_eq!(policy.classify(Some(900), 1000), Tier::Warm);
        assert_eq!(policy.classify(Some(0), 1000), Tier::Cold);
        assert_eq!(policy.classify(None, 1000), Tier::Cold);
        // Clock skew (last access in the future) reads as hot.
        assert_eq!(policy.classify(Some(2000), 1000), Tier::Hot);
    }

    #[test]
    fn tracker_is_bounded_and_evicts_oldest() {
        let mut tracker = AccessTracker::new(3);
        tracker.record(1, 10);
        tracker.record(2, 20);
        tracker.record(3, 30);
        tracker.record(1, 40);
        tracker.record(4, 50); // evicts id 2 (oldest last access)
        assert_eq!(tracker.len(), 3);
        assert_eq!(tracker.last_access(2), None);
        assert_eq!(tracker.access_count(1), 2);
        assert_eq!(tracker.last_access(4), Some(50));
    }
}
