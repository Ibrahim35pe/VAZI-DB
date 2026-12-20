//! Snapshot envelope + on-disk retention.
//!
//! A snapshot captures the state machine as of `last_included_index`
//! plus the membership in effect at that index, so the Raft log
//! prefix up to that index can be discarded (compaction) and a
//! follower that falls behind the compacted prefix can catch up via
//! InstallSnapshot instead of replaying entries that no longer
//! exist.
//!
//! Format (all integers little-endian):
//! `[magic "VAZISNAP1"][index u64][term u64][member_count u32]
//!  [member_id u64, addr_len u32, addr bytes]...
//!  [payload_len u64][crc32 u32][payload]`
//! The CRC32 covers every byte from `index` through the payload. It
//! is a corruption checksum, not a MAC: authenticity on the wire
//! comes from the AEAD envelope (see `wire`), and a snapshot file
//! modified by someone with disk write access is out of scope.
//! Corrupt/truncated snapshots are rejected, never partially used.
//!
//! Files live in `<raft-dir>/snapshots/snapshot-<index>.snap`,
//! written to a temp file, fsynced, renamed into place, and pruned
//! to the newest `retention` snapshots.

use crate::{LogIndex, NodeId, Term};
use std::path::{Path, PathBuf};

pub const SNAPSHOT_MAGIC: &[u8; 9] = b"VAZISNAP1";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotMeta {
    pub last_included_index: LogIndex,
    pub last_included_term: Term,
    /// Voting members in effect at `last_included_index`, with
    /// their transport addresses when known.
    pub members: Vec<(NodeId, Option<String>)>,
}

#[derive(Debug, Clone)]
pub struct Snapshot {
    pub meta: SnapshotMeta,
    /// Opaque state-machine payload (`Applier::snapshot` output).
    pub payload: Vec<u8>,
}

impl Snapshot {
    pub fn encode(&self) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&self.meta.last_included_index.to_le_bytes());
        body.extend_from_slice(&self.meta.last_included_term.to_le_bytes());
        body.extend_from_slice(&(self.meta.members.len() as u32).to_le_bytes());
        for (id, addr) in &self.meta.members {
            body.extend_from_slice(&id.to_le_bytes());
            match addr {
                Some(addr) => {
                    body.extend_from_slice(&(addr.len() as u32).to_le_bytes());
                    body.extend_from_slice(addr.as_bytes());
                }
                None => body.extend_from_slice(&0u32.to_le_bytes()),
            }
        }
        body.extend_from_slice(&(self.payload.len() as u64).to_le_bytes());
        let crc = {
            let mut crc_input = body.clone();
            crc_input.extend_from_slice(&self.payload);
            vazi_core::crc32(&crc_input)
        };
        let mut out = Vec::with_capacity(9 + body.len() + 4 + self.payload.len());
        out.extend_from_slice(SNAPSHOT_MAGIC);
        out.extend_from_slice(&body);
        out.extend_from_slice(&crc.to_le_bytes());
        out.extend_from_slice(&self.payload);
        out
    }

    /// Parse and checksum-verify a snapshot envelope. Any
    /// corruption, truncation or trailing garbage is an error.
    pub fn decode(data: &[u8]) -> Result<Snapshot, String> {
        let mut pos = 0usize;
        let take = |data: &[u8], pos: &mut usize, n: usize| -> Result<Vec<u8>, String> {
            if *pos + n > data.len() {
                return Err("snapshot truncated".to_string());
            }
            let out = data[*pos..*pos + n].to_vec();
            *pos += n;
            Ok(out)
        };
        if take(data, &mut pos, 9)? != SNAPSHOT_MAGIC {
            return Err("snapshot has bad magic".to_string());
        }
        let header_start = pos;
        let index = u64::from_le_bytes(take(data, &mut pos, 8)?.try_into().unwrap());
        let term = u64::from_le_bytes(take(data, &mut pos, 8)?.try_into().unwrap());
        let member_count =
            u32::from_le_bytes(take(data, &mut pos, 4)?.try_into().unwrap()) as usize;
        if member_count > 10_000 {
            return Err("snapshot member count implausible".to_string());
        }
        let mut members = Vec::with_capacity(member_count);
        for _ in 0..member_count {
            let id = u64::from_le_bytes(take(data, &mut pos, 8)?.try_into().unwrap());
            let addr_len =
                u32::from_le_bytes(take(data, &mut pos, 4)?.try_into().unwrap()) as usize;
            if addr_len > 4096 {
                return Err("snapshot member address too long".to_string());
            }
            let addr = if addr_len == 0 {
                None
            } else {
                Some(
                    String::from_utf8(take(data, &mut pos, addr_len)?)
                        .map_err(|_| "snapshot member address is not UTF-8".to_string())?,
                )
            };
            members.push((id, addr));
        }
        let payload_len = u64::from_le_bytes(take(data, &mut pos, 8)?.try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(take(data, &mut pos, 4)?.try_into().unwrap());
        if data.len() - pos != payload_len {
            return Err(format!(
                "snapshot payload length mismatch: header says {payload_len}, {} bytes present",
                data.len() - pos
            ));
        }
        let payload = data[pos..].to_vec();
        let mut crc_input = data[header_start..pos - 4].to_vec();
        crc_input.extend_from_slice(&payload);
        if vazi_core::crc32(&crc_input) != crc {
            return Err("snapshot checksum mismatch (corrupt snapshot rejected)".to_string());
        }
        Ok(Snapshot {
            meta: SnapshotMeta {
                last_included_index: index,
                last_included_term: term,
                members,
            },
            payload,
        })
    }
}

pub fn snapshots_dir(raft_dir: &Path) -> PathBuf {
    raft_dir.join("snapshots")
}

pub fn snapshot_path(raft_dir: &Path, index: LogIndex) -> PathBuf {
    snapshots_dir(raft_dir).join(format!("snapshot-{index}.snap"))
}

fn fsync_dir(dir: &Path) {
    if let Ok(file) = std::fs::File::open(dir) {
        let _ = file.sync_all();
    }
}

/// Persist `snapshot` atomically (temp + fsync + rename + dir
/// fsync when `sync`), then prune to the newest `retention`
/// snapshots (minimum 1; the newest is never pruned).
pub fn store_snapshot(
    raft_dir: &Path,
    snapshot: &Snapshot,
    retention: usize,
    sync: bool,
) -> Result<PathBuf, String> {
    let dir = snapshots_dir(raft_dir);
    std::fs::create_dir_all(&dir).map_err(|e| format!("create {}: {e}", dir.display()))?;
    let path = snapshot_path(raft_dir, snapshot.meta.last_included_index);
    let tmp = dir.join(format!(
        ".snapshot-{}.tmp-{}",
        snapshot.meta.last_included_index,
        std::process::id()
    ));
    {
        let mut file =
            std::fs::File::create(&tmp).map_err(|e| format!("create snapshot tmp: {e}"))?;
        use std::io::Write;
        file.write_all(&snapshot.encode())
            .map_err(|e| format!("write snapshot: {e}"))?;
        if sync {
            file.sync_all()
                .map_err(|e| format!("fsync snapshot: {e}"))?;
        }
    }
    std::fs::rename(&tmp, &path).map_err(|e| format!("rename snapshot: {e}"))?;
    if sync {
        fsync_dir(&dir);
    }
    prune_snapshots(raft_dir, retention.max(1));
    Ok(path)
}

/// Snapshot files present, ascending by index (parsed from the
/// filename; contents not verified here).
pub fn list_snapshots(raft_dir: &Path) -> Vec<(LogIndex, PathBuf)> {
    let dir = snapshots_dir(raft_dir);
    let mut out = Vec::new();
    if let Ok(entries) = std::fs::read_dir(&dir) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if let Some(rest) = name
                .strip_prefix("snapshot-")
                .and_then(|s| s.strip_suffix(".snap"))
            {
                if let Ok(index) = rest.parse::<LogIndex>() {
                    out.push((index, entry.path()));
                }
            }
        }
    }
    out.sort_by_key(|(index, _)| *index);
    out
}

pub fn prune_snapshots(raft_dir: &Path, retention: usize) {
    let retention = retention.max(1);
    let all = list_snapshots(raft_dir);
    if all.len() > retention {
        for (_, path) in &all[..all.len() - retention] {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// Load and verify the snapshot at exactly `index`, if present.
pub fn load_snapshot(raft_dir: &Path, index: LogIndex) -> Result<Option<Snapshot>, String> {
    let path = snapshot_path(raft_dir, index);
    match std::fs::read(&path) {
        Ok(data) => {
            let snapshot =
                Snapshot::decode(&data).map_err(|e| format!("{}: {e}", path.display()))?;
            if snapshot.meta.last_included_index != index {
                return Err(format!(
                    "{}: snapshot index {} does not match filename index {index}",
                    path.display(),
                    snapshot.meta.last_included_index
                ));
            }
            Ok(Some(snapshot))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("read {}: {e}", path.display())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Snapshot {
        Snapshot {
            meta: SnapshotMeta {
                last_included_index: 42,
                last_included_term: 3,
                members: vec![
                    (1, Some("127.0.0.1:7701".to_string())),
                    (2, None),
                    (3, Some("127.0.0.1:7703".to_string())),
                ],
            },
            payload: b"state-machine-bytes".to_vec(),
        }
    }

    #[test]
    fn snapshot_round_trip_and_corruption_rejected() {
        let snap = sample();
        let encoded = snap.encode();
        let decoded = Snapshot::decode(&encoded).unwrap();
        assert_eq!(decoded.meta, snap.meta);
        assert_eq!(decoded.payload, snap.payload);
        // Flip a payload byte, a header byte, truncate, extend.
        let mut bad = encoded.clone();
        let last = bad.len() - 1;
        bad[last] ^= 1;
        assert!(Snapshot::decode(&bad).is_err());
        let mut bad = encoded.clone();
        bad[12] ^= 1;
        assert!(Snapshot::decode(&bad).is_err());
        assert!(Snapshot::decode(&encoded[..encoded.len() - 3]).is_err());
        let mut bad = encoded.clone();
        bad.push(0);
        assert!(Snapshot::decode(&bad).is_err());
        assert!(Snapshot::decode(b"not a snapshot").is_err());
    }

    #[test]
    fn retention_keeps_newest_n() {
        let dir = std::env::temp_dir().join(format!(
            "vazi-consensus-snap-retention-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        for index in [10, 20, 30, 40] {
            let mut snap = sample();
            snap.meta.last_included_index = index;
            store_snapshot(&dir, &snap, 2, false).unwrap();
        }
        let listed: Vec<LogIndex> = list_snapshots(&dir).into_iter().map(|(i, _)| i).collect();
        assert_eq!(listed, vec![30, 40]);
        assert!(load_snapshot(&dir, 40).unwrap().is_some());
        assert!(load_snapshot(&dir, 10).unwrap().is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
