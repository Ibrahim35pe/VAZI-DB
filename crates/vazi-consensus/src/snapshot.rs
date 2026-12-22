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

/// Default cap on a streamed snapshot's announced total length
/// (64 GiB): a disk-fill guard against a peer announcing an
/// unbounded transfer. Operators with larger state machines raise
/// it via `ClusterConfig::with_max_snapshot_bytes`.
pub const DEFAULT_MAX_SNAPSHOT_BYTES: u64 = 64 * 1024 * 1024 * 1024;

/// Smallest accepted streamed-snapshot chunk. Tiny chunks multiply
/// per-chunk RPCs, CRCs and sidecar entries without bound (a
/// 1-byte chunk size turns a 1 GiB snapshot into a billion
/// chunks), so they are refused at Begin.
pub const MIN_STREAM_CHUNK_BYTES: usize = 4096;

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
        let mut members = Vec::with_capacity(member_count.min(1024));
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

// ---------------------------------------------------------------------------
// WP-4 (Phase 3): streamed, chunked snapshot transfer.
//
// The legacy path ships the whole `VAZISNAP1` envelope in one
// InstallSnapshot frame (<= 320 MiB, fully resident in RAM on both
// sides). This section adds the bounded-memory replacement without
// changing the on-disk envelope format or the legacy RPC:
//
// * Sender (`StreamSender`) reads the snapshot *file* sequentially
//   in `chunk_size` pieces (default 4 MiB, hard cap 16 MiB). It
//   never holds more than one chunk plus a 64 KiB scan buffer, so
//   snapshots larger than the frame cap transfer fine.
// * Receiver (`StreamReceiver`) appends verified chunks to a temp
//   file under `snapshots/`, fsyncs + atomically renames it into
//   place only after the whole-transfer CRC32, the envelope's own
//   CRC32 and the Begin metadata all check out. A corrupt or
//   truncated transfer is rejected whole; nothing partial is ever
//   installed, and the previous snapshot is untouched.
// * Every chunk carries its own CRC32 and its byte offset. A
//   corrupt chunk is rejected with the receiver's expected offset
//   and the transfer resumes from there (retransmit), it does not
//   restart. A duplicate chunk (lost ack) is acked idempotently.
// * Resume survives a receiver restart: a binary sidecar next to
//   the temp file records the transfer identity (index, term,
//   total length, total CRC32, chunk size) and the CRC32 of every
//   accepted chunk. On a repeated Begin for the same snapshot the
//   receiver re-verifies the on-disk prefix chunk by chunk
//   (bounded memory), truncates at the first bad/torn chunk, and
//   reports the resume offset. A Begin for a *different* snapshot
//   discards the stale partial and starts fresh.
// * Compatibility: the streamed format is a new versioned format
//   (`VAZISSTR` v2) gated on the `snapshot-stream-v2` capability
//   (see `choose_transfer_mode`). Peers that do not advertise it
//   keep receiving the legacy single-frame InstallSnapshot when
//   the snapshot fits the frame cap; a snapshot that does not fit
//   is refused for such a peer with an explicit error instead of
//   being truncated or split into a format it cannot parse.
//
// CRC32 here is a corruption checksum, not a MAC — same stance as
// the envelope above: wire authenticity comes from the AEAD
// envelope / mTLS identity layers, not from these checksums.
//
// Integration status (WP-9): WIRED. `wire.rs` carries RPC tags
// 9/10/11 `InstallSnapshotBegin/Chunk/End { term, leader_id,
// frame }` and response tag 6 `SnapshotChunk { term, success,
// received_bytes, error }`; the leader sends them only to peers
// that negotiated `feature::STREAMED_SNAPSHOT` in Hello
// (`choose_transfer_mode` per follower, legacy frame otherwise,
// explicit refusal when a legacy frame cannot fit); the follower
// keeps one `StreamReceiver`, acks resume offsets, and on End
// restores via `Applier::restore_from_snapshot_file` (SQL
// applier streams the unpack). Streamed snapshots are never put
// in the legacy in-RAM `snapshot_cache`.
// ---------------------------------------------------------------------------

/// Capability string a peer advertises (WP-3 Hello) to receive
/// streamed snapshot transfer. Absence means legacy single-frame.
pub const SNAPSHOT_STREAM_CAPABILITY: &str = "snapshot-stream-v2";

/// Default streamed chunk size: 4 MiB, matching replication's
/// snapshot chunking.
pub const DEFAULT_STREAM_CHUNK_BYTES: usize = 4 * 1024 * 1024;
/// Hard cap on one streamed chunk, enforced on encode, decode,
/// sender and receiver so a peer cannot force a huge allocation.
pub const MAX_STREAM_CHUNK_BYTES: usize = 16 * 1024 * 1024;

const STREAM_MAGIC: &[u8; 8] = b"VAZISSTR";
const STREAM_VERSION: u8 = 2;
const SCAN_BUFFER_BYTES: usize = 64 * 1024;

/// Which snapshot transfer a leader may use for one peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransferMode {
    /// Legacy single-frame InstallSnapshot (whole envelope in RAM,
    /// bounded by the frame cap). Kept for old peers.
    LegacySingleFrame,
    /// Chunked `VAZISSTR` v2 streaming (bounded memory, no frame
    /// cap on total size). Only for peers advertising
    /// [`SNAPSHOT_STREAM_CAPABILITY`].
    StreamedV2,
}

/// Pick the transfer mode for a peer. Streamed v2 is used whenever
/// the peer advertised the capability (uniform bounded path); a
/// peer without it gets the legacy frame if the snapshot fits
/// `legacy_frame_cap`, and an explicit error otherwise — never a
/// truncated snapshot and never a format the peer cannot parse.
pub fn choose_transfer_mode<'a>(
    peer_capabilities: impl IntoIterator<Item = &'a str>,
    snapshot_bytes: u64,
    legacy_frame_cap: u64,
) -> Result<TransferMode, String> {
    if peer_capabilities
        .into_iter()
        .any(|cap| cap == SNAPSHOT_STREAM_CAPABILITY)
    {
        return Ok(TransferMode::StreamedV2);
    }
    if snapshot_bytes <= legacy_frame_cap {
        return Ok(TransferMode::LegacySingleFrame);
    }
    Err(format!(
        "snapshot of {snapshot_bytes} bytes exceeds the legacy frame cap of \
         {legacy_frame_cap} bytes and the peer does not advertise \
         {SNAPSHOT_STREAM_CAPABILITY}; upgrade the peer or shrink the snapshot"
    ))
}

/// First frame of a streamed transfer: everything the receiver
/// needs to validate, resume and bound the transfer up front.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamBegin {
    pub meta: SnapshotMeta,
    /// Total envelope bytes that will follow in chunks.
    pub total_len: u64,
    /// CRC32 of the whole envelope byte stream.
    pub total_crc32: u32,
    /// Chunk size the sender will use (last chunk may be short).
    pub chunk_size: u32,
}

/// One chunk of envelope bytes at an absolute offset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamChunk {
    pub offset: u64,
    /// CRC32 of `data` alone.
    pub crc32: u32,
    pub data: Vec<u8>,
}

/// Final frame: repeats the totals so a receiver that missed or
/// mis-parsed Begin still cannot install on mismatched totals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamEnd {
    pub total_len: u64,
    pub total_crc32: u32,
}

/// One streamed-transfer frame. Encoding is exact-length (trailing
/// bytes are rejected), little-endian like the snapshot envelope:
/// `[magic "VAZISSTR"][version u8 = 2][kind u8][body]`, kind
/// 1 = Begin, 2 = Chunk, 3 = End. This is the body a future
/// `wire.rs` RPC tag carries; it is not itself a transport frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamFrame {
    Begin(StreamBegin),
    Chunk(StreamChunk),
    End(StreamEnd),
}

fn put_members(out: &mut Vec<u8>, members: &[(NodeId, Option<String>)]) {
    out.extend_from_slice(&(members.len() as u32).to_le_bytes());
    for (id, addr) in members {
        out.extend_from_slice(&id.to_le_bytes());
        match addr {
            Some(addr) => {
                out.extend_from_slice(&(addr.len() as u32).to_le_bytes());
                out.extend_from_slice(addr.as_bytes());
            }
            None => out.extend_from_slice(&0u32.to_le_bytes()),
        }
    }
}

struct FrameReader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> FrameReader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        if self.pos + n > self.data.len() {
            return Err("stream frame truncated".to_string());
        }
        let out = &self.data[self.pos..self.pos + n];
        self.pos += n;
        Ok(out)
    }
    fn u8(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> Result<u32, String> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64, String> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn members(&mut self) -> Result<Vec<(NodeId, Option<String>)>, String> {
        let count = self.u32()? as usize;
        if count > 10_000 {
            return Err("stream frame member count implausible".to_string());
        }
        let mut members = Vec::with_capacity(count.min(1024));
        for _ in 0..count {
            let id = self.u64()?;
            let addr_len = self.u32()? as usize;
            if addr_len > 4096 {
                return Err("stream frame member address too long".to_string());
            }
            let addr = if addr_len == 0 {
                None
            } else {
                Some(
                    String::from_utf8(self.take(addr_len)?.to_vec())
                        .map_err(|_| "stream frame member address is not UTF-8".to_string())?,
                )
            };
            members.push((id, addr));
        }
        Ok(members)
    }
    fn done(&self) -> Result<(), String> {
        if self.pos != self.data.len() {
            return Err("stream frame has trailing bytes".to_string());
        }
        Ok(())
    }
}

fn validate_chunk_size(chunk_size: usize) -> Result<(), String> {
    if !(MIN_STREAM_CHUNK_BYTES..=MAX_STREAM_CHUNK_BYTES).contains(&chunk_size) {
        return Err(format!(
            "stream chunk size {chunk_size} out of range \
             {MIN_STREAM_CHUNK_BYTES}..={MAX_STREAM_CHUNK_BYTES}"
        ));
    }
    Ok(())
}

impl StreamFrame {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(STREAM_MAGIC);
        out.push(STREAM_VERSION);
        match self {
            StreamFrame::Begin(begin) => {
                out.push(1);
                out.extend_from_slice(&begin.meta.last_included_index.to_le_bytes());
                out.extend_from_slice(&begin.meta.last_included_term.to_le_bytes());
                put_members(&mut out, &begin.meta.members);
                out.extend_from_slice(&begin.total_len.to_le_bytes());
                out.extend_from_slice(&begin.total_crc32.to_le_bytes());
                out.extend_from_slice(&begin.chunk_size.to_le_bytes());
            }
            StreamFrame::Chunk(chunk) => {
                out.push(2);
                out.extend_from_slice(&chunk.offset.to_le_bytes());
                out.extend_from_slice(&chunk.crc32.to_le_bytes());
                out.extend_from_slice(&(chunk.data.len() as u32).to_le_bytes());
                out.extend_from_slice(&chunk.data);
            }
            StreamFrame::End(end) => {
                out.push(3);
                out.extend_from_slice(&end.total_len.to_le_bytes());
                out.extend_from_slice(&end.total_crc32.to_le_bytes());
            }
        }
        out
    }

    pub fn decode(data: &[u8]) -> Result<StreamFrame, String> {
        let mut reader = FrameReader { data, pos: 0 };
        if reader.take(8)? != STREAM_MAGIC {
            return Err("stream frame has bad magic".to_string());
        }
        let version = reader.u8()?;
        if version != STREAM_VERSION {
            return Err(format!(
                "unsupported snapshot stream version {version} (this node speaks {STREAM_VERSION})"
            ));
        }
        let frame = match reader.u8()? {
            1 => {
                let index = reader.u64()?;
                let term = reader.u64()?;
                let members = reader.members()?;
                let total_len = reader.u64()?;
                let total_crc32 = reader.u32()?;
                let chunk_size = reader.u32()?;
                validate_chunk_size(chunk_size as usize)?;
                StreamFrame::Begin(StreamBegin {
                    meta: SnapshotMeta {
                        last_included_index: index,
                        last_included_term: term,
                        members,
                    },
                    total_len,
                    total_crc32,
                    chunk_size,
                })
            }
            2 => {
                let offset = reader.u64()?;
                let crc32 = reader.u32()?;
                let len = reader.u32()? as usize;
                if len > MAX_STREAM_CHUNK_BYTES {
                    return Err(format!(
                        "stream chunk of {len} bytes exceeds cap {MAX_STREAM_CHUNK_BYTES}"
                    ));
                }
                let data = reader.take(len)?.to_vec();
                StreamFrame::Chunk(StreamChunk {
                    offset,
                    crc32,
                    data,
                })
            }
            3 => StreamFrame::End(StreamEnd {
                total_len: reader.u64()?,
                total_crc32: reader.u32()?,
            }),
            kind => return Err(format!("unknown snapshot stream frame kind {kind}")),
        };
        reader.done()?;
        Ok(frame)
    }
}

/// Parsed envelope header plus byte offsets, from a file, without
/// loading the payload.
struct EnvelopeHeader {
    meta: SnapshotMeta,
    payload_len: u64,
    /// Offset of the envelope CRC32 field.
    crc_offset: u64,
    /// Offset where the payload starts (= total header length).
    payload_offset: u64,
    stored_crc32: u32,
}

fn read_exact_at(file: &mut std::fs::File, buf: &mut [u8], what: &str) -> Result<(), String> {
    use std::io::Read;
    file.read_exact(buf)
        .map_err(|e| format!("read snapshot {what}: {e}"))
}

/// Parse just the `VAZISNAP1` header from `file` (positioned at 0),
/// leaving the file positioned at the payload. Bounded memory:
/// only the member list is materialised (capped like `decode`).
fn parse_envelope_header(file: &mut std::fs::File) -> Result<EnvelopeHeader, String> {
    let mut magic = [0u8; 9];
    read_exact_at(file, &mut magic, "magic")?;
    if &magic != SNAPSHOT_MAGIC {
        return Err("snapshot has bad magic".to_string());
    }
    let mut pos: u64 = 9;
    let read_u64 = |file: &mut std::fs::File, pos: &mut u64| -> Result<u64, String> {
        let mut buf = [0u8; 8];
        read_exact_at(file, &mut buf, "header")?;
        *pos += 8;
        Ok(u64::from_le_bytes(buf))
    };
    let read_u32 = |file: &mut std::fs::File, pos: &mut u64| -> Result<u32, String> {
        let mut buf = [0u8; 4];
        read_exact_at(file, &mut buf, "header")?;
        *pos += 4;
        Ok(u32::from_le_bytes(buf))
    };
    let index = read_u64(file, &mut pos)?;
    let term = read_u64(file, &mut pos)?;
    let member_count = read_u32(file, &mut pos)? as usize;
    if member_count > 10_000 {
        return Err("snapshot member count implausible".to_string());
    }
    let mut members = Vec::with_capacity(member_count.min(1024));
    for _ in 0..member_count {
        let id = read_u64(file, &mut pos)?;
        let addr_len = read_u32(file, &mut pos)? as usize;
        if addr_len > 4096 {
            return Err("snapshot member address too long".to_string());
        }
        let addr = if addr_len == 0 {
            None
        } else {
            let mut buf = vec![0u8; addr_len];
            read_exact_at(file, &mut buf, "member address")?;
            pos += addr_len as u64;
            Some(
                String::from_utf8(buf)
                    .map_err(|_| "snapshot member address is not UTF-8".to_string())?,
            )
        };
        members.push((id, addr));
    }
    let payload_len = read_u64(file, &mut pos)?;
    let crc_offset = pos;
    let stored_crc32 = read_u32(file, &mut pos)?;
    Ok(EnvelopeHeader {
        meta: SnapshotMeta {
            last_included_index: index,
            last_included_term: term,
            members,
        },
        payload_len,
        crc_offset,
        payload_offset: pos,
        stored_crc32,
    })
}

/// Stream-verify a snapshot envelope file (header, exact length,
/// envelope CRC32) with bounded memory and return its metadata.
/// This is the file equivalent of [`Snapshot::decode`] for
/// snapshots too large to load. Also returns the whole-file CRC32
/// used by the streamed transfer.
fn verify_envelope_file(path: &Path) -> Result<(SnapshotMeta, u64, u32), String> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file =
        std::fs::File::open(path).map_err(|e| format!("open snapshot {}: {e}", path.display()))?;
    let header =
        parse_envelope_header(&mut file).map_err(|e| format!("{}: {e}", path.display()))?;
    let total_len = file
        .metadata()
        .map_err(|e| format!("stat snapshot {}: {e}", path.display()))?
        .len();
    let expected_len = header
        .payload_offset
        .checked_add(header.payload_len)
        .ok_or_else(|| "snapshot length overflow".to_string())?;
    if total_len != expected_len {
        return Err(format!(
            "{}: snapshot payload length mismatch: header says {} payload bytes, \
             file holds {}",
            path.display(),
            header.payload_len,
            total_len.saturating_sub(header.payload_offset)
        ));
    }
    // One sequential pass computing both CRCs: the whole-file CRC
    // (streamed-transfer total) and the envelope CRC (bytes from
    // `index` through `payload_len`, then the payload — i.e.
    // everything except the magic and the CRC field itself).
    file.seek(SeekFrom::Start(0))
        .map_err(|e| format!("seek snapshot {}: {e}", path.display()))?;
    let mut total_crc = vazi_core::Crc32::new();
    let mut envelope_crc = vazi_core::Crc32::new();
    let mut buf = vec![0u8; SCAN_BUFFER_BYTES];
    let mut pos: u64 = 0;
    loop {
        let n = file
            .read(&mut buf)
            .map_err(|e| format!("read snapshot {}: {e}", path.display()))?;
        if n == 0 {
            break;
        }
        let chunk = &buf[..n];
        total_crc.update(chunk);
        // Feed the envelope CRC the parts of this chunk that are
        // neither magic [0,9) nor the CRC field [crc_offset, +4).
        let start = pos;
        let end = pos + n as u64;
        for (lo, hi) in [(9u64, header.crc_offset), (header.payload_offset, u64::MAX)] {
            let from = start.max(lo);
            let to = end.min(hi);
            if from < to {
                envelope_crc.update(&chunk[(from - start) as usize..(to - start) as usize]);
            }
        }
        pos = end;
    }
    if pos != total_len {
        return Err(format!(
            "{}: snapshot changed size while verifying ({pos} of {total_len} bytes read)",
            path.display()
        ));
    }
    if envelope_crc.finish() != header.stored_crc32 {
        return Err(format!(
            "{}: snapshot checksum mismatch (corrupt snapshot rejected)",
            path.display()
        ));
    }
    Ok((header.meta, total_len, total_crc.finish()))
}

/// Verify a snapshot envelope file with bounded memory; see
/// [`verify_envelope_file`]. Returns the metadata.
pub fn verify_snapshot_file(path: &Path) -> Result<SnapshotMeta, String> {
    Ok(verify_envelope_file(path)?.0)
}

/// Open a snapshot envelope file for streaming payload reads:
/// verifies the whole envelope first (bounded memory), then
/// returns the metadata, a file positioned at the payload start,
/// and the payload length. Callers read at most `payload_len`
/// bytes (e.g. via `Read::take`).
pub fn open_snapshot_payload(path: &Path) -> Result<(SnapshotMeta, std::fs::File, u64), String> {
    use std::io::{Seek, SeekFrom};
    let (meta, _, _) = verify_envelope_file(path)?;
    let mut file =
        std::fs::File::open(path).map_err(|e| format!("open snapshot {}: {e}", path.display()))?;
    let header = parse_envelope_header(&mut file)?;
    file.seek(SeekFrom::Start(header.payload_offset))
        .map_err(|e| format!("seek snapshot payload {}: {e}", path.display()))?;
    Ok((meta, file, header.payload_len))
}

/// Write a `VAZISNAP1` envelope file whose payload is streamed
/// from `payload_path`, with bounded memory (the payload is copied
/// in 64 KiB pieces and the CRC field is patched by seeking back).
/// Written via temp file + fsync (when `sync`) + rename, like
/// [`store_snapshot`]. Returns the total envelope length.
pub fn write_snapshot_envelope_file(
    meta: &SnapshotMeta,
    payload_path: &Path,
    out_path: &Path,
    sync: bool,
) -> Result<u64, String> {
    use std::io::{Read, Seek, SeekFrom, Write};
    if meta.members.len() > 10_000 {
        return Err("snapshot member count implausible".to_string());
    }
    for (_, addr) in &meta.members {
        if let Some(addr) = addr {
            if addr.len() > 4096 {
                return Err("snapshot member address too long".to_string());
            }
        }
    }
    let payload_len = std::fs::metadata(payload_path)
        .map_err(|e| format!("stat payload {}: {e}", payload_path.display()))?
        .len();
    // Header body (everything the envelope CRC covers before the
    // payload): index, term, members, payload_len.
    let mut body = Vec::new();
    body.extend_from_slice(&meta.last_included_index.to_le_bytes());
    body.extend_from_slice(&meta.last_included_term.to_le_bytes());
    put_members(&mut body, &meta.members);
    body.extend_from_slice(&payload_len.to_le_bytes());

    let parent = out_path.parent().unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent).map_err(|e| format!("create {}: {e}", parent.display()))?;
    let tmp = parent.join(format!(".snapshot-envelope.tmp-{}", std::process::id()));
    let result = (|| -> Result<u64, String> {
        let mut out =
            std::fs::File::create(&tmp).map_err(|e| format!("create snapshot tmp: {e}"))?;
        out.write_all(SNAPSHOT_MAGIC)
            .and_then(|_| out.write_all(&body))
            .and_then(|_| out.write_all(&0u32.to_le_bytes())) // CRC placeholder
            .map_err(|e| format!("write snapshot header: {e}"))?;
        let mut crc = vazi_core::Crc32::new();
        crc.update(&body);
        let mut payload = std::fs::File::open(payload_path)
            .map_err(|e| format!("open payload {}: {e}", payload_path.display()))?;
        let mut buf = vec![0u8; SCAN_BUFFER_BYTES];
        let mut copied: u64 = 0;
        loop {
            let n = payload
                .read(&mut buf)
                .map_err(|e| format!("read payload {}: {e}", payload_path.display()))?;
            if n == 0 {
                break;
            }
            crc.update(&buf[..n]);
            out.write_all(&buf[..n])
                .map_err(|e| format!("write snapshot payload: {e}"))?;
            copied += n as u64;
        }
        if copied != payload_len {
            return Err(format!(
                "payload {} changed size while writing snapshot ({copied} of {payload_len} bytes)",
                payload_path.display()
            ));
        }
        out.seek(SeekFrom::Start(9 + body.len() as u64))
            .map_err(|e| format!("seek snapshot crc: {e}"))?;
        out.write_all(&crc.finish().to_le_bytes())
            .map_err(|e| format!("write snapshot crc: {e}"))?;
        if sync {
            out.sync_all().map_err(|e| format!("fsync snapshot: {e}"))?;
        }
        drop(out);
        std::fs::rename(&tmp, out_path).map_err(|e| format!("rename snapshot: {e}"))?;
        if sync {
            fsync_dir(parent);
        }
        Ok(9 + body.len() as u64 + 4 + payload_len)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    result
}

/// Sender side of a streamed transfer over one snapshot file.
/// Opening verifies the envelope (bounded memory) and computes the
/// whole-file CRC32 for Begin/End, so a corrupt local snapshot is
/// never offered to a peer. Chunks are read on demand; at most one
/// chunk is resident.
pub struct StreamSender {
    file: std::fs::File,
    begin: StreamBegin,
    next_offset: u64,
}

impl StreamSender {
    pub fn open(path: &Path, chunk_size: usize) -> Result<StreamSender, String> {
        validate_chunk_size(chunk_size)?;
        let (meta, total_len, total_crc32) = verify_envelope_file(path)?;
        let file = std::fs::File::open(path)
            .map_err(|e| format!("open snapshot {}: {e}", path.display()))?;
        Ok(StreamSender {
            file,
            begin: StreamBegin {
                meta,
                total_len,
                total_crc32,
                chunk_size: chunk_size as u32,
            },
            next_offset: 0,
        })
    }

    pub fn begin_frame(&self) -> StreamFrame {
        StreamFrame::Begin(self.begin.clone())
    }

    pub fn end_frame(&self) -> StreamFrame {
        StreamFrame::End(StreamEnd {
            total_len: self.begin.total_len,
            total_crc32: self.begin.total_crc32,
        })
    }

    pub fn meta(&self) -> &SnapshotMeta {
        &self.begin.meta
    }

    pub fn total_len(&self) -> u64 {
        self.begin.total_len
    }

    /// Offset the next chunk will be read from.
    pub fn next_offset(&self) -> u64 {
        self.next_offset
    }

    /// Reposition to a receiver-reported resume offset. Must be
    /// chunk-aligned or exactly `total_len` (transfer complete);
    /// anything else would desynchronise chunk boundaries.
    pub fn seek_to(&mut self, offset: u64) -> Result<(), String> {
        use std::io::{Seek, SeekFrom};
        let chunk = self.begin.chunk_size as u64;
        if offset > self.begin.total_len {
            return Err(format!(
                "resume offset {offset} beyond snapshot length {}",
                self.begin.total_len
            ));
        }
        if offset != self.begin.total_len && !offset.is_multiple_of(chunk) {
            return Err(format!(
                "resume offset {offset} is not chunk-aligned (chunk size {chunk})"
            ));
        }
        self.file
            .seek(SeekFrom::Start(offset))
            .map_err(|e| format!("seek snapshot for resume: {e}"))?;
        self.next_offset = offset;
        Ok(())
    }

    /// Next chunk, or `None` when the whole envelope has been
    /// sent. Each call reads at most `chunk_size` bytes from disk.
    pub fn next_chunk(&mut self) -> Option<Result<StreamChunk, String>> {
        use std::io::Read;
        if self.next_offset >= self.begin.total_len {
            return None;
        }
        let want =
            ((self.begin.total_len - self.next_offset).min(self.begin.chunk_size as u64)) as usize;
        let mut data = vec![0u8; want];
        match self.file.read_exact(&mut data) {
            Ok(()) => {
                let chunk = StreamChunk {
                    offset: self.next_offset,
                    crc32: vazi_core::crc32(&data),
                    data,
                };
                self.next_offset += want as u64;
                Some(Ok(chunk))
            }
            Err(e) => Some(Err(format!(
                "read snapshot chunk at {}: {e}",
                self.next_offset
            ))),
        }
    }
}

/// Receiver limits/durability for one streamed transfer.
#[derive(Debug, Clone)]
pub struct StreamReceiverConfig {
    /// fsync the temp file and sidecar after every accepted chunk
    /// (and before the final rename). With `sync = false` a crash
    /// may lose recent chunks; resume re-verifies the on-disk
    /// prefix against the sidecar CRCs and truncates anything
    /// torn, so integrity never depends on this flag — only how
    /// much is retransmitted.
    pub sync: bool,
    /// Snapshots retained after install (newest N, minimum 1),
    /// same semantics as [`store_snapshot`].
    pub retention: usize,
    /// Optional cap on the announced total length, checked at
    /// Begin before any bytes are written (disk-fill guard).
    pub max_total_len: Option<u64>,
}

impl Default for StreamReceiverConfig {
    fn default() -> Self {
        StreamReceiverConfig {
            sync: true,
            retention: 3,
            max_total_len: Some(DEFAULT_MAX_SNAPSHOT_BYTES),
        }
    }
}

/// Acknowledgement for one accepted (or duplicate) chunk: the
/// offset the sender should continue from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkAck {
    pub received_bytes: u64,
    pub complete: bool,
}

/// Why a chunk (or End) was rejected. `expected_offset` is the
/// resume point the sender should retransmit from; rejection
/// never advances or corrupts receiver state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamReceiveError {
    /// Chunk CRC32 mismatch: bytes were corrupted in transit.
    /// Receiver state is unchanged; retransmit from
    /// `expected_offset`.
    CorruptChunk {
        offset: u64,
        expected_offset: u64,
    },
    /// Chunk does not start where the receiver needs bytes (gap,
    /// or a partial overlap). Retransmit from `expected_offset`.
    OutOfOrder {
        expected_offset: u64,
        got_offset: u64,
    },
    /// End arrived before all bytes: partial is kept for resume.
    Incomplete {
        received_bytes: u64,
        total_len: u64,
    },
    /// Protocol violation (bad lengths, mismatched totals, …).
    Invalid(String),
    Io(String),
}

impl StreamReceiveError {
    /// Offset the sender should resume from, when meaningful.
    pub fn expected_offset(&self) -> Option<u64> {
        match self {
            StreamReceiveError::CorruptChunk {
                expected_offset, ..
            } => Some(*expected_offset),
            StreamReceiveError::OutOfOrder {
                expected_offset, ..
            } => Some(*expected_offset),
            StreamReceiveError::Incomplete { received_bytes, .. } => Some(*received_bytes),
            _ => None,
        }
    }
}

impl std::fmt::Display for StreamReceiveError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StreamReceiveError::CorruptChunk {
                offset,
                expected_offset,
            } => write!(
                f,
                "snapshot chunk at offset {offset} failed its checksum; \
                 retransmit from {expected_offset}"
            ),
            StreamReceiveError::OutOfOrder {
                expected_offset,
                got_offset,
            } => write!(
                f,
                "snapshot chunk out of order: expected offset {expected_offset}, \
                 got {got_offset}"
            ),
            StreamReceiveError::Incomplete {
                received_bytes,
                total_len,
            } => write!(
                f,
                "snapshot stream incomplete: {received_bytes} of {total_len} bytes received"
            ),
            StreamReceiveError::Invalid(msg) | StreamReceiveError::Io(msg) => write!(f, "{msg}"),
        }
    }
}

impl std::error::Error for StreamReceiveError {}

const STREAM_SIDECAR_MAGIC: &[u8; 8] = b"VAZISST1";
const STREAM_SIDECAR_HEADER_BYTES: u64 = 8 + 8 + 8 + 8 + 4 + 4;

fn stream_tmp_path(raft_dir: &Path, index: LogIndex) -> PathBuf {
    snapshots_dir(raft_dir).join(format!(".snapshot-{index}.stream-tmp"))
}

fn stream_sidecar_path(raft_dir: &Path, index: LogIndex) -> PathBuf {
    snapshots_dir(raft_dir).join(format!(".snapshot-{index}.stream-state"))
}

/// Delete any partial streamed transfer for `index` (temp file +
/// sidecar). Returns whether anything was removed. Installed
/// snapshots are never touched.
pub fn discard_partial_stream(raft_dir: &Path, index: LogIndex) -> bool {
    let tmp_removed = std::fs::remove_file(stream_tmp_path(raft_dir, index)).is_ok();
    let sidecar_removed = std::fs::remove_file(stream_sidecar_path(raft_dir, index)).is_ok();
    tmp_removed || sidecar_removed
}

fn sidecar_header(begin: &StreamBegin) -> Vec<u8> {
    let mut out = Vec::with_capacity(STREAM_SIDECAR_HEADER_BYTES as usize);
    out.extend_from_slice(STREAM_SIDECAR_MAGIC);
    out.extend_from_slice(&begin.meta.last_included_index.to_le_bytes());
    out.extend_from_slice(&begin.meta.last_included_term.to_le_bytes());
    out.extend_from_slice(&begin.total_len.to_le_bytes());
    out.extend_from_slice(&begin.total_crc32.to_le_bytes());
    out.extend_from_slice(&begin.chunk_size.to_le_bytes());
    out
}

/// Read a sidecar: transfer identity + per-chunk CRCs. `None` if
/// absent or malformed (a malformed sidecar means the partial
/// cannot be trusted and is discarded by the caller).
fn read_sidecar(path: &Path) -> Option<(StreamBegin, Vec<u32>)> {
    let data = std::fs::read(path).ok()?;
    if (data.len() as u64) < STREAM_SIDECAR_HEADER_BYTES
        || !(data.len() as u64 - STREAM_SIDECAR_HEADER_BYTES).is_multiple_of(4)
        || &data[..8] != STREAM_SIDECAR_MAGIC
    {
        return None;
    }
    let u64_at = |pos: usize| u64::from_le_bytes(data[pos..pos + 8].try_into().unwrap());
    let u32_at = |pos: usize| u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap());
    let begin = StreamBegin {
        meta: SnapshotMeta {
            last_included_index: u64_at(8),
            last_included_term: u64_at(16),
            members: Vec::new(), // identity check does not need members
        },
        total_len: u64_at(24),
        total_crc32: u32_at(32),
        chunk_size: u32_at(36),
    };
    let crcs = data[STREAM_SIDECAR_HEADER_BYTES as usize..]
        .as_chunks::<4>()
        .0
        .iter()
        .map(|c| u32::from_le_bytes(*c))
        .collect();
    Some((begin, crcs))
}

fn same_transfer(a: &StreamBegin, b: &StreamBegin) -> bool {
    a.meta.last_included_index == b.meta.last_included_index
        && a.meta.last_included_term == b.meta.last_included_term
        && a.total_len == b.total_len
        && a.total_crc32 == b.total_crc32
        && a.chunk_size == b.chunk_size
}

/// Receiver side of a streamed transfer. Dropping it without
/// [`StreamReceiver::finish`] or [`StreamReceiver::abort`] leaves
/// the partial on disk for a later resume (e.g. connection cut);
/// nothing is installed until `finish` verifies everything.
pub struct StreamReceiver {
    raft_dir: PathBuf,
    begin: StreamBegin,
    config: StreamReceiverConfig,
    tmp_file: std::fs::File,
    sidecar_file: std::fs::File,
    received: u64,
    chunk_crcs: Vec<u32>,
}

impl StreamReceiver {
    /// Start (or resume) receiving the snapshot announced by
    /// `begin`. Returns the receiver and the resume offset: bytes
    /// already verified on disk from an earlier interrupted
    /// transfer of the *same* snapshot (0 for a fresh transfer).
    /// A stale partial for a different snapshot at the same index
    /// is discarded.
    pub fn begin(
        raft_dir: &Path,
        begin: StreamBegin,
        config: StreamReceiverConfig,
    ) -> Result<(StreamReceiver, u64), StreamReceiveError> {
        use std::io::{Read, Seek, SeekFrom, Write};
        validate_chunk_size(begin.chunk_size as usize).map_err(StreamReceiveError::Invalid)?;
        // Smallest legal envelope: magic + index + term + member
        // count + payload_len + crc, empty payload, no members.
        if begin.total_len < 9 + 8 + 8 + 4 + 8 + 4 {
            return Err(StreamReceiveError::Invalid(format!(
                "snapshot stream total length {} is smaller than an envelope header",
                begin.total_len
            )));
        }
        if let Some(max) = config.max_total_len {
            if begin.total_len > max {
                return Err(StreamReceiveError::Invalid(format!(
                    "snapshot stream total length {} exceeds receiver cap {max}",
                    begin.total_len
                )));
            }
        }
        let dir = snapshots_dir(raft_dir);
        std::fs::create_dir_all(&dir)
            .map_err(|e| StreamReceiveError::Io(format!("create {}: {e}", dir.display())))?;
        let index = begin.meta.last_included_index;
        let tmp_path = stream_tmp_path(raft_dir, index);
        let sidecar_path = stream_sidecar_path(raft_dir, index);

        // Resume only an identical transfer whose on-disk prefix
        // still verifies chunk by chunk; truncate at the first
        // torn/corrupt chunk.
        let mut received: u64 = 0;
        let mut chunk_crcs: Vec<u32> = Vec::new();
        let resumable = match read_sidecar(&sidecar_path) {
            Some((stored, crcs)) if same_transfer(&stored, &begin) => Some(crcs),
            _ => None,
        };
        if let Some(stored_crcs) = resumable {
            if let Ok(mut tmp) = std::fs::File::open(&tmp_path) {
                let chunk_size = begin.chunk_size as u64;
                let mut buf = vec![0u8; begin.chunk_size as usize];
                for crc in stored_crcs {
                    if received >= begin.total_len {
                        break;
                    }
                    let want = (begin.total_len - received).min(chunk_size) as usize;
                    if tmp.read_exact(&mut buf[..want]).is_err()
                        || vazi_core::crc32(&buf[..want]) != crc
                    {
                        break;
                    }
                    chunk_crcs.push(crc);
                    received += want as u64;
                }
            }
        }

        let mut tmp_file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&tmp_path)
            .map_err(|e| StreamReceiveError::Io(format!("open snapshot stream tmp: {e}")))?;
        tmp_file
            .set_len(received)
            .and_then(|_| tmp_file.seek(SeekFrom::Start(received)))
            .map_err(|e| StreamReceiveError::Io(format!("truncate snapshot stream tmp: {e}")))?;

        let mut sidecar_file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&sidecar_path)
            .map_err(|e| StreamReceiveError::Io(format!("open snapshot stream sidecar: {e}")))?;
        sidecar_file
            .write_all(&sidecar_header(&begin))
            .and_then(|_| {
                for crc in &chunk_crcs {
                    sidecar_file.write_all(&crc.to_le_bytes())?;
                }
                Ok(())
            })
            .map_err(|e| StreamReceiveError::Io(format!("write snapshot stream sidecar: {e}")))?;
        if config.sync {
            tmp_file
                .sync_all()
                .and_then(|_| sidecar_file.sync_all())
                .map_err(|e| StreamReceiveError::Io(format!("fsync snapshot stream state: {e}")))?;
        }

        Ok((
            StreamReceiver {
                raft_dir: raft_dir.to_path_buf(),
                begin,
                config,
                tmp_file,
                sidecar_file,
                received,
                chunk_crcs,
            },
            received,
        ))
    }

    pub fn received_bytes(&self) -> u64 {
        self.received
    }

    pub fn begin_info(&self) -> &StreamBegin {
        &self.begin
    }

    fn expected_chunk_len(&self, offset: u64) -> u64 {
        (self.begin.total_len - offset).min(self.begin.chunk_size as u64)
    }

    /// Accept one chunk. Corrupt/out-of-order chunks are rejected
    /// with the expected offset and leave state unchanged, so the
    /// sender retransmits from there. A fully-duplicate chunk
    /// (lost ack) is acked without rewriting.
    pub fn accept_chunk(&mut self, chunk: &StreamChunk) -> Result<ChunkAck, StreamReceiveError> {
        use std::io::{Seek, SeekFrom, Write};
        if chunk.data.len() > self.begin.chunk_size as usize {
            return Err(StreamReceiveError::Invalid(format!(
                "snapshot chunk of {} bytes exceeds announced chunk size {}",
                chunk.data.len(),
                self.begin.chunk_size
            )));
        }
        if vazi_core::crc32(&chunk.data) != chunk.crc32 {
            return Err(StreamReceiveError::CorruptChunk {
                offset: chunk.offset,
                expected_offset: self.received,
            });
        }
        let chunk_end = chunk
            .offset
            .checked_add(chunk.data.len() as u64)
            .ok_or_else(|| StreamReceiveError::Invalid("chunk offset overflow".into()))?;
        if chunk_end <= self.received {
            // Duplicate of already-verified bytes. It must still be
            // a whole chunk at a chunk boundary; the whole-transfer
            // CRC at End remains the final arbiter.
            if !chunk.offset.is_multiple_of(self.begin.chunk_size as u64)
                || chunk.data.len() as u64 != self.expected_chunk_len(chunk.offset)
            {
                return Err(StreamReceiveError::OutOfOrder {
                    expected_offset: self.received,
                    got_offset: chunk.offset,
                });
            }
            return Ok(ChunkAck {
                received_bytes: self.received,
                complete: self.received == self.begin.total_len,
            });
        }
        if chunk.offset != self.received {
            return Err(StreamReceiveError::OutOfOrder {
                expected_offset: self.received,
                got_offset: chunk.offset,
            });
        }
        if chunk.data.len() as u64 != self.expected_chunk_len(chunk.offset) {
            return Err(StreamReceiveError::Invalid(format!(
                "snapshot chunk at offset {} has {} bytes, expected {} \
                 (only the final chunk may be short)",
                chunk.offset,
                chunk.data.len(),
                self.expected_chunk_len(chunk.offset)
            )));
        }
        self.tmp_file
            .seek(SeekFrom::Start(self.received))
            .and_then(|_| self.tmp_file.write_all(&chunk.data))
            .map_err(|e| StreamReceiveError::Io(format!("write snapshot chunk: {e}")))?;
        if self.config.sync {
            self.tmp_file
                .sync_all()
                .map_err(|e| StreamReceiveError::Io(format!("fsync snapshot chunk: {e}")))?;
        }
        self.sidecar_file
            .seek(SeekFrom::Start(
                STREAM_SIDECAR_HEADER_BYTES + 4 * self.chunk_crcs.len() as u64,
            ))
            .and_then(|_| self.sidecar_file.write_all(&chunk.crc32.to_le_bytes()))
            .map_err(|e| StreamReceiveError::Io(format!("write snapshot stream sidecar: {e}")))?;
        if self.config.sync {
            self.sidecar_file.sync_all().map_err(|e| {
                StreamReceiveError::Io(format!("fsync snapshot stream sidecar: {e}"))
            })?;
        }
        self.chunk_crcs.push(chunk.crc32);
        self.received = chunk_end;
        Ok(ChunkAck {
            received_bytes: self.received,
            complete: self.received == self.begin.total_len,
        })
    }

    /// Finish the transfer: verify totals, whole-transfer CRC,
    /// envelope CRC and Begin metadata, then atomically install
    /// as `snapshots/snapshot-<index>.snap` and prune retention.
    /// On verification failure the partial is deleted and nothing
    /// is installed. On `Incomplete`/mismatched End the partial is
    /// kept so the sender can resume.
    pub fn finish(self, end: StreamEnd) -> Result<PathBuf, StreamReceiveError> {
        if end.total_len != self.begin.total_len || end.total_crc32 != self.begin.total_crc32 {
            return Err(StreamReceiveError::Invalid(format!(
                "snapshot stream End totals ({}, {:#010x}) do not match Begin ({}, {:#010x})",
                end.total_len, end.total_crc32, self.begin.total_len, self.begin.total_crc32
            )));
        }
        if self.received != self.begin.total_len {
            return Err(StreamReceiveError::Incomplete {
                received_bytes: self.received,
                total_len: self.begin.total_len,
            });
        }
        let index = self.begin.meta.last_included_index;
        let tmp_path = stream_tmp_path(&self.raft_dir, index);
        let sidecar_path = stream_sidecar_path(&self.raft_dir, index);
        if self.config.sync {
            self.tmp_file
                .sync_all()
                .map_err(|e| StreamReceiveError::Io(format!("fsync snapshot stream tmp: {e}")))?;
        }
        drop(self.tmp_file);
        drop(self.sidecar_file);

        let verified = verify_envelope_file(&tmp_path).and_then(|(meta, total_len, crc)| {
            if meta != self.begin.meta {
                return Err(format!(
                    "snapshot envelope metadata {meta:?} does not match stream Begin {:?}",
                    self.begin.meta
                ));
            }
            if total_len != self.begin.total_len || crc != self.begin.total_crc32 {
                return Err("snapshot stream whole-transfer checksum mismatch".to_string());
            }
            Ok(())
        });
        if let Err(e) = verified {
            let _ = std::fs::remove_file(&tmp_path);
            let _ = std::fs::remove_file(&sidecar_path);
            return Err(StreamReceiveError::Invalid(format!(
                "streamed snapshot rejected, nothing installed: {e}"
            )));
        }
        let installed = snapshot_path(&self.raft_dir, index);
        std::fs::rename(&tmp_path, &installed)
            .map_err(|e| StreamReceiveError::Io(format!("install streamed snapshot: {e}")))?;
        let _ = std::fs::remove_file(&sidecar_path);
        if self.config.sync {
            fsync_dir(&snapshots_dir(&self.raft_dir));
        }
        prune_snapshots(&self.raft_dir, self.config.retention.max(1));
        Ok(installed)
    }

    /// Abandon the transfer and delete the partial. Installed
    /// snapshots are untouched.
    pub fn abort(self) {
        let index = self.begin.meta.last_included_index;
        let raft_dir = self.raft_dir.clone();
        drop(self.tmp_file);
        drop(self.sidecar_file);
        discard_partial_stream(&raft_dir, index);
    }
}

#[cfg(test)]
mod stream_limit_tests {
    use super::*;

    fn begin(total_len: u64, chunk_size: u32) -> StreamBegin {
        StreamBegin {
            meta: SnapshotMeta {
                last_included_index: 7,
                last_included_term: 1,
                members: vec![(1, None)],
            },
            total_len,
            total_crc32: 0,
            chunk_size,
        }
    }

    #[test]
    fn streamed_snapshot_size_and_chunk_limits() {
        let dir = std::env::temp_dir().join(format!(
            "vazi-snapshot-stream-limits-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        // Default receiver config is bounded.
        assert_eq!(
            StreamReceiverConfig::default().max_total_len,
            Some(DEFAULT_MAX_SNAPSHOT_BYTES)
        );
        // Oversize announcement refused before writing anything.
        let config = StreamReceiverConfig {
            max_total_len: Some(1024),
            ..StreamReceiverConfig::default()
        };
        assert!(StreamReceiver::begin(&dir, begin(2048, 4096), config).is_err());
        // Tiny chunks refused (chunk-count amplification).
        assert!(
            StreamReceiver::begin(&dir, begin(1024, 1), StreamReceiverConfig::default()).is_err()
        );
        assert!(
            StreamReceiver::begin(&dir, begin(1024, 4095), StreamReceiverConfig::default())
                .is_err()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
