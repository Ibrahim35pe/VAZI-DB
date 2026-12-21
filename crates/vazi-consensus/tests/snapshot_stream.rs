//! WP-4 (Phase 3): streamed chunked snapshot transfer.
//!
//! Real files and a real SQL database throughout — no mocks. The
//! "small frame cap" is a test-configured 64 KiB legacy cap with
//! 4 KiB stream chunks, so a ~300 KiB snapshot is far above what a
//! legacy single frame could carry under that cap, exactly like a
//! >320 MiB snapshot under the production cap.

use std::path::{Path, PathBuf};
use vazi_consensus::snapshot::{
    choose_transfer_mode, discard_partial_stream, load_snapshot, snapshot_path, store_snapshot,
    verify_snapshot_file, write_snapshot_envelope_file, Snapshot, SnapshotMeta, StreamFrame,
    StreamReceiveError, StreamReceiver, StreamReceiverConfig, StreamSender, TransferMode,
    MAX_STREAM_CHUNK_BYTES, SNAPSHOT_STREAM_CAPABILITY,
};
use vazi_consensus::sql::SqlApplier;
use vazi_consensus::Applier;

const CHUNK: usize = 4096;
const SMALL_FRAME_CAP: u64 = 64 * 1024;

fn base_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "vazi-consensus-snapshot-stream-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Deterministic non-trivial payload (xorshift), so byte equality
/// checks cannot pass on zeros/repeats.
fn payload(len: usize, seed: u64) -> Vec<u8> {
    let mut state = seed | 1;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 32) as u8
        })
        .collect()
}

fn meta(index: u64) -> SnapshotMeta {
    SnapshotMeta {
        last_included_index: index,
        last_included_term: 7,
        members: vec![
            (1, Some("127.0.0.1:7701".to_string())),
            (2, Some("node2.example:7702".to_string())),
            (3, None),
        ],
    }
}

/// Write a snapshot envelope file via the streaming writer and
/// return (path, envelope bytes for equality checks).
fn write_envelope(dir: &Path, index: u64, payload_bytes: &[u8]) -> (PathBuf, Vec<u8>) {
    let payload_path = dir.join(format!("payload-{index}.bin"));
    std::fs::write(&payload_path, payload_bytes).unwrap();
    let envelope_path = dir.join(format!("envelope-{index}.snap"));
    let total =
        write_snapshot_envelope_file(&meta(index), &payload_path, &envelope_path, true).unwrap();
    let bytes = std::fs::read(&envelope_path).unwrap();
    assert_eq!(total, bytes.len() as u64);
    (envelope_path, bytes)
}

fn config() -> StreamReceiverConfig {
    StreamReceiverConfig {
        sync: true,
        retention: 3,
        max_total_len: None,
    }
}

/// Drive one full transfer through encoded frame bytes (the exact
/// bytes a wire RPC would carry), asserting every chunk frame is
/// far below the small legacy frame cap.
fn transfer(sender: &mut StreamSender, raft_dir: &Path) -> PathBuf {
    let begin = match StreamFrame::decode(&sender.begin_frame().encode()).unwrap() {
        StreamFrame::Begin(begin) => begin,
        other => panic!("expected Begin, got {other:?}"),
    };
    let (mut receiver, resume) = StreamReceiver::begin(raft_dir, begin, config()).unwrap();
    sender.seek_to(resume).unwrap();
    while let Some(chunk) = sender.next_chunk() {
        let frame = StreamFrame::Chunk(chunk.unwrap());
        let encoded = frame.encode();
        assert!(
            (encoded.len() as u64) < SMALL_FRAME_CAP,
            "chunk frame of {} bytes must stay under the small frame cap",
            encoded.len()
        );
        let decoded = match StreamFrame::decode(&encoded).unwrap() {
            StreamFrame::Chunk(chunk) => chunk,
            other => panic!("expected Chunk, got {other:?}"),
        };
        receiver.accept_chunk(&decoded).unwrap();
    }
    let end = match StreamFrame::decode(&sender.end_frame().encode()).unwrap() {
        StreamFrame::End(end) => end,
        other => panic!("expected End, got {other:?}"),
    };
    receiver.finish(end).unwrap()
}

#[test]
fn streamed_snapshot_larger_than_small_frame_cap_round_trip() {
    let dir = base_dir("round-trip");
    let data = payload(300_000, 0x5eed);
    let (envelope_path, envelope_bytes) = write_envelope(&dir, 42, &data);
    assert!(
        envelope_bytes.len() as u64 > SMALL_FRAME_CAP,
        "test snapshot must exceed the small frame cap"
    );

    // Capability gate: old peer + oversize = explicit refusal;
    // old peer + fits = legacy; capable peer = streamed.
    assert!(choose_transfer_mode([], envelope_bytes.len() as u64, SMALL_FRAME_CAP).is_err());
    assert_eq!(
        choose_transfer_mode([], SMALL_FRAME_CAP, SMALL_FRAME_CAP).unwrap(),
        TransferMode::LegacySingleFrame
    );
    assert_eq!(
        choose_transfer_mode(
            [SNAPSHOT_STREAM_CAPABILITY],
            envelope_bytes.len() as u64,
            SMALL_FRAME_CAP
        )
        .unwrap(),
        TransferMode::StreamedV2
    );

    let raft_dir = dir.join("follower-raft");
    let mut sender = StreamSender::open(&envelope_path, CHUNK).unwrap();
    assert_eq!(sender.total_len(), envelope_bytes.len() as u64);
    let installed = transfer(&mut sender, &raft_dir);
    assert_eq!(installed, snapshot_path(&raft_dir, 42));
    assert_eq!(std::fs::read(&installed).unwrap(), envelope_bytes);
    let loaded = load_snapshot(&raft_dir, 42).unwrap().unwrap();
    assert_eq!(loaded.meta, meta(42));
    assert_eq!(loaded.payload, data);
    // No partial state left behind.
    assert!(!discard_partial_stream(&raft_dir, 42));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn corrupt_chunk_rejected_then_retransmit_resumes() {
    let dir = base_dir("corrupt-chunk");
    let data = payload(50_000, 0xc0ffee);
    let (envelope_path, envelope_bytes) = write_envelope(&dir, 9, &data);
    let raft_dir = dir.join("raft");
    let mut sender = StreamSender::open(&envelope_path, CHUNK).unwrap();
    let begin = match sender.begin_frame() {
        StreamFrame::Begin(begin) => begin,
        _ => unreachable!(),
    };
    let (mut receiver, resume) = StreamReceiver::begin(&raft_dir, begin, config()).unwrap();
    assert_eq!(resume, 0);

    // Accept two good chunks, then flip a byte in the third
    // (chunk CRC now mismatches): rejected, state unchanged.
    for _ in 0..2 {
        receiver
            .accept_chunk(&sender.next_chunk().unwrap().unwrap())
            .unwrap();
    }
    let good = sender.next_chunk().unwrap().unwrap();
    let mut bad = good.clone();
    bad.data[10] ^= 0xff;
    let err = receiver.accept_chunk(&bad).unwrap_err();
    assert_eq!(
        err,
        StreamReceiveError::CorruptChunk {
            offset: good.offset,
            expected_offset: 2 * CHUNK as u64,
        }
    );
    assert_eq!(receiver.received_bytes(), 2 * CHUNK as u64);

    // Retransmit the good chunk and finish the transfer.
    receiver.accept_chunk(&good).unwrap();
    while let Some(chunk) = sender.next_chunk() {
        receiver.accept_chunk(&chunk.unwrap()).unwrap();
    }
    let end = match sender.end_frame() {
        StreamFrame::End(end) => end,
        _ => unreachable!(),
    };
    let installed = receiver.finish(end).unwrap();
    assert_eq!(std::fs::read(installed).unwrap(), envelope_bytes);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn chunk_with_valid_crc_but_wrong_bytes_rejected_at_finish() {
    let dir = base_dir("wrong-bytes");
    let data = payload(30_000, 0xbad5eed);
    let (envelope_path, _) = write_envelope(&dir, 11, &data);
    // A previous good snapshot at a lower index must survive.
    let raft_dir = dir.join("raft");
    store_snapshot(
        &raft_dir,
        &Snapshot {
            meta: meta(5),
            payload: b"previous".to_vec(),
        },
        3,
        true,
    )
    .unwrap();

    let mut sender = StreamSender::open(&envelope_path, CHUNK).unwrap();
    let begin = match sender.begin_frame() {
        StreamFrame::Begin(begin) => begin,
        _ => unreachable!(),
    };
    let (mut receiver, _) = StreamReceiver::begin(&raft_dir, begin, config()).unwrap();
    let mut first = true;
    while let Some(chunk) = sender.next_chunk() {
        let mut chunk = chunk.unwrap();
        if first {
            // Corrupt the bytes but fix the chunk CRC: only the
            // whole-transfer / envelope CRC can catch this.
            chunk.data[100] ^= 1;
            chunk.crc32 = vazi_core_crc32(&chunk.data);
            first = false;
        }
        receiver.accept_chunk(&chunk).unwrap();
    }
    let end = match sender.end_frame() {
        StreamFrame::End(end) => end,
        _ => unreachable!(),
    };
    let err = receiver.finish(end).unwrap_err();
    assert!(
        err.to_string().contains("nothing installed"),
        "unexpected error: {err}"
    );
    // Nothing installed for index 11, partial deleted, previous
    // snapshot untouched.
    assert!(load_snapshot(&raft_dir, 11).unwrap().is_none());
    assert!(!discard_partial_stream(&raft_dir, 11));
    assert_eq!(
        load_snapshot(&raft_dir, 5).unwrap().unwrap().payload,
        b"previous"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Local CRC32 (same IEEE polynomial the crate uses) so the test
/// does not need a new dependency edge.
fn vazi_core_crc32(data: &[u8]) -> u32 {
    let mut crc: u32 = 0xffff_ffff;
    for &b in data {
        crc ^= b as u32;
        for _ in 0..8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ 0xedb8_8320
            } else {
                crc >> 1
            };
        }
    }
    crc ^ 0xffff_ffff
}

#[test]
fn cut_mid_transfer_resumes_after_restart_with_torn_tail() {
    let dir = base_dir("resume");
    let data = payload(80_000, 0x1234);
    let (envelope_path, envelope_bytes) = write_envelope(&dir, 21, &data);
    let raft_dir = dir.join("raft");

    // First attempt: five chunks land, then the connection is cut
    // (receiver dropped without finish/abort).
    let mut sender = StreamSender::open(&envelope_path, CHUNK).unwrap();
    let begin = match sender.begin_frame() {
        StreamFrame::Begin(begin) => begin,
        _ => unreachable!(),
    };
    {
        let (mut receiver, _) = StreamReceiver::begin(&raft_dir, begin.clone(), config()).unwrap();
        for _ in 0..5 {
            receiver
                .accept_chunk(&sender.next_chunk().unwrap().unwrap())
                .unwrap();
        }
        // drop receiver: simulated cut / process restart
    }
    assert!(load_snapshot(&raft_dir, 21).unwrap().is_none());

    // Simulate a torn tail on disk: corrupt one byte inside the
    // last accepted chunk and append garbage past it.
    let tmp = raft_dir.join("snapshots").join(".snapshot-21.stream-tmp");
    let mut on_disk = std::fs::read(&tmp).unwrap();
    assert_eq!(on_disk.len(), 5 * CHUNK);
    on_disk[5 * CHUNK - 1] ^= 0xff;
    on_disk.extend_from_slice(b"torn-garbage");
    std::fs::write(&tmp, &on_disk).unwrap();

    // Re-Begin of the same snapshot: prefix re-verified, torn
    // chunk truncated, resume from chunk 4's end.
    let (mut receiver, resume) = StreamReceiver::begin(&raft_dir, begin, config()).unwrap();
    assert_eq!(resume, 4 * CHUNK as u64);
    sender.seek_to(resume).unwrap();
    while let Some(chunk) = sender.next_chunk() {
        receiver.accept_chunk(&chunk.unwrap()).unwrap();
    }
    let end = match sender.end_frame() {
        StreamFrame::End(end) => end,
        _ => unreachable!(),
    };
    let installed = receiver.finish(end).unwrap();
    assert_eq!(std::fs::read(installed).unwrap(), envelope_bytes);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn begin_for_different_snapshot_discards_stale_partial() {
    let dir = base_dir("supersede");
    let (path_a, _) = write_envelope(&dir, 31, &payload(20_000, 1));
    let (path_b, bytes_b) = write_envelope(&dir, 31, &payload(20_000, 2));
    let raft_dir = dir.join("raft");

    let mut sender_a = StreamSender::open(&path_a, CHUNK).unwrap();
    let begin_a = match sender_a.begin_frame() {
        StreamFrame::Begin(begin) => begin,
        _ => unreachable!(),
    };
    {
        let (mut receiver, _) = StreamReceiver::begin(&raft_dir, begin_a, config()).unwrap();
        receiver
            .accept_chunk(&sender_a.next_chunk().unwrap().unwrap())
            .unwrap();
    }
    // Same index, different snapshot bytes: resume must be 0.
    let mut sender_b = StreamSender::open(&path_b, CHUNK).unwrap();
    let installed = transfer(&mut sender_b, &raft_dir);
    assert_eq!(std::fs::read(installed).unwrap(), bytes_b);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn out_of_order_duplicate_and_incomplete_end() {
    let dir = base_dir("ordering");
    let (envelope_path, envelope_bytes) = write_envelope(&dir, 33, &payload(25_000, 9));
    let raft_dir = dir.join("raft");
    let mut sender = StreamSender::open(&envelope_path, CHUNK).unwrap();
    let begin = match sender.begin_frame() {
        StreamFrame::Begin(begin) => begin,
        _ => unreachable!(),
    };
    let (mut receiver, _) = StreamReceiver::begin(&raft_dir, begin.clone(), config()).unwrap();

    let first = sender.next_chunk().unwrap().unwrap();
    let second = sender.next_chunk().unwrap().unwrap();
    // Gap: second before first.
    assert_eq!(
        receiver.accept_chunk(&second).unwrap_err(),
        StreamReceiveError::OutOfOrder {
            expected_offset: 0,
            got_offset: CHUNK as u64,
        }
    );
    receiver.accept_chunk(&first).unwrap();
    // Duplicate (lost ack): idempotent, no double count.
    let ack = receiver.accept_chunk(&first).unwrap();
    assert_eq!(ack.received_bytes, CHUNK as u64);
    assert!(!ack.complete);
    receiver.accept_chunk(&second).unwrap();

    // End too early: Incomplete, partial kept for resume.
    let end = match sender.end_frame() {
        StreamFrame::End(end) => end,
        _ => unreachable!(),
    };
    let err = receiver.finish(end).unwrap_err();
    assert_eq!(
        err,
        StreamReceiveError::Incomplete {
            received_bytes: 2 * CHUNK as u64,
            total_len: envelope_bytes.len() as u64,
        }
    );
    assert!(load_snapshot(&raft_dir, 33).unwrap().is_none());

    // Resume from the kept partial and complete.
    let (mut receiver, resume) = StreamReceiver::begin(&raft_dir, begin, config()).unwrap();
    assert_eq!(resume, 2 * CHUNK as u64);
    sender.seek_to(resume).unwrap();
    while let Some(chunk) = sender.next_chunk() {
        receiver.accept_chunk(&chunk.unwrap()).unwrap();
    }
    let installed = receiver.finish(end).unwrap();
    assert_eq!(std::fs::read(installed).unwrap(), envelope_bytes);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn frame_codec_and_receiver_caps_reject_garbage() {
    let dir = base_dir("caps");
    let (envelope_path, _) = write_envelope(&dir, 35, &payload(10_000, 3));
    let sender = StreamSender::open(&envelope_path, CHUNK).unwrap();
    let encoded = sender.begin_frame().encode();

    // Trailing bytes, unknown version, bad magic.
    let mut trailing = encoded.clone();
    trailing.push(0);
    assert!(StreamFrame::decode(&trailing).is_err());
    let mut bad_version = encoded.clone();
    bad_version[8] = 99;
    assert!(StreamFrame::decode(&bad_version).is_err());
    assert!(StreamFrame::decode(b"not a stream frame").is_err());
    assert!(StreamFrame::decode(&encoded[..encoded.len() - 2]).is_err());

    // Oversize chunk announced in the frame header.
    let mut oversize = Vec::new();
    oversize.extend_from_slice(b"VAZISSTR");
    oversize.push(2);
    oversize.push(2);
    oversize.extend_from_slice(&0u64.to_le_bytes());
    oversize.extend_from_slice(&0u32.to_le_bytes());
    oversize.extend_from_slice(&((MAX_STREAM_CHUNK_BYTES + 1) as u32).to_le_bytes());
    assert!(StreamFrame::decode(&oversize).is_err());

    // Receiver total-length cap fires at Begin, before any file.
    let raft_dir = dir.join("raft");
    let begin = match sender.begin_frame() {
        StreamFrame::Begin(begin) => begin,
        _ => unreachable!(),
    };
    let capped = StreamReceiverConfig {
        max_total_len: Some(1024),
        ..config()
    };
    assert!(StreamReceiver::begin(&raft_dir, begin, capped).is_err());
    assert!(!discard_partial_stream(&raft_dir, 35));

    // Sender refuses a corrupt local envelope and bad chunk sizes.
    let corrupt_path = dir.join("corrupt.snap");
    let mut bytes = std::fs::read(&envelope_path).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 1;
    std::fs::write(&corrupt_path, &bytes).unwrap();
    assert!(StreamSender::open(&corrupt_path, CHUNK).is_err());
    assert!(verify_snapshot_file(&corrupt_path).is_err());
    assert!(StreamSender::open(&envelope_path, 0).is_err());
    assert!(StreamSender::open(&envelope_path, MAX_STREAM_CHUNK_BYTES + 1).is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn streaming_envelope_writer_matches_legacy_encode() {
    let dir = base_dir("legacy-compat");
    let data = payload(123_456, 77);
    let (_, envelope_bytes) = write_envelope(&dir, 51, &data);
    let legacy = Snapshot {
        meta: meta(51),
        payload: data.clone(),
    };
    assert_eq!(envelope_bytes, legacy.encode());
    assert_eq!(Snapshot::decode(&envelope_bytes).unwrap().payload, data);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sql_applier_restores_streamed_snapshot_from_file() {
    let dir = base_dir("sql-restore");
    // Source database with a table, rows and one large value so
    // the archive spans many stream chunks.
    let source_dir = dir.join("source-db");
    let mut source = SqlApplier::open(&source_dir).unwrap();
    {
        let db = source.db();
        let mut session = db.session();
        session
            .execute("CREATE TABLE items (id BIGINT PRIMARY KEY, body TEXT)", &[])
            .unwrap();
        let big = "x".repeat(200_000);
        session
            .execute(&format!("INSERT INTO items VALUES (1, '{big}')"), &[])
            .unwrap();
        session
            .execute("INSERT INTO items VALUES (2, 'hello')", &[])
            .unwrap();
        session.disconnect();
    }
    let archive_path = dir.join("archive.bin");
    let archive_len = source.snapshot_archive_to_file(&archive_path).unwrap();
    assert!(archive_len > 200_000);
    let envelope_path = dir.join("envelope.snap");
    write_snapshot_envelope_file(&meta(64), &archive_path, &envelope_path, true).unwrap();

    // Stream it to a follower raft dir in 8 KiB chunks.
    let raft_dir = dir.join("follower-raft");
    let mut sender = StreamSender::open(&envelope_path, 8192).unwrap();
    let installed = transfer(&mut sender, &raft_dir);

    // Follower database holds different data; restore from the
    // installed snapshot file replaces it (bounded-memory unpack).
    let follower_dir = dir.join("follower-db");
    let mut follower = SqlApplier::open(&follower_dir).unwrap();
    {
        let db = follower.db();
        let mut session = db.session();
        session
            .execute("CREATE TABLE stale (id BIGINT PRIMARY KEY)", &[])
            .unwrap();
        session
            .execute("INSERT INTO stale VALUES (1)", &[])
            .unwrap();
        session.disconnect();
    }
    follower.restore_snapshot_file(&installed, 64).unwrap();
    assert_eq!(follower.applied_index(), Some(64));
    {
        let db = follower.db();
        let mut session = db.session();
        let result = session
            .execute("SELECT id, body FROM items ORDER BY id", &[])
            .unwrap();
        assert_eq!(result.rows.len(), 2);
        let big = vazi_sql::format_value(&result.rows[0][1]);
        assert_eq!(big.matches('x').count(), 200_000);
        assert!(vazi_sql::format_value(&result.rows[1][1]).contains("hello"));
        // The stale table is gone with the superseded directory.
        assert!(session.execute("SELECT * FROM stale", &[]).is_err());
        session.disconnect();
    }
    // Wrong index is refused before touching the database.
    assert!(follower.restore_snapshot_file(&installed, 65).is_err());
    assert_eq!(follower.applied_index(), Some(64));
    let _ = std::fs::remove_dir_all(&dir);
}
