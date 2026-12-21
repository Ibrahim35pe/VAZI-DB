//! WP-0 compatibility characterization (Phase 3): pins the current
//! wire/on-disk encodings byte-for-byte before any distributed
//! feature builds on them. These tests assert *today's* behaviour,
//! including its sharp edges:
//!
//! * envelope v1, RPC tags 1-8 and response tags 1-5 have exact
//!   golden encodings — a format change must fail here loudly;
//! * every decoder rejects trailing bytes (an appended field is
//!   never silently ignored or half-read), truncation, unknown
//!   tags and unknown versions — so new capabilities must arrive
//!   as new tags / new versioned prefixes behind a capability
//!   gate, never as fields appended to an existing encoding;
//! * an "old" node receiving an unknown RPC tag (e.g. a future
//!   Hello/PreVote from a newer node) rejects it, dispatches
//!   nothing, keeps its state, and does not poison its replay
//!   window;
//! * bool fields decode any non-zero byte as true (encoders only
//!   ever write 0/1).
//!
//! Config-entry (CFG1) characterization lives in `src/lib.rs`
//! (`compat_config_tests`) because that codec is crate-private:
//! appending bytes to a CFG1 entry makes `decode_config` return
//! `None`, i.e. an old node would silently ignore the membership
//! change — the concrete reason for the rule above.
//!
//! Loopback/in-process only, like every consensus test here.

use std::io::Cursor;
use std::time::{Duration, Instant};
use vazi_consensus::snapshot::{Snapshot, SnapshotMeta};
use vazi_consensus::wire::{
    decode_envelope, decode_response, decode_rpc, encode_envelope, encode_response, encode_rpc,
    read_frame, write_frame, AuthKey, Envelope, Rpc, RpcResponse, CLIENT_SENDER_ID,
    MAX_FRAME_BYTES,
};
use vazi_consensus::{
    decode_batch, encode_batch, Applier, ClusterConfig, Entry, InProcessTransport, Node,
};

fn be64(v: u64) -> [u8; 8] {
    v.to_be_bytes()
}

fn len_prefixed(bytes: &[u8]) -> Vec<u8> {
    let mut out = (bytes.len() as u32).to_be_bytes().to_vec();
    out.extend_from_slice(bytes);
    out
}

fn all_rpcs() -> Vec<Rpc> {
    vec![
        Rpc::RequestVote {
            term: 3,
            candidate_id: 2,
            last_log_index: 10,
            last_log_term: 2,
        },
        Rpc::AppendEntries {
            term: 3,
            leader_id: 1,
            prev_log_index: 9,
            prev_log_term: 2,
            leader_commit: 8,
            entries: vec![
                Entry {
                    term: 3,
                    index: 10,
                    command: b"INSERT INTO t VALUES (1)".to_vec(),
                },
                Entry {
                    term: 3,
                    index: 11,
                    command: Vec::new(),
                },
            ],
        },
        Rpc::ClientWrite {
            command: b"CREATE TABLE t (id BIGINT)".to_vec(),
            forwarded: true,
        },
        Rpc::ClientRead {
            command: b"SELECT 1".to_vec(),
            forwarded: false,
        },
        Rpc::Status,
        Rpc::InstallSnapshot {
            term: 4,
            leader_id: 1,
            last_included_index: 42,
            last_included_term: 3,
            data: vec![1, 2, 3],
        },
        Rpc::ClientMembership {
            add: true,
            node_id: 4,
            addr: Some("127.0.0.1:7704".to_string()),
            forwarded: false,
        },
        Rpc::ClientMembership {
            add: false,
            node_id: 4,
            addr: None,
            forwarded: true,
        },
        Rpc::ClientReadBarrier { forwarded: true },
    ]
}

fn all_responses() -> Vec<RpcResponse> {
    vec![
        RpcResponse::Vote {
            term: 3,
            granted: true,
        },
        RpcResponse::Append {
            term: 3,
            success: false,
            conflict_index: 5,
            conflict_term: 2,
        },
        RpcResponse::Client {
            result: Ok(b"ok".to_vec()),
            leader_hint: Some(1),
        },
        RpcResponse::Client {
            result: Err("not leader".to_string()),
            leader_hint: None,
        },
        RpcResponse::Status("id=1 role=leader".to_string()),
        RpcResponse::Snapshot {
            term: 4,
            success: true,
        },
    ]
}

#[test]
fn rpc_golden_bytes_pinned() {
    // Tag 1 RequestVote: term, candidate, last index, last term.
    let mut golden = vec![1u8];
    golden.extend(be64(3));
    golden.extend(be64(2));
    golden.extend(be64(10));
    golden.extend(be64(2));
    assert_eq!(encode_rpc(&all_rpcs()[0]), golden);

    // Tag 2 AppendEntries: term, leader, prev index/term, commit,
    // entry count, then (term, index, len-prefixed command) each.
    let mut golden = vec![2u8];
    for v in [3u64, 1, 9, 2, 8] {
        golden.extend(be64(v));
    }
    golden.extend(2u32.to_be_bytes());
    golden.extend(be64(3));
    golden.extend(be64(10));
    golden.extend(len_prefixed(b"INSERT INTO t VALUES (1)"));
    golden.extend(be64(3));
    golden.extend(be64(11));
    golden.extend(len_prefixed(b""));
    assert_eq!(encode_rpc(&all_rpcs()[1]), golden);

    // Tags 3/4 client write/read: forwarded bool, then command.
    let mut golden = vec![3u8, 1];
    golden.extend(len_prefixed(b"CREATE TABLE t (id BIGINT)"));
    assert_eq!(encode_rpc(&all_rpcs()[2]), golden);
    let mut golden = vec![4u8, 0];
    golden.extend(len_prefixed(b"SELECT 1"));
    assert_eq!(encode_rpc(&all_rpcs()[3]), golden);

    // Tag 5 Status: tag only.
    assert_eq!(encode_rpc(&Rpc::Status), vec![5u8]);

    // Tag 6 InstallSnapshot.
    let mut golden = vec![6u8];
    for v in [4u64, 1, 42, 3] {
        golden.extend(be64(v));
    }
    golden.extend(len_prefixed(&[1, 2, 3]));
    assert_eq!(encode_rpc(&all_rpcs()[5]), golden);

    // Tag 7 ClientMembership: add, node, forwarded, addr present?,
    // addr. (Field order is part of the format.)
    let mut golden = vec![7u8, 1];
    golden.extend(be64(4));
    golden.push(0);
    golden.push(1);
    golden.extend(len_prefixed(b"127.0.0.1:7704"));
    assert_eq!(encode_rpc(&all_rpcs()[6]), golden);
    let mut golden = vec![7u8, 0];
    golden.extend(be64(4));
    golden.push(1);
    golden.push(0);
    assert_eq!(encode_rpc(&all_rpcs()[7]), golden);

    // Tag 8 ClientReadBarrier: forwarded bool only.
    assert_eq!(
        encode_rpc(&Rpc::ClientReadBarrier { forwarded: true }),
        vec![8u8, 1]
    );

    for rpc in all_rpcs() {
        assert_eq!(decode_rpc(&encode_rpc(&rpc)).unwrap(), rpc);
    }
}

#[test]
fn response_golden_bytes_pinned() {
    let mut golden = vec![1u8];
    golden.extend(be64(3));
    golden.push(1);
    assert_eq!(encode_response(&all_responses()[0]), golden);

    let mut golden = vec![2u8];
    golden.extend(be64(3));
    golden.push(0);
    golden.extend(be64(5));
    golden.extend(be64(2));
    assert_eq!(encode_response(&all_responses()[1]), golden);

    // Tag 3 Client: leader hint present?+id, ok?, payload.
    let mut golden = vec![3u8, 1];
    golden.extend(be64(1));
    golden.push(1);
    golden.extend(len_prefixed(b"ok"));
    assert_eq!(encode_response(&all_responses()[2]), golden);
    let mut golden = vec![3u8, 0, 0];
    golden.extend(len_prefixed(b"not leader"));
    assert_eq!(encode_response(&all_responses()[3]), golden);

    let mut golden = vec![4u8];
    golden.extend(len_prefixed(b"id=1 role=leader"));
    assert_eq!(encode_response(&all_responses()[4]), golden);

    let mut golden = vec![5u8];
    golden.extend(be64(4));
    golden.push(1);
    assert_eq!(encode_response(&all_responses()[5]), golden);

    for resp in all_responses() {
        assert_eq!(decode_response(&encode_response(&resp)).unwrap(), resp);
    }
}

#[test]
fn envelope_v1_golden_bytes_pinned() {
    let env = Envelope {
        sender_id: 2,
        boot_id: 0x0102_0304_0506_0708,
        seq: 9,
        nonce: [0xaa; 16],
        sealed: true,
        body: vec![0xde, 0xad],
    };
    let mut golden = vec![1u8]; // version
    golden.extend(be64(2));
    golden.extend(be64(0x0102_0304_0506_0708));
    golden.extend(be64(9));
    golden.extend([0xaa; 16]);
    golden.push(1); // sealed
    golden.extend(len_prefixed(&[0xde, 0xad]));
    assert_eq!(encode_envelope(&env), golden);
    assert_eq!(decode_envelope(&golden).unwrap(), env);

    // Constants other code and operators rely on.
    assert_eq!(CLIENT_SENDER_ID, 0);
    assert_eq!(MAX_FRAME_BYTES, 320 * 1024 * 1024);
}

#[test]
fn trailing_bytes_rejected_by_every_decoder() {
    for rpc in all_rpcs() {
        let encoded = encode_rpc(&rpc);
        for extra in [&[0u8][..], &[0u8; 32][..]] {
            let mut appended = encoded.clone();
            appended.extend_from_slice(extra);
            let err = decode_rpc(&appended).unwrap_err();
            assert!(err.contains("trailing"), "{rpc:?} + {extra:?}: {err}");
        }
    }
    for resp in all_responses() {
        let mut appended = encode_response(&resp);
        appended.push(0);
        assert!(decode_response(&appended).is_err(), "{resp:?}");
    }
    let env = Envelope::request(None, 1, 7, 1, &Rpc::Status).unwrap();
    let mut appended = encode_envelope(&env);
    appended.push(0);
    assert!(decode_envelope(&appended).is_err());

    let batch = encode_batch(&[b"INSERT INTO t VALUES (1)".to_vec()]);
    let mut appended = batch.clone();
    appended.push(0);
    assert!(decode_batch(&appended).is_err());

    let snapshot = sample_snapshot();
    let mut appended = snapshot.encode();
    appended.push(0);
    assert!(Snapshot::decode(&appended).is_err());
}

#[test]
fn unknown_tags_and_versions_rejected() {
    // RPC tags still unknown in this build (9/10/11 streamed
    // snapshot and 16/17 Hello/PreVote landed in Phase 3 and are
    // capability-gated; an old node rejects those the same way
    // this build rejects the tags below).
    for tag in [0u8, 12, 13, 14, 15, 18, 99, 255] {
        let err = decode_rpc(&[tag]).unwrap_err();
        assert_eq!(err, format!("unknown rpc tag {tag}"));
        // Even with a plausible-looking payload behind the tag.
        assert!(decode_rpc(&[tag, 0, 0, 0, 0]).is_err());
    }
    // Response tag 6 is SnapshotChunk since Phase 3.
    for tag in [0u8, 7, 8, 99, 255] {
        let err = decode_response(&[tag]).unwrap_err();
        assert_eq!(err, format!("unknown response tag {tag}"));
    }
    // Envelope versions other than 1.
    let env = Envelope::request(None, 1, 7, 1, &Rpc::Status).unwrap();
    for version in [0u8, 2, 255] {
        let mut encoded = encode_envelope(&env);
        encoded[0] = version;
        let err = decode_envelope(&encoded).unwrap_err();
        assert_eq!(err, format!("unknown envelope version {version}"));
    }
    // Snapshot magic versions other than VAZISNAP1.
    for magic in [b"VAZISNAP0", b"VAZISNAP2", b"VAZISNAPX"] {
        let mut encoded = sample_snapshot().encode();
        encoded[..9].copy_from_slice(magic);
        assert!(Snapshot::decode(&encoded).is_err(), "{magic:?}");
    }
    assert!(decode_rpc(&[]).is_err());
    assert!(decode_response(&[]).is_err());
    assert!(decode_envelope(&[]).is_err());
}

#[test]
fn truncated_encodings_rejected_never_panic() {
    for rpc in all_rpcs() {
        let encoded = encode_rpc(&rpc);
        for cut in 0..encoded.len() {
            assert!(decode_rpc(&encoded[..cut]).is_err(), "{rpc:?} cut {cut}");
        }
    }
    for resp in all_responses() {
        let encoded = encode_response(&resp);
        for cut in 0..encoded.len() {
            assert!(
                decode_response(&encoded[..cut]).is_err(),
                "{resp:?} cut {cut}"
            );
        }
    }
    let env = Envelope::request(None, 1, 7, 1, &all_rpcs()[1]).unwrap();
    let encoded = encode_envelope(&env);
    for cut in 0..encoded.len() {
        assert!(
            decode_envelope(&encoded[..cut]).is_err(),
            "envelope cut {cut}"
        );
    }
    let encoded = sample_snapshot().encode();
    for cut in 0..encoded.len() {
        assert!(
            Snapshot::decode(&encoded[..cut]).is_err(),
            "snapshot cut {cut}"
        );
    }
    let batch = encode_batch(&[b"a".to_vec(), b"bb".to_vec()]);
    for cut in 0..batch.len() {
        assert!(decode_batch(&batch[..cut]).is_err(), "batch cut {cut}");
    }
}

#[test]
fn bool_fields_decode_any_nonzero_as_true() {
    // Characterization, not endorsement: encoders write only 0/1
    // (pinned by the golden tests), decoders accept any non-zero.
    assert_eq!(
        decode_rpc(&[3, 7, 0, 0, 0, 1, b'x']).unwrap(),
        Rpc::ClientWrite {
            command: b"x".to_vec(),
            forwarded: true
        }
    );
    let mut vote = vec![1u8];
    vote.extend(be64(3));
    vote.push(3);
    assert_eq!(
        decode_response(&vote).unwrap(),
        RpcResponse::Vote {
            term: 3,
            granted: true
        }
    );
    let env = Envelope {
        sender_id: 1,
        boot_id: 7,
        seq: 1,
        nonce: [0; 16],
        sealed: false,
        body: vec![5],
    };
    let mut encoded = encode_envelope(&env);
    let sealed_at = 1 + 8 + 8 + 8 + 16;
    encoded[sealed_at] = 2;
    assert!(decode_envelope(&encoded).unwrap().sealed);
}

#[test]
fn frame_length_prefix_pinned_and_oversized_rejected() {
    let mut wire = Vec::new();
    write_frame(&mut wire, b"hello").unwrap();
    assert_eq!(wire, [0, 0, 0, 5, b'h', b'e', b'l', b'l', b'o']);
    let mut cursor = Cursor::new(wire);
    assert_eq!(read_frame(&mut cursor).unwrap(), b"hello");

    // Empty frame is a valid frame (decoding it as an envelope is
    // what fails).
    let mut wire = Vec::new();
    write_frame(&mut wire, b"").unwrap();
    assert_eq!(
        read_frame(&mut Cursor::new(wire)).unwrap(),
        Vec::<u8>::new()
    );

    // A header claiming more than the cap is rejected before the
    // payload is read/allocated.
    let header = ((MAX_FRAME_BYTES + 1) as u32).to_be_bytes();
    let err = read_frame(&mut Cursor::new(header.to_vec())).unwrap_err();
    assert!(err.contains("frame too large"), "{err}");

    // Truncated payload / header.
    assert!(read_frame(&mut Cursor::new(vec![0, 0, 0, 5, b'h'])).is_err());
    assert!(read_frame(&mut Cursor::new(vec![0, 0])).is_err());
}

fn sample_snapshot() -> Snapshot {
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
fn snapshot_golden_bytes_pinned() {
    let snapshot = sample_snapshot();
    // Little-endian body: index, term, member count, members
    // (id, addr_len, addr; len 0 = no address), payload_len, then
    // crc32(body-without-crc + payload), then payload.
    let mut body = Vec::new();
    body.extend(42u64.to_le_bytes());
    body.extend(3u64.to_le_bytes());
    body.extend(3u32.to_le_bytes());
    body.extend(1u64.to_le_bytes());
    body.extend(14u32.to_le_bytes());
    body.extend(b"127.0.0.1:7701");
    body.extend(2u64.to_le_bytes());
    body.extend(0u32.to_le_bytes());
    body.extend(3u64.to_le_bytes());
    body.extend(14u32.to_le_bytes());
    body.extend(b"127.0.0.1:7703");
    body.extend((b"state-machine-bytes".len() as u64).to_le_bytes());
    let mut crc_input = body.clone();
    crc_input.extend(b"state-machine-bytes");
    let mut golden = b"VAZISNAP1".to_vec();
    golden.extend(&body);
    golden.extend(vazi_core::crc32(&crc_input).to_le_bytes());
    golden.extend(b"state-machine-bytes");
    assert_eq!(snapshot.encode(), golden);
    let decoded = Snapshot::decode(&golden).unwrap();
    assert_eq!(decoded.meta, snapshot.meta);
    assert_eq!(decoded.payload, snapshot.payload);

    // Characterization: an empty-string address encodes as length
    // 0 and decodes back as None.
    let mut empty_addr = sample_snapshot();
    empty_addr.meta.members = vec![(1, Some(String::new()))];
    let decoded = Snapshot::decode(&empty_addr.encode()).unwrap();
    assert_eq!(decoded.meta.members, vec![(1, None)]);
}

#[test]
fn sealed_envelope_header_tamper_rejected() {
    // The AEAD AAD binds sender/boot/seq/nonce/sealed: rewriting
    // the claimed sender of a captured frame (without the key)
    // fails to open. Note the dual fact WP-1 addresses: a holder
    // *of* the shared secret can reseal as any sender — identity
    // fingerprints are what stop that.
    let key = AuthKey::from_key_bytes([7u8; 32]);
    let rpc = Rpc::AppendEntries {
        term: 5,
        leader_id: 1,
        prev_log_index: 0,
        prev_log_term: 0,
        leader_commit: 0,
        entries: Vec::new(),
    };
    let env = Envelope::request(Some(&key), 1, 99, 1, &rpc).unwrap();
    assert_eq!(env.open_request(Some(&key)).unwrap(), rpc);
    for mutate in [
        (|e: &mut Envelope| e.sender_id = 2) as fn(&mut Envelope),
        |e: &mut Envelope| e.boot_id = 100,
        |e: &mut Envelope| e.seq = 2,
        |e: &mut Envelope| e.nonce[0] ^= 1,
        |e: &mut Envelope| e.sealed = false,
    ] {
        let mut tampered = env.clone();
        mutate(&mut tampered);
        assert!(tampered.open_request(Some(&key)).is_err());
    }
}

// ---------------------------------------------------------------------------
// Old node vs. a newer peer's unknown RPC tag (Hello simulation)
// ---------------------------------------------------------------------------

struct MemApplier;

impl Applier for MemApplier {
    fn apply(&mut self, _index: u64, _command: &[u8]) -> Result<Vec<u8>, String> {
        Ok(Vec::new())
    }
}

#[test]
fn old_node_rejects_unknown_rpc_tag_and_keeps_working() {
    let base =
        std::env::temp_dir().join(format!("vazi-consensus-compat-wire-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let transport = InProcessTransport::new();
    let mut cfg = ClusterConfig::new(1, vec![1], base.join("node1-raft"));
    cfg.election_timeout_min_ms = 400;
    cfg.election_timeout_max_ms = 800;
    cfg.heartbeat_ms = 100;
    let node = Node::start(cfg, transport.for_node(1), Box::new(MemApplier)).unwrap();
    transport.register(&node);

    let deadline = Instant::now() + Duration::from_secs(10);
    while !node.is_leader() {
        assert!(Instant::now() < deadline, "single node never became leader");
        std::thread::sleep(Duration::from_millis(20));
    }
    let before = node.status();

    // A newer peer's hypothetical future RPC (tag 12) in a
    // plaintext envelope from sender 2: rejected, nothing
    // dispatched.
    let hello = Envelope {
        sender_id: 2,
        boot_id: 4242,
        seq: 1,
        nonce: [9; 16],
        sealed: false,
        body: vec![12, 1, 0, 1], // tag 12 + plausible version fields
    };
    let err = node.handle_envelope(hello).unwrap_err();
    assert!(err.contains("unknown rpc tag 12"), "{err}");

    // State untouched by the rejected frame.
    let after = node.status();
    assert_eq!(after.term, before.term);
    assert_eq!(after.commit_index, before.commit_index);
    assert_eq!(after.last_applied, before.last_applied);
    assert!(node.is_leader());

    // The replay window was not poisoned: the same (sender, boot,
    // seq) with a known RPC is accepted, and normal traffic works.
    let status_req = Envelope::request(None, 2, 4242, 1, &Rpc::Status).unwrap();
    let response = node.handle_envelope(status_req.clone()).unwrap();
    match response.open_response(None, &status_req).unwrap() {
        RpcResponse::Status(text) => assert!(text.contains("id=1"), "{text}"),
        other => panic!("expected Status response, got {other:?}"),
    }
    // ...while a true replay of that accepted frame is rejected.
    assert!(node.handle_envelope(status_req).is_err());

    node.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}
