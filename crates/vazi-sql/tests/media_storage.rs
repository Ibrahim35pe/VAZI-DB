//! Media storage: large `BINARY` values (images/audio/video) in the
//! database — records up to 256 MiB by default (1 GiB hard cap),
//! see `docs/MEDIA_STORAGE.md`.
//!
//! The regular-suite test uses 32 MiB (the 72 MiB variant measured
//! 5.7 s / ~585 MiB peak RSS in a debug build — too heavy to run on
//! every `cargo test --workspace` alongside parallel tests; the cap
//! values themselves are pinned by unit tests in vazi-storage /
//! vazi-protocol / vazi-server). The full
//! 128 MiB proof is `#[ignore]`d to keep `cargo test --workspace`
//! fast; run it explicitly:
//!
//! ```bash
//! cargo test -p vazi-sql --test media_storage -- --ignored --nocapture
//! ```
//!
//! Recovery here is drop-without-checkpoint + reopen (WAL replay of
//! the committed insert), labelled as such — not a kill -9 test.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;
use vazi_sql::VaziDb;
use vazi_types::Value;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir =
        std::env::temp_dir().join(format!("vazi-media-test-{}-{tag}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// Deterministic pseudo-random bytes (xorshift64*), so the payload
/// is incompressible-ish and any truncation/reordering is visible.
fn media_bytes(len: usize, seed: u64) -> Vec<u8> {
    let mut state = seed | 1;
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        state ^= state >> 12;
        state ^= state << 25;
        state ^= state >> 27;
        let word = state.wrapping_mul(0x2545_F491_4F6C_DD1D);
        out.extend_from_slice(&word.to_le_bytes());
    }
    out.truncate(len);
    out
}

fn peak_rss_kib() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|text| {
            text.lines()
                .find(|l| l.starts_with("VmHWM:"))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|v| v.parse().ok())
        })
        .unwrap_or(0)
}

/// Store one media value, read it back, drop without checkpoint,
/// reopen (WAL replay), read again. Verifies exact bytes + CRC-32
/// at every step and that the change log redacted the payload.
fn media_roundtrip(tag: &str, size: usize) {
    let dir = temp_dir(tag);
    let payload = media_bytes(size, 0x5EED_1280);
    let expected_crc = vazi_core::crc32(&payload);
    println!(
        "[{tag}] payload={size} bytes crc32={expected_crc:08x} peak_rss_kib={}",
        peak_rss_kib()
    );

    let started = Instant::now();
    {
        let db = VaziDb::open(&dir).unwrap();
        let mut s = db.session();
        s.execute(
            "CREATE TABLE media (id BIGINT PRIMARY KEY, name TEXT, mime TEXT, data BINARY)",
            &[],
        )
        .unwrap();
        s.execute(
            "INSERT INTO media VALUES (1, 'clip.mp4', 'video/mp4', $1)",
            &[Value::Binary(payload.clone())],
        )
        .unwrap();
        println!(
            "[{tag}] insert+commit {:?} peak_rss_kib={}",
            started.elapsed(),
            peak_rss_kib()
        );

        let read_started = Instant::now();
        let rows = s
            .execute("SELECT data FROM media WHERE id = 1", &[])
            .unwrap()
            .rows;
        let Value::Binary(got) = &rows[0][0] else {
            panic!("expected BINARY, got {:?}", rows[0][0]);
        };
        assert_eq!(got.len(), size);
        assert_eq!(vazi_core::crc32(got), expected_crc);
        assert!(got == &payload, "read-back bytes differ");
        println!(
            "[{tag}] select+verify {:?} peak_rss_kib={}",
            read_started.elapsed(),
            peak_rss_kib()
        );

        // The change log must carry a placeholder, not a hex copy
        // of the whole media payload.
        let events = db.changes_since(0, Some("media"), 10);
        assert_eq!(events.len(), 1);
        let data = &events[0]
            .row
            .iter()
            .find(|(name, _)| name == "data")
            .unwrap()
            .1;
        match data {
            Value::Text(placeholder) => {
                assert!(
                    placeholder.starts_with("<vazi:large-value-omitted"),
                    "{placeholder}"
                );
                assert!(
                    placeholder.contains(&format!("bytes={size}")),
                    "{placeholder}"
                );
                assert!(
                    placeholder.contains(&format!("crc32={expected_crc:08x}")),
                    "{placeholder}"
                );
            }
            other => panic!("change log must redact large media, got {other:?}"),
        }
        s.disconnect();
        // No checkpoint: dropping here is the crash simulation;
        // reopen must replay the committed insert from the WAL.
    }
    println!(
        "[{tag}] dropped without checkpoint at {:?}",
        started.elapsed()
    );

    let reopen_started = Instant::now();
    {
        let db = VaziDb::open(&dir).unwrap();
        let mut s = db.session();
        let rows = s
            .execute("SELECT name, mime, data FROM media WHERE id = 1", &[])
            .unwrap()
            .rows;
        assert_eq!(rows[0][0], Value::Text("clip.mp4".into()));
        assert_eq!(rows[0][1], Value::Text("video/mp4".into()));
        let Value::Binary(got) = &rows[0][2] else {
            panic!("expected BINARY after reopen, got {:?}", rows[0][2]);
        };
        assert_eq!(got.len(), size);
        assert_eq!(vazi_core::crc32(got), expected_crc);
        assert!(got == &payload, "bytes differ after WAL-replay reopen");
        println!(
            "[{tag}] reopen(WAL replay)+select+verify {:?} total {:?} peak_rss_kib={}",
            reopen_started.elapsed(),
            started.elapsed(),
            peak_rss_kib()
        );
        s.disconnect();
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Regular suite: 32 MiB media round-trip + WAL-replay reopen.
#[test]
fn media_32mib_binary_roundtrip_and_wal_replay_reopen() {
    media_roundtrip("32mib", 32 * 1024 * 1024);
}

/// Full proof: a single 128 MiB BINARY value. Ignored by default
/// (allocates several hundred MiB transiently); run explicitly.
#[test]
#[ignore = "128 MiB media proof; run with --ignored --nocapture"]
fn media_128mib_binary_roundtrip_and_wal_replay_reopen() {
    media_roundtrip("128mib", 128 * 1024 * 1024);
}
