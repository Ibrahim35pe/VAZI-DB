//! Tiered storage (hot/warm/cold) + WAL group commit / compression
//! at the storage-kernel level: demotion to compressed cold
//! segments, transparent reads, promotion on access, restart
//! correctness, delete/update of cold records, encrypted cold tier,
//! and fsync counting for group commit vs per-transaction commit.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use vazi_core::{FieldId, RecordId};
use vazi_storage::{Database, DatabaseConfig, EncryptionKey, Tier, TierPolicy};
use vazi_types::{Record, Value};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("vazi-tiered-{tag}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn compressible_record(i: i64) -> Record {
    Record::new().set(FieldId(1), Value::Int64(i)).set(
        FieldId(2),
        Value::Text(format!(
            "customer archive row {i} status=inactive city=cairo {}",
            "historical payload that repeats a lot ".repeat(12)
        )),
    )
}

fn text_of(record: &Record) -> String {
    match record.get(FieldId(2)) {
        Some(Value::Text(s)) => s.clone(),
        other => panic!("expected text, got {other:?}"),
    }
}

#[test]
fn cold_demotion_roundtrip_promotion_and_restart() {
    let dir = temp_dir("roundtrip");
    let mut ids: Vec<RecordId> = Vec::new();
    {
        let mut db = Database::open(&dir).unwrap();
        for i in 0..300 {
            ids.push(db.insert(compressible_record(i)).unwrap());
        }
        db.checkpoint().unwrap();
        let heap_bytes_before = db.data_file_bytes();
        let demoted = db.demote_records(&ids).unwrap();
        assert_eq!(demoted, 300);
        let stats = db.tier_stats();
        eprintln!(
            "cold tier: {} records, {} original bytes -> {} stored bytes ({}%), heap file {} bytes",
            stats.cold_records,
            stats.cold_original_bytes,
            stats.cold_stored_bytes,
            stats.cold_ratio_percent(),
            heap_bytes_before
        );
        assert_eq!(stats.cold_records, 300);
        assert!(
            stats.cold_stored_bytes * 2 < stats.cold_original_bytes,
            "cold compression must at least halve compressible data: {stats:?}"
        );
        assert_eq!(db.record_count(), 300, "cold records still count");
        // Transparent bulk scan (no promotion).
        let scanned = db.scan().unwrap();
        assert_eq!(scanned.len(), 300);
        assert_eq!(db.tier_stats().cold_records, 300, "scan must not promote");
        assert!(text_of(&scanned[7].1).contains("row 7"));
        // Point read promotes exactly that record.
        let one = db.get(ids[7]).unwrap().unwrap();
        assert!(text_of(&one).contains("row 7"));
        assert!(!db.is_cold(ids[7]));
        assert_eq!(db.tier_stats().cold_records, 299);
        assert_eq!(db.tier_stats().promotions, 1);
        // Simulate crash: drop without checkpoint.
        db.simulate_crash();
    }
    {
        // Restart: cold manifest + segments reload, everything reads.
        let mut db = Database::open(&dir).unwrap();
        assert_eq!(db.record_count(), 300);
        assert_eq!(db.tier_stats().cold_records, 299);
        let scanned = db.scan().unwrap();
        assert_eq!(scanned.len(), 300);
        for (i, (_, record)) in scanned.iter().enumerate() {
            assert!(text_of(record).contains(&format!("row {i}")), "row {i}");
        }
        // Update a cold record: promotes it with the new value.
        db.update_record(ids[10], compressible_record(10_010))
            .unwrap();
        assert!(!db.is_cold(ids[10]));
        assert!(text_of(&db.get(ids[10]).unwrap().unwrap()).contains("10010"));
        // Delete a cold record: gone, and stays gone after restart
        // (no resurrection from the cold manifest).
        db.delete_record(ids[11]).unwrap();
        assert_eq!(db.record_count(), 299);
        db.simulate_crash();
    }
    {
        let mut db = Database::open(&dir).unwrap();
        assert_eq!(db.record_count(), 299);
        assert!(
            db.get(ids[11]).unwrap().is_none(),
            "deleted cold record resurrected"
        );
        assert_eq!(db.scan().unwrap().len(), 299);
        // Vacuum promotes the rest of the cold tier.
        let stats = db.vacuum().unwrap();
        assert_eq!(stats.records, 299);
        assert_eq!(db.tier_stats().cold_records, 0);
        assert_eq!(db.scan().unwrap().len(), 299);
    }
    {
        let db = Database::open(&dir).unwrap();
        assert_eq!(db.record_count(), 299);
        assert_eq!(db.tier_stats().cold_records, 0);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn access_recency_classification_and_candidate_demotion() {
    let dir = temp_dir("classify");
    let mut db = Database::open(&dir).unwrap();
    let hot = db.insert(compressible_record(1)).unwrap();
    let warm = db.insert(compressible_record(2)).unwrap();
    let cold = db.insert(compressible_record(3)).unwrap();
    let unknown = db.insert(compressible_record(4)).unwrap();
    let policy = TierPolicy {
        warm_after_secs: 100,
        cold_after_secs: 1000,
    };
    let now = 10_000u64;
    db.record_access(hot, now - 10);
    db.record_access(warm, now - 500);
    db.record_access(cold, now - 5000);
    assert_eq!(db.record_tier(hot, &policy, now), Tier::Hot);
    assert_eq!(db.record_tier(warm, &policy, now), Tier::Warm);
    assert_eq!(db.record_tier(cold, &policy, now), Tier::Cold);
    // No tracked access = no evidence: candidate demotion skips it.
    let demoted = db.demote_cold_candidates(&policy, now).unwrap();
    assert_eq!(demoted, 1);
    assert!(db.is_cold(cold));
    assert!(!db.is_cold(unknown));
    assert!(!db.is_cold(hot) && !db.is_cold(warm));
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn encrypted_cold_tier_never_writes_plaintext() {
    let dir = temp_dir("encrypted");
    let config = DatabaseConfig {
        encryption: Some(EncryptionKey::Passphrase("tiered-test-pass".into())),
        ..DatabaseConfig::default()
    };
    let mut ids = Vec::new();
    {
        let mut db = Database::open_with_config(&dir, config.clone()).unwrap();
        for i in 0..50 {
            ids.push(db.insert(compressible_record(i)).unwrap());
        }
        db.demote_records(&ids).unwrap();
        assert_eq!(db.tier_stats().cold_records, 50);
        db.simulate_crash();
    }
    // No plaintext payload anywhere under cold/.
    for entry in std::fs::read_dir(dir.join("cold")).unwrap() {
        let bytes = std::fs::read(entry.unwrap().path()).unwrap();
        assert!(
            !bytes.windows(18).any(|w| w == b"historical payload"),
            "cold segment leaked plaintext"
        );
    }
    {
        let mut db = Database::open_with_config(&dir, config).unwrap();
        assert_eq!(db.scan().unwrap().len(), 50);
        assert!(text_of(&db.get(ids[3]).unwrap().unwrap()).contains("row 3"));
    }
    // Opening without the key fails closed.
    assert!(Database::open(&dir).is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn group_commit_one_fsync_for_many_transactions() {
    // Baseline: 50 transactions committed one by one = 50 syncs.
    let dir_a = temp_dir("group-baseline");
    let baseline_syncs;
    {
        let mut db = Database::open(&dir_a).unwrap();
        for i in 0..50 {
            db.insert(compressible_record(i)).unwrap();
        }
        baseline_syncs = db.wal_stats().syncs;
        assert_eq!(baseline_syncs, 50);
    }
    // Group commit: 50 concurrent storage transactions, one batch.
    let dir_b = temp_dir("group-batch");
    {
        let mut db = Database::open(&dir_b).unwrap();
        let mut txns = Vec::new();
        for i in 0..50 {
            let txn = db.begin().unwrap();
            db.put(txn, compressible_record(i)).unwrap();
            txns.push(txn);
        }
        db.commit_batch(&txns).unwrap();
        let stats = db.wal_stats();
        eprintln!(
            "group commit: 50 transactions, {} fsyncs (baseline {}), {} frames, {} bytes written, {} saved by compression",
            stats.syncs, baseline_syncs, stats.frames_written, stats.bytes_written,
            stats.bytes_saved_by_compression
        );
        assert_eq!(stats.syncs, 1, "one fsync must cover the whole batch");
        assert_eq!(db.record_count(), 50);
        // Empty batch: no sync. Unknown/duplicate txn: error, no sync.
        db.commit_batch(&[]).unwrap();
        assert!(db.commit_batch(&[txns[0]]).is_err());
        assert_eq!(db.wal_stats().syncs, 1);
        db.simulate_crash();
    }
    {
        // Durability: every batched transaction survives the crash.
        let mut db = Database::open(&dir_b).unwrap();
        assert_eq!(db.record_count(), 50);
        assert_eq!(db.scan().unwrap().len(), 50);
    }
    let _ = std::fs::remove_dir_all(&dir_a);
    let _ = std::fs::remove_dir_all(&dir_b);
}

#[test]
fn wal_compression_config_and_crash_recovery() {
    let write = |tag: &str, compression: bool| -> (PathBuf, u64) {
        let dir = temp_dir(tag);
        let config = DatabaseConfig {
            wal_compression: compression,
            ..DatabaseConfig::default()
        };
        let mut db = Database::open_with_config(&dir, config).unwrap();
        for i in 0..100 {
            db.insert(compressible_record(i)).unwrap();
        }
        let wal_bytes = db.wal_bytes();
        let stats = db.wal_stats();
        eprintln!(
            "wal_compression={compression}: wal {wal_bytes} bytes, {} compressed frames, {} bytes saved",
            stats.compressed_frames, stats.bytes_saved_by_compression
        );
        if compression {
            assert_eq!(stats.compressed_frames, 100);
        } else {
            assert_eq!(stats.compressed_frames, 0);
        }
        db.simulate_crash();
        (dir, wal_bytes)
    };
    let (dir_off, bytes_off) = write("wal-off", false);
    let (dir_on, bytes_on) = write("wal-on", true);
    assert!(bytes_on * 2 < bytes_off, "off {bytes_off} on {bytes_on}");
    // Crash recovery replays compressed frames exactly.
    let mut db = Database::open(&dir_on).unwrap();
    assert_eq!(db.record_count(), 100);
    assert_eq!(db.scan().unwrap().len(), 100);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir_off);
    let _ = std::fs::remove_dir_all(&dir_on);
}
