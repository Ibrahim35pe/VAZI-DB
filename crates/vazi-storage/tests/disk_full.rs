//! Disk-full / torn-write recovery at the Database level: a torn
//! trailing partial page (the reproduced RLIMIT_FSIZE failure left
//! `data.vazi` at exactly the limit, not a multiple of 8192, and the
//! database refused to open) must recover with prior commits intact
//! and WAL replay restoring committed work — while corrupt complete
//! pages still refuse the open, untouched.

use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use vazi_core::FieldId;
use vazi_storage::Database;
use vazi_types::{Record, Value};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("vazi-diskfull-{tag}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn record(i: i64) -> Record {
    Record::new().set(FieldId(1), Value::Int64(i)).set(
        FieldId(2),
        Value::Text(format!("row-{i}-{}", "x".repeat(200))),
    )
}

fn append_junk(dir: &std::path::Path, bytes: usize) {
    let mut f = std::fs::OpenOptions::new()
        .append(true)
        .open(dir.join("data.vazi"))
        .unwrap();
    f.write_all(&vec![0xABu8; bytes]).unwrap();
    f.sync_all().unwrap();
}

#[test]
fn torn_trailing_partial_page_recovers_prior_commits_and_stays_writable() {
    let dir = temp_dir("torn-checkpointed");
    {
        let mut db = Database::open(&dir).unwrap();
        for i in 0..100 {
            db.insert(record(i)).unwrap();
        }
        db.checkpoint().unwrap();
    }
    let whole_len = std::fs::metadata(dir.join("data.vazi")).unwrap().len();
    assert_eq!(whole_len % 8192, 0);
    // Simulate the torn partial page a disk-full write used to leave.
    append_junk(&dir, 3000);

    let mut db = Database::open(&dir).unwrap();
    assert_eq!(db.recovered_torn_bytes(), 3000);
    assert_eq!(db.record_count(), 100, "prior commits intact");
    assert_eq!(
        std::fs::metadata(dir.join("data.vazi")).unwrap().len() % 8192,
        0,
        "file back to whole pages"
    );
    // Writable after recovery.
    db.insert(record(1000)).unwrap();
    db.checkpoint().unwrap();
    assert_eq!(db.record_count(), 101);
    drop(db);
    let mut db = Database::open(&dir).unwrap();
    assert_eq!(db.recovered_torn_bytes(), 0, "clean reopen");
    assert_eq!(db.scan().unwrap().len(), 101);
}

#[test]
fn torn_tail_plus_wal_committed_batch_replays_whole() {
    let dir = temp_dir("torn-wal");
    {
        let mut db = Database::open(&dir).unwrap();
        db.insert(record(1)).unwrap();
        db.checkpoint().unwrap();
        // Committed batch living only in the WAL (no checkpoint):
        // exactly the state a disk-full heap apply leaves behind.
        for i in 2..52 {
            db.insert(record(i)).unwrap();
        }
        // drop without checkpoint = crash
    }
    append_junk(&dir, 5000);

    let mut db = Database::open(&dir).unwrap();
    assert_eq!(db.recovered_torn_bytes(), 5000);
    assert_eq!(
        db.record_count(),
        51,
        "WAL replay restores the committed batch whole"
    );
    db.insert(record(9999)).unwrap();
    db.checkpoint().unwrap();
    assert_eq!(db.record_count(), 52);
}

#[test]
fn zero_meta_fresh_creation_tear_recovers_but_zero_meta_over_data_refuses() {
    // Disk full during first creation: meta page allocated (zero)
    // but never flushed. Reopen reinitializes instead of refusing
    // forever.
    let dir = temp_dir("zero-meta");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("data.vazi"), vec![0u8; 8192]).unwrap();
    let mut db = Database::open(&dir).unwrap();
    db.insert(record(7)).unwrap();
    db.checkpoint().unwrap();
    assert_eq!(db.record_count(), 1);
    let alt = db.meta_status().alt_page.expect("alternate meta copy") as usize;
    drop(db);

    // Zeroing only the primary meta over real data recovers from
    // the alternate copy (dual meta) and heals the primary.
    let path = dir.join("data.vazi");
    let mut bytes = std::fs::read(&path).unwrap();
    for b in &mut bytes[..8192] {
        *b = 0;
    }
    std::fs::write(&path, &bytes).unwrap();
    let db = Database::open(&dir).unwrap();
    assert!(db.meta_status().recovered_from_alt);
    assert_eq!(db.record_count(), 1);
    drop(db);

    // Zeroing BOTH meta copies over real data is corruption:
    // refuse, untouched.
    let mut bytes = std::fs::read(&path).unwrap();
    for b in &mut bytes[..8192] {
        *b = 0;
    }
    for b in &mut bytes[alt * 8192..(alt + 1) * 8192] {
        *b = 0;
    }
    std::fs::write(&path, &bytes).unwrap();
    assert!(Database::open(&dir).is_err());
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
}

#[test]
fn corrupt_complete_page_plus_torn_tail_refuses_open_untouched() {
    let dir = temp_dir("torn-corrupt");
    {
        let mut db = Database::open(&dir).unwrap();
        for i in 0..100 {
            db.insert(record(i)).unwrap();
        }
        db.checkpoint().unwrap();
    }
    let path = dir.join("data.vazi");
    let mut bytes = std::fs::read(&path).unwrap();
    // Corrupt a committed heap page (page 1 is the alternate meta
    // copy now), then add a torn tail.
    let heap_page = (1..bytes.len() / 8192)
        .find(|&pg| bytes[pg * 8192 + 12] == 1)
        .expect("a heap page exists");
    bytes[heap_page * 8192 + 1000] ^= 0xFF;
    bytes.extend_from_slice(&[0xCD; 1234]);
    std::fs::write(&path, &bytes).unwrap();

    match Database::open(&dir) {
        Ok(_) => panic!("corrupt committed page must refuse to open"),
        Err(e) => assert!(
            e.message.contains("refusing to open"),
            "clean refusal, got: {}",
            e.message
        ),
    }
    assert_eq!(
        std::fs::read(&path).unwrap(),
        bytes,
        "refused open leaves the file byte-for-byte untouched"
    );
}
