//! Embedded performance suite (Phase 4): deterministic workloads against
//! the in-process VAZI engine, one JSON line per result on stdout.
//! Human-readable progress goes to stderr only.
//!
//! Usage:
//!   cargo run --release -p vazi-sql --example perf_suite -- \
//!       --rows 10000 --dir ~/workspace/vazi-perf-data
//!
//! `--dir` is deleted and recreated. Data is deterministic:
//! items(id, grp=id%100, label='value-{id}', amount=(id*7)%100000)
//! for id in 1..=rows, plus grps(grp, name) with 100 rows.
//!
//! Order: load -> checksum (count + sum(amount), before any mutation,
//! so it is comparable across engines) -> index -> reads ->
//! group/join/range -> concurrent readers -> writes/mixed/txns ->
//! recovery (drop + reopen + COUNT) last. One `meta` JSON line is
//! emitted at the end (RSS after load, peak RSS, on-disk bytes
//! measured after close / before reopen, recovery time, checksum).
//!
//! Memory guard: if VmRSS exceeds VAZI_PERF_RSS_LIMIT_KB (default 0 =
//! no limit) during load, an `aborted` JSON line is printed and the
//! process exits with code 3, protecting small VMs at large scales.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;
use vazi_sql::{Session, VaziDb};
use vazi_types::Value;

// ---------- small helpers ----------

fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

fn percentile(sorted_us: &[f64], p: f64) -> f64 {
    if sorted_us.is_empty() {
        return 0.0;
    }
    let rank = (p / 100.0 * sorted_us.len() as f64).ceil() as usize;
    sorted_us[rank.saturating_sub(1).min(sorted_us.len() - 1)]
}

/// Emit one workload result line (the contract) and flush.
fn emit(scale: i64, workload: &str, ops: u64, secs: f64, lat_us: Option<&[f64]>, notes: &str) {
    let (p50, p95, p99) = match lat_us {
        Some(l) if !l.is_empty() => {
            let mut sorted = l.to_vec();
            sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
            (
                format!("{:.1}", percentile(&sorted, 50.0)),
                format!("{:.1}", percentile(&sorted, 95.0)),
                format!("{:.1}", percentile(&sorted, 99.0)),
            )
        }
        _ => ("null".into(), "null".into(), "null".into()),
    };
    let ops_per_s = if secs > 0.0 { ops as f64 / secs } else { 0.0 };
    println!(
        "{{\"engine\":\"vazi-embedded\",\"scale\":{scale},\"workload\":\"{workload}\",\
         \"ops\":{ops},\"secs\":{secs:.6},\"ops_per_s\":{ops_per_s:.1},\
         \"p50_us\":{p50},\"p95_us\":{p95},\"p99_us\":{p99},\
         \"notes\":\"{}\"}}",
        json_escape(notes)
    );
    use std::io::Write;
    let _ = std::io::stdout().flush();
    eprintln!("[perf] {workload}: {ops} ops in {secs:.3}s ({ops_per_s:.0} ops/s)");
}

/// (VmRSS kB, VmHWM kB) from /proc/self/status; (0, 0) if unavailable.
fn rss_kb() -> (u64, u64) {
    let mut rss = 0u64;
    let mut hwm = 0u64;
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                rss = rest
                    .split_whitespace()
                    .next()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0);
            } else if let Some(rest) = line.strip_prefix("VmHWM:") {
                hwm = rest
                    .split_whitespace()
                    .next()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0);
            }
        }
    }
    (rss, hwm)
}

fn dir_bytes(dir: &Path) -> u64 {
    let mut total = 0u64;
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                total += dir_bytes(&path);
            } else if let Ok(meta) = entry.metadata() {
                total += meta.len();
            }
        }
    }
    total
}

/// Deterministic LCG so every engine/run sees the same id sequence.
struct Lcg(u64);
impl Lcg {
    fn next_id(&mut self, rows: i64) -> i64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        ((self.0 >> 33) % rows as u64) as i64 + 1
    }
}

fn as_i64(v: &Value) -> i64 {
    match v {
        Value::Int64(n) => *n,
        Value::Int32(n) => *n as i64,
        Value::Int16(n) => *n as i64,
        Value::UInt64(n) => *n as i64,
        other => panic!("expected integer value, got {other:?}"),
    }
}

type BoxErr = Box<dyn std::error::Error>;

fn point_read(s: &mut Session, id: i64) -> Result<(), BoxErr> {
    let r = s.execute(
        "SELECT id, grp, label, amount FROM items WHERE id = $1",
        &[Value::Int64(id)],
    )?;
    assert_eq!(
        r.rows.len(),
        1,
        "point read id={id} returned {} rows",
        r.rows.len()
    );
    Ok(())
}

fn point_update(s: &mut Session, id: i64) -> Result<(), BoxErr> {
    s.execute(
        "UPDATE items SET amount = amount + 1 WHERE id = $1",
        &[Value::Int64(id)],
    )?;
    Ok(())
}

// ---------- main ----------

fn main() {
    std::process::exit(match run() {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("[perf] ERROR: {e}");
            1
        }
    });
}

fn run() -> Result<(), BoxErr> {
    let mut rows: i64 = 10_000;
    let mut dir: Option<PathBuf> = None;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--rows" => {
                rows = args.next().ok_or("--rows needs a value")?.parse()?;
            }
            "--dir" => {
                dir = Some(PathBuf::from(args.next().ok_or("--dir needs a value")?));
            }
            other => return Err(format!("unknown argument: {other}").into()),
        }
    }
    let dir = dir.ok_or("--dir PATH is required")?;
    if rows < 1 {
        return Err("--rows must be >= 1".into());
    }
    let rss_limit_kb: u64 = std::env::var("VAZI_PERF_RSS_LIMIT_KB")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);

    if dir.exists() {
        std::fs::remove_dir_all(&dir)?;
    }
    eprintln!(
        "[perf] scale={rows} dir={} rss_limit_kb={rss_limit_kb}",
        dir.display()
    );

    let db: Arc<VaziDb> = VaziDb::open(&dir)?;
    let mut s = db.session();
    s.execute(
        "CREATE TABLE items (id BIGINT PRIMARY KEY, grp BIGINT, label TEXT, amount BIGINT)",
        &[],
    )?;
    s.execute("CREATE TABLE grps (grp BIGINT PRIMARY KEY, name TEXT)", &[])?;
    s.execute(
        &format!(
            "INSERT INTO grps VALUES {}",
            (0..100)
                .map(|g| format!("({g}, 'group-{g}')"))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        &[],
    )?;

    // ---- load_batch_insert: 1000 rows per INSERT (autocommit txn) ----
    let load_start = Instant::now();
    let mut loaded: i64 = 0;
    let mut next_progress: i64 = 100_000;
    while loaded < rows {
        let end = (loaded + 1000).min(rows);
        let vals: Vec<String> = ((loaded + 1)..=end)
            .map(|i| format!("({i}, {}, 'value-{i}', {})", i % 100, (i * 7) % 100_000))
            .collect();
        s.execute(
            &format!("INSERT INTO items VALUES {}", vals.join(", ")),
            &[],
        )?;
        loaded = end;
        let (rss, _) = rss_kb();
        if rss_limit_kb > 0 && rss > rss_limit_kb {
            println!(
                "{{\"engine\":\"vazi-embedded\",\"scale\":{rows},\"kind\":\"aborted\",\
                 \"reason\":\"rss_limit\",\"rows_loaded\":{loaded},\"rss_kb\":{rss}}}"
            );
            use std::io::Write;
            let _ = std::io::stdout().flush();
            eprintln!(
                "[perf] ABORTED: RSS {rss} kB exceeds limit {rss_limit_kb} kB \
                 after {loaded}/{rows} rows"
            );
            std::process::exit(3);
        }
        if loaded >= next_progress || loaded == rows {
            eprintln!("[perf] load progress: {loaded}/{rows} rows, RSS {rss} kB");
            next_progress += 100_000;
        }
    }
    let load_secs = load_start.elapsed().as_secs_f64();
    emit(
        rows,
        "load_batch_insert",
        rows as u64,
        load_secs,
        None,
        "1000 rows per INSERT, autocommit; literal multi-row VALUES",
    );
    let (rss_after_load, _) = rss_kb();

    // ---- checksum BEFORE index/mutations: comparable across engines ----
    let r = s.execute("SELECT COUNT(*), SUM(amount) FROM items", &[])?;
    let checksum_count = as_i64(&r.rows[0][0]);
    let checksum_sum = as_i64(&r.rows[0][1]);
    let expect_sum: i64 = (1..=rows).map(|i| (i * 7) % 100_000).sum();
    if checksum_count != rows || checksum_sum != expect_sum {
        return Err(format!(
            "checksum mismatch: count={checksum_count} (want {rows}), \
             sum={checksum_sum} (want {expect_sum})"
        )
        .into());
    }
    eprintln!("[perf] checksum ok: count={checksum_count} sum={checksum_sum}");

    // ---- index_build ----
    let t = Instant::now();
    s.execute("CREATE INDEX items_grp ON items (grp)", &[])?;
    let secs = t.elapsed().as_secs_f64();
    emit(
        rows,
        "index_build",
        1,
        secs,
        Some(&[secs * 1e6]),
        "CREATE INDEX items_grp ON items(grp)",
    );

    // ---- point_read_pk ----
    let n_reads: i64 = if rows >= 5_000_000 { 2_000 } else { 5_000 };
    let mut lcg = Lcg(0x9E3779B97F4A7C15);
    let mut lat = Vec::with_capacity(n_reads as usize);
    let t = Instant::now();
    for _ in 0..n_reads {
        let id = lcg.next_id(rows);
        let op = Instant::now();
        point_read(&mut s, id)?;
        lat.push(op.elapsed().as_secs_f64() * 1e6);
    }
    emit(
        rows,
        "point_read_pk",
        n_reads as u64,
        t.elapsed().as_secs_f64(),
        Some(&lat),
        "parameterised PK lookup, deterministic LCG ids",
    );

    // ---- index_scan_grp_count ----
    let mut lat = Vec::with_capacity(200);
    let t = Instant::now();
    for i in 0..200i64 {
        let op = Instant::now();
        let r = s.execute(
            "SELECT COUNT(*) FROM items WHERE grp = $1",
            &[Value::Int64(i % 100)],
        )?;
        assert_eq!(r.rows.len(), 1);
        lat.push(op.elapsed().as_secs_f64() * 1e6);
    }
    emit(
        rows,
        "index_scan_grp_count",
        200,
        t.elapsed().as_secs_f64(),
        Some(&lat),
        "COUNT(*) WHERE grp=$1, grp cycles 0..99 twice",
    );

    // ---- range_scan_1000 ----
    let mut lat = Vec::with_capacity(30);
    let span = (rows - 1000).max(1);
    let t = Instant::now();
    for i in 0..30i64 {
        let start = (i * 9973) % span;
        let op = Instant::now();
        let r = s.execute(
            "SELECT id, grp, label, amount FROM items WHERE id > $1 AND id <= $2",
            &[Value::Int64(start), Value::Int64(start + 1000)],
        )?;
        if rows >= 1000 {
            assert_eq!(
                r.rows.len(),
                1000,
                "range scan returned {} rows",
                r.rows.len()
            );
        }
        lat.push(op.elapsed().as_secs_f64() * 1e6);
    }
    emit(
        rows,
        "range_scan_1000",
        30,
        t.elapsed().as_secs_f64(),
        Some(&lat),
        "30 range queries, 1000 rows each, deterministic starts",
    );

    // ---- group_by / join_group_by ----
    let reps: u64 = if rows <= 200_000 {
        20
    } else if rows <= 2_000_000 {
        10
    } else {
        3
    };
    let mut lat = Vec::with_capacity(reps as usize);
    let t = Instant::now();
    for _ in 0..reps {
        let op = Instant::now();
        let r = s.execute(
            "SELECT grp, COUNT(*), SUM(amount) FROM items GROUP BY grp",
            &[],
        )?;
        assert_eq!(r.rows.len(), 100.min(rows as usize));
        lat.push(op.elapsed().as_secs_f64() * 1e6);
    }
    emit(
        rows,
        "group_by",
        reps,
        t.elapsed().as_secs_f64(),
        Some(&lat),
        "GROUP BY grp COUNT/SUM over full table",
    );

    let mut lat = Vec::with_capacity(reps as usize);
    let t = Instant::now();
    for _ in 0..reps {
        let op = Instant::now();
        let r = s.execute(
            "SELECT g.name, COUNT(*), SUM(i.amount) FROM items i \
             JOIN grps g ON g.grp = i.grp GROUP BY g.name",
            &[],
        )?;
        assert_eq!(r.rows.len(), 100.min(rows as usize));
        lat.push(op.elapsed().as_secs_f64() * 1e6);
    }
    emit(
        rows,
        "join_group_by",
        reps,
        t.elapsed().as_secs_f64(),
        Some(&lat),
        "items JOIN grps GROUP BY name COUNT/SUM",
    );

    // ---- concurrent_readers_4: one session per thread ----
    let t = Instant::now();
    let lat: Vec<f64> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..4u64)
            .map(|tid| {
                let db = Arc::clone(&db);
                scope.spawn(move || -> Result<Vec<f64>, String> {
                    let mut s = db.session();
                    let mut lcg = Lcg(0x9E3779B97F4A7C15 ^ (tid + 1));
                    let mut lat = Vec::with_capacity(2000);
                    for _ in 0..2000 {
                        let id = lcg.next_id(rows);
                        let op = Instant::now();
                        point_read(&mut s, id).map_err(|e| e.to_string())?;
                        lat.push(op.elapsed().as_secs_f64() * 1e6);
                    }
                    s.disconnect();
                    Ok(lat)
                })
            })
            .collect();
        let mut all = Vec::with_capacity(8000);
        for h in handles {
            all.extend(h.join().expect("reader thread panicked")?);
        }
        Ok::<Vec<f64>, String>(all)
    })?;
    emit(
        rows,
        "concurrent_readers_4",
        8000,
        t.elapsed().as_secs_f64(),
        Some(&lat),
        "4 threads x 2000 point reads, session per thread",
    );

    // ---- mixed_90r_10w (writes begin; checksum already taken) ----
    let mut lcg = Lcg(0xD1B54A32D192ED03);
    let mut lat = Vec::with_capacity(2000);
    let t = Instant::now();
    for i in 0..2000 {
        let id = lcg.next_id(rows);
        let op = Instant::now();
        if i % 10 == 9 {
            point_update(&mut s, id)?;
        } else {
            point_read(&mut s, id)?;
        }
        lat.push(op.elapsed().as_secs_f64() * 1e6);
    }
    emit(
        rows,
        "mixed_90r_10w",
        2000,
        t.elapsed().as_secs_f64(),
        Some(&lat),
        "1800 point reads + 200 point updates (autocommit), single session",
    );

    // ---- concurrent_writers_4: disjoint quarter ranges ----
    let quarter = (rows / 4).max(1);
    let t = Instant::now();
    let lat: Vec<f64> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..4i64)
            .map(|tid| {
                let db = Arc::clone(&db);
                scope.spawn(move || -> Result<Vec<f64>, String> {
                    let mut s = db.session();
                    let mut lat = Vec::with_capacity(250);
                    for i in 0..250i64 {
                        let id = tid * quarter + (i * 37) % quarter + 1;
                        let op = Instant::now();
                        point_update(&mut s, id).map_err(|e| e.to_string())?;
                        lat.push(op.elapsed().as_secs_f64() * 1e6);
                    }
                    s.disconnect();
                    Ok(lat)
                })
            })
            .collect();
        let mut all = Vec::with_capacity(1000);
        for h in handles {
            all.extend(h.join().expect("writer thread panicked")?);
        }
        Ok::<Vec<f64>, String>(all)
    })?;
    emit(
        rows,
        "concurrent_writers_4",
        1000,
        t.elapsed().as_secs_f64(),
        Some(&lat),
        "4 threads x 250 autocommit point updates, disjoint quarters",
    );

    // ---- concurrent_mixed_2r2w ----
    let half = (rows / 2).max(1);
    let t = Instant::now();
    let lat: Vec<f64> = std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for tid in 0..2u64 {
            let db = Arc::clone(&db);
            handles.push(scope.spawn(move || -> Result<Vec<f64>, String> {
                let mut s = db.session();
                let mut lcg = Lcg(0xA0761D6478BD642F ^ (tid + 1));
                let mut lat = Vec::with_capacity(2000);
                for _ in 0..2000 {
                    let id = lcg.next_id(rows);
                    let op = Instant::now();
                    point_read(&mut s, id).map_err(|e| e.to_string())?;
                    lat.push(op.elapsed().as_secs_f64() * 1e6);
                }
                s.disconnect();
                Ok(lat)
            }));
        }
        for tid in 0..2i64 {
            let db = Arc::clone(&db);
            handles.push(scope.spawn(move || -> Result<Vec<f64>, String> {
                let mut s = db.session();
                let mut lat = Vec::with_capacity(250);
                for i in 0..250i64 {
                    let id = tid * half + (i * 53) % half + 1;
                    let op = Instant::now();
                    point_update(&mut s, id).map_err(|e| e.to_string())?;
                    lat.push(op.elapsed().as_secs_f64() * 1e6);
                }
                s.disconnect();
                Ok(lat)
            }));
        }
        let mut all = Vec::with_capacity(4500);
        for h in handles {
            all.extend(h.join().expect("mixed thread panicked")?);
        }
        Ok::<Vec<f64>, String>(all)
    })?;
    emit(
        rows,
        "concurrent_mixed_2r2w",
        4500,
        t.elapsed().as_secs_f64(),
        Some(&lat),
        "2 readers x 2000 + 2 writers x 250 (disjoint halves), session per thread",
    );

    // ---- point_update_autocommit ----
    let mut lcg = Lcg(0xE7037ED1A0B428DB);
    let mut lat = Vec::with_capacity(500);
    let t = Instant::now();
    for _ in 0..500 {
        let id = lcg.next_id(rows);
        let op = Instant::now();
        point_update(&mut s, id)?;
        lat.push(op.elapsed().as_secs_f64() * 1e6);
    }
    emit(
        rows,
        "point_update_autocommit",
        500,
        t.elapsed().as_secs_f64(),
        Some(&lat),
        "UPDATE amount=amount+1 WHERE id=$1, autocommit",
    );

    // ---- txn_1row / txn_10row: fresh ids above the loaded range ----
    let mut next_id = rows;
    let mut lat = Vec::with_capacity(200);
    let t = Instant::now();
    for _ in 0..200 {
        next_id += 1;
        let id = next_id;
        let op = Instant::now();
        s.execute("BEGIN", &[])?;
        s.execute(
            "INSERT INTO items VALUES ($1, $2, $3, $4)",
            &[
                Value::Int64(id),
                Value::Int64(id % 100),
                Value::Text(format!("value-{id}")),
                Value::Int64((id * 7) % 100_000),
            ],
        )?;
        s.execute("COMMIT", &[])?;
        lat.push(op.elapsed().as_secs_f64() * 1e6);
    }
    emit(
        rows,
        "txn_1row",
        200,
        t.elapsed().as_secs_f64(),
        Some(&lat),
        "200x BEGIN/INSERT(1 row, parameterised)/COMMIT, ids above loaded range",
    );

    let mut lat = Vec::with_capacity(100);
    let t = Instant::now();
    for _ in 0..100 {
        let op = Instant::now();
        s.execute("BEGIN", &[])?;
        for _ in 0..10 {
            next_id += 1;
            let id = next_id;
            s.execute(
                "INSERT INTO items VALUES ($1, $2, $3, $4)",
                &[
                    Value::Int64(id),
                    Value::Int64(id % 100),
                    Value::Text(format!("value-{id}")),
                    Value::Int64((id * 7) % 100_000),
                ],
            )?;
        }
        s.execute("COMMIT", &[])?;
        lat.push(op.elapsed().as_secs_f64() * 1e6);
    }
    emit(
        rows,
        "txn_10row",
        100,
        t.elapsed().as_secs_f64(),
        Some(&lat),
        "100x BEGIN/10x INSERT(1 row each, parameterised)/COMMIT",
    );

    // ---- close, measure disk, recovery_reopen last ----
    s.disconnect();
    drop(s);
    drop(db);
    let disk_bytes = dir_bytes(&dir);

    let t = Instant::now();
    let db = VaziDb::open(&dir)?;
    let mut s = db.session();
    let r = s.execute("SELECT COUNT(*) FROM items", &[])?;
    let recovered_count = as_i64(&r.rows[0][0]);
    let recovery_secs = t.elapsed().as_secs_f64();
    emit(
        rows,
        "recovery_reopen",
        1,
        recovery_secs,
        Some(&[recovery_secs * 1e6]),
        &format!(
            "drop + reopen + COUNT(*); recovered_count={recovered_count} \
                   (loaded {rows} + 1200 txn rows)"
        ),
    );
    s.disconnect();
    drop(s);
    drop(db);

    let (_, rss_peak_kb) = rss_kb();
    println!(
        "{{\"engine\":\"vazi-embedded\",\"scale\":{rows},\"kind\":\"meta\",\
         \"rss_kb\":{rss_after_load},\"rss_peak_kb\":{rss_peak_kb},\
         \"disk_bytes\":{disk_bytes},\"recovery_ms\":{:.3},\
         \"checksum_count\":{checksum_count},\"checksum_sum\":{checksum_sum}}}",
        recovery_secs * 1000.0
    );
    use std::io::Write;
    let _ = std::io::stdout().flush();
    Ok(())
}
