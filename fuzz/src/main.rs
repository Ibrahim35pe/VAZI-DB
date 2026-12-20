//! Deterministic mutation fuzz harness for two parsers that face
//! untrusted input:
//!   * SQL: `vazi_sql::parser::parse_all` + `parse_expr_only`
//!   * VZP/1: `vazi_protocol::read_frame`, payload `Reader`, and the
//!     Hello/HelloOk/AuthOk/ErrorMessage decoders
//!
//! No external crates. A seeded xorshift64* PRNG makes every run
//! reproducible: same `--seed` + `--iterations` = same cases. A panic
//! (caught via `catch_unwind`), a round-trip violation, or a tampered
//! frame that is accepted is a failure: the exact input is written to
//! `fuzz/fuzz-failures/` and the process exits nonzero.
//!
//! Usage:
//!   cargo run --release --manifest-path fuzz/Cargo.toml -- \
//!       [--seed N] [--iterations N] [--target sql|evp|all]
//!       [--corpus DIR] [--max-nesting N]
//!
//! Known limit: deeply nested expressions recurse in the parser, so
//! nesting is capped (`--max-nesting`, default 200). Stack exhaustion
//! from adversarial nesting is a separate, documented concern — this
//! harness proves panic-freedom within the cap, not beyond it.

use std::io::Cursor;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::time::Instant;

use vazi_protocol::{
    count_parameters, encode_frame, msg, read_frame, AuthOk, ErrorMessage, Hello, HelloOk,
    Reader, Writer, DEFAULT_MAX_FRAME,
};
use vazi_types::Value;

// ---------------------------------------------------------------------------
// Deterministic PRNG (xorshift64*)
// ---------------------------------------------------------------------------

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Rng(seed.max(1))
    }
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        if n == 0 {
            0
        } else {
            (self.next() % n as u64) as usize
        }
    }
    fn byte(&mut self) -> u8 {
        (self.next() >> 32) as u8
    }
}

// ---------------------------------------------------------------------------
// SQL target
// ---------------------------------------------------------------------------

const SQL_SEEDS: &[&str] = &[
    "SELECT id, name FROM t WHERE id > 1 AND name <> 'x' ORDER BY id LIMIT 10",
    "INSERT INTO t (id, name, price) VALUES (1, 'a', 10.50), (2, 'b''s', 2.25)",
    "CREATE TABLE t (id BIGINT PRIMARY KEY, name TEXT NOT NULL, price MONEY(USD), \
     CONSTRAINT ck CHECK (id > 0))",
    "UPDATE t SET name = 'z', price = price * 2 WHERE id IN (1, 2, 3) RETURNING id",
    "DELETE FROM t WHERE id BETWEEN 1 AND 5 OR name LIKE 'a%'",
    "WITH c AS (SELECT id FROM t) SELECT COUNT(*), SUM(id) FROM c JOIN u ON c.id = u.id \
     GROUP BY u.grp HAVING COUNT(*) > 1",
    "SELECT CASE WHEN id = 1 THEN 'one' ELSE 'other' END, COALESCE(name, 'n/a'), \
     CAST(price AS TEXT) FROM t",
    "ALTER TABLE t ADD COLUMN email EMAIL; CREATE INDEX idx_t_name ON t (name)",
    "BEGIN; INSERT INTO t VALUES (1, 'a'); COMMIT",
    "SELECT * FROM t WHERE NOT (id = 1 OR id = 2) AND created_at >= '2026-01-01'",
    "SELECT ARRAY[1,2,3], INTERVAL '1 day', TIMESTAMPTZ '2026-01-01 00:00:00+00'",
    "SELECT a.id, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id) FROM t a LEFT JOIN u ON a.id=u.id",
];

const SQL_TOKENS: &[&str] = &[
    "SELECT", "FROM", "WHERE", "(", ")", ",", ";", "'", "''", "--", "/*", "*/",
    "AND", "OR", "NOT", "=", "<>", "<=", "1", "1.5", "'str'", "NULL", "TRUE",
    "INSERT INTO", "VALUES", "CREATE TABLE", "PRIMARY KEY", "JOIN", "ON",
    "GROUP BY", "LIMIT", "?", "$1", "CASE", "WHEN", "THEN", "END", "CAST",
    "AS", "TEXT", "BIGINT", "MONEY(USD)", "ARRAY[", "]", "\\", "\u{0}",
    "é", "🧪", "1e999", "999999999999999999999999999", "0x", "..", "@",
];

fn mutate_sql(rng: &mut Rng, seeds: &[String]) -> String {
    let mut s = seeds[rng.below(seeds.len())].clone();
    let mutations = 1 + rng.below(6);
    for _ in 0..mutations {
        match rng.below(8) {
            0 => {
                // splice in a dictionary token at a char boundary
                if s.is_empty() {
                    s = SQL_TOKENS[rng.below(SQL_TOKENS.len())].to_string();
                } else {
                    let mut pos = rng.below(s.len() + 1);
                    while pos < s.len() && !s.is_char_boundary(pos) {
                        pos += 1;
                    }
                    s.insert_str(pos, SQL_TOKENS[rng.below(SQL_TOKENS.len())]);
                }
            }
            1 => {
                // delete a slice
                if s.len() > 2 {
                    let start = rng.below(s.len());
                    let end = (start + 1 + rng.below(s.len() - start)).min(s.len());
                    let start = (0..=start).rev().find(|i| s.is_char_boundary(*i)).unwrap_or(0);
                    let end = (end..=s.len()).find(|i| s.is_char_boundary(*i)).unwrap_or(s.len());
                    s.replace_range(start..end, "");
                }
            }
            2 => {
                // duplicate a slice
                if s.len() > 2 {
                    let start = rng.below(s.len() / 2);
                    let end = (start + 1 + rng.below(s.len() - start)).min(s.len());
                    let start = (0..=start).rev().find(|i| s.is_char_boundary(*i)).unwrap_or(0);
                    let end = (end..=s.len()).find(|i| s.is_char_boundary(*i)).unwrap_or(s.len());
                    let slice = s[start..end].to_string();
                    let mut pos = rng.below(s.len() + 1);
                    while pos < s.len() && !s.is_char_boundary(pos) {
                        pos += 1;
                    }
                    s.insert_str(pos, &slice);
                }
            }
            3 => {
                // truncate
                if !s.is_empty() {
                    let mut cut = rng.below(s.len() + 1);
                    while cut < s.len() && !s.is_char_boundary(cut) {
                        cut += 1;
                    }
                    s.truncate(cut);
                }
            }
            4 => {
                // byte flip (lossy: parser must cope with any &str)
                let mut bytes = s.into_bytes();
                if !bytes.is_empty() {
                    let i = rng.below(bytes.len());
                    bytes[i] = rng.byte();
                }
                s = String::from_utf8_lossy(&bytes).into_owned();
            }
            5 => {
                // splice two seeds
                let other = &seeds[rng.below(seeds.len())];
                s = format!("{s} {other}");
            }
            6 => {
                // random junk
                let junk: String = (0..rng.below(40))
                    .map(|_| (32 + rng.below(95)) as u8 as char)
                    .collect();
                s = format!("{s}{junk}");
            }
            _ => {
                // repeat a token many times (long input / deep lists)
                let token = SQL_TOKENS[rng.below(SQL_TOKENS.len())];
                s = format!("{s}{}", token.repeat(1 + rng.below(50)));
            }
        }
        if s.len() > 64 * 1024 {
            s.truncate(64 * 1024);
            while !s.is_char_boundary(s.len()) {
                s.pop();
            }
        }
    }
    s
}

fn nested_sql(rng: &mut Rng, max_nesting: usize) -> String {
    let depth = 1 + rng.below(max_nesting.max(1));
    match rng.below(5) {
        0 => format!("SELECT {}1{}", "(".repeat(depth), ")".repeat(depth)),
        1 => format!("SELECT {}1", "-".repeat(depth)),
        2 => format!("SELECT {}TRUE FROM t", "NOT ".repeat(depth)),
        3 => format!(
            "SELECT {}1{} FROM t",
            "COALESCE(".repeat(depth),
            ", 0)".repeat(depth)
        ),
        _ => {
            let items: Vec<String> = (0..depth).map(|i| i.to_string()).collect();
            format!("SELECT * FROM t WHERE id IN ({})", items.join(","))
        }
    }
}

fn run_sql_case(input: &str) -> Result<bool, String> {
    // Returns Ok(parsed_ok). Err = panic or invariant violation.
    let owned = input.to_string();
    let result = catch_unwind(AssertUnwindSafe(|| {
        let parsed = vazi_sql::parser::parse_all(&owned);
        let expr = vazi_sql::parser::parse_expr_only(&owned);
        let _ = count_parameters(&owned);
        if let Ok(statements) = &parsed {
            // Debug formatting of a parsed AST must not panic either.
            let _ = format!("{statements:?}");
        }
        parsed.is_ok() || expr.is_ok()
    }));
    result.map_err(|_| format!("panic parsing SQL: {input:?}"))
}

// ---------------------------------------------------------------------------
// VZP target
// ---------------------------------------------------------------------------

fn evp_seeds() -> Vec<Vec<u8>> {
    let hello = Hello {
        min_version: 1,
        max_version: 1,
        database: "vazi".into(),
        schema_revision: Some(1),
        client_name: "fuzz".into(),
        client_version: "0.1.0".into(),
        allow_retired: false,
    };
    let mut writer = Writer::new();
    writer
        .u8(1)
        .bool(true)
        .u16(7)
        .u32(123456)
        .u64(u64::MAX)
        .i64(-42)
        .string("héllo")
        .bytes(&[0, 1, 2, 255])
        .opt_u64(Some(9))
        .value(&Value::Text("x".into()))
        .values(&[Value::Int64(1), Value::Bool(false), Value::Null]);
    vec![
        encode_frame(msg::HELLO, &hello.encode()),
        encode_frame(msg::QUERY, b"SELECT 1"),
        encode_frame(msg::PING, &[]),
        encode_frame(
            msg::AUTH_OK,
            &AuthOk {
                username: "admin".into(),
                role: vazi_protocol::Role::Admin,
                pinned_revision: Some(1),
                lease_id: Some(7),
            }
            .encode(),
        ),
        encode_frame(
            msg::ERROR,
            &ErrorMessage {
                code: 1000,
                message: "boom".into(),
                fatal: false,
            }
            .encode(),
        ),
        encode_frame(msg::QUERY, &writer.buf),
        encode_frame(200, &[0xFF; 64]),
        Vec::new(),
        b"EVP1".to_vec(),
    ]
}

fn mutate_bytes(rng: &mut Rng, seeds: &[Vec<u8>]) -> Vec<u8> {
    let mut data = seeds[rng.below(seeds.len())].clone();
    let mutations = 1 + rng.below(8);
    for _ in 0..mutations {
        match rng.below(7) {
            0 => {
                if !data.is_empty() {
                    let i = rng.below(data.len());
                    data[i] = rng.byte();
                }
            }
            1 => {
                if !data.is_empty() {
                    let cut = rng.below(data.len() + 1);
                    data.truncate(cut);
                }
            }
            2 => {
                let pos = rng.below(data.len() + 1);
                data.insert(pos, rng.byte());
            }
            3 => {
                if data.len() > 2 {
                    let start = rng.below(data.len());
                    let end = (start + 1 + rng.below(data.len() - start)).min(data.len());
                    data.drain(start..end);
                }
            }
            4 => {
                // length-field attack: huge declared payload
                if data.len() >= 12 {
                    data[8..12].copy_from_slice(&u32::MAX.to_be_bytes());
                }
            }
            5 => {
                let other = &seeds[rng.below(seeds.len())];
                data.extend_from_slice(other);
            }
            _ => {
                if !data.is_empty() {
                    let i = rng.below(data.len());
                    data[i] ^= 1 << rng.below(8);
                }
            }
        }
        if data.len() > 128 * 1024 {
            data.truncate(128 * 1024);
        }
    }
    data
}

fn run_evp_case(data: &[u8]) -> Result<bool, String> {
    let owned = data.to_vec();
    let result = catch_unwind(AssertUnwindSafe(|| {
        let mut accepted = false;
        for max_frame in [DEFAULT_MAX_FRAME, 64usize, 0usize] {
            let mut cursor = Cursor::new(&owned);
            match read_frame(&mut cursor, max_frame) {
                Ok(Some(frame)) => {
                    accepted = true;
                    // Every payload decoder must fail soft, never panic.
                    let _ = Hello::decode(&frame.payload);
                    let _ = HelloOk::decode(&frame.payload);
                    let _ = AuthOk::decode(&frame.payload);
                    let _ = ErrorMessage::decode(&frame.payload);
                    let mut reader = Reader::new(&frame.payload);
                    let _ = reader.u8();
                    let _ = reader.bool();
                    let _ = reader.u16();
                    let _ = reader.u32();
                    let _ = reader.u64();
                    let _ = reader.i64();
                    let _ = reader.string();
                    let _ = reader.bytes();
                    let _ = reader.opt_u64();
                    let _ = reader.value();
                    let _ = reader.values();
                    let _ = reader.finish();
                }
                Ok(None) => {}
                Err(_) => {}
            }
        }
        // Decoders directly on raw mutated bytes too.
        let _ = Hello::decode(&owned);
        let _ = HelloOk::decode(&owned);
        let _ = AuthOk::decode(&owned);
        let _ = ErrorMessage::decode(&owned);
        let mut reader = Reader::new(&owned);
        let _ = reader.values();
        accepted
    }));
    result.map_err(|_| format!("panic parsing VZP frame: {} bytes", data.len()))
}

fn check_evp_properties(rng: &mut Rng) -> Result<(), String> {
    // Round-trip: encode -> read is identity.
    let payload_len = rng.below(512);
    let payload: Vec<u8> = (0..payload_len).map(|_| rng.byte()).collect();
    let msg_type = rng.byte();
    let frame = encode_frame(msg_type, &payload);
    let mut cursor = Cursor::new(&frame);
    match read_frame(&mut cursor, DEFAULT_MAX_FRAME) {
        Ok(Some(read)) => {
            if read.msg_type != msg_type || read.payload != payload {
                return Err("VZP round-trip mismatch".into());
            }
        }
        other => return Err(format!("VZP round-trip failed: {other:?}")),
    }
    // Tamper: flipping any payload or CRC byte must be rejected.
    if !payload.is_empty() {
        let mut tampered = frame.clone();
        let i = 12 + rng.below(payload.len());
        tampered[i] ^= 0xFF;
        let mut cursor = Cursor::new(&tampered);
        if let Ok(Some(_)) = read_frame(&mut cursor, DEFAULT_MAX_FRAME) {
            return Err("tampered VZP payload was accepted".into());
        }
    }
    let mut tampered = frame.clone();
    let last = tampered.len() - 1;
    tampered[last] ^= 0xFF;
    let mut cursor = Cursor::new(&tampered);
    if let Ok(Some(_)) = read_frame(&mut cursor, DEFAULT_MAX_FRAME) {
        return Err("tampered VZP CRC was accepted".into());
    }
    // Truncation at any point must error (or clean EOF only at 0 bytes).
    for cut in 1..frame.len() {
        let mut cursor = Cursor::new(&frame[..cut]);
        if let Ok(Some(_)) = read_frame(&mut cursor, DEFAULT_MAX_FRAME) {
            return Err(format!("truncated VZP frame ({cut} bytes) was accepted"));
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Driver
// ---------------------------------------------------------------------------

fn load_corpus(dir: &Path) -> (Vec<String>, Vec<Vec<u8>>) {
    let mut sql = Vec::new();
    let mut evp = Vec::new();
    if let Ok(entries) = std::fs::read_dir(dir.join("sql")) {
        for entry in entries.flatten() {
            if let Ok(text) = std::fs::read_to_string(entry.path()) {
                sql.push(text);
            }
        }
    }
    if let Ok(entries) = std::fs::read_dir(dir.join("evp")) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().map(|e| e == "hex").unwrap_or(false) {
                if let Ok(text) = std::fs::read_to_string(&path) {
                    let hex: String = text.chars().filter(|c| !c.is_whitespace()).collect();
                    let bytes: Option<Vec<u8>> = (0..hex.len())
                        .step_by(2)
                        .map(|i| u8::from_str_radix(hex.get(i..i + 2)?, 16).ok())
                        .collect();
                    if let Some(bytes) = bytes {
                        evp.push(bytes);
                    }
                }
            } else if let Ok(bytes) = std::fs::read(&path) {
                evp.push(bytes);
            }
        }
    }
    (sql, evp)
}

fn save_failure(kind: &str, seed: u64, iteration: usize, input: &[u8],
                corpus: &Path) -> PathBuf {
    let dir = corpus.parent().map(|p| p.join("fuzz-failures"))
        .unwrap_or_else(|| PathBuf::from("fuzz-failures"));
    let _ = std::fs::create_dir_all(&dir);
    let path = dir.join(format!("{kind}-seed{seed}-iter{iteration}.bin"));
    let _ = std::fs::write(&path, input);
    path
}

fn main() {
    // Keep panic output to one line; catch_unwind does the reporting.
    std::panic::set_hook(Box::new(|info| {
        eprintln!("panic caught by fuzz harness: {info}");
    }));

    let mut seed: u64 = 1;
    let mut iterations: usize = 50_000;
    let mut target = "all".to_string();
    let mut corpus = PathBuf::from("fuzz/corpus");
    let mut max_nesting: usize = 200;
    let args: Vec<String> = std::env::args().collect();
    let mut i = 1;
    while i < args.len() {
        let value = args.get(i + 1).cloned().unwrap_or_default();
        match args[i].as_str() {
            "--seed" => seed = value.parse().unwrap_or(1),
            "--iterations" => iterations = value.parse().unwrap_or(50_000),
            "--target" => target = value,
            "--corpus" => corpus = PathBuf::from(value),
            "--max-nesting" => max_nesting = value.parse().unwrap_or(200),
            "--help" | "-h" => {
                println!("vazi-fuzz [--seed N] [--iterations N] [--target sql|evp|all] \
                          [--corpus DIR] [--max-nesting N]");
                return;
            }
            other => {
                eprintln!("unknown argument {other}");
                std::process::exit(2);
            }
        }
        i += 2;
    }

    let (mut sql_seeds, mut evp_seed_list) = load_corpus(&corpus);
    sql_seeds.extend(SQL_SEEDS.iter().map(|s| s.to_string()));
    evp_seed_list.extend(evp_seeds());

    // Regression pass: every corpus seed verbatim, before mutation.
    // (corpus/sql/known-failures/ is intentionally not loaded; move a
    // file up into corpus/sql/ once its bug is fixed.)
    for (idx, input) in sql_seeds.iter().enumerate() {
        if target == "all" || target == "sql" {
            if let Err(message) = run_sql_case(input) {
                eprintln!("FAIL corpus sql seed {idx}: {message}");
                std::process::exit(1);
            }
        }
    }
    for (idx, input) in evp_seed_list.iter().enumerate() {
        if target == "all" || target == "evp" {
            if let Err(message) = run_evp_case(input) {
                eprintln!("FAIL corpus evp seed {idx}: {message}");
                std::process::exit(1);
            }
        }
    }

    let mut rng = Rng::new(seed);
    let started = Instant::now();
    let (mut sql_ok, mut sql_err, mut evp_ok, mut evp_err, mut properties) =
        (0usize, 0usize, 0usize, 0usize, 0usize);

    for iteration in 0..iterations {
        if target == "all" || target == "sql" {
            let input = if iteration % 16 == 15 {
                nested_sql(&mut rng, max_nesting)
            } else {
                mutate_sql(&mut rng, &sql_seeds)
            };
            match run_sql_case(&input) {
                Ok(true) => sql_ok += 1,
                Ok(false) => sql_err += 1,
                Err(message) => {
                    let path = save_failure("sql", seed, iteration, input.as_bytes(), &corpus);
                    eprintln!("FAIL seed={seed} iteration={iteration}: {message}");
                    eprintln!("input saved to {}", path.display());
                    std::process::exit(1);
                }
            }
        }
        if target == "all" || target == "evp" {
            let input = mutate_bytes(&mut rng, &evp_seed_list);
            match run_evp_case(&input) {
                Ok(true) => evp_ok += 1,
                Ok(false) => evp_err += 1,
                Err(message) => {
                    let path = save_failure("evp", seed, iteration, &input, &corpus);
                    eprintln!("FAIL seed={seed} iteration={iteration}: {message}");
                    eprintln!("input saved to {}", path.display());
                    std::process::exit(1);
                }
            }
            if iteration % 64 == 0 {
                properties += 1;
                if let Err(message) = check_evp_properties(&mut rng) {
                    eprintln!("FAIL seed={seed} iteration={iteration}: {message}");
                    std::process::exit(1);
                }
            }
        }
    }

    let elapsed = started.elapsed();
    let cases = sql_ok + sql_err + evp_ok + evp_err;
    println!(
        "vazi-fuzz seed={seed} iterations={iterations} target={target} \
         sql_parsed={sql_ok} sql_rejected={sql_err} evp_accepted={evp_ok} \
         evp_rejected={evp_err} property_checks={properties} panics=0 \
         elapsed_ms={} cases_per_sec={:.0}",
        elapsed.as_millis(),
        cases as f64 / elapsed.as_secs_f64().max(0.001)
    );
}
