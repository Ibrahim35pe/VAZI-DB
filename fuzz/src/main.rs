//! Deterministic mutation fuzz harness for the parsers/codecs that
//! face untrusted or on-disk input:
//!   * SQL: `vazi_sql::parser::parse_all` + `parse_expr_only`
//!   * VZP/1: `vazi_protocol::read_frame`, payload `Reader`, and the
//!     Hello/HelloOk/AuthOk/ErrorMessage decoders
//!   * record/value encoding: `vazi_types::decode_value` /
//!     `decode_record` (+ re-encode idempotence, encoded-length and
//!     sortable/composite key invariants; structured random values
//!     must round-trip exactly)
//!   * WAL codec: `vazi_wal::codec::{compress,decompress}` and the
//!     frame scanners `frames_in_snapshot` / `snapshot_range`
//!     (+ periodic `replay` of mutated bytes via a temp file)
//!
//! No external crates. A seeded xorshift64* PRNG makes every run
//! reproducible: same `--seed` + `--iterations` = same cases. A panic
//! (caught via `catch_unwind`), a round-trip violation, or a tampered
//! frame that is accepted is a failure: the exact input is written to
//! `fuzz/fuzz-failures/` and the process exits nonzero.
//!
//! Usage:
//!   cargo run --release --manifest-path fuzz/Cargo.toml -- \
//!       [--seed N] [--iterations N]
//!       [--target sql|evp|vzp|record|wal|all]
//!       [--corpus DIR] [--max-nesting N]
//!
//! Known limits: deeply nested expressions recurse in the SQL parser,
//! so nesting is capped (`--max-nesting`, default 200); likewise
//! `decode_value`/`decode_record` recurse on nested ARRAY values with
//! no explicit depth limit in the decoder, so record inputs are
//! capped at 4 KiB here (max ~800 array levels). Stack exhaustion
//! from adversarial nesting beyond those caps is a separate,
//! documented concern (docs/LIMITS.md) — this harness proves
//! panic-freedom within the caps, not beyond them.

use std::io::Cursor;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::time::Instant;

use vazi_core::{FieldId, RecordId, TxnId};
use vazi_protocol::{
    count_parameters, encode_frame, msg, read_frame, AuthOk, ErrorMessage, Hello, HelloOk, Reader,
    Writer, DEFAULT_MAX_FRAME,
};
use vazi_types::{
    decode_record, decode_value, encode_composite_key, encode_record, encode_sortable_key,
    encode_value, encoded_record_len, encoded_value_len, Date, Decimal, GeoPoint, Interval, Money,
    Percentage, Quantity, Record, Time, Timestamp, Timestamptz, Uuid, Value,
};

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
    "SELECT",
    "FROM",
    "WHERE",
    "(",
    ")",
    ",",
    ";",
    "'",
    "''",
    "--",
    "/*",
    "*/",
    "AND",
    "OR",
    "NOT",
    "=",
    "<>",
    "<=",
    "1",
    "1.5",
    "'str'",
    "NULL",
    "TRUE",
    "INSERT INTO",
    "VALUES",
    "CREATE TABLE",
    "PRIMARY KEY",
    "JOIN",
    "ON",
    "GROUP BY",
    "LIMIT",
    "?",
    "$1",
    "CASE",
    "WHEN",
    "THEN",
    "END",
    "CAST",
    "AS",
    "TEXT",
    "BIGINT",
    "MONEY(USD)",
    "ARRAY[",
    "]",
    "\\",
    "\u{0}",
    "é",
    "🧪",
    "1e999",
    "999999999999999999999999999",
    "0x",
    "..",
    "@",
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
                    let start = (0..=start)
                        .rev()
                        .find(|i| s.is_char_boundary(*i))
                        .unwrap_or(0);
                    let end = (end..=s.len())
                        .find(|i| s.is_char_boundary(*i))
                        .unwrap_or(s.len());
                    s.replace_range(start..end, "");
                }
            }
            2 => {
                // duplicate a slice
                if s.len() > 2 {
                    let start = rng.below(s.len() / 2);
                    let end = (start + 1 + rng.below(s.len() - start)).min(s.len());
                    let start = (0..=start)
                        .rev()
                        .find(|i| s.is_char_boundary(*i))
                        .unwrap_or(0);
                    let end = (end..=s.len())
                        .find(|i| s.is_char_boundary(*i))
                        .unwrap_or(s.len());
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
        client_version: "3.0.0".into(),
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
// Record/value encoding target (vazi-types)
// ---------------------------------------------------------------------------

/// Record inputs are capped: `decode_value` recurses per nested ARRAY
/// level (5 bytes/level) with no decoder depth limit, so an uncapped
/// input could exhaust the stack by construction rather than by bug.
/// 4 KiB bounds nesting to ~800 levels. See docs/LIMITS.md.
const RECORD_INPUT_CAP: usize = 4096;

fn random_value(rng: &mut Rng, depth: usize) -> Value {
    let pick = if depth >= 4 {
        rng.below(27)
    } else {
        rng.below(28)
    };
    match pick {
        0 => Value::Null,
        1 => Value::Bool(rng.below(2) == 0),
        2 => Value::Int16(rng.next() as i16),
        3 => Value::Int32(rng.next() as i32),
        4 => Value::Int64(rng.next() as i64),
        5 => Value::UInt64(rng.next()),
        6 => Value::Float64((rng.next() % 2_000_000) as f64 / 100.0 - 10_000.0),
        7 => Value::Decimal(
            Decimal::new(rng.next() as i64 as i128, rng.below(39) as u8).unwrap_or(Decimal {
                scaled: 0,
                scale: 0,
            }),
        ),
        8 => Value::Text(format!("text-{}-é🧪", rng.below(100_000))),
        9 => Value::Binary((0..rng.below(64)).map(|_| rng.byte()).collect()),
        10 => {
            let mut b = [0u8; 16];
            for x in &mut b {
                *x = rng.byte();
            }
            Value::Uuid(Uuid(b))
        }
        11 => {
            Value::json(format!("{{\"k\":{},\"s\":\"v\"}}", rng.below(1000))).unwrap_or(Value::Null)
        }
        12 => Value::Date(Date(rng.next() as i32 % 200_000)),
        13 => Value::Time(Time((rng.next() % 86_400_000_000) as i64)),
        14 => Value::Timestamp(Timestamp(rng.next() as i64 % 4_000_000_000_000_000)),
        15 => Value::Money(
            Money::new(
                rng.next() as i64 as i128,
                ["USD", "EGP", "EUR"][rng.below(3)],
            )
            .unwrap_or(Money {
                minor: 0,
                currency: *b"USD",
            }),
        ),
        16 => Value::Percentage(Percentage(rng.next() as i64 % 100_000)),
        17 => {
            Value::email(format!("user{}@example.com", rng.below(100_000))).unwrap_or(Value::Null)
        }
        18 => Value::phone(format!("+2010{:08}", rng.below(100_000_000))).unwrap_or(Value::Null),
        19 => Value::Geo(
            GeoPoint::new(
                (rng.below(18001) as f64) / 100.0 - 90.0,
                (rng.below(36001) as f64) / 100.0 - 180.0,
            )
            .unwrap_or(GeoPoint { lat: 0.0, lon: 0.0 }),
        ),
        20 => Value::Float32((rng.next() % 200_000) as f32 / 100.0 - 1000.0),
        21 => Value::Enum(["active", "pending", "done"][rng.below(3)].to_string()),
        22 => Value::Interval(Interval {
            months: rng.next() as i32 % 1200,
            micros: rng.next() as i64 % 86_400_000_000,
        }),
        23 => Value::Timestamptz(Timestamptz {
            micros_utc: rng.next() as i64 % 4_000_000_000_000_000,
            offset_minutes: (rng.below(1561) as i16) - 780,
        }),
        24 => quantity_value(rng, &["mm", "cm", "m", "km"], 0),
        25 => quantity_value(rng, &["mg", "g", "kg", "lb"], 1),
        26 => quantity_value(rng, &["C", "F", "K"], 2),
        _ => Value::Array(
            (0..rng.below(5))
                .map(|_| random_value(rng, depth + 1))
                .collect(),
        ),
    }
}

fn quantity_value(rng: &mut Rng, units: &[&str], which: usize) -> Value {
    let amount = Decimal::new(rng.below(100_000) as i128, rng.below(5) as u8).unwrap_or(Decimal {
        scaled: 0,
        scale: 0,
    });
    let q = Quantity::new(amount, units[rng.below(units.len())]).unwrap_or(Quantity {
        amount,
        unit: units[0].to_string(),
    });
    match which {
        0 => Value::Length(q),
        1 => Value::Weight(q),
        2 => Value::Temperature(q),
        _ => Value::Duration(q),
    }
}

fn random_record(rng: &mut Rng) -> Record {
    let mut rec = Record::new();
    for _ in 0..rng.below(9) {
        rec = rec.set(FieldId(rng.below(64) as u64), random_value(rng, 0));
    }
    rec
}

fn record_seeds() -> Vec<Vec<u8>> {
    let mut rng = Rng::new(0x5eed);
    let mut seeds: Vec<Vec<u8>> = (0..16)
        .map(|_| encode_record(&random_record(&mut rng)))
        .collect();
    seeds.extend((0..16).map(|_| encode_value(&random_value(&mut rng, 0))));
    // Hand-shaped edges: empty record, empty array, nested arrays,
    // max-scale decimal, long text/binary.
    seeds.push(encode_record(&Record::new()));
    seeds.push(encode_value(&Value::Array(vec![])));
    seeds.push(encode_value(&Value::Array(vec![Value::Array(vec![
        Value::Array(vec![Value::Int64(-1)]),
    ])])));
    seeds.push(encode_value(&Value::Decimal(
        Decimal::new(i128::MAX, 38).unwrap_or(Decimal {
            scaled: 0,
            scale: 0,
        }),
    )));
    seeds.push(encode_value(&Value::Text("x".repeat(1024))));
    seeds.push(encode_value(&Value::Binary(vec![0xAB; 1024])));
    seeds.push(Vec::new());
    seeds.push(vec![1]); // version only
    seeds.push(vec![99, 0]); // unknown encoding version
    seeds
}

/// Invariants for any bytes the decoders accept: re-encoding is a
/// canonical fixed point (decode∘encode∘decode == encode∘decode —
/// byte identity with the *input* is NOT required: bool bytes and
/// quantity units normalise, duplicate field ids collapse), the
/// precomputed encoded lengths match, and key encoders + Debug
/// formatting do not panic on decoded values.
fn check_decoded_value(v: &Value) -> Result<(), String> {
    let encoded = encode_value(v);
    if encoded_value_len(v) != encoded.len() {
        return Err(format!(
            "encoded_value_len {} != actual {} for {v:?}",
            encoded_value_len(v),
            encoded.len()
        ));
    }
    let back = decode_value(&encoded)
        .map_err(|e| format!("re-decode of encoded value failed: {e} ({v:?})"))?;
    if encode_value(&back) != encoded {
        return Err(format!("value encode/decode not idempotent for {v:?}"));
    }
    let _ = encode_sortable_key(v);
    let _ = encode_composite_key(std::slice::from_ref(v));
    let _ = format!("{v:?}");
    Ok(())
}

fn check_decoded_record(rec: &Record) -> Result<(), String> {
    let encoded = encode_record(rec);
    if encoded_record_len(rec) != encoded.len() {
        return Err(format!(
            "encoded_record_len {} != actual {}",
            encoded_record_len(rec),
            encoded.len()
        ));
    }
    let back =
        decode_record(&encoded).map_err(|e| format!("re-decode of encoded record failed: {e}"))?;
    if encode_record(&back) != encoded {
        return Err("record encode/decode not idempotent".into());
    }
    for v in rec.fields.values() {
        check_decoded_value(v)?;
    }
    let _ = format!("{rec:?}");
    Ok(())
}

fn run_record_case(data: &[u8]) -> Result<bool, String> {
    let owned = data.to_vec();
    let result = catch_unwind(AssertUnwindSafe(|| {
        let mut accepted = false;
        if let Ok(v) = decode_value(&owned) {
            accepted = true;
            check_decoded_value(&v)?;
        }
        if let Ok(rec) = decode_record(&owned) {
            accepted = true;
            check_decoded_record(&rec)?;
        }
        Ok::<bool, String>(accepted)
    }));
    match result {
        Ok(inner) => inner,
        Err(_) => Err(format!("panic decoding record/value: {} bytes", data.len())),
    }
}

/// Structured property: freshly generated values/records round-trip
/// exactly (PartialEq), not just idempotently.
fn check_record_properties(rng: &mut Rng) -> Result<(), String> {
    for _ in 0..16 {
        let v = random_value(rng, 0);
        let back = decode_value(&encode_value(&v))
            .map_err(|e| format!("structured value round-trip decode failed: {e} ({v:?})"))?;
        if back != v {
            return Err(format!(
                "structured value round-trip mismatch: {v:?} != {back:?}"
            ));
        }
        check_decoded_value(&v)?;
        let rec = random_record(rng);
        let back = decode_record(&encode_record(&rec))
            .map_err(|e| format!("structured record round-trip decode failed: {e}"))?;
        if back != rec {
            return Err("structured record round-trip mismatch".into());
        }
        check_decoded_record(&rec)?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// WAL codec target (vazi-wal)
// ---------------------------------------------------------------------------

fn wal_seeds() -> Vec<Vec<u8>> {
    // A real WAL built through the public writer (Begin/Put incl. a
    // compressible Put -> kind 7, Delete, Commit, Checkpoint), plus
    // codec outputs and edge inputs.
    let mut seeds = Vec::new();
    let dir = std::env::temp_dir().join(format!("vazi-fuzz-wal-seed-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    let path = dir.join("wal.log");
    let _ = std::fs::remove_file(&path);
    if let Ok(mut writer) = vazi_wal::WalWriter::open(&path, 0, 0) {
        let mut rng = Rng::new(7);
        let big = Record::new().set(FieldId(1), Value::Text("compressible ".repeat(200)));
        let _ = writer.append(TxnId(1), &vazi_wal::WalOp::Begin);
        let _ = writer.append(
            TxnId(1),
            &vazi_wal::WalOp::Put {
                record_id: RecordId(1),
                record: random_record(&mut rng),
            },
        );
        let _ = writer.append(
            TxnId(1),
            &vazi_wal::WalOp::Put {
                record_id: RecordId(2),
                record: big,
            },
        );
        let _ = writer.append(
            TxnId(1),
            &vazi_wal::WalOp::Delete {
                record_id: RecordId(9),
            },
        );
        let _ = writer.append(TxnId(1), &vazi_wal::WalOp::Commit);
        let _ = writer.append(
            TxnId(0),
            &vazi_wal::WalOp::Checkpoint {
                up_to_lsn: vazi_core::Lsn(5),
            },
        );
        let _ = writer.sync();
        drop(writer);
        if let Ok(bytes) = std::fs::read(&path) {
            seeds.push(bytes);
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
    seeds.push(vazi_wal::codec::compress(
        b"hello hello hello hello world world",
    ));
    seeds.push(vazi_wal::codec::compress(&vec![0u8; 4096]));
    seeds.push(vazi_wal::codec::compress(b""));
    seeds.push(Vec::new());
    seeds.push(b"EVORA-ENC-WAL1\0\0".to_vec()); // encrypted header, no key
    seeds.push(vec![0xFF; 64]);
    seeds
}

fn run_wal_case(data: &[u8], rng: &mut Rng) -> Result<bool, String> {
    let owned = data.to_vec();
    // expected_len is caller-supplied in production (bounded by
    // MAX_WAL_FRAME_BYTES there); keep it bounded here too — an
    // unbounded value would just test Vec::with_capacity.
    let expected_choices = [
        0usize,
        1,
        17,
        256,
        4096,
        65_536,
        owned.len(),
        owned.len() * 4,
    ];
    let expected = expected_choices[rng.below(expected_choices.len())].min(1 << 20);
    let result = catch_unwind(AssertUnwindSafe(|| {
        let mut accepted = false;
        if let Ok(out) = vazi_wal::codec::decompress(&owned, expected) {
            accepted = true;
            if out.len() != expected {
                return Err(format!(
                    "decompress returned {} bytes, expected_len was {expected}",
                    out.len()
                ));
            }
            // Whatever it decoded to must itself round-trip.
            let recompressed = vazi_wal::codec::compress(&out);
            match vazi_wal::codec::decompress(&recompressed, out.len()) {
                Ok(back) if back == out => {}
                other => {
                    return Err(format!(
                        "codec round-trip of decoded output failed: {other:?}"
                    ))
                }
            }
        }
        // Frame scanners must fail soft and stay in bounds.
        match vazi_wal::frames_in_snapshot(&owned, None) {
            Ok(frames) => {
                accepted = accepted || !frames.is_empty();
                let mut prev_end = 0usize;
                let mut prev_lsn: Option<u64> = None;
                for (lsn, start, end) in &frames {
                    if *start < prev_end || *end > owned.len() || end <= start {
                        return Err(format!(
                            "frames_in_snapshot range out of bounds: ({lsn},{start},{end}) len {}",
                            owned.len()
                        ));
                    }
                    if let Some(prev) = prev_lsn {
                        if *lsn <= prev {
                            return Err("frames_in_snapshot LSNs not strictly increasing".into());
                        }
                    }
                    prev_end = *end;
                    prev_lsn = Some(*lsn);
                }
                match vazi_wal::snapshot_range(&owned, None) {
                    Ok(Some(snap)) => {
                        if frames.is_empty()
                            || snap.frames != frames.len()
                            || snap.first_lsn != frames[0].0
                            || snap.last_lsn != frames[frames.len() - 1].0
                            || snap.valid_len != frames[frames.len() - 1].2
                        {
                            return Err("snapshot_range disagrees with frames_in_snapshot".into());
                        }
                    }
                    Ok(None) => {
                        if !frames.is_empty() {
                            return Err("snapshot_range None but frames present".into());
                        }
                    }
                    Err(e) => return Err(format!("snapshot_range errored where frames ok: {e}")),
                }
            }
            Err(_) => {
                // Encrypted header without a key is the documented
                // error path; snapshot_range must agree (also Err).
                if vazi_wal::snapshot_range(&owned, None).is_ok() {
                    return Err("frames_in_snapshot Err but snapshot_range Ok".into());
                }
            }
        }
        Ok::<bool, String>(accepted)
    }));
    match result {
        Ok(inner) => inner,
        Err(_) => Err(format!("panic in WAL codec/scanner: {} bytes", data.len())),
    }
}

fn check_wal_properties(rng: &mut Rng) -> Result<(), String> {
    // Codec round-trip on structured data (repetitive + random mixes).
    for _ in 0..8 {
        let len = rng.below(8192);
        let mut data = Vec::with_capacity(len);
        while data.len() < len {
            if rng.below(2) == 0 {
                let byte = rng.byte();
                data.extend(std::iter::repeat(byte).take(1 + rng.below(200)));
            } else {
                data.extend((0..1 + rng.below(64)).map(|_| rng.byte()));
            }
        }
        data.truncate(len);
        let compressed = vazi_wal::codec::compress(&data);
        match vazi_wal::codec::decompress(&compressed, data.len()) {
            Ok(back) if back == data => {}
            other => return Err(format!("codec round-trip failed (len {len}): {other:?}")),
        }
        let (was, stored) = vazi_wal::codec::compress_if_smaller(&data);
        if was {
            if stored.len() >= data.len() {
                return Err("compress_if_smaller claimed smaller but is not".into());
            }
            match vazi_wal::codec::decompress(&stored, data.len()) {
                Ok(back) if back == data => {}
                other => return Err(format!("compress_if_smaller round-trip failed: {other:?}")),
            }
        } else if stored != data {
            return Err("compress_if_smaller raw form differs from input".into());
        }
        // Wrong expected length must error, never silently succeed.
        if vazi_wal::codec::decompress(&compressed, data.len() + 1).is_ok() {
            return Err("decompress accepted wrong expected_len (+1)".into());
        }
    }
    Ok(())
}

/// Periodic replay check: mutated bytes through the real file-based
/// `replay` path. valid_len must stay in bounds; an encrypted header
/// without a key must error, not panic or silently succeed.
fn check_wal_replay(data: &[u8]) -> Result<(), String> {
    let dir = std::env::temp_dir().join(format!("vazi-fuzz-wal-replay-{}", std::process::id()));
    std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
    let path = dir.join("wal.log");
    std::fs::write(&path, data).map_err(|e| e.to_string())?;
    let owned = data.to_vec();
    let path2 = path.clone();
    let result = catch_unwind(AssertUnwindSafe(|| vazi_wal::replay(&path2)));
    let _ = std::fs::remove_dir_all(&dir);
    match result {
        Err(_) => Err(format!("panic in WAL replay: {} bytes", owned.len())),
        Ok(Ok(replay)) => {
            if replay.valid_len as usize > owned.len() {
                return Err(format!(
                    "replay valid_len {} exceeds input {}",
                    replay.valid_len,
                    owned.len()
                ));
            }
            let _ = replay.committed_txns();
            let _ = replay.committed_ops();
            Ok(())
        }
        Ok(Err(_)) => Ok(()), // e.g. encrypted WAL without key: fail closed
    }
}

// ---------------------------------------------------------------------------
// Driver
// ---------------------------------------------------------------------------

fn load_hex_dir(dir: &Path) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    if let Ok(entries) = std::fs::read_dir(dir) {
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
                        out.push(bytes);
                    }
                }
            } else if path.is_file() {
                if let Ok(bytes) = std::fs::read(&path) {
                    out.push(bytes);
                }
            }
        }
    }
    out
}

fn load_corpus(dir: &Path) -> (Vec<String>, Vec<Vec<u8>>, Vec<Vec<u8>>, Vec<Vec<u8>>) {
    let mut sql = Vec::new();
    if let Ok(entries) = std::fs::read_dir(dir.join("sql")) {
        for entry in entries.flatten() {
            if entry.path().is_file() {
                if let Ok(text) = std::fs::read_to_string(entry.path()) {
                    sql.push(text);
                }
            }
        }
    }
    (
        sql,
        load_hex_dir(&dir.join("evp")),
        load_hex_dir(&dir.join("record")),
        load_hex_dir(&dir.join("wal")),
    )
}

fn save_failure(kind: &str, seed: u64, iteration: usize, input: &[u8], corpus: &Path) -> PathBuf {
    let dir = corpus
        .parent()
        .map(|p| p.join("fuzz-failures"))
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
                println!(
                    "vazi-fuzz [--seed N] [--iterations N] \
                          [--target sql|evp|vzp|record|wal|all] \
                          [--corpus DIR] [--max-nesting N]"
                );
                return;
            }
            other => {
                eprintln!("unknown argument {other}");
                std::process::exit(2);
            }
        }
        i += 2;
    }

    if target == "vzp" {
        target = "evp".to_string();
    }
    if !matches!(target.as_str(), "all" | "sql" | "evp" | "record" | "wal") {
        eprintln!("unknown target {target} (sql|evp|vzp|record|wal|all)");
        std::process::exit(2);
    }
    let want = |name: &str| target == "all" || target == name;

    let (mut sql_seeds, mut evp_seed_list, mut record_seed_list, mut wal_seed_list) =
        load_corpus(&corpus);
    sql_seeds.extend(SQL_SEEDS.iter().map(|s| s.to_string()));
    evp_seed_list.extend(evp_seeds());
    record_seed_list.extend(record_seeds());
    wal_seed_list.extend(wal_seeds());

    // Regression pass: every corpus seed verbatim, before mutation.
    // (regression-param-overflow.sql lives in corpus/sql/ since the
    // parser fix: `SELECT $999...` is now a syntax error, not a panic.)
    let mut corpus_rng = Rng::new(0xc0ffee);
    for (idx, input) in sql_seeds.iter().enumerate() {
        if want("sql") {
            if let Err(message) = run_sql_case(input) {
                eprintln!("FAIL corpus sql seed {idx}: {message}");
                std::process::exit(1);
            }
        }
    }
    for (idx, input) in evp_seed_list.iter().enumerate() {
        if want("evp") {
            if let Err(message) = run_evp_case(input) {
                eprintln!("FAIL corpus evp seed {idx}: {message}");
                std::process::exit(1);
            }
        }
    }
    for (idx, input) in record_seed_list.iter().enumerate() {
        if want("record") {
            if let Err(message) = run_record_case(input) {
                eprintln!("FAIL corpus record seed {idx}: {message}");
                std::process::exit(1);
            }
        }
    }
    for (idx, input) in wal_seed_list.iter().enumerate() {
        if want("wal") {
            if let Err(message) = run_wal_case(input, &mut corpus_rng) {
                eprintln!("FAIL corpus wal seed {idx}: {message}");
                std::process::exit(1);
            }
        }
    }

    let mut rng = Rng::new(seed);
    let started = Instant::now();
    let (mut sql_ok, mut sql_err, mut evp_ok, mut evp_err) = (0usize, 0usize, 0usize, 0usize);
    let (mut record_ok, mut record_err, mut wal_ok, mut wal_err, mut properties) =
        (0usize, 0usize, 0usize, 0usize, 0usize);

    for iteration in 0..iterations {
        if want("sql") {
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
        if want("evp") {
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
        if want("record") {
            let mut input = mutate_bytes(&mut rng, &record_seed_list);
            input.truncate(RECORD_INPUT_CAP);
            match run_record_case(&input) {
                Ok(true) => record_ok += 1,
                Ok(false) => record_err += 1,
                Err(message) => {
                    let path = save_failure("record", seed, iteration, &input, &corpus);
                    eprintln!("FAIL seed={seed} iteration={iteration}: {message}");
                    eprintln!("input saved to {}", path.display());
                    std::process::exit(1);
                }
            }
            if iteration % 64 == 0 {
                properties += 1;
                if let Err(message) = check_record_properties(&mut rng) {
                    eprintln!("FAIL seed={seed} iteration={iteration}: {message}");
                    std::process::exit(1);
                }
            }
        }
        if want("wal") {
            let input = mutate_bytes(&mut rng, &wal_seed_list);
            match run_wal_case(&input, &mut rng) {
                Ok(true) => wal_ok += 1,
                Ok(false) => wal_err += 1,
                Err(message) => {
                    let path = save_failure("wal", seed, iteration, &input, &corpus);
                    eprintln!("FAIL seed={seed} iteration={iteration}: {message}");
                    eprintln!("input saved to {}", path.display());
                    std::process::exit(1);
                }
            }
            if iteration % 64 == 0 {
                properties += 1;
                if let Err(message) = check_wal_properties(&mut rng) {
                    eprintln!("FAIL seed={seed} iteration={iteration}: {message}");
                    std::process::exit(1);
                }
            }
            if iteration % 256 == 0 {
                if let Err(message) = check_wal_replay(&input) {
                    let path = save_failure("wal-replay", seed, iteration, &input, &corpus);
                    eprintln!("FAIL seed={seed} iteration={iteration}: {message}");
                    eprintln!("input saved to {}", path.display());
                    std::process::exit(1);
                }
            }
        }
    }

    let elapsed = started.elapsed();
    let cases = sql_ok + sql_err + evp_ok + evp_err + record_ok + record_err + wal_ok + wal_err;
    println!(
        "vazi-fuzz seed={seed} iterations={iterations} target={target} \
         sql_parsed={sql_ok} sql_rejected={sql_err} evp_accepted={evp_ok} \
         evp_rejected={evp_err} record_accepted={record_ok} \
         record_rejected={record_err} wal_accepted={wal_ok} \
         wal_rejected={wal_err} property_checks={properties} panics=0 \
         elapsed_ms={} cases_per_sec={:.0}",
        elapsed.as_millis(),
        cases as f64 / elapsed.as_secs_f64().max(0.001)
    );
}
