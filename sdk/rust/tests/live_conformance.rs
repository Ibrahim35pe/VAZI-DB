//! Rust SDK conformance vs a live server (shared scenario:
//! sdk/conformance/SCENARIO.md). Seeds the §27 migration with the
//! embedded API, then talks only VZP/1 through vazi-rs.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use vazi_core::RevisionId;
use vazi_rs::{ConnectOptions, Isolation, Money, Role, Uuid, Value, VaziClient};
use vazi_server::auth::AuthStore;
use vazi_server::{start, ServerConfig, ServerHandle};

static COUNTER: AtomicU64 = AtomicU64::new(0);
const ADMIN_PW: &str = "conformance-admin-pw";
const READER_PW: &str = "conformance-reader-pw";
const WRITER_PW: &str = "conformance-writer-pw";

const MANIFEST: &str = r#"
id: products-price-money
description: price_cents BIGINT to price Money USD
from_revision: 3
to_revision: 4
operations:
  - type: type-change
    table: products
    field: price_cents
    new_name: price
    new_type: Money<USD>
    transformation:
      forward: "decimal(price_cents) / 100"
      inverse: "to_int_exact(price * 100)"
verification:
  require_lossless: true
compatibility:
  old_reads: true
  old_writes: true
  new_reads: true
  new_writes: true
rollback:
  policy: verified_inverse_only
"#;

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("vazi-rust-sdk-{}-{tag}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// Seed §27 (products rev1 -> rev2 both serving) + users, start server.
fn seeded_server(tag: &str) -> (PathBuf, ServerHandle) {
    let dir = temp_dir(tag);
    {
        let db = vazi_sql::VaziDb::open(&dir).unwrap();
        let mut s = db.session();
        s.execute(
            "CREATE TABLE products (id UUID PRIMARY KEY, price_cents BIGINT)",
            &[],
        )
        .unwrap();
        s.execute(
            "INSERT INTO products VALUES ('11111111-1111-4111-8111-111111111111', 1050)",
            &[],
        )
        .unwrap();
        // Conformance tables exist from rev1: DDL is frozen while the
        // migration is SERVING (Phase 6/7 rule), so SDK tests do DML only.
        s.execute(
            "CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT, price MONEY(USD), amount DECIMAL(12,2), uid UUID, note TEXT)",
            &[],
        )
        .unwrap();
        s.execute(
            "CREATE TABLE counters (id BIGINT PRIMARY KEY, n BIGINT)",
            &[],
        )
        .unwrap();
        s.disconnect();
        db.create_migration(MANIFEST).unwrap();
        assert!(db.validate_migration("products-price-money").unwrap().ok);
        db.stage_migration("products-price-money", None).unwrap();
        db.activate_migration("products-price-money").unwrap();
        assert_eq!(db.active_schema_revision().unwrap().id, RevisionId(4));
    }
    let auth = AuthStore::open(&dir, 1000).unwrap();
    auth.create_user("admin", ADMIN_PW, Role::Admin).unwrap();
    auth.create_user("reader", READER_PW, Role::ReadOnly)
        .unwrap();
    auth.create_user("writer", WRITER_PW, Role::ReadWrite)
        .unwrap();
    let config = ServerConfig {
        port: 0,
        data_dir: dir.clone(),
        pbkdf2_iterations: 1000,
        http_port: Some(0),
        ..Default::default()
    };
    let handle = start(config).unwrap();
    (dir, handle)
}

fn connect(handle: &ServerHandle, user: &str, pw: &str) -> VaziClient {
    VaziClient::connect(
        ConnectOptions::new("127.0.0.1", handle.addr.port())
            .username(user)
            .password(pw.to_string()),
    )
    .unwrap()
}

fn scalar(client: &mut VaziClient, sql: &str) -> Value {
    let result = client.query(sql, &[]).unwrap();
    assert_eq!(result.rows.len(), 1, "sql: {sql}");
    result.rows[0][0].clone()
}

#[test]
fn conformance_crud_params_prepared_txn_errors_streaming() {
    let (dir, handle) = seeded_server("crud");
    let mut admin = connect(&handle, "admin", ADMIN_PW);
    assert_eq!(admin.role, Some(Role::Admin));
    assert_eq!(admin.pinned_revision, Some(4));
    assert!(admin.lease_id.is_some());
    admin.ping().unwrap();

    let uid = Uuid::parse("22222222-2222-4222-8222-222222222222").unwrap();
    let inserted = admin
        .query(
            "INSERT INTO items VALUES (?, ?, ?, ?, ?, ?)",
            &[
                Value::Int64(1),
                Value::Text("widget".into()),
                Value::Money(Money::new(1050, "USD").unwrap()),
                Value::Decimal(vazi_rs::Decimal::parse("10.50").unwrap()),
                Value::Uuid(uid),
                Value::Null,
            ],
        )
        .unwrap();
    assert_eq!(inserted.rows_affected, 1);
    let row = admin
        .query(
            "SELECT name, price, amount, uid, note FROM items WHERE id = $1",
            &[Value::Int64(1)],
        )
        .unwrap()
        .rows
        .remove(0);
    assert_eq!(row[0], Value::Text("widget".into()));
    assert_eq!(row[1], Value::Money(Money::new(1050, "USD").unwrap()));
    assert_eq!(
        row[2],
        Value::Decimal(vazi_rs::Decimal::parse("10.50").unwrap())
    );
    assert_eq!(row[3], Value::Uuid(uid));
    assert_eq!(row[4], Value::Null);

    // Prepared statement reuse.
    let prepared = admin
        .prepare("INSERT INTO items (id, name) VALUES (?, ?)")
        .unwrap();
    assert_eq!(prepared.param_count, 2);
    for id in 2..=4 {
        admin
            .execute_prepared(
                &prepared,
                &[Value::Int64(id), Value::Text(format!("item-{id}"))],
            )
            .unwrap();
    }
    admin.close_prepared(&prepared).unwrap();
    assert_eq!(
        scalar(&mut admin, "SELECT count(*) FROM items"),
        Value::Int64(4)
    );

    // Update + delete.
    admin
        .query(
            "UPDATE items SET name = ? WHERE id = ?",
            &[Value::Text("renamed".into()), Value::Int64(2)],
        )
        .unwrap();
    assert_eq!(
        scalar(&mut admin, "SELECT name FROM items WHERE id = 2"),
        Value::Text("renamed".into())
    );
    admin.query("DELETE FROM items WHERE id = 4", &[]).unwrap();
    assert_eq!(
        scalar(&mut admin, "SELECT count(*) FROM items"),
        Value::Int64(3)
    );

    // Transaction commit + rollback + helper.
    admin.begin(Isolation::RepeatableRead).unwrap();
    assert!(admin.in_transaction);
    admin
        .query("INSERT INTO items (id, name) VALUES (10, 'tx-commit')", &[])
        .unwrap();
    admin.commit().unwrap();
    assert!(!admin.in_transaction);
    admin.begin(Isolation::Default).unwrap();
    admin
        .query(
            "INSERT INTO items (id, name) VALUES (11, 'tx-rollback')",
            &[],
        )
        .unwrap();
    admin.rollback().unwrap();
    assert_eq!(
        scalar(
            &mut admin,
            "SELECT count(*) FROM items WHERE id IN (10, 11)"
        ),
        Value::Int64(1)
    );
    admin
        .transaction(Isolation::Serializable, |tx| {
            tx.query("INSERT INTO items (id, name) VALUES (12, 'tx-helper')", &[])?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        scalar(&mut admin, "SELECT count(*) FROM items WHERE id = 12"),
        Value::Int64(1)
    );

    // Errors carry stable codes.
    assert_eq!(
        admin.query("SELEC oops", &[]).unwrap_err().code.as_u32(),
        6001
    );
    assert_eq!(
        admin
            .query("SELECT * FROM nope", &[])
            .unwrap_err()
            .code
            .as_u32(),
        6002
    );
    let dup = admin
        .query("INSERT INTO items (id, name) VALUES (1, 'dup')", &[])
        .unwrap_err();
    assert!(
        [4001, 6004].contains(&dup.code.as_u32()),
        "duplicate key code: {dup}"
    );

    // Streaming: 300 rows > one 128-row batch.
    let bulk = admin
        .prepare("INSERT INTO items (id, name) VALUES (?, 'bulk')")
        .unwrap();
    for id in 100..400 {
        admin.execute_prepared(&bulk, &[Value::Int64(id)]).unwrap();
    }
    let all = admin
        .query("SELECT id FROM items ORDER BY id", &[])
        .unwrap();
    assert_eq!(all.rows.len(), 305);

    // Roles.
    let mut reader = connect(&handle, "reader", READER_PW);
    assert_eq!(reader.role, Some(Role::ReadOnly));
    assert!(reader.query("SELECT count(*) FROM items", &[]).is_ok());
    assert_eq!(
        reader
            .query("INSERT INTO items (id) VALUES (999)", &[])
            .unwrap_err()
            .code
            .as_u32(),
        1011
    );
    let mut writer = connect(&handle, "writer", WRITER_PW);
    assert!(writer
        .query("INSERT INTO items (id, name) VALUES (500, 'w')", &[])
        .is_ok());
    assert_eq!(
        writer
            .query("CREATE TABLE nope (id BIGINT)", &[])
            .unwrap_err()
            .code
            .as_u32(),
        1011
    );
    // Wrong password.
    let err = VaziClient::connect(
        ConnectOptions::new("127.0.0.1", handle.addr.port())
            .username("admin")
            .password("wrong-password".to_string()),
    )
    .err()
    .expect("wrong password must fail");
    assert_eq!(err.code.as_u32(), 1010);

    admin.close().unwrap();
    reader.close().unwrap();
    writer.close().unwrap();
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn conformance_section27_cross_version_two_connections() {
    let (dir, handle) = seeded_server("s27");
    let mut rev1 = VaziClient::connect(
        ConnectOptions::new("127.0.0.1", handle.addr.port())
            .username("admin")
            .password(ADMIN_PW.to_string())
            .schema_revision(3)
            .client("old-app", "1.0"),
    )
    .unwrap();
    let mut rev2 = VaziClient::connect(
        ConnectOptions::new("127.0.0.1", handle.addr.port())
            .username("admin")
            .password(ADMIN_PW.to_string())
            .schema_revision(4)
            .client("new-app", "2.0"),
    )
    .unwrap();
    assert_eq!(rev1.pinned_revision, Some(3));
    assert_eq!(rev2.pinned_revision, Some(4));
    // Leases visible server-side per revision.
    assert_eq!(handle.db.sessions_for_revision(RevisionId(3)).len(), 1);
    assert_eq!(handle.db.sessions_for_revision(RevisionId(4)).len(), 1);

    assert_eq!(
        scalar(&mut rev1, "SELECT price_cents FROM products"),
        Value::Int64(1050)
    );
    assert_eq!(
        scalar(&mut rev2, "SELECT price FROM products"),
        Value::Money(Money::new(1050, "USD").unwrap())
    );
    // New writes 12.75 USD -> old reads 1275.
    rev2.query(
        "UPDATE products SET price = ?",
        &[Value::Money(Money::new(1275, "USD").unwrap())],
    )
    .unwrap();
    assert_eq!(
        scalar(&mut rev1, "SELECT price_cents FROM products"),
        Value::Int64(1275)
    );
    // Old writes 999 -> new reads 9.99 USD.
    rev1.query("UPDATE products SET price_cents = ?", &[Value::Int64(999)])
        .unwrap();
    assert_eq!(
        scalar(&mut rev2, "SELECT price FROM products"),
        Value::Money(Money::new(999, "USD").unwrap())
    );
    // Old inserts in cents -> new reads money.
    rev1.query(
        "INSERT INTO products VALUES ('33333333-3333-4333-8333-333333333333', 250)",
        &[],
    )
    .unwrap();
    assert_eq!(
        scalar(
            &mut rev2,
            "SELECT price FROM products WHERE id = '33333333-3333-4333-8333-333333333333'"
        ),
        Value::Money(Money::new(250, "USD").unwrap())
    );
    rev1.close().unwrap();
    rev2.close().unwrap();
    // Leases released on BYE.
    assert_eq!(handle.db.sessions_for_revision(RevisionId(3)).len(), 0);
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn conformance_concurrent_clients() {
    let (dir, handle) = seeded_server("conc");
    let mut admin = connect(&handle, "admin", ADMIN_PW);
    admin.close().unwrap();
    let port = handle.addr.port();
    let threads: Vec<_> = (0..8)
        .map(|t| {
            std::thread::spawn(move || {
                let mut client = VaziClient::connect(
                    ConnectOptions::new("127.0.0.1", port)
                        .username("writer")
                        .password(WRITER_PW.to_string()),
                )
                .unwrap();
                for i in 0..10 {
                    client
                        .query(
                            "INSERT INTO counters VALUES (?, ?)",
                            &[Value::Int64(t * 100 + i), Value::Int64(i)],
                        )
                        .unwrap();
                }
                client.ping().unwrap();
                client.close().unwrap();
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }
    let mut admin = connect(&handle, "admin", ADMIN_PW);
    assert_eq!(
        scalar(&mut admin, "SELECT count(*) FROM counters"),
        Value::Int64(80)
    );
    admin.close().unwrap();
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn rest_client_query_and_change_poll() {
    let (dir, handle) = seeded_server("rest");
    let http_port = handle.http_addr.unwrap().port();
    let rest = vazi_rs::RestClient::new("127.0.0.1", http_port).basic("admin", ADMIN_PW);
    assert_eq!(
        rest.health().unwrap().get("status").unwrap().as_str(),
        Some("ok")
    );
    let before = rest.changes_since(0, Some("items"), 100).unwrap().2;
    rest.query(
        "INSERT INTO items VALUES (?, ?, ?, ?, ?, ?)",
        &[
            vazi_rs::Json::Number("77".into()),
            vazi_rs::Json::String("rest-widget".into()),
            vazi_rs::Json::Null,
            vazi_rs::Json::Null,
            vazi_rs::Json::Null,
            vazi_rs::Json::Null,
        ],
        None,
    )
    .unwrap();
    let mut seen = Vec::new();
    let last = rest
        .poll_changes(
            before,
            Some("items"),
            std::time::Duration::from_millis(20),
            Some(1),
            |event| {
                seen.push((event.op.clone(), event.seq));
                true
            },
        )
        .unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].0, "insert");
    assert_eq!(last, seen[0].1);
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}
