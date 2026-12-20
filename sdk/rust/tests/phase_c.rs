//! Phase C Rust SDK: connection pool, query builder execution, and
//! WebSocket change-feed client — all against a live server.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use vazi_protocol::Role;
use vazi_rs::query_builder::{delete_from, insert_into, select, update};
use vazi_rs::{ChangeFeedClient, ConnectOptions, Pool, PoolOptions, Value};
use vazi_server::auth::AuthStore;
use vazi_server::tokens::TokenStore;
use vazi_server::{start, ServerConfig, ServerHandle};

static COUNTER: AtomicU64 = AtomicU64::new(0);
const ADMIN_PW: &str = "phase-c-admin-pw";

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir =
        std::env::temp_dir().join(format!("vazi-rust-sdk-c-{}-{tag}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn server(tag: &str) -> (PathBuf, ServerHandle, String) {
    let dir = temp_dir(tag);
    {
        let db = vazi_sql::VaziDb::open(&dir).unwrap();
        let mut s = db.session();
        s.execute(
            "CREATE TABLE items (id BIGINT PRIMARY KEY, label TEXT, pts BIGINT)",
            &[],
        )
        .unwrap();
        s.disconnect();
    }
    let auth = AuthStore::open(&dir, 1000).unwrap();
    auth.create_user("admin", ADMIN_PW, Role::Admin).unwrap();
    let tokens = TokenStore::open(&dir).unwrap();
    let (_, token) = tokens.create("phase-c", Role::Admin, None).unwrap();
    let handle = start(ServerConfig {
        port: 0,
        data_dir: dir.clone(),
        pbkdf2_iterations: 1000,
        http_port: Some(0),
        ..Default::default()
    })
    .unwrap();
    (dir, handle, token)
}

fn options(handle: &ServerHandle) -> ConnectOptions {
    ConnectOptions::new("127.0.0.1", handle.addr.port())
        .username("admin")
        .password(ADMIN_PW.to_string())
}

#[test]
fn pool_concurrent_exhaustion_rollback_on_return_discard() {
    let (dir, handle, _token) = server("pool");
    let pool = Pool::new(
        options(&handle),
        PoolOptions {
            max_size: 2,
            acquire_timeout: Duration::from_millis(300),
            validate_on_checkout: true,
            ..PoolOptions::default()
        },
    );
    let mut a = pool.acquire().unwrap();
    let mut b = pool.acquire().unwrap();
    a.query("INSERT INTO items VALUES (1, 'a', 10)", &[])
        .unwrap();
    b.query("INSERT INTO items VALUES (2, 'b', 20)", &[])
        .unwrap();
    // Exhausted: third acquire times out instead of hanging forever.
    assert!(pool.acquire().is_err());
    // Return `a` mid-transaction: pool rolls back before reuse.
    a.begin(vazi_rs::Isolation::Default).unwrap();
    a.query("INSERT INTO items VALUES (3, 'c', 30)", &[])
        .unwrap();
    drop(a);
    let mut c = pool.acquire().unwrap();
    let rows = c.query("SELECT id FROM items ORDER BY id", &[]).unwrap();
    assert_eq!(
        rows.rows.len(),
        2,
        "uncommitted pooled insert must roll back"
    );
    // Discard drops the connection; pool creates a fresh one.
    c.discard();
    drop(c);
    drop(b);
    let (idle, live) = pool.stats();
    assert_eq!(live, 1);
    assert_eq!(idle, 1);
    let mut d = pool.acquire().unwrap();
    d.ping().unwrap();
    drop(d);
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn query_builder_executes_against_live_server() {
    let (dir, handle, _token) = server("builder");
    let pool = Pool::new(options(&handle), PoolOptions::default());
    let mut conn = pool.acquire().unwrap();
    let (sql, params) = insert_into("items")
        .columns(&["id", "label", "pts"])
        .values(vec![
            Value::Int64(1),
            Value::Text("x".into()),
            Value::Int64(5),
        ])
        .values(vec![
            Value::Int64(2),
            Value::Text("y".into()),
            Value::Int64(15),
        ])
        .values(vec![
            Value::Int64(3),
            Value::Text("z".into()),
            Value::Int64(25),
        ])
        .build()
        .unwrap();
    conn.query(&sql, &params).unwrap();
    let (sql, params) = select("items")
        .columns(&["id", "label"])
        .where_op("pts", ">", Value::Int64(10))
        .order_by("pts", false)
        .limit(1)
        .build()
        .unwrap();
    let rows = conn.query(&sql, &params).unwrap();
    assert_eq!(rows.rows.len(), 1);
    assert_eq!(rows.rows[0][0], Value::Int64(3));
    let (sql, params) = update("items")
        .set("pts", Value::Int64(100))
        .where_eq("id", Value::Int64(1))
        .build()
        .unwrap();
    assert_eq!(conn.query(&sql, &params).unwrap().rows_affected, 1);
    let (sql, params) = delete_from("items")
        .where_eq("id", Value::Int64(2))
        .build()
        .unwrap();
    assert_eq!(conn.query(&sql, &params).unwrap().rows_affected, 1);
    drop(conn);
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn websocket_change_feed_live_and_resume() {
    let (dir, handle, token) = server("ws");
    let http_port = handle.http_addr.unwrap().port();
    let pool = Pool::new(options(&handle), PoolOptions::default());
    let mut conn = pool.acquire().unwrap();

    let mut feed = ChangeFeedClient::connect("127.0.0.1", http_port, &token).unwrap();
    let resume = feed.subscribe_changes(Some("items"), None).unwrap();
    conn.query("INSERT INTO items VALUES (1, 'ws', 7)", &[])
        .unwrap();
    let event = feed
        .next_event(Duration::from_secs(5))
        .unwrap()
        .expect("change event within timeout");
    assert_eq!(event.table, "items");
    assert_eq!(event.op, "insert");
    assert!(event.seq > resume);
    let last_seq = event.seq;
    feed.close().unwrap();
    drop(feed);

    // Write while disconnected, then resume from last processed seq:
    // the missed event is replayed (at-least-once).
    conn.query("INSERT INTO items VALUES (2, 'ws2', 8)", &[])
        .unwrap();
    let mut feed2 = ChangeFeedClient::connect("127.0.0.1", http_port, &token).unwrap();
    feed2
        .subscribe_changes(Some("items"), Some(last_seq))
        .unwrap();
    let replayed = feed2
        .next_event(Duration::from_secs(5))
        .unwrap()
        .expect("replayed event");
    assert!(replayed.seq > last_seq);
    assert_eq!(replayed.op, "insert");
    feed2.close().unwrap();
    drop(conn);
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}
