//! Wave 2A pooling: min_idle pre-warm/replenish, idle-timeout and
//! max-lifetime eviction, health check, try_acquire, metrics, close,
//! and behaviour under concurrency — against a live server.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use vazi_protocol::Role;
use vazi_rs::{ConnectOptions, Pool, PoolOptions};
use vazi_server::auth::AuthStore;
use vazi_server::{start, ServerConfig, ServerHandle};

static COUNTER: AtomicU64 = AtomicU64::new(0);
const ADMIN_PW: &str = "pool-wave2-admin-pw";

fn server(tag: &str) -> (PathBuf, ServerHandle) {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir =
        std::env::temp_dir().join(format!("vazi-pool-wave2-{}-{tag}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    {
        let db = vazi_sql::VaziDb::open(&dir).unwrap();
        let mut s = db.session();
        s.execute(
            "CREATE TABLE items (id BIGINT PRIMARY KEY, label TEXT)",
            &[],
        )
        .unwrap();
        s.disconnect();
    }
    let auth = AuthStore::open(&dir, 1000).unwrap();
    auth.create_user("admin", ADMIN_PW, Role::Admin).unwrap();
    let handle = start(ServerConfig {
        port: 0,
        data_dir: dir.clone(),
        pbkdf2_iterations: 1000,
        http_port: Some(0),
        ..Default::default()
    })
    .unwrap();
    (dir, handle)
}

fn options(handle: &ServerHandle) -> ConnectOptions {
    ConnectOptions::new("127.0.0.1", handle.addr.port())
        .username("admin")
        .password(ADMIN_PW.to_string())
}

#[test]
fn min_idle_prewarm_replenish_and_metrics() {
    let (dir, handle) = server("min-idle");
    let pool = Pool::new(
        options(&handle),
        PoolOptions {
            max_size: 4,
            min_idle: 2,
            ..PoolOptions::default()
        },
    );
    // Pre-warmed at construction.
    assert_eq!(pool.stats(), (2, 2));
    let m = pool.metrics();
    assert_eq!(m.created_total, 2);
    assert_eq!(m.idle, 2);

    // Discarding a checked-out connection replenishes back to min.
    let mut conn = pool.acquire().unwrap();
    conn.query("INSERT INTO items VALUES (1, 'a')", &[])
        .unwrap();
    conn.discard();
    drop(conn);
    assert_eq!(pool.stats().0, 2, "replenished to min_idle");
    let m = pool.metrics();
    assert_eq!(m.acquire_total, 1);
    assert_eq!(m.discarded_total, 1);
    assert!(m.created_total >= 3, "replacement created: {m:?}");

    // Health check: all idle healthy.
    let (healthy, discarded) = pool.health_check();
    assert_eq!((healthy, discarded), (2, 0));

    pool.close();
    assert!(pool.is_closed());
    assert_eq!(pool.stats(), (0, 0));
    assert!(pool.acquire().is_err());
    assert!(pool.try_acquire().is_err(), "closed is an error, not None");

    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn idle_timeout_and_max_lifetime_eviction() {
    let (dir, handle) = server("evict");
    let pool = Pool::new(
        options(&handle),
        PoolOptions {
            max_size: 4,
            min_idle: 1,
            idle_timeout: Some(Duration::from_millis(300)),
            ..PoolOptions::default()
        },
    );
    // Grow to 3 idle.
    let a = pool.acquire().unwrap();
    let b = pool.acquire().unwrap();
    let c = pool.acquire().unwrap();
    drop((a, b, c));
    assert_eq!(pool.stats().0, 3);
    std::thread::sleep(Duration::from_millis(500));
    // Health check evicts idle-expired down to min_idle, not below.
    let (healthy, discarded) = pool.health_check();
    assert_eq!(healthy, 1);
    assert_eq!(discarded, 2);
    assert_eq!(pool.metrics().evicted_total, 2);

    // Max lifetime: connections recycle on return/checkout.
    let pool2 = Pool::new(
        options(&handle),
        PoolOptions {
            max_size: 2,
            max_lifetime: Some(Duration::from_millis(500)),
            ..PoolOptions::default()
        },
    );
    let conn = pool2.acquire().unwrap();
    drop(conn);
    assert_eq!(pool2.stats(), (1, 1));
    std::thread::sleep(Duration::from_millis(700));
    // Checkout sees the expired idle connection, evicts, creates fresh.
    let mut conn = pool2.acquire().unwrap();
    conn.query("SELECT id FROM items", &[]).unwrap();
    assert_eq!(pool2.metrics().evicted_total, 1);
    assert_eq!(pool2.metrics().created_total, 2);
    drop(conn);

    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn try_acquire_and_timeout_metrics() {
    let (dir, handle) = server("try");
    let pool = Pool::new(
        options(&handle),
        PoolOptions {
            max_size: 1,
            acquire_timeout: Duration::from_millis(150),
            ..PoolOptions::default()
        },
    );
    let held = pool.acquire().unwrap();
    // Exhausted: try_acquire is None immediately, acquire times out.
    assert!(pool.try_acquire().unwrap().is_none());
    let started = std::time::Instant::now();
    assert!(pool.acquire().is_err());
    assert!(started.elapsed() >= Duration::from_millis(140));
    assert_eq!(pool.metrics().acquire_timeouts, 2);
    drop(held);
    assert!(pool.try_acquire().unwrap().is_some());

    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn pool_under_concurrency_never_exceeds_max() {
    let (dir, handle) = server("conc");
    let pool = Arc::new(Pool::new(
        options(&handle),
        PoolOptions {
            max_size: 4,
            min_idle: 2,
            acquire_timeout: Duration::from_secs(30),
            ..PoolOptions::default()
        },
    ));
    let mut threads = Vec::new();
    for t in 0..16 {
        let pool = pool.clone();
        threads.push(std::thread::spawn(move || {
            for i in 0..25 {
                let mut conn = pool.acquire().unwrap();
                let id = (t * 1000 + i) as i64;
                conn.query(&format!("INSERT INTO items VALUES ({id}, 't{t}')"), &[])
                    .unwrap();
            }
        }));
    }
    for thread in threads {
        thread.join().unwrap();
    }
    let m = pool.metrics();
    assert_eq!(m.acquire_total, 16 * 25);
    assert!(m.peak_live <= 4, "peak {} exceeded max_size", m.peak_live);
    assert_eq!(m.acquire_timeouts, 0);
    assert_eq!(m.waiters, 0);
    // All 400 rows landed exactly once.
    let mut conn = pool.acquire().unwrap();
    let result = conn.query("SELECT id FROM items", &[]).unwrap();
    assert_eq!(result.rows.len(), 400);
    drop(conn);

    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}
