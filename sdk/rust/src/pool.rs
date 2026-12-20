//! Connection pool for `VaziClient` (Phase C; wave 2A pooling).
//!
//! ```no_run
//! use vazi_rs::{ConnectOptions, Pool, PoolOptions, Value};
//! let pool = Pool::new(
//!     ConnectOptions::new("127.0.0.1", 7654).username("admin").password("…".into()),
//!     PoolOptions::default(),
//! );
//! let mut conn = pool.acquire().unwrap();
//! let rows = conn.query("SELECT 1", &[]).unwrap();
//! drop(conn); // returns to the pool
//! ```
//!
//! Semantics: at most `max_size` live connections; `acquire` blocks up
//! to `acquire_timeout` when exhausted, then errors (`try_acquire`
//! never blocks). Idle connections are validated with PING on checkout
//! when `validate_on_checkout` is set (a dead one is discarded and
//! replaced). A connection returned while in a transaction is rolled
//! back before reuse; call `PooledClient::discard` to drop a
//! connection you suspect is broken.
//!
//! Wave 2A additions: `min_idle` pre-warming/replenishment,
//! `idle_timeout` eviction (down to `min_idle`), `max_lifetime`
//! recycling, an explicit `health_check()` sweep, `close()`, and
//! [`PoolMetrics`] (created/acquires/timeouts/discards/validation
//! failures/waiters/peak). Maintenance is lazy — it runs on
//! acquire/return/`health_check`, no background thread — so an idle
//! pool holds no timers; call `health_check()` periodically if you
//! want proactive eviction.

use crate::{ConnectOptions, Result, VaziClient};
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};
use vazi_core::{ErrorCode, VaziError};

#[derive(Debug, Clone)]
pub struct PoolOptions {
    pub max_size: usize,
    pub acquire_timeout: Duration,
    pub validate_on_checkout: bool,
    /// Connections kept warm: pre-warmed at construction (best
    /// effort) and replenished on acquire/return/health-check.
    /// Clamped to `max_size`.
    pub min_idle: usize,
    /// Evict connections idle longer than this (never below
    /// `min_idle`). None = keep idle connections indefinitely.
    pub idle_timeout: Option<Duration>,
    /// Recycle connections older than this, checked on checkout and
    /// return. None = no lifetime limit.
    pub max_lifetime: Option<Duration>,
}

impl Default for PoolOptions {
    fn default() -> Self {
        Self {
            max_size: 8,
            acquire_timeout: Duration::from_secs(10),
            validate_on_checkout: true,
            min_idle: 0,
            idle_timeout: None,
            max_lifetime: None,
        }
    }
}

/// Point-in-time pool metrics snapshot.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PoolMetrics {
    pub idle: usize,
    pub live: usize,
    pub waiters: usize,
    pub created_total: u64,
    pub acquire_total: u64,
    pub acquire_timeouts: u64,
    pub discarded_total: u64,
    pub validation_failures: u64,
    pub evicted_total: u64,
    pub peak_live: usize,
}

#[derive(Default)]
struct MetricsInner {
    created_total: AtomicU64,
    acquire_total: AtomicU64,
    acquire_timeouts: AtomicU64,
    discarded_total: AtomicU64,
    validation_failures: AtomicU64,
    evicted_total: AtomicU64,
    peak_live: AtomicUsize,
}

struct IdleConn {
    client: VaziClient,
    created_at: Instant,
    returned_at: Instant,
}

struct Inner {
    idle: Vec<IdleConn>,
    live: usize,
    waiters: usize,
}

struct Shared {
    options: ConnectOptions,
    pool_options: PoolOptions,
    state: Mutex<Inner>,
    available: Condvar,
    closed: AtomicBool,
    metrics: MetricsInner,
}

impl Shared {
    fn min_idle(&self) -> usize {
        self.pool_options.min_idle.min(self.pool_options.max_size)
    }

    fn lifetime_expired(&self, created_at: Instant) -> bool {
        self.pool_options
            .max_lifetime
            .map(|max| created_at.elapsed() >= max)
            .unwrap_or(false)
    }

    fn reserve_slot(&self) -> bool {
        let mut inner = self.state.lock().unwrap();
        if self.closed.load(Ordering::SeqCst) || inner.live >= self.pool_options.max_size {
            return false;
        }
        inner.live += 1;
        self.metrics
            .peak_live
            .fetch_max(inner.live, Ordering::Relaxed);
        true
    }

    fn release_slot(&self) {
        let mut inner = self.state.lock().unwrap();
        inner.live = inner.live.saturating_sub(1);
        drop(inner);
        self.available.notify_one();
    }

    fn connect_new(&self) -> Result<(VaziClient, Instant)> {
        let client = VaziClient::connect(self.options.clone())?;
        self.metrics.created_total.fetch_add(1, Ordering::Relaxed);
        Ok((client, Instant::now()))
    }

    /// Evict idle-expired / lifetime-expired idle connections
    /// (idle eviction stops at min_idle). Returns evicted count.
    fn evict_expired(&self) -> usize {
        let now = Instant::now();
        let mut evicted: Vec<VaziClient> = Vec::new();
        {
            let mut inner = self.state.lock().unwrap();
            let min_idle = self.min_idle();
            let mut i = 0;
            while i < inner.idle.len() {
                let conn = &inner.idle[i];
                let lifetime_dead = self.lifetime_expired(conn.created_at);
                let idle_dead = self
                    .pool_options
                    .idle_timeout
                    .map(|t| now.duration_since(conn.returned_at) >= t)
                    .unwrap_or(false)
                    && inner.idle.len() > min_idle;
                if lifetime_dead || idle_dead {
                    let conn = inner.idle.remove(i);
                    inner.live = inner.live.saturating_sub(1);
                    evicted.push(conn.client);
                } else {
                    i += 1;
                }
            }
        }
        let count = evicted.len();
        if count > 0 {
            self.metrics
                .evicted_total
                .fetch_add(count as u64, Ordering::Relaxed);
            for mut client in evicted {
                let _ = client.close();
            }
            self.available.notify_all();
        }
        count
    }

    /// Top idle connections up to min_idle (best effort: stops at
    /// the first connect error, returns how many are idle now).
    fn replenish(&self) -> usize {
        loop {
            {
                let inner = self.state.lock().unwrap();
                if inner.idle.len() >= self.min_idle() || inner.live >= self.pool_options.max_size {
                    return inner.idle.len();
                }
            }
            if !self.reserve_slot() {
                return self.state.lock().unwrap().idle.len();
            }
            match self.connect_new() {
                Ok((client, created_at)) => {
                    let mut inner = self.state.lock().unwrap();
                    if self.closed.load(Ordering::SeqCst) {
                        inner.live = inner.live.saturating_sub(1);
                        drop(inner);
                        let mut client = client;
                        let _ = client.close();
                        return 0;
                    }
                    inner.idle.push(IdleConn {
                        client,
                        created_at,
                        returned_at: Instant::now(),
                    });
                    let idle = inner.idle.len();
                    drop(inner);
                    self.available.notify_one();
                    if idle >= self.min_idle() {
                        return idle;
                    }
                }
                Err(_) => {
                    self.release_slot();
                    return self.state.lock().unwrap().idle.len();
                }
            }
        }
    }
}

pub struct Pool {
    shared: Arc<Shared>,
}

impl Pool {
    pub fn new(options: ConnectOptions, pool_options: PoolOptions) -> Self {
        let pool = Pool {
            shared: Arc::new(Shared {
                options,
                pool_options,
                state: Mutex::new(Inner {
                    idle: Vec::new(),
                    live: 0,
                    waiters: 0,
                }),
                available: Condvar::new(),
                closed: AtomicBool::new(false),
                metrics: MetricsInner::default(),
            }),
        };
        // Best-effort pre-warm; construction never fails because the
        // server is briefly unreachable — acquire surfaces errors.
        if pool.shared.min_idle() > 0 {
            pool.shared.replenish();
        }
        pool
    }

    fn closed_error() -> VaziError {
        VaziError::new(ErrorCode::ProtocolError, "connection pool is closed")
    }

    pub fn acquire(&self) -> Result<PooledClient> {
        self.acquire_inner(self.shared.pool_options.acquire_timeout)
    }

    /// Non-blocking acquire: Ok(None) when the pool is exhausted.
    pub fn try_acquire(&self) -> Result<Option<PooledClient>> {
        match self.acquire_inner(Duration::ZERO) {
            Ok(conn) => Ok(Some(conn)),
            Err(e) if e.message.contains("pool exhausted") => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn acquire_inner(&self, timeout: Duration) -> Result<PooledClient> {
        let shared = &self.shared;
        if shared.closed.load(Ordering::SeqCst) {
            return Err(Self::closed_error());
        }
        shared.evict_expired();
        let deadline = Instant::now() + timeout;
        loop {
            let candidate = {
                let mut inner = shared.state.lock().unwrap();
                loop {
                    if shared.closed.load(Ordering::SeqCst) {
                        return Err(Self::closed_error());
                    }
                    if let Some(conn) = inner.idle.pop() {
                        if shared.lifetime_expired(conn.created_at) {
                            inner.live = inner.live.saturating_sub(1);
                            shared.metrics.evicted_total.fetch_add(1, Ordering::Relaxed);
                            drop(inner);
                            let mut client = conn.client;
                            let _ = client.close();
                            shared.available.notify_one();
                            inner = shared.state.lock().unwrap();
                            continue;
                        }
                        break Some((conn.client, conn.created_at));
                    }
                    if inner.live < shared.pool_options.max_size {
                        inner.live += 1;
                        shared
                            .metrics
                            .peak_live
                            .fetch_max(inner.live, Ordering::Relaxed);
                        break None; // create outside the lock
                    }
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        shared
                            .metrics
                            .acquire_timeouts
                            .fetch_add(1, Ordering::Relaxed);
                        return Err(VaziError::new(
                            ErrorCode::ProtocolError,
                            format!(
                                "connection pool exhausted (max_size={}); acquire timed out",
                                shared.pool_options.max_size
                            ),
                        ));
                    }
                    inner.waiters += 1;
                    let (guard, _) = shared.available.wait_timeout(inner, remaining).unwrap();
                    inner = guard;
                    inner.waiters = inner.waiters.saturating_sub(1);
                }
            };
            let (mut client, created_at) = match candidate {
                Some(pair) => pair,
                None => match shared.connect_new() {
                    Ok(pair) => pair,
                    Err(e) => {
                        shared.release_slot();
                        return Err(e);
                    }
                },
            };
            if shared.pool_options.validate_on_checkout && client.ping().is_err() {
                shared
                    .metrics
                    .validation_failures
                    .fetch_add(1, Ordering::Relaxed);
                shared
                    .metrics
                    .discarded_total
                    .fetch_add(1, Ordering::Relaxed);
                let _ = client.close();
                shared.release_slot();
                if Instant::now() >= deadline {
                    return Err(VaziError::new(
                        ErrorCode::ProtocolError,
                        "connection pool: only dead connections available",
                    ));
                }
                continue;
            }
            shared.metrics.acquire_total.fetch_add(1, Ordering::Relaxed);
            return Ok(PooledClient {
                client: Some(client),
                created_at,
                shared: Arc::clone(shared),
                discard: false,
            });
        }
    }

    /// Validate every idle connection (PING), discard the dead,
    /// evict expired, replenish to `min_idle`. Returns
    /// (healthy_idle, discarded).
    pub fn health_check(&self) -> (usize, usize) {
        let shared = &self.shared;
        let mut discarded = shared.evict_expired();
        let idle: Vec<IdleConn> = {
            let mut inner = shared.state.lock().unwrap();
            std::mem::take(&mut inner.idle)
        };
        let mut healthy: Vec<IdleConn> = Vec::new();
        for mut conn in idle {
            if conn.client.ping().is_ok() {
                healthy.push(conn);
            } else {
                shared
                    .metrics
                    .validation_failures
                    .fetch_add(1, Ordering::Relaxed);
                shared
                    .metrics
                    .discarded_total
                    .fetch_add(1, Ordering::Relaxed);
                discarded += 1;
                let _ = conn.client.close();
                shared.release_slot();
            }
        }
        {
            let mut inner = shared.state.lock().unwrap();
            inner.idle.extend(healthy);
        }
        shared.available.notify_all();
        let idle_now = shared.replenish();
        (idle_now, discarded)
    }

    /// Explicitly warm the pool to `min_idle`; returns idle count.
    pub fn prewarm(&self) -> usize {
        self.shared.replenish()
    }

    /// Close the pool: idle connections are dropped, checked-out
    /// ones are discarded on return, future acquires error.
    pub fn close(&self) {
        let shared = &self.shared;
        shared.closed.store(true, Ordering::SeqCst);
        let idle: Vec<IdleConn> = {
            let mut inner = shared.state.lock().unwrap();
            inner.live = inner.live.saturating_sub(inner.idle.len());
            std::mem::take(&mut inner.idle)
        };
        for mut conn in idle {
            let _ = conn.client.close();
        }
        shared.available.notify_all();
    }

    pub fn is_closed(&self) -> bool {
        self.shared.closed.load(Ordering::SeqCst)
    }

    /// (idle, live) counts, for tests/monitoring.
    pub fn stats(&self) -> (usize, usize) {
        let inner = self.shared.state.lock().unwrap();
        (inner.idle.len(), inner.live)
    }

    pub fn metrics(&self) -> PoolMetrics {
        let shared = &self.shared;
        let inner = shared.state.lock().unwrap();
        PoolMetrics {
            idle: inner.idle.len(),
            live: inner.live,
            waiters: inner.waiters,
            created_total: shared.metrics.created_total.load(Ordering::Relaxed),
            acquire_total: shared.metrics.acquire_total.load(Ordering::Relaxed),
            acquire_timeouts: shared.metrics.acquire_timeouts.load(Ordering::Relaxed),
            discarded_total: shared.metrics.discarded_total.load(Ordering::Relaxed),
            validation_failures: shared.metrics.validation_failures.load(Ordering::Relaxed),
            evicted_total: shared.metrics.evicted_total.load(Ordering::Relaxed),
            peak_live: shared.metrics.peak_live.load(Ordering::Relaxed),
        }
    }
}

pub struct PooledClient {
    client: Option<VaziClient>,
    created_at: Instant,
    shared: Arc<Shared>,
    discard: bool,
}

impl PooledClient {
    /// Drop this connection instead of returning it to the pool
    /// (e.g. after a transport error).
    pub fn discard(&mut self) {
        self.discard = true;
    }
}

impl Deref for PooledClient {
    type Target = VaziClient;
    fn deref(&self) -> &VaziClient {
        self.client.as_ref().expect("pooled client present")
    }
}

impl DerefMut for PooledClient {
    fn deref_mut(&mut self) -> &mut VaziClient {
        self.client.as_mut().expect("pooled client present")
    }
}

impl Drop for PooledClient {
    fn drop(&mut self) {
        let Some(mut client) = self.client.take() else {
            return;
        };
        // Never hand the next borrower an open transaction.
        if !self.discard && client.in_transaction && client.rollback().is_err() {
            self.discard = true;
        }
        let shared = &self.shared;
        let expired = shared.lifetime_expired(self.created_at);
        let keep = !self.discard && !expired && !shared.closed.load(Ordering::SeqCst);
        {
            let mut inner = shared.state.lock().unwrap();
            if keep {
                inner.idle.push(IdleConn {
                    client,
                    created_at: self.created_at,
                    returned_at: Instant::now(),
                });
            } else {
                inner.live = inner.live.saturating_sub(1);
                if expired && !self.discard {
                    shared.metrics.evicted_total.fetch_add(1, Ordering::Relaxed);
                } else {
                    shared
                        .metrics
                        .discarded_total
                        .fetch_add(1, Ordering::Relaxed);
                }
                drop(inner);
                let _ = client.close();
            }
        }
        shared.available.notify_one();
        if !keep && shared.min_idle() > 0 && !shared.closed.load(Ordering::SeqCst) {
            shared.replenish();
        }
    }
}
