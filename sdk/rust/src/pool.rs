//! Phase C connection pool for `VaziClient`.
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
//! to `acquire_timeout` when exhausted, then errors. Idle connections
//! are validated with PING on checkout when `validate_on_checkout` is
//! set (a dead one is discarded and replaced). A connection returned
//! while in a transaction is rolled back before reuse; call
//! `PooledClient::discard` to drop a connection you suspect is broken.

use crate::{ConnectOptions, Result, VaziClient};
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};
use vazi_core::{ErrorCode, VaziError};

#[derive(Debug, Clone)]
pub struct PoolOptions {
    pub max_size: usize,
    pub acquire_timeout: Duration,
    pub validate_on_checkout: bool,
}

impl Default for PoolOptions {
    fn default() -> Self {
        Self {
            max_size: 8,
            acquire_timeout: Duration::from_secs(10),
            validate_on_checkout: true,
        }
    }
}

struct Inner {
    idle: Vec<VaziClient>,
    live: usize,
}

pub struct Pool {
    options: ConnectOptions,
    pool_options: PoolOptions,
    inner: Arc<(Mutex<Inner>, Condvar)>,
}

impl Pool {
    pub fn new(options: ConnectOptions, pool_options: PoolOptions) -> Self {
        Self {
            options,
            pool_options,
            inner: Arc::new((
                Mutex::new(Inner {
                    idle: Vec::new(),
                    live: 0,
                }),
                Condvar::new(),
            )),
        }
    }

    pub fn acquire(&self) -> Result<PooledClient> {
        let deadline = Instant::now() + self.pool_options.acquire_timeout;
        loop {
            let candidate = {
                let (lock, cvar) = &*self.inner;
                let mut inner = lock.lock().unwrap();
                loop {
                    if let Some(client) = inner.idle.pop() {
                        break Some(client);
                    }
                    if inner.live < self.pool_options.max_size {
                        inner.live += 1;
                        break None; // create outside the lock
                    }
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        return Err(VaziError::new(
                            ErrorCode::ProtocolError,
                            format!(
                                "connection pool exhausted (max_size={}); acquire timed out",
                                self.pool_options.max_size
                            ),
                        ));
                    }
                    let (guard, _) = cvar.wait_timeout(inner, remaining).unwrap();
                    inner = guard;
                }
            };
            let mut client = match candidate {
                Some(client) => client,
                None => match VaziClient::connect(self.options.clone()) {
                    Ok(client) => client,
                    Err(e) => {
                        self.release_slot();
                        return Err(e);
                    }
                },
            };
            if self.pool_options.validate_on_checkout && client.ping().is_err() {
                // Dead idle connection: discard and retry (slot freed).
                let _ = client.close();
                self.release_slot();
                if Instant::now() >= deadline {
                    return Err(VaziError::new(
                        ErrorCode::ProtocolError,
                        "connection pool: only dead connections available",
                    ));
                }
                continue;
            }
            return Ok(PooledClient {
                client: Some(client),
                inner: Arc::clone(&self.inner),
                discard: false,
            });
        }
    }

    fn release_slot(&self) {
        let (lock, cvar) = &*self.inner;
        let mut inner = lock.lock().unwrap();
        inner.live = inner.live.saturating_sub(1);
        cvar.notify_one();
    }

    /// (idle, live) counts, for tests/monitoring.
    pub fn stats(&self) -> (usize, usize) {
        let inner = self.inner.0.lock().unwrap();
        (inner.idle.len(), inner.live)
    }
}

pub struct PooledClient {
    client: Option<VaziClient>,
    inner: Arc<(Mutex<Inner>, Condvar)>,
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
        let (lock, cvar) = &*self.inner;
        let mut inner = lock.lock().unwrap();
        if self.discard {
            inner.live = inner.live.saturating_sub(1);
            drop(inner);
            let _ = client.close();
        } else {
            inner.idle.push(client);
            drop(inner);
        }
        cvar.notify_one();
    }
}
