'use strict';
/** Phase C connection pool for @vazi/database (mirrors Rust/Python).
 *
 *   const { Pool } = require('@vazi/database');
 *   const pool = new Pool({ port: 7654, username: 'admin', password },
 *                         { maxSize: 8 });
 *   const conn = await pool.acquire();
 *   try { await conn.query('SELECT 1'); } finally { await conn.release(); }
 *   // or: await pool.withConnection(async (conn) => { ... });
 *
 * Semantics: at most maxSize live connections; acquire() waits up to
 * acquireTimeoutMs when exhausted, then rejects. Idle connections are
 * ping-validated on checkout (dead ones replaced). A connection
 * released mid-transaction is rolled back before reuse;
 * conn.discard() drops a suspect connection instead of returning it.
 */

class Pool {
  constructor(connectOptions, poolOptions = {}) {
    // Lazy require to avoid a cycle with index.js.
    this._VaziClient = poolOptions._VaziClient || require('./index.js').VaziClient;
    this._connectOptions = connectOptions;
    this._maxSize = poolOptions.maxSize ?? 8;
    this._acquireTimeoutMs = poolOptions.acquireTimeoutMs ?? 10000;
    this._validate = poolOptions.validateOnCheckout ?? true;
    this._idle = [];
    this._live = 0;
    this._waiters = [];
    this._closed = false;
  }

  async acquire() {
    const deadline = Date.now() + this._acquireTimeoutMs;
    for (;;) {
      if (this._closed) throw new Error('connection pool is closed');
      let client = this._idle.pop() || null;
      if (!client && this._live < this._maxSize) {
        this._live += 1;
        try {
          client = await this._VaziClient.connect(this._connectOptions);
        } catch (err) {
          this._releaseSlot();
          throw err;
        }
      }
      if (!client) {
        const remaining = deadline - Date.now();
        if (remaining <= 0) {
          throw new Error(
            `connection pool exhausted (maxSize=${this._maxSize}); acquire timed out`,
          );
        }
        await new Promise((resolve) => {
          const waiter = { resolve };
          waiter.timer = setTimeout(() => {
            this._waiters = this._waiters.filter((w) => w !== waiter);
            resolve();
          }, remaining);
          this._waiters.push(waiter);
        });
        continue;
      }
      if (this._validate) {
        try {
          await client.ping();
        } catch {
          try { await client.close(); } catch { /* already dead */ }
          this._releaseSlot();
          if (Date.now() >= deadline) {
            throw new Error('connection pool: only dead connections available');
          }
          continue;
        }
      }
      return new PooledClient(this, client);
    }
  }

  async withConnection(fn) {
    const conn = await this.acquire();
    try {
      return await fn(conn);
    } finally {
      await conn.release();
    }
  }

  stats() {
    return { idle: this._idle.length, live: this._live };
  }

  async close() {
    this._closed = true;
    const idle = this._idle.splice(0);
    this._live = Math.max(0, this._live - idle.length);
    this._wake();
    for (const client of idle) {
      try { await client.close(); } catch { /* ignore */ }
    }
  }

  _releaseSlot() {
    this._live = Math.max(0, this._live - 1);
    this._wake();
  }

  _wake() {
    const waiter = this._waiters.shift();
    if (waiter) {
      clearTimeout(waiter.timer);
      waiter.resolve();
    }
  }

  async _return(client, discard) {
    if (!discard && client.inTransaction) {
      try {
        await client.rollback();
      } catch {
        discard = true;
      }
    }
    if (discard || this._closed) {
      this._live = Math.max(0, this._live - 1);
      try { await client.close(); } catch { /* ignore */ }
    } else {
      this._idle.push(client);
    }
    this._wake();
  }
}

class PooledClient {
  constructor(pool, client) {
    this._pool = pool;
    this._client = client;
    this._discard = false;
    this._returned = false;
    // Proxy the VaziClient API (query, prepare, transaction, ping…).
    return new Proxy(this, {
      get(target, prop) {
        if (prop in target) {
          const value = target[prop];
          return typeof value === 'function' ? value.bind(target) : value;
        }
        const value = target._client[prop];
        return typeof value === 'function' ? value.bind(target._client) : value;
      },
    });
  }

  discard() {
    this._discard = true;
  }

  async release() {
    if (!this._returned) {
      this._returned = true;
      await this._pool._return(this._client, this._discard);
    }
  }
}

module.exports = { Pool, PooledClient };
