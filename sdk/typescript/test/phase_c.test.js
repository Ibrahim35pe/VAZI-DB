'use strict';
/** Phase C TypeScript SDK: connection pool against a live server. */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const fs = require('node:fs');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');
const { Pool, VaziClient } = require('../index.js');

const ROOT = path.join(__dirname, '..', '..', '..');
const SERVER = process.env.VAZI_SERVER_BIN || path.join(ROOT, 'target', 'debug', 'vazi-server');
const ADMIN_PW = 'phase-c-ts-admin-pw';

let dir;
let port;
let serverProc;

function freePort() {
  return new Promise((resolve) => {
    const s = net.createServer();
    s.listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => resolve(p)); });
  });
}

before(async () => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'vazi-ts-phase-c-'));
  port = await freePort();
  const httpPort = await freePort();
  serverProc = spawn(SERVER, [
    '--data-dir', path.join(dir, 'db'),
    '--port', String(port),
    '--http-port', String(httpPort),
  ], {
    env: {
      ...process.env,
      VAZI_PBKDF2_ITERATIONS: '1000',
      VAZI_ADMIN_PASSWORD: ADMIN_PW,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  for (let i = 0; i < 50; i++) {
    try {
      const probe = await VaziClient.connect({ port, username: 'admin', password: ADMIN_PW });
      await probe.query('CREATE TABLE items (id BIGINT PRIMARY KEY, label TEXT)');
      await probe.close();
      return;
    } catch {
      await new Promise((r) => setTimeout(r, 100));
    }
  }
  throw new Error('vazi-server did not come up');
});

after(() => {
  if (serverProc) serverProc.kill();
});

test('pool exhaustion, rollback on release, discard, withConnection', async () => {
  const pool = new Pool(
    { port, username: 'admin', password: ADMIN_PW },
    { maxSize: 2, acquireTimeoutMs: 300 },
  );
  const a = await pool.acquire();
  const b = await pool.acquire();
  await a.query("INSERT INTO items VALUES (1, 'a')");
  await b.query("INSERT INTO items VALUES (2, 'b')");
  await assert.rejects(pool.acquire(), /exhausted/);
  await a.begin();
  await a.query("INSERT INTO items VALUES (3, 'c')");
  await a.release(); // mid-transaction: rolled back before reuse
  const c = await pool.acquire();
  const rows = await c.query('SELECT id FROM items ORDER BY id');
  assert.equal(rows.rows.length, 2);
  c.discard();
  await c.release();
  await b.release();
  assert.deepEqual(pool.stats(), { idle: 1, live: 1 });
  const count = await pool.withConnection(async (conn) => {
    const r = await conn.query('SELECT COUNT(*) AS n FROM items');
    return r.rows[0][0];
  });
  assert.equal(Number(count), 2);
  await pool.close();
});
