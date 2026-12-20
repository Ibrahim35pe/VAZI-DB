'use strict';
/** Phase C TS integrations with REAL packages vs a live server:
 * Express, Fastify, Drizzle ORM (pg-proxy driver). */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { spawn, execFileSync } = require('node:child_process');
const fs = require('node:fs');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');
const { RestClient } = require('@vazi/database');
const { createApp: createExpressApp } = require('../express-app');
const { createApp: createFastifyApp } = require('../fastify-app');
const { drizzle } = require('../drizzle');
const { pgTable, bigint, text } = require('drizzle-orm/pg-core');
const { eq, gt } = require('drizzle-orm');

const ROOT = path.join(__dirname, '..', '..', '..');
const VAZI = process.env.VAZI_CLI_BIN || path.join(ROOT, 'target', 'debug', 'vazi');
const SERVER = process.env.VAZI_SERVER_BIN || path.join(ROOT, 'target', 'debug', 'vazi-server');
const ADMIN_PW = 'phase-c-ts-integrations-pw';

let dir;
let httpPort;
let serverProc;
let rest;
let token;

function freePort() {
  return new Promise((resolve) => {
    const s = net.createServer();
    s.listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => resolve(p)); });
  });
}

before(async () => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'vazi-ts-integrations-'));
  const db = path.join(dir, 'db');
  const env = { ...process.env, VAZI_PBKDF2_ITERATIONS: '1000' };
  const cli = (args, extra = {}) => execFileSync(VAZI, args, {
    env: { ...env, ...extra }, encoding: 'utf8',
  });
  cli(['sql', db, 'CREATE TABLE items (id BIGINT PRIMARY KEY, label TEXT, pts BIGINT)']);
  cli(['sql', db, "INSERT INTO items VALUES (1, 'seed', 5)"]);
  cli(['user', 'create', db, 'admin', 'admin'], { VAZI_USER_PASSWORD: ADMIN_PW });
  token = cli(['token', 'create', db, 'integrations', 'admin']).trim().split(/\s+/).pop();
  const port = await freePort();
  httpPort = await freePort();
  serverProc = spawn(SERVER, [
    '--data-dir', db, '--port', String(port), '--http-port', String(httpPort),
  ], { env, stdio: ['ignore', 'pipe', 'pipe'] });
  rest = new RestClient({ port: httpPort, token });
  for (let i = 0; i < 50; i++) {
    try { await rest.health(); return; } catch {
      await new Promise((r) => setTimeout(r, 100));
    }
  }
  throw new Error('vazi-server did not come up');
});

after(() => { if (serverProc) serverProc.kill(); });

test('express app: health, create, list, error mapping', async () => {
  const app = createExpressApp(rest);
  const server = app.listen(0, '127.0.0.1');
  await new Promise((r) => server.on('listening', r));
  const base = `http://127.0.0.1:${server.address().port}`;
  try {
    assert.equal((await fetch(`${base}/health`)).status, 200);
    const created = await fetch(`${base}/items`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ id: 100, label: 'express', pts: 3 }),
    });
    assert.equal(created.status, 201);
    const items = await (await fetch(`${base}/items`)).json();
    assert.ok(items.rows.some((row) => row[1] === 'express'));
    const bad = await fetch(`${base}/query`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ sql: 'SELEC oops' }),
    });
    assert.equal(bad.status, 400);
    assert.equal((await bad.json()).error.code, 6001);
  } finally {
    server.close();
  }
});

test('fastify app: health, create, list, error mapping', async () => {
  const app = createFastifyApp(rest);
  const health = await app.inject({ method: 'GET', url: '/health' });
  assert.equal(health.statusCode, 200);
  const created = await app.inject({
    method: 'POST', url: '/items', payload: { id: 101, label: 'fastify', pts: 4 },
  });
  assert.equal(created.statusCode, 201, created.body);
  const items = (await app.inject({ method: 'GET', url: '/items' })).json();
  assert.ok(items.rows.some((row) => row[1] === 'fastify'));
  const bad = await app.inject({
    method: 'POST', url: '/query', payload: { sql: 'SELEC oops' },
  });
  assert.equal(bad.statusCode, 400);
  assert.equal(bad.json().error.code, 6001);
  await app.close();
});

test('drizzle orm: select/insert/update/delete/transaction', async () => {
  const items = pgTable('items', {
    id: bigint('id', { mode: 'number' }).primaryKey(),
    label: text('label'),
    pts: bigint('pts', { mode: 'number' }),
  });
  const db = drizzle(rest);
  await db.insert(items).values([
    { id: 200, label: 'drizzle-a', pts: 10 },
    { id: 201, label: 'drizzle-b', pts: 20 },
  ]);
  const rows = await db.select().from(items)
    .where(gt(items.pts, 15)).orderBy(items.id);
  assert.deepEqual(rows.map((r) => r.label), ['drizzle-b']);
  await db.update(items).set({ pts: 99 }).where(eq(items.id, 200));
  const updated = await db.select({ pts: items.pts }).from(items)
    .where(eq(items.id, 200));
  assert.equal(Number(updated[0].pts), 99);
  // Transaction rollback really rolls back.
  await assert.rejects(db.transaction(async (tx) => {
    await tx.insert(items).values({ id: 202, label: 'tx', pts: 1 });
    throw new Error('boom');
  }), /boom/);
  const afterRollback = await db.select().from(items).where(eq(items.id, 202));
  assert.equal(afterRollback.length, 0);
  await db.delete(items).where(eq(items.id, 201));
  const remaining = await db.select().from(items).where(eq(items.id, 201));
  assert.equal(remaining.length, 0);
});
