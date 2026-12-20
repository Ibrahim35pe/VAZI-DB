'use strict';
/** Phase 9 TypeScript SDK: RestClient, query builder, change-feed
 * poll + WebSocket subscribe, Express-style middleware on plain http.
 * Spawns a real vazi-server subprocess (build it first:
 * cargo build -p vazi-server). */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const fs = require('node:fs');
const http = require('node:http');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');
const {
  RestClient, select, insertInto, update, deleteFrom,
  vaziMiddleware, vaziQueryHandler,
} = require('../index.js');

const ROOT = path.join(__dirname, '..', '..', '..');
const SERVER = process.env.VAZI_SERVER_BIN || path.join(ROOT, 'target', 'debug', 'vazi-server');
const ADMIN_PW = 'phase9-ts-admin-pw';

let dir;
let httpPort;
let serverProc;
let admin;
let token;

function freePort() {
  return new Promise((resolve) => {
    const s = net.createServer();
    s.listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => resolve(p)); });
  });
}

before(async () => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'vazi-ts-phase9-'));
  const port = await freePort();
  httpPort = await freePort();
  serverProc = spawn(SERVER, [
    '--data-dir', path.join(dir, 'db'),
    '--port', String(port),
    '--http-port', String(httpPort),
    '--database', 'tsdb',
  ], {
    env: {
      ...process.env,
      VAZI_PBKDF2_ITERATIONS: '1000',
      VAZI_ADMIN_PASSWORD: ADMIN_PW,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  admin = new RestClient({ port: httpPort, username: 'admin', password: ADMIN_PW });
  for (let i = 0; i < 50; i++) {
    try {
      await admin.health();
      break;
    } catch {
      await new Promise((r) => setTimeout(r, 100));
    }
  }
  await admin.query('CREATE TABLE items (id BIGINT PRIMARY KEY, label TEXT)');
  const created = await admin.request('POST', '/v1/admin/tokens', {
    name: 'ts-token', role: 'readwrite',
  });
  token = created.token;
});

after(() => {
  if (serverProc) serverProc.kill('SIGTERM');
  if (dir) fs.rmSync(dir, { recursive: true, force: true });
});

test('query builder builds parameterized SQL and rejects bad identifiers', () => {
  assert.deepEqual(
    select('items').columns('id', 'label').where('id', '>', 3).orderBy('id').limit(5).build(),
    { sql: 'SELECT id, label FROM items WHERE id > ? ORDER BY id ASC LIMIT ?', params: [3, 5] },
  );
  assert.throws(() => select('items; DROP TABLE items'), /invalid identifier/);
  assert.throws(() => select('items').where('id', '= 1 OR 1', 1), /unsupported operator/);
});

test('rest client + builder execute + change poll', async () => {
  const rest = new RestClient({ port: httpPort, token });
  const beforePage = await rest.changesSince(0, { table: 'items' });
  await insertInto('items').values([
    { id: 1, label: 'apple' },
    { id: 2, label: 'pear' },
  ]).execute(rest);
  const result = await select('items').columns('id', 'label').orderBy('id').limit(10).execute(rest);
  assert.deepEqual(result.rows, [[1, 'apple'], [2, 'pear']]);
  await update('items').set({ label: 'apple2' }).where('id', 1).execute(rest);
  await deleteFrom('items').where('id', 2).execute(rest);

  const seen = [];
  const last = await rest.pollChanges({
    since: beforePage.latest_seq,
    table: 'items',
    intervalMs: 20,
    maxEvents: 4,
    onEvent: (event) => { seen.push(`${event.op}:${event.pk.value}`); },
  });
  assert.deepEqual(seen, ['insert:1', 'insert:2', 'update:1', 'delete:2']);
  assert.ok(last > beforePage.latest_seq);
});

test('websocket subscribe receives live change events', async () => {
  const rest = new RestClient({ port: httpPort, token });
  const events = [];
  let notify;
  const got = new Promise((resolve) => { notify = resolve; });
  const sub = rest.subscribeChanges({
    table: 'items',
    onEvent: (event) => { events.push(event); notify(); },
  });
  await sub.ready;
  await rest.query("INSERT INTO items VALUES (3, 'fig')");
  await Promise.race([
    got,
    new Promise((_, reject) => setTimeout(() => reject(new Error('ws event timeout')), 5000)),
  ]);
  assert.equal(events[0].op, 'insert');
  assert.equal(events[0].pk.value, 3);
  sub.close();
});

test('express-style middleware on plain http', async () => {
  const rest = new RestClient({ port: httpPort, token });
  const middleware = vaziMiddleware({ client: rest });
  const queryHandler = vaziQueryHandler();
  const server = http.createServer((req, res) => {
    middleware(req, res, async () => {
      if (req.url === '/items') {
        const result = await req.vazi.select('items').columns('id', 'label')
          .orderBy('id').execute(req.vazi.client);
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify(result));
      } else if (req.url === '/query' && req.method === 'POST') {
        await queryHandler(req, res);
      } else {
        res.writeHead(404);
        res.end();
      }
    });
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  try {
    const base = `http://127.0.0.1:${server.address().port}`;
    const items = await (await fetch(`${base}/items`)).json();
    assert.ok(items.rows.some((row) => row[1] === 'fig'));
    const queried = await (await fetch(`${base}/query`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ sql: 'SELECT label FROM items WHERE id = ?', params: [3] }),
    })).json();
    assert.deepEqual(queried.rows, [['fig']]);
    const bad = await fetch(`${base}/query`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ sql: 'SELECT nope FROM items' }),
    });
    assert.ok(bad.status >= 400);
    const badBody = await bad.json();
    assert.ok(badBody.error.code > 0);
  } finally {
    server.close();
  }
});
