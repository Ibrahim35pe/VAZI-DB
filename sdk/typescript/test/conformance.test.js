'use strict';
/** TypeScript SDK conformance vs a live server (sdk/conformance/SCENARIO.md).
 * Seeds the §27 migration via the vazi CLI, starts vazi-server as a
 * subprocess, then talks only VZP/1 through @vazi/database. */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { execFileSync, spawn } = require('node:child_process');
const fs = require('node:fs');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');
const { VaziClient, VaziError, money, decimal, uuid } = require('../index.js');

const ROOT = path.join(__dirname, '..', '..', '..');
const VAZI = process.env.VAZI_CLI_BIN || path.join(ROOT, 'target', 'debug', 'vazi');
const SERVER = process.env.VAZI_SERVER_BIN || path.join(ROOT, 'target', 'debug', 'vazi-server');
const ADMIN_PW = 'conformance-admin-pw';
const READER_PW = 'conformance-reader-pw';
const WRITER_PW = 'conformance-writer-pw';
const MANIFEST = `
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
`;

let dir;
let port;
let httpPort;
let serverProc;

function freePort() {
  return new Promise((resolve) => {
    const s = net.createServer();
    s.listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => resolve(p)); });
  });
}
function cli(args, env = {}) {
  return execFileSync(VAZI, args, {
    env: { ...process.env, VAZI_PBKDF2_ITERATIONS: '1000', ...env },
    encoding: 'utf8',
  });
}
async function connect(user, pw, extra = {}) {
  return VaziClient.connect({ host: '127.0.0.1', port, username: user, password: pw, ...extra });
}
async function scalar(client, sql) {
  const result = await client.query(sql);
  assert.equal(result.rows.length, 1, sql);
  return result.rows[0][0];
}

before(async () => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'vazi-ts-sdk-'));
  const db = path.join(dir, 'db');
  cli(['sql', db, 'CREATE TABLE products (id UUID PRIMARY KEY, price_cents BIGINT)']);
  cli(['sql', db, "INSERT INTO products VALUES ('11111111-1111-4111-8111-111111111111', 1050)"]);
  cli(['sql', db, 'CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT, price MONEY(USD), amount DECIMAL(12,2), uid UUID, note TEXT)']);
  cli(['sql', db, 'CREATE TABLE counters (id BIGINT PRIMARY KEY, n BIGINT)']);
  const manifestPath = path.join(dir, 'migration.yaml');
  fs.writeFileSync(manifestPath, MANIFEST);
  cli(['migration', 'create', db, manifestPath]);
  cli(['migration', 'validate', db]);
  cli(['migration', 'stage', db]);
  cli(['migration', 'activate', db]);
  cli(['user', 'create', db, 'admin', 'admin'], { VAZI_USER_PASSWORD: ADMIN_PW });
  cli(['user', 'create', db, 'reader', 'readonly'], { VAZI_USER_PASSWORD: READER_PW });
  cli(['user', 'create', db, 'writer', 'readwrite'], { VAZI_USER_PASSWORD: WRITER_PW });
  port = await freePort();
  httpPort = await freePort();
  serverProc = spawn(SERVER, ['--data-dir', db, '--port', String(port), '--http-port', String(httpPort)], {
    env: { ...process.env, VAZI_PBKDF2_ITERATIONS: '1000' },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  // Wait until connectable.
  for (let i = 0; i < 50; i++) {
    try {
      const probe = await connect('admin', ADMIN_PW);
      await probe.close();
      return;
    } catch {
      await new Promise((r) => setTimeout(r, 100));
    }
  }
  throw new Error('vazi-server did not come up');
});

after(() => {
  if (serverProc) serverProc.kill('SIGTERM');
  if (dir) fs.rmSync(dir, { recursive: true, force: true });
});

test('conformance: CRUD, typed params, prepared, txn, errors, streaming, roles', async () => {
  const admin = await connect('admin', ADMIN_PW);
  assert.equal(admin.role, 'admin');
  assert.equal(admin.pinnedRevision, 4);
  assert.ok(admin.leaseId !== null);
  await admin.ping();

  const inserted = await admin.query(
    'INSERT INTO items VALUES (?, ?, ?, ?, ?, ?)',
    [1, 'widget', money(1050n, 'USD'), decimal('10.50'), uuid('22222222-2222-4222-8222-222222222222'), null],
  );
  assert.equal(inserted.rowsAffected, 1);
  const row = (await admin.query('SELECT name, price, amount, uid, note FROM items WHERE id = $1', [1])).rows[0];
  assert.equal(row[0], 'widget');
  assert.deepEqual(row[1], money(1050n, 'USD'));
  assert.equal(row[2].type, 'decimal');
  assert.equal(row[2].value, '10.50');
  assert.deepEqual(row[3], uuid('22222222-2222-4222-8222-222222222222'));
  assert.equal(row[4], null);

  const prepared = await admin.prepare('INSERT INTO items (id, name) VALUES (?, ?)');
  assert.equal(prepared.paramCount, 2);
  for (let id = 2; id <= 4; id++) await prepared.execute([id, `item-${id}`]);
  await prepared.close();
  assert.equal(await scalar(admin, 'SELECT count(*) FROM items'), 4n);

  await admin.query('UPDATE items SET name = ? WHERE id = ?', ['renamed', 2]);
  assert.equal(await scalar(admin, 'SELECT name FROM items WHERE id = 2'), 'renamed');
  await admin.query('DELETE FROM items WHERE id = 4');
  assert.equal(await scalar(admin, 'SELECT count(*) FROM items'), 3n);

  await admin.begin('repeatableRead');
  assert.equal(admin.inTransaction, true);
  await admin.query("INSERT INTO items (id, name) VALUES (10, 'tx-commit')");
  await admin.commit();
  assert.equal(admin.inTransaction, false);
  await admin.begin();
  await admin.query("INSERT INTO items (id, name) VALUES (11, 'tx-rollback')");
  await admin.rollback();
  assert.equal(await scalar(admin, 'SELECT count(*) FROM items WHERE id IN (10, 11)'), 1n);
  await admin.transaction(async (tx) => {
    await tx.query("INSERT INTO items (id, name) VALUES (12, 'tx-helper')");
  }, 'serializable');
  assert.equal(await scalar(admin, 'SELECT count(*) FROM items WHERE id = 12'), 1n);
  await assert.rejects(
    admin.transaction(async (tx) => {
      await tx.query("INSERT INTO items (id, name) VALUES (13, 'tx-fail')");
      throw new Error('boom');
    }),
    /boom/,
  );
  assert.equal(await scalar(admin, 'SELECT count(*) FROM items WHERE id = 13'), 0n);

  await assert.rejects(admin.query('SELEC oops'), (e) => e instanceof VaziError && e.code === 6001);
  await assert.rejects(admin.query('SELECT * FROM nope'), (e) => e.code === 6002);
  await assert.rejects(
    admin.query("INSERT INTO items (id, name) VALUES (1, 'dup')"),
    (e) => [4001, 6004].includes(e.code),
  );

  const bulk = await admin.prepare("INSERT INTO items (id, name) VALUES (?, 'bulk')");
  for (let id = 100; id < 400; id++) await bulk.execute([id]);
  const all = await admin.query('SELECT id FROM items ORDER BY id');
  assert.equal(all.rows.length, 305); // streamed in 128-row batches

  const reader = await connect('reader', READER_PW);
  assert.equal(reader.role, 'readonly');
  assert.ok((await reader.query('SELECT count(*) FROM items')).rows.length === 1);
  await assert.rejects(reader.query('INSERT INTO items (id) VALUES (999)'), (e) => e.code === 1011);
  const writer = await connect('writer', WRITER_PW);
  await writer.query("INSERT INTO items (id, name) VALUES (500, 'w')");
  await assert.rejects(writer.query('CREATE TABLE nope (id BIGINT)'), (e) => e.code === 1011);
  await assert.rejects(connect('admin', 'wrong-password'), (e) => e.code === 1010);

  await admin.close();
  await reader.close();
  await writer.close();
});

test('conformance: §27 cross-version read/write via two pinned connections', async () => {
  const rev1 = await connect('admin', ADMIN_PW, { schemaRevision: 3, clientName: 'old-app', clientVersion: '1.0' });
  const rev2 = await connect('admin', ADMIN_PW, { schemaRevision: 4, clientName: 'new-app', clientVersion: '2.0' });
  assert.equal(rev1.pinnedRevision, 3);
  assert.equal(rev2.pinnedRevision, 4);
  assert.equal(await scalar(rev1, 'SELECT price_cents FROM products'), 1050n);
  assert.deepEqual(await scalar(rev2, 'SELECT price FROM products'), money(1050n, 'USD'));
  await rev2.query('UPDATE products SET price = ?', [money(1275n, 'USD')]);
  assert.equal(await scalar(rev1, 'SELECT price_cents FROM products'), 1275n);
  await rev1.query('UPDATE products SET price_cents = ?', [999]);
  assert.deepEqual(await scalar(rev2, 'SELECT price FROM products'), money(999n, 'USD'));
  await rev1.query("INSERT INTO products VALUES ('33333333-3333-4333-8333-333333333333', 250)");
  assert.deepEqual(
    await scalar(rev2, "SELECT price FROM products WHERE id = '33333333-3333-4333-8333-333333333333'"),
    money(250n, 'USD'),
  );
  await rev1.close();
  await rev2.close();
});

test('conformance: concurrent clients', async () => {
  await Promise.all(
    Array.from({ length: 8 }, async (_, t) => {
      const client = await connect('writer', WRITER_PW);
      for (let i = 0; i < 10; i++) {
        await client.query('INSERT INTO counters VALUES (?, ?)', [t * 100 + i, i]);
      }
      await client.ping();
      await client.close();
    }),
  );
  const admin = await connect('admin', ADMIN_PW);
  assert.equal(await scalar(admin, 'SELECT count(*) FROM counters'), 80n);
  await admin.close();
});

test('value codec roundtrip (unit)', () => {
  const { _internals } = require('../index.js');
  assert.equal(_internals.crc32(Buffer.from('123456789')), 0xcbf43926);
  for (const v of [null, true, 42n, 'مرحبا', money(-1050n, 'EGP'), decimal('-0.01'), uuid('11111111-1111-4111-8111-111111111111')]) {
    assert.deepEqual(_internals.decodeValue(_internals.encodeValue(v)), v);
  }
});
