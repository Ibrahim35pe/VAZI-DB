'use strict';
/** VAZI Prisma driver adapter vs a REAL vazi-server, through the
 * adapter's public SqlDriverAdapter interface with Prisma-shaped
 * queries ({sql, args, argTypes}, $n placeholders, RETURNING).
 * Prisma itself is NOT installed here (see ../../PRISMA.md): the only
 * thing simulated is Prisma's side of the contract — VAZI is real. */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const fs = require('node:fs');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');
const { RestClient } = require('@vazi/database');
const {
  PrismaVazi, ColumnTypeEnum, DriverAdapterError, mapVaziError,
  usingRealPrismaUtils,
} = require('..');

const ROOT = path.join(__dirname, '..', '..', '..', '..');
const SERVER = process.env.VAZI_SERVER_BIN
  || path.join(ROOT, 'target', 'debug', 'vazi-server');
const ADMIN_PW = 'prisma-adapter-test-pw';

let serverProc;
let httpPort;
let adapter;

function freePort() {
  return new Promise((resolve) => {
    const s = net.createServer();
    s.listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => resolve(p)); });
  });
}

const arg = (scalarType) => ({ scalarType, arity: 'scalar' });

before(async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'vazi-prisma-adapter-'));
  const port = await freePort();
  httpPort = await freePort();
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
  const rest = new RestClient({ port: httpPort, username: 'admin', password: ADMIN_PW });
  for (let i = 0; i < 50; i++) {
    try { await rest.health(); break; } catch {
      await new Promise((r) => setTimeout(r, 100));
    }
  }
  await rest.query(`CREATE TABLE players (
    id BIGINT PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    score BIGINT,
    points DECIMAL(12,2),
    active BOOLEAN,
    created TIMESTAMP,
    avatar BINARY)`);
  const factory = new PrismaVazi({
    port: httpPort, username: 'admin', password: ADMIN_PW,
  });
  assert.equal(factory.provider, 'postgres');
  assert.equal(factory.adapterName, '@vazi/prisma-adapter');
  adapter = await factory.connect();
});

after(async () => {
  if (adapter) await adapter.dispose();
  if (serverProc) serverProc.kill();
});

test('environment label: real Prisma utils present or not', () => {
  // Documents the environment honestly; either value is a pass here.
  console.log(`usingRealPrismaUtils=${usingRealPrismaUtils}`);
  assert.equal(typeof usingRealPrismaUtils, 'boolean');
});

test('CRUD through queryRaw/executeRaw with argTypes', async () => {
  const inserted = await adapter.executeRaw({
    sql: 'INSERT INTO players (id, name, score, points, active, created, avatar) VALUES ($1, $2, $3, $4, $5, $6, $7)',
    args: [1n, 'ibrahim', 9007199254740991n, '12.50', true,
      new Date('2026-12-20T00:00:00Z'), new Uint8Array([1, 2, 3])],
    argTypes: [arg('bigint'), arg('string'), arg('bigint'), arg('decimal'),
      arg('boolean'), arg('datetime'), arg('bytes')],
  });
  assert.equal(inserted, 1);

  const rs = await adapter.queryRaw({
    sql: 'SELECT id, name, score, points, active, created, avatar FROM players WHERE id = $1',
    args: [1n],
    argTypes: [arg('bigint')],
  });
  assert.deepEqual(rs.columnNames,
    ['id', 'name', 'score', 'points', 'active', 'created', 'avatar']);
  assert.deepEqual(rs.columnTypes, [
    ColumnTypeEnum.Int64, ColumnTypeEnum.Text, ColumnTypeEnum.Int64,
    ColumnTypeEnum.Numeric, ColumnTypeEnum.Boolean,
    ColumnTypeEnum.DateTime, ColumnTypeEnum.Bytes,
  ]);
  const [row] = rs.rows;
  assert.equal(row[0], '1'); // Int64 travels as string
  assert.equal(row[1], 'ibrahim');
  assert.equal(row[2], '9007199254740991');
  assert.equal(row[3], '12.50');
  assert.equal(row[4], true);
  assert.match(String(row[5]), /^2026-12-20/);
  assert.deepEqual([...row[6]], [1, 2, 3]);

  const updated = await adapter.executeRaw({
    sql: 'UPDATE players SET score = $1 WHERE id = $2 RETURNING id',
    args: [42n, 1n],
    argTypes: [arg('bigint'), arg('bigint')],
  });
  assert.equal(updated, 1);

  const deleted = await adapter.executeRaw({
    sql: 'DELETE FROM players WHERE id = $1',
    args: [1n],
    argTypes: [arg('bigint')],
  });
  assert.equal(deleted, 1);
  const empty = await adapter.queryRaw({
    sql: 'SELECT id FROM players', args: [], argTypes: [],
  });
  assert.deepEqual(empty.rows, []);
  assert.deepEqual(empty.columnTypes, [ColumnTypeEnum.Int64]); // from catalog
});

test('quoted identifiers (Prisma Postgres dialect shape)', async () => {
  const rs = await adapter.queryRaw({
    sql: 'SELECT "id", "name" FROM "players" WHERE 1 = 0',
    args: [], argTypes: [],
  });
  assert.deepEqual(rs.columnNames, ['id', 'name']);
});

test('transaction commit and rollback', async () => {
  const tx = await adapter.startTransaction('SERIALIZABLE');
  await tx.executeRaw({
    sql: 'INSERT INTO players (id, name) VALUES ($1, $2)',
    args: [2n, 'committed'], argTypes: [arg('bigint'), arg('string')],
  });
  await tx.commit();
  await assert.rejects(
    tx.queryRaw({ sql: 'SELECT id FROM players', args: [], argTypes: [] }),
    (err) => err instanceof DriverAdapterError
      && err.cause.kind === 'TransactionAlreadyClosed');

  const tx2 = await adapter.startTransaction();
  await tx2.executeRaw({
    sql: 'INSERT INTO players (id, name) VALUES ($1, $2)',
    args: [3n, 'rolled-back'], argTypes: [arg('bigint'), arg('string')],
  });
  await tx2.rollback();

  const rs = await adapter.queryRaw({
    sql: 'SELECT id, name FROM players ORDER BY id', args: [], argTypes: [],
  });
  assert.deepEqual(rs.rows, [['2', 'committed']]);
});

test('error mapping: unique, missing table, unsupported isolation, unsafe bigint', async () => {
  await assert.rejects(
    adapter.executeRaw({
      sql: 'INSERT INTO players (id, name) VALUES ($1, $2)',
      args: [4n, 'committed'], argTypes: [arg('bigint'), arg('string')],
    }),
    (err) => {
      assert.ok(err instanceof DriverAdapterError);
      assert.equal(err.cause.kind, 'UniqueConstraintViolation');
      assert.ok(err.cause.originalCode);
      assert.ok(err.cause.originalMessage);
      return true;
    });
  await assert.rejects(
    adapter.queryRaw({ sql: 'SELECT id FROM nope_missing', args: [], argTypes: [] }),
    (err) => err instanceof DriverAdapterError
      && err.cause.kind === 'TableDoesNotExist');
  await assert.rejects(
    adapter.startTransaction('READ UNCOMMITTED'),
    (err) => err instanceof DriverAdapterError
      && err.cause.kind === 'InvalidInputValue');
  await assert.rejects(
    adapter.executeRaw({
      sql: 'INSERT INTO players (id, name) VALUES ($1, $2)',
      args: [9007199254740993n, 'too-big'],
      argTypes: [arg('bigint'), arg('string')],
    }),
    (err) => err instanceof DriverAdapterError
      && err.cause.kind === 'ValueOutOfRange');
});

test('executeScript runs statements sequentially; getConnectionInfo', async () => {
  await adapter.executeScript(
    "INSERT INTO players (id, name) VALUES (5, 'scripted');\n"
    + "UPDATE players SET name = 'scripted2' WHERE id = 5;\n");
  const rs = await adapter.queryRaw({
    sql: 'SELECT name FROM players WHERE id = $1',
    args: [5n], argTypes: [arg('bigint')],
  });
  assert.deepEqual(rs.rows, [['scripted2']]);
  assert.deepEqual(adapter.getConnectionInfo(), { schemaName: 'public' });
});

test('mapVaziError preserves original code/message on fallback', () => {
  const mapped = mapVaziError({ code: 9999, message: 'something odd' });
  assert.equal(mapped.kind, 'postgres');
  assert.equal(mapped.originalCode, '9999');
  assert.equal(mapped.originalMessage, 'something odd');
});
