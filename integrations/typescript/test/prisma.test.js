'use strict';
/** Prisma schema generator: unit mapping + live catalog introspection.
 * The runtime adapter has its own suite in prisma-adapter/. */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { spawn, execFile } = require('node:child_process');
const fs = require('node:fs');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');
const { promisify } = require('node:util');
const { RestClient } = require('@vazi/database');
const { generatePrismaSchema, prismaTypeFor, prismaDefaultFor } = require('../prisma');

const execFileAsync = promisify(execFile);
const ROOT = path.join(__dirname, '..', '..', '..');
const SERVER = process.env.VAZI_SERVER_BIN || path.join(ROOT, 'target', 'debug', 'vazi-server');
const ADMIN_PW = 'prisma-test-admin-pw';

let dir;
let httpPort;
let serverProc;
let rest;

function freePort() {
  return new Promise((resolve) => {
    const s = net.createServer();
    s.listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => resolve(p)); });
  });
}

before(async () => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'vazi-prisma-'));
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
  rest = new RestClient({ port: httpPort, username: 'admin', password: ADMIN_PW });
  for (let i = 0; i < 50; i++) {
    try { await rest.health(); break; } catch {
      await new Promise((r) => setTimeout(r, 100));
    }
  }
  await rest.query(`CREATE TABLE players (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name TEXT NOT NULL UNIQUE,
    score BIGINT,
    points DECIMAL(12,2),
    balance MONEY(EGP),
    active BOOLEAN DEFAULT true,
    league TEXT DEFAULT 'bronze',
    created TIMESTAMP DEFAULT now())`);
  await rest.query('CREATE INDEX idx_players_score ON players (score)');
});

after(() => { if (serverProc) serverProc.kill(); });

test('type mapping is explicit, including unmapped VAZI types', () => {
  assert.equal(prismaTypeFor({ type: 'BIGINT' }).type, 'BigInt');
  assert.equal(prismaTypeFor({ type: 'DECIMAL(12,2)' }).type, 'Decimal');
  assert.match(prismaTypeFor({ type: 'MONEY(EGP)' }).comment, /VAZI MONEY\(EGP\)/);
  assert.match(prismaTypeFor({ type: 'GEO' }).comment, /no Prisma geo scalar/);
  assert.match(prismaTypeFor({ type: 'TIME' }).comment, /no Prisma scalar/);
});

test('generated schema from the live catalog, honestly labelled', async () => {
  const detail = await rest.database();
  const schema = generatePrismaSchema(detail);
  assert.match(schema, /@vazi\/prisma-adapter/);
  assert.match(schema, /`prisma migrate`/);
  assert.match(schema, /model Player \{/);
  assert.match(schema, /id\s+String @id/);
  assert.match(schema, /name\s+String @unique/);
  assert.match(schema, /score\s+BigInt\?/);
  assert.match(schema, /points\s+Decimal\?/);
  assert.match(schema, /balance\s+Decimal\?.*VAZI MONEY\(EGP\)/);
  assert.match(schema, /@@index\(\[score\]\) \/\/ VAZI index idx_players_score/);
  assert.match(schema, /@@map\("players"\)/);
  assert.match(schema, /active\s+Boolean\? @default\(true\)/);
  assert.match(schema, /league\s+String\? @default\("bronze"\)/);
  // Dynamic defaults stay server-side, never emitted as literals.
  assert.doesNotMatch(schema, /created\s+DateTime\? @default/);
});

test('CLI prints the schema from a live server', async () => {
  const { stdout } = await execFileAsync(process.execPath, [
    path.join(__dirname, '..', 'prisma.js'),
    '--port', String(httpPort),
    '--username', 'admin',
    '--password', ADMIN_PW,
  ]);
  assert.match(stdout, /model Player \{/);
});

test('prismaDefaultFor maps literal catalog defaults only', () => {
  assert.equal(prismaDefaultFor({ default: 42 }), '@default(42)');
  assert.equal(prismaDefaultFor({ default: 'a"b' }), '@default("a\\"b")');
  assert.equal(prismaDefaultFor({ default: { $type: 'decimal', value: '12.50' } }), '@default(12.50)');
  assert.equal(prismaDefaultFor({ default: { $type: 'uuid', value: 'x' } }), null);
  assert.equal(prismaDefaultFor({ default: null }), null);
  assert.equal(prismaDefaultFor({}), null);
});
