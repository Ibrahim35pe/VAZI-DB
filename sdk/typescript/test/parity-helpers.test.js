'use strict';
/** SDK parity helpers (friction items 5 + 12, client-side timeout):
 * unit tests plus live nextRevision/createAppUser/timeout checks. */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const fs = require('node:fs');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');
const {
  VaziClient, RestClient, VaziTimeoutError,
  nextRevisionFromSchemas, appUserGrantStatements,
} = require('../index.js');

const ROOT = path.join(__dirname, '..', '..', '..');
const SERVER = process.env.VAZI_SERVER_BIN || path.join(ROOT, 'target', 'debug', 'vazi-server');
const ADMIN_PW = 'parity-helpers-admin-pw';

let dir;
let port;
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
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'vazi-parity-'));
  port = await freePort();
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
  await rest.query('CREATE TABLE players (id BIGINT PRIMARY KEY, name TEXT)');
  await rest.query('CREATE TABLE secrets (id BIGINT PRIMARY KEY, note TEXT)');
});

after(() => { if (serverProc) serverProc.kill(); });

test('nextRevisionFromSchemas is max+1, not active+1', () => {
  assert.equal(nextRevisionFromSchemas({ active_revision: 2, revisions: [{ revision: 1 }, { revision: 5 }] }), 6);
  assert.equal(nextRevisionFromSchemas({ active_revision: null, revisions: [] }), 1);
  assert.equal(nextRevisionFromSchemas({}), 1);
});

test('appUserGrantStatements validates identifiers and privileges', () => {
  assert.deepEqual(
    appUserGrantStatements({
      username: 'game_app',
      grants: [
        { table: 'players', privileges: ['select', 'insert'] },
        { table: 'secrets', privileges: ['SELECT'], columns: ['id'] },
        { table: '*', privileges: ['SELECT'] },
      ],
    }),
    [
      'GRANT SELECT, INSERT ON players TO game_app',
      'GRANT SELECT (id) ON secrets TO game_app',
      'GRANT SELECT ON ALL TABLES TO game_app',
    ],
  );
  assert.throws(
    () => appUserGrantStatements({ username: 'x; DROP TABLE players', grants: [] }),
    /invalid username/,
  );
  assert.throws(
    () => appUserGrantStatements({ username: 'app', grants: [{ table: 'players', privileges: ['DROP'] }] }),
    /invalid privileges/,
  );
});

test('live: nextRevision tracks DDL revisions', async () => {
  const beforeRevision = await rest.nextRevision();
  await rest.query('CREATE TABLE extra (id BIGINT PRIMARY KEY)');
  assert.equal(await rest.nextRevision(), beforeRevision + 1);
  const schemas = await rest.schemas();
  assert.equal(beforeRevision, nextRevisionFromSchemas({
    ...schemas,
    revisions: schemas.revisions.slice(0, -1),
    active_revision: schemas.active_revision - 1,
  }));
});

test('live: createAppUser makes a least-privilege user', async () => {
  const created = await rest.createAppUser({
    username: 'game_app',
    password: 'game-app-pw',
    role: 'readwrite',
    grants: [{ table: 'players', privileges: ['SELECT', 'INSERT', 'UPDATE'] }],
  });
  assert.deepEqual(created.grantStatements, ['GRANT SELECT, INSERT, UPDATE ON players TO game_app']);

  const app = new RestClient({ port: httpPort, username: 'game_app', password: 'game-app-pw' });
  await app.query("INSERT INTO players VALUES (1, 'سارة')");
  const rows = await app.query('SELECT name FROM players');
  assert.equal(rows.rows[0][0], 'سارة');
  await assert.rejects(app.query('SELECT note FROM secrets'), /permission denied/);
  await assert.rejects(app.query('DELETE FROM players'), /permission denied/);
  await assert.rejects(app.query('CREATE TABLE nope (id BIGINT)'), /permission|admin|role/i);
});

test('live: createAppUser cleans up the user when a grant fails', async () => {
  await assert.rejects(rest.createAppUser({
    username: 'broken_app',
    password: 'broken-pw',
    grants: [{ table: 'no_such_table', privileges: ['SELECT'] }],
  }));
  const users = await rest.request('GET', '/v1/admin/users');
  const names = (users.users || users).map((u) => u.username || u);
  assert.ok(!names.includes('broken_app'), `broken_app should be deleted, got ${names}`);
});

test('live: client-side timeout is labelled and discards the connection', async () => {
  const client = await VaziClient.connect({ port, username: 'admin', password: ADMIN_PW });
  // 1ms is not enough for a round trip that also has to be scheduled;
  // use an already-aborted signal for determinism instead.
  const controller = new AbortController();
  controller.abort();
  await assert.rejects(
    client.query('SELECT name FROM players', [], { signal: controller.signal }),
    (err) => err instanceof VaziTimeoutError && err.clientSide === true
      && /no statement cancellation/.test(err.message),
  );
  assert.equal(client.closed, true);

  // REST timeout against a dead port with a tiny budget also labels.
  const slow = new RestClient({ port: httpPort, username: 'admin', password: ADMIN_PW, timeoutMs: 1 });
  await assert.rejects(
    slow.query('SELECT name FROM players'),
    (err) => err instanceof VaziTimeoutError || /timeout|ECONNRESET|socket/i.test(err.message),
  );
});
