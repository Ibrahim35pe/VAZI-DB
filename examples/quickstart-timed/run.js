'use strict';
/**
 * Timed quickstart in a FRESH temp directory: the exact path a new
 * developer takes, with wall-clock time per step so regressions in
 * time-to-first-query are visible.
 *
 *   node examples/quickstart-timed/run.js
 *   VAZI_SERVER_BIN=/path/to/vazi-server node examples/quickstart-timed/run.js
 *   KEEP_DATA=1 node examples/quickstart-timed/run.js   # keep temp dir
 *
 * Steps: start server (fresh data dir) -> health -> CREATE TABLE ->
 * INSERT/SELECT via SDK rowsAsObjects -> least-privilege app user ->
 * nextRevision() for a migration manifest -> GraphQL query generated
 * from the catalog. Exits non-zero on the first failed step.
 */
const { spawn } = require('node:child_process');
const fs = require('node:fs');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');

const ROOT = path.join(__dirname, '..', '..');
const SERVER = process.env.VAZI_SERVER_BIN
  || path.join(ROOT, 'target', 'debug', 'vazi-server');
const ADMIN_PW = 'quickstart-admin-pw';
const { VaziClient, RestClient, rowsAsObjects } = require(
  path.join(ROOT, 'sdk', 'typescript', 'index.js'),
);
const { executeGraphQL } = require(
  path.join(ROOT, 'integrations', 'typescript', 'graphql.js'),
);

function freePort() {
  return new Promise((resolve) => {
    const s = net.createServer();
    s.listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => resolve(p)); });
  });
}

async function main() {
  if (!fs.existsSync(SERVER)) {
    console.error(`vazi-server binary not found at ${SERVER}`);
    console.error('Build it (cargo build) or set VAZI_SERVER_BIN.');
    process.exit(2);
  }
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'vazi-quickstart-'));
  const port = await freePort();
  const httpPort = await freePort();
  const steps = [];
  const step = async (name, fn) => {
    const started = process.hrtime.bigint();
    const result = await fn();
    const ms = Number(process.hrtime.bigint() - started) / 1e6;
    steps.push({ name, ms });
    console.log(`  ${name.padEnd(46)} ${ms.toFixed(1).padStart(8)} ms`);
    return result;
  };

  console.log(`VAZI quickstart (fresh dir: ${dir})`);
  const totalStarted = process.hrtime.bigint();
  const serverProc = spawn(SERVER, [
    '--data-dir', path.join(dir, 'db'),
    '--port', String(port),
    '--http-port', String(httpPort),
  ], {
    env: {
      ...process.env,
      VAZI_PBKDF2_ITERATIONS: '1000',
      VAZI_ADMIN_PASSWORD: ADMIN_PW,
    },
    stdio: ['ignore', 'ignore', 'pipe'],
  });
  let serverLog = '';
  serverProc.stderr.on('data', (chunk) => { serverLog += chunk; });

  try {
    const rest = new RestClient({ port: httpPort, username: 'admin', password: ADMIN_PW });
    await step('start server + GET /v1/health', async () => {
      for (let i = 0; i < 100; i++) {
        try { return await rest.health(); } catch {
          await new Promise((r) => setTimeout(r, 50));
        }
      }
      throw new Error(`server did not come up:\n${serverLog}`);
    });

    const client = await step('VZP connect (admin)', () => VaziClient.connect({
      port, username: 'admin', password: ADMIN_PW,
    }));

    await step('CREATE TABLE players', () => client.query(`CREATE TABLE players (
      id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
      name TEXT NOT NULL UNIQUE,
      score BIGINT)`));

    const rows = await step('INSERT + SELECT (rowsAsObjects)', async () => {
      await client.query(
        'INSERT INTO players (name, score) VALUES (?, ?), (?, ?)',
        ['سارة', 1250, 'عمر', 980],
      );
      return rowsAsObjects(await client.query(
        'SELECT name, score FROM players ORDER BY score DESC',
      ));
    });
    if (rows.length !== 2 || rows[0].name !== 'سارة' || rows[0].score !== 1250) {
      throw new Error(`unexpected rows: ${JSON.stringify(rows)}`);
    }

    await step('createAppUser (least privilege) + denial check', async () => {
      await rest.createAppUser({
        username: 'game_app',
        password: 'game-app-pw',
        role: 'readwrite',
        grants: [{ table: 'players', privileges: ['SELECT', 'INSERT', 'UPDATE'] }],
      });
      const app = new RestClient({ port: httpPort, username: 'game_app', password: 'game-app-pw' });
      const visible = await app.query('SELECT COUNT(*) AS n FROM players');
      if (visible.rows[0][0] !== 2) throw new Error('app user cannot read players');
      let denied = false;
      try { await app.query('DELETE FROM players'); } catch { denied = true; }
      if (!denied) throw new Error('app user DELETE was not denied');
    });

    const nextRevision = await step('nextRevision() for migration manifest',
      () => rest.nextRevision());
    console.log(`    -> to_revision for the next migration: ${nextRevision}`);

    const graphql = await step('GraphQL query (schema from catalog)', () => executeGraphQL({
      rest,
      query: '{ players(orderBy: "score", orderDirection: DESC) { name score } }',
    }));
    if (graphql.errors || graphql.data.players[0].name !== 'سارة') {
      throw new Error(`unexpected GraphQL result: ${JSON.stringify(graphql)}`);
    }

    await client.close();
  } finally {
    serverProc.kill();
    if (process.env.KEEP_DATA) {
      console.log(`kept fresh data dir: ${dir}`);
    } else {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  }

  const totalMs = Number(process.hrtime.bigint() - totalStarted) / 1e6;
  console.log(`  ${'TOTAL'.padEnd(46)} ${totalMs.toFixed(1).padStart(8)} ms`);
  console.log('quickstart PASS');
}

main().catch((err) => {
  console.error(`quickstart FAIL: ${err.message}`);
  process.exit(1);
});
