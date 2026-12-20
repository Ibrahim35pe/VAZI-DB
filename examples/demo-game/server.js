'use strict';
/**
 * صيّاد النجوم (Star Hunter) — Vazi DB demo game server (Phase E).
 *
 * Written the way an external game developer would write it: plain Node
 * http, the official TypeScript/Node SDK (@vazi/database, VZP/1) for
 * every read/write, and the REST API only for the schema-evolution
 * migration lifecycle (create/validate/plan/stage/activate).
 *
 * VAZI is the only database: players, scores, achievements and the
 * leaderboard live in vazi-server. Restarting this process — or
 * vazi-server itself — keeps the leaderboard.
 *
 * Schema story (the point of the demo):
 *   V1  players.score  BIGINT        (hundredths of a point: 1250)
 *   V2  players.points DECIMAL(12,2) (12.50) + league TEXT + level BIGINT
 *       via a verified transform decimal(score)/100 ⇄
 *       to_int_exact(points*100). Old (V1-pinned) clients keep reading
 *       and writing `score`; new clients read/write `points`+league.
 *
 * Env: VAZI_HOST/VAZI_PORT (7654)/VAZI_HTTP_PORT (7655)/VAZI_USER/
 *      VAZI_PASSWORD, GAME_PORT (8077), GAME_HOST (127.0.0.1).
 */
const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');

let sdk;
try {
  sdk = require('@vazi/database'); // after `npm install` (file:../../sdk/typescript)
} catch {
  sdk = require('../../sdk/typescript'); // zero-install fallback inside this repo
}
const { VaziClient, RestClient, decimal, uuid, rowsAsObjects } = sdk;

const VAZI = {
  host: process.env.VAZI_HOST || '127.0.0.1',
  port: Number(process.env.VAZI_PORT || 7654),
  httpPort: Number(process.env.VAZI_HTTP_PORT || 7655),
  username: process.env.VAZI_USER || 'admin',
  password: process.env.VAZI_PASSWORD || 'demo-game-password',
};
const GAME_PORT = Number(process.env.GAME_PORT || 8077);
const GAME_HOST = process.env.GAME_HOST || '127.0.0.1';

const LEAGUES = [
  { min: 5500, league: 'أسطوري', level: 5 },
  { min: 3500, league: 'بلاتيني', level: 4 },
  { min: 2000, league: 'ذهبي', level: 3 },
  { min: 1000, league: 'فضي', level: 2 },
  { min: 0, league: 'برونزي', level: 1 },
];
const leagueFor = (scoreHundredths) =>
  LEAGUES.find((l) => scoreHundredths >= l.min) || LEAGUES[LEAGUES.length - 1];

const ACHIEVEMENTS = {
  first_game: { title: 'أول صيد', desc: 'العب أول جولة' },
  sharp_eye: { title: 'عين صقر', desc: 'اصطد ١٢ نجمة في جولة واحدة' },
  golden_hunter: { title: 'صيّاد الذهبي', desc: 'اصطد ٣ نجوم ذهبية في جولة واحدة' },
  combo_master: { title: 'ملك الكومبو', desc: 'وصّل الكومبو إلى ×٣' },
  star_legend: { title: 'أسطورة النجوم', desc: 'حقّق ٢٠.٠٠ نقطة في جولة واحدة' },
};

const SEED_PLAYERS = [
  { name: 'سارة', score: 3425, games: 14 },
  { name: 'عمر', score: 2870, games: 11 },
  { name: 'ليان', score: 2140, games: 9 },
  { name: 'يوسف', score: 1560, games: 7 },
  { name: 'نور', score: 980, games: 5 },
];

let client = null; // head-revision VZP client (reconnected after evolution)
let shape = 'v1'; // 'v1' (score BIGINT) | 'v2' (points DECIMAL + league/level)
let v1Revision = null; // revision old clients pin to
let v2Revision = null;

async function connectHead() {
  if (client) { try { await client.close(); } catch { /* already gone */ } }
  client = await VaziClient.connect({
    host: VAZI.host, port: VAZI.port,
    username: VAZI.username, password: VAZI.password,
    clientName: 'demo-game',
  });
  return client;
}

function rest() {
  return new RestClient({
    host: VAZI.host, port: VAZI.httpPort,
    username: VAZI.username, password: VAZI.password,
  });
}

async function detectShape() {
  const tables = rowsAsObjects(await client.query('SHOW TABLES')).map((r) => r.table);
  if (!tables.includes('players')) return null;
  const columns = rowsAsObjects(await client.query('DESCRIBE players')).map((r) => r.column);
  return columns.includes('points') ? 'v2' : 'v1';
}

async function revisionInfo() {
  const schemas = await rest().schemas();
  const revisions = schemas.revisions || [];
  return {
    active: schemas.active_revision,
    max: revisions.reduce((m, r) => Math.max(m, r.revision), 0),
    revisions: revisions.map((r) => ({
      revision: r.revision, status: r.status, message: r.message,
    })),
  };
}

async function ensureSchema() {
  await connectHead();
  const existing = await detectShape();
  if (existing) {
    shape = existing;
    const info = await revisionInfo();
    if (shape === 'v2') {
      v2Revision = info.active;
      // The V1 shape is the revision right before the migration target;
      // find it from the migration record when available.
      try {
        const migrations = await rest().migrations();
        const ours = (migrations.migrations || [])
          .find((m) => m.id === 'game-score-points');
        if (ours) { v1Revision = ours.from_revision; v2Revision = ours.to_revision; }
      } catch { /* migrations list is best-effort for the dev panel */ }
    } else {
      v1Revision = info.active;
    }
    console.log(`[game] existing schema shape=${shape} revision=${info.active}`);
    return;
  }
  // Fresh database: three CREATE TABLEs = three schema revisions.
  // (Every DDL commits a revision; client.pinnedRevision tracks it.)
  await client.query(`CREATE TABLE players (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name TEXT NOT NULL UNIQUE,
    score BIGINT NOT NULL DEFAULT 0,
    games BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMP DEFAULT now())`);
  await client.query(`CREATE TABLE scores (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    player_id UUID NOT NULL,
    score BIGINT NOT NULL,
    hits BIGINT NOT NULL DEFAULT 0,
    golden BIGINT NOT NULL DEFAULT 0,
    max_combo BIGINT NOT NULL DEFAULT 0,
    played_at TIMESTAMP DEFAULT now())`);
  await client.query(`CREATE TABLE achievements (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    player_id UUID NOT NULL,
    code TEXT NOT NULL,
    unlocked_at TIMESTAMP DEFAULT now())`);
  shape = 'v1';
  v1Revision = client.pinnedRevision;
  console.log(`[game] created V1 schema at revision ${v1Revision}`);
  await seed();
}

async function seed() {
  const count = rowsAsObjects(await client.query('SELECT COUNT(*) AS n FROM players'))[0].n;
  if (count > 0) return;
  for (const seedPlayer of SEED_PLAYERS) {
    const inserted = rowsAsObjects(await client.query(
      'INSERT INTO players (name, score, games) VALUES (?, ?, ?) RETURNING id',
      [seedPlayer.name, seedPlayer.score, seedPlayer.games],
    ));
    await client.query(
      'INSERT INTO scores (player_id, score, hits, golden, max_combo) VALUES (?, ?, ?, ?, ?)',
      [uuid(inserted[0].id.value), seedPlayer.score, 14, 2, 2],
    );
  }
  console.log(`[game] seeded ${SEED_PLAYERS.length} demo players`);
}

function playerView(row) {
  // Normalise V1 (score int) and V2 (points decimal) rows to one API.
  const score = shape === 'v2'
    ? Math.round(Number(row.points.value) * 100)
    : Number(row.score);
  const derived = leagueFor(score);
  return {
    id: row.id.value || row.id,
    name: row.name,
    score, // hundredths of a point, always
    points: (score / 100).toFixed(2),
    games: Number(row.games),
    league: shape === 'v2' && row.league ? row.league : derived.league,
    level: shape === 'v2' && row.level != null ? Number(row.level) : derived.level,
  };
}

async function getPlayerById(id) {
  const cols = shape === 'v2'
    ? 'id, name, points, league, level, games'
    : 'id, name, score, games';
  const rows = rowsAsObjects(await client.query(
    `SELECT ${cols} FROM players WHERE id = ?`, [uuid(id)],
  ));
  return rows.length ? playerView(rows[0]) : null;
}

async function playerAchievements(id) {
  const rows = rowsAsObjects(await client.query(
    'SELECT code FROM achievements WHERE player_id = ?', [uuid(id)],
  ));
  const unlocked = new Set(rows.map((r) => r.code));
  return Object.entries(ACHIEVEMENTS).map(([code, meta]) => ({
    code, ...meta, unlocked: unlocked.has(code),
  }));
}

async function leaderboard(view) {
  // view=v1 reads through a client pinned to the old revision, exactly
  // like last month's shipped game build would. view=v2 (or head before
  // evolution) reads the current shape. RANK() is a real window function.
  if (view === 'v1' && shape === 'v2' && v1Revision) {
    const old = await VaziClient.connect({
      host: VAZI.host, port: VAZI.port,
      username: VAZI.username, password: VAZI.password,
      schemaRevision: v1Revision, clientName: 'demo-game-old-build',
    });
    try {
      const rows = rowsAsObjects(await old.query(
        `SELECT name, score, games, RANK() OVER (ORDER BY score DESC) AS rnk
         FROM players ORDER BY score DESC, name LIMIT 20`,
      ));
      return {
        view: 'v1', revision: v1Revision,
        rows: rows.map((r) => ({
          rank: r.rnk, name: r.name, score: r.score,
          points: (r.score / 100).toFixed(2), games: r.games,
        })),
      };
    } finally {
      await old.close();
    }
  }
  if (shape === 'v2') {
    const rows = rowsAsObjects(await client.query(
      `SELECT name, points, league, level, games,
              RANK() OVER (ORDER BY points DESC) AS rnk
       FROM players ORDER BY points DESC, name LIMIT 20`,
    ));
    return {
      view: 'v2', revision: v2Revision,
      rows: rows.map((r) => ({
        rank: r.rnk, name: r.name,
        score: Math.round(Number(r.points.value) * 100),
        points: Number(r.points.value).toFixed(2),
        league: r.league, level: r.level, games: r.games,
      })),
    };
  }
  const rows = rowsAsObjects(await client.query(
    `SELECT name, score, games, RANK() OVER (ORDER BY score DESC) AS rnk
     FROM players ORDER BY score DESC, name LIMIT 20`,
  ));
  return {
    view: 'v1', revision: v1Revision,
    rows: rows.map((r) => ({
      rank: r.rnk, name: r.name, score: r.score,
      points: (r.score / 100).toFixed(2), games: r.games,
      league: leagueFor(r.score).league, level: leagueFor(r.score).level,
    })),
  };
}

async function registerPlayer(name) {
  const clean = String(name || '').trim().slice(0, 24);
  if (!clean) throw httpError(400, 'اكتب اسمك الأول');
  const cols = shape === 'v2'
    ? 'id, name, points, league, level, games'
    : 'id, name, score, games';
  const existing = rowsAsObjects(await client.query(
    `SELECT ${cols} FROM players WHERE name = ?`, [clean],
  ));
  if (existing.length) return { player: playerView(existing[0]), created: false };
  try {
    const inserted = shape === 'v2'
      ? rowsAsObjects(await client.query(
        'INSERT INTO players (name, points, league, level, games) VALUES (?, ?, ?, ?, 0) RETURNING id',
        [clean, decimal('0.00'), 'برونزي', 1],
      ))
      : rowsAsObjects(await client.query(
        'INSERT INTO players (name, score, games) VALUES (?, 0, 0) RETURNING id',
        [clean],
      ));
    return { player: await getPlayerById(inserted[0].id.value), created: true };
  } catch (err) {
    if (err.code === 4001) { // unique-name race: load the winner
      const rows = rowsAsObjects(await client.query(
        `SELECT ${cols} FROM players WHERE name = ?`, [clean],
      ));
      if (rows.length) return { player: playerView(rows[0]), created: false };
    }
    throw err;
  }
}

async function submitScore(body) {
  const playerId = String(body.playerId || '');
  const score = Math.trunc(Number(body.score));
  const hits = Math.trunc(Number(body.hits) || 0);
  const golden = Math.trunc(Number(body.golden) || 0);
  const maxCombo = Math.trunc(Number(body.maxCombo) || 0);
  if (!/^[0-9a-f-]{36}$/i.test(playerId)) throw httpError(400, 'لاعب غير معروف');
  if (!Number.isFinite(score) || score < 0 || score > 20000) {
    throw httpError(400, 'نتيجة غير منطقية');
  }
  const player = await getPlayerById(playerId);
  if (!player) throw httpError(404, 'اللاعب مش موجود');
  const best = Math.max(player.score, score);
  const { league, level } = leagueFor(best);
  const earned = [];
  if (player.games === 0) earned.push('first_game');
  if (hits >= 12) earned.push('sharp_eye');
  if (golden >= 3) earned.push('golden_hunter');
  if (maxCombo >= 3) earned.push('combo_master');
  if (score >= 2000) earned.push('star_legend');

  const unlockedNow = [];
  await client.transaction(async (tx) => {
    await tx.query(
      'INSERT INTO scores (player_id, score, hits, golden, max_combo) VALUES (?, ?, ?, ?, ?)',
      [uuid(playerId), score, hits, golden, maxCombo],
    );
    // No CASE/GREATEST in VAZI SQL yet, so best-score is read-modify-
    // write inside the transaction (noted in DEVELOPER_FRICTION.md).
    if (shape === 'v2') {
      await tx.query(
        'UPDATE players SET points = ?, league = ?, level = ?, games = games + 1 WHERE id = ?',
        [decimal((best / 100).toFixed(2)), league, level, uuid(playerId)],
      );
    } else {
      await tx.query(
        'UPDATE players SET score = ?, games = games + 1 WHERE id = ?',
        [best, uuid(playerId)],
      );
    }
    for (const code of earned) {
      const already = rowsAsObjects(await tx.query(
        'SELECT code FROM achievements WHERE player_id = ? AND code = ?',
        [uuid(playerId), code],
      ));
      if (!already.length) {
        await tx.query(
          'INSERT INTO achievements (player_id, code) VALUES (?, ?)',
          [uuid(playerId), code],
        );
        unlockedNow.push({ code, ...ACHIEVEMENTS[code] });
      }
    }
  });
  const updated = await getPlayerById(playerId);
  const board = await leaderboard(shape === 'v2' ? 'v2' : 'v1');
  const rankRow = board.rows.find((r) => r.name === updated.name);
  return {
    player: updated,
    submitted: score,
    isBest: score >= player.score && score > 0,
    rank: rankRow ? rankRow.rank : null,
    unlockedNow,
    achievements: await playerAchievements(playerId),
    leaderboard: board,
  };
}

function migrationManifest(fromRevision, toRevision) {
  // NOTE the league default: a plain YAML string. Writing
  // default: "'برونزي'" (SQL-style quotes inside) stores the quotes as
  // part of the value — see docs/DEVELOPER_FRICTION.md.
  return `
id: game-score-points
description: players.score BIGINT (hundredths) to points DECIMAL(12,2) plus league and level
from_revision: ${fromRevision}
to_revision: ${toRevision}
operations:
  - type: type-change
    table: players
    field: score
    new_name: points
    new_type: DECIMAL(12,2)
    transformation:
      forward: "decimal(score) / 100"
      inverse: "to_int_exact(points * 100)"
  - type: add
    table: players
    field: league
    new_type: TEXT
    default: "برونزي"
  - type: add
    table: players
    field: level
    new_type: BIGINT
    default: "1"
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
}

async function evolveSchema() {
  if (shape === 'v2') {
    return { alreadyEvolved: true, shape, v1Revision, v2Revision };
  }
  const before = await leaderboard('v1');
  const info = await revisionInfo();
  const fromRevision = info.active;
  const toRevision = info.max + 1; // staging creates exactly this revision
  const manifest = migrationManifest(fromRevision, toRevision);
  const api = rest();
  const steps = [];
  for (const [label, pathName, payload] of [
    ['create', '/v1/migrations', { manifest }],
    ['validate', '/v1/migrations/validate', { id: 'game-score-points' }],
    ['plan', '/v1/migrations/plan', { id: 'game-score-points' }],
    ['stage', '/v1/migrations/stage', { id: 'game-score-points' }],
    ['activate', '/v1/migrations/activate', { id: 'game-score-points' }],
  ]) {
    const result = await api.request('POST', pathName, payload);
    steps.push({
      step: label,
      state: result.migration ? result.migration.state : undefined,
      lines: result.lines || undefined,
      validation: result.migration ? result.migration.validation : undefined,
    });
    if (result.migration && result.migration.validation
      && !result.migration.validation.ok) {
      throw httpError(409, `migration validation failed: ${
        result.migration.validation.errors.join('; ')}`);
    }
  }
  v1Revision = fromRevision;
  v2Revision = toRevision;
  shape = 'v2';
  await connectHead(); // new head client sees points/league/level
  // Existing players got the column defaults (برونزي/1); recompute the
  // real league from their (transformed) best score.
  const players = rowsAsObjects(await client.query('SELECT id, points FROM players'));
  for (const row of players) {
    const { league, level } = leagueFor(Math.round(Number(row.points.value) * 100));
    await client.query(
      'UPDATE players SET league = ?, level = ? WHERE id = ?',
      [league, level, uuid(row.id.value)],
    );
  }
  const afterV2 = await leaderboard('v2');
  const afterV1 = await leaderboard('v1');
  console.log(`[game] evolved schema rev ${fromRevision} -> ${toRevision}`);
  return {
    alreadyEvolved: false, shape, v1Revision, v2Revision,
    manifest, steps, before, afterV2, afterV1,
  };
}

async function oldClientWrite(body) {
  // Simulate last month's shipped build: pinned to the V1 revision, it
  // only knows `score BIGINT`. Its write must appear, transformed, in
  // the V2 leaderboard — and vice versa.
  if (shape !== 'v2' || !v1Revision) {
    throw httpError(409, 'طوّر المخطط الأول عشان تجرّب العميل القديم');
  }
  const name = String(body.name || 'سارة').trim();
  const score = Math.trunc(Number(body.score) || 4321);
  if (score < 0 || score > 20000) throw httpError(400, 'نتيجة غير منطقية');
  const old = await VaziClient.connect({
    host: VAZI.host, port: VAZI.port,
    username: VAZI.username, password: VAZI.password,
    schemaRevision: v1Revision, clientName: 'demo-game-old-build',
  });
  try {
    const updated = await old.query(
      'UPDATE players SET score = ? WHERE name = ?', [score, name],
    );
    if (!updated.rowsAffected) throw httpError(404, `مفيش لاعب اسمه ${name}`);
    const v1Rows = rowsAsObjects(await old.query(
      'SELECT name, score FROM players WHERE name = ?', [name],
    ));
    const v2Rows = rowsAsObjects(await client.query(
      'SELECT name, points, league, level FROM players WHERE name = ?', [name],
    ));
    // The old build cannot maintain league/level; the new server fixes
    // them up from the transformed value (documented friction).
    const { league, level } = leagueFor(score);
    await client.query(
      'UPDATE players SET league = ?, level = ? WHERE name = ?',
      [league, level, name],
    );
    return {
      wroteAs: `V1 client pinned to revision ${v1Revision}: UPDATE players SET score = ${score}`,
      v1Sees: v1Rows[0],
      v2Sees: {
        name: v2Rows[0].name,
        points: v2Rows[0].points.value,
        league, level,
      },
      leaderboardV1: await leaderboard('v1'),
      leaderboardV2: await leaderboard('v2'),
    };
  } finally {
    await old.close();
  }
}

function httpError(status, message) {
  const err = new Error(message);
  err.status = status;
  return err;
}

function sendJson(res, status, value) {
  const body = JSON.stringify(value);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
  });
  res.end(body);
}

async function readJson(req) {
  const chunks = [];
  for await (const chunk of req) chunks.push(chunk);
  if (!chunks.length) return {};
  return JSON.parse(Buffer.concat(chunks).toString('utf8'));
}

const INDEX_HTML = fs.readFileSync(path.join(__dirname, 'public', 'index.html'));

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  try {
    if (req.method === 'GET' && (url.pathname === '/' || url.pathname === '/index.html')) {
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
      res.end(INDEX_HTML);
      return;
    }
    if (req.method === 'GET' && url.pathname === '/api/health') {
      sendJson(res, 200, {
        ok: true, shape, v1Revision, v2Revision,
        vaziRevision: client ? client.pinnedRevision : null,
      });
      return;
    }
    if (req.method === 'GET' && url.pathname === '/api/schema') {
      sendJson(res, 200, {
        shape, v1Revision, v2Revision, ...(await revisionInfo()),
      });
      return;
    }
    if (req.method === 'GET' && url.pathname === '/api/leaderboard') {
      sendJson(res, 200, await leaderboard(url.searchParams.get('view') || 'head'));
      return;
    }
    if (req.method === 'POST' && url.pathname === '/api/players') {
      const { player, created } = await registerPlayer((await readJson(req)).name);
      sendJson(res, created ? 201 : 200, {
        player, created, achievements: await playerAchievements(player.id),
      });
      return;
    }
    const playerMatch = url.pathname.match(/^\/api\/players\/([0-9a-f-]{36})$/i);
    if (req.method === 'GET' && playerMatch) {
      const player = await getPlayerById(playerMatch[1]);
      if (!player) throw httpError(404, 'اللاعب مش موجود');
      sendJson(res, 200, { player, achievements: await playerAchievements(player.id) });
      return;
    }
    if (req.method === 'POST' && url.pathname === '/api/scores') {
      sendJson(res, 200, await submitScore(await readJson(req)));
      return;
    }
    if (req.method === 'POST' && url.pathname === '/api/dev/evolve') {
      sendJson(res, 200, await evolveSchema());
      return;
    }
    if (req.method === 'POST' && url.pathname === '/api/dev/old-client-write') {
      sendJson(res, 200, await oldClientWrite(await readJson(req)));
      return;
    }
    sendJson(res, 404, { error: 'not found' });
  } catch (err) {
    console.error('[game] request failed:', err.message);
    sendJson(res, err.status || 500, { error: err.message, code: err.code || null });
  }
});

async function main() {
  await ensureSchema();
  server.listen(GAME_PORT, GAME_HOST, () => {
    console.log(`[game] صيّاد النجوم at http://${GAME_HOST}:${GAME_PORT}/ `
      + `(VAZI ${VAZI.host}:${VAZI.port}, shape=${shape}, `
      + `v1Revision=${v1Revision}, v2Revision=${v2Revision})`);
  });
}

if (require.main === module) {
  main().catch((err) => {
    console.error('[game] failed to start:', err.message);
    console.error('[game] is vazi-server running? See examples/demo-game/README.md '
      + '(one command: bash examples/demo-game/run.sh)');
    process.exit(1);
  });
}

module.exports = { leagueFor, migrationManifest };
