'use strict';
/**
 * End-to-end verification for the demo game (Phase E), the way an
 * external developer would test it:
 *   fresh vazi-server data dir -> game server -> register player ->
 *   submit score -> leaderboard (RANK) -> live schema evolution
 *   V1 score BIGINT -> V2 points DECIMAL + league/level -> old V1
 *   client writes -> both views agree -> restart BOTH servers ->
 *   leaderboard persists -> headless-Chrome screenshots.
 *
 * Usage: node examples/demo-game/verify.js [--evidence] [--keep]
 *   --evidence  write screenshots + RESULT.md to docs/evidence/phase-e-game/
 * Env: VAZI_BIN (default target/debug/vazi), CHROME_BIN.
 */
const { spawn, execFileSync } = require('node:child_process');
const fs = require('node:fs');
const net = require('node:net');
const path = require('node:path');

const ROOT = path.join(__dirname, '..', '..');
const VAZI_BIN = process.env.VAZI_BIN || path.join(ROOT, 'target', 'debug', 'vazi');
const PASSWORD = 'demo-game-verify-password';
const EVIDENCE = process.argv.includes('--evidence');
const KEEP = process.argv.includes('--keep');
const OUT_DIR = EVIDENCE
  ? path.join(ROOT, 'docs', 'evidence', 'phase-e-game')
  : fs.mkdtempSync(path.join(ROOT, 'target', 'test-tmp', 'demo-game-shots-'));

const checks = [];
function check(name, condition, detail = '') {
  checks.push({ name, ok: !!condition, detail });
  console.log(`${condition ? 'PASS' : 'FAIL'}: ${name}${detail ? ` — ${detail}` : ''}`);
  if (!condition) throw new Error(`check failed: ${name} ${detail}`);
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function freePort() {
  return new Promise((resolve) => {
    const s = net.createServer();
    s.listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => resolve(p)); });
  });
}

async function waitFor(url, what, timeoutMs = 20000) {
  const deadline = Date.now() + timeoutMs;
  let lastError;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(url);
      if (res.ok) return res.json();
    } catch (err) { lastError = err; }
    await sleep(200);
  }
  throw new Error(`timed out waiting for ${what}: ${lastError && lastError.message}`);
}

async function api(base, method, pathName, body) {
  const res = await fetch(base + pathName, {
    method,
    headers: { 'content-type': 'application/json' },
    body: body ? JSON.stringify(body) : undefined,
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(`${method} ${pathName} -> ${res.status}: ${data.error || ''}`);
  return data;
}

function findChrome() {
  if (process.env.CHROME_BIN) return process.env.CHROME_BIN;
  const cache = path.join(process.env.HOME || '', '.cache', 'puppeteer', 'chrome');
  try {
    for (const version of fs.readdirSync(cache).sort().reverse()) {
      const candidate = path.join(cache, version, 'chrome-linux64', 'chrome');
      if (fs.existsSync(candidate)) return candidate;
    }
  } catch { /* no puppeteer cache */ }
  return null;
}

/** Minimal CDP driver over Node's global WebSocket (no dependencies). */
async function screenshotGame(gameBase) {
  const chrome = findChrome();
  if (!chrome) {
    console.log('SKIP: no Chrome found (set CHROME_BIN) — screenshots not taken');
    return [];
  }
  const version = execFileSync(chrome, ['--version'], { encoding: 'utf8' }).trim();
  console.log(`chrome: ${version}`);
  const profile = fs.mkdtempSync(path.join(ROOT, 'target', 'test-tmp', 'demo-game-chrome-'));
  const proc = spawn(chrome, [
    '--headless=new', '--disable-gpu', '--no-sandbox',
    '--remote-debugging-port=0', '--window-size=1280,1000',
    `--user-data-dir=${profile}`, 'about:blank',
  ], { stdio: ['ignore', 'pipe', 'pipe'] });
  try {
    const wsUrl = await new Promise((resolve, reject) => {
      let buffer = '';
      proc.stderr.on('data', (chunk) => {
        buffer += chunk;
        const match = buffer.match(/DevTools listening on (ws:\/\/\S+)/);
        if (match) resolve(match[1]);
      });
      proc.on('exit', () => reject(new Error('chrome exited early: ' + buffer.slice(-300))));
      setTimeout(() => reject(new Error('chrome DevTools endpoint timeout')), 15000);
    });
    const ws = new WebSocket(wsUrl);
    await new Promise((resolve, reject) => {
      ws.onopen = resolve;
      ws.onerror = reject;
    });
    let nextId = 0;
    const pending = new Map();
    ws.onmessage = (event) => {
      const msg = JSON.parse(event.data);
      if (msg.id && pending.has(msg.id)) {
        const { resolve, reject } = pending.get(msg.id);
        pending.delete(msg.id);
        if (msg.error) reject(new Error(JSON.stringify(msg.error)));
        else resolve(msg.result);
      }
    };
    const call = (method, params = {}, sessionId) => new Promise((resolve, reject) => {
      const id = ++nextId;
      pending.set(id, { resolve, reject });
      ws.send(JSON.stringify({ id, method, params, sessionId }));
    });
    const { targetId } = await call('Target.createTarget', { url: 'about:blank' });
    const { sessionId } = await call('Target.attachToTarget', { targetId, flatten: true });
    const page = (method, params) => call(method, params, sessionId);
    const evaluate = async (expression) => {
      const result = await page('Runtime.evaluate', {
        expression, awaitPromise: true, returnByValue: true,
      });
      if (result.exceptionDetails) {
        throw new Error('page JS error: '
          + (result.exceptionDetails.exception || {}).description);
      }
      return result.result.value;
    };
    const waitPage = async (expression, what) => {
      const deadline = Date.now() + 15000;
      while (Date.now() < deadline) {
        if (await evaluate(expression)) return;
        await sleep(200);
      }
      throw new Error(`timed out waiting for ${what}`);
    };
    const shoot = async (file) => {
      const shot = await page('Page.captureScreenshot', { format: 'png' });
      const target = path.join(OUT_DIR, file);
      fs.writeFileSync(target, Buffer.from(shot.data, 'base64'));
      console.log(`screenshot: ${target} (${fs.statSync(target).size} bytes)`);
      return target;
    };

    await page('Page.enable');
    await page('Runtime.enable');
    await page('Page.navigate', { url: gameBase + '/' });
    await waitPage('window.__gameReady === true', 'game page ready');
    check('browser: game page loads, leaderboard rendered from VAZI',
      await evaluate("document.getElementById('boardBody').textContent.includes('سارة')"));
    await evaluate("document.getElementById('nameInput').value = 'إبراهيم';"
      + "document.getElementById('joinBtn').click()");
    await waitPage("document.getElementById('playerInfo').textContent.includes('إبراهيم')",
      'player joined in browser');
    await evaluate("document.getElementById('startBtn').click()");
    await waitPage("document.querySelectorAll('.target').length >= 2", 'stars spawned');
    await sleep(1400); // let a few stars accumulate for the shot
    const shots = [await shoot('game.png')];
    check('browser: game is playable (targets on arena)',
      await evaluate("document.querySelectorAll('.target').length >= 1"));
    await evaluate("document.getElementById('viewV1').click()");
    await sleep(700);
    shots.push(await shoot('leaderboard-v1-view.png'));
    check('browser: V1 leaderboard view renders old-shape scores',
      await evaluate("document.getElementById('boardMeta').textContent.includes('score BIGINT')"));
    ws.close();
    return shots;
  } finally {
    proc.kill('SIGTERM');
    await sleep(300);
    fs.rmSync(profile, { recursive: true, force: true });
  }
}

async function main() {
  fs.mkdirSync(path.join(ROOT, 'target', 'test-tmp'), { recursive: true });
  fs.mkdirSync(OUT_DIR, { recursive: true });
  const dataDir = fs.mkdtempSync(path.join(ROOT, 'target', 'test-tmp', 'demo-game-data-'));
  const vaziPort = await freePort();
  const vaziHttpPort = await freePort();
  const gamePort = await freePort();
  const gameBase = `http://127.0.0.1:${gamePort}`;
  const env = {
    ...process.env,
    VAZI_ADMIN_PASSWORD: PASSWORD,
    VAZI_PASSWORD: PASSWORD,
    VAZI_PORT: String(vaziPort),
    VAZI_HTTP_PORT: String(vaziHttpPort),
    GAME_PORT: String(gamePort),
  };
  let gameProc = null;
  const startVazi = () => execFileSync(VAZI_BIN, [
    'server', 'start', '--data-dir', dataDir,
    '--port', String(vaziPort), '--http-port', String(vaziHttpPort), '--detach',
  ], { env, encoding: 'utf8' });
  const stopVazi = () => {
    try {
      execFileSync(VAZI_BIN, ['server', 'stop', '--data-dir', dataDir],
        { env, encoding: 'utf8' });
    } catch { /* already stopped */ }
  };
  const startGame = async () => {
    gameProc = spawn(process.execPath, [path.join(__dirname, 'server.js')],
      { env, stdio: ['ignore', 'pipe', 'pipe'] });
    gameProc.stdout.on('data', (d) => process.stdout.write(`[game-server] ${d}`));
    gameProc.stderr.on('data', (d) => process.stderr.write(`[game-server] ${d}`));
    return waitFor(`${gameBase}/api/health`, 'game server');
  };
  const stopGame = async () => {
    if (gameProc) { gameProc.kill('SIGTERM'); await sleep(300); gameProc = null; }
  };

  try {
    console.log(`data dir: ${dataDir}`);
    console.log(startVazi().trim());
    await waitFor(`http://127.0.0.1:${vaziHttpPort}/v1/health`, 'vazi-server');

    const health = await startGame();
    check('game server starts on V1 schema', health.shape === 'v1',
      `revision ${health.v1Revision}`);

    const seeded = await api(gameBase, 'GET', '/api/leaderboard');
    check('seeded leaderboard from VAZI (RANK window function)',
      seeded.rows.length === 5 && seeded.rows[0].name === 'سارة'
      && seeded.rows[0].score === 3425 && seeded.rows[0].rank === 1,
      JSON.stringify(seeded.rows[0]));

    const joined = await api(gameBase, 'POST', '/api/players', { name: 'إبراهيم' });
    check('register player', joined.created && joined.player.score === 0);
    const playerId = joined.player.id;

    const submitted = await api(gameBase, 'POST', '/api/scores', {
      playerId, score: 2600, hits: 14, golden: 3, maxCombo: 3,
    });
    check('submit score updates best + games + rank',
      submitted.player.score === 2600 && submitted.player.games === 1
      && submitted.rank === 3, `rank=${submitted.rank}`);
    check('achievements unlocked and stored',
      submitted.unlockedNow.length >= 4,
      submitted.unlockedNow.map((a) => a.code).join(','));

    const evolved = await api(gameBase, 'POST', '/api/dev/evolve', {});
    check('live schema evolution V1 -> V2',
      !evolved.alreadyEvolved && evolved.v2Revision === evolved.v1Revision + 1,
      `rev ${evolved.v1Revision} -> ${evolved.v2Revision}`);
    const beforeTop = evolved.before.rows[0];
    const afterTop = evolved.afterV2.rows[0];
    check('leaderboard identical after evolution (points = score/100)',
      beforeTop.name === afterTop.name && beforeTop.score === afterTop.score
      && afterTop.points === '34.25' && !!afterTop.league,
      `${afterTop.name} ${afterTop.points} ${afterTop.league}`);
    check('old V1 view still reads same rows as score BIGINT',
      evolved.afterV1.rows[0].score === 3425
      && evolved.afterV1.view === 'v1');

    const ibrahim = await api(gameBase, 'GET', `/api/players/${playerId}`);
    check('existing player kept score, gained league/level',
      ibrahim.player.score === 2600 && ibrahim.player.points === '26.00'
      && ibrahim.player.league === 'ذهبي' && ibrahim.player.level === 3,
      JSON.stringify(ibrahim.player));

    const oldWrite = await api(gameBase, 'POST', '/api/dev/old-client-write',
      { name: 'سارة', score: 4321 });
    check('old V1 client write appears transformed in V2',
      oldWrite.v1Sees.score === 4321 && oldWrite.v2Sees.points === '43.21'
      && oldWrite.leaderboardV2.rows[0].name === 'سارة',
      JSON.stringify(oldWrite.v2Sees));

    const maryam = await api(gameBase, 'POST', '/api/players', { name: 'مريم' });
    const maryamScore = await api(gameBase, 'POST', '/api/scores', {
      playerId: maryam.player.id, score: 1100, hits: 9, golden: 1, maxCombo: 2,
    });
    check('new player scores on V2 shape (points + league)',
      maryamScore.player.points === '11.00' && maryamScore.player.league === 'فضي');

    // Restart BOTH servers: VAZI data must survive.
    await stopGame();
    stopVazi();
    await sleep(500);
    console.log(startVazi().trim());
    await waitFor(`http://127.0.0.1:${vaziHttpPort}/v1/health`, 'vazi-server restart');
    const health2 = await startGame();
    check('after restart: V2 shape detected from existing data',
      health2.shape === 'v2', `v1=${health2.v1Revision} v2=${health2.v2Revision}`);
    const persisted = await api(gameBase, 'GET', '/api/leaderboard?view=v2');
    check('after restart: leaderboard persists (سارة 43.21 on top)',
      persisted.rows[0].name === 'سارة' && persisted.rows[0].points === '43.21'
      && persisted.rows.some((r) => r.name === 'إبراهيم' && r.points === '26.00'),
      JSON.stringify(persisted.rows.slice(0, 3)));
    const persistedV1 = await api(gameBase, 'GET', '/api/leaderboard?view=v1');
    check('after restart: V1 pinned view still works',
      persistedV1.rows[0].score === 4321);

    const shots = await screenshotGame(gameBase);

    if (EVIDENCE) {
      const lines = [
        '# Phase E demo-game evidence',
        '',
        `- Date: ${new Date().toISOString()}`,
        `- Checks: ${checks.filter((c) => c.ok).length}/${checks.length} passed`,
        '- Flow: fresh vazi-server -> game server -> register/submit/leaderboard',
        '  -> live evolution V1 score BIGINT to V2 points DECIMAL+league/level',
        '  -> old V1 client write -> restart both servers -> data persists',
        '  -> headless Chrome screenshots (game.png, leaderboard-v1-view.png)',
        '',
        ...checks.map((c) => `- PASS: ${c.name}${c.detail ? ` — ${c.detail}` : ''}`),
        '',
        'Reproduce: `node examples/demo-game/verify.js --evidence`',
        '(needs target/debug/vazi built; Chrome for Testing via CHROME_BIN',
        'or the puppeteer cache — /opt/meta-chromium refuses headless).',
        '',
      ];
      fs.writeFileSync(path.join(OUT_DIR, 'RESULT.md'), lines.join('\n'));
      console.log(`evidence: ${path.join(OUT_DIR, 'RESULT.md')}, `
        + `${shots.length} screenshot(s)`);
    }
    console.log(`\nALL ${checks.length} CHECKS PASSED`);
  } finally {
    await stopGame();
    stopVazi();
    if (!KEEP) fs.rmSync(dataDir, { recursive: true, force: true });
    else console.log(`kept data dir: ${dataDir}`);
  }
}

main().catch((err) => {
  console.error('VERIFY FAILED:', err.message);
  process.exit(1);
});
