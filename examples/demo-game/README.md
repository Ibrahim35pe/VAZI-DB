# صيّاد النجوم (Star Hunter) — a game whose database is Vazi DB

A small, playable, Arabic RTL web game built the way an **external
game developer** would build it on Vazi DB: plain Node http server,
the official TypeScript/Node SDK (`@vazi/database`, VZP/1) for every
read/write, REST only for the schema-migration lifecycle. No mock
data, no localStorage leaderboard — players, scores, achievements and
the leaderboard live in `vazi-server`, and restarting both servers
keeps them.

**The game:** 30 seconds, tap the stars. ⭐ = 1.00, 🌟 golden = 3.00,
💣 bomb = −2.00 and breaks your combo; streaks multiply ×2/×3.
Mobile-friendly, fun in under a minute.

**The point:** mid-game, live schema evolution. The game ships on

```sql
-- V1 (schema revision 3 after the three CREATE TABLEs)
players(id UUID, name TEXT UNIQUE, score BIGINT, games BIGINT, …)
-- score is hundredths of a point: 3425
```

and the dev panel in the page evolves it, while the game keeps
running, to

```sql
-- V2
players(id UUID, name TEXT UNIQUE, points DECIMAL(12,2),
        league TEXT, level BIGINT, games BIGINT, …)
-- points is 34.25, league ذهبي, level 3
```

via a verified transform `decimal(score)/100 ⇄
to_int_exact(points*100)` plus two added columns. Afterwards the
leaderboard can be viewed **through a client pinned to the old V1
revision** (raw `score` integers, no league column) or the new V2
shape — same rows, both correct — and a simulated old build can
write `score = 4321` and watch it appear as `43.21` points in V2.

## Run it (one command)

From the repository root:

```bash
bash examples/demo-game/run.sh
# game: http://127.0.0.1:8077/
```

That builds `vazi` if needed, starts `vazi-server` (VZP :7654,
HTTP :7655, data kept in `examples/demo-game/.data/` so the
leaderboard persists between runs), and starts the game server.
Ctrl-C stops both. Delete `.data/` to start from a fresh V1 schema
with the five seeded demo players (سارة، عمر، ليان، يوسف، نور).

Manual equivalent, if you already run vazi-server yourself:

```bash
VAZI_ADMIN_PASSWORD=<redacted>
  server start --data-dir ./game-data --detach
cd examples/demo-game
npm install        # links @vazi/database from ../../sdk/typescript
VAZI_PASSWORD=<redacted>
```

Without `npm install` the server falls back to requiring
`../../sdk/typescript` directly, so `node server.js` also works
inside this repo. Env: `VAZI_HOST/VAZI_PORT/VAZI_HTTP_PORT/
VAZI_USER/VAZI_PASSWORD`, `GAME_PORT` (8077), `GAME_HOST`.

> Demo simplification: the game server connects as `admin`. A real
> deployment should create a least-privilege `readwrite` app user
> (roles/grants exist; see the friction report, item 12).

## Verify it end-to-end

```bash
cargo build -p vazi-cli          # if target/debug/vazi is missing
node examples/demo-game/verify.js            # fresh data dir, 17 checks
node examples/demo-game/verify.js --evidence # + screenshots/RESULT.md
```

`verify.js` starts a fresh `vazi-server`, seeds, registers a player,
submits a score, checks the `RANK()` leaderboard and achievements,
runs the live evolution, writes through an old V1-pinned client,
restarts **both** servers and re-reads the leaderboard, then drives
headless Chrome (Chrome for Testing via `CHROME_BIN` or the
puppeteer cache) for screenshots. Evidence from the Phase E run:
`docs/evidence/phase-e-game/`.

## How the developer flow maps to VAZI

| Game need | VAZI surface used |
|---|---|
| Create schema | SDK `query()` DDL; each `CREATE TABLE` commits a schema revision, tracked via `client.pinnedRevision` |
| Player ids | `UUID PRIMARY KEY DEFAULT gen_random_uuid()` + `INSERT … RETURNING id` (no auto-increment type) |
| Register-or-load | `SELECT` by unique name; catch error code `4001` on the insert race |
| Submit score | SDK `transaction()`: insert into `scores`, read-modify-write best score (no `CASE`/`GREATEST` in SQL yet), unlock achievements |
| Leaderboard | `RANK() OVER (ORDER BY score DESC)` window function |
| Evolve schema | REST migration lifecycle `create → validate → plan → stage → activate` with a YAML manifest (see `migrationManifest()` in `server.js`) |
| Old build still works | second SDK client with `schemaRevision: <v1>` reading/writing `score` |
| JSON-safe rows | SDK `rowsAsObjects()` (added in Phase E) |

HTTP API of the game server: `GET /`, `GET /api/health`,
`GET /api/schema`, `GET /api/leaderboard?view=head|v1|v2`,
`POST /api/players {name}`, `GET /api/players/:id`,
`POST /api/scores {playerId, score, hits, golden, maxCombo}`,
`POST /api/dev/evolve`, `POST /api/dev/old-client-write {name, score}`.

## Friction found building this

Full report: [`docs/DEVELOPER_FRICTION.md`](../../docs/DEVELOPER_FRICTION.md).
Headlines: stale quickstart facts and a quoting trap in the migration
docs (fixed), rows-as-arrays + `bigint` JSON crash (fixed with
`rowsAsObjects`), no `CASE`/`ON CONFLICT`/auto-increment, migration
manifests must predict revision numbers, `MONEY(PTS)` accepted at DDL
but rejected by the transform engine at stage time (hence
`DECIMAL(12,2)` points here), and derived columns (`league`) needing
an app-side recompute after evolution and old-client writes.
