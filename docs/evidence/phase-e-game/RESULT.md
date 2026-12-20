# Phase E demo-game evidence

- Date: 2026-12-19T22:30:41.765Z
- Checks: 17/17 passed
- Flow: fresh vazi-server -> game server -> register/submit/leaderboard
  -> live evolution V1 score BIGINT to V2 points DECIMAL+league/level
  -> old V1 client write -> restart both servers -> data persists
  -> headless Chrome screenshots (game.png, leaderboard-v1-view.png)

- PASS: game server starts on V1 schema — revision 3
- PASS: seeded leaderboard from VAZI (RANK window function) — {"rank":1,"name":"سارة","score":3425,"points":"34.25","games":14,"league":"ذهبي","level":3}
- PASS: register player
- PASS: submit score updates best + games + rank — rank=3
- PASS: achievements unlocked and stored — first_game,sharp_eye,golden_hunter,combo_master,star_legend
- PASS: live schema evolution V1 -> V2 — rev 3 -> 4
- PASS: leaderboard identical after evolution (points = score/100) — سارة 34.25 ذهبي
- PASS: old V1 view still reads same rows as score BIGINT
- PASS: existing player kept score, gained league/level — {"id":"a83c0072-e757-4c09-be12-251d0799008c","name":"إبراهيم","score":2600,"points":"26.00","games":1,"league":"ذهبي","level":3}
- PASS: old V1 client write appears transformed in V2 — {"name":"سارة","points":"43.21","league":"بلاتيني","level":4}
- PASS: new player scores on V2 shape (points + league)
- PASS: after restart: V2 shape detected from existing data — v1=3 v2=4
- PASS: after restart: leaderboard persists (سارة 43.21 on top) — [{"rank":1,"name":"سارة","score":4321,"points":"43.21","league":"بلاتيني","level":4,"games":14},{"rank":2,"name":"عمر","score":2870,"points":"28.70","league":"ذهبي","level":3,"games":11},{"rank":3,"name":"إبراهيم","score":2600,"points":"26.00","league":"ذهبي","level":3,"games":1}]
- PASS: after restart: V1 pinned view still works
- PASS: browser: game page loads, leaderboard rendered from VAZI
- PASS: browser: game is playable (targets on arena)
- PASS: browser: V1 leaderboard view renders old-shape scores

Reproduce: `node examples/demo-game/verify.js --evidence`
(needs target/debug/vazi built; Chrome for Testing via CHROME_BIN
or the puppeteer cache — /opt/meta-chromium refuses headless).
