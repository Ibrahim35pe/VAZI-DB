# Vazi DB examples

Runnable example apps (Phase C, tested against a live server):

| Example | Shows | Run |
|---|---|---|
| `typescript/` | Pool + query builder + WebSocket change feed | `npm install && VAZI_PASSWORD=… npm start` |
| `python/` | Pool + query builder + WebSocket change feed | `VAZI_PASSWORD=… python3 main.py` |
| `demo-game/` | صيّاد النجوم: playable Arabic RTL web game (players/scores/leaderboard/achievements in VAZI) + live V1→V2 schema evolution with an old client still working | `bash examples/demo-game/run.sh` (from repo root) |
| `quickstart-timed/` | Fresh-directory timed quickstart: server → table → SDK rows → app user → nextRevision → GraphQL, ms per step | `node examples/quickstart-timed/run.js` |
| `rust/` | Pool + query builder + WebSocket change feed | `VAZI_PASSWORD=… cargo run` |

Start a server first:

```bash
VAZI_ADMIN_PASSWORD=secret vazi-server --data-dir ./vazi-data
# VZP on :7654, REST/WS on :7655; first run creates admin user `admin`
```

Environment: `VAZI_HOST` (127.0.0.1), `VAZI_PORT` (7654),
`VAZI_HTTP_PORT` (7655), `VAZI_USER` (admin), `VAZI_PASSWORD`,
`VAZI_TOKEN` (for the WS change feed; create with
`vazi token create <data-dir> example admin`).
