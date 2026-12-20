#!/usr/bin/env bash
# One command to play صيّاد النجوم on Vazi DB:
#   bash examples/demo-game/run.sh
# Starts vazi-server (data in examples/demo-game/.data, kept between
# runs so the leaderboard persists) and the game at http://127.0.0.1:8077/
set -euo pipefail
cd "$(dirname "$0")/../.."
export PATH="$HOME/.cargo/bin:$PATH"

VAZI_BIN="${VAZI_BIN:-target/debug/vazi}"
if [ ! -x "$VAZI_BIN" ]; then
  echo "[run] building vazi (first run)…"
  cargo build -p vazi-cli
fi

DATA_DIR="${GAME_DATA_DIR:-examples/demo-game/.data}"
export VAZI_ADMIN_PASSWORD="${VAZI_ADMIN_PASSWORD:-demo-game-password}"
export VAZI_PASSWORD="${VAZI_PASSWORD:-$VAZI_ADMIN_PASSWORD}"
export VAZI_PORT="${VAZI_PORT:-7654}"
export VAZI_HTTP_PORT="${VAZI_HTTP_PORT:-7655}"
export GAME_PORT="${GAME_PORT:-8077}"

"$VAZI_BIN" server start --data-dir "$DATA_DIR" \
  --port "$VAZI_PORT" --http-port "$VAZI_HTTP_PORT" --detach
NODE_PID=""
CLEANED=""
cleanup() {
  if [ -n "$CLEANED" ]; then return; fi
  CLEANED=1
  if [ -n "$NODE_PID" ]; then kill "$NODE_PID" 2>/dev/null || true; fi
  "$VAZI_BIN" server stop --data-dir "$DATA_DIR" || true
}
trap cleanup EXIT INT TERM

echo "[run] game: http://127.0.0.1:${GAME_PORT}/  (Ctrl-C stops both servers)"
node examples/demo-game/server.js &
NODE_PID=$!
wait "$NODE_PID"
