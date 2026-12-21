#!/usr/bin/env bash
# Local 3-node consensus cluster behind the fault-injection proxy.
#
# Phase 3 / WP-8 tooling.  Starts three vazi-consensus-node processes
# on loopback with every directed Raft link (1->2, 1->3, 2->1, ...)
# routed through tools/fault-proxy/fault_proxy.py, so partitions,
# latency and TCP cuts can be injected per link at runtime:
#
#   scripts/cluster-local.sh start
#   scripts/cluster-local.sh status
#   scripts/cluster-local.sh client 1 write "CREATE TABLE t (id BIGINT PRIMARY KEY)"
#   scripts/cluster-local.sh client 2 read  "SELECT * FROM t"
#   scripts/cluster-local.sh fault cut 1to2      # partition one link
#   scripts/cluster-local.sh fault cut 1to3      # node 1 now minority
#   scripts/cluster-local.sh fault latency 2to3 200 50
#   scripts/cluster-local.sh fault heal-all
#   scripts/cluster-local.sh kill 2              # kill -9 a node
#   scripts/cluster-local.sh restart 2
#   scripts/cluster-local.sh stop
#
# How the wiring works: node i really listens on 127.0.0.1:770i.
# Each node is told its peers live at proxy ports 78ij (i = self,
# j = peer), and the proxy forwards 78ij -> 770j.  A node's own
# address in --peers stays its real listen address.  Client commands
# go directly to 770i (not through the proxy) unless you point them
# at a proxy port yourself.
#
# Scope honesty: one machine, loopback only.  This proves local
# multi-process behaviour under injected faults; it is NOT multi-host
# evidence.  For real hosts see docs/MULTI_HOST_TEST_PLAN.md and
# scripts/run-node.sh.
#
# Environment:
#   VAZI_CLUSTER_DIR   state dir (default /tmp/vazi-cluster-local)
#   VAZI_CONSENSUS_BIN path to vazi-consensus-node (default: search
#                      PATH, ./target/release, ./target/debug)
#   VAZI_CONSENSUS_SECRET  shared secret; if unset, a random one is
#                      generated into $VAZI_CLUSTER_DIR/secret (600)
#                      and reused across restarts of the cluster dir.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DIR="${VAZI_CLUSTER_DIR:-/tmp/vazi-cluster-local}"
PROXY="$ROOT/tools/fault-proxy/fault_proxy.py"
CONTROL="127.0.0.1:7799"
NODES="1 2 3"

node_port()  { echo "770$1"; }          # real listen port of node i
proxy_port() { echo "78$1$2"; }         # link i -> j

find_bin() {
  if [ -n "${VAZI_CONSENSUS_BIN:-}" ]; then echo "$VAZI_CONSENSUS_BIN"; return; fi
  if command -v vazi-consensus-node >/dev/null 2>&1; then
    command -v vazi-consensus-node; return
  fi
  for cand in "$ROOT/target/release/vazi-consensus-node" \
              "$ROOT/target/debug/vazi-consensus-node"; do
    [ -x "$cand" ] && { echo "$cand"; return; }
  done
  echo "cluster-local: vazi-consensus-node not found; build it:" >&2
  echo "  cargo build -p vazi-consensus --bin vazi-consensus-node" >&2
  echo "or set VAZI_CONSENSUS_BIN" >&2
  exit 1
}

peers_for() {  # peers_for SELF -> "1=ADDR,2=ADDR,3=ADDR" via proxies
  local self="$1" out="" j addr
  for j in $NODES; do
    if [ "$j" = "$self" ]; then
      addr="127.0.0.1:$(node_port "$j")"
    else
      addr="127.0.0.1:$(proxy_port "$self" "$j")"
    fi
    out="${out:+$out,}$j=$addr"
  done
  echo "$out"
}

ensure_secret() {
  mkdir -p "$DIR"
  if [ -n "${VAZI_CONSENSUS_SECRET:-}" ]; then
    printf '%s' "$VAZI_CONSENSUS_SECRET" > "$DIR/secret"
  elif [ ! -f "$DIR/secret" ]; then
    head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n' > "$DIR/secret"
  fi
  chmod 600 "$DIR/secret"
}

start_proxy() {
  if [ -f "$DIR/proxy.pid" ] && kill -0 "$(cat "$DIR/proxy.pid")" 2>/dev/null; then
    echo "proxy already running (pid $(cat "$DIR/proxy.pid"))"
    return
  fi
  local args=() i j
  for i in $NODES; do
    for j in $NODES; do
      [ "$i" = "$j" ] && continue
      args+=(--forward "${i}to${j}=127.0.0.1:$(proxy_port "$i" "$j")>127.0.0.1:$(node_port "$j")")
    done
  done
  nohup python3 "$PROXY" serve "${args[@]}" --control "$CONTROL" \
    >"$DIR/proxy.log" 2>&1 &
  echo $! > "$DIR/proxy.pid"
  for _ in $(seq 1 50); do
    python3 "$PROXY" ctl --control "$CONTROL" ping >/dev/null 2>&1 && return
    sleep 0.1
  done
  echo "cluster-local: proxy did not come up; see $DIR/proxy.log" >&2
  exit 1
}

start_node() {
  local i="$1" bin="$2"
  if [ -f "$DIR/node$i.pid" ] && kill -0 "$(cat "$DIR/node$i.pid")" 2>/dev/null; then
    echo "node $i already running (pid $(cat "$DIR/node$i.pid"))"
    return
  fi
  mkdir -p "$DIR/node$i"
  nohup "$bin" node --id "$i" \
    --listen "127.0.0.1:$(node_port "$i")" \
    --peers "$(peers_for "$i")" \
    --data-dir "$DIR/node$i" \
    --secret-file "$DIR/secret" \
    >"$DIR/node$i.log" 2>&1 &
  echo $! > "$DIR/node$i.pid"
  echo "node $i started (pid $!, listen 127.0.0.1:$(node_port "$i"), log $DIR/node$i.log)"
}

stop_pidfile() {
  local f="$1" sig="${2:-TERM}"
  if [ -f "$f" ]; then
    local pid; pid="$(cat "$f")"
    if kill -0 "$pid" 2>/dev/null; then
      kill -"$sig" "$pid" 2>/dev/null || true
      echo "sent $sig to $pid ($f)"
    fi
    rm -f "$f"
  fi
}

cmd="${1:-}"; shift || true
case "$cmd" in
  start)
    BIN="$(find_bin)"
    ensure_secret
    start_proxy
    for i in $NODES; do start_node "$i" "$BIN"; done
    echo "cluster up. try: $0 status"
    ;;
  stop)
    for i in $NODES; do stop_pidfile "$DIR/node$i.pid"; done
    python3 "$PROXY" ctl --control "$CONTROL" quit >/dev/null 2>&1 || true
    stop_pidfile "$DIR/proxy.pid"
    echo "cluster stopped (state kept in $DIR; rm -rf it for a fresh cluster)"
    ;;
  kill)
    [ $# -eq 1 ] || { echo "usage: $0 kill NODE" >&2; exit 2; }
    stop_pidfile "$DIR/node$1.pid" KILL
    ;;
  restart)
    [ $# -eq 1 ] || { echo "usage: $0 restart NODE" >&2; exit 2; }
    BIN="$(find_bin)"
    ensure_secret
    stop_pidfile "$DIR/node$1.pid"
    sleep 0.3
    start_node "$1" "$BIN"
    ;;
  status)
    for i in $NODES; do
      if [ -f "$DIR/node$i.pid" ] && kill -0 "$(cat "$DIR/node$i.pid")" 2>/dev/null; then
        echo "node $i: running pid $(cat "$DIR/node$i.pid")"
      else
        echo "node $i: not running"
      fi
    done
    python3 "$PROXY" ctl --control "$CONTROL" stats || true
    ;;
  fault)
    [ $# -ge 1 ] || { echo "usage: $0 fault <ctl command...>  e.g. fault cut 1to2" >&2; exit 2; }
    python3 "$PROXY" ctl --control "$CONTROL" "$@"
    ;;
  client)
    [ $# -ge 2 ] || { echo "usage: $0 client NODE status|write SQL|read SQL|..." >&2; exit 2; }
    BIN="$(find_bin)"
    node="$1"; shift
    "$BIN" client --addr "127.0.0.1:$(node_port "$node")" \
      --secret-file "$DIR/secret" "$@"
    ;;
  *)
    echo "usage: $0 start|stop|status|kill NODE|restart NODE|fault <ctl...>|client NODE <cmd...>" >&2
    exit 2
    ;;
esac
