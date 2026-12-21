#!/usr/bin/env bash
# Run ONE VAZI node (vazi-server in consensus mode) on this host.
#
# Phase 3 / WP-8 tooling for the multi-host test plan
# (docs/MULTI_HOST_TEST_PLAN.md): the same script, with per-host
# environment, starts every node of a real multi-host cluster, and
# also works for a single-host smoke run.  It only assembles the
# documented vazi-server flags; it changes no server behaviour.
#
# Required environment:
#   VAZI_NODE_ID          consensus node id, e.g. 1
#   VAZI_CONSENSUS_LISTEN HOST:PORT this node listens on for Raft RPC,
#                         e.g. 10.0.0.11:7701 (use the host's real
#                         interface address on multi-host, not 0.0.0.0,
#                         so the address peers dial matches)
#   VAZI_CONSENSUS_PEERS  full membership, e.g.
#                         1=10.0.0.11:7701,2=10.0.0.12:7701,3=10.0.0.13:7701
#   VAZI_DATA_DIR         data directory for this node
#
# Optional environment:
#   VAZI_BIN              path to vazi-server (default: vazi-server on
#                         PATH, else ./target/release, else ./target/debug)
#   VAZI_HOST             client-facing bind host (default 127.0.0.1;
#                         set to the LAN address only behind a firewall)
#   VAZI_PORT             VZP client port   (default 7777)
#   VAZI_HTTP_PORT        HTTP port or "off" (default off)
#   VAZI_PG_PORT          PG-wire port or "off" (default off)
#   VAZI_DATABASE         database name (server default if unset)
#   VAZI_CONSENSUS_SECRET_FILE  file holding the shared consensus
#                         secret (recommended; must be identical on
#                         every node, mode 600).  Without it the
#                         server falls back to VAZI_CONSENSUS_SECRET
#                         env, and plaintext consensus on a
#                         non-loopback address is refused unless the
#                         unsafe override below is set.
#   VAZI_ALLOW_INSECURE_PLAINTEXT_REMOTE=1
#                         UNSAFE explicit override for plaintext
#                         remote listeners.  Test networks only,
#                         never production.
#   VAZI_EXTRA_ARGS       extra vazi-server flags, word-split
#                         (e.g. replication flags; see --help)
#
# Example (host 1 of 3):
#   VAZI_NODE_ID=1 \
#   VAZI_CONSENSUS_LISTEN=10.0.0.11:7701 \
#   VAZI_CONSENSUS_PEERS=1=10.0.0.11:7701,2=10.0.0.12:7701,3=10.0.0.13:7701 \
#   VAZI_DATA_DIR=/var/lib/vazi/node1 \
#   VAZI_CONSENSUS_SECRET_FILE=/etc/vazi/consensus.secret \
#   scripts/run-node.sh
set -euo pipefail

fail() { echo "run-node: $*" >&2; exit 1; }

: "${VAZI_NODE_ID:?set VAZI_NODE_ID (consensus node id)}"
: "${VAZI_CONSENSUS_LISTEN:?set VAZI_CONSENSUS_LISTEN (HOST:PORT)}"
: "${VAZI_CONSENSUS_PEERS:?set VAZI_CONSENSUS_PEERS (1=HOST:PORT,2=HOST:PORT,...)}"
: "${VAZI_DATA_DIR:?set VAZI_DATA_DIR}"

# The membership list must contain this node at the listen address,
# otherwise the node cannot recognise itself (bootstrap rule).
case ",$VAZI_CONSENSUS_PEERS," in
  *",$VAZI_NODE_ID=$VAZI_CONSENSUS_LISTEN,"*) ;;
  *) fail "VAZI_CONSENSUS_PEERS must contain $VAZI_NODE_ID=$VAZI_CONSENSUS_LISTEN" ;;
esac

BIN="${VAZI_BIN:-}"
if [ -z "$BIN" ]; then
  if command -v vazi-server >/dev/null 2>&1; then
    BIN="vazi-server"
  elif [ -x ./target/release/vazi-server ]; then
    BIN="./target/release/vazi-server"
  elif [ -x ./target/debug/vazi-server ]; then
    BIN="./target/debug/vazi-server"
  else
    fail "vazi-server not found; set VAZI_BIN or build first (cargo build --release -p vazi-server)"
  fi
fi
[ -x "$BIN" ] || command -v "$BIN" >/dev/null 2>&1 || fail "VAZI_BIN=$BIN is not executable"

mkdir -p "$VAZI_DATA_DIR"

ARGS=(
  --host "${VAZI_HOST:-127.0.0.1}"
  --port "${VAZI_PORT:-7777}"
  --http-port "${VAZI_HTTP_PORT:-off}"
  --pg-port "${VAZI_PG_PORT:-off}"
  --data-dir "$VAZI_DATA_DIR"
  --consensus-id "$VAZI_NODE_ID"
  --consensus-listen "$VAZI_CONSENSUS_LISTEN"
  --consensus-peers "$VAZI_CONSENSUS_PEERS"
)
[ -n "${VAZI_DATABASE:-}" ] && ARGS+=(--database "$VAZI_DATABASE")

if [ -n "${VAZI_CONSENSUS_SECRET_FILE:-}" ]; then
  [ -f "$VAZI_CONSENSUS_SECRET_FILE" ] || fail "secret file not found: $VAZI_CONSENSUS_SECRET_FILE"
  perms="$(stat -c '%a' "$VAZI_CONSENSUS_SECRET_FILE" 2>/dev/null || stat -f '%Lp' "$VAZI_CONSENSUS_SECRET_FILE")"
  case "$perms" in
    600|400) ;;
    *) echo "run-node: WARNING secret file permissions are $perms, expected 600" >&2 ;;
  esac
  ARGS+=(--consensus-secret-file "$VAZI_CONSENSUS_SECRET_FILE")
elif [ -z "${VAZI_CONSENSUS_SECRET:-}" ]; then
  echo "run-node: WARNING no consensus secret configured (plaintext consensus;" >&2
  echo "run-node: remote plaintext is refused without the unsafe override)" >&2
fi

if [ "${VAZI_ALLOW_INSECURE_PLAINTEXT_REMOTE:-}" = "1" ]; then
  echo "run-node: WARNING --allow-insecure-plaintext-remote (test networks only)" >&2
  ARGS+=(--allow-insecure-plaintext-remote)
fi

# shellcheck disable=SC2206  # intentional word-splitting of extra flags
[ -n "${VAZI_EXTRA_ARGS:-}" ] && ARGS+=($VAZI_EXTRA_ARGS)

echo "run-node: node $VAZI_NODE_ID listen=$VAZI_CONSENSUS_LISTEN peers=$VAZI_CONSENSUS_PEERS data=$VAZI_DATA_DIR bin=$BIN" >&2
exec "$BIN" "${ARGS[@]}"
