#!/bin/bash
# Run the direct-API ODBC test harness against a throwaway
# vazi-server on a scratch data directory.
#
# Server binary resolution: $VAZI_SERVER, then
# ../../target/debug/vazi-server, ../../target/release/vazi-server,
# ../../dist/vazi-server. Build it with: cargo build -p vazi-server
set -eu
cd "$(dirname "$0")"

PORT="${VAZI_ODBC_PORT:-17654}"
USER_NAME="${VAZI_ODBC_USER:-admin}"
PASSWORD="${VAZI_ODBC_PASSWORD:-odbc-test-password}"

SERVER="${VAZI_SERVER:-}"
if [ -z "$SERVER" ]; then
    for candidate in ../../target/debug/vazi-server \
                     ../../target/release/vazi-server \
                     ../../dist/vazi-server; do
        if [ -x "$candidate" ]; then
            SERVER="$candidate"
            break
        fi
    done
fi
if [ -z "$SERVER" ] || [ ! -x "$SERVER" ]; then
    echo "run_tests.sh: no vazi-server binary found; build one with" >&2
    echo "  cargo build -p vazi-server" >&2
    echo "or set VAZI_SERVER=/path/to/vazi-server" >&2
    exit 2
fi

if [ ! -x tests/odbc_test ]; then
    make tests/odbc_test
fi

DATA_DIR="$(mktemp -d)"
SERVER_LOG="$DATA_DIR/server.log"
cleanup() {
    if [ -n "${SERVER_PID:-}" ]; then
        kill "$SERVER_PID" 2>/dev/null || true
        wait "$SERVER_PID" 2>/dev/null || true
    fi
    rm -rf "$DATA_DIR"
}
trap cleanup EXIT INT TERM

VAZI_ADMIN_USER="$USER_NAME" VAZI_ADMIN_PASSWORD="$PASSWORD" \
    "$SERVER" --host 127.0.0.1 --port "$PORT" --http-port off --pg-port off --data-dir "$DATA_DIR/data" \
    >"$SERVER_LOG" 2>&1 &
SERVER_PID=$!

# Wait for the port to accept connections (max ~10s).
i=0
while [ $i -lt 100 ]; do
    if (exec 3<>"/dev/tcp/127.0.0.1/$PORT") 2>/dev/null; then
        exec 3>&- 3<&-
        break
    fi
    if ! kill -0 "$SERVER_PID" 2>/dev/null; then
        echo "run_tests.sh: server exited early; log:" >&2
        cat "$SERVER_LOG" >&2
        exit 2
    fi
    i=$((i + 1))
    sleep 0.1
done

VAZI_ODBC_HOST=127.0.0.1 \
VAZI_ODBC_PORT="$PORT" \
VAZI_ODBC_USER="$USER_NAME" \
VAZI_ODBC_PASSWORD="$PASSWORD" \
    ./tests/odbc_test
