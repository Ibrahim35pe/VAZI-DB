#!/bin/bash
# Run the direct-API ODBC test harness against throwaway
# vazi-servers on scratch data directories: one plaintext, plus a
# second TLS-required server (self-signed dev certificate) for the
# driver's SSLMODE/SSLCA tests. Set VAZI_ODBC_SKIP_TLS=1 to skip
# starting the TLS server (the harness then skips its TLS checks).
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
    if [ -n "${TLS_SERVER_PID:-}" ]; then
        kill "$TLS_SERVER_PID" 2>/dev/null || true
        wait "$TLS_SERVER_PID" 2>/dev/null || true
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

# Second server: TLS required, self-signed dev certificate generated
# under its data dir (tls/cert.pem). The harness pins that cert via
# SSLCA and checks that wrong-CA / wrong-hostname / plaintext
# connects all fail.
TLS_PORT=$((PORT + 1))
TLS_CA=""
if [ -z "${VAZI_ODBC_SKIP_TLS:-}" ]; then
    VAZI_ADMIN_USER="$USER_NAME" VAZI_ADMIN_PASSWORD="$PASSWORD" \
    VAZI_TLS_SELF_SIGNED=1 VAZI_TLS_REQUIRE=1 \
        "$SERVER" --host 127.0.0.1 --port "$TLS_PORT" --http-port off --pg-port off --data-dir "$DATA_DIR/tls-data" \
        >"$DATA_DIR/tls-server.log" 2>&1 &
    TLS_SERVER_PID=$!
    i=0
    while [ $i -lt 100 ]; do
        if (exec 3<>"/dev/tcp/127.0.0.1/$TLS_PORT") 2>/dev/null; then
            exec 3>&- 3<&-
            break
        fi
        if ! kill -0 "$TLS_SERVER_PID" 2>/dev/null; then
            echo "run_tests.sh: TLS server exited early; log:" >&2
            cat "$DATA_DIR/tls-server.log" >&2
            exit 2
        fi
        i=$((i + 1))
        sleep 0.1
    done
    TLS_CA="$DATA_DIR/tls-data/tls/cert.pem"
    if [ ! -f "$TLS_CA" ]; then
        echo "run_tests.sh: TLS cert not found at $TLS_CA; log:" >&2
        cat "$DATA_DIR/tls-server.log" >&2
        exit 2
    fi
fi

VAZI_ODBC_HOST=127.0.0.1 \
VAZI_ODBC_PORT="$PORT" \
VAZI_ODBC_USER="$USER_NAME" \
VAZI_ODBC_PASSWORD="$PASSWORD" \
VAZI_ODBC_TLS_PORT="${TLS_CA:+$TLS_PORT}" \
VAZI_ODBC_TLS_CA="$TLS_CA" \
    ./tests/odbc_test
