#!/usr/bin/env bash
# PostgreSQL comparison for VAZI-DB (Phase 4 performance suite).
#
# Runs benchmarks/perf_suite.py with --engines postgres,sqlite so
# PostgreSQL and embedded SQLite see identical deterministic data,
# schema, operation counts and (as far as pgbench allows) SQL.
# PostgreSQL is client-server (unix socket + pgbench/psql) while
# SQLite is embedded in-process: read the methodology section of the
# generated Markdown before comparing point-operation numbers. For a
# server-vs-server comparison add vazi-server via EXTRA_ENGINES, e.g.
#   EXTRA_ENGINES=vazi-server benchmarks/postgres_bench.sh
#
# The suite creates a throwaway cluster (initdb in the workdir,
# fsync/synchronous_commit at their defaults = on) and removes it
# afterwards unless --keep is passed through. If run as root, the
# server processes run as the postgres user via runuser (PostgreSQL
# refuses root); if postgres cannot traverse the workdir path the
# cluster falls back to /var/lib/postgresql/vazi-perf and the report
# flags the possibly different filesystem. Set PG_WORKDIR to a
# postgres-traversable directory on the same disk as the workdir for
# a strict comparison.
#
# Usage:
#   benchmarks/postgres_bench.sh                 # 100k rows
#   SCALES=100000,1000000 benchmarks/postgres_bench.sh
#   benchmarks/postgres_bench.sh --keep          # extra args pass through
#   OUT_PREFIX=/tmp/pg-bench benchmarks/postgres_bench.sh
#
# Outputs: ${OUT_PREFIX}.json and ${OUT_PREFIX}.md
# (default benchmarks/perf-postgres.{json,md}).
# Exit codes mirror perf_suite.py: 0 ok, 1 engine error,
# 2 checksum mismatch; 3 = PostgreSQL binaries not found (no numbers
# are produced in that case, and none should be invented).
set -euo pipefail

cd "$(dirname "$0")/.."

# Locate PostgreSQL binaries. Note psql may be on PATH (/usr/bin)
# while initdb/pg_ctl live only in the versioned distro directory
# (/usr/lib/postgresql/16/bin), so pick the first directory that
# contains ALL FOUR tools, not just psql.
PG_BIN=""
path_psql="$(command -v psql || true)"
for dir in /usr/lib/postgresql/*/bin \
           ${path_psql:+"$(dirname "$path_psql")"}; do
    complete=1
    for tool in psql initdb pg_ctl pgbench; do
        [ -x "$dir/$tool" ] || complete=0
    done
    if [ "$complete" = "1" ]; then
        PG_BIN="$dir"
        break
    fi
done
missing=""
if [ -z "$PG_BIN" ]; then
    for tool in psql initdb pg_ctl pgbench; do
        if ! command -v "$tool" >/dev/null 2>&1 \
           && ! ls /usr/lib/postgresql/*/bin/"$tool" >/dev/null 2>&1; then
            missing="$missing $tool"
        fi
    done
    [ -n "$missing" ] || missing=" (tools exist but not in one directory)"
fi
if [ -n "$missing" ]; then
    echo "PostgreSQL binaries not found (missing:$missing)." >&2
    echo "Install PostgreSQL (e.g. apt install postgresql) or put" >&2
    echo "psql/initdb/pg_ctl/pgbench on PATH, then rerun. No benchmark" >&2
    echo "numbers were produced." >&2
    exit 3
fi
echo "Using PostgreSQL binaries in $PG_BIN ($("$PG_BIN/psql" --version))" >&2
if [ "$(id -u)" = "0" ]; then
    echo "Running as root: server processes will run as the postgres" >&2
    echo "user via runuser; see perf_suite.py header for the fallback" >&2
    echo "cluster location if the workdir is not postgres-traversable." >&2
fi

SCALES="${SCALES:-100000}"
OUT_PREFIX="${OUT_PREFIX:-benchmarks/perf-postgres}"
ENGINES="postgres,sqlite"
if [ -n "${EXTRA_ENGINES:-}" ]; then
    ENGINES="$ENGINES,$EXTRA_ENGINES"
fi

extra=()
if [ -n "${PG_WORKDIR:-}" ]; then
    extra+=(--pg-workdir "$PG_WORKDIR")
fi
if [ -n "${WORKDIR:-}" ]; then
    extra+=(--workdir "$WORKDIR")
fi

exec python3 benchmarks/perf_suite.py \
    --engines "$ENGINES" \
    --scales "$SCALES" \
    --json "${OUT_PREFIX}.json" \
    --md "${OUT_PREFIX}.md" \
    "${extra[@]}" \
    "$@"
