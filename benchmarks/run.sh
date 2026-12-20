#!/usr/bin/env bash
# Reproduce benchmarks/RESULTS.md numbers on this machine.
set -euo pipefail
cd "$(dirname "$0")/.."
export PATH="$HOME/.cargo/bin:$PATH"
echo "date: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo "host: $(uname -srm)"
echo "cpu: $(grep -m1 'model name' /proc/cpuinfo 2>/dev/null | cut -d: -f2- | sed 's/^ //' || echo unknown) ($(nproc) cores)"
echo "rustc: $(rustc --version)"
echo "rows: ${VAZI_BENCH_ROWS:-100000} (embedded API, release build, local disk under ${VAZI_BENCH_DIR:-/tmp/vazi-bench})"
cargo run --release -q -p vazi-cli --example bench
