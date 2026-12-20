#!/usr/bin/env bash
# Deterministic fuzz runs: fixed seeds, both parser targets.
# Override iterations with VAZI_FUZZ_ITERATIONS.
set -euo pipefail
cd "$(dirname "$0")/.."
export PATH="$HOME/.cargo/bin:$PATH"
ITERATIONS="${VAZI_FUZZ_ITERATIONS:-50000}"
for seed in 1 42 20261219; do
  cargo run --release -q --manifest-path fuzz/Cargo.toml -- \
    --seed "$seed" --iterations "$ITERATIONS" --target all
done
echo "fuzz ok: 3 seeds x $ITERATIONS iterations, no panics"
