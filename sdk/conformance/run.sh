#!/usr/bin/env bash
# Run the shared SDK conformance scenario for Rust + TypeScript + Python
# against a real vazi-server. See SCENARIO.md.
set -euo pipefail
cd "$(dirname "$0")/../.."
export PATH="$HOME/.cargo/bin:$PATH"

echo "== build server + CLI =="
cargo build -p vazi-server -p vazi-cli

echo "== Rust SDK (vazi-rs) =="
cargo test -p vazi-rs

echo "== TypeScript SDK (@vazi/database) =="
node --test sdk/typescript/test/*.test.js

echo "== Python SDK (vazi-python) =="
python3 -m unittest discover -s sdk/python/tests -v

echo "== conformance: all SDKs passed =="
