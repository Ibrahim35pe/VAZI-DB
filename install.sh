#!/usr/bin/env bash
# Install Vazi DB release binaries from dist/ (builds from source if
# dist/ is missing and cargo is available). NOT PUBLISHED anywhere;
# this installs from the local tree only.
set -euo pipefail
cd "$(dirname "$0")"
PREFIX="${PREFIX:-$HOME/.local}"
if [ ! -x dist/vazi ] || [ ! -x dist/vazi-server ]; then
  echo "dist/ binaries missing; building from source (cargo)..."
  export PATH="$HOME/.cargo/bin:$PATH"
  cargo build --release -p vazi-cli -p vazi-server
  mkdir -p dist
  cp target/release/vazi target/release/vazi-server dist/
fi
if [ -f dist/SHA256SUMS ]; then
  (cd dist && sha256sum -c SHA256SUMS)
fi
mkdir -p "$PREFIX/bin"
install -m 0755 dist/vazi dist/vazi-server "$PREFIX/bin/"
echo "installed: $PREFIX/bin/vazi, $PREFIX/bin/vazi-server"
"$PREFIX/bin/vazi" --version
