# Installing Vazi DB v0.1.0

> Status: **NOT PUBLISHED** — no crates.io/npm/PyPI/Docker Hub release
> exists yet. Install from this source tree / release zip only.

## From the release zip / dist
```bash
unzip vazi-db-v0.1.0.zip
cd vazi-db
./install.sh            # installs dist/vazi + dist/vazi-server to ~/.local/bin
# or: PREFIX=/usr/local ./install.sh   (may need sudo)
(cd dist && sha256sum -c SHA256SUMS)
vazi --help
```

## From source
Requires a Rust toolchain (edition 2021). Zero external crates, so the
build works offline once the toolchain is installed.
```bash
cargo build --release --workspace
./target/release/vazi --help
```

## First run
```bash
vazi user create ./data admin admin        # prompts / VAZI_USER_PASSWORD
vazi server start --data-dir ./data --detach
vazi query --user admin "CREATE TABLE t (id BIGINT PRIMARY KEY, name TEXT)"
# Portal: http://127.0.0.1:7655/portal/   Studio: http://127.0.0.1:7655/studio/
vazi server stop --data-dir ./data
```
Plain TCP/HTTP by default: loopback/trusted networks only. TLS is
available (Phase B): `--tls-cert/--tls-key` or `--tls-self-signed`,
`--tls-require` refuses plaintext; SDK clients verify via a CA bundle.
See docs/OPERATIONS.md.
