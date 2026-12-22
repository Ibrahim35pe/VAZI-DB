# Installing Vazi DB v3.0.0

Vazi DB **v0.1.0** is published on **crates.io** (all 17 Rust crates)
and on **npm** as [`@vazi/database`](https://www.npmjs.com/package/@vazi/database).
You can also build it from source with a Rust toolchain on Linux,
Windows, macOS and Termux/Android.

## Rust — crates.io

```bash
cargo add vazi-rs                      # Rust SDK
cargo install vazi-cli --version 3.0.0 # the `vazi` CLI binary
```

The 17 published crates are: `vazi-catalog`, `vazi-cli`,
`vazi-cluster`, `vazi-consensus`, `vazi-core`, `vazi-crypto`,
`vazi-evolution`, `vazi-protocol`, `vazi-schema`, `vazi-server`,
`vazi-sql`, `vazi-storage`, `vazi-transform`, `vazi-txn`,
`vazi-types`, `vazi-wal` and `vazi-rs` (the Rust SDK).

## TypeScript / Node — npm

```bash
npm install @vazi/database
```

The package provides the TypeScript/Node client SDK: VZP/1 protocol,
REST/WebSocket change feed and a query builder (Node.js >= 18).

## Linux (bash/zsh) — release folder

From the release folder:

```bash
./install.sh            # installs dist/vazi + dist/vazi-server to ~/.local/bin
# or: PREFIX=/usr/local ./install.sh   (may need sudo)
(cd dist && sha256sum -c SHA256SUMS)
vazi --help
```

## Build from source — Linux / macOS

Rust toolchain required:

```bash
cargo build --release --workspace
./target/release/vazi --help
VAZI_ADMIN_PASSWORD='<choose-one>' ./target/release/vazi server start --data-dir ./data --detach
VAZI_PASSWORD='<choose-one>' ./target/release/vazi query --user admin "SELECT 1"
VAZI_PASSWORD='<choose-one>' ./target/release/vazi connect --user admin --revision 1
./target/release/vazi demo
./target/release/vazi server stop --data-dir ./data
```

## Windows (PowerShell) — source build

Install Rust with `rustup`, then in PowerShell from the project folder:

```powershell
cargo build --release --workspace
.\target\release\vazi.exe --help
$env:VAZI_ADMIN_PASSWORD = "<choose-one>"
.\target\release\vazi.exe server start --data-dir .\data --detach
$env:VAZI_PASSWORD = "<choose-one>"
.\target\release\vazi.exe query --user admin "SELECT 1"
.\target\release\vazi.exe connect --user admin --revision 1
.\target\release\vazi.exe demo
.\target\release\vazi.exe server stop --data-dir .\data
```

## Windows (WSL)

Inside the WSL distribution, use the Linux commands above. Keep the data
directory inside the Linux filesystem for normal file-locking/fsync
behaviour.

## Termux / Android — source build

Build and run from your Termux home directory:

```bash
pkg update
pkg install rust git
cargo build --release --workspace
./target/release/vazi --help
VAZI_ADMIN_PASSWORD='<choose-one>' ./target/release/vazi server start --data-dir ./data --detach
VAZI_PASSWORD='<choose-one>' ./target/release/vazi connect --user admin --revision 1
./target/release/vazi demo
./target/release/vazi server stop --data-dir ./data
```

Android may stop background processes; keep Termux in the foreground
while the server runs.

## First run and security

On first server start, `VAZI_ADMIN_PASSWORD` creates the `admin` user.
Alternatively create users first with `vazi user create <data-dir> <name>
<role>` (password via `VAZI_USER_PASSWORD`). The server binds loopback
by default; for network access, enable TLS with
`--tls-cert/--tls-key` or `--tls-self-signed` — `--tls-require` refuses
plaintext and SDK clients verify the server via a CA bundle. See
[docs/OPERATIONS.md](docs/OPERATIONS.md) and [SECURITY.md](SECURITY.md).
