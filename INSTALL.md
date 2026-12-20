# Installing Vazi DB v0.1.0

> Status: **NOT PUBLISHED** — no crates.io/npm/PyPI/Docker Hub release
> exists yet. Install from this source tree / release folder only.
> The `dist/` binaries in this folder are Linux binaries built and tested
> on the build machine. Windows/macOS are Cargo source builds configured
> for CI release builds, not locally tested binaries in this folder.
> Termux/Android is an untested source-build path.

## Linux (bash/zsh) — built and tested here

From the release folder:

```bash
./install.sh            # installs dist/vazi + dist/vazi-server to ~/.local/bin
# or: PREFIX=/usr/local ./install.sh   (may need sudo)
(cd dist && sha256sum -c SHA256SUMS)
vazi --help
```

From source (Rust toolchain required):

```bash
cargo build --release --workspace
./target/release/vazi --help
VAZI_ADMIN_PASSWORD='<choose-one>' ./target/release/vazi   server start --data-dir ./data --detach
VAZI_PASSWORD='<choose-one>' ./target/release/vazi   query --user admin "SELECT 1"
VAZI_PASSWORD='<choose-one>' ./target/release/vazi   connect --user admin --revision 1
./target/release/vazi demo
./target/release/vazi server stop --data-dir ./data
```

## Windows (PowerShell) — source build; not locally tested here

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

## macOS (Terminal) — source build; not locally tested here

```bash
cargo build --release --workspace
./target/release/vazi --help
VAZI_ADMIN_PASSWORD='<choose-one>' ./target/release/vazi   server start --data-dir ./data --detach
VAZI_PASSWORD='<choose-one>' ./target/release/vazi   query --user admin "SELECT 1"
VAZI_PASSWORD='<choose-one>' ./target/release/vazi   connect --user admin --revision 1
./target/release/vazi demo
./target/release/vazi server stop --data-dir ./data
```

## Termux / Android — source build, untested

```bash
pkg update
pkg install rust git
cargo build --release --workspace
./target/release/vazi --help
VAZI_ADMIN_PASSWORD='<choose-one>' ./target/release/vazi   server start --data-dir ./data --detach
VAZI_PASSWORD='<choose-one>' ./target/release/vazi   connect --user admin --revision 1
./target/release/vazi demo
./target/release/vazi server stop --data-dir ./data
```

Android may stop background processes; keep Termux in the foreground for a
first test. This path has not been device-tested.

## First run and security note

On first server start, `VAZI_ADMIN_PASSWORD` creates the `admin` user.
Alternatively create users first with `vazi user create <data-dir> <name>
<role>` (password via `VAZI_USER_PASSWORD`). Plain TCP/HTTP is the
default: use loopback/trusted networks only. TLS is available with
`--tls-cert/--tls-key` or `--tls-self-signed`; `--tls-require` refuses
plaintext and SDK clients verify via a CA bundle. See
docs/OPERATIONS.md and SECURITY.md.
