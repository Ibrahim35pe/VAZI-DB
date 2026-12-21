# CI and release automation

**Run #30 (2026-12-21, after the five Hardening phases were
pushed):** two jobs failed. (1) Rust/Clippy `-D warnings`: a
complex type + doc-list indentation in `vazi-txn`, and dead-code in
the `shard_routing` test, which included `shard_router.rs` by path
instead of using the now-registered `vazi_server::shard_router`
module — all fixed in code, no lint suppression. (2) Docker: the
image built but the container never became healthy because
Hardening Phase 1 refuses non-loopback plaintext and the image
binds `0.0.0.0` (required for Docker port publishing). The image
now sets `VAZI_ALLOW_INSECURE_PLAINTEXT_REMOTE=1` explicitly with
the boundary documented in the `Dockerfile` (publish to host
loopback / TLS proxy / configure TLS before wider exposure); the
server default itself is unchanged and still warns loudly.
Also: the two binary files of the `backup-0.1.0` test fixture
cannot travel through the text-only GitHub connector, so
`fixture_backup_0_1_0_restores` skips loudly when they are absent
and verifies byte-for-byte when present. One stale fuzz-corpus
file from before the Phase 5 corpus reorganisation may remain in
the repository (the connector push does not delete); it is a
harmless extra seed, documented here rather than deleted.

**Status: first run completed on 2026-12-20; rerun pending.** The first
GitHub Actions run on Ibrahim's repository produced mixed results:
manifest/version, Rust, TypeScript, Python, TypeScript integrations,
Python integrations, Go, Java, .NET and the ODBC compile check passed;
Dart, PHP, JDBC, Swift setup and Docker failed, and Kotlin had not
finished in the reported screenshot. Fixes were then applied. Kotlin
and JDBC were compile-verified locally after those fixes; Dart, PHP,
Swift and Docker still need the next CI run to prove the fixes. Do not
claim an all-green CI until that rerun passes. Nothing is published
anywhere.

## `.github/workflows/ci.yml` (push / pull request / manual)

| job | what it does | proven locally? |
|---|---|---|
| `versions` | `scripts/check-versions.py` — all 32 manifests agree | yes |
| `rust` | `cargo fmt --check`, `clippy -D warnings`, build, `cargo test --workspace` | yes |
| `typescript-sdk` | build server+CLI, `node --test sdk/typescript/test/*.test.js`, `npm pack --dry-run` | yes |
| `python-sdk` | build server+CLI, unittest discovery, build sdist/wheel | yes |
| `integrations-typescript` | `npm ci`, Express/Fastify/Drizzle/GraphQL/Prisma tests | yes |
| `integrations-python` | DB-API/SQLAlchemy/Flask/FastAPI/Django tests | yes |
| `sdk-go` | `go vet ./...`, `go test ./...` incl. live conformance | **yes — green in first CI run (2026-12-20)** |
| `sdk-java` | `mvn verify` incl. live conformance | **yes — green in first CI run (2026-12-20)** |
| `sdk-kotlin` | `gradle test` incl. live conformance (Gradle 8.7 pinned; no wrapper checked in) | **locally compile-verified after fixes; Gradle CI rerun pending** |
| `sdk-php` | `composer install`, PHPUnit incl. live conformance | **failed first CI run; fix applied, rerun pending** |
| `sdk-dotnet` | `dotnet test` incl. live conformance, build example | **yes — green in first CI run (2026-12-20)** |
| `sdk-swift` | `swift test` incl. live conformance | **setup failed first CI run; workflow/code fixes applied, rerun pending** |
| `sdk-dart` | `dart analyze`, `dart test` incl. live conformance | **failed first CI run; fix applied, rerun pending** |
| `jdbc` | `mvn verify`: driver compile + registration/live tests | **failed first CI run; locally verified after fixes (Temurin JDK 17 + Maven, tests 2/2), CI rerun pending** |
| `odbc` | compile against real unixODBC headers, check exported symbols | **compile check green in first CI run** (driver is still an explicit `SQL_ERROR` skeleton; compile-only is the honest check) |
| `docker` | build image, run container, wait `/v1/health`, authenticated REST create/insert/select smoke test, `docker compose config` + build studio/demo-game images | **failed first CI build; C toolchain fix applied, rerun pending** (no Docker daemon locally; entrypoint/env proven natively, see below) |

### Live-server contract

Inspected in each test suite: the Go/Java/Kotlin/PHP/.NET/Swift/Dart
SDKs and the JDBC test do **not** spawn a server. Their live tests
connect to an already-running server using `VAZI_TEST_PORT` +
`VAZI_PASSWORD` as user `admin` (and skip if the port is unset — CI
always sets it, so a green job means the live test really ran; check
the test output counts on first run to confirm none silently
skipped). The composite action `.github/actions/start-vazi` builds
`vazi-server`, starts it on 127.0.0.1:17654 (VZP) / 17655 (HTTP)
with a throwaway data dir and CI-only admin password, and waits for
`/v1/health`. TypeScript/Python/integrations tests spawn
`target/debug/vazi{,-server}` themselves, so those jobs only build
the binaries.

The seven SDK jobs are separate jobs, not a matrix: each needs a
different official setup action (`setup-go`, `setup-java`,
`setup-gradle`, `setup-php`, `setup-dotnet`, `setup-swift`,
`setup-dart`, all pinned to major versions) and a different test
command. A matrix would be conditional-step spaghetti.

### Static fixes made while wiring CI (uncompiled, labelled in code)

- PHP: `composer.json` autoload gained a `classmap` over `src/` —
  `Client.php`/`Values.php` each define several `Vazi\` classes and
  pure PSR-4 would fatal on `ConnectOptions`/`Money` (used before
  `Client`/`Values` load). Added missing `phpunit.xml.dist`.
- Kotlin: test deps changed to `kotlin("test-junit5")` + Jupiter
  engine/launcher — `tasks.test` uses the JUnit Platform, plain
  `kotlin("test")` targets JUnit 4.
- Go: module path corrected to
  `github.com/Ibrahim35pe/vazi/sdk/go` (example import, README, and
  the CLI codegen template that emitted the old path).
- JDBC: `VaziMoney` gained `of()` + `equals`/`hashCode` (value
  type without them never compares equal after a round trip); new
  driver test mirroring the SDK live-conformance shape.

## `.github/workflows/release.yml` (tag `v*` / manual)

- Tag push: version check against the tag, release binaries for
  Linux x86_64 / macOS arm64 / Windows x86_64 (`.tar.gz`/`.zip` with
  LICENSE/README/CHANGELOG), SPDX SBOM via Syft, `SHA256SUMS`, and a
  **draft** GitHub Release. Nothing is published automatically;
  Ibrahim reviews and publishes the draft.
- Registry jobs (crates.io, npm, PyPI, Maven Central, NuGet,
  pub.dev, GHCR, VS Code Marketplace) run **only** when all of:
  manual `workflow_dispatch` on a `v*` tag ref,
  `publish_registries=true`, the protected `release` environment
  approves (configure required reviewers in repo settings), and the
  registry secret exists (each job fails closed without it).
- Packagist and Go modules have no push step — they index the repo
  and tags. SwiftPM likewise consumes git tags (see
  `packaging/PUBLISHING.md` for the sub-directory manifest problem).

## Docker

`Dockerfile` is multi-stage (pinned `rust:1-slim-bookworm` build,
`debian:12-slim` runtime), non-root (`vazi`, uid 10001), `VOLUME
/data`, env-driven config (`VAZI_ADMIN_PASSWORD` required on first
run; TLS via `VAZI_TLS_CERT`/`VAZI_TLS_KEY` or
`VAZI_TLS_SELF_SIGNED=true`, `VAZI_TLS_REQUIRE=true` to refuse
plaintext — TLS is implemented via rustls; the old "TLS planned"
comment was stale), and a `HEALTHCHECK` against the public
`GET /v1/health` (HTTPS-aware when TLS is on).

`docker-compose.yml` runs three services, ports bound to loopback:
`vazi` (7654/7655, Studio+Portal embedded at `/studio/`,
`/portal/`), `studio` (8078, standalone UI + `/v1` proxy —
`studio/serve.mjs`, needed because REST sends no CORS headers), and
`demo-game` (8077, صيّاد النجوم). The admin password has a loud
DEV-ONLY default; override `VAZI_ADMIN_PASSWORD` before real use.

**Image status: first CI build failed; fix applied, successful build
pending rerun.** Proven
natively instead: `cargo build --release -p vazi-cli -p
vazi-server`, then the release `vazi-server` run with the image's
exact env (`VAZI_HOST/PORT/HTTP_PORT/DATA_DIR/ADMIN_PASSWORD`) on a
temp data dir, `/v1/health` + authenticated REST query verified,
plus the studio proxy serving the UI and proxying `/v1/health`.

## First-run checklist for Ibrahim

1. Push the updated folder to Ibrahim's repository; watch the CI rerun.
2. Confirm Dart, PHP, Swift, Kotlin/Gradle, JDBC and Docker now pass,
   and confirm live tests ran (not skipped) in each SDK job log.
3. Create the `release` environment with required reviewers before
   ever dispatching a registry publish.
4. Registry accounts/secrets: `packaging/PUBLISHING.md`.
