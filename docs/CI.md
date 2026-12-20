# CI and release automation

**Status: NOT RUN YET.** No GitHub remote is connected from the build
machine, so neither workflow has ever executed. The first real run
happens on Ibrahim's repo (`github.com/Ibrahim35pe/vazi`) after he
pushes. Rust/TypeScript/Python job commands mirror commands proven
locally; everything else is a first compilation and should be
expected to need fixes on first run. Nothing is published anywhere.

## `.github/workflows/ci.yml` (push / pull request / manual)

| job | what it does | proven locally? |
|---|---|---|
| `versions` | `scripts/check-versions.py` — all 32 manifests agree | yes |
| `rust` | `cargo fmt --check`, `clippy -D warnings`, build, `cargo test --workspace` | yes |
| `typescript-sdk` | build server+CLI, `node --test sdk/typescript/test/*.test.js`, `npm pack --dry-run` | yes |
| `python-sdk` | build server+CLI, unittest discovery, build sdist/wheel | yes |
| `integrations-typescript` | `npm ci`, Express/Fastify/Drizzle/GraphQL/Prisma tests | yes |
| `integrations-python` | DB-API/SQLAlchemy/Flask/FastAPI/Django tests | yes |
| `sdk-go` | `go vet ./...`, `go test ./...` incl. live conformance | **no — first compile** |
| `sdk-java` | `mvn verify` incl. live conformance | **no — first compile** |
| `sdk-kotlin` | `gradle test` incl. live conformance (Gradle 8.7 pinned; no wrapper checked in) | **no — first compile** |
| `sdk-php` | `composer install`, PHPUnit incl. live conformance | **no — first compile** |
| `sdk-dotnet` | `dotnet test` incl. live conformance, build example | **no — first compile** |
| `sdk-swift` | `swift test` incl. live conformance | **no — first compile** |
| `sdk-dart` | `dart analyze`, `dart test` incl. live conformance | **no — first compile** |
| `jdbc` | `mvn verify`: driver compile + registration/live tests | **no — first compile** |
| `odbc` | compile against real unixODBC headers, check exported symbols | **no — first compile** (driver is still an explicit `SQL_ERROR` skeleton; compile-only is the honest check) |
| `docker` | build image, run container, wait `/v1/health`, authenticated REST create/insert/select smoke test, `docker compose config` + build studio/demo-game images | **no — first build** (no Docker daemon locally; entrypoint/env proven natively, see below) |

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

**Image status: UNBUILT** until the CI docker job builds it. Proven
natively instead: `cargo build --release -p vazi-cli -p
vazi-server`, then the release `vazi-server` run with the image's
exact env (`VAZI_HOST/PORT/HTTP_PORT/DATA_DIR/ADMIN_PASSWORD`) on a
temp data dir, `/v1/health` + authenticated REST query verified,
plus the studio proxy serving the UI and proxying `/v1/health`.

## First-run checklist for Ibrahim

1. Push to `github.com/Ibrahim35pe/vazi`; watch the CI run.
2. Expect first-compile fixes in the seven SDK jobs, JDBC, ODBC,
   Docker. Confirm live tests ran (not skipped) in each SDK job log.
3. Create the `release` environment with required reviewers before
   ever dispatching a registry publish.
4. Registry accounts/secrets: `packaging/PUBLISHING.md`.
