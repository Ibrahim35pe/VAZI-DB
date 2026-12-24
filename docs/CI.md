# CI and release automation

Vazi DB is checked by GitHub Actions on every push and pull request,
and can also be run manually. Each job verifies one surface of the
project end to end: the Rust workspace, every language SDK against a
live server, the framework integrations, the JDBC/ODBC drivers, and
the Docker image.

## Continuous integration

| Job | What it checks |
|---|---|
| `versions` | All 32 package manifests agree on the release version |
| `rust` | `cargo fmt --check`, Clippy with `-D warnings`, workspace build, `cargo test --workspace` |
| `typescript-sdk` | Server + CLI build, SDK test suite, `npm pack --dry-run` publishing shape |
| `python-sdk` | Server + CLI build, unit tests, sdist/wheel build |
| `integrations-typescript` | Express, Fastify, Drizzle, GraphQL and Prisma integration tests |
| `integrations-python` | DB-API, SQLAlchemy, Flask, FastAPI and Django integration tests |
| `sdk-go` | `go vet` and `go test`, including live-server conformance |
| `sdk-java` | Maven verify, including live-server conformance |
| `sdk-kotlin` | Gradle test (Gradle 8.7), including live-server conformance |
| `sdk-php` | Composer install and PHPUnit, including live-server conformance |
| `sdk-dotnet` | `dotnet test` including live-server conformance, plus the example build |
| `sdk-swift` | `swift test` including live-server conformance, with OpenSSL headers for TLS on Linux |
| `sdk-dart` | `dart analyze` and `dart test`, including live-server conformance |
| `jdbc` | Driver compile, registration and live tests via Maven |
| `odbc` | Build against real unixODBC + OpenSSL headers, run the full live test harness (plaintext + TLS-required servers), and smoke-test through the unixODBC driver manager (`isql`) |
| `docker` | Image build, container start, `/v1/health` readiness, authenticated REST create/insert/select smoke test, Compose validation, Studio and demo-game image builds |

### Live-server conformance

The Go, Java, Kotlin, PHP, .NET, Swift and Dart SDKs and the JDBC
driver are tested against a real running server, not mocks. CI builds
`vazi-server`, starts it on 127.0.0.1:17654 (VZP) / 17655 (HTTP) with
a throwaway data directory, waits for `/v1/health`, and passes the
endpoint to the suites through `VAZI_TEST_PORT` and `VAZI_PASSWORD`.
The TypeScript and Python suites spawn the server and CLI binaries
themselves. Each SDK runs as its own job with its official toolchain
setup action, so every language is verified the way its developers
build it.

## Release automation

Pushing a `v*` tag builds release binaries for Linux x86_64, macOS
arm64 and Windows x86_64 (`.tar.gz` / `.zip` with LICENSE, README and
CHANGELOG), generates an SPDX SBOM and `SHA256SUMS`, and prepares a
draft GitHub Release for review.

Registry publishing is a deliberate, gated step: it runs only from a
manual dispatch on a `v*` tag with `publish_registries=true`, after
approval in the protected `release` environment, and each registry
job requires its own secret. The Rust crates are published on
crates.io and the TypeScript package on npm as `@vazi/database`.

## Docker

The `Dockerfile` is multi-stage (pinned `rust:1-slim-bookworm` build,
`debian:12-slim` runtime), runs as a non-root user (`vazi`, uid
10001), stores data in the `/data` volume, and is configured through
environment variables:

- `VAZI_ADMIN_PASSWORD` — required on first run.
- `VAZI_TLS_CERT` / `VAZI_TLS_KEY` — serve TLS with your certificate,
  or `VAZI_TLS_SELF_SIGNED=true` for a generated development
  certificate; `VAZI_TLS_REQUIRE=true` refuses plaintext connections.

A `HEALTHCHECK` polls the public `GET /v1/health` endpoint
(HTTPS-aware when TLS is on).

`docker-compose.yml` runs three services with ports bound to the
local interface: `vazi` (7654/7655, with Studio and the Developer Portal
embedded at `/studio/` and `/portal/`), `studio` (8078, standalone UI
with a `/v1` proxy) and `demo-game` (8077). Set
`VAZI_ADMIN_PASSWORD` to your own value before real use.
