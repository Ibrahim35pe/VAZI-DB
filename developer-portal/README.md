# VAZI Developer Portal (Phase 11)

Zero-dependency vanilla HTML/CSS/JS, no build step. The pages in this
directory are **embedded into `vazi-server`** (`crates/vazi-server/src/static_files.rs`)
and served at `http://127.0.0.1:7655/portal/` — they always match the
server version and need no filesystem access at runtime.

Pages: home, getting started, installation, SQL reference, schema
evolution (§27), SDK docs (Rust/TypeScript/Python ✅ tested; Go/Java/
Kotlin/PHP/.NET/Swift/Dart ⛔ UNTESTED-NO-TOOLCHAIN), API reference,
compatibility matrix, downloads/releases (everything **NOT PUBLISHED**),
client-side search (EN+AR), and the SQL Playground.

Playground: real SQL against a real server via REST `POST /v1/query`.
Sandbox = dedicated `playground_*` tables in that server's database
(one database per server process — stated on the page), with sample
data, a schema-revision pin selector, and a one-click §27 migration
demo (1050 cents ⇄ 10.50 USD + cross-version writes) driving the real
migration REST endpoints. Needs an admin API token; if the server is
down the page shows exact start instructions. Token lives in
`sessionStorage` only.

Arabic/English toggle with RTL (`assets/portal.js`, persisted in
`localStorage`), responsive layout, CSP `default-src 'self'`.

Tests (spawn the real server binary, fetch pages, link-check, run the
playground SQL + §27 sequence live):

```sh
cargo build -p vazi-server
node --test developer-portal/tests/portal.test.mjs
```
