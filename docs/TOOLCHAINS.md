# Toolchains available on the build machine

Checked 2026-12-19 (Phase 0+1 build).

| Tool | Status | Version / notes |
|---|---|---|
| rustc | ✅ available | 1.100.1 (20ddd0171 2026-11-25), at `~/.cargo/bin` (not on default PATH) |
| cargo | ✅ available | 1.100.1 (3acc79c0c 2026-11-05) |
| clippy | ✅ available | 0.1.100 |
| rustfmt | ✅ available | 1.11.0-stable |
| node | ✅ available | v24.22.1 |
| python3 | ✅ available | 3.12.3 |
| git | ✅ available | 2.43.0 |
| go | ❌ not found | SDK work for Go needs installation later |
| java | ❌ not found | Java/Kotlin SDK needs installation later |
| php | ❌ not found | PHP SDK needs installation later |
| dotnet | ❌ not found | .NET SDK needs installation later |
| swift | ❌ not found | Swift SDK needs installation later |
| dart | ❌ not found | Dart/Flutter SDK needs installation later |
| docker | ❌ not found | container packaging needs another route |

Implication: the Rust core (Phase 0+1) builds and tests fully here with
zero external crates (offline-safe). Client SDKs for the missing languages
cannot be compiled/tested on this machine until their toolchains exist —
they must not be claimed as done before then.
