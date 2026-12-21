# VAZI-DB — release-candidate notes

Last updated: 2026-12-21 (production-hardening Phase 5).
Companion to `docs/LIMITS.md` (what is not claimed) and
`SECURITY.md` (security posture). This file tracks what stands
between the current tree and calling a build a release candidate.
It is a checklist with honest status, not a release announcement.

## Where things stand

- Version: v0.1.0. The 17 Rust crates are published on crates.io
  (2026-12-21, verified live). Other registries (npm, PyPI, NuGet,
  pub.dev, Packagist, Docker Hub) are **not** published — they still
  need Ibrahim's accounts; package names were unused when last
  checked, which is not a reservation. See
  `docs/PUBLISHING_STEPS_AR.md`.
- Hardening phases 1–4 (2026-12-21) are in this tree: secure
  defaults (non-loopback plaintext refused), memory/storage work,
  distributed work (loopback/multi-process proof only), and Phase 4
  benchmarks vs SQLite/PostgreSQL. Phase 5 (this pass) adds fuzz
  targets for record/value encoding and the WAL codec, a
  fuzz/audit CI workflow file, `docs/LIMITS.md`, and unified test
  statistics. Additions only; no existing feature removed.
- Test statistics: **557 Rust tests passed, 4 failed, 2 ignored at
  Phase 5 (2026-12-21)**, full `cargo test --workspace
  --no-fail-fast` run. The 4 failures are timing-sensitive: 3
  replication loopback tests that also fail on the pre-Phase-5 tree
  (f7125a8) in this environment, and 1 pool eviction test that
  passes when run alone. They must be green (or root-caused) in CI
  before a production release; they are not Phase 5 regressions by
  the evidence available.

## RC gates (all must be true before "release candidate")

- [ ] Phase 5 full test run green in CI (locally 557 passed / 4
      timing-sensitive failures / 2 ignored, see above); final
      count recorded above and in README.
- [ ] CI green on the exact RC commit (all 16 jobs), not just a
      nearby commit.
- [ ] `.github/workflows/fuzz-audit.yml` uploaded to GitHub **by
      Ibrahim himself** (the GitHub connector/app refuses workflow
      files; Muse cannot land it) and its first run green:
      `cargo audit` clean on both lockfiles + short fuzz pass.
      Locally on 2026-12-21 `cargo audit --deny warnings` was clean
      for `Cargo.lock` (78 deps) and `fuzz/Cargo.lock` (38 deps),
      and the fuzz harness ran clean — but that is local proof, not
      CI proof.
- [x] Decoder recursion fixed in Phase 5: `decode_value` rejects
      ARRAY nesting beyond 128 levels (was: stack-overflow abort at
      depth ~20,000, measured 2026-12-21); SQL parser nesting was
      already capped at 64. Regression test in vazi-types.
- [ ] `docs/LIMITS.md` reviewed against the RC tree (memory ceiling
      ≈2.9 KiB/row, 10M rows not completed, multi-host not proven,
      blobs/PITR bounds, plaintext-at-rest default, no CRL/OCSP).
      No README/website claim may contradict it.
- [ ] Backup/restore rehearsal on the RC build (create, verify,
      restore, PITR to LSN) with the actual operator commands.
- [ ] Upgrade path checked: a database created by the published
      v0.1.0 crates opens and serves under the RC build (and the
      reverse, or the downgrade limit is documented).

## Explicitly not RC gates (documented limits, not blockers)

These stay true for the RC and must be stated wherever the RC is
presented; they do not block an honestly-labelled RC:

- Multi-host/WAN distribution is unproven
  (`docs/MULTI_HOST_TEST_PLAN.md` not yet executed on independent
  machines). The RC is a single-host / loopback-proven build.
- RAM-resident versions cap practical dataset size
  (≈2.9 KiB/row measured; 10M rows needs ≈29 GiB extrapolated).
- Encryption at rest is opt-in (plaintext at rest by default);
  streaming blobs are plaintext, node-local, outside
  backup/PITR/replication.
- Termux/Android and Windows/macOS are source-build paths, not
  device/platform-verified binaries.
- Fuzzing is deterministic mutation fuzzing, not coverage-guided;
  no external security audit.

## Fuzz/audit workflow upload (Ibrahim, one time)

1. On GitHub, open the VAZI-DB repo → **Add file → Create new
   file** (or upload) at path `.github/workflows/fuzz-audit.yml`
   with the exact contents of that file from this tree. (Git push
   from your own machine also works.)
2. It then runs automatically: short fuzz + `cargo audit` on every
   pull request, longer fuzz weekly and on manual dispatch
   (Actions → "Fuzz + audit" → Run workflow).
3. If a fuzz job fails, download the `fuzz-failures` artifact from
   the run — it contains the exact input that panicked, named with
   its seed and iteration, so it reproduces locally with
   `cargo run --release --manifest-path fuzz/Cargo.toml -- --seed <seed> --iterations <iteration+1>`.
