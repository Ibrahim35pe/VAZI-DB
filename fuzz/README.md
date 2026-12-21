# VAZI fuzz harness

Deterministic mutation fuzzing for the parsers/codecs that face
untrusted or on-disk input, using only existing public APIs and no
external crates:

- **SQL** (`--target sql`): `vazi_sql::parser::parse_all` +
  `parse_expr_only` (+ `count_parameters`, AST `Debug` formatting)
- **VZP/1** (`--target evp`, alias `vzp`): `vazi_protocol::read_frame`
  at several `max_frame` values, payload `Reader`, and the
  Hello/HelloOk/AuthOk/ErrorMessage decoders; plus property checks
  (encode→read round-trip identity, tampered payload/CRC always
  rejected, truncation always rejected)
- **Record/value encoding** (`--target record`, added Phase 5):
  `vazi_types::decode_value` / `decode_record` on mutated encodings.
  Anything accepted must re-encode to a canonical fixed point
  (decode∘encode∘decode == encode∘decode; byte identity with the
  input is *not* required — bool bytes and quantity units normalise,
  duplicate field ids collapse), `encoded_value_len` /
  `encoded_record_len` must match the real encoding, and the
  sortable/composite key encoders must not panic on decoded values.
  Structured random values/records (all 28 value variants, nested
  arrays) must round-trip exactly.
- **WAL codec** (`--target wal`, added Phase 5):
  `vazi_wal::codec::{compress,decompress,compress_if_smaller}`
  round-trips and wrong-`expected_len` rejection, the frame scanners
  `frames_in_snapshot` / `snapshot_range` (ranges in bounds, LSNs
  strictly increasing, the two scanners agree, encrypted header
  without a key errors), and periodic `vazi_wal::replay` of mutated
  bytes through a temp file (`valid_len` in bounds, fail-closed on
  encrypted-without-key). WAL seeds include a real WAL built through
  `WalWriter` (Begin/Put incl. a compressible kind-7 Put/Delete/
  Commit/Checkpoint).

A seeded xorshift64* PRNG makes runs reproducible: same `--seed` and
`--iterations` produce the same cases. A panic, round-trip violation,
or accepted tampered frame writes the exact input to
`fuzz/fuzz-failures/` and exits nonzero.

```bash
export PATH=$HOME/.cargo/bin:$PATH
cargo run --release --manifest-path fuzz/Cargo.toml -- \
  --seed 1 --iterations 100000            # all four targets
cargo run --release --manifest-path fuzz/Cargo.toml -- \
  --seed 42 --iterations 50000 --target record
cargo run --release --manifest-path fuzz/Cargo.toml -- \
  --seed 42 --iterations 50000 --target wal
./fuzz/run.sh                            # a few seeds, all targets
```

CI: `.github/workflows/fuzz-audit.yml` runs a short fuzz pass on
pull requests and a longer one on a weekly schedule / manual dispatch,
plus `cargo audit`. Note: that workflow file must be uploaded to
GitHub by Ibrahim himself — the GitHub connector refuses workflow
files (see the header comment in the workflow).

Corpus seeds live in `fuzz/corpus/sql/*.sql`,
`fuzz/corpus/evp/*.hex`, `fuzz/corpus/record/*.hex` and
`fuzz/corpus/wal/*.hex` (hex-encoded bytes); add regression inputs
there. Every corpus seed is also run verbatim before mutation
(regression pass). This crate is detached from the main workspace
(`[workspace]` in its Cargo.toml) so it never changes shipped
workspace members or the root Cargo.lock.

`corpus/sql/regression-param-overflow.sql`
(`SELECT $99999999999999999999999999`) used to panic the lexer
(`parse().unwrap()` on the `$n` parameter number, PosOverflow; found
by this harness at seed 1, iteration 37344). The parser now maps that
to a `parameter number too large` syntax error, so the file moved
from `corpus/sql/known-failures/` into `corpus/sql/` in Phase 5 and
runs in every regression pass.

Known limits (see also `docs/LIMITS.md`):

- This is mutation fuzzing, not coverage-guided fuzzing
  (no libFuzzer/AFL); short CI runs prove panic-freedom on the
  sampled cases, nothing more.
- Deeply nested expressions recurse in the SQL parser, so generated
  nesting is capped (`--max-nesting`, default 200). Measured
  2026-12-19: paren/COALESCE/NOT nesting parses at depth 1000–1200
  via the CLI (main-thread stack), but the fuzz binary aborts with
  stack overflow at `--max-nesting 2000`.
- `decode_value`/`decode_record` cap ARRAY nesting at 128 levels
  (`MAX_VALUE_NESTING_DEPTH`, Phase 5). Before the cap, a crafted
  nested-array value aborted with stack overflow at depth ~20,000
  (~100 KiB, measured 2026-12-21); the regression test lives in
  vazi-types. Record inputs here remain capped at 4 KiB.
