# VAZI fuzz harness

Deterministic mutation fuzzing for the two parsers that face untrusted
input, using only existing public APIs and no external crates:

- **SQL**: `vazi_sql::parser::parse_all` + `parse_expr_only`
  (+ `count_parameters`, AST `Debug` formatting)
- **VZP/1**: `vazi_protocol::read_frame` at several `max_frame`
  values, payload `Reader`, and the Hello/HelloOk/AuthOk/ErrorMessage
  decoders; plus property checks (encode→read round-trip identity,
  tampered payload/CRC always rejected, truncation always rejected)

A seeded xorshift64* PRNG makes runs reproducible: same `--seed` and
`--iterations` produce the same cases. A panic, round-trip violation,
or accepted tampered frame writes the exact input to `fuzz/fuzz-failures/`
and exits nonzero.

```bash
export PATH=$HOME/.cargo/bin:$PATH
cargo run --release --manifest-path fuzz/Cargo.toml -- \
  --seed 1 --iterations 100000            # both targets
cargo run --release --manifest-path fuzz/Cargo.toml -- \
  --seed 42 --iterations 50000 --target sql
./fuzz/run.sh                            # a few seeds, both targets
```

Corpus seeds live in `fuzz/corpus/sql/*.sql` and `fuzz/corpus/evp/*.hex`
(hex-encoded frames); add regression inputs there. This crate is
detached from the main workspace (`[workspace]` in its Cargo.toml) so
it never changes shipped workspace members or the root Cargo.lock.

Every corpus seed is also run verbatim before mutation (regression
pass). `corpus/sql/known-failures/` holds minimized inputs for bugs
not yet fixed and is intentionally not loaded; move a file up into
`corpus/sql/` once fixed. Currently there:
`regression-param-overflow.sql` (`SELECT $99999999999999999999999999`)
panics the lexer at `crates/vazi-sql/src/parser.rs` (`parse().unwrap()`
on the `$n` parameter number, PosOverflow) — found by this harness at
seed 1, iteration 37344. The fix is to map that parse error to a
syntax error like the `$0` case below it.

Known limit: deeply nested expressions recurse in the SQL parser, so
generated nesting is capped (`--max-nesting`, default 200). Measured
2026-12-19: paren/COALESCE/NOT nesting parses at depth 1000–1200 via
the CLI (main-thread stack), but the fuzz binary aborts with stack
overflow at `--max-nesting 2000`. Server connection threads have
smaller stacks than the main thread, so adversarial nesting is a
plausible remote DoS against the server; a depth limit in the parser
would close it. The harness proves panic-freedom within the cap, not
beyond it.
