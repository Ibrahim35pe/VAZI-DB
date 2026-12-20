# Timed quickstart (fresh directory)

The new-developer path, timed per step, in a throwaway temp dir:

```bash
cargo build            # or set VAZI_SERVER_BIN=/path/to/vazi-server
node examples/quickstart-timed/run.js
```

Steps: start `vazi-server` on a fresh data dir → health → VZP
connect → `CREATE TABLE` → insert/select with `rowsAsObjects` →
least-privilege app user via `createAppUser` (including a denial
check) → `nextRevision()` for a migration manifest → a GraphQL query
against the schema generated from the catalog.

It prints wall-clock milliseconds per step and a total, exits
non-zero on the first failure, and deletes the temp dir afterwards
(`KEEP_DATA=1` keeps it). Use it as a smoke test after SDK/server
changes and to watch time-to-first-query.
