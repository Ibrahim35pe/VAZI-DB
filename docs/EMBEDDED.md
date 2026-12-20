# Vazi DB — embedded mode

VAZI runs in-process as a Rust library: the same storage, MVCC, SQL,
versioned-schema and transform engine as the server, with no network and
no separate process. Depend on the `vazi-sql` crate (zero external
crates in the whole workspace, so this works offline).

```rust
use vazi_sql::{VaziDb, Lang};
use vazi_types::Value;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db = VaziDb::open(std::path::Path::new("./my-db"))?;
    let mut session = db.session();               // pinned to active revision
    session.execute("CREATE TABLE notes (id BIGINT PRIMARY KEY, body TEXT)", &[])?;
    session.execute("INSERT INTO notes VALUES (1, $1)",
                    &[Value::Text("hello".into())])?;
    let rows = session.execute("SELECT body FROM notes WHERE id = 1", &[])?;
    println!("{:?}", rows.rows[0][0]);
    session.disconnect();
    Ok(())
}
```

Runnable: `cargo run -p vazi-sql --example embedded`
(source: `crates/vazi-sql/examples/embedded.rs`).

What embedded mode gives you:

- `VaziDb::open(dir)` / `open_named` / `open_with_encryption` — creates
  or reopens a database directory (`data.vazi` + `wal.log` + sidecars).
- `db.session()` — a session pinned to the active schema revision with a
  lease; `db.connect(ConnectOptions)` pins a specific revision/client
  contract, exactly like a network client (old and new app versions in
  one process, on the same data).
- Full SQL via `session.execute(sql, params)` (`$1` parameters), plus
  every Phase D API: `compat_check`, `explain_schema_diff`,
  `query_as_of_revision`, `replay_workload`, `changes_since_as`,
  `fork_branch`, contracts, TTL, full-text/geo search, materialized
  views, `explain_plain` — see [PHASE_D.md](PHASE_D.md).
- `db.changes_since(...)` / `wait_changes_since(...)` — the durable
  change feed without a WebSocket.
- Threading: `VaziDb` is shared as `Arc<VaziDb>`; give each thread its
  own `Session`. Single process only — do not open the same directory
  from two processes (no multi-process locking).
- Encryption at rest: `open_with_encryption`, or the
  `VAZI_ENCRYPTION_PASSPHRASE` / `VAZI_ENCRYPTION_KEY_HEX` environment
  variables honoured by every entry point.

Limits are the engine's limits (see `docs/FEATURE_STATUS.md`): embedded
mode is not a different, smaller engine.
