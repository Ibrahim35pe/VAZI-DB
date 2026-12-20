# Vazi DB — Storage format (v1)

All formats are VAZI's own; no SQLite/Postgres underneath. Zero
external Rust crates.

## Files
| file | contents |
|---|---|
| `data.vazi` | 8192-byte pages; page 0 = meta, rest = slotted heap pages |
| `wal.log` | write-ahead log frames (below) |
| `users.vazi` | PBKDF2-HMAC-SHA256 password records (0600, atomic rename) |
| `tokens.vazi` | SHA-256 API-token hashes (0600, atomic rename) |
| `audit.log` | append-only audit events (0600) |

## Pages
Fixed 8192 bytes. Header: page id, page type (meta/heap/free/overflow/
index), format version (1), page LSN, CRC-32 (IEEE) checksum over the
page. Heap pages are slotted: slot directory + variable-length
records, dead-slot reuse. A record payload is
`record_id u64 LE || encoded record`. Records larger than one page
store a 29-byte stub in the heap slot and their encoded bytes in a
chain of overflow pages (8112 payload bytes each). The write cap is
256 MiB by default, configurable to a 1 GiB hard cap (media storage,
docs/MEDIA_STORAGE.md); larger records are rejected
(`RecordTooLarge`), never truncated. The meta page stores next
record/txn ids, the checkpoint LSN and the vacuum generation.
Corruption is detected by checksum on open and aborts with
`PageCorrupt` (2003) — never silently accepted (derived index pages
are quarantined and rebuilt instead).

## Records & values
Versioned binary encoding (encoding version byte first). Records are
keyed by stable `FieldId`, not column name — renames do not rewrite
records. Types: bool, int16/32/64, uint64, float64, decimal (scaled
i128, exact), text, binary, uuid, json, date, time, timestamp, money
(minor units + currency), percentage, email, phone, geo. Sortable
order-preserving key encodings exist for index keys.

## WAL
Frame: `[payload_len u32 LE][crc32 u32 LE][payload]`;
payload: `[lsn u64][txn u64][kind u8][body]`, kinds Begin / Put
(record_id + encoded record) / Delete / Commit / Abort / Checkpoint.
LSNs are monotonic and never reused, including across checkpoints
(the checkpoint LSN is persisted in the meta page and seeds the writer
on reopen). A transaction is durable iff its Commit frame was fsynced.
Replay stops at the first torn/corrupt tail frame; committed ops are
reapplied idempotently, uncommitted ops discarded.

## MVCC & catalog
Every row version is a heap record with xmin/xmax + commit-sequence
stamps; visibility `xmin_seq <= snapshot < xmax_seq`. Catalog, schema
revision history, transform definitions, compatibility config,
migration state and the durable change log persist as chunked blobs in
VAZI storage itself, WAL-committed atomically. Schema revision
fingerprints (FNV-1a) are verified on load.

## Indexes
B+Tree (own implementation) in memory; index definitions persist in
the catalog. Index pages also persist on disk (bulk-loaded,
checksummed, validated on open; corrupt pages are quarantined and
the index rebuilt from the heap). Index keys larger than ~one page
are not persisted (index stays in-memory, rebuilt on open) — do not
index a media column.

## Backup format (`vazi-backup-v1`)
Directory: checkpointed `data.vazi`, post-checkpoint `wal.log`,
`users.vazi`/`tokens.vazi`/`audit.log` when present, `logical.sql`,
`schema.sql`, `manifest.txt` (`base_lsn`, schema revision, database,
version, file list) and `SHA256SUMS` over every file. WAL archives are
`wal-<first_lsn>-<last_lsn>.log` plus a `.sha256` sidecar. PITR
restores the base and installs archived frames with `lsn <= target`.
