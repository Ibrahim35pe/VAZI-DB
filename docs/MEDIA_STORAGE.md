# Vazi DB — Media storage (images, audio, video in the database)

Store media files directly in a `BINARY` column — no separate file
store, no object-storage sidecar to keep in sync with your rows.
A single `BINARY` value of **128 MiB** round-trips out of the box
(insert, select, crash-recovery reopen), verified by an explicit
test (below). Records default to a **256 MiB** cap and can be
configured up to a **1 GiB** hard cap.

```sql
CREATE TABLE media (
  id    BIGINT PRIMARY KEY,
  name  TEXT,
  mime  TEXT,          -- 'image/png', 'audio/mpeg', 'video/mp4', ...
  data  BINARY         -- the file itself
);
-- Bind the file bytes as a parameter ($1) from your SDK/embedded
-- code; do not paste media into SQL text.
INSERT INTO media VALUES (1, 'clip.mp4', 'video/mp4', $1);
SELECT data FROM media WHERE id = 1;
```

Keep metadata (`name`, `mime`, size, your own hash) in ordinary
columns so listings never need to touch the payload, fetch payloads
by primary key with `LIMIT 1`, and do not put an index on the media
column itself (index keys are capped at about one page; an indexed
media column would also copy the value into the in-memory tree).

## Limits (old → new)

Before this change the record cap was a fixed 64 MiB, the native
protocol frame defaulted to 16 MiB with a 64 MiB hard cap, and the
HTTP body default was 1 MiB — a 100 MB video could not be stored or
moved at all. Now:

| Limit | Default | Hard cap / ceiling | Configure with |
|---|---|---|---|
| Record encoded size (write cap; a row incl. its `BINARY` value) | **256 MiB** | 1 GiB | server `max_record_bytes`, env `VAZI_MAX_RECORD_BYTES`, embedded `DatabaseConfig::max_record_bytes` |
| VZP/1 frame payload (native protocol, parameters + result rows) | **160 MiB** | 1 GiB + 16 MiB | server `max_frame`, env `VAZI_MAX_FRAME` |
| HTTP request body / WebSocket message (JSON, media is base64: 128 MiB → ~171 MiB) | **192 MiB** | 1.5 GiB | server `max_request_bytes`, env `VAZI_MAX_REQUEST_BYTES` |
| PostgreSQL-wire message (bytea in hex text: 128 MiB → 256 MiB) | 320 MiB (fixed) | — | — (startup packets stay capped at 1 MiB) |
| Consensus (Raft) frame (replicated SQL text) | 320 MiB (fixed) | — | — (trusted network only, as before) |
| WAL frame payload (replay acceptance) | 1 GiB + 1 MiB (fixed) | — | follows the record hard cap |
| Overflow chain | 8112 payload bytes per 8 KiB page (~16.5k pages per 128 MiB) | bounded by the record caps above | — |
| Buffer pool | 256 pages = 2 MiB | — | `DatabaseConfig::buffer_pool_pages` (embedded); pool size does **not** limit record size — overflow pages stream through it |
| Change-log inline value | 1 MiB | — | larger values become a placeholder (below) |

Notes:

- The record cap is on the **encoded record** (all columns of the
  row version), which is why the default is 256 MiB while the
  marketed single-value size is 128 MiB: a 128 MiB value plus its
  metadata columns fits with room to spare. A value close to
  256 MiB also fits if the rest of the row is small.
- The write cap is enforced on insert/update (`RecordTooLarge`,
  never truncated). **Lowering the cap never strands existing
  data**: reads, WAL replay and vacuum enforce only the 1 GiB hard
  cap, so records written under a higher cap stay readable.
- An invalid `VAZI_MAX_RECORD_BYTES` (non-numeric, 0, or above
  1 GiB) fails the open loudly instead of being silently ignored.
- To move records larger than ~128 MiB over the network, raise
  `max_frame` / `max_request_bytes` to match (base64/hex expansion
  included). On untrusted networks consider *lowering* all three
  caps: every frame/body/record is materialised in RAM (next
  section), so the caps are also your per-request memory bound.

## Honest memory model — values are materialised, not streamed

There is **no streaming blob API**. A media value exists whole in
RAM at several points: the client parameter, the MVCC version
chain, the encoded record, the WAL frame payload, and the result
row. Overflow pages are written/read chunk-by-chunk (8112 bytes at
a time through the buffer pool), and the size check, WAL append and
frame write no longer make extra whole-value copies — but the value
itself is never streamed from disk to socket.

Measured on the build VM (debug build, `media_storage` test,
128 MiB payload, exact-byte + CRC-32 verification):

| Step | Time |
|---|---|
| Insert + commit (WAL fsync + overflow write) | ~3.0 s |
| Select + verify | ~0.9 s |
| Reopen without checkpoint (WAL replay) + select + verify | ~4.8 s |
| Peak RSS of the test process (incl. the test's own payload copies) | ~0.9 GiB |

So budget **several times the value size** of RAM per concurrent
large write/read, not 1×. Two structural facts matter more:

1. **The MVCC engine keeps every row version in RAM while the
   database is open** (version chains are loaded on open). Media
   rows are therefore RAM-resident for the life of the process:
   100 × 128 MiB videos ≈ 12.8 GiB of resident data, plus dead
   versions until vacuum. Vazi media storage suits embedded /
   single-node apps with a bounded media set; it is not a
   disk-backed object store for unbounded libraries.
2. **WAL replay reads the whole WAL into RAM** and vacuum scans
   all records into RAM. Checkpoint regularly (truncates the WAL)
   and vacuum after replacing/deleting large media, or reopen and
   vacuum peaks grow with total media size.

Disk amplification, plainly: a committed 128 MiB insert occupies
~128 MiB of overflow pages **plus** a ~128 MiB WAL frame until the
next checkpoint; updating it keeps the old version (another
~128 MiB) until vacuum. Encryption at rest works unchanged
(page/frame sealing is per-page/per-frame).

## Change feed behaviour for large values

The durable change log does **not** copy media payloads. Values
over 1 MiB appear in change events as a placeholder text value:

```
<vazi:large-value-omitted type=binary bytes=134217728 crc32=0f0ed868>
```

Subscribers fetch the row by primary key when they need the bytes;
the length + CRC-32 let them verify what they fetched. (Before
this, every large insert would also have persisted a hex copy —
2× the value — in the change log.)

## Proof

```bash
# Regular suite: 32 MiB round-trip + WAL-replay reopen,
# change-log placeholder asserted.
cargo test -p vazi-sql --test media_storage

# Full 128 MiB proof (ignored by default; allocates ~1 GiB peak):
cargo test -p vazi-sql --test media_storage -- --ignored --nocapture
```

The 128 MiB test stores a deterministic pseudo-random payload,
verifies exact bytes and CRC-32 (`0f0ed868` for the test seed)
after insert/select, drops the database **without checkpoint**,
reopens (committed insert replayed from the WAL — a
drop-and-reopen simulation, not a kill -9 test), and verifies
again. Cap configuration and lowered-cap readability are unit
tested in `vazi-storage`; frame/config defaults in
`vazi-protocol` / `vazi-server`.
