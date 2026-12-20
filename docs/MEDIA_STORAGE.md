# Vazi DB — Media storage (images, audio, video in the database)

Two ways to store media, with different memory models:

1. **`BINARY` column** (this section): the value lives in the row,
   transactional with your metadata. A single value of **128 MiB**
   round-trips out of the box (insert, select, crash-recovery
   reopen), verified by an explicit test (below). Records default
   to a **256 MiB** cap and can be configured up to a **1 GiB**
   hard cap. The value is materialised whole in RAM on client and
   server — see "Honest memory model" below.
2. **Streaming blobs** (chunked upload/download over HTTP, see
   "Streaming blobs" below): the blob is a standalone object
   referenced by id, transferred one bounded chunk at a time
   (default 1 MiB per request, hard cap 8 MiB), so neither side
   ever holds the whole value in RAM. Default max blob size
   1 GiB. Not transactional with a row insert and not replicated —
   read the honest limits in that section before choosing it.

Store media files directly in a `BINARY` column — no separate file
store, no object-storage sidecar to keep in sync with your rows.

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

## Honest memory model — `BINARY` values are materialised

For the `BINARY`-column path there is no streaming: a media value
exists whole in RAM at several points — the client parameter, the
MVCC version chain, the encoded record, the WAL frame payload, and
the result row. Overflow pages are written/read chunk-by-chunk
(8112 bytes at a time through the buffer pool), and the size check,
WAL append and frame write no longer make extra whole-value
copies — but the value itself is never streamed from disk to
socket. If that memory profile does not fit, use streaming blobs
(next section), whose per-request memory is bounded by the chunk
size on both sides.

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

## Proof (`BINARY` column)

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

## Streaming blobs — chunked upload/download, bounded memory

For media too large to materialise (or too many concurrent
transfers), the HTTP API moves blobs in sequential chunks. Each
request/response body is at most the negotiated chunk size, so
per-transfer RAM on the server and in the SDKs is bounded by one
chunk (plus small fixed buffers), independent of blob size. The
HTTP layer enforces this *before* reading a body: blob chunk
bodies are capped at the 8 MiB hard cap and control bodies at
64 KiB, regardless of the general `max_request_bytes` setting.

A blob is a standalone object referenced by id (`blob_<32 hex>`);
store the id in an ordinary row:

```sql
CREATE TABLE media (
  id      BIGINT PRIMARY KEY,
  name    TEXT,
  mime    TEXT,
  blob_id TEXT          -- streaming blob id, e.g. 'blob_9f2c…'
);
```

There is **no foreign-key enforcement and no transaction spanning
blob commit + row insert**: upload and commit the blob first, then
insert the row referencing it; delete the blob explicitly when the
row goes away. A crash between the two leaves an orphan blob
(listable via `GET /v1/blobs`), never a row pointing at missing
bytes.

### Flow and endpoints

Upload is a session: begin → PUT sequential chunks → commit (or
abort). A short chunk marks the end of the stream. Retrying the
most recent chunk with identical bytes is idempotent (safe after a
lost response); out-of-order/parallel chunk upload is not
supported. `GET` on the session returns `next_chunk` /
`received_bytes` for resume after a client restart. Incomplete
uploads expire after `VAZI_BLOB_UPLOAD_TTL_SECS` (default 3600)
and are swept on server start and on each new upload begin.

| Endpoint | Role | Body / response |
|---|---|---|
| `POST /v1/blobs/uploads` | readwrite/admin | JSON `{name?, content_type?, chunk_size?, expected_size?, expected_crc32?}` → 201 session `{upload_id, blob_id, chunk_size, max_chunk_size, max_blob_bytes, next_chunk, expires_at_micros}` |
| `PUT /v1/blobs/uploads/{upload_id}/chunks/{index}` | readwrite/admin, owner | raw chunk bytes (≤ `chunk_size`), optional `X-Vazi-Chunk-Crc32: <8 hex>` header → `{next_chunk, received_bytes, chunk_crc32, duplicate}` |
| `GET /v1/blobs/uploads/{upload_id}` | owner/admin | session status (resume point) |
| `POST /v1/blobs/uploads/{upload_id}/commit` | readwrite/admin, owner | JSON `{expected_crc32?}` → 201 blob metadata |
| `DELETE /v1/blobs/uploads/{upload_id}` | readwrite/admin, owner | abort; partial data deleted |
| `GET /v1/blobs?limit=` | any authenticated | `{blobs: [metadata…]}` (limit ≤ 1000) |
| `GET /v1/blobs/{id}` | any authenticated | metadata JSON; with `Range: bytes=a-b` → 206 raw span |
| `GET /v1/blobs/{id}/chunks/{index}` | any authenticated | raw chunk + `X-Vazi-Chunk-Crc32` / `X-Vazi-Blob-Crc32` / `Content-Range` headers |
| `DELETE /v1/blobs/{id}` | readwrite/admin, owner/admin | delete blob + metadata |

Metadata: `{id, owner, name, content_type, size, chunk_size,
chunk_count, crc32, chunk_crc32[], created_at_micros}` — CRC-32
(IEEE) as 8 hex digits, per chunk and whole-blob. Commit re-reads
the stored file in 64 KiB pieces and verifies size + whole-blob
CRC-32 before publishing; chunk downloads verify the stored
per-chunk CRC-32 before serving, and the SDKs verify again in
transit and at end-of-download. There is deliberately **no
single-request whole-blob download**: page with chunks or ranges
(each range span ≤ 8 MiB, else 416 with `Content-Range: bytes
*/size`; single ranges only, suffix ranges supported).

### Limits

| Limit | Value |
|---|---|
| Chunk size | default 1 MiB, negotiable 16 KiB – 8 MiB (also clamped to `max_request_bytes`) |
| Max blob size | 1 GiB default, env `VAZI_MAX_BLOB_BYTES` (1 – 16 GiB; invalid values fail server start) |
| Incomplete-upload TTL | 1 h default, env `VAZI_BLOB_UPLOAD_TTL_SECS` |
| Per-request RAM (server + SDK) | one chunk (≤ 8 MiB) + fixed small buffers |
| Rate limiting | same per-identity/IP budget as other HTTP routes (default 600 req/min): a 1 GiB blob at 1 MiB chunks is ~1024 requests each way, so raise `rate_limit_per_minute` or use larger chunks for big media. SDKs retry 429 honouring `Retry-After` (3 attempts). Prefer a Bearer token for chunked transfer: Basic auth re-verifies the password hash on every chunk request |

### SDKs

Rust (`RestClient`): `upload_blob_reader(reader, options)`,
`begin_blob_upload(options) -> BlobWriter` (`Write` + `finish()` /
`abort()`), `blob_chunks(id)` iterator, `blob_reader(id)` (`Read`),
`blob_meta` / `list_blobs` / `delete_blob` / `blob_range`.

```rust
let meta = client.upload_blob_reader(file, &BlobUploadOptions {
    name: Some("clip.mp4".into()),
    content_type: Some("video/mp4".into()),
    chunk_size: Some(1024 * 1024),
    expected_size: None,
})?;
// store meta.id in a row; later:
for chunk in client.blob_chunks(&meta.id)? {
    out.write_all(&chunk?)?;   // each chunk <= 1 MiB, CRC-verified
}
```

TypeScript: `uploadBlob(source, options)` where source is an async
iterable / iterable of `Uint8Array` pieces (a Node `Readable`
works) or a lone `Buffer`, rechunked internally;
`downloadBlobChunks(id)` async generator; `blobMeta` / `listBlobs`
/ `deleteBlob` / `blobRange`; low-level `beginBlobUpload` /
`putBlobChunk` / `commitBlobUpload` / `abortBlobUpload`.

```js
const meta = await client.uploadBlob(fs.createReadStream('clip.mp4'),
  { name: 'clip.mp4', contentType: 'video/mp4', chunkSize: 1024 * 1024 });
for await (const chunk of client.downloadBlobChunks(meta.id)) {
  out.write(chunk);            // each chunk <= 1 MiB, CRC-verified
}
```

Python: `upload_blob(source, ...)` where source is a file-like
object, an iterable of bytes pieces, or lone bytes;
`begin_blob_writer(...)` file-like writer (context manager commits
on clean exit, aborts on exception); `download_blob_chunks(id)`
generator; `blob_reader(id)` file-like reader; `blob_meta` /
`list_blobs` / `delete_blob` / `blob_range`.

```python
with open('clip.mp4', 'rb') as f:
    meta = client.upload_blob(f, name='clip.mp4',
                              content_type='video/mp4',
                              chunk_size=1024 * 1024)
for chunk in client.download_blob_chunks(meta['id']):
    out.write(chunk)           # each chunk <= 1 MiB, CRC-verified
```

In all three SDKs, consume the download iterator/generator fully:
the whole-blob CRC-32 check happens after the last chunk and
surfaces as a final error if the data does not match the metadata.
Upload helpers abort the session best-effort on error so no
partial blob is left behind.

### Storage, durability, honest limits

- Layout: `<data_dir>/blobs/<id>.blob` + `<id>.meta.json`;
  in-flight uploads in `<data_dir>/blobs/uploads/<upload_id>.part`
  + metadata. Each chunk is appended and fsynced before the
  session metadata advances, metadata writes are tmp-file + rename
  + fsync, and commit renames the data file into place after
  verification — a crash leaves at worst an expired upload or an
  orphan file, which the next server start sweeps.
- **Not in the WAL, not replicated by consensus, and not included
  in hot backups** (which copy the database files): back up
  `<data_dir>/blobs/` alongside the database. In consensus (Raft
  HA) mode blob mutations are refused with 501 instead of silently
  diverging node-local files (reads stay node-local); store media
  in a `BINARY` column there, which replicates. The row referencing
  a blob replicates; the blob does not (yet).
- **Plaintext on disk.** While encryption at rest is enabled for
  the database, blob endpoints refuse with 501 rather than store
  media unencrypted next to an encrypted database. Use the
  `BINARY`-column path if you need encryption at rest today.
- **No per-blob ACLs**: any authenticated identity can read
  committed blobs and list metadata (like table data for a
  read-only role); only the owner identity (or an admin) can drive
  an upload session or delete a blob. Upload/commit/abort/delete
  require the readwrite or admin role; read-only identities can
  download. The same Bearer/Basic auth and rate limits as the rest
  of the HTTP API apply; plain HTTP is loopback/trusted-networks
  only, as elsewhere.
- One store-wide lock serialises individual chunk operations (not
  whole transfers): concurrent transfers interleave chunk by
  chunk, but a single chunk write/read briefly excludes others.
- Blob bytes are not indexed, not in the change feed, and not
  visible to SQL — SQL sees only the id you store.

### Proof (streaming blobs)

```bash
# Server store unit tests (sequential/oversize/CRC/expiry/owner rules):
cargo test -p vazi-server --lib blob::

# Rust SDK end-to-end vs a live server (roles, range, abort, 413s):
cargo test -p vazi-rs --test blob_streaming

# >100 MiB heavy proof (ignored by default): 128 MiB + 12,345 bytes
# generated on the fly (never materialised in the test), uploaded
# in 1 MiB chunks, downloaded chunk-by-chunk with per-byte pattern
# + CRC-32 verification and a chunk-size bound asserted per chunk.
# Measured on the build VM (debug build, token auth): upload
# ~15.3 s, download+verify ~10.5 s for the 129 chunks.
cargo test -p vazi-rs --test blob_streaming -- --ignored --nocapture

# TypeScript / Python client unit tests (rechunk bounds, CRC,
# upload/download/abort flows against a fake transport):
node --test sdk/typescript/test/blob.test.js
python3 -m unittest discover -s sdk/python/tests -p 'test_blob.py'
```
