# @vazi/database — Vazi DB TypeScript/Node client SDK (VZP/1 Phase 8 + REST/WS Phase 9)

No dependencies (Node `net`/`tls`); types in `index.d.ts`.

```js
const { VaziClient, money, rowsAsObjects } = require('@vazi/database');
const client = await VaziClient.connect({
  host: '127.0.0.1', port: 7654, username: 'admin',
  password: process.env.VAZI_PASSWORD, schemaRevision: 4, // optional pin
});
const result = await client.query('SELECT price FROM products WHERE id = ?', [uuidValue]);
const rows = rowsAsObjects(result); // [{price: …}] — JSON-safe (see below)
await client.transaction(async (tx) => { await tx.query('UPDATE ...', [money(1275n, 'USD')]); });
await client.close();
```

Value mapping: null/boolean/number (int→Int64, else Float64)/
bigint→Int64/string→Text/Uint8Array→Binary/Date→Timestamp, plus
tagged helpers `money, decimal, uuid, date, time, timestamp,
percentage, geo, email, phone, json, int16, int32, uint64`.
Int64 results come back as `bigint`; money/decimal/uuid as tagged
objects. Errors are `VaziError` with `.code`.

Results are `{columns, rows: [[…]], rowsAffected, message,
pinnedRevision}` — rows are arrays, and `bigint` values make
`JSON.stringify` throw. `rowsAsObjects(result)` zips columns+rows
into plain objects with bigint converted to Number (when it fits the
safe-integer range, else string), recursively for tagged values.
For `SELECT`, `rowsAffected` is the number of rows returned.
`client.pinnedRevision` tracks the session's schema revision and
updates after DDL issued on the same connection (every DDL commits a
new revision).

Example: `examples/basic.js`. Tests: `npm test` (needs built
`target/debug/vazi` + `vazi-server`, or VAZI_CLI_BIN/VAZI_SERVER_BIN).
Protocol: `docs/VZP_PROTOCOL.md`. Plain TCP by default; TLS with
verification via the `tlsCaPath` connect option (Phase B, no
insecure mode). A full app built on this SDK:
`examples/demo-game/` in the repo root.

Phase 9: `RestClient` (query/transactions/changes), `pollChanges`,
`subscribeChanges` (global WebSocket, Node >= 22), query builder
(`select/insertInto/update/deleteFrom`), Express-style
`vaziMiddleware`/`vaziQueryHandler` (tested on plain http;
Express not bundled). Examples: `examples/http-server.js`.
API: `docs/HTTP_API.md`, matrix: `docs/INTEGRATIONS.md`.

## Phase C additions

- **Connection pool** (`Pool`, `PooledClient`): bounded, acquire
  timeout, ping validation, rollback-on-release, `withConnection(fn)`.

## Next-wave ecosystem additions

- `RestClient.nextRevision()` — next free schema revision for a
  migration manifest `to_revision` (max existing + 1, not active + 1).
  Pure form: `nextRevisionFromSchemas(schemas)`.
- `RestClient.createAppUser({username, password, role, grants})` —
  least-privilege app user + validated GRANTs in one call (admin
  identity required; cleans up the user if a grant fails). Recipe in
  `docs/INTEGRATIONS.md`. `appUserGrantStatements(...)` is the pure
  statement builder.
- `RestClient.database(name?)` — tables/columns/indexes of the
  active revision.
- Client-side statement timeout/abort: `client.query(sql, params,
  {timeoutMs, signal})`, prepared `execute(params, {timeoutMs,
  signal})`, `RestClient({timeoutMs})` / `rest.query(sql, params,
  revision, {timeoutMs, signal})`. The server has **no statement
  cancellation API**: on timeout the VZP connection is discarded
  (REST: HTTP aborted), `VaziTimeoutError` (`clientSide: true`) is
  thrown, and the statement may still execute server-side.
- GraphQL + Prisma schema generation live in
  `integrations/typescript/` (`graphql.js`, `prisma.js`).

## Streaming blobs

Chunked upload/download for large media over the REST API, bounded
to one chunk in memory on both sides (default 1 MiB/request, server
hard cap 8 MiB; CRC-32 verified per chunk and whole-blob). See
docs/MEDIA_STORAGE.md "Streaming blobs" for the full contract and
honest limits (not replicated, plaintext files, refused under
encryption at rest).

```js
const meta = await rest.uploadBlob(fs.createReadStream('clip.mp4'),
  { name: 'clip.mp4', contentType: 'video/mp4', chunkSize: 1024 * 1024 });
// store meta.id in a row; later, chunk by chunk:
for await (const chunk of rest.downloadBlobChunks(meta.id)) out.write(chunk);
```

`uploadBlob` accepts an async/sync iterable of `Uint8Array` pieces
or a lone `Buffer` and rechunks internally. Also: `blobMeta`,
`listBlobs`, `deleteBlob`, `blobRange`, and low-level
`beginBlobUpload` / `putBlobChunk` / `commitBlobUpload` /
`abortBlobUpload`.
