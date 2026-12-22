/** @vazi/database — Vazi DB TypeScript client SDK over VZP/1 (Phase 8). */

export type Role = 'admin' | 'readwrite' | 'readonly';
export type Isolation = 'default' | 'readCommitted' | 'repeatableRead' | 'serializable';

/** Tagged semantic values; plain JS values map as: null, boolean,
 * number (integer -> Int64, else Float64), bigint -> Int64,
 * string -> Text, Uint8Array -> Binary, Date -> Timestamp. */
export type VaziValue =
  | null
  | boolean
  | number
  | bigint
  | string
  | Uint8Array
  | Date
  | { type: 'money'; minor: bigint; currency: string; amount: string }
  | { type: 'decimal'; value: string; scaled: bigint; scale: number }
  | { type: 'uuid'; value: string }
  | { type: 'date'; value: string }
  | { type: 'time'; value: string; micros?: bigint }
  | { type: 'timestamp'; micros: bigint; iso?: string }
  | { type: 'percentage'; percentX100: bigint; value: number }
  | { type: 'geo'; lat: number; lon: number }
  | { type: 'email'; value: string }
  | { type: 'phone'; value: string }
  | { type: 'json'; value: string }
  | { type: 'int16'; value: number }
  | { type: 'int32'; value: number }
  | { type: 'uint64'; value: bigint };

export interface ConnectOptions {
  host?: string;
  port?: number;
  database?: string;
  username?: string;
  password?: string;
  /** Schema revision pin; omit for the active head. */
  schemaRevision?: number;
  clientName?: string;
  clientVersion?: string;
  allowRetired?: boolean;
  maxFrame?: number;
  /** Phase B TLS: CA bundle PEM path enables TLS with verification
   * (self-signed dev cert: pass its cert.pem). No insecure mode. */
  tlsCaPath?: string;
  tlsServerName?: string;
}

export interface QueryResult {
  columns: string[];
  rows: VaziValue[][];
  rowsAffected: number;
  message: string;
  pinnedRevision: number | null;
}

export interface PreparedStatement {
  id: bigint;
  paramCount: number;
  sql: string;
  execute(params?: VaziValue[], options?: StatementOptions): Promise<QueryResult>;
  close(): Promise<void>;
}

/** Client-side statement timeout/abort. The server has no statement
 * cancellation API: on timeout the VZP connection is discarded (REST:
 * the HTTP request is aborted) and the statement may still execute. */
export interface StatementOptions {
  timeoutMs?: number;
  signal?: AbortSignal;
}

export class VaziTimeoutError extends Error {
  code: 'CLIENT_TIMEOUT';
  clientSide: true;
  constructor(message: string);
}

export class VaziError extends Error {
  code: number;
  constructor(code: number, message: string);
}

export class VaziClient {
  static connect(options?: ConnectOptions): Promise<VaziClient>;
  readonly database: string | null;
  readonly serverName: string | null;
  readonly serverVersion: string | null;
  readonly negotiatedVersion: number | null;
  readonly username: string | null;
  readonly role: Role | null;
  pinnedRevision: number | null;
  leaseId: number | null;
  inTransaction: boolean;
  query(sql: string, params?: VaziValue[], options?: StatementOptions): Promise<QueryResult>;
  prepare(sql: string): Promise<PreparedStatement>;
  begin(isolation?: Isolation): Promise<{ message: string; rowsAffected: number }>;
  commit(): Promise<{ message: string; rowsAffected: number }>;
  rollback(): Promise<{ message: string; rowsAffected: number }>;
  transaction<T>(fn: (client: VaziClient) => Promise<T>, isolation?: Isolation): Promise<T>;
  ping(): Promise<void>;
  close(): Promise<void>;
}

export function money(minor: bigint | number, currency: string): { type: 'money'; minor: bigint; currency: string; amount: string };
export function decimal(value: string): { type: 'decimal'; value: string; scaled: bigint; scale: number };
export function uuid(value: string): { type: 'uuid'; value: string };
export function date(value: string): { type: 'date'; value: string };
export function time(value: string): { type: 'time'; value: string };
export function timestamp(micros: bigint | number): { type: 'timestamp'; micros: bigint };
export function percentage(percentX100: bigint | number): { type: 'percentage'; percentX100: bigint; value: number };
export function geo(lat: number, lon: number): { type: 'geo'; lat: number; lon: number };
export function email(value: string): { type: 'email'; value: string };
export function phone(value: string): { type: 'phone'; value: string };
export function json(value: string | object): { type: 'json'; value: string };
export function int16(value: number): { type: 'int16'; value: number };
export function int32(value: number): { type: 'int32'; value: number };
export function uint64(value: bigint | number): { type: 'uint64'; value: bigint };

/** Zip columns+rows into plain objects; bigint becomes Number when it
 * fits the safe-integer range, else string (JSON.stringify-safe). */
export function rowsAsObjects(result: QueryResult): Record<string, unknown>[];

// --- Phase 9: REST / change feed / query builder / middleware ---
export class VaziRestError extends Error {
  code: number;
  status: number;
  constructor(code: number, message: string, status: number);
}
export interface RestClientOptions {
  host?: string;
  port?: number;
  token?: string;
  username?: string;
  password?: string;
  tlsCaPath?: string;
  tlsServerName?: string;
  /** Client-side TOTAL request timeout in ms (default 30000;
   * 0/null disables; no server cancellation). */
  timeoutMs?: number | null;
  /** Largest response body buffered, in bytes (default 512 MiB). */
  maxResponseBytes?: number;
}

export interface AppUserGrant {
  /** Table name, or '*' for ALL TABLES. */
  table: string;
  privileges: Array<'SELECT' | 'INSERT' | 'UPDATE' | 'DELETE' | 'ALL PRIVILEGES'>;
  columns?: string[];
}
export interface ChangeEvent {
  seq: number;
  commit_seq: number;
  lsn: number;
  table: string;
  op: 'insert' | 'update' | 'delete';
  row_id: number;
  pk: { column: string; value: unknown } | null;
  revision: number | null;
  row: Record<string, unknown>;
}
export class RestClient {
  constructor(options?: RestClientOptions);
  readonly isRestClient: true;
  request(method: string, path: string, body?: unknown, options?: StatementOptions): Promise<any>;
  health(): Promise<any>;
  metrics(): Promise<any>;
  databases(): Promise<any>;
  schemas(): Promise<any>;
  migrations(): Promise<any>;
  query(sql: string, params?: VaziValue[], revision?: number | null, options?: StatementOptions): Promise<any>;
  /** Tables/columns/indexes of the active revision. */
  database(name?: string | null): Promise<any>;
  /** Next free schema revision for a migration `to_revision`. */
  nextRevision(): Promise<number>;
  /** Create a least-privilege app user + GRANTs (admin identity). */
  createAppUser(options: {
    username: string;
    password: string;
    role?: Role;
    grants?: AppUserGrant[];
  }): Promise<{ username: string; role: Role; grantStatements: string[] }>;
  beginTransaction(options?: object): Promise<any>;
  changesSince(since?: number, options?: { table?: string; limit?: number }): Promise<{ events: ChangeEvent[]; next_since: number; latest_seq: number }>;
  pollChanges(options: { since?: number; table?: string; intervalMs?: number; maxEvents?: number; onEvent: (event: ChangeEvent) => boolean | void | Promise<boolean | void> }): Promise<number>;
  subscribeChanges(options: { since?: number; table?: string; onEvent: (event: ChangeEvent) => void; onError?: (error: unknown) => void }): { ready: Promise<any>; close: () => void };
  // Streaming blobs (chunked upload/download; docs/MEDIA_STORAGE.md).
  beginBlobUpload(options?: BlobUploadOptions): Promise<BlobUploadSession>;
  blobUploadStatus(uploadId: string): Promise<BlobUploadSession>;
  putBlobChunk(uploadId: string, index: number, chunk: Uint8Array): Promise<any>;
  commitBlobUpload(uploadId: string, expectedCrc32?: number | null): Promise<BlobMeta>;
  abortBlobUpload(uploadId: string): Promise<any>;
  /** Upload from an async/sync iterable of byte pieces (or a lone
   * Buffer), rechunked; holds at most one chunk in memory. */
  uploadBlob(source: AsyncIterable<Uint8Array> | Iterable<Uint8Array> | Uint8Array, options?: BlobUploadOptions): Promise<BlobMeta>;
  blobMeta(id: string): Promise<BlobMeta>;
  listBlobs(limit?: number): Promise<BlobMeta[]>;
  deleteBlob(id: string): Promise<any>;
  blobRange(id: string, start: number, endInclusive: number): Promise<Buffer>;
  /** Chunk-by-chunk download; consume fully for whole-blob CRC-32 verification. */
  downloadBlobChunks(id: string): AsyncGenerator<Buffer>;
}
export interface BlobUploadOptions {
  name?: string;
  contentType?: string;
  /** Bytes per chunk request (16 KiB..8 MiB; default 1 MiB). */
  chunkSize?: number;
  expectedSize?: number;
}
export interface BlobUploadSession {
  upload_id: string;
  blob_id: string;
  chunk_size: number;
  max_chunk_size: number;
  max_blob_bytes: number;
  received_bytes: number;
  next_chunk: number;
  expires_at_micros: number;
}
export interface BlobMeta {
  id: string;
  owner: string;
  name: string | null;
  content_type: string | null;
  size: number;
  chunk_size: number;
  chunk_count: number;
  /** Whole-blob CRC-32, 8 hex digits. */
  crc32: string;
  chunk_crc32: string[];
  created_at_micros: number;
}
export function blobCrc32(data: Uint8Array): number;
export function rechunkBlobSource(source: AsyncIterable<Uint8Array> | Iterable<Uint8Array> | Uint8Array, chunkSize: number): AsyncGenerator<Buffer>;
export const DEFAULT_BLOB_CHUNK_SIZE: number;
export const MIN_BLOB_CHUNK_SIZE: number;
export const MAX_BLOB_CHUNK_SIZE: number;
export function toJsonParam(value: VaziValue): unknown;
export interface BuiltQuery { sql: string; params: unknown[] }
export interface QueryBuilder {
  where(column: string, operator: string, value?: unknown): this;
  whereIn(column: string, values: unknown[]): this;
  build(): BuiltQuery;
  execute(client: VaziClient | RestClient, revision?: number | null): Promise<any>;
}
export interface SelectBuilder extends QueryBuilder {
  columns(...cols: string[]): this;
  orderBy(column: string, direction?: 'ASC' | 'DESC'): this;
  limit(n: number): this;
  offset(n: number): this;
}
export function select(table: string): SelectBuilder;
export function insertInto(table: string): QueryBuilder & { values(rows: object | object[]): any };
export function update(table: string): QueryBuilder & { set(values: object): any };
export function deleteFrom(table: string): QueryBuilder;
export function vaziMiddleware(options: { client: VaziClient | RestClient; revision?: number | null }): (req: any, res: any, next?: () => void) => void;
export function vaziQueryHandler(options?: { client?: VaziClient | RestClient; forwardErrors?: boolean }): (req: any, res: any, next?: (error?: unknown) => void) => Promise<void>;

export interface PoolOptions {
  maxSize?: number;
  acquireTimeoutMs?: number;
  validateOnCheckout?: boolean;
}

export class PooledClient extends VaziClient {
  discard(): void;
  release(): Promise<void>;
}

export class Pool {
  constructor(connectOptions: ConnectOptions, poolOptions?: PoolOptions);
  acquire(): Promise<PooledClient>;
  withConnection<T>(fn: (conn: PooledClient) => Promise<T>): Promise<T>;
  stats(): { idle: number; live: number };
  close(): Promise<void>;
}

/** Next free revision from a GET /v1/schemas response (max + 1). */
export function nextRevisionFromSchemas(schemas: {
  active_revision?: number | null;
  revisions?: Array<{ revision: number } | number>;
}): number;

/** GRANT statements for a least-privilege app user (validated idents). */
export function appUserGrantStatements(options: {
  username: string;
  grants?: AppUserGrant[];
}): string[];
