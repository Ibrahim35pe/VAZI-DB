/** @vazi/prisma-adapter — Vazi DB Prisma driver adapter.
 *
 * Hand-written declarations mirroring the @prisma/driver-adapter-utils
 * contract shape (Prisma 6/7). They deliberately do NOT import Prisma
 * types: Prisma is not installed in this repo, and these declarations
 * must typecheck standalone. When Prisma is present, the runtime uses
 * its real DriverAdapterError/ColumnTypeEnum. See ../PRISMA.md for
 * exactly what is and is not verified.
 */

export type IsolationLevel =
  | 'READ UNCOMMITTED'
  | 'READ COMMITTED'
  | 'REPEATABLE READ'
  | 'SNAPSHOT'
  | 'SERIALIZABLE';

export interface ArgType {
  scalarType:
    | 'int' | 'bigint' | 'float' | 'decimal' | 'boolean' | 'string'
    | 'enum' | 'bytes' | 'datetime' | 'json' | 'unknown';
  arity: 'scalar' | 'list';
  dbType?: string;
}

export interface SqlQuery {
  sql: string;
  args: unknown[];
  argTypes: ArgType[];
}

export type ColumnType = number;

export declare const ColumnTypeEnum: {
  readonly Int32: 0; readonly Int64: 1; readonly Float: 2;
  readonly Double: 3; readonly Numeric: 4; readonly Boolean: 5;
  readonly Character: 6; readonly Text: 7; readonly Date: 8;
  readonly Time: 9; readonly DateTime: 10; readonly Json: 11;
  readonly Enum: 12; readonly Bytes: 13; readonly Set: 14;
  readonly Uuid: 15; readonly Int32Array: 64; readonly Int64Array: 65;
  readonly FloatArray: 66; readonly DoubleArray: 67;
  readonly NumericArray: 68; readonly BooleanArray: 69;
  readonly CharacterArray: 70; readonly TextArray: 71;
  readonly DateArray: 72; readonly TimeArray: 73;
  readonly DateTimeArray: 74; readonly JsonArray: 75;
  readonly EnumArray: 76; readonly BytesArray: 77;
  readonly UuidArray: 78; readonly UnknownNumber: 128;
};

export interface SqlResultSet {
  columnNames: string[];
  columnTypes: ColumnType[];
  rows: unknown[][];
  lastInsertId?: string;
}

export interface MappedError {
  kind: string;
  originalCode?: string;
  originalMessage?: string;
  [key: string]: unknown;
}

export declare class DriverAdapterError extends Error {
  cause: MappedError;
  constructor(cause: MappedError);
}

export interface Transaction {
  readonly provider: 'postgres';
  readonly adapterName: string;
  readonly options: { usePhantomQuery: boolean };
  queryRaw(query: SqlQuery): Promise<SqlResultSet>;
  executeRaw(query: SqlQuery): Promise<number>;
  commit(): Promise<void>;
  rollback(): Promise<void>;
}

export interface SqlDriverAdapter {
  readonly provider: 'postgres';
  readonly adapterName: string;
  queryRaw(query: SqlQuery): Promise<SqlResultSet>;
  executeRaw(query: SqlQuery): Promise<number>;
  executeScript(script: string): Promise<void>;
  startTransaction(isolationLevel?: IsolationLevel): Promise<Transaction>;
  getConnectionInfo(): { schemaName?: string; maxBindValues?: number };
  dispose(): Promise<void>;
}

export interface PrismaVaziConfig {
  host?: string;
  /** VAZI HTTP port (default 7655). */
  port?: number;
  username?: string;
  password?: string;
  token?: string;
  database?: string;
  tlsCaPath?: string;
  tlsServerName?: string;
  timeoutMs?: number;
  /** Pre-built @vazi/database RestClient (advanced/testing). */
  restClient?: unknown;
}

/** Prisma driver adapter factory:
 *   const adapter = new PrismaVazi({ host, port, username, password });
 *   const prisma = new PrismaClient({ adapter }); */
export declare class PrismaVazi {
  readonly provider: 'postgres';
  readonly adapterName: string;
  constructor(config?: PrismaVaziConfig | string);
  connect(): Promise<SqlDriverAdapter>;
}

export declare const usingRealPrismaUtils: boolean;
export declare function mapVaziError(err: unknown): MappedError;
export declare function parseConnectionString(url: string): PrismaVaziConfig;
