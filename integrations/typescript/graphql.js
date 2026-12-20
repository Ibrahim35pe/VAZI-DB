'use strict';
/**
 * Vazi DB GraphQL API layer — zero dependencies (Node >= 18 stdlib).
 *
 * The GraphQL schema is GENERATED from the live VAZI catalog
 * (GET /v1/databases/{db}): one object type per table, list + by-PK
 * queries, create/update/delete mutations. Execution runs
 * parameterized SQL through the REST client, so VAZI roles/grants,
 * schema-revision pinning and error codes apply exactly as they do
 * for REST. If the incoming HTTP request carries an Authorization
 * header it is forwarded to VAZI (per-caller least privilege);
 * otherwise the configured RestClient's credentials are used.
 *
 * Implemented GraphQL surface (tested in test/graphql.test.js and
 * test/graphql-features.test.js): queries/mutations, aliases,
 * variables + defaults, named/inline fragments, @include/@skip,
 * where-filters (eq/ne/gt/gte/lt/lte/in), limit/offset/orderBy,
 * input objects, enums, custom scalars (BigInt, Decimal, Money,
 * DateTime, Date, Time, JSON, GeoPoint), basic introspection
 * (__schema/__type/__typename), SDL printing, config-declared
 * relation fields (batched, see below), change-feed subscriptions
 * (async iterator + graphql-transport-ws WebSocket), and persisted
 * queries (in-memory registry, optional JSON file).
 *
 * Relations: the VAZI catalog and DESCRIBE do NOT expose foreign
 * keys (verified live), so relations are never guessed from column
 * names. Declare them explicitly:
 *   createGraphQLHandler({ rest, relations: [
 *     { from: 'books', column: 'author_id', to: 'authors',
 *       field: 'author', reverseField: 'books' } ] })
 * `field` (default: singular of `to`) is the many-to-one field on
 * the `from` type; `reverseField` (default: the `from` table name,
 * `false` disables) is the one-to-many list on the `to` type with
 * limit/offset args. `toColumn` defaults to the target PK. Invalid
 * declarations are skipped with a schema.warnings entry. Relation
 * resolution is batched per request (DataLoader-style): all parents
 * in one tick share a single IN (...) query per relation+selection;
 * reverse limit/offset are applied per parent after grouping, so
 * the batch fetches all matching children.
 *
 * Subscriptions: `subscription { tableChanged(table: "items") {
 * seq operation table row } }` over the durable change feed
 * (GET /v1/changes polling). Use subscribeGraphQL() (async
 * iterator) in Node, or WebSocket graphql-transport-ws on the same
 * /graphql path (connection_init/ack, subscribe/next/complete,
 * ping/pong). Delivery is at-least-once: pass `since: <seq>` to
 * resume/replay; without it only events after subscribe time are
 * delivered. `row`/`pk` are JSON as the change feed returns them,
 * so BIGINT values inside them are already JSON numbers there.
 *
 * Persisted queries: new PersistedQueryRegistry({file?});
 * registry.register(document[, id]) -> id (SHA-256 hex of the
 * document by default). Execute with {persistedQueryId} and no
 * query (HTTP: body.persistedQueryId or
 * extensions.persistedQuery.sha256Hash); unknown ids return
 * PERSISTED_QUERY_NOT_FOUND. Sending query+id together registers
 * the document under that id (APQ-style) and executes it.
 *
 * BigInt: BIGINT/INT64/UINT64 columns are selected as
 * CAST(col AS TEXT) and bound as CAST($n AS BIGINT) from strings,
 * so values beyond 2^53 round-trip exactly. BREAKING (BigInt-typed
 * fields only): outputs are now always JSON strings ("1250", not
 * 1250); inputs accept integer strings or safe integers.
 *
 * Honest limits: no federation. Money input accepts
 * {minor, currency} exactly, or {value: "12.50", currency} assuming
 * a 2-digit minor-unit exponent.
 */
const http = require('node:http');
const crypto = require('node:crypto');
const fs = require('node:fs');
const { RestClient } = require('@vazi/database');

const NAME_RE = /^[_A-Za-z][_0-9A-Za-z]*$/;

// ---------------------------------------------------------------------------
// Type references
// ---------------------------------------------------------------------------
const named = (name) => ({ kind: 'NAMED', name });
const nonNull = (ofType) => ({ kind: 'NON_NULL', ofType });
const listOf = (ofType) => ({ kind: 'LIST', ofType });
function printTypeRef(ref) {
  if (ref.kind === 'NON_NULL') return `${printTypeRef(ref.ofType)}!`;
  if (ref.kind === 'LIST') return `[${printTypeRef(ref.ofType)}]`;
  return ref.name;
}
function unwrapNamed(ref) {
  let cur = ref;
  while (cur.kind !== 'NAMED') cur = cur.ofType;
  return cur.name;
}
function isNonNull(ref) { return ref.kind === 'NON_NULL'; }

// ---------------------------------------------------------------------------
// VAZI column type -> GraphQL scalar
// ---------------------------------------------------------------------------
function scalarForColumn(column) {
  const type = String(column.type || 'TEXT').toUpperCase();
  const base = type.replace(/\(.*\)$/, '').trim();
  switch (base) {
    case 'BIGINT': case 'INT64': case 'UINT64': return 'BigInt';
    case 'INTEGER': case 'INT': case 'INT32': case 'SMALLINT': case 'INT16': return 'Int';
    case 'FLOAT': case 'DOUBLE': case 'REAL': case 'FLOAT64': return 'Float';
    case 'BOOLEAN': case 'BOOL': return 'Boolean';
    case 'UUID': return 'ID';
    case 'DECIMAL': case 'NUMERIC': return 'Decimal';
    case 'MONEY': return 'Money';
    case 'TIMESTAMP': return 'DateTime';
    case 'DATE': return 'Date';
    case 'TIME': return 'Time';
    case 'JSON': return 'JSON';
    case 'GEO': case 'GEOPOINT': return 'GeoPoint';
    case 'PERCENTAGE': return 'Float';
    case 'BINARY': case 'BLOB': case 'BYTEA': return 'String';
    default: return 'String'; // TEXT/VARCHAR/EMAIL/PHONE/unknown
  }
}

function pascalCase(name) {
  return name.split(/[^A-Za-z0-9]+/).filter(Boolean)
    .map((part) => part.charAt(0).toUpperCase() + part.slice(1)).join('');
}
function singular(tableName) {
  if (/ies$/.test(tableName)) return `${tableName.slice(0, -3)}y`;
  if (/(s|x|z|ch|sh)es$/.test(tableName)) return tableName.slice(0, -2);
  if (/s$/.test(tableName) && !/ss$/.test(tableName)) return tableName.slice(0, -1);
  return tableName;
}
function fieldNameFor(columnName) {
  if (NAME_RE.test(columnName)) return columnName;
  const cleaned = columnName.replace(/[^A-Za-z0-9_]/g, '_');
  return /^[0-9]/.test(cleaned) ? `_${cleaned}` : cleaned;
}

// ---------------------------------------------------------------------------
// Schema generation from a GET /v1/databases/{db} response
// ---------------------------------------------------------------------------
function buildGraphQLSchema(databaseDetail, options = {}) {
  const warnings = [];
  const types = new Map();
  const addType = (type) => { types.set(type.name, type); return type; };
  for (const scalar of ['String', 'Int', 'Float', 'Boolean', 'ID',
    'BigInt', 'Decimal', 'Money', 'DateTime', 'Date', 'Time', 'JSON', 'GeoPoint']) {
    addType({ kind: 'SCALAR', name: scalar });
  }
  addType({
    kind: 'ENUM', name: 'OrderDirection',
    enumValues: ['ASC', 'DESC'],
    description: 'Sort direction for orderBy.',
  });

  const queryFields = new Map();
  const mutationFields = new Map();
  const tables = new Map(); // graphql type name -> table metadata
  const tablesByTable = new Map(); // vazi table name -> table metadata

  for (const table of databaseDetail.tables || []) {
    if (!NAME_RE.test(table.name)) {
      warnings.push(`table ${JSON.stringify(table.name)} skipped: not a valid GraphQL name`);
      continue;
    }
    let typeName = pascalCase(singular(table.name)) || 'Table';
    if (types.has(typeName)) typeName = `${typeName}Table`;
    const columns = (table.columns || []).map((column) => ({
      ...column,
      field: fieldNameFor(column.name),
      scalar: scalarForColumn(column),
    }));
    const pkColumns = columns.filter((c) => c.primary_key);
    const meta = { table: table.name, typeName, columns, pkColumns };
    tables.set(typeName, meta);
    tablesByTable.set(table.name, meta);

    const fields = new Map();
    for (const column of columns) {
      const ref = named(column.scalar);
      fields.set(column.field, {
        name: column.field,
        type: column.nullable ? ref : nonNull(ref),
        args: new Map(),
        column: column.name,
        description: `VAZI ${column.type}${column.primary_key ? ' PRIMARY KEY' : ''}`,
      });
    }
    addType({
      kind: 'OBJECT', name: typeName, fields,
      description: `VAZI table ${table.name}`,
      tableMeta: meta,
    });

    // Where input: eq/ne/gt/gte/lt/lte/in per column.
    const whereName = `${typeName}WhereInput`;
    const whereFields = new Map();
    for (const column of columns) {
      for (const suffix of ['', '_ne', '_gt', '_gte', '_lt', '_lte']) {
        whereFields.set(`${column.field}${suffix}`, {
          name: `${column.field}${suffix}`, type: named(column.scalar),
          column: column.name, op: suffix || '_eq',
        });
      }
      whereFields.set(`${column.field}_in`, {
        name: `${column.field}_in`, type: listOf(nonNull(named(column.scalar))),
        column: column.name, op: '_in',
      });
    }
    addType({ kind: 'INPUT_OBJECT', name: whereName, inputFields: whereFields });

    const createName = `Create${typeName}Input`;
    const updateName = `Update${typeName}Input`;
    const createFields = new Map();
    const updateFields = new Map();
    for (const column of columns) {
      // The catalog does not expose column defaults, so PK columns are
      // optional on create (a DEFAULT gen_random_uuid() may fill them;
      // if none exists the server error surfaces as a field error).
      const required = !column.nullable && !column.primary_key;
      createFields.set(column.field, {
        name: column.field,
        type: required ? nonNull(named(column.scalar)) : named(column.scalar),
        column: column.name,
      });
      if (!column.primary_key) {
        updateFields.set(column.field, {
          name: column.field, type: named(column.scalar), column: column.name,
        });
      }
    }
    addType({ kind: 'INPUT_OBJECT', name: createName, inputFields: createFields });
    addType({ kind: 'INPUT_OBJECT', name: updateName, inputFields: updateFields });

    // Query: list
    queryFields.set(table.name, {
      name: table.name,
      type: nonNull(listOf(nonNull(named(typeName)))),
      args: new Map([
        ['where', { name: 'where', type: named(whereName) }],
        ['limit', { name: 'limit', type: named('Int'), defaultValue: 50 }],
        ['offset', { name: 'offset', type: named('Int'), defaultValue: 0 }],
        ['orderBy', { name: 'orderBy', type: named('String') }],
        ['orderDirection', { name: 'orderDirection', type: named('OrderDirection'), defaultValue: 'ASC' }],
      ]),
      resolve: (parent, args, ctx, selection) => resolveList(meta, args, ctx, selection),
      description: `Rows of VAZI table ${table.name} (limit capped at 1000).`,
    });

    // Query: by primary key (single-column PK only)
    if (pkColumns.length === 1) {
      const pk = pkColumns[0];
      const singularName = singular(table.name);
      if (!queryFields.has(singularName)) {
        queryFields.set(singularName, {
          name: singularName,
          type: named(typeName),
          args: new Map([[pk.field, {
            name: pk.field, type: nonNull(named(pk.scalar)),
          }]]),
          resolve: (parent, args, ctx, selection) => resolveByPk(meta, args[pk.field], ctx, selection),
          description: `One ${table.name} row by primary key, or null.`,
        });
      }
      mutationFields.set(`update${typeName}`, {
        name: `update${typeName}`,
        type: named(typeName),
        args: new Map([
          [pk.field, { name: pk.field, type: nonNull(named(pk.scalar)) }],
          ['input', { name: 'input', type: nonNull(named(updateName)) }],
        ]),
        resolve: (parent, args, ctx, selection) => resolveUpdate(meta, args[pk.field], args.input, ctx, selection),
        description: `Update one ${table.name} row by primary key; null if absent.`,
      });
      mutationFields.set(`delete${typeName}`, {
        name: `delete${typeName}`,
        type: nonNull(named('Boolean')),
        args: new Map([[pk.field, {
          name: pk.field, type: nonNull(named(pk.scalar)),
        }]]),
        resolve: (parent, args, ctx) => resolveDelete(meta, args[pk.field], ctx),
        description: `Delete one ${table.name} row by primary key.`,
      });
    } else if (pkColumns.length > 1) {
      warnings.push(`table ${table.name}: composite PK — by-PK query/update/delete not generated (list + create only)`);
    }

    mutationFields.set(`create${typeName}`, {
      name: `create${typeName}`,
      type: nonNull(named(typeName)),
      args: new Map([['input', { name: 'input', type: nonNull(named(createName)) }]]),
      resolve: (parent, args, ctx, selection) => resolveCreate(meta, args.input, ctx, selection),
      description: `Insert one row into ${table.name}.`,
    });
  }

  const relations = applyRelations(types, tablesByTable, options.relations || [], warnings);

  // Change-feed subscription root.
  addType({
    kind: 'OBJECT', name: 'ChangeEvent',
    description: 'One durable change-feed event (at-least-once; resume with since=seq).',
    fields: new Map([
      ['seq', { name: 'seq', type: nonNull(named('BigInt')), args: new Map(), description: 'Resume token: pass as since to replay after this event.' }],
      ['operation', { name: 'operation', type: nonNull(named('String')), args: new Map(), description: 'insert | update | delete' }],
      ['table', { name: 'table', type: nonNull(named('String')), args: new Map() }],
      ['row', { name: 'row', type: named('JSON'), args: new Map(), description: 'Row image as returned by the change feed (null on delete).' }],
      ['pk', { name: 'pk', type: named('JSON'), args: new Map() }],
      ['revision', { name: 'revision', type: named('Int'), args: new Map() }],
      ['commitSeq', { name: 'commitSeq', type: named('BigInt'), args: new Map() }],
      ['lsn', { name: 'lsn', type: named('BigInt'), args: new Map() }],
    ]),
  });
  addType({
    kind: 'OBJECT', name: 'Subscription',
    fields: new Map([['tableChanged', {
      name: 'tableChanged',
      type: nonNull(named('ChangeEvent')),
      args: new Map([
        ['table', { name: 'table', type: nonNull(named('String')) }],
        ['since', { name: 'since', type: named('BigInt'), description: 'Resume token (last processed seq); omit for new events only.' }],
      ]),
      description: 'Stream change-feed events for one table. Use subscribeGraphQL() or the WebSocket transport; plain HTTP executeGraphQL rejects subscriptions.',
    }]]),
  });

  addType({ kind: 'OBJECT', name: 'Query', fields: queryFields });
  addType({ kind: 'OBJECT', name: 'Mutation', fields: mutationFields });
  const schema = {
    types,
    queryType: 'Query',
    mutationType: mutationFields.size ? 'Mutation' : null,
    subscriptionType: 'Subscription',
    tables,
    tablesByTable,
    relations,
    warnings,
    database: databaseDetail.name || null,
    activeRevision: databaseDetail.active_revision ?? null,
  };
  addIntrospectionTypes(schema);
  return schema;
}

function printSchema(schema) {
  const lines = [];
  lines.push('schema {');
  lines.push(`  query: ${schema.queryType}`);
  if (schema.mutationType) lines.push(`  mutation: ${schema.mutationType}`);
  if (schema.subscriptionType) lines.push(`  subscription: ${schema.subscriptionType}`);
  lines.push('}', '');
  const customScalars = ['BigInt', 'Decimal', 'Money', 'DateTime', 'Date', 'Time', 'JSON', 'GeoPoint'];
  for (const scalar of customScalars) lines.push(`scalar ${scalar}`);
  lines.push('');
  const names = [...schema.types.keys()].sort();
  for (const name of names) {
    const type = schema.types.get(name);
    if (type.kind === 'SCALAR' || name.startsWith('__')) continue;
    if (type.description) lines.push(`"""${type.description}"""`);
    if (type.kind === 'ENUM') {
      lines.push(`enum ${name} {`);
      for (const value of type.enumValues) lines.push(`  ${value}`);
      lines.push('}', '');
    } else if (type.kind === 'INPUT_OBJECT') {
      lines.push(`input ${name} {`);
      for (const field of type.inputFields.values()) {
        lines.push(`  ${field.name}: ${printTypeRef(field.type)}`);
      }
      lines.push('}', '');
    } else if (type.kind === 'OBJECT') {
      lines.push(`type ${name} {`);
      for (const field of type.fields.values()) {
        const args = [...(field.args || new Map()).values()]
          .map((arg) => `${arg.name}: ${printTypeRef(arg.type)}`
            + (arg.defaultValue !== undefined
              ? ` = ${unwrapNamed(arg.type) === 'OrderDirection' ? arg.defaultValue : JSON.stringify(arg.defaultValue)}`
              : ''))
          .join(', ');
        lines.push(`  ${field.name}${args ? `(${args})` : ''}: ${printTypeRef(field.type)}`);
      }
      lines.push('}', '');
    }
  }
  return lines.join('\n');
}

// ---------------------------------------------------------------------------
// Value conversion between GraphQL and VAZI REST params/results
// ---------------------------------------------------------------------------
function toRestParam(column, value) {
  if (value === null || value === undefined) return null;
  const base = String(column.type || '').toUpperCase().replace(/\(.*\)$/, '').trim();
  switch (base) {
    case 'UUID': return { $type: 'uuid', value: String(value) };
    case 'DECIMAL': case 'NUMERIC': return { $type: 'decimal', value: String(value) };
    case 'DATE': return { $type: 'date', value: String(value) };
    case 'TIME': return { $type: 'time', value: String(value) };
    case 'TIMESTAMP': {
      const micros = typeof value === 'number' ? value : Date.parse(String(value)) * 1000;
      if (!Number.isFinite(micros)) throw new Error(`invalid DateTime value: ${value}`);
      return { $type: 'timestamp', micros };
    }
    case 'MONEY': {
      if (typeof value === 'object' && value.currency) {
        const minor = value.minor !== undefined
          ? String(value.minor)
          : String(Math.round(Number(value.value) * 100));
        return { $type: 'money', minor, currency: value.currency };
      }
      throw new Error('Money input must be {minor, currency} or {value, currency}');
    }
    case 'JSON': return { $type: 'json', value: typeof value === 'string' ? value : JSON.stringify(value) };
    case 'GEO': case 'GEOPOINT': return { $type: 'geo', lat: value.lat, lon: value.lon };
    case 'EMAIL': return { $type: 'email', value: String(value) };
    case 'PHONE': return { $type: 'phone', value: String(value) };
    case 'BIGINT': case 'INT64': case 'UINT64': return String(value); // bound via CAST($n AS BIGINT), exact >2^53
    default: return value;
  }
}

function fromRestValue(value) {
  if (value === null || value === undefined) return null;
  if (typeof value === 'object' && value.$type) {
    switch (value.$type) {
      case 'money': return { minor: value.minor, currency: value.currency, value: value.value };
      case 'geo': return { lat: value.lat, lon: value.lon };
      case 'percentage': return value.value;
      case 'json': return value.value;
      default: return value.value !== undefined ? value.value : value;
    }
  }
  return value;
}

const BIGINT_BASES = ['BIGINT', 'INT64', 'UINT64'];
function columnBase(column) {
  return String(column.type || '').toUpperCase().replace(/\(.*\)$/, '').trim();
}
function isBigIntColumn(column) { return BIGINT_BASES.includes(columnBase(column)); }
/** BigInt columns are selected as TEXT so JSON transport is exact. */
function selectExpr(column) {
  return isBigIntColumn(column) ? `CAST(${column.name} AS TEXT) AS ${column.name}` : column.name;
}
function selectList(meta, columnNames) {
  return columnNames
    .map((name) => selectExpr(meta.columns.find((c) => c.name === name)))
    .join(', ');
}
/** Placeholder for a bound parameter; BigInt binds a string cast. */
function paramExpr(column, index) {
  return isBigIntColumn(column) ? `CAST($${index} AS ${columnBase(column)})` : `$${index}`;
}
function bindParam(params, column, value) {
  params.push(toRestParam(column, value));
  return paramExpr(column, params.length);
}

function rowsToObjects(result) {
  return (result.rows || []).map((row) => {
    const obj = {};
    (result.columns || []).forEach((column, i) => { obj[column] = fromRestValue(row[i]); });
    return obj;
  });
}

/** Column names a selection set actually needs (fragments expanded),
 * so column-level grants are honoured instead of SELECT *. */
function selectedColumns(meta, selection, fragments) {
  const wanted = new Set();
  const visit = (selSet, typeName) => {
    for (const sel of selSet || []) {
      if (sel.kind === 'Field') {
        const column = meta.columns.find((c) => c.field === sel.name);
        if (column) wanted.add(column.name);
        // Relation fields need their key column on the parent row
        // even when the key itself is not selected.
        if (meta.relationKeyByField && typeName === meta.typeName
          && meta.relationKeyByField.has(sel.name)) {
          wanted.add(meta.relationKeyByField.get(sel.name));
        }
      } else if (sel.kind === 'FragmentSpread') {
        const fragment = fragments.get(sel.name);
        if (fragment) visit(fragment.selectionSet, fragment.typeCondition);
      } else if (sel.kind === 'InlineFragment') {
        visit(sel.selectionSet, sel.typeCondition);
      }
    }
  };
  visit(selection, meta.typeName);
  if (!wanted.size) {
    const fallback = meta.pkColumns[0] || meta.columns[0];
    if (fallback) wanted.add(fallback.name);
  }
  return meta.columns.filter((c) => wanted.has(c.name)).map((c) => c.name);
}

const WHERE_OPS = { _eq: '=', _ne: '<>', _gt: '>', _gte: '>=', _lt: '<', _lte: '<=' };

async function resolveList(meta, args, ctx, selection) {
  const columns = selectedColumns(meta, selection, ctx.fragments);
  const params = [];
  const clauses = [];
  const whereType = ctx.schema.types.get(`${meta.typeName}WhereInput`);
  for (const [key, value] of Object.entries(args.where || {})) {
    if (value === null || value === undefined) continue;
    const field = whereType.inputFields.get(key);
    const column = meta.columns.find((c) => c.name === field.column);
    if (field.op === '_in') {
      if (!value.length) { clauses.push('1 = 0'); continue; }
      const placeholders = value.map((item) => bindParam(params, column, item));
      clauses.push(`${column.name} IN (${placeholders.join(', ')})`);
    } else {
      clauses.push(`${column.name} ${WHERE_OPS[field.op]} ${bindParam(params, column, value)}`);
    }
  }
  let sql = `SELECT ${selectList(meta, columns)} FROM ${meta.table}`;
  if (clauses.length) sql += ` WHERE ${clauses.join(' AND ')}`;
  if (args.orderBy) {
    const column = meta.columns.find((c) => c.field === args.orderBy || c.name === args.orderBy);
    if (!column) throw new Error(`orderBy: unknown column ${JSON.stringify(args.orderBy)} on ${meta.table}`);
    const orderExpr = isBigIntColumn(column)
      ? `CAST(${column.name} AS ${columnBase(column)})` : column.name;
    sql += ` ORDER BY ${orderExpr} ${args.orderDirection === 'DESC' ? 'DESC' : 'ASC'}`;
  }
  const limit = Math.max(0, Math.min(1000, args.limit ?? 50));
  const offset = Math.max(0, args.offset ?? 0);
  params.push(limit, offset);
  sql += ` LIMIT $${params.length - 1} OFFSET $${params.length}`;
  const result = await ctx.rest.query(sql, params);
  return rowsToObjects(result);
}

async function resolveByPk(meta, pkValue, ctx, selection) {
  const pk = meta.pkColumns[0];
  const columns = selectedColumns(meta, selection, ctx.fragments);
  const params = [];
  const result = await ctx.rest.query(
    `SELECT ${selectList(meta, columns)} FROM ${meta.table} WHERE ${pk.name} = ${bindParam(params, pk, pkValue)}`,
    params,
  );
  const rows = rowsToObjects(result);
  return rows.length ? rows[0] : null;
}

function inputEntries(meta, input) {
  return Object.entries(input || {})
    .filter(([, value]) => value !== undefined)
    .map(([field, value]) => ({
      column: meta.columns.find((c) => c.field === field),
      value,
    }))
    .filter((entry) => entry.column);
}

async function resolveCreate(meta, input, ctx, selection) {
  const entries = inputEntries(meta, input);
  const columns = selectedColumns(meta, selection, ctx.fragments);
  let sql;
  let params;
  if (!entries.length) {
    sql = `INSERT INTO ${meta.table} DEFAULT VALUES RETURNING ${selectList(meta, columns)}`;
    params = [];
  } else {
    params = [];
    const placeholders = entries.map((e) => bindParam(params, e.column, e.value));
    sql = `INSERT INTO ${meta.table} (${entries.map((e) => e.column.name).join(', ')})`
      + ` VALUES (${placeholders.join(', ')})`
      + ` RETURNING ${selectList(meta, columns)}`;
  }
  const result = await ctx.rest.query(sql, params);
  const rows = rowsToObjects(result);
  if (!rows.length) throw new Error(`create${meta.typeName}: insert returned no row`);
  return rows[0];
}

async function resolveUpdate(meta, pkValue, input, ctx, selection) {
  const entries = inputEntries(meta, input);
  if (!entries.length) throw new Error(`update${meta.typeName}: input must set at least one field`);
  const pk = meta.pkColumns[0];
  const columns = selectedColumns(meta, selection, ctx.fragments);
  const params = [];
  const assignments = entries.map((e) => `${e.column.name} = ${bindParam(params, e.column, e.value)}`);
  const sql = `UPDATE ${meta.table} SET ${assignments.join(', ')}`
    + ` WHERE ${pk.name} = ${bindParam(params, pk, pkValue)} RETURNING ${selectList(meta, columns)}`;
  const result = await ctx.rest.query(sql, params);
  const rows = rowsToObjects(result);
  return rows.length ? rows[0] : null;
}

async function resolveDelete(meta, pkValue, ctx) {
  const pk = meta.pkColumns[0];
  const params = [];
  const result = await ctx.rest.query(
    `DELETE FROM ${meta.table} WHERE ${pk.name} = ${bindParam(params, pk, pkValue)}`,
    params,
  );
  return (result.rows_affected ?? result.rowsAffected ?? 0) > 0;
}


// ---------------------------------------------------------------------------
// Config-declared relations (catalog exposes no FK metadata)
// ---------------------------------------------------------------------------
/** Per-request batch loader: parents resolving in the same tick
 * share one IN (...) query per relation + selected-column set. */
function relationLoad(ctx, cacheKey, key, extra, flush) {
  if (!ctx.__relationLoaders) ctx.__relationLoaders = new Map();
  let loader = ctx.__relationLoaders.get(cacheKey);
  if (!loader) {
    loader = { queue: [], scheduled: false };
    ctx.__relationLoaders.set(cacheKey, loader);
  }
  return new Promise((resolve, reject) => {
    loader.queue.push({ key, extra, resolve, reject });
    if (!loader.scheduled) {
      loader.scheduled = true;
      queueMicrotask(async () => {
        const batch = loader.queue;
        loader.queue = [];
        loader.scheduled = false;
        try {
          const results = await flush(batch.map((entry) => entry.key));
          batch.forEach((entry, i) => entry.resolve(results[i]));
        } catch (err) {
          batch.forEach((entry) => entry.reject(err));
        }
      });
    }
  });
}

async function batchManyToOne(relation, columns, ctx, keys) {
  const { toMeta, toColumn } = relation;
  const selectColumns = [...new Set([...columns, toColumn.name])];
  const uniqueKeys = [...new Map(keys.map((k) => [String(k), k])).values()];
  const params = [];
  const placeholders = uniqueKeys.map((k) => bindParam(params, toColumn, k));
  const result = await ctx.rest.query(
    `SELECT ${selectList(toMeta, selectColumns)} FROM ${toMeta.table}`
    + ` WHERE ${toColumn.name} IN (${placeholders.join(', ')})`,
    params,
  );
  const byKey = new Map(rowsToObjects(result).map((row) => [String(row[toColumn.name]), row]));
  return keys.map((k) => byKey.get(String(k)) ?? null);
}

async function batchOneToMany(relation, columns, ctx, entries) {
  const { fromMeta, column, toColumn } = relation;
  const selectColumns = [...new Set([...columns, column.name])];
  const uniqueKeys = [...new Map(entries.map((e) => [String(e.key), e.key])).values()];
  const params = [];
  const placeholders = uniqueKeys.map((k) => bindParam(params, column, k));
  const orderPk = fromMeta.pkColumns[0];
  const result = await ctx.rest.query(
    `SELECT ${selectList(fromMeta, selectColumns)} FROM ${fromMeta.table}`
    + ` WHERE ${column.name} IN (${placeholders.join(', ')})`
    + (orderPk
      ? ` ORDER BY ${isBigIntColumn(orderPk) ? `CAST(${orderPk.name} AS ${columnBase(orderPk)})` : orderPk.name} ASC`
      : ''),
    params,
  );
  const grouped = new Map();
  for (const row of rowsToObjects(result)) {
    const groupKey = String(row[column.name]);
    if (!grouped.has(groupKey)) grouped.set(groupKey, []);
    grouped.get(groupKey).push(row);
  }
  // limit/offset are per parent, applied after grouping (the batch
  // fetched every matching child — see header limits).
  return entries.map((entry) => {
    const rows = grouped.get(String(entry.key)) || [];
    const limit = Math.max(0, Math.min(1000, entry.limit ?? 50));
    const offset = Math.max(0, entry.offset ?? 0);
    return rows.slice(offset, offset + limit);
  });
}

function applyRelations(types, tablesByTable, declared, warnings) {
  const relations = [];
  (declared || []).forEach((decl, index) => {
    const label = `relation[${index}] (${decl && decl.from}.${decl && decl.column} -> ${decl && decl.to})`;
    const fromMeta = decl && tablesByTable.get(decl.from);
    const toMeta = decl && tablesByTable.get(decl.to);
    if (!fromMeta || !toMeta) {
      warnings.push(`${label} skipped: unknown table (from=${decl && decl.from}, to=${decl && decl.to})`);
      return;
    }
    const column = fromMeta.columns.find((c) => c.name === decl.column);
    const toColumnName = decl.toColumn || (toMeta.pkColumns[0] && toMeta.pkColumns[0].name);
    const toColumn = toMeta.columns.find((c) => c.name === toColumnName);
    if (!column || !toColumn) {
      warnings.push(`${label} skipped: unknown column (column=${decl.column}, toColumn=${toColumnName})`);
      return;
    }
    const relation = {
      id: index, fromMeta, toMeta, column, toColumn,
      field: decl.field === false ? null : (decl.field || singular(decl.to)),
      reverseField: decl.reverseField === false ? null : (decl.reverseField || decl.from),
    };
    const addField = (meta, fieldName, fieldDef, keyColumn) => {
      if (!fieldName) return true;
      const type = types.get(meta.typeName);
      if (!NAME_RE.test(fieldName) || type.fields.has(fieldName)) {
        warnings.push(`${label}: field "${fieldName}" on ${meta.typeName} skipped (invalid name or collision)`);
        return false;
      }
      type.fields.set(fieldName, fieldDef);
      if (!meta.relationKeyByField) meta.relationKeyByField = new Map();
      meta.relationKeyByField.set(fieldName, keyColumn);
      return true;
    };
    let added = false;
    if (addField(fromMeta, relation.field, {
      name: relation.field,
      type: named(toMeta.typeName),
      args: new Map(),
      description: `Related ${decl.to} row via ${decl.from}.${decl.column} (declared relation; null when the FK is null or dangling).`,
      resolve: (parent, args, ctx, selection) => {
        const fk = parent ? parent[column.name] : null;
        if (fk === null || fk === undefined) return null;
        const columns = selectedColumns(toMeta, selection, ctx.fragments);
        return relationLoad(
          ctx, `m2o:${index}:${columns.join(',')}`, fk, {},
          (keys) => batchManyToOne(relation, columns, ctx, keys),
        );
      },
    }, column.name)) added = relation.field !== null || added;
    if (addField(toMeta, relation.reverseField, {
      name: relation.reverseField,
      type: nonNull(listOf(nonNull(named(fromMeta.typeName)))),
      args: new Map([
        ['limit', { name: 'limit', type: named('Int'), defaultValue: 50 }],
        ['offset', { name: 'offset', type: named('Int'), defaultValue: 0 }],
      ]),
      description: `${decl.from} rows whose ${decl.column} references this row (declared relation; limit capped at 1000, applied per parent).`,
      resolve: (parent, args, ctx, selection) => {
        const key = parent ? parent[toColumn.name] : null;
        if (key === null || key === undefined) return [];
        const columns = selectedColumns(fromMeta, selection, ctx.fragments);
        // entries (key+limit/offset) ride through relationLoad's
        // key slot so the flush sees per-parent paging.
        return relationLoad(
          ctx, `o2m:${index}:${columns.join(',')}`,
          { key, limit: args.limit, offset: args.offset }, {},
          (entries) => batchOneToMany(relation, columns, ctx, entries),
        );
      },
    }, toColumn.name)) added = relation.reverseField !== null || added;
    if (added) relations.push(relation);
  });
  return relations;
}

// ---------------------------------------------------------------------------
// Parser (executable documents)
// ---------------------------------------------------------------------------
class GraphQLSyntaxError extends Error {
  constructor(message, position) {
    super(message);
    this.name = 'GraphQLSyntaxError';
    this.position = position;
  }
}

function tokenize(source) {
  const tokens = [];
  let i = 0;
  const isNameStart = (c) => /[_A-Za-z]/.test(c);
  const isNameChar = (c) => /[_0-9A-Za-z]/.test(c);
  while (i < source.length) {
    const c = source[i];
    if (c === ' ' || c === '\t' || c === '\n' || c === '\r' || c === ',') { i += 1; continue; }
    if (c === '#') { while (i < source.length && source[i] !== '\n') i += 1; continue; }
    if (source.startsWith('...', i)) { tokens.push({ kind: '...', pos: i }); i += 3; continue; }
    if ('!$():=@[]{|}&'.includes(c)) { tokens.push({ kind: c, pos: i }); i += 1; continue; }
    if (c === '"') {
      if (source.startsWith('"""', i)) {
        const end = source.indexOf('"""', i + 3);
        if (end === -1) throw new GraphQLSyntaxError('unterminated block string', i);
        tokens.push({ kind: 'String', value: source.slice(i + 3, end), pos: i });
        i = end + 3;
        continue;
      }
      let j = i + 1;
      let value = '';
      while (j < source.length && source[j] !== '"') {
        if (source[j] === '\\') {
          const esc = source[j + 1];
          const map = { '"': '"', '/': '/', '\\': '\\', b: '\b', f: '\f', n: '\n', r: '\r', t: '\t' };
          if (esc === 'u') {
            value += String.fromCharCode(parseInt(source.slice(j + 2, j + 6), 16));
            j += 6;
          } else if (map[esc] !== undefined) {
            value += map[esc];
            j += 2;
          } else {
            throw new GraphQLSyntaxError(`invalid escape \\${esc}`, j);
          }
        } else {
          value += source[j];
          j += 1;
        }
      }
      if (j >= source.length) throw new GraphQLSyntaxError('unterminated string', i);
      tokens.push({ kind: 'String', value, pos: i });
      i = j + 1;
      continue;
    }
    if (isNameStart(c)) {
      let j = i;
      while (j < source.length && isNameChar(source[j])) j += 1;
      tokens.push({ kind: 'Name', value: source.slice(i, j), pos: i });
      i = j;
      continue;
    }
    if (/[-0-9]/.test(c)) {
      const match = /^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?/.exec(source.slice(i));
      if (!match) throw new GraphQLSyntaxError(`invalid number at ${i}`, i);
      const isFloat = Boolean(match[2] || match[3]);
      tokens.push({
        kind: isFloat ? 'Float' : 'Int',
        value: isFloat ? parseFloat(match[0]) : parseInt(match[0], 10),
        pos: i,
      });
      i += match[0].length;
      continue;
    }
    throw new GraphQLSyntaxError(`unexpected character ${JSON.stringify(c)}`, i);
  }
  tokens.push({ kind: 'EOF', pos: source.length });
  return tokens;
}

function parseGraphQL(source) {
  const tokens = tokenize(String(source));
  let index = 0;
  const peek = () => tokens[index];
  const next = () => tokens[index++];
  const expect = (kind) => {
    const token = next();
    if (token.kind !== kind) {
      throw new GraphQLSyntaxError(`expected ${kind}, found ${token.kind}`, token.pos);
    }
    return token;
  };
  const expectName = (value) => {
    const token = expect('Name');
    if (value && token.value !== value) {
      throw new GraphQLSyntaxError(`expected "${value}", found "${token.value}"`, token.pos);
    }
    return token.value;
  };

  function parseValue(isConst) {
    const token = next();
    switch (token.kind) {
      case '$': {
        if (isConst) throw new GraphQLSyntaxError('variable not allowed in constant value', token.pos);
        return { kind: 'Variable', name: expectName() };
      }
      case 'Int': return { kind: 'IntValue', value: token.value };
      case 'Float': return { kind: 'FloatValue', value: token.value };
      case 'String': return { kind: 'StringValue', value: token.value };
      case 'Name':
        if (token.value === 'true') return { kind: 'BooleanValue', value: true };
        if (token.value === 'false') return { kind: 'BooleanValue', value: false };
        if (token.value === 'null') return { kind: 'NullValue', value: null };
        return { kind: 'EnumValue', value: token.value };
      case '[': {
        const values = [];
        while (peek().kind !== ']') values.push(parseValue(isConst));
        expect(']');
        return { kind: 'ListValue', values };
      }
      case '{': {
        const fields = [];
        while (peek().kind !== '}') {
          const name = expectName();
          expect(':');
          fields.push({ name, value: parseValue(isConst) });
        }
        expect('}');
        return { kind: 'ObjectValue', fields };
      }
      default:
        throw new GraphQLSyntaxError(`unexpected token ${token.kind} in value`, token.pos);
    }
  }

  function parseTypeRef() {
    let ref;
    if (peek().kind === '[') {
      next();
      ref = listOf(parseTypeRef());
      expect(']');
    } else {
      ref = named(expectName());
    }
    if (peek().kind === '!') { next(); ref = nonNull(ref); }
    return ref;
  }

  function parseDirectives(isConst) {
    const directives = [];
    while (peek().kind === '@') {
      next();
      const name = expectName();
      const args = {};
      if (peek().kind === '(') {
        next();
        while (peek().kind !== ')') {
          const argName = expectName();
          expect(':');
          args[argName] = parseValue(isConst);
        }
        expect(')');
      }
      directives.push({ name, args });
    }
    return directives;
  }

  function parseSelectionSet() {
    expect('{');
    const selections = [];
    while (peek().kind !== '}') selections.push(parseSelection());
    expect('}');
    if (!selections.length) throw new GraphQLSyntaxError('selection set must not be empty', peek().pos);
    return selections;
  }

  function parseSelection() {
    if (peek().kind === '...') {
      next();
      if (peek().kind === 'Name' && peek().value !== 'on') {
        const name = expectName();
        return { kind: 'FragmentSpread', name, directives: parseDirectives(false) };
      }
      let typeCondition = null;
      if (peek().kind === 'Name' && peek().value === 'on') {
        next();
        typeCondition = expectName();
      }
      const directives = parseDirectives(false);
      return {
        kind: 'InlineFragment', typeCondition, directives,
        selectionSet: parseSelectionSet(),
      };
    }
    let name = expectName();
    let alias = null;
    if (peek().kind === ':') {
      next();
      alias = name;
      name = expectName();
    }
    const args = {};
    if (peek().kind === '(') {
      next();
      while (peek().kind !== ')') {
        const argName = expectName();
        expect(':');
        args[argName] = parseValue(false);
      }
      expect(')');
    }
    const directives = parseDirectives(false);
    const selectionSet = peek().kind === '{' ? parseSelectionSet() : null;
    return { kind: 'Field', name, alias, args, directives, selectionSet };
  }

  const definitions = [];
  while (peek().kind !== 'EOF') {
    if (peek().kind === '{') {
      definitions.push({
        kind: 'Operation', operation: 'query', name: null,
        variableDefinitions: [], directives: [],
        selectionSet: parseSelectionSet(),
      });
      continue;
    }
    const keyword = expectName();
    if (keyword === 'query' || keyword === 'mutation' || keyword === 'subscription') {
      const name = peek().kind === 'Name' ? expectName() : null;
      const variableDefinitions = [];
      if (peek().kind === '(') {
        next();
        while (peek().kind !== ')') {
          expect('$');
          const varName = expectName();
          expect(':');
          const type = parseTypeRef();
          let defaultValue;
          if (peek().kind === '=') { next(); defaultValue = parseValue(true); }
          parseDirectives(true);
          variableDefinitions.push({ name: varName, type, defaultValue });
        }
        expect(')');
      }
      const directives = parseDirectives(false);
      definitions.push({
        kind: 'Operation', operation: keyword, name,
        variableDefinitions, directives,
        selectionSet: parseSelectionSet(),
      });
    } else if (keyword === 'fragment') {
      const name = expectName();
      expectName('on');
      const typeCondition = expectName();
      const directives = parseDirectives(false);
      definitions.push({
        kind: 'Fragment', name, typeCondition, directives,
        selectionSet: parseSelectionSet(),
      });
    } else {
      throw new GraphQLSyntaxError(
        `unexpected definition "${keyword}" (only executable documents are accepted)`,
        peek().pos,
      );
    }
  }
  if (!definitions.length) throw new GraphQLSyntaxError('empty document', 0);
  return { definitions };
}

// ---------------------------------------------------------------------------
// Introspection types (__schema / __type / __typename)
// ---------------------------------------------------------------------------
function addIntrospectionTypes(schema) {
  const { types } = schema;
  const field = (name, type, resolve, args) => ({
    name, type, args: args || new Map(), resolve,
  });
  const typeRefOf = (type) => ({ __typeRef: type });
  const namedType = (name) => ({ __namedType: name });

  types.set('__TypeKind', {
    kind: 'ENUM', name: '__TypeKind',
    enumValues: ['SCALAR', 'OBJECT', 'INTERFACE', 'UNION', 'ENUM', 'INPUT_OBJECT', 'LIST', 'NON_NULL'],
  });
  types.set('__DirectiveLocation', {
    kind: 'ENUM', name: '__DirectiveLocation',
    enumValues: ['QUERY', 'MUTATION', 'SUBSCRIPTION', 'FIELD_DEFINITION', 'FRAGMENT_SPREAD', 'INLINE_FRAGMENT'],
  });

  types.set('__Type', {
    kind: 'OBJECT', name: '__Type',
    fields: new Map([
      ['kind', field('kind', nonNull(named('__TypeKind')), (parent) => {
        if (parent.__typeRef) return parent.__typeRef.kind === 'NAMED'
          ? (types.get(parent.__typeRef.name) || {}).kind || 'SCALAR'
          : parent.__typeRef.kind;
        return (types.get(parent.__namedType) || {}).kind || null;
      })],
      ['name', field('name', named('String'), (parent) => {
        if (parent.__typeRef) {
          return parent.__typeRef.kind === 'NAMED' ? parent.__typeRef.name : null;
        }
        return parent.__namedType;
      })],
      ['description', field('description', named('String'), (parent) => {
        const name = parent.__namedType || (parent.__typeRef && parent.__typeRef.name);
        return (types.get(name) || {}).description || null;
      })],
      ['fields', field('fields', listOf(nonNull(named('__Field'))), (parent, args) => {
        const name = parent.__namedType || (parent.__typeRef && parent.__typeRef.name);
        const type = types.get(name);
        if (!type || type.kind !== 'OBJECT') return null;
        return [...type.fields.values()]
          .filter((f) => args.includeDeprecated || !f.name.startsWith('__'))
          .map((f) => ({ __field: f, __parentType: name }));
      }, new Map([['includeDeprecated', {
        name: 'includeDeprecated', type: named('Boolean'), defaultValue: false,
      }]]))],
      ['inputFields', field('inputFields', listOf(nonNull(named('__InputValue'))), (parent) => {
        const name = parent.__namedType || (parent.__typeRef && parent.__typeRef.name);
        const type = types.get(name);
        if (!type || type.kind !== 'INPUT_OBJECT') return null;
        return [...type.inputFields.values()].map((f) => ({ __inputValue: f }));
      })],
      ['enumValues', field('enumValues', listOf(nonNull(named('__EnumValue'))), (parent) => {
        const name = parent.__namedType || (parent.__typeRef && parent.__typeRef.name);
        const type = types.get(name);
        if (!type || type.kind !== 'ENUM') return null;
        return type.enumValues.map((value) => ({ __enumValue: value }));
      })],
      ['ofType', field('ofType', named('__Type'), (parent) => {
        if (parent.__typeRef && parent.__typeRef.kind !== 'NAMED') {
          return typeRefOf(parent.__typeRef.ofType);
        }
        return null;
      })],
      ['possibleTypes', field('possibleTypes', listOf(nonNull(named('__Type'))), () => null)],
      ['interfaces', field('interfaces', listOf(nonNull(named('__Type'))), () => [])],
      ['specifiedByURL', field('specifiedByURL', named('String'), () => null)],
    ]),
  });
  types.set('__Field', {
    kind: 'OBJECT', name: '__Field',
    fields: new Map([
      ['name', field('name', nonNull(named('String')), (p) => p.__field.name)],
      ['description', field('description', named('String'), (p) => p.__field.description || null)],
      ['args', field('args', nonNull(listOf(nonNull(named('__InputValue')))),
        (p) => [...(p.__field.args || new Map()).values()].map((a) => ({ __inputValue: a })))],
      ['type', field('type', nonNull(named('__Type')), (p) => typeRefOf(p.__field.type))],
      ['isDeprecated', field('isDeprecated', nonNull(named('Boolean')), () => false)],
      ['deprecationReason', field('deprecationReason', named('String'), () => null)],
    ]),
  });
  types.set('__InputValue', {
    kind: 'OBJECT', name: '__InputValue',
    fields: new Map([
      ['name', field('name', nonNull(named('String')), (p) => p.__inputValue.name)],
      ['description', field('description', named('String'), () => null)],
      ['type', field('type', nonNull(named('__Type')), (p) => typeRefOf(p.__inputValue.type))],
      ['defaultValue', field('defaultValue', named('String'), (p) => (
        p.__inputValue.defaultValue !== undefined
          ? JSON.stringify(p.__inputValue.defaultValue) : null
      ))],
      ['isDeprecated', field('isDeprecated', nonNull(named('Boolean')), () => false)],
      ['deprecationReason', field('deprecationReason', named('String'), () => null)],
    ]),
  });
  types.set('__EnumValue', {
    kind: 'OBJECT', name: '__EnumValue',
    fields: new Map([
      ['name', field('name', nonNull(named('String')), (p) => p.__enumValue)],
      ['description', field('description', named('String'), () => null)],
      ['isDeprecated', field('isDeprecated', nonNull(named('Boolean')), () => false)],
      ['deprecationReason', field('deprecationReason', named('String'), () => null)],
    ]),
  });
  types.set('__Directive', {
    kind: 'OBJECT', name: '__Directive',
    fields: new Map([
      ['name', field('name', nonNull(named('String')), (p) => p.__directive.name)],
      ['description', field('description', named('String'), (p) => p.__directive.description)],
      ['locations', field('locations', nonNull(listOf(nonNull(named('__DirectiveLocation')))),
        (p) => p.__directive.locations)],
      ['args', field('args', nonNull(listOf(nonNull(named('__InputValue')))),
        (p) => p.__directive.args.map((a) => ({ __inputValue: a })))],
      ['isRepeatable', field('isRepeatable', nonNull(named('Boolean')), () => false)],
    ]),
  });
  const directives = [
    {
      name: 'include', description: 'Include field/fragment when if=true.',
      locations: ['FIELD_DEFINITION', 'FRAGMENT_SPREAD', 'INLINE_FRAGMENT'],
      args: [{ name: 'if', type: nonNull(named('Boolean')) }],
    },
    {
      name: 'skip', description: 'Skip field/fragment when if=true.',
      locations: ['FIELD_DEFINITION', 'FRAGMENT_SPREAD', 'INLINE_FRAGMENT'],
      args: [{ name: 'if', type: nonNull(named('Boolean')) }],
    },
  ];
  types.set('__Schema', {
    kind: 'OBJECT', name: '__Schema',
    fields: new Map([
      ['description', field('description', named('String'),
        () => `Vazi DB GraphQL schema generated from database ${schema.database || ''}`
          + ` (active revision ${schema.activeRevision})`)],
      ['queryType', field('queryType', nonNull(named('__Type')), () => namedType(schema.queryType))],
      ['mutationType', field('mutationType', named('__Type'),
        () => (schema.mutationType ? namedType(schema.mutationType) : null))],
      ['subscriptionType', field('subscriptionType', named('__Type'),
        () => (schema.subscriptionType ? namedType(schema.subscriptionType) : null))],
      ['types', field('types', nonNull(listOf(nonNull(named('__Type')))),
        () => [...types.keys()].map((name) => namedType(name)))],
      ['directives', field('directives', nonNull(listOf(nonNull(named('__Directive')))),
        () => directives.map((d) => ({ __directive: d })))],
    ]),
  });
}

// ---------------------------------------------------------------------------
// Validation + execution
// ---------------------------------------------------------------------------
function gqlError(message, path, code) {
  return { message, ...(path ? { path } : {}), extensions: { code: code || 'GRAPHQL_VALIDATION_FAILED' } };
}

function valueFromAST(node, variables) {
  switch (node.kind) {
    case 'Variable': return variables[node.name];
    case 'IntValue': case 'FloatValue': case 'StringValue':
    case 'BooleanValue': case 'EnumValue': return node.value;
    case 'NullValue': return null;
    case 'ListValue': return node.values.map((v) => valueFromAST(v, variables));
    case 'ObjectValue': {
      const obj = {};
      for (const f of node.fields) obj[f.name] = valueFromAST(f.value, variables);
      return obj;
    }
    default: return undefined;
  }
}

function coerceInput(schema, ref, value, pathLabel, errors) {
  if (value === null || value === undefined) {
    if (isNonNull(ref)) errors.push(gqlError(`${pathLabel} must not be null`, null, 'BAD_USER_INPUT'));
    return value ?? null;
  }
  if (ref.kind === 'NON_NULL') return coerceInput(schema, ref.ofType, value, pathLabel, errors);
  if (ref.kind === 'LIST') {
    const items = Array.isArray(value) ? value : [value];
    return items.map((item, i) => coerceInput(schema, ref.ofType, item, `${pathLabel}[${i}]`, errors));
  }
  const type = schema.types.get(ref.name);
  if (!type) {
    errors.push(gqlError(`${pathLabel}: unknown type ${ref.name}`, null, 'BAD_USER_INPUT'));
    return value;
  }
  if (type.kind === 'INPUT_OBJECT') {
    if (typeof value !== 'object' || Array.isArray(value)) {
      errors.push(gqlError(`${pathLabel} must be an object`, null, 'BAD_USER_INPUT'));
      return value;
    }
    const out = {};
    for (const key of Object.keys(value)) {
      if (!type.inputFields.has(key)) {
        errors.push(gqlError(`${pathLabel}: unknown field "${key}" on ${ref.name}`, null, 'BAD_USER_INPUT'));
      }
    }
    for (const field of type.inputFields.values()) {
      if (value[field.name] === undefined) {
        if (isNonNull(field.type)) {
          errors.push(gqlError(`${pathLabel}.${field.name} is required`, null, 'BAD_USER_INPUT'));
        }
      } else {
        out[field.name] = coerceInput(schema, field.type, value[field.name], `${pathLabel}.${field.name}`, errors);
      }
    }
    return out;
  }
  if (type.kind === 'ENUM') {
    if (!type.enumValues.includes(value)) {
      errors.push(gqlError(`${pathLabel}: "${value}" is not a valid ${ref.name}`, null, 'BAD_USER_INPUT'));
    }
    return value;
  }
  switch (ref.name) {
    case 'Int':
      if (!Number.isInteger(value)) errors.push(gqlError(`${pathLabel} must be an Int`, null, 'BAD_USER_INPUT'));
      return value;
    case 'Float':
      if (typeof value !== 'number') errors.push(gqlError(`${pathLabel} must be a Float`, null, 'BAD_USER_INPUT'));
      return value;
    case 'Boolean':
      if (typeof value !== 'boolean') errors.push(gqlError(`${pathLabel} must be a Boolean`, null, 'BAD_USER_INPUT'));
      return value;
    case 'String': case 'ID':
      if (typeof value !== 'string' && typeof value !== 'number') {
        errors.push(gqlError(`${pathLabel} must be a String`, null, 'BAD_USER_INPUT'));
      }
      return String(value);
    case 'BigInt':
      if (typeof value === 'string' && /^-?[0-9]+$/.test(value)) return value;
      if (Number.isInteger(value)) return value;
      errors.push(gqlError(`${pathLabel} must be a BigInt (integer or integer string)`, null, 'BAD_USER_INPUT'));
      return value;
    case 'Decimal':
      if (typeof value !== 'string' && typeof value !== 'number') {
        errors.push(gqlError(`${pathLabel} must be a Decimal string`, null, 'BAD_USER_INPUT'));
      }
      return String(value);
    default:
      return value; // Money/DateTime/Date/Time/JSON/GeoPoint: checked at SQL conversion
  }
}

function collectFields(schema, typeName, selectionSet, fragments, variables, visited, errors) {
  const grouped = new Map();
  const visit = (selections, currentType) => {
    for (const sel of selections) {
      if (!shouldInclude(sel.directives, variables)) continue;
      if (sel.kind === 'Field') {
        const key = sel.alias || sel.name;
        if (!grouped.has(key)) grouped.set(key, []);
        grouped.get(key).push({ node: sel, typeName: currentType });
      } else if (sel.kind === 'InlineFragment') {
        if (!sel.typeCondition || sel.typeCondition === currentType) {
          visit(sel.selectionSet, sel.typeCondition || currentType);
        }
      } else if (sel.kind === 'FragmentSpread') {
        if (visited.has(sel.name)) {
          errors.push(gqlError(`fragment cycle involving "${sel.name}"`));
          continue;
        }
        const fragment = fragments.get(sel.name);
        if (!fragment) {
          errors.push(gqlError(`unknown fragment "${sel.name}"`));
          continue;
        }
        if (fragment.typeCondition === currentType) {
          visited.add(sel.name);
          visit(fragment.selectionSet, fragment.typeCondition);
          visited.delete(sel.name);
        }
      }
    }
  };
  visit(selectionSet, typeName);
  return grouped;
}

function shouldInclude(directives, variables) {
  for (const directive of directives || []) {
    if (directive.name === 'skip' && valueFromAST(directive.args.if, variables) === true) return false;
    if (directive.name === 'include' && valueFromAST(directive.args.if, variables) !== true) return false;
  }
  return true;
}

function validateSelectionSet(schema, typeName, selectionSet, fragments, errors, visitedFragments) {
  const type = schema.types.get(typeName);
  if (!type) {
    errors.push(gqlError(`unknown type "${typeName}"`));
    return;
  }
  for (const sel of selectionSet) {
    for (const directive of sel.directives || []) {
      if (!['include', 'skip'].includes(directive.name)) {
        errors.push(gqlError(`unknown directive "@${directive.name}"`));
      }
    }
    if (sel.kind === 'Field') {
      if (sel.name === '__typename') continue;
      if (sel.name === '__schema' || sel.name === '__type') {
        if (typeName !== schema.queryType) {
          errors.push(gqlError(`"${sel.name}" is only available on the query root`));
          continue;
        }
        const target = sel.name === '__schema' ? '__Schema' : '__Type';
        if (!sel.selectionSet) errors.push(gqlError(`field "${sel.name}" requires a selection set`));
        else validateSelectionSet(schema, target, sel.selectionSet, fragments, errors, visitedFragments);
        continue;
      }
      const field = type.fields && type.fields.get(sel.name);
      if (!field) {
        errors.push(gqlError(`cannot query field "${sel.name}" on type "${typeName}"`));
        continue;
      }
      for (const argName of Object.keys(sel.args)) {
        if (!field.args.has(argName)) {
          errors.push(gqlError(`unknown argument "${argName}" on field "${typeName}.${sel.name}"`));
        }
      }
      for (const arg of field.args.values()) {
        if (isNonNull(arg.type) && arg.defaultValue === undefined && sel.args[arg.name] === undefined) {
          errors.push(gqlError(`field "${sel.name}" argument "${arg.name}" is required`));
        }
      }
      const fieldTypeName = unwrapNamed(field.type);
      const fieldType = schema.types.get(fieldTypeName);
      if (fieldType && fieldType.kind === 'OBJECT') {
        if (!sel.selectionSet) {
          errors.push(gqlError(`field "${sel.name}" of type "${printTypeRef(field.type)}" requires a selection set`));
        } else {
          validateSelectionSet(schema, fieldTypeName, sel.selectionSet, fragments, errors, visitedFragments);
        }
      } else if (sel.selectionSet) {
        errors.push(gqlError(`field "${sel.name}" of type "${printTypeRef(field.type)}" must not have a selection set`));
      }
    } else if (sel.kind === 'InlineFragment') {
      const target = sel.typeCondition || typeName;
      if (sel.typeCondition && !schema.types.has(sel.typeCondition)) {
        errors.push(gqlError(`unknown type "${sel.typeCondition}" in inline fragment`));
      } else if (target === typeName) {
        validateSelectionSet(schema, target, sel.selectionSet, fragments, errors, visitedFragments);
      }
    } else if (sel.kind === 'FragmentSpread') {
      const fragment = fragments.get(sel.name);
      if (!fragment) {
        errors.push(gqlError(`unknown fragment "${sel.name}"`));
      } else if (!visitedFragments.has(sel.name)) {
        visitedFragments.add(sel.name);
        if (fragment.typeCondition === typeName) {
          validateSelectionSet(schema, typeName, fragment.selectionSet, fragments, errors, visitedFragments);
        }
        visitedFragments.delete(sel.name);
      }
    }
  }
}

async function completeValue(schema, ref, value, selectionSet, ctx, path, errors) {
  if (value === null || value === undefined) {
    if (isNonNull(ref)) {
      errors.push(gqlError(`non-nullable field at ${path.join('.')} resolved to null`, path, 'NON_NULL_VIOLATION'));
    }
    return null;
  }
  if (ref.kind === 'NON_NULL') {
    return completeValue(schema, ref.ofType, value, selectionSet, ctx, path, errors);
  }
  if (ref.kind === 'LIST') {
    const items = Array.isArray(value) ? value : [value];
    // Parallel so relation fields across parents batch into one
    // IN (...) query instead of resolving parent-by-parent.
    return Promise.all(items.map((item, i) => completeValue(
      schema, ref.ofType, item, selectionSet, ctx, [...path, i], errors,
    )));
  }
  const type = schema.types.get(ref.name);
  if (type && type.kind === 'OBJECT') {
    return executeSelectionSet(schema, ref.name, value, selectionSet || [], ctx, path, errors);
  }
  if (ref.name === 'BigInt') return String(value); // exact; see header (breaking)
  return value;
}

async function executeSelectionSet(schema, typeName, parent, selectionSet, ctx, path, errors, serial = false) {
  const type = schema.types.get(typeName);
  const grouped = collectFields(schema, typeName, selectionSet, ctx.fragments, ctx.variables, new Set(), errors);
  const out = {};
  const runField = async ([responseKey, fieldNodes]) => {
    const { node } = fieldNodes[0];
    const fieldPath = [...path, responseKey];
    if (node.name === '__typename') { out[responseKey] = typeName; return; }
    let field;
    let resolved;
    try {
      if (node.name === '__schema' || node.name === '__type') {
        if (node.name === '__schema') {
          field = { type: nonNull(named('__Schema')), args: new Map() };
          resolved = {};
        } else {
          field = {
            type: named('__Type'),
            args: new Map([['name', { name: 'name', type: nonNull(named('String')) }]]),
          };
          const typeNameArg = valueFromAST(node.args.name, ctx.variables);
          resolved = schema.types.has(typeNameArg) ? { __namedType: typeNameArg } : null;
        }
      } else {
        field = type.fields.get(node.name);
        const args = {};
        const argErrors = [];
        for (const arg of field.args.values()) {
          let raw = node.args[arg.name] !== undefined
            ? valueFromAST(node.args[arg.name], ctx.variables)
            : undefined;
          if (raw === undefined) raw = arg.defaultValue;
          if (raw !== undefined) {
            args[arg.name] = coerceInput(schema, arg.type, raw, `argument ${arg.name}`, argErrors);
          }
        }
        if (argErrors.length) throw Object.assign(new Error(argErrors[0].message), { gqlErrors: argErrors });
        const mergedSelection = fieldNodes.flatMap((entry) => entry.node.selectionSet || []);
        if (field.resolve) {
          resolved = await field.resolve(parent, args, ctx, mergedSelection);
        } else if (field.column) {
          resolved = parent ? parent[field.column] ?? null : null;
        } else {
          resolved = parent ? parent[node.name] ?? null : null;
        }
        var selectionForCompletion = mergedSelection;
      }
      out[responseKey] = await completeValue(
        schema, field.type, resolved,
        node.name === '__schema' || node.name === '__type'
          ? node.selectionSet : selectionForCompletion,
        ctx, fieldPath, errors,
      );
    } catch (err) {
      out[responseKey] = null;
      if (err.gqlErrors) errors.push(...err.gqlErrors.map((e) => ({ ...e, path: fieldPath })));
      else {
        errors.push(gqlError(
          err.message || String(err), fieldPath,
          err.code !== undefined ? `VAZI_${err.code}` : 'FIELD_ERROR',
        ));
      }
    }
  };
  const entries = [...grouped];
  if (serial) {
    for (const entry of entries) await runField(entry); // mutation root: spec-serial
  } else {
    await Promise.all(entries.map(runField));
  }
  return out;
}


// ---------------------------------------------------------------------------
// Persisted queries
// ---------------------------------------------------------------------------
function hashPersistedQuery(document) {
  return crypto.createHash('sha256').update(String(document), 'utf8').digest('hex');
}

/** Registry of persisted GraphQL documents. In-memory by default;
 * pass {file} for JSON-file persistence (loaded on construction,
 * rewritten atomically on register/delete). */
class PersistedQueryRegistry {
  constructor({ file = null } = {}) {
    this.file = file;
    this.documents = new Map();
    if (file && fs.existsSync(file)) {
      const parsed = JSON.parse(fs.readFileSync(file, 'utf8'));
      for (const [id, document] of Object.entries(parsed)) {
        this.documents.set(id, document);
      }
    }
  }

  persist() {
    if (!this.file) return;
    const tmp = `${this.file}.tmp`;
    fs.writeFileSync(tmp, JSON.stringify(Object.fromEntries(this.documents), null, 2));
    fs.renameSync(tmp, this.file);
  }

  /** Register a document; id defaults to its SHA-256 hex. Returns id. */
  register(document, id = null) {
    if (!document || typeof document !== 'string') {
      throw new Error('register(document) requires a GraphQL document string');
    }
    parseGraphQL(document); // fail fast on syntax errors
    const key = id || hashPersistedQuery(document);
    this.documents.set(key, document);
    this.persist();
    return key;
  }

  get(id) { return this.documents.get(id) ?? null; }
  has(id) { return this.documents.has(id); }
  delete(id) {
    const existed = this.documents.delete(id);
    if (existed) this.persist();
    return existed;
  }
  get size() { return this.documents.size; }
}

function asRegistry(persistedQueries) {
  if (!persistedQueries) return null;
  if (persistedQueries instanceof PersistedQueryRegistry) return persistedQueries;
  if (persistedQueries instanceof Map) {
    return {
      get: (id) => persistedQueries.get(id) ?? null,
      register: (document, id) => {
        const key = id || hashPersistedQuery(document);
        persistedQueries.set(key, document);
        return key;
      },
    };
  }
  if (typeof persistedQueries === 'object') {
    return {
      get: (id) => persistedQueries[id] ?? null,
      register: (document, id) => {
        const key = id || hashPersistedQuery(document);
        persistedQueries[key] = document;
        return key;
      },
    };
  }
  return null;
}

/** Resolve query/persistedQueryId to a document string, or {error}. */
function resolvePersisted({ query, persistedQueryId, persistedQueries }) {
  const registry = asRegistry(persistedQueries);
  if (query && persistedQueryId && registry) {
    registry.register(query, persistedQueryId); // APQ-style register-on-send
    return { query };
  }
  if (!query && persistedQueryId) {
    const document = registry ? registry.get(persistedQueryId) : null;
    if (!document) {
      return {
        error: gqlError(
          `persisted query not found: ${persistedQueryId}`,
          null, 'PERSISTED_QUERY_NOT_FOUND',
        ),
      };
    }
    return { query: document };
  }
  return { query };
}

// ---------------------------------------------------------------------------
// Subscriptions over the durable change feed
// ---------------------------------------------------------------------------
function parseOperation(query, operationName) {
  let document;
  try {
    document = parseGraphQL(query);
  } catch (err) {
    return { error: gqlError(err.message, null, 'GRAPHQL_PARSE_FAILED') };
  }
  const operations = document.definitions.filter((d) => d.kind === 'Operation');
  const fragments = new Map(
    document.definitions.filter((d) => d.kind === 'Fragment').map((f) => [f.name, f]),
  );
  let operation;
  if (operationName) {
    operation = operations.find((op) => op.name === operationName);
    if (!operation) return { error: gqlError(`unknown operation "${operationName}"`) };
  } else if (operations.length === 1) {
    operation = operations[0];
  } else {
    return { error: gqlError('operationName is required when the document has multiple operations') };
  }
  return { operation, fragments };
}

function coerceVariables(schema, operation, variables) {
  const coerced = {};
  const errors = [];
  for (const definition of operation.variableDefinitions) {
    let value = variables ? variables[definition.name] : undefined;
    if (value === undefined && definition.defaultValue !== undefined) {
      value = valueFromAST(definition.defaultValue, {});
    }
    if (value === undefined) {
      if (isNonNull(definition.type)) {
        errors.push(gqlError(`variable "$${definition.name}" is required`, null, 'BAD_USER_INPUT'));
      }
      continue;
    }
    coerced[definition.name] = coerceInput(
      schema, definition.type, value, `variable $${definition.name}`, errors,
    );
  }
  return { coerced, errors };
}

/**
 * Subscribe to table changes. Returns an async iterator of GraphQL
 * results ({data:{tableChanged:{...}}} per event; a single
 * {errors:[...]} then completion on validation/feed errors).
 * Single consumer: call next() sequentially (for await does).
 * iterator.return() (or breaking for-await) unsubscribes; a pending
 * next() then resolves {done:true} within one poll interval.
 * At-least-once: resume with the subscription's `since` argument
 * set to the last seq processed; duplicates are possible when
 * resuming from an older seq.
 */
function subscribeGraphQL({
  rest, schema = null, relations = null, query = null, variables = {},
  operationName = null, persistedQueryId = null, persistedQueries = null,
  pollIntervalMs = 250,
} = {}) {
  let closed = false;
  let started = null; // Promise<{error}|{schema,operation,fragments,coerced,table,cursor}>
  let buffer = [];
  let failure = null;

  async function start() {
    const resolved = resolvePersisted({ query, persistedQueryId, persistedQueries });
    if (resolved.error) return { error: resolved.error };
    if (!resolved.query) return { error: gqlError('subscription requires a query or persistedQueryId', null, 'BAD_REQUEST') };
    const parsed = parseOperation(resolved.query, operationName);
    if (parsed.error) return { error: parsed.error };
    const { operation, fragments } = parsed;
    if (operation.operation !== 'subscription') {
      return { error: gqlError('subscribeGraphQL requires a subscription operation (use executeGraphQL for queries/mutations)', null, 'BAD_REQUEST') };
    }
    const effectiveSchema = schema
      || buildGraphQLSchema(await rest.database(), { relations: relations || [] });
    const { coerced, errors: variableErrors } = coerceVariables(effectiveSchema, operation, variables);
    if (variableErrors.length) return { errors: variableErrors };
    const validationErrors = [];
    validateSelectionSet(
      effectiveSchema, effectiveSchema.subscriptionType,
      operation.selectionSet, fragments, validationErrors, new Set(),
    );
    if (validationErrors.length) return { errors: validationErrors };
    const grouped = collectFields(
      effectiveSchema, effectiveSchema.subscriptionType,
      operation.selectionSet, fragments, coerced, new Set(), [],
    );
    if (grouped.size !== 1) {
      return { error: gqlError('a subscription must have exactly one root field', null, 'GRAPHQL_VALIDATION_FAILED') };
    }
    const [[, fieldNodes]] = [...grouped];
    const node = fieldNodes[0].node;
    const table = valueFromAST(node.args.table, coerced);
    const sinceRaw = node.args.since !== undefined
      ? valueFromAST(node.args.since, coerced) : null;
    let cursor;
    if (sinceRaw !== null && sinceRaw !== undefined) {
      cursor = Number(sinceRaw);
      if (!Number.isSafeInteger(cursor) || cursor < 0) {
        return { error: gqlError(`since must be a non-negative integer seq, got ${JSON.stringify(sinceRaw)}`, null, 'BAD_USER_INPUT') };
      }
    } else {
      const page = await rest.changesSince(0, { table, limit: 1 });
      cursor = page.latest_seq ?? page.next_since ?? 0;
    }
    return {
      schema: effectiveSchema, operation, fragments, coerced, table, cursor,
    };
  }

  async function next() {
    if (closed) return { done: true, value: undefined };
    if (!started) started = start();
    let state;
    try {
      state = await started;
    } catch (err) {
      closed = true;
      return { done: false, value: { errors: [gqlError(err.message || String(err), null, err.code !== undefined ? `VAZI_${err.code}` : 'SUBSCRIPTION_ERROR')] } };
    }
    if (state.error || state.errors) {
      closed = true;
      return { done: false, value: { errors: state.errors || [state.error] } };
    }
    for (;;) {
      if (closed) return { done: true, value: undefined };
      if (failure) {
        const err = failure;
        failure = null;
        closed = true;
        return { done: false, value: { errors: [gqlError(err.message || String(err), null, err.code !== undefined ? `VAZI_${err.code}` : 'SUBSCRIPTION_ERROR')] } };
      }
      if (buffer.length) {
        const event = buffer.shift();
        const errors = [];
        const ctx = {
          rest, schema: state.schema, fragments: state.fragments, variables: state.coerced,
        };
        const data = await executeSelectionSet(
          state.schema, state.schema.subscriptionType,
          {
            tableChanged: {
              seq: String(event.seq),
              operation: event.op,
              table: event.table,
              row: event.row ?? null,
              pk: event.pk ?? null,
              revision: event.revision ?? null,
              commitSeq: event.commit_seq !== undefined ? String(event.commit_seq) : null,
              lsn: event.lsn !== undefined ? String(event.lsn) : null,
            },
          },
          state.operation.selectionSet, ctx, [], errors,
        );
        return { done: false, value: errors.length ? { data, errors } : { data } };
      }
      try {
        const page = await rest.changesSince(state.cursor, { table: state.table, limit: 256 });
        for (const event of page.events || []) {
          state.cursor = Math.max(state.cursor, event.seq);
          buffer.push(event);
        }
        if (page.next_since !== undefined) {
          state.cursor = Math.max(state.cursor, page.next_since);
        }
        if (buffer.length) continue;
      } catch (err) {
        failure = err;
        continue;
      }
      // Interruptible sleep so return() settles promptly.
      const deadline = Date.now() + pollIntervalMs;
      while (!closed && Date.now() < deadline) {
        await new Promise((r) => setTimeout(r, Math.min(10, deadline - Date.now())));
      }
    }
  }

  return {
    [Symbol.asyncIterator]() { return this; },
    next,
    async return() {
      closed = true;
      return { done: true, value: undefined };
    },
    async throw(err) {
      closed = true;
      throw err;
    },
  };
}

/**
 * Execute a GraphQL document against VAZI.
 * Provide either `schema` (from buildGraphQLSchema) or let it be
 * generated from `rest.database()`. Returns {data, errors?}.
 */
async function executeGraphQL({
  rest, schema = null, relations = null, query = null, variables = {},
  operationName = null, persistedQueryId = null, persistedQueries = null,
}) {
  const resolved = resolvePersisted({ query, persistedQueryId, persistedQueries });
  if (resolved.error) return { errors: [resolved.error] };
  if (!resolved.query) {
    return { errors: [gqlError('request must include a GraphQL "query" string or a persistedQueryId', null, 'BAD_REQUEST')] };
  }
  const parsed = parseOperation(resolved.query, operationName);
  if (parsed.error) return { errors: [parsed.error] };
  const { operation, fragments } = parsed;
  if (operation.operation === 'subscription') {
    return { errors: [gqlError('subscriptions need a streaming transport: use subscribeGraphQL() (async iterator) or the graphql-transport-ws WebSocket on the GraphQL path', null, 'NOT_SUPPORTED')] };
  }

  const effectiveSchema = schema || buildGraphQLSchema(await rest.database(), { relations: relations || [] });

  const { coerced: coercedVariables, errors: variableErrors } = coerceVariables(
    effectiveSchema, operation, variables,
  );
  if (variableErrors.length) return { errors: variableErrors };

  const rootType = operation.operation === 'mutation'
    ? effectiveSchema.mutationType : effectiveSchema.queryType;
  if (!rootType) return { errors: [gqlError('schema has no mutation root')] };

  const validationErrors = [];
  validateSelectionSet(
    effectiveSchema, rootType, operation.selectionSet, fragments, validationErrors, new Set(),
  );
  if (validationErrors.length) return { errors: validationErrors };

  const errors = [];
  const ctx = { rest, schema: effectiveSchema, fragments, variables: coercedVariables };
  const data = await executeSelectionSet(
    effectiveSchema, rootType, {}, operation.selectionSet, ctx, [], errors,
    operation.operation === 'mutation',
  );
  return errors.length ? { data, errors } : { data };
}

// ---------------------------------------------------------------------------
// HTTP handler / server
// ---------------------------------------------------------------------------
function restForRequest(baseRest, req) {
  const header = typeof req === 'string'
    ? req : (req.headers && req.headers.authorization);
  if (!header) return baseRest;
  const options = {
    host: baseRest.host, port: baseRest.port,
    tlsCaPath: baseRest.tlsCaPath, tlsServerName: baseRest.tlsServerName,
    timeoutMs: baseRest.timeoutMs,
  };
  if (/^Bearer\s+/i.test(header)) {
    options.token = header.replace(/^Bearer\s+/i, '');
  } else if (/^Basic\s+/i.test(header)) {
    const decoded = Buffer.from(header.replace(/^Basic\s+/i, ''), 'base64').toString('utf8');
    const separator = decoded.indexOf(':');
    options.username = separator === -1 ? decoded : decoded.slice(0, separator);
    options.password = separator === -1 ? '' : decoded.slice(separator + 1);
  } else {
    return baseRest;
  }
  return new RestClient(options);
}

/**
 * Express-compatible (req, res) handler; also works on plain
 * node:http. The generated schema is cached and regenerated when
 * older than refreshMs (default 5s), so new tables appear without a
 * restart. handler.refresh() forces regeneration; handler.schema()
 * returns the current generated schema (or null before first load).
 */
function createGraphQLHandler({
  rest, refreshMs = 5000, relations = [], persistedQueries = null,
  subscriptionPollMs = 250,
} = {}) {
  if (!rest) throw new Error('createGraphQLHandler requires {rest} (a RestClient)');
  const registry = persistedQueries instanceof PersistedQueryRegistry
    ? persistedQueries
    : (persistedQueries ? new PersistedQueryRegistry(persistedQueries) : new PersistedQueryRegistry());
  let cachedSchema = null;
  let cachedAt = 0;
  async function currentSchema(force = false) {
    if (force || !cachedSchema || Date.now() - cachedAt > refreshMs) {
      cachedSchema = buildGraphQLSchema(await rest.database(), { relations });
      cachedAt = Date.now();
    }
    return cachedSchema;
  }
  async function handler(req, res) {
    const send = (status, payload) => {
      const body = JSON.stringify(payload);
      res.writeHead(status, { 'Content-Type': 'application/json' });
      res.end(body);
    };
    try {
      let query;
      let variables = {};
      let operationName = null;
      let persistedQueryId = null;
      if (req.method === 'GET') {
        const url = new URL(req.url, 'http://localhost');
        query = url.searchParams.get('query');
        operationName = url.searchParams.get('operationName');
        persistedQueryId = url.searchParams.get('persistedQueryId');
        const rawVariables = url.searchParams.get('variables');
        if (rawVariables) variables = JSON.parse(rawVariables);
        const rawExtensions = url.searchParams.get('extensions');
        if (rawExtensions && !persistedQueryId) {
          const extensions = JSON.parse(rawExtensions);
          persistedQueryId = extensions.persistedQuery
            && extensions.persistedQuery.sha256Hash;
        }
      } else if (req.method === 'POST') {
        const chunks = [];
        for await (const chunk of req) chunks.push(chunk);
        const text = Buffer.concat(chunks).toString('utf8');
        const contentType = String(req.headers['content-type'] || '');
        if (contentType.includes('application/graphql')) {
          query = text;
        } else {
          const body = text ? JSON.parse(text) : {};
          query = body.query;
          variables = body.variables || {};
          operationName = body.operationName || null;
          persistedQueryId = body.persistedQueryId
            || (body.extensions && body.extensions.persistedQuery
              && body.extensions.persistedQuery.sha256Hash)
            || null;
        }
      } else {
        send(405, { errors: [gqlError(`method ${req.method} not allowed`, null, 'METHOD_NOT_ALLOWED')] });
        return;
      }
      if ((!query || typeof query !== 'string') && !persistedQueryId) {
        send(400, { errors: [gqlError('request must include a GraphQL "query" string or a persistedQueryId', null, 'BAD_REQUEST')] });
        return;
      }
      const schema = await currentSchema();
      const result = await executeGraphQL({
        rest: restForRequest(rest, req), schema, query, variables, operationName,
        persistedQueryId, persistedQueries: registry,
      });
      const isRequestError = result.errors && !result.data;
      send(isRequestError ? 400 : 200, result);
    } catch (err) {
      send(500, {
        errors: [gqlError(err.message || String(err), null,
          err.code !== undefined ? `VAZI_${err.code}` : 'INTERNAL_ERROR')],
      });
    }
  }
  handler.refresh = () => currentSchema(true);
  handler.schema = () => cachedSchema;
  handler.persistedQueries = registry;
  handler.handleUpgrade = (req, socket, head) => handleGraphQLUpgrade({
    rest, currentSchema, registry, subscriptionPollMs, req, socket, head,
  });
  return handler;
}


// ---------------------------------------------------------------------------
// WebSocket transport (graphql-transport-ws subset, zero dependencies)
// ---------------------------------------------------------------------------
// Protocol: client sends {type:'connection_init', payload?:
// {authorization:'Bearer ...'}}, server replies connection_ack.
// {type:'subscribe', id, payload:{query|persistedQueryId, variables,
// operationName, extensions}} streams {type:'next', id, payload}
// results, then {type:'complete', id}; validation/persisted errors
// arrive as {type:'error', id, payload:[errors]}. Client
// {type:'complete', id} unsubscribes; {type:'ping'} -> {type:'pong'}.
// Only subscription operations stream; queries/mutations over WS
// get one next + complete. Authorization may also ride the upgrade
// request header (forwarded to VAZI per caller, like HTTP).
const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

function wsAcceptKey(key) {
  return crypto.createHash('sha1').update(key + WS_GUID).digest('base64');
}

function wsEncodeFrame(opcode, payload) {
  const data = Buffer.isBuffer(payload) ? payload : Buffer.from(String(payload), 'utf8');
  let header;
  if (data.length < 126) {
    header = Buffer.from([0x80 | opcode, data.length]);
  } else if (data.length < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | opcode;
    header[1] = 126;
    header.writeUInt16BE(data.length, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | opcode;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(data.length), 2);
  }
  return Buffer.concat([header, data]);
}

/** Incremental RFC6455 frame parser (client frames are masked). */
function wsFrameParser(onFrame) {
  let buffer = Buffer.alloc(0);
  let fragments = [];
  return (chunk) => {
    buffer = Buffer.concat([buffer, chunk]);
    for (;;) {
      if (buffer.length < 2) return;
      const fin = (buffer[0] & 0x80) !== 0;
      const opcode = buffer[0] & 0x0f;
      const masked = (buffer[1] & 0x80) !== 0;
      let length = buffer[1] & 0x7f;
      let offset = 2;
      if (length === 126) {
        if (buffer.length < offset + 2) return;
        length = buffer.readUInt16BE(offset);
        offset += 2;
      } else if (length === 127) {
        if (buffer.length < offset + 8) return;
        length = Number(buffer.readBigUInt64BE(offset));
        offset += 8;
      }
      let mask = null;
      if (masked) {
        if (buffer.length < offset + 4) return;
        mask = buffer.subarray(offset, offset + 4);
        offset += 4;
      }
      if (buffer.length < offset + length) return;
      let payload = buffer.subarray(offset, offset + length);
      if (mask) {
        payload = Buffer.from(payload.map((byte, i) => byte ^ mask[i % 4]));
      }
      buffer = buffer.subarray(offset + length);
      if (opcode === 0x0) { // continuation
        fragments.push(payload);
        if (fin) {
          onFrame(0x1, Buffer.concat(fragments));
          fragments = [];
        }
      } else if ((opcode === 0x1 || opcode === 0x2) && !fin) {
        fragments = [payload];
      } else {
        onFrame(opcode, payload);
      }
    }
  };
}

function handleGraphQLUpgrade({
  rest, currentSchema, registry, subscriptionPollMs, req, socket, head,
}) {
  const key = req.headers['sec-websocket-key'];
  if (!key) { socket.destroy(); return; }
  const offered = String(req.headers['sec-websocket-protocol'] || '')
    .split(',').map((p) => p.trim());
  const lines = [
    'HTTP/1.1 101 Switching Protocols',
    'Upgrade: websocket',
    'Connection: Upgrade',
    `Sec-WebSocket-Accept: ${wsAcceptKey(key)}`,
  ];
  if (offered.includes('graphql-transport-ws')) {
    lines.push('Sec-WebSocket-Protocol: graphql-transport-ws');
  }
  socket.write(`${lines.join('\r\n')}\r\n\r\n`);

  let initialized = false;
  let callerRest = restForRequest(rest, req);
  const subscriptions = new Map(); // id -> iterator
  const send = (message) => {
    if (!socket.destroyed) socket.write(wsEncodeFrame(0x1, JSON.stringify(message)));
  };
  const closeSocket = (code, reason) => {
    if (socket.destroyed) return;
    const payload = Buffer.alloc(2 + Buffer.byteLength(reason || ''));
    payload.writeUInt16BE(code, 0);
    payload.write(reason || '', 2);
    socket.write(wsEncodeFrame(0x8, payload));
    socket.end();
  };
  const cleanup = () => {
    for (const iterator of subscriptions.values()) iterator.return();
    subscriptions.clear();
  };
  socket.on('close', cleanup);
  socket.on('error', cleanup);

  async function startSubscription(id, payload) {
    const persistedQueryId = payload.persistedQueryId
      || (payload.extensions && payload.extensions.persistedQuery
        && payload.extensions.persistedQuery.sha256Hash)
      || null;
    const isSubscription = (() => {
      const resolved = resolvePersisted({
        query: payload.query, persistedQueryId, persistedQueries: registry,
      });
      if (resolved.error || !resolved.query) return true; // error surfaces via iterator
      const parsed = parseOperation(resolved.query, payload.operationName || null);
      return !parsed.operation || parsed.operation.operation === 'subscription';
    })();
    if (!isSubscription) {
      const result = await executeGraphQL({
        rest: callerRest, schema: await currentSchema(),
        query: payload.query, variables: payload.variables || {},
        operationName: payload.operationName || null,
        persistedQueryId, persistedQueries: registry,
      });
      if (result.errors && !result.data) send({ type: 'error', id, payload: result.errors });
      else {
        send({ type: 'next', id, payload: result });
        send({ type: 'complete', id });
      }
      return;
    }
    const iterator = subscribeGraphQL({
      rest: callerRest, schema: await currentSchema(),
      query: payload.query || null, variables: payload.variables || {},
      operationName: payload.operationName || null,
      persistedQueryId, persistedQueries: registry,
      pollIntervalMs: subscriptionPollMs,
    });
    subscriptions.set(id, iterator);
    try {
      for await (const result of iterator) {
        if (!subscriptions.has(id)) return; // client completed
        if (result.errors && !result.data) {
          send({ type: 'error', id, payload: result.errors });
          return;
        }
        send({ type: 'next', id, payload: result });
      }
      if (subscriptions.has(id)) send({ type: 'complete', id });
    } catch (err) {
      if (subscriptions.has(id)) {
        send({ type: 'error', id, payload: [gqlError(err.message || String(err), null, 'SUBSCRIPTION_ERROR')] });
      }
    } finally {
      subscriptions.delete(id);
    }
  }

  const parse = wsFrameParser((opcode, payload) => {
    if (opcode === 0x8) { cleanup(); closeSocket(1000, ''); return; }
    if (opcode === 0x9) { socket.write(wsEncodeFrame(0xA, payload)); return; }
    if (opcode !== 0x1) return;
    let message;
    try { message = JSON.parse(payload.toString('utf8')); } catch {
      closeSocket(4400, 'invalid JSON message');
      return;
    }
    switch (message.type) {
      case 'connection_init': {
        const auth = message.payload
          && (message.payload.authorization
            || (message.payload.authToken && `Bearer ${message.payload.authToken}`));
        if (auth) callerRest = restForRequest(rest, auth);
        initialized = true;
        send({ type: 'connection_ack' });
        break;
      }
      case 'ping':
        send({ type: 'pong', ...(message.payload !== undefined ? { payload: message.payload } : {}) });
        break;
      case 'subscribe': {
        if (!initialized) { closeSocket(4401, 'connection_init required'); return; }
        if (!message.id || subscriptions.has(message.id)) {
          closeSocket(4409, 'subscriber id missing or already in use');
          return;
        }
        startSubscription(message.id, message.payload || {});
        break;
      }
      case 'complete': {
        const iterator = subscriptions.get(message.id);
        if (iterator) {
          subscriptions.delete(message.id);
          iterator.return();
        }
        break;
      }
      default:
        closeSocket(4400, `unknown message type ${JSON.stringify(message.type)}`);
    }
  });
  socket.on('data', parse);
  if (head && head.length) parse(head);
}

function createGraphQLServer(options = {}) {
  const handler = createGraphQLHandler(options);
  const pathName = options.path || '/graphql';
  const server = http.createServer((req, res) => {
    const url = new URL(req.url, 'http://localhost');
    if (url.pathname === pathName) {
      handler(req, res);
    } else if (url.pathname === '/health') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ status: 'ok', graphql: pathName }));
    } else {
      res.writeHead(404, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ errors: [gqlError('not found', null, 'NOT_FOUND')] }));
    }
  });
  server.on('upgrade', (req, socket, head) => {
    const url = new URL(req.url, 'http://localhost');
    if (url.pathname === pathName) handler.handleUpgrade(req, socket, head);
    else socket.destroy();
  });
  server.graphqlHandler = handler;
  return server;
}

module.exports = {
  buildGraphQLSchema,
  printSchema,
  parseGraphQL,
  executeGraphQL,
  subscribeGraphQL,
  PersistedQueryRegistry,
  hashPersistedQuery,
  createGraphQLHandler,
  createGraphQLServer,
  GraphQLSyntaxError,
};
