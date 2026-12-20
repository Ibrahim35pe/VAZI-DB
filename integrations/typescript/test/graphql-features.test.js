'use strict';
/** GraphQL relations / subscriptions / persisted queries / BigInt
 * exactness against a live vazi-server. */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const fs = require('node:fs');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');
const { RestClient } = require('@vazi/database');
const {
  buildGraphQLSchema, printSchema, executeGraphQL, subscribeGraphQL,
  createGraphQLServer, PersistedQueryRegistry, hashPersistedQuery,
} = require('../graphql');

const ROOT = path.join(__dirname, '..', '..', '..');
const SERVER = process.env.VAZI_SERVER_BIN || path.join(ROOT, 'target', 'debug', 'vazi-server');
const ADMIN_PW = 'graphql-features-admin-pw';
const RELATIONS = [{
  from: 'books', column: 'author_id', to: 'authors',
  field: 'author', reverseField: 'books',
}];

let dir;
let httpPort;
let serverProc;
let rest;
let schema;

function freePort() {
  return new Promise((resolve) => {
    const s = net.createServer();
    s.listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => resolve(p)); });
  });
}

before(async () => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'vazi-graphql-features-'));
  const port = await freePort();
  httpPort = await freePort();
  serverProc = spawn(SERVER, [
    '--data-dir', path.join(dir, 'db'),
    '--port', String(port),
    '--http-port', String(httpPort),
  ], {
    env: {
      ...process.env,
      VAZI_PBKDF2_ITERATIONS: '1000',
      VAZI_ADMIN_PASSWORD: ADMIN_PW,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  rest = new RestClient({ port: httpPort, username: 'admin', password: ADMIN_PW });
  for (let i = 0; i < 50; i++) {
    try { await rest.health(); break; } catch {
      await new Promise((r) => setTimeout(r, 100));
    }
  }
  await rest.query('CREATE TABLE authors (id BIGINT PRIMARY KEY, name TEXT NOT NULL)');
  await rest.query(`CREATE TABLE books (
    id BIGINT PRIMARY KEY,
    author_id BIGINT REFERENCES authors(id),
    title TEXT NOT NULL)`);
  await rest.query("INSERT INTO authors VALUES (1, 'نجيب محفوظ'), (2, 'طه حسين')");
  await rest.query(`INSERT INTO books VALUES
    (10, 1, 'بين القصرين'), (11, 1, 'قصر الشوق'), (12, 2, 'الأيام'), (13, NULL, 'مجهول')`);
  schema = buildGraphQLSchema(await rest.database(), { relations: RELATIONS });
});

after(() => { if (serverProc) serverProc.kill(); });

const gql = (query, variables, extra = {}) => executeGraphQL({
  rest, schema, query, variables, ...extra,
});

test('relation fields in SDL + introspection; invalid relation warns', async () => {
  const sdl = printSchema(schema);
  assert.match(sdl, /subscription: Subscription/);
  assert.match(sdl, /author: Author/);
  assert.match(sdl, /books\(limit: Int = 50, offset: Int = 0\): \[Book!\]!/);
  assert.match(sdl, /tableChanged\(table: String!, since: BigInt\): ChangeEvent!/);
  assert.deepEqual(schema.warnings, []);

  const bad = buildGraphQLSchema(await rest.database(), {
    relations: [{ from: 'books', column: 'nope', to: 'authors' },
      { from: 'ghost', column: 'x', to: 'authors' }],
  });
  assert.equal(bad.warnings.length, 2);
  assert.match(bad.warnings[0], /unknown column/);

  const intro = await gql('{ __schema { subscriptionType { name fields { name } } } }');
  assert.equal(intro.data.__schema.subscriptionType.name, 'Subscription');
  assert.deepEqual(
    intro.data.__schema.subscriptionType.fields.map((f) => f.name), ['tableChanged'],
  );
});

test('many-to-one + null FK + nested fragment, batched (one IN query)', async () => {
  let authorQueries = 0;
  const countingRest = new Proxy(rest, {
    get(target, prop) {
      if (prop === 'query') {
        return (sql, params) => {
          if (/FROM authors/.test(sql)) authorQueries += 1;
          return target.query(sql, params);
        };
      }
      const value = target[prop];
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
  const result = await executeGraphQL({
    rest: countingRest, schema,
    query: `{ books(orderBy: "id") { title ...BookAuthor } }
            fragment BookAuthor on Book { author { ...AuthorBits } }
            fragment AuthorBits on Author { id name }`,
  });
  assert.equal(result.errors, undefined, JSON.stringify(result.errors));
  assert.deepEqual(result.data.books, [
    { title: 'بين القصرين', author: { id: '1', name: 'نجيب محفوظ' } },
    { title: 'قصر الشوق', author: { id: '1', name: 'نجيب محفوظ' } },
    { title: 'الأيام', author: { id: '2', name: 'طه حسين' } },
    { title: 'مجهول', author: null },
  ]);
  assert.equal(authorQueries, 1, 'parents must batch into a single IN query');
});

test('one-to-many reverse field with limit/offset + nested relation back', async () => {
  const result = await gql(`{
    author(id: 1) {
      name
      books(limit: 1, offset: 1) { title author { name } }
      all: books { title }
    }
  }`);
  assert.equal(result.errors, undefined, JSON.stringify(result.errors));
  assert.deepEqual(result.data.author.books, [
    { title: 'قصر الشوق', author: { name: 'نجيب محفوظ' } },
  ]);
  assert.deepEqual(result.data.author.all.map((b) => b.title), ['بين القصرين', 'قصر الشوق']);
});

test('BigInt >2^53 round-trips exactly (create/by-pk/where/update/delete)', async () => {
  const big = '9007199254740993'; // 2^53 + 1
  const created = await gql(
    'mutation ($input: CreateAuthorInput!) { createAuthor(input: $input) { id name } }',
    { input: { id: big, name: 'كبير' } },
  );
  assert.equal(created.errors, undefined, JSON.stringify(created.errors));
  assert.deepEqual(created.data.createAuthor, { id: big, name: 'كبير' });

  const byPk = await gql('query ($id: BigInt!) { author(id: $id) { id name } }', { id: big });
  assert.deepEqual(byPk.data.author, { id: big, name: 'كبير' });

  const filtered = await gql(
    'query ($id: BigInt!) { authors(where: {id: $id}) { id } }', { id: big },
  );
  assert.deepEqual(filtered.data.authors, [{ id: big }]);

  const inFiltered = await gql(
    '{ authors(where: {id_in: ["9007199254740993", "1"]}, orderBy: "id") { id } }',
  );
  assert.deepEqual(inFiltered.data.authors, [{ id: '1' }, { id: big }]);

  const updated = await gql(
    'mutation { updateAuthor(id: "9007199254740993", input: {name: "أكبر"}) { id name } }',
  );
  assert.deepEqual(updated.data.updateAuthor, { id: big, name: 'أكبر' });

  // The exact value is what is stored, not the float-rounded one.
  const raw = await rest.query('SELECT CAST(id AS TEXT) AS id FROM authors WHERE name = $1', ['أكبر']);
  assert.equal(raw.rows[0][0], big);

  const deleted = await gql('mutation { deleteAuthor(id: "9007199254740993") }');
  assert.equal(deleted.data.deleteAuthor, true);
});

test('subscription async iterator: insert event, resume, unsubscribe stops', async () => {
  const iterator = subscribeGraphQL({
    rest, schema, pollIntervalMs: 50,
    query: 'subscription { tableChanged(table: "books") { seq operation table row } }',
  });
  const firstPromise = iterator.next();
  await new Promise((r) => setTimeout(r, 300)); // let it reach the poll loop
  await rest.query("INSERT INTO books VALUES (20, 2, 'حديث')");
  const first = await firstPromise;
  assert.equal(first.done, false);
  assert.equal(first.value.errors, undefined, JSON.stringify(first.value.errors));
  const event = first.value.data.tableChanged;
  assert.equal(event.operation, 'insert');
  assert.equal(event.table, 'books');
  assert.equal(event.row.title, 'حديث');
  assert.match(event.seq, /^[0-9]+$/);

  // Resume from before that seq replays it (at-least-once).
  const replay = subscribeGraphQL({
    rest, schema, pollIntervalMs: 50,
    query: `subscription { tableChanged(table: "books", since: "${Number(event.seq) - 1}") { seq row } }`,
  });
  const replayed = await replay.next();
  assert.equal(replayed.value.data.tableChanged.seq, event.seq);
  await replay.return();

  // Unsubscribe: pending next() settles done and later inserts are not delivered.
  const pending = iterator.next();
  await iterator.return();
  assert.deepEqual(await pending, { done: true, value: undefined });
  await rest.query("INSERT INTO books VALUES (21, 2, 'بعد الإلغاء')");
  assert.deepEqual(await iterator.next(), { done: true, value: undefined });
});

test('subscription validation errors yield once then complete', async () => {
  const bad = subscribeGraphQL({
    rest, schema, query: 'subscription { tableChanged(table: "books") { nope } }',
  });
  const first = await bad.next();
  assert.match(first.value.errors[0].message, /cannot query field "nope"/);
  assert.equal((await bad.next()).done, true);
});

test('persisted queries: register, execute by id, unknown id, file persistence', async () => {
  const registry = new PersistedQueryRegistry();
  const document = '{ authors(orderBy: "id", limit: 1) { name } }';
  const id = registry.register(document);
  assert.equal(id, hashPersistedQuery(document));

  const byId = await gql(null, {}, { persistedQueryId: id, persistedQueries: registry });
  assert.equal(byId.errors, undefined, JSON.stringify(byId.errors));
  assert.deepEqual(byId.data.authors, [{ name: 'نجيب محفوظ' }]);

  const unknown = await gql(null, {}, {
    persistedQueryId: 'deadbeef', persistedQueries: registry,
  });
  assert.equal(unknown.errors[0].extensions.code, 'PERSISTED_QUERY_NOT_FOUND');

  // APQ-style: query + id registers, then id-only executes.
  const apqId = hashPersistedQuery('{ books(limit: 1) { title } }');
  const apq = await gql('{ books(limit: 1) { title } }', {}, {
    persistedQueryId: apqId, persistedQueries: registry,
  });
  assert.equal(apq.errors, undefined, JSON.stringify(apq.errors));
  const apqById = await gql(null, {}, { persistedQueryId: apqId, persistedQueries: registry });
  assert.deepEqual(apqById.data, apq.data);

  const file = path.join(dir, 'persisted.json');
  const fileRegistry = new PersistedQueryRegistry({ file });
  fileRegistry.register(document, 'authors-first');
  const reloaded = new PersistedQueryRegistry({ file });
  assert.equal(reloaded.get('authors-first'), document);
});

test('HTTP persisted query + WebSocket graphql-transport-ws subscription', async () => {
  const server = createGraphQLServer({
    rest, refreshMs: 60000, relations: RELATIONS, subscriptionPollMs: 50,
  });
  await server.graphqlHandler.refresh();
  const document = '{ books(orderBy: "id", limit: 2) { title author { name } } }';
  const id = server.graphqlHandler.persistedQueries.register(document);
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = server.address().port;
  try {
    const res = await fetch(`http://127.0.0.1:${port}/graphql`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ extensions: { persistedQuery: { sha256Hash: id } } }),
    });
    assert.equal(res.status, 200);
    const body = await res.json();
    assert.equal(body.data.books[0].author.name, 'نجيب محفوظ');

    const unknown = await fetch(`http://127.0.0.1:${port}/graphql`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ persistedQueryId: 'nope' }),
    });
    assert.equal(unknown.status, 400);
    assert.equal((await unknown.json()).errors[0].extensions.code, 'PERSISTED_QUERY_NOT_FOUND');

    // WebSocket: init/ack, ping/pong, subscribe -> next, client complete.
    const ws = new WebSocket(`ws://127.0.0.1:${port}/graphql`, 'graphql-transport-ws');
    const messages = [];
    const waiters = [];
    ws.addEventListener('message', (event) => {
      const message = JSON.parse(event.data);
      messages.push(message);
      waiters.splice(0).forEach((resolve) => resolve());
    });
    const waitFor = async (predicate) => {
      const deadline = Date.now() + 10000;
      while (!messages.some(predicate)) {
        if (Date.now() > deadline) throw new Error(`timeout waiting; got ${JSON.stringify(messages)}`);
        await new Promise((resolve) => { waiters.push(resolve); setTimeout(resolve, 100); });
      }
      return messages.find(predicate);
    };
    await new Promise((resolve, reject) => {
      ws.addEventListener('open', resolve);
      ws.addEventListener('error', reject);
    });
    ws.send(JSON.stringify({ type: 'connection_init', payload: {} }));
    await waitFor((m) => m.type === 'connection_ack');
    ws.send(JSON.stringify({ type: 'ping', payload: { n: 1 } }));
    const pong = await waitFor((m) => m.type === 'pong');
    assert.deepEqual(pong.payload, { n: 1 });

    ws.send(JSON.stringify({
      type: 'subscribe', id: 'sub-1',
      payload: { query: 'subscription { tableChanged(table: "authors") { seq operation row } }' },
    }));
    await new Promise((r) => setTimeout(r, 400));
    await rest.query("INSERT INTO authors VALUES (99, 'جديد')");
    const next = await waitFor((m) => m.type === 'next' && m.id === 'sub-1');
    assert.equal(next.payload.data.tableChanged.operation, 'insert');
    assert.equal(next.payload.data.tableChanged.row.name, 'جديد');

    ws.send(JSON.stringify({ type: 'complete', id: 'sub-1' }));
    await new Promise((r) => setTimeout(r, 200));
    const nextCount = messages.filter((m) => m.type === 'next').length;
    await rest.query("INSERT INTO authors VALUES (100, 'آخر')");
    await new Promise((r) => setTimeout(r, 400));
    assert.equal(messages.filter((m) => m.type === 'next').length, nextCount);
    ws.close();
  } finally {
    server.close();
  }
});
