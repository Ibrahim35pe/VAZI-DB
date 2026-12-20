'use strict';
/** GraphQL layer (zero-dep) against a live vazi-server: schema
 * generation from the catalog, queries/mutations, variables,
 * fragments, directives, where-filters, introspection, validation
 * errors, per-caller Authorization forwarding, HTTP transport. */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const fs = require('node:fs');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');
const { RestClient } = require('@vazi/database');
const {
  buildGraphQLSchema, printSchema, executeGraphQL, createGraphQLServer,
} = require('../graphql');

const ROOT = path.join(__dirname, '..', '..', '..');
const SERVER = process.env.VAZI_SERVER_BIN || path.join(ROOT, 'target', 'debug', 'vazi-server');
const ADMIN_PW = 'graphql-test-admin-pw';

let dir;
let httpPort;
let serverProc;
let rest;
let schema;
let playerId;

function freePort() {
  return new Promise((resolve) => {
    const s = net.createServer();
    s.listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => resolve(p)); });
  });
}

before(async () => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'vazi-graphql-'));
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
  await rest.query(`CREATE TABLE players (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name TEXT NOT NULL UNIQUE,
    score BIGINT,
    points DECIMAL(12,2),
    active BOOLEAN,
    created TIMESTAMP DEFAULT now())`);
  await rest.query('CREATE TABLE secrets (id BIGINT PRIMARY KEY, note TEXT)');
  schema = buildGraphQLSchema(await rest.database());
});

after(() => { if (serverProc) serverProc.kill(); });

const gql = (query, variables, operationName) => executeGraphQL({
  rest, schema, query, variables, operationName,
});

test('schema is generated from the live catalog (SDL)', () => {
  const sdl = printSchema(schema);
  assert.match(sdl, /type Player \{/);
  assert.match(sdl, /id: ID!/);
  assert.match(sdl, /points: Decimal/);
  assert.match(sdl, /players\(where: PlayerWhereInput, limit: Int = 50/);
  assert.match(sdl, /createPlayer\(input: CreatePlayerInput!\): Player!/);
  assert.match(sdl, /deleteSecret\(id: BigInt!\): Boolean!/);
});

test('mutation create + query list/by-pk with variables and fragments', async () => {
  const created = await gql(
    `mutation Create($input: CreatePlayerInput!) {
       createPlayer(input: $input) { id name score points active created }
     }`,
    { input: { name: 'سارة', score: 1250, points: '12.50', active: true } },
  );
  assert.equal(created.errors, undefined, JSON.stringify(created.errors));
  playerId = created.data.createPlayer.id;
  assert.match(playerId, /^[0-9a-f-]{36}$/);
  assert.equal(created.data.createPlayer.points, '12.50');
  assert.equal(created.data.createPlayer.score, '1250'); // BigInt outputs are strings

  await gql('mutation { createPlayer(input: {name: "عمر", score: 980, points: "9.80"}) { id } }');

  const list = await gql(`{
    top: players(where: {score_gt: 1000}, orderBy: "score", orderDirection: DESC) {
      ...PlayerBits
    }
    all: players(orderBy: "score", orderDirection: ASC, limit: 10) { name score }
  }
  fragment PlayerBits on Player { id name score }`);
  assert.equal(list.errors, undefined, JSON.stringify(list.errors));
  assert.deepEqual(list.data.top.map((p) => p.name), ['سارة']);
  assert.deepEqual(list.data.all.map((p) => p.name), ['عمر', 'سارة']);

  const one = await gql('query ($id: ID!) { player(id: $id) { name points } }', { id: playerId });
  assert.deepEqual(one.data.player, { name: 'سارة', points: '12.50' });

  const missing = await gql(
    'query ($id: ID!) { player(id: $id) { name } }',
    { id: '00000000-0000-4000-8000-000000000000' },
  );
  assert.equal(missing.data.player, null);
});

test('update + delete mutations, @include/@skip, __typename', async () => {
  const updated = await gql(
    `mutation ($id: ID!, $show: Boolean!) {
       updatePlayer(id: $id, input: {score: 2000}) {
         __typename name score points @skip(if: $show)
       }
     }`,
    { id: playerId, show: true },
  );
  assert.equal(updated.errors, undefined, JSON.stringify(updated.errors));
  assert.deepEqual(updated.data.updatePlayer, { __typename: 'Player', name: 'سارة', score: '2000' });

  const created = await gql('mutation { createSecret(input: {id: 7, note: "x"}) { id note } }');
  assert.deepEqual(created.data.createSecret, { id: '7', note: 'x' });
  const deleted = await gql('mutation { deleteSecret(id: 7) }');
  assert.equal(deleted.data.deleteSecret, true);
  const deletedAgain = await gql('mutation { deleteSecret(id: 7) }');
  assert.equal(deletedAgain.data.deleteSecret, false);
});

test('introspection: __schema and __type', async () => {
  const result = await gql(`{
    __schema {
      queryType { name fields { name } }
      mutationType { name }
      types { name kind }
    }
    __type(name: "Player") {
      name kind
      fields { name type { kind name ofType { kind name } } }
    }
  }`);
  assert.equal(result.errors, undefined, JSON.stringify(result.errors));
  assert.equal(result.data.__schema.queryType.name, 'Query');
  assert.ok(result.data.__schema.queryType.fields.some((f) => f.name === 'players'));
  assert.equal(result.data.__schema.mutationType.name, 'Mutation');
  assert.ok(result.data.__schema.types.some((t) => t.name === 'Player' && t.kind === 'OBJECT'));
  const idField = result.data.__type.fields.find((f) => f.name === 'id');
  assert.equal(idField.type.kind, 'NON_NULL');
  assert.equal(idField.type.ofType.name, 'ID');
});

test('validation and field errors are GraphQL-shaped', async () => {
  const unknownField = await gql('{ players { nope } }');
  assert.match(unknownField.errors[0].message, /cannot query field "nope" on type "Player"/);

  const missingArg = await gql('{ player { name } }');
  assert.match(missingArg.errors[0].message, /argument "id" is required/);

  const badVariable = await gql(
    'query ($limit: Int!) { players(limit: $limit) { name } }',
    { limit: 'ten' },
  );
  assert.match(badVariable.errors[0].message, /must be an Int/);

  const parseError = await gql('{ players { ');
  assert.equal(parseError.errors[0].extensions.code, 'GRAPHQL_PARSE_FAILED');

  const subscription = await gql('subscription { players { name } }');
  assert.match(subscription.errors[0].message, /subscriptions need a streaming transport/);

  // Duplicate unique name -> field error carrying the VAZI code, data null.
  const duplicate = await gql('mutation { createPlayer(input: {name: "سارة"}) { id } }');
  assert.equal(duplicate.data.createPlayer, null);
  assert.match(duplicate.errors[0].extensions.code, /^VAZI_/);
  assert.deepEqual(duplicate.errors[0].path, ['createPlayer']);
});

test('HTTP transport + per-caller Authorization forwarding (least privilege)', async () => {
  // App user may read players but not secrets.
  await rest.createAppUser({
    username: 'gql_app',
    password: 'gql-app-pw',
    role: 'readwrite',
    grants: [{ table: 'players', privileges: ['SELECT'] }],
  });
  const server = createGraphQLServer({ rest, refreshMs: 60000 });
  await server.graphqlHandler.refresh();
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const base = `http://127.0.0.1:${server.address().port}/graphql`;
  const appAuth = `Basic ${Buffer.from('gql_app:gql-app-pw').toString('base64')}`;
  try {
    const ok = await fetch(base, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: appAuth },
      body: JSON.stringify({ query: '{ players(limit: 5) { name } }' }),
    });
    assert.equal(ok.status, 200);
    const okBody = await ok.json();
    assert.ok(okBody.data.players.length >= 2);

    const denied = await fetch(base, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: appAuth },
      body: JSON.stringify({ query: '{ secrets { note } }' }),
    });
    const deniedBody = await denied.json();
    assert.equal(deniedBody.data.secrets, null);
    assert.match(deniedBody.errors[0].message, /permission denied/);

    const get = await fetch(`${base}?query=${encodeURIComponent('{ __typename }')}`);
    assert.equal(get.status, 200);
    assert.deepEqual((await get.json()).data, { __typename: 'Query' });

    const bad = await fetch(base, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ query: '{ nope }' }),
    });
    assert.equal(bad.status, 400);
  } finally {
    server.close();
  }
});
