'use strict';
/**
 * Runnable VAZI GraphQL server (zero dependencies).
 *
 *   VAZI_ADMIN_PASSWORD=... vazi-server --data-dir ./data --http-port 7655
 *   VAZI_USERNAME=admin VAZI_PASSWORD=... node graphql-example.js
 *   curl -s localhost:4000/graphql -H 'content-type: application/json' \
 *     -d '{"query":"{ __schema { queryType { fields { name } } } }"}'
 *
 * The schema is generated from the live VAZI catalog and refreshed
 * every 5s, so CREATE TABLE shows up without a restart. A caller's
 * Authorization header (Bearer token or Basic user) is forwarded to
 * VAZI, so least-privilege app users stay least-privilege here.
 *
 * Subscriptions stream over WebSocket (graphql-transport-ws) on
 * the same /graphql path; persisted queries execute by
 * extensions.persistedQuery.sha256Hash. Relation fields are
 * config-declared (the catalog exposes no FK metadata): pass
 * relations: [{from, column, to, field, reverseField}] to
 * createGraphQLServer — see graphql.js header / docs/INTEGRATIONS.md.
 */
const { RestClient } = require('@vazi/database');
const { createGraphQLServer, printSchema } = require('./graphql');

async function main() {
  const rest = new RestClient({
    host: process.env.VAZI_HOST || '127.0.0.1',
    port: Number(process.env.VAZI_HTTP_PORT || 7655),
    token: process.env.VAZI_TOKEN || null,
    username: process.env.VAZI_USERNAME || null,
    password: process.env.VAZI_PASSWORD || null,
  });
  const server = createGraphQLServer({ rest });
  const schema = await server.graphqlHandler.refresh();
  console.log(printSchema(schema));
  if (schema.warnings.length) console.log('warnings:', schema.warnings);
  const port = Number(process.env.PORT || 4000);
  server.listen(port, () => {
    console.log(`VAZI GraphQL listening on http://127.0.0.1:${port}/graphql`);
  });
}

if (require.main === module) {
  main().catch((err) => {
    console.error(err.message);
    process.exit(1);
  });
}
