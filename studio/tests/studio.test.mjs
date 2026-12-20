// Phase 12 Studio tests: page/assets from a RUNNING vazi-server, and
// every API the Studio UI calls verified live (overview, schema+diff data,
// migration center incl. plan/drain/retire/rollback, query+explain,
// monitoring sessions/WAL, security users/tokens, connected apps leases).
import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import { startServer } from "../../developer-portal/tests/helpers.mjs";

let srv;
before(async () => {
  srv = await startServer();
  await srv.query("CREATE TABLE studio_items (id BIGINT PRIMARY KEY, label TEXT, price MONEY(USD))");
  await srv.query("INSERT INTO studio_items VALUES (1, 'widget', 10.50), (2, 'gadget', 3)");
});
after(async () => { await srv.stop(); });

test("studio page and assets serve; login gate present", async () => {
  for (const path of ["/studio", "/studio/", "/studio/index.html"]) {
    const res = await fetch(srv.base + path);
    assert.equal(res.status, 200, path);
    const html = await res.text();
    assert.match(html, /VAZI/);
    assert.match(html, /data-ar=/);
    for (const tab of ["overview", "schema", "migrations", "query",
                       "monitoring", "security", "apps"]) {
      assert.match(html, new RegExp(`data-tab="${tab}"`), tab);
    }
  }
  for (const asset of ["assets/studio.css", "assets/studio.js"]) {
    assert.equal((await fetch(`${srv.base}/studio/${asset}`)).status, 200, asset);
  }
  assert.equal((await fetch(`${srv.base}/studio/nope`)).status, 404);
  const js = await (await fetch(`${srv.base}/studio/assets/studio.js`)).text();
  for (const ep of ["/v1/metrics", "/v1/schemas", "/v1/migrations", "/v1/query",
                    "/v1/admin/sessions", "/v1/admin/users", "/v1/admin/tokens",
                    "/v1/changes", "/v1/databases"]) {
    assert.ok(js.includes(ep), `studio.js calls ${ep}`);
  }
});

test("auth: no token 401, readonly token cannot read metrics (403)", async () => {
  assert.equal((await srv.api("GET", "/v1/metrics", undefined, null)).status, 401);
  const created = await srv.api("POST", "/v1/admin/tokens",
    { name: "studio-ro", role: "readonly" });
  assert.equal(created.status, 201);
  const ro = `Bearer ${created.data.token}`;
  assert.equal((await srv.api("GET", "/v1/metrics", undefined, ro)).status, 403);
  assert.equal((await srv.api("GET", "/v1/admin/sessions", undefined, ro)).status, 403);
  // Login verification call Studio uses:
  assert.equal((await srv.api("GET", "/v1/metrics")).status, 200);
});

test("overview + monitoring: real health/metrics/WAL numbers", async () => {
  const health = (await srv.api("GET", "/v1/health", undefined, null)).data;
  assert.equal(health.status, "ok");
  assert.equal(health.database, "vazi_web_test");
  const metrics = (await srv.api("GET", "/v1/metrics")).data;
  for (const k of ["queries_total", "errors_total", "wal_bytes", "wal_lsn",
                   "commit_seq", "change_seq", "active_sessions", "uptime_secs"]) {
    assert.equal(typeof metrics[k], "number", k);
  }
  assert.ok(metrics.queries_total >= 2);
  assert.ok(metrics.wal_bytes > 0);
  const changes = (await srv.api("GET", "/v1/changes?since=0&limit=20")).data;
  assert.ok(changes.latest_seq >= 2);
  assert.ok(changes.events.some((e) => e.table === "studio_items" && e.op === "insert"));
});

test("schema explorer: FieldIDs, revisions, diff inputs", async () => {
  const detail = (await srv.api("GET", "/v1/databases/vazi_web_test")).data;
  const table = detail.tables.find((t) => t.name === "studio_items");
  assert.ok(table.table_id >= 1);
  const price = table.columns.find((c) => c.name === "price");
  assert.ok(price.field_id >= 1 && price.canonical_id >= 1);
  assert.match(price.type, /MONEY|Money/i);
  const schemas = (await srv.api("GET", "/v1/schemas")).data;
  assert.ok(schemas.revisions.length >= 1);
  const rev = schemas.revisions[schemas.revisions.length - 1];
  const revDetail = (await srv.api("GET", `/v1/schemas/${rev.revision}`)).data;
  const fields = revDetail.table_details
    .find((t) => t.name === "studio_items").fields;
  assert.equal(fields.find((f) => f.name === "price").field_id, price.field_id);
});

test("query workspace + explain against real engine", async () => {
  const rows = await srv.query("SELECT label, price FROM studio_items ORDER BY id");
  assert.equal(rows.rows[0][0], "widget");
  assert.equal(rows.rows[0][1].value, "10.50");
  const explain = await srv.query("EXPLAIN SELECT * FROM studio_items WHERE id = 1");
  assert.ok(explain.rows.length >= 1);
  const analyze = await srv.query("EXPLAIN ANALYZE SELECT * FROM studio_items WHERE id = 1");
  assert.ok(JSON.stringify(analyze.rows).length > 2);
});

test("migration center: create/validate/plan/stage/activate/drain/retire + rollback path", async () => {
  const created = await srv.query(
    "CREATE TABLE studio_products (id BIGINT PRIMARY KEY, price_cents BIGINT)");
  const rev1 = created.revision;
  await srv.query("INSERT INTO studio_products VALUES (1, 1050)");
  const manifest = [
    "id: studio-price-money", "description: studio test migration",
    `from_revision: ${rev1}`, `to_revision: ${rev1 + 1}`, "operations:",
    "  - type: type-change", "    table: studio_products", "    field: price_cents",
    "    new_name: price", "    new_type: Money<USD>", "    transformation:",
    '      forward: "decimal(price_cents) / 100"',
    '      inverse: "to_int_exact(price * 100)"',
    "verification:", "  require_lossless: true", "compatibility:",
    "  old_reads: true", "  old_writes: true", "  new_reads: true", "  new_writes: true",
    "rollback:", "  policy: verified_inverse_only", "",
  ].join("\n");
  let r = await srv.api("POST", "/v1/migrations", { manifest });
  assert.equal(r.status, 201, JSON.stringify(r.data));
  r = await srv.api("POST", "/v1/migrations/validate", { id: "studio-price-money" });
  assert.equal(r.data.validation.ok, true, JSON.stringify(r.data));
  r = await srv.api("POST", "/v1/migrations/plan", { id: "studio-price-money" });
  assert.equal(r.status, 200, JSON.stringify(r.data));
  assert.ok(r.data.lines.length >= 2);
  assert.equal(r.data.rollback_feasible, true);
  r = await srv.api("POST", "/v1/migrations/stage",
    { id: "studio-price-money", backfill: true });
  assert.equal(r.data.migration.backfilled, true, JSON.stringify(r.data));
  r = await srv.api("POST", "/v1/migrations/activate", { id: "studio-price-money" });
  assert.equal(r.data.migration.state, "SERVING");
  const rev2 = r.data.migration.to_revision;
  assert.equal((await srv.query("SELECT price FROM studio_products", rev2)).rows[0][0].value, "10.50");
  r = await srv.api("POST", "/v1/migrations/drain", { id: "studio-price-money" });
  assert.equal(r.data.migration.state, "DRAINING", JSON.stringify(r.data));
  assert.ok(Array.isArray(r.data.remaining_leases));
  r = await srv.api("POST", "/v1/migrations/retire", { id: "studio-price-money" });
  assert.equal(r.data.migration.state, "RETIRED", JSON.stringify(r.data));

  // Rollback endpoint: invalid state is a coded error, not a fake success.
  r = await srv.api("POST", "/v1/migrations/rollback", { id: "studio-price-money" });
  assert.ok(r.status >= 400, `rollback of RETIRED must fail, got ${r.status}`);
  assert.ok(r.data.error.code > 0);
});

test("security: users and tokens CRUD", async () => {
  let r = await srv.api("POST", "/v1/admin/users",
    { username: "studio-user", password: "studio-user-password", role: "readwrite" });
  assert.equal(r.status, 201, JSON.stringify(r.data));
  r = await srv.api("GET", "/v1/admin/users");
  assert.ok(r.data.users.some((u) => u.username === "studio-user" && u.role === "readwrite"));
  r = await srv.api("POST", "/v1/admin/tokens", { name: "studio-ci", role: "readonly", ttl_secs: 3600 });
  assert.equal(r.status, 201);
  assert.match(r.data.token, /^vazi_/);
  const id = r.data.id;
  r = await srv.api("GET", "/v1/admin/tokens");
  assert.ok(r.data.tokens.some((t) => t.id === id && !("token" in t)));
  r = await srv.api("DELETE", `/v1/admin/tokens/${id}`);
  assert.equal(r.data.revoked, true);
  r = await srv.api("DELETE", "/v1/admin/users/studio-user");
  assert.equal(r.data.deleted, true);
});

test("connected apps: live session leases grouped by client", async () => {
  // A REST transaction holds a pinned session lease while open.
  const begin = await srv.api("POST", "/v1/transactions", {});
  assert.equal(begin.status, 201, JSON.stringify(begin.data));
  try {
    const sessions = (await srv.api("GET", "/v1/admin/sessions")).data.sessions;
    assert.ok(sessions.length >= 1, JSON.stringify(sessions));
    const lease = sessions.find((s) => s.client_name === "vazi-http-txn");
    assert.ok(lease, JSON.stringify(sessions));
    assert.ok(lease.revision >= 1);
    assert.ok(lease.expires_at_micros > lease.connected_at_micros);
  } finally {
    await srv.api("POST", `/v1/transactions/${begin.data.id}/rollback`, {});
  }
});
