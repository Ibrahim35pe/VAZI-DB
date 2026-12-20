// Phase 11 portal tests: pages fetched from a RUNNING vazi-server,
// link checker, search index, and the playground's real SQL + §27 demo
// sequence executed against the real engine via REST.
import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import { startServer } from "./helpers.mjs";

let srv;
before(async () => { srv = await startServer(); });
after(async () => { await srv.stop(); });

const PAGES = ["index.html", "getting-started.html", "installation.html",
  "sql-reference.html", "schema-evolution.html", "sdk.html",
  "api-reference.html", "compatibility.html", "downloads.html",
  "playground.html", "api-explorer.html", "search.html"];

test("portal pages serve from the running server with security headers", async () => {
  for (const path of ["/portal", "/portal/", ...PAGES.map((p) => `/portal/${p}`)]) {
    const res = await fetch(srv.base + path);
    assert.equal(res.status, 200, path);
    assert.match(res.headers.get("content-type"), /text\/html/);
    assert.match(res.headers.get("content-security-policy") || "", /default-src 'self'/);
    const html = await res.text();
    assert.match(html, /VAZI/);
    assert.match(html, /data-ar=/, `${path} has Arabic toggle strings`);
    assert.match(html, /langToggle/, `${path} has language toggle`);
  }
  for (const asset of ["assets/portal.css", "assets/portal.js",
                       "assets/playground.js", "assets/api-explorer.js",
                       "assets/search-index.js"]) {
    const res = await fetch(`${srv.base}/portal/${asset}`);
    assert.equal(res.status, 200, asset);
  }
  const missing = await fetch(`${srv.base}/portal/nope.html`);
  assert.equal(missing.status, 404);
  const traversal = await fetch(`${srv.base}/portal/%2e%2e%2fCargo.toml`);
  assert.equal(traversal.status, 404);
  const post = await fetch(`${srv.base}/portal/index.html`, { method: "POST" });
  assert.equal(post.status, 405);
});

test("honest labels: NOT PUBLISHED downloads, UNTESTED SDKs", async () => {
  const downloads = await (await fetch(`${srv.base}/portal/downloads.html`)).text();
  assert.match(downloads, /NOT PUBLISHED/);
  const sdk = await (await fetch(`${srv.base}/portal/sdk.html`)).text();
  assert.match(sdk, /UNTESTED-NO-TOOLCHAIN/);
  assert.match(sdk, /✅ TESTED/);
  const compat = await (await fetch(`${srv.base}/portal/compatibility.html`)).text();
  assert.match(compat, /UNTESTED/);
  assert.match(compat, /TLS/);
});

test("link checker: every internal link on every portal page resolves", async () => {
  const checked = new Set();
  for (const page of PAGES) {
    const url = `${srv.base}/portal/${page}`;
    const html = await (await fetch(url)).text();
    const refs = [...html.matchAll(/(?:href|src)="([^"#]+)"/g)].map((m) => m[1]);
    for (const ref of refs) {
      if (/^(https?:|mailto:)/.test(ref)) continue;
      const target = new URL(ref, url).toString();
      if (checked.has(target)) continue;
      checked.add(target);
      const res = await fetch(target);
      assert.equal(res.status, 200, `${page} -> ${ref}`);
      await res.arrayBuffer();
    }
  }
  assert.ok(checked.size >= 15, `checked ${checked.size} links`);
});

test("search index covers all pages and is searchable EN+AR", async () => {
  const js = await (await fetch(`${srv.base}/portal/assets/search-index.js`)).text();
  const index = JSON.parse(js.replace(/^window\.VAZI_SEARCH_INDEX=/, "").replace(/;\s*$/, ""));
  assert.equal(index.length, PAGES.length);
  for (const entry of index) {
    assert.ok(PAGES.includes(entry.url), entry.url);
    assert.ok(entry.title_ar.length > 0);
    const res = await fetch(`${srv.base}/portal/${entry.url}`);
    assert.equal(res.status, 200, entry.url);
  }
  const hit = (q) => index.filter((e) =>
    (e.title_en + e.title_ar + e.keywords).toLowerCase().includes(q));
  assert.ok(hit("migration").some((e) => e.url === "schema-evolution.html"));
  assert.ok(hit("ترحيل").length > 0);
  const portalJs = await (await fetch(`${srv.base}/portal/assets/portal.js`)).text();
  assert.match(portalJs, /rtl/);
  assert.match(portalJs, /VAZI_SEARCH_INDEX/);
});

test("playground sandbox: real SQL rows with semantic money", async () => {
  const pg = await (await fetch(`${srv.base}/portal/playground.html`)).text();
  assert.match(pg, /serverDown/);
  assert.match(pg, /server start --data-dir/);
  const pgJs = await (await fetch(`${srv.base}/portal/assets/playground.js`)).text();
  assert.match(pgJs, /\/v1\/query/);
  assert.match(pgJs, /\/v1\/migrations/);

  // Exactly the setup the Playground button runs.
  await srv.api("POST", "/v1/query", { sql: "DROP TABLE playground_users" });
  const created = await srv.query(
    "CREATE TABLE playground_users (id BIGINT PRIMARY KEY, name TEXT NOT NULL, city TEXT, balance MONEY(EGP))");
  assert.ok(created.revision >= 1);
  await srv.query("INSERT INTO playground_users VALUES " +
    "(1, 'Ibrahim', 'Cairo', 1500.50), (2, 'Sara', 'Alexandria', 200), (3, 'Omar', 'Cairo', 42)");
  const rows = await srv.query(
    "SELECT id, name, city, balance FROM playground_users ORDER BY balance DESC");
  assert.equal(rows.rows.length, 3);
  assert.equal(rows.rows[0][1], "Ibrahim");
  assert.deepEqual(rows.rows[0][3],
    { $type: "money", minor: "150050", currency: "EGP", value: "1500.50" });
  const grouped = await srv.query(
    "SELECT city, COUNT(*) AS n FROM playground_users GROUP BY city ORDER BY city");
  assert.deepEqual(grouped.rows, [["Alexandria", 1], ["Cairo", 2]]);
});

test("playground §27 demo sequence: 1050 cents ⇄ 10.50 USD, cross-version writes", async () => {
  const suffix = String(Date.now() % 1000000);
  const table = `playground_products_${suffix}`;
  const migId = `playground-price-money-${suffix}`;
  const created = await srv.query(
    `CREATE TABLE ${table} (id UUID PRIMARY KEY, price_cents BIGINT)`);
  const rev1 = created.revision;
  await srv.query(`INSERT INTO ${table} VALUES ('11111111-1111-4111-8111-111111111111', 1050)`);
  const manifest = [
    `id: ${migId}`, "description: test price_cents to price Money USD",
    `from_revision: ${rev1}`, `to_revision: ${rev1 + 1}`, "operations:",
    "  - type: type-change", `    table: ${table}`, "    field: price_cents",
    "    new_name: price", "    new_type: Money<USD>", "    transformation:",
    '      forward: "decimal(price_cents) / 100"',
    '      inverse: "to_int_exact(price * 100)"',
    "verification:", "  require_lossless: true", "compatibility:",
    "  old_reads: true", "  old_writes: true", "  new_reads: true", "  new_writes: true",
    "rollback:", "  policy: verified_inverse_only", "",
  ].join("\n");
  let r = await srv.api("POST", "/v1/migrations", { manifest });
  assert.equal(r.status, 201, JSON.stringify(r.data));
  r = await srv.api("POST", "/v1/migrations/validate", { id: migId });
  assert.equal(r.data.validation.ok, true, JSON.stringify(r.data));
  r = await srv.api("POST", "/v1/migrations/stage", { id: migId });
  const rev2 = r.data.migration.to_revision;
  assert.equal(rev2, rev1 + 1);
  r = await srv.api("POST", "/v1/migrations/activate", { id: migId });
  assert.equal(r.data.migration.state, "SERVING");

  const oldRead = await srv.query(`SELECT price_cents FROM ${table}`, rev1);
  assert.equal(oldRead.rows[0][0], 1050);
  const newRead = await srv.query(`SELECT price FROM ${table}`, rev2);
  assert.deepEqual(newRead.rows[0][0],
    { $type: "money", minor: "1050", currency: "USD", value: "10.50" });
  await srv.query(`UPDATE ${table} SET price = 12.75`, rev2);
  assert.equal((await srv.query(`SELECT price_cents FROM ${table}`, rev1)).rows[0][0], 1275);
  await srv.query(`UPDATE ${table} SET price_cents = 999`, rev1);
  assert.equal((await srv.query(`SELECT price FROM ${table}`, rev2)).rows[0][0].value, "9.99");
});
