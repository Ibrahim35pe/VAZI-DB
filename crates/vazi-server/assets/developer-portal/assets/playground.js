// VAZI Playground: real SQL against a real vazi-server via REST /v1/query.
// Sandbox = playground_* tables in that server's database. §27 demo drives
// the real migration REST endpoints (admin token required).
(function () {
  "use strict";
  var $ = function (id) { return document.getElementById(id); };
  var baseInput = $("baseUrl"), tokenInput = $("token");
  baseInput.value = location.protocol.indexOf("http") === 0
    ? location.origin : "http://127.0.0.1:7655";
  try { tokenInput.value = sessionStorage.getItem("vazi-playground-token") || ""; } catch (e) {}
  tokenInput.addEventListener("change", function () {
    try { sessionStorage.setItem("vazi-playground-token", tokenInput.value.trim()); } catch (e) {}
  });

  function base() { return baseInput.value.replace(/\/+$/, ""); }
  function headers() {
    var h = { "Content-Type": "application/json" };
    var t = tokenInput.value.trim();
    if (t) h["Authorization"] = "Bearer " + t;
    return h;
  }
  async function api(method, path, body) {
    var res;
    try {
      res = await fetch(base() + path, {
        method: method, headers: headers(),
        body: body === undefined ? undefined : JSON.stringify(body)
      });
    } catch (e) {
      $("serverDown").hidden = false;
      throw new Error("Cannot reach " + base() + " — is vazi-server running? " +
        "Start: VAZI_ADMIN_PASSWORD=… vazi server start --data-dir /tmp/vazi-demo");
    }
    var data = await res.json().catch(function () { return {}; });
    if (!res.ok) {
      var err = (data && data.error) || {};
      throw new Error("HTTP " + res.status + " [" + (err.code || "?") + "] " +
        (err.message || JSON.stringify(data)) +
        (res.status === 401 ? " — paste a valid API token above (vazi token create <data-dir> playground admin)" : ""));
    }
    $("serverDown").hidden = true;
    return data;
  }
  function query(sql, revision) {
    var body = { sql: sql };
    if (revision) body.revision = Number(revision);
    return api("POST", "/v1/query", body);
  }
  function fmtValue(v) {
    if (v === null || v === undefined) return "NULL";
    if (typeof v === "object") {
      if (v.$type === "money") return v.value + " " + v.currency;
      if (v.$type) return String(v.value !== undefined ? v.value : JSON.stringify(v));
      return JSON.stringify(v);
    }
    return String(v);
  }
  function esc(s) {
    return String(s).replace(/[&<>"']/g, function (c) {
      return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c];
    });
  }
  function renderResult(el, data) {
    var html = '<p class="note">' + esc(data.message || "") +
      " · rows_affected=" + data.rows_affected +
      (data.revision ? " · revision=" + data.revision : "") + "</p>";
    if (data.columns && data.columns.length) {
      html += '<table class="result-table"><thead><tr>' +
        data.columns.map(function (c) { return "<th>" + esc(c) + "</th>"; }).join("") +
        "</tr></thead><tbody>" +
        data.rows.map(function (row) {
          return "<tr>" + row.map(function (v) { return "<td>" + esc(fmtValue(v)) + "</td>"; }).join("") + "</tr>";
        }).join("") + "</tbody></table>";
      if (!data.rows.length) html += '<p class="note">(0 rows)</p>';
    }
    el.innerHTML = html;
  }
  function showError(el, e) { el.innerHTML = '<p class="err">' + esc(e.message) + "</p>"; }
  function log(line) { $("demoLog").textContent += line + "\n"; }

  async function refreshRevisions() {
    var data = await api("GET", "/v1/schemas");
    var sel = $("revisionSel"), current = sel.value;
    sel.innerHTML = '<option value="">active head (rev ' + data.active_revision + ")</option>" +
      data.revisions.map(function (r) {
        return '<option value="' + r.revision + '">rev ' + r.revision +
          " (" + r.status + ") " + esc(r.message || "") + "</option>";
      }).join("");
    sel.value = current;
    return data;
  }

  $("checkBtn").addEventListener("click", async function () {
    try {
      var h = await api("GET", "/v1/health");
      $("connStatus").innerHTML = '<span class="ok">● ' + esc(h.server) + " " + esc(h.version) +
        " · db=" + esc(h.database) + " · active_revision=" + h.active_revision +
        " · uptime=" + h.uptime_secs + "s</span>";
      await refreshRevisions().catch(function () {});
    } catch (e) { $("connStatus").innerHTML = '<span class="err">' + esc(e.message) + "</span>"; }
  });
  $("refreshRevBtn").addEventListener("click", function () {
    refreshRevisions().catch(function (e) { showError($("result"), e); });
  });

  $("setupBtn").addEventListener("click", async function () {
    $("demoLog").textContent = "";
    try {
      log("Dropping old sandbox table (error ignored if absent)…");
      await query("DROP TABLE playground_users").catch(function () {});
      var created = await query(
        "CREATE TABLE playground_users (id BIGINT PRIMARY KEY, name TEXT NOT NULL, city TEXT, balance MONEY(EGP))");
      log("Created playground_users at revision " + created.revision);
      await query("INSERT INTO playground_users VALUES " +
        "(1, 'Ibrahim', 'Cairo', 1500.50), (2, 'Sara', 'Alexandria', 200), (3, 'Omar', 'Cairo', 42)");
      var rows = await query("SELECT id, name, city, balance FROM playground_users ORDER BY balance DESC");
      renderResult($("result"), rows);
      log("Sample data inserted (3 rows). Run your own SQL below.");
      await refreshRevisions().catch(function () {});
    } catch (e) { showError($("result"), e); }
  });

  $("demoBtn").addEventListener("click", async function () {
    $("demoLog").textContent = "";
    var suffix = String(Date.now() % 1000000);
    var table = "playground_products_" + suffix;
    var migId = "playground-price-money-" + suffix;
    try {
      log("§27 demo on table " + table + " (unique per run; sandbox leftovers stay visible in Studio)");
      var created = await query("CREATE TABLE " + table +
        " (id UUID PRIMARY KEY, price_cents BIGINT)");
      var rev1 = created.revision;
      await query("INSERT INTO " + table +
        " VALUES ('11111111-1111-4111-8111-111111111111', 1050)");
      var before = await query("SELECT price_cents FROM " + table, rev1);
      log("rev " + rev1 + ": price_cents = " + fmtValue(before.rows[0][0]));
      var manifest = [
        "id: " + migId,
        "description: playground price_cents BIGINT to price Money USD",
        "from_revision: " + rev1,
        "to_revision: " + (rev1 + 1),
        "operations:",
        "  - type: type-change",
        "    table: " + table,
        "    field: price_cents",
        "    new_name: price",
        "    new_type: Money<USD>",
        "    transformation:",
        '      forward: "decimal(price_cents) / 100"',
        '      inverse: "to_int_exact(price * 100)"',
        "verification:",
        "  require_lossless: true",
        "compatibility:",
        "  old_reads: true", "  old_writes: true",
        "  new_reads: true", "  new_writes: true",
        "rollback:",
        "  policy: verified_inverse_only", ""
      ].join("\n");
      await api("POST", "/v1/migrations", { manifest: manifest });
      log("migration " + migId + " created (DRAFT)");
      var validated = await api("POST", "/v1/migrations/validate", { id: migId });
      log("validate: ok=" + validated.validation.ok +
        " classification=" + (validated.validation.operations[0] || {}).classification);
      var staged = await api("POST", "/v1/migrations/stage", { id: migId });
      var rev2 = staged.migration.to_revision;
      log("staged → revision " + rev2);
      await api("POST", "/v1/migrations/activate", { id: migId });
      log("activated: both revisions serving");
      var oldRead = await query("SELECT price_cents FROM " + table, rev1);
      var newRead = await query("SELECT price FROM " + table, rev2);
      log("rev " + rev1 + " reads price_cents = " + fmtValue(oldRead.rows[0][0]));
      log("rev " + rev2 + " reads price = " + fmtValue(newRead.rows[0][0]) + "  ← same data, semantic type");
      await query("UPDATE " + table + " SET price = 12.75", rev2);
      var cross = await query("SELECT price_cents FROM " + table, rev1);
      log("rev " + rev2 + " wrote 12.75 → rev " + rev1 + " reads " + fmtValue(cross.rows[0][0]));
      await query("UPDATE " + table + " SET price_cents = 999", rev1);
      var cross2 = await query("SELECT price FROM " + table, rev2);
      log("rev " + rev1 + " wrote 999 → rev " + rev2 + " reads " + fmtValue(cross2.rows[0][0]));
      renderResult($("result"), cross2);
      await refreshRevisions().catch(function () {});
      log("Done. Pin revision " + rev1 + " or " + rev2 + " above and query " + table + " yourself.");
    } catch (e) { log("ERROR: " + e.message); showError($("result"), e); }
  });

  async function run(prefix) {
    try {
      var sql = (prefix || "") + $("sql").value.trim();
      var data = await query(sql, $("revisionSel").value || null);
      renderResult($("result"), data);
    } catch (e) { showError($("result"), e); }
  }
  $("runBtn").addEventListener("click", function () { run(""); });
  $("explainBtn").addEventListener("click", function () { run("EXPLAIN ANALYZE "); });
  $("examples").addEventListener("change", function () {
    if (this.value) $("sql").value = this.value;
  });
  // Probe health on load so "server down" instructions show immediately.
  api("GET", "/v1/health").then(function (h) {
    $("connStatus").innerHTML = '<span class="ok">● connected: ' + esc(h.database) +
      " rev " + h.active_revision + "</span>";
  }).catch(function () { $("serverDown").hidden = false; });
})();
