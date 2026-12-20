// VAZI Studio: admin UI against the real REST API. No fake numbers —
// every panel renders live responses from /v1/* (admin token required
// for metrics/sessions/users/tokens/migration actions).
(function () {
  "use strict";
  var $ = function (id) { return document.getElementById(id); };
  var baseInput = $("baseUrl"), tokenInput = $("token");
  baseInput.value = location.protocol.indexOf("http") === 0
    ? location.origin : "http://127.0.0.1:7655";
  try { tokenInput.value = sessionStorage.getItem("vazi-studio-token") || ""; } catch (e) {}

  function base() { return baseInput.value.replace(/\/+$/, ""); }
  function esc(s) {
    return String(s === null || s === undefined ? "" : s).replace(/[&<>"']/g, function (c) {
      return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c];
    });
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
  function fmtTime(micros) {
    if (!micros) return "—";
    return new Date(micros / 1000).toISOString();
  }
  async function api(method, path, body) {
    var res;
    try {
      res = await fetch(base() + path, {
        method: method,
        headers: { "Content-Type": "application/json",
                   "Authorization": "Bearer " + tokenInput.value.trim() },
        body: body === undefined ? undefined : JSON.stringify(body)
      });
    } catch (e) {
      $("serverDown").hidden = false;
      throw new Error("Cannot reach " + base() + " — is vazi-server running?");
    }
    var data = await res.json().catch(function () { return {}; });
    if (!res.ok) {
      var err = (data && data.error) || {};
      throw new Error("HTTP " + res.status + " [" + (err.code || "?") + "] " + (err.message || ""));
    }
    return data;
  }
  function table(headers, rows) {
    if (!rows.length) return '<p class="note">(none)</p>';
    return "<table><thead><tr>" + headers.map(function (h) { return "<th>" + esc(h) + "</th>"; }).join("") +
      "</tr></thead><tbody>" + rows.join("") + "</tbody></table>";
  }
  function stat(k, v) {
    return '<div class="stat"><div class="v">' + esc(v) + '</div><div class="k">' + esc(k) + "</div></div>";
  }
  function fail(el, e) { el.innerHTML = '<p class="err">' + esc(e.message) + "</p>"; }

  // ---- language toggle ----
  function applyLang(lang) {
    document.documentElement.lang = lang;
    document.documentElement.dir = lang === "ar" ? "rtl" : "ltr";
    document.querySelectorAll("[data-en]").forEach(function (el) {
      var v = el.getAttribute(lang === "ar" ? "data-ar" : "data-en");
      if (v) el.textContent = v;
    });
    $("langToggle").textContent = lang === "ar" ? "English" : "العربية";
    try { localStorage.setItem("vazi-lang", lang); } catch (e) {}
  }
  var saved = "en";
  try { saved = localStorage.getItem("vazi-lang") || "en"; } catch (e) {}
  applyLang(saved === "ar" ? "ar" : "en");
  $("langToggle").addEventListener("click", function () {
    applyLang(document.documentElement.lang === "ar" ? "en" : "ar");
  });

  // ---- tabs ----
  var loaders = {};
  document.querySelectorAll("#tabs button").forEach(function (btn) {
    btn.addEventListener("click", function () {
      document.querySelectorAll("#tabs button").forEach(function (b) { b.classList.remove("active"); });
      btn.classList.add("active");
      document.querySelectorAll("[data-panel]").forEach(function (p) {
        p.hidden = p.getAttribute("data-panel") !== btn.getAttribute("data-tab");
      });
      var load = loaders[btn.getAttribute("data-tab")];
      if (load && !$("app").hidden) load().catch(function () {});
    });
  });
  document.querySelectorAll("[data-refresh]").forEach(function (btn) {
    btn.addEventListener("click", function () {
      var load = loaders[btn.getAttribute("data-refresh")];
      if (load) load().catch(function () {});
    });
  });

  // ---- login (verified by a real admin call: /v1/metrics) ----
  async function login() {
    $("loginError").textContent = "";
    try {
      await api("GET", "/v1/metrics");
      try { sessionStorage.setItem("vazi-studio-token", tokenInput.value.trim()); } catch (e) {}
      $("login").hidden = true; $("app").hidden = false; $("logoutBtn").hidden = false;
      await loaders.overview();
    } catch (e) {
      $("loginError").textContent = e.message +
        " — Studio needs an admin token: vazi token create <data-dir> studio admin";
    }
  }
  $("loginBtn").addEventListener("click", login);
  $("logoutBtn").addEventListener("click", function () {
    try { sessionStorage.removeItem("vazi-studio-token"); } catch (e) {}
    tokenInput.value = ""; $("app").hidden = true; $("login").hidden = false; $("logoutBtn").hidden = true;
  });
  if (tokenInput.value) login();

  // ---- overview ----
  loaders.overview = async function () {
    try {
      var health = await api("GET", "/v1/health");
      var metrics = await api("GET", "/v1/metrics");
      var dbs = await api("GET", "/v1/databases");
      var db = dbs.databases[0] || {};
      $("overviewCards").innerHTML =
        stat("status", health.status) + stat("database", health.database) +
        stat("active revision", health.active_revision) +
        stat("uptime (s)", health.uptime_secs) +
        stat("queries total", metrics.queries_total) +
        stat("errors total", metrics.errors_total) +
        stat("active sessions", metrics.active_sessions) +
        stat("change seq", metrics.change_seq);
      $("overviewDetail").innerHTML =
        "<p>Server <code>" + esc(health.server) + " " + esc(health.version) + "</code> · tables: " +
        (db.tables || []).map(function (t) { return "<code>" + esc(t) + "</code>"; }).join(" ") +
        " · canonical revision " + esc(db.canonical_revision) + "</p>";
    } catch (e) { fail($("overviewDetail"), e); }
  };

  // ---- schema explorer ----
  var revisionsCache = [];
  loaders.schema = async function () {
    try {
      var health = await api("GET", "/v1/health");
      var detail = await api("GET", "/v1/databases/" + encodeURIComponent(health.database));
      $("schemaTables").innerHTML = detail.tables.map(function (t) {
        return "<h4><code>" + esc(t.name) + "</code> <span class='badge'>TableId " + t.table_id + "</span></h4>" +
          table(["column", "type", "FieldId", "CanonicalId", "nullable", "PK", "unique", "default"],
            t.columns.map(function (c) {
              return "<tr><td><code>" + esc(c.name) + "</code></td><td>" + esc(c.type) + "</td><td>" +
                c.field_id + "</td><td>" + c.canonical_id + "</td><td>" + c.nullable + "</td><td>" +
                c.primary_key + "</td><td>" + c.unique + "</td><td>" + esc(fmtValue(c.default)) + "</td></tr>";
            })) +
          (t.indexes.length ? '<p class="note">indexes: ' + t.indexes.map(function (i) {
            return esc(i.name) + (i.unique ? " (unique)" : "") + " field " + i.field_id;
          }).join(", ") + "</p>" : "");
      }).join("") || '<p class="note">(no tables)</p>';
      var schemas = await api("GET", "/v1/schemas");
      revisionsCache = schemas.revisions;
      $("revisionList").innerHTML = table(
        ["revision", "parent", "branch", "status", "created", "message", "tables", "fingerprint"],
        schemas.revisions.map(function (r) {
          return "<tr><td>" + r.revision + "</td><td>" + esc(r.parent) + "</td><td>" + esc(r.branch) +
            "</td><td><span class='badge'>" + esc(r.status) + "</span></td><td>" + fmtTime(r.created_at_micros) +
            "</td><td>" + esc(r.message) + "</td><td>" + esc((r.tables || []).join(", ")) +
            "</td><td><code>" + esc(String(r.fingerprint).slice(0, 12)) + "…</code></td></tr>";
        })) +
        (schemas.branches.length ? '<p class="note">branches: ' + schemas.branches.map(function (b) {
          return esc(b.name) + " → rev " + b.head_revision;
        }).join(", ") + "</p>" : "");
      var opts = schemas.revisions.map(function (r) {
        return '<option value="' + r.revision + '">rev ' + r.revision + " (" + r.status + ")</option>";
      }).join("");
      $("diffFrom").innerHTML = opts; $("diffTo").innerHTML = opts;
      if (schemas.revisions.length > 1) {
        $("diffFrom").value = schemas.revisions[schemas.revisions.length - 2].revision;
        $("diffTo").value = schemas.revisions[schemas.revisions.length - 1].revision;
      }
      $("queryRevision").innerHTML = '<option value="">active head (rev ' +
        schemas.active_revision + ")</option>" + opts;
    } catch (e) { fail($("schemaTables"), e); }
  };
  $("diffBtn").addEventListener("click", async function () {
    try {
      var a = await api("GET", "/v1/schemas/" + $("diffFrom").value);
      var b = await api("GET", "/v1/schemas/" + $("diffTo").value);
      function fieldMap(rev) {
        var map = {};
        (rev.table_details || []).forEach(function (t) {
          t.fields.forEach(function (f) { map[f.field_id] = { table: t.name, field: f }; });
        });
        return map;
      }
      var ma = fieldMap(a), mb = fieldMap(b), rows = [];
      Object.keys(mb).forEach(function (id) {
        var fb = mb[id], fa = ma[id];
        if (!fa) rows.push("<tr><td>+ added</td><td>" + esc(fb.table) + "." + esc(fb.field.name) +
          "</td><td>" + id + "</td><td>" + esc(fb.field.type) + "</td></tr>");
        else if (fa.field.name !== fb.field.name || fa.field.type !== fb.field.type ||
                 fa.field.dropped !== fb.field.dropped)
          rows.push("<tr><td>~ changed</td><td>" + esc(fa.table) + "." + esc(fa.field.name) +
            " → " + esc(fb.table) + "." + esc(fb.field.name) + "</td><td>" + id + "</td><td>" +
            esc(fa.field.type) + " → " + esc(fb.field.type) +
            (fb.field.dropped ? " (dropped)" : "") + "</td></tr>");
      });
      Object.keys(ma).forEach(function (id) {
        if (!mb[id]) rows.push("<tr><td>- removed</td><td>" + esc(ma[id].table) + "." +
          esc(ma[id].field.name) + "</td><td>" + id + "</td><td>" + esc(ma[id].field.type) + "</td></tr>");
      });
      $("diffResult").innerHTML = "<p>rev " + a.revision + " → rev " + b.revision +
        " (diffed live by stable FieldId)</p>" +
        table(["change", "field", "FieldId", "type"], rows);
    } catch (e) { fail($("diffResult"), e); }
  });

  // ---- migration center ----
  loaders.migrations = async function () {
    try {
      var data = await api("GET", "/v1/migrations");
      $("migrationList").innerHTML = data.migrations.map(function (m) {
        var actions = ["validate", "plan", "stage", "activate", "drain", "retire", "rollback"]
          .map(function (a) {
            return '<button type="button" data-mig="' + esc(m.id) + '" data-action="' + a + '">' + a + "</button>";
          }).join(" ");
        return '<div class="panel"><h4><code>' + esc(m.id) + '</code> <span class="badge">' +
          esc(m.state) + "</span></h4><p>" + esc(m.description) + " · rev " + m.from_revision +
          " → " + esc(m.to_revision) + " · backfilled=" + m.backfilled +
          " · progress " + esc(m.progress.phase) + " " + m.progress.rows_done + "/" + m.progress.rows_total +
          (m.blocked_reason ? '<br><span class="err">blocked: ' + esc(m.blocked_reason) + "</span>" : "") +
          "</p><p>" + m.operations.map(function (op) {
            return esc(op.type) + " " + esc(op.table) + "." + esc(op.field) +
              (op.new_name ? " → " + esc(op.new_name) : "") +
              (op.new_type ? " : " + esc(op.new_type) : "");
          }).join("<br>") + "</p><div class='row'>" + actions + "</div>" +
          '<p class="note">history: ' + m.history.map(function (h) {
            return esc(h.state) + " @" + fmtTime(h.at_micros);
          }).join(" → ") + "</p></div>";
      }).join("") || '<p class="note">(no migrations yet)</p>';
      document.querySelectorAll("[data-mig]").forEach(function (btn) {
        btn.addEventListener("click", async function () {
          try {
            var body = { id: btn.getAttribute("data-mig") };
            if (btn.getAttribute("data-action") === "stage") body.backfill = true;
            var res = await api("POST", "/v1/migrations/" + btn.getAttribute("data-action"), body);
            $("migrationResult").innerHTML = "<pre><code>" + esc(JSON.stringify(res, null, 2)) + "</code></pre>";
            await loaders.migrations();
          } catch (e) { fail($("migrationResult"), e); await loaders.migrations().catch(function () {}); }
        });
      });
    } catch (e) { fail($("migrationList"), e); }
  };
  $("createMigBtn").addEventListener("click", async function () {
    try {
      var res = await api("POST", "/v1/migrations", { manifest: $("manifest").value });
      $("migrationResult").innerHTML = '<p class="ok">Created ' + esc(res.migration.id) +
        " (" + esc(res.migration.state) + ")</p>";
      await loaders.migrations();
    } catch (e) { fail($("migrationResult"), e); }
  });

  // ---- query workspace ----
  async function runQuery(prefix) {
    try {
      var body = { sql: (prefix || "") + $("sql").value.trim() };
      if ($("queryRevision").value) body.revision = Number($("queryRevision").value);
      var data = await api("POST", "/v1/query", body);
      var html = '<p class="note">' + esc(data.message) + " · rows_affected=" + data.rows_affected +
        " · revision=" + esc(data.revision) + "</p>";
      if (data.columns.length) {
        html += table(data.columns, data.rows.map(function (row) {
          return "<tr>" + row.map(function (v) { return "<td>" + esc(fmtValue(v)) + "</td>"; }).join("") + "</tr>";
        }));
      }
      $("queryResult").innerHTML = html;
    } catch (e) { fail($("queryResult"), e); }
  }
  $("runBtn").addEventListener("click", function () { runQuery(""); });
  $("explainBtn").addEventListener("click", function () { runQuery("EXPLAIN "); });
  $("explainAnalyzeBtn").addEventListener("click", function () { runQuery("EXPLAIN ANALYZE "); });

  // ---- monitoring ----
  loaders.monitoring = async function () {
    try {
      var m = await api("GET", "/v1/metrics");
      $("metricsCards").innerHTML = Object.keys(m).map(function (k) { return stat(k, m[k]); }).join("");
      var sessions = await api("GET", "/v1/admin/sessions");
      $("sessionList").innerHTML = table(
        ["lease", "client", "version", "revision", "protocol", "connected", "heartbeat", "expires"],
        sessions.sessions.map(function (s) {
          return "<tr><td>" + s.id + "</td><td>" + esc(s.client_name) + "</td><td>" +
            esc(s.client_version) + "</td><td>" + esc(s.revision) + "</td><td>" + s.protocol_version +
            "</td><td>" + fmtTime(s.connected_at_micros) + "</td><td>" + fmtTime(s.last_heartbeat_micros) +
            "</td><td>" + fmtTime(s.expires_at_micros) + "</td></tr>";
        }));
      var changes = await api("GET", "/v1/changes?since=0&limit=20");
      $("changeList").innerHTML = "<p class='note'>latest_seq=" + changes.latest_seq + "</p>" +
        table(["seq", "op", "table", "pk", "revision", "row"],
          changes.events.slice().reverse().map(function (ev) {
            return "<tr><td>" + ev.seq + "</td><td>" + esc(ev.op) + "</td><td>" + esc(ev.table) +
              "</td><td>" + esc(ev.pk ? ev.pk.column + "=" + fmtValue(ev.pk.value) : "") + "</td><td>" +
              esc(ev.revision) + "</td><td><code>" + esc(JSON.stringify(ev.row)) + "</code></td></tr>";
          }));
    } catch (e) { fail($("sessionList"), e); }
  };

  // ---- security ----
  loaders.security = async function () {
    try {
      var users = await api("GET", "/v1/admin/users");
      $("userList").innerHTML = table(["username", "role", ""],
        users.users.map(function (u) {
          return "<tr><td>" + esc(u.username) + "</td><td>" + esc(u.role) +
            '</td><td><button type="button" class="danger" data-del-user="' + esc(u.username) +
            '">delete</button></td></tr>';
        }));
      var tokens = await api("GET", "/v1/admin/tokens");
      $("tokenList").innerHTML = table(["id", "name", "role", "created", "expires", ""],
        tokens.tokens.map(function (t) {
          return "<tr><td>" + t.id + "</td><td>" + esc(t.name) + "</td><td>" + esc(t.role) +
            "</td><td>" + fmtTime(t.created_at_micros) + "</td><td>" + fmtTime(t.expires_at_micros) +
            '</td><td><button type="button" class="danger" data-del-token="' + t.id +
            '">revoke</button></td></tr>';
        }));
      document.querySelectorAll("[data-del-user]").forEach(function (btn) {
        btn.addEventListener("click", async function () {
          try {
            await api("DELETE", "/v1/admin/users/" + encodeURIComponent(btn.getAttribute("data-del-user")));
            await loaders.security();
          } catch (e) { fail($("securityResult"), e); }
        });
      });
      document.querySelectorAll("[data-del-token]").forEach(function (btn) {
        btn.addEventListener("click", async function () {
          try {
            await api("DELETE", "/v1/admin/tokens/" + btn.getAttribute("data-del-token"));
            await loaders.security();
          } catch (e) { fail($("securityResult"), e); }
        });
      });
    } catch (e) { fail($("userList"), e); }
  };
  $("createUserBtn").addEventListener("click", async function () {
    try {
      var res = await api("POST", "/v1/admin/users", {
        username: $("newUsername").value, password: $("newPassword").value,
        role: $("newUserRole").value
      });
      $("securityResult").innerHTML = '<p class="ok">User ' + esc(res.username) +
        " (" + esc(res.role) + ") created</p>";
      await loaders.security();
    } catch (e) { fail($("securityResult"), e); }
  });
  $("createTokenBtn").addEventListener("click", async function () {
    try {
      var body = { name: $("newTokenName").value, role: $("newTokenRole").value };
      if ($("newTokenTtl").value) body.ttl_secs = Number($("newTokenTtl").value);
      var res = await api("POST", "/v1/admin/tokens", body);
      $("securityResult").innerHTML = '<p class="ok">Token created — copy it now, shown once:</p>' +
        "<pre><code>" + esc(res.token) + "</code></pre>";
      await loaders.security();
    } catch (e) { fail($("securityResult"), e); }
  });

  // ---- connected apps (grouped live leases) ----
  loaders.apps = async function () {
    try {
      var sessions = await api("GET", "/v1/admin/sessions");
      var groups = {};
      sessions.sessions.forEach(function (s) {
        var key = s.client_name + " " + s.client_version + " rev " + s.revision;
        groups[key] = (groups[key] || 0) + 1;
      });
      $("appList").innerHTML = table(["app (client + version + pinned revision)", "active sessions"],
        Object.keys(groups).sort().map(function (k) {
          return "<tr><td>" + esc(k) + "</td><td>" + groups[k] + "</td></tr>";
        }));
    } catch (e) { fail($("appList"), e); }
  };
})();
