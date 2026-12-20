// VAZI API Explorer: real REST endpoints against a real vazi-server.
// Catalogue mirrors crates/vazi-server routing + docs/openapi.yaml.
(function () {
  "use strict";
  var $ = function (id) { return document.getElementById(id); };
  var ENDPOINTS = [
    { method: "GET", path: "/v1/health", note: "Public: status, database, active revision, uptime, change_seq." },
    { method: "GET", path: "/v1/metrics", note: "Admin: real counters (queries/errors/connections/WAL/commit/change seq)." },
    { method: "POST", path: "/v1/query", body: { sql: "SELECT 1 AS one" }, note: "Role-checked SQL: {sql, params?, revision?, allow_retired?}." },
    { method: "POST", path: "/v1/transactions", body: {}, note: "Begin a REST transaction → 201 {id,…}. Then query/commit/rollback by id." },
    { method: "GET", path: "/v1/databases", note: "Tables, columns (FieldId/CanonicalId), indexes." },
    { method: "GET", path: "/v1/schemas", note: "Schema revisions and branches." },
    { method: "GET", path: "/v1/migrations", note: "Migration state, progress, history." },
    { method: "POST", path: "/v1/migrations/validate", body: { id: 1 }, note: "Admin: validate a migration manifest/id (real engine call)." },
    { method: "GET", path: "/v1/changes?since=0&limit=20", note: "Durable change log page (at-least-once; resume token = seq)." },
    { method: "GET", path: "/v1/admin/tokens", note: "Admin: list API tokens (hashes only)." },
    { method: "GET", path: "/v1/admin/users", note: "Admin: list users." },
    { method: "GET", path: "/v1/admin/sessions", note: "Admin: active session leases." },
    { method: "GET", path: "/v1/openapi.yaml", note: "Public: the OpenAPI contract (YAML text)." }
  ];
  var baseInput = $("baseUrl"), tokenInput = $("token");
  baseInput.value = location.protocol.indexOf("http") === 0
    ? location.origin : "http://127.0.0.1:7655";
  try { tokenInput.value = sessionStorage.getItem("vazi-playground-token") || ""; } catch (e) {}
  tokenInput.addEventListener("change", function () {
    try { sessionStorage.setItem("vazi-playground-token", tokenInput.value.trim()); } catch (e) {}
  });
  var select = $("endpoint");
  ENDPOINTS.forEach(function (ep, i) {
    var opt = document.createElement("option");
    opt.value = String(i);
    opt.textContent = ep.method + " " + ep.path;
    select.appendChild(opt);
  });
  function applyEndpoint() {
    var ep = ENDPOINTS[Number(select.value)];
    $("method").value = ep.method;
    $("path").value = ep.path;
    $("body").value = ep.body ? JSON.stringify(ep.body, null, 2) : "";
    $("endpointNote").textContent = ep.note;
  }
  select.addEventListener("change", applyEndpoint);
  applyEndpoint();

  $("send").addEventListener("click", async function () {
    var method = $("method").value;
    var url = baseInput.value.replace(/\/+$/, "") + $("path").value;
    var headers = {};
    var t = tokenInput.value.trim();
    if (t) headers["Authorization"] = "Bearer " + t;
    var init = { method: method, headers: headers };
    if (method === "POST" && $("body").value.trim()) {
      headers["Content-Type"] = "application/json";
      try {
        JSON.parse($("body").value);
      } catch (e) {
        $("status").textContent = "Body is not valid JSON: " + e.message;
        return;
      }
      init.body = $("body").value;
    }
    $("status").textContent = "sending…";
    var started = performance.now();
    try {
      var res = await fetch(url, init);
      var text = await res.text();
      var pretty = text;
      try { pretty = JSON.stringify(JSON.parse(text), null, 2); } catch (e) {}
      $("status").textContent = "HTTP " + res.status + " · " +
        Math.round(performance.now() - started) + " ms";
      $("response").textContent = pretty;
    } catch (e) {
      $("status").textContent = "request failed";
      $("response").textContent = "Cannot reach " + url +
        " — is vazi-server running? (" + e.message + ")";
    }
  });
})();
