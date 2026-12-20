// VAZI Developer Portal: language toggle (EN/AR + RTL) and client-side search.
(function () {
  "use strict";
  function applyLang(lang) {
    document.documentElement.lang = lang;
    document.documentElement.dir = lang === "ar" ? "rtl" : "ltr";
    document.querySelectorAll("[data-en]").forEach(function (el) {
      var v = el.getAttribute(lang === "ar" ? "data-ar" : "data-en");
      if (v) el.textContent = v;
    });
    var btn = document.getElementById("langToggle");
    if (btn) btn.textContent = lang === "ar" ? "English" : "العربية";
    try { localStorage.setItem("vazi-lang", lang); } catch (e) {}
  }
  var saved = "en";
  try { saved = localStorage.getItem("vazi-lang") || "en"; } catch (e) {}
  applyLang(saved === "ar" ? "ar" : "en");
  var btn = document.getElementById("langToggle");
  if (btn) btn.addEventListener("click", function () {
    applyLang(document.documentElement.lang === "ar" ? "en" : "ar");
  });

  // Search page: rank index entries by token matches (EN + AR keywords).
  var results = document.getElementById("results");
  if (results && window.VAZI_SEARCH_INDEX) {
    var q = new URLSearchParams(location.search).get("q") || "";
    var input = document.getElementById("q");
    if (input) input.value = q;
    var tokens = q.toLowerCase().split(/\s+/).filter(Boolean);
    var scored = window.VAZI_SEARCH_INDEX.map(function (entry) {
      var hay = (entry.title_en + " " + entry.title_ar + " " + entry.keywords).toLowerCase();
      var score = tokens.reduce(function (s, t) { return s + (hay.indexOf(t) >= 0 ? 1 : 0); }, 0);
      return { entry: entry, score: score };
    }).filter(function (r) { return tokens.length === 0 || r.score > 0; })
      .sort(function (a, b) { return b.score - a.score; });
    if (!scored.length) {
      results.innerHTML = '<p class="note">No matches / لا نتائج. Try: migration, money, SDK, ترحيل</p>';
    } else {
      results.innerHTML = scored.map(function (r) {
        return '<div class="card"><h3><a href="' + r.entry.url + '">' +
          r.entry.title_en + " · " + r.entry.title_ar + "</a></h3>" +
          '<p class="note">' + r.entry.keywords + "</p></div>";
      }).join("");
    }
  }
})();
