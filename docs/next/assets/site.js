/* site.js - theme toggle, table sort, group expand for docs/next/. No libraries. */
(function () {
  "use strict";
  var root = document.documentElement, KEY = "bkiq-theme";

  function setTheme(mode) {
    if (mode === "light" || mode === "dark") root.setAttribute("data-theme", mode);
    else root.removeAttribute("data-theme");
    var bs = document.querySelectorAll("[data-mode]");
    for (var i = 0; i < bs.length; i++) bs[i].setAttribute("aria-pressed", String(bs[i].getAttribute("data-mode") === mode));
  }

  function sortTable(btn) {
    var th = btn.parentNode, table = th.closest("table");
    var col = +btn.getAttribute("data-sort-col"), num = btn.getAttribute("data-sort-type") === "num";
    var dir = th.getAttribute("aria-sort") === "descending" ? "ascending" : "descending";
    var ths = table.querySelectorAll("thead th");
    for (var i = 0; i < ths.length; i++) ths[i].setAttribute("aria-sort", "none");
    th.setAttribute("aria-sort", dir);
    var bodies = table.querySelectorAll("tbody.grows");
    for (var b = 0; b < bodies.length; b++) {
      var rows = Array.prototype.slice.call(bodies[b].rows);
      rows.sort(function (r1, r2) {
        var a = r1.cells[col].getAttribute("data-v"), c = r2.cells[col].getAttribute("data-v");
        if (num) {
          a = a === "" ? null : +a; c = c === "" ? null : +c;
          if (a === null || c === null) return (a === null) - (c === null);   // n/a last
          return dir === "ascending" ? a - c : c - a;
        }
        return dir === "ascending" ? a.localeCompare(c) : c.localeCompare(a);
      });
      for (var k = 0; k < rows.length; k++) bodies[b].appendChild(rows[k]);
    }
  }

  function openDefinition(hash) {
    var el = hash && hash.indexOf("#def-") === 0 ? document.getElementById(hash.slice(1)) : null;
    var det = el ? el.closest("details") : null;
    if (det) { det.open = true; el.scrollIntoView(); }
  }

  var saved = null;
  try { saved = localStorage.getItem(KEY); } catch (e) {}
  setTheme(saved || "system");

  document.addEventListener("click", function (ev) {
    var t = ev.target.closest("[data-mode], .sortbtn, .gbtn, a[href^='#def-']");
    if (!t) return;
    if (t.hasAttribute("data-mode")) {
      var m = t.getAttribute("data-mode");
      setTheme(m);
      try { localStorage.setItem(KEY, m); } catch (e) {}
    } else if (t.classList.contains("sortbtn")) {
      sortTable(t);
    } else if (t.classList.contains("gbtn")) {
      var open = t.getAttribute("aria-expanded") !== "true";
      t.setAttribute("aria-expanded", String(open));
      document.getElementById(t.getAttribute("aria-controls")).hidden = !open;
    } else {
      openDefinition(t.getAttribute("href"));
    }
  });
  openDefinition(location.hash);

  // print in the light palette whatever the screen theme
  var before = null;
  window.addEventListener("beforeprint", function () { before = root.getAttribute("data-theme"); root.setAttribute("data-theme", "light"); });
  window.addEventListener("afterprint", function () { if (before) root.setAttribute("data-theme", before); else root.removeAttribute("data-theme"); });
})();
