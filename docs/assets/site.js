/* site.js - theme toggle, table sort, group expand, tabs, AI Pulse frame height, print for docs/next/. No libraries. */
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

  // one class group open or closed; the state is announced by aria-expanded on its toggle
  function setGroup(btn, open) {
    btn.setAttribute("aria-expanded", String(open));
    document.getElementById(btn.getAttribute("aria-controls")).hidden = !open;
  }
  // Expand all / Collapse all: shown only when scripts run (hidden in the HTML)
  var ctls = document.querySelectorAll(".grp-ctl");
  for (var c = 0; c < ctls.length; c++) ctls[c].hidden = false;

  function openDefinition(hash) {
    var el = hash && hash.indexOf("#def-") === 0 ? document.getElementById(hash.slice(1)) : null;
    var det = el ? el.closest("details") : null;
    if (det) { det.open = true; el.scrollIntoView(); }
  }

  // tabbed exhibits: every panel is in the HTML (no-JS readers see all of them); show one here
  function selectTab(btn) {
    var list = btn.parentNode, bs = list.querySelectorAll("[role=tab]");
    for (var i = 0; i < bs.length; i++) {
      var on = bs[i] === btn;
      bs[i].setAttribute("aria-selected", String(on));
      bs[i].tabIndex = on ? 0 : -1;
      document.getElementById(bs[i].getAttribute("aria-controls")).hidden = !on;
    }
  }
  var lists = document.querySelectorAll(".tabs");
  for (var l = 0; l < lists.length; l++) {
    lists[l].hidden = false;
    selectTab(lists[l].querySelector("[role=tab]"));
  }

  var saved = null;
  try { saved = localStorage.getItem(KEY); } catch (e) {}
  setTheme(saved || "system");

  document.addEventListener("click", function (ev) {
    var t = ev.target.closest("[data-mode], .sortbtn, .gbtn, .grp-all, [role=tab], a[href^='#def-']");
    if (!t) return;
    if (t.hasAttribute("data-mode")) {
      var m = t.getAttribute("data-mode");
      setTheme(m);
      try { localStorage.setItem(KEY, m); } catch (e) {}
    } else if (t.classList.contains("sortbtn")) {
      sortTable(t);
    } else if (t.getAttribute("role") === "tab") {
      selectTab(t);
    } else if (t.classList.contains("gbtn")) {
      setGroup(t, t.getAttribute("aria-expanded") !== "true");
    } else if (t.classList.contains("grp-all")) {
      var on = t.getAttribute("data-grp") === "expand";
      var table = document.getElementById(t.parentNode.getAttribute("data-table"));
      var gs = table ? table.querySelectorAll(".gbtn") : [];
      for (var g = 0; g < gs.length; g++) setGroup(gs[g], on);
    } else {
      openDefinition(t.getAttribute("href"));
    }
  });
  openDefinition(location.hash);

  // tabs: arrow keys, Home and End move between tabs (only the selected tab is in the Tab order)
  document.addEventListener("keydown", function (ev) {
    var t = ev.target;
    if (!t.getAttribute || t.getAttribute("role") !== "tab") return;
    var bs = Array.prototype.slice.call(t.parentNode.querySelectorAll("[role=tab]")), i = bs.indexOf(t), j = -1;
    if (ev.key === "ArrowRight" || ev.key === "ArrowDown") j = (i + 1) % bs.length;
    else if (ev.key === "ArrowLeft" || ev.key === "ArrowUp") j = (i - 1 + bs.length) % bs.length;
    else if (ev.key === "Home") j = 0;
    else if (ev.key === "End") j = bs.length - 1;
    if (j < 0) return;
    ev.preventDefault();
    selectTab(bs[j]);
    bs[j].focus();
  });

  // AI Pulse wrapper: the frame (same origin) follows the height of its content; when the read fails
  // (e.g. a file:// preview) the CSS height and min-height stay
  var frame = document.getElementById("ai-frame");
  if (frame) {
    var fit = function (reset) {
      try {
        var b = frame.contentDocument && frame.contentDocument.body;
        if (!b) return;
        if (reset) frame.style.height = "";
        var h = b.scrollHeight;
        if (h > 0) frame.style.height = h + "px";
      } catch (e) {}
    };
    frame.addEventListener("load", function () {
      fit(false);
      try { if (window.ResizeObserver) new ResizeObserver(function () { fit(false); }).observe(frame.contentDocument.body); } catch (e) {}
    });
    window.addEventListener("resize", function () { fit(true); });
    fit(false);
  }

  // print in the light palette whatever the screen theme, with every details element open
  var before = null, closed = [];
  window.addEventListener("beforeprint", function () {
    before = root.getAttribute("data-theme"); root.setAttribute("data-theme", "light");
    closed = Array.prototype.filter.call(document.querySelectorAll("details"), function (d) { return !d.open; });
    for (var i = 0; i < closed.length; i++) closed[i].open = true;
  });
  window.addEventListener("afterprint", function () {
    if (before) root.setAttribute("data-theme", before); else root.removeAttribute("data-theme");
    for (var i = 0; i < closed.length; i++) closed[i].open = false;
    closed = [];
  });
})();
