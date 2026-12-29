"""tools/build_kit_gallery.py - one self-contained HTML page showing every chart in tools/next_charts.py
on FIXTURE data, for layout review in light, dark and system themes.

Usage:
    python tools/build_kit_gallery.py <output.html>

The output path must lie outside docs/ and data/; do not commit the output. The page inlines
site_src/static/tokens.css, has a three-state theme toggle (light / dark / system) and a banner
"Fixture data for layout review, not market data". All numbers below are synthetic.
"""
from __future__ import annotations

import datetime as dt
import math
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tools"))
import next_charts as nc  # noqa: E402

TOKENS = os.path.join(ROOT, "site_src", "static", "tokens.css")
FORBIDDEN = ("docs", "data")
BANNER = "Fixture data for layout review, not market data"
FONTS = ('<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500'
         '&amp;family=IBM+Plex+Sans:wght@400;600&amp;family=Source+Serif+4:opsz,wght@8..60,600'
         '&amp;display=swap">')

# ---- fixture data (synthetic) ---------------------------------------------------------------

DIVERGING = [("US large cap", 1.84), ("US small cap", 2.61), ("Europe equity", -0.42),
             ("Japan equity", 0.37), ("S&P Aerospace & Defence", 3.95), ("EM equity", -1.18),
             ("US Treasuries 7-10y", -0.73), ("IG credit", -0.21), ("HY credit", 0.15),
             ("Gold", 2.06), ("Broad commodities", None), ("Crude oil", -4.31)]
DIVERGING_GROUPS = ["Equities"] * 6 + ["Rates and credit"] * 3 + ["Commodities"] * 3

DUMBBELL = [("Equity vol index", 17.4, 14.2), ("Rates vol index", 96.0, 104.5),
            ("FX vol index", 7.9, 8.4), ("Crude vol index", 38.6, 31.2),
            ("HY spread (bp)", 318.0, 296.0), ("IG spread (bp)", 92.0, 88.0)]

SHARE = [("Equities", 9, 75.0), ("Rates", 2, 33.333), ("Credit", 3, 50.0),
         ("Commodities", 1, 12.5), ("Currencies", 4, 57.143), ("Crypto", 0, 0.0)]

COMPONENTS = [("Volatility", 64.2), ("Drawdown", 41.75), ("Correlation", 72.9),
              ("Tail loss", 55.05), ("Trend distance", 28.4), ("Liquidity", None)]
ZONES = [(0, 40, "Low"), (40, 55, "Watch"), (55, 70, "Elevated"), (70, 100, "Critical")]

CORR_LABELS = ["US LC", "US SC", "EU EQ", "JP EQ", "UST 10Y", "UST 2Y", "IG", "HY",
               "Gold", "Oil", "Copper", "USD"]
CORR_GROUPS = ["Equities"] * 4 + ["Rates"] * 2 + ["Credit"] * 2 + ["Real assets"] * 3 + ["FX"]


def _trend():
    """About 14 months of weekday observations of a smooth synthetic score."""
    d, dates, vals = dt.date(2025, 10, 1), [], []
    k = 0
    while d <= dt.date(2026, 12, 28):
        if d.weekday() < 5:
            dates.append(d)
            v = 52 + 14 * math.sin(k / 37.0) + 6 * math.sin(k / 9.0) + 0.02 * k
            vals.append(None if 120 <= k < 124 else v)
            k += 1
        d += dt.timedelta(days=1)
    return dates, vals


def _corr(loads):
    """Correlation matrix from two-factor loadings (valid by construction)."""
    out = []
    for a in loads:
        row = []
        for b in loads:
            if a is b:
                row.append(1.0)
            else:
                row.append(a[0] * b[0] + a[1] * b[1])
        out.append(row)
    return out


LOAD_NOW = [(0.88, 0.10), (0.82, 0.18), (0.80, 0.05), (0.72, -0.05), (-0.30, 0.80), (-0.18, 0.62),
            (0.10, 0.70), (0.68, 0.30), (0.05, 0.45), (0.42, -0.25), (0.58, -0.12), (-0.35, -0.30)]
LABELS_20 = ["SPY", "QQQ", "IWM", "ACWI", "EEM", "Tech", "Health", "Util", "TLT", "HYG", "LQD", "BIL",
             "Gold", "Oil", "CMD", "BTC", "EUR", "JPY", "VIX", "DEF"]
GROUPS_20 = ["Equities"] * 8 + ["Rates and credit"] * 4 + ["Real assets"] * 3 + ["Crypto"] \
    + ["FX"] * 2 + ["Other"] * 2
LOAD_20 = [(0.90, 0.05), (0.88, 0.12), (0.80, 0.02), (0.92, 0.00), (0.70, -0.10), (0.86, 0.15),
           (0.60, -0.05), (0.35, 0.30), (-0.25, 0.80), (0.62, 0.35), (0.15, 0.78), (0.00, 0.10),
           (0.05, 0.50), (0.40, -0.30), (0.45, -0.20), (0.50, -0.05), (0.20, 0.25), (-0.20, 0.40),
           (-0.82, -0.05), (0.55, 0.05)]
LOAD_BEFORE = [(0.80, 0.12), (0.76, 0.20), (0.70, 0.10), (0.60, 0.00), (-0.10, 0.82), (0.00, 0.60),
               (0.20, 0.66), (0.55, 0.34), (0.10, 0.40), (0.30, -0.10), (0.45, -0.05), (-0.20, -0.25)]


def exhibits():
    corr_now, corr_before = _corr(LOAD_NOW), _corr(LOAD_BEFORE)
    change = [[(corr_now[i][j] - corr_before[i][j]) if i != j else 0.0 for j in range(12)]
              for i in range(12)]
    dates, vals = _trend()
    corr_20 = _corr(LOAD_20)
    last = next(v for v in reversed(vals) if v is not None)
    out = [
        nc.exhibit_html("Exhibit 1 . Returns", "S&P Aerospace & Defence rose 3.95% over one month",
                        "One-month total return, %", nc.diverging_bars(
                            DIVERGING, DIVERGING_GROUPS, highlight=("S&P Aerospace & Defence",),
                            aria_label="One-month return by market"),
                        "Source: fixture data", "ex-1"),
        nc.exhibit_html("Exhibit 2 . Volatility", "Crude vol index at 38.6, from 31.2 one month earlier",
                        "Index level, log scale", nc.dumbbell_log(
                            DUMBBELL, "Volatility and spread levels, now and one month earlier",
                            highlight=("Crude vol index",)),
                        "Source: fixture data", "ex-2"),
        nc.exhibit_html("Exhibit 3 . Breadth", "75% of equity markets are above their 200-day average",
                        "Share of names in class above the 200-day average, % (count)", nc.share_bars(
                            SHARE, "Share above 200-day average by class", highlight=("Equities",)),
                        "Source: fixture data", "ex-3"),
        nc.exhibit_html("Exhibit 4 . Components", "Correlation component at 72.9",
                        "Component score, 0 to 100", nc.component_bars(
                            COMPONENTS, ZONES, "Fragility components", highlight=("Correlation",)),
                        "Source: fixture data", "ex-4"),
        nc.exhibit_html("Exhibit 5 . Trend", f"Score at {nc.fmt_num(last, 1)} on {dates[-1].isoformat()}",
                        "System score, 0 to 100, daily", nc.trend_line(
                            dates, vals, [(55, "Elevated"), (70, "Critical")], "System score over time"),
                        "Source: fixture data", "ex-5"),
        nc.exhibit_html("Exhibit 6 . Correlation", "US LC and US SC correlation at "
                        f"{nc.fmt_num(corr_now[0][1], 2)}", "Pairwise correlation of daily returns, 60 sessions",
                        nc.heatmap(CORR_LABELS, corr_now, "Correlation matrix", groups=CORR_GROUPS),
                        "Source: fixture data", "ex-6"),
        nc.exhibit_html("Exhibit 7 . Correlation change", "UST 2Y and US LC correlation moved "
                        f"{nc.fmt_num(change[5][0], 2, signed=True)}", "Change in pairwise correlation over one month",
                        nc.heatmap(CORR_LABELS, change, "Correlation change matrix", groups=CORR_GROUPS,
                                   vmin=-0.5, vmax=0.5),
                        "Source: fixture data", "ex-7"),
        nc.exhibit_html("Exhibit 8 . Correlation, full universe", "SPY and ACWI correlation at "
                        f"{nc.fmt_num(corr_20[0][3], 2)}", "Pairwise correlation of daily returns, 60 sessions, "
                        "20 instruments", nc.heatmap(LABELS_20, corr_20, "Correlation matrix, 20 instruments",
                                                    groups=GROUPS_20),
                        "Source: fixture data", "ex-8"),
    ]
    return out


TOGGLE_JS = """<script>
(function () {
  var root = document.documentElement, KEY = "kit-theme";
  function apply(mode) {
    if (mode === "light" || mode === "dark") root.setAttribute("data-theme", mode);
    else root.removeAttribute("data-theme");
    var bs = document.querySelectorAll("[data-mode]");
    for (var i = 0; i < bs.length; i++) bs[i].setAttribute("aria-pressed", bs[i].getAttribute("data-mode") === mode);
  }
  var saved = null; try { saved = localStorage.getItem(KEY); } catch (e) {}
  apply(saved || "system");
  document.addEventListener("click", function (ev) {
    var b = ev.target.closest("[data-mode]"); if (!b) return;
    var m = b.getAttribute("data-mode"); apply(m); try { localStorage.setItem(KEY, m); } catch (e) {}
  });
})();
</script>"""

PAGE_CSS = """
.kit-bar { display: flex; gap: 8px; align-items: center; padding: 16px 0; }
.kit-bar button { font: inherit; font-size: 13px; padding: 4px 12px; border: 1px solid var(--rule);
  background: var(--paper); color: var(--ink); border-radius: 4px; cursor: pointer; }
.kit-bar button[aria-pressed="true"] { background: var(--tint2); }
.kit-banner { margin: 0 0 32px; padding: 10px 14px; background: var(--tint); border-left: 3px solid var(--warn);
  font-size: 14px; color: var(--ink); }
"""


def build_page():
    with open(TOKENS, encoding="utf-8") as f:
        tokens = f.read()
    body = "".join(exhibits())
    return ("<!DOCTYPE html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n"
            "<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n"
            "<title>Chart kit gallery (fixture data)</title>\n" + FONTS + "\n"
            "<style>\n" + tokens + PAGE_CSS + "</style>\n</head>\n<body>\n<main class=\"column\">\n"
            "<div class=\"kit-bar\" role=\"group\" aria-label=\"Theme\">Theme:"
            "<button type=\"button\" data-mode=\"light\">Light</button>"
            "<button type=\"button\" data-mode=\"dark\">Dark</button>"
            "<button type=\"button\" data-mode=\"system\">System</button></div>\n"
            f"<p class=\"kit-banner\" role=\"note\">{BANNER}</p>\n" + body +
            "</main>\n" + TOGGLE_JS + "\n</body>\n</html>\n")


def check_output_path(path):
    """Absolute output path; ValueError when it lies inside docs/ or data/ of the repo."""
    full = os.path.realpath(os.path.abspath(path))
    for name in FORBIDDEN:
        base = os.path.realpath(os.path.join(ROOT, name))
        try:
            inside = os.path.commonpath([full, base]) == base
        except ValueError:      # different drives on Windows
            inside = False
        if inside:
            raise ValueError(f"refusing to write inside {name}/: {path}")
    return full


def main(argv):
    if len(argv) != 2:
        print("usage: python tools/build_kit_gallery.py <output.html>")
        return 2
    try:
        out = check_output_path(argv[1])
    except ValueError as exc:
        print(f"[kit gallery] {exc}")
        return 2
    page = build_page()
    os.makedirs(os.path.dirname(out) or ".", exist_ok=True)
    tmp = out + ".tmp"
    with open(tmp, "w", encoding="utf-8", newline="\n") as f:
        f.write(page)
    os.replace(tmp, out)
    print(f"[kit gallery] {page.count('<figure ')} exhibits -> {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
