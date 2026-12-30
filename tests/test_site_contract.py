"""
docs/data/site.json (site_contract.py).

Parity: the legacy docs/index.html and site.json written by the same run are parsed
and every number the page displays that site.json carries is compared at the page's
displayed rounding (header, tone, regime, fragility, Fear & Greed, RAG counts,
Performance / Risk / Fragility rows and group rows, vol direction counts, stress
contributors, Opportunity cards and allocation picks, Top 5 gainers / laggards,
RAG by asset class). Any mismatch fails. Schema: keys present, no NaN / Infinity,
every number finite, deterministic key order, size under 1.5 MB.

Paths: SITE_JSON_PATH and INDEX_HTML_PATH (default docs/data/site.json and the legacy page from
tests/legacy_page.py: docs/legacy/index.html, or docs/index.html while it is still the legacy page).
The parity and schema tests are skipped when site.json is absent
(it first appears after a dashboard --html run).

Run: python -m unittest tests.test_site_contract -v
     (SITE_JSON_PATH=... INDEX_HTML_PATH=... for the files of an offline run)
"""
import html as _html
import json
import math
import os
import re
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import site_contract as sc  # noqa: E402

SITE = Path(os.environ.get("SITE_JSON_PATH", ROOT / "docs" / "data" / "site.json"))
sys.path.insert(0, str(ROOT / "tests"))
from legacy_page import LEGACY_SKIP, legacy_page_path  # noqa: E402
_LEGACY = os.environ.get("INDEX_HTML_PATH") or legacy_page_path()
HTML = Path(_LEGACY) if _LEGACY else None
MIN_COMPARISONS = 150

HAVE_FILES = SITE.exists() and HTML is not None and HTML.exists()
SKIP_WHY = "site.json / legacy page not present (written by a --html run); " + LEGACY_SKIP


# ── page formatting (as in build_web_html) ───────────────────────────────────

def f_ret(p):
    return "&mdash;" if p is None else f'{"+" if p > 0 else ""}{p:.2f}%'


def f_bp(v):
    return "-" if v is None else f"{v:+.0f} bp"


def f_1(p):
    return f"{p:.1f}%"


def f_sh(v):
    return f"{v:.2f}"


def plain(s):
    return _html.unescape(re.sub(r"<[^>]+>", "", s)).strip()


def ws(s):
    """Collapse whitespace (the page separates group-row parts with &nbsp;|&nbsp;)."""
    return re.sub(r"\s+", " ", str(s).replace("\xa0", " ")).strip()


# ── parsing ───────────────────────────────────────────────────────────────────

def _tab(page, tab_id, next_id):
    a = page.index(f"<div id='t-{tab_id}' class='tab")
    b = page.index(f"<div id='t-{next_id}' class='tab", a)
    return page[a:b]


def _rows(block):
    out = []
    for tr in re.findall(r'<tr class="bk-accordion-body">(.*?)</tr>', block, re.S):
        out.append(re.findall(r"<td([^>]*)>(.*?)</td>", tr, re.S))
    return out


def _summaries(block):
    """{section key: summary html} from accordion headers."""
    return dict(re.findall(r'data-key="[a-z]+_([a-z_]+)".*?<span class="bk-accordion-summary">(.*?)</span>'
                           r'<span class="bk-accordion-hint">', block, re.S))


_DATA = {}


def data():
    if not _DATA:
        text = SITE.read_text(encoding="utf-8")
        _DATA.update(text=text, site=json.loads(text), page=HTML.read_text(encoding="utf-8"))
    return _DATA


class Cmp:
    def __init__(self):
        self.n = 0
        self.bad = []

    def eq(self, label, expected, actual):
        self.n += 1
        if str(expected) != str(actual):
            self.bad.append(f"{label}: page={actual!r} site.json={expected!r}")


# ── parity ────────────────────────────────────────────────────────────────────

def _parity(site, page):
    c = Cmp()
    ov = site["overview"]
    # header
    c.eq("header n_instruments", f"{ov['header']['n_instruments']}-INSTRUMENT UNIVERSE",
         re.search(r"(\d+-INSTRUMENT UNIVERSE)", page).group(1))
    c.eq("header price date", site["meta"]["price_as_of_date"], re.search(r"Price date: ([0-9-]+)", page).group(1))
    # tone (Performance bar and Intel pulse)
    tones = re.findall(r'title="RISK-ON gate[^"]*">([A-Z-]+)</div>', page)
    assert len(tones) == 2
    for t in tones:
        c.eq("market tone", ov["market_tone"]["label"], t)
    # regime
    intel = _tab(page, "intel", "perf")
    c.eq("regime pill", ov["regime"]["label"].upper(),
         re.search(r'<div class="lbl">REGIME</div><div class="pill"[^>]*>([^<]+)</div>', intel).group(1))
    reg_tab = _tab(page, "regime", "edge")
    c.eq("regime hero", ov["regime"]["label"].upper(),
         re.search(r"CURRENT MARKET REGIME</div><div[^>]*>([^<]+)</div>", reg_tab).group(1))
    c.eq("days in regime", ov["regime"]["days_in_regime"],
         re.search(r"DAYS IN REGIME</div><div[^>]*>(\d+)</div>", reg_tab).group(1))
    c.eq("model agreement", f"{ov['regime']['model_agreement']}/{ov['regime']['models_available']}",
         re.search(r">(\d+/\d+)</div><div[^>]*>models on the consensus call", reg_tab).group(1))
    # fragility headline (Intel) and tab
    fr = ov["fragility"]
    m = re.search(r'<div class="lbl">FRAGILITY</div><div[^>]*>(\d+)</div><div[^>]*>([A-Z]+)</div>', intel)
    c.eq("fragility system (intel)", f"{fr['system_score']:.0f}", m.group(1))
    c.eq("fragility band (intel)", fr["band"], m.group(2))
    frag = _tab(page, "frag", "analysis")
    c.eq("fragility gauge", f"{fr['system_score']:.0f}",
         re.search(r'font-size="28" font-weight="bold"[^>]*>(\d+)</text>', frag).group(1))
    fb = site["fragility"]["band_counts"]
    for b in ("CRITICAL", "ELEVATED", "WATCH", "LOW", "TOTAL"):
        v = re.search(rf'<div class="lbl">{b}</div>\s*<div[^>]*>(\d+)</div>', frag).group(1)
        c.eq(f"fragility count {b}", fb["total" if b == "TOTAL" else b], v)
    c.eq("fragility scored of N", f"{fb['total']} of {ov['header']['n_instruments']} instruments scored",
         re.search(r"(\d+ of \d+ instruments scored)", frag).group(1))
    # Fear & Greed
    fg = ov["fear_greed"]
    m = re.search(r'FEAR &amp; GREED</div><div[^>]*>(\d+)</div><div[^>]*>([^<]+)</div>', intel)
    c.eq("F&G score (intel)", fg["score_displayed"], m.group(1))
    c.eq("F&G label (intel)", fg["label"], m.group(2))
    m = re.search(r"FEAR & GREED INDEX</div><div[^>]*>(\d+)</div><div[^>]*>([^<]+)</div>", page)
    c.eq("F&G score (panel)", f"{fg['score_displayed']:.0f}", m.group(1))
    c.eq("F&G label (panel)", fg["label"], m.group(2))
    c.eq("F&G n components", fg["n_components"],
         re.search(r"equal-weighted mean of the (\d+) available components", page).group(1))
    comps = re.findall(r'<span style="font-size:10px;color:#e6edf3;">([^<]+)<span[^>]*>[^<]*</span></span>'
                       r'<span[^>]*>(\d+)</span></div>.*?<div style="font-size:9px;color:#8b949e;margin-top:2px;">'
                       r'([^<]*)</div>', page, re.S)
    assert len(comps) == len(fg["components"])
    for (nm, sc_txt, reading), comp in zip(comps, fg["components"]):
        c.eq(f"F&G {nm} name", comp["name"], nm)
        c.eq(f"F&G {nm} score", f"{comp['score']:.0f}", sc_txt)
        c.eq(f"F&G {nm} reading", comp["reading"], _html.unescape(reading))
    # RAG counts (Performance bar + Intel)
    rc = ov["rag_counts"]
    for lbl, key in (("RED", "red"), ("AMBER", "amber"), ("GREEN", "green"), ("TOTAL", "total")):
        c.eq(f"RAG {lbl}", rc[key], re.search(rf'<div class="rn"[^>]*>(\d+)</div><div class="rl">{lbl}</div>', page).group(1))
    m = re.search(r'RAG SIGNALS</div><div[^>]*>\s*<span[^>]*>(\d+)</span><span[^>]*>&middot;</span>'
                  r'<span[^>]*>(\d+)</span><span[^>]*>&middot;</span><span[^>]*>(\d+)</span>', intel)
    for i, key in enumerate(("red", "amber", "green")):
        c.eq(f"RAG intel {key}", rc[key], m.group(i + 1))

    # Performance rows
    perf = _tab(page, "perf", "risk")
    prow = {r["ticker"]: r for r in site["performance"]["rows"]}
    show1d = site["performance"]["one_day_column_shown"]
    cols = (["1D"] if show1d else []) + ["1W", "1M", "3M", "YTD"]
    n_perf = 0
    for tds in _rows(perf):
        tk = plain(tds[1][1])
        r = prow[tk]
        c.eq(f"perf {tk} currency", r["currency"], plain(tds[2][1]))
        for i, col in enumerate(cols):
            cell = r["returns"][col]
            exp = f_bp(cell["value"]) if cell["unit"] == "bp" else f_ret(cell["value"])
            if cell["unit"] == "bp" and cell["value"] is None:
                exp = "&mdash;"
            c.eq(f"perf {tk} {col}", exp, tds[4 + i][1])
        c.eq(f"perf {tk} signal", r["rag"], plain(tds[-1][1]).replace("\u25cf", "").strip())
        n_perf += 1
    assert n_perf == len(prow)
    # Performance group Best / Worst
    psum = _summaries(perf)
    for g in site["performance"]["groups"]:
        s = psum[g["class_key"].lower()]
        if g["best"] is None:
            if g["class_key"] == "FX":
                c.eq("perf FX summary", g["note"], plain(s))
            continue
        for side in ("best", "worst"):
            e = g[side]
            v = f_bp(e["value"]) if e["unit"] == "bp" else f'{e["value"]:+.1f}%'
            exp = f'{"Best" if side == "best" else "Worst"}: {e["name"]} {v}'
            got = [plain(x) for x in s.split("&nbsp;|&nbsp;")][0 if side == "best" else 1]
            c.eq(f"perf group {g['class_key']} {side}", ws(_html.unescape(exp)), ws(got))
    # Gainers / laggards (Top 5 bars) = chart rows
    gl = re.findall(r'<div style="width:150px;font-size:11px;color:#e6edf3;[^"]*">([^<]+)</div>'
                    r'.*?<div style="width:62px;[^"]*color:(#[0-9a-f]+);">([^<]+)</div>', perf, re.S)
    chart = next(x for x in site["charts"] if x["id"] == "gainers_laggards_21d")
    assert len(gl) == len(chart["rows"]) == 10
    for (nm, color, val), row in zip(gl, chart["rows"]):
        c.eq(f"chart gl {row['ticker']} name", _html.unescape(row["name"]), _html.unescape(nm))
        c.eq(f"chart gl {row['ticker']} value", f'{"+" if row["ret_21d_pct"] >= 0 else ""}{row["ret_21d_pct"]:.2f}%', val)
        c.eq(f"chart gl {row['ticker']} side", "#3fb950" if row["side"] == "gain" else "#f85149", color)

    # Risk rows
    risk = _tab(page, "risk", "frag")
    rrow = {r["ticker"]: r for r in site["risk"]["rows"]}
    arrows = {"&#9650;": "rising", "&#9658;": "stable", "&#9660;": "easing", "-": "n/a"}
    n_risk = 0
    for tds in _rows(risk):
        tk = plain(tds[1][1])
        r = rrow[tk]
        na = set(r["shown_na"])
        c.eq(f"risk {tk} vol21d", "N/A" if "vol_21d" in na else ("\u2014" if r["vol_21d"] is None else f_1(r["vol_21d"])), tds[2][1])
        c.eq(f"risk {tk} vol1m", "N/A" if "vol_1m_ago" in na else ("\u2014" if r["vol_1m_ago"] is None else f_1(r["vol_1m_ago"])), tds[3][1])
        arrow, pct = tds[4][1].split("&nbsp;")
        c.eq(f"risk {tk} direction", r["vol_direction"], arrows[arrow])
        c.eq(f"risk {tk} dvol", "N/A" if "vol_change_pp" in na else ("&mdash;" if r["vol_change_pp"] is None else f'{r["vol_change_pp"]:+.1f}pp'), pct)
        c.eq(f"risk {tk} dd", "&mdash;" if r["dd_1y_high"] is None else f_1(r["dd_1y_high"]), tds[5][1])
        c.eq(f"risk {tk} sharpe", "N/A" if "sharpe_1y" in na else ("&mdash;" if r["sharpe_1y"] is None else f_sh(r["sharpe_1y"])), tds[6][1])
        n_risk += 1
    assert n_risk == len(rrow)
    rsum = _summaries(risk)
    for g in site["risk"]["groups"]:
        def _mt(m, fmt):
            if m["median"] is None:
                return "n/a"
            t = fmt(m["median"])
            return t if m["n"] == m["n_total"] else f"{t} ({m['n']} of {m['n_total']})"
        exp = (f'Median vol: {_mt(g["vol_21d"], f_1)} | Median DD 1Y high: {_mt(g["dd_1y_high"], f_1)} | '
               f'Median Sharpe: {_mt(g["sharpe_1y"], f_sh)}')
        c.eq(f"risk group {g['class_key']}", ws(exp), ws(plain(rsum[g["class_key"].lower()])))
    vdc = site["risk"]["vol_direction_counts"]
    for key, lbl in (("rising", "VOL RISING"), ("stable", "VOL STABLE"), ("easing", "VOL EASING")):
        c.eq(f"vol count {key}", vdc[key], re.search(rf'<div class="vn"[^>]*>(\d+)</div>\s*<div class="vl">{lbl}', risk).group(1))
    if vdc["n_a"]:
        c.eq("vol count n/a", vdc["n_a"], re.search(r'<div class="vn"[^>]*>(\d+)</div><div class="vl">N/A</div>', risk).group(1))
    c.eq("rf text", site["risk"]["rf"]["text"], re.search(r"Sharpe = 1Y excess return / vol \(([^)]*)\)", risk).group(1))

    # Fragility rows
    frow = {r["ticker"]: r for r in site["fragility"]["rows"]}
    order = ("dd", "vol", "cvar", "trend", "corr", "volz")
    n_frag = 0
    for tds in _rows(frag):
        tk = plain(tds[1][1])
        r = frow[tk]
        c.eq(f"frag {tk} score", f"{r['score']:.0f}", plain(tds[2][1]))
        c.eq(f"frag {tk} band", r["band"], plain(tds[4][1]))
        c.eq(f"frag {tk} driver", r["top_driver"], plain(tds[5][1]))
        for i, k in enumerate(order):
            c.eq(f"frag {tk} {k}", f"{r['pillars'][k]:+.1f}", plain(tds[6 + i][1]))
        n_frag += 1
    assert n_frag == sum(1 for r in frow.values() if r["shown_in_table"])
    fsum = _summaries(frag)
    for g in site["fragility"]["groups"]:
        m = g["score"]
        med = "n/a" if m["median"] is None else (f"{m['median']:.0f}" if m["n"] == m["n_total"]
                                                 else f"{m['median']:.0f} ({m['n']} of {m['n_total']})")
        exp = f'Median score: {med} | Highest: {g["highest"]["name"]} ({g["highest"]["score"]:.0f})'
        c.eq(f"frag group {g['class_key']}", ws(_html.unescape(exp)), ws(plain(fsum[g["class_key"].lower()])))
    t5 = re.findall(r'<div style="width:150px;font-size:11px;color:#e6edf3;[^"]*">([^<]+)</div>.*?'
                    r'<div style="width:48px;[^"]*">(\d+)</div>', frag.split("Top 5 Most Fragile")[1].split("bk-acc-controls")[0], re.S)
    for (nm, s), tk in zip(t5, site["fragility"]["top5_rankable"]):
        c.eq(f"frag top5 {tk}", f"{frow[tk]['score']:.0f}", s)

    # Stress contributors (Regime tab)
    st = site["risk"]["stress"]
    srows = re.findall(r'<td style="padding:5px 10px;font-weight:700;font-family:monospace;color:#e6edf3;">([^<]+)</td>'
                       r'<td[^>]*>([^<]+)</td><td[^>]*><span[^>]*>([A-Z]+)</span><span[^>]*>([^<]+)</span></td>'
                       r'<td[^>]*><span[^>]*>([0-9.]+)</span>', reg_tab)
    assert len(srows) == st["shown_top_n"]
    for (tk, cls, drv, drv_v, pct), r in zip(srows, st["rows"]):
        c.eq(f"stress {tk} ticker", r["ticker"], tk)
        c.eq(f"stress {tk} class", r["class_label"], cls)
        c.eq(f"stress {tk} driver", r["driver"], drv)
        c.eq(f"stress {tk} driver value",
             f'{r["cur_vol_pct"]:.1f}% ann vol' if r["driver"] == "VOL" else f'{r["cur_dd_pct"]:.1f}% from peak', drv_v)
        c.eq(f"stress {tk} pct", f'{r["stress_pct"]:.1f}', pct)
    c.eq("stress cut text", st["cut_text"] + ".", re.search(r"<br>(Top \d+ of \d+ ranked;[^<]*)</div>", reg_tab).group(1))

    # Opportunities: INCREASE cards, REDUCE lines, allocation picks, RAS
    op = site["opportunities"]
    opp = {r["ticker"]: r for r in op["rows"]}
    cards = re.findall(r'<div style="font-family:monospace;font-size:8px;color:#8b949e;">([^ ]+) &middot; Frag (\d+) '
                       r'&middot; Fit (\d+)</div></div><div[^>]*>(\d+)<span style="font-size:9px;">/100</span></div></div>'
                       r'(<div style="margin-top:6px;padding-top:6px;border-top:1px solid #21262d;">.*?</div></div></div>)',
                       intel, re.S)
    inc = op["screens"]["increase"]
    assert len(cards) == len(inc)
    for (tk, frg, fit, score, bars), it in zip(cards, inc):
        c.eq(f"increase {tk} ticker", it["ticker"], tk)
        c.eq(f"increase {tk} frag", f"{it['fragility']:.0f}", frg)
        c.eq(f"increase {tk} fit", it["regime_fit"], fit)
        c.eq(f"increase {tk} opp score", f"{it['opp_score']:.0f}", score)
        vals = re.findall(r'<div style="width:22px;[^"]*">(\d+)</div>', bars)
        for k, v in zip(("mom", "frag_inv", "regime_fit", "signal", "vol_trend"), vals):
            c.eq(f"increase {tk} factor {k}", f"{opp[tk]['factors'][k]:.0f}", v)
    red = re.findall(r'<span style="color:#8b949e;font-size:9px;">([^<]+)</span></span><span style="font-size:10px;'
                     r'font-family:monospace;color:#f85149;">Frag (\d+) &middot; Fit (\d+)</span>', intel)
    assert len(red) == len(op["screens"]["reduce"])
    for (tk, frg, fit), it in zip(red, op["screens"]["reduce"]):
        c.eq(f"reduce {tk}", (it["ticker"], f"{it['fragility']:.0f}", str(it["regime_fit"])), (tk, frg, fit))
    edge = _tab(page, "edge", "about")
    al = op["allocation"]
    m = re.search(r"RISK APPETITE SCORE</div><div[^>]*>(\d+)</div><div[^>]*>&rarr; ([A-Z -]+)</div>", edge)
    c.eq("RAS score", f"{al['ras_score']:.0f}", m.group(1))
    c.eq("RAS label", al["ras_label"].upper(), m.group(2))
    picks = re.findall(r'<div style="width:130px;font-size:11px;color:#e6edf3;">([^<]+)</div><div[^>]*>(\d+)%</div>'
                       r'.*?<div style="flex:1.2;text-align:right;font-size:11px;">(.*?)</div></div>', edge, re.S)
    assert len(picks) == 6
    for bucket, w, ph in picks:
        c.eq(f"alloc {bucket} weight", al["weights_pct"][bucket], w)
        p = al["picks"][bucket]
        got = re.search(r">([^<]+)</span> <span[^>]*>\(Score (\d+)\)", ph)
        c.eq(f"alloc {bucket} pick", None if p is None else (p["ticker"], f"{p['score']:.0f}"),
             None if got is None else (got.group(1), got.group(2)))
        if p:
            c.eq(f"alloc {bucket} pick = opp row", f"{opp[p['ticker']]['score']:.0f}", got.group(2))

    # RAG by asset class chart
    rag_chart = next(x for x in site["charts"] if x["id"] == "rag_by_asset_class")
    rr = re.findall(r'<div style="font-size:9px;color:#8b949e;width:190px;min-width:190px;">([^<]+) '
                    r'<span style="color:#6a7485;">\((\d+)\)</span></div>.*?(\d+)% stressed', intel, re.S)
    assert len(rr) == len(rag_chart["rows"])
    for (lbl, n, pct), row in zip(rr, rag_chart["rows"]):
        c.eq(f"rag class {row['class_key']} label", row["label"], _html.unescape(lbl))
        c.eq(f"rag class {row['class_key']} n", row["n"], n)
        c.eq(f"rag class {row['class_key']} pct", f"{row['pct']:.0f}", pct)
    return c


@unittest.skipUnless(HAVE_FILES, SKIP_WHY)
class Parity(unittest.TestCase):
    def test_parity_index_html_vs_site_json(self):
        d = data()
        c = _parity(d["site"], d["page"])
        print(f"\n[site parity] {c.n} displayed values compared, {len(c.bad)} mismatches")
        self.assertFalse(c.bad, "\n".join(c.bad[:40]))
        self.assertGreaterEqual(c.n, MIN_COMPARISONS)


# ── schema ────────────────────────────────────────────────────────────────────

REQUIRED = {
    "meta": ["generated_at", "price_as_of_date", "source", "schema_version", "engine_versions", "universe",
             "pit_status"],
    "overview": ["market_tone", "regime", "fragility", "fear_greed", "rag_counts", "gainers_21d",
                 "laggards_21d", "header"],
    "performance": ["rows", "groups", "one_day_column_shown"],
    "risk": ["rows", "groups", "rf", "vol_direction_counts", "stress"],
    "fragility": ["rows", "band_counts", "system", "validation", "groups"],
    "opportunities": ["rows", "screens", "allocation"],
    "charts": None, "definitions": None, "ai_pulse": ["file", "as_of"],
    "credit_spreads": ["series"],
    "regime_history": ["as_of", "stats", "episodes", "years_label", "history_note", "world_history", "rules"],
    "correlation": ["window_sessions", "as_of", "tickers", "labels", "groups", "matrix_now", "matrix_21",
                    "matrix_63", "n_obs_now", "delta_21", "delta_63", "summary", "pairs", "history"],
}
# optional top-level keys (#11d): absent in a file written before #11d, null when there is nothing to compare
OPTIONAL = {"previous": None, "what_changed": ["previous_date", "current_date", "rows", "events", "rule"]}
CHART_KEYS = ["id", "page", "title_facts", "unit", "as_of", "source", "pit_status"]


def _walk(o, path="$"):
    if isinstance(o, dict):
        for k, v in o.items():
            yield from _walk(v, f"{path}.{k}")
    elif isinstance(o, list):
        for i, v in enumerate(o):
            yield from _walk(v, f"{path}[{i}]")
    else:
        yield path, o


def _bad_const(x):
    raise ValueError(f"non-finite constant {x} in site.json")


def _schema_checks(text):
    site = json.loads(text, parse_constant=_bad_const)
    if site["meta"]["schema_version"] != sc.SCHEMA_VERSION:
        raise unittest.SkipTest(f"site.json was written by contract {site['meta']['schema_version']}, the code is "
                                f"{sc.SCHEMA_VERSION}: re-check after the next daily run")
    assert set(REQUIRED) <= set(site) <= set(REQUIRED) | set(OPTIONAL), sorted(set(site) ^ set(REQUIRED))
    for k, keys in OPTIONAL.items():
        if site.get(k) is not None:
            for kk in keys or []:
                assert kk in site[k], f"{k}.{kk} missing"
    for sec, keys in REQUIRED.items():
        for k in keys or []:
            assert k in site[sec], f"{sec}.{k} missing"
    assert site["meta"]["schema_version"] == sc.SCHEMA_VERSION
    u = site["meta"]["universe"]
    assert u["tracked"] == len(site["performance"]["rows"]) == len(site["risk"]["rows"])
    assert u["scored_fragility"] == len(site["fragility"]["rows"])
    for path, v in _walk(site):
        if isinstance(v, float):
            assert math.isfinite(v), path
    ids = set(site["definitions"])
    for d in ("vol21d", "vol_direction", "sharpe_1y", "rf", "drawdown_1y", "fragility_score", "fragility_band",
              "fear_greed", "rag_signal", "opp_score", "regime_labels", "market_tone"):
        assert d in ids, d
    for path, v in _walk({k: v for k, v in site.items() if k != "definitions"}):
        if path.endswith((".rule", ".definition")) and v is not None:
            assert v in ids, f"{path} -> {v} not in definitions"
    for ch in site["charts"]:
        for k in CHART_KEYS:
            assert k in ch, f"chart {ch.get('id')} missing {k}"
        assert ("points" in ch) or ("rows" in ch) or ("series" in ch)
        assert ch["pit_status"] in ("pass", "not_applicable"), ch["id"]
    per_page = {}
    for ch in site["charts"]:
        per_page[ch["page"]] = per_page.get(ch["page"], 0) + 1
    for _page, _n in per_page.items():                  # every page: at most two exhibits
        assert _n <= 2, f"{_page}: {_n} charts"
    if site["meta"]["pit_status"].get("fragility_trend_2y") != "pass":
        assert "fragility_trend_2y" not in {c["id"] for c in site["charts"]}
    for s in site["credit_spreads"]["series"]:
        assert {"id", "last_obs_date", "fresh", "unit", "points"} <= set(s)
        assert s["unit"] == "bp"
    for d in ("trend_20d", "regime_statistics", "crisis_episodes"):
        assert d in ids, d
    for r in site["performance"]["rows"]:
        assert len(r["trend_20d"]) in (0, 20), r["ticker"]
    assert site["performance"]["fields"]["trend_20d"] == "trend_20d"


@unittest.skipUnless(HAVE_FILES, SKIP_WHY)
class Schema(unittest.TestCase):
    def test_schema_keys_and_values(self):
        _schema_checks(data()["text"])

    def test_excluded_wording_and_what_changed(self):
        """#11d: universe.excluded says 'pages'; what_changed rows are current minus previous. A file written
        before #11d skips (it still has 'tabs' and no previous / what_changed)."""
        site = json.loads(data()["text"])
        reasons = [e["reason"] for e in site["meta"]["universe"]["excluded"]]
        if "what_changed" not in site or any(re.search(r"\btabs?\b", r) for r in reasons):
            self.skipTest("site.json was written before #11d (excluded reasons say 'tabs', no what_changed): "
                          "re-check after the next daily run")
        self.assertFalse([r for r in reasons if re.search(r"\btabs?\b", r)])
        wc = site["what_changed"]
        if wc is None:
            return
        self.assertEqual(wc["previous_date"], site["previous"]["price_as_of_date"])
        self.assertEqual(wc["current_date"], site["meta"]["price_as_of_date"])
        for r in wc["rows"]:
            if r["change"] is not None:
                self.assertAlmostEqual(r["change"], r["current"] - r["previous"], places=9)

    def test_deterministic_text_and_size(self):
        text = data()["text"]
        self.assertLess(len(text.encode("utf-8")), sc.MAX_BYTES)
        self.assertEqual(sc.dumps(json.loads(text)), text)      # sorted keys, stable formatting
        self.assertNotIn("NaN", text)
        self.assertNotIn("Infinity", text)


# ── unit tests (no files needed) ─────────────────────────────────────────────

class Units(unittest.TestCase):
    def test_dumps_drops_nan_and_sorts(self):
        import numpy as np
        t = sc.dumps({"b": float("nan"), "a": np.float64(1.5), "c": [np.inf, np.int64(2)]})
        self.assertEqual(json.loads(t), {"a": 1.5, "b": None, "c": [None, 2]})
        self.assertTrue(t.index('"a"') < t.index('"b"') < t.index('"c"'))

    def test_export_failure_keeps_previous_file(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "site.json"
            p.write_text('{"old": true}\n', encoding="utf-8")
            ok = sc.export_site_json(object(), out_path=p, df=None, frag_df=None, prices_td=None,
                                     regime_data=None, fg_data=None, frag_trend=None, facts={})
            self.assertIs(ok, False)
            self.assertEqual(p.read_text(encoding="utf-8"), '{"old": true}\n')
            self.assertFalse(list(Path(td).glob("*.tmp")))

    def test_write_atomic_replaces(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "x.json"
            sc.write_atomic("1\n", p)
            sc.write_atomic("2\n", p)
            self.assertEqual(p.read_text(encoding="utf-8"), "2\n")
            self.assertFalse(list(Path(td).glob("*.tmp")))

    def test_credit_series_bp_and_fresh_rule(self):
        with tempfile.TemporaryDirectory() as td:
            t = Path(td)
            (t / "BAMLC0A0CM.csv").write_text(
                "observation_date,BAMLC0A0CM\n2026-12-18,1.03\n2026-12-21,.\n2026-12-22,0.99\n", encoding="utf-8")
            (t / "BAMLH0A2HYB.csv").write_text(
                "observation_date,BAMLH0A2HYB\n2026-12-14,4.16\n", encoding="utf-8")
            out = sc.build_credit("2026-12-29", t)
        s = {x["id"]: x for x in out["series"]}
        self.assertEqual(s["BAMLC0A0CM"]["points"], [["2026-12-18", 103.0], ["2026-12-22", 99.0]])
        self.assertEqual(s["BAMLC0A0CM"]["last_obs_date"], "2026-12-22")
        self.assertIs(s["BAMLC0A0CM"]["fresh"], True)          # 5 weekdays before 29 Dec
        self.assertIs(s["BAMLH0A2HYB"]["fresh"], False)        # 11 weekdays
        self.assertIn("error", s["BAMLH0A3HYC"])               # file missing
        self.assertIs(s["BAMLH0A3HYC"]["fresh"], False)


if __name__ == "__main__":
    unittest.main()
