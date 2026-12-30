"""Tasks #12a / #12b / #12c-1 / #12c-2: tools/build_site.py (new site under docs/next/, decision D30).

Runs on tests/fixtures/site_min.json (synthetic numbers, same keys as docs/data/site.json), so it
needs no live file. When docs/data/site.json and docs/index.html exist, the live build is also
compared with the legacy page (Performance table cells, the key-number strip, and on Risk the
fragility table, the regime label and the stress contributors).

Run: python -m unittest tests.test_next_site -v
"""
import copy
import hashlib
import html
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from unittest import mock
from html.parser import HTMLParser

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tools"))
import build_site as bs  # noqa: E402
from next_charts import fmt_num  # noqa: E402

FIXTURE = os.path.join(ROOT, "tests", "fixtures", "site_min.json")
# NEXT_SITE_JSON may point at another site.json of the same run (e.g. a local preview); default the
# committed file. The live tests need the current contract (schema 1.1 adds trend_20d and
# regime_history): a site.json written by an older contract (before the next daily run) skips them.
LIVE_SITE = os.environ.get("NEXT_SITE_JSON") or os.path.join(ROOT, "docs", "data", "site.json")
sys.path.insert(0, os.path.join(ROOT, "tests"))
from legacy_page import LEGACY_SKIP, legacy_page_path  # noqa: E402
LIVE_HTML = legacy_page_path()          # #13: docs/legacy/index.html, or docs/index.html while it is still legacy
LIVE_MIN_SCHEMA = "1.1"


def _live_schema():
    try:
        with open(LIVE_SITE, encoding="utf-8") as fh:
            return json.load(fh)["meta"]["schema_version"]
    except (OSError, ValueError, KeyError):
        return None


HAVE_LIVE = (os.path.exists(LIVE_SITE) and LIVE_HTML is not None
             and (_live_schema() or "0") >= LIVE_MIN_SCHEMA)
NOTICE = "personal research, not investment advice, not for sale"
# compliance wording in _disclosure.html (legacy About text -> new site)
DISCLOSURE_WORDING = [("This dashboard is a personal", "These notes are a personal"),
                      ("Nothing on this dashboard constitutes", "Nothing on this site constitutes"),
                      # #14 (pre-share): item 6 heading and body reworded, approved by BK
                      ("6. Personal Use Only This dashboard is hosted publicly solely for technical convenience "
                       "(GitHub Pages). Any person accessing it does so",
                       "6. Your Own Responsibility This site is hosted publicly on GitHub Pages. Anyone who views "
                       "it does so"),
                      ("project . It is built and maintained", "project . They are built and maintained"),
                      # #14 (pre-share): item 1 "for private analytical use" reworded, approved by BK
                      ("by Bhavesh Kamdar for private analytical use. It is not a financial product, not a regulated "
                       "service, and is not offered",
                       "by Bhavesh Kamdar in a personal capacity and shared publicly for discussion among risk "
                       "professionals. They are not a financial product, not a regulated service, and are not "
                       "offered")]
# #14: site_src/content/about.json about_text, one entry per paragraph (Trust page, About and contact)
ABOUT_PARAS = [
    "Bhavesh Kamdar is a senior risk professional with 25 years of experience in global asset management, spent "
    "building risk frameworks across equities, fixed income, commodities, and alternatives.",
    "Holding both the Financial Risk Manager (FRM) designation and the Certificate in Quantitative Finance (CQF), "
    "Bhavesh combines deep quantitative expertise with practical investment risk management experience across "
    "equities, fixed income, commodities and alternatives.",
    "The BK Fragility Framework was born from a simple observation: traditional risk models measure volatility after "
    "it has arrived. Bhavesh built the framework to measure structural vulnerability as it builds, rather than after "
    "losses arrive.",
    "Investment philosophy: \u201cRisk is not something to be avoided \u2014 it is something to be understood, measured "
    "and navigated. After 25 years managing risk across global asset management firms, I have seen every market "
    "cycle, every crisis and every recovery. The pattern is always the same: fragility builds slowly, then breaks "
    "suddenly.\u201d"]
# #13: docs/ai.html as of Part G (one note for four unavailable manual sections), LF line endings
AI_HTML_SHA256 = "421751fafd507f3eba9ba8c0a3f4de8f42bdc81d5e50ad53d6a8ca8be1056400"
# #14: items 1 and 6 of _disclosure.html, exact markup (every built page carries the disclosure)
DISCLOSURE_ITEM1 = ("<h3>1. Nature of This Tool</h3>\n<p>These notes are a <strong>personal, non-commercial research "
                    "project</strong>. They are built and maintained by Bhavesh Kamdar in a personal capacity and "
                    "shared publicly for discussion among risk professionals. They are not a financial product, not "
                    "a regulated service, and are not offered commercially to any third party.</p>")
DISCLOSURE_ITEM6 = ("<h3>6. Your Own Responsibility</h3>\n<p>This site is hosted publicly on GitHub Pages. Anyone who "
                    "views it does so for their own information and takes sole responsibility for any use they make "
                    "of the content.</p>")
OLD_C2 = "It is not a financial product, not a regulated service, and is not offered commercially to any third party."
NEW_C2 = ("They are not a financial product, not a regulated service, and are not offered commercially to any "
          "third party.")
BROWSERS = [os.environ.get("BROWSER_BIN", ""),
            r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
            r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
            r"C:\Program Files\Google\Chrome\Application\chrome.exe",
            "/usr/bin/google-chrome", "/usr/bin/chromium", "/usr/bin/chromium-browser"]
BROWSER = next((b for b in BROWSERS if b and os.path.isfile(b)), None)
MINUS = "\u2212"
SHAPES = {"RED": "\u25a0", "AMBER": "\u25b2", "GREEN": "\u25cf"}
JUDGEMENT = ["strong", "weak", "weakness", "concerning", "worrying", "healthy", "bullish", "bearish",
             "elevated risk of", "alarming", "robust", "solid", "poor", "dangerous", "risky", "attractive",
             "cheap", "expensive", "overbought", "oversold", "worse", "better", "good", "bad", "surge",
             "surged", "plunge", "plunged", "soar", "soared", "crash", "rally", "slump", "tumble", "tumbled",
             "worrisome", "favourable", "unfavourable", "encouraging", "disappointing"]


def load(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def build_into(site, out=None, **kw):
    """Build from a dict (written to a temp file); returns the output dir."""
    d = tempfile.mkdtemp(prefix="nextsite-")
    sp = os.path.join(d, "site.json")
    with open(sp, "w", encoding="utf-8") as f:
        json.dump(site, f)
    out = out or os.path.join(d, "next")
    bs.build(sp, out, **kw)
    return out


def tree(out):
    res = {}
    for base, _, files in os.walk(out):
        for fn in files:
            full = os.path.join(base, fn)
            with open(full, "rb") as f:
                res[os.path.relpath(full, out).replace(os.sep, "/")] = f.read()
    return res


def page(out, rel_path):
    with open(os.path.join(out, *rel_path.split("/")), encoding="utf-8") as f:
        return f.read()


class Text(HTMLParser):
    """Visible text outside <script>, <style>, <head> and <details>."""
    SKIP = {"script", "style", "head", "details"}

    def __init__(self):
        super().__init__()
        self.depth = 0
        self.parts = []

    def handle_starttag(self, tag, attrs):
        if tag in self.SKIP:
            self.depth += 1

    def handle_endtag(self, tag):
        if tag in self.SKIP:
            self.depth -= 1

    def handle_data(self, data):
        if self.depth == 0 and data.strip():
            self.parts.append(data.strip())


def visible_text(doc):
    p = Text()
    p.feed(doc)
    return " ".join(p.parts)


def site_strings(o):
    """Every string value in site.json (the site data)."""
    if isinstance(o, dict):
        for v in o.values():
            yield from site_strings(v)
    elif isinstance(o, list):
        for v in o:
            yield from site_strings(v)
    elif isinstance(o, str):
        yield o


def all_text(doc):
    """Every text node, <details> included, tags removed and entities decoded."""
    doc = re.sub(r"<(script|style)\b.*?</\1>", " ", doc, flags=re.S)
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", doc)))


def no_dashboard_outside_data(test, out, site):
    data = sorted(set(site_strings(site)), key=len, reverse=True)
    for rel_path in tree(out):
        if not rel_path.endswith(".html"):
            continue
        doc = page(out, rel_path)
        text = all_text(doc)
        for v in data:
            if "dashboard" in v.lower():
                text = text.replace(re.sub(r"\s+", " ", v), " ")
        test.assertNotIn("dashboard", text.lower(), rel_path)
        test.assertNotIn("dashboard", re.sub(r"<[^>]+>", "", doc.split("<body>")[0]).lower(), rel_path)
        test.assertIn(f'<p class="notice">{NOTICE.capitalize()}.</p>', doc, rel_path)
        test.assertIn(NOTICE, text.lower(), rel_path)


def strip_items(doc):
    """{key: (value text, sub text)}; tags inside the value (signal pills) are dropped."""
    out = {}
    for key, body in re.findall(r'<li data-key="(\w+)"><span class="k">.*?</span>(.*?)</li>', doc):
        sub = re.search(r'<span class="s">(.*?)</span>', body)
        v = body[:sub.start()] if sub else body
        v = re.sub(r"\s+", " ", html.unescape(re.sub(r"<a .*?</a>|<[^>]+>", " ", v))).strip()
        out[key] = (v, html.unescape(sub.group(1)) if sub else "")
    return out


def perf_cells(doc):
    """{ticker: {col: text}} from the built Performance table."""
    out = {}
    for tk, body in re.findall(r'<tr data-ticker="([^"]+)">(.*?)</tr>', doc, re.S):
        cells = {c: html.unescape(t) for c, t in re.findall(r'<td class="n[^"]*" data-col="(\w+)" data-v="[^"]*">(.*?)</td>', body)}
        sig = re.search(r'<td class="sig" data-col="signal"[^>]*><span class="pill tone-\w+"><span aria-hidden="true">(.)</span> (\w+)</span></td>', body)
        cells["signal"] = (sig.group(1), sig.group(2)) if sig else None
        out[html.unescape(tk)] = cells
    return out


def svg_texts(doc):
    return [html.unescape(t) for t in re.findall(r"<text [^>]*>(.*?)</text>", doc)]


def titles(doc):
    return [html.unescape(t) for t in re.findall(r'<h2 class="title" id="[^"]*">(.*?)</h2>', doc)]


def exp_pct(v, dp=2):
    return "n/a" if v is None else fmt_num(v, dp, signed=True) + "%"


def exp_bp(v):
    return "n/a" if v is None else fmt_num(v, 0, signed=True) + " bp"


# ---- expected titles, written independently of build_site -------------------------------------

def tc(label):
    """Title form, written independently of build_site.class_title: each all-letter word of three or
    more letters capitalised; US / FX / EM and words with other characters kept."""
    return " ".join(w if len(w) <= 2 or not w.isalpha() else w.capitalize() for w in label.split(" "))


def expected_titles(site):
    ch = {c["id"]: c for c in site["charts"]}
    rag = ch["rag_by_asset_class"]
    rows = rag["rows"]
    lo = min(rows, key=lambda r: (r["pct"], rows.index(r)))
    hi = max(rows, key=lambda r: (r["pct"], -rows.index(r)))
    t_rag = (f"{rag['title_facts']['n_stressed']} of {rag['title_facts']['n_instruments']} instruments carry an "
             f"AMBER or RED signal; by class the share runs from {fmt_num(lo['pct'], 0)}% ({tc(lo['label'])}) to "
             f"{fmt_num(hi['pct'], 0)}% ({tc(hi['label'])})")
    gl = ch["gainers_laggards_21d"]
    g = sorted([r for r in gl["rows"] if r["side"] == "gain"], key=lambda r: r["ret_21d_pct"])
    d = sorted([r for r in gl["rows"] if r["side"] != "gain"], key=lambda r: -r["ret_21d_pct"])
    s = lambda r: fmt_num(r["ret_21d_pct"], 2, signed=True) + "%"  # noqa: E731
    t_gl = (f"Over {gl['title_facts']['window_sessions']} trading days the five largest gains run from "
            f"{s(g[0])} ({g[0]['name']}) to {s(g[-1])} ({g[-1]['name']}); the five largest declines from "
            f"{s(d[0])} ({d[0]['name']}) to {s(d[-1])} ({d[-1]['name']})")
    fg = ch["fear_greed_components"]
    c = sorted(fg["rows"], key=lambda r: r["score"])
    t_fg = (f"Fear and Greed composite is {fmt_num(fg['title_facts']['score'], 1)} ({fg['title_facts']['label']}); "
            f"the seven components run from {fmt_num(c[0]['score'], 1)} ({c[0]['name']}) to "
            f"{fmt_num(c[-1]['score'], 1)} ({c[-1]['name']})")
    return t_rag, t_gl, t_fg


class FixtureBuild(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.site = load(FIXTURE)
        cls.out = build_into(cls.site)
        cls.ov = page(cls.out, "index.html")
        cls.pf = page(cls.out, "performance/index.html")

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(os.path.dirname(cls.out), ignore_errors=True)

    def test_files_and_byte_identical(self):
        files = tree(self.out)
        for p in ["index.html", "performance/index.html", "risk/index.html", "opportunities/index.html",
                  "ai-pulse/index.html", "trust/index.html", "assets/tokens.css", "assets/site.css",
                  "assets/site.js", "README.txt"]:
            self.assertIn(p, files)
        again = build_into(self.site)
        self.assertEqual(tree(again), files)
        bs.build(FIXTURE, again)                       # rebuild over an existing output
        self.assertEqual(tree(again), files)
        shutil.rmtree(os.path.dirname(again))
        with open(os.path.join(ROOT, "site_src", "static", "tokens.css"), "rb") as f:
            self.assertEqual(files["assets/tokens.css"], f.read().replace(b"\r\n", b"\n"))
        self.assertIn(b"Generated by tools/build_site.py", files["README.txt"])

    def test_unknown_keys_ignored(self):
        s = copy.deepcopy(self.site)
        s["zz_future"] = {"x": 1}
        s["meta"]["zz_extra"] = [1, 2]
        s["charts"].append({"id": "zz_chart", "page": "risk"})
        out = build_into(s)
        self.assertEqual(tree(out), tree(self.out))
        shutil.rmtree(os.path.dirname(out))

    def test_no_wall_clock_generated_time_from_meta(self):
        for p in ("index.html", "performance/index.html", "trust/index.html"):
            self.assertIn("Generated 2026-01-06 06:31 SGT.", page(self.out, p))
        src = open(os.path.join(ROOT, "tools", "build_site.py"), encoding="utf-8").read()
        for bad in ("datetime.now", "datetime.utcnow", "date.today", "time.time(", "localtime"):
            self.assertNotIn(bad, src)

    def test_no_python_number_formatting_in_build(self):
        src = open(os.path.join(ROOT, "tools", "build_site.py"), encoding="utf-8").read()
        code = re.sub(r'"""(.*?)"""', "", src, flags=re.S)
        self.assertIsNone(re.search(r"\bround\(|\.format\(|\bformat\(|\{[^{}]*:[+ ]?[,0-9]*\.?\d*[dfe%]\}|%\.\d+f", code))
        for name in ("base.html", "overview.html", "performance.html", "stub.html", "risk.html",
                     "opportunities.html", "_macros.html", "trust.html", "ai-pulse.html", "_defentry.html"):
            t = open(os.path.join(ROOT, "site_src", "templates", name), encoding="utf-8").read()
            self.assertIsNone(re.search(r"\|\s*(round|format)|\bformat\(|%\.\d", t), name)

    def test_parity_fixture(self):
        n = 0
        site = self.site
        ov = site["overview"]
        st = strip_items(self.ov)
        checks = [
            (st["price_date"][0], site["meta"]["price_as_of_date"]),
            (st["market_tone"][0], ov["market_tone"]["label"]),
            (st["regime"][0], ov["regime"]["label"]),
            (st["regime"][1].split()[0], fmt_num(ov["regime"]["days_in_regime"], 0)),
            (st["fragility"][0], fmt_num(ov["fragility"]["system_score"], 0)),
            (st["fragility"][1].split(",")[0], ov["fragility"]["band"]),
            (st["fear_greed"][0], fmt_num(ov["fear_greed"]["score"], 0)),
            (st["fear_greed"][1].split(",")[0], ov["fear_greed"]["label"]),
            (st["rag"][0], " ".join(f"{SHAPES[k.upper()]} {k.upper()} {fmt_num(ov['rag_counts'][k], 0)}"
                                    for k in ("red", "amber", "green"))),
            (st["rag"][1], f"of {fmt_num(ov['rag_counts']['total'], 0)} instruments"),
        ]
        for got, exp in checks:
            self.assertEqual(got, exp)
            n += 1
        texts = svg_texts(self.ov)
        rag = next(c for c in site["charts"] if c["id"] == "rag_by_asset_class")
        for r in rag["rows"]:
            self.assertIn(f"{fmt_num(r['pct'], 0)}% ({fmt_num(r['n_stressed'], 0)})", texts)
            self.assertIn(tc(r["label"]), texts)
            n += 2
        fg = next(c for c in site["charts"] if c["id"] == "fear_greed_components")
        for r in fg["rows"]:
            self.assertIn(fmt_num(r["score"], 1), texts)
            n += 1
        cells = perf_cells(self.pf)
        cols = ["1D", "1W", "1M", "3M", "YTD"]
        for r in site["performance"]["rows"]:
            row = cells[r["ticker"]]
            for col in cols:
                cell = r["returns"][col]
                exp = exp_bp(cell["value"]) if cell["unit"] == "bp" else exp_pct(cell["value"])
                self.assertEqual(row[col], exp, (r["ticker"], col))
                n += 1
            self.assertEqual(row["signal"][1], r["rag"])
            n += 1
        ptexts = svg_texts(self.pf)
        gl = next(c for c in site["charts"] if c["id"] == "gainers_laggards_21d")
        for r in gl["rows"]:
            self.assertIn(fmt_num(r["ret_21d_pct"], 2, signed=True) + "%", ptexts)
            n += 1
        for g in site["performance"]["groups"]:
            if g["best"]:
                for side, w in (("best", "Best"), ("worst", "Worst")):
                    e = g[side]
                    v = exp_bp(e["value"]) if e["unit"] == "bp" else exp_pct(e["value"], 1)
                    self.assertIn(html.escape(f"{w} 1M: {e['name']} {v}", quote=False), self.pf)
                    n += 1
        self.assertGreaterEqual(n, 80)
        FixtureBuild.n_parity = n

    def test_rounding_rule_in_cells(self):
        cells = perf_cells(self.pf)
        self.assertEqual(cells["T01"]["1D"], "+13.86%")       # 13.855 half up
        self.assertEqual(cells["T02"]["1D"], MINUS + "0.01%")  # -0.005 half up (away from zero)
        self.assertEqual(cells["T03"]["1D"], "+2.68%")         # 2.675
        self.assertEqual(cells["T03"]["1M"], "n/a")            # missing cell
        self.assertEqual(cells["T05"]["1D"], MINUS + "7.00%")
        self.assertEqual(cells["T06"]["1D"], "0.00%")
        self.assertNotIn("-7.00%", self.pf)

    def test_titles(self):
        exp = expected_titles(self.site)
        self.assertEqual(titles(self.ov), [exp[0], exp[2]])
        self.assertEqual(titles(self.pf), [exp[1]])
        self.assertIn(MINUS, exp[1])

    def test_no_judgement_words(self):
        data = sorted(set(site_strings(self.site)), key=len, reverse=True)
        for p in ("index.html", "performance/index.html", "risk/index.html", "opportunities/index.html",
                  "trust/index.html"):
            text = visible_text(page(self.out, p))
            if p.startswith("trust"):       # the registry prints site.json text verbatim; judge only ours
                for v in data:
                    text = text.replace(html.escape(v, quote=False), " ").replace(v, " ")
            text = text.lower()
            for w in JUDGEMENT:
                self.assertIsNone(re.search(rf"\b{re.escape(w)}\b", text), (p, w))

    def test_exhibits_noindex_links(self):
        for rel_path in tree(self.out):
            if not rel_path.endswith(".html"):
                continue
            doc = page(self.out, rel_path)
            self.assertLessEqual(doc.count('<figure class="exhibit"'), 2, rel_path)
            self.assertIn('<meta name="robots" content="noindex">', doc, rel_path)
            hrefs = re.findall(r'(?:href|src)="([^"]+)"', doc)
            main_nav = doc[doc.index('<nav aria-label="Main">'):]
            nav = re.findall(r'<li><a href="([^"]+)"', main_nav[:main_nav.index("</nav>")])
            self.assertEqual(len(nav), 6, rel_path)
            self.assertEqual(doc.count('aria-current="page"'), 1, rel_path)
            for h in hrefs:
                if h.startswith(("http://", "https://", "#")):
                    continue
                self.assertFalse(h.startswith("/"), (rel_path, h))
                h = h.split("#")[0]
                if rel_path == "ai-pulse/index.html" and h == "../../ai.html":
                    continue          # docs/ai.html, outside the build root (TrustAndWrapper tests it)
                target = os.path.normpath(os.path.join(self.out, os.path.dirname(rel_path), h))
                self.assertTrue(os.path.isfile(target), (rel_path, h))
                self.assertTrue(target.startswith(os.path.normpath(self.out)), (rel_path, h))
        self.assertIn('href="../assets/tokens.css"', page(self.out, "performance/index.html"))
        self.assertIn('href="assets/tokens.css"', page(self.out, "index.html"))
        self.assertIn('href="../performance/index.html"', page(self.out, "risk/index.html"))

    def test_definitions_under_strip(self):
        st = re.findall(r'<li data-key="(\w+)">.*?</li>', self.ov)
        self.assertEqual(st, ["price_date", "market_tone", "regime", "fragility", "fear_greed", "rag"])
        links = re.findall(r'href="#def-(\w+)">definition</a>', self.ov)
        self.assertEqual(links, ["market_tone", "regime_labels", "fragility_system", "fear_greed", "rag_signal"])
        det = self.ov[self.ov.index('<details class="defs"'):]
        det = det[:det.index("</details>")]
        for d in links:
            self.assertIn(f'id="def-{d}"', det)
            self.assertIn(self.site["definitions"][d]["formula"], html.unescape(det))
        self.assertNotIn("SITE_SCHEMA", self.ov)

    def test_pages_and_layout(self):
        for p in ("ai-pulse", "trust"):
            doc = page(self.out, f"{p}/index.html")
            self.assertNotIn("Not built yet", doc)
            self.assertNotIn("<figure", doc)
        for p in ("risk", "opportunities"):
            self.assertNotIn("Not built yet", page(self.out, f"{p}/index.html"))
        for p in ("index.html", "performance/index.html", "risk/index.html", "opportunities/index.html",
                  "ai-pulse/index.html", "trust/index.html"):
            doc = page(self.out, p)
            self.assertIn('<a class="skip" href="#main">', doc)
            self.assertIn('<main id="main"', doc)
            self.assertEqual(doc.count("fonts.googleapis.com"), 1)
            self.assertIn("Personal research, not investment advice, not for sale.", doc)
            self.assertIn("24 tracked, 10 scored.", doc)
            self.assertIn('data-mode="system"', doc)
            self.assertIn('class="wordmark"', doc)
            self.assertNotIn("not distributed, marketed, or promoted", doc)
            self.assertIn("personal, non-commercial research project", doc)
        css = open(os.path.join(ROOT, "site_src", "static", "site.css"), encoding="utf-8").read()
        self.assertIn("prefers-reduced-motion", css)
        self.assertIn("@media print", css)
        self.assertIn(":focus-visible", css)
        self.assertRegex(css, r"\.table-wrap\s*\{[^}]*overflow-x:\s*auto")
        self.assertRegex(css, r"\.column\s*\{\s*padding:\s*0 16px")
        self.assertIsNone(re.search(r"#[0-9a-fA-F]{3,8}\b", css))

    def test_no_dashboard_word_and_notice(self):
        no_dashboard_outside_data(self, self.out, self.site)
        for a, b in DISCLOSURE_WORDING:
            self.assertIn(b, all_text(self.ov))
            self.assertNotIn(a, all_text(self.ov))

    def test_narrow_chart_container_css(self):
        css = open(os.path.join(ROOT, "site_src", "static", "site.css"), encoding="utf-8").read()
        self.assertRegex(css, r"\.exhibit \.chart\s*\{\s*overflow-x:\s*auto;\s*\}")
        self.assertRegex(css, r"@media \(max-width: 699px\)\s*\{\s*\.exhibit \.chart svg\s*\{\s*min-width:\s*760px;")
        # smallest chart text drawn at 760 px for the 860-wide viewBox stays >= 8 px
        for doc in (self.ov, self.pf, page(self.out, "risk/index.html")):
            sizes = [float(x) for x in re.findall(r'<text [^>]*font-size="([0-9.]+)"', doc)]
            self.assertTrue(sizes)
            self.assertGreaterEqual(min(sizes) * 760 / 860, 8.0)

    def test_font_mode_system(self):
        out = build_into(self.site, font_mode="system")
        for p in ("index.html", "performance/index.html"):
            self.assertNotIn("fonts.googleapis.com", page(out, p))
        shutil.rmtree(os.path.dirname(out))
        with self.assertRaises(bs.BuildError):
            bs.render(self.site, "cdn")

    def test_performance_table(self):
        doc = self.pf
        self.assertEqual(re.findall(r'<th scope="col" aria-sort="none"><button[^>]*>([^<]+)</button>', doc),
                         ["Instrument", "1D", "1W", "1M", "3M", "YTD", "Signal"])
        self.assertEqual(doc.count('<th scope="row"'), len(self.site["performance"]["rows"]))
        self.assertEqual(doc.count('aria-expanded="true"'), len(self.site["performance"]["groups"]))
        self.assertIsNone(re.search(r"<tbody[^>]*\shidden", doc))          # every group open without scripts
        self.assertEqual(re.findall(r'<div class="grp-ctl"[^>]*\shidden>', doc).__len__(), 1)
        cells = perf_cells(doc)
        shapes = {"RED": "\u25a0", "AMBER": "\u25b2", "GREEN": "\u25cf"}
        for r in self.site["performance"]["rows"]:
            self.assertEqual(cells[r["ticker"]]["signal"], (shapes[r["rag"]], r["rag"]))
        fx = re.search(r'<tr class="gh" data-class="FX">.*?</tr>', doc, re.S).group(0)
        self.assertNotIn("Best", fx)
        self.assertIn("Mixed quote conventions", fx)
        self.assertIn('<span class="qd">BBB per USD</span>', doc)
        self.assertIn("10Y Test Yield †", doc)
        self.assertIn("Test Vol Index †", doc)
        self.assertIn("† Change in an index or yield level", doc)
        self.assertIn("S&amp;P Aerospace &amp; Defence &lt;test&gt;", doc)
        rates = re.search(r'<tr class="gh" data-class="RATES">.*?</tr>', doc, re.S).group(0)
        self.assertRegex(rates, r"Best 1M: .* bp")
        # 1D column dropped when not shown
        s = copy.deepcopy(self.site)
        s["performance"]["one_day_column_shown"] = False
        out = build_into(s)
        doc2 = page(out, "performance/index.html")
        self.assertNotIn('data-col="1D"', doc2)
        self.assertNotIn(">1D</button>", doc2)
        shutil.rmtree(os.path.dirname(out))

    def test_charts_found_by_id_not_page(self):
        fg = next(c for c in self.site["charts"] if c["id"] == "fear_greed_components")
        self.assertEqual(fg["page"], "risk")
        self.assertIn('aria-labelledby="ex-fear_greed_components"', self.ov)
        self.assertNotIn("fear_greed_components", page(self.out, "risk/index.html"))

    def test_staleness_banner(self):
        self.assertNotIn('data-key="stale"', self.ov)
        s = copy.deepcopy(self.site)
        s["meta"]["price_as_of_date"] = "2026-01-02"
        out = build_into(s)
        for p in ("index.html", "performance/index.html", "trust/index.html"):
            doc = page(out, p)
            self.assertIn('data-key="stale"', doc)
            self.assertIn("Prices are as of 2026-01-02; the last completed NYSE session is 2026-01-05.", doc)
        shutil.rmtree(os.path.dirname(out))


class MissingKey(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.mkdtemp(prefix="nextsite-")
        self.out = os.path.join(self.d, "next")
        bs.build(FIXTURE, self.out)
        self.before = {p: hashlib.sha256(b).hexdigest() for p, b in tree(self.out).items()}

    def tearDown(self):
        shutil.rmtree(self.d)

    def _broken(self, mutate):
        s = load(FIXTURE)
        mutate(s)
        p = os.path.join(self.d, "broken.json")
        with open(p, "w", encoding="utf-8") as f:
            json.dump(s, f)
        return p

    def _assert_unchanged(self):
        after = {p: hashlib.sha256(b).hexdigest() for p, b in tree(self.out).items()}
        self.assertEqual(after, self.before)
        self.assertEqual(sorted(os.listdir(self.d)), ["broken.json", "next"])   # no temp dirs left

    def test_missing_meta_key(self):
        p = self._broken(lambda s: s["meta"].pop("price_as_of_date"))
        with self.assertRaises(bs.BuildError) as cm:
            bs.build(p, self.out)
        self.assertEqual(str(cm.exception), "site.json: missing required key 'meta.price_as_of_date'")
        self._assert_unchanged()
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = bs.main(["--site", p, "--out", self.out])
        self.assertEqual(rc, 1)
        self.assertIn("[build_site] ERROR site.json: missing required key 'meta.price_as_of_date'", buf.getvalue())
        self.assertIn("left unchanged", buf.getvalue())
        self._assert_unchanged()

    def test_missing_chart_and_nested(self):
        p = self._broken(lambda s: s.__setitem__("charts", [c for c in s["charts"] if c["id"] != "rag_by_asset_class"]))
        with self.assertRaises(bs.BuildError) as cm:
            bs.build(p, self.out)
        self.assertIn("missing required key 'charts[id=rag_by_asset_class]'", str(cm.exception))
        p = self._broken(lambda s: s["overview"]["regime"].pop("days_in_regime"))
        with self.assertRaises(bs.BuildError) as cm:
            bs.build(p, self.out)
        self.assertIn("'overview.regime.days_in_regime'", str(cm.exception))
        p = self._broken(lambda s: s["performance"]["rows"][0]["returns"].pop("1M"))
        with self.assertRaises(bs.BuildError) as cm:
            bs.build(p, self.out)
        self.assertIn("returns.1M", str(cm.exception))
        self._assert_unchanged()


class Contrast(unittest.TestCase):
    @staticmethod
    def lum(hexv):
        rgb = [int(hexv[i:i + 2], 16) / 255 for i in (1, 3, 5)]
        lin = [c / 12.92 if c <= 0.04045 else ((c + 0.055) / 1.055) ** 2.4 for c in rgb]
        return 0.2126 * lin[0] + 0.7152 * lin[1] + 0.0722 * lin[2]

    def ratio(self, a, b):
        la, lb = sorted((self.lum(a), self.lum(b)), reverse=True)
        return (la + 0.05) / (lb + 0.05)

    def test_aa_pairs_both_themes(self):
        css = open(os.path.join(ROOT, "site_src", "static", "tokens.css"), encoding="utf-8").read()
        css = re.sub(r"/\*.*?\*/", "", css, flags=re.S)
        light = dict(re.findall(r"(--[\w-]+):\s*(#[0-9a-fA-F]{6});", re.search(r"(?m)^:root\s*\{(.*?)\}", css, re.S).group(1)))
        dark = dict(re.findall(r"(--[\w-]+):\s*(#[0-9a-fA-F]{6});",
                               re.search(r':root\[data-theme="dark"\]\s*\{(.*?)\}', css, re.S).group(1)))
        for name, pal in (("light", light), ("dark", dark)):
            for fg in ("--ink", "--muted", "--accent"):
                r = self.ratio(pal[fg], pal["--paper"])
                self.assertGreaterEqual(r, 4.5, (name, fg, r))
            # 12b semantic tokens: text on its soft background, on paper and on the table tints
            for t in ("good", "caution", "bad"):
                for bg in (f"--{t}-soft", "--paper", "--tint", "--tint2"):
                    r = self.ratio(pal[f"--{t}"], pal[bg])
                    self.assertGreaterEqual(r, 4.5, (name, t, bg, r))
                self.assertNotEqual(pal[f"--{t}"].lower(), pal["--accent"].lower())
            self.assertGreaterEqual(self.ratio(pal["--ink"], pal["--caution-soft"]), 4.5, name)   # WATCH pill
        # system dark uses the same values as the forced dark theme
        sysd = dict(re.findall(r"(--[\w-]+):\s*(#[0-9a-fA-F]{6});",
                               re.search(r':root:not\(\[data-theme="light"\]\)\s*\{(.*?)\}', css, re.S).group(1)))
        self.assertEqual(sysd, dark)
        self.assertGreater(self.ratio("#000000", "#ffffff"), 20.9)


@unittest.skipUnless(HAVE_LIVE, "docs/data/site.json (schema 1.1) or the legacy page not present: " + LEGACY_SKIP)
class LegacyParity(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.site = load(LIVE_SITE)
        cls.out = build_into(cls.site)
        with open(LIVE_HTML, encoding="utf-8") as f:
            cls.legacy = f.read()

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(os.path.dirname(cls.out), ignore_errors=True)

    @staticmethod
    def _half_case(v, dp):
        x = abs(v) * 10 ** dp
        return abs(x - int(x) - 0.5) < 1e-6

    def test_performance_cells_equal_legacy(self):
        lg = self.legacy
        a = lg.index("<div id='t-perf' class='tab")
        b = lg.index("<div id='t-risk' class='tab", a)
        show1d = self.site["performance"]["one_day_column_shown"]
        cols = (["1D"] if show1d else []) + ["1W", "1M", "3M", "YTD"]
        new = perf_cells(page(self.out, "performance/index.html"))
        rows = {r["ticker"]: r for r in self.site["performance"]["rows"]}
        equal, bad, zero_sign = 0, [], []
        for tr in re.findall(r'<tr class="bk-accordion-body">(.*?)</tr>', lg[a:b], re.S):
            tds = re.findall(r"<td([^>]*)>(.*?)</td>", tr, re.S)
            tk = html.unescape(re.sub(r"<[^>]+>", "", tds[1][1])).strip()
            for i, col in enumerate(cols):
                old = html.unescape(tds[4 + i][1]).strip()
                got = new[tk][col].replace(MINUS, "-")
                if old in ("\u2014", "-") and got == "n/a":
                    equal += 1
                elif old.startswith("-") and old.lstrip("-") == got and not any(ch in got for ch in "123456789"):
                    zero_sign.append((tk, col, old, got))   # legacy "-0.00%"; fmt_num shows zero unsigned
                elif old == got:
                    equal += 1
                else:
                    cell = rows[tk]["returns"][col]
                    dp = 0 if cell["unit"] == "bp" else 2
                    if not self._half_case(cell["value"], dp):
                        bad.append((tk, col, old, got))
            sig = html.unescape(re.sub(r"<[^>]+>", "", tds[-1][1])).replace("\u25cf", "").strip()
            self.assertEqual(new[tk]["signal"][1], sig, tk)
            equal += 1
        self.assertEqual(bad, [])
        self.assertGreaterEqual(equal, 60)
        self.assertLessEqual(len(zero_sign), 5, zero_sign)
        LegacyParity.n_cells = equal
        LegacyParity.zero_sign = zero_sign

    def test_strip_equals_legacy_header(self):
        lg = self.legacy
        st = strip_items(page(self.out, "index.html"))
        intel = lg[lg.index("<div id='t-intel' class='tab"):lg.index("<div id='t-perf' class='tab")]
        reg_tab = lg[lg.index("<div id='t-regime' class='tab"):lg.index("<div id='t-edge' class='tab")]
        checks = [
            (st["price_date"][0], re.search(r"Price date: ([0-9-]+)", lg).group(1)),
            (st["market_tone"][0], re.search(r'title="RISK-ON gate[^"]*">([A-Z-]+)</div>', lg).group(1)),
            (st["regime"][0].upper(),
             re.search(r'<div class="lbl">REGIME</div><div class="pill"[^>]*>([^<]+)</div>', intel).group(1)),
            (st["regime"][1].split()[0], re.search(r"DAYS IN REGIME</div><div[^>]*>(\d+)</div>", reg_tab).group(1)),
        ]
        m = re.search(r'<div class="lbl">FRAGILITY</div><div[^>]*>(\d+)</div><div[^>]*>([A-Z]+)</div>', intel)
        checks += [(st["fragility"][0], m.group(1)), (st["fragility"][1].split(",")[0], m.group(2))]
        m = re.search(r'FEAR &amp; GREED</div><div[^>]*>(\d+)</div><div[^>]*>([^<]+)</div>', intel)
        checks += [(st["fear_greed"][0], m.group(1)), (st["fear_greed"][1].split(",")[0], m.group(2))]
        rag = [re.search(rf'<div class="rn"[^>]*>(\d+)</div><div class="rl">{k}</div>', lg).group(1)
               for k in ("RED", "AMBER", "GREEN", "TOTAL")]
        checks += [(re.findall(r"\d+", st["rag"][0]), rag[:3]), (st["rag"][1], f"of {rag[3]} instruments")]
        for got, exp in checks:
            self.assertEqual(got, exp)
        LegacyParity.n_strip = len(checks)

    def test_titles_and_words_live(self):
        exp = expected_titles(self.site)
        self.assertEqual(titles(page(self.out, "index.html")), [exp[0], exp[2]])
        self.assertEqual(titles(page(self.out, "performance/index.html")), [exp[1]])
        for p in ("index.html", "performance/index.html"):
            text = visible_text(page(self.out, p)).lower()
            for w in JUDGEMENT:
                self.assertIsNone(re.search(rf"\b{re.escape(w)}\b", text), (p, w))

    def test_disclosure_matches_legacy_minus_phrase(self):
        lg = self.legacy
        a = lg.index("1. Nature of This Tool")
        b = lg.index("Open Questions", a)
        legacy = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", lg[a:b]))).strip()
        doc = page(self.out, "index.html")
        mine = doc[doc.index('<div class="disclosure">'):]
        mine = mine[:mine.index("</div>")]
        mine = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", mine))).strip()
        removed = "It is not distributed, marketed, or promoted to any audience. "
        self.assertIn(removed, legacy)
        expected = legacy.replace(removed, "")
        for a, b in DISCLOSURE_WORDING:
            self.assertIn(a, expected)
            expected = expected.replace(a, b)
        self.assertEqual(mine, expected)

    def test_no_dashboard_word_live(self):
        no_dashboard_outside_data(self, self.out, self.site)



# ---- 12b: Risk and Opportunities ---------------------------------------------------------------

# The definition the RAG legend (build_site.RAG_LEGEND) restates. If the data run changes the rule,
# this fails: update the legend numbers (10 / 30 / 300 / 15 / 7) with BK first, then this pin.
RAG_DEF_PIN = {
    "formula": "drawdown from the 1Y high (drawdown_1y) against the instrument's own history of that drawdown: "
               "RED below its P10, AMBER below its P30, else GREEN",
    "thresholds": [{"label": "RED", "rule": "drawdown_1y < own P10"},
                   {"label": "AMBER", "rule": "drawdown_1y < own P30"},
                   {"label": "GREEN", "rule": "otherwise"},
                   {"label": "fallback", "rule": "history < 300 observations: RED < -15%, AMBER < -7%, else GREEN"},
                   {"label": "AMBER (missing)",
                    "rule": "missing drawdown -> AMBER, so the RED/AMBER/GREEN counts reconcile with the universe size"}],
}
LEGEND = ("Signal compares today's drawdown from the 1-year high with that instrument's own history of the same "
          "measure. RED: deeper than its worst 10% of days. AMBER: deeper than its worst 30%. GREEN: otherwise. "
          "Instruments with under 300 days of history use fixed cut-offs (RED below \u221215%, AMBER below \u22127%). "
          "A relative flag, not a forecast; it ranks today against the instrument's own past and says nothing "
          "about what happens next.")
SIGN_CLASSES = {"EQ_US", "EQ_SECT", "EQ_DM", "EQ_IDX", "EQ_APAC", "EQ_EM", "DEFENCE", "FI", "FI_INTL", "CMD",
                "CMD_EQ", "CRYPTO", "ALT"}
NEUTRAL_CLASSES = {"RATES", "FX", "VOL"}


def f(v, dp, signed=False, unit=""):
    return "n/a" if v is None else fmt_num(v, dp, signed=signed) + unit


def table(doc, table_id):
    """[(tr attributes, row header text, {data-col: text}, [all cell texts])] for one table."""
    a = doc.index(f'id="{table_id}"')
    body = doc[a:doc.index("</table>", a)]
    out = []
    for attrs, tr in re.findall(r"<tr([^>]*)>(.*?)</tr>", body, re.S):
        if "<th scope=\"col\"" in tr:
            continue
        th = re.search(r'<th scope="row"[^>]*>(.*?)</th>', tr, re.S)
        cols = {c: html.unescape(re.sub(r"<[^>]+>", "", t)).strip()
                for c, t in re.findall(r'<td [^>]*data-col="(\w+)"[^>]*>(.*?)</td>', tr, re.S)}
        cols.update({c: html.unescape(t).strip() for c, t in re.findall(r'<span class="cl" data-col="(\w+)">(.*?)</span>', tr)})
        cells = [html.unescape(re.sub(r"<[^>]+>", "", t)).strip() for t in re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S)]
        out.append((attrs, html.unescape(re.sub(r"<span.*?</span>|<[^>]+>", "", th.group(1))).strip() if th else "",
                    cols, cells))
    return out


def by_attr(rows, attr):
    return {html.unescape(re.search(rf'{attr}="([^"]+)"', a).group(1)): (h, c, cells) for a, h, c, cells in rows
            if re.search(rf'{attr}="([^"]+)"', a)}


def risk_titles(site):
    ch = {c["id"]: c for c in site["charts"]}
    v = ch["volatility_by_class"]
    rows = [r for r in v["rows"] if r["vol_21d_median"] is not None]
    lo = min(rows, key=lambda r: (r["vol_21d_median"], rows.index(r)))
    hi = max(rows, key=lambda r: (r["vol_21d_median"], -rows.index(r)))
    tf = v["title_facts"]
    t_vol = (f"Across {tf['n_classes']} classes the median 21-session volatility runs from "
             f"{fmt_num(lo['vol_21d_median'], 1)}% ({tc(lo['label'])}) to {fmt_num(hi['vol_21d_median'], 1)}% "
             f"({tc(hi['label'])}); {tf['n_shown']} of {tf['n_total']} instruments have a value")
    c = ch["correlation_change"]["title_facts"]
    i, d = c["largest_increase"], c["largest_decrease"]
    t21 = (f"Over {c['lag_sessions']} sessions {c['n_flagged']} of {c['n_compared']} pair correlations are flagged "
           f"by the noise rule; largest increase {fmt_num(i['delta'], 2, signed=True)} ({' and '.join(i['labels'])}), "
           f"largest decrease {fmt_num(d['delta'], 2, signed=True)} ({' and '.join(d['labels'])})")
    co = site["correlation"]
    t63 = (f"Average pairwise correlation is {fmt_num(co['summary']['now']['avg_pairwise_signed'], 2)} on "
           f"{co['as_of']['now']} and {fmt_num(co['summary']['minus_63']['avg_pairwise_signed'], 2)} on "
           f"{co['as_of']['minus_63']}, over {co['summary']['now']['n_pairs']} pairs")
    return [t_vol, t21, t63]


class RiskOppChecks:
    """Mixed into the fixture and live classes: every number on Risk and Opportunities equals
    site.json through fmt_num (expected values written here, not taken from build_site)."""

    def check_numbers(self, site, risk, opp):
        n = 0
        names = {"page_label": {"Calm": "Moderate"}}
        # volatility, drawdown, Sharpe
        vt = by_attr(table(risk, "vol-table"), "data-ticker")
        self.assertEqual(len(vt), len(site["risk"]["rows"]))
        for r in site["risk"]["rows"]:
            _, c, _ = vt[r["ticker"]]
            na = set(r["shown_na"])
            g = lambda k: None if k in na else r[k]  # noqa: E731
            exp = {"vol_21d": f(g("vol_21d"), 1, unit="%"), "vol_1m_ago": f(g("vol_1m_ago"), 1, unit="%"),
                   "vol_change_pp": f(g("vol_change_pp"), 1, True, " pp"), "dd_1y_high": f(g("dd_1y_high"), 1, unit="%"),
                   "sharpe_1y": f(g("sharpe_1y"), 2),
                   "vol_direction": "n/a" if "vol_direction" in na else r["vol_direction"],
                   "signal": f"{SHAPES[r['rag']]} {r['rag']}"}
            for k, v in exp.items():
                self.assertEqual(c[k], v, (r["ticker"], k))
                n += 1
        # fragility
        ft = by_attr(table(risk, "frag-table"), "data-ticker")
        classes = {g["class_key"]: g["class_label"] for g in site["performance"]["groups"]}
        shown = [r for r in site["fragility"]["rows"] if r["shown_in_table"]]
        self.assertEqual(list(ft), [r["ticker"] for r in shown])
        for r in shown:
            _, c, _ = ft[r["ticker"]]
            self.assertEqual(c["score"], f(r["score"], 1))
            self.assertEqual(c["class"], tc(classes.get(r["class_key"], r["class_key"])))
            self.assertEqual(c["band"], f"{ {'CRITICAL': chr(0x25a0), 'ELEVATED': chr(0x25b2), 'WATCH': chr(0x25c6), 'LOW': chr(0x25cf)}[r['band']]} {r['band']}")
            self.assertEqual(c["driver"], r["top_driver"])
            n += 3
            for k in ("dd", "vol", "cvar", "trend", "corr", "volz"):
                self.assertEqual(c[k], f(r["pillars"][k], 1, True), (r["ticker"], k))
                n += 1
        # stress
        st = site["risk"]["stress"]
        top = [r for r in st["rows"] if r["rank"] <= st["shown_top_n"]]
        tt = by_attr(table(risk, "stress-table"), "data-ticker")
        self.assertEqual(list(tt), [r["ticker"] for r in top])
        for r in top:
            _, c, _ = tt[r["ticker"]]
            for k, v in (("rank", f(r["rank"], 0)), ("cur_dd_pct", f(r["cur_dd_pct"], 1, unit="%")),
                         ("cur_vol_pct", f(r["cur_vol_pct"], 1, unit="%")), ("stress_pct", f(r["stress_pct"], 1)),
                         ("driver", r["driver"])):
                self.assertEqual(c[k], v, (r["ticker"], k))
                n += 1
        self.assertIn(html.escape(st["cut_text"], quote=False), risk)
        # correlation summary and top pairs
        co = site["correlation"]
        sm = by_attr(table(risk, "corr-summary"), "data-key")
        for key, dp in (("avg_pairwise_signed", 2), ("avg_pairwise_abs", 2), ("avg_ex_vxx", 2), ("equity_block_avg", 2),
                        ("pc1_share", 2), ("n_pairs", 0), ("n_negative_pairs", 0)):
            for col in ("now", "minus_21", "minus_63"):
                self.assertEqual(sm[key][1][col], f(co["summary"][col][key], dp), (key, col))
                n += 1
        for tid, src in (("corr-inc", "top_increases"), ("corr-dec", "top_decreases")):
            pt = by_attr(table(risk, tid), "data-pair")
            for p in co["pairs"][src]:
                _, c, _ = pt["-".join(p["tickers"])]
                fl = "n/a" if p["flagged"] is None else ("flagged" if p["flagged"] else "not flagged")
                for k, v in (("r_now", f(p["r_now"], 2)), ("r_21", f(p["r_21"], 2)), ("delta", f(p["delta"], 2, True)),
                             ("n_min", f(p["n_min"], 0)), ("flag", fl)):
                    self.assertEqual(c[k], v, (tid, p["tickers"], k))
                    n += 1
        mt = table(risk, "corr-matrix-table")
        for i, (_, _, _, cells) in enumerate(mt):
            for j, v in enumerate(co["matrix_now"][i]):
                self.assertEqual(cells[j], "" if i == j else f(v, 2))
                n += 1
        # fear and greed
        fg = site["overview"]["fear_greed"]
        gt = by_attr(table(risk, "fg-table"), "data-key")
        for c in fg["components"]:
            self.assertEqual(gt[c["id"]][1]["score"], f(c["score"], 1))
            n += 1
        # opportunities
        ranked = [r for r in site["opportunities"]["rows"] if r["rankable"]]
        ot = by_attr(table(opp, "opp-table"), "data-ticker")
        self.assertEqual(list(ot), [r["ticker"] for r in ranked])
        for k, r in enumerate(ranked, 1):
            _, c, _ = ot[r["ticker"]]
            self.assertEqual(c["rank"], str(k))
            self.assertEqual(c["score"], f(r["score"], 1))
            self.assertEqual(c["bucket"], r["bucket"])
            n += 3
            for fk in ("frag_inv", "mom", "regime_fit", "signal", "vol_trend"):
                self.assertEqual(c[fk], f(r["factors"][fk], 1), (r["ticker"], fk))
                n += 1
        sc = site["opportunities"]["screens"]
        for x in sc["increase"]:
            c = by_attr(table(opp, "screen-increase"), "data-ticker")[x["ticker"]][1]
            self.assertEqual((c["opp_score"], c["fragility"], c["regime_fit"]),
                             (f(x["opp_score"], 1), f(x["fragility"], 1), f(x["regime_fit"], 0)))
            n += 3
        for x in sc["reduce"]:
            c = by_attr(table(opp, "screen-reduce"), "data-ticker")[x["ticker"]][1]
            self.assertEqual((c["fragility"], c["regime_fit"]), (f(x["fragility"], 1), f(x["regime_fit"], 0)))
            n += 2
        fr = {r["ticker"]: r for r in site["fragility"]["rows"]}
        if sc["top_risks"]:
            tr = by_attr(table(opp, "screen-top_risks"), "data-ticker")
            self.assertEqual(list(tr), sc["top_risks"])
            for t in sc["top_risks"]:
                self.assertEqual(tr[t][1]["fragility"], f(fr[t]["score"], 0))
                n += 1
        return n


class RiskFixture(unittest.TestCase, RiskOppChecks):
    @classmethod
    def setUpClass(cls):
        cls.site = load(FIXTURE)
        cls.out = build_into(cls.site)
        cls.risk = page(cls.out, "risk/index.html")
        cls.opp = page(cls.out, "opportunities/index.html")

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(os.path.dirname(cls.out), ignore_errors=True)

    def test_numbers_equal_site_json(self):
        n = self.check_numbers(self.site, self.risk, self.opp)
        self.assertGreaterEqual(n, 120)
        RiskFixture.n_numbers = n
        # rounding edge cases of the fixture
        vt = by_attr(table(self.risk, "vol-table"), "data-ticker")
        self.assertEqual(vt["T04"][1]["dd_1y_high"], "0.0%")             # -0.04 shows unsigned zero
        self.assertEqual(vt["T06"][1]["vol_change_pp"], "+0.1 pp")      # 0.05 half up
        self.assertEqual(by_attr(table(self.risk, "frag-table"), "data-ticker")["T04"][1]["score"], "70.5")
        rates = [r["ticker"] for r in self.site["risk"]["rows"] if r["class_key"] == "RATES"]
        self.assertEqual(vt[rates[0]][1]["sharpe_1y"], "n/a")

    def test_titles_numbers_only(self):
        self.assertEqual(titles(self.risk), risk_titles(self.site))
        self.assertEqual(titles(self.opp), [])
        for t in titles(self.risk):
            for w in JUDGEMENT:
                self.assertIsNone(re.search(rf"\b{re.escape(w)}\b", t.lower()), (t, w))

    def test_exhibits_and_tabs(self):
        self.assertEqual(self.risk.count('<figure class="exhibit'), 2)
        self.assertEqual(self.opp.count("<figure"), 0)
        fig = self.risk[self.risk.index('<figure class="exhibit tabbed"'):]
        fig = fig[:fig.index("</figure>")]
        self.assertIn('<div class="tabs" role="tablist" aria-label="Window" hidden>', fig)   # no-JS: both panels shown
        self.assertEqual(fig.count('class="tabpanel"'), 2)
        self.assertNotIn('class="tabpanel" hidden', fig)
        self.assertEqual(fig.count("<svg"), 2)
        self.assertIn('aria-labelledby="ex-volatility_by_class"', self.risk)
        js = open(os.path.join(ROOT, "site_src", "static", "site.js"), encoding="utf-8").read()
        self.assertIn("selectTab", js)

    def test_fragility_rows_and_note(self):
        fr = self.site["fragility"]["rows"]
        hidden = sum(1 for r in fr if not r["shown_in_table"])
        self.assertGreater(hidden, 0)
        rows = table(self.risk, "frag-table")
        self.assertEqual(len(rows), len(fr) - hidden)
        self.assertIn(f"{len(fr) - hidden} of {len(fr)} scored names shown; {hidden} not shown in the table.", self.risk)
        heads = re.findall(r'data-sort-type="\w+">([^<]+)</button>', self.risk[self.risk.index('id="frag-table"'):][:3000])
        pl = self.site["fragility"]["pillar_labels"]
        self.assertEqual(heads, ["Name", "Score", "Band", "Top driver"]
                         + [html.escape(pl[k]) for k in ("dd", "vol", "cvar", "trend", "corr", "volz")])
        self.assertIn('<table class="perf frag" id="frag-table">', self.risk)
        self.assertIn("tone-bad", self.risk)       # CRITICAL
        self.assertIn("tone-watch", self.risk)     # WATCH

    def test_regime_vocabulary(self):
        vocab = [t["label"] for t in self.site["definitions"]["regime_labels"]["thresholds"]]
        self.assertEqual(sorted(vocab), ["Crisis", "Moderate", "Stressed"])
        panel = self.risk[self.risk.index('data-key="regime-panel"'):]
        panel = panel[:panel.index("</ul>")]
        labels = re.findall(r'data-key="model-\w+"><span class="lbl">[^<]*</span> (\w+)</li>', panel)
        self.assertEqual(labels, ["Stressed", "Stressed", "Moderate"])    # GMM's internal 'Calm' shown as Moderate
        self.assertNotIn("Calm", visible_text(self.risk))
        self.assertIn('<span data-key="regime-label">Stressed</span>', panel)
        self.assertIn("Regime used for the regime-fit factor: Moderate.", self.opp)
        s = copy.deepcopy(self.site)
        s["overview"]["regime"]["models"]["hmm"] = "Turbulent"
        with self.assertRaises(bs.BuildError) as cm:
            bs.render(s)
        self.assertIn("'Turbulent' is not in definitions.regime_labels", str(cm.exception))

    def test_signal_legend_and_definition_pin(self):
        self.assertEqual(bs.RAG_LEGEND, LEGEND)
        d = self.site["definitions"]["rag_signal"]
        self.assertEqual({"formula": d["formula"], "thresholds": d["thresholds"]}, RAG_DEF_PIN)
        for doc in (self.risk, page(self.out, "performance/index.html")):
            m = re.search(r'<p class="legend" data-key="signal-legend">(.*?)</p>', doc)
            self.assertEqual(html.unescape(m.group(1)), LEGEND)
        self.assertNotIn("-15%", LEGEND)
        self.assertIn("\u221215%", LEGEND)

    def test_return_colouring_classes(self):
        self.assertEqual(set(bs.SIGN_COLOUR_CLASSES), SIGN_CLASSES)
        self.assertFalse(SIGN_CLASSES & NEUTRAL_CLASSES)
        pf = page(self.out, "performance/index.html")
        n_up = n_down = 0
        for r in self.site["performance"]["rows"]:
            tr = re.search(rf'<tr data-ticker="{r["ticker"]}">(.*?)</tr>', pf, re.S).group(1)
            for col, cls, text in re.findall(r'<td class="n ?([^"]*)" data-col="(\w+)" data-v="[^"]*">(.*?)</td>', tr):
                pass
            for cls, col, text in re.findall(r'<td class="n( up| down)?" data-col="(\w+)" data-v="[^"]*">(.*?)</td>', tr):
                text = html.unescape(text)
                if r["class_key"] in SIGN_CLASSES and not r["level_change"]:
                    exp = " up" if text.startswith("+") else (" down" if text.startswith(MINUS) else "")
                else:
                    exp = ""
                self.assertEqual(cls, exp, (r["ticker"], col, text))
                n_up += cls == " up"
                n_down += cls == " down"
        self.assertGreater(n_up, 0)
        self.assertGreater(n_down, 0)

    def test_pills_and_overview(self):
        pf = page(self.out, "performance/index.html")
        self.assertRegex(pf, r'<span class="pill tone-bad"><span aria-hidden="true">\u25a0</span> RED</span>')
        st = strip_items(page(self.out, "index.html"))
        rc = self.site["overview"]["rag_counts"]
        self.assertEqual(st["rag"][0], f"\u25a0 RED {rc['red']} \u25b2 AMBER {rc['amber']} \u25cf GREEN {rc['green']}")
        ov = page(self.out, "index.html")
        ex = ov[ov.index('aria-labelledby="ex-rag_by_asset_class"'):]
        ex = ex[:ex.index("</figure>")]
        self.assertIn("var(--bad)", ex)
        self.assertNotIn("var(--accent)", ex)
        css = open(os.path.join(ROOT, "site_src", "static", "site.css"), encoding="utf-8").read()
        pr = css[css.index("@media print {\n  .pill"):]
        self.assertNotIn(".pill { display: none", pr)
        self.assertIn(".pill { border-color: currentColor; }", pr)

    def test_correlation_tables_and_notes(self):
        co = self.site["correlation"]
        noise = self.site["definitions"][co["pairs"]["noise_rule"]]["formula"]
        self.assertIn(f'<p class="notes" data-key="noise-rule">Noise flag: {html.escape(noise)}</p>', self.risk)
        self.assertIn('<details class="ref" id="corr-matrix">', self.risk)            # closed by default
        self.assertNotIn('id="corr-matrix" open', self.risk)
        for d in ("2026-01-05", "2025-12-03", "2025-10-02"):
            self.assertIn(d, self.risk)
        for t in ("cap-corr-summary", "cap-corr-inc", "cap-corr-dec", "cap-frag", "cap-stress", "cap-vol", "cap-fg"):
            self.assertIn(f'<caption id="{t}">', self.risk)
        self.assertIn(html.escape(self.site["risk"]["rf"]["text"]), self.risk)
        self.assertIn("Excluded: T23.", self.risk)

    def test_how_this_is_calculated_verbatim(self):
        for doc, n_blocks in ((self.risk, 6), (self.opp, 1)):
            blocks = re.findall(r'<details class="how" id="how-[\w-]+">.*?</details>', doc, re.S)
            self.assertEqual(len(blocks), n_blocks)
            for b in blocks:
                names = re.findall(r"<h3>(.*?)</h3>", b)
                self.assertTrue(names)
                for name in names:
                    d = next(v for v in self.site["definitions"].values() if v["name"] == html.unescape(name))
                    ub = html.unescape(b)
                    self.assertIn(d["formula"], ub)
                    for lim in d.get("limitations") or []:
                        self.assertIn(lim, ub)
                    if d.get("inputs"):
                        self.assertIn(", ".join(d["inputs"]), ub)

    def test_pair_tables_share_fixed_columns(self):
        cg = []
        for tid in ("corr-inc", "corr-dec"):
            t = self.risk[self.risk.index(f'id="{tid}"') - 40:]
            t = t[:t.index("</thead>")]
            self.assertIn('class="perf small pairs"', t)
            cg.append(re.search(r"<colgroup>.*?</colgroup>", t).group(0))
        self.assertEqual(cg[0], cg[1])
        self.assertEqual(cg[0].count("<col "), 6)
        css = open(os.path.join(ROOT, "site_src", "static", "site.css"), encoding="utf-8").read()
        self.assertRegex(css, r"table\.pairs\s*\{\s*table-layout:\s*fixed;")
        widths = [float(w) for w in re.findall(r"\.pairs col\.c-[\w-]+\s*\{\s*width:\s*([\d.]+)%", css)]
        self.assertEqual((len(widths), sum(widths)), (6, 100.0))

    def test_fear_greed_bands_from_definition(self):
        th = self.site["definitions"]["fear_greed"]["thresholds"]
        exp = "; ".join(f"{t['label']}: {t['rule']}" for t in th)
        self.assertIn(html.escape(exp), self.risk)

    def test_opportunities_screens_scope_and_no_allocation(self):
        self.assertIn(html.escape(bs.SCOPE_OPPORTUNITIES), self.opp)
        self.assertIn('<p class="none" data-key="empty-contrarian">None under the rule today. Rule: '
                      'F&amp;G &lt;= 25 and 3M return &lt; -10%.</p>', self.opp)
        other = [r for r in self.site["opportunities"]["rows"] if not r["rankable"]]
        oth = by_attr(table(self.opp, "opp-other"), "data-ticker")
        self.assertEqual(list(oth), [r["ticker"] for r in other])
        self.assertIn(html.escape(self.site["definitions"]["rankable"]["formula"]), self.opp)
        al = self.site["opportunities"]["allocation"]
        text = all_text(self.opp)
        for bad in ("Risk Appetite", "RAS", "allocation", "Allocation", "weights_pct", "Picks", al["ras_label"],
                    "ZZPICK", f"{al['ras_score']}"):
            self.assertNotIn(bad, text, bad)
        for bad in ("ras_score", "weights_pct", "picks"):
            self.assertNotIn(bad, self.opp)
        heads = re.findall(r'data-sort-type="\w+">([^<]+)</button>', self.opp[self.opp.index('id="opp-table"'):][:3000])
        self.assertEqual(heads, ["Rank", "Name", "Bucket", "Score", "Frag Inv", "Mom", "Fit", "Signal", "Vol", "Rankable"])

    def test_tables_accessible(self):
        for doc in (self.risk, self.opp):
            for t in re.findall(r"<table .*?</table>", doc, re.S):
                self.assertIn("<caption", t)
                self.assertIn('<th scope="col"', t)
                self.assertIn('class="sortbtn"', t)
                self.assertIn('class="grows"', t)
            n_tables = doc.count("<table ")
            self.assertEqual(doc.count('<div class="table-wrap" role="region"'), n_tables)

    def test_missing_keys_clear_message(self):
        for path, mut in (("risk.rf.text", lambda s: s["risk"]["rf"].pop("text")),
                          ("correlation.summary.minus_63.pc1_share", lambda s: s["correlation"]["summary"]["minus_63"].pop("pc1_share")),
                          ("fragility.rows[0].pillars.vol", lambda s: s["fragility"]["rows"][0]["pillars"].pop("vol")),
                          ("risk.stress.cut_text", lambda s: s["risk"]["stress"].pop("cut_text")),
                          ("opportunities.screens.contrarian", lambda s: s["opportunities"]["screens"].pop("contrarian")),
                          ("charts[id=volatility_by_class]",
                           lambda s: s.__setitem__("charts", [c for c in s["charts"] if c["id"] != "volatility_by_class"]))):
            s = copy.deepcopy(self.site)
            mut(s)
            with self.assertRaises(bs.BuildError) as cm:
                bs.render(s)
            self.assertIn(f"missing required key '{path}'", str(cm.exception))

    def test_unknown_keys_on_new_pages_ignored(self):
        s = copy.deepcopy(self.site)
        s["risk"]["zz_new"] = 1
        s["correlation"]["zz_new"] = [1]
        s["opportunities"]["rows"][0]["zz_new"] = "x"
        s["fragility"]["rows"][0]["zz_new"] = None
        self.assertEqual(bs.render(s), bs.render(self.site))


@unittest.skipUnless(HAVE_LIVE, "docs/data/site.json (schema 1.1) or the legacy page not present: " + LEGACY_SKIP)
class FragScoreRounding(unittest.TestCase):
    """#14: the 1 dp Fragility score display rounds half up (synthetic, no live files).
    Replaces the EWJ 82.5 / GLD 62.5 pin of 28 Dec data in RiskLive."""
    def test_half_point_one_dp(self):
        self.assertEqual(fmt_num(82.5, 1), "82.5")
        self.assertEqual(fmt_num(62.5, 1), "62.5")
        self.assertEqual(fmt_num(0.25, 1), "0.3")       # .x5 at 1 dp rounds up
        self.assertEqual(fmt_num(82.45, 1), "82.5")
        self.assertEqual(fmt_num(82.449, 1), "82.4")


class RiskLive(unittest.TestCase, RiskOppChecks):
    @classmethod
    def setUpClass(cls):
        cls.site = load(LIVE_SITE)
        cls.out = build_into(cls.site)
        cls.risk = page(cls.out, "risk/index.html")
        cls.opp = page(cls.out, "opportunities/index.html")
        with open(LIVE_HTML, encoding="utf-8") as fh:
            cls.legacy = fh.read()

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(os.path.dirname(cls.out), ignore_errors=True)

    def test_numbers_titles_pin(self):
        n = self.check_numbers(self.site, self.risk, self.opp)
        self.assertGreaterEqual(n, 120)
        RiskLive.n_numbers = n
        self.assertEqual(titles(self.risk), risk_titles(self.site))
        d = self.site["definitions"]["rag_signal"]
        self.assertEqual({"formula": d["formula"], "thresholds": d["thresholds"]}, RAG_DEF_PIN)
        self.assertEqual(len(self.site["fragility"]["rows"]), 44)
        ft = by_attr(table(self.risk, "frag-table"), "data-ticker")
        raw = {r["ticker"]: r["score"] for r in self.site["fragility"]["rows"]}
        for tk in ("EWJ", "GLD"):                                             # 1 dp, ROUND_HALF_UP, any day
            self.assertEqual(ft[tk][1]["score"], fmt_num(raw[tk], 1), tk)
        self.assertIn('<span data-key="system-score">' + fmt_num(self.site["fragility"]["system"]["score"], 0) + "</span>",
                      self.risk)                                              # system score header stays 0 dp
        no_dashboard_outside_data(self, self.out, self.site)
        for doc in (self.risk, self.opp):
            text = visible_text(doc).lower()
            for w in JUDGEMENT:
                self.assertIsNone(re.search(rf"\b{re.escape(w)}\b", text), w)

    def test_fragility_regime_stress_equal_legacy(self):
        lg = self.legacy
        fr = lg[lg.index("<div id='t-frag' class='tab"):lg.index("<div id='t-analysis' class='tab")]
        new = by_attr(table(self.risk, "frag-table"), "data-ticker")
        equal, zero_sign, bad, half = 0, [], [], []
        new_scores = {r["ticker"]: r["score"] for r in self.site["fragility"]["rows"]}
        for tr in re.findall(r'<tr class="bk-accordion-body">(.*?)</tr>', fr, re.S):
            tds = re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S)
            txt = [html.unescape(re.sub(r"<[^>]+>", "", t)).strip() for t in tds]
            tk = txt[1]
            if tk not in new:
                bad.append((tk, "missing"))
                continue
            c = new[tk][1]
            got = [c["score"], c["band"].split()[-1], c["driver"]] + [c[k] for k in ("dd", "vol", "cvar", "trend", "corr", "volz")]
            old = [txt[2], txt[4], txt[5]] + txt[6:12]
            # score: the page shows 1 dp, the legacy page 0 dp; equal when the legacy whole number is
            # within 0.5 of the page value (exact halves recorded: legacy rounds half to even)
            sc = new_scores[tk]
            if fmt_num(sc, 1) == c["score"] and abs(float(c["score"]) - float(old[0])) <= 0.5:
                equal += 1
                if float(old[0]) != float(fmt_num(sc, 0)):
                    half.append((tk, old[0], c["score"]))
            else:
                bad.append((tk, old[0], c["score"]))
            got, old = got[1:], old[1:]
            for g, o in zip(got, old):
                g = g.replace(MINUS, "-")
                if g == o:
                    equal += 1
                elif o.lstrip("+-") == g and not any(ch in g for ch in "123456789"):
                    zero_sign.append((tk, o, g))        # legacy "+0.0"; fmt_num shows zero unsigned
                else:
                    bad.append((tk, o, g))
        self.assertEqual(bad, [])
        self.assertLessEqual(len(half), 5, half)
        self.assertEqual(equal + len(zero_sign), 44 * 9)
        # regime label
        rg = lg[lg.index("<div id='t-intel' class='tab"):lg.index("<div id='t-perf' class='tab")]
        old_label = re.search(r'<div class="lbl">REGIME</div><div class="pill"[^>]*>([^<]+)</div>', rg).group(1)
        new_label = re.search(r'<span data-key="regime-label">(\w+)</span>', self.risk).group(1)
        self.assertEqual(new_label.upper(), old_label)
        equal += 1
        # stress contributors: ticker order, class, driver, percentile
        rt = lg[lg.index("<div id='t-regime' class='tab"):lg.index("<div id='t-edge' class='tab")]
        a = rt.index("TOP STRESS CONTRIBUTORS")
        body = rt[a:rt.index("</table>", a)]
        old_rows = []
        for tr in re.findall(r"<tr style=\"border-bottom:1px solid #21262d;\">(.*?)</tr>", body, re.S):
            tds = [html.unescape(re.sub(r"<[^>]+>", " ", t)).split() for t in re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S)]
            old_rows.append((tds[0][0], " ".join(tds[1]), tds[2][0], tds[2][1], tds[3][0]))
        new_rows = []
        for attrs, _, c, cells in table(self.risk, "stress-table"):
            tk = html.unescape(re.search(r'data-ticker="([^"]+)"', attrs).group(1))
            new_rows.append((tk, cells[1], c["driver"], c["cur_dd_pct" if c["driver"] == "DD" else "cur_vol_pct"].replace(MINUS, "-"),
                             c["stress_pct"]))
        self.assertEqual(len(old_rows), self.site["risk"]["stress"]["shown_top_n"])
        for o, nrow in zip(old_rows, new_rows):
            self.assertEqual((o[0], tc(o[1]), o[2], o[4]), (nrow[0], nrow[1], nrow[2], nrow[4]))
            self.assertTrue(o[3].startswith(nrow[3]), (o, nrow))
            equal += 5
        RiskLive.n_legacy, RiskLive.legacy_zero_sign, RiskLive.legacy_half = equal, zero_sign, half


@unittest.skipUnless(BROWSER, "no headless Edge / Chrome found (set BROWSER_BIN)")
class NarrowViewport(unittest.TestCase):
    """At a 400 px viewport (page loaded in a 400 px iframe: headless windows are at least ~500 px
    wide): no page-level sideways scroll, and the smallest chart text renders at >= 8 px."""

    def test_400px(self):
        out = build_into(load(FIXTURE))
        host = os.path.join(os.path.dirname(out), "host.html")
        pages = [p for p in sorted(tree(out)) if p.endswith(".html")]
        frames = "".join(f'<iframe src="next/{p}" style="width:400px;height:900px;border:0;display:block"></iframe>'
                         for p in pages)
        script = (
            "window.onload=function(){var r=[];var fs=document.querySelectorAll('iframe');"
            "for(var i=0;i<fs.length;i++){var d=fs[i].contentDocument,e=d.documentElement,m=1e9;"
            "var ss=d.querySelectorAll('svg.kit-chart');var nv=0;for(var j=0;j<ss.length;j++){"
            "if(!ss[j].getBoundingClientRect().width)continue;nv++;"
            "var k=ss[j].getBoundingClientRect().width/ss[j].viewBox.baseVal.width;"
            "var ts=ss[j].querySelectorAll('text');for(var t=0;t<ts.length;t++){"
            "m=Math.min(m,parseFloat(ts[t].getAttribute('font-size'))*k);}}"
            "r.push([fs[i].getAttribute('src'),e.scrollWidth,e.clientWidth,nv,m]);}"
            "document.getElementById('out').textContent=JSON.stringify(r);};")
        with open(host, "w", encoding="utf-8") as f:
            f.write(f"<!DOCTYPE html><html><body>{frames}<pre id=\"out\"></pre><script>{script}</script></body></html>")
        url = "file:///" + host.replace(os.sep, "/")
        res = subprocess.run([BROWSER, "--headless=new", "--disable-gpu", "--allow-file-access-from-files",
                              "--hide-scrollbars", "--virtual-time-budget=5000", "--window-size=600,800",
                              "--dump-dom", url],
                             capture_output=True, text=True, timeout=120)
        m = re.search(r'<pre id="out">(.*?)</pre>', res.stdout, re.S)
        self.assertIsNotNone(m, res.stdout[-500:] + res.stderr[-500:])
        rows = json.loads(html.unescape(m.group(1)))
        self.assertEqual(len(rows), len(pages))
        n_charts = 0
        for src, scroll_w, client_w, n_svg, min_px in rows:
            self.assertEqual(client_w, 400, src)
            self.assertEqual(scroll_w, client_w, src)
            if n_svg:
                n_charts += n_svg
                self.assertGreaterEqual(min_px, 8.0, src)
        self.assertEqual(n_charts, 5)
        shutil.rmtree(os.path.dirname(out))

    def test_fragility_table_fits_1100px(self):
        """At an 1100 px viewport the fragility table (all six pillar columns) needs no sideways scroll,
        and the two correlation pair tables have identical column widths."""
        out = build_into(load(LIVE_SITE if HAVE_LIVE else FIXTURE))
        host = os.path.join(os.path.dirname(out), "host.html")
        script = ("window.onload=function(){var d=document.getElementById('f').contentDocument;"
                  "var w=d.getElementById('frag-table').parentNode;"
                  "var cw=function(id){return Array.prototype.map.call(d.querySelectorAll('#'+id+' thead th'),"
                  "function(t){return Math.round(t.getBoundingClientRect().width*10)/10;});};"
                  "document.getElementById('out').textContent=JSON.stringify([w.scrollWidth,w.clientWidth,"
                  "d.querySelectorAll('#frag-table thead th').length,cw('corr-inc'),cw('corr-dec')]);};")
        with open(host, "w", encoding="utf-8") as fh:
            fh.write('<!DOCTYPE html><html><body><iframe id="f" src="next/risk/index.html" '
                     f'style="width:1100px;height:900px;border:0"></iframe><pre id="out"></pre><script>{script}</script></body></html>')
        res = subprocess.run([BROWSER, "--headless=new", "--disable-gpu", "--allow-file-access-from-files",
                              "--hide-scrollbars", "--virtual-time-budget=5000", "--window-size=1200,1000",
                              "--dump-dom", "file:///" + host.replace(os.sep, "/")],
                             capture_output=True, text=True, timeout=120)
        m = re.search(r'<pre id="out">(.*?)</pre>', res.stdout, re.S)
        self.assertIsNotNone(m, res.stdout[-500:] + res.stderr[-500:])
        scroll_w, client_w, n_cols, inc, dec = json.loads(html.unescape(m.group(1)))
        self.assertEqual(n_cols, 10)
        self.assertEqual(scroll_w, client_w)
        self.assertEqual(inc, dec)        # Overview 2, Performance 1, Risk 2 (volatility + the shown heatmap tab)
        shutil.rmtree(os.path.dirname(out))


# ---- 12c-1: Trust page, AI Pulse wrapper, wording, accessibility -------------------------------

EMAIL = re.compile(r"[\w.+-]+@[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}")
PAGES_ALL = ("index.html", "performance/index.html", "risk/index.html", "opportunities/index.html",
             "ai-pulse/index.html", "trust/index.html")
STALE_RULE = ("When the price date is older than the last completed NYSE session, every page shows a notice "
              "with both dates.")
PIT_NOTE = "Series with a fail verdict are not charted on this site."


def section(doc, sec_id):
    a = doc.index(f'<section class="block" id="{sec_id}"')
    return doc[a:doc.index("</section>\n\n", a) if "</section>\n\n" in doc[a:] else len(doc)]


def def_sections(doc):
    """{key: inner html} of the Trust page registry entries."""
    return dict(re.findall(r'<section class="def" id="def-([\w-]+)" aria-labelledby="h-def-[\w-]+">(.*?)</section>',
                           doc, re.S))


def field(block, name):
    m = re.search(rf'<(span|ul) data-f="{name}">(.*?)</\1>', block, re.S)
    return None if m is None else m.group(2)


def li_texts(fragment):
    return [html.unescape(x) for x in re.findall(r"<li>(.*?)</li>", fragment or "", re.S)]


class Headings(HTMLParser):
    """Heading levels outside <svg>, landmark tags, and every <table> / <th> / <svg> attribute set."""

    def __init__(self):
        super().__init__()
        self.levels, self.tags, self.svgs, self.ths, self.tables, self.svg_depth = [], set(), [], [], [], 0
        self.cur_table = None

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        self.tags.add(tag)
        if tag == "svg":
            if self.svg_depth == 0:
                self.svgs.append(a)
            self.svg_depth += 1
        elif self.svg_depth == 0 and re.fullmatch(r"h[1-6]", tag):
            self.levels.append(int(tag[1]))
        if tag == "table":
            self.cur_table = {"id": a.get("id"), "caption": False}
            self.tables.append(self.cur_table)
        elif tag == "caption" and self.cur_table is not None:
            self.cur_table["caption"] = True
        elif tag == "th":
            self.ths.append(a)

    def handle_endtag(self, tag):
        if tag == "svg":
            self.svg_depth -= 1


def headings(doc):
    p = Headings()
    p.feed(doc)
    return p


def check_link_targets(test, out, rel_paths):
    """Every href with a fragment points to an id that exists on the target page."""
    n = 0
    for rel_path in rel_paths:
        doc = page(out, rel_path)
        for h in re.findall(r'href="([^"]*#[^"]+)"', doc):
            if h.startswith(("http://", "https://")):
                continue
            path, frag = h.split("#", 1)
            target = rel_path if not path else posix_norm(rel_path, path)
            tdoc = page(out, target)
            test.assertIn(f'id="{frag}"', tdoc, (rel_path, h))
            n += 1
    return n


def posix_norm(from_path, href):
    import posixpath
    return posixpath.normpath(posixpath.join(posixpath.dirname(from_path), href))


class TrustChecks:
    """Shared by the fixture and live runs; needs self.site, self.out, self.trust."""

    def test_definitions_registry_verbatim(self):
        defs = self.site["definitions"]
        secs = def_sections(self.trust)
        self.assertEqual(set(secs), set(defs))
        for k in defs:
            self.assertEqual(self.trust.count(f'id="def-{k}"'), 1, k)
        # sorted by name, with a contents list in the same order
        order = sorted(defs, key=lambda k: (defs[k]["name"].lower(), k))
        self.assertEqual(re.findall(r'<section class="def" id="def-([\w-]+)"', self.trust), order)
        toc = section(self.trust, "definitions")
        toc = toc[:toc.index("</nav>")]
        self.assertEqual(re.findall(r'href="#def-([\w-]+)"', toc), order)
        n = 0
        for k, d in defs.items():
            b = secs[k]
            self.assertEqual(html.unescape(re.search(r"<h3[^>]*>(.*?)</h3>", b).group(1)), d["name"]); n += 1
            self.assertEqual(html.unescape(field(b, "formula")), d["formula"]); n += 1
            for f in ("window", "source", "unit"):
                if d.get(f):
                    self.assertEqual(html.unescape(field(b, f)), d[f], (k, f)); n += 1
            if d.get("inputs"):
                self.assertEqual(html.unescape(field(b, "inputs")), ", ".join(d["inputs"]), k); n += 1
            th = [t for t in d.get("thresholds") or [] if isinstance(t, dict)]
            if th:
                self.assertEqual(li_texts(field(b, "thresholds")), [f"{t['label']}: {t['rule']}" for t in th], k)
                n += 1
            if d.get("limitations"):
                self.assertEqual(li_texts(field(b, "limitations")), d["limitations"], k); n += 1
            else:
                self.assertIsNone(field(b, "limitations"))
            if isinstance(d.get("weight"), float):
                self.assertEqual(field(b, "weight"), repr(d["weight"]), k); n += 1
            if isinstance(d.get("excluded"), list):
                self.assertEqual(html.unescape(field(b, "excluded")), ", ".join(d["excluded"]), k); n += 1
        self.assertGreaterEqual(n, 30)
        self.n_verbatim = n

    def test_known_limitations_from_registry(self):
        defs = self.site["definitions"]
        sec = section(self.trust, "limitations")
        got = re.findall(r'<h3 id="h-lim-([\w-]+)"><a href="#def-\1">(.*?)</a></h3>\s*<ul data-def="\1">(.*?)</ul>', sec, re.S)
        order = [k for k in sorted(defs, key=lambda k: (defs[k]["name"].lower(), k)) if defs[k].get("limitations")]
        self.assertEqual([g[0] for g in got], order)
        for k, name, ul in got:
            self.assertEqual(html.unescape(name), defs[k]["name"])
            self.assertEqual(li_texts(ul), defs[k]["limitations"])

    def test_pit_table_equals_meta(self):
        rows = re.findall(r'<tr data-key="([\w-]+)"><th scope="row"><code>\1</code></th><td class="t">(\w+)</td></tr>',
                          section(self.trust, "pit"))
        self.assertEqual(rows, list(self.site["meta"]["pit_status"].items()))
        self.assertIn(f'<p class="notes" data-key="pit-note">{PIT_NOTE}</p>', self.trust)
        self.assertIn(html.escape(self.site["meta"]["pit_audit"]), self.trust)
        # the note is true: no chart on any page carries a 'fail' verdict
        status = {c["id"]: c.get("pit_status") for c in self.site["charts"]}
        n_fig = 0
        for p in PAGES_ALL:
            figs = re.findall(r'<figure class="exhibit[^"]*" aria-labelledby="ex-([a-z0-9_]+?)(?:-\d+)?"', page(self.out, p))
            for cid in figs:
                self.assertNotEqual(status[cid], "fail", (p, cid))
            n_fig += len(figs)
        self.assertEqual(n_fig, 5)

    def test_validation_numbers(self):
        v = self.site["fragility"]["validation"]
        rows = dict(re.findall(r'<tr data-key="(\w+)"><th scope="row">[^<]+ <code class="rawkey">\1</code></th><td class="n">([^<]+)</td></tr>',
                               section(self.trust, "validation")))
        labels = re.findall(r'<tr data-key="(\w+)"><th scope="row">([^<]+) <code class="rawkey">\1</code></th>',
                            section(self.trust, "validation"))
        self.assertEqual(labels, list(bs.VALIDATION_LABELS.items()))
        self.assertEqual(rows, {"T1_composite_ic": fmt_num(v["T1_composite_ic"], 3),
                                "T1_pass": "pass" if v["T1_pass"] else "fail",
                                "T2_baseline_ic": fmt_num(v["T2_baseline_ic"], 3),
                                "T2_gain": fmt_num(v["T2_gain"], 3, signed=True),
                                "T2_pass": "pass" if v["T2_pass"] else "fail"})
        rule = self.site["definitions"][v["rule"]]
        self.assertIn(html.escape(rule["formula"], quote=False), section(self.trust, "validation"))

    def test_sources_universe_engines(self):
        m = self.site["meta"]
        sec = section(self.trust, "sources")
        self.assertIn(f'<span data-key="price-source">{html.escape(m["source"])}</span>', sec)
        self.assertIn(f'<span data-key="price-date">{m["price_as_of_date"]}</span>', sec)
        self.assertIn(f'<span data-key="session">{m["last_completed_nyse_session"]}</span>', sec)
        self.assertIn(f'<span data-key="generated">{bs.sgt(m["generated_at"])}</span>', sec)
        self.assertIn(f'<p class="legend" data-key="stale-rule">{STALE_RULE}</p>', sec)
        self.assertEqual(re.findall(r'<tr data-key="(\w+)"><th scope="row">[^<]*</th><td class="t">([^<]*)</td></tr>',
                                    sec[sec.index('id="sources-table"'):sec.index('id="cap-engines"')])[:len(m["sources"])],
                         list(m["sources"].items()))
        eng = re.findall(r'<tr data-key="(\w+)"><th scope="row">\1</th><td class="t">([^<]*)</td></tr>',
                         sec[sec.index('id="engines-table"'):])
        self.assertEqual([(k, html.unescape(v)) for k, v in eng], [(k, str(v)) for k, v in m["engine_versions"].items()])
        u = m["universe"]
        for key, v in (("tracked", u["tracked"]), ("with-price-data", u["with_price_data"]), ("scored", u["scored_fragility"])):
            self.assertIn(f'<span data-key="{key}">{fmt_num(v, 0)}</span>', sec)
        for scope in ("display", "fragility"):
            exp = [(e["ticker"], e["reason"]) for e in u["excluded"] if e["scope"] == scope]
            t = sec[sec.index(f'id="excluded-{scope}-table"'):]
            t = t[:t.index("</table>")]
            got = [(html.unescape(a), html.unescape(b)) for a, b in
                   re.findall(r'<tr><th scope="row">([^<]*)</th><td class="t">([^<]*)</td></tr>', t)]
            self.assertEqual(got, exp, scope)
        for se in (self.site.get("credit_spreads") or {}).get("series") or []:
            self.assertIn(f'<td class="t">{se["id"]}</td><td class="t">{se["last_obs_date"]}</td>', sec)

    def test_link_targets_resolve_and_full_definition_links(self):
        n = check_link_targets(self, self.out, PAGES_ALL)
        self.assertGreater(n, 50)
        for p in ("index.html", "risk/index.html", "opportunities/index.html"):
            doc = page(self.out, p)
            blocks = re.findall(r'<section class="def"( id="def-[\w-]+")?>(.*?)</section>', doc, re.S)
            self.assertTrue(blocks, p)
            for _, b in blocks:
                m = re.search(r'<a href="(?:\.\./)?trust/index\.html#def-([\w-]+)">Full definition<span class="vh">: (.*?)</span></a>', b)
                self.assertIsNotNone(m, (p, b[:120]))
                self.assertEqual(html.unescape(m.group(2)), self.site["definitions"][m.group(1)]["name"])

    def test_disclosure_once_per_page(self):
        # #13 H1: Trust keeps the copy in its Status section and drops the footer copy; every other page
        # keeps the footer copy (collapsed under "Disclosures").
        for p in PAGES_ALL:
            doc = page(self.out, p)
            self.assertEqual(doc.count('<div class="disclosure">'), 1, p)
            self.assertEqual(doc.count(DISCLOSURE_ITEM1), 1, p)
            footer = doc[doc.index('<footer class="site-footer">'):]
            if p == "trust/index.html":
                self.assertNotIn('<div class="disclosure">', footer)
                self.assertNotIn("<summary>Disclosures</summary>", doc)
                self.assertIn('<div class="disclosure">', section(doc, "status"))
            else:
                self.assertIn("<summary>Disclosures</summary>", footer, p)
                self.assertIn('<div class="disclosure">', footer, p)

    def test_no_email_and_c2_sentence(self):
        for p in PAGES_ALL:
            doc = page(self.out, p)
            self.assertIsNone(EMAIL.search(doc), p)
            self.assertNotIn(OLD_C2, doc)
            self.assertIn(NEW_C2, doc, p)
            self.assertIn(DISCLOSURE_ITEM1, doc, p)                         # #14 items 1 and 6, exact
            self.assertIn(DISCLOSURE_ITEM6, doc, p)
            for gone in ("for private analytical use", "Personal Use Only", "solely for technical convenience"):
                self.assertNotIn(gone, doc, p)


class TrustFixture(unittest.TestCase, TrustChecks):
    @classmethod
    def setUpClass(cls):
        cls.site = load(FIXTURE)
        cls.out = build_into(cls.site)
        cls.trust = page(cls.out, "trust/index.html")

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(os.path.dirname(cls.out), ignore_errors=True)

    def test_trust_order_and_no_exhibit(self):
        ids = re.findall(r'<section class="block" id="([\w-]+)"', self.trust)
        self.assertEqual(ids, ["status", "sources", "validation", "pit", "definitions", "limitations", "about"])
        self.assertNotIn("<figure", self.trust)
        self.assertNotIn("Change log", self.trust)
        st = section(self.trust, "status")
        with open(os.path.join(ROOT, "site_src", "templates", "_disclosure.html"), encoding="utf-8") as f:
            self.assertIn(f.read().strip(), st)

    def test_about_empty_and_set(self):
        # site_src/content/about.json (12d; #14 sets about_text to four paragraphs)
        about = bs.load_about()
        self.assertEqual(about, {"linkedin_url": "https://www.linkedin.com/in/bhavesh-kamdar-frm-cqf-8ba4178",
                                 "about_text": "\n\n".join(ABOUT_PARAS)})
        self.assertIn('id="about"', self.trust)
        self.assertEqual(re.findall(r"<a [^>]*linkedin[^>]*>", self.trust),
                         [f'<a href="{about["linkedin_url"]}" rel="noopener noreferrer">'])
        self.assertEqual(self.trust.count('rel="noopener noreferrer"'), 1)
        sec = section(self.trust, "about")
        self.assertIn('<div data-key="about-text">\n' + "".join(f"<p>{html.escape(t, quote=True)}</p>\n" for t in ABOUT_PARAS)
                      + "</div>", sec)
        box = sec[sec.index('<div data-key="about-text">'):]
        self.assertEqual(box[:box.index("</div>")].count("<p>"), 4)
        self.assertIsNone(EMAIL.search(sec))
        self.assertNotIn("dashboard", visible_text(sec).lower())
        empty = bs.render(self.site, about={"linkedin_url": "", "about_text": ""})["trust/index.html"].decode()
        self.assertNotIn('id="about"', empty)
        self.assertNotIn("About and contact", empty)
        for p in PAGES_ALL:
            doc = page(self.out, p)
            self.assertIsNone(re.search(r"<h([1-6])[^>]*>\s*</h\1>", doc), p)
            self.assertIsNone(re.search(r"<a\b[^>]*>\s*</a>", doc), p)
            self.assertNotIn('href=""', doc, p)
        url = "https://www.linkedin.com/in/example-profile"
        files = bs.render(self.site, about={"linkedin_url": url, "about_text": ""})
        doc = files["trust/index.html"].decode("utf-8")
        links = re.findall(r"<a [^>]*linkedin[^>]*>", doc)
        self.assertEqual(links, [f'<a href="{url}" rel="noopener noreferrer">'])
        self.assertEqual(doc.count('rel="noopener noreferrer"'), 1)
        self.assertNotIn('data-key="about-text"', doc)
        self.assertIsNone(re.search(r"<h([1-6])[^>]*>\s*</h\1>", doc))
        doc = bs.render(self.site, about={"linkedin_url": "", "about_text": "Synthetic about text."})["trust/index.html"].decode()
        self.assertIn('<div data-key="about-text">\n<p>Synthetic about text.</p>\n</div>', doc)
        # paragraphs split on blank lines, empty ones dropped, autoescape on
        doc = bs.render(self.site, about={"linkedin_url": "", "about_text": "One <b>&\n\n\n\n  \n\nTwo \"q\""})[
            "trust/index.html"].decode()
        self.assertIn('<div data-key="about-text">\n<p>One &lt;b&gt;&amp;</p>\n<p>Two &#34;q&#34;</p>\n</div>', doc)
        self.assertNotIn("noopener", doc)
        for bad in ({"linkedin_url": "javascript:alert(1)"}, {"linkedin_url": "http://linkedin.com/in/x"},
                    {"linkedin_url": "https://evil.example/in/x"}, {"about_text": "write to someone@example.com"},
                    {"linkedin_url": 3}):
            with self.assertRaises(bs.BuildError, msg=str(bad)):
                bs.render(self.site, about=bad)
        with open(bs.ABOUT_JSON, encoding="utf-8") as f:
            self.assertEqual(json.load(f)["about_text"], "\n\n".join(ABOUT_PARAS))

    def test_ai_pulse_wrapper_and_root_prefix(self):
        doc = page(self.out, "ai-pulse/index.html")
        self.assertIn('<iframe id="ai-frame" class="ai-frame" title="AI Pulse" src="../../ai.html"></iframe>', doc)
        self.assertIn('<noscript><p class="frame-link"><a href="../../ai.html">Open AI Pulse in its own page</a></p></noscript>', doc)
        self.assertIn('<p class="frame-link" data-key="frame-link"><a href="../../ai.html">Open AI Pulse in its own page</a></p>', doc)
        self.assertIn('<li><a href="index.html" aria-current="page">AI Pulse</a></li>', doc)
        self.assertEqual(bs.SITE_ROOT_PREFIX, "../")
        swapped = bs.render(self.site, site_root="")["ai-pulse/index.html"].decode()
        self.assertIn('src="../ai.html"', swapped)
        self.assertEqual(swapped.count('href="../ai.html"'), 2)
        for bad in ("/", "https://example.com/", "..", "../x/", "./"):
            with self.assertRaises(bs.BuildError, msg=bad):
                bs.render(self.site, site_root=bad)
        d = tempfile.mkdtemp(prefix="nextsite-")
        with redirect_stdout(io.StringIO()):
            self.assertEqual(bs.main(["--site", FIXTURE, "--out", os.path.join(d, "o"), "--root-prefix", ""]), 0)
        self.assertIn('src="../ai.html"', page(os.path.join(d, "o"), "ai-pulse/index.html"))
        shutil.rmtree(d)
        js = open(os.path.join(ROOT, "site_src", "static", "site.js"), encoding="utf-8").read()
        self.assertIn("scrollHeight", js)
        self.assertIn('getElementById("ai-frame")', js)
        css = open(os.path.join(ROOT, "site_src", "static", "site.css"), encoding="utf-8").read()
        self.assertRegex(css, r"\.ai-frame\s*\{[^}]*min-height:\s*\d+px")

    def test_ai_html_unchanged(self):
        # #13: was "equal to origin/main" (with the #14 Lessons edit normalised out). #13 Part G changes
        # ai.html on purpose, so the check now pins the expected file: SHA-256 of docs/ai.html with LF line
        # endings, in the working tree and (when git is available) at HEAD. Any other ai.html change fails
        # here until this pin is updated on purpose.
        sha = lambda b: hashlib.sha256(b.replace(b"\r\n", b"\n")).hexdigest()  # noqa: E731
        with open(os.path.join(ROOT, "docs", "ai.html"), "rb") as f:
            self.assertEqual(sha(f.read()), AI_HTML_SHA256)
        if shutil.which("git"):
            r = subprocess.run(["git", "show", "HEAD:docs/ai.html"], cwd=ROOT, capture_output=True)
            if r.returncode == 0:
                self.assertEqual(sha(r.stdout), AI_HTML_SHA256)

    def test_pit_fail_chart_refused(self):
        s = copy.deepcopy(self.site)
        next(c for c in s["charts"] if c["id"] == "correlation_change")["pit_status"] = "fail"
        with self.assertRaisesRegex(bs.BuildError, "correlation_change.*pit_status 'fail'"):
            bs.render(s)

    def test_missing_trust_keys(self):
        for path in (("fragility", "validation", "T2_gain"), ("meta", "pit_status"), ("meta", "universe", "excluded"),
                     ("meta", "engine_versions")):
            s = copy.deepcopy(self.site)
            o = s
            for k in path[:-1]:
                o = o[k]
            del o[path[-1]]
            with self.assertRaisesRegex(bs.BuildError, re.escape(".".join(path))):
                bs.render(s)

    def test_title_case_helper_and_uses(self):
        ct = bs.class_title
        self.assertEqual(ct("FIXED INCOME & CREDIT"), "Fixed Income & Credit")
        self.assertEqual(ct("EQUITIES \u2014 US BROAD"), "Equities \u2014 US Broad")
        self.assertEqual(ct("FX"), "FX")
        self.assertEqual(ct("EQUITIES \u2014 EM ASIA"), "Equities \u2014 EM Asia")
        self.assertEqual(ct("FX (MAJORS)"), "FX (MAJORS)")
        self.assertEqual(ct("Already Title"), "Already Title")
        pf = page(self.out, "performance/index.html")
        heads = [html.unescape(x) for x in re.findall(r'class="gbtn" aria-expanded="true" aria-controls="g-\w+">([^<]+)</button>', pf)]
        self.assertEqual(heads, [tc(g["class_label"]) for g in self.site["performance"]["groups"]])
        rk = page(self.out, "risk/index.html")
        heads = [html.unescape(x) for x in re.findall(r'aria-controls="v-\w+">([^<]+)</button>', rk)]
        self.assertEqual(heads, [tc(g["class_label"]) for g in self.site["risk"]["groups"]])
        ch = {c["id"]: c for c in self.site["charts"]}
        for p, cid in (("index.html", "rag_by_asset_class"), ("risk/index.html", "volatility_by_class")):
            doc = page(self.out, p)
            fig = doc[doc.index(f'aria-labelledby="ex-{cid}"'):]
            labels = set(svg_texts(fig[:fig.index("</figure>")]))
            for r in ch[cid]["rows"]:
                self.assertIn(tc(r["label"]), labels, (cid, r["label"]))
                if tc(r["label"]) != r["label"]:
                    self.assertNotIn(r["label"], labels)

    def test_exhibit_counts(self):
        counts = {p: page(self.out, p).count("<figure") for p in PAGES_ALL}
        self.assertEqual(counts, {"index.html": 2, "performance/index.html": 1, "risk/index.html": 2,
                                  "opportunities/index.html": 0, "ai-pulse/index.html": 0, "trust/index.html": 0})

    def test_accessibility_structure(self):
        for p in PAGES_ALL:
            doc = page(self.out, p)
            h = headings(doc)
            self.assertEqual(h.levels.count(1), 1, p)
            self.assertEqual(h.levels[0], 1, p)
            for a, b in zip(h.levels, h.levels[1:]):
                self.assertLessEqual(b, a + 1, (p, h.levels))
            for tag in ("header", "nav", "main", "footer"):
                self.assertIn(tag, h.tags, (p, tag))
            self.assertIn('<html lang="en">', doc)
            self.assertIn('<a class="skip" href="#main">', doc)
            self.assertIn('<main id="main"', doc)
            for t in h.tables:
                self.assertTrue(t["caption"], (p, t["id"]))
            for th in h.ths:
                self.assertIn(th.get("scope"), ("col", "row", "colgroup", "rowgroup"), (p, th))
            for svg in h.svgs:
                self.assertEqual(svg.get("role"), "img", p)
                self.assertTrue(svg.get("aria-label") or svg.get("aria-labelledby"), p)
            ids = re.findall(r'\sid="([^"]+)"', doc)
            self.assertEqual(len(ids), len(set(ids)), (p, [i for i in ids if ids.count(i) > 1][:5]))
        css = open(os.path.join(ROOT, "site_src", "static", "site.css"), encoding="utf-8").read()
        self.assertRegex(css, r":focus-visible\s*\{[^}]*outline:\s*2px solid")
        self.assertRegex(css, r"prefers-reduced-motion: reduce\)\s*\{[^}]*\{[^}]*animation-duration")
        self.assertRegex(css, r"@media print\s*\{[^}]*\.pill\s*\{\s*border-color:\s*currentColor")
        self.assertRegex(css, r"@media print\s*\{\s*\.skip, \.theme, nav")
        js = open(os.path.join(ROOT, "site_src", "static", "site.js"), encoding="utf-8").read()
        for key in ("ArrowRight", "ArrowLeft", "Home", "End"):
            self.assertIn(f'"{key}"', js)
        self.assertRegex(js, r'beforeprint[\s\S]*querySelectorAll\("details"\)[\s\S]*\.open = true')
        # theme toggle buttons come before the nav in the tab order; tabs keep one tab stop
        base = open(os.path.join(ROOT, "site_src", "templates", "base.html"), encoding="utf-8").read()
        self.assertLess(base.index('data-mode="light"'), base.index('data-mode="system"'))
        self.assertLess(base.index('data-mode="system"'), base.index('<nav aria-label="Main">'))
        self.assertNotRegex(base + "".join(page(self.out, p) for p in PAGES_ALL), r'tabindex="[1-9]')


@unittest.skipUnless(HAVE_LIVE, "live docs/data/site.json not present")
class TrustLive(unittest.TestCase, TrustChecks):
    @classmethod
    def setUpClass(cls):
        cls.site = load(LIVE_SITE)
        cls.out = build_into(cls.site)
        cls.trust = page(cls.out, "trust/index.html")

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(os.path.dirname(cls.out), ignore_errors=True)

    def test_live_counts(self):
        self.assertEqual(len(def_sections(self.trust)), len(self.site["definitions"]))
        u = self.site["meta"]["universe"]
        self.assertEqual(len(re.findall(r'<tr><th scope="row">', section(self.trust, "sources"))), len(u["excluded"]))


# ---- 12c-2: the build fails safe (it runs unattended in the daily workflow) --------------------

def stray_dirs(parent):
    return [n for n in os.listdir(parent) if n.startswith((".next-build-", ".next-old-"))]


class BuildFailSafe(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.mkdtemp(prefix="nextsafe-")
        self.out = os.path.join(self.d, "next")
        with redirect_stdout(io.StringIO()):
            self.assertEqual(bs.main(["--site", FIXTURE, "--out", self.out]), 0)
        self.before = tree(self.out)

    def tearDown(self):
        shutil.rmtree(self.d, ignore_errors=True)

    def run_main(self, site_path):
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = bs.main(["--site", site_path, "--out", self.out])
        return rc, buf.getvalue()

    def assert_untouched(self):
        self.assertEqual(tree(self.out), self.before)
        self.assertEqual(stray_dirs(self.d), [])

    def test_broken_site_json_leaves_output_and_exits_nonzero(self):
        bad_json = os.path.join(self.d, "broken.json")
        with open(bad_json, "w", encoding="utf-8") as f:
            f.write('{"meta": {"price_as_of_date": ')          # truncated file
        site = load(FIXTURE)
        del site["meta"]["pit_status"]
        missing = os.path.join(self.d, "missing.json")
        with open(missing, "w", encoding="utf-8") as f:
            json.dump(site, f)
        for path in (bad_json, missing, os.path.join(self.d, "absent.json")):
            rc, msg = self.run_main(path)
            self.assertEqual(rc, 1, path)
            self.assertIn("ERROR", msg)
            self.assertIn("left unchanged", msg)
            self.assert_untouched()

    def test_unexpected_exception_exits_nonzero(self):
        with mock.patch.object(bs, "render", side_effect=RuntimeError("boom")):
            rc, msg = self.run_main(FIXTURE)
        self.assertEqual(rc, 1)
        self.assertIn("RuntimeError: boom", msg)
        self.assert_untouched()

    def test_failed_swap_restores_previous_output(self):
        real = os.replace
        calls = []

        def flaky(src, dst):
            calls.append((src, dst))
            if os.path.basename(src).startswith(".next-build-"):
                raise OSError("simulated failure while moving the new output in place")
            return real(src, dst)
        with mock.patch.object(bs.os, "replace", side_effect=flaky):
            rc, msg = self.run_main(FIXTURE)
        self.assertEqual(rc, 1)
        self.assertIn("simulated failure", msg)
        self.assertGreaterEqual(len(calls), 3)       # old aside, new in (fails), old back
        self.assert_untouched()

    def test_incomplete_output_refused(self):
        files = bs.render(load(FIXTURE))
        files["trust/index.html"] = b""
        with self.assertRaisesRegex(bs.BuildError, "trust/index.html"):
            bs.write_tree(files, self.out)
        del files["assets/site.js"]
        with self.assertRaisesRegex(bs.BuildError, "assets/site.js"):
            bs.write_tree(files, self.out)
        self.assert_untouched()
        self.assertEqual(len(self.before), 10)

    def test_success_twice_identical_no_stray(self):
        for _ in range(2):
            rc, _ = self.run_main(FIXTURE)
            self.assertEqual(rc, 0)
            self.assert_untouched()

    def test_clock_does_not_matter(self):
        import datetime as real_dt
        import time as real_time
        outs = []
        for year in (2001, 2049):
            class FakeDT(real_dt.datetime):
                @classmethod
                def now(cls, tz=None):
                    return real_dt.datetime(year, 6, 1, 12, 0, 0, tzinfo=tz)

                @classmethod
                def utcnow(cls):
                    return real_dt.datetime(year, 6, 1, 12, 0, 0)

                @classmethod
                def today(cls):
                    return real_dt.datetime(year, 6, 1)

            class FakeDate(real_dt.date):
                @classmethod
                def today(cls):
                    return real_dt.date(year, 6, 1)
            stamp = real_dt.datetime(year, 6, 1).timestamp()
            with mock.patch.object(real_dt, "datetime", FakeDT), mock.patch.object(real_dt, "date", FakeDate), \
                    mock.patch.object(real_time, "time", return_value=stamp), \
                    mock.patch.object(real_time, "time_ns", return_value=int(stamp * 1e9)):
                self.assertEqual(real_dt.datetime.now().year, year)
                outs.append(bs.render(load(FIXTURE)))
        self.assertEqual(outs[0], outs[1])



# ---- 12d: Trend 20D, Expand / Collapse all, Risk class and regime tables, Trust labels ------------

TREND_NOTE = ("Trend 20D: closing prices of the last 20 sessions rebased to the first; each line uses its own "
              "vertical scale.")


def trend_cells(doc):
    """{ticker: (data-tone, aria-label or None, inner html)} of the Trend 20D cells."""
    out = {}
    for tk, body in re.findall(r'<tr data-ticker="([^"]+)">(.*?)</tr>', doc, re.S):
        m = re.search(r'<td class="trend" data-col="trend_20d" data-tone="(\w+)">(.*?)</td>', body, re.S)
        if m:
            lab = re.search(r'aria-label="([^"]+)"', m.group(2))
            out[html.unescape(tk)] = (m.group(1), html.unescape(lab.group(1)) if lab else None, m.group(2))
    return out


class TrendChecks:
    def check_trend(self, site, doc):
        heads = re.findall(r'<th scope="col"[^>]*>(?:<button[^>]*>)?([^<]+)', doc[doc.index('id="perf-table"'):])
        self.assertEqual(heads[:3], ["Instrument", "Trend 20D", "1D"])
        cells = trend_cells(doc)
        rows = site["performance"]["rows"]
        self.assertEqual(set(cells), {r["ticker"] for r in rows})
        n = {"line": 0, "empty": 0, "good": 0, "bad": 0, "neutral": 0}
        for r in rows:
            tone, label, inner = cells[r["ticker"]]
            t = r["trend_20d"]
            colour = r["class_key"] in bs.SIGN_COLOUR_CLASSES and not r.get("level_change")
            if not t:
                self.assertIsNone(label, r["ticker"])
                self.assertIn('<span aria-hidden="true">\u2013</span>', inner)
                self.assertEqual(tone, "neutral")
                n["empty"] += 1
                continue
            n["line"] += 1
            self.assertEqual(label, f"Trend over 20 sessions: from {fmt_num(t[0], 2, signed=True)}% to "
                                    f"{fmt_num(t[-1], 2, signed=True)}%", r["ticker"])
            last = fmt_num(t[-1], 2, signed=True)
            want = ("good" if last.startswith("+") else "bad" if last.startswith("\u2212") else "neutral") if colour else "neutral"
            self.assertEqual(tone, want, r["ticker"])
            n[tone] += 1
            self.assertEqual(inner.count("<polyline"), 1)
            self.assertEqual(len(re.search(r'points="([^"]+)"', inner).group(1).split()), 20)
        self.assertEqual(doc.count(TREND_NOTE), 1)
        self.assertNotIn("Exposure ccy", doc)                    # B3 stopped: see the 12d report
        return n


class PerfTrendFixture(unittest.TestCase, TrendChecks):
    @classmethod
    def setUpClass(cls):
        cls.site = load(FIXTURE)
        cls.out = build_into(cls.site)
        cls.pf = page(cls.out, "performance/index.html")

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(os.path.dirname(cls.out), ignore_errors=True)

    def test_trend_column(self):
        n = self.check_trend(self.site, self.pf)
        self.assertGreater(n["empty"], 0)
        self.assertGreater(n["good"], 0)
        self.assertGreater(n["bad"], 0)
        self.assertGreater(n["neutral"], 0)

    def test_dagger_and_neutral_classes_not_coloured(self):
        cells = trend_cells(self.pf)
        for r in self.site["performance"]["rows"]:
            if r.get("level_change") or r["class_key"] not in bs.SIGN_COLOUR_CLASSES:
                self.assertEqual(cells[r["ticker"]][0], "neutral", r["ticker"])

    def test_bad_trend_fails_the_build(self):
        site = copy.deepcopy(self.site)
        site["performance"]["rows"][0]["trend_20d"] = None
        with self.assertRaises(bs.BuildError):
            bs.render(site)
        del site["performance"]["rows"][0]["trend_20d"]
        with self.assertRaises(bs.BuildError):
            bs.render(site)


@unittest.skipUnless(HAVE_LIVE, "live site.json of schema 1.1 not present")
class PerfTrendLive(unittest.TestCase, TrendChecks):
    def test_trend_column(self):
        site = load(LIVE_SITE)
        out = build_into(site)
        n = self.check_trend(site, page(out, "performance/index.html"))
        self.assertGreaterEqual(n["line"], 20)
        PerfTrendLive.counts = n
        shutil.rmtree(os.path.dirname(out), ignore_errors=True)


GROUPED = (("performance/index.html", "perf-table", "g-"), ("risk/index.html", "vol-table", "v-"))


class ExpandCollapseStatic(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.site = load(FIXTURE)
        cls.out = build_into(cls.site)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(os.path.dirname(cls.out), ignore_errors=True)

    def test_buttons_hidden_without_scripts_and_controls_exist(self):
        n_tables = 0
        for p in PAGES_ALL:
            doc = page(self.out, p)
            n_gbtn = len(re.findall(r'class="gbtn"', doc))
            ctls = re.findall(r'<div class="grp-ctl" data-table="([\w-]+)" hidden>(.*?)</div>', doc, re.S)
            if n_gbtn:
                n_tables += len(ctls)
            self.assertEqual(bool(n_gbtn), bool(ctls), p)       # every grouped table has the two buttons
            for table_id, inner in ctls:
                ids = re.findall(r'<tbody id="([\w-]+)" class="grows">', doc[doc.index(f'id="{table_id}"'):
                                                                            doc.index("</table>", doc.index(f'id="{table_id}"'))])
                btns = re.findall(r'<button type="button" class="grp-all" data-grp="(\w+)" aria-controls="([^"]+)">'
                                  r'([^<]+)<span class="vh">([^<]+)</span></button>', inner)
                self.assertEqual([(b[0], b[2] + b[3]) for b in btns],
                                 [("expand", "Expand all classes"), ("collapse", "Collapse all classes")])
                for b in btns:
                    self.assertEqual(b[1].split(), ids)
                self.assertTrue(ids)
                self.assertIsNone(re.search(r"<tbody[^>]*\shidden", doc))
        self.assertEqual(n_tables, 2)

    def test_print_css_and_script(self):
        css = open(os.path.join(ROOT, "site_src", "static", "site.css"), encoding="utf-8").read()
        pr = css[css.rindex("@media print"):]
        self.assertIn(".grp-ctl { display: none !important; }", pr)
        self.assertIn("tbody.grows[hidden] { display: table-row-group !important; }", pr)
        js = open(os.path.join(ROOT, "site_src", "static", "site.js"), encoding="utf-8").read()
        self.assertIn('ctls[c].hidden = false', js)
        self.assertIn('btn.setAttribute("aria-expanded", String(open))', js)


@unittest.skipUnless(BROWSER, "no headless Edge / Chrome found (set BROWSER_BIN)")
class ExpandCollapseHeadless(unittest.TestCase):
    """Collapse all hides every group's rows and sets aria-expanded=false; Expand all shows them again."""

    def test_both_pages(self):
        out = build_into(load(FIXTURE))
        host = os.path.join(os.path.dirname(out), "host.html")
        frames = "".join(f'<iframe src="next/{p}" style="width:1100px;height:600px;border:0"></iframe>' for p, _, _ in GROUPED)
        tids = json.dumps([t for _, t, _ in GROUPED])
        script = (
            "function vis(d,t){var rs=d.querySelectorAll('#'+t+' tbody.grows tr'),v=0;"
            "for(var i=0;i<rs.length;i++){if(rs[i].getClientRects().length)v++;}return [v,rs.length];}"
            "function exp(d,t){return Array.prototype.map.call(d.querySelectorAll('#'+t+' .gbtn'),"
            "function(b){return b.getAttribute('aria-expanded');}).join(',');}"
            "window.onload=function(){var fs=document.querySelectorAll('iframe'),T=" + tids + ",r=[];"
            "for(var i=0;i<fs.length;i++){var d=fs[i].contentDocument,t=T[i];"
            "var c=d.querySelector('.grp-ctl[data-table='+t+']');var a=[c.hidden,vis(d,t)];"
            "c.querySelector('[data-grp=collapse]').click();a.push(vis(d,t),exp(d,t));"
            "c.querySelector('[data-grp=expand]').click();a.push(vis(d,t),exp(d,t));r.push(a);}"
            "document.getElementById('out').textContent=JSON.stringify(r);};")
        with open(host, "w", encoding="utf-8") as f:
            f.write(f"<!DOCTYPE html><html><body>{frames}<pre id=\"out\"></pre><script>{script}</script></body></html>")
        res = subprocess.run([BROWSER, "--headless=new", "--disable-gpu", "--allow-file-access-from-files",
                              "--hide-scrollbars", "--virtual-time-budget=5000", "--window-size=1200,1400",
                              "--dump-dom", "file:///" + host.replace(os.sep, "/")],
                             capture_output=True, text=True, timeout=120)
        m = re.search(r'<pre id="out">(.*?)</pre>', res.stdout, re.S)
        self.assertIsNotNone(m, res.stdout[-500:] + res.stderr[-500:])
        rows = json.loads(html.unescape(m.group(1)))
        self.assertEqual(len(rows), 2)
        for hidden, before, collapsed, exp_c, expanded, exp_e in rows:
            self.assertFalse(hidden)                              # shown once the script runs
            self.assertGreater(before[1], 0)
            self.assertEqual(before[0], before[1])                # all open on load
            self.assertEqual(collapsed[0], 0)
            self.assertEqual(set(exp_c.split(",")), {"false"})
            self.assertEqual(expanded[0], expanded[1])
            self.assertEqual(set(exp_e.split(",")), {"true"})
        shutil.rmtree(os.path.dirname(out))


class RiskTablesChecks:
    def check_tables(self, site, risk):
        n = 0
        # D1: fragility by class (placed between the system panel and the 44-name table)
        self.assertLess(risk.index('id="frag-groups"'), risk.index('id="frag-table"'))
        groups = table(risk, "frag-groups")
        self.assertEqual(len(groups), len(site["fragility"]["groups"]))
        for (attrs, head, c, cells), g in zip(groups, site["fragility"]["groups"]):
            self.assertIn(f'data-class="{g["class_key"]}"', attrs)
            self.assertEqual(head, tc(g["class_label"]))
            self.assertEqual(c["n"], f"{fmt_num(g['score']['n'], 0)} of {fmt_num(g['n_total'], 0)}")
            self.assertEqual(c["median"], fmt_num(g["score"]["median"], 1) if g["score"]["median"] is not None else "n/a")
            self.assertRegex(c["median"], r"^(\d+\.\d|n/a)$")            # 12d-fix: never a whole number
            self.assertEqual(c["top"], g["highest"]["name"] + g["highest"]["ticker"])
            self.assertEqual(c["top_score"], fmt_num(g["highest"]["score"], 1))
            n += 5
        rule = site["definitions"]["group_median"]["formula"]
        self.assertIn(f'<p class="notes" data-key="frag-groups-rule">Median: {html.escape(rule, quote=False)} '
                      f'<a href="#how-fragility">How this is calculated</a></p>', risk)
        self.assertIn('id="how-fragility"', risk)
        # D2: regime statistics and crisis episodes, after the regime panel
        rh = site["regime_history"]
        self.assertLess(risk.index('data-key="regime-label"'), risk.index('id="regime-stats"'))
        self.assertIn(f'Regime statistics, {html.escape(rh["years_label"], quote=False)}</caption>', risk)
        st = table(risk, "regime-stats")
        self.assertEqual(len(st), 3)
        for (attrs, head, c, _), s in zip(st, rh["stats"]):
            self.assertEqual(head, s["label"])
            self.assertEqual([c["sessions"], c["pct_time"], c["spells"], c["mean_length"], c["median_length"]],
                             [fmt_num(s["sessions"], 0, thousands=True), fmt_num(s["pct_time"], 1) + "%",
                              fmt_num(s["spells"], 0, thousands=True), fmt_num(s["mean_length"], 1),
                              fmt_num(s["median_length"], 1)])
            self.assertRegex(c["median_length"], r"^\d+\.\d$")         # 12d-fix: 1 dp, never a whole number
            self.assertRegex(c["mean_length"], r"^\d+\.\d$")
            n += 6
        ep = table(risk, "regime-episodes")
        want = list(reversed(rh["episodes"]))
        self.assertEqual(len(ep), max(1, len(want)))
        for (attrs, head, c, _), e in zip(ep, want):
            self.assertEqual(head, e["range"])
            self.assertEqual((c["sessions"], c["peak_dd"]),
                             (fmt_num(e["sessions"], 0, thousands=True), fmt_num(e["peak_dd_pct"], 1) + "%"))
            n += 3
        lim = site["definitions"]["regime_statistics"]["limitations"]
        self.assertIn(html.escape(" ".join(lim + [rh["history_note"]]), quote=False), risk)
        d = site["definitions"]["crisis_episodes"]
        self.assertIn(html.escape(" ".join([d["formula"]] + d["limitations"]), quote=False), risk)
        for k in ("regime_statistics", "crisis_episodes", "group_median"):
            self.assertIn(f'href="../trust/index.html#def-{k}"', risk)
        return n


class RiskTablesFixture(unittest.TestCase, RiskTablesChecks):
    def test_tables_equal_site_json(self):
        site = load(FIXTURE)
        out = build_into(site)
        risk = page(out, "risk/index.html")
        self.assertGreaterEqual(self.check_tables(site, risk), 40)
        self.assertEqual(len(re.findall(r"<figure", risk)), 2)          # no new exhibit
        shutil.rmtree(os.path.dirname(out), ignore_errors=True)

    def test_null_regime_history_fails_the_build(self):
        site = load(FIXTURE)
        site["regime_history"] = None
        with self.assertRaises(bs.BuildError):
            bs.render(site)


@unittest.skipUnless(HAVE_LIVE, "live site.json of schema 1.1 not present")
class RiskTablesLive(unittest.TestCase, RiskTablesChecks):
    """D3: the new tables equal site.json, and the regime tables equal the legacy Regime tab cells."""

    def test_tables_and_legacy_cells(self):
        site = load(LIVE_SITE)
        out = build_into(site)
        risk = page(out, "risk/index.html")
        RiskTablesLive.n_site = self.check_tables(site, risk)
        with open(LIVE_HTML, encoding="utf-8") as fh:
            lg = fh.read()
        a = lg.index("REGIME STATISTICS")
        blk = lg[a:lg.index("</table>", a)]
        label = re.search(r"REGIME STATISTICS \u2014 ([^<]+)</div>", blk).group(1)
        self.assertEqual(label, site["regime_history"]["years_label"])
        old = [[html.unescape(t) for t in re.findall(r"<td[^>]*>(.*?)</td>", tr)] for tr in re.findall(r"<tr><td.*?</tr>", blk)]
        equal, differ = 1, []
        for o, (_, head, c, _) in zip(old, table(risk, "regime-stats")):
            new = [head, c["sessions"], c["pct_time"], c["spells"], c["mean_length"], c["median_length"]]
            for i, (x, y) in enumerate(zip(o, new)):
                if x == y.replace(MINUS, "-") or (i == 5 and float(x) == float(y)):   # median "18" = "18.0"
                    equal += 1
                else:
                    differ.append((o[0], i, x, y))
        note = re.search(r"Lengths in NYSE sessions\. (.*?)</div>", lg[a:]).group(1)
        self.assertEqual(note, site["regime_history"]["history_note"])
        equal += 1
        b = lg.index("CRISIS EPISODES")
        eb = lg[b:lg.index("</table>", b)]
        oe = [[html.unescape(re.sub(r"<[^>]+>", "", t)) for t in re.findall(r"<td[^>]*>(.*?)</td>", tr)]
              for tr in re.findall(r"<tr><td.*?</tr>", eb)]
        ne = table(risk, "regime-episodes")
        self.assertEqual(len(oe), len(ne))
        for o, (_, head, c, _) in zip(oe, ne):
            for i, (x, y) in enumerate(zip(o, [head, c["sessions"], c["peak_dd"]])):
                if x == y.replace(MINUS, "-").replace("\u2212", "-"):
                    equal += 1
                else:
                    differ.append(("episode " + o[0], i, x, y))
        # a difference is allowed only where the legacy page rounds a half to even (median length "4" vs "4.5")
        for name, i, x, y in differ:
            self.assertEqual(i, 5, (name, x, y))
            self.assertEqual(f"{float(y):.0f}", x, (name, x, y))
            self.assertEqual(abs(float(x) - float(y)), 0.5, (name, x, y))
        RiskTablesLive.n_legacy, RiskTablesLive.n_differ = equal, differ
        shutil.rmtree(os.path.dirname(out), ignore_errors=True)


class MedianOneDecimal(unittest.TestCase):
    """12d-fix: Stressed median length renders as 4.5 (fixture value 4.5, a half case)."""

    def test_stressed_median_4_5(self):
        site = load(FIXTURE)
        self.assertEqual([s["median_length"] for s in site["regime_history"]["stats"] if s["key"] == "Stressed"], [4.5])
        out = build_into(site)
        risk = page(out, "risk/index.html")
        cells = {head: c for _, head, c, _ in table(risk, "regime-stats")}
        self.assertEqual(cells["Stressed"]["median_length"], "4.5")
        self.assertEqual(cells["Moderate"]["median_length"], "6.5")
        self.assertEqual(cells["Crisis"]["median_length"], "2.5")
        for _, _, c, _ in table(risk, "frag-groups"):
            self.assertRegex(c["median"], r"^\d+\.\d$")
        shutil.rmtree(os.path.dirname(out), ignore_errors=True)


class TrustTitleCase(unittest.TestCase):
    def test_stress_and_fragility_class_labels(self):
        site = load(FIXTURE)
        out = build_into(site)
        risk = page(out, "risk/index.html")
        for _, _, c, cells in table(risk, "stress-table"):
            self.assertTrue(cells[1])
        stress = {r["ticker"]: r for r in site["risk"]["stress"]["rows"]}
        for attrs, _, _, cells in table(risk, "stress-table"):
            tk = html.unescape(re.search(r'data-ticker="([^"]+)"', attrs).group(1))
            self.assertEqual(cells[1], tc(stress[tk]["class_label"]))
        shutil.rmtree(os.path.dirname(out), ignore_errors=True)



# ---- 11d: What changed since the previous session (Overview) ---------------------------------------

def wc_section(doc):
    a = doc.index('<section class="block what-changed" id="what-changed"')
    return doc[a:doc.index("</section>", a)]


class WhatChangedChecks:
    def check_strip(self, site, doc):
        wc = site["what_changed"]
        sec = wc_section(doc)
        self.assertIn('<h2 id="wc-title">What changed since the previous session</h2>', sec)
        self.assertIn(f'<caption id="wc-cap">Previous price date {wc["previous_date"]}; current price date '
                      f'{wc["current_date"]}</caption>', sec)
        heads = re.findall(r'<th scope="col"[^>]*>([^<]+)</th>', sec)
        self.assertEqual(heads, ["Measure", "Previous", "Now", "Change"])
        got = re.findall(r'<tr data-key="(\w+)"><th scope="row">(.*?)</th><td class="n" data-col="previous">(.*?)</td>'
                         r'<td class="n" data-col="current">(.*?)</td><td class="n" data-col="change">(.*?)</td></tr>', sec)
        self.assertEqual([g[0] for g in got], [r["key"] for r in wc["rows"]])
        n = 0
        for (key, label, prev, cur, chg), r in zip(got, wc["rows"]):
            def show(v):
                return v if isinstance(v, str) else fmt_num(v, r["dp"] if r["dp"] is not None else 0)
            self.assertEqual(html.unescape(label), r["label"])
            self.assertEqual((html.unescape(prev), html.unescape(cur)), (show(r["previous"]), show(r["current"])), key)
            if r["change"] is None or r["dp"] is None:
                self.assertEqual(chg, "", key)
            else:
                self.assertEqual(chg, fmt_num(r["change"], r["dp"], signed=True), key)
                if r["change"] == 0:
                    self.assertEqual(chg, "0" if r["dp"] == 0 else "0." + "0" * r["dp"])
                else:
                    self.assertIn(chg[0], ("+", MINUS), key)
            n += 3
        items = [html.unescape(x) for x in re.findall(r"<li>(.*?)</li>", sec)]
        if wc["events"]:
            self.assertEqual(items, wc["events"])                     # same order as site.json
            self.assertNotIn('data-key="wc-none"', sec)
        else:
            self.assertEqual(items, [])
            self.assertIn(f'<p class="notes" data-key="wc-none">No state changes since {wc["previous_date"]}.</p>', sec)
        self.assertIn('<a href="trust/index.html#def-what_changed">How this is calculated'
                      '<span class="vh">: What changed since the previous session</span></a>', sec)
        self.assertNotIn("dashboard", sec.lower())
        # placed under the key-number strip, before the definitions and the two exhibits
        self.assertLess(doc.index('aria-label="Key numbers"'), doc.index('id="what-changed"'))
        self.assertLess(doc.index('id="what-changed"'), doc.index('id="definitions"'))
        self.assertEqual(len(re.findall(r"<figure", doc)), 2)
        return n


class WhatChangedFixture(unittest.TestCase, WhatChangedChecks):
    @classmethod
    def setUpClass(cls):
        cls.site = load(FIXTURE)
        cls.out = build_into(cls.site)
        cls.ov = page(cls.out, "index.html")

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(os.path.dirname(cls.out), ignore_errors=True)

    def test_cells_events_link(self):
        self.assertGreaterEqual(self.check_strip(self.site, self.ov), 40)
        self.assertIn("S&amp;P Aerospace &amp; Defence &lt;test&gt; (T01)", wc_section(self.ov))   # escaped
        trust = page(self.out, "trust/index.html")
        self.assertIn('id="def-what_changed"', trust)                  # the link resolves

    def test_no_events_sentence(self):
        site = copy.deepcopy(self.site)
        site["what_changed"]["events"] = []
        doc = bs.render(site)["index.html"].decode("utf-8")
        self.check_strip(site, doc)
        self.assertIn(f'No state changes since {site["what_changed"]["previous_date"]}.', doc)

    def test_null_or_missing_renders_nothing(self):
        for mode in ("null", "missing"):
            site = copy.deepcopy(self.site)
            if mode == "null":
                site["what_changed"] = None
            else:
                del site["what_changed"]
                del site["previous"]
            doc = bs.render(site)["index.html"].decode("utf-8")
            self.assertNotIn("what-changed", doc, mode)
            self.assertNotIn("What changed since", doc, mode)
            self.assertNotIn("wc-", doc, mode)

    def test_bad_rows_fail_the_build(self):
        site = copy.deepcopy(self.site)
        del site["what_changed"]["rows"][0]["change"]
        with self.assertRaises(bs.BuildError):
            bs.render(site)


@unittest.skipUnless(HAVE_LIVE, "live site.json of schema 1.1 not present")
class WhatChangedLive(unittest.TestCase, WhatChangedChecks):
    def test_strip(self):
        site = load(LIVE_SITE)
        if site.get("what_changed") is None:
            self.skipTest("live site.json has no what_changed (written before #11d, or no earlier file / stale): "
                          "re-check after the next daily run")
        out = build_into(site)
        self.check_strip(site, page(out, "index.html"))
        shutil.rmtree(os.path.dirname(out), ignore_errors=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
