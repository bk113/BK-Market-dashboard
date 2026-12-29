"""Task #12a: tools/build_site.py (new site under docs/next/, decision D30).

Runs on tests/fixtures/site_min.json (synthetic numbers, same keys as docs/data/site.json), so it
needs no live file. When docs/data/site.json and docs/index.html exist, the live build is also
compared with the legacy page (Performance table cells and the key-number strip).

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
from html.parser import HTMLParser

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tools"))
import build_site as bs  # noqa: E402
from next_charts import fmt_num  # noqa: E402

FIXTURE = os.path.join(ROOT, "tests", "fixtures", "site_min.json")
LIVE_SITE = os.path.join(ROOT, "docs", "data", "site.json")
LIVE_HTML = os.path.join(ROOT, "docs", "index.html")
HAVE_LIVE = os.path.exists(LIVE_SITE) and os.path.exists(LIVE_HTML)
NOTICE = "personal research, not investment advice, not for sale"
# compliance wording in _disclosure.html (legacy About text -> new site)
DISCLOSURE_WORDING = [("This dashboard is a personal", "These notes are a personal"),
                      ("Nothing on this dashboard constitutes", "Nothing on this site constitutes"),
                      ("This dashboard is hosted publicly", "This site is hosted publicly"),
                      ("project . It is built and maintained", "project . They are built and maintained")]
BROWSERS = [os.environ.get("BROWSER_BIN", ""),
            r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
            r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
            r"C:\Program Files\Google\Chrome\Application\chrome.exe",
            "/usr/bin/google-chrome", "/usr/bin/chromium", "/usr/bin/chromium-browser"]
BROWSER = next((b for b in BROWSERS if b and os.path.isfile(b)), None)
MINUS = "\u2212"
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
    out = {}
    for key, k, v, s in re.findall(r'<li data-key="(\w+)"><span class="k">(.*?)</span><span class="v">(.*?)</span>'
                                   r'(?:<span class="s">(.*?)</span>)?', doc):
        out[key] = (html.unescape(v), html.unescape(s))
    return out


def perf_cells(doc):
    """{ticker: {col: text}} from the built Performance table."""
    out = {}
    for tk, body in re.findall(r'<tr data-ticker="([^"]+)">(.*?)</tr>', doc, re.S):
        cells = {c: html.unescape(t) for c, t in re.findall(r'<td class="n" data-col="(\w+)" data-v="[^"]*">(.*?)</td>', body)}
        sig = re.search(r'<td class="sig" data-col="signal"[^>]*><span aria-hidden="true">(.)</span> (\w+)</td>', body)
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

def expected_titles(site):
    ch = {c["id"]: c for c in site["charts"]}
    rag = ch["rag_by_asset_class"]
    rows = rag["rows"]
    lo = min(rows, key=lambda r: (r["pct"], rows.index(r)))
    hi = max(rows, key=lambda r: (r["pct"], -rows.index(r)))
    t_rag = (f"{rag['title_facts']['n_stressed']} of {rag['title_facts']['n_instruments']} instruments carry an "
             f"AMBER or RED signal; by class the share runs from {fmt_num(lo['pct'], 0)}% ({lo['label']}) to "
             f"{fmt_num(hi['pct'], 0)}% ({hi['label']})")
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
        for name in ("base.html", "overview.html", "performance.html", "stub.html"):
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
            (st["rag"][0], " / ".join(fmt_num(ov["rag_counts"][k], 0) for k in ("red", "amber", "green"))),
            (st["rag"][1], f"of {fmt_num(ov['rag_counts']['total'], 0)} instruments"),
        ]
        for got, exp in checks:
            self.assertEqual(got, exp)
            n += 1
        texts = svg_texts(self.ov)
        rag = next(c for c in site["charts"] if c["id"] == "rag_by_asset_class")
        for r in rag["rows"]:
            self.assertIn(f"{fmt_num(r['pct'], 0)}% ({fmt_num(r['n_stressed'], 0)})", texts)
            self.assertIn(r["label"], texts)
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
        for p in ("index.html", "performance/index.html", "risk/index.html", "trust/index.html"):
            text = visible_text(page(self.out, p)).lower()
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
            nav = re.findall(r'<li><a href="([^"]+)"', doc)
            self.assertEqual(len(nav), 6, rel_path)
            self.assertEqual(doc.count('aria-current="page"'), 1, rel_path)
            for h in hrefs:
                if h.startswith(("http://", "https://", "#")):
                    continue
                self.assertFalse(h.startswith("/"), (rel_path, h))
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

    def test_stubs_and_layout(self):
        for p in ("risk", "opportunities", "ai-pulse", "trust"):
            doc = page(self.out, f"{p}/index.html")
            self.assertIn("Not built yet", doc)
            self.assertNotIn("<figure", doc)
        for p in ("index.html", "performance/index.html"):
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
        for doc in (self.ov, self.pf):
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
        self.assertNotIn(" hidden", doc)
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
        self.assertGreater(self.ratio("#000000", "#ffffff"), 20.9)


@unittest.skipUnless(HAVE_LIVE, "docs/data/site.json / docs/index.html not present")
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
        checks += [(st["rag"][0], " / ".join(rag[:3])), (st["rag"][1], f"of {rag[3]} instruments")]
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
            "var ss=d.querySelectorAll('svg.kit-chart');for(var j=0;j<ss.length;j++){"
            "var k=ss[j].getBoundingClientRect().width/ss[j].viewBox.baseVal.width;"
            "var ts=ss[j].querySelectorAll('text');for(var t=0;t<ts.length;t++){"
            "m=Math.min(m,parseFloat(ts[t].getAttribute('font-size'))*k);}}"
            "r.push([fs[i].getAttribute('src'),e.scrollWidth,e.clientWidth,ss.length,m]);}"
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
        self.assertEqual(n_charts, 3)
        shutil.rmtree(os.path.dirname(out))


if __name__ == "__main__":
    unittest.main(verbosity=2)
