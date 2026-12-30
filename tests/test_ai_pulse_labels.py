"""AI Pulse labels and manual content (fix/ai-pulse-and-stress, Task #8).
Synthetic fixtures only; no network. The expiry tests run the page's own
manual-expiry JavaScript block in node (skipped when node is not installed).

Run: python -m unittest tests.test_ai_pulse_labels -v
"""
import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import unittest

import numpy as np
import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
_spec = importlib.util.spec_from_file_location("fetch_ai_pulse", os.path.join(ROOT, "scripts", "fetch_ai_pulse.py"))
ap = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(ap)

AI_HTML = os.path.join(ROOT, "docs", "ai.html")
MANUAL_JSON = os.path.join(ROOT, "docs", "data", "manual_indicators.json")
SCRIPT = os.path.join(ROOT, "scripts", "fetch_ai_pulse.py")


def _html():
    with open(AI_HTML, encoding="utf-8") as fh:
        return fh.read()


def _visible(html):
    """Page text outside <script>/<style> and comments."""
    html = re.sub(r"<script>.*?</script>|<style>.*?</style>|<!--.*?-->", " ", html, flags=re.S)
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html))


class VolLabels(unittest.TestCase):
    def test_each_vol_number_is_labelled_for_what_it_is(self):
        h = _html()
        for lab in ("Pooled daily-return std, all names x sqrt(252)",
                    "Mean of per-name 21D vol",
                    "Median of per-name 21D vol",
                    "Equal-weight basket vol"):
            self.assertIn(lab, h)
        self.assertNotIn("Basket vol, 21D annualised", h)
        self.assertNotIn("Same calculation applied to the basket", h)
        self.assertIn('id="ewVolVal"', h)
        self.assertIn("data.basket_ew_ann_vol_21d_pct", h)
        self.assertIn("'mean name vol '", h)

    def test_one_footnote_defines_all_four(self):
        h = _html()
        m = re.search(r'<p class="section-note vol-footnote" id="volFootnote">(.*?)</p>', h, re.S)
        self.assertIsNotNone(m)
        fn = m.group(1)
        for lab in ("Pooled daily-return std", "Mean of per-name 21D vol",
                    "Median of per-name 21D vol", "Equal-weight basket vol", "21"):
            self.assertIn(lab, fn)
        self.assertEqual(h.count('id="volFootnote"'), 1)

    def test_json_keys_kept_and_new_keys_added(self):
        with open(SCRIPT, encoding="utf-8") as fh:
            src = fh.read()
        for k in ("basket_avg_ann_vol_21d_pct", "basket_n_equity_names", "vol_21d_ann"):
            self.assertIn(f'"{k}"', src)
        for k in ("basket_ew_ann_vol_21d_pct", "basket_mean_name_vol_21d_pct",
                  "basket_median_name_vol_21d_pct", "basket_vol_window_returns", "basket_vol_n_names"):
            self.assertIn(f'"{k}": vol_measures[', src)


class TrueBasketVol(unittest.TestCase):
    def _set(self):
        idx = pd.bdate_range("2026-01-02", periods=80)
        rng = np.random.default_rng(3)
        common = rng.normal(0, 0.02, len(idx))
        closes = {}
        for i, t in enumerate(["AAA", "BBB", "CCC", "DDD"]):
            r = common + rng.normal(0, 0.01 * (i + 1), len(idx))
            closes[t] = pd.Series(100 * np.cumprod(1 + r), index=idx)
        return closes

    def test_four_measures_on_synthetic_set(self):
        closes = self._set()
        rets = {t: c.pct_change().dropna().tail(21) for t, c in closes.items()}
        vols = [round(float(r.std() * np.sqrt(252) * 100), 2) for r in rets.values()]
        m = ap.basket_vol_measures(closes, vols)
        pooled = np.std(np.concatenate([r.values for r in rets.values()])) * np.sqrt(252) * 100
        ew = pd.DataFrame(rets).mean(axis=1).std(ddof=1) * np.sqrt(252) * 100
        self.assertAlmostEqual(m["pooled_std"], round(pooled, 2), places=6)
        self.assertAlmostEqual(m["ew_basket_vol"], round(ew, 2), places=6)
        self.assertAlmostEqual(m["mean_name_vol"], round(np.mean(vols), 2), places=6)
        self.assertAlmostEqual(m["median_name_vol"], round(np.median(vols), 2), places=6)
        self.assertEqual((m["n_names"], m["window"]), (4, 21))
        # Diversification: the equal-weight basket is less volatile than its names.
        self.assertLess(m["ew_basket_vol"], m["mean_name_vol"])
        self.assertLess(m["ew_basket_vol"], m["pooled_std"])

    def test_identical_names_give_equal_measures(self):
        idx = pd.bdate_range("2026-01-02", periods=60)
        c = pd.Series(100 * np.cumprod(1 + np.random.default_rng(1).normal(0, 0.02, 60)), index=idx)
        v = round(float(c.pct_change().dropna().tail(21).std() * np.sqrt(252) * 100), 2)
        m = ap.basket_vol_measures({"A": c, "B": c.copy()}, [v, v])
        self.assertAlmostEqual(m["ew_basket_vol"], v, places=2)
        self.assertAlmostEqual(m["mean_name_vol"], v, places=2)

    def test_non_us_name_carried_to_us_dates(self):
        idx = pd.bdate_range("2026-01-02", periods=40)
        us = pd.Series(np.linspace(100, 120, 40), index=idx)
        kr = pd.Series(np.linspace(50, 70, 40), index=idx).drop(idx[-3])   # Korea closed one US day
        m = ap.basket_vol_measures({"US1": us, "KR1": kr}, [1.0, 1.0], non_us={"KR1"})
        self.assertIsNotNone(m["ew_basket_vol"])
        self.assertEqual(m["n_names"], 2)


class ManualExpiry(unittest.TestCase):
    NODE = shutil.which("node")

    def _run(self, calls):
        if not self.NODE:
            self.skipTest("node not installed")
        h = _html()
        m = re.search(r"(const MANUAL_MAX_AGE_DAYS.*?)// \(END manual-expiry\)", h, re.S)
        self.assertIsNotNone(m, "manual-expiry block not found in ai.html")
        js = m.group(1) + "\nconsole.log(JSON.stringify([" + ",".join(calls) + "]));\n"
        out = subprocess.run([self.NODE, "-e", js], capture_output=True, text=True, encoding="utf-8", timeout=30)
        self.assertEqual(out.returncode, 0, out.stderr)
        return json.loads(out.stdout)

    def test_expiry_at_59_60_61_days(self):
        now = "new Date('2026-12-29T09:00:00Z')"
        r = self._run([f"manualAsOfStatus('2026-10-31', {now})",     # 59 days
                       f"manualAsOfStatus('2026-10-30', {now})",     # 60 days
                       f"manualAsOfStatus('2026-10-29', {now})"])    # 61 days
        self.assertEqual([x["ageDays"] for x in r], [59, 60, 61])
        self.assertEqual([x["show"] for x in r], [True, True, False])
        self.assertEqual(r[2]["line"], "Not shown: no data, or as-of 29 Oct 2026 older than 60 days")

    def test_never_populated_is_not_shown(self):
        now = "new Date('2026-12-29T09:00:00Z')"
        r = self._run([f"manualAsOfStatus(null, {now}, false)",
                       f"manualAsOfStatus('2026-12-20', {now}, false)",
                       f"manualAsOfStatus(null, {now}, true)"])
        self.assertEqual([x["show"] for x in r], [False, False, False])
        self.assertTrue(all(x["line"].startswith("Not shown: no data, or as-of") for x in r))

    def test_sep_2026_tables_collapse_today_label_used(self):
        now = "new Date('2026-12-29T09:00:00Z')"
        r = self._run([f"manualAsOfStatus('2026-09-30', {now}, true, 'Sep 2026')"])
        self.assertFalse(r[0]["show"])
        self.assertEqual(r[0]["line"], "Not shown: no data, or as-of Sep 2026 older than 60 days")

    def test_no_hard_coded_today(self):
        h = _html()
        self.assertIn("applyManualExpiry(new Date())", h)
        self.assertIn("renderManualIndicators(items, now = new Date())", h)

    def test_every_manual_block_has_an_as_of_date(self):
        h = _html()
        blocks = re.findall(r'<div class="manual-block" data-asof="([^"]*)"', h)
        self.assertEqual(len(blocks), 3)          # Privates, Circular deals, Lessons (#14)
        for d in blocks:
            self.assertRegex(d, r"^\d{4}-\d{2}-\d{2}$")
        # The tables' content is still in the file (hidden, not deleted).
        self.assertIn("Anthropic", h)
        self.assertIn("Oracle</td>", h)
        with open(MANUAL_JSON, encoding="utf-8") as fh:
            items = json.load(fh)
        self.assertTrue(all("date" in it for it in items))


class LessonsManualBlock(unittest.TestCase):
    """#14 (AI-1): the Lessons section uses the same 60-day manual-content rule as
    Privates and Circular deals, through the existing manualAsOfStatus()."""
    NODE = shutil.which("node")

    def _section(self, sid):
        m = re.search(r'<section id="%s">(.*?)</section>' % sid, _html(), re.S)
        self.assertIsNotNone(m, sid)
        return m.group(1)

    def test_lessons_block_markup(self):
        sec = self._section("watch")
        h2, rest = sec.split("</h2>", 1)
        self.assertIn('<span class="badge badge-static">Manual \u00b7 as of Oct 2026</span>', h2)
        self.assertNotIn("Narrative", h2)
        self.assertIn("Lessons for AI investors", h2)                 # heading stays outside the wrapper
        self.assertIn("<!-- Manual block: as-of = data-asof", rest)
        m = re.search(r'<div class="manual-block" data-asof="([^"]*)" data-asof-label="([^"]*)">', rest)
        self.assertIsNotNone(m)
        self.assertEqual(m.groups(), ("2026-10-29", "Oct 2026"))
        inner = rest[m.end():]
        # intro and all 13 lessons sit inside the wrapper; nothing deleted
        self.assertIn("Recurring patterns in how AI-related results", inner)
        self.assertEqual(inner.count('<div class="lesson">'), 13)
        self.assertEqual(rest[:m.start()].count('<div class="lesson">'), 0)
        self.assertEqual(sec.count("<div"), sec.count("</div>"))
        self.assertIn('<a href="#watch" data-manual-nav>', _html())  # nav link target still present (#13 attr)

    def test_lessons_expiry_boundary(self):
        if not self.NODE:
            self.skipTest("node not installed")
        m = re.search(r"(const MANUAL_MAX_AGE_DAYS.*?)// \(END manual-expiry\)", _html(), re.S)
        days = ["2026-11-15", "2026-12-28", "2026-12-29", "2026-12-30", "2027-01-01"]
        calls = ",".join(f"manualAsOfStatus('2026-10-29', new Date('{d}T09:00:00Z'), true, 'Oct 2026')" for d in days)
        out = subprocess.run([self.NODE, "-e", m.group(1) + f"\nconsole.log(JSON.stringify([{calls}]));\n"],
                             capture_output=True, text=True, encoding="utf-8", timeout=30)
        self.assertEqual(out.returncode, 0, out.stderr)
        r = json.loads(out.stdout)
        self.assertEqual([x["ageDays"] for x in r], [17, 60, 61, 62, 64])
        self.assertEqual([x["show"] for x in r], [True, True, False, False, False])
        self.assertEqual(r[3]["line"], "Not shown: no data, or as-of Oct 2026 older than 60 days")

    def test_other_manual_blocks_unchanged(self):
        priv = self._section("privates")
        self.assertIn('<h2>Privates <span class="badge badge-static">Manual \u00b7 as of Sep 2026</span></h2>', priv)
        self.assertIn('<div class="manual-block" data-asof="2026-09-30" data-asof-label="Sep 2026">', priv)
        circ = self._section("circular")
        self.assertIn('<h2>The circular deals <span class="badge badge-static">Manual \u00b7 as of Sep 2026</span></h2>', circ)
        self.assertIn('<div class="manual-block" data-asof="2026-09-30" data-asof-label="Sep 2026" '
                      'data-ref-key="circular">', circ)


class ManualPause(unittest.TestCase):
    """#13 (Part G): when all four manual sections are unavailable, one note replaces them. Runs the page's
    own applyManualExpiry / renderManualIndicators / applyManualPause in node against a stub DOM built from
    the real ai.html blocks and docs/data/manual_indicators.json."""
    NODE = shutil.which("node")
    HEADING = "Manual sections: being rebuilt for 2027"
    TEXT = ("Manual indicators, private valuations, circular deals and lessons are paused until they are refreshed "
            "with dated, primary-source figures, with attention to off-balance-sheet debt, circular financing and "
            "bond issuance. Each section returns only with an as-of date inside 60 days. The live market data above "
            "is not affected.")
    SECTIONS = ["manual-indicators", "privates", "circular", "watch"]

    def _run(self, now_iso, items=None):
        if not self.NODE:
            self.skipTest("node not installed")
        h = _html()
        core = re.search(r"(const MANUAL_MAX_AGE_DAYS.*?)// \(END manual-expiry\)", h, re.S).group(1)
        render = re.search(r"(function renderManualIndicators\(.*?\n}\n)", h, re.S).group(1)
        blocks = re.findall(r'<section id="([\w-]+)">(?:(?!</section>).)*?<div class="manual-block" data-asof="([^"]*)" '
                            r'data-asof-label="([^"]*)"', h, re.S)
        self.assertEqual([b[0] for b in blocks], ["privates", "circular", "watch"])
        if items is None:
            with open(MANUAL_JSON, encoding="utf-8") as fh:
                items = json.load(fh)
        stub = """
const ids = ['manual-indicators','privates','circular','watch','manual-paused','nav-manual-paused','manualIndicatorsGrid'];
const els = {}; ids.forEach(id => { els[id] = {id, style: {display: ''}, innerHTML: ''}; });
els['manual-paused'].style.display = 'none'; els['nav-manual-paused'].style.display = 'none';
const lines = [];
const blocks = %s.map(([sec, asof, label]) => ({dataset: {asof, asofLabel: label}, style: {},
  closest: () => els[sec], parentNode: {insertBefore: p => lines.push([sec, p.textContent])}, nextSibling: null}));
const navLinks = ['privates','circular','watch'].map(h => ({href: '#' + h, style: {display: ''}}));
const document = {
  querySelectorAll: sel => sel === '.manual-block' ? blocks : (sel === '.navbar a[data-manual-nav]' ? navLinks : []),
  getElementById: id => els[id], createElement: () => ({}),
};
""" % json.dumps(blocks)
        js = stub + core + render + (
            "\nconst now = new Date('%sT09:00:00Z');\n"
            "const shown = applyManualExpiry(now);\n"
            "const ind = renderManualIndicators(%s, now);\n"
            "const paused = applyManualPause(Object.assign({'manual-indicators': ind}, shown));\n"
            "console.log(JSON.stringify({paused, shown, ind, lines, grid: els.manualIndicatorsGrid.innerHTML,"
            " display: Object.fromEntries(ids.map(i => [i, els[i].style.display])),"
            " nav: navLinks.map(a => a.style.display)}));\n" % (now_iso, json.dumps(items)))
        out = subprocess.run([self.NODE, "-e", js], capture_output=True, text=True, encoding="utf-8", timeout=30)
        self.assertEqual(out.returncode, 0, out.stderr)
        return json.loads(out.stdout)

    def _assert_paused(self, r):
        self.assertTrue(r["paused"])
        self.assertEqual(r["display"]["manual-paused"], "")
        self.assertEqual(r["display"]["nav-manual-paused"], "")
        for s in self.SECTIONS:                       # headings and their "Not shown" lines are inside these
            self.assertEqual(r["display"][s], "none", s)
        self.assertEqual(r["nav"], ["none", "none", "none"])

    def _assert_as_before(self, r):
        self.assertFalse(r["paused"])
        self.assertEqual(r["display"]["manual-paused"], "none")
        self.assertEqual(r["display"]["nav-manual-paused"], "none")
        for s in self.SECTIONS:
            self.assertEqual(r["display"][s], "", s)
        self.assertEqual(r["nav"], ["", "", ""])
        # each unavailable section keeps its own line, exactly as before
        self.assertEqual(r["lines"], [[k, f"Not shown: no data, or as-of {lab} older than 60 days"]
                                      for k, lab in (("privates", "Sep 2026"), ("circular", "Sep 2026"),
                                                     ("watch", "Oct 2026")) if not r["shown"][k]])
        if not r["ind"]:
            self.assertIn('<p class="not-shown">Not shown: no data, or as-of date older than 60 days', r["grid"])

    def test_all_four_unavailable_one_note(self):
        for day in ("2026-12-29", "2026-12-30", "2026-12-31", "2027-03-01"):
            r = self._run(day)
            self.assertEqual(r["shown"], {"privates": False, "circular": False, "watch": False}, day)
            self.assertFalse(r["ind"], day)
            self._assert_paused(r)

    def test_lessons_valid_keeps_old_behaviour(self):
        r = self._run("2026-11-15")                       # every block shown, indicators not
        self.assertEqual(r["shown"], {"privates": True, "circular": True, "watch": True})
        self._assert_as_before(r)
        r = self._run("2026-12-28")                       # boundary: Lessons 60 days old, still shown
        self.assertEqual(r["shown"], {"privates": False, "circular": False, "watch": True})
        self._assert_as_before(r)
        self.assertEqual(len(r["lines"]), 2)

    def test_one_indicator_available_keeps_old_behaviour(self):
        items = [{"name": "x", "value": 1.0, "date": "2026-12-20", "unit": "u"}]
        r = self._run("2026-12-31", items)
        self.assertTrue(r["ind"])
        self._assert_as_before(r)
        self.assertEqual(len(r["lines"]), 3)

    def test_note_markup_and_text(self):
        h = _html()
        m = re.search(r'<section id="manual-paused" style="display:none">\s*<h2>(.*?)</h2>\s*'
                      r'<p class="section-note">(.*?)</p>\s*</section>', h, re.S)
        self.assertIsNotNone(m)
        self.assertEqual(m.groups(), (self.HEADING, self.TEXT))
        self.assertLess(h.index('id="manual-paused"'), h.index('<section id="manual-indicators">'))
        self.assertIn('<a href="#manual-paused" id="nav-manual-paused" style="display:none">Manual sections</a>', h)
        for sid in ("privates", "circular", "watch"):
            self.assertIn(f'<a href="#{sid}" data-manual-nav>', h)
        self.assertIn("applyManualPause(Object.assign({ 'manual-indicators': indicatorsShown }, manualBlocksShown))", h)
        # nothing deleted: every manual section and its text is still in the file
        for sid in self.SECTIONS:
            self.assertIn(f'<section id="{sid}">', h)
        self.assertIn("Oracle</td>", h)
        self.assertEqual(h.count('<div class="lesson">'), 13)


class CircularRefs(unittest.TestCase):
    """The two sentences pointing at the circular-deals table follow its expiry
    (fix/ai-copy-refs): applyManualExpiry() run in node against a stub DOM."""
    NODE = shutil.which("node")
    # (text, data-ref-style): the credit-note span sits inside brackets ("inline").
    SPANS = [(" — see circular deals below", "inline"),
             ("See the circular deals map above for named examples.", "")]
    ORIG = [t for t, _ in SPANS]
    NOTE = "(circular-deals table not shown: as-of older than 60 days)"
    INLINE_NOTE = "; circular-deals table not shown: as-of older than 60 days"
    CREDIT_HIDDEN = ("Oracle's ~$50bn 2026 debt raise (tied to its OpenAI cloud commitment; "
                     "circular-deals table not shown: as-of older than 60 days) is a direct example.")

    def _apply(self, now_iso):
        if not self.NODE:
            self.skipTest("node not installed")
        h = _html()
        m = re.search(r"(const MANUAL_MAX_AGE_DAYS.*?)// \(END manual-expiry\)", h, re.S)
        self.assertIsNotNone(m)
        stub = """
const spans = %s.map(([t, st]) => ({textContent: t, dataset: st ? {refStyle: st} : {}}));
const block = {dataset: {asof: '2026-09-30', asofLabel: 'Sep 2026', refKey: 'circular'}, style: {},
               parentNode: {insertBefore: () => {}}, nextSibling: null};
const document = {
  querySelectorAll: sel => sel === '.manual-block' ? [block]
    : (sel === '.manual-ref[data-ref="circular"]' ? spans : []),
  createElement: () => ({}),
};
""" % json.dumps(self.SPANS)
        js = stub + m.group(1) + (
            "\napplyManualExpiry(new Date('%s'));\n"
            "console.log(JSON.stringify({hidden: block.style.display === 'none', refs: spans.map(s => s.textContent)}));\n"
            % now_iso)
        out = subprocess.run([self.NODE, "-e", js], capture_output=True, text=True, encoding="utf-8", timeout=30)
        self.assertEqual(out.returncode, 0, out.stderr)
        return json.loads(out.stdout)

    def test_hidden_block_replaces_references(self):
        r = self._apply("2026-12-29T09:00:00Z")        # 90 days after 30 Sep 2026
        self.assertTrue(r["hidden"])
        self.assertEqual(r["refs"], [self.INLINE_NOTE, self.NOTE])
        # The credit sentence as read with the hidden-state text in place.
        h = _html()
        m = re.search(r"Oracle's ~\$50bn 2026 debt raise \(tied to its OpenAI\s+cloud commitment"
                      r'<span class="manual-ref" data-ref="circular" data-ref-style="inline">[^<]*</span>'
                      r"\) is a direct example\.", h)
        self.assertIsNotNone(m)
        sentence = re.sub(r"<span[^>]*>[^<]*</span>", r["refs"][0], re.sub(r"\s+", " ", m.group(0)))
        self.assertEqual(sentence, self.CREDIT_HIDDEN)

    def test_shown_block_keeps_original_wording(self):
        r = self._apply("2026-11-15T09:00:00Z")        # 46 days after 30 Sep 2026
        self.assertFalse(r["hidden"])
        self.assertEqual(r["refs"], self.ORIG)

    def test_both_references_are_wrapped(self):
        h = _html()
        self.assertIn('<span class="manual-ref" data-ref="circular" data-ref-style="inline"> — see circular deals below</span>', h)
        self.assertIn('<span class="manual-ref" data-ref="circular">See the circular deals map above for named examples.</span>', h)
        self.assertEqual(h.count('data-ref-key="circular"'), 1)
        m = re.search(r'<div class="manual-block"[^>]*data-ref-key="circular"', h)
        self.assertGreater(m.start(), h.index("The circular deals"))


class TypedCountsAndJudgement(unittest.TestCase):
    def test_counts_not_typed(self):
        h = _html()
        self.assertIn('<span id="pulseNameCount">—</span>', h)
        self.assertIn('<span id="pulseLayerCount">—</span>', h)
        self.assertIn("pulseLayerList", h)
        vis = _visible(h)
        for typed in ("two data-centre REITs", "two broad credit ETFs", "one public AI-cloud"):
            self.assertNotIn(typed, vis)

    def test_template_synthesis_has_no_judgement_words(self):
        layers = [
            {"name": "A", "n_names": 3, "avg_chg_1m": 5.0, "breadth_above_50dma_pct": 66.7},
            {"name": "B", "n_names": 1, "avg_chg_1m": -2.0, "breadth_above_50dma_pct": 0.0},
        ]
        movers = [{"ticker": "X", "layer": "A", "chg_1d": 2.6}]
        txt = ap._template_synthesis(48.1, 56.84, layers, movers, ew_vol=37.13)
        self.assertIn("Pooled daily-return std x sqrt(252)", txt)
        self.assertIn("equal-weight basket vol 37.13%", txt)
        self.assertIn("highest A +5.0%", txt)
        for w in ("diverged", " led ", "lagged", "strongest", "weakest", "narrow",
                  "weak", "tight", "strong", "basket volatility running"):
            self.assertNotIn(w, txt)


if __name__ == "__main__":
    unittest.main()
