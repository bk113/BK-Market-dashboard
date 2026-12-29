"""Task #12d: site.json additions from the same engine objects as the legacy page.

- performance.rows[].trend_20d = compute_metrics()'s 'spark' list (the Performance sparkline of
  docs/index.html) rounded to 2 dp; [] unless 20 finite points.
- regime_history = compute_regime()'s stats / episodes / first-last label dates / world_history, and the
  Regime tab's header and note text. The legacy Regime tab is rendered (build_web_html) from the same
  compute_regime() result and its Statistics and Episodes cells are compared with regime_history.

Synthetic panels only (no network, no cache file, HMM / GMM off). No dashboard run.

Run: python -m unittest tests.test_site_regime_trend -v
"""
import json
import os
import re
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import bk_market_dashboard as bk  # noqa: E402
import site_contract as sc  # noqa: E402


def _panel():
    """Session panel of the whole universe (2015-2019) with one ACWI crash-and-recovery and a gap."""
    idx = pd.bdate_range("2015-01-01", "2019-12-31")
    cols = [t for _s, t, _n, _b in bk.UNIVERSE if t not in bk.SYNTHETIC_TICKERS]
    rng = np.random.default_rng(3)
    r = rng.normal(0.0003, 0.008, (len(idx), len(cols)))
    a = cols.index("ACWI")
    r[600:640, a] = -0.009                        # ~ -30%: one crisis episode
    r[640:720, a] = 0.006                         # recovery above -10%
    r[1000:1030, a] = -0.009                      # second episode, still open at the end? no: recover
    r[1030:1100, a] = 0.006
    px = pd.DataFrame(100 * np.exp(np.cumsum(r, axis=0)), index=idx, columns=cols)
    for t in bk.YIELD_TICKERS:
        px[t] = px[t] / 250.0
    px.iloc[-6, cols.index("QQQ")] = np.nan       # a gap inside the last 20 sessions
    return px


class _Engine(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp()
        cls._saved = (bk.CACHE_FILE, bk._HAS_HMM, bk._HAS_GMM)
        bk.CACHE_FILE = os.path.join(cls.tmp, "prices_cache.csv")
        bk._HAS_HMM = False
        bk._HAS_GMM = False
        cls.td = _panel()
        cls.cal = cls.td.reindex(pd.date_range(cls.td.index[0], cls.td.index[-1], freq="D")).ffill(limit=3)

    @classmethod
    def tearDownClass(cls):
        bk.CACHE_FILE, bk._HAS_HMM, bk._HAS_GMM = cls._saved
        shutil.rmtree(cls.tmp, ignore_errors=True)


class Trend20D(_Engine):
    def test_equals_legacy_spark(self):
        df = bk.compute_metrics(self.td)
        perf = sc.build_performance(bk, df, {})
        legacy = df.set_index("ticker")["spark"]
        n_equal = 0
        for row in perf["rows"]:
            sp = list(legacy[row["ticker"]])
            self.assertIn(len(row["trend_20d"]), (0, 20), row["ticker"])
            if len(sp) == 20:
                self.assertEqual(row["trend_20d"], [round(float(v), 2) for v in sp], row["ticker"])
                self.assertEqual(row["trend_20d"][0], 0.0)
                n_equal += 1
            else:
                self.assertEqual(row["trend_20d"], [], row["ticker"])
        self.assertGreaterEqual(n_equal, 20)
        self.assertEqual(dict((r["ticker"], r["trend_20d"]) for r in perf["rows"])["QQQ"], [])   # gap -> []
        self.assertEqual(perf["fields"]["trend_20d"], "trend_20d")
        # legacy definition: (close / first of the last 20 session closes - 1) * 100
        spy = self.td["SPY"].tail(20)
        want = [round(float(v), 2) for v in (spy / spy.iloc[0] - 1) * 100]
        self.assertEqual(dict((r["ticker"], r["trend_20d"]) for r in perf["rows"])["SPY"], want)

    def test_helper_edge_cases(self):
        self.assertEqual(sc._trend_20d([]), [])
        self.assertEqual(sc._trend_20d(float("nan")), [])
        self.assertEqual(sc._trend_20d([0.0] * 19), [])
        self.assertEqual(sc._trend_20d([0.0] * 19 + [float("nan")]), [])
        self.assertEqual(sc._trend_20d([1.005] * 20), [round(1.005, 2)] * 20)


def _legacy_regime_tables(page):
    a = page.index("REGIME STATISTICS")
    stats_block = page[a:page.index("</table>", a)]
    label = re.search(r"REGIME STATISTICS \u2014 ([^<]+)</div>", stats_block).group(1)
    stats = [re.findall(r"<td[^>]*>(.*?)</td>", tr) for tr in re.findall(r"<tr><td.*?</tr>", stats_block)]
    note = re.search(r"Lengths in NYSE sessions\. (.*?)</div>", page[a:]).group(1)
    b = page.index("CRISIS EPISODES")
    ep_block = page[b:page.index("</table>", b)]
    eps = [re.findall(r"<td[^>]*>(.*?)</td>", tr) for tr in re.findall(r"<tr><td.*?</tr>", ep_block)]
    return label, stats, note, eps


class RegimeHistory(_Engine):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.rd = bk.compute_regime(cls.cal, cls.td)
        cls.rh = sc.build_regime_history(bk, cls.rd)
        df = bk.compute_metrics(cls.td)
        fr = df[["ticker", "name", "section"]].copy()
        fr["fragility"] = 50.0
        fr["rag"] = "WATCH"
        for k in ("dd", "vol", "cvar", "trend", "corr", "volz"):
            fr["pillar_" + k] = 0.0
        fr.attrs["system_score"] = 50.0
        fr.attrs["regime"] = "WATCH"
        pts = [{"date": f"2019-{m:02d}-01", "score": s, "regime": r} for m, s, r in
               ((1, 45.0, "Moderate"), (2, 60.0, "Stressed"), (3, 72.0, "Crisis"))]
        ft = {"trend": pts, "current": 72.0, "peak_2y": 72.0, "trough_2y": 45.0, "avg_2y": 59.0}
        cls.page = bk.build_web_html(df, fr, cls.cal, cls.rd, None, ft, None, {}, [])

    def test_stats_equal_engine_and_legacy_cells(self):
        st = self.rd["stats"]
        self.assertEqual([s["key"] for s in self.rh["stats"]], ["Calm", "Stressed", "Crisis"])
        self.assertEqual([s["label"] for s in self.rh["stats"]], ["Moderate", "Stressed", "Crisis"])
        for s in self.rh["stats"]:
            e = st[s["key"]]
            self.assertEqual((s["sessions"], s["pct_time"], s["spells"], s["mean_length"], s["median_length"]),
                             (e["days"], e["pct"], e["spells"], e["avg_duration"], e["median_duration"]))
        label, rows, note, _ = _legacy_regime_tables(self.page)
        self.assertEqual(label, self.rh["years_label"])
        self.assertEqual(note, self.rh["history_note"])
        self.assertEqual(len(rows), 3)
        for cells, s in zip(rows, self.rh["stats"]):
            self.assertEqual(cells[0], s["label"])
            self.assertEqual(cells[1:5], [f"{s['sessions']:,}", f"{s['pct_time']:.1f}%", f"{s['spells']:,}",
                                          f"{s['mean_length']:.1f}"])
            self.assertEqual(cells[5], f"{s['median_length']:.0f}")
        self.assertEqual(sum(s["sessions"] for s in self.rh["stats"]), len(self.rd["regime_series"]))

    def test_episodes_equal_engine_and_legacy_cells(self):
        eps = self.rd["episodes"]
        self.assertGreaterEqual(len(eps), 1)
        self.assertEqual(len(self.rh["episodes"]), len(eps))
        for mine, e in zip(self.rh["episodes"], eps):
            self.assertEqual((mine["start"], mine["end"], mine["sessions"], mine["peak_dd_pct"]),
                             (e["start"], e["end"], e["sessions"], e["depth"]))
            self.assertGreaterEqual(mine["sessions"], 5)
            self.assertLess(mine["peak_dd_pct"], -15)
        _, _, _, rows = _legacy_regime_tables(self.page)
        self.assertEqual(len(rows), len(eps))
        for cells, mine in zip(rows, reversed(self.rh["episodes"])):        # the page lists newest first
            self.assertEqual(sc._plain(cells[0]), mine["range"])
            self.assertEqual(cells[1], f"{mine['sessions']:,}")
            self.assertEqual(cells[2], f"{mine['peak_dd_pct']:.1f}%")

    def test_fields_and_json(self):
        rh = self.rh
        self.assertEqual(rh["as_of"], self.rd["last_label_date"])
        self.assertEqual(rh["first_label_date"], self.rd["first_label_date"])
        self.assertEqual(rh["world_history"]["first_close"], self.rd["world_history"]["first_close"])
        self.assertEqual(rh["pit_status"], sc.PIT_STATUS["regime_history"])
        self.assertEqual(rh["rules"], {"stats": "regime_statistics", "episodes": "crisis_episodes"})
        text = sc.dumps({"regime_history": rh})
        self.assertNotIn("NaN", text)
        json.loads(text)
        self.assertIsNone(sc.build_regime_history(bk, None))
        self.assertIsNone(sc.build_regime_history(bk, {"stats": {}}))


class DefinitionsAndSchemaDoc(unittest.TestCase):
    def test_definitions_present(self):
        src = (ROOT / "site_contract.py").read_text(encoding="utf-8")
        for key in ("trend_20d", "regime_statistics", "crisis_episodes"):
            self.assertIn(f'd["{key}"] = {{', src)
        self.assertIn("each line is drawn on its own vertical scale", src)
        self.assertIn('"window": "last 20 NYSE sessions"', src)

    def test_schema_doc_lists_new_keys(self):
        doc = (ROOT / "docs" / "data" / "SITE_SCHEMA.md").read_text(encoding="utf-8")
        for k in ("trend_20d", "regime_history", "regime_statistics", "crisis_episodes", "years_label",
                  "history_note", "peak_dd_pct", "median_length", "1.1"):
            self.assertIn(k, doc, k)

    def test_size_budget_with_trend(self):
        """115 rows x 20 trend points must keep site.json well under the 1.5 MB limit."""
        row = {"trend_20d": [-12.34] * 20}
        extra = len(sc.dumps({"rows": [row] * 115}).encode()) + 8000      # + regime_history
        live = ROOT / "docs" / "data" / "site.json"
        base = live.stat().st_size if live.exists() else 600_000
        self.assertLess(base + extra, sc.MAX_BYTES)


if __name__ == "__main__":
    unittest.main(verbosity=2)
