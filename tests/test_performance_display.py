"""Performance display (fix/performance-display): YTD from the prior year-end close,
yields in basis points, the yield / volatility-index dagger, commodity equities group,
FX quote labels, "Vol 21D" label. Synthetic fixtures only; no network.

Run: python -m unittest tests.test_performance_display -v
"""
import os
import re
import sys
import unittest

import numpy as np
import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import bk_market_dashboard as bk  # noqa: E402

# Trading days around the 2025/26 year end (weekdays; 1 Jan 2026 is a holiday).
IDX = pd.bdate_range("2025-10-01", "2026-03-31").drop(pd.Timestamp("2026-01-01"))
YE = pd.Timestamp("2025-12-31")


def _flat(v=100.0):
    return pd.Series(v, index=IDX, dtype=float)


def _ytd_panel():
    px = pd.DataFrame(index=IDX)
    # SPY: 100 through 31 Dec, 110 from 2 Jan, 121 on the last day.
    s = _flat(100.0); s[s.index > YE] = 110.0; s.iloc[-1] = 121.0
    px["SPY"] = s
    # QQQ: no close on 31 Dec (holiday-like gap); last close 30 Dec = 50, first 2026 print 2 Jan.
    q = _flat(50.0); q[YE] = np.nan; q[q.index > YE] = 55.0
    px["QQQ"] = q
    # URA: new listing in February 2026 -> no base -> NaN.
    u = _flat(np.nan); u[u.index >= "2026-02-02"] = 20.0; u.iloc[-1] = 22.0
    px["URA"] = u
    # GLD: last close 15 Dec 2025, then nothing until March -> base > 7 days old -> NaN.
    g = _flat(30.0); g[(g.index > "2025-12-15") & (g.index < "2026-03-02")] = np.nan
    px["GLD"] = g
    # SLV: last 2025 close on 24 Dec (7 days before 31 Dec) -> still a valid base.
    v = _flat(40.0); v[(v.index > "2025-12-24") & (v.index <= YE)] = np.nan
    v[v.index > YE] = 44.0
    px["SLV"] = v
    # ^TNX in panel units (percent / 10): 4.163% at year end, 5.028% now; ^IRX falls.
    t = _flat(0.4100); t[YE] = 0.4163; t[t.index > YE] = 0.4500; t.iloc[-2] = 0.5000; t.iloc[-1] = 0.5028
    px["^TNX"] = t
    i = _flat(0.3600); i[YE] = 0.3547; i[i.index > YE] = 0.3400; i.iloc[-1] = 0.3300
    px["^IRX"] = i
    return px


class YtdBaseTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.df = bk.compute_metrics(_ytd_panel()).set_index("ticker")

    def test_base_is_prior_year_end_close(self):
        self.assertAlmostEqual(self.df.loc["SPY", "ret_ytd"], 121.0 / 100.0 - 1, places=12)

    def test_gap_on_31_dec_uses_last_close_before(self):
        # first 2026 print (2 Jan) is not the base; the 30 Dec close is
        self.assertAlmostEqual(self.df.loc["QQQ", "ret_ytd"], 55.0 / 50.0 - 1, places=12)
        self.assertAlmostEqual(self.df.loc["SLV", "ret_ytd"], 44.0 / 40.0 - 1, places=12)

    def test_new_listing_and_stale_base_are_nan(self):
        self.assertTrue(np.isnan(self.df.loc["URA", "ret_ytd"]))
        self.assertTrue(np.isnan(self.df.loc["GLD", "ret_ytd"]))
        self.assertEqual(bk._fmt(self.df.loc["URA", "ret_ytd"]), "-")

    def test_short_windows_unchanged(self):
        px = _ytd_panel()
        df = self.df
        self.assertAlmostEqual(df.loc["SPY", "ret_1d"], px["SPY"].iloc[-1] / px["SPY"].iloc[-2] - 1, places=12)
        self.assertAlmostEqual(df.loc["SPY", "ret_1w"], px["SPY"].iloc[-1] / px["SPY"].iloc[-6] - 1, places=12)
        self.assertAlmostEqual(df.loc["SPY", "ret_1m"], px["SPY"].iloc[-1] / px["SPY"].iloc[-22] - 1, places=12)
        self.assertAlmostEqual(df.loc["SPY", "ret_3m"], px["SPY"].iloc[-1] / px["SPY"].iloc[-64] - 1, places=12)


class BasisPointTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.df = bk.compute_metrics(_ytd_panel()).set_index("ticker")

    def test_bp_values_and_sign(self):
        d = self.df
        self.assertAlmostEqual(d.loc["^TNX", "chg_bp_ytd"], 86.5, places=6)
        self.assertAlmostEqual(d.loc["^TNX", "chg_bp_1d"], 2.8, places=6)
        self.assertAlmostEqual(d.loc["^IRX", "chg_bp_ytd"], -24.7, places=6)
        self.assertLess(d.loc["^IRX", "chg_bp_1d"], 0)

    def test_ret_columns_untouched(self):
        self.assertAlmostEqual(self.df.loc["^TNX", "ret_ytd"], 0.5028 / 0.4163 - 1, places=12)
        self.assertTrue(np.isnan(self.df.loc["SPY", "chg_bp_ytd"]))   # bp only for yields

    def test_bp_text(self):
        self.assertEqual(bk._bp_text(12.0), "+12 bp")
        self.assertEqual(bk._bp_text(-7.0), "-7 bp")
        self.assertEqual(bk._bp_text(np.nan), "-")
        row = self.df.reset_index().set_index("ticker").loc["^TNX"].copy()
        row["ticker"] = "^TNX"
        v, is_bp = bk._perf_value(row, "ret_ytd")
        self.assertTrue(is_bp)
        self.assertAlmostEqual(v, 86.5, places=6)

    def test_rates_stay_unrankable(self):
        for t in bk.YIELD_TICKERS:
            self.assertFalse(bk.is_rankable(t))

    def test_email_shows_bp(self):
        html = bk.build_email_html(self.df.reset_index())
        # 86.5 bp in floating point formats as +86 or +87; compare with the formatter
        self.assertIn(bk._bp_text(self.df.loc["^TNX", "chg_bp_ytd"]), html)
        self.assertRegex(html, r">\+8[67] bp<")
        self.assertIn(">-25 bp<", html)   # ^IRX YTD, falling yield keeps its sign
        self.assertIn(bk.LEVEL_CHANGE_FOOTNOTE.replace("\u2020", "&#8224;"), html)


def _universe_panel():
    idx = pd.bdate_range(end=pd.Timestamp.now().normalize() - pd.Timedelta(days=1), periods=400)
    cols = [t for _s, t, _n, _b in bk.UNIVERSE if t not in bk.SYNTHETIC_TICKERS]
    rng = np.random.default_rng(7)
    px = pd.DataFrame(100 * np.cumprod(1 + rng.normal(0, 0.005, (len(idx), len(cols))), axis=0),
                      index=idx, columns=cols)
    for t in bk.YIELD_TICKERS:
        px[t] = px[t] / 250.0          # ~0.4 = 4% in panel units
    return bk._finish_price_panel(px, correct_yields=False)


def _render():
    cal = _universe_panel()
    df = bk.compute_metrics(cal)
    fr = df[["ticker", "name", "section"]].copy()
    fr["fragility"] = 50.0
    fr["rag"] = "WATCH"
    for k in ("dd", "vol", "cvar", "trend", "corr", "volz"):
        fr["pillar_" + k] = 0.0
    fr.attrs["system_score"] = 50.0
    fr.attrs["regime"] = "WATCH"
    reg = pd.Series("Calm", index=cal.index[100:])
    rd = {"regime": "Calm", "days_in_regime": 1, "timeline": [], "stats": {},
          "drivers": {"vol_now": 10, "vol_pct": 50, "dd_now": -1, "dd_pct": 50}, "episodes": [],
          "hmm_probs": None, "hmm_regime": None, "gmm_regime": None, "consensus": "Calm",
          "model_agreement": 1, "models_available": 1, "transition_risk": "N/A",
          "transition_desc": "", "regime_series": reg}
    pts = [{"date": f"2026-{m:02d}-01", "score": s, "regime": r} for m, s, r in
           ((1, 45.0, "Moderate"), (2, 60.0, "Stressed"), (3, 72.0, "Crisis"))]
    ft = {"trend": pts, "current": 72.0, "peak_2y": 72.0, "trough_2y": 45.0, "avg_2y": 59.0}
    return df, bk.build_web_html(df, fr, cal, rd, None, ft, None, {}, [])


class RenderedTabsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.df, cls.html = _render()

    def _header(self, prefix, sec):
        m = re.search(rf'data-key="{prefix}_{sec.lower()}"><td[^>]*>(.*?)</td></tr>', self.html)
        self.assertIsNotNone(m, f"{prefix} {sec}")
        return m.group(1)

    def test_group_counts(self):
        counts = self.df["section"].value_counts()
        self.assertEqual(counts["CMD"], 12)
        self.assertEqual(counts["CMD_EQ"], 4)
        self.assertEqual(len(self.df), 115)
        self.assertEqual(set(self.df.loc[self.df["section"] == "CMD_EQ", "ticker"]),
                         {"URA", "LIT", "COPX", "VALE"})
        self.assertIn("COMMODITY EQUITIES", self._header("perf", "CMD_EQ"))

    def test_buckets_and_rankability_unchanged(self):
        b = {t: k for _s, t, _n, k in bk.UNIVERSE}
        self.assertEqual((b["URA"], b["LIT"], b["COPX"], b["VALE"]),
                         ("Alts", "Alts", "Real Assets", "Real Assets"))
        for t in ("URA", "LIT", "COPX", "VALE"):
            self.assertTrue(bk.is_rankable(t))

    def _perf_name(self, ticker):
        a = self.html.index("bkSetAllAccordions('open','perf')")
        m = re.search(r'<td class="an">([^<]*(?:&#8224;)?)[^<]*(?:<span[^>]*>.*?</span>)*</td><td class="tk">'
                      + re.escape(ticker) + '</td>', self.html[a:])
        self.assertIsNotNone(m, ticker)
        return m.group(1)

    def test_dagger_on_yield_and_vol_index_rows_only(self):
        self.assertEqual(bk.LEVEL_CHANGE_TICKERS, frozenset({"^TNX", "^IRX", "^FVX", "^TYX", "^VIX", "^VIX3M"}))
        for t in ("^TNX", "^IRX", "^FVX", "^TYX", "^VIX"):
            self.assertIn("&#8224;", self._perf_name(t), t)
        for t in ("VXX", "VIXY", "SPY", "GLD"):
            self.assertNotIn("&#8224;", self._perf_name(t), t)
        for sec in ("RATES", "VOL", "CMD"):
            self.assertNotIn("&#8224;", self._header("perf", sec), sec)
        self.assertEqual(bk.LEVEL_CHANGE_FOOTNOTE,
                         "\u2020 Change in an index or yield level, not the price return of a traded "
                         "security (yields in basis points; volatility indices in percent).")
        self.assertIn(bk.LEVEL_CHANGE_FOOTNOTE.replace("\u2020", "&#8224;"), self.html)
        self.assertIn(" bp</td>", self.html)
        email = bk.build_email_html(self.df)
        self.assertRegex(email, r"VIX Index &#8224;</td>")
        self.assertNotRegex(email, r"VIX Futures ETN &#8224;")

    def test_rates_best_worst_by_bp(self):
        r = self.df[self.df["section"] == "RATES"]
        best = r.loc[r["chg_bp_1m"].idxmax()]
        worst = r.loc[r["chg_bp_1m"].idxmin()]
        hdr = self._header("perf", "RATES")
        self.assertIn(f'{best["name"]} {bk._bp_text(best["chg_bp_1m"])}', hdr)
        self.assertIn(f'{worst["name"]} {bk._bp_text(worst["chg_bp_1m"])}', hdr)

    def test_fx_labels_and_no_best_worst(self):
        names = dict(zip(self.df["ticker"], self.df["name"]))
        self.assertEqual(names["EURUSD=X"], "EUR/USD (USD per EUR)")
        self.assertEqual(names["JPY=X"], "USD/JPY (JPY per USD)")
        self.assertEqual(names["DX-Y.NYB"], "US Dollar Index (higher = USD stronger)")
        hdr = self._header("perf", "FX")
        self.assertIn("Mixed quote conventions", hdr)
        self.assertNotIn("Best:", hdr)
        self.assertIn("Best:", self._header("perf", "CMD"))

    def test_vol_21d_label(self):
        self.assertIn("<th>Vol 21D</th>", self.html)
        self.assertIn("Vol 21D = standard deviation of the last 21 daily returns x sqrt(252)", self.html)   # wording since fix/risk-rules
        self.assertNotIn("Vol 20D", self.html)
        email = bk.build_email_html(self.df)
        self.assertIn("Vol 21D", email)
        self.assertNotIn("Vol 20D", email)


if __name__ == "__main__":
    unittest.main(verbosity=2)
