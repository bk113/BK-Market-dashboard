"""Risk rules (fix/risk-rules): one vol-direction rule, rf from the 13-week bill,
group medians over displayed cells, F&G volatility on ^VIX, pillar display names,
header and Framework Observations text. Synthetic fixtures only; no network.

Run: python -m unittest tests.test_risk_rules -v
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


def _panel(seed=11, n=400):
    idx = pd.bdate_range(end=pd.Timestamp.now().normalize() - pd.Timedelta(days=1), periods=n)
    cols = [t for _s, t, _n, _b in bk.UNIVERSE if t not in bk.SYNTHETIC_TICKERS]
    rng = np.random.default_rng(seed)
    px = pd.DataFrame(100 * np.cumprod(1 + rng.normal(0, 0.006, (len(idx), len(cols))), axis=0),
                      index=idx, columns=cols)
    for t in bk.YIELD_TICKERS:
        px[t] = px[t] / 250.0          # ~0.4 = 4% in panel units (percent / 10)
    return px


def _render(px=None):
    cal = bk._finish_price_panel(_panel() if px is None else px, correct_yields=False)
    df = bk.compute_metrics(cal)
    fr = df[["ticker", "name", "section"]].copy()
    fr["fragility"] = 60.0
    fr["rag"] = "ELEVATED"
    for k in ("dd", "vol", "cvar", "trend", "corr", "volz"):
        fr["pillar_" + k] = 1.0
    fr.attrs["system_score"] = 60.0
    fr.attrs["regime"] = "ELEVATED"
    reg = pd.Series("Calm", index=cal.index[100:])
    rd = {"regime": "Calm", "days_in_regime": 1, "timeline": [], "stats": {},
          "drivers": {"vol_now": 10, "vol_pct": 50, "dd_now": -1, "dd_pct": 50}, "episodes": [],
          "hmm_probs": None, "hmm_regime": None, "gmm_regime": None, "consensus": "Calm",
          "model_agreement": 1, "models_available": 1, "transition_risk": "N/A",
          "transition_desc": "", "regime_series": reg}
    pts = [{"date": f"2026-{m:02d}-01", "score": s, "regime": r} for m, s, r in
           ((1, 45.0, "Moderate"), (2, 60.0, "Stressed"), (3, 72.0, "Crisis"))]
    ft = {"trend": pts, "current": 72.0, "peak_2y": 72.0, "trough_2y": 45.0, "avg_2y": 59.0}
    fg = bk.compute_fear_greed(cal)
    return df, bk.build_web_html(df, fr, cal, rd, fg, ft, None, {}, [])


def _tab(html, tab):
    a = html.index(f"<div id='t-{tab}' class='tab'>")
    b = html.index("<div id='t-", a + 10)
    return html[a:b]


class VolDirectionTests(unittest.TestCase):
    def test_edges(self):
        v = bk.vol_direction
        self.assertEqual(v(0.11, 0.10), "rising")        # exactly 1.10
        self.assertEqual(v(0.09, 0.10), "easing")        # exactly 0.90
        self.assertEqual(v(0.1099, 0.10), "stable")
        self.assertEqual(v(0.0901, 0.10), "stable")
        self.assertEqual(v(np.nan, 0.10), "n/a")
        self.assertEqual(v(0.10, np.nan), "n/a")
        self.assertEqual(v(0.10, 0.0), "n/a")            # zero base
        self.assertEqual(v(0.10, -0.1), "n/a")

    def test_counts_equal_rows(self):
        df = pd.DataFrame({"ticker": ["A", "B", "C", "D", "E", "^VIX"],
                           "vol_20d":    [0.22, 0.10, 0.09, 0.10, np.nan, 0.80],
                           "vol_1m_ago": [0.20, 0.10, 0.10, 0.00, 0.10, 0.40]})
        c = bk.vol_direction_counts(df)
        self.assertEqual((c["rising"], c["stable"], c["easing"]), (1, 1, 1))
        self.assertEqual(c["na_tickers"], ["D", "E", "^VIX"])   # ^VIX: Vol 21D shown N/A
        self.assertEqual(c["rising"] + c["stable"] + c["easing"] + len(c["na_tickers"]), len(df))
        self.assertEqual(bk._count_rising_risk(df), 1)


class RenderedTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.df, cls.html = _render()
        cls.risk = _tab(cls.html, "risk")

    def test_header_counts_equal_table(self):
        nums = re.findall(r'<div class="vn"[^>]*>(\d+)</div><div class="vl">VOL (RISING|STABLE|EASING)', self.risk)
        hdr = {k: int(n) for n, k in nums}
        rows = re.findall(r'<tr class="bk-accordion-body">.*?</tr>', self.risk)
        tab = {"RISING": 0, "STABLE": 0, "EASING": 0}
        for r in rows:
            cells = re.findall(r'<td[^>]*>(.*?)</td>', r)
            arrow = cells[4].split("&nbsp;")[0]
            key = {"&#9650;": "RISING", "&#9658;": "STABLE", "&#9660;": "EASING"}.get(arrow)
            if key:
                tab[key] += 1
        self.assertEqual(hdr, tab)
        c = bk.vol_direction_counts(self.df)
        self.assertEqual(hdr, {"RISING": c["rising"], "STABLE": c["stable"], "EASING": c["easing"]})
        self.assertIn("^VIX", self.risk[:self.risk.index("<table>")])   # n/a rows listed
        self.assertNotIn("&#11014;", self.risk)                           # no double arrows
        self.assertIn("ratio &ge; 1.10", self.risk)

    def test_group_median_ignores_na(self):
        m = re.search(r'data-key="risk_vol">.*?</tr>', self.risk).group(0)
        self.assertIn("Median vol:", m)
        self.assertRegex(m, r"Median vol: [\d.]+% \(2 of 3\)")          # ^VIX vol is N/A
        r = re.search(r'data-key="risk_rates">.*?</tr>', self.risk).group(0)
        self.assertIn("Median Sharpe: n/a", r)                            # yields: Sharpe N/A
        self.assertNotIn("Avg vol", self.risk)
        self.assertIn("Median score:", _tab(self.html, "frag"))

    def test_old_pillar_words_absent(self):
        frag = _tab(self.html, "frag")
        for w in ("Liquidity", "Contagion", "Tail Risk"):
            self.assertNotIn(w, frag)
        for w in ("Co-movement", "Volume", "Tail risk (CVaR)"):
            self.assertIn(w, frag)

    def test_header_time_text(self):
        hdr = self.html[:self.html.index("<div class='tabs'>")]
        self.assertIn("Updated daily after the US close. Price date: ", hdr)
        self.assertNotIn("07:00", hdr)
        self.assertNotIn("before market open", hdr)
        self.assertNotIn("MON&#8211;FRI", hdr)

    def test_framework_observations_caption(self):
        self.assertIn("Two largest gainers and two largest decliners over the last 21 sessions "
                      "(rankable instruments)", self.html)
        self.assertNotIn("MoM", self.html)
        self.assertNotIn("month-to-date", self.html.lower())
        self.assertNotIn("MONTH-TO-DATE", self.html)

    def test_risk_definitions_and_signal_note(self):
        self.assertNotIn("20Y Treasury vol", self.html)
        self.assertIn("Vol 21D = standard deviation of the last 21 daily returns x sqrt(252); "
                      "Vol 1M ago = the same on the 21 returns ending 21 sessions earlier.", self.risk)
        self.assertIn(bk.SIGNAL_SERIES_NOTE, self.html)


class RiskFreeTests(unittest.TestCase):
    def test_rf_from_irx_with_div10_storage(self):
        px = _panel()
        px["^IRX"] = np.r_[np.full(len(px) - 252, 0.50), np.full(252, 0.377)]   # 3.77% stored /10
        df = bk.compute_metrics(bk._finish_price_panel(px, correct_yields=False))
        self.assertAlmostEqual(df.attrs["rf"], 0.0377, places=12)
        self.assertEqual(df.attrs["rf_text"], "rf 3.77% = trailing 252-session mean of the 13-week bill")
        # Sharpe uses that rf
        d = df.set_index("ticker")
        r = px["SPY"].ffill(limit=5).pct_change().tail(252)
        exp = ((r.mean() * 252 - 0.0377) / max(r.std() * np.sqrt(252), 0.005))
        self.assertAlmostEqual(d.loc["SPY", "sharpe"], float(np.clip(exp, -5, 5)), places=9)
        self.assertIn("rf 3.77% = trailing 252-session mean", bk.build_email_html(df))

    def test_rf_fallback_printed(self):
        px = _panel().drop(columns=["^IRX"])
        df = bk.compute_metrics(bk._finish_price_panel(px, correct_yields=False))
        self.assertEqual(df.attrs["rf"], 0.045)
        self.assertEqual(df.attrs["rf_text"], "rf 4.5% (fallback: ^IRX unavailable)")
        self.assertIn("rf 4.5% (fallback: ^IRX unavailable)", bk.build_email_html(df))
        self.assertEqual(bk.BACKTEST_RF, 0.045)


class FearGreedTests(unittest.TestCase):
    def test_volatility_uses_vix(self):
        cal = bk._finish_price_panel(_panel(), correct_yields=False)
        fg = bk.compute_fear_greed(cal)
        self.assertTrue(fg["details"]["Volatility"]["value"].startswith("^VIX "))
        cal2 = cal.copy()
        cal2["VIXY"] = cal2["VIXY"] * np.linspace(1, 3, len(cal2))   # VIXY no longer matters
        self.assertEqual(bk.compute_fear_greed(cal2)["details"]["Volatility"],
                         fg["details"]["Volatility"])

    def test_ras_input_keeps_vixy_composite(self):
        cal = bk._finish_price_panel(_panel(), correct_yields=False)
        fg = bk.compute_fear_greed(cal)
        # rebuild the pre-D9 composite by hand: VIXY volatility + the other six components
        vixy = cal["VIXY"].dropna()
        ratio = vixy / vixy.rolling(50, min_periods=20).mean() - 1
        legacy_vol = max(0, min(100, 100 - float((ratio.dropna() <= ratio.iloc[-1]).mean() * 100)))
        others = [d["score"] for k, d in fg["details"].items() if k != "Volatility"]
        self.assertEqual(fg["score_ras_input"], round(float(np.mean([legacy_vol] + others)), 1))
        self.assertNotIn("score_ras_input", fg["details"])

    def test_missing_vix_omits_component(self):
        cal = bk._finish_price_panel(_panel(), correct_yields=False).drop(columns=["^VIX"])
        fg = bk.compute_fear_greed(cal)
        self.assertNotIn("Volatility", fg["details"])
        self.assertEqual(fg["n_components"], len(fg["details"]))
        self.assertLess(fg["n_components"], 7)


if __name__ == "__main__":
    unittest.main(verbosity=2)
