"""Label/caption accuracy (text only). Renders build_web_html on the real cache
with stub Fragility / regime / trend inputs; no network.

Run: python -m unittest tests.test_labels_accuracy -v
"""
import inspect
import os
import sys
import unittest

import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import bk_market_dashboard as bk  # noqa: E402


def _render():
    c = pd.read_csv(bk.CACHE_FILE, index_col=0, parse_dates=True)
    tickers = [t for _s, t, _n, _b in bk.UNIVERSE if t not in bk.SYNTHETIC_TICKERS]
    cal = bk._finish_price_panel(c.ffill(limit=3).dropna(how="all")[[t for t in tickers if t in c.columns]])
    td = bk.load_trading_day_panel(cal)
    df = bk.compute_metrics(td)
    fr = df[["ticker", "name", "section"]].copy()
    fr["fragility"] = 50.0
    fr["rag"] = "WATCH"
    for k in ("dd", "vol", "cvar", "trend", "corr", "volz"):
        fr["pillar_" + k] = 0.0
    fr.attrs["system_score"] = 50.0
    fr.attrs["regime"] = "WATCH"
    reg = pd.Series("Calm", index=cal.index[300:])
    reg.iloc[::40] = "Stressed"
    rd = {"regime": "Calm", "days_in_regime": 1, "timeline": [], "stats": {},
          "drivers": {"vol_now": 10, "vol_pct": 50, "dd_now": -1, "dd_pct": 50}, "episodes": [],
          "hmm_probs": None, "hmm_regime": None, "gmm_regime": None, "consensus": "Calm",
          "model_agreement": 1, "models_available": 1, "transition_risk": "N/A",
          "transition_desc": "", "regime_series": reg}
    pts = [{"date": f"2026-{m:02d}-01", "score": s, "regime": r} for m, s, r in
           ((1, 45.0, "Moderate"), (2, 60.0, "Stressed"), (3, 72.0, "Crisis"))]
    ft = {"trend": pts, "current": 72.0, "peak_2y": 72.0, "trough_2y": 45.0, "avg_2y": 59.0}
    bt = bk.compute_backtest(td, reg)
    return df, bk.build_web_html(df, fr, cal, rd, None, ft, None, bt, [])


class LabelsAccuracyTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.df, cls.html = _render()

    def test_l1_drawdown_label(self):
        h = self.html
        self.assertIn(">DD 1Y high</th>", h)
        self.assertIn("Median DD 1Y high:", h)   # medians since fix/risk-rules
        # "Max DD" survives only inside the Edge backtest block (a true maximum over the path)
        a, b = h.index("REGIME ALLOCATION BACKTEST"), h.index("BACKTEST METHODOLOGY")
        outside = h[:a].count("Max DD") + h[b:].count("Max DD")
        self.assertEqual(outside, 0)
        # backtest tables label the row "Max drawdown" (fix/backtest-session-labels)
        self.assertGreaterEqual(h[a:b].count("Max DD") + h[a:b].count("Max drawdown"), 1)
        email = bk.build_email_html(self.df)
        self.assertNotIn("Max DD", email)
        self.assertIn("DD 1Y high", email)
        for fn in (bk.render_report, bk.render_pptx):
            src = inspect.getsource(fn)
            self.assertNotIn("Max DD", src)
            self.assertNotIn("Max Drawdown", src)

    def test_l2_momentum_description(self):
        src = inspect.getsource(bk.compute_bk_opportunity_scores)
        self.assertNotIn("1M×0.2 + 3M×0.5 + 6M×0.3", src)
        self.assertIn("21 / 63 / 126 daily rows", src)
        self.assertIn("about 3 / 9 / 18 weeks", src)
        self.assertNotIn("1M×0.2 + 3M×0.5 + 6M×0.3", inspect.getsource(bk.build_web_html))

    def test_l3_l4_fragility_captions(self):
        h = self.html
        self.assertIn("&#183; Scored instruments: v2.3 engine", h)   # stub has no n_system: no number shown
        self.assertNotIn("44 scored instruments", h)
        self.assertNotIn("47 core instruments", h)
        # legacy engine retired from display (feat/fragility-44-scope): no legacy caption line
        self.assertNotIn("legacy engine, Drawdown 22% + CVaR 20% + Correlation 18% + Vol 15% + Trend 15% + Volume 10%", h)
        self.assertNotIn("legacy rows", h)
        self.assertNotIn("standardised z-scores", h)
        self.assertIn("contribution points = pillar weight &#215; robust z-score &#215; 100", h)

    def test_l5_trend_legend(self):
        h = self.html
        self.assertNotIn("Dashed lines = regime thresholds", h)
        self.assertIn("one band; the chart does not split at 40", h)
        self.assertIn("70 = CRITICAL threshold; 50 = reference line (ELEVATED starts at 55)", h)

    def test_l6_moderate_kept(self):
        h = self.html
        self.assertIn("3-regime allocation (Moderate/Stressed/Crisis)", h)
        self.assertNotIn("(Calm/Stressed/Crisis)", h)
        w = h.index("REGIME ALLOCATION WEIGHTS")
        self.assertIn(">MODERATE</th>", h[w:w + 1500])


if __name__ == "__main__":
    unittest.main(verbosity=2)
