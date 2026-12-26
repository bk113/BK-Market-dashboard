"""Stub-based tests for the Edge tab regime backtest (no network).

Run: python -m unittest tests.test_edge_backtest -v
"""
import inspect
import os
import shutil
import sys
import tempfile
import unittest

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import bk_market_dashboard as bk  # noqa: E402

REQ = ["SPY", "TLT", "GLD", "BIL", "HYG", "EEM"]


def _sessions(start, n):
    """Weekday sessions minus a fake holiday every 50th weekday."""
    days = pd.bdate_range(start, periods=int(n * 1.03) + 5)
    days = days[[i % 50 != 7 for i in range(len(days))]]
    return days[:n]


def _prices(idx, seed=1):
    rng = np.random.default_rng(seed)
    return pd.DataFrame({t: 100 * np.cumprod(1 + rng.normal(0.0003, 0.01, len(idx))) for t in REQ}, index=idx)


def _labels(start, end):
    """Calendar-daily labels (weekends included), cycling through the regimes."""
    cal = pd.date_range(start, end, freq="D")
    cyc = ["Calm"] * 40 + ["Stressed"] * 15 + ["Crisis"] * 5
    return pd.Series([cyc[i % len(cyc)] for i in range(len(cal))], index=cal)


class EdgeBacktestTests(unittest.TestCase):
    def setUp(self):
        # temp data folder: no data/deep_history/ is spliced into the synthetic prices
        self.tmp = tempfile.mkdtemp()
        self._saved = bk.CACHE_FILE
        bk.CACHE_FILE = os.path.join(self.tmp, "prices_cache.csv")

    def tearDown(self):
        bk.CACHE_FILE = self._saved
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_uses_only_trading_sessions(self):
        idx = _sessions("2024-01-02", 300)
        px = _prices(idx)
        reg = _labels("2023-06-01", idx[-1])
        bt = bk.compute_backtest(px, reg)
        used = bt["daily_bk"].index
        self.assertTrue(set(used) <= set(idx))
        self.assertTrue((used.dayofweek < 5).all())
        self.assertEqual(len(used), bt["n_sessions"])
        self.assertEqual(sum(bt["regime_days"].values()), bt["n_sessions"])
        self.assertAlmostEqual(bt["years"], round((bt["n_sessions"] - 1) / 252, 2))

    def test_no_date_before_first_regime_label(self):
        idx = _sessions("2024-01-02", 400)
        px = _prices(idx)
        first_label = idx[120] + pd.Timedelta(hours=0)
        reg = _labels(first_label, idx[-1])
        bt = bk.compute_backtest(px, reg)
        start = pd.Timestamp(bt["start"])
        self.assertEqual(start, idx[121])                 # first session with a PRIOR-session label
        self.assertGreater(bt["daily_bk"].index.min(), first_label)
        self.assertEqual(bt["regime_start"], first_label.strftime("%Y-%m-%d"))
        self.assertEqual(bt["warmup_sessions"], 120)
        self.assertNotIn(None, [pt["regime"] for pt in bt["timeline"]])

    def test_last5y_window_is_backtest_sessions(self):
        # Since fix/backtest-session-labels the headline stats cover the full history;
        # the last BACKTEST_SESSIONS sessions are windows["last5y"].
        idx = _sessions("2018-01-02", bk.BACKTEST_SESSIONS + 300)
        bt = bk.compute_backtest(_prices(idx), _labels("2017-01-01", idx[-1]))
        w5 = bt["windows"]["last5y"]
        self.assertEqual(w5["n_sessions"], bk.BACKTEST_SESSIONS)
        self.assertEqual(pd.Timestamp(w5["end"]), idx[-1])
        self.assertEqual(pd.Timestamp(w5["start"]), idx[-bk.BACKTEST_SESSIONS])
        self.assertEqual(bt["n_sessions"], len(idx) - 1)        # first session has no prior-session label
        months = pd.Series(bt["daily_bk"].index.to_period("M"))
        self.assertEqual(bt["n_rebalances"], int((months != months.shift()).sum()) - 1)

    def test_no_label_returns_empty(self):
        idx = _sessions("2024-01-02", 100)
        self.assertEqual(bk.compute_backtest(_prices(idx), pd.Series(dtype=object)), {})
        self.assertEqual(bk.compute_backtest(_prices(idx), None), {})

    def test_text_dates_come_from_data(self):
        idx = _sessions("2024-01-02", 300)
        bt = bk.compute_backtest(_prices(idx), _labels("2024-03-01", idx[-1]))
        txt = bk._backtest_period_text(bt)
        self.assertIn(pd.Timestamp(bt["start"]).strftime("%d %b %Y"), txt["period"])
        self.assertIn(pd.Timestamp(bt["end"]).strftime("%d %b %Y"), txt["period"])
        self.assertEqual(txt["years"], f'{bt["years"]:.1f}')
        self.assertEqual(txt["regime_start"], "01 Mar 2024")
        src = inspect.getsource(bk.build_web_html)
        for hard in ("Apr 2021", "Apr 2026", "5-year evidence", "YEAR</div>", "(5 years)"):
            self.assertNotIn(hard, src)
        self.assertGreaterEqual(src.count("_backtest_period_text("), 3)
        self.assertIn("IN-SAMPLE RESULT", src)
        self.assertIn("fixed by the author (not fitted)", src)
        run_src = inspect.getsource(bk.run_once)
        self.assertIn('prices_td, regime_data.get("regime_series")', run_src)


if __name__ == "__main__":
    unittest.main(verbosity=2)
