"""Edge regime backtest on session labels: full history, windows, controls, no substitution.

Synthetic data only (no network). CACHE_FILE points at a temp folder, so deep history is
read only where a test writes it.
Run: python -m unittest tests.test_backtest_sessions -v
"""
import inspect
import os
import shutil
import sys
import tempfile
import unittest

import numpy as np
import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import bk_market_dashboard as bk  # noqa: E402

REQ = bk.BACKTEST_TICKERS


def _prices(idx, seed=1, cols=REQ):
    rng = np.random.default_rng(seed)
    return pd.DataFrame({t: 100 * np.cumprod(1 + rng.normal(0.0003, 0.01, len(idx))) for t in cols}, index=idx)


def _labels(idx, cycle=None):
    cyc = cycle or (["Calm"] * 40 + ["Stressed"] * 15 + ["Crisis"] * 5)
    return pd.Series([cyc[i % len(cyc)] for i in range(len(idx))], index=idx)


def _old_regime_world_sessions(prices_td, world_col):
    """The pre-refactor splice body of _regime_world_sessions (reference for test 9)."""
    cache_px = prices_td[world_col].dropna()
    path = os.path.join(os.path.dirname(os.path.abspath(bk.CACHE_FILE)), "deep_history", world_col + ".csv")
    deep = pd.read_csv(path, index_col=0, parse_dates=True)["Close"].astype(float).dropna()
    deep.index = deep.index.normalize()
    overlap = cache_px.index.intersection(deep.index)[:bk.REGIME_SPLICE_OVERLAP]
    factor = float((cache_px.loc[overlap] / deep.loc[overlap]).median())
    older = deep[deep.index < cache_px.index[0]] * factor
    return pd.concat([older, cache_px]), factor


class _Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self._saved = (bk.CACHE_FILE, bk._HAS_HMM, bk._HAS_GMM)
        bk.CACHE_FILE = os.path.join(self.tmp, "prices_cache.csv")
        bk._HAS_HMM = False
        bk._HAS_GMM = False

    def tearDown(self):
        bk.CACHE_FILE, bk._HAS_HMM, bk._HAS_GMM = self._saved
        shutil.rmtree(self.tmp, ignore_errors=True)

    def write_deep(self, ticker, s):
        os.makedirs(os.path.join(self.tmp, "deep_history"), exist_ok=True)
        pd.DataFrame({"Close": s.values, "Volume": 0}, index=pd.Index(s.index, name="Date")).to_csv(
            os.path.join(self.tmp, "deep_history", f"{ticker}.csv"))


class BacktestSessionTests(_Base):
    # 1
    def test_missing_ticker_returns_empty_without_spy_substitution(self):
        idx = pd.bdate_range("2020-01-01", periods=300)
        px = _prices(idx).drop(columns=["HYG"])
        self.assertEqual(bk.compute_backtest(px, _labels(idx)), {})
        self.assertIn("HYG", bk._BACKTEST_STATUS["reason"])
        src = inspect.getsource(bk.compute_backtest)
        self.assertNotIn('] = px["SPY"]', src)              # the old "fill missing tickers with SPY"
        self.assertNotIn('ALLOC.get(', src)
        self.assertIn("Backtest unavailable: ", inspect.getsource(bk.build_web_html))                  # the old ALLOC.get(..., ALLOC["Calm"]) fallback

    # 2
    def test_missing_or_unknown_label_returns_empty(self):
        idx = pd.bdate_range("2020-01-01", periods=300)
        px = _prices(idx)
        lab = _labels(idx)
        lab.iloc[150:160] = np.nan                     # 10 sessions > forward-fill limit
        self.assertEqual(bk.compute_backtest(px, lab), {})
        self.assertIn("label missing", bk._BACKTEST_STATUS["reason"])
        lab = _labels(idx)
        lab.iloc[200] = "Euphoric"
        self.assertEqual(bk.compute_backtest(px, lab), {})
        self.assertIn("Euphoric", bk._BACKTEST_STATUS["reason"])

    # 3
    def test_reset_uses_label_of_last_session_of_previous_month(self):
        idx = pd.bdate_range("2021-01-04", "2021-04-30")
        px = _prices(idx)
        lab = pd.Series("Calm", index=idx)
        last_jan = idx[idx.month == 1][-1]
        first_feb = idx[idx.month == 2][0]
        lab.loc[last_jan] = "Crisis"                   # only the last January session is Crisis
        bt = bk.compute_backtest(px, lab)
        r = px.pct_change()
        w = pd.Series(bk.BACKTEST_ALLOC["Crisis"])
        # BK return on the first February session = Crisis weights x that day's returns
        daily = bt["daily_bk"]
        got = daily.loc[first_feb] / daily.shift(1).loc[first_feb] - 1
        self.assertAlmostEqual(got, float((r.loc[first_feb, REQ] * w).sum()), places=12)
        # held through February, back to Calm in March
        self.assertEqual(bt["held_days"]["Crisis"], int((idx.month == 2).sum()))

    # 4
    def test_constant_label_equals_static_mix(self):
        idx = pd.bdate_range("2019-01-01", periods=400)
        px = _prices(idx, seed=3)
        bt = bk.compute_backtest(px, pd.Series("Stressed", index=idx))
        st = bt["controls"]["full"]["static_avg_held"]
        self.assertEqual(st["weights"], {t: bk.BACKTEST_ALLOC["Stressed"][t] for t in REQ})
        self.assertEqual(bt["bk"], st["stats"])

    # 5
    def test_held_days_sum(self):
        idx = pd.bdate_range("2019-01-01", periods=500)
        bt = bk.compute_backtest(_prices(idx), _labels(idx))
        self.assertEqual(sum(bt["held_days"].values()), bt["n_sessions"] - 1)
        self.assertEqual(sum(bt["regime_days"].values()), bt["n_sessions"])

    # 6
    def test_conditional_counts_and_standard_error(self):
        idx = pd.bdate_range("2019-01-01", periods=500)
        px = _prices(idx, seed=5)
        lab = _labels(idx)
        bt = bk.compute_backtest(px, lab)
        cd = bt["conditional"]
        # every session with a prior-session label, i.e. every window session (the first
        # one's SPY return comes from the session before the window)
        self.assertEqual(sum(v["n"] for v in cd.values()), bt["n_sessions"])
        spy = px["SPY"].pct_change()
        sig = lab.shift(1)
        for k in ("Calm", "Stressed", "Crisis"):
            x = spy[sig == k].dropna()
            self.assertEqual(cd[k]["n"], len(x))
            self.assertAlmostEqual(cd[k]["se_mean_ann"], round(x.std() / np.sqrt(len(x)) * 252 * 100, 1))
            self.assertAlmostEqual(cd[k]["vol_ann"], round(x.std() * np.sqrt(252) * 100, 1))
            self.assertAlmostEqual(cd[k]["mean_ann"], round(x.mean() * 252 * 100, 1))

    # 7
    def test_last5y_window_uses_full_history_labels(self):
        idx = pd.bdate_range("2012-01-02", periods=bk.BACKTEST_SESSIONS + 700)
        px = _prices(idx, seed=7)
        lab = _labels(idx)
        bt = bk.compute_backtest(px, lab)
        w5 = bt["windows"]["last5y"]
        self.assertEqual(w5["n_sessions"], bk.BACKTEST_SESSIONS)
        self.assertEqual(pd.Timestamp(w5["end"]), idx[-1])
        self.assertEqual(pd.Timestamp(w5["start"]), idx[-bk.BACKTEST_SESSIONS])
        self.assertEqual(bt["n_sessions"], len(idx) - 1)          # full history from the first lagged label
        # same daily returns as the full run over the window: rebasing the full path
        d = bt["daily_bk"]
        sub = d.loc[w5["start"]:] / d.loc[w5["start"]]
        self.assertAlmostEqual(w5["bk"]["total"], round((sub.iloc[-1] - 1) * 100, 1))
        self.assertEqual(sum(w5["held_days"].values()), bk.BACKTEST_SESSIONS - 1)

    # 8
    def test_subperiods_rebased(self):
        idx = pd.bdate_range("2009-04-01", "2023-06-30")
        px = _prices(idx, seed=8)
        bt = bk.compute_backtest(px, _labels(idx))
        sps = bt["subperiods"]
        self.assertEqual([s["start"][:4] for s in sps], ["2009", "2014", "2020", "2022"])
        d = bt["daily_bk"]
        for s in sps:
            path = d.loc[s["start"]:s["end"]] / d.loc[s["start"]]
            self.assertEqual(path.iloc[0], 1.0)
            self.assertAlmostEqual(s["bk"]["total"], round((path.iloc[-1] - 1) * 100, 1))
        self.assertEqual(sps[-1]["end"], idx[-1].strftime("%Y-%m-%d"))

    # 9
    def test_splice_helper_same_factor_as_before_for_regime(self):
        rng = np.random.default_rng(9)
        d_idx = pd.bdate_range("2006-01-02", "2012-06-29")
        deep = pd.Series(100 * np.exp(np.cumsum(rng.normal(0, 0.01, len(d_idx)))), index=d_idx)
        self.write_deep("ACWI", deep)
        c_idx = pd.bdate_range("2010-01-04", "2014-12-31")
        cache = pd.Series(0.97 * deep.reindex(c_idx).ffill().values * np.linspace(0.995, 1.005, len(c_idx)),
                          index=c_idx)
        td = pd.DataFrame({"ACWI": cache})
        old_px, old_f = _old_regime_world_sessions(td, "ACWI")
        new_px, info = bk._regime_world_sessions(td, td, "ACWI")
        self.assertEqual(info["factor"], old_f)
        pd.testing.assert_series_equal(new_px, old_px, check_names=False)
        h_px, h_info = bk._splice_deep_history(td["ACWI"].dropna(), "ACWI")
        self.assertEqual(h_info["factor"], old_f)
        # compute_regime output unchanged when the old splice is swapped in
        cal = td.reindex(pd.date_range(c_idx[0], c_idx[-1], freq="D")).ffill(limit=3)
        new = bk.compute_regime(cal, td)
        saved = bk._regime_world_sessions
        try:
            bk._regime_world_sessions = lambda p, ptd, col: (_old_regime_world_sessions(ptd, col)[0], info)
            old = bk.compute_regime(cal, td)
        finally:
            bk._regime_world_sessions = saved
        pd.testing.assert_series_equal(new["regime_series"], old["regime_series"])
        self.assertEqual({k: v for k, v in new.items() if k != "regime_series"},
                         {k: v for k, v in old.items() if k != "regime_series"})

    def test_backtest_splices_deep_history_and_ffill_limit(self):
        c_idx = pd.bdate_range("2015-01-01", periods=600)
        px = _prices(c_idx, seed=11)
        d_idx = pd.bdate_range("2012-01-02", c_idx[30])
        for t in REQ:
            self.write_deep(t, pd.Series(np.linspace(50, 60, len(d_idx)), index=d_idx))
        lab = _labels(pd.bdate_range("2013-01-01", c_idx[-1]))
        bt = bk.compute_backtest(px, lab)
        self.assertEqual(bt["start"], pd.bdate_range("2013-01-01", periods=2)[1].strftime("%Y-%m-%d"))
        self.assertEqual(bt["splice"]["SPY"]["n_overlap"], bk.REGIME_SPLICE_OVERLAP)
        # a gap longer than the forward-fill limit inside the window fails loudly
        gap = px.copy()
        gap.iloc[300:300 + bk.BACKTEST_FFILL_LIMIT + 1, gap.columns.get_loc("GLD")] = np.nan
        self.assertEqual(bk.compute_backtest(gap, lab), {})
        self.assertIn("GLD", bk._BACKTEST_STATUS["reason"])
        ok = px.copy()
        ok.iloc[300:300 + bk.BACKTEST_FFILL_LIMIT, ok.columns.get_loc("GLD")] = np.nan
        self.assertTrue(bk.compute_backtest(ok, lab))


if __name__ == "__main__":
    unittest.main(verbosity=2)
