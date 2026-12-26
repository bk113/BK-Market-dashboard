"""Regime state machine on NYSE sessions, ACWI deep-history splice, episodes.

Synthetic data only; HMM and GMM are switched off so the tests are fast.
Run: python -m unittest tests.test_regime_sessions -v
"""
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


def _sessions(start, end):
    return pd.bdate_range(start, end)


def _calendar(td):
    """Calendar-daily panel forward-filled over weekends, as download() returns."""
    idx = pd.date_range(td.index[0], td.index[-1], freq="D")
    return td.reindex(idx).ffill(limit=3)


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

    def write_deep(self, s):
        os.makedirs(os.path.join(self.tmp, "deep_history"), exist_ok=True)
        pd.DataFrame({"Close": s.values, "Volume": 0}, index=pd.Index(s.index, name="Date")).to_csv(
            os.path.join(self.tmp, "deep_history", "ACWI.csv"))


class SpliceTests(_Base):
    def test_factor_is_median_ratio_of_first_20_overlaps(self):
        rng = np.random.default_rng(1)
        d_idx = _sessions("2008-01-01", "2012-06-29")
        deep = pd.Series(100 * np.exp(np.cumsum(rng.normal(0, 0.01, len(d_idx)))), index=d_idx)
        self.write_deep(deep)
        c_idx = _sessions("2010-01-04", "2013-12-31")
        cache = pd.Series(1.25 * deep.reindex(c_idx).ffill().values, index=c_idx)
        cache.iloc[:20] *= np.linspace(0.99, 1.01, 20)        # ratio spread over the overlap
        cache.iloc[20:] = cache.iloc[20:].values              # rest exact
        td = pd.DataFrame({"ACWI": cache})
        px, info = bk._regime_world_sessions(_calendar(td), td, "ACWI")
        want = float(np.median((cache.iloc[:20] / deep.reindex(c_idx[:20])).values))
        self.assertAlmostEqual(info["factor"], want, places=12)
        self.assertEqual(info["n_overlap"], 20)
        self.assertEqual(px.index[0], d_idx[0])
        self.assertEqual(px.loc[c_idx[0]], cache.iloc[0])          # cache part not rescaled
        self.assertAlmostEqual(px.loc[d_idx[0]], deep.iloc[0] * want)
        self.assertFalse(px.index.duplicated().any())
        # never stored: only the deep file exists in the data folder
        self.assertEqual(sorted(os.listdir(self.tmp)), ["deep_history"])
        self.assertEqual(os.listdir(os.path.join(self.tmp, "deep_history")), ["ACWI.csv"])

    def test_no_deep_file_uses_cache_only(self):
        c_idx = _sessions("2018-01-01", "2020-12-31")
        td = pd.DataFrame({"ACWI": np.linspace(100, 120, len(c_idx))}, index=c_idx)
        px, info = bk._regime_world_sessions(_calendar(td), td, "ACWI")
        self.assertIsNone(info["factor"])
        self.assertEqual(px.index[0], c_idx[0])

    def test_nan_rows_dropped(self):
        c_idx = _sessions("2018-01-01", "2020-12-31")
        td = pd.DataFrame({"ACWI": np.linspace(100, 120, len(c_idx))}, index=c_idx)
        td.iloc[100:103] = np.nan
        px, _ = bk._regime_world_sessions(_calendar(td), td, "ACWI")
        self.assertEqual(len(px), len(c_idx) - 3)


class SessionStateMachineTests(_Base):
    def _panel(self):
        rng = np.random.default_rng(7)
        idx = _sessions("2015-01-01", "2019-12-31")
        r = rng.normal(0.0003, 0.008, len(idx))
        r[-40:] = rng.normal(0, 0.03, 40)                      # volatile tail -> Stressed/Crisis
        return pd.DataFrame({"ACWI": 100 * np.exp(np.cumsum(r))}, index=idx)

    def test_labels_on_sessions_only(self):
        td = self._panel()
        rd = bk.compute_regime(_calendar(td), td)
        reg = rd["regime_series"]
        self.assertTrue(reg.index.isin(td.index).all())
        self.assertTrue((reg.index.dayofweek < 5).all())
        # streak counted in sessions
        streak = 1
        while reg.iloc[-1 - streak] == reg.iloc[-1]:
            streak += 1
        self.assertEqual(rd["days_in_regime"], streak)
        self.assertEqual(rd["regime_since"], str(reg.index[-streak].date()))
        self.assertEqual(rd["last_label_date"], str(td.index[-1].date()))

    def test_vol_and_thresholds_from_sessions(self):
        td = self._panel()
        rd = bk.compute_regime(_calendar(td), td)
        r = td["ACWI"].pct_change()
        want_vol = float(r.tail(20).std() * np.sqrt(252))
        self.assertAlmostEqual(rd["thresholds"]["vol"], want_vol, places=12)
        self.assertAlmostEqual(rd["drivers"]["vol_now"], round(want_vol * 100, 1))
        dd = td["ACWI"] / td["ACWI"].rolling(252, min_periods=20).max() - 1
        s = pd.DataFrame({"vol": r.rolling(20, min_periods=10).std() * np.sqrt(252), "dd": dd}).dropna()
        p70 = float(s["vol"].expanding(min_periods=252).quantile(0.70).shift(1).iloc[-1])
        p10 = float(s["dd"].expanding(min_periods=252).quantile(0.10).shift(1).iloc[-1])
        self.assertAlmostEqual(rd["thresholds"]["vol_p70"], p70, places=12)
        self.assertAlmostEqual(rd["thresholds"]["dd_p10"], p10, places=12)

    def test_stats_spells_and_median(self):
        td = self._panel()
        rd = bk.compute_regime(_calendar(td), td)
        reg = rd["regime_series"]
        g = (reg != reg.shift()).cumsum()
        runs = reg.groupby(g).agg(["first", "size"])
        for k in ("Calm", "Stressed", "Crisis"):
            sizes = runs.loc[runs["first"] == k, "size"]
            self.assertEqual(rd["stats"][k]["spells"], len(sizes))
            self.assertEqual(rd["stats"][k]["days"], int(sizes.sum()))
            if len(sizes):
                self.assertAlmostEqual(rd["stats"][k]["median_duration"], round(float(sizes.median()), 1))
        self.assertEqual(len(rd["timeline"]), min(504, len(reg)))


class EpisodeTests(_Base):
    def test_episode_rule(self):
        idx = _sessions("2015-01-01", "2018-12-31")
        p = np.full(len(idx), 100.0) * (1 + 0.001 * np.sin(np.arange(len(idx))))
        p[400:406] = 80.0      # 6 sessions below -15%
        p[406:410] = 88.0      # still below -10%
        p[410] = 95.0          # recovery close
        p[600:603] = 82.0      # 3 sessions below -15% + recovery = 4 < 5: not an episode
        p[603] = 96.0
        td = pd.DataFrame({"ACWI": p}, index=idx)
        rd = bk.compute_regime(_calendar(td), td)
        eps = rd["episodes"]
        self.assertEqual(len(eps), 1)
        self.assertEqual(eps[0]["sessions"], 11)        # first close < -15% to the recovery close, both counted
        self.assertLess(eps[0]["depth"], -19.0)


class EdgeTextTests(unittest.TestCase):
    def test_warmup_clause(self):
        bt = {"start": "2021-12-17", "end": "2026-12-24", "years": 5.0, "regime_start": "2009-04-24",
              "warmup_sessions": 0, "n_sessions": 1260}
        self.assertIn("before the first session of the price panel", bk._backtest_period_text(bt)["warmup_clause"])
        bt["warmup_sessions"] = 120
        self.assertEqual(bk._backtest_period_text(bt)["warmup_clause"], " after a 120-session warm-up")


class RegimeTabTextTests(unittest.TestCase):
    def test_tab_wording(self):
        import inspect
        src = inspect.getsource(bk.build_web_html)
        for txt in ("consecutive NYSE sessions", "SESSIONS", "Median length", "Spells",
                    "from 252-session high", "First labelled session",
                    "The first episode is measured from ACWI&#8217;s first close"):
            self.assertIn(txt, src, txt)
        self.assertNotIn("consecutive trading days", src)
        self.assertNotIn("_total_days / 252", src)
        self.assertNotIn("REGIME TIMELINE — LAST 2 YEARS", src)


if __name__ == "__main__":
    unittest.main()
