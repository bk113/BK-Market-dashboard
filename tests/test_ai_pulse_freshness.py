"""Stub-based tests for AI Pulse freshness (no network).

Run: python -m unittest tests.test_ai_pulse_freshness -v
"""
import importlib.util
import os
import sys
import unittest

import numpy as np
import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
_spec = importlib.util.spec_from_file_location("fetch_ai_pulse", os.path.join(ROOT, "scripts", "fetch_ai_pulse.py"))
ap = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(ap)
import market_freshness as mf  # noqa: E402

D = pd.Timestamp("2026-12-23")
NOW = pd.Timestamp("2026-12-24 04:00", tz="UTC")
NAMES = list(ap.BASKET)
US = [t for t in NAMES if t not in ap.NON_US_SESSION_TICKERS]


def _closes(last_day=D, n=70):
    idx = pd.bdate_range(end=last_day, periods=n)
    return pd.Series(np.linspace(100, 110, n), index=idx)


def _basket(lagging=()):
    return {t: _closes(D - pd.offsets.BDay(1) if t in lagging else D) for t in NAMES}


def _no_fetch(t):
    return None, None


class AlignLatestBarTests(unittest.TestCase):
    def test_first_name_lags_picks_newest_date(self):
        first = NAMES[0]
        _cb, price_date, stale, n_with, n_tot = ap.align_latest_bar(_basket([first]), NOW, fetch=_no_fetch)
        self.assertEqual(price_date, D.date())             # not the first name's 2026-12-22
        self.assertEqual(stale, [first])
        self.assertEqual((n_with, n_tot), (len(US) - 1, len(US)))

    def test_repair_fills_lagging_name(self):
        lag = US[3]
        hist = pd.DataFrame({"Close": [111.5], "Volume": [1.0]}, index=pd.DatetimeIndex([D]))
        calls = []

        def fetch(t):
            calls.append(t)
            return (hist, None) if t == lag else (None, None)

        cb, price_date, stale, n_with, n_tot = ap.align_latest_bar(_basket([lag]), NOW, fetch=fetch)
        self.assertEqual(calls, [lag])
        self.assertEqual(cb[lag].index[-1], D)
        self.assertEqual(cb[lag].iloc[-1], 111.5)
        self.assertEqual(stale, [])
        self.assertEqual(n_with, n_tot)
        self.assertTrue(mf.fresh_rule(str(price_date), D.date(), n_with, n_tot))

    def test_metadata_fallback_rejected_keeps_name_stale(self):
        lag = US[0]
        meta = {"regularMarketPrice": 109.0,
                "regularMarketTime": int(pd.Timestamp("2026-12-23 19:00", tz="UTC").timestamp())}
        cb, _pd, stale, _n, _t = ap.align_latest_bar(_basket([lag]), NOW, fetch=lambda t: (None, meta))
        self.assertEqual(stale, [lag])                      # before 20:00Z -> not used
        self.assertEqual(cb[lag].index[-1], D - pd.offsets.BDay(1))

    def test_below_95pct_coverage_gives_fresh_false(self):
        two = US[:2]                                        # 25/27 = 92.6%
        _cb, price_date, stale, n_with, n_tot = ap.align_latest_bar(_basket(two), NOW, fetch=_no_fetch)
        self.assertEqual(stale, sorted(two))
        self.assertLess(n_with, mf.GAP_FRESH_MIN * n_tot)
        self.assertFalse(mf.fresh_rule(str(price_date), D.date(), n_with, n_tot))
        one = US[:1]                                        # 26/27 = 96.3% -> fresh stays true
        _cb, price_date, _s, n_with, n_tot = ap.align_latest_bar(_basket(one), NOW, fetch=_no_fetch)
        self.assertTrue(mf.fresh_rule(str(price_date), D.date(), n_with, n_tot))

    def test_non_us_name_lagging_does_not_count_against_coverage(self):
        ks = sorted(ap.NON_US_SESSION_TICKERS)
        _cb, price_date, stale, n_with, n_tot = ap.align_latest_bar(_basket(ks), NOW, fetch=_no_fetch)
        self.assertEqual(stale, ks)                         # listed ...
        self.assertEqual(n_with, n_tot)                     # ... but not counted

    def test_fresh_rule_requires_latest_session(self):
        self.assertFalse(mf.fresh_rule("2026-12-22", D.date(), 27, 27))
        self.assertTrue(mf.fresh_rule("2026-12-23", D.date(), 27, 27))
        self.assertTrue(mf.fresh_rule("2026-12-23", D.date(), None, None))


class StaleExitCodeTests(unittest.TestCase):
    def test_normal_day_fails_only_after_close_plus_90(self):
        # 2026-12-23: NYSE close 21:00Z (EST) -> deadline 22:30Z
        self.assertEqual(mf.session_close_utc("2026-12-23"), pd.Timestamp("2026-12-23 21:00", tz="UTC"))
        self.assertEqual(ap.stale_exit_code(False, D.date(), pd.Timestamp("2026-12-23 22:29", tz="UTC")), 0)
        self.assertEqual(ap.stale_exit_code(False, D.date(), pd.Timestamp("2026-12-23 22:31", tz="UTC")), 1)

    def test_early_close_day_uses_calendar(self):
        try:
            import pandas_market_calendars  # noqa: F401
        except ImportError:
            self.skipTest("pandas_market_calendars not installed (fallback assumes 21:00Z)")
        day = pd.Timestamp("2026-11-27").date()             # day after Thanksgiving, 13:00 ET
        self.assertEqual(mf.session_close_utc(day), pd.Timestamp("2026-11-27 18:00", tz="UTC"))
        self.assertEqual(ap.stale_exit_code(False, day, pd.Timestamp("2026-11-27 19:29", tz="UTC")), 0)
        self.assertEqual(ap.stale_exit_code(False, day, pd.Timestamp("2026-11-27 19:31", tz="UTC")), 1)
        self.assertEqual(mf.last_completed_nyse_session(pd.Timestamp("2026-11-27 18:05").to_pydatetime()), day)

    def test_fresh_exits_zero_even_late(self):
        self.assertEqual(ap.stale_exit_code(True, D.date(), pd.Timestamp("2026-12-30 12:00", tz="UTC")), 0)


class MainRunTests(unittest.TestCase):
    """main() with every network call stubbed, in a temp folder."""

    def setUp(self):
        import tempfile
        from unittest import mock
        self._cwd = os.getcwd()
        self.tmp = tempfile.mkdtemp()
        os.makedirs(os.path.join(self.tmp, "docs", "data"))
        os.chdir(self.tmp)
        self.out = os.path.join(self.tmp, "docs", "data", "ai_pulse.json")
        self.patches = [
            mock.patch.object(ap, "fetch_fundamentals", lambda t: {
                "pe_ttm": None, "pe_fwd": None, "ev_ebitda": None, "beta": None, "market_cap": None}),
            mock.patch.object(ap, "fetch_benchmarks", lambda: []),
            mock.patch.object(ap, "fetch_fred_series", lambda g: {}),
            mock.patch.object(ap, "build_synthesis", lambda *a: ("stub", "fallback")),
            mock.patch.object(ap, "last_completed_nyse_session", lambda *a: D.date()),
            mock.patch.object(ap, "session_close_utc", lambda d: pd.Timestamp("2026-12-23 21:00", tz="UTC")),
        ]
        for p in self.patches:
            p.start()

    def tearDown(self):
        for p in self.patches:
            p.stop()
        os.chdir(self._cwd)

    def _run(self, last_day):
        import json
        from unittest import mock
        raw = pd.concat({t: pd.DataFrame({"Close": _closes(last_day)}) for t in NAMES}, axis=1)
        code = 0
        with mock.patch.object(ap.yf, "download", lambda *a, **k: raw):
            try:
                ap.main()
            except SystemExit as e:
                code = e.code
        with open(self.out) as f:
            return code, json.load(f)

    def test_stale_run_writes_json_then_exits_nonzero(self):
        code, js = self._run(D - pd.offsets.BDay(1))       # basket one session behind, now >> 22:30Z
        self.assertEqual(code, 1)
        self.assertFalse(js["fresh"])
        self.assertEqual(js["price_as_of_date"], "2026-12-22")
        self.assertIn("basket_stale_tickers", js)

    def test_fresh_run_exits_zero(self):
        code, js = self._run(D)
        self.assertEqual(code, 0)
        self.assertTrue(js["fresh"])
        self.assertEqual(js["basket_stale_tickers"], [])

    def test_fresh_fred_only_refresh_exits_zero(self):
        import json
        with open(self.out, "w") as f:
            json.dump({"price_as_of_date": "2026-12-23", "fresh": True}, f)
        code = None
        try:
            ap.main()
        except SystemExit as e:
            code = e.code
        self.assertEqual(code, 0)
        with open(self.out) as f:
            self.assertIn("fred_credit_checked_at", json.load(f))


if __name__ == "__main__":
    unittest.main(verbosity=2)
