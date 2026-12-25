"""Layer 1 winsorization restore (PR B). Stub-based, no network, no real data files touched.

Run: python -m unittest tests.test_winsorization -v
"""
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import numpy as np
import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tools", "fragility_migration"))
import layer1_data as l1  # noqa: E402
import build_canonical_panel as bcp  # noqa: E402
import bk_market_dashboard as bk  # noqa: E402

FRI = pd.Timestamp("2026-12-25 22:30", tz="UTC")
MON = pd.Timestamp("2026-12-28 22:30", tz="UTC")
BOUNDS_TXT = "column,lower_bound,upper_bound,n_clipped\nEQ | US (S&P 500),-0.05,0.05,3\n"


def _tiny_panel(clip_log=None):
    idx = pd.bdate_range("2026-12-01", periods=5)
    p = pd.DataFrame({"EQ | World (ACWI)": [1.0, 1.01, 1.02, 1.0, 1.03]}, index=idx)
    if clip_log is not None:
        clip_log.record("SPY", idx[2], "daily_ret", 0.5, 0.05, "daily_return_winsorization", bound=0.05)
    return {"prices": p, "returns": p.pct_change(), "volumes": p * np.nan, "winsor_report": pd.DataFrame()}


class PanelBuildTriggerTests(unittest.TestCase):
    """build_canonical_panel.main() with every heavy step stubbed."""

    def _run_main(self, now, bounds_txt):
        d = Path(tempfile.mkdtemp())
        wp = d / "winsorization_report.csv"
        if bounds_txt is not None:
            wp.write_text(bounds_txt)
        calls = []

        def _refresh(prices_cache_path=None, out_path=None):
            calls.append(out_path)
            Path(out_path).write_text("column,lower_bound,upper_bound,n_clipped\nREFRESHED,-1,1,1\n")

        with mock.patch.object(bcp, "DATA_DIR", d), \
             mock.patch.object(bcp, "FRED_MANUAL_DIR", d / "no_fred"), \
             mock.patch.object(bcp, "build_panel_from_layer1",
                               lambda prices_cache_path=None, volumes_cache_path=None, clip_log=None: _tiny_panel(clip_log)), \
             mock.patch.object(bcp, "load_mapping", lambda: ([], [])), \
             mock.patch.object(bcp, "build_metadata", lambda *a, **k: pd.DataFrame({"name": []})), \
             mock.patch.object(bcp, "refresh_winsor_bounds", _refresh), \
             mock.patch.object(bcp, "winsor_refresh_due",
                               lambda path=None: l1.winsor_refresh_due(now_utc=now, path=path)):
            bcp.main()
        return d, wp, calls

    def test_normal_run_keeps_bounds(self):
        d, wp, calls = self._run_main(FRI, BOUNDS_TXT)
        self.assertEqual(calls, [])
        self.assertEqual(wp.read_text(), BOUNDS_TXT)

    def test_monday_refreshes(self):
        _d, wp, calls = self._run_main(MON, BOUNDS_TXT)
        self.assertEqual(len(calls), 1)
        self.assertIn("REFRESHED", wp.read_text())

    def test_missing_or_empty_refreshes(self):
        for txt in (None, "\n"):
            _d, wp, calls = self._run_main(FRI, txt)
            self.assertEqual(len(calls), 1, txt)
            self.assertIn("REFRESHED", wp.read_text())

    def test_clip_log_written(self):
        d, _wp, _calls = self._run_main(FRI, BOUNDS_TXT)
        log = pd.read_csv(d / "clip_log.csv")
        self.assertEqual(list(log.columns), l1._CLIP_LOG_FIELDS)
        self.assertEqual(len(log), 1)
        r = log.iloc[0]
        self.assertEqual((r["ticker"], r["date"], r["raw_value"], r["clipped_value"], r["bound"]),
                         ("SPY", "2026-12-03", 0.5, 0.05, 0.05))

    def test_refresh_due_rule(self):
        d = Path(tempfile.mkdtemp()); wp = d / "w.csv"
        self.assertEqual(l1.winsor_refresh_due(FRI, str(wp))[0], True)       # missing
        wp.write_text("\n")
        self.assertEqual(l1.winsor_refresh_due(FRI, str(wp))[0], True)       # empty
        wp.write_text(BOUNDS_TXT)
        self.assertEqual(l1.winsor_refresh_due(FRI, str(wp)), (False, ""))   # normal day
        self.assertEqual(l1.winsor_refresh_due(MON, str(wp)), (True, "Monday (UTC)"))
        # Monday 01:00 SGT is still Sunday UTC -> not due
        self.assertFalse(l1.winsor_refresh_due(pd.Timestamp("2026-12-27 17:00", tz="UTC"), str(wp))[0])


class ClipApplyTests(unittest.TestCase):
    def setUp(self):
        self._saved = l1._winsor_bounds_cache

    def tearDown(self):
        l1._winsor_bounds_cache = self._saved

    def test_clipping_applies_bound_exactly(self):
        cn = l1.TICKER_TO_CANONICAL["SPY"]
        l1._winsor_bounds_cache = {cn: (-0.05, 0.05)}
        idx = pd.bdate_range("2026-11-02", periods=8)
        px = pd.DataFrame({"SPY": [100, 101, 151.5, 150, 90, 91, 92, 93.0]}, index=idx)
        log = l1.ClipLog()
        out = l1.clip_daily_returns(px, clip_log=log)
        r_in, r_out = px["SPY"].pct_change(), out["SPY"].pct_change()
        self.assertAlmostEqual(r_out.iloc[2], 0.05, places=12)    # +50% -> upper bound
        self.assertAlmostEqual(r_out.iloc[4], -0.05, places=12)   # -40% -> lower bound
        for i in (1, 3, 5, 6, 7):                                  # untouched days keep their return
            self.assertAlmostEqual(r_out.iloc[i], r_in.iloc[i], places=12)
        self.assertEqual(out["SPY"].iloc[:2].tolist(), [100, 101])  # prices before the first clip unchanged
        self.assertEqual(log.entry_count, 2)
        e = log._entries
        self.assertEqual([x["bound"] for x in e], [0.05, -0.05])
        self.assertEqual([x["clipped_value"] for x in e], [0.05, -0.05])

    def test_gaps_stay_nan(self):
        """Holiday / missing-latest / pre-inception NaNs are not filled by the rebuild."""
        cn = l1.TICKER_TO_CANONICAL["SPY"]
        l1._winsor_bounds_cache = {cn: (-0.05, 0.05)}
        idx = pd.bdate_range("2026-11-02", periods=9)
        px = pd.DataFrame({"SPY": [np.nan, 100, 101, 151.5, np.nan, 150, 151, 152, np.nan]}, index=idx)
        out = l1.clip_daily_returns(px)
        self.assertEqual(out["SPY"].isna().tolist(), px["SPY"].isna().tolist())
        self.assertAlmostEqual(out["SPY"].iloc[3] / out["SPY"].iloc[2] - 1, 0.05, places=12)
        # return across the holiday row is measured against the last valid price
        self.assertAlmostEqual(out["SPY"].iloc[5] / out["SPY"].iloc[3], 150 / 151.5, places=12)

    def test_flush_header_only_when_no_clips(self):
        p = Path(tempfile.mkdtemp()) / "clip_log.csv"
        p.write_text("old,content\n1,2\n")
        l1.ClipLog().flush(str(p))
        self.assertEqual(p.read_text().strip(), ",".join(l1._CLIP_LOG_FIELDS))


class HealthStripTests(unittest.TestCase):
    SESS = pd.DatetimeIndex(["2026-12-18", "2026-12-21", "2026-12-22", "2026-12-23", "2026-12-24"])

    def _strip(self, dates):
        d = Path(tempfile.mkdtemp())
        if dates is not None:
            log = l1.ClipLog()
            for dt in dates:
                log.record("EWT", pd.Timestamp(dt), "daily_ret", 0.18, 0.0782,
                           "daily_return_winsorization", bound=0.0782)
            log.flush(str(d / "clip_log.csv"))
        with mock.patch.object(bk, "_last_n_nyse_sessions", lambda n, now_utc=None: self.SESS):
            return bk._build_data_health_strip(str(d))

    def test_headline_counts_last_5_sessions_only(self):
        h = self._strip(["2020-03-16", "2020-03-12", "2026-11-23", "2026-12-17", "2026-12-22", "2026-12-24"])
        self.assertIn("tail trim:", h)
        self.assertIn(">2 in last 5 sessions<", h)          # 22 and 24 Dec; 17 Dec is outside
        self.assertIn("Whole history this run: 6.", h)       # total stays in the tooltip
        self.assertNotIn("clipped</span>", h)
        cell = h[h.index("tail trim:") - 40:h.index("in last 5 sessions")]
        for alarm in ("#f85149", "#e3b341", "#3fb950"):      # neutral colour, not RAG
            self.assertNotIn(alarm, cell)

    def test_header_only_is_zero(self):
        h = self._strip([])
        self.assertIn(">0 in last 5 sessions<", h)
        self.assertNotIn("clip log: not recorded", h)

    def test_absent_is_grey(self):
        self.assertIn("clip log: not recorded", self._strip(None))


class BoundsRoundingTests(unittest.TestCase):
    def test_bounds_six_decimals(self):
        d = Path(tempfile.mkdtemp())
        idx = pd.bdate_range("2020-01-01", periods=400)
        rng = np.random.default_rng(0)
        steps = rng.choice([-0.0002, 0.0, 0.0002, 0.0004], size=400) + rng.normal(0, 3e-5, 400)
        px = pd.DataFrame({"BIL": 91.5 * np.cumprod(1 + steps)}, index=idx)
        px.to_csv(d / "prices_cache.csv")
        rep = l1.refresh_winsor_bounds(str(d / "prices_cache.csv"), str(d / "w.csv"))
        r = px["BIL"].pct_change()
        self.assertAlmostEqual(rep["lower_bound"].iloc[0], round(float(r.dropna().quantile(0.001)), 6), places=9)
        self.assertAlmostEqual(rep["upper_bound"].iloc[0], round(float(r.dropna().quantile(0.999)), 6), places=9)
        self.assertNotEqual(rep["lower_bound"].iloc[0], round(rep["lower_bound"].iloc[0], 4))


if __name__ == "__main__":
    unittest.main(verbosity=2)
