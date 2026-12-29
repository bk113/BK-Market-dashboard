"""Task #7d: run_once() cuts the calendar panel (prices, volumes) from download()
to rows on or before the last completed NYSE session, in memory only.

cut_to_last_completed_session() unit tests (session still open, weekend,
holiday, tz-aware now, inputs not mutated) and a run_once() test on a synthetic
cache: every path (pptx, email, market_pulse) receives the cut frames and the
cache files are byte-identical afterwards."""
import datetime as dt
import hashlib
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import bk_market_dashboard as bk  # noqa: E402

# 29 Dec 2026 (Tue) 04:00 UTC: the 29 Dec session has not opened; last completed = 28 Dec (Mon).
BEFORE_OPEN = dt.datetime(2026, 12, 29, 4, 0)
# 29 Dec 2026 21:30 UTC: after the 21:00 UTC close; 29 Dec is completed.
AFTER_CLOSE = dt.datetime(2026, 12, 29, 21, 30)


def _calendar_frame(start="2026-12-14", end="2026-12-29", cols=("SPY", "BTC-USD")):
    idx = pd.date_range(start, end, freq="D")
    data = np.arange(len(idx) * len(cols), dtype=float).reshape(len(idx), len(cols)) + 100.0
    return pd.DataFrame(data, index=idx, columns=list(cols))


class Helper(unittest.TestCase):
    def test_open_session_row_removed(self):
        f = _calendar_frame()
        out = bk.cut_to_last_completed_session(f, now_utc=BEFORE_OPEN)
        self.assertEqual(out.index[-1], pd.Timestamp("2026-12-28"))
        self.assertNotIn(pd.Timestamp("2026-12-29"), out.index)

    def test_rows_on_and_before_cut_kept(self):
        f = _calendar_frame()
        out = bk.cut_to_last_completed_session(f, now_utc=BEFORE_OPEN)
        pd.testing.assert_frame_equal(out, f.loc[:"2026-12-28"])

    def test_after_close_keeps_the_session(self):
        f = _calendar_frame()
        out = bk.cut_to_last_completed_session(f, now_utc=AFTER_CLOSE)
        pd.testing.assert_frame_equal(out, f)

    def test_input_not_mutated_and_new_frame(self):
        f = _calendar_frame()
        before = f.copy()
        out = bk.cut_to_last_completed_session(f, now_utc=BEFORE_OPEN)
        pd.testing.assert_frame_equal(f, before)
        self.assertIsNot(out, f)
        out.iloc[0, 0] = -1.0
        self.assertEqual(f.iloc[0, 0], before.iloc[0, 0])

    def test_tz_aware_now(self):
        f = _calendar_frame()
        sgt = dt.timezone(dt.timedelta(hours=8))
        now = dt.datetime(2026, 12, 29, 12, 0, tzinfo=sgt)   # = 04:00 UTC
        out = bk.cut_to_last_completed_session(f, now_utc=now)
        self.assertEqual(out.index[-1], pd.Timestamp("2026-12-28"))
        now = dt.datetime(2026, 12, 30, 5, 30, tzinfo=sgt)   # = 29 Dec 21:30 UTC
        out = bk.cut_to_last_completed_session(f, now_utc=now)
        self.assertEqual(out.index[-1], pd.Timestamp("2026-12-29"))

    def test_weekend_run_ends_on_friday(self):
        # Sunday 20 Dec 2026: Sat/Sun calendar rows (crypto live, ETFs filled) dropped.
        f = _calendar_frame(end="2026-12-20")
        out = bk.cut_to_last_completed_session(f, now_utc=dt.datetime(2026, 12, 20, 10, 0))
        self.assertEqual(out.index[-1], pd.Timestamp("2026-12-18"))
        self.assertEqual(len(f) - len(out), 2)

    def test_holiday_and_weekend_run_ends_on_last_session(self):
        # Christmas Fri 25 Dec 2026 is an NYSE holiday; on Sun 27 Dec the last
        # completed session is Thu 24 Dec, so 25, 26 and 27 Dec are dropped.
        f = _calendar_frame(end="2026-12-27")
        out = bk.cut_to_last_completed_session(f, now_utc=dt.datetime(2026, 12, 27, 10, 0))
        self.assertEqual(out.index[-1], pd.Timestamp("2026-12-24"))
        self.assertEqual(len(f) - len(out), 3)
        # On the holiday itself, after what would have been the close.
        out = bk.cut_to_last_completed_session(f.loc[:"2026-12-25"],
                                               now_utc=dt.datetime(2026, 12, 25, 22, 0))
        self.assertEqual(out.index[-1], pd.Timestamp("2026-12-24"))

    def test_none_and_empty_passthrough(self):
        self.assertIsNone(bk.cut_to_last_completed_session(None, now_utc=BEFORE_OPEN))
        e = pd.DataFrame(columns=["SPY"], index=pd.DatetimeIndex([]))
        self.assertTrue(bk.cut_to_last_completed_session(e, now_utc=BEFORE_OPEN).empty)


def _sha(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


class RunOnce(unittest.TestCase):
    """run_once() on a synthetic cache with download() returning that cache's
    calendar frames (29 Dec carries only BTC-USD), now pinned to BEFORE_OPEN."""

    def test_every_path_gets_cut_frames_and_cache_files_unchanged(self):
        with tempfile.TemporaryDirectory() as td:
            prices = _calendar_frame()
            prices.loc[pd.Timestamp("2026-12-29"), "SPY"] = np.nan
            volumes = prices.fillna(0.0) * 10
            cache = os.path.join(td, "prices_cache.csv")
            vcache = os.path.join(td, "volumes_cache.csv")
            prices.to_csv(cache)
            volumes.to_csv(vcache)
            before = {p: _sha(p) for p in (cache, vcache)}

            def fake_download(lookback_days=2520):
                return (pd.read_csv(cache, index_col=0, parse_dates=True),
                        pd.read_csv(vcache, index_col=0, parse_dates=True))

            seen = {}
            df = pd.DataFrame({"ticker": ["SPY"], "rag_label": ["GREEN"]})
            real_lcs = bk._last_completed_nyse_session

            with mock.patch.object(bk, "CACHE_FILE", cache), \
                 mock.patch.object(bk, "VOLUME_CACHE_FILE", vcache), \
                 mock.patch.object(bk, "_last_completed_nyse_session",
                                   lambda now_utc=None: real_lcs(now_utc or BEFORE_OPEN)), \
                 mock.patch.object(bk, "download", fake_download), \
                 mock.patch.object(bk, "load_trading_day_panel",
                                   lambda p: seen.setdefault("td_input", p)), \
                 mock.patch.object(bk, "compute_metrics", lambda p: df), \
                 mock.patch.object(bk, "render_report", lambda *a, **k: (None, None)), \
                 mock.patch.object(bk, "render_pptx",
                                   lambda d, p, *a, **k: seen.setdefault("pptx", p)), \
                 mock.patch.object(bk, "build_email_html", lambda d: "<p/>"), \
                 mock.patch.object(bk, "send_email", lambda h: seen.setdefault("email", h)), \
                 mock.patch.object(bk, "export_market_pulse",
                                   lambda p, d, fg_data=None: seen.setdefault("pulse", p)):
                bk.run_once(send_email_flag=True, pptx_flag=True, html_flag=False, out_dir=td)

            for key in ("td_input", "pptx", "pulse"):
                self.assertEqual(seen[key].index[-1], pd.Timestamp("2026-12-28"), key)
                self.assertNotIn(pd.Timestamp("2026-12-29"), seen[key].index, key)
            self.assertIn("email", seen)
            self.assertEqual({p: _sha(p) for p in (cache, vcache)}, before)
            # The cache on disk still holds the 29 Dec row.
            self.assertEqual(pd.read_csv(cache, index_col=0, parse_dates=True).index[-1],
                             pd.Timestamp("2026-12-29"))


class Wiring(unittest.TestCase):
    def test_cut_right_after_download_before_any_consumer(self):
        src = (ROOT / "bk_market_dashboard.py").read_text(encoding="utf-8")
        body = src[src.index("def run_once("):]
        i_dl = body.index("prices, volumes = download(")
        i_p = body.index("prices  = cut_to_last_completed_session(prices)")
        i_v = body.index("volumes = cut_to_last_completed_session(volumes)")
        i_td = body.index("load_trading_day_panel(prices)")
        self.assertTrue(i_dl < i_p < i_v < i_td)
        # Cut frames are never written back: no to_csv in run_once.
        self.assertNotIn(".to_csv(", body[:body.index("\ndef ", 10)])


if __name__ == "__main__":
    unittest.main()
