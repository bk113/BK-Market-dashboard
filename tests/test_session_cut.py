"""Session cut (fix/session-cut, Task #7c): _v23_session_index() keeps only sessions up to
the last completed NYSE session at now_utc, so a session still open (a row carrying only
crypto/FX prices before the US close) never enters the v2.3 score. NYSE-calendar path and
fallback path. Synthetic fixtures; no network, no real cache.

Run: python -m unittest tests.test_session_cut -v
"""
import datetime as dt
import os
import sys
import unittest
from unittest import mock

import numpy as np
import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import bk_market_dashboard as bk  # noqa: E402

F = bk.ifm23

_SCORED = ["EQ | US (S&P 500)", "EQ | Japan", "FI | IG Credit", "CMD | Gold", "CRYPTO | Bitcoin"]
_CTX = ["FX | EUR/USD", "FX | JPY/USD"]
_OPEN = pd.Timestamp("2026-12-29")                       # Tuesday, session not closed at 02:50Z
BEFORE_CLOSE = dt.datetime(2026, 12, 29, 2, 50)          # last completed session: Mon 28 Dec
AFTER_CLOSE = dt.datetime(2026, 12, 29, 21, 30)          # 29 Dec closed (21:00Z)


def _sessions(start="2024-06-03", end="2026-12-28"):
    bd = pd.bdate_range(start, end)
    try:
        import pandas_market_calendars as mcal
        s = mcal.get_calendar("NYSE").schedule(start_date=start, end_date=end).index
        return bd[bd.isin(pd.DatetimeIndex(s))]
    except Exception:
        hol = pd.DatetimeIndex(["2026-07-03", "2026-09-07", "2026-11-26", "2026-12-25"])
        return bd[~bd.isin(hol)]


def _panel(seed=7, open_row="crypto_fx"):
    """Sessions to 28 Dec plus a 29 Dec row: crypto/FX only ("crypto_fx") or every
    column priced, as if intraday ("full")."""
    idx = _sessions()
    cols = _SCORED + _CTX
    rng = np.random.default_rng(seed)
    rets = pd.DataFrame(rng.normal(0, 0.01, (len(idx), len(cols))), index=idx, columns=cols)
    px = 100 * (1 + rets).cumprod()
    vol = pd.DataFrame(rng.uniform(1e6, 2e6, (len(idx), len(cols))), index=idx, columns=cols)
    vol[_CTX] = np.nan
    clean = {"prices": px, "returns": rets, "volumes": vol}
    live = ["CRYPTO | Bitcoin"] + _CTX if open_row == "crypto_fx" else cols
    r_open = pd.DataFrame(np.nan, index=[_OPEN], columns=cols)
    r_open[live] = rng.normal(0, 0.03, len(live))
    p_open = pd.DataFrame(np.nan, index=[_OPEN], columns=cols)
    p_open[live] = px.iloc[-1][live].values * (1 + r_open.iloc[0][live].values)
    v_open = pd.DataFrame(np.nan, index=[_OPEN], columns=cols)
    v_open[[c for c in live if c not in _CTX]] = 5e5
    dirty = {"prices": pd.concat([px, p_open]), "returns": pd.concat([rets, r_open]),
             "volumes": pd.concat([vol, v_open])}
    return clean, dirty


def _score(panel):
    """The scoring part of compute_v23() (pillars -> robust z -> composite)."""
    R, P, V = panel["returns"], panel["prices"], panel["volumes"]
    cols = F.score_universe(R)
    sys_cols = [c for c in R.columns if c.startswith(("EQ |", "FI |", "CMD |", "CRYPTO |", "FX |"))]
    raw = {"vol": F.pillar_vol(R[cols]), "dd": F.pillar_dd(P[cols]), "cvar": F.pillar_cvar(R[cols]),
           "trend": F.pillar_trend(P[cols]), "corr": F.pillar_corr(R[sys_cols])[cols],
           "volz": F.pillar_volz(V[cols])}
    z = {k: F.robust_z(v) for k, v in raw.items()}
    return F.composite_score(F.composite_intensity(z, F.WEIGHTS))[0]


def _cut(now):
    return lambda px: bk._v23_session_index(px, now_utc=now)


class CalendarPath(unittest.TestCase):
    def test_open_session_row_excluded_and_score_unchanged(self):
        clean, dirty = _panel()
        sess = bk._v23_session_index(dirty["prices"], now_utc=BEFORE_CLOSE)
        self.assertNotIn(_OPEN, sess)
        self.assertEqual(sess[-1], pd.Timestamp("2026-12-28"))
        s = _score(F.drop_non_session_rows(dirty, _cut(BEFORE_CLOSE)))
        self.assertEqual(s.index[-1], pd.Timestamp("2026-12-28"))           # as_of = last completed
        pd.testing.assert_frame_equal(s, _score(clean))                    # as if the row were absent

    def test_without_cut_the_open_row_would_be_scored(self):
        clean, dirty = _panel()
        s = _score(F.drop_non_session_rows(dirty, _cut(AFTER_CLOSE)))
        self.assertEqual(s.index[-1], _OPEN)

    def test_after_close_session_included(self):
        _, dirty = _panel(open_row="full")
        sess = bk._v23_session_index(dirty["prices"], now_utc=AFTER_CLOSE)
        self.assertEqual(sess[-1], _OPEN)

    def test_tz_aware_now(self):
        _, dirty = _panel()
        sess = bk._v23_session_index(dirty["prices"], now_utc=pd.Timestamp("2026-12-29 02:50", tz="UTC"))
        self.assertEqual(sess[-1], pd.Timestamp("2026-12-28"))


class FallbackPath(unittest.TestCase):
    """pandas_market_calendars unavailable: half-of-EQ/FI/CMD rule plus the same cut date
    (last_completed_nyse_session's weekday/21:00Z fallback)."""

    def _idx(self, dirty, now):
        with mock.patch.dict(sys.modules, {"pandas_market_calendars": None}):
            return bk._v23_session_index(dirty["prices"], now_utc=now)

    def test_open_row_with_listed_prices_cut_before_close(self):
        clean, dirty = _panel(open_row="full")     # half rule alone would keep this row
        sess = self._idx(dirty, BEFORE_CLOSE)
        self.assertNotIn(_OPEN, sess)
        self.assertEqual(sess[-1], pd.Timestamp("2026-12-28"))
        with mock.patch.dict(sys.modules, {"pandas_market_calendars": None}):
            s = _score(F.drop_non_session_rows(dirty, _cut(BEFORE_CLOSE)))
        pd.testing.assert_frame_equal(s, _score(clean))

    def test_open_row_included_after_close(self):
        _, dirty = _panel(open_row="full")
        self.assertEqual(self._idx(dirty, AFTER_CLOSE)[-1], _OPEN)

    def test_crypto_fx_row_excluded(self):
        _, dirty = _panel()
        self.assertNotIn(_OPEN, self._idx(dirty, AFTER_CLOSE))   # no listed prices: not a session


class Wiring(unittest.TestCase):
    def test_get_v23_output_passes_the_index(self):
        import inspect
        self.assertIn("sessions=_v23_session_index", inspect.getsource(bk._get_v23_output))
        self.assertIn("_last_completed_nyse_session(now_utc)", inspect.getsource(bk._v23_session_index))


if __name__ == "__main__":
    unittest.main()
