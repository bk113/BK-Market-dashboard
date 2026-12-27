"""Cross-holiday return restored on the v2.3 sessions path
(fragility_v23.restore_cross_gap_returns(), called by compute_v23(sessions=...)).
Synthetic panel with holiday gaps; no network, no real cache.

Run: python -m unittest tests.test_cross_gap_returns -v
"""
import inspect
import os
import sys
import unittest

import numpy as np
import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import fragility_v23 as F  # noqa: E402

EQ, FI, BTC, FX = "EQ | US (S&P 500)", "FI | IG Credit", "CRYPTO | Bitcoin", "FX | EUR/USD"
HOL = [pd.Timestamp("2026-11-26"), pd.Timestamp("2026-12-25")]   # Thanksgiving, Christmas


def _panel(seed=7):
    """Weekday panel built like build_panel_from_layer1(): returns =
    prices.pct_change() without fill, so the row after a holiday (blank
    exchange-listed price) has a NaN return. Crypto and FX print on holidays."""
    idx = pd.bdate_range("2026-10-01", "2026-12-31")
    rng = np.random.default_rng(seed)
    px = pd.DataFrame(100 * (1 + rng.normal(0, 0.01, (len(idx), 4))).cumprod(axis=0),
                      index=idx, columns=[EQ, FI, BTC, FX])
    px.loc[HOL, [EQ, FI]] = np.nan
    px.loc[idx[:5], FI] = np.nan                       # pre-inception: never filled
    px.loc[pd.Timestamp("2026-12-10"), EQ] = np.nan    # missing close on a session: stays NaN
    rets = px.pct_change(fill_method=None)
    vol = pd.DataFrame(1e6, index=idx, columns=px.columns)
    sessions = idx[~idx.isin(HOL)]
    return {"prices": px, "returns": rets, "volumes": vol,
            "metadata": pd.DataFrame({"name": list(px.columns)})}, sessions


class RestoreCrossGapTests(unittest.TestCase):
    def setUp(self):
        self.raw, self.sessions = _panel()
        self.dropped = F.drop_non_session_rows(self.raw, self.sessions)
        self.wide = {EQ: (-0.5, 0.5), FI: (-0.5, 0.5), BTC: (-0.5, 0.5), FX: (-0.5, 0.5)}

    def test_post_holiday_return_equals_price_ratio_across_gap(self):
        self.assertTrue(np.isnan(self.dropped["returns"].loc["2026-11-27", EQ]))   # lost by the drop
        out = F.restore_cross_gap_returns(self.dropped, bounds=self.wide)["returns"]
        px = self.raw["prices"]
        for after, before in (("2026-11-27", "2026-11-25"), ("2026-12-28", "2026-12-24")):
            for c in (EQ, FI):
                self.assertAlmostEqual(out.loc[after, c], px.loc[after, c] / px.loc[before, c] - 1, places=15)

    def test_winsorization_bound_applies_to_filled_cell(self):
        d = {k: (v.copy() if isinstance(v, pd.DataFrame) else v) for k, v in self.dropped.items()}
        d["prices"].loc["2026-11-27", EQ] = d["prices"].loc["2026-11-25", EQ] * 1.30   # +30% across the gap
        bounds = dict(self.wide, **{EQ: (-0.04, 0.05)})
        out = F.restore_cross_gap_returns(d, bounds=bounds)["returns"]
        self.assertEqual(out.loc["2026-11-27", EQ], 0.05)
        self.assertEqual(out.attrs["n_restored_clipped"], 1)
        # an in-bounds filled cell is not moved by the clip
        self.assertAlmostEqual(out.loc["2026-11-27", FI],
                               d["prices"].loc["2026-11-27", FI] / d["prices"].loc["2026-11-25", FI] - 1, places=15)

    def test_non_nan_cells_untouched_and_other_gaps_left(self):
        before = self.dropped["returns"]
        # bounds tight enough to clip every cell if they were (wrongly) applied to all cells
        tight = {c: (-1e-6, 1e-6) for c in before.columns}
        out = F.restore_cross_gap_returns(self.dropped, bounds=tight)["returns"]
        keep = before.notna()
        np.testing.assert_array_equal(out.where(keep).to_numpy(), before.where(keep).to_numpy())
        # filled cells: EQ and FI on the sessions after the two holidays (27 Nov, 28 Dec)
        # and EQ on the session after its missing close (11 Dec)
        filled = keep.ne(out.notna())
        self.assertEqual(sorted({d.strftime("%Y-%m-%d") for d in filled.index[filled.any(axis=1)]}),
                         ["2026-11-27", "2026-12-11", "2026-12-28"])
        self.assertEqual(int(filled.to_numpy().sum()), 5)
        self.assertFalse(filled[[BTC, FX]].any().any())                 # crypto/FX print on holidays
        self.assertTrue(np.isnan(out.loc["2026-12-10", EQ]))           # missing close today: NaN
        self.assertTrue(out.loc[self.sessions[:6], FI].isna().all())   # pre-inception: NaN
        # the session after the missing close has a price ratio against 9 Dec (last kept price)
        px = self.raw["prices"]
        wide = F.restore_cross_gap_returns(self.dropped, bounds=self.wide)["returns"]
        self.assertAlmostEqual(wide.loc["2026-12-11", EQ], px.loc["2026-12-11", EQ] / px.loc["2026-12-09", EQ] - 1,
                               places=15)
        # prices, volumes, metadata unchanged
        for k in ("prices", "volumes", "metadata"):
            self.assertIs(F.restore_cross_gap_returns(self.dropped, bounds=tight)[k], self.dropped[k])

    def test_wired_only_into_sessions_path(self):
        src = inspect.getsource(F.compute_v23)
        self.assertIn("    if sessions is not None:\n"
                      "        panel = drop_non_session_rows(panel, sessions)\n"
                      "        panel = restore_cross_gap_returns(panel)\n", src)
        self.assertEqual(src.count("restore_cross_gap_returns(panel)"), 1)

    def test_no_gap_no_change(self):
        d = F.drop_non_session_rows(self.raw, self.sessions)
        d["returns"] = d["prices"].ffill().pct_change(fill_method=None).where(d["prices"].notna())
        out = F.restore_cross_gap_returns(d, bounds=self.wide)["returns"]
        self.assertIs(out, d["returns"])


if __name__ == "__main__":
    unittest.main()
