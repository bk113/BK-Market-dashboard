"""Display accuracy: raw adjusted closes for displayed returns / DD 1Y high,
no BNO blanking, Fragility caption count from the score, instrument names.

Run: python -m unittest tests.test_display_accuracy -v
"""
import inspect
import os
import sys
import unittest

import numpy as np
import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import bk_market_dashboard as bk  # noqa: E402
import layer1_data as l1  # noqa: E402


def _panel(extra=None):
    """Trading-day panel of UNIVERSE tickers: flat 100 except the columns in extra."""
    idx = pd.bdate_range(end=pd.Timestamp.now().normalize() - pd.Timedelta(days=1), periods=400)
    cols = [t for _s, t, _n, _b in bk.UNIVERSE if t not in bk.SYNTHETIC_TICKERS]
    rng = np.random.default_rng(1)
    px = pd.DataFrame(100 * np.cumprod(1 + rng.normal(0, 0.005, (len(idx), len(cols))), axis=0),
                      index=idx, columns=cols)
    for t, s in (extra or {}).items():
        px[t] = s(idx)
    return px


class DisplayAccuracyTests(unittest.TestCase):
    def test_dd_1y_high_uses_raw_closes(self):
        # SLV: steady 100, one real -28.5% day 100 sessions ago, flat after
        def slv(idx):
            s = pd.Series(100.0, index=idx)
            s.iloc[-100:] = 71.5
            return s
        df = bk.compute_metrics(_panel({"SLV": slv})).set_index("ticker")
        self.assertAlmostEqual(df.loc["SLV", "max_dd"], -0.285, places=9)   # old cap gave -0.15

    def test_bno_ytd_not_blanked(self):
        def bno(idx):
            s = pd.Series(28.25, index=idx)
            this_year = idx.year == idx[-1].year
            s[this_year] = np.linspace(28.25, 58.81, this_year.sum())
            return s
        df = bk.compute_metrics(_panel({"BNO": bno})).set_index("ticker")
        self.assertTrue(pd.notna(df.loc["BNO", "ret_ytd"]))
        self.assertGreater(df.loc["BNO", "ret_ytd"], 0.5)
        self.assertNotIn("data_review", df.columns)
        src = inspect.getsource(bk.compute_metrics)
        self.assertNotIn("RETURN_SANITY_MAX = {", src)
        self.assertNotIn("_DD_DAILY_CAP = {", src)

    def test_no_data_review_note(self):
        src = inspect.getsource(bk.build_web_html)
        self.assertNotIn("DATA REVIEW", src)
        self.assertIn("BNO is the United States Brent Oil Fund", src)

    def test_caption_count_from_score(self):
        src = inspect.getsource(bk.build_web_html)
        self.assertNotIn("47 core instruments", src)
        self.assertNotIn('attrs.get("n_system", 44)', src)       # no hard-coded fallback count
        self.assertIn('str(frag_df.attrs["n_system"]) + " scored instruments"', src)
        self.assertIn('else "Scored instruments"', src)
        self.assertIn('fdf.attrs["n_system"]', inspect.getsource(bk.compute_fragility_v23))
        self.assertIn('fdf.attrs["n_system"]', inspect.getsource(bk.compute_fragility_hybrid))

    def test_names(self):
        u = {t: n for _s, t, n, _b in bk.UNIVERSE}
        want = {"XAR": "S&P Aerospace & Defence", "IGIB": "US IG Corp 5-10Y", "SHY": "Treasuries 1-3Y",
                "EFA": "Developed ex-US (EAFE)", "EWH": "Hong Kong (MSCI)", "FLGB": "UK (FTSE UK)",
                "LIT": "Lithium & Battery (equities)", "URA": "Uranium (equities)",
                # quote direction added on fix/performance-display
                "BRL=X": "USD/BRL (BRL per USD)", "CAD=X": "USD/CAD (CAD per USD)",
                "KRW=X": "USD/KRW (KRW per USD)", "MXN=X": "USD/MXN (MXN per USD)"}
        for t, n in want.items():
            self.assertEqual(u[t], n, t)
        # registry display names now match the site for every ticker
        for t, m in l1.INSTRUMENT_REGISTRY.items():
            if t in u:
                self.assertEqual(m.display_name, u[t], t)


if __name__ == "__main__":
    unittest.main(verbosity=2)
