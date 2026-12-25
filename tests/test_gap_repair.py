"""Stub-based unit tests for the latest-bar gap repair (no network).

Run: python -m unittest tests.test_gap_repair -v
"""
import os
import sys
import unittest

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import bk_market_dashboard as bk  # noqa: E402

COLS = [f"T{i:02d}" for i in range(20)]          # 20 price columns
DATES = pd.date_range("2026-12-17", "2026-12-23", freq="D")   # Thu .. Wed (calendar daily)
D = pd.Timestamp("2026-12-23")
NOW = pd.Timestamp("2026-12-24 04:00", tz="UTC")


def _cache():
    df = pd.DataFrame(100.0, index=DATES, columns=COLS)
    # weekend rows: only 2 columns (crypto-like)
    for wk in ("2026-12-19", "2026-12-20"):
        df.loc[wk, COLS[2:]] = np.nan
    df.loc[D, ["T00", "T01"]] = np.nan              # 18/20 = 90% coverage (>= 80%) -> checked
    return df


def _hist(date, close, volume=1000.0):
    idx = pd.DatetimeIndex(date) if isinstance(date, (list, pd.DatetimeIndex)) else pd.DatetimeIndex([date])
    return pd.DataFrame({"Close": [close] * len(idx), "Volume": [volume] * len(idx)}, index=idx)


def _meta(price, when):
    return {"regularMarketPrice": price,
            "regularMarketTime": int(pd.Timestamp(when, tz="UTC").timestamp())}


class Stub:
    def __init__(self, table):
        self.table, self.calls = table, []

    def __call__(self, t):
        self.calls.append(t)
        return self.table.get(t, (None, None))


class GapRepairTests(unittest.TestCase):
    def test_a_fill_via_history(self):
        df = _cache()
        stub = Stub({"T00": (_hist(D, 101.5), None), "T01": (_hist(D, 99.0), None)})
        new, rep, hist = bk._gap_repair(df, COLS, NOW, fetch=stub)
        self.assertEqual(new.loc[D, "T00"], 101.5)
        self.assertEqual(new.loc[D, "T01"], 99.0)
        self.assertEqual(len(rep["by_history"]), 2)
        self.assertEqual(sorted(stub.calls), ["T00", "T01"])   # once per ticker
        self.assertIn("T00", hist)

    def test_b_fallback_via_metadata(self):
        df = _cache()
        nan_bar = _hist(D, np.nan)                         # Yahoo's null-close bar
        stub = Stub({"T00": (nan_bar, _meta(116.62, "2026-12-23 21:00")),
                     "T01": (None, _meta(105.0, "2026-12-23 20:44"))})
        new, rep, _ = bk._gap_repair(df, COLS, NOW, fetch=stub)
        self.assertAlmostEqual(new.loc[D, "T01"], 105.0)
        self.assertEqual(sorted(t for _d, t, _v in rep["by_meta"]), ["T00", "T01"])
        # T00: 116.62 vs previous close 100 is +16.6% -> accepted (< 25%)
        self.assertAlmostEqual(new.loc[D, "T00"], 116.62)
        self.assertEqual(len(rep["by_meta"]), 2)
        self.assertEqual(rep["left"], [])

    def test_c_fallback_rejected(self):
        df = _cache()
        cases = {
            "wrong date": _meta(101.0, "2026-12-24 21:00"),
            "before 20Z": _meta(101.0, "2026-12-23 19:59"),
            "jump":       _meta(126.0, "2026-12-23 21:00"),   # +26% vs 100
            "drop":       _meta(74.0, "2026-12-23 21:00"),    # -26% vs 100
            "zero":       _meta(0.0, "2026-12-23 21:00"),
        }
        for name, meta in cases.items():
            with self.subTest(name):
                stub = Stub({"T00": (None, meta), "T01": (None, meta)})
                new, rep, _ = bk._gap_repair(df, COLS, NOW, fetch=stub)
                self.assertTrue(pd.isna(new.loc[D, "T00"]))
                self.assertTrue(pd.isna(new.loc[D, "T01"]))
                self.assertEqual(rep["by_meta"], [])
                self.assertEqual(len(rep["left"]), 2)

    def test_c2_jump_limit_inclusive(self):
        df = _cache()
        stub = Stub({"T00": (None, _meta(125.0, "2026-12-23 20:00"))})
        new, _rep, _ = bk._gap_repair(df, COLS, NOW, fetch=stub)
        self.assertEqual(new.loc[D, "T00"], 125.0)          # exactly 25% and exactly 20:00Z pass

    def test_d_low_coverage_date_untouched(self):
        df = _cache()
        df.loc[D, ["T02", "T03", "T04"]] = np.nan           # 15/20 = 75% (< 80%) -> holiday/partial
        stub = Stub({t: (_hist(D, 1.0), _meta(100.0, "2026-12-23 21:00")) for t in COLS})
        new, rep, _ = bk._gap_repair(df, COLS, NOW, fetch=stub)
        pd.testing.assert_frame_equal(new, df)
        self.assertEqual(stub.calls, [])
        self.assertTrue(any(d == D for d, _w in rep["skipped"]))
        # weekend rows (2/20) are skipped too
        self.assertTrue(any(d == pd.Timestamp("2026-12-20") for d, _w in rep["skipped"]))

    def test_d2_today_not_closed(self):
        df = _cache()
        stub = Stub({"T00": (_hist(D, 101.0), None), "T01": (_hist(D, 101.0), None)})
        new, rep, _ = bk._gap_repair(df, COLS, pd.Timestamp("2026-12-23 21:30", tz="UTC"), fetch=stub)
        pd.testing.assert_frame_equal(new, df)
        new2, _r, _ = bk._gap_repair(df, COLS, pd.Timestamp("2026-12-23 22:01", tz="UTC"), fetch=stub)
        self.assertEqual(new2.loc[D, "T00"], 101.0)

    def test_e_non_nan_cells_unchanged(self):
        df = _cache()
        df.loc["2026-12-22", "T05"] = np.nan                # gap on another date, not fetched there
        # history disagrees with every cached value; only the NaN cells on D may change
        h = pd.DataFrame({"Close": [55.0] * 7, "Volume": [1.0] * 7}, index=DATES)
        stub = Stub({t: (h, None) for t in COLS})
        new, _rep, _ = bk._gap_repair(df, COLS, NOW, fetch=stub)
        changed = (new != df) & ~(new.isna() & df.isna())
        cells = [(i, c) for i, c in zip(*np.where(changed.values))]
        self.assertEqual(sorted((new.index[i], new.columns[c]) for i, c in cells),
                         [(pd.Timestamp("2026-12-22"), "T05"), (D, "T00"), (D, "T01")])
        self.assertEqual(list(new.columns), list(df.columns))
        self.assertTrue(new.index.equals(df.index))
        self.assertTrue(pd.isna(df.loc[D, "T00"]))         # input not modified

    def test_e2_volumes_only_on_price_gap_nan(self):
        vols = pd.DataFrame(500.0, index=DATES, columns=COLS)
        vols.loc[D, "T01"] = np.nan
        vols.loc[D, "T09"] = np.nan                         # NaN but not a price gap -> untouched
        hist = {"T00": _hist(D, 1.0, 777.0), "T01": _hist(D, 1.0, 888.0), "T09": _hist(D, 1.0, 999.0)}
        new, filled, found = bk._gap_repair_volumes(vols, [(D, "T00"), (D, "T01")], hist)
        self.assertEqual(found, [(D, "T01")])
        self.assertEqual(new.loc[D, "T01"], 888.0)
        self.assertEqual(new.loc[D, "T00"], 500.0)
        self.assertTrue(pd.isna(new.loc[D, "T09"]))

    def test_f_completeness_gate(self):
        real = pd.DataFrame(True, index=[D], columns=[f"X{i}" for i in range(116)])
        real.loc[D, real.columns[:16]] = False
        n, c = bk._close_coverage(real, D)
        self.assertEqual((n, c), (100, 116))
        self.assertTrue(n < bk.GAP_FRESH_MIN * c)          # 86% -> fresh=false
        real.loc[D, real.columns[:11]] = True
        n, c = bk._close_coverage(real, D)
        self.assertEqual((n, c), (111, 116))
        self.assertFalse(n < bk.GAP_FRESH_MIN * c)         # 95.7% -> keep existing fresh logic

    def test_f2_gate_in_export_source(self):
        import inspect
        src = inspect.getsource(bk.export_market_pulse)
        self.assertIn("_close_coverage(_real, _pad_ts)", src)
        self.assertIn("fresh = fresh_rule(price_as_of_date, _official_cutoff, _cov_n, _cov_c)", src)

    def test_h_116_universe_coverage_threshold(self):
        # Real case: 100/116 (86%) on a session date is repaired; a holiday/weekend
        # row at ~10% (12/116) is skipped.
        cols = [f"U{i:03d}" for i in range(116)]
        df = pd.DataFrame(50.0, index=DATES, columns=cols)
        hol = pd.Timestamp("2026-12-22")
        df.loc[hol, cols[12:]] = np.nan                    # 12/116 = 10.3%
        for wk in ("2026-12-19", "2026-12-20"):
            df.loc[wk, cols[6:]] = np.nan                  # 6/116 weekend rows
        gaps = cols[:16]
        df.loc[D, gaps] = np.nan                           # 100/116 = 86.2%
        stub = Stub({t: (_hist(pd.DatetimeIndex([hol, D]), 51.0), None) for t in cols})
        new, rep, _ = bk._gap_repair(df, cols, NOW, fetch=stub)
        self.assertEqual(int(df.loc[D].notna().sum()), 100)
        self.assertEqual(int(new.loc[D].notna().sum()), 116)
        self.assertEqual(sorted(t for _d, t, _v in rep["by_history"]), sorted(gaps))
        pd.testing.assert_series_equal(new.loc[hol], df.loc[hol])
        self.assertIn((hol, "coverage 12/116"), rep["skipped"])
        self.assertEqual(sorted(stub.calls), sorted(gaps))  # holiday NaNs never fetched

    def test_g_real_bar_overwrites_fallback(self):
        # Same merge as download(): cache reindexed, update(prices_new, overwrite=True).
        df = _cache()
        stub = Stub({"T00": (None, _meta(104.0, "2026-12-23 21:00")),
                     "T01": (None, _meta(103.0, "2026-12-23 21:00"))})
        cached, _rep, _ = bk._gap_repair(df, COLS, NOW, fetch=stub)
        self.assertEqual(cached.loc[D, "T00"], 104.0)
        prices_new = pd.DataFrame({"T00": [104.25], "T01": [np.nan]}, index=[D])  # T01 still null
        merged = cached.reindex(cached.index.union(prices_new.index)).copy()
        merged.update(prices_new, overwrite=True)
        self.assertEqual(merged.loc[D, "T00"], 104.25)      # real bar wins
        self.assertEqual(merged.loc[D, "T01"], 103.0)       # NaN in the fetch keeps the fallback
        # and the next repair pass sees no gap on D
        _n, rep2, _ = bk._gap_repair(merged, COLS, NOW, fetch=Stub({}))
        self.assertEqual([g for d, _a, _b, g in rep2["checked"] if d == D], [[]])


if __name__ == "__main__":
    unittest.main(verbosity=2)
