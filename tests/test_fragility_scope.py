"""Fragility scope (feat/fragility-44-scope): non-session rows dropped before v2.3
scoring, Fragility display / screens / Opportunity score on the 44 v2.3 names only,
band counts = table rows, validation T1/T2 from the same run. Synthetic fixtures; no
network, no real cache.

Run: python -m unittest tests.test_fragility_scope -v
"""
import inspect
import json
import os
import re
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import numpy as np
import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import bk_market_dashboard as bk  # noqa: E402

F = bk.ifm23

# The 44 instruments v2.3 scores (Audit 2, 25 Dec).
V23_44 = set("""ACWI AGG BNDX BNO BTC-USD CPER DBA DBC EEM EFA EMB EMLC ETH-USD EWA EWG EWH EWJ
EWS EWT EWU EWW EWY EWZ EZA EZU FXI GLD HYG IEF INDA IWM LQD QQQ SHY SLV SPY TIP TLT UNG VNQ
XLE XLF XLK XLV""".split())

# Synthetic v2.3 panel: native names so score_universe() keeps them.
_SCORED = ["EQ | US (S&P 500)", "EQ | Japan", "FI | IG Credit", "CMD | Gold", "CRYPTO | Bitcoin"]
_CTX = ["FX | EUR/USD", "FX | JPY/USD"]
_START, _END = "2024-06-03", "2026-12-25"


def _weekday_holidays():
    """Weekdays in the fixture range that are not NYSE sessions (calendar when
    installed, else the four 2026 holidays below)."""
    bd = pd.bdate_range(_START, _END)
    try:
        import pandas_market_calendars as mcal
        s = mcal.get_calendar("NYSE").schedule(start_date=_START, end_date=_END).index
        return list(bd[~bd.isin(pd.DatetimeIndex(s))])
    except Exception:
        return [pd.Timestamp(d) for d in ("2026-07-03", "2026-09-07", "2026-11-26", "2026-12-25")]


_HOLIDAYS = _weekday_holidays()


def _session_panel(seed=3):
    idx = pd.bdate_range(_START, _END)
    idx = idx[~idx.isin(_HOLIDAYS)]
    cols = _SCORED + _CTX
    rng = np.random.default_rng(seed)
    rets = pd.DataFrame(rng.normal(0, 0.01, (len(idx), len(cols))), index=idx, columns=cols)
    px = 100 * (1 + rets).cumprod()
    vol = pd.DataFrame(rng.uniform(1e6, 2e6, (len(idx), len(cols))), index=idx, columns=cols)
    vol[_CTX] = np.nan
    return {"prices": px, "returns": rets, "volumes": vol}


def _with_holidays(panel):
    """Insert the holiday rows the weekday panel carries: exchange-listed price,
    return and volume blank; crypto and FX keep printing."""
    out = {}
    rng = np.random.default_rng(99)
    for k, fr in panel.items():
        add = pd.DataFrame(np.nan, index=_HOLIDAYS, columns=fr.columns)
        if k != "volumes":
            for c in ("CRYPTO | Bitcoin",) + tuple(_CTX):
                prev = fr[c].reindex(fr.index[fr.index < _HOLIDAYS[0]]).iloc[-1]
                add[c] = prev * (1 + rng.normal(0, 0.01, len(_HOLIDAYS))) if k == "prices" else 0.004
        out[k] = pd.concat([fr, add]).sort_index()
    return out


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


class NonSessionRowsTests(unittest.TestCase):
    def test_score_unchanged_by_adding_or_removing_non_session_rows(self):
        clean = _session_panel()
        dirty = _with_holidays(clean)
        sessions = clean["prices"].index
        s_clean = _score(clean)
        s_dropped = _score(F.drop_non_session_rows(dirty, sessions))
        pd.testing.assert_frame_equal(s_clean, s_dropped)
        # Without the drop the holiday rows change the score (the bug being fixed):
        s_dirty = _score(dirty)
        self.assertTrue(s_dirty.index.isin(_HOLIDAYS).any())
        last_hol = s_dirty.loc[pd.Timestamp("2026-12-25")].dropna()
        self.assertFalse(np.allclose(last_hol.values, s_clean.iloc[-1][last_hol.index].values))
        # and the system score is read from a session row
        self.assertEqual(s_clean.index[-1], pd.Timestamp("2026-12-24"))

    def test_drop_accepts_callable_and_keeps_metadata(self):
        clean = _session_panel()
        dirty = _with_holidays(clean)
        dirty["metadata"] = pd.DataFrame({"name": _SCORED})
        out = F.drop_non_session_rows(dirty, lambda px: px.index[~px.index.isin(_HOLIDAYS)])
        for k in ("prices", "returns", "volumes"):
            self.assertFalse(out[k].index.isin(_HOLIDAYS).any())
            self.assertEqual(len(out[k]), len(clean[k]))
        self.assertIs(out["metadata"], dirty["metadata"])

    def test_session_index_calendar_and_fallback(self):
        px = _with_holidays(_session_panel())["prices"]
        sess = bk._v23_session_index(px)                      # NYSE calendar when installed
        self.assertFalse(sess.isin(_HOLIDAYS).any())
        self.assertEqual(len(sess), len(px) - len(_HOLIDAYS))
        with mock.patch.dict(sys.modules, {"pandas_market_calendars": None}):   # import fails
            sess_fb = bk._v23_session_index(px)
        self.assertTrue(sess_fb.equals(sess))                 # holiday rows have no EQ/FI/CMD print

    def test_wired_into_score_and_trend(self):
        self.assertIn("drop_non_session_rows(panel, sessions)", inspect.getsource(F.compute_v23))
        self.assertIn("sessions=_v23_session_index", inspect.getsource(bk._get_v23_output))
        # the trend reads the same memoised output, so it is on sessions too
        self.assertIn("_get_v23_output(panel_dir)", inspect.getsource(bk.compute_fragility_trend_v23))


def _mapping_44():
    mapped, _excl = bk._load_ticker_mapping()
    uni = {t for _s, t, _n, _b in bk.UNIVERSE}
    native = set(F.YAHOO_TICKERS)
    return {r["ticker"]: r["canonical_name"] for r in mapped
            if r["ticker"] in uni and r.get("canonical_name") in native
            and r["canonical_name"].startswith(("EQ |", "FI |", "CMD |", "CRYPTO |"))}


def _fake_v23_out(canon, last="2026-12-24", n=30, seed=5):
    idx = pd.bdate_range(end=last, periods=n)
    rng = np.random.default_rng(seed)
    score = pd.DataFrame(rng.uniform(5, 95, (n, len(canon))), index=idx, columns=canon)
    pz = {k: pd.DataFrame(rng.normal(0, 1, (n, len(canon))), index=idx, columns=canon)
          for k in ("vol", "dd", "cvar", "trend", "corr", "volz")}
    return {"score": score, "pillars_z": pz}


class ScopeTests(unittest.TestCase):
    def test_mapping_scope_is_exactly_the_44(self):
        m = _mapping_44()
        self.assertEqual(set(m), V23_44)
        self.assertEqual(len(m), 44)

    def test_compute_fragility_returns_only_the_44(self):
        canon = list(_mapping_44().values())
        out = _fake_v23_out(canon)
        with mock.patch.object(bk, "_get_v23_output", return_value=out), \
             mock.patch.object(bk, "compute_fragility_legacy",
                               side_effect=AssertionError("legacy must not run")), \
             mock.patch.object(bk, "_V23_AVAILABLE", True), \
             mock.patch.object(bk, "USE_V23_FRAGILITY", True):
            fd = bk.compute_fragility(None, None)
        self.assertEqual(set(fd["ticker"]), V23_44)
        self.assertEqual(len(fd), 44)
        self.assertTrue(fd["fragility"].notna().all())
        self.assertNotIn("N/A", set(fd["rag"]))
        self.assertEqual(fd.attrs["n_system"], 44)
        self.assertEqual(fd.attrs["as_of"], "2026-12-24")
        self.assertEqual(int(fd["rag"].isin(["CRITICAL", "ELEVATED", "WATCH", "LOW"]).sum()), len(fd))

    def test_scope_drops_na_rows_and_keeps_attrs(self):
        fr = pd.DataFrame({"ticker": ["SPY", "XLI", "^TNX"], "fragility": [80.0, np.nan, np.nan],
                           "rag": ["CRITICAL", "N/A", "N/A"]})
        fr.attrs = {"system_score": 71.2, "n_system": 1, "regime": "CRITICAL"}
        s = bk.fragility_v23_scope(fr)
        self.assertEqual(list(s["ticker"]), ["SPY"])
        self.assertEqual(s.attrs, fr.attrs)

    def test_opportunity_scores_only_for_scored_names(self):
        idx = pd.bdate_range(end="2026-12-24", periods=200)
        rng = np.random.default_rng(1)
        tks = ["SPY", "QQQ", "TLT", "XLI", "SOXX", "BIL"]
        px = pd.DataFrame(100 * np.cumprod(1 + rng.normal(0, 0.01, (200, 6)), axis=0),
                          index=idx, columns=tks)
        df = pd.DataFrame({"ticker": tks, "rag_label": ["GREEN"] * 6,
                           "vol_20d": [0.1] * 6, "vol_1m_ago": [0.12] * 6})
        fr = pd.DataFrame({"ticker": ["SPY", "QQQ", "TLT"], "fragility": [90.0, 80.0, 40.0]})
        sc, fac = bk.compute_bk_opportunity_scores(df, px, fr, "Stressed")
        self.assertEqual(set(sc), {"SPY", "QQQ", "TLT"})
        self.assertEqual(set(fac), {"SPY", "QQQ", "TLT"})
        # momentum ranks are within the scope: the three ranks are 33.3 / 66.7 / 100
        self.assertEqual(sorted(round(f["mom"], 1) for f in fac.values()), [33.3, 66.7, 100.0])
        sc_all, _ = bk.compute_bk_opportunity_scores(df, px, None, "Stressed")   # no frag_df: all
        self.assertEqual(set(sc_all), set(tks))


def _render_fragility_tab(fr):
    idx = pd.bdate_range(end=pd.Timestamp.now().normalize() - pd.Timedelta(days=1), periods=400)
    cols = [t for _s, t, _n, _b in bk.UNIVERSE if t not in bk.SYNTHETIC_TICKERS]
    rng = np.random.default_rng(11)
    px = pd.DataFrame(100 * np.cumprod(1 + rng.normal(0, 0.006, (len(idx), len(cols))), axis=0),
                      index=idx, columns=cols)
    for t in bk.YIELD_TICKERS:
        px[t] = px[t] / 250.0
    cal = bk._finish_price_panel(px, correct_yields=False)
    df = bk.compute_metrics(cal)
    rd = {"regime": "Stressed", "days_in_regime": 1, "timeline": [], "stats": {},
          "drivers": {"vol_now": 10, "vol_pct": 50, "dd_now": -1, "dd_pct": 50}, "episodes": [],
          "hmm_probs": None, "hmm_regime": None, "gmm_regime": None, "consensus": "Stressed",
          "model_agreement": 1, "models_available": 1, "transition_risk": "N/A",
          "transition_desc": "", "regime_series": pd.Series("Stressed", index=cal.index[100:])}
    ft = {"trend": [{"date": "2026-12-24", "score": 71.2, "regime": "Crisis"}],
          "current": 71.2, "peak_2y": 71.2, "trough_2y": 40.0, "avg_2y": 55.0}
    html = bk.build_web_html(df, fr, cal, rd, bk.compute_fear_greed(cal), ft, None, {}, [])
    a = html.index("<div id='t-frag' class='tab'>")
    return html, html[a:html.index("<div id='t-", a + 10)]


class FragilityTabTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        canon = _mapping_44()
        out = _fake_v23_out(list(canon.values()))
        with mock.patch.object(bk, "_get_v23_output", return_value=out):
            cls.fr = bk.fragility_v23_scope(bk.compute_fragility_v23())
        cls.html, cls.tab = _render_fragility_tab(cls.fr)

    def test_band_counts_equal_table_rows(self):
        t = self.tab
        counts = {}
        for band in ("CRITICAL", "ELEVATED", "WATCH", "LOW", "TOTAL"):
            m = re.search(r'<div class="lbl">' + band + r'</div>\s*<div[^>]*>(\d+)</div>', t)
            counts[band] = int(m.group(1))
        body_rows = t.count('<tr class="bk-accordion-body">')
        self.assertEqual(body_rows, 44)
        self.assertEqual(counts["CRITICAL"] + counts["ELEVATED"] + counts["WATCH"] + counts["LOW"], body_rows)
        self.assertEqual(counts["TOTAL"], body_rows)
        for band in ("CRITICAL", "ELEVATED", "WATCH", "LOW"):
            self.assertEqual(counts[band], int((self.fr["rag"] == band).sum()))
        self.assertIn(f"44 of {bk.N_INSTRUMENTS} instruments scored", t)
        self.assertNotIn("N/A &mdash;", t)                     # no unscored rows

    def test_caption_44_and_no_legacy(self):
        t = self.tab
        self.assertIn("BK Fragility Framework &#183; 44 scored instruments: v2.3 engine", t)
        self.assertNotIn("legacy", t.lower())
        self.assertNotIn("T-Bills (BIL)", t)
        self.assertNotIn("FX excluded)", t)

    def test_group_rows_only_scored_names(self):
        tickers = set(re.findall(r'<td class="tk">([^<]+)</td>', self.tab))
        self.assertEqual(tickers, V23_44)

    def test_screens_use_scope_only(self):
        src = inspect.getsource(bk.build_web_html)
        self.assertNotIn("_frag_map.get(tk, 50)", src)          # no default Fragility 50
        self.assertIn("Fragility-scored names only", src)
        # Highest Fragility card / top-risk name come from the scoped frame
        top = self.fr.sort_values("fragility", ascending=False)
        top = top[top["ticker"].apply(bk.is_rankable)].iloc[0]
        self.assertIn(f'{round(float(top["fragility"]))}', self.html)


class ValidationConstantsTests(unittest.TestCase):
    def test_no_hard_coded_t1_t2(self):
        src = inspect.getsource(F._compute_validation_summary)
        self.assertNotIn("0.074", src)
        self.assertNotIn("'T2_gain': 0.005", src)

    def test_summary_uses_computed_values_from_same_run(self):
        idx = pd.bdate_range("2022-01-03", periods=400)
        cols = ["EQ | US (S&P 500)", "EQ | Japan", "FI | IG Credit", "CMD | Gold"]
        rng = np.random.default_rng(7)
        prices = pd.DataFrame(100 * np.cumprod(1 + rng.normal(0, 0.01, (400, 4)), axis=0),
                              index=idx, columns=cols)
        pz = {k: pd.DataFrame(rng.normal(0, 1, (400, 4)), index=idx, columns=cols)
              for k in ("vol", "dd", "cvar", "trend", "corr", "volz")}
        score = pd.DataFrame(rng.uniform(5, 95, (400, 4)), index=idx, columns=cols)
        run = F.run_validation(score, pz, prices)
        self.assertTrue(np.isfinite(run["T1_composite_ic"]))
        with tempfile.TemporaryDirectory() as d:
            F._write_validation_json(run, Path(d) / F.VALIDATION_FILE)
            raw = (Path(d) / F.VALIDATION_FILE).read_text()
            self.assertNotIn("NaN", raw)
            back = F._read_validation_json(Path(d))
        summ = F._compute_validation_summary(score, pz, back)
        self.assertAlmostEqual(summ["T1_composite_ic"], run["T1_composite_ic"], places=12)
        self.assertAlmostEqual(summ["T2_gain"], run["T2_gain"], places=12)
        self.assertAlmostEqual(summ["T2_baseline_ic"], run["T2_baseline_ic"], places=12)
        self.assertEqual(summ["T1_pass"], bool(run["T1_pass"]))
        self.assertEqual(summ["T2_pass"], bool(run["T2_pass"]))

    def test_missing_run_gives_none_not_constants(self):
        idx = pd.bdate_range("2022-01-03", periods=50)
        pz = {k: pd.DataFrame(np.ones((50, 2)), index=idx, columns=["EQ | Japan", "FI | IG Credit"])
              for k in ("vol", "dd")}
        summ = F._compute_validation_summary(pz["vol"], pz, None)
        self.assertIsNone(summ["T1_composite_ic"])
        self.assertIsNone(summ["T2_gain"])
        self.assertFalse(summ["T1_pass"])
        self.assertFalse(summ["T2_pass"])

    def test_nan_written_as_null(self):
        with tempfile.TemporaryDirectory() as d:
            F._write_validation_json({"T1_composite_ic": float("nan"), "T4_max_pinned": np.int64(2),
                                      "T1_pass": np.bool_(False)}, Path(d) / F.VALIDATION_FILE)
            data = json.loads((Path(d) / F.VALIDATION_FILE).read_text())
        self.assertEqual(data, {"T1_composite_ic": None, "T4_max_pinned": 2, "T1_pass": False})


if __name__ == "__main__":
    unittest.main(verbosity=2)
