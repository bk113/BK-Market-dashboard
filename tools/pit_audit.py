"""
Point-in-time (PIT) audit of the historical series that could go on a site chart
or in a claim: is each value computed with data available on that date only?

Method: pick past dates with a fixed seed, truncate the inputs at each date,
recompute the value, and compare it with the value in the published (full-data)
history. Verdict per series: pass (max |diff| <= TOL, or no label mismatch),
fail, or not_audited.

Series
  fragility_trend_2y (engine)  v2.3 system score (median of the native names) on
                               the stored canonical panel cut at D (stored
                               winsorization bounds kept).
  fragility_trend_2y (all inputs)  same, with the panel rebuilt from the price and
                               volume caches cut at D and the winsorization bounds
                               re-estimated on returns up to D (all inputs cut).
  robust_z_inputs              the six pillar robust z-scores at D (stored panel cut
                               at D) vs the full-panel values at D.
  winsorization_bounds         per-instrument 0.1% / 99.9% return bounds estimated on
                               returns up to D vs the stored bounds; and the number
                               of returns up to D clipped differently.
  regime_history               state-machine label at every session up to D (prices
                               cut at D) vs the published label history.
  backtest_regime_labels       the same labels on dates inside the Edge backtest
                               window (last 1260 sessions).
  hmm_gmm_labels               HMM and GMM walk-forward labels at D (features cut at
                               D) vs the full-run labels at D (fewer dates: slower).

Offline: Yahoo calls are disabled; inputs are the repo's data/ files (prices and
volumes caches, panel_v22_*, winsorization_report.csv). Writes nothing inside the
repo except --out (default: none). Run it in a throwaway worktree after an
offline dashboard run so data/ matches the published page.

usage: python tools/pit_audit.py [--repo DIR] [--n-dates 5] [--hmm-dates 3]
                                 [--seed 20261229] [--out result.json] [--skip-hmm]
"""
from __future__ import annotations

import argparse
import contextlib
import io
import json
import os
import shutil
import sys
import tempfile
import time
from pathlib import Path

import numpy as np
import pandas as pd

TOL = 1e-9


def _quiet():
    return contextlib.redirect_stdout(io.StringIO())


def _setup(repo: Path, pin_date: str | None):
    sys.path.insert(0, str(repo))
    os.chdir(repo)
    import yfinance as yf

    class _NoNet:
        def __init__(self, *a, **k):
            raise RuntimeError("network disabled in pit_audit")
    yf.download = lambda *a, **k: pd.DataFrame()
    yf.Ticker = _NoNet
    import market_freshness as mf
    import bk_market_dashboard as bk
    import fragility_v23 as fv
    import layer1_data as l1
    return bk, fv, l1, mf


def _calendar_panel(bk, cache_csv: Path) -> pd.DataFrame:
    """download()'s cache-only tail: ffill(limit=3), universe columns, _finish_price_panel()."""
    tickers = [t for _s, t, _n, _b in bk.UNIVERSE if t not in bk.SYNTHETIC_TICKERS]
    p = pd.read_csv(cache_csv, index_col=0, parse_dates=True)
    if p.index.tz is not None:
        p.index = p.index.tz_localize(None)
    p = p.ffill(limit=3).dropna(how="all")
    p = p[[t for t in tickers if t in p.columns]]
    return bk._finish_price_panel(p)


def _engine(fv, panel: dict, sessions) -> dict:
    """The score lines of fragility_v23.compute_v23() (same functions, same order)."""
    panel = fv.drop_non_session_rows(panel, sessions)
    panel = fv.restore_cross_gap_returns(panel)
    returns, prices, volumes = panel["returns"], panel["prices"], panel["volumes"]
    cols = fv.score_universe(returns)
    sys_cols = [c for c in returns.columns if c.startswith(("EQ |", "FI |", "CMD |", "CRYPTO |", "FX |"))]
    raw = {
        "vol": fv.pillar_vol(returns[cols]),
        "dd": fv.pillar_dd(prices[cols]),
        "cvar": fv.pillar_cvar(returns[cols]),
        "trend": fv.pillar_trend(prices[cols]),
        "corr": fv.pillar_corr(returns[sys_cols])[cols],
        "volz": fv.pillar_volz(volumes[cols]),
    }
    z = {k: fv.robust_z(v) for k, v in raw.items()}
    score, _ = fv.composite_score(fv.composite_intensity(z, fv.WEIGHTS))
    native = [c for c in fv.YAHOO_TICKERS.keys() if c in score.columns]
    return {"score": score, "z": z, "sys": score[native].median(axis=1)}


def _cut(panel: dict, d: pd.Timestamp) -> dict:
    return {k: (v.loc[v.index <= d] if isinstance(v, pd.DataFrame) and isinstance(v.index, pd.DatetimeIndex) else v)
            for k, v in panel.items()}


def _sessions_upto(bk, d):
    def _s(p):
        ix = bk._v23_session_index(p)
        return ix[ix <= d]
    return _s


def _pit_bounds(l1, raw_cut: pd.DataFrame, tmp: Path) -> dict:
    """refresh_winsor_bounds() on the cache cut at D, read back like _load_winsor_bounds()."""
    cache = tmp / "prices_cache.csv"
    raw_cut.to_csv(cache)
    rep = tmp / "winsorization_report.csv"
    with _quiet():
        l1.refresh_winsor_bounds(prices_cache_path=str(cache), out_path=str(rep))
    df = pd.read_csv(rep)
    return {r["column"]: (float(r["lower_bound"]), float(r["upper_bound"])) for _, r in df.iterrows()}


def _pick(rng, idx: pd.DatetimeIndex, n: int) -> list:
    idx = idx[:-1]          # the last date is not a truncation
    return sorted(pd.DatetimeIndex(rng.choice(idx, size=min(n, len(idx)), replace=False)))


def _verdict(diff, tol=TOL):
    if diff is None:
        return "not_audited"
    return "pass" if diff <= tol else "fail"


def _session_panel(bk, cache_csv: Path, last_session) -> pd.DataFrame:
    """run_once()'s prices_td on a cache file: calendar panel, cut_to_last_completed_session(),
    load_trading_day_panel(), with the last completed session pinned."""
    orig_cache, orig_lcs = bk.CACHE_FILE, bk._last_completed_nyse_session
    bk.CACHE_FILE = str(cache_csv)
    bk._last_completed_nyse_session = lambda now_utc=None: last_session
    try:
        with _quiet():
            prices = bk.cut_to_last_completed_session(_calendar_panel(bk, cache_csv))
            return bk.load_trading_day_panel(prices)
    finally:
        bk.CACHE_FILE, bk._last_completed_nyse_session = orig_cache, orig_lcs


def audit_correlation_history(bk, data: Path, seed: int, n_dates: int, as_of: str | None) -> dict:
    """site.json correlation.history: the rolling-60 values at D recomputed on the price cache
    cut at D (session panel rebuilt, last session pinned to D) vs the published history."""
    import site_contract as sc
    last = pd.Timestamp(as_of).date() if as_of else bk._last_completed_nyse_session()
    raw_all = pd.read_csv(data / "prices_cache.csv", index_col=0, parse_dates=True)
    td = _session_panel(bk, data / "prices_cache.csv", last)
    rets = sc.corr_returns(td, bk.HEATMAP_ORDER)
    pub = sc.corr_history(rets, len(rets) - 1)
    pub_ix = pd.DatetimeIndex([p[0] for p in pub])
    rng = np.random.default_rng(seed)
    dates = _pick(rng, pub_ix, n_dates)
    tmp = Path(tempfile.mkdtemp(prefix="pit_corr_"))
    per, worst = [], 0.0
    try:
        for d in dates:
            cut_csv = tmp / "prices_cache.csv"
            raw_all[raw_all.index <= d].to_csv(cut_csv)
            td_cut = _session_panel(bk, cut_csv, d.date())
            r_cut = sc.corr_returns(td_cut, bk.HEATMAP_ORDER)
            pos = int(np.searchsorted(r_cut.index.values, np.datetime64(d), side="right")) - 1
            rec = sc.corr_history(r_cut, pos, n_sessions=1)[-1]
            pv = pub[pub_ix.get_loc(d)]
            diffs = [abs(x - y) if (x is not None and y is not None) else (0.0 if x is y else float("inf"))
                     for x, y in zip(pv[1:], rec[1:])]
            worst = max(worst, max(diffs))
            per.append({"date": str(d.date()), "recomputed_date": rec[0], "published": pv[1:],
                        "recomputed": rec[1:], "abs_diff": diffs})
            print(f"[PIT] correlation_history {d.date()}: published {pv[1:]} recomputed {rec[1:]} max |diff| {max(diffs):.3g}")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    return {"series": "correlation_history", "variant": "price cache cut at D, session panel rebuilt",
            "method": (f"{n_dates} dates (seed {seed}) from the {len(pub)}-session history ending {last}; "
                       "avg_pairwise_signed, avg_pairwise_abs, equity_block_avg, pc1_share at D vs published"),
            "dates": per, "max_abs_diff": worst, "verdict": _verdict(worst)}


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--repo", default=str(Path(__file__).resolve().parents[1]))
    ap.add_argument("--n-dates", type=int, default=5)
    ap.add_argument("--hmm-dates", type=int, default=3)
    ap.add_argument("--seed", type=int, default=20261229)
    ap.add_argument("--out", default=None)
    ap.add_argument("--skip-hmm", action="store_true")
    ap.add_argument("--only", choices=["correlation_history"], default=None,
                    help="run one check only (the other verdicts are left as recorded in tools/PIT_AUDIT.md)")
    ap.add_argument("--as-of", default=None, help="last completed session for --only (default: now)")
    a = ap.parse_args(argv)
    repo = Path(a.repo).resolve()
    bk, fv, l1, mf = _setup(repo, None)
    data = repo / "data"
    t0 = time.time()
    res = []
    if a.only == "correlation_history":
        res.append(audit_correlation_history(bk, data, a.seed, a.n_dates, a.as_of))
        return _report(a, repo, None, t0, res)

    # ── published v2.3 output on the stored panel (as _get_v23_output() runs it) ──
    print("[PIT] full v2.3 run on the stored panel (compute_v23) ...")
    with _quiet():
        full_out = fv.compute_v23(str(data), sessions=bk._v23_session_index)
    native = [c for c in fv.YAHOO_TICKERS.keys() if c in full_out["score"].columns]
    pub_sys = full_out["score"][native].median(axis=1)
    pub_trend = pub_sys.tail(504).dropna()
    stored = fv.load_panel(str(data))
    full_eng = _engine(fv, stored, bk._v23_session_index)
    control = float((full_eng["sys"] - pub_sys).abs().max())
    print(f"[PIT] control: replicated engine vs compute_v23 system score, max |diff| = {control:.3g}")

    rng = np.random.default_rng(a.seed)
    fdates = _pick(rng, pub_trend.index, a.n_dates)

    # ── fragility trend: engine only (stored panel cut at D) + robust z ──────────
    d_eng, d_z, per = [], [], []
    for d in fdates:
        with _quiet():
            e = _engine(fv, _cut(stored, d), _sessions_upto(bk, d))
        diff = abs(float(e["sys"].loc[d]) - float(pub_sys.loc[d]))
        zd = max(float((e["z"][k].loc[d] - full_eng["z"][k].loc[d]).abs().max()) for k in e["z"])
        d_eng.append(diff); d_z.append(zd)
        per.append({"date": str(d.date()), "published": round(float(pub_sys.loc[d]), 6),
                    "recomputed": round(float(e["sys"].loc[d]), 6), "abs_diff": diff, "robust_z_max_abs_diff": zd})
        print(f"[PIT] engine {d.date()}: published {pub_sys.loc[d]:.4f} recomputed {e['sys'].loc[d]:.4f} "
              f"|diff| {diff:.3g}  robust-z max |diff| {zd:.3g}")
    res.append({"series": "fragility_trend_2y", "variant": "engine (stored panel cut at D)",
                "method": f"{len(fdates)} dates (seed {a.seed}) from the 504-session trend; v2.3 score lines recomputed "
                          "on the canonical panel cut at D (stored winsorization bounds); system median at D vs published",
                "dates": per, "max_abs_diff": max(d_eng), "verdict": _verdict(max(d_eng)),
                "control_max_abs_diff": control})
    res.append({"series": "robust_z_inputs", "variant": "six pillar robust z at D",
                "method": "same truncations; every native name, every pillar: robust z at D (cut panel) vs full panel at D",
                "dates": [{"date": p["date"], "abs_diff": p["robust_z_max_abs_diff"]} for p in per],
                "max_abs_diff": max(d_z), "verdict": _verdict(max(d_z))})

    # ── winsorization bounds + fragility trend with all inputs cut at D ───────────
    raw_all = pd.read_csv(data / "prices_cache.csv", index_col=0, parse_dates=True)
    vol_all = pd.read_csv(data / "volumes_cache.csv", index_col=0, parse_dates=True)
    stored_b = pd.read_csv(data / "winsorization_report.csv")
    stored_b = {r["column"]: (float(r["lower_bound"]), float(r["upper_bound"])) for _, r in stored_b.iterrows()}
    raw_wd = raw_all[raw_all.index.dayofweek < 5]
    rets_wd = raw_wd.pct_change()
    t2c = getattr(l1, "TICKER_TO_CANONICAL", {})
    d_b, d_all, per_b, per_all = [], [], [], []
    saved_cache = l1._winsor_bounds_cache
    tmp = Path(tempfile.mkdtemp(prefix="pit_audit_"))
    try:
        for d in fdates:
            pb = _pit_bounds(l1, raw_all[raw_all.index <= d], tmp)
            common = sorted(set(pb) | set(stored_b))
            bd = 0.0; n_diff = 0
            for c in common:
                lo_s, hi_s = stored_b.get(c, (-np.inf, np.inf))
                lo_p, hi_p = pb.get(c, (-np.inf, np.inf))
                for x, y in ((lo_s, lo_p), (hi_s, hi_p)):
                    if np.isfinite(x) and np.isfinite(y):
                        bd = max(bd, abs(x - y))
                    elif np.isfinite(x) != np.isfinite(y):
                        bd = max(bd, abs(x if np.isfinite(x) else y))
                tk = [t for t, cn in t2c.items() if cn == c]
                if tk and tk[0] in rets_wd.columns:
                    r = rets_wd.loc[rets_wd.index <= d, tk[0]].dropna()
                    cs = (r < lo_s) | (r > hi_s)
                    cp = (r < lo_p) | (r > hi_p)
                    n_diff += int((cs != cp).sum())
            d_b.append(bd)
            per_b.append({"date": str(d.date()), "max_abs_bound_diff": bd,
                          "n_returns_clipped_differently": n_diff,
                          "n_columns_stored": len(stored_b), "n_columns_pit": len(pb)})
            print(f"[PIT] winsor {d.date()}: max |bound diff| {bd:.4g}, returns clipped differently {n_diff}")
            # all inputs cut at D: caches cut, bounds re-estimated, panel rebuilt, engine
            pc, vc = tmp / "p.csv", tmp / "v.csv"
            raw_all[raw_all.index <= d].to_csv(pc)
            vol_all[vol_all.index <= d].to_csv(vc)
            l1._winsor_bounds_cache = pb
            with _quiet():
                lp = l1.build_panel_from_layer1(prices_cache_path=str(pc), volumes_cache_path=str(vc))
                e = _engine(fv, {"prices": lp["prices"], "returns": lp["returns"], "volumes": lp["volumes"]},
                            _sessions_upto(bk, d))
            diff = abs(float(e["sys"].loc[d]) - float(pub_sys.loc[d]))
            d_all.append(diff)
            per_all.append({"date": str(d.date()), "published": round(float(pub_sys.loc[d]), 6),
                            "recomputed": round(float(e["sys"].loc[d]), 6), "abs_diff": diff})
            print(f"[PIT] all-inputs {d.date()}: published {pub_sys.loc[d]:.4f} recomputed "
                  f"{e['sys'].loc[d]:.4f} |diff| {diff:.3g}")
    finally:
        l1._winsor_bounds_cache = saved_cache
        shutil.rmtree(tmp, ignore_errors=True)
    res.append({"series": "winsorization_bounds", "variant": "bounds estimated on returns up to D",
                "method": "refresh_winsor_bounds() on the price cache cut at D vs data/winsorization_report.csv",
                "dates": per_b, "max_abs_diff": max(d_b), "verdict": _verdict(max(d_b))})
    res.append({"series": "fragility_trend_2y", "variant": "all inputs cut at D (caches, winsorization bounds)",
                "method": "price and volume caches cut at D, bounds re-estimated on them, Layer 1 panel rebuilt, "
                          "v2.3 score lines, system median at D vs published",
                "dates": per_all, "max_abs_diff": max(d_all), "verdict": _verdict(max(d_all))})

    # ── regime state machine labels ───────────────────────────────────────────────
    cache_csv = data / "prices_cache.csv"
    _hmm, _gmm = bk._detect_regime_hmm, bk._detect_regime_gmm
    bk._detect_regime_hmm = lambda *x, **k: (pd.Series(dtype="object"), None)
    bk._detect_regime_gmm = lambda *x, **k: pd.Series(dtype="object")
    orig_cache, orig_lcs = bk.CACHE_FILE, bk._last_completed_nyse_session
    tmp = Path(tempfile.mkdtemp(prefix="pit_regime_"))
    try:
        prices = _calendar_panel(bk, cache_csv)
        with _quiet():
            prices_td = bk.load_trading_day_panel(prices)
            pub = bk.compute_regime(prices, prices_td)["regime_series"]
        rdates_tl = _pick(rng, pub.tail(504).index, a.n_dates)
        rdates_bt = _pick(rng, pub.tail(bk.BACKTEST_SESSIONS).index, a.n_dates)
        for name, dates, window in (("regime_history", rdates_tl, "last 504 sessions (timeline)"),
                                    ("backtest_regime_labels", rdates_bt,
                                     f"last {bk.BACKTEST_SESSIONS} sessions (Edge backtest window)")):
            per_r, worst = [], 0
            for d in dates:
                cut_csv = tmp / "prices_cache.csv"
                raw_all[raw_all.index <= d].to_csv(cut_csv)
                # _splice_deep_history() reads deep_history/ beside CACHE_FILE: cut it at D too
                (tmp / "deep_history").mkdir(exist_ok=True)
                d_txt = str(d.date())
                for f in (data / "deep_history").glob("*.csv"):
                    lines = f.read_text(encoding="utf-8").splitlines(keepends=True)
                    (tmp / "deep_history" / f.name).write_text(
                        "".join(lines[:1] + [x for x in lines[1:] if x[:10] <= d_txt]), encoding="utf-8")
                bk.CACHE_FILE = str(cut_csv)
                bk._last_completed_nyse_session = (lambda dd: (lambda now_utc=None: dd.date()))(d)
                p_cut = _calendar_panel(bk, cut_csv)
                with _quiet():
                    td_cut = bk.load_trading_day_panel(p_cut)
                    rs = bk.compute_regime(p_cut, td_cut)["regime_series"]
                common = rs.index.intersection(pub.index[pub.index <= d])
                mism = int((rs.loc[common] != pub.loc[common]).sum())
                n_pub = int((pub.index <= d).sum())
                mism += abs(n_pub - int(len(common)))          # labels present on one side only
                worst = max(worst, mism)
                per_r.append({"date": str(d.date()), "published": pub.get(d), "recomputed": rs.get(d),
                              "label_mismatches_up_to_D": mism, "n_labels_compared": int(len(common)),
                              "n_published_up_to_D": n_pub})
                print(f"[PIT] {name} {d.date()}: published {pub.get(d)} recomputed {rs.get(d)} "
                      f"mismatches up to D {mism}/{len(common)}")
            res.append({"series": name, "variant": "state machine, prices cut at D",
                        "method": f"{len(dates)} dates from the {window}; price cache cut at D, calendar and "
                                  "session panels rebuilt, compute_regime() state machine; every label up to D "
                                  "vs the published label history",
                        "dates": per_r, "max_abs_diff": worst, "diff_unit": "label mismatches",
                        "verdict": "pass" if worst == 0 else "fail"})
    finally:
        bk.CACHE_FILE, bk._last_completed_nyse_session = orig_cache, orig_lcs
        bk._detect_regime_hmm, bk._detect_regime_gmm = _hmm, _gmm
        shutil.rmtree(tmp, ignore_errors=True)

    # ── HMM / GMM walk-forward labels ─────────────────────────────────────────────
    if a.skip_hmm or not (bk._HAS_HMM and bk._HAS_GMM):
        res.append({"series": "hmm_gmm_labels", "variant": "skipped", "method": "code reading only",
                    "dates": [], "max_abs_diff": None, "verdict": "not_audited"})
    else:
        w = "ACWI" if "ACWI" in prices.columns else prices.columns[0]
        rets = prices[w].pct_change().replace([np.inf, -np.inf], np.nan)
        vol20 = rets.rolling(20, min_periods=10).std() * np.sqrt(252)
        dd = prices[w] / prices[w].rolling(252, min_periods=20).max() - 1.0
        with _quiet():
            h_full, _ = bk._detect_regime_hmm(rets, vol20, dd)
            g_full = bk._detect_regime_gmm(rets, vol20, dd)
        hdates = _pick(rng, h_full.dropna().tail(504).index, a.hmm_dates)
        per_h, worst = [], 0
        for d in hdates:
            m = rets.index <= d
            with _quiet():
                h_cut, _ = bk._detect_regime_hmm(rets[m], vol20[m], dd[m])
                g_cut = bk._detect_regime_gmm(rets[m], vol20[m], dd[m])
            mh = int(h_cut.get(d) != h_full.get(d)); mg = int(g_cut.get(d) != g_full.get(d))
            worst = max(worst, mh, mg)
            per_h.append({"date": str(d.date()), "hmm_published": h_full.get(d), "hmm_recomputed": h_cut.get(d),
                          "gmm_published": g_full.get(d), "gmm_recomputed": g_cut.get(d),
                          "mismatches": mh + mg})
            print(f"[PIT] hmm/gmm {d.date()}: HMM {h_full.get(d)} -> {h_cut.get(d)}, "
                  f"GMM {g_full.get(d)} -> {g_cut.get(d)}")
        res.append({"series": "hmm_gmm_labels", "variant": "walk-forward labels, features cut at D",
                    "method": f"{len(hdates)} dates from the last 504 rows; _detect_regime_hmm/_gmm on the ACWI "
                              "calendar-panel features cut at D; label at D vs the full run",
                    "dates": per_h, "max_abs_diff": worst, "diff_unit": "label mismatches",
                    "verdict": "pass" if worst == 0 else "fail"})

    return _report(a, repo, str(stored["prices"].index.max().date()), t0, res)


def _report(a, repo, panel_end, t0, res):
    out = {"seed": a.seed, "tolerance": TOL, "repo": str(repo), "panel_end": panel_end,
           "runtime_s": round(time.time() - t0, 1), "results": res}
    print("\n| series | variant | max abs diff | verdict |\n|---|---|---|---|")
    for r in res:
        print(f"| {r['series']} | {r['variant']} | {r['max_abs_diff']} | {r['verdict']} |")
    if a.out:
        Path(a.out).write_text(json.dumps(out, indent=1, default=str), encoding="utf-8")
        print(f"[PIT] written -> {a.out}")
    return out


if __name__ == "__main__":
    main()
