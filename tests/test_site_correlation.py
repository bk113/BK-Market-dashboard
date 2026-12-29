"""tests/test_site_correlation.py -- the `correlation` block of docs/data/site.json (Task #11b).

Synthetic session panels with known correlation go through site_contract.build_correlation();
an independent numpy recomputation (no site_contract function) checks the published numbers.
The last class checks a real site.json when one is present (SITE_JSON_PATH, default
docs/data/site.json; written by a dashboard --html run).

Run: python -m unittest tests.test_site_correlation -v
"""
import json
import math
import os
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import site_contract as sc  # noqa: E402

SITE = Path(os.environ.get("SITE_JSON_PATH", ROOT / "docs" / "data" / "site.json"))
W, MIN_OBS, TOL = 60, 50, 1e-9


# ── fixtures ────────────────────────────────────────────────────────────────

def _bk(tickers, groups=None):
    return SimpleNamespace(HEATMAP_ORDER=list(tickers),
                           HEATMAP_GROUPS_ORDERED=groups or [("ALL", len(tickers))],
                           HEATMAP_DISPLAY_NAMES={t: t.lower() for t in tickers})


def _orth(n, k, rng):
    """k centred, mutually orthogonal unit vectors of length n (sample correlation exactly 0)."""
    q, _ = np.linalg.qr(np.column_stack([np.ones(n), rng.normal(size=(n, k))]))
    return q[:, 1:]


def _prices(rets: np.ndarray, cols, start="2024-01-02"):
    """Price panel (T+1 rows) whose pct_change returns are `rets` (T x k)."""
    idx = pd.bdate_range(start, periods=len(rets) + 1)
    p = 100.0 * np.vstack([np.ones(rets.shape[1]), np.cumprod(1.0 + rets, axis=0)])
    return pd.DataFrame(p, index=idx, columns=cols)


def _known(n=W, seed=1):
    """a; b with r(a,b)=0.8; c independent of a and b; d equal to a."""
    o = _orth(n, 3, np.random.default_rng(seed))
    x, z, w = o[:, 0], o[:, 1], o[:, 2]
    s = 0.01
    a, b, c = s * x, s * (0.8 * x + 0.6 * z), s * w
    return _prices(np.column_stack([a, b, c, a]), ["A", "B", "C", "D"])


def _random_panel(n=400, k=10, seed=7, shift_at=None):
    rng = np.random.default_rng(seed)
    f = rng.normal(size=(n, 1))
    load = rng.uniform(0.2, 0.9, size=k)
    r = 0.01 * (f * load + rng.normal(size=(n, k)) * np.sqrt(1 - load ** 2))
    if shift_at is not None:                    # from shift_at, columns 0 and 1 move together, 3x vol
        r[shift_at:, 0] *= 3.0
        r[shift_at:, 1] = r[shift_at:, 0] + 0.1 * r[shift_at:, 1]
    cols = [f"T{i}" for i in range(k)]
    return _prices(r, cols)


def _build(panel, bk=None, as_of=None):
    bk = bk or _bk(panel.columns)
    as_of = as_of or str(panel.index[-1].date())
    return sc.build_correlation(bk, panel, as_of)


def _A(m):
    return np.array([[np.nan if v is None else v for v in row] for row in m], dtype=float)


# ── independent recomputation (numpy only) ─────────────────────────────────

def ref_matrix(panel: pd.DataFrame, end: int):
    """Pairwise-complete Pearson correlation on the W returns ending at return row `end`."""
    P = panel.to_numpy(dtype=float)
    R = P[1:] / P[:-1] - 1.0                     # return row i belongs to price row i+1
    R = np.vstack([np.full(P.shape[1], np.nan), R])
    win = R[max(0, end - W + 1): end + 1]
    k = P.shape[1]
    C, N = np.full((k, k), np.nan), np.zeros((k, k), dtype=int)
    for i in range(k):
        for j in range(k):
            m = ~np.isnan(win[:, i]) & ~np.isnan(win[:, j])
            N[i, j] = int(m.sum())
            if N[i, j] >= MIN_OBS:
                x, y = win[m, i], win[m, j]
                x, y = x - x.mean(), y - y.mean()
                den = math.sqrt((x * x).sum() * (y * y).sum())
                C[i, j] = (x * y).sum() / den if den > 0 else np.nan
    return C, N


def ref_summary(C, tickers):
    k = len(tickers)
    iu = [(i, j) for i in range(k) for j in range(i + 1, k)]
    vals = [C[i, j] for i, j in iu if not np.isnan(C[i, j])]
    ex = [C[i, j] for i, j in iu if not np.isnan(C[i, j]) and "VXX" not in (tickers[i], tickers[j])]
    eq = [C[i, j] for i, j in iu if i < 8 and j < 8 and not np.isnan(C[i, j])]
    pc1 = None if np.isnan(C).any() else float(np.max(np.linalg.eigvalsh(C))) / k
    mean = lambda v: float(np.mean(v)) if v else None
    return {"avg_pairwise_signed": mean(vals), "avg_pairwise_abs": mean([abs(v) for v in vals]),
            "avg_ex_vxx": mean(ex), "equity_block_avg": mean(eq), "pc1_share": pc1,
            "n_pairs": len(vals), "n_negative_pairs": sum(1 for v in vals if v < 0)}


def _close(a, b, tol=TOL):
    if a is None or b is None:
        return a is None and b is None
    return abs(a - b) <= tol


# ── tests ───────────────────────────────────────────────────────────────────

class Matrix(unittest.TestCase):
    def setUp(self):
        self.c = _build(_known())
        self.M = _A(self.c["matrix_now"])

    def test_known_values(self):
        t = self.c["tickers"]
        r = lambda a, b: self.M[t.index(a), t.index(b)]
        self.assertAlmostEqual(r("A", "B"), 0.8, places=12)
        self.assertAlmostEqual(r("A", "C"), 0.0, places=12)
        self.assertAlmostEqual(r("B", "C"), 0.0, places=12)
        self.assertAlmostEqual(r("A", "D"), 1.0, places=12)
        self.assertAlmostEqual(r("B", "D"), 0.8, places=12)

    def test_symmetry_and_unit_diagonal(self):
        np.testing.assert_allclose(self.M, self.M.T, atol=1e-15)
        np.testing.assert_allclose(np.diag(self.M), 1.0, atol=1e-15)
        self.assertEqual(self.c["n_obs_now"][0][0], W)

    def test_pc1_share_perfectly_correlated_is_one(self):
        o = _orth(W, 1, np.random.default_rng(3))[:, 0] * 0.01
        panel = _prices(np.column_stack([o, 2 * o, 0.5 * o, 3 * o]), list("PQRS"))
        c = _build(panel)
        self.assertAlmostEqual(c["summary"]["now"]["pc1_share"], 1.0, places=12)
        self.assertAlmostEqual(c["summary"]["now"]["avg_pairwise_signed"], 1.0, places=12)

    def test_equity_block_and_ex_vxx(self):
        panel = _random_panel(k=10)
        cols = [f"T{i}" for i in range(9)] + ["VXX"]
        panel.columns = cols
        c = _build(panel)
        C, _ = ref_matrix(panel, len(panel) - 1)
        ref = ref_summary(C, cols)
        for key in ("equity_block_avg", "avg_ex_vxx", "avg_pairwise_signed", "avg_pairwise_abs", "pc1_share"):
            self.assertTrue(_close(c["summary"]["now"][key], ref[key]), key)
        eq = np.mean([C[i, j] for i in range(8) for j in range(i + 1, 8)])
        self.assertAlmostEqual(c["summary"]["now"]["equity_block_avg"], eq, places=12)
        ex = np.mean([C[i, j] for i in range(9) for j in range(i + 1, 9)])
        self.assertAlmostEqual(c["summary"]["now"]["avg_ex_vxx"], ex, places=12)

    def test_null_handling_and_50_observation_rule(self):
        panel = _random_panel(n=200, k=4)
        # a missing price removes the return on its row and on the next row:
        # T1 misses 9 prices (10 returns, 50 left), T2 misses 10 prices (11 returns, 49 left)
        last = panel.index[-W:]
        p = panel.copy()
        p.loc[last[5:14], "T1"] = np.nan
        p.loc[last[20:30], "T2"] = np.nan
        c = _build(p)
        n = np.array(c["n_obs_now"])
        Rp = p.pct_change(fill_method=None).iloc[-W:]
        exp_n = Rp.notna().astype(int).T.dot(Rp.notna().astype(int)).to_numpy()
        np.testing.assert_array_equal(n, exp_n)
        M = c["matrix_now"]
        for i in range(4):
            for j in range(4):
                self.assertEqual(M[i][j] is None, bool(exp_n[i, j] < MIN_OBS), (i, j, exp_n[i, j]))
        self.assertTrue((exp_n < MIN_OBS).any() and ((exp_n >= MIN_OBS) & (exp_n < W)).any())
        # a null cell makes pc1_share null; pairs and summaries skip it
        self.assertIsNone(c["summary"]["now"]["pc1_share"])
        self.assertEqual(c["summary"]["now"]["n_pairs"], int(sum(exp_n[i, j] >= MIN_OBS
                                                                 for i in range(4) for j in range(i + 1, 4))))

    def test_exactly_50_gives_value(self):
        panel = _random_panel(n=200, k=2)
        p = panel.copy()
        p.loc[p.index[-W + 1:][:9], "T1"] = np.nan          # 9 missing prices -> 10 missing returns
        c = _build(p)
        self.assertEqual(c["n_obs_now"][0][1], 50)
        self.assertIsNotNone(c["matrix_now"][0][1])


class Change(unittest.TestCase):
    def setUp(self):
        self.panel = _random_panel(n=400, k=10, shift_at=400 - 21)   # only the "now" window sees it
        self.c = _build(self.panel)

    def test_dates_and_delta(self):
        ix = self.panel.index
        self.assertEqual(self.c["as_of"], {"now": str(ix[-1].date()), "minus_21": str(ix[-22].date()),
                                           "minus_63": str(ix[-64].date())})
        for lag, key in ((21, "delta_21"), (63, "delta_63")):
            now, then = _A(self.c["matrix_now"]), _A(self.c["matrix_" + str(lag)])
            np.testing.assert_allclose(_A(self.c[key]), now - then, atol=1e-15)
            Cr, _ = ref_matrix(self.panel, len(self.panel) - 1 - lag)
            np.testing.assert_allclose(then, Cr, atol=TOL)

    def test_flag_logic(self):
        rows = {tuple(p["tickers"]): p for p in self.c["pairs"]["rows"]}
        self.assertEqual(len(rows), 45)
        for p in rows.values():
            n = min(p["n_obs_now"], p["n_obs_21"])
            thr = 1.96 * math.sqrt(2.0 / (n - 3))
            dz = math.atanh(max(-0.999999, min(0.999999, p["r_now"]))) - \
                math.atanh(max(-0.999999, min(0.999999, p["r_21"])))
            self.assertAlmostEqual(p["threshold"], thr, places=12)
            self.assertAlmostEqual(p["dz"], dz, places=12)
            self.assertAlmostEqual(p["delta"], p["r_now"] - p["r_21"], places=15)
            self.assertEqual(p["flagged"], abs(dz) > thr)
        self.assertTrue(rows[("T0", "T1")]["flagged"])             # constructed jump
        self.assertEqual(self.c["pairs"]["n_flagged"], sum(p["flagged"] for p in rows.values()))

    def test_no_change_is_not_flagged(self):
        o = _orth(W + 21, 2, np.random.default_rng(5)) * 0.01
        r = np.column_stack([o[:, 0], 0.5 * o[:, 0] + o[:, 1]])
        panel = _prices(np.vstack([r, r]), ["U", "V"])             # repeated block: same windows recur
        c = _build(panel, as_of=str(panel.index[-1].date()))
        p = c["pairs"]["rows"][0]
        self.assertFalse(p["flagged"])
        self.assertLess(abs(p["dz"]), p["threshold"])

    def test_top5_ordering(self):
        valid = [p for p in self.c["pairs"]["rows"] if p["delta"] is not None]
        inc, dec = self.c["pairs"]["top_increases"], self.c["pairs"]["top_decreases"]
        self.assertEqual(len(inc), 5)
        self.assertEqual(len(dec), 5)
        self.assertEqual([p["delta"] for p in inc], sorted([p["delta"] for p in valid], reverse=True)[:5])
        self.assertEqual([p["delta"] for p in dec], sorted([p["delta"] for p in valid])[:5])
        self.assertEqual(inc[0]["tickers"], ["T0", "T1"])

    def test_no_look_ahead(self):
        d = str(self.panel.index[-30].date())
        base = _build(self.panel.iloc[:-29], as_of=d)
        more = _build(self.panel, as_of=d)                    # 29 later rows present, as-of unchanged
        for key in ("matrix_now", "matrix_21", "matrix_63", "delta_21", "summary", "pairs"):
            self.assertEqual(base[key], more[key], key)
        # history value at d is unchanged when rows after d are appended
        h_full = {p[0]: p for p in _build(self.panel)["history"]["points"]}
        h_cut = {p[0]: p for p in base["history"]["points"]}
        for k in list(h_cut)[-50:]:
            for a, b in zip(h_cut[k][1:], h_full[k][1:]):
                self.assertTrue(_close(a, b, 1e-12), (k, a, b))
        # appending one future row (beyond the as-of) changes nothing either
        extra = self.panel.iloc[[-1]].copy() * 1.05
        extra.index = [self.panel.index[-1] + pd.offsets.BDay(1)]
        more2 = _build(pd.concat([self.panel, extra]), as_of=str(self.panel.index[-1].date()))
        self.assertEqual(more2["matrix_now"], self.c["matrix_now"])
        self.assertEqual(more2["summary"], self.c["summary"])


class History(unittest.TestCase):
    def test_history_matches_reference(self):
        panel = _random_panel(n=300, k=6, seed=11)
        c = _build(panel)
        pts = c["history"]["points"]
        self.assertEqual(c["history"]["columns"],
                         ["date", "avg_pairwise_signed", "avg_pairwise_abs", "equity_block_avg", "pc1_share"])
        self.assertEqual(pts[-1][0], str(panel.index[-1].date()))
        tick = list(panel.columns)
        for back in (0, 1, 17, 120):
            end = len(panel) - 1 - back
            ref = ref_summary(ref_matrix(panel, end)[0], tick)
            p = pts[-1 - back]
            self.assertEqual(p[0], str(panel.index[end].date()))
            for v, key in zip(p[1:], ("avg_pairwise_signed", "avg_pairwise_abs", "equity_block_avg", "pc1_share")):
                self.assertTrue(_close(v, ref[key]), (back, key, v, ref[key]))
        # rows before a full window: null
        self.assertIsNone(pts[0][1])

    def test_history_length_capped(self):
        c = _build(_random_panel(n=700, k=3, seed=2))
        self.assertEqual(len(c["history"]["points"]), 504)


class FixtureParity(unittest.TestCase):
    """Independent numpy recomputation vs the exporter output (JSON round trip)."""

    def test_parity_fixture(self):
        panel = _random_panel(n=420, k=10, seed=13, shift_at=400)
        panel.columns = [f"T{i}" for i in range(9)] + ["VXX"]
        p = panel.copy()
        p.iloc[-40:-35, 3] = np.nan
        c = json.loads(sc.dumps({"c": _build(p)}))["c"]
        tick = list(p.columns)
        n = 0
        for key, lag in (("matrix_now", 0), ("matrix_21", 21), ("matrix_63", 63)):
            C, N = ref_matrix(p, len(p) - 1 - lag)
            M = c[key]
            sname = {"matrix_now": "now", "matrix_21": "minus_21", "matrix_63": "minus_63"}[key]
            for i in range(len(tick)):
                for j in range(len(tick)):
                    self.assertTrue(_close(M[i][j], None if np.isnan(C[i, j]) else C[i, j]), (key, i, j))
                    n += 1
            if lag == 0:
                self.assertEqual(c["n_obs_now"], N.tolist())
            ref = ref_summary(C, tick)
            for k2, v in ref.items():
                self.assertTrue(_close(c["summary"][sname][k2], v), (sname, k2))
                n += 1
        print(f"\n[correlation parity] {n} values compared with the numpy recomputation")
        self.assertGreater(n, 300)


@unittest.skipUnless(SITE.exists(), "site.json not present (written by a --html run)")
class SiteFile(unittest.TestCase):
    def setUp(self):
        self.site = json.loads(SITE.read_text(encoding="utf-8"))

    def test_block_shape(self):
        c = self.site["correlation"]
        k = len(c["tickers"])
        self.assertEqual(c["window_sessions"], W)
        self.assertEqual(len(c["labels"]), k)
        self.assertEqual(sum(g["size"] for g in c["groups"]), k)
        for key in ("matrix_now", "matrix_21", "matrix_63", "n_obs_now", "delta_21", "delta_63"):
            self.assertEqual((len(c[key]), len(c[key][0])), (k, k), key)
        self.assertEqual(c["pairs"]["n_pairs"], k * (k - 1) // 2)
        self.assertEqual(c["as_of"]["now"], self.site["meta"]["price_as_of_date"])
        self.assertLessEqual(len(c["history"]["points"]), 504)
        for d in ("corr_window", "corr_pair_change", "pc1_share", "corr_noise_rule"):
            self.assertIn(d, self.site["definitions"])

    def test_chart(self):
        ch = [x for x in self.site["charts"] if x["id"] == "correlation_change"]
        self.assertEqual(len(ch), 1)
        ch = ch[0]
        self.assertEqual((ch["page"], ch["unit"]), ("risk", "correlation points"))
        self.assertEqual(ch["pit_status"], self.site["meta"]["pit_status"]["correlation_history"])
        self.assertEqual(len(ch["rows"]), 10)
        tf = ch["title_facts"]
        self.assertEqual(tf["n_flagged"], self.site["correlation"]["pairs"]["n_flagged"])
        self.assertEqual(tf["largest_increase"]["tickers"], ch["rows"][0]["tickers"])
        self.assertEqual(tf["largest_decrease"]["tickers"], ch["rows"][5]["tickers"])

    def test_at_most_two_charts_per_page(self):
        pages = {}
        for x in self.site["charts"]:
            pages[x["page"]] = pages.get(x["page"], 0) + 1
        for page, n in pages.items():
            self.assertLessEqual(n, 2, page)


if __name__ == "__main__":
    unittest.main()
