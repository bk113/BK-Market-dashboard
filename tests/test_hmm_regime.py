"""HMM filtered posterior, transition-risk rule and Regime tab text.

The HMM tests use a fake GaussianHMM, so they run without hmmlearn.
Run: python -m unittest tests.test_hmm_regime -v
"""
import os
import sys
import unittest

import numpy as np
import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import bk_market_dashboard as bk  # noqa: E402


class _FakeHMM:
    """Records the row count of every predict_proba call. predict_proba returns
    the start state on row 0 and the 'Stressed' state on every later row, so a
    single-row call reads Calm and a sequence call reads Stressed."""
    calls = []

    def __init__(self, n_components=3, **_kw):
        self.n = n_components

    def fit(self, X):
        return self

    def predict(self, X):
        # state by vol rank: low vol -> 0, mid -> 1, high -> 2 (vol is column 1)
        v = X[:, 1]
        return np.digitize(v, np.quantile(v, [1 / 3, 2 / 3]))

    def predict_proba(self, X):
        _FakeHMM.calls.append(len(X))
        out = np.tile([0.0, 1.0, 0.0], (len(X), 1))
        out[0] = [1.0, 0.0, 0.0]
        return out


def _features(n=700, seed=0):
    rng = np.random.default_rng(seed)
    idx = pd.bdate_range("2020-01-01", periods=n)
    rets = pd.Series(rng.normal(0, 0.01, n), index=idx)
    vol = pd.Series(np.linspace(0.08, 0.30, n), index=idx)
    dd = pd.Series(-np.linspace(0.0, 0.2, n), index=idx)
    return rets, vol, dd


class FilteredPosteriorTests(unittest.TestCase):
    def setUp(self):
        self._saved = (bk._HAS_HMM, getattr(bk, "_GaussianHMM", None))
        bk._HAS_HMM = True
        bk._GaussianHMM = _FakeHMM
        _FakeHMM.calls = []

    def tearDown(self):
        bk._HAS_HMM, gh = self._saved
        if gh is None:
            del bk._GaussianHMM
        else:
            bk._GaussianHMM = gh

    def test_sequence_not_single_row(self):
        rets, vol, dd = _features()
        series, probs = bk._detect_regime_hmm(rets, vol, dd)
        self.assertTrue(_FakeHMM.calls)
        self.assertEqual(_FakeHMM.calls[-1], bk.HMM_FILTER_WINDOW)      # trailing 252 rows
        self.assertTrue(all(c > 1 for c in _FakeHMM.calls))           # never one row
        self.assertGreater(probs["p_stressed"], 0.99)                 # last row of the sequence
        self.assertLess(probs["entropy"], 0.01)

    def test_daily_series_uses_filtered_posterior(self):
        # Fake: row 0 of any call is the start state (Calm), later rows Stressed.
        # A single-row call would make every day Calm; the sequence makes it Stressed.
        rets, vol, dd = _features()
        series, _ = bk._detect_regime_hmm(rets, vol, dd)
        s = series.dropna()
        self.assertEqual(len(s), len(rets) - 504)
        self.assertEqual(set(s), {"Stressed"})

    def test_short_history_uses_all_rows(self):
        rets, vol, dd = _features(n=400)
        bk._detect_regime_hmm(rets, vol, dd, min_history=100)
        self.assertEqual(_FakeHMM.calls[0], 101)                       # all rows to date
        self.assertEqual(max(_FakeHMM.calls), bk.HMM_FILTER_WINDOW)    # then capped at 252
        self.assertEqual(_FakeHMM.calls[-1], bk.HMM_FILTER_WINDOW)


class TransitionRiskTests(unittest.TestCase):
    def p(self, c, s, x):
        return {"p_calm": c, "p_stressed": s, "p_crisis": x, "entropy": 0.0}

    def test_sm_calm(self):
        self.assertEqual(bk._transition_risk("Calm", self.p(0.95, 0.04, 0.01))[0], "Low")
        self.assertEqual(bk._transition_risk("Calm", self.p(0.55, 0.40, 0.05))[0], "Elevated")
        self.assertEqual(bk._transition_risk("Calm", self.p(0.40, 0.30, 0.30))[0], "High")
        self.assertEqual(bk._transition_risk("Calm", self.p(0.00, 1.00, 0.00))[0], "Elevated")

    def test_sm_stressed(self):
        # aligned: HMM also says Stressed -> not Elevated
        self.assertEqual(bk._transition_risk("Stressed", self.p(0.00, 0.999, 0.001))[0], "Low")
        self.assertEqual(bk._transition_risk("Stressed", self.p(0.20, 0.50, 0.30))[0], "Low")
        self.assertEqual(bk._transition_risk("Stressed", self.p(0.10, 0.45, 0.45))[0], "High")
        self.assertEqual(bk._transition_risk("Stressed", self.p(0.60, 0.30, 0.10))[0], "Low")
        # HMM most likely Calm (not > 50%) or Crisis (not > 40%): disagreement
        self.assertEqual(bk._transition_risk("Stressed", self.p(0.45, 0.30, 0.25))[0], "Elevated")
        self.assertEqual(bk._transition_risk("Stressed", self.p(0.30, 0.32, 0.38))[0], "Elevated")

    def test_sm_crisis(self):
        self.assertEqual(bk._transition_risk("Crisis", self.p(0.05, 0.15, 0.80))[0], "Low")
        self.assertEqual(bk._transition_risk("Crisis", self.p(0.10, 0.80, 0.10))[0], "Low")
        self.assertEqual(bk._transition_risk("Crisis", self.p(0.50, 0.30, 0.20))[0], "Elevated")

    def test_no_hmm(self):
        self.assertEqual(bk._transition_risk("Stressed", None)[0], "N/A")


class RegimeTabTextTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from tests.test_labels_accuracy import _render
        cls.html = _render()[1]

    def test_no_transition_risk_on_tab(self):
        self.assertNotIn("TRANSITION RISK", self.html)

    def test_no_judgement_sentences(self):
        for txt in ("Markets are operating within normal historical ranges",
                    "Markets are pricing in uncertainty", "Defensive positioning warranted",
                    "All models aligned", "Partial agreement", "Models diverge &mdash; high uncertainty",
                    "de-escalation likely", "Models disagree"):
            self.assertNotIn(txt, self.html, txt)

    def test_no_lead_time_claim(self):
        with open(os.path.join(ROOT, "bk_market_dashboard.py"), encoding="utf-8") as fh:
            src = fh.read()
        for txt in ("5–15", "5-15 days", "5&ndash;15", "lead time vs"):
            self.assertNotIn(txt, src, txt)
        self.assertNotIn("lead time", self.html.replace("lead times on the 2020", ""))

    def test_numbers_kept(self):
        self.assertIn("MODEL AGREEMENT", self.html)
        self.assertIn("HMM REGIME PROBABILITIES", self.html)
        self.assertIn(">MODEL CONSENSUS<", self.html)


if __name__ == "__main__":
    unittest.main()
