"""Stress contributors (Regime tab), fix/ai-pulse-and-stress Task #9: exclusions only
with a shown data defect, one-decimal percentiles, the cut text, class labels and the
subtitle. Synthetic fixtures only; no network.

Run: python -m unittest tests.test_stress_contributors -v
"""
import os
import re
import sys
import unittest

import numpy as np
import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import bk_market_dashboard as bk  # noqa: E402

OLD_NINE = ["BNO", "UNG", "SLV", "GLD", "DBC", "DBA", "COPX", "PALL", "PPLT"]


def _panel(seed=5, n=600):
    idx = pd.date_range(end="2026-12-24", periods=n, freq="D")
    cols = [t for _s, t, _n, _b in bk.UNIVERSE if t not in bk.SYNTHETIC_TICKERS]
    rng = np.random.default_rng(seed)
    px = pd.DataFrame(100 * np.cumprod(1 + rng.normal(0.003, 0.01, (n, len(cols))), axis=0),
                      index=idx, columns=cols)
    # SLV: a real -28.5% day, then a deep drawdown -> top of the ranking.
    px.loc[idx[-5]:, "SLV"] *= 0.715
    return px


class Exclusions(unittest.TestCase):
    def test_exclusions_need_a_shown_defect(self):
        # Every entry must state the date and the size of the bad print.
        for t, reason in bk._STRESS_RANK_EXCLUSIONS.items():
            self.assertRegex(reason, r"\d{1,2} \w{3} \d{4}|\d{4}-\d{2}-\d{2}", t)
            self.assertRegex(reason, r"[-+]?\d+(\.\d+)?%", t)

    def test_old_nine_are_ranked(self):
        for t in OLD_NINE:
            self.assertNotIn(t, bk._STRESS_RANK_EXCLUSIONS)
        r = bk.rank_stress(_panel())
        ranked = {x["ticker"] for x in r["rows"]}
        self.assertTrue(set(OLD_NINE) <= ranked)
        self.assertEqual(r["excluded"], [])
        slv = next(x for x in r["rows"] if x["ticker"] == "SLV")
        self.assertGreaterEqual(slv["dd_pct"], 99.0)
        self.assertEqual(slv["driver"], "DD")

    def test_exclusion_applied_when_given_with_reason(self):
        r = bk.rank_stress(_panel(), exclusions={"SLV": "bad print 30 Jan 2026, -28.5%"})
        self.assertNotIn("SLV", {x["ticker"] for x in r["rows"]})
        self.assertEqual(r["excluded"], [{"ticker": "SLV", "reason": "bad print 30 Jan 2026, -28.5%"}])
        self.assertEqual(r["n_ranked"], len(r["rows"]))

    def test_compute_stress_contributors_is_top_n_of_ranking(self):
        px = _panel()
        self.assertEqual(bk.compute_stress_contributors(px, top_n=7), bk.rank_stress(px)["rows"][:7])


class Formatting(unittest.TestCase):
    def test_one_decimal(self):
        self.assertEqual(bk.fmt_stress_pct(98.833), "98.8")
        self.assertEqual(bk.fmt_stress_pct(98.0), "98.0")
        for x in bk.rank_stress(_panel())["rows"]:
            self.assertEqual(x["vol_pct"], round(x["vol_pct"], 1))
            self.assertEqual(x["dd_pct"], round(x["dd_pct"], 1))

    def test_cut_text(self):
        rows = [{"stress": s} for s in (98.833, 98.6, 98.5, 98.4, 98.1, 98.0, 97.6, 97.2, 96.6, 92.5, 90.0)]
        txt = bk.stress_cut_text({"rows": rows})
        self.assertEqual(txt, "Top 7 of 11 ranked; ranks 1 to 10 span 92.5 to 98.8")
        self.assertEqual(bk.stress_cut_text({"rows": rows[:3]}), "Top 3 of 3 ranked; ranks 1 to 3 span 98.5 to 98.8")
        self.assertEqual(bk.stress_cut_text({}), "")

    def test_hist_start_is_first_price_date(self):
        px = _panel()
        r = bk.rank_stress(px)
        self.assertEqual(r["hist_start"], str(px.index[0].date()))


class ClassLabels(unittest.TestCase):
    def test_commodity_equities(self):
        sec = {t: s for s, t, _n, _b in bk.UNIVERSE}
        for t in ("VALE", "URA", "LIT", "COPX"):
            self.assertEqual(sec[t], "CMD_EQ")
            self.assertEqual(bk.stress_class_label(sec[t]), "Commodity equities")
        self.assertEqual(bk.SECTION_LABELS["CMD_EQ"].lower(), "commodity equities")
        self.assertEqual(bk.stress_class_label("CMD"), "Commodities")
        self.assertNotIn("Cmd", set(bk._STRESS_CLASS_LABELS.values()))


class Subtitle(unittest.TestCase):
    def test_subtitle_text(self):
        with open(os.path.join(ROOT, "bk_market_dashboard.py"), encoding="utf-8") as fh:
            src = fh.read()
        self.assertNotIn("same inputs as the Tier-1 State Machine", src)
        self.assertIn("whole-sample percentiles of each instrument&rsquo;s own history", src)
        # Date clause (fix/ai-copy-refs): earliest first-price date, or the name's own if later.
        self.assertIn('(" (from " + _stress_since + ", or its first price date if later)")', src)
        self.assertNotIn('" since " + _stress_since', src)
        self.assertIn("The regime state machine uses ACWI alone, on NYSE ", src)
        self.assertIn('"stress_ranking"', src)


if __name__ == "__main__":
    unittest.main()
