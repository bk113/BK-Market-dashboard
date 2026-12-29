"""Task #11d: site.json `previous` and `what_changed` (site_contract).

previous = summary of the site.json already on disk when its price date is older than this run's; carried
forward unchanged on a re-run for the same price date; null otherwise (newer, missing, unreadable, schema
older than 1.1, nothing to carry). what_changed = rows (current minus previous, Decimal ROUND_HALF_UP on the
displayed decimals) and state-change events; null when previous is null or the data are stale.

Synthetic payloads only; export_site_json() is run with build_site_payload() patched. No dashboard run.

Run: python -m unittest tests.test_site_what_changed -v
"""
import copy
import json
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import site_contract as sc  # noqa: E402


def _site(date, *, score=66.6, band="ELEVATED", counts=(25, 13, 4, 2), fg=53.9, fg_label="Neutral",
          rag=(16, 44, 55), regime="Stressed", days=5, since="2026-12-21", tone="MIXED", critical=(),
          schema="1.1", session=None, previous=None):
    rows = [{"ticker": t, "name": n, "band": "CRITICAL", "score": 80.0} for t, n in critical]
    rows += [{"ticker": "LOW1", "name": "Low name", "band": "LOW", "score": 10.0}]
    s = {
        "meta": {"schema_version": schema, "price_as_of_date": date, "generated_at": f"{date}T22:00:00Z",
                 "last_completed_nyse_session": session or date},
        "fragility": {"system": {"score": score, "band": band},
                      "band_counts": dict(zip(sc.CHANGE_BANDS, counts), total=sum(counts)), "rows": rows},
        "overview": {"fear_greed": {"score": fg, "label": fg_label},
                     "rag_counts": {"red": rag[0], "amber": rag[1], "green": rag[2], "total": sum(rag)},
                     "regime": {"label": regime, "days_in_regime": days, "since": since},
                     "market_tone": {"label": tone}},
    }
    if previous is not False:
        s["previous"] = previous
    return s


OLD = _site("2026-12-18", score=69.65, band="ELEVATED", counts=(28, 11, 4, 1), fg=41.44, fg_label="Fear",
            rag=(21, 48, 46), regime="Crisis", days=2, since="2026-12-17", tone="RISK-OFF",
            critical=[("EWG", "Germany"), ("XLV", "Healthcare"), ("SPY", "S&P 500")])
NEW = _site("2026-12-28", critical=[("SPY", "S&P 500"), ("BTC-USD", "Bitcoin")])


def _row(wc, key):
    return next(r for r in wc["rows"] if r["key"] == key)


class Previous(unittest.TestCase):
    def test_older_date_builds_summary(self):
        p = sc.build_previous(OLD, "2026-12-28")
        self.assertEqual(p["price_as_of_date"], "2026-12-18")
        self.assertEqual(p["generated_at"], "2026-12-18T22:00:00Z")
        self.assertEqual(p["fragility"], {"score": 69.65, "band": "ELEVATED",
                                          "band_counts": {"CRITICAL": 28, "ELEVATED": 11, "WATCH": 4, "LOW": 1}})
        self.assertEqual(p["fear_greed"], {"score": 41.44, "label": "Fear"})
        self.assertEqual(p["rag"], {"red": 21, "amber": 48, "green": 46})
        self.assertEqual(p["regime"], {"label": "Crisis", "days_in_regime": 2, "since": "2026-12-17"})
        self.assertEqual(p["market_tone"], "RISK-OFF")
        self.assertEqual(p["critical"], [{"ticker": "EWG", "name": "Germany"}, {"ticker": "XLV", "name": "Healthcare"},
                                         {"ticker": "SPY", "name": "S&P 500"}])          # sorted by name

    def test_same_date_carries_previous_forward(self):
        carried = sc.build_previous(OLD, "2026-12-28")
        rerun_file = copy.deepcopy(NEW)
        rerun_file["previous"] = carried
        self.assertEqual(sc.build_previous(rerun_file, "2026-12-28"), carried)
        rerun_file["previous"] = None                                   # nothing to carry
        self.assertIsNone(sc.build_previous(rerun_file, "2026-12-28"))
        del rerun_file["previous"]
        self.assertIsNone(sc.build_previous(rerun_file, "2026-12-28"))

    def test_null_cases_never_raise(self):
        self.assertIsNone(sc.build_previous(NEW, "2026-12-18"))         # file newer than this run
        self.assertIsNone(sc.build_previous(None, "2026-12-28"))        # missing
        self.assertIsNone(sc.build_previous({}, "2026-12-28"))          # unreadable shape
        self.assertIsNone(sc.build_previous({"meta": {"schema_version": "1.1"}}, "2026-12-28"))
        for v in ("1.0", "0.9", "x"):
            self.assertIsNone(sc.build_previous(_site("2026-12-18", schema=v), "2026-12-28"), v)
        broken = copy.deepcopy(OLD)
        del broken["overview"]["fear_greed"]
        self.assertIsNone(sc.build_previous(broken, "2026-12-28"))
        self.assertIsNotNone(sc.build_previous(_site("2026-12-18", schema="1.2"), "2026-12-28"))


class WhatChanged(unittest.TestCase):
    def setUp(self):
        self.prev = sc.build_previous(OLD, "2026-12-28")
        self.wc = sc.build_what_changed(self.prev, sc.summarize_site(NEW), stale=False)

    def test_rows_order_and_exact_changes(self):
        wc = self.wc
        self.assertEqual((wc["previous_date"], wc["current_date"]), ("2026-12-18", "2026-12-28"))
        self.assertEqual([r["key"] for r in wc["rows"]],
                         ["fragility_score", "fragility_band", "fear_greed_score", "fear_greed_label",
                          "rag_red", "rag_amber", "rag_green", "band_critical", "band_elevated", "band_watch",
                          "band_low", "regime", "regime_days", "market_tone"])
        fs = _row(wc, "fragility_score")      # 69.65 -> 69.7 (half up), 66.6; change on the shown values
        self.assertEqual((fs["previous"], fs["current"], fs["change"], fs["unit"], fs["dp"]), (69.7, 66.6, -3.1, "points", 1))
        fg = _row(wc, "fear_greed_score")     # 41.44 -> 41.4; 53.9 - 41.4 = 12.5 exactly
        self.assertEqual((fg["previous"], fg["current"], fg["change"]), (41.4, 53.9, 12.5))
        exp = {"rag_red": (21, 16, -5), "rag_amber": (48, 44, -4), "rag_green": (46, 55, 9),
               "band_critical": (28, 25, -3), "band_elevated": (11, 13, 2), "band_watch": (4, 4, 0),
               "band_low": (1, 2, 1)}
        for k, (a, b, c) in exp.items():
            r = _row(wc, k)
            self.assertEqual((r["previous"], r["current"], r["change"], r["dp"]), (a, b, c, 0), k)
            self.assertIsInstance(r["change"], int)
        for k, a, b in (("fragility_band", "ELEVATED", "ELEVATED"), ("fear_greed_label", "Fear", "Neutral"),
                        ("regime", "Crisis", "Stressed"), ("regime_days", 2, 5), ("market_tone", "RISK-OFF", "MIXED")):
            r = _row(wc, k)
            self.assertEqual((r["previous"], r["current"], r["change"]), (a, b, None), k)

    def test_events_templates_and_order(self):
        self.assertEqual(self.wc["events"], [
            "Regime: Crisis to Stressed",
            "Market tone: RISK-OFF to MIXED",
            "Fear and Greed label: Fear to Neutral",
            "Entered CRITICAL: Bitcoin (BTC-USD)",
            "Left CRITICAL: Germany (EWG), Healthcare (XLV)",
        ])
        band = sc.build_what_changed(self.prev, sc.summarize_site(_site("2026-12-28", band="CRITICAL")), False)
        self.assertEqual(band["events"][0], "Fragility band: ELEVATED to CRITICAL")

    def test_no_events(self):
        same = sc.build_what_changed(sc.build_previous(_site("2026-12-18"), "2026-12-28"),
                                     sc.summarize_site(_site("2026-12-28", score=66.64)), False)
        self.assertEqual(same["events"], [])
        self.assertEqual(_row(same, "fragility_score")["change"], 0.0)

    def test_more_than_eight_names(self):
        names = [(f"T{i:02d}", f"Name {i:02d}") for i in range(11)]
        cur = sc.summarize_site(_site("2026-12-28", critical=names))
        wc = sc.build_what_changed(sc.build_previous(_site("2026-12-18"), "2026-12-28"), cur, False)
        ev = [e for e in wc["events"] if e.startswith("Entered CRITICAL")]
        self.assertEqual(ev, ["Entered CRITICAL: " + ", ".join(f"Name {i:02d} (T{i:02d})" for i in range(8))
                              + " and 3 more"])
        back = sc.build_what_changed(sc.build_previous(_site("2026-12-18", critical=names), "2026-12-28"),
                                     sc.summarize_site(_site("2026-12-28")), False)
        self.assertTrue(back["events"][-1].startswith("Left CRITICAL: Name 00 (T00), "))
        self.assertTrue(back["events"][-1].endswith(" and 3 more"))

    def test_null_when_no_previous_or_stale(self):
        self.assertIsNone(sc.build_what_changed(None, sc.summarize_site(NEW), False))
        self.assertIsNone(sc.build_what_changed(self.prev, sc.summarize_site(NEW), True))

    def test_signed_change_inputs(self):
        """Half-up on each shown value first, then the difference (exact in Decimal)."""
        r = sc._num_row("x", "x", 0.05, 0.149, 1, "points")
        self.assertEqual((r["previous"], r["current"], r["change"]), (0.1, 0.1, 0.0))
        r = sc._num_row("x", "x", 10.25, 10.35, 1, "points")
        self.assertEqual((r["previous"], r["current"], r["change"]), (10.3, 10.4, 0.1))
        r = sc._num_row("x", "x", 3, 3, 0, "count")
        self.assertEqual(r["change"], 0)
        self.assertEqual(sc._num_row("x", "x", None, 3, 0, "count")["change"], None)


class Export(unittest.TestCase):
    """export_site_json reads the file already on disk before writing (A1)."""

    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.path = Path(self.dir) / "site.json"

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def _run(self, payload):
        with mock.patch.object(sc, "build_site_payload", lambda bk, **kw: copy.deepcopy(payload)), \
                mock.patch("builtins.print"):
            self.assertTrue(sc.export_site_json(object(), out_path=self.path))
        return json.loads(self.path.read_text(encoding="utf-8"))

    def test_sequence_new_date_then_rerun(self):
        self.path.write_text(sc.dumps(OLD), encoding="utf-8")
        first = self._run(_site("2026-12-28", previous=False))
        self.assertEqual(first["previous"]["price_as_of_date"], "2026-12-18")
        self.assertEqual(first["what_changed"]["previous_date"], "2026-12-18")
        second = self._run(_site("2026-12-28", score=66.0, previous=False))    # manual re-run, same date
        self.assertEqual(second["previous"], first["previous"])
        self.assertEqual(_row(second["what_changed"], "fragility_score")["current"], 66.0)
        third = self._run(_site("2026-12-29", previous=False))                 # next session
        self.assertEqual(third["previous"]["price_as_of_date"], "2026-12-28")
        self.assertEqual(third["previous"]["fragility"]["score"], 66.0)

    def test_missing_corrupt_older_and_stale(self):
        out = self._run(_site("2026-12-28", previous=False))                   # no file on disk
        self.assertIsNone(out["previous"])
        self.assertIsNone(out["what_changed"])
        self.path.write_text("{ not json", encoding="utf-8")
        out = self._run(_site("2026-12-28", previous=False))
        self.assertIsNone(out["previous"])
        self.path.write_text(sc.dumps(_site("2026-12-18", schema="1.0")), encoding="utf-8")
        out = self._run(_site("2026-12-28", previous=False))
        self.assertIsNone(out["previous"])
        self.path.write_text(sc.dumps(OLD), encoding="utf-8")
        out = self._run(_site("2026-12-28", session="2026-12-29", previous=False))  # stale data
        self.assertEqual(out["previous"]["price_as_of_date"], "2026-12-18")
        self.assertIsNone(out["what_changed"])

    def test_error_in_summary_gives_null_and_writes(self):
        self.path.write_text(sc.dumps(OLD), encoding="utf-8")
        bad = _site("2026-12-28", previous=False)
        del bad["overview"]["market_tone"]
        out = self._run(bad)
        self.assertIsNone(out["previous"])
        self.assertIsNone(out["what_changed"])

    def test_size_still_under_limit(self):
        live = ROOT / "docs" / "data" / "site.json"
        base = live.stat().st_size if live.exists() else 600_000
        prev = sc.build_previous(_site("2026-12-18", critical=[(f"T{i}", f"Instrument name {i}") for i in range(44)]),
                                 "2026-12-28")
        wc = sc.build_what_changed(prev, sc.summarize_site(NEW), False)
        extra = len(sc.dumps({"previous": prev, "what_changed": wc}).encode())
        self.assertLess(extra, 20_000)
        self.assertLess(base + extra, sc.MAX_BYTES)


class Definition(unittest.TestCase):
    def test_definition_text(self):
        src = (ROOT / "site_contract.py").read_text(encoding="utf-8")
        self.assertIn('d["what_changed"] = {', src)
        self.assertIn('"Current value minus the value in the previously published file for the previous price date; "', src)
        self.assertIn('"events list state changes only. The comparison is between the two most recent price dates "', src)
        self.assertIn('"source": "previous published site.json"', src)
        self.assertIn('"limitations": ["Not shown when the data are stale or no earlier file exists"]', src)
        doc = (ROOT / "docs" / "data" / "SITE_SCHEMA.md").read_text(encoding="utf-8")
        for k in ("## previous", "## what_changed", "previous_date", "events", "carried forward"):
            self.assertIn(k, doc, k)


class PagesWording(unittest.TestCase):
    """D5: site.json universe.excluded reasons say 'pages'; the legacy text and constants are unchanged."""

    def test_wording(self):
        self.assertEqual(sc._pages_wording("N/A \u2014 not scored (see Performance & Risk tabs)"),
                         "N/A \u2014 not scored (see Performance & Risk pages)")
        self.assertEqual(sc._pages_wording("Regime tab only"), "Regime page only")
        self.assertEqual(sc._pages_wording("establish a stable baseline"), "establish a stable baseline")
        src = (ROOT / "site_contract.py").read_text(encoding="utf-8")
        self.assertIn('"reason": "hidden from all pages (DISPLAY_EXCLUSIONS)"', src)
        self.assertNotIn("user-facing tabs", src)
        import bk_market_dashboard as bk
        self.assertIn("tabs", bk._na_reason("^TNX"))                      # legacy page text unchanged
        self.assertEqual(bk.DISPLAY_EXCLUSIONS, ["GVZ", "OVX", "^VIX3M"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
