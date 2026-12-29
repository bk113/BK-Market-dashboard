"""tests/test_refresh_fred_credit.py -- tools/refresh_fred_manual.py credit list (Task #11c).

HTTP is mocked (requests.get); nothing is downloaded and no repo file is written.
Run: python -m unittest tests.test_refresh_fred_credit -v
"""
import importlib.util
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "tools" / "fragility_migration"))

_spec = importlib.util.spec_from_file_location("refresh_fred_manual", ROOT / "tools" / "refresh_fred_manual.py")
rf = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(rf)


class _Resp:
    def __init__(self, text, status=200):
        self.text, self.status = text, status

    def raise_for_status(self):
        if self.status != 200:
            raise RuntimeError(f"HTTP {self.status}")


def _csv(code, rows):
    return f"observation_date,{code}\n" + "".join(f"{d},{v}\n" for d, v in rows)


OLD = [("2024-12-02", "1.10"), ("2024-12-03", "1.12"), ("2026-12-16", "1.03"), ("2026-12-17", "0.99")]
# rolling window from FRED: starts after the oldest stored rows, adds 18 and 21 Dec
NEW = [("2026-12-16", "1.03"), ("2026-12-17", "0.99"), ("2026-12-18", "1.01"), ("2026-12-21", ".")
       , ("2026-12-22", "1.00")]


def _get_factory(responses, calls):
    def _get(url, timeout=None):
        code = url.split("id=")[1]
        calls.append(code)
        r = responses.get(code)
        if isinstance(r, Exception):
            raise r
        return r
    return _get


class Lists(unittest.TestCase):
    def test_credit_codes_separate_from_levels_panel(self):
        from build_canonical_panel import FRED_CODE_TO_NAME
        self.assertEqual(set(rf.CREDIT_CODES), {"BAMLC0A0CM", "BAMLH0A2HYB", "BAMLH0A3HYC"})
        self.assertFalse(set(rf.CREDIT_CODES) & set(FRED_CODE_TO_NAME))

    def test_matches_site_contract(self):
        import site_contract as sc
        self.assertEqual(tuple(c for c, _ in sc.CREDIT_SERIES), rf.CREDIT_CODES)


class RefreshCredit(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        for c in rf.CREDIT_CODES:
            (self.dir / f"{c}.csv").write_text(_csv(c, OLD), encoding="utf-8")

    def tearDown(self):
        self.tmp.cleanup()

    def test_new_rows_appended_older_rows_carried_over(self):
        calls = []
        resp = {c: _Resp(_csv(c, NEW)) for c in rf.CREDIT_CODES}
        with mock.patch("requests.get", _get_factory(resp, calls)):
            counts = rf.refresh_credit(self.dir)
        self.assertEqual(calls, list(rf.CREDIT_CODES))
        self.assertEqual(counts["updated"], 3)
        for c in rf.CREDIT_CODES:
            text = (self.dir / f"{c}.csv").read_text(encoding="utf-8")
            lines = text.splitlines()
            self.assertEqual(lines[0], f"observation_date,{c}")
            old_lines = _csv(c, OLD).splitlines()
            self.assertEqual(lines[:len(old_lines)], old_lines)          # old rows unchanged, in place
            self.assertEqual(lines[len(old_lines):], ["2026-12-18,1.01", "2026-12-21,.", "2026-12-22,1.00"])
        self.assertFalse(list(self.dir.glob("*.tmp")))

    def test_unchanged_download(self):
        calls = []
        resp = {c: _Resp(_csv(c, OLD[2:])) for c in rf.CREDIT_CODES}
        with mock.patch("requests.get", _get_factory(resp, calls)):
            counts = rf.refresh_credit(self.dir)
        self.assertEqual(counts["unchanged"], 3)
        for c in rf.CREDIT_CODES:
            self.assertEqual((self.dir / f"{c}.csv").read_text(encoding="utf-8"), _csv(c, OLD))

    def test_older_download_and_failures_keep_file(self):
        calls = []
        resp = {"BAMLC0A0CM": _Resp(_csv("BAMLC0A0CM", OLD[:2])),          # ends before the stored file
                "BAMLH0A2HYB": RuntimeError("timeout"),
                "BAMLH0A3HYC": _Resp("<html>error</html>")}
        with mock.patch("requests.get", _get_factory(resp, calls)):
            counts = rf.refresh_credit(self.dir)
        self.assertEqual(counts["kept"], 3)
        for c in rf.CREDIT_CODES:
            self.assertEqual((self.dir / f"{c}.csv").read_text(encoding="utf-8"), _csv(c, OLD))

    def test_main_refreshes_levels_list_then_credit(self):
        seen = []

        def _fake(code, folder):
            seen.append(code)
            return "unchanged", "mock"
        from build_canonical_panel import FRED_CODE_TO_NAME, FRED_DISCONTINUED
        with mock.patch.object(rf, "refresh_one", _fake):
            rf.main()
        levels = [c for c in FRED_CODE_TO_NAME if c not in FRED_DISCONTINUED]
        self.assertEqual(seen, levels + list(rf.CREDIT_CODES))


if __name__ == "__main__":
    unittest.main()
