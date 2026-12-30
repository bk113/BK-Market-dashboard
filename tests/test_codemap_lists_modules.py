"""Fails if a top-level .py file or a scripts/*.py file is not mentioned in CODE_MAP.md,
or if a line reference in CODE_MAP.md is more than 40 lines off (tools/check_code_map.py).

Run: python -m unittest tests.test_codemap_lists_modules -v
"""
import glob
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tools"))
import check_code_map  # noqa: E402


def _modules():
    """Tracked files when git is available (ignores local scratch files), else the folder."""
    try:
        out = subprocess.run(["git", "ls-files", "*.py", "scripts/*.py"], cwd=ROOT,
                             capture_output=True, text=True, check=True).stdout.split()
        return sorted(p for p in out if "/" not in p or (p.startswith("scripts/") and p.count("/") == 1))
    except Exception:
        return sorted(os.path.relpath(p, ROOT).replace(os.sep, "/")
                      for p in glob.glob(os.path.join(ROOT, "*.py")) + glob.glob(os.path.join(ROOT, "scripts", "*.py")))


class CodeMapListsModules(unittest.TestCase):
    def test_every_module_named_in_code_map(self):
        with open(os.path.join(ROOT, "CODE_MAP.md"), encoding="utf-8") as f:
            text = f.read()
        mods = _modules()
        self.assertTrue(mods)
        missing = [m for m in mods if os.path.basename(m) not in text]
        self.assertEqual(missing, [], f"not mentioned in CODE_MAP.md: {missing}")

    def test_line_references_within_tolerance(self):
        findings, checked, _, _ = check_code_map.check()
        self.assertGreater(checked, 300)
        self.assertEqual(findings, [], "stale CODE_MAP.md line references (fix with "
                         "`python tools/check_code_map.py --write`):\n" + "\n".join(findings))

    def test_defined_at_lines_exact(self):
        self.assertEqual(check_code_map.DEF_TOLERANCE, 0)
        findings, _, _, _ = check_code_map.check()
        off = [f for f in findings if "defined at" in f or "Defined at" in f]
        self.assertEqual(off, [], "\n".join(off))
        real = check_code_map.Module("bk_market_dashboard.py").defs["compute_regime"][0][0]
        d = tempfile.mkdtemp()
        try:
            path = os.path.join(d, "CODE_MAP.md")
            with open(path, "w", encoding="utf-8") as f:
                f.write("## 3. Functions\n\n### 3.32 compute_regime()\n\n"
                        f"- **Defined at:** line {real + 1}\n")
            findings, checked, _, _ = check_code_map.check(path=path)
            self.assertEqual(checked, 1)
            self.assertEqual(len(findings), 1, findings)
            self.assertIn("defined at", findings[0])
        finally:
            shutil.rmtree(d)

    def test_def_type_inline_references_exact(self):
        refs = []
        findings, _, _, _ = check_code_map.check(def_refs=refs)
        self.assertGreater(len(refs), 100)
        self.assertEqual(findings, [], "\n".join(findings))
        mod = check_code_map.Module("bk_market_dashboard.py")
        real = mod.defs["compute_regime"][0][0]
        const = mod.assigns["BACKTEST_SESSIONS"][0][0]
        d = tempfile.mkdtemp()
        try:
            path = os.path.join(d, "CODE_MAP.md")
            with open(path, "w", encoding="utf-8") as f:
                f.write("## 8. Data flow\n\n"
                        f"- see `compute_regime()` (line {real + 1}) and `BACKTEST_SESSIONS` (line {const - 1})\n"
                        "\n## 11. Anomalies\n\n"
                        f"- old note: `compute_regime()` (line {real + 1})\n")
            findings, checked, _, _ = check_code_map.check(path=path)
            self.assertEqual(checked, 3)
            # the def and the constant, each off by one, are flagged; the §11 note keeps 40
            self.assertEqual(len(findings), 2, findings)
            self.assertTrue(all("CODE_MAP:3 " in f for f in findings), findings)
        finally:
            shutil.rmtree(d)

    def test_checker_flags_and_rewrites_an_off_reference(self):
        real = check_code_map.Module("bk_market_dashboard.py").defs["compute_regime"][0][0]
        d = tempfile.mkdtemp()
        try:
            path = os.path.join(d, "CODE_MAP.md")
            with open(path, "w", encoding="utf-8") as f:
                f.write("## 3. Functions\n\n### 3.32 compute_regime()\n\n"
                        f"- **Defined at:** line {real + 41}\n"
                        "\n## 11. Anomalies\n\n"  # §11 keeps the 40-line tolerance
                        f"- see `compute_regime()` (line {real + 40}) and `compute_regime()` (line {real - 41})\n")
            findings, checked, _, _ = check_code_map.check(path=path)
            self.assertEqual(checked, 3)
            self.assertEqual(len(findings), 2, findings)  # +41 and -41 are off; +40 is within tolerance
            check_code_map.check(write=True, path=path)
            findings, _, _, _ = check_code_map.check(path=path)
            self.assertEqual(findings, [])
            with open(path, encoding="utf-8") as f:
                self.assertIn(f"**Defined at:** line {real}\n", f.read())
        finally:
            shutil.rmtree(d)



class SignatureReferences(unittest.TestCase):
    """#11d D4: `name(a, b=None)` anchors resolve to the def and are checked exactly, also when the text
    occurs verbatim in the source (the def line); call-like arguments stay code text."""

    def _check(self, body):
        d = tempfile.mkdtemp()
        try:
            path = os.path.join(d, "CODE_MAP.md")
            with open(path, "w", encoding="utf-8") as f:
                f.write(body)
            refs = []
            findings, _checked, _u, warnings = check_code_map.check(path=path, def_refs=refs)
            return findings, refs, warnings
        finally:
            shutil.rmtree(d, ignore_errors=True)

    def _def_line(self, rel, name):
        with open(os.path.join(ROOT, rel), encoding="utf-8") as f:
            return next(i for i, l in enumerate(f, 1) if l.startswith(f"def {name}("))

    def test_regex(self):
        ok = ("folder=None", "panel, bounds=None", "ranking, top_n=7, span_to=10", "a, *args, **kw", "x = 'a b'")
        bad = ("60, min_periods=20", "fill_method=None).x(", "req, timeout=30, f(x)", "a=[1, 2]")
        for a in ok:
            self.assertTrue(check_code_map.SIG_ARGS_RE.fullmatch(a), a)
        for a in bad:
            self.assertFalse(check_code_map.SIG_ARGS_RE.fullmatch(a), a)

    def test_verbatim_signature_is_def_checked(self):
        n = self._def_line("tools/refresh_fred_manual.py", "refresh_credit")
        body = "## 9. Related modules\n\n### 9.5 tools/refresh_fred_manual.py\n\n- `refresh_credit(folder=None)` (line {})\n"
        findings, refs, _ = self._check(body.format(n))
        self.assertEqual(findings, [])
        self.assertEqual([(r[1], r[2], r[4]) for r in refs], [("refresh_credit(folder=None)", "tools/refresh_fred_manual.py", "def")])
        findings, _, _ = self._check(body.format(n + 1))          # off by one: stale (was within 40 as code text)
        self.assertEqual(len(findings), 1)
        self.assertIn("refresh_credit(folder=None)", findings[0])
        self.assertIn(f"-> {n}", findings[0])

    def test_call_like_arguments_stay_code_text(self):
        line = next(i for i, l in enumerate(open(os.path.join(ROOT, "bk_market_dashboard.py"), encoding="utf-8"), 1)
                    if "rolling(60, min_periods=20)" in l)
        body = "## 3. Functions\n\n- `rets.rolling(60, min_periods=20)` (line {})\n".format(line + 30)
        findings, refs, _ = self._check(body)
        self.assertEqual(findings, [])                             # literal, 40-line tolerance
        self.assertEqual(refs, [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
