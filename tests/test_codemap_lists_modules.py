"""Fails if a top-level .py file or a scripts/*.py file is not mentioned in CODE_MAP.md.

Run: python -m unittest tests.test_codemap_lists_modules -v
"""
import glob
import os
import subprocess
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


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


if __name__ == "__main__":
    unittest.main(verbosity=2)
