"""Task #12c-2: the daily workflow builds and commits docs/next (.github/workflows/daily_dashboard.yml).

Parses the workflow with PyYAML (skipped with a reason when PyYAML is not installed) and checks the
dependency pin, the build step (after "Run dashboard", before "Commit and push", continue-on-error,
5-minute timeout), the `git add -A docs/next || true` line, and that triggers, permissions and
concurrency equal origin/main's (when git and origin/main are available) and the values below.
Task #13: a second build step writes the site root in place (`--out docs --in-place --root-prefix ""`),
same safety, right after the docs/next build; the commit step stages docs/legacy/index.html and the
root site folders, one `git add` per path.

Run: python -m unittest tests.test_workflow_ci -v
"""
import os
import shutil
import subprocess
import unittest

try:
    import yaml
except ImportError:          # pragma: no cover - CI image without PyYAML
    yaml = None

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WORKFLOW = os.path.join(ROOT, ".github", "workflows", "daily_dashboard.yml")
REL = ".github/workflows/daily_dashboard.yml"
JINJA_PIN = "jinja2==3.1.6"
BUILD_STEP = "Build new site (docs/next)"
ADD_LINE = "git add -A docs/next || true"
ROOT_STEP = "Build site root (docs, in place)"
ROOT_RUN = 'python tools/build_site.py --out docs --in-place --root-prefix ""'
ROOT_ADD_LINES = ["git add docs/legacy/index.html || true",
                  "git add -A docs/performance || true",
                  "git add -A docs/risk || true",
                  "git add -A docs/opportunities || true",
                  "git add -A docs/ai-pulse || true",
                  "git add -A docs/trust || true",
                  "git add -A docs/assets || true"]

EXPECTED_TRIGGERS = {
    "schedule": [{"cron": "17 22 * * 1-5"}, {"cron": "47 22 * * 1-5"}],
    "workflow_dispatch": {"inputs": {"full_refresh": {
        "description": "Re-fetch full price and volume history for every ticker (also automatic on Mondays UTC)",
        "type": "boolean", "default": False}}},
}
EXPECTED_PERMISSIONS = {"contents": "write"}
EXPECTED_CONCURRENCY = {"group": "daily-dashboard", "cancel-in-progress": False}


def parse(text):
    return yaml.safe_load(text)


def triggers(doc):
    # YAML 1.1 reads the bare key `on` as boolean True
    return doc.get("on", doc.get(True))


def steps(doc):
    return doc["jobs"]["build"]["steps"]


def step(doc, name):
    return next(s for s in steps(doc) if s.get("name") == name)


@unittest.skipIf(yaml is None, "PyYAML is not installed (pip install pyyaml) - workflow file not parsed")
class DailyWorkflow(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with open(WORKFLOW, encoding="utf-8-sig") as f:
            cls.text = f.read()
        cls.doc = parse(cls.text)

    def test_jinja2_pinned_on_the_install_line(self):
        run = step(self.doc, "Install dependencies")["run"]
        self.assertEqual(run.count("\n"), 0)                 # still one pip line
        self.assertTrue(run.startswith("pip install "))
        self.assertIn(JINJA_PIN, run.split())
        self.assertIn("pandas_market_calendars", run.split())

    def test_build_step_position_and_safety(self):
        names = [s.get("name") for s in steps(self.doc)]
        self.assertIn(BUILD_STEP, names)
        i = names.index(BUILD_STEP)
        self.assertEqual(names[i - 1], "Run dashboard")
        self.assertEqual(names[i + 1], ROOT_STEP)                  # #13: root build right after docs/next
        self.assertEqual(names[i + 2], "Commit and push")
        for name, run in ((BUILD_STEP, "python tools/build_site.py"), (ROOT_STEP, ROOT_RUN)):
            b = step(self.doc, name)
            self.assertIs(b["continue-on-error"], True, name)
            self.assertEqual(b["timeout-minutes"], 5, name)
            self.assertEqual(b["run"].strip(), run, name)
            self.assertEqual(set(b), {"name", "timeout-minutes", "continue-on-error", "run"}, name)

    def test_commit_step_stages_docs_next(self):
        lines = [x.strip() for x in step(self.doc, "Commit and push")["run"].splitlines()]
        self.assertEqual(lines.count(ADD_LINE), 1)
        self.assertEqual(lines.index(ADD_LINE), lines.index("git add docs/data/site.json || true") + 1)
        commit = next(i for i, x in enumerate(lines) if "git commit" in x)
        self.assertLess(lines.index(ADD_LINE), commit)
        self.assertEqual(lines[-2:], ["git pull --rebase origin main", "git push"])

    def test_commit_step_stages_root_site(self):
        lines = [x.strip() for x in step(self.doc, "Commit and push")["run"].splitlines()]
        i = lines.index(ADD_LINE)
        self.assertEqual(lines[i + 1:i + 1 + len(ROOT_ADD_LINES)], ROOT_ADD_LINES)
        self.assertEqual(lines.count("git add docs/index.html || true"), 1)     # root index.html, already staged
        commit = next(j for j, x in enumerate(lines) if "git commit" in x)
        for ln in ROOT_ADD_LINES:
            self.assertEqual(lines.count(ln), 1, ln)
            self.assertLess(lines.index(ln), commit)
            self.assertEqual(len(ln.split("git add")), 2, ln)                  # one path per add
        # -A only on the root site folders and docs/next
        self.assertEqual(sorted(x.split()[3] for x in lines if x.startswith("git add -A ")),
                         sorted(["docs/next", "docs/performance", "docs/risk", "docs/opportunities",
                                 "docs/ai-pulse", "docs/trust", "docs/assets"]))

    def test_triggers_permissions_concurrency(self):
        self.assertEqual(triggers(self.doc), EXPECTED_TRIGGERS)
        self.assertEqual(self.doc["permissions"], EXPECTED_PERMISSIONS)
        self.assertEqual(self.doc["concurrency"], EXPECTED_CONCURRENCY)
        self.assertEqual(step(self.doc, "Run dashboard")["env"],
                         {"ANTHROPIC_API_KEY": "${{ secrets.ANTHROPIC_API_KEY }}",
                          "BK_FULL_REFRESH": "${{ inputs.full_refresh }}"})

    @unittest.skipUnless(shutil.which("git"), "git not available")
    def test_unchanged_from_origin_main(self):
        r = subprocess.run(["git", "show", f"origin/main:{REL}"], cwd=ROOT, capture_output=True)
        if r.returncode != 0:
            self.skipTest("origin/main not available")
        base = parse(r.stdout.decode("utf-8-sig"))
        self.assertEqual(triggers(self.doc), triggers(base))
        self.assertEqual(self.doc["permissions"], base["permissions"])
        self.assertEqual(self.doc["concurrency"], base["concurrency"])
        # every other step is as on origin/main, apart from the jinja2 pin and the one add line
        mine = {s.get("name"): s for s in steps(self.doc) if s.get("name") not in (BUILD_STEP, ROOT_STEP)}
        theirs = {s.get("name"): s for s in steps(base) if s.get("name") not in (BUILD_STEP, ROOT_STEP)}
        self.assertEqual(list(mine), list(theirs))
        for name, s in mine.items():
            o = dict(theirs[name])
            s = dict(s)
            if name == "Install dependencies":        # the pin may already be on origin/main (merged 12c-2)
                s["run"] = s["run"].replace(" " + JINJA_PIN, "")
                o["run"] = o["run"].replace(" " + JINJA_PIN, "")
            if name == "Commit and push":
                for ln in [ADD_LINE] + ROOT_ADD_LINES:
                    s["run"] = s["run"].replace(ln + "\n", "")
                    o["run"] = o["run"].replace(ln + "\n", "")
            self.assertEqual(s, o, name)



class WorkflowFile(unittest.TestCase):
    """Needs no PyYAML: the file keeps its BOM, has no tabs, and has the add line verbatim."""

    def test_file_keeps_bom_and_no_tabs(self):
        with open(WORKFLOW, "rb") as f:
            raw = f.read()
        self.assertTrue(raw.startswith(b"\xef\xbb\xbf"))
        self.assertNotIn(b"\t", raw)
        self.assertEqual(raw.count(ADD_LINE.encode()), 1)
        self.assertEqual(raw.count(ROOT_RUN.encode()), 1)
        for ln in ROOT_ADD_LINES:
            self.assertEqual(raw.count(ln.encode()), 1, ln)
        self.assertEqual(raw.count(JINJA_PIN.encode()), 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
