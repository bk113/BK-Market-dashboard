"""Task #13 (E2): the published layout after the first CI run, simulated in a temp copy of docs/.

simulate_ci(): copy docs/ to a temp folder; put the legacy page at legacy/index.html (the committed
docs/legacy/index.html when it exists, else the committed legacy docs/index.html with the C2 edits:
ai.html links one level up, noindex, the "previous version" notice); build the site root in place
(tools/build_site.py --out <tmp>/docs --in-place --root-prefix ""). crawl() then checks that every
relative href / src in every HTML file under the temp root (and ai.html's two data fetches) resolves to an
existing file inside it. http(s), mailto, javascript, data and #fragment links are ignored; "/" is the
site root; a folder link means its index.html.

Run: python -m unittest tests.test_site_layout -v
"""
import html
import os
import posixpath
import re
import shutil
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tools"))
sys.path.insert(0, os.path.join(ROOT, "tests"))
import build_site as bs  # noqa: E402
from legacy_page import LEGACY_MARKER, legacy_page_path  # noqa: E402

LEGACY_NOTICE = ("<p data-key='legacy-notice' style='margin:0 0 10px;font-size:12px;color:#8b949e;'>"
                 "This is the previous version of the site. "
                 "<a href='../' style='color:#58a6ff;'>Open the current version</a>.</p>")
VIEWPORT = "<meta name='viewport' content='width=device-width,initial-scale=1'>"
NOINDEX = "<meta name='robots' content='noindex'>"
BODY_OPEN = "</head><body><div class='wrap'>"
LINK_RE = re.compile(r"""\b(?:href|src)\s*=\s*(?:"([^"]*)"|'([^']*)')""", re.I)
FETCH_RE = re.compile(r"""fetch\(\s*'([^']+)'""")
SKIP_RE = re.compile(r"^(?:[a-z][a-z0-9+.-]*:|//|#)", re.I)


def legacy_with_c2_edits(text):
    """The committed legacy page as bk_market_dashboard.py now writes it to docs/legacy/index.html."""
    if LEGACY_NOTICE in text:
        return text                                   # already the docs/legacy/ version
    for old, new in (('href="ai.html"', 'href="../ai.html"'), ("href='ai.html'", "href='../ai.html'"),
                     (VIEWPORT, VIEWPORT + NOINDEX), (BODY_OPEN, BODY_OPEN + LEGACY_NOTICE)):
        if text.count(old) != 1:
            raise AssertionError(f"legacy page: expected one {old!r}, found {text.count(old)}")
        text = text.replace(old, new)
    return text


def simulate_ci(tmp_parent):
    """Returns the temp docs root laid out as after the first #13 CI run."""
    src = legacy_page_path()
    if src is None:
        raise unittest.SkipTest("no legacy page in the checkout")
    docs = os.path.join(tmp_parent, "docs")
    shutil.copytree(os.path.join(ROOT, "docs"), docs)
    with open(src, encoding="utf-8") as fh:
        legacy = legacy_with_c2_edits(fh.read())
    os.makedirs(os.path.join(docs, "legacy"), exist_ok=True)
    with open(os.path.join(docs, "legacy", "index.html"), "w", encoding="utf-8", newline="") as fh:
        fh.write(legacy)
    bs.build(os.path.join(docs, "data", "site.json"), docs, site_root="", in_place=True)
    return docs


def resolve(root, page_rel, link):
    """Target file for a relative link on page_rel (posix, under root), or None when outside root."""
    path = link.split("#", 1)[0].split("?", 1)[0]
    if path.startswith("/"):
        target = posixpath.normpath(path.lstrip("/") or ".")
    else:
        target = posixpath.normpath(posixpath.join(posixpath.dirname(page_rel), path or "."))
    if target.startswith(".."):
        return None
    full = os.path.join(root, *[p for p in target.split("/") if p not in ("", ".")])
    if os.path.isdir(full) or path.endswith("/") or path in ("", "."):
        full = os.path.join(full, "index.html")
    return full


def crawl(root):
    """(number of links checked, [(page, link) that do not resolve])."""
    checked, bad = 0, []
    for d, _, files in os.walk(root):
        for f in files:
            if not f.endswith(".html"):
                continue
            full = os.path.join(d, f)
            rel = os.path.relpath(full, root).replace(os.sep, "/")
            with open(full, encoding="utf-8") as fh:
                text = fh.read()
            links = [html.unescape(a or b) for a, b in LINK_RE.findall(text)]
            links += FETCH_RE.findall(text) if rel == "ai.html" else []
            for link in links:
                if not link or SKIP_RE.match(link) or "${" in link:
                    continue                          # absolute, anchor, or a JS template string
                checked += 1
                target = resolve(root, rel, link)
                if target is None or not os.path.isfile(target):
                    bad.append((rel, link))
    return checked, bad


class SiteLayout(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="site-layout-")
        cls.docs = simulate_ci(cls.tmp)
        cls.n, cls.bad = crawl(cls.docs)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def page(self, rel):
        with open(os.path.join(self.docs, *rel.split("/")), encoding="utf-8") as fh:
            return fh.read()

    def test_every_relative_link_resolves(self):
        self.assertEqual(self.bad, [])
        self.assertGreater(self.n, 150)                      # 217 on the 30 Dec 2026 files

    def test_root_is_the_new_site_and_legacy_moved(self):
        root = self.page("index.html")
        self.assertIn("<title>Overview | BKIQ Markets</title>", root)
        self.assertNotIn(LEGACY_MARKER, root)
        legacy = self.page("legacy/index.html")
        self.assertIn(LEGACY_MARKER, legacy)
        self.assertEqual(legacy.count(LEGACY_NOTICE), 1)
        self.assertEqual(legacy.count(NOINDEX), 1)
        self.assertEqual(re.findall(r"""href=["']([^"']*ai\.html)["']""", legacy), ["../ai.html", "../ai.html"])
        for keep in ("CNAME", "ai.html", "data/site.json", "next/index.html", "assets/og-card.png"):
            self.assertTrue(os.path.isfile(os.path.join(self.docs, *keep.split("/"))), keep)

    def test_named_links(self):
        frame = re.search(r'<iframe id="ai-frame"[^>]*src="([^"]+)"', self.page("ai-pulse/index.html")).group(1)
        self.assertEqual(os.path.normpath(resolve(self.docs, "ai-pulse/index.html", frame)),
                         os.path.normpath(os.path.join(self.docs, "ai.html")))
        notice = re.search(r"Open the current version", self.page("legacy/index.html"))
        self.assertIsNotNone(notice)
        self.assertEqual(os.path.normpath(resolve(self.docs, "legacy/index.html", "../")),
                         os.path.normpath(os.path.join(self.docs, "index.html")))
        ai = self.page("ai.html")
        for link in ["/"] + FETCH_RE.findall(ai):
            self.assertTrue(os.path.isfile(resolve(self.docs, "ai.html", link)), link)


if __name__ == "__main__":
    unittest.main(verbosity=2)
