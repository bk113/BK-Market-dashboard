"""Task #13: root build mode (tools/build_site.py --in-place) and the sharing metadata.

A (in place): only the six pages and assets/<STATIC_ASSETS> are written; every other file under --out is
byte-identical and still present; a second run is byte-identical; a failure part-way leaves the folder as it
was; the default mode still swaps the whole folder; --in-place refuses a missing --out.
B (metadata): <meta name="description"> on every page with n = meta.universe.tracked; root builds carry the
canonical / og:* / twitter:card tags once each, /next builds carry none of them; og:image points at the
committed docs/assets/og-card.png (1200 x 630, under 150 KB).
Synthetic site (tests/fixtures/site_min.json); every build goes to a temp dir.

Run: python -m unittest tests.test_site_root_build -v
"""
import hashlib
import html
import json
import os
import re
import shutil
import sys
import tempfile
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tools"))
import build_site as bs  # noqa: E402
from next_charts import fmt_num  # noqa: E402

FIXTURE = os.path.join(ROOT, "tests", "fixtures", "site_min.json")
OG_CARD = os.path.join(ROOT, "docs", "assets", "og-card.png")
PAGES = [p for _, _, p in bs.PAGES]
GENERATED = PAGES + [f"assets/{n}" for n in bs.STATIC_ASSETS]
# files a docs/ folder already holds that the root build must never touch
PRE_EXISTING = {"ai.html": b"<!DOCTYPE html><title>ai</title>\n", "data/x.json": b'{"a": 1}\n',
                "CNAME": b"dashboard.bkiqmarkets.com", "legacy/index.html": b"<title>BK Market Dashboard</title>\n",
                "next/x": b"next build output\n", "assets/og-card.png": b"\x89PNG fake card\n"}


def tree(root):
    out = {}
    for d, _, files in os.walk(root):
        for f in files:
            full = os.path.join(d, f)
            with open(full, "rb") as fh:
                out[os.path.relpath(full, root).replace(os.sep, "/")] = hashlib.sha256(fh.read()).hexdigest()
    return out


def leftovers(parent):
    return [n for n in os.listdir(parent) if n.startswith((".site-build-", ".next-build-", ".next-old-"))]


def read(root, rel):
    with open(os.path.join(root, *rel.split("/")), encoding="utf-8") as fh:
        return fh.read()


class InPlace(unittest.TestCase):
    def setUp(self):
        self.parent = tempfile.mkdtemp(prefix="root-build-")
        self.out = os.path.join(self.parent, "docs")
        for rel, data in PRE_EXISTING.items():
            full = os.path.join(self.out, *rel.split("/"))
            os.makedirs(os.path.dirname(full), exist_ok=True)
            with open(full, "wb") as fh:
                fh.write(data)

    def tearDown(self):
        shutil.rmtree(self.parent, ignore_errors=True)

    def build(self):
        return bs.build(FIXTURE, self.out, site_root="", in_place=True)

    def test_writes_only_generated_files(self):
        before = tree(self.out)
        sizes = self.build()
        self.assertEqual(sorted(sizes), sorted(GENERATED))
        after = tree(self.out)
        for rel, h in before.items():                       # every pre-existing file still there, unchanged
            self.assertEqual(after.get(rel), h, rel)
        self.assertEqual(sorted(set(after) - set(before)), sorted(GENERATED))
        self.assertNotIn("README.txt", after)
        self.assertEqual(leftovers(self.parent), [])

    def test_second_run_byte_identical(self):
        self.build()
        first = tree(self.out)
        self.build()
        self.assertEqual(tree(self.out), first)
        self.assertEqual(leftovers(self.parent), [])

    def _fail_after(self, n):
        calls = {"n": 0}
        real = bs._place

        def place(src, dst):
            calls["n"] += 1
            if calls["n"] > n:
                raise OSError("forced failure part-way")
            real(src, dst)
        return place

    def test_failure_part_way_restores_folder(self):
        # first state: only the pre-existing files (new folders must be removed again)
        before = tree(self.out)
        with mock.patch.object(bs, "_place", self._fail_after(4)):
            with self.assertRaises(OSError):
                self.build()
        self.assertEqual(tree(self.out), before)
        self.assertEqual(sorted(os.listdir(self.out)), sorted({r.split("/")[0] for r in PRE_EXISTING}))
        self.assertEqual(leftovers(self.parent), [])
        # second state: an earlier root build is in place (files are replaced, then put back)
        self.build()
        with open(os.path.join(self.out, "index.html"), "ab") as fh:
            fh.write(b"<!-- older build -->\n")
        before = tree(self.out)
        for n in (0, 3, len(GENERATED) - 1):
            with mock.patch.object(bs, "_place", self._fail_after(n)):
                with self.assertRaises(OSError):
                    self.build()
            self.assertEqual(tree(self.out), before, n)
            self.assertEqual(leftovers(self.parent), [])
        # main(): same promise, non-zero exit
        with mock.patch.object(bs, "_place", self._fail_after(2)):
            rc = bs.main(["--site", FIXTURE, "--out", self.out, "--in-place", "--root-prefix", ""])
        self.assertEqual(rc, 1)
        self.assertEqual(tree(self.out), before)

    def test_refuses_missing_out(self):
        missing = os.path.join(self.parent, "absent")
        with self.assertRaisesRegex(bs.BuildError, "existing output folder"):
            bs.build(FIXTURE, missing, site_root="", in_place=True)
        self.assertEqual(bs.main(["--site", FIXTURE, "--out", missing, "--in-place", "--root-prefix", ""]), 1)
        self.assertFalse(os.path.exists(missing))
        self.assertEqual(leftovers(self.parent), [])

    def test_folder_in_the_way_is_refused_and_restored(self):
        os.makedirs(os.path.join(self.out, "risk", "index.html"))
        before = tree(self.out)
        with self.assertRaisesRegex(bs.BuildError, "folder is in the way"):
            self.build()
        self.assertEqual(tree(self.out), before)
        self.assertTrue(os.path.isdir(os.path.join(self.out, "risk", "index.html")))

    def test_in_place_file_set_is_exact(self):
        site = json.load(open(FIXTURE, encoding="utf-8"))
        files = bs.render(site, site_root="", root_build=True)
        self.assertEqual(sorted(files), sorted(GENERATED))
        files["extra.txt"] = b"x"
        with self.assertRaisesRegex(bs.BuildError, "only the generated files"):
            bs.write_in_place(files, self.out)


class DefaultModeStillSwaps(unittest.TestCase):
    def test_whole_folder_swap(self):
        parent = tempfile.mkdtemp(prefix="next-build-")
        try:
            out = os.path.join(parent, "next")
            os.makedirs(out)
            with open(os.path.join(out, "stale.txt"), "w") as fh:
                fh.write("old")
            bs.build(FIXTURE, out)
            t = tree(out)
            self.assertNotIn("stale.txt", t)                   # the old folder was replaced as a whole
            self.assertEqual(sorted(t), sorted(GENERATED + ["README.txt"]))
            self.assertEqual(leftovers(parent), [])
        finally:
            shutil.rmtree(parent, ignore_errors=True)


def tags(doc):
    head = doc[:doc.index("</head>")]                     # page <title> (charts carry SVG <title>s in the body)
    return {"title": re.findall(r"<title>(.*?)</title>", head),
            "description": re.findall(r'<meta name="description" content="([^"]*)">', doc),
            "canonical": re.findall(r'<link rel="canonical" href="([^"]*)">', doc),
            "og": re.findall(r'<meta property="(og:[\w:]+)" content="([^"]*)">', doc),
            "twitter": re.findall(r'<meta name="twitter:card" content="([^"]*)">', doc),
            "robots": re.findall(r'<meta name="robots" content="([^"]*)">', doc)}


class SharingMetadata(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with open(FIXTURE, encoding="utf-8") as fh:
            cls.site = json.load(fh)
        cls.root = {p: b.decode("utf-8") for p, b in bs.render(cls.site, site_root="", root_build=True).items()}
        cls.next = {p: b.decode("utf-8") for p, b in bs.render(cls.site).items()}
        cls.n = fmt_num(cls.site["meta"]["universe"]["tracked"], 0)

    def test_description_on_every_page(self):
        want = ("Daily risk notes on %s instruments across equities, rates, credit, FX, commodities and crypto: "
                "fragility, regime and drawdown signals. Personal research, not investment advice." % self.n)
        self.assertIn(" %s instruments" % self.n, want)
        for build in (self.root, self.next):
            for p in PAGES:
                t = tags(build[p])
                self.assertEqual(t["description"], [want], p)
                self.assertEqual(t["robots"], ["noindex"], p)
                self.assertNotIn("dashboard", t["description"][0].lower())
        # n follows the data, never typed
        s = json.loads(json.dumps(self.site))
        s["meta"]["universe"]["tracked"] = 7
        doc = bs.render(s, root_build=True, site_root="")["index.html"].decode()
        self.assertIn("Daily risk notes on 7 instruments", doc)

    def test_root_build_social_tags_once(self):
        for label_key, label, p in bs.PAGES:
            doc = self.root[p]
            t = tags(doc)
            title = f"{label} | {bs.WORDMARK}"
            url = bs.SITE_URL + p[:-len("index.html")]
            self.assertEqual(t["title"], [title], p)
            self.assertEqual(t["canonical"], [url], p)
            og = dict(t["og"])
            self.assertEqual(len(og), len(t["og"]), p)            # each og:* once
            self.assertEqual(og, {"og:type": "website", "og:site_name": "BKIQ Markets", "og:title": title,
                                  "og:description": t["description"][0], "og:url": url,
                                  "og:image": "https://dashboard.bkiqmarkets.com/assets/og-card.png",
                                  "og:image:width": "1200", "og:image:height": "630"}, p)
            self.assertEqual(t["twitter"], ["summary_large_image"], p)
            head = doc[:doc.index("</head>")]
            for needle in ('rel="canonical"', 'property="og:url"', 'name="description"', "<title>"):
                self.assertEqual(head.count(needle), 1, (p, needle))
                self.assertNotIn(needle, doc[len(head):].replace("<title>", "") if needle != "<title>" else "", p)
        self.assertEqual(tags(self.root["index.html"])["canonical"], ["https://dashboard.bkiqmarkets.com/"])

    def test_next_build_has_no_canonical_or_og(self):
        for p in PAGES:
            t = tags(self.next[p])
            self.assertEqual((t["canonical"], t["og"], t["twitter"]), ([], [], []), p)
            self.assertNotIn("og:url", self.next[p])

    def test_og_image_is_the_committed_card(self):
        path = bs.OG_IMAGE_PATH
        self.assertEqual("https://dashboard.bkiqmarkets.com/" + path, dict(tags(self.root["index.html"])["og"])["og:image"])
        self.assertEqual(os.path.join(ROOT, "docs", *path.split("/")), OG_CARD)
        self.assertTrue(os.path.isfile(OG_CARD))
        with open(OG_CARD, "rb") as fh:
            png = fh.read()
        self.assertEqual(png[:8], b"\x89PNG\r\n\x1a\n")
        self.assertEqual((int.from_bytes(png[16:20], "big"), int.from_bytes(png[20:24], "big")), (1200, 630))
        self.assertLess(len(png), 150_000)
        self.assertNotIn(path, [f"assets/{n}" for n in bs.STATIC_ASSETS])   # never written by a build

    def test_site_url_checked(self):
        self.assertEqual(bs.check_site_url("https://dashboard.bkiqmarkets.com/"), "https://dashboard.bkiqmarkets.com/")
        for bad in ("http://dashboard.bkiqmarkets.com/", "https://dashboard.bkiqmarkets.com", "https:///",
                    "https://x/", "javascript:alert(1)//", None):
            with self.assertRaises(bs.BuildError, msg=str(bad)):
                bs.check_site_url(bad)

    def test_root_prefix_links(self):
        # A3: --root-prefix "" gives the frame ../ai.html (ai-pulse/ is one level down) and the Overview
        # reaches AI Pulse through the nav link ai-pulse/index.html (it has no direct ai.html link).
        wrap = self.root["ai-pulse/index.html"]
        self.assertIn('<iframe id="ai-frame" class="ai-frame" title="AI Pulse" src="../ai.html"></iframe>', wrap)
        ov = self.root["index.html"]
        self.assertIn('<a href="ai-pulse/index.html">AI Pulse</a>', ov)
        self.assertNotIn("ai.html", re.sub(r"ai-pulse/index\.html", "", ov))
        hrefs = {html.unescape(h) for h in re.findall(r'(?:href|src)="([^"#]+)', wrap)}
        self.assertIn("../ai.html", hrefs)


if __name__ == "__main__":
    unittest.main(verbosity=2)
