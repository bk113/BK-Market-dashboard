"""Task #12-kit: tools/next_charts.py (inline-SVG chart kit, fmt_num rounding rule),
site_src/static/tokens.css (three-state theme tokens) and tools/build_kit_gallery.py.

Run: python -m unittest tests.test_next_charts -v
"""
import datetime as dt
import math
import os
import re
import sys
import tempfile
import unittest
import xml.etree.ElementTree as ET
from decimal import Decimal

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tools"))
import build_kit_gallery as gallery  # noqa: E402
import next_charts as nc  # noqa: E402

SVG_NS = "{http://www.w3.org/2000/svg}"
MINUS = "\u2212"
NAN = float("nan")

DIV_ROWS = [("US large cap", 1.84), ("Europe equity", -0.42), ("S&P Aerospace & Defence", 3.95),
            ("EM equity", -1.18), ("<b>bold</b>", 0.0), ("Crude oil", -4.31)]
DUMB_ROWS = [("Equity vol", 17.4, 14.2), ("Rates vol", 96.0, 104.5), ("FX vol", 7.9, 8.4),
             ("HY spread", 318.0, 296.0)]
SHARE_ROWS = [("Equities", 9, 75.0), ("Rates", 2, 33.333), ("Credit", 3, 50.0), ("Crypto", 0, 0.0)]
COMP_ROWS = [("Volatility", 64.2), ("Drawdown", 41.75), ("Correlation", 72.9), ("Tail loss", 55.05)]
ZONES = [(0, 40, "Low"), (40, 55, "Watch"), (55, 70, "Elevated"), (70, 100, "Critical")]


def _dates(n, start=dt.date(2026, 1, 1)):
    out, d = [], start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d += dt.timedelta(days=1)
    return out


TREND_DATES = _dates(150)
TREND_VALS = [50 + 15 * math.sin(i / 11.0) + 0.05 * i for i in range(150)]
HEAT_LABELS = ["A", "B", "C", "D"]
HEAT = [[1.0, 0.52, -0.31, None],
        [0.48, 1.0, 0.12, -0.9],
        [-0.31, 0.12, 1.0, 0.0],
        [0.25, -0.9, 0.0, 1.0]]


def all_charts():
    """(name, svg) for every chart type on normal data."""
    return [
        ("diverging", nc.diverging_bars(DIV_ROWS, ["Eq", "Eq", "Eq", "Eq", "Other", "Other"],
                                        highlight=("S&P Aerospace & Defence",), aria_label="Returns")),
        ("dumbbell", nc.dumbbell_log(DUMB_ROWS, "Levels", highlight=("Rates vol",))),
        ("share", nc.share_bars(SHARE_ROWS, "Breadth", highlight=("Equities",))),
        ("component", nc.component_bars(COMP_ROWS, ZONES, "Components", highlight=("Correlation",))),
        ("trend", nc.trend_line(TREND_DATES, TREND_VALS, [(55, "Elevated"), (70, "Critical")], "Score")),
        ("heatmap", nc.heatmap(HEAT_LABELS, HEAT, "Matrix", groups=["g1", "g1", "g2", "g2"])),
        ("change", nc.heatmap(HEAT_LABELS, HEAT, "Change", vmin=-0.5, vmax=0.5)),
    ]


def parse(svg):
    return ET.fromstring(svg)


def viewbox(root):
    x, y, w, h = (float(v) for v in root.get("viewBox").split())
    return x, y, w, h


def texts(root):
    return list(root.iter(SVG_NS + "text"))


def box(t):
    """Estimated text box (left, top, right, bottom): 0.6 x font size per character; a
    rotate(a cx cy) transform is applied to the box corners."""
    size = float(t.get("font-size"))
    w = 0.6 * size * len(t.text or "")
    x, y = float(t.get("x")), float(t.get("y"))
    anchor = t.get("text-anchor", "start")
    left = x if anchor == "start" else (x - w if anchor == "end" else x - w / 2)
    corners = [(left, y - size), (left + w, y - size), (left, y + 0.25 * size), (left + w, y + 0.25 * size)]
    m = re.fullmatch(r"rotate\((\S+) (\S+) (\S+)\)", t.get("transform", "") or "")
    if m:
        a, cx, cy = (float(v) for v in m.groups())
        c, s_ = math.cos(math.radians(a)), math.sin(math.radians(a))
        corners = [(cx + (px - cx) * c - (py - cy) * s_, cy + (px - cx) * s_ + (py - cy) * c)
                   for px, py in corners]
    xs, ys = [p[0] for p in corners], [p[1] for p in corners]
    return min(xs), min(ys), max(xs), max(ys)


def overlap(a, b):
    return a[0] < b[2] and b[0] < a[2] and a[1] < b[3] and b[1] < a[3]


def all_text(root):
    return [t.text or "" for t in texts(root)]


class FmtNum(unittest.TestCase):
    def test_half_up(self):
        self.assertEqual(nc.fmt_num(13.85, 1), "13.9")
        self.assertEqual(nc.fmt_num(13.85, 2), "13.85")
        self.assertEqual(nc.fmt_num(0.125, 2), "0.13")
        self.assertEqual(nc.fmt_num(2.675, 2), "2.68")
        self.assertEqual(nc.fmt_num(-0.125, 2), MINUS + "0.13")
        self.assertEqual(nc.fmt_num(1234.5, 0), "1235")
        self.assertEqual(nc.fmt_num(Decimal("0.005"), 2), "0.01")
        self.assertEqual(nc.fmt_num(7, 1), "7.0")

    def test_zero_has_no_sign(self):
        self.assertEqual(nc.fmt_num(-0.0, 2), "0.00")
        self.assertEqual(nc.fmt_num(-0.004, 2), "0.00")
        self.assertEqual(nc.fmt_num(-0.004, 2, signed=True), "0.00")
        self.assertEqual(nc.fmt_num(0, 1, signed=True), "0.0")

    def test_signed_and_minus(self):
        self.assertEqual(nc.fmt_num(1.5, 1, signed=True), "+1.5")
        self.assertEqual(nc.fmt_num(-1.5, 1, signed=True), MINUS + "1.5")
        self.assertEqual(nc.fmt_num(-1.5, 1), MINUS + "1.5")
        self.assertNotIn("-", nc.fmt_num(-3.2, 1))

    def test_missing(self):
        for x in (None, NAN, float("inf"), float("-inf"), "abc"):
            self.assertEqual(nc.fmt_num(x, 2), "n/a", x)

    def test_numpy_like_float(self):
        class F(float):
            pass
        self.assertEqual(nc.fmt_num(F(13.85), 1), "13.9")


class SvgContract(unittest.TestCase):
    def test_root_and_parse(self):
        for name, svg in all_charts():
            with self.subTest(name):
                root = parse(svg)
                self.assertEqual(root.tag, SVG_NS + "svg")
                self.assertEqual(root.get("role"), "img")
                self.assertTrue(root.get("aria-label"))
                x, y, w, h = viewbox(root)
                self.assertEqual((x, y, w), (0, 0, 860))
                self.assertGreater(h, 0)
                self.assertTrue((root.find(SVG_NS + "title").text or "").strip())
                self.assertTrue((root.find(SVG_NS + "desc").text or "").strip())

    def test_text_inside_viewbox(self):
        for name, svg in all_charts():
            root = parse(svg)
            _, _, w, h = viewbox(root)
            for t in texts(root):
                l, tp, r, b = box(t)
                with self.subTest(name, text=t.text):
                    self.assertGreaterEqual(l, 0)
                    self.assertLessEqual(r, w)
                    self.assertGreaterEqual(tp, 0)
                    self.assertLessEqual(b, h)

    def test_text_classes_and_fill(self):
        for name, svg in all_charts():
            for t in texts(parse(svg)):
                self.assertTrue(t.get("fill", "").startswith("var(--"), (name, t.text))

    def test_no_hex_no_http(self):
        for name, svg in all_charts():
            with self.subTest(name):
                self.assertIsNone(re.search(r"#[0-9a-fA-F]{3,8}\b", svg))
                self.assertEqual(svg.count("http"), 1)
                self.assertIn('xmlns="http://www.w3.org/2000/svg"', svg)
                self.assertNotIn("<script", svg)

    def test_shapes_have_paint_from_tokens(self):
        for name, svg in all_charts():
            for el in parse(svg).iter():
                tag = el.tag.replace(SVG_NS, "")
                if tag in ("rect", "line", "circle", "path", "polyline", "polygon"):
                    paint = [el.get("fill"), el.get("stroke")]
                    self.assertTrue(any(paint), (name, tag))
                    for p in paint:
                        if p is not None:
                            self.assertTrue(p == "none" or p.startswith("var(--"), (name, tag, p))

    def test_deterministic(self):
        a = [svg for _, svg in all_charts()]
        b = [svg for _, svg in all_charts()]
        self.assertEqual(a, b)

    def test_single_accent_use(self):
        # diverging: the highlighted bar and its label are the only accent marks
        root = parse(all_charts()[0][1])
        acc = [el for el in root.iter() if el.get("fill") == "var(--accent)"]
        self.assertEqual(len(acc), 2)
        self.assertEqual(next(t for t in acc if t.tag == SVG_NS + "text").text, "+3.95%")
        # no highlight -> no accent
        svg = nc.diverging_bars(DIV_ROWS, aria_label="x")
        self.assertNotIn("var(--accent)", svg)


class ValueLabels(unittest.TestCase):
    def test_diverging(self):
        txt = all_text(parse(all_charts()[0][1]))
        for _, v in DIV_ROWS:
            self.assertIn(nc.fmt_num(v, 2, signed=True) + "%", txt)
        self.assertIn("0.00%", txt)
        self.assertIn(MINUS + "4.31%", txt)

    def test_dumbbell(self):
        root = parse(all_charts()[1][1])
        txt = all_text(root)
        for _, n, b in DUMB_ROWS:
            self.assertIn(nc.fmt_num(n, 1), txt)
            self.assertIn(nc.fmt_num(b, 1), txt)
        self.assertEqual(txt.count("now"), 1)
        self.assertEqual(txt.count("one month earlier"), 1)
        self.assertNotIn("legend", nc.dumbbell_log(DUMB_ROWS, "x").lower())
        # log ticks only inside the range
        _, _, w, _ = viewbox(root)
        lo = min(min(r[1], r[2]) for r in DUMB_ROWS)
        hi = max(max(r[1], r[2]) for r in DUMB_ROWS)
        tick_vals = [float(t.text) for t in texts(root)
                     if t.get("class") == "t-mono t-muted" and t.get("text-anchor") == "middle"]
        self.assertTrue(tick_vals)
        for v in tick_vals:
            self.assertTrue(lo * 0.8 <= v <= hi * 1.25, v)

    def test_share(self):
        txt = all_text(parse(all_charts()[2][1]))
        self.assertIn("75% (9)", txt)
        self.assertIn("33% (2)", txt)
        self.assertIn("0% (0)", txt)

    def test_component(self):
        txt = all_text(parse(all_charts()[3][1]))
        for _, v in COMP_ROWS:
            self.assertIn(nc.fmt_num(v, 1), txt)
        for _, _, name in ZONES:
            self.assertIn(name, txt)
        self.assertIn("41.8", txt)   # 41.75 half-up
        self.assertIn("55.1", txt)   # 55.05 half-up

    def test_trend(self):
        root = parse(all_charts()[4][1])
        txt = all_text(root)
        self.assertIn(nc.fmt_num(TREND_VALS[-1], 1), txt)
        self.assertIn(nc.fmt_num(max(TREND_VALS), 1), txt)
        self.assertIn(nc.fmt_num(min(TREND_VALS), 1), txt)
        self.assertIn("Elevated 55.0", txt)
        self.assertIn("Critical 70.0", txt)
        acc = [t for t in texts(root) if t.get("fill") == "var(--accent)"]
        self.assertEqual([t.text for t in acc], [nc.fmt_num(TREND_VALS[-1], 1)])
        months = {f"{nc.MONTHS[d.month - 1]} {d.year}" for d in TREND_DATES}
        x_ticks = [s for s in txt if re.fullmatch(r"[A-Z][a-z]{2} \d{4}", s)]
        self.assertTrue(x_ticks)
        self.assertTrue(set(x_ticks) <= months)
        self.assertNotIn("Jan 2026", x_ticks)   # the first point is not a month boundary
        no_hl = nc.trend_line(TREND_DATES, TREND_VALS, [], "x", highlight_last=False)
        self.assertNotIn("var(--accent)", no_hl)

    def test_threshold_labels_in_right_margin(self):
        vals = [60 + (i % 7) for i in range(60)]
        vals[-1] = 70.2   # last point right on the Critical threshold
        for v in (TREND_VALS, vals):
            dates = TREND_DATES[:len(v)]
            root = parse(nc.trend_line(dates, v, [(55, "Elevated"), (70, "Critical")], "x"))
            dashed = [el for el in root.iter(SVG_NS + "line") if el.get("stroke-dasharray")]
            plot_right = max(float(el.get("x2")) for el in dashed)
            thr = [t for t in texts(root) if t.get("data-role") == "threshold"]
            self.assertEqual(sorted(t.text for t in thr), ["Critical 70.0", "Elevated 55.0"])
            last = next(t for t in texts(root) if t.text == nc.fmt_num(v[-1], 1)
                        and t.get("data-role") == "value" and float(t.get("x")) > plot_right)
            for t in thr:
                self.assertGreater(float(t.get("x")), plot_right)
                self.assertGreater(box(t)[0], plot_right)
                self.assertFalse(overlap(box(t), box(last)), (t.text, last.text))
            self.assertFalse(overlap(box(thr[0]), box(thr[1])))

    def test_dashed_thresholds(self):
        root = parse(all_charts()[4][1])
        dashed = [el for el in root.iter(SVG_NS + "line") if el.get("stroke-dasharray")]
        self.assertEqual(len(dashed), 2)


class EdgeCases(unittest.TestCase):
    def _empty_ok(self, svg):
        root = parse(svg)
        self.assertEqual(root.get("role"), "img")
        self.assertEqual(all_text(root), ["No data for this exhibit"])

    def test_empty(self):
        self._empty_ok(nc.diverging_bars([], aria_label="x"))
        self._empty_ok(nc.dumbbell_log([], "x"))
        self._empty_ok(nc.share_bars([], "x"))
        self._empty_ok(nc.component_bars([], ZONES, "x"))
        self._empty_ok(nc.trend_line([], [], [], "x"))
        self._empty_ok(nc.trend_line(_dates(3), [None, NAN, None], [], "x"))
        self._empty_ok(nc.heatmap([], [], "x"))

    def test_none_and_nan(self):
        svg = nc.diverging_bars([("a", None), ("b", NAN), ("c", 1.0)], aria_label="x")
        root = parse(svg)
        self.assertEqual(all_text(root).count("n/a"), 2)
        self.assertEqual(len(list(root.iter(SVG_NS + "rect"))), 1)
        root = parse(nc.dumbbell_log([("a", None, 5.0), ("b", NAN, None), ("c", 3.0, 4.0),
                                      ("d", -1.0, 2.0)], "x"))
        # a: now missing, b: both missing (one n/a for the row), d: now <= 0 (not on a log scale)
        self.assertEqual(all_text(root).count("n/a"), 3)
        root = parse(nc.share_bars([("a", 1, None), ("b", 2, NAN), ("c", None, 50.0)], "x"))
        txt = all_text(root)
        self.assertEqual(txt.count("n/a"), 2)
        self.assertIn("50% (n/a)", txt)
        root = parse(nc.component_bars([("a", None), ("b", 30.0)], ZONES, "x"))
        self.assertIn("n/a", all_text(root))
        vals = list(TREND_VALS)
        vals[10:14] = [None, NAN, None, None]
        root = parse(nc.trend_line(TREND_DATES, vals, [], "x"))
        self.assertEqual(len(list(root.iter(SVG_NS + "path"))), 2)

    def test_single_point(self):
        for svg in (nc.diverging_bars([("a", -2.5)], aria_label="x"),
                    nc.dumbbell_log([("a", 10.0, 10.0)], "x"),
                    nc.share_bars([("a", 1, 100.0)], "x"),
                    nc.component_bars([("a", 50.0)], ZONES, "x"),
                    nc.trend_line([dt.date(2026, 12, 28)], [61.25], [(70, "Critical")], "x"),
                    nc.heatmap(["A"], [[1.0]], "x")):
            root = parse(svg)
            _, _, w, h = viewbox(root)
            for t in texts(root):
                l, tp, r, b = box(t)
                self.assertTrue(0 <= l and r <= w and 0 <= tp and b <= h, t.text)
        self.assertIn("61.3", all_text(parse(nc.trend_line([dt.date(2026, 12, 28)], [61.25], [], "x"))))

    def test_length_mismatch(self):
        with self.assertRaises(ValueError):
            nc.trend_line(_dates(3), [1, 2], [], "x")
        with self.assertRaises(ValueError):
            nc.heatmap(["A", "B"], [[1, 2]], "x")
        with self.assertRaises(ValueError):
            nc.diverging_bars([("a", 1)], ["g1", "g2"], aria_label="x")

    def test_escaping(self):
        svg = nc.diverging_bars(DIV_ROWS, aria_label="Returns & <b>x</b>")
        self.assertIn("S&amp;P Aerospace &amp; Defence", svg)
        self.assertIn("&lt;b&gt;bold&lt;/b&gt;", svg)
        self.assertNotIn("<b>", svg)
        root = parse(svg)
        self.assertIn("S&P Aerospace & Defence", all_text(root))
        self.assertIn("<b>bold</b>", all_text(root))
        self.assertEqual(root.get("aria-label"), "Returns & <b>x</b>")
        html_ = nc.exhibit_html("S&P Aerospace & Defence", "<b>title</b>", "a & b", svg,
                                "Source: <b>x</b>", 'ex"1')
        self.assertIn("S&amp;P Aerospace &amp; Defence", html_)
        self.assertIn("&lt;b&gt;title&lt;/b&gt;", html_)
        self.assertIn("Source: &lt;b&gt;x&lt;/b&gt;", html_)
        self.assertIn('id="ex&quot;1"', html_)
        self.assertIn(svg, html_)  # svg inserted as is
        fig = ET.fromstring(html_)
        self.assertEqual(fig.tag, "figure")
        self.assertEqual([c.get("class") for c in fig], ["label", "title", "measure", "chart", "source"])
        self.assertEqual(fig[4].tag, "figcaption")


class Heatmap(unittest.TestCase):
    def cells(self, root):
        rects = {el.get("data-cell"): el for el in root.iter(SVG_NS + "rect") if el.get("data-cell")}
        txts = {el.get("data-cell"): el for el in root.iter(SVG_NS + "text") if el.get("data-cell")}
        return rects, txts

    def test_cells_and_diagonal(self):
        n = len(HEAT_LABELS)
        root = parse(nc.heatmap(HEAT_LABELS, HEAT, "x"))
        rects, txts = self.cells(root)
        self.assertEqual(len(rects), n * n)
        self.assertEqual(len(txts), n * n - n)
        for i in range(n):
            self.assertNotIn(f"{i},{i}", txts)
            self.assertEqual(rects[f"{i},{i}"].get("fill"), "var(--tint2)")
            for j in range(n):
                if i != j:
                    self.assertEqual(txts[f"{i},{j}"].text, nc.fmt_num(HEAT[i][j], 2))

    def test_no_symmetrising(self):
        root = parse(nc.heatmap(HEAT_LABELS, HEAT, "x"))
        _, txts = self.cells(root)
        self.assertEqual(txts["0,1"].text, "0.52")
        self.assertEqual(txts["1,0"].text, "0.48")
        self.assertEqual(txts["0,3"].text, "n/a")
        self.assertEqual(txts["3,0"].text, "0.25")

    def test_fill_and_opacity(self):
        for vmin, vmax in ((-1.0, 1.0), (-0.5, 0.5)):
            root = parse(nc.heatmap(HEAT_LABELS, HEAT, "x", vmin=vmin, vmax=vmax))
            rects, _ = self.cells(root)
            for el in root.iter(SVG_NS + "rect"):
                op = el.get("fill-opacity")
                if op is not None:
                    self.assertLessEqual(float(op), 0.6)
            self.assertEqual(rects["0,1"].get("fill"), "var(--accent)")
            self.assertEqual(rects["0,2"].get("fill"), "var(--warn)")
            self.assertEqual(rects["0,3"].get("fill"), "var(--tint)")
        root = parse(nc.heatmap(HEAT_LABELS, HEAT, "x"))
        rects, _ = self.cells(root)
        self.assertAlmostEqual(float(rects["0,1"].get("fill-opacity")), 0.6 * 0.52, places=3)
        root = parse(nc.heatmap(HEAT_LABELS, HEAT, "x", vmin=-0.5, vmax=0.5))
        rects, _ = self.cells(root)
        self.assertAlmostEqual(float(rects["1,3"].get("fill-opacity")), 0.6, places=3)

    def test_scale_and_groups(self):
        root = parse(nc.heatmap(HEAT_LABELS, HEAT, "x", groups=["g1", "g1", "g2", "g2"]))
        txt = all_text(root)
        self.assertIn(MINUS + "1.00", txt)
        self.assertIn("1.00", txt)
        self.assertIn("g1", txt)
        self.assertIn("g2", txt)
        thick = [el for el in root.iter(SVG_NS + "line") if el.get("stroke-width") == "2"]
        self.assertEqual(len(thick), 2)
        txt = all_text(parse(nc.heatmap(HEAT_LABELS, HEAT, "x", vmin=-0.5, vmax=0.5)))
        self.assertIn(MINUS + "0.50", txt)
        self.assertIn("0.50", txt)

    def test_twenty_labels_not_cut(self):
        labels = "SPY QQQ IWM ACWI EEM Tech Health Util TLT HYG LQD BIL Gold Oil CMD BTC EUR JPY VIX DEF".split()
        mat = [[1.0 if i == j else ((i * 7 + j * 3) % 19 - 9) / 10.0 for j in range(20)] for i in range(20)]
        root = parse(nc.heatmap(labels, mat, "x", groups=["a"] * 8 + ["b"] * 12))
        cols = [t for t in texts(root) if t.get("data-role") == "col-label"]
        self.assertEqual([t.text for t in cols], labels)
        self.assertFalse(any(t.text.endswith("\u2026") for t in texts(root)))
        rects, txts = self.cells(root)
        self.assertEqual((len(rects), len(txts)), (400, 380))
        _, _, w, h = viewbox(root)
        boxes = [box(t) for t in cols]
        for b in boxes:
            self.assertTrue(0 <= b[0] and b[2] <= w and 0 <= b[1] and b[3] <= h, b)
        top_cells = min(float(r.get("y")) for r in rects.values())
        self.assertLessEqual(max(b[3] for b in boxes), top_cells)
        groups = [t for t in texts(root) if t.text in ("a", "b")]
        for g in groups:   # group names sit above the rotated column labels
            self.assertLessEqual(box(g)[3], min(b[1] for b in boxes) + 1)
        for i in range(len(boxes) - 1):   # neighbouring rotated labels do not collide
            self.assertLess(float(cols[i].get("x")), float(cols[i + 1].get("x")))
        # 8-character labels at n = 20 are not cut either
        eight = [f"ABCDEF{i:02d}" for i in range(20)]
        root = parse(nc.heatmap(eight, mat, "x"))
        self.assertEqual([t.text for t in texts(root) if t.get("data-role") == "col-label"], eight)

    def test_twelve_by_twelve(self):
        labels = [f"N{i}" for i in range(12)]
        mat = [[1.0 if i == j else ((i * 7 + j * 3) % 19 - 9) / 10.0 for j in range(12)] for i in range(12)]
        root = parse(nc.heatmap(labels, mat, "x"))
        rects, txts = self.cells(root)
        self.assertEqual((len(rects), len(txts)), (144, 132))
        _, _, w, h = viewbox(root)
        for t in texts(root):
            l, tp, r, b = box(t)
            self.assertTrue(0 <= l and r <= w and 0 <= tp and b <= h, t.text)


    def test_one_column_group_name_not_cut(self):
        """12b D1: a one-column group ("Crypto" in the 20 x 20 exhibit) shows its full name, using
        the free space of its neighbours, and no group name overlaps another."""
        root = parse(nc.heatmap(gallery.LABELS_20, gallery._corr(gallery.LOAD_20), "x", groups=gallery.GROUPS_20))
        names = [t for t in texts(root) if t.get("data-role") == "group-label"]
        self.assertEqual([t.text for t in names], ["Equities", "Rates and credit", "Real assets", "Crypto", "FX", "Other"])
        for a, b in zip(names, names[1:]):
            self.assertFalse(overlap(box(a), box(b)), (a.text, b.text))
        _, _, w, _ = viewbox(root)
        for t in names:
            l, _, r, _ = box(t)
            self.assertTrue(0 <= l and r <= w, t.text)
        # with no room on either side the name is still cut with an ellipsis
        labels = [f"N{i}" for i in range(20)]
        groups = [f"Long group name {i}" for i in range(20)]          # every run one column, no free space
        root = parse(nc.heatmap(labels, [[0.1] * 20 for _ in range(20)], "x", groups=groups))
        cut = [t.text for t in texts(root) if t.get("data-role") == "group-label"]
        self.assertTrue(all(c.endswith("\u2026") for c in cut), cut)


class ShareTone(unittest.TestCase):
    def test_bad_tone_replaces_accent(self):
        rows = [("A", 3, 100.0), ("B", 0, 0.0), ("C", 1, 50.0)]
        svg = nc.share_bars(rows, "x", highlight=("A", "B"), tone="bad")
        self.assertNotIn("var(--accent)", svg)
        self.assertEqual(svg.count('fill="var(--bad)"'), 4)          # A and B: bar (B zero width) and value label
        self.assertIn('class="t-mono t-bad"', svg)
        self.assertEqual(nc.share_bars(rows, "x", highlight=("A",)), nc.share_bars(rows, "x", highlight=("A",), tone="accent"))
        with self.assertRaises(ValueError):
            nc.share_bars(rows, "x", tone="green")


class NoOverlap(unittest.TestCase):
    def _check(self, svg):
        root = parse(svg)
        boxes = [(t.text, box(t)) for t in texts(root) if t.get("data-role") in ("row-label", "value")]
        self.assertTrue(boxes)
        for i in range(len(boxes)):
            for j in range(i + 1, len(boxes)):
                self.assertFalse(overlap(boxes[i][1], boxes[j][1]), (boxes[i], boxes[j]))

    def test_diverging(self):
        self._check(all_charts()[0][1])
        long_rows = [("A very long row label for a fund name " * 2, -48.25), ("b", 0.01),
                     ("S&P Aerospace & Defence", 120.5), ("x", -0.004)]
        self._check(nc.diverging_bars(long_rows, aria_label="x"))
        self._check(nc.diverging_bars([("a", -5.0), ("b", -1.0)], aria_label="x"))

    def test_share(self):
        self._check(all_charts()[2][1])
        self._check(nc.share_bars([("S&P Aerospace & Defence", 12, 100.0), ("b", 0, 0.0)], "x"))


class Tokens(unittest.TestCase):
    COLOURS = ["--paper", "--ink", "--muted", "--rule", "--tint", "--tint2", "--accent",
               "--accent-soft", "--warn", "--good", "--good-soft", "--caution", "--caution-soft", "--bad", "--bad-soft"]

    @classmethod
    def setUpClass(cls):
        with open(os.path.join(ROOT, "site_src", "static", "tokens.css"), encoding="utf-8") as f:
            cls.css = re.sub(r"/\*.*?\*/", "", f.read(), flags=re.S)

    def _block(self, start_pat):
        m = re.search(start_pat, self.css)
        self.assertIsNotNone(m, start_pat)
        depth, i = 1, m.end()
        while depth:
            depth += {"{": 1, "}": -1}.get(self.css[i], 0)
            i += 1
        return m.start(), self.css[m.end():i - 1]

    @staticmethod
    def _vars(block):
        return dict(re.findall(r"(--[\w-]+)\s*:\s*([^;]+);", block))

    def test_three_states(self):
        root_pos, root = self._block(r"(?m)^:root\s*\{")
        media_pos, media = self._block(r"@media\s*\(prefers-color-scheme:\s*dark\)\s*\{")
        theme_pos, theme = self._block(r':root\[data-theme="dark"\]\s*\{')
        self.assertLess(root_pos, media_pos)
        self.assertLess(root_pos, theme_pos)
        first_cond = min(m.start() for m in re.finditer(r"@media|\[data-theme", self.css))
        self.assertLess(root_pos, first_cond)
        inner_pos, inner = self._block(r':root:not\(\[data-theme="light"\]\)\s*\{')
        self.assertEqual(re.sub(r"\s", "", media.replace(inner, "")),
                         ':root:not([data-theme="light"]){}')
        light, dark_sys, dark_forced = self._vars(root), self._vars(inner), self._vars(theme)
        for tok in self.COLOURS + ["--font-serif", "--font-sans", "--font-mono"]:
            self.assertIn(tok, light)
        for tok in self.COLOURS:
            self.assertIn(tok, dark_sys)
            self.assertIn(tok, dark_forced)
        self.assertEqual(dark_sys, dark_forced)
        self.assertEqual(set(dark_sys), set(self.COLOURS))
        self.assertEqual(light["--paper"].strip(), "#ffffff")
        self.assertEqual(dark_sys["--accent"].strip(), "#6f95ff")
        for tok in ("--font-serif", "--font-sans", "--font-mono"):
            self.assertGreaterEqual(light[tok].count(","), 3, tok)

    def test_components_use_tokens_only(self):
        rest = self.css
        for pat in (r"(?m)^:root\s*\{", r"@media\s*\(prefers-color-scheme:\s*dark\)\s*\{",
                    r':root\[data-theme="dark"\]\s*\{'):
            pos, block = self._block(pat)
            rest = rest.replace(block, "")
        self.assertIsNone(re.search(r"#[0-9a-fA-F]{3,8}\b|rgb|hsl", rest))
        # left: only the forced-dark selector (the media block's inner selector went with its block)
        self.assertEqual(len(re.findall(r"\[data-theme", rest)), 1)
        self.assertRegex(self.css, r"body\s*\{[^}]*background:\s*var\(--paper\)")
        for cls in (".exhibit", ".label", ".measure", ".chart", ".source", ".t-muted", ".t-mono"):
            self.assertIn(cls, self.css)


class Gallery(unittest.TestCase):
    def test_refuses_docs_and_data(self):
        for p in ("docs/x.html", "data/x.html", os.path.join(ROOT, "docs", "next", "x.html")):
            with self.assertRaises(ValueError):
                gallery.check_output_path(p)

    def test_writes_page(self):
        d = tempfile.mkdtemp()
        out = os.path.join(d, "g.html")
        self.assertEqual(gallery.main(["build_kit_gallery.py", out]), 0)
        with open(out, encoding="utf-8") as f:
            page = f.read()
        self.assertIn(gallery.BANNER, page)
        self.assertEqual(page.count('<figure class="exhibit"'), 8)
        self.assertEqual(page.count("<svg "), 8)
        self.assertIn('aria-label="Correlation matrix, 20 instruments"', page)
        self.assertIn('data-mode="system"', page)
        self.assertIn("--accent-soft", page)
        self.assertEqual(gallery.build_page(), page)
        os.remove(out)
        os.rmdir(d)



class Sparkline(unittest.TestCase):
    """12d: next_charts.sparkline for the Trend 20D table cell."""
    VALS = [0.0, 0.8, -1.25, 2.4, 1.9, 3.3, 2.7, 4.12] + [3.0 + 0.1 * k for k in range(12)]

    def test_deterministic_and_parses(self):
        a = nc.sparkline(self.VALS, 96, 24, "good")
        self.assertEqual(a, nc.sparkline(list(self.VALS), 96, 24, "good"))
        root = ET.fromstring(a)
        self.assertEqual(root.tag, SVG_NS + "svg")
        self.assertEqual(root.get("role"), "img")
        self.assertEqual(root.get("viewBox"), "0 0 96 24")
        self.assertEqual(len(root.findall(SVG_NS + "polyline")), 1)
        self.assertEqual(len(root.findall(SVG_NS + "circle")), 1)            # end dot
        self.assertEqual(len(root.findall(SVG_NS + "text")), 0)
        self.assertNotRegex(a, r"#[0-9a-fA-F]{3,6}\b")
        self.assertIn('stroke="var(--good)"', a)

    def test_label_numbers_equal_data(self):
        a = nc.sparkline(self.VALS)
        label = re.search(r'aria-label="([^"]+)"', a).group(1)
        self.assertEqual(label, "Trend over 20 sessions: from 0.00% to +4.10%")
        self.assertEqual(label, f"Trend over 20 sessions: from {nc.fmt_num(self.VALS[0], 2, signed=True)}% to "
                                f"{nc.fmt_num(self.VALS[-1], 2, signed=True)}%")
        b = nc.sparkline([0.0] * 19 + [-4.125])
        self.assertIn("to " + MINUS + "4.13%", b)                           # half-up, U+2212 minus

    def test_own_vertical_scale(self):
        pts = lambda svg: [tuple(map(float, p.split(","))) for p in re.search(r'points="([^"]+)"', svg).group(1).split()]
        small = pts(nc.sparkline([0.0, 0.1] * 10))
        large = pts(nc.sparkline([0.0, 10.0] * 10))
        self.assertEqual(small, large)                                       # each line fills its own height
        ys = [y for _, y in large]
        self.assertEqual((min(ys), max(ys)), (3.0, 21.0))
        xs = [x for x, _ in large]
        self.assertEqual((xs[0], xs[-1]), (3.0, 93.0))

    def test_zero_baseline_only_when_in_range(self):
        self.assertIn('data-role="zero"', nc.sparkline(self.VALS))
        self.assertNotIn('data-role="zero"', nc.sparkline([1.0 + k for k in range(20)]))
        self.assertIn('stroke="var(--rule)"', nc.sparkline(self.VALS))

    def test_constant_series(self):
        a = nc.sparkline([0.0] * 20)
        ys = {p.split(",")[1] for p in re.search(r'points="([^"]+)"', a).group(1).split()}
        self.assertEqual(ys, {"12"})
        self.assertIn("from 0.00% to 0.00%", a)

    def test_empty_and_missing(self):
        for v in ([], None, [1.0], [0.0, NAN] + [1.0] * 18, [0.0, None, 1.0]):
            out = nc.sparkline(v)
            self.assertEqual(out, nc.SPARK_EMPTY)
            self.assertNotIn("<svg", out)
            self.assertIn('<span aria-hidden="true">\u2013</span>', out)

    def test_colour_tokens(self):
        for tone, var in (("neutral", "var(--ink)"), ("good", "var(--good)"), ("bad", "var(--bad)")):
            self.assertIn(f'stroke="{var}"', nc.sparkline(self.VALS, colour_token=tone))
        with self.assertRaises(ValueError):
            nc.sparkline(self.VALS, colour_token="#00ff00")


class FmtThousands(unittest.TestCase):
    def test_grouping(self):
        self.assertEqual(nc.fmt_num(4446, 0, thousands=True), "4,446")
        self.assertEqual(nc.fmt_num(-12345.65, 1, thousands=True), MINUS + "12,345.7")
        self.assertEqual(nc.fmt_num(999, 0, thousands=True), "999")
        self.assertEqual(nc.fmt_num(4446, 0), "4446")


if __name__ == "__main__":
    unittest.main(verbosity=2)
