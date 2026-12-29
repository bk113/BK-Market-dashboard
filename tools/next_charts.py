"""tools/next_charts.py - inline-SVG chart kit for the new site (docs/next/, decision D30).

Pure functions: no I/O, no randomness, no JavaScript, no external fonts. Same input gives the
same string. Every chart function returns one <svg> string:
  * viewBox width 860, height computed from the content;
  * role="img", aria-label from the caller, <title> (the aria label) and <desc> (a plain-text
    summary of the data);
  * colours only through CSS variables from site_src/static/tokens.css (var(--ink) etc.), never
    hex literals; every shape carries an explicit fill or stroke;
  * text carries the classes t-muted / t-mono (and t-accent for the highlighted datum) and an
    explicit fill; every text box (estimated at 0.6 x font size per character) lies inside the
    viewBox.

Rules shared by every chart: one accent colour (var(--accent)), used only for the highlighted
datum or datums (the number the exhibit title quotes); everything else ink or grey. No
interpretation words. Titles are not generated here: the caller passes them to exhibit_html().
None / NaN / inf data points are skipped from the marks and labelled "n/a". Empty input returns a
valid SVG with the single text "No data for this exhibit".

fmt_num() is THE rounding rule for the whole new site: Decimal(str(x)) with ROUND_HALF_UP, U+2212
for the minus sign, no sign on a value that rounds to zero, "n/a" for None/NaN/inf. Displayed
numbers anywhere in the new site go through it (not format() or round()).
"""
from __future__ import annotations

import datetime as _dt
import html
import math
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

W = 860                 # viewBox width of every chart
PAD = 4                 # minimum distance of any text from the viewBox edge
FS = 12                 # row labels and value labels
FS_SMALL = 11           # axis ticks, zone / group / threshold names, notes
CHAR_W = 0.6            # text width estimate: 0.6 x font size per character
ROW_H = 26
BAR_H = 14
GROUP_H = 24
AXIS_H = 26
GAP = 6                 # space between a mark and its value label
MAX_LABEL_W = 300       # row-label column cap (longer labels are cut with an ellipsis)
ROT_LABEL_MAX_W = 130   # rotated heatmap column labels are cut beyond this width
_SIN45 = math.sqrt(0.5)
MINUS = "\u2212"
NA = "n/a"
EMPTY_TEXT = "No data for this exhibit"
MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")

INK, MUTED, RULE, TINT, TINT2 = "var(--ink)", "var(--muted)", "var(--rule)", "var(--tint)", "var(--tint2)"
PAPER, ACCENT, WARN = "var(--paper)", "var(--accent)", "var(--warn)"
# highlight colours a chart may take instead of the accent (semantic tokens, tokens.css)
TONES = {"accent": (ACCENT, "t-accent"), "bad": ("var(--bad)", "t-bad")}


# --------------------------------------------------------------------------------------------
# Numbers
# --------------------------------------------------------------------------------------------

def fmt_num(x, dp, signed=False, thousands=False):
    """Round x to dp decimals with ROUND_HALF_UP on Decimal(str(x)) and return the display text.

    13.85 -> "13.9" (dp 1), "13.85" (dp 2); 0.125 -> "0.13" (dp 2); -1.5 -> "\u22121.5";
    a value that rounds to zero shows no sign ("0.00"); signed=True prefixes "+" on positives.
    None, NaN, +/-inf and non-numbers return "n/a". thousands=True groups the integer part with
    commas (4446 -> "4,446").
    """
    if x is None or isinstance(x, bool):
        return NA
    dp = int(dp)
    if dp < 0:
        raise ValueError("dp must be >= 0")
    try:
        if isinstance(x, Decimal):
            d = x
        elif isinstance(x, int):
            d = Decimal(x)
        else:
            f = float(x)
            if not math.isfinite(f):
                return NA
            d = Decimal(str(f))
        if not d.is_finite():
            return NA
        q = d.quantize(Decimal(1).scaleb(-dp), rounding=ROUND_HALF_UP)
    except (TypeError, ValueError, InvalidOperation):
        return NA
    if q.is_zero():
        return f"{abs(q):f}"
    body = f"{abs(q):,f}" if thousands else f"{abs(q):f}"
    if q < 0:
        return MINUS + body
    return ("+" + body) if signed else body


def _num(x):
    """float(x) or None for None / NaN / inf / non-numeric."""
    if x is None or isinstance(x, bool):
        return None
    try:
        f = float(x)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def _c(v):
    """SVG coordinate text (geometry, not a displayed number)."""
    s = "%.2f" % v
    s = s.rstrip("0").rstrip(".")
    return "0" if s in ("-0", "") else s


def _dec_step(span, target):
    """A 1 / 2 / 2.5 / 5 x 10^k step (Decimal) giving about `target` intervals over span."""
    raw = span / target
    k = math.floor(math.log10(raw))
    for m in ("1", "2", "2.5", "5", "10"):
        step = Decimal(m).scaleb(k)
        if float(step) >= raw * (1 - 1e-12):
            return step
    return Decimal(10).scaleb(k)


def _dp_of(d):
    """Decimals needed to print Decimal d exactly."""
    exp = d.normalize().as_tuple().exponent
    return max(0, -exp)


def _linear_ticks(lo, hi, target=5):
    """Ticks (Decimal) at a nice step that lie inside [lo, hi]; and the decimals to print them."""
    if not hi > lo:
        return [], 0
    step = _dec_step(hi - lo, target)
    fs = float(step)
    k0 = math.ceil(lo / fs - 1e-9)
    k1 = math.floor(hi / fs + 1e-9)
    ticks = [Decimal(k) * step for k in range(k0, k1 + 1)]
    return ticks, _dp_of(step)


# --------------------------------------------------------------------------------------------
# SVG building blocks
# --------------------------------------------------------------------------------------------

def _e(s):
    return html.escape(str(s), quote=True)


def _tw(s, size):
    return CHAR_W * size * len(s)


def _fit(s, max_w, size):
    """Cut s with an ellipsis so its estimated width fits max_w."""
    s = str(s)
    if _tw(s, size) <= max_w:
        return s
    n = max(1, int(max_w / (CHAR_W * size)) - 1)
    return s[:n] + "\u2026"


def _text(x, y, s, *, size=FS, cls="", anchor="start", fill=INK, role=None, extra=""):
    """One <text>, shifted horizontally if needed so its estimated box stays in the viewBox."""
    s = str(s)
    w = _tw(s, size)
    if anchor == "start":
        x = min(max(x, PAD), W - PAD - w)
    elif anchor == "end":
        x = max(min(x, W - PAD), PAD + w)
    else:
        x = min(max(x, PAD + w / 2), W - PAD - w / 2)
    attrs = [f'x="{_c(x)}"', f'y="{_c(y)}"', f'font-size="{size}"', f'fill="{fill}"']
    if anchor != "start":
        attrs.append(f'text-anchor="{anchor}"')
    if cls:
        attrs.append(f'class="{cls}"')
    if role:
        attrs.append(f'data-role="{role}"')
    if extra:
        attrs.append(extra)
    return f"<text {' '.join(attrs)}>{_e(s)}</text>"


def _rect(x, y, w, h, fill, extra=""):
    return (f'<rect x="{_c(x)}" y="{_c(y)}" width="{_c(max(w, 0))}" height="{_c(max(h, 0))}" '
            f'fill="{fill}"{(" " + extra) if extra else ""}/>')


def _line(x1, y1, x2, y2, stroke, width=1, extra=""):
    return (f'<line x1="{_c(x1)}" y1="{_c(y1)}" x2="{_c(x2)}" y2="{_c(y2)}" stroke="{stroke}" '
            f'stroke-width="{_c(width)}"{(" " + extra) if extra else ""}/>')


def _circle(cx, cy, r, fill, stroke=None, width=1.5):
    s = f' stroke="{stroke}" stroke-width="{_c(width)}"' if stroke else ""
    return f'<circle cx="{_c(cx)}" cy="{_c(cy)}" r="{_c(r)}" fill="{fill}"{s}/>'


HALO = f'stroke="{PAPER}" stroke-width="3" paint-order="stroke"'


def _svg(height, aria_label, desc, body):
    h = int(math.ceil(height))
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {h}" role="img" '
            f'aria-label="{_e(aria_label)}" class="kit-chart">'
            f'<title>{_e(aria_label)}</title><desc>{_e(desc)}</desc>{"".join(body)}</svg>')


def _empty(aria_label):
    body = [_text(W / 2, 34, EMPTY_TEXT, size=FS, cls="t-muted", anchor="middle", fill=MUTED)]
    return _svg(56, aria_label, EMPTY_TEXT, body)


def _label_col(labels, size=FS):
    """Width of the row-label column and the (possibly cut) label texts."""
    cut = [_fit(lab, MAX_LABEL_W, size) for lab in labels]
    return max([_tw(s, size) for s in cut] + [0.0]), cut


def _x_axis(ticks, tdp, sx, y_top, y_bot, *, unit="", signed=False, skip_zero=False):
    """Vertical gridlines at ticks and their labels under the plot."""
    out = []
    for t in ticks:
        x = sx(float(t))
        if not (skip_zero and t == 0):
            out.append(_line(x, y_top, x, y_bot, RULE, 1))
        out.append(_text(x, y_bot + 16, fmt_num(t, tdp, signed=signed and t != 0) + unit,
                         size=FS_SMALL, cls="t-mono t-muted", anchor="middle", fill=MUTED))
    return out


def _hl_set(highlight):
    if isinstance(highlight, str):
        return {highlight}
    return set(highlight or ())


# --------------------------------------------------------------------------------------------
# Charts
# --------------------------------------------------------------------------------------------

def diverging_bars(rows, group_labels=None, highlight=(), *, aria_label, unit="%", dp=2):
    """Horizontal bars left / right of a zero line.

    rows: [(label, value), ...]. group_labels: optional sequence parallel to rows with a group
    name per row; a group heading is drawn where the name changes. highlight: labels whose bar
    and value label take the accent. Value labels are signed, with `unit`. The axis range comes
    from the data, padded so value labels never reach the row labels; gridlines only at ticks
    inside the data range; the zero line is drawn stronger than the gridlines.
    """
    rows = list(rows or [])
    if not rows:
        return _empty(aria_label)
    if group_labels is not None:
        group_labels = list(group_labels)
        if len(group_labels) != len(rows):
            raise ValueError("group_labels must have one entry per row")
    hl = _hl_set(highlight)
    labels = [str(r[0]) for r in rows]
    vals = [_num(r[1]) for r in rows]
    texts = [NA if v is None else fmt_num(v, dp, signed=True) + unit for v in vals]

    lab_w, cut = _label_col(labels)
    x0 = PAD + lab_w + 12
    x1 = W - PAD
    neg_w = max([_tw(t, FS) for t, v in zip(texts, vals) if v is not None and v < 0] + [0.0])
    pos_w = max([_tw(t, FS) for t, v in zip(texts, vals) if v is None or v >= 0] + [0.0])
    lp = neg_w + GAP + 2 if neg_w else 0.0
    rp = pos_w + GAP + 2 if pos_w else 0.0
    present = [v for v in vals if v is not None]
    lo, hi = min(present + [0.0]), max(present + [0.0])
    if hi == lo:
        hi = lo + 1.0
    a, b = x0 + lp, x1 - rp

    def sx(v):
        return a + (v - lo) / (hi - lo) * (b - a)

    # vertical layout
    y = 8.0
    placed, heads = [], []
    prev = object()
    for i in range(len(rows)):
        if group_labels is not None and group_labels[i] != prev:
            prev = group_labels[i]
            heads.append((y + GROUP_H - 8, str(prev)))
            y += GROUP_H
        placed.append(y + ROW_H / 2)
        y += ROW_H
    plot_top, plot_bot = 8.0, y
    height = y + AXIS_H

    ticks, tdp = _linear_ticks(lo, hi)
    body = _x_axis(ticks, tdp, sx, plot_top, plot_bot, unit=unit, signed=True, skip_zero=True)
    body.append(_line(sx(0.0), plot_top, sx(0.0), plot_bot, INK, 1.5))
    for hy, name in heads:
        body.append(_text(PAD, hy, _fit(name, W - 2 * PAD, FS_SMALL), size=FS_SMALL,
                          cls="t-muted", fill=MUTED, extra='font-weight="600"'))
    for i, cy in enumerate(placed):
        v, is_hl = vals[i], labels[i] in hl
        body.append(_text(PAD + lab_w, cy + 4, cut[i], anchor="end", role="row-label"))
        if v is None:
            body.append(_text(sx(0.0) + GAP, cy + 4, NA, cls="t-mono t-muted", fill=MUTED,
                              role="value"))
            continue
        xa, xb = sorted((sx(0.0), sx(v)))
        body.append(_rect(xa, cy - BAR_H / 2, xb - xa, BAR_H, ACCENT if is_hl else MUTED))
        cls, fill = ("t-mono t-accent", ACCENT) if is_hl else ("t-mono", INK)
        if v < 0:
            body.append(_text(xa - GAP, cy + 4, texts[i], cls=cls, fill=fill, anchor="end",
                              role="value"))
        else:
            body.append(_text(xb + GAP, cy + 4, texts[i], cls=cls, fill=fill, role="value"))
    desc = "; ".join(f"{lab}: {t}" for lab, t in zip(labels, texts))
    return _svg(height, aria_label, desc, body)


def dumbbell_log(rows, aria_label, dp=1, *, highlight=()):
    """Two dots per row (now, one month earlier) joined by a connector, on a log scale.

    rows: [(label, now, before), ...]; values must be > 0 (others show "n/a"). Ticks at 1 / 2 / 5
    x 10^k inside the range (1..9 x 10^k when the range is narrow). Direct value labels beside each
    dot; no legend: "now" and "one month earlier" are named once, above the first complete row.
    highlight: labels whose "now" dot and label take the accent.
    """
    rows = list(rows or [])
    if not rows:
        return _empty(aria_label)
    hl = _hl_set(highlight)
    labels = [str(r[0]) for r in rows]

    def pos(x):
        v = _num(x)
        return v if v is not None and v > 0 else None

    nows = [pos(r[1]) for r in rows]
    befs = [pos(r[2]) for r in rows]
    present = [v for v in nows + befs if v is not None]

    # which value label goes left / right of its row
    sides = []
    for n, b in zip(nows, befs):
        tn = NA if n is None else fmt_num(n, dp)
        tb = NA if b is None else fmt_num(b, dp)
        if n is not None and b is not None:
            sides.append(("before", tb, "now", tn) if n >= b else ("now", tn, "before", tb))
        elif n is not None:
            sides.append(("na", NA, "now", tn))
        elif b is not None:
            sides.append(("na", NA, "before", tb))
        else:
            sides.append((None, "", None, NA))
    lp = max([_tw(s[1], FS) for s in sides] + [0.0]) + GAP + 4
    rp = max([_tw(s[3], FS) for s in sides] + [0.0]) + GAP + 4

    lab_w, cut = _label_col(labels)
    x0 = PAD + lab_w + 12
    a, b_ = x0 + lp, W - PAD - rp
    if present:
        llo, lhi = math.log10(min(present)), math.log10(max(present))
    else:
        llo, lhi = 0.0, 1.0
    padl = 0.04 * (lhi - llo) if lhi > llo else 0.15
    dlo, dhi = llo - padl, lhi + padl

    def sx(v):
        return a + (math.log10(v) - dlo) / (dhi - dlo) * (b_ - a)

    vlo, vhi = 10 ** dlo, 10 ** dhi
    ticks = []
    for mults in (("1", "2", "5"), tuple(str(m) for m in range(1, 10))):
        ticks = [Decimal(m).scaleb(k) for k in range(math.floor(dlo) - 1, math.ceil(dhi) + 2)
                 for m in mults]
        ticks = sorted(t for t in ticks if vlo <= float(t) <= vhi)
        if len(ticks) >= 2:
            break

    key_h = 22
    top = 8.0 + key_h
    centers = [top + ROW_H * i + ROW_H / 2 for i in range(len(rows))]
    plot_bot = top + ROW_H * len(rows)
    height = plot_bot + AXIS_H

    body = []
    for t in ticks:
        x = sx(float(t))
        body.append(_line(x, top, x, plot_bot, RULE, 1))
        body.append(_text(x, plot_bot + 16, fmt_num(t, _dp_of(t)), size=FS_SMALL,
                          cls="t-mono t-muted", anchor="middle", fill=MUTED))
    order = sorted(range(len(rows)), key=lambda i: (nows[i] is None or befs[i] is None, i))
    for i in order[:1]:
        n, b = nows[i], befs[i]
        if n is not None and b is not None:
            if n >= b:
                body.append(_text(sx(n) - 4, 8 + 13, "now", size=FS_SMALL, cls="t-muted", fill=MUTED))
                body.append(_text(sx(b) + 4, 8 + 13, "one month earlier", size=FS_SMALL,
                                  cls="t-muted", fill=MUTED, anchor="end"))
            else:
                body.append(_text(sx(b) - 4, 8 + 13, "one month earlier", size=FS_SMALL,
                                  cls="t-muted", fill=MUTED))
                body.append(_text(sx(n) + 4, 8 + 13, "now", size=FS_SMALL, cls="t-muted",
                                  fill=MUTED, anchor="end"))
        elif n is not None or b is not None:
            v, name = (n, "now") if n is not None else (b, "one month earlier")
            body.append(_text(sx(v), 8 + 13, name, size=FS_SMALL, cls="t-muted", fill=MUTED,
                              anchor="middle"))
    for i, cy in enumerate(centers):
        n, b = nows[i], befs[i]
        is_hl = labels[i] in hl
        body.append(_text(PAD + lab_w, cy + 4, cut[i], anchor="end", role="row-label"))
        if n is not None and b is not None:
            body.append(_line(sx(min(n, b)), cy, sx(max(n, b)), cy, MUTED, 1.5))
        if b is not None:
            body.append(_circle(sx(b), cy, 4.5, PAPER, MUTED, 1.5))
        if n is not None:
            body.append(_circle(sx(n), cy, 5, ACCENT if is_hl else INK))
        lside, ltext, rside, rtext = sides[i]
        style = {"now": (("t-mono t-accent", ACCENT) if is_hl else ("t-mono", INK)),
                 "before": ("t-mono t-muted", MUTED), None: ("t-mono t-muted", MUTED)}
        if lside is not None:
            side = rside if lside == "na" else lside
            xv = sx(n if side == "now" else b)
            cls, fill = style[None if lside == "na" else lside]
            body.append(_text(xv - GAP - 2, cy + 4, ltext, cls=cls, fill=fill, anchor="end",
                              role="value"))
        if rside is None:
            body.append(_text(a, cy + 4, NA, cls="t-mono t-muted", fill=MUTED, role="value"))
        else:
            xv = sx(n if rside == "now" else b)
            cls, fill = style[rside]
            body.append(_text(xv + GAP + 2, cy + 4, rtext, cls=cls, fill=fill, role="value"))
    desc = "; ".join(
        f"{lab}: now {NA if n is None else fmt_num(n, dp)}, one month earlier "
        f"{NA if b is None else fmt_num(b, dp)}" for lab, n, b in zip(labels, nows, befs))
    return _svg(height, aria_label, desc + " (log scale)", body)


def share_bars(rows, aria_label, dp=0, *, highlight=(), tone="accent"):
    """Horizontal bars on a fixed 0..100 scale with a "75% (4)"-style label (count in brackets).

    rows: [(label, count_in_class, share_pct), ...]. highlight: labels whose bar and value label
    take the highlight colour: the accent, or tone="bad" (var(--bad)) when the share counts
    RED / AMBER signals; the chart then has no accent at all.
    """
    rows = list(rows or [])
    if not rows:
        return _empty(aria_label)
    if tone not in TONES:
        raise ValueError(f"tone must be one of {sorted(TONES)}")
    hl_fill, hl_cls = TONES[tone]
    hl = _hl_set(highlight)
    labels = [str(r[0]) for r in rows]
    counts = [_num(r[1]) for r in rows]
    shares = [_num(r[2]) for r in rows]
    texts = []
    for c, s in zip(counts, shares):
        if s is None:
            texts.append(NA)
        else:
            texts.append(f"{fmt_num(s, dp)}% ({NA if c is None else fmt_num(c, 0)})")
    lab_w, cut = _label_col(labels)
    x0 = PAD + lab_w + 12
    rp = max([_tw(t, FS) for t in texts] + [0.0]) + GAP + 4
    x1 = W - PAD - rp

    def sx(v):
        return x0 + min(max(v, 0.0), 100.0) / 100.0 * (x1 - x0)

    top = 8.0
    centers = [top + ROW_H * i + ROW_H / 2 for i in range(len(rows))]
    plot_bot = top + ROW_H * len(rows)
    body = []
    for cy in centers:
        body.append(_rect(x0, cy - BAR_H / 2, x1 - x0, BAR_H, TINT))
    ticks = [Decimal(t) for t in (0, 25, 50, 75, 100)]
    body += _x_axis(ticks, 0, sx, top, plot_bot, unit="%")
    for i, cy in enumerate(centers):
        is_hl = labels[i] in hl
        body.append(_text(PAD + lab_w, cy + 4, cut[i], anchor="end", role="row-label"))
        s = shares[i]
        if s is None:
            body.append(_text(x0 + GAP, cy + 4, NA, cls="t-mono t-muted", fill=MUTED, role="value"))
            continue
        body.append(_rect(x0, cy - BAR_H / 2, sx(s) - x0, BAR_H, hl_fill if is_hl else MUTED))
        cls, fill = (f"t-mono {hl_cls}", hl_fill) if is_hl else ("t-mono", INK)
        body.append(_text(sx(s) + GAP, cy + 4, texts[i], cls=cls, fill=fill, role="value"))
    desc = "; ".join(f"{lab}: {t}" for lab, t in zip(labels, texts)) + " (scale 0 to 100%)"
    return _svg(plot_bot + AXIS_H, aria_label, desc, body)


def component_bars(rows, zones, aria_label, dp=1, *, highlight=()):
    """Horizontal bars on a 0..100 scale over named zone bands.

    rows: [(label, value 0..100), ...]; zones: [(lo, hi, name), ...] drawn as light bands across
    the plot with their names above it. highlight: labels whose bar and value label take the accent.
    """
    rows = list(rows or [])
    if not rows:
        return _empty(aria_label)
    hl = _hl_set(highlight)
    labels = [str(r[0]) for r in rows]
    vals = [_num(r[1]) for r in rows]
    texts = [NA if v is None else fmt_num(v, dp) for v in vals]
    zones = [(float(lo), float(hi), str(name)) for lo, hi, name in (zones or [])]
    lab_w, cut = _label_col(labels)
    x0 = PAD + lab_w + 12
    rp = max([_tw(t, FS) for t in texts] + [0.0]) + GAP + 4
    x1 = W - PAD - rp

    def sx(v):
        return x0 + min(max(v, 0.0), 100.0) / 100.0 * (x1 - x0)

    zone_h = 20.0 if zones else 0.0
    top = 8.0 + zone_h
    centers = [top + ROW_H * i + ROW_H / 2 for i in range(len(rows))]
    plot_bot = top + ROW_H * len(rows)
    body = []
    for k, (lo, hi, name) in enumerate(zones):
        za, zb = sx(min(lo, hi)), sx(max(lo, hi))
        body.append(_rect(za, 8.0, zb - za, plot_bot - 8.0, TINT if k % 2 == 0 else TINT2))
        body.append(_text((za + zb) / 2, 8 + 13, _fit(name, max(zb - za - 4, 8), FS_SMALL),
                          size=FS_SMALL, cls="t-muted", fill=MUTED, anchor="middle"))
    ticks = [Decimal(t) for t in (0, 25, 50, 75, 100)]
    body += _x_axis(ticks, 0, sx, top, plot_bot)
    for i, cy in enumerate(centers):
        is_hl = labels[i] in hl
        body.append(_text(PAD + lab_w, cy + 4, cut[i], anchor="end", role="row-label"))
        v = vals[i]
        if v is None:
            body.append(_text(x0 + GAP, cy + 4, NA, cls="t-mono t-muted", fill=MUTED, role="value"))
            continue
        body.append(_rect(x0, cy - 6, sx(v) - x0, 12, ACCENT if is_hl else INK))
        cls, fill = ("t-mono t-accent", ACCENT) if is_hl else ("t-mono", INK)
        body.append(_text(sx(v) + GAP, cy + 4, texts[i], cls=cls, fill=fill, role="value"))
    zdesc = ", ".join(f"{name} {fmt_num(lo, 0)} to {fmt_num(hi, 0)}" for lo, hi, name in zones)
    desc = "; ".join(f"{lab}: {t}" for lab, t in zip(labels, texts))
    if zdesc:
        desc += f" (zones: {zdesc})"
    return _svg(plot_bot + AXIS_H, aria_label, desc, body)


def _as_date(d):
    if isinstance(d, _dt.datetime):
        return d.date()
    if isinstance(d, _dt.date):
        return d
    return _dt.date.fromisoformat(str(d)[:10])


def trend_line(dates, values, thresholds, aria_label, dp=1, highlight_last=True):
    """A line over time with named dashed threshold lines.

    dates: dates / datetimes / "YYYY-MM-DD" strings (points are spaced by index, i.e. by
    observation); values: numbers or None (gaps break the line). thresholds: [(value, name), ...].
    x ticks at year-month boundaries present in the data (thinned to at most 8). The last valid
    point and its label take the accent when highlight_last; the min and max points are marked and
    labelled. Raises ValueError when dates and values differ in length.
    """
    dates = list(dates or [])
    values = list(values or [])
    if len(dates) != len(values):
        raise ValueError(f"dates ({len(dates)}) and values ({len(values)}) differ in length")
    vals = [_num(v) for v in values]
    valid = [i for i, v in enumerate(vals) if v is not None]
    if not dates or not valid:
        return _empty(aria_label)
    ds = [_as_date(d) for d in dates]
    thr = [(_num(v), str(name)) for v, name in (thresholds or [])]
    thr = [(v, name) for v, name in thr if v is not None]
    n = len(vals)
    last = valid[-1]
    i_max = max(valid, key=lambda i: (vals[i], -i))
    i_min = min(valid, key=lambda i: (vals[i], i))

    span_vals = [vals[i] for i in valid] + [v for v, _ in thr]
    lo, hi = min(span_vals), max(span_vals)
    if hi == lo:
        lo, hi = lo - 1.0, hi + 1.0
    pad = 0.12 * (hi - lo)
    lo, hi = lo - pad, hi + pad
    ticks, tdp = _linear_ticks(lo, hi)
    tick_txt = [fmt_num(t, tdp) for t in ticks]
    ylw = max([_tw(t, FS_SMALL) for t in tick_txt] + [0.0])
    x0 = PAD + ylw + 8
    last_txt = fmt_num(vals[last], dp)
    thr_txt = [f"{name} {fmt_num(v, dp)}" for v, name in thr]
    # right margin (outside the plot) holds the last-point label and the threshold names
    x1 = W - PAD - (max([_tw(last_txt, FS)] + [_tw(t, FS_SMALL) for t in thr_txt]) + 14)
    top, ph = 18.0, 220.0
    bot = top + ph

    def sx(i):
        return (x0 + x1) / 2 if n == 1 else x0 + i / (n - 1) * (x1 - x0)

    def sy(v):
        return bot - (v - lo) / (hi - lo) * ph

    body = []
    for t, txt in zip(ticks, tick_txt):
        y = sy(float(t))
        body.append(_line(x0, y, x1, y, RULE, 1))
        body.append(_text(x0 - 6, y + 4, txt, size=FS_SMALL, cls="t-mono t-muted", fill=MUTED,
                          anchor="end"))
    body.append(_line(x0, bot, x1, bot, MUTED, 1))
    # month ticks
    bounds = [i for i in range(1, n) if (ds[i].year, ds[i].month) != (ds[i - 1].year, ds[i - 1].month)]
    step = next((k for k in (1, 2, 3, 4, 6, 12, 24)
                 if len([i for i in bounds if (ds[i].year * 12 + ds[i].month - 1) % k == 0]) <= 8), 24)
    last_x = -1e9
    for i in bounds:
        if (ds[i].year * 12 + ds[i].month - 1) % step:
            continue
        x = sx(i)
        if x - last_x < 60:
            continue
        last_x = x
        body.append(_line(x, bot, x, bot + 4, MUTED, 1))
        body.append(_text(x, bot + 17, f"{MONTHS[ds[i].month - 1]} {ds[i].year}", size=FS_SMALL,
                          cls="t-muted", fill=MUTED, anchor="middle"))
    # threshold lines end at the plot edge; names sit in the right margin, moved vertically so
    # they keep 16 px from the last-point label and 14 px from each other
    y_last = sy(vals[last])
    placed = []
    for (v, _), t in sorted(zip(thr, thr_txt), key=lambda p: sy(p[0][0])):
        y = sy(v)
        body.append(_line(x0, y, x1, y, MUTED, 1, 'stroke-dasharray="4 3"'))
        ly = y
        if abs(ly - y_last) < 16:
            ly = y_last - 16 if ly <= y_last else y_last + 16
        for py in placed:
            if abs(ly - py) < 14:
                ly = py + 14
                if abs(ly - y_last) < 16:
                    ly = y_last + 16
        placed.append(ly)
        body.append(_text(x1 + 8, ly + 4, t, size=FS_SMALL, cls="t-muted", fill=MUTED,
                          role="threshold"))
    # line segments (gaps break the line)
    segs, cur = [], []
    for i in range(n):
        if vals[i] is None:
            if cur:
                segs.append(cur)
            cur = []
        else:
            cur.append(i)
    if cur:
        segs.append(cur)
    for seg in segs:
        if len(seg) == 1:
            i = seg[0]
            body.append(_circle(sx(i), sy(vals[i]), 2, INK))
            continue
        d = " ".join(("M" if k == 0 else "L") + f"{_c(sx(i))} {_c(sy(vals[i]))}"
                     for k, i in enumerate(seg))
        body.append(f'<path d="{d}" fill="none" stroke="{INK}" stroke-width="1.75" '
                    f'stroke-linejoin="round"/>')
    # min / max
    for i, above in ((i_max, True), (i_min, False)):
        if i == last or (not above and i == i_max):
            continue
        x, y = sx(i), sy(vals[i])
        body.append(_circle(x, y, 3, PAPER, INK, 1.5))
        body.append(_text(x, y - 8 if above else y + 16, fmt_num(vals[i], dp), cls="t-mono",
                          anchor="middle", role="value", extra=HALO))
    # last point
    acc = highlight_last
    x, y = sx(last), sy(vals[last])
    body.append(_circle(x, y, 4, ACCENT if acc else INK))
    body.append(_text(x + 8, y + 4, last_txt, cls="t-mono t-accent" if acc else "t-mono",
                      fill=ACCENT if acc else INK, role="value", extra=HALO))
    desc = (f"{len(valid)} of {n} points from {ds[0].isoformat()} to {ds[-1].isoformat()}; "
            f"last {last_txt} on {ds[last].isoformat()}; "
            f"max {fmt_num(vals[i_max], dp)} on {ds[i_max].isoformat()}; "
            f"min {fmt_num(vals[i_min], dp)} on {ds[i_min].isoformat()}")
    if thr:
        desc += "; thresholds: " + ", ".join(f"{name} {fmt_num(v, dp)}" for v, name in thr)
    return _svg(bot + AXIS_H + 4, aria_label, desc, body)


def heatmap(labels, matrix, aria_label, groups=None, vmin=-1.0, vmax=1.0, dp=2):
    """Square n x n matrix with the value printed in every off-diagonal cell.

    This is the only chart where accent and warn encode a scale: positive cells are filled with
    var(--accent), negative cells with var(--warn), fill-opacity = 0.6 x min(1, |value| / max(|vmin|,
    |vmax|)), so the opacity never exceeds 0.6 and the ink text stays readable in both themes. The
    diagonal is a neutral tint without a number; None / NaN cells show "n/a". The input is drawn
    as given (no symmetrising). groups: optional sequence parallel to labels with a group name per
    label (consecutive runs); boundaries are drawn as thicker rules and the names above the
    columns. A small scale bar with its end values sits below the matrix. vmin / vmax are
    parameters so the same function draws a change matrix (e.g. -0.5 to +0.5).
    """
    labels = [str(x) for x in (labels or [])]
    n = len(labels)
    if n == 0:
        return _empty(aria_label)
    matrix = [list(r) for r in (matrix or [])]
    if len(matrix) != n or any(len(r) != n for r in matrix):
        raise ValueError("matrix must be n x n with n = len(labels)")
    if groups is not None:
        groups = [str(g) for g in groups]
        if len(groups) != n:
            raise ValueError("groups must have one entry per label")
    m = max(abs(float(vmin)), abs(float(vmax))) or 1.0

    def opacity(v):
        return 0.6 * min(1.0, abs(v) / m)

    lab_w, cut = _label_col(labels, FS_SMALL)
    lab_w = min(lab_w, 200.0)
    cut = [_fit(s, lab_w, FS_SMALL) for s in cut]
    x0 = PAD + lab_w + 8
    cell = min((W - PAD - x0) / n, 72.0)
    group_h = 18.0 if groups else 0.0
    head_h = 18.0
    # column labels: horizontal when every label fits its cell, else all rotated -45 degrees
    # (cut only beyond ROT_LABEL_MAX_W); the cell shrinks so the last rotated label stays inside
    rotate = any(_tw(lab, FS_SMALL) > cell - 4 for lab in labels)
    if rotate:
        cols = [_fit(lab, ROT_LABEL_MAX_W, FS_SMALL) for lab in labels]
        diag = max(_tw(c, FS_SMALL) for c in cols) * _SIN45
        cell = min(cell, (W - PAD - x0 - diag - 4) / (n - 0.5))
        head_h = diag + FS_SMALL * _SIN45 + 10
    else:
        cols = [_fit(lab, cell - 4, FS_SMALL) for lab in labels]
    y0 = 6.0 + group_h + head_h
    vals = [[_num(v) for v in row] for row in matrix]
    txt = [[NA if v is None else fmt_num(v, dp) for v in row] for row in vals]
    maxch = max([len(t) for i, row in enumerate(txt) for j, t in enumerate(row) if i != j] + [1])
    cfs = max(6.0, min(11.0, (cell - 4) / (CHAR_W * maxch)))
    cfs = float(int(cfs * 2)) / 2

    body = []
    if groups:
        runs, start = [], 0
        for j in range(1, n + 1):
            if j == n or groups[j] != groups[start]:
                runs.append((start, j, groups[start]))
                start = j
        # a name wider than its run (a one-column group) may use the free half of each
        # neighbour's run, the same on both sides because the name is centred; only beyond that
        # is it cut
        widths = [(b - a) * cell for a, b, _ in runs]
        free = [max(w - 4 - _tw(name, FS_SMALL), 0.0) / 2 for w, (_, _, name) in zip(widths, runs)]
        for k, (a, b, name) in enumerate(runs):
            xa, xb = x0 + a * cell, x0 + b * cell
            room = widths[k] - 4
            if _tw(name, FS_SMALL) > room:
                left = free[k - 1] if k > 0 else xa - x0
                right = free[k + 1] if k + 1 < len(runs) else W - PAD - xb
                room += 2 * min(left, right)
            body.append(_text((xa + xb) / 2, 6 + 12, _fit(name, max(room, 8), FS_SMALL),
                              size=FS_SMALL, cls="t-muted", fill=MUTED, anchor="middle",
                              extra='font-weight="600" data-role="group-label"'))
    for j in range(n):
        cx = x0 + j * cell + cell / 2
        if rotate:
            ax, ay = cx - 3, y0 - 6
            body.append(f'<text x="{_c(ax)}" y="{_c(ay)}" font-size="{FS_SMALL}" fill="{MUTED}" '
                        f'class="t-muted" data-role="col-label" '
                        f'transform="rotate(-45 {_c(ax)} {_c(ay)})">{_e(cols[j])}</text>')
        else:
            body.append(_text(cx, y0 - 6, cols[j], size=FS_SMALL, cls="t-muted", fill=MUTED,
                              anchor="middle", role="col-label"))
    for i in range(n):
        cy = y0 + i * cell
        body.append(_text(PAD + lab_w, cy + cell / 2 + 4, cut[i], size=FS_SMALL, anchor="end",
                          role="row-label"))
        for j in range(n):
            cx = x0 + j * cell
            tag = f'data-cell="{i},{j}"'
            border = f'stroke="{PAPER}" stroke-width="1" {tag}'
            v = vals[i][j]
            if i == j:
                body.append(_rect(cx, cy, cell, cell, TINT2, border))
                continue
            if v is None:
                body.append(_rect(cx, cy, cell, cell, TINT, border))
                body.append(_text(cx + cell / 2, cy + cell / 2 + cfs * 0.35, NA, size=cfs,
                                  cls="t-mono t-muted", fill=MUTED, anchor="middle", extra=tag))
                continue
            fill = ACCENT if v > 0 else (WARN if v < 0 else PAPER)
            body.append(_rect(cx, cy, cell, cell, fill,
                              f'fill-opacity="{"%.3f" % opacity(v)}" {border}'))
            body.append(_text(cx + cell / 2, cy + cell / 2 + cfs * 0.35, txt[i][j], size=cfs,
                              cls="t-mono", anchor="middle", extra=tag))
    y_end = y0 + n * cell
    if groups:
        for a, b, _ in runs[1:]:
            x = x0 + a * cell
            body.append(_line(x, y0 if rotate else y0 - head_h, x, y_end, INK, 2))
            y = y0 + a * cell
            body.append(_line(PAD, y, x0 + n * cell, y, INK, 2))
    # scale bar
    sb_y, sb_w, sb_n = y_end + 14, 220.0, 11
    lo_s, hi_s = float(vmin), float(vmax)
    seg = sb_w / sb_n
    for k in range(sb_n):
        v = lo_s + (k + 0.5) / sb_n * (hi_s - lo_s)
        fill = ACCENT if v > 0 else (WARN if v < 0 else PAPER)
        body.append(_rect(x0 + k * seg, sb_y, seg, 10, fill,
                          f'fill-opacity="{"%.3f" % opacity(v)}"'))
    body.append(_rect(x0, sb_y, sb_w, 10, "none", f'stroke="{RULE}" stroke-width="1"'))
    body.append(_text(x0, sb_y + 24, fmt_num(lo_s, dp), size=FS_SMALL, cls="t-mono t-muted",
                      fill=MUTED))
    body.append(_text(x0 + sb_w, sb_y + 24, fmt_num(hi_s, dp), size=FS_SMALL,
                      cls="t-mono t-muted", fill=MUTED, anchor="end"))
    if lo_s < 0 < hi_s:
        body.append(_text(x0 + (0 - lo_s) / (hi_s - lo_s) * sb_w, sb_y + 24, fmt_num(0, dp),
                          size=FS_SMALL, cls="t-mono t-muted", fill=MUTED, anchor="middle"))
    off = [(vals[i][j], i, j) for i in range(n) for j in range(n) if i != j and vals[i][j] is not None]
    desc = f"{n} x {n} matrix, scale {fmt_num(lo_s, dp)} to {fmt_num(hi_s, dp)}"
    if off:
        hi_v, hi_i, hi_j = max(off, key=lambda t: (t[0], -t[1], -t[2]))
        lo_v, lo_i, lo_j = min(off, key=lambda t: (t[0], t[1], t[2]))
        desc += (f"; highest {labels[hi_i]} / {labels[hi_j]} {fmt_num(hi_v, dp)}"
                 f"; lowest {labels[lo_i]} / {labels[lo_j]} {fmt_num(lo_v, dp)}")
    n_na = sum(1 for i in range(n) for j in range(n) if i != j and vals[i][j] is None)
    if n_na:
        desc += f"; {n_na} cells n/a"
    return _svg(sb_y + 30, aria_label, desc, body)


# --------------------------------------------------------------------------------------------
# Exhibit markup
# --------------------------------------------------------------------------------------------

# --------------------------------------------------------------------------------------------
# Sparkline (table cell; not an exhibit)
# --------------------------------------------------------------------------------------------

SPARK_TONES = {"neutral": INK, "good": "var(--good)", "bad": "var(--bad)"}
SPARK_EMPTY = ('<span class="spark-empty"><span aria-hidden="true">\u2013</span>'
               '<span class="vh">no trend data</span></span>')


def sparkline(values, w=96, h=24, colour_token="neutral", dp=2, unit="%"):
    """Inline SVG line for a table cell: one series on its own vertical scale, a faint zero baseline
    and an end dot. aria-label from the numbers only ('Trend over 20 sessions: from 0.00% to +4.12%').
    Fewer than two finite values -> a dash (SPARK_EMPTY). Deterministic."""
    if colour_token not in SPARK_TONES:
        raise ValueError(f"unknown sparkline colour {colour_token!r}")
    vals = [_num(v) for v in (values or [])]
    if len(vals) < 2 or any(v is None for v in vals):
        return SPARK_EMPTY
    stroke = SPARK_TONES[colour_token]
    pad = 3.0
    lo, hi = min(vals), max(vals)
    span = hi - lo
    n = len(vals)
    xs = [pad + i * (w - 2 * pad) / (n - 1) for i in range(n)]

    def y(v):
        return h / 2 if span == 0 else pad + (hi - v) / span * (h - 2 * pad)
    label = (f"Trend over {fmt_num(n, 0)} sessions: from {fmt_num(vals[0], dp, signed=True)}{unit} "
             f"to {fmt_num(vals[-1], dp, signed=True)}{unit}")
    body = []
    if lo <= 0 <= hi:
        body.append(_line(0, y(0), w, y(0), RULE, 1, 'data-role="zero"'))
    pts = " ".join(f"{_c(x)},{_c(y(v))}" for x, v in zip(xs, vals))
    body.append(f'<polyline points="{pts}" fill="none" stroke="{stroke}" stroke-width="1.5" '
                f'stroke-linejoin="round" stroke-linecap="round"/>')
    body.append(_circle(xs[-1], y(vals[-1]), 2.2, stroke))
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {_c(w)} {_c(h)}" width="{_c(w)}" '
            f'height="{_c(h)}" role="img" aria-label="{_e(label)}" class="spark" focusable="false">'
            f'{"".join(body)}</svg>')


def exhibit_html(label, title, measure, svg, source, title_id):
    """Exhibit figure: label, fact title, measure line, chart, source line.

    Every text argument is passed through html.escape; svg is inserted as is.
    """
    tid = _e(title_id)
    return (f'<figure class="exhibit" aria-labelledby="{tid}">\n'
            f'  <p class="label">{_e(label)}</p>\n'
            f'  <h2 class="title" id="{tid}">{_e(title)}</h2>\n'
            f'  <p class="measure">{_e(measure)}</p>\n'
            f'  <div class="chart">{svg}</div>\n'
            f'  <figcaption class="source">{_e(source)}</figcaption>\n'
            f'</figure>\n')
