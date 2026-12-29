"""
BK/IQ — AI Pulse data refresh.

Pulls a fixed AI-exposure basket via yfinance, computes simple, auditable
metrics, groups them by value-chain layer, generates one short cross-layer
synthesis paragraph via an LLM (Anthropic API), and writes
docs/data/ai_pulse.json for the static page (docs/ai.html) to read.

Run daily by .github/workflows/update-ai-pulse.yml.

DESIGN NOTE on the LLM commentary (added 2026-09-07): everything on this
page except one paragraph is deterministic arithmetic (means, breadth
counts) -- fully auditable, no model involved. The ONE place an LLM is used
is `build_synthesis()`, which writes a short cross-layer "what does today's
pattern actually look like" paragraph -- the one thing pure stats doesn't
do well. Per-layer blurbs are template-generated from the numbers, not the
LLM, to keep the bulk of the page mechanically checkable. The synthesis is
explicitly labelled "AI-generated" on the page with a standing disclaimer,
consistent with this site's existing "observational, not predictive"
compliance stance (see docs/index.html About tab, and the
git history's "Compliance — de-LLMed" pass on other tabs) -- the system
prompt below enforces the same constraint: descriptive only, no calls, no
recommendations, no predictions.

If ANTHROPIC_API_KEY / ANTHROPIC_MODEL aren't set, or the call fails for any
reason, this falls back to `_template_synthesis()` -- a deterministic,
templated reflection computed directly from the numbers already on the page
(the day's largest single-name move, the widest cross-layer 1M divergence,
the breadth spread between the strongest and weakest layer). Not equivalent
to the LLM's synthesis, but a real, auditable statement rather than a
placeholder apology -- the daily job never hard-fails over the LLM step, and
the page always shows something substantive, clearly labelled either way.
"""

import json
import os
import sys
import datetime as dt
import numpy as np
import pandas as pd
import yfinance as yf

# Shared freshness rules (NYSE session, gap repair, fresh flag) live in the repo-root
# market_freshness.py; this script runs as `python scripts/fetch_ai_pulse.py`, so the
# repo root is not on sys.path by default.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from market_freshness import (  # noqa: E402
    last_completed_nyse_session, session_close_utc, gap_repair, gap_repair_print, fresh_rule,
)

# Fixed basket across the AI value chain. Each entry maps to (layer, primary
# ETF proxy) so the page can show why a name sits where it does — a single
# name can belong to a layer for one reason (revenue) while quietly
# competing in another (e.g. GOOGL's TPUs vs. NVDA). Edit this dict to
# change coverage; the page requires no other changes. Insertion order here
# also drives the page's layer display order (value-chain order).
BASKET = {
    "NVDA": ("AI Compute", "SOXX"),
    "AVGO": ("AI Compute", "SOXX"),
    "AMD": ("AI Compute", "SOXX"),
    "MRVL": ("Custom Silicon", "SOXX"),
    "TSM": ("Foundry", "SOXX"),
    "MU": ("Memory", "SOXX"),
    "005930.KS": ("Memory", "—"),   # Samsung Electronics -- HBM co-leader w/ SK Hynix
    "000660.KS": ("Memory", "—"),   # SK Hynix -- HBM co-leader, Nvidia's primary supplier
    "MSFT": ("Hyperscaler", "XLK"),
    "GOOGL": ("Hyperscaler", "XLK"),
    "AMZN": ("Hyperscaler", "XLY"),
    "META": ("Hyperscaler", "XLC"),
    "ANET": ("Networking", "XLK"),
    "CRM": ("AI Application", "IGV"),
    "CRWD": ("AI Application", "IGV"),
    "WDAY": ("AI Application", "IGV"),
    "PLTR": ("AI Application", "IGV"),
    "VRT": ("Power / Infra", "XLI"),
    "CEG": ("Power / Infra", "XLU"),
    "GEV": ("Power / Infra", "XLI"),
    "ORCL": ("Cloud Compute", "XLK"),
    "CRWV": ("AI Cloud Infra (public)", "—"),
    "EQIX": ("Data Centre REIT", "—"),   # Equinix — colocation and interconnection
    "DLR": ("Data Centre REIT", "—"),    # Digital Realty — wholesale and retail colo
    "LQD": ("Credit — IG", "—"),
    "HYG": ("Credit — HY", "—"),
    "BABA": ("China AI / Low-Cost Models", "KWEB"),
    "BIDU": ("China AI / Low-Cost Models", "KWEB"),
    "TCEHY": ("China AI / Low-Cost Models", "KWEB"),
}

# Layers that carry meaningful debt to fund their AI infrastructure build
# (Oracle: ~$50bn 2026 raise; CoreWeave: GPU-secured debt financing).
# Additive metadata only — does not change any existing field.
DEBT_FUNDED_LAYERS = {"Cloud Compute", "AI Cloud Infra (public)"}

# Page-level grouping of layers into four thematic buckets. Display order
# within each group follows BASKET insertion order (layer_order below).
LAYER_GROUPS = {
    "Suppliers": {
        "AI Compute", "Custom Silicon", "Foundry", "Memory",
        "Networking", "Power / Infra", "Data Centre REIT",
    },
    "Builders": {
        "Hyperscaler", "Cloud Compute", "AI Cloud Infra (public)",
    },
    "Products": {
        "AI Application", "China AI / Low-Cost Models",
    },
    "Credit": {
        "Credit — IG", "Credit — HY",
    },
}

# FRED series for the credit/funding panel. Each series is read from the
# manually downloaded CSV in FRED_MANUAL_DIR (<ID>.csv, header
# observation_date,<ID>) and also fetched live from
# https://fred.stlouisfed.org/graph/fredgraph.csv?id=<SERIES>; whichever
# source has the later observation date is used. A series missing from both
# sources is non-fatal: it is written with value=None and stale=True.
# "scale" converts FRED's published unit to the displayed unit: the ICE BofA
# OAS series are published in percent and shown in bps (x100).
FRED_SERIES = {
    "DGS2":         {"label": "2Y Treasury yield", "unit": "%",   "scale": 1},
    "BAMLH0A0HYM2": {"label": "HY OAS",            "unit": "bps", "scale": 100},
    "BAMLC0A0CM":   {"label": "IG OAS",            "unit": "bps", "scale": 100},
    "BAMLH0A3HYC":  {"label": "CCC OAS",           "unit": "bps", "scale": 100},
    "BAMLH0A2HYB":  {"label": "Single-B OAS",      "unit": "bps", "scale": 100},
}
FRED_MANUAL_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "tools", "fragility_migration", "fred_manual",
)
FRED_LIVE_TIMEOUT_S = 20
FRED_LIVE_ATTEMPTS = 3
# Latest observation older than this many days (vs. generated_at) -> stale.
# Manual CSVs are refreshed monthly, so they get a longer allowance.
FRED_STALE_DAYS = {"live": 7, "manual": 35}

# Tickers priced in a currency other than USD -- everything else defaults to
# USD. Only affects the displayed "last" price; % changes are ratios and
# need no conversion either way.
CURRENCY_OVERRIDE = {
    "005930.KS": "KRW",
    "000660.KS": "KRW",
}

# Non-US-listed tickers whose "1D change" reflects a different market's
# trading session/close than the rest of the basket (see methodology note
# in the output JSON) -- not a data error, just not same-clock as the US
# names it's grouped alongside.
NON_US_SESSION_TICKERS = {"005930.KS", "000660.KS"}

LOOKBACK_DAYS = 200  # enough for 3M return + 90D drawdown + 21D vol + 50D MA

# Credit ETFs are included for the fixed-income view but excluded from the
# equity breadth/vol aggregate so that stat stays a read on the AI-equity
# basket specifically, not diluted by bond price behaviour.
CREDIT_TICKERS = {"LQD", "HYG"}

# Off-the-shelf ETFs an allocator would reach for instead of a custom
# basket. Fetched and scored the same way as the basket itself so the page
# can show, in numbers, whether the custom construction actually diverges
# from "just buy the sector ETF" -- not folded into BASKET/layers, shown
# separately as a benchmark check.
BENCHMARK_TICKERS = {
    "SOXX": "Semiconductors (ETF)",
    "IGV": "Software (ETF)",
    "QQQ": "Nasdaq-100 (ETF)",
}

# Correlation window: longer than the 21D vol window on purpose -- pairwise
# correlation on 21 days is noisy; 63 trading days (~1 quarter) gives a more
# stable crowding read while still being responsive within a quarter.
CORR_WINDOW_DAYS = 63
MIN_CORR_WINDOW_DAYS = 20  # don't report a correlation built on too few days

ANTHROPIC_API_KEY = os.environ.get("ANTHROPIC_API_KEY", "").strip()
ANTHROPIC_MODEL = os.environ.get("ANTHROPIC_MODEL", "").strip()


def is_already_captured(json_path):
    """Return True if the existing ai_pulse.json has fresh=true for the most
    recently completed NYSE trading session. Used to make both scheduled runs
    idempotent so a safety re-run never double-writes stale data."""
    try:
        with open(json_path) as f:
            prior = json.load(f)
        existing = prior.get("price_as_of_date", "")
        if not existing or prior.get("fresh") is not True:
            return False
        latest = last_completed_nyse_session()
        return existing == str(latest)
    except Exception:
        return False


# ---------------------------------------------------------------------------
# FRED credit series
# ---------------------------------------------------------------------------

def _parse_fred_csv(text):
    """[(date, float)] sorted by date from a FRED two-column CSV
    (observation_date,<ID> or DATE,<ID>). The header row, blank rows, '.'
    (FRED's missing-value marker) and unparseable rows are skipped."""
    import datetime as _fdt
    rows = {}
    for line in text.splitlines()[1:]:
        parts = [p.strip() for p in line.split(",")]
        if len(parts) < 2 or not parts[0] or parts[1] in ("", "."):
            continue
        try:
            rows[_fdt.date.fromisoformat(parts[0])] = float(parts[1])
        except ValueError:
            continue
    return sorted(rows.items())


def _read_fred_manual(series_id):
    """Rows from FRED_MANUAL_DIR/<ID>.csv, or None if the file does not exist."""
    path = os.path.join(FRED_MANUAL_DIR, f"{series_id}.csv")
    if not os.path.exists(path):
        return None
    with open(path, encoding="utf-8") as fh:
        return _parse_fred_csv(fh.read())


def _fetch_fred_live(series_id):
    """Rows from FRED's keyless fredgraph.csv endpoint, FRED_LIVE_TIMEOUT_S
    per attempt. Only timeouts and HTTP 5xx are retried (up to
    FRED_LIVE_ATTEMPTS attempts); an HTTP 4xx, any other error, or a response
    with no numeric observations raises at once."""
    import time
    import requests
    url = f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_id}"
    last_err = None
    for attempt in range(1, FRED_LIVE_ATTEMPTS + 1):
        try:
            resp = requests.get(url, timeout=FRED_LIVE_TIMEOUT_S)
        except requests.exceptions.Timeout as e:
            last_err = e
        else:
            if resp.status_code < 500:
                resp.raise_for_status()  # 4xx: raise now, no retry
                rows = _parse_fred_csv(resp.text)
                if not rows:
                    raise ValueError("no numeric observations")
                return rows
            last_err = requests.exceptions.HTTPError(
                f"HTTP {resp.status_code}", response=resp)
        if attempt < FRED_LIVE_ATTEMPTS:
            time.sleep(2 * attempt)
    raise last_err


def fetch_fred_series(generated_at):
    """Build the fred_credit block for the five FRED credit/rate series.

    For each series, reads the manual CSV (FRED_MANUAL_DIR/<ID>.csv; skipped
    if the file does not exist) and tries the live fredgraph.csv fetch, then
    uses whichever source has the later observation date (live on a tie).
    value, value_1m_ago and chg_1m all come from that one chosen series.

    Units: `unit` is the unit of value/value_1m_ago -- "%" for DGS2, "bps"
    for the OAS series (FRED publishes those in percent; converted x100).
    chg_1m is always in basis points (chg_unit "bp"), for all five series.
    value_1m_ago is the observation closest to 30 calendar days before the
    latest one, within +/-10 days; otherwise value_1m_ago and chg_1m are null.

    source is "live" or "manual" (null if neither had data). age_days is the
    number of days from the latest observation date to generated_at's date.
    stale is true if age_days exceeds FRED_STALE_DAYS[source] (7 for live,
    35 for manual) or neither source had data.
    No failure here fails the run."""
    import datetime as _fdt

    gen_date = _fdt.datetime.strptime(generated_at, "%Y-%m-%dT%H:%M:%SZ").date()
    results = {}
    for series_id, meta in FRED_SERIES.items():
        try:
            manual_rows = _read_fred_manual(series_id)
        except Exception as e:
            print(f"WARNING: FRED manual CSV unreadable for {series_id}: {e}")
            manual_rows = None
        if manual_rows is None:
            print(f"  FRED {series_id}: no manual CSV in {FRED_MANUAL_DIR}, live only")
        try:
            live_rows = _fetch_fred_live(series_id)
        except Exception as e:
            print(f"WARNING: FRED live fetch failed for {series_id}: {e}")
            live_rows = None

        candidates = [(src, rows) for src, rows in (("live", live_rows), ("manual", manual_rows))
                      if rows]
        entry = {
            "label": meta["label"],
            "unit": meta["unit"],
            "value": None,
            "date": None,
            "value_1m_ago": None,
            "chg_1m": None,
            "chg_unit": "bp",
            "source": None,
            "age_days": None,
            "stale": True,
        }
        if candidates:
            # max() keeps the first of equal keys, so live wins a tie.
            source, rows = max(candidates, key=lambda c: c[1][-1][0])
            latest_date, latest_raw = rows[-1]
            scale = meta["scale"]
            entry["value"] = round(latest_raw * scale, 4)
            entry["date"] = latest_date.isoformat()
            entry["source"] = source
            entry["age_days"] = (gen_date - latest_date).days
            entry["stale"] = entry["age_days"] > FRED_STALE_DAYS[source]

            target = latest_date - _fdt.timedelta(days=30)
            prior = rows[:-1]
            if prior:
                ago_date, ago_raw = min(prior, key=lambda r: abs((r[0] - target).days))
                if abs((ago_date - target).days) <= 10:
                    entry["value_1m_ago"] = round(ago_raw * scale, 4)
                    # Both % and OAS series are in percent at source: x100 -> bp.
                    entry["chg_1m"] = round((latest_raw - ago_raw) * 100, 1)
        results[series_id] = entry
    return results

SYNTHESIS_SYSTEM_PROMPT = """You write ONE short paragraph (3-5 sentences, plain text, no markdown, no bullet points) summarising today's AI-markets basket data for a personal, non-commercial research page.

Hard rules, no exceptions:
- Descriptive only. Report what the numbers show. Never predict, forecast, or imply what will happen next.
- Never recommend a trade, position, or action of any kind. No "consider", "watch for an entry", "may be a good time to", etc.
- Never state or imply causation you were not given. If several layers moved together, you may note the co-movement; do not assert why beyond what's in the data provided.
- Only reference numbers and layer names given to you in the input. Do not invent figures, news, or events.
- No judgement words: no evaluative adjectives or verbs such as strong, weak, narrow, broad, tight, healthy, led, lagged, diverged, mixed. State numbers, ranks (highest, lowest) and counts, naming the rule or field each comes from.
- Use the input field names' meaning exactly: "pooled daily-return std" is not the basket's volatility; "equal-weight vol" is.
- Plain, direct, analyst-notebook tone. No hype, no superlatives.
- Output ONLY the paragraph. No preamble, no title, no quotes around it."""


def pct(a, b):
    if b in (0, None) or a is None:
        return None
    return round((a / b - 1) * 100, 2)


def compute_return_metrics(closes):
    """Shared by both basket names and benchmark ETFs: 1D/1M/3M % change
    plus 21D annualised vol from a Close-price series. Returns None if
    there isn't enough history to compute anything meaningful."""
    if closes is None or len(closes) < 60:
        return None
    last = float(closes.iloc[-1])
    d1 = pct(last, float(closes.iloc[-2])) if len(closes) >= 2 else None
    d1m = pct(last, float(closes.iloc[-22])) if len(closes) >= 22 else None
    d3m = pct(last, float(closes.iloc[-64])) if len(closes) >= 64 else None
    daily_ret = closes.pct_change().dropna()
    vol_21d = (
        float(daily_ret.tail(21).std() * np.sqrt(252) * 100)
        if len(daily_ret) >= 21 else None
    )
    return {
        "chg_1d": d1,
        "chg_1m": d1m,
        "chg_3m": d3m,
        "vol_21d_ann": round(vol_21d, 2) if vol_21d is not None else None,
    }


def fetch_fundamentals(ticker):
    """Trailing/forward P/E, EV/EBITDA, market cap and 5Y-monthly beta from
    yfinance's .info -- one extra network call per name, best-effort. Never
    raises: a single ticker's fundamentals failing (rate limit, missing
    field, delisted-adjacent data) must not fail the whole daily run, so
    every field defaults to None rather than propagating an exception.
    Negative/zero P/E (loss-making trailing or forward estimate) is dropped
    rather than shown, since a negative P/E is not a valuation multiple --
    it's a sign flip that would corrupt any average it's folded into."""
    try:
        info = yf.Ticker(ticker).info or {}
    except Exception as e:
        print(f"WARNING: fundamentals fetch failed for {ticker}: {e}")
        return {"pe_ttm": None, "pe_fwd": None, "ev_ebitda": None, "beta": None, "market_cap": None}

    def _num(key, nd):
        v = info.get(key)
        try:
            v = float(v)
        except (TypeError, ValueError):
            return None
        return round(v, nd) if v == v else None  # v == v is False for NaN

    pe_ttm = _num("trailingPE", 1)
    if pe_ttm is not None and pe_ttm <= 0:
        pe_ttm = None
    pe_fwd = _num("forwardPE", 1)
    if pe_fwd is not None and pe_fwd <= 0:
        pe_fwd = None
    ev_ebitda = _num("enterpriseToEbitda", 1)
    beta = _num("beta", 2)
    market_cap = _num("marketCap", 0)

    return {
        "pe_ttm": pe_ttm,
        "pe_fwd": pe_fwd,
        "ev_ebitda": ev_ebitda,
        "beta": beta,
        "market_cap": market_cap,
    }


def fetch_benchmarks():
    """SOXX/IGV/QQQ scored with the exact same return_metrics function as
    the basket itself, so the comparison is apples-to-apples. Best-effort:
    a benchmark fetch failure drops that ETF (or all of them) rather than
    failing the run -- this block is a comparison aid, not core output."""
    tickers = list(BENCHMARK_TICKERS.keys())
    try:
        raw_b = yf.download(
            tickers, period=f"{LOOKBACK_DAYS}d", interval="1d",
            auto_adjust=True, progress=False, group_by="ticker",
        )
    except Exception as e:
        print(f"WARNING: benchmark fetch failed: {e}")
        return []

    out = []
    for t in tickers:
        try:
            closes = raw_b[t]["Close"].dropna()
        except Exception:
            continue
        metrics = compute_return_metrics(closes)
        if metrics is None:
            continue
        out.append({"ticker": t, "name": BENCHMARK_TICKERS[t], **metrics})
    return out


def _mean(vals):
    vals = [v for v in vals if v is not None]
    return round(float(np.mean(vals)), 2) if vals else None


def _median(vals):
    vals = [v for v in vals if v is not None]
    return round(float(np.median(vals)), 2) if vals else None


VOL_WINDOW = 21   # daily returns per vol figure (per name and basket)


def basket_vol_measures(closes_by, name_vols, non_us=frozenset(), window=VOL_WINDOW):
    """The four basket volatility figures, all annualised % over `window` daily returns.

    closes_by: {ticker: Close series} for the equity names (credit ETFs excluded).
    name_vols: the per-name 21D vols as published (vol_21d_ann, 2 dp).
      pooled_std        std (ddof 0) of every name's last `window` returns pooled into
                        one sample, x sqrt(252) -- the existing basket_avg_ann_vol_21d_pct.
      mean_name_vol     mean of the per-name 21D vols.
      median_name_vol   median of the per-name 21D vols.
      ew_basket_vol     std (ddof 1) of the equal-weight daily basket return x sqrt(252):
                        closes on US session dates (dates with a US-listed name's close;
                        names in `non_us` carried forward to them), daily return per name,
                        basket return = mean over names with a return that day, last
                        `window` basket returns.
    """
    tails = [c.pct_change().dropna().tail(window) for c in closes_by.values()]
    tails = [t for t in tails if len(t)]
    pooled = (round(float(np.std(np.concatenate([t.values for t in tails])) * np.sqrt(252) * 100), 2)
              if tails else None)
    ew = None
    if closes_by:
        px = pd.DataFrame(closes_by).sort_index()
        us_cols = [t for t in px.columns if t not in non_us]
        non_cols = [t for t in px.columns if t in non_us]
        us_dates = px[us_cols].dropna(how="all").index if us_cols else px.index
        aligned = px.reindex(us_dates)
        if non_cols:            # non-US closes carried forward to US session dates
            aligned[non_cols] = px[non_cols].ffill().reindex(us_dates)
        basket = aligned.pct_change(fill_method=None).mean(axis=1, skipna=True).dropna().tail(window)
        if len(basket) >= 2:
            ew = round(float(basket.std(ddof=1) * np.sqrt(252) * 100), 2)
    return {
        "pooled_std": pooled,
        "mean_name_vol": _mean(name_vols),
        "median_name_vol": _median(name_vols),
        "ew_basket_vol": ew,
        "n_names": len(closes_by),
        "window": window,
    }


def _layer_group(layer_name):
    for group, members in LAYER_GROUPS.items():
        if layer_name in members:
            return group
    return "Other"


def build_layers(rows):
    """Group per-name rows into layer-level aggregates, in BASKET's
    insertion order (first-seen layer order = value-chain display order)."""
    layer_order = []
    for t in BASKET:
        layer = BASKET[t][0]
        if layer not in layer_order:
            layer_order.append(layer)

    layers = []
    for layer in layer_order:
        members = [r for r in rows if r["layer"] == layer]
        if not members:
            continue
        equity_members = [r for r in members if r["ticker"] not in CREDIT_TICKERS]
        breadth = (
            round(100 * sum(1 for r in equity_members if r["above_50dma"]) / len(equity_members), 1)
            if equity_members else None
        )
        layers.append({
            "name": layer,
            "layer_group": _layer_group(layer),
            "funding_profile": "debt_funded" if layer in DEBT_FUNDED_LAYERS else "cash_funded",
            "tickers": [r["ticker"] for r in members],
            "n_names": len(members),
            "avg_chg_1d": _mean([r["chg_1d"] for r in members]),
            "avg_chg_1m": _mean([r["chg_1m"] for r in members]),
            "avg_chg_3m": _mean([r["chg_3m"] for r in members]),
            "avg_vol_21d_ann": _mean([r["vol_21d_ann"] for r in members]),
            "breadth_above_50dma_pct": breadth,
            # Template sentence, NOT the LLM -- deterministic, auditable.
            "blurb": _template_layer_blurb(layer, members, breadth),
        })
    return layers


def _template_layer_blurb(layer, members, breadth):
    names = ", ".join(r["ticker"] for r in members)
    avg1m = _mean([r["chg_1m"] for r in members])
    direction = "up" if (avg1m or 0) >= 0 else "down"
    breadth_txt = f", {breadth}% above their 50-day average" if breadth is not None else ""
    avg1m_txt = f"{avg1m:+.1f}%" if avg1m is not None else "n/a"
    return f"{len(members)} name{'s' if len(members) != 1 else ''} ({names}), {direction} {avg1m_txt} over 1M{breadth_txt}."


def _template_synthesis(basket_breadth, basket_vol, layers, movers, ew_vol=None):
    """Deterministic, template-based synthesis used whenever the LLM path
    isn't configured or fails. Every sentence is computed directly from
    numbers already on the page -- no invented facts, no forecasts, no
    recommendations, no judgement adjectives: numbers, ranks and counts with
    the rule named. basket_vol is the pooled daily-return std (x sqrt(252));
    ew_vol the equal-weight basket vol."""
    parts = []

    if basket_breadth is not None and basket_vol is not None:
        ew_txt = (f"; equal-weight basket vol {ew_vol}%" if ew_vol is not None else "")
        parts.append(
            f"{basket_breadth}% of the AI-equity basket trades above its "
            f"50-day average. Pooled daily-return std x sqrt(252), last 21 "
            f"returns: {basket_vol}%{ew_txt}."
        )

    if movers:
        top = movers[0]
        if top.get("chg_1d") is not None:
            direction = "up" if top["chg_1d"] >= 0 else "down"
            parts.append(
                f"The largest single-day move was {top['ticker']} "
                f"({top['layer']}), {direction} {abs(top['chg_1d']):.1f}%."
            )

    def _tag(l):
        # A 1-2 name "layer" isn't a breadth statistic, it's just that
        # stock's own number -- say so plainly whenever such a layer gets
        # cited, so it isn't read as if it carried the same statistical
        # weight as a multi-name layer.
        n = l.get("n_names")
        return f"{l['name']} (n={n})" if n and n <= 2 else l["name"]

    layers_with_1m = [l for l in layers if l.get("avg_chg_1m") is not None]
    if len(layers_with_1m) >= 2:
        best = max(layers_with_1m, key=lambda l: l["avg_chg_1m"])
        worst = min(layers_with_1m, key=lambda l: l["avg_chg_1m"])
        if best["name"] != worst["name"]:
            parts.append(
                f"Layer 1M average change: highest {_tag(best)} "
                f"{best['avg_chg_1m']:+.1f}%, lowest {_tag(worst)} "
                f"{worst['avg_chg_1m']:+.1f}%."
            )

    layers_with_breadth = [l for l in layers if l.get("breadth_above_50dma_pct") is not None]
    if len(layers_with_breadth) >= 2:
        b_hi = max(layers_with_breadth, key=lambda l: l["breadth_above_50dma_pct"])
        b_lo = min(layers_with_breadth, key=lambda l: l["breadth_above_50dma_pct"])
        if b_hi["name"] != b_lo["name"]:
            parts.append(
                f"Layer share of names above their 50-day average: highest "
                f"{_tag(b_hi)} {b_hi['breadth_above_50dma_pct']}%, lowest "
                f"{_tag(b_lo)} {b_lo['breadth_above_50dma_pct']}%."
            )

    if not parts:
        return "Not enough data this run to compute a synthesis."

    return " ".join(parts)


def build_history(prior_json_path, today_entry, max_entries=60):
    """Reads yesterday's committed ai_pulse.json (if it exists) for its own
    'history' array, appends today's breadth/vol snapshot, and caps the
    result to the trailing `max_entries` days. De-duped by date, so a
    same-day manual re-run replaces today's entry rather than doubling it.

    Deliberately stored *inside* the same JSON file the workflow already
    commits (docs/data/ai_pulse.json), not a second file -- avoids any
    change to the GitHub Actions workflow's `git add` step. This is what
    lets the page show a trend, not just a single day's snapshot -- the
    single biggest gap in the original design (see module docstring)."""
    try:
        with open(prior_json_path) as f:
            prior = json.load(f)
        hist = prior.get("history", [])
    except (FileNotFoundError, json.JSONDecodeError):
        hist = []

    hist = [h for h in hist if h.get("date") != today_entry["date"]]
    hist.append(today_entry)
    return hist[-max_entries:]


def build_synthesis(basket_breadth, basket_vol, layers, rows, ew_vol=None):
    """Returns (text, generated_by) -- generated_by is 'llm' or 'fallback'.
    basket_vol = pooled daily-return std x sqrt(252); ew_vol = equal-weight basket vol."""
    movers = sorted(
        [r for r in rows if r["chg_1d"] is not None],
        key=lambda r: abs(r["chg_1d"]), reverse=True,
    )[:3]

    if not ANTHROPIC_API_KEY or not ANTHROPIC_MODEL:
        return _template_synthesis(basket_breadth, basket_vol, layers, movers, ew_vol), "fallback"

    payload = {
        "basket_breadth_above_50dma_pct": basket_breadth,
        "basket_pooled_daily_return_std_ann_21d_pct": basket_vol,
        "basket_equal_weight_vol_ann_21d_pct": ew_vol,
        "layers": [
            {
                "name": l["name"],
                "avg_chg_1d": l["avg_chg_1d"],
                "avg_chg_1m": l["avg_chg_1m"],
                "avg_chg_3m": l["avg_chg_3m"],
                "mean_name_vol_21d_ann": l["avg_vol_21d_ann"],
                "breadth_above_50dma_pct": l["breadth_above_50dma_pct"],
            }
            for l in layers
        ],
        "largest_1d_movers": [
            {"ticker": r["ticker"], "layer": r["layer"], "chg_1d": r["chg_1d"]}
            for r in movers
        ],
    }

    try:
        import requests
        resp = requests.post(
            "https://api.anthropic.com/v1/messages",
            headers={
                "x-api-key": ANTHROPIC_API_KEY,
                "anthropic-version": "2023-06-01",
                "content-type": "application/json",
            },
            json={
                "model": ANTHROPIC_MODEL,
                "max_tokens": 300,
                "system": SYNTHESIS_SYSTEM_PROMPT,
                "messages": [
                    {"role": "user", "content": json.dumps(payload, indent=2)}
                ],
            },
            timeout=30,
        )
        resp.raise_for_status()
        text = resp.json()["content"][0]["text"].strip()
        if text:
            return text, "llm"
    except Exception as e:
        print(f"WARNING: LLM synthesis call failed, using fallback: {e}")

    return _template_synthesis(basket_breadth, basket_vol, layers, movers, ew_vol), "fallback"


def _closes_with_retry(raw, ticker, attempts=2):
    """Close series for one ticker from the batch download; if the batch missed
    it (yfinance's threaded download can fail a name with a transient
    'database is locked' on its own cache), re-download that ticker alone."""
    try:
        closes = raw[ticker]["Close"].dropna()
    except Exception:
        closes = pd.Series(dtype=float)
    if len(closes) >= 60:
        return closes
    for i in range(attempts):
        try:
            one = yf.download(
                ticker, period=f"{LOOKBACK_DAYS}d", interval="1d",
                auto_adjust=True, progress=False, threads=False,
            )
            col = one["Close"]
            if isinstance(col, pd.DataFrame):
                col = col.iloc[:, 0]
            col = col.dropna()
            if len(col) >= 60:
                print(f"NOTE: {ticker} missing from batch download, recovered on retry {i + 1}")
                return col
        except Exception as e:
            print(f"WARNING: retry {i + 1} failed for {ticker}: {e}")
    return closes


def _write_json_atomic(path, obj):
    """Write obj as UTF-8 JSON via a temp file in the same folder + os.replace,
    so a failed write never leaves a truncated file. allow_nan=False makes a
    NaN/inf raise instead of producing invalid JSON."""
    import tempfile
    folder = os.path.dirname(os.path.abspath(path))
    fd, tmp = tempfile.mkstemp(dir=folder, prefix=".ai_pulse_", suffix=".json.tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(obj, fh, indent=2, allow_nan=False)
        os.replace(tmp, path)
    except Exception:
        if os.path.exists(tmp):
            os.remove(tmp)
        raise


def refresh_fred_only(json_path):
    """Refresh-only path, used when prices are already captured: load the
    existing ai_pulse.json, replace ONLY its "fred_credit" key, set
    "fred_credit_checked_at" to the same UTC timestamp passed to
    fetch_fred_series(), and write the file back atomically. Every other
    key (prices, generated_at, as_of, fresh, history, layers, commentary...)
    is left as loaded. Returns False if the existing file is missing or
    unreadable (the caller then runs the full refresh); otherwise True. If
    the write itself fails, the old file is kept and True is still returned."""
    try:
        with open(json_path, encoding="utf-8") as f:
            existing = json.load(f)
        if not isinstance(existing, dict):
            raise ValueError("top level is not a JSON object")
    except Exception as e:
        print(f"WARNING: could not load {json_path} for FRED-only refresh ({e}) "
              f"-- running the full refresh instead.")
        return False

    checked_at = dt.datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")
    existing["fred_credit"] = fetch_fred_series(checked_at)
    existing["fred_credit_checked_at"] = checked_at
    try:
        _write_json_atomic(json_path, existing)
    except Exception as e:
        # Same outcome as the old early exit: existing file kept as it was.
        print(f"WARNING: FRED-only refresh could not write {json_path} ({e}) "
              f"-- existing file kept unchanged.")
        return True

    fc = existing["fred_credit"]
    stale = [k for k, v in fc.items() if v.get("stale")]
    summary = ", ".join(f"{k}={v.get('source') or 'none'}@{v.get('date') or '-'}" for k, v in fc.items())
    print(f"Price data already reflects the most recent NYSE close -- FRED-only refresh: "
          f"replaced fred_credit in {json_path} (fred_credit_checked_at={checked_at}); "
          f"all other keys unchanged.")
    print(f"  FRED: {summary}; stale={stale or 'none'}")
    return True


STALE_FAIL_AFTER_MIN = 90   # stale JSON fails the run once this long after the session close


def stale_exit_code(fresh, latest_session, now_utc):
    """Exit code after the JSON is written: 0 if fresh; if stale, 0 with a
    ::warning:: until session_close_utc(latest_session) + STALE_FAIL_AFTER_MIN
    (early closes come from the NYSE calendar), then 1 with an ::error::."""
    if fresh:
        return 0
    deadline = session_close_utc(latest_session) + pd.Timedelta(minutes=STALE_FAIL_AFTER_MIN)
    if now_utc > deadline:
        print(f"::error::AI Pulse is stale (session {latest_session}); past close + "
              f"{STALE_FAIL_AFTER_MIN} min ({deadline:%Y-%m-%d %H:%MZ}) -> failing the run")
        return 1
    print(f"::warning::AI Pulse is stale (session {latest_session}); run fails if still stale "
          f"after {deadline:%Y-%m-%d %H:%MZ}")
    return 0


def align_latest_bar(closes_by, now_utc, fetch=None):
    """price_as_of_date = newest last-close date across ALL names (closes are already
    trimmed to latest_nyse). Names whose last close is older get the shared gap repair
    (market_freshness.gap_repair: history, else gated chart metadata); only a
    fill on that date is used. Returns (closes_by, price_date, stale_tickers,
    n_with_close, n_total). Coverage counts US-session names only:
    NON_US_SESSION_TICKERS follow the Korean calendar, so their holidays would
    otherwise turn a complete US close stale. Does not modify the input dict."""
    closes_by = dict(closes_by)
    us = [t for t in BASKET if t not in NON_US_SESSION_TICKERS]
    lasts = {t: c.index[-1] for t, c in closes_by.items() if len(c)}
    if not lasts:
        return closes_by, None, sorted(BASKET), 0, len(us)
    price_date = max(lasts.values())
    lagging = [t for t, d in lasts.items() if d < price_date]
    if lagging:
        df = pd.DataFrame(closes_by)
        df = df[df.index <= price_date]
        _new, rep, _hist = gap_repair(df, list(df.columns), now_utc, fetch=fetch)
        rep["checked"] = [(d, n, c, [t for t in g if t in lagging]) for d, n, c, g in rep["checked"]
                          if d == price_date]
        rep["by_history"] = [x for x in rep["by_history"] if x[0] == price_date and x[1] in lagging]
        rep["by_meta"] = [x for x in rep["by_meta"] if x[0] == price_date and x[1] in lagging]
        rep["left"] = [x for x in rep["left"] if x[0] == price_date and x[1] in lagging]
        gap_repair_print(rep)
        for d, t, v in rep["by_history"] + rep["by_meta"]:
            closes_by[t] = pd.concat([closes_by[t], pd.Series([v], index=[d])])
    stale = sorted(t for t in BASKET if t not in closes_by or not len(closes_by[t])
                   or closes_by[t].index[-1] < price_date)
    n_with = sum(1 for t in us if t not in stale)
    return closes_by, price_date.date(), stale, n_with, len(us)


def main():
    out_path = "docs/data/ai_pulse.json"

    if is_already_captured(out_path):
        if refresh_fred_only(out_path):
            sys.exit(0)

    tickers = list(BASKET.keys())
    raw = yf.download(
        tickers, period=f"{LOOKBACK_DAYS}d", interval="1d",
        auto_adjust=True, progress=False, group_by="ticker",
    )

    # Compute the last completed NYSE session once so trimming, price_as_of_date,
    # and fresh all derive from the same value — a daytime run never writes an
    # unfinished bar or marks it fresh.
    latest_nyse = last_completed_nyse_session()

    rows = []
    uptrend_count = 0
    all_daily_returns = []
    daily_ret_by_ticker = {}
    missing_tickers = []
    closes_by = {}

    for t in tickers:
        closes = _closes_with_retry(raw, t)
        # Drop any bar dated after the last completed session.  yfinance
        # sometimes returns an intraday bar for today; this trims it so no
        # unfinished value enters any calculation.
        closes = closes.loc[:str(latest_nyse)]
        if len(closes) < 60:
            missing_tickers.append(t)
            print(f"WARNING: {t} dropped from this run — {len(closes)} usable closes (need 60)")
            continue
        closes_by[t] = closes

    # price_as_of_date: newest last close across all names (not the first name);
    # lagging names get the shared gap repair; still-lagging names are listed.
    closes_by, price_date, stale_tickers, n_with_close, n_total = align_latest_bar(
        closes_by, pd.Timestamp.now(tz="UTC"))
    if stale_tickers:
        print(f"WARNING: basket names without a close on {price_date}: {', '.join(stale_tickers)}")

    for t in tickers:
        if t not in closes_by:
            continue
        closes = closes_by[t]

        last = float(closes.iloc[-1])
        d1 = pct(last, float(closes.iloc[-2])) if len(closes) >= 2 else None
        d1m = pct(last, float(closes.iloc[-22])) if len(closes) >= 22 else None
        d3m = pct(last, float(closes.iloc[-64])) if len(closes) >= 64 else None

        ma50 = float(closes.tail(50).mean())
        in_uptrend = last > ma50
        if in_uptrend and t not in CREDIT_TICKERS:
            uptrend_count += 1

        daily_ret = closes.pct_change().dropna()
        if t not in CREDIT_TICKERS:
            all_daily_returns.append(daily_ret.tail(21))
            daily_ret_by_ticker[t] = daily_ret.tail(CORR_WINDOW_DAYS)

        own_vol_21d = float(daily_ret.tail(21).std() * np.sqrt(252) * 100) if len(daily_ret) >= 21 else None

        window = closes.tail(90)
        running_max = window.cummax()
        drawdown = float(((window - running_max) / running_max).min() * 100)

        # Credit ETFs don't have earnings -- Yahoo's .info still returns
        # *something* for trailingPE/forwardPE on LQD/HYG (observed: a
        # bond-ETF "P/E" of ~11x and a forward P/E over 1000x on one run),
        # neither of which is a decision-useful figure for a fixed-income
        # proxy. Skip the fetch entirely rather than display noise dressed
        # up as a real number.
        fundamentals = (
            {"pe_ttm": None, "pe_fwd": None, "ev_ebitda": None, "beta": None, "market_cap": None}
            if t in CREDIT_TICKERS else fetch_fundamentals(t)
        )

        layer, etf = BASKET[t]
        rows.append({
            "ticker": t,
            "layer": layer,
            "etf": etf,
            "currency": CURRENCY_OVERRIDE.get(t, "USD"),
            "non_us_session": t in NON_US_SESSION_TICKERS,
            "last": round(last, 2),
            "chg_1d": d1,
            "chg_1m": d1m,
            "chg_3m": d3m,
            "vol_21d_ann": round(own_vol_21d, 2) if own_vol_21d is not None else None,
            "above_50dma": bool(in_uptrend),
            "drawdown_90d": round(drawdown, 2),
            **fundamentals,
        })

    equity_rows = [r for r in rows if r["ticker"] not in CREDIT_TICKERS]
    breadth = round(100 * uptrend_count / len(equity_rows), 1) if equity_rows else None

    # Four basket vol figures (labelled on ai.html): pooled std (headline, key
    # basket_avg_ann_vol_21d_pct), mean and median of per-name vols, and the
    # equal-weight basket vol. Same 21-return window for all four.
    vol_measures = basket_vol_measures(
        {r["ticker"]: closes_by[r["ticker"]] for r in equity_rows},
        [r["vol_21d_ann"] for r in equity_rows],
        non_us=NON_US_SESSION_TICKERS,
    )
    ann_vol = vol_measures["pooled_std"] if all_daily_returns else None

    # Concentration: top-3-by-market-cap share of the basket. USD-only --
    # mixing KRW market caps (Samsung, SK Hynix) with USD ones without an
    # FX conversion would silently misstate the ratio, so those two are
    # excluded from this specific stat (same caveat pattern already used
    # for their 1D change elsewhere on the page).
    cap_rows = [
        r for r in equity_rows
        if r["currency"] == "USD" and r.get("market_cap")
    ]
    if cap_rows:
        cap_rows_sorted = sorted(cap_rows, key=lambda r: r["market_cap"], reverse=True)
        total_cap = sum(r["market_cap"] for r in cap_rows)
        top3_cap = sum(r["market_cap"] for r in cap_rows_sorted[:3])
        concentration_top3_pct = round(100 * top3_cap / total_cap, 1) if total_cap else None
        concentration_top3_names = [r["ticker"] for r in cap_rows_sorted[:3]]
    else:
        concentration_top3_pct = None
        concentration_top3_names = []

    # Average pairwise correlation across the equity subset, trailing
    # CORR_WINDOW_DAYS -- a rising number here is a crowding signal (names
    # moving together regardless of layer), same spirit as the fragility
    # engine's own correlation pillar, computed independently here.
    avg_pairwise_corr = None
    corr_window_actual = 0
    if len(daily_ret_by_ticker) >= 2:
        returns_df = pd.DataFrame(daily_ret_by_ticker).dropna(how="any")
        corr_window_actual = int(returns_df.shape[0])
        if corr_window_actual >= MIN_CORR_WINDOW_DAYS and returns_df.shape[1] >= 2:
            corr = returns_df.corr()
            n = corr.shape[0]
            upper = corr.values[np.triu_indices(n, k=1)]
            avg_pairwise_corr = round(float(np.mean(upper)), 2)

    # Median, not mean: trailing P/E is a right-skewed distribution by
    # nature (a name near breakeven GAAP earnings can print a P/E in the
    # thousands -- observed live: CRWD at ~5300x on a run where every other
    # name was under 130x). A simple mean lets one such name single-
    # handedly set the headline number; the median is what a basket-wide
    # "how expensive is this" read should actually be reporting.
    pe_vals = [r["pe_ttm"] for r in equity_rows if r.get("pe_ttm") is not None]
    median_pe_ttm = round(float(np.median(pe_vals)), 1) if pe_vals else None
    beta_vals = [r["beta"] for r in equity_rows if r.get("beta") is not None]
    median_beta = round(float(np.median(beta_vals)), 2) if beta_vals else None

    benchmarks_etfs = fetch_benchmarks()
    benchmarks = {
        "basket_avg": {
            "label": f"AI basket (equal-wt, {len(equity_rows)} names)",
            "chg_1d": _mean([r["chg_1d"] for r in equity_rows]),
            "chg_1m": _mean([r["chg_1m"] for r in equity_rows]),
            "chg_3m": _mean([r["chg_3m"] for r in equity_rows]),
            "vol_21d_ann": _mean([r["vol_21d_ann"] for r in equity_rows]),
        },
        "etfs": benchmarks_etfs,
    }

    layers = build_layers(rows)
    synthesis_text, generated_by = build_synthesis(breadth, ann_vol, layers, rows,
                                                   vol_measures["ew_basket_vol"])

    # price_as_of_date and fresh derive from trimmed closes and latest_nyse so
    # they are consistent with each other and with is_already_captured.
    # fresh: shared rule (latest session AND >= 95% of US-session names with a close).
    price_as_of_date = str(price_date) if price_date else str(latest_nyse)
    fresh = fresh_rule(price_as_of_date, latest_nyse, n_with_close, n_total)

    generated_at = dt.datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")
    as_of = dt.datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")

    history = build_history(
        out_path,
        {
            "date": price_as_of_date,
            "as_of": as_of,
            "basket_breadth_above_50dma_pct": breadth,
            "basket_avg_ann_vol_21d_pct": ann_vol,
        },
    )

    fred_credit = fetch_fred_series(generated_at)

    out = {
        "as_of": as_of,
        "generated_at": generated_at,
        "price_as_of_date": price_as_of_date,
        "fresh": fresh,
        "basket_stale_tickers": stale_tickers,
        "basket_n_equity_names": len(equity_rows),
        "basket_missing_tickers": missing_tickers,
        "basket_breadth_above_50dma_pct": breadth,
        "basket_avg_ann_vol_21d_pct": ann_vol,
        "basket_ew_ann_vol_21d_pct": vol_measures["ew_basket_vol"],
        "basket_mean_name_vol_21d_pct": vol_measures["mean_name_vol"],
        "basket_median_name_vol_21d_pct": vol_measures["median_name_vol"],
        "basket_vol_window_returns": vol_measures["window"],
        "basket_vol_n_names": vol_measures["n_names"],
        "basket_median_pe_ttm": median_pe_ttm,
        "basket_median_beta": median_beta,
        "basket_concentration_top3_pct": concentration_top3_pct,
        "basket_concentration_top3_names": concentration_top3_names,
        "basket_avg_pairwise_corr": avg_pairwise_corr,
        "basket_avg_pairwise_corr_window_days": corr_window_actual,
        "benchmarks": benchmarks,
        "history": history,
        "layers": layers,
        "commentary": {
            "synthesis": synthesis_text,
            "generated_by": generated_by,   # "llm" or "fallback"
            "model": ANTHROPIC_MODEL if generated_by == "llm" else None,
            "disclaimer": (
                "AI-generated summary of the numbers on this page only. "
                "Descriptive, not a forecast, recommendation, or investment advice."
                if generated_by == "llm" else
                "Rule-based summary computed directly from the figures on this "
                "page (no model involved). Descriptive, not a forecast, "
                "recommendation, or investment advice."
            ),
        },
        "fred_credit": fred_credit,
        "constituents": sorted(rows, key=lambda r: r["layer"]),
        "methodology": (
            "1M/3M returns are trailing 21/63 trading-day price changes. "
            "Vol (per name) = annualised stdev of that name's own trailing "
            "21-day daily returns. Four basket vol figures, all over the "
            "last 21 daily returns of the equity subset, annualised x sqrt(252): "
            "basket_avg_ann_vol_21d_pct = pooled daily-return std (every "
            "name's returns pooled into one sample); "
            "basket_mean_name_vol_21d_pct = mean of per-name 21D vol (also "
            "the benchmark table's basket vol); basket_median_name_vol_21d_pct "
            "= median of per-name 21D vol; basket_ew_ann_vol_21d_pct = std of "
            "the equal-weight daily basket return (US session dates, KRW "
            "names' closes carried forward to them). Breadth = % of equity subset trading "
            "above its own 50-day moving average. Drawdown = max "
            "peak-to-trough over trailing 90 sessions per name. Layer "
            "aggregates are simple, equal-weighted means across that "
            "layer's names -- not market-cap-weighted, so a smaller name "
            "carries the same influence on a layer average as a mega-cap "
            "one. A layer backed by only one or two names is labelled "
            "(n=1)/(n=2) wherever cited in the synthesis below, since its "
            "'breadth' figure is really just that name's own number, not a "
            "breadth statistic. Samsung Electronics (005930.KS) and SK "
            "Hynix (000660.KS) trade in KRW on the Korea Exchange, on a "
            "trading session that closes hours before the US session even "
            "opens -- their 1-day changes are not on the same clock as the "
            "rest of the basket, shown for completeness, not for direct "
            "day-over-day comparison. 'history' holds up to the trailing "
            "60 days of basket breadth/vol, appended once per run, so the "
            "page can show a trend rather than a single snapshot. The "
            "synthesis paragraph above is LLM-generated only when "
            "commentary.generated_by = 'llm'; when it reads 'fallback' "
            "(as it does whenever no API key is configured), that "
            "paragraph is template arithmetic like everything else on "
            "this page, not a model output. Descriptive only; not a "
            "signal or recommendation. P/E (ttm) and EV/EBITDA are from "
            "yfinance's own reported fields, best-effort -- a name shows "
            "'-' when the field is missing, the company is loss-making (a "
            "negative P/E is dropped rather than shown, since it isn't a "
            "valuation multiple), or it's one of the two credit ETFs "
            "(LQD/HYG), which are skipped entirely -- a bond ETF has no "
            "earnings, and Yahoo's fields for one aren't a real multiple. "
            "The basket-wide P/E figure is a MEDIAN, not a mean: trailing "
            "P/E is right-skewed by nature (a name near breakeven GAAP "
            "earnings can print a P/E in the thousands) and a simple "
            "average lets one such name single-handedly set the headline "
            "number -- the per-name table still shows that name's actual "
            "reported figure, unrounded down, so nothing is hidden, just "
            "not allowed to distort the summary stat. Beta is Yahoo's "
            "standard 5-year monthly beta versus each name's home-market "
            "index, not a figure BK/IQ computes; the basket figure is also "
            "a median for the same reason. Concentration = top-3-by-market-cap "
            "share of the basket, USD-denominated names only (Samsung and "
            "SK Hynix excluded from this one stat specifically, to avoid "
            "mixing KRW and USD market caps without an FX conversion). "
            "Avg pairwise correlation is computed over the trailing "
            "63 trading days across the equity subset (a longer window "
            "than the 21D vol figure, deliberately, since correlation on "
            "21 days alone is noisy) -- a rising number here means names "
            "are moving together regardless of layer, independent of the "
            "fragility engine's own correlation pillar. The benchmark "
            "block's basket row holds equal-weighted means of the names' "
            "1D/1M/3M changes and the mean of per-name 21D vol; an ETF row's "
            "vol is the std of the ETF's own daily returns, so the "
            "comparable basket figure is basket_ew_ann_vol_21d_pct."
        ),
    }

    # NOTE: this repo publishes GitHub Pages from /docs, so the JSON has to
    # live under docs/data/ to actually be reachable by the deployed ai.html.
    with open(out_path, "w") as f:
        json.dump(out, f, indent=2)

    stale_fred = [k for k, v in fred_credit.items() if v.get("stale")]
    print(f"Wrote {out_path} — {len(rows)} names ({len(equity_rows)} equity), {len(layers)} layers")
    print(f"  price_as_of_date={price_as_of_date}, generated_at={generated_at}, "
          f"fresh={fresh}, basket_n_equity_names={len(equity_rows)}")
    print(f"  breadth {breadth}%, median PE {median_pe_ttm}, concentration(top3) "
          f"{concentration_top3_pct}%, avg corr {avg_pairwise_corr}, "
          f"{len(benchmarks_etfs)} benchmark ETFs, synthesis via {generated_by}, "
          f"FRED stale={stale_fred or 'none'}")

    # The JSON above is written either way (the page stays honest); a stale run
    # past close + 90 min then ends non-zero so the workflow shows red.
    code = stale_exit_code(fresh, latest_nyse, pd.Timestamp.now(tz="UTC"))
    if code:
        sys.exit(code)


if __name__ == "__main__":
    main()
