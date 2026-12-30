"""
docs/data/site.json -- the data contract for the six-page site
(Overview, Performance, Risk, Opportunities, AI Pulse, Trust).

Built once per `--html` run by run_once() in bk_market_dashboard.py, from the same
in-memory objects that build docs/index.html (metrics df, frag_df, regime_data,
fg_data, frag_trend, and the `facts` dict that build_web_html() fills). Nothing is
parsed back from the HTML and no calculation is repeated with different rules.

The file holds numbers, labels from published thresholds, counts, and the
definition id behind each value; no sentence of judgement. Field-by-field
documentation: docs/data/SITE_SCHEMA.md.

Write path: atomic (temp file + os.replace), json.dumps(allow_nan=False). If the
build fails, the error is printed and the previous site.json is kept; the
dashboard run is not affected.

This module never imports bk_market_dashboard: the caller passes the module
object (`bk`), so a run started as `python bk_market_dashboard.py` (__main__)
is read, not a second fresh import of it.
"""
from __future__ import annotations

import datetime as _dt
import html as _html
import json
import math
import os
import re
import tempfile
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import numpy as np
import pandas as pd

SCHEMA_VERSION = "1.1"   # 1.1 (#12d): performance.rows[].trend_20d, regime_history
SITE_JSON_NAME = "site.json"
MAX_BYTES = 1_500_000                    # tests/test_site_contract.py checks the size
REPO_DIR = Path(__file__).resolve().parent
FRED_DIR = REPO_DIR / "tools" / "fragility_migration" / "fred_manual"

# Credit spreads (FRED, ICE BofA option-adjusted spreads). Published in percent;
# stored in bp (x100). Labels as on the AI Pulse credit panel (README).
CREDIT_SERIES = (
    ("BAMLC0A0CM", "IG OAS"),
    ("BAMLH0A2HYB", "Single-B OAS"),
    ("BAMLH0A3HYC", "CCC OAS"),
)
CREDIT_HISTORY_DAYS = 730                # last 2 years (calendar days before price_as_of_date)
CREDIT_FRESH_BDAYS = 5                   # fresh: last obs within 5 weekdays of price_as_of_date

# Point-in-time verdicts from tools/pit_audit.py (report: tools/PIT_AUDIT.md).
# A history series is put in charts[] only when its verdict is "pass".
PIT_AUDIT_REF = "tools/PIT_AUDIT.md (tools/pit_audit.py, run 2026-12-29 on the 29 Dec cache)"
PIT_STATUS = {
    "fragility_trend_2y":     "fail",
    "regime_history":         "pass",
    "backtest_regime_labels": "pass",
    "robust_z_inputs":        "pass",
    "winsorization_bounds":   "fail",
    "hmm_gmm_labels":         "pass",
    "credit_spreads":         "not_audited",   # raw FRED observations; vintages (ALFRED) not checked
    "correlation_history":    "pass",          # tools/pit_audit.py --only correlation_history (2026-12-29)
}

_VOL_FIELDS = {"vol_21d": "vol21d", "vol_1m_ago": "vol_1m_ago", "vol_ratio": "vol_direction",
               "vol_direction": "vol_direction", "vol_change_pp": "vol_change_pp",
               "dd_1y_high": "drawdown_1y", "sharpe_1y": "sharpe_1y", "rag": "rag_signal"}


# ── small helpers ─────────────────────────────────────────────────────────────

def _f(v):
    """Finite float or None."""
    if v is None:
        return None
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def _x100(v):
    """v * 100 (the same expression the page formats), or None."""
    x = _f(v)
    return None if x is None else x * 100


def _plain(s: str) -> str:
    """HTML text -> plain text (entities decoded, tags dropped)."""
    return _html.unescape(re.sub(r"<[^>]+>", "", str(s)))


def _pages_wording(s: str) -> str:
    """#11d: site.json wording for the universe exclusions: 'pages', not the legacy page's 'tabs'."""
    return re.sub(r"\btab\b", "page", re.sub(r"\btabs\b", "pages", s))


def _clean(o):
    """JSON-safe copy: numpy -> python, non-finite floats -> None, timestamps -> str."""
    if isinstance(o, dict):
        return {str(k): _clean(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [_clean(v) for v in o]
    if isinstance(o, (bool, np.bool_)):
        return bool(o)
    if isinstance(o, (int, np.integer)):
        return int(o)
    if isinstance(o, (float, np.floating)):
        return _f(o)
    if isinstance(o, (pd.Timestamp, _dt.datetime, _dt.date)):
        return str(o.date()) if isinstance(o, (pd.Timestamp, _dt.datetime)) else str(o)
    if o is None or isinstance(o, str):
        return o
    return str(o)


def dumps(payload: dict) -> str:
    """The exact text written to site.json (sorted keys, no NaN/Infinity)."""
    return json.dumps(_clean(payload), sort_keys=True, indent=1, allow_nan=False,
                      ensure_ascii=True) + "\n"


def write_atomic(text: str, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile("wb", dir=path.parent, suffix=".json.tmp", delete=False) as fh:
        fh.write(text.encode("utf-8"))
        tmp = fh.name
    try:
        os.replace(tmp, path)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


# ── definitions registry ─────────────────────────────────────────────────────
# Strings are the site's own wording (index.html footnotes, legends, the About
# disclosures) or the code's docstrings; thresholds come from the code constants.

_CORR_LIM_ADJ = "Returns use adjusted closes, which Yahoo can revise after dividends and splits."
_CORR_LIM_SE = "60 returns give a standard error near 0.13 for a single correlation near zero."


def build_definitions(bk, df, frag_df, facts) -> dict:
    W = getattr(getattr(bk, "ifm23", None), "WEIGHTS", None) or {
        "vol": 0.278, "cvar": 0.264, "dd": 0.188, "trend": 0.118, "corr": 0.103, "volz": 0.049}
    cls_thr = {k: {"watch": v[0], "elevated": v[1], "critical": v[2]}
               for k, v in bk._CLASS_RAG_THRESHOLDS.items()}
    cls_thr["default"] = {"watch": 40, "elevated": 55, "critical": 70}
    fg_defs = facts.get("fg_component_defs") or {}
    data_limits = ("Price and volume data is sourced from Yahoo Finance via yfinance. Data may contain "
                   "errors, gaps, stale prices, or corporate-action anomalies (the download step "
                   "re-fetches a ticker's full history when it detects a corporate-action step).")
    not_predictions = ("Framework scores (fragility, regime, fear & greed, composite) are quantitative "
                       "model outputs derived from historical price and volume data. They describe current "
                       "statistical conditions; they do not predict future prices, returns, or market "
                       "behaviour. Past model performance is not indicative of future results.")
    pillar_defs = {
        "pillar_vol":   ("Volatility", "vol", "20-day annualised realised volatility"),
        "pillar_cvar":  ("Tail risk (CVaR)", "cvar", "60-day Conditional Value-at-Risk / expected shortfall: average loss in the worst 5% of days"),
        "pillar_dd":    ("Drawdown", "dd", "drawdown magnitude from rolling 120-day peak"),
        "pillar_trend": ("Trend", "trend", "distance below 200-day moving average"),
        "pillar_corr":  ("Co-movement", "corr", "60-day correlation to PC1 of the system-wide universe (PC1 fit monthly on a trailing 252-day window)"),
        "pillar_volz":  ("Volume", "volz", "60-day volume z-score, clipped at zero (abnormally high volume only)"),
    }
    d = {
        "price_return": {
            "name": "Return 1D / 1W / 1M / 3M / YTD",
            "formula": "last known close / close n sessions earlier - 1 (1D needs a close on the last session); YTD base = last close on or before 31 Dec of the prior year, at most 7 calendar days before it",
            "window": "1D = 1, 1W = 5, 1M = 21, 3M = 63 NYSE sessions; YTD from the prior year-end close",
            "inputs": ["adjusted close"], "source": "Yahoo Finance", "unit": "pct",
            "limitations": [bk.LEVEL_CHANGE_FOOTNOTE.replace("\u2020 ", ""),
                            "Returns are price return in USD (ETF prices); FX returns reflect USD rate changes",
                            "The 1D column is shown only when the US equity market traded on the last session row (market_open)",
                            data_limits],
        },
        "yield_change_bp": {
            "name": "Yield change", "formula": "(yield now - yield n sessions earlier) x 100, yields in percent",
            "window": "same windows as price_return", "inputs": ["^TNX", "^IRX", "^FVX", "^TYX"],
            "source": "Yahoo Finance", "unit": "bp", "limitations": [],
        },
        "vol21d": {
            "name": "Vol 21D", "formula": "standard deviation of the last 21 daily returns x sqrt(252)",
            "window": "21 returns (NYSE sessions)", "inputs": ["adjusted close"], "source": "Yahoo Finance",
            "unit": "pct", "limitations": ["volatility indices shown N/A (" + ", ".join(bk.VOL_VALUE_EXCLUSIONS) + ")"],
        },
        "vol_1m_ago": {
            "name": "Vol 1M Ago", "formula": "the same on the 21 returns ending 21 sessions earlier",
            "window": "21 returns ending 21 sessions before the last session", "inputs": ["adjusted close"],
            "source": "Yahoo Finance", "unit": "pct", "limitations": [],
        },
        "vol_direction": {
            "name": "Vol direction", "formula": "ratio = Vol 21D / Vol 1M Ago",
            "window": "21 returns vs the 21 returns before them", "inputs": ["vol21d", "vol_1m_ago"],
            "source": "computed", "unit": "ratio",
            "thresholds": [
                {"label": "rising", "rule": f"ratio >= {bk.VOL_RISING_RATIO:.2f}"},
                {"label": "stable", "rule": f"{bk.VOL_EASING_RATIO:.2f} < ratio < {bk.VOL_RISING_RATIO:.2f}"},
                {"label": "easing", "rule": f"ratio <= {bk.VOL_EASING_RATIO:.2f}"},
                {"label": "n/a", "rule": "missing or zero base; volatility indices shown N/A"},
            ],
            "limitations": [],
        },
        "vol_change_pp": {
            "name": "30D change in vol", "formula": "arithmetic difference in pp (Vol 21D - Vol 1M Ago)",
            "window": "as vol_direction", "inputs": ["vol21d", "vol_1m_ago"], "source": "computed",
            "unit": "pp", "limitations": [],
        },
        "rf": {
            "name": "Risk-free rate (Sharpe)",
            "formula": f"trailing {bk.RF_WINDOW_SESSIONS}-session mean of the 13-week bill (^IRX), in percent",
            "window": f"{bk.RF_WINDOW_SESSIONS} sessions", "inputs": ["^IRX"], "source": "Yahoo Finance",
            "unit": "pct", "limitations": [bk.RF_FALLBACK_TEXT],
        },
        "sharpe_1y": {
            "name": "Sharpe", "formula": "1Y excess return / vol: (mean daily return x 252 - rf) / (daily std x sqrt(252), floored at 0.5%), clipped to [-5, 5]",
            "window": "252 sessions", "inputs": ["adjusted close", "rf"], "source": "Yahoo Finance",
            "unit": "ratio", "limitations": ["N/A for " + ", ".join(bk.SHARPE_EXCLUSIONS) + " (yield levels; T-bill ETFs whose total return is almost entirely distributions)"],
        },
        "drawdown_1y": {
            "name": "DD 1Y high", "formula": "last close / highest close of the last 252 sessions - 1 (the current drawdown, not the maximum over a period)",
            "window": "252 sessions", "inputs": ["adjusted close"], "source": "Yahoo Finance", "unit": "pct",
            "limitations": [],
        },
        "rag_signal": {
            "name": "Signal (RAG)",
            "formula": "drawdown from the 1Y high (drawdown_1y) against the instrument's own history of that drawdown: RED below its P10, AMBER below its P30, else GREEN",
            "window": "full cached history (at least 300 observations), 252-session rolling peak",
            "inputs": ["drawdown_1y"], "source": "Yahoo Finance",
            "thresholds": [
                {"label": "RED", "rule": "drawdown_1y < own P10"},
                {"label": "AMBER", "rule": "drawdown_1y < own P30"},
                {"label": "GREEN", "rule": "otherwise"},
                {"label": "fallback", "rule": f"history < 300 observations: RED < {bk._UNIVERSAL_RED*100:.0f}%, AMBER < {bk._UNIVERSAL_AMBER*100:.0f}%, else GREEN"},
                {"label": "AMBER (missing)", "rule": "missing drawdown -> AMBER, so the RED/AMBER/GREEN counts reconcile with the universe size"},
            ],
            "limitations": [bk.SIGNAL_SERIES_NOTE,
                            "The P10/P30 percentiles are taken over the whole cached history (later data included)"],
        },
        "market_tone": {
            "name": "Market tone",
            "formula": "three-way gate over regime score, system fragility and the share of instruments with rising vol",
            "window": "current session", "inputs": ["regime_label", "fragility_score", "vol_direction"],
            "source": "computed",
            "thresholds": [
                {"label": "RISK-ON", "rule": "Regime >= Neutral (score >= 4), Fragility < 55, Rising-risk < 40% of instruments: all three must hold"},
                {"label": "RISK-OFF", "rule": "regime score <= 1 (Crisis) or fragility >= 75"},
                {"label": "MIXED", "rule": "otherwise"},
            ],
            "regime_scores": dict(bk.REGIME_SCORE_MAP),
            "limitations": [],
        },
        "regime_labels": {
            "name": "Regime (state machine, headline)",
            "formula": "Deterministic classifier on ACWI NYSE sessions (20-session vol, drawdown from the 252-session high). Stressed: vol >= 70th pct OR dd <= 30th pct. Crisis: vol >= 90th pct OR dd <= 10th pct. Ex-ante expanding quantiles, shifted t-1.",
            "window": "expanding (from the first ACWI close, deep history spliced in front), 252-session minimum",
            "inputs": ["ACWI"], "source": "Yahoo Finance (data/deep_history/ACWI.csv spliced in front)",
            "thresholds": [
                {"label": "Crisis", "rule": "vol >= expanding P90 or dd <= expanding P10 (through the previous session)"},
                {"label": "Stressed", "rule": "vol >= expanding P70 or dd <= expanding P30"},
                {"label": "Moderate", "rule": "otherwise (internal key 'Calm', shown as Moderate)"},
            ],
            "limitations": [not_predictions],
        },
        "regime_hmm": {
            "name": "Hidden Markov Model (conviction)",
            "formula": "3-state Gaussian HMM on [returns, vol, dd]. Walk-forward retrain every 21 days. Probabilities = filtered posterior over the trailing 252 rows (data to today only).",
            "window": "expanding training window, 504-row minimum", "inputs": ["ACWI"],
            "source": "Yahoo Finance", "limitations": [],
        },
        "regime_gmm": {
            "name": "Gaussian Mixture (cross-validation)",
            "formula": "3-component GMM on [returns, vol, dd]. Walk-forward retrain every 21 days.",
            "window": "expanding training window, 252-row minimum", "inputs": ["ACWI"],
            "source": "Yahoo Finance", "limitations": [],
        },
        "model_agreement": {
            "name": "Model agreement",
            "formula": "Consensus: union-of-risk, most severe model call wins. Agreement: count of models on the consensus call.",
            "window": "current session", "inputs": ["regime_labels", "regime_hmm", "regime_gmm"],
            "source": "computed", "limitations": [],
        },
        "fragility_score": {
            "name": "Fragility score",
            "formula": "v2.3 engine: six pillars, each a robust z-score (trailing 252-day median and MAD, +/-4 clip), weighted sum, 10-day EWMA, 100 x logistic -> 0..100",
            "window": "pillar windows 20 to 252 days; robust z 252 days",
            "inputs": ["adjusted close", "volume", "FRED levels (system context)"],
            "source": "Yahoo Finance; FRED", "unit": "score 0-100",
            "weights": {k: float(v) for k, v in W.items()},
            "limitations": ["Fragility tracks price stress characteristics, not the safety or quality of an instrument. A safe-haven asset can show elevated fragility when its price is declining.",
                            "FX pairs: excluded; FX is used as system-context only (correlation-pillar PC1 fitting), not directly scored.",
                            "Yield tickers (^TNX etc.): excluded; not in the v2.3 engine's scored universe.",
                            "Returns are winsorized at whole-sample 0.1% / 99.9% per-instrument bounds (data/winsorization_report.csv) before the pillars are computed.",
                            not_predictions],
        },
        "fragility_band": {
            "name": "Fragility status (per instrument)",
            "formula": "score against the class thresholds (critical / elevated / watch); LOW = below watch",
            "window": "last session row", "inputs": ["fragility_score"], "source": "computed",
            "thresholds_by_class": cls_thr, "limitations": [],
        },
        "fragility_system": {
            "name": "System fragility",
            "formula": "median fragility score across the v2.3 native scored names on the last session row",
            "window": "last session row", "inputs": ["fragility_score"], "source": "computed",
            "thresholds": [{"label": "CRITICAL", "rule": "score >= 70"}, {"label": "ELEVATED", "rule": "55 <= score < 70"},
                           {"label": "WATCH", "rule": "40 <= score < 55"}, {"label": "LOW", "rule": "score < 40"}],
            "limitations": [],
        },
        "fragility_pillar_contribution": {
            "name": "Pillar contribution",
            "formula": "Pillar numbers are contribution points = pillar weight x robust z-score x 100; positive = above-average stress",
            "window": "last valid value per pillar", "inputs": ["fragility_score"], "source": "computed",
            "limitations": ["Top Driver = highest contributing pillar"],
        },
        "fragility_validation": {
            "name": "Fragility validation T1 / T2",
            "formula": "T1: Spearman IC of the composite score vs forward drawdown; T2: IC gain of the weighted composite over the equal-weight baseline (run_validation() in the same compute run)",
            "window": "full panel", "inputs": ["fragility_score", "adjusted close"], "source": "computed",
            "limitations": [],
        },
        "fear_greed": {
            "name": "Fear & Greed index",
            "formula": "equal-weighted mean of the available components (0-100)",
            "window": "per component", "inputs": [f"fg_{_slug(k)}" for k in fg_defs], "source": "Yahoo Finance",
            "unit": "score 0-100",
            "thresholds": [{"label": "Extreme Fear", "rule": "score <= 25"}, {"label": "Fear", "rule": "25 < score <= 45"},
                           {"label": "Neutral", "rule": "45 < score <= 55"}, {"label": "Greed", "rule": "55 < score <= 75"},
                           {"label": "Extreme Greed", "rule": "score > 75"}],
            "limitations": ["Volatility, Momentum, Safe Haven, Junk Bonds and Term Structure are percentile ranks of today's reading in its own history (full history; Term Structure the last 504 sessions); Breadth and Strength are raw shares of instruments.",
                            "Bands as computed by compute_fear_greed() (FG_BAND_EDGES); the index.html footnote states the same rule."],
        },
        "rankable": {
            "name": "Rankable instrument",
            "formula": "not in RANKING_EXCLUSIONS (computed vol proxies, yield indices, volatility instruments, FX pairs)",
            "window": "n/a", "inputs": [], "source": "code constant", "excluded": list(bk.RANKING_EXCLUSIONS),
            "limitations": [],
        },
        "perf_best_worst": {
            "name": "Group Best / Worst",
            "formula": "highest and lowest 1M value in the group (RATES: 1M bp change); FX: none (pairs are quoted both ways, so a higher number is not comparable across rows)",
            "window": "1M (21 sessions)", "inputs": ["price_return", "yield_change_bp"], "source": "computed",
            "limitations": [],
        },
        "group_median": {
            "name": "Group median",
            "formula": "median over the cells shown (N/A and missing excluded); n of N when some are excluded",
            "window": "as the field", "inputs": [], "source": "computed", "limitations": [],
        },
        "stress_rank": {
            "name": "Stress percentile",
            "formula": "the higher of two whole-sample percentiles of the instrument's own history: 20-row annualised vol (higher = more stressed) and drawdown from the 252-row peak (deeper = more stressed)",
            "window": "whole cached history (calendar panel, weekend and holiday rows carried forward)",
            "inputs": ["adjusted close"], "source": "Yahoo Finance",
            "limitations": ["The regime state machine uses ACWI alone, on NYSE sessions; this ranking is not one of its inputs."],
        },
        "opp_score": {
            "name": "Opportunity score (BK Composite)",
            "formula": "0.30 x Mom + 0.25 x Frag Inv + 0.20 x Fit + 0.15 x Signal + 0.10 x Vol, each factor 0-100",
            "window": "momentum 21 / 63 / 126 rows of the calendar panel", "inputs": ["fragility_score", "rag_signal", "vol21d", "vol_1m_ago", "regime_labels"],
            "source": "computed",
            "factors": {
                "mom": "percentile rank, within the scored names, of the blended return over 21 / 63 / 126 daily rows (weights 0.2 / 0.5 / 0.3)",
                "frag_inv": "100 minus the fragility score",
                "regime_fit": "regime-fit matrix: bucket x current regime",
                "signal": "RAG signal mapped to score: GREEN=100, AMBER=50, RED=0",
                "vol_trend": "100 if Vol 21D < Vol 1M Ago, else 0 (50 when either is missing)",
            },
            "weights": {"mom": 0.30, "frag_inv": 0.25, "regime_fit": 0.20, "signal": 0.15, "vol_trend": 0.10},
            "limitations": ["Scored universe = the instruments with a Fragility score.",
                            "The rows are on the calendar panel passed in (weekend rows included), so the windows are about 3 / 9 / 18 weeks, not 1M / 3M / 6M.",
                            "Specific instruments named are the highest-scoring instrument in each bucket on the composite metric as of today. They are not recommendations."],
        },
        "opp_screens": {
            "name": "Signal screens",
            "formula": "REDUCE: fragility >= 70 and regime fit <= 25. INCREASE: regime fit >= 75, fragility <= 55, RAG GREEN, ranked by Opportunity score. CONTRARIAN: F&G <= 25 and 3M return < -10%. TOP RISKS: CRITICAL or ELEVATED fragility. Rankable names only, at most 5 each.",
            "window": "current session", "inputs": ["opp_score", "fragility_score", "rag_signal", "fear_greed"],
            "source": "computed", "limitations": [],
        },
        "risk_appetite_score": {
            "name": "Risk Appetite Score",
            "formula": "0.35 x regime score/5 x 100 + 0.30 x (100 - system fragility) + 0.20 x F&G (pre-D9 VIXY volatility input) + 0.15 x (100 - vol percentile)",
            "window": "current session; vol percentile over the last 252 rows",
            "inputs": ["regime_labels", "fragility_system", "fear_greed"], "source": "computed",
            "thresholds": [{"label": "Risk-On", "rule": "RAS >= 75"}, {"label": "Mild Risk-On", "rule": "55 <= RAS < 75"},
                           {"label": "Neutral", "rule": "40 <= RAS < 55"}, {"label": "Defensive", "rule": "25 <= RAS < 40"},
                           {"label": "Risk-Off", "rule": "RAS < 25"}],
            "limitations": ["Illustrative methodology output: not a portfolio recommendation."],
        },
        "rag_share_stressed": {
            "name": "Share of instruments with an AMBER or RED signal",
            "formula": "(RED + AMBER) / instruments in the class x 100", "window": "current session",
            "inputs": ["rag_signal"], "source": "computed", "unit": "pct", "limitations": [],
        },
        "credit_oas": {
            "name": "Option-adjusted spread (ICE BofA)",
            "formula": "FRED observation (percent) x 100", "window": "daily, last 2 years",
            "inputs": [s for s, _ in CREDIT_SERIES], "source": "FRED (tools/fragility_migration/fred_manual/<ID>.csv)",
            "unit": "bp",
            "thresholds": [{"label": "fresh", "rule": f"last observation within {CREDIT_FRESH_BDAYS} weekdays of price_as_of_date"}],
            "limitations": ["The three series are read from the stored CSVs; tools/refresh_fred_manual.py (CREDIT_CODES) refreshes them before each daily run, keeping older rows (FRED serves a rolling window)."],
        },
        "corr_window": {
            "name": "Rolling cross-asset correlation",
            "formula": (f"Pearson correlation of simple session returns (pct_change, no fill) on the pairwise-complete "
                        f"returns among the last {CORR_WINDOW}; null when fewer than {CORR_MIN_OBS} joint observations"),
            "window": f"{CORR_WINDOW} NYSE sessions ending at the as-of session (now, {CORR_LAGS[0]} and {CORR_LAGS[1]} sessions earlier)",
            "inputs": ["adjusted close of the 20 HEATMAP_ORDER names (NYSE session panel)"], "source": "Yahoo Finance",
            "unit": "correlation", "limitations": [_CORR_LIM_ADJ, _CORR_LIM_SE],
        },
        "corr_pair_change": {
            "name": "Change in pair correlation",
            "formula": (f"delta = r_now - r_{CORR_LAGS[0]}; dz = atanh(r_now) - atanh(r_{CORR_LAGS[0]}) "
                        f"(r clipped to +/-{CORR_CLIP}); top {CORR_TOP_N} increases and decreases by delta"),
            "window": f"two {CORR_WINDOW}-return windows {CORR_LAGS[0]} sessions apart",
            "inputs": ["corr_window"], "source": "computed", "unit": "correlation points",
            "limitations": [_CORR_LIM_ADJ, _CORR_LIM_SE,
                            f"The two windows share {CORR_WINDOW - CORR_LAGS[0]} of {CORR_WINDOW} returns."],
        },
        "pc1_share": {
            "name": "First principal component share",
            "formula": "largest eigenvalue of the correlation matrix / number of names; null if the matrix has a null",
            "window": f"{CORR_WINDOW} sessions (same matrix as corr_window)", "inputs": ["corr_window"],
            "source": "computed", "unit": "ratio",
            "limitations": [_CORR_LIM_ADJ, _CORR_LIM_SE],
        },
        "corr_noise_rule": {
            "name": "Pair change flag",
            "formula": f"flagged when |dz| > {CORR_Z} * sqrt(2 / (n - 3)), n = the smaller n_obs of the two windows",
            "window": f"two {CORR_WINDOW}-return windows {CORR_LAGS[0]} sessions apart", "inputs": ["corr_pair_change"],
            "source": "computed",
            "thresholds": [{"label": "flagged", "rule": f"|dz| > {CORR_Z} * sqrt(2 / (n - 3))"}],
            "limitations": [_CORR_LIM_ADJ, _CORR_LIM_SE,
                            (f"Conservative: the rule treats the two windows as independent samples, but they "
                             f"overlap by {CORR_WINDOW - CORR_LAGS[0]} of {CORR_WINDOW} returns, so the true sampling "
                             f"variance of dz is smaller and fewer pairs are flagged than a test on independent windows would.")],
        },
        "with_price_data": {
            "name": "Instruments with price data",
            "formula": "tracked instruments with a close on one of the last 6 session rows (the 5-row carry-forward bound of compute_metrics)",
            "window": "last 6 sessions", "inputs": ["adjusted close"], "source": "Yahoo Finance", "limitations": [],
        },
    }
    d["trend_20d"] = {
        "name": "Trend 20D",
        "formula": "(close / first of the last 20 session closes - 1) x 100, one value per session (2 dp)",
        "window": "last 20 NYSE sessions", "inputs": ["adjusted close"], "source": "Yahoo Finance", "unit": "pct",
        "limitations": ["each line is drawn on its own vertical scale",
                        "fewer than 20 valid closes in the window: no line"],
    }
    d["regime_statistics"] = {
        "name": "Regime statistics",
        "formula": "per regime over the labelled history: sessions, percent of sessions (1 dp), spells (runs of consecutive sessions with the same label), mean and median spell length",
        "window": "full labelled history (regime_history.first_label_date to last_label_date)",
        "inputs": ["regime_labels"], "source": "computed",
        "limitations": ["Lengths in NYSE sessions."],
    }
    d["crisis_episodes"] = {
        "name": "Crisis episodes",
        "formula": "Drawdown from the 252-session high: first close below \u221215% to the first close at or above \u221210%, both counted; at least 5 sessions (MIN_EPISODE_DAYS = 5). Peak DD = the deepest drawdown in the episode.",
        "window": "full ACWI session history (deep history spliced in front)",
        "inputs": ["ACWI"], "source": "Yahoo Finance (data/deep_history/ACWI.csv spliced in front)",
        "limitations": ["The first episode is measured from ACWI\u2019s first close, not from a full 252-session high."],
    }
    d["what_changed"] = {
        "name": "What changed since the previous session",
        "formula": ("Current value minus the value in the previously published file for the previous price date; "
                    "events list state changes only. The comparison is between the two most recent price dates "
                    "published (a re-run on the same price date keeps the earlier comparison)."),
        "window": "two most recent published price dates",
        "inputs": ["fragility system score and band", "fragility band counts", "Fear & Greed score and label",
                   "RAG counts", "regime label and days in regime", "market tone", "CRITICAL band members"],
        "source": "previous published site.json",
        "limitations": ["Not shown when the data are stale or no earlier file exists"],
    }
    for k, txt in fg_defs.items():
        d[f"fg_{_slug(k)}"] = {"name": f"F&G {k}", "formula": txt, "window": "see formula",
                               "inputs": [], "source": "Yahoo Finance", "unit": "score 0-100",
                               "limitations": []}
    for pk, (nm, wk, txt) in pillar_defs.items():
        d[pk] = {"name": nm, "formula": txt, "window": "see formula", "inputs": ["adjusted close", "volume"],
                 "source": "Yahoo Finance", "weight": float(W.get(wk, 0.0)), "limitations": []}
    return d


def _slug(s: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", str(s).lower()).strip("_")


# ── sections ─────────────────────────────────────────────────────────────────

def _section_label(bk, sec):
    return bk.SECTION_LABELS.get(sec, sec)


def _quote_direction(bk, ticker, name):
    if ticker not in bk.FX_CCY_MAP or not str(ticker).endswith(("=X", ".NYB")):
        return None
    m = re.search(r"\(([^)]*)\)", str(name))
    return m.group(1) if m else None


def _perf_cell(bk, row, col):
    v, is_bp = bk._perf_value(row, col)
    return {"value": _f(v) if is_bp else _x100(v), "unit": "bp" if is_bp else "pct"}


TREND_POINTS = 20


def _trend_20d(spark):
    """The legacy sparkline series (compute_metrics() 'spark': (close / first - 1) * 100 over the last
    20 session rows) rounded to 2 dp; [] unless all 20 points are present and finite."""
    if spark is None or isinstance(spark, float):
        return []
    vals = [_f(v) for v in list(spark)]
    if len(vals) != TREND_POINTS or any(v is None for v in vals):
        return []
    return [round(v, 2) for v in vals]


def _fmt_day(x):
    """'2009-04-24' -> '24 Apr 2009' (the Regime tab's _fmt_d)."""
    try:
        return pd.Timestamp(x).strftime("%d %b %Y").lstrip("0")
    except Exception:
        return ""


def build_regime_history(bk, regime_data):
    """Regime statistics and crisis episodes: the same compute_regime() objects the Regime tab prints
    (stats, episodes, first / last label date, world_history), and its header / note text."""
    if not regime_data or not regime_data.get("stats"):
        return None
    disp = {"Calm": "Moderate"}
    stats = []
    for key in ("Calm", "Stressed", "Crisis"):
        rs = regime_data["stats"].get(key, {})
        stats.append({"key": key, "label": disp.get(key, key), "sessions": rs.get("days", 0),
                      "pct_time": rs.get("pct", 0), "spells": rs.get("spells", 0),
                      "mean_length": rs.get("avg_duration", 0), "median_length": rs.get("median_duration", 0)})
    episodes = [{"start": ep.get("start"), "end": ep.get("end"),
                 "range": _plain(ep.get("range") or f"{ep.get('start')} &rarr; {ep.get('end')}"),
                 "sessions": ep.get("sessions", 0), "peak_dd_pct": ep.get("depth")}
                for ep in regime_data.get("episodes") or []]
    first, last = regime_data.get("first_label_date"), regime_data.get("last_label_date")
    wh = regime_data.get("world_history", {}) or {}
    span = None
    if first and last:
        span = (pd.Timestamp(last) - pd.Timestamp(first)).days / 365.25
        years_label = f"{_fmt_day(first).upper()} TO {_fmt_day(last).upper()} ({span:.1f} YEARS)"
    else:
        years_label = "HISTORY"
    if wh.get("factor"):
        note = (f"First labelled session {_fmt_day(first)}. ACWI closes from {_fmt_day(wh.get('first_close'))}: "
                f"deep history to {_fmt_day(wh.get('cache_start'))} scaled by {wh['factor']:.4f} "
                f"(median price ratio over the first {wh.get('n_overlap', 0)} overlapping sessions), cache after.")
    else:
        note = (f"First labelled session {_fmt_day(first)}. ACWI closes from {_fmt_day(wh.get('first_close'))} (cache only)."
                if first else "")
    return {
        "as_of": last, "first_label_date": first, "last_label_date": last, "span_years": span,
        "years_label": years_label, "history_note": note,
        "world_history": {"first_close": wh.get("first_close"), "cache_start": wh.get("cache_start"),
                          "factor": wh.get("factor"), "n_overlap": wh.get("n_overlap")},
        "stats": stats, "episodes": episodes, "episodes_order": "chronological (the Regime tab lists newest first)",
        "pit_status": PIT_STATUS.get("regime_history"),
        "rules": {"stats": "regime_statistics", "episodes": "crisis_episodes"},
    }


def build_performance(bk, df, facts):
    cols = (("1D", "ret_1d"), ("1W", "ret_1w"), ("1M", "ret_1m"), ("3M", "ret_3m"), ("YTD", "ret_ytd"))
    rows = []
    for _, r in df.iterrows():
        rows.append({
            "ticker": r["ticker"], "name": r["name"], "class_key": r["section"],
            "class_label": _section_label(bk, r["section"]), "currency": r.get("currency", "USD"),
            "level_change": r["ticker"] in bk.LEVEL_CHANGE_TICKERS,
            "returns": {lbl: _perf_cell(bk, r, c) for lbl, c in cols},
            "rag": str(r["rag_label"]).strip(),
            "quote_direction": _quote_direction(bk, r["ticker"], r["name"]),
            "trend_20d": _trend_20d(r.get("spark")),
        })
    bw = facts.get("perf_best_worst") or {}
    by_tk = df.set_index("ticker")
    groups = []
    for sec in df["section"].unique():
        n = int((df["section"] == sec).sum())
        g = {"class_key": sec, "class_label": _section_label(bk, sec), "n": n,
             "best": None, "worst": None, "rule": "perf_best_worst"}
        e = bw.get(sec)
        if e:
            for side in ("best", "worst"):
                rr = by_tk.loc[e[side]]
                rr = rr.copy(); rr["ticker"] = e[side]
                cell = _perf_cell(bk, rr, "ret_1m")
                g[side] = {"ticker": e[side], "name": rr["name"], "value": cell["value"], "unit": cell["unit"]}
        elif sec == "FX":
            g["note"] = "Mixed quote conventions"
        groups.append(g)
    return {
        "one_day_column_shown": bool(facts.get("market_open", True)),
        "fields": {"returns": "price_return", "returns[unit=bp]": "yield_change_bp", "rag": "rag_signal",
                   "trend_20d": "trend_20d"},
        "rows": rows, "groups": groups,
    }


def build_risk(bk, df, facts, regime_data):
    rows = []
    for _, r in df.iterrows():
        tk = r["ticker"]
        vol_na = tk in bk.VOL_VALUE_EXCLUSIONS
        nv, av = _f(r.get("vol_20d")), _f(r.get("vol_1m_ago"))
        ratio = None if (vol_na or nv is None or av is None or av <= 0) else nv / av
        rows.append({
            "ticker": tk, "name": r["name"], "class_key": r["section"],
            "vol_21d": None if vol_na else _x100(nv),
            "vol_1m_ago": None if vol_na else _x100(av),
            "vol_ratio": ratio,
            "vol_direction": bk.vol_direction_of_row(r),
            "vol_change_pp": None if (vol_na or nv is None or av is None) else (nv - av) * 100,
            "dd_1y_high": _x100(r.get("max_dd")),
            "sharpe_1y": None if tk in bk.SHARPE_EXCLUSIONS else _f(r.get("sharpe")),
            "rag": str(r["rag_label"]).strip(),
            "shown_na": [f for f, cond in (("vol_21d", vol_na), ("vol_1m_ago", vol_na),
                                            ("vol_direction", vol_na), ("vol_change_pp", vol_na),
                                            ("sharpe_1y", tk in bk.SHARPE_EXCLUSIONS)) if cond],
        })
    groups = []
    for sec, cells in (facts.get("risk_group_cells") or {}).items():
        def _m(vals, scale):
            med, n = bk._median_shown(vals)
            return {"median": None if med is None else med * scale, "n": n, "n_total": cells["n"]}
        groups.append({"class_key": sec, "class_label": _section_label(bk, sec), "n_total": cells["n"],
                       "vol_21d": _m(cells["vol"], 100), "dd_1y_high": _m(cells["dd"], 100),
                       "sharpe_1y": _m(cells["sharpe"], 1), "rule": "group_median"})
    vdc = bk.vol_direction_counts(df)
    na_tk = [t for t in vdc["na_tickers"] if t is not None]
    rf = _f(df.attrs.get("rf"))
    rf_text = bk._rf_text(df)
    sr = (regime_data or {}).get("stress_ranking") or {}
    shown = len((regime_data or {}).get("stress_contributors") or [])
    srows = []
    for i, x in enumerate(sr.get("rows") or [], 1):
        srows.append({"rank": i, "ticker": x["ticker"], "name": x["name"], "class_key": x["section"],
                      "class_label": bk.stress_class_label(x["section"]), "stress_pct": _f(x["stress"]),
                      "vol_pct": _f(x["vol_pct"]), "dd_pct": _f(x["dd_pct"]),
                      "cur_vol_pct": _f(x["cur_vol"]), "cur_dd_pct": _f(x["cur_dd"]),
                      "driver": x["driver"], "hist_start": x.get("hist_start")})
    return {
        "fields": dict(_VOL_FIELDS),
        "rows": rows, "groups": groups,
        "rf": {"value_pct": None if rf is None else rf * 100, "text": rf_text,
               "source": "fallback" if rf_text == bk.RF_FALLBACK_TEXT else "^IRX", "rule": "rf"},
        "vol_direction_counts": {"rising": vdc["rising"], "stable": vdc["stable"], "easing": vdc["easing"],
                                 "n_a": len(na_tk), "n_a_tickers": na_tk, "rule": "vol_direction"},
        "stress": {"rows": srows, "n_ranked": sr.get("n_ranked", len(srows)), "shown_top_n": shown,
                   "cut_text": bk.stress_cut_text(sr, top_n=shown or 7),
                   "hist_start": sr.get("hist_start"), "excluded": list(sr.get("excluded") or []),
                   "rule": "stress_rank"},
    }


def _band(score, thr=(40, 55, 70)):
    if score is None:
        return None
    w, e, c = thr
    return "CRITICAL" if score >= c else "ELEVATED" if score >= e else "WATCH" if score >= w else "LOW"


def build_fragility(bk, frag_df, facts):
    if frag_df is None or frag_df.empty:
        return {"rows": [], "band_counts": None, "system": None, "validation": None}
    a = frag_df.attrs
    PL = facts.get("frag_pillar_labels") or {}
    drivers = facts.get("frag_top_driver") or {}
    rows = []
    for _, r in frag_df.iterrows():
        rows.append({
            "ticker": r["ticker"], "name": r["name"], "class_key": r["section"],
            "score": _f(r["fragility"]), "band": r["rag"],
            "pillars": {k.replace("pillar_", ""): _f(r.get(k)) for k in
                        ("pillar_dd", "pillar_vol", "pillar_cvar", "pillar_trend", "pillar_corr", "pillar_volz")},
            "top_driver": drivers.get(r["ticker"]),
            "shown_in_table": r["section"] != "FX",
        })
    counts = {b: int((frag_df["rag"] == b).sum()) for b in ("CRITICAL", "ELEVATED", "WATCH", "LOW")}
    counts["total"] = int(facts.get("frag_n_scored", frag_df["fragility"].notna().sum()))
    groups = []
    for sec, cells in (facts.get("frag_group_cells") or {}).items():
        med, n = bk._median_shown(cells["score"])
        top = frag_df[frag_df["ticker"] == cells["top"]].iloc[0]
        groups.append({"class_key": sec, "class_label": _section_label(bk, sec), "n_total": cells["n"],
                       "score": {"median": med, "n": n, "n_total": cells["n"]},
                       "highest": {"ticker": cells["top"], "name": top["name"], "score": _f(top["fragility"])},
                       "rule": "group_median"})
    v23 = getattr(bk, "_V23_OUTPUT_CACHE", {}).get(bk._v23_data_dir()) if hasattr(bk, "_v23_data_dir") else None
    validation = None
    if v23 is not None and getattr(bk, "ifm23", None) is not None:
        try:
            validation = dict(bk.ifm23._t1_t2_from_run(v23.get("validation")))
            validation["rule"] = "fragility_validation"
        except Exception as e:
            validation = {"error": str(e)}
    return {
        "fields": {"score": "fragility_score", "band": "fragility_band", "pillars": "fragility_pillar_contribution",
                   "top_driver": "fragility_pillar_contribution"},
        "rows": rows,
        "pillar_labels": {k.replace("pillar_", ""): v for k, v in PL.items()},
        "band_counts": counts,
        "top5_rankable": [t for t in frag_df[frag_df["ticker"].apply(bk.is_rankable)].head(5)["ticker"]],
        "system": {"score": _f(a.get("system_score")), "band": a.get("regime"),
                   "as_of": a.get("as_of"), "n_system": a.get("n_system"), "rule": "fragility_system"},
        "groups": groups,
        "validation": validation,
    }


def build_opportunities(bk, df, frag_df, facts):
    scores = facts.get("opp_scores") or {}
    factors = facts.get("opp_factors") or {}
    names = dict(zip(df["ticker"], df["name"]))
    if frag_df is not None and not frag_df.empty:
        names.update({t: n for t, n in zip(frag_df["ticker"], frag_df["name"]) if t not in names})
    regime = facts.get("regime")
    rows = []
    for tk, sc in sorted(scores.items(), key=lambda kv: (-kv[1], kv[0])):
        fx = factors.get(tk) or {}
        rows.append({"ticker": tk, "name": names.get(tk), "bucket": bk.INSTRUMENT_BUCKETS.get(tk),
                     "score": _f(sc), "factors": {k: _f(fx.get(k)) for k in
                                                  ("mom", "frag_inv", "regime_fit", "signal", "vol_trend")},
                     "regime_fit": _f(fx.get("regime_fit")), "rankable": bk.is_rankable(tk)})
    picks = {}
    for b, p in (facts.get("alloc_picks") or {}).items():
        picks[b] = None if not p else {"ticker": p[0], "score": _f(p[1])}
    return {
        "regime_used": regime, "rule": "opp_score",
        "rows": rows,
        "screens": {
            "rule": "opp_screens",
            "increase": [{"ticker": t, "name": n, "opp_score": _f(s), "fragility": _f(f), "regime_fit": rf}
                         for n, t, s, f, rf in facts.get("increase_items") or []],
            "reduce": [{"ticker": t, "name": n, "fragility": _f(f), "regime_fit": rf}
                       for n, t, f, rf in facts.get("reduce_items") or []],
            "contrarian": [{"ticker": t, "name": n, "ret_3m_pct": _f(r3)}
                           for n, t, r3 in facts.get("contrarian_items") or []],
            "top_risks": list(facts.get("top_risks") or []),
        },
        "allocation": {
            "rule": "risk_appetite_score",
            "ras_score": _f(facts.get("ras_score")), "ras_label": facts.get("ras_label"),
            "inputs": {"regime": regime, "fragility_system": _f(facts.get("frag_sys")),
                       "fear_greed_ras_input": _f(facts.get("fg_ras")), "vol_percentile": _f(facts.get("vol_pct"))},
            "weights_pct": dict(facts.get("bucket_weights") or {}),
            "picks": picks,
        },
    }


def build_overview(bk, df, frag_df, regime_data, fg_data, facts, performance):
    rd = regime_data or {}
    disp = {"Calm": "Moderate"}
    reg = rd.get("regime", "Calm")
    nr = int((df["rag_label"].str.strip() == "RED").sum())
    na = int((df["rag_label"].str.strip() == "AMBER").sum())
    ng = int((df["rag_label"].str.strip() == "GREEN").sum())
    rising = facts.get("rising_count")
    fa = frag_df.attrs if frag_df is not None and not frag_df.empty else {}
    fg = fg_data or {}
    comps = []
    for nm, c in (fg.get("details") or {}).items():
        comps.append({"id": f"fg_{_slug(nm)}", "name": nm, "score": _f(c.get("score")),
                      "reading": c.get("value"), "n_instruments": c.get("n_instruments"),
                      "rule": f"fg_{_slug(nm)}"})
    by_tk = df.set_index("ticker")

    def _mv(tks):
        return [{"ticker": t, "name": by_tk.loc[t, "name"], "ret_21d_pct": _x100(by_tk.loc[t, "ret_1m"])}
                for t in tks]
    probs = rd.get("hmm_probs") or None
    return {
        "header": {"n_instruments": bk.N_INSTRUMENTS, "price_date": facts.get("price_date"),
                   "market_open": bool(facts.get("market_open", True))},
        "market_tone": {
            "label": facts.get("tone"), "rule": "market_tone",
            "inputs": {"regime": reg, "regime_score": bk.REGIME_SCORE_MAP.get(reg, 3),
                       "fragility_system": _f(fa.get("system_score")), "rising_count": rising,
                       "total_instruments": int(len(df)),
                       "rising_share_pct": None if not len(df) or rising is None else rising / len(df) * 100},
        },
        "regime": {
            "label": disp.get(reg, reg), "label_internal": reg, "rule": "regime_labels",
            "days_in_regime": rd.get("days_in_regime"), "since": rd.get("regime_since"),
            "model_agreement": rd.get("model_agreement"), "models_available": rd.get("models_available"),
            "consensus": disp.get(rd.get("consensus"), rd.get("consensus")),
            "models": {"state_machine": disp.get(reg, reg),
                       "hmm": disp.get(rd.get("hmm_regime"), rd.get("hmm_regime")),
                       "gmm": disp.get(rd.get("gmm_regime"), rd.get("gmm_regime"))},
            "hmm_probs_pct": None if not probs else {
                "moderate": _x100(probs.get("p_calm")), "stressed": _x100(probs.get("p_stressed")),
                "crisis": _x100(probs.get("p_crisis")), "entropy": _f(probs.get("entropy"))},
            "drivers": dict(rd.get("drivers") or {}),
            "agreement_rule": "model_agreement",
        },
        "fragility": {"system_score": _f(fa.get("system_score")), "band": fa.get("regime"),
                      "as_of": fa.get("as_of"), "n_system": fa.get("n_system"), "rule": "fragility_system"},
        "fear_greed": {"score": _f(fg.get("score")), "score_displayed": int(round(fg.get("score", 50))) if fg else None,
                       "label": fg.get("label"), "n_components": fg.get("n_components"),
                       "components": comps, "rule": "fear_greed"},
        "rag_counts": {"red": nr, "amber": na, "green": ng, "total": int(len(df)), "rule": "rag_signal"},
        "gainers_21d": _mv(facts.get("gainers_1m") or []),
        "laggards_21d": _mv(facts.get("laggards_1m") or []),
        "movers_rule": "rankable",
    }


def build_credit(price_as_of: str, fred_dir: Path = FRED_DIR) -> dict:
    out = []
    pa = pd.Timestamp(price_as_of)
    start = pa - pd.Timedelta(days=CREDIT_HISTORY_DAYS)
    for sid, label in CREDIT_SERIES:
        item = {"id": sid, "name": label, "unit": "bp", "source": f"FRED {sid}",
                "last_obs_date": None, "fresh": False, "weekdays_before_price_date": None, "points": []}
        p = fred_dir / f"{sid}.csv"
        try:
            s = pd.read_csv(p)
            s.columns = ["date", "value"]
            s["date"] = pd.to_datetime(s["date"])
            s["value"] = pd.to_numeric(s["value"], errors="coerce")
            s = s.dropna().sort_values("date")
            s = s[s["date"] <= pa]
            if not s.empty:
                last = s["date"].iloc[-1]
                gap = int(np.busday_count(last.date(), pa.date()))
                item["last_obs_date"] = str(last.date())
                item["weekdays_before_price_date"] = gap
                item["fresh"] = gap <= CREDIT_FRESH_BDAYS
                h = s[s["date"] >= start]
                item["points"] = [[str(d.date()), round(float(v) * 100, 2)] for d, v in zip(h["date"], h["value"])]
        except Exception as e:
            item["error"] = f"{type(e).__name__}: {e}"
        out.append(item)
    return {"rule": "credit_oas", "pit_status": PIT_STATUS["credit_spreads"], "series": out}


# ── correlation (Risk page: change in cross-asset correlation) ──────────────────
CORR_WINDOW = 60                         # returns per window
CORR_MIN_OBS = 50                        # pairwise-complete returns needed for a value
CORR_LAGS = (21, 63)                     # sessions before "now"
CORR_HISTORY_SESSIONS = 504
CORR_TOP_N = 5
CORR_Z = 1.96
CORR_CLIP = 0.999999
CORR_EQUITY_BLOCK = 8                    # first 8 HEATMAP_ORDER names (EQ bloc)
CORR_EX = "VXX"                          # excluded from avg_ex_vxx


def corr_returns(prices_td: pd.DataFrame, order) -> pd.DataFrame:
    """Simple session returns (no fill) of the HEATMAP_ORDER names present, in that order."""
    tickers = [t for t in order if t in prices_td.columns]
    return prices_td[tickers].astype(float).pct_change(fill_method=None)


def corr_window_matrix(rets: pd.DataFrame, pos: int):
    """(corr, n_obs) on the CORR_WINDOW returns ending at row `pos` (pairwise-complete;
    NaN where fewer than CORR_MIN_OBS joint observations)."""
    w = rets.iloc[max(0, pos - CORR_WINDOW + 1): pos + 1]
    m = w.notna().astype(float)
    n = m.T.dot(m)
    return w.corr(min_periods=CORR_MIN_OBS), n


def _upper(a: np.ndarray, idx=None):
    k = a.shape[-1]
    iu = np.triu_indices(k, 1)
    if idx is not None:
        sel = np.zeros((k, k), dtype=bool)
        sel[np.ix_(idx, idx)] = True
        keep = sel[iu]
        iu = (iu[0][keep], iu[1][keep])
    return a[..., iu[0], iu[1]]


def _nanmean_last(v: np.ndarray):
    cnt = np.sum(~np.isnan(v), axis=-1)
    tot = np.nansum(v, axis=-1)
    with np.errstate(invalid="ignore", divide="ignore"):
        out = tot / cnt
    return np.where(cnt > 0, out, np.nan)


def corr_summary_arrays(C: np.ndarray, tickers) -> dict:
    """Summary statistics for one matrix (k x k) or a stack (T x k x k); NaN = missing."""
    k = len(tickers)
    up = _upper(C)
    ex = [i for i, t in enumerate(tickers) if t != CORR_EX]
    eq = list(range(min(CORR_EQUITY_BLOCK, k)))
    with np.errstate(invalid="ignore"):
        abs_up = np.abs(up)
    any_nan = np.isnan(C).reshape(C.shape[:-2] + (-1,)).any(axis=-1)
    Cz = np.where(np.isnan(C), 0.0, C)
    ev = np.linalg.eigvalsh(Cz)[..., -1] / k if k else np.nan
    return {
        "avg_pairwise_signed": _nanmean_last(up),
        "avg_pairwise_abs": _nanmean_last(abs_up),
        "avg_ex_vxx": _nanmean_last(_upper(C, ex)),
        "equity_block_avg": _nanmean_last(_upper(C, eq)),
        "pc1_share": np.where(any_nan, np.nan, ev),
        "n_pairs": np.sum(~np.isnan(up), axis=-1),
        "n_negative_pairs": np.sum(np.where(np.isnan(up), False, up < 0), axis=-1),
    }


def corr_history(rets: pd.DataFrame, end_pos: int, n_sessions: int = CORR_HISTORY_SESSIONS) -> list:
    """[[date, avg_signed, avg_abs, equity_block_avg, pc1_share]] for the n_sessions rows
    ending at end_pos; rolling CORR_WINDOW pairwise-complete correlation (pandas rolling)."""
    tickers = list(rets.columns)
    k = len(tickers)
    start = max(0, end_pos - n_sessions + 1)
    sub = rets.iloc[max(0, start - CORR_WINDOW + 1): end_pos + 1]
    rc = sub.rolling(CORR_WINDOW, min_periods=CORR_MIN_OBS).corr()
    dates = sub.index[sub.index >= rets.index[start]]
    C = rc.reindex(pd.MultiIndex.from_product([dates, tickers])).to_numpy().reshape(len(dates), k, k)
    sm = corr_summary_arrays(C, tickers)
    out = []
    for i, d in enumerate(dates):
        out.append([str(pd.Timestamp(d).date()), _f(sm["avg_pairwise_signed"][i]), _f(sm["avg_pairwise_abs"][i]),
                    _f(sm["equity_block_avg"][i]), _f(sm["pc1_share"][i])])
    return out


def _mat(df: pd.DataFrame):
    return [[_f(v) for v in row] for row in df.to_numpy()]


def _scalar_summary(C: pd.DataFrame, tickers) -> dict:
    sm = corr_summary_arrays(C.to_numpy(dtype=float), tickers)
    return {k: (int(v) if k.startswith("n_") else _f(v)) for k, v in sm.items()}


def _atanh(r):
    return math.atanh(max(-CORR_CLIP, min(CORR_CLIP, r)))


def build_correlation(bk, prices_td: pd.DataFrame, price_as_of: str) -> dict:
    order = list(bk.HEATMAP_ORDER)
    names = dict(bk.HEATMAP_DISPLAY_NAMES)
    rets = corr_returns(prices_td, order)
    tickers = list(rets.columns)
    pos_now = int(np.searchsorted(rets.index.values, np.datetime64(pd.Timestamp(price_as_of)), side="right")) - 1
    poss = {"now": pos_now, "21": pos_now - CORR_LAGS[0], "63": pos_now - CORR_LAGS[1]}
    mats, nobs = {}, {}
    for key, p in poss.items():
        mats[key], nobs[key] = corr_window_matrix(rets, p)
    groups, cum = [], 0
    for g, sz in bk.HEATMAP_GROUPS_ORDERED:
        members = [t for t in order[cum:cum + sz] if t in tickers]
        groups.append({"name": g, "size": len(members), "tickers": members})
        cum += sz
    # pair table
    pairs = []
    for i in range(len(tickers)):
        for j in range(i + 1, len(tickers)):
            a, b = tickers[i], tickers[j]
            rn, r2 = _f(mats["now"].iat[i, j]), _f(mats["21"].iat[i, j])
            n_min = int(min(nobs["now"].iat[i, j], nobs["21"].iat[i, j]))
            row = {"tickers": [a, b], "labels": [names.get(a, a), names.get(b, b)],
                   "r_now": rn, "r_21": r2, "n_obs_now": int(nobs["now"].iat[i, j]),
                   "n_obs_21": int(nobs["21"].iat[i, j]), "n_min": n_min,
                   "delta": None, "dz": None, "threshold": None, "flagged": None}
            if n_min > 3:
                row["threshold"] = CORR_Z * math.sqrt(2.0 / (n_min - 3))
            if rn is not None and r2 is not None:
                row["delta"] = rn - r2
                row["dz"] = _atanh(rn) - _atanh(r2)
                row["flagged"] = bool(row["threshold"] is not None and abs(row["dz"]) > row["threshold"])
            pairs.append(row)
    valid = [p for p in pairs if p["delta"] is not None]
    inc = sorted(valid, key=lambda p: (-p["delta"], p["tickers"]))[:CORR_TOP_N]
    dec = sorted(valid, key=lambda p: (p["delta"], p["tickers"]))[:CORR_TOP_N]
    sums = {k: _scalar_summary(mats[k], tickers) for k in ("now", "21", "63")}
    dates = {k: (str(pd.Timestamp(rets.index[p]).date()) if p >= 0 else None) for k, p in poss.items()}
    return {
        "rule": "corr_window", "window_sessions": CORR_WINDOW, "min_obs": CORR_MIN_OBS,
        "as_of": {"now": dates["now"], "minus_21": dates["21"], "minus_63": dates["63"]},
        "tickers": tickers, "labels": [names.get(t, t) for t in tickers], "groups": groups,
        "matrix_now": _mat(mats["now"]), "matrix_21": _mat(mats["21"]), "matrix_63": _mat(mats["63"]),
        "n_obs_now": [[int(v) for v in row] for row in nobs["now"].to_numpy()],
        "delta_21": _mat(mats["now"] - mats["21"]), "delta_63": _mat(mats["now"] - mats["63"]),
        "summary": {"now": sums["now"], "minus_21": sums["21"], "minus_63": sums["63"],
                    "definition": "pc1_share"},
        "pairs": {"rule": "corr_pair_change", "noise_rule": "corr_noise_rule", "rows": pairs,
                  "n_pairs": len(pairs), "n_compared": len(valid),
                  "n_flagged": sum(1 for p in valid if p["flagged"]),
                  "top_increases": inc, "top_decreases": dec},
        "history": {"columns": ["date", "avg_pairwise_signed", "avg_pairwise_abs", "equity_block_avg", "pc1_share"],
                    "sessions": CORR_HISTORY_SESSIONS, "pit_status": PIT_STATUS["correlation_history"],
                    "points": corr_history(rets, pos_now)},
    }


def build_charts(bk, df, facts, overview, performance, risk, frag_trend, credit, price_as_of, corr=None):
    charts = []
    # Overview 1: share of instruments with an AMBER or RED signal, per class
    lbl2key = {v: k for k, v in bk.SECTION_LABELS.items()}
    rag_rows = [{"class_key": lbl2key.get(x["label"], x["label"]), "label": x["label"], "n": x["n"],
                 "n_stressed": x["red"] + x["amber"], "red": x["red"], "amber": x["amber"],
                 "green": x["green"], "pct": _f(x["stress_pct"])} for x in facts.get("rag_by_class") or []]
    charts.append({
        "id": "rag_by_asset_class", "page": "overview", "unit": "pct", "as_of": price_as_of,
        "source": "Yahoo Finance", "pit_status": "not_applicable", "definition": "rag_share_stressed",
        "title_facts": {"n_classes": len(rag_rows), "n_instruments": sum(r["n"] for r in rag_rows),
                        "n_stressed": sum(r["n_stressed"] for r in rag_rows)},
        "rows": rag_rows,
    })
    # Overview: system fragility trend, only with a PIT pass (would be a third Overview exhibit)
    if PIT_STATUS["fragility_trend_2y"] == "pass" and frag_trend and frag_trend.get("trend"):
        pts = [[p["date"], _f(p["score"])] for p in frag_trend["trend"]]
        charts.append({
            "id": "fragility_trend_2y", "page": "overview", "unit": "score 0-100", "as_of": pts[-1][0],
            "source": "computed (v2.3 engine)", "pit_status": PIT_STATUS["fragility_trend_2y"],
            "definition": "fragility_system",
            "title_facts": {"current": _f(frag_trend.get("current")), "peak_2y": _f(frag_trend.get("peak_2y")),
                            "trough_2y": _f(frag_trend.get("trough_2y")), "avg_2y": _f(frag_trend.get("avg_2y")),
                            "n_points": len(pts)},
            "points": pts,
        })
    # Performance: 5 largest 21-session gains and declines among rankable instruments
    gl = ([dict(x, side="gain") for x in overview["gainers_21d"]] +
          [dict(x, side="decline") for x in overview["laggards_21d"]])
    n_rank = int(df["ticker"].apply(bk.is_rankable).sum())
    n_rank_val = int(df[df["ticker"].apply(bk.is_rankable)]["ret_1m"].notna().sum())
    charts.append({
        "id": "gainers_laggards_21d", "page": "performance", "unit": "pct", "as_of": price_as_of,
        "source": "Yahoo Finance", "pit_status": "not_applicable", "definition": "price_return",
        "title_facts": {"n_gainers": len(overview["gainers_21d"]), "n_laggards": len(overview["laggards_21d"]),
                        "n_rankable": n_rank, "n_rankable_with_value": n_rank_val, "window_sessions": 21},
        "rows": gl,
    })
    # Risk 1: median Vol 21D vs Vol 1M Ago per class (cells shown only)
    vrows = []
    for sec in df["section"].unique():
        sub = df[(df["section"] == sec)]
        shown = sub[~sub["ticker"].isin(bk.VOL_VALUE_EXCLUSIONS)]
        m_now, n_now = bk._median_shown(list(shown["vol_20d"]))
        m_ago, n_ago = bk._median_shown(list(shown["vol_1m_ago"]))
        vrows.append({"class_key": sec, "label": _section_label(bk, sec), "n_total": int(len(sub)),
                      "vol_21d_median": None if m_now is None else m_now * 100, "n_vol_21d": n_now,
                      "vol_1m_ago_median": None if m_ago is None else m_ago * 100, "n_vol_1m_ago": n_ago})
    charts.append({
        "id": "volatility_by_class", "page": "risk", "unit": "pct", "as_of": price_as_of,
        "source": "Yahoo Finance", "pit_status": "not_applicable", "definition": "group_median",
        "title_facts": {"n_classes": len(vrows), "n_shown": sum(r["n_vol_21d"] for r in vrows),
                        "n_total": sum(r["n_total"] for r in vrows)},
        "rows": vrows,
    })
    # Overview 2: Fear & Greed components (current values; on Overview since Task #11c)
    fg = overview["fear_greed"]
    charts.append({
        "id": "fear_greed_components", "page": "overview", "unit": "score 0-100", "as_of": price_as_of,
        "source": "Yahoo Finance", "pit_status": "not_applicable", "definition": "fear_greed",
        "title_facts": {"score": fg["score"], "score_displayed": fg["score_displayed"], "label": fg["label"],
                        "n_components": fg["n_components"]},
        "rows": [{"id": c["id"], "name": c["name"], "score": c["score"]} for c in fg["components"]],
    })
    # Risk: change in correlation (top 5 increases and decreases over 21 sessions)
    if corr:
        pr = corr["pairs"]
        _pick = lambda p: None if p is None else {k: p[k] for k in ("tickers", "labels", "r_now", "r_21", "delta", "flagged")}
        rows = ([dict(_pick(p), side="increase") for p in pr["top_increases"]] +
                [dict(_pick(p), side="decrease") for p in pr["top_decreases"]])
        charts.append({
            "id": "correlation_change", "page": "risk", "unit": "correlation points", "as_of": corr["as_of"]["now"],
            "source": "Yahoo Finance", "pit_status": PIT_STATUS["correlation_history"], "definition": "corr_pair_change",
            "title_facts": {"window_sessions": corr["window_sessions"], "lag_sessions": CORR_LAGS[0],
                            "n_pairs": pr["n_pairs"], "n_compared": pr["n_compared"], "n_flagged": pr["n_flagged"],
                            "avg_signed_now": corr["summary"]["now"]["avg_pairwise_signed"],
                            "avg_signed_21": corr["summary"]["minus_21"]["avg_pairwise_signed"],
                            "avg_signed_63": corr["summary"]["minus_63"]["avg_pairwise_signed"],
                            "largest_increase": _pick(pr["top_increases"][0] if pr["top_increases"] else None),
                            "largest_decrease": _pick(pr["top_decreases"][0] if pr["top_decreases"] else None)},
            "rows": rows,
        })
    # Risk (only when every credit series is fresh and audited; with correlation_change and
    # volatility_by_class this would be a third Risk exhibit, see SITE_SCHEMA.md)
    ser = credit.get("series") or []
    if ser and all(s.get("fresh") for s in ser) and PIT_STATUS["credit_spreads"] == "pass":
        charts.append({
            "id": "credit_spreads", "page": "risk", "unit": "bp", "as_of": min(s["last_obs_date"] for s in ser),
            "source": "FRED", "pit_status": PIT_STATUS["credit_spreads"], "definition": "credit_oas",
            "title_facts": {s["id"]: (s["points"][-1][1] if s["points"] else None) for s in ser},
            "series": [{"id": s["id"], "name": s["name"], "points": s["points"]} for s in ser],
        })
    return charts


def build_meta(bk, df, frag_df, prices_td, facts, now_utc):
    tracked = [t for _s, t, _n, _b in bk.UNIVERSE if t not in bk.DISPLAY_EXCLUSIONS]
    cols = [t for t in tracked if t in prices_td.columns]
    with_px = int(prices_td[cols].ffill(limit=5).iloc[-1].notna().sum()) if cols else 0
    scored = set(frag_df["ticker"]) if frag_df is not None and not frag_df.empty else set()
    excluded = [{"ticker": t, "scope": "display",
                 "reason": "hidden from all pages (DISPLAY_EXCLUSIONS)"}
                for _s, t, _n, _b in bk.UNIVERSE if t in bk.DISPLAY_EXCLUSIONS]
    excluded += [{"ticker": t, "scope": "fragility", "reason": _pages_wording(_plain(bk._na_reason(t)))}
                 for t in tracked if t not in scored]
    v23 = hasattr(bk, "_V23_OUTPUT_CACHE") and bk._v23_data_dir() in bk._V23_OUTPUT_CACHE
    return {
        "schema_version": SCHEMA_VERSION,
        "generated_at": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "price_as_of_date": facts.get("price_date"),
        "last_completed_nyse_session": str(bk._last_completed_nyse_session()),
        "source": "Yahoo Finance",
        "sources": {"prices": "Yahoo Finance", "credit_spreads": "FRED", "fragility_levels": "FRED"},
        "engine_versions": {"fragility": "v2.3" if v23 else "legacy",
                            "regime": "state machine + HMM + GMM",
                            "fear_greed": "7 components", "opportunity": "5-factor composite",
                            "site_contract": SCHEMA_VERSION},
        "pit_audit": PIT_AUDIT_REF,
        "pit_status": dict(PIT_STATUS),
        "universe": {"tracked": len(tracked), "with_price_data": with_px,
                     "scored_fragility": len(scored), "excluded": excluded,
                     "with_price_data_rule": "with_price_data"},
    }


def build_ai_pulse_ref(docs_data: Path) -> dict:
    as_of = None
    try:
        as_of = json.loads((docs_data / "ai_pulse.json").read_text(encoding="utf-8")).get("as_of")
    except Exception:
        pass
    return {"file": "ai_pulse.json", "as_of": as_of}


def build_site_payload(bk, *, df, frag_df, prices_td, regime_data, fg_data, frag_trend,
                       facts, now_utc=None, docs_data: Path = None, fred_dir: Path = FRED_DIR) -> dict:
    now_utc = now_utc or _dt.datetime.now(_dt.timezone.utc)
    docs_data = docs_data or (REPO_DIR / "docs" / "data")
    meta = build_meta(bk, df, frag_df, prices_td, facts, now_utc)
    pa = meta["price_as_of_date"]
    performance = build_performance(bk, df, facts)
    overview = build_overview(bk, df, frag_df, regime_data, fg_data, facts, performance)
    risk = build_risk(bk, df, facts, regime_data)
    credit = build_credit(pa, fred_dir)
    corr = build_correlation(bk, prices_td, pa)
    return {
        "meta": meta,
        "definitions": build_definitions(bk, df, frag_df, facts),
        "overview": overview,
        "performance": performance,
        "risk": risk,
        "fragility": build_fragility(bk, frag_df, facts),
        "opportunities": build_opportunities(bk, df, frag_df, facts),
        "charts": build_charts(bk, df, facts, overview, performance, risk, frag_trend, credit, pa, corr),
        "correlation": corr,
        "regime_history": build_regime_history(bk, regime_data),
        "ai_pulse": build_ai_pulse_ref(docs_data),
        "credit_spreads": credit,
    }


# --------------------------------------------------------------------------------------------
# previous / what_changed (#11d): comparison with the site.json published for the previous price date
# --------------------------------------------------------------------------------------------

CHANGE_MIN_SCHEMA = (1, 1)
CHANGE_BANDS = ("CRITICAL", "ELEVATED", "WATCH", "LOW")
CHANGE_MAX_NAMES = 8


def _schema_tuple(v):
    try:
        return tuple(int(x) for x in str(v).split("."))
    except (TypeError, ValueError):
        return (0,)


def read_site_file(path) -> "dict | None":
    """The site.json on disk before this run overwrites it; None if missing or unreadable."""
    try:
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def summarize_site(site: dict) -> dict:
    """The compact summary kept as the next run's `previous` (values as published, unrounded)."""
    fr, ov = site["fragility"], site["overview"]
    bc = fr["band_counts"]
    crit = sorted(({"ticker": r["ticker"], "name": r["name"]} for r in fr["rows"] if r.get("band") == "CRITICAL"),
                  key=lambda x: (x["name"], x["ticker"]))
    return {
        "price_as_of_date": site["meta"]["price_as_of_date"],
        "generated_at": site["meta"]["generated_at"],
        "fragility": {"score": fr["system"]["score"], "band": fr["system"]["band"],
                      "band_counts": {b: bc[b] for b in CHANGE_BANDS}},
        "fear_greed": {"score": ov["fear_greed"]["score"], "label": ov["fear_greed"]["label"]},
        "rag": {k: ov["rag_counts"][k] for k in ("red", "amber", "green")},
        "regime": {k: ov["regime"][k] for k in ("label", "days_in_regime", "since")},
        "market_tone": ov["market_tone"]["label"],
        "critical": crit,
    }


def build_previous(old: "dict | None", current_date: str) -> "dict | None":
    """`previous` for this run from the file on disk (A1). Never raises."""
    try:
        if not old or _schema_tuple(old["meta"]["schema_version"]) < CHANGE_MIN_SCHEMA:
            return None
        p = str(old["meta"]["price_as_of_date"])
        c = str(current_date)
        if p < c:
            return summarize_site(old)
        if p == c:                                     # a re-run on the same price date: keep the comparison
            prev = old.get("previous")
            return prev if isinstance(prev, dict) else None
        return None
    except Exception:
        return None


def _q(x, dp):
    return Decimal(str(x)).quantize(Decimal(1).scaleb(-dp), rounding=ROUND_HALF_UP)


def _num_row(key, label, prev, cur, dp, unit):
    if prev is None or cur is None:
        return {"key": key, "label": label, "previous": prev, "current": cur, "change": None, "unit": unit, "dp": dp}
    a, b = _q(prev, dp), _q(cur, dp)
    conv = int if dp == 0 else float
    return {"key": key, "label": label, "previous": conv(a), "current": conv(b), "change": conv(b - a),
            "unit": unit, "dp": dp}


def _text_row(key, label, prev, cur, unit=None):
    return {"key": key, "label": label, "previous": prev, "current": cur, "change": None, "unit": unit, "dp": None}


def _names(items):
    names = [f"{x['name']} ({x['ticker']})" for x in sorted(items, key=lambda x: (x["name"], x["ticker"]))]
    if len(names) > CHANGE_MAX_NAMES:
        return ", ".join(names[:CHANGE_MAX_NAMES]) + f" and {len(names) - CHANGE_MAX_NAMES} more"
    return ", ".join(names)


def build_what_changed(previous: "dict | None", current: dict, stale: bool) -> "dict | None":
    """`what_changed` (A2) from two summaries; None when there is no previous or the data are stale."""
    if previous is None or stale:
        return None
    P, C = previous, current
    rows = [
        _num_row("fragility_score", "Fragility system score", P["fragility"]["score"], C["fragility"]["score"], 1, "points"),
        _text_row("fragility_band", "Fragility band", P["fragility"]["band"], C["fragility"]["band"]),
        _num_row("fear_greed_score", "Fear and Greed score", P["fear_greed"]["score"], C["fear_greed"]["score"], 1, "points"),
        _text_row("fear_greed_label", "Fear and Greed label", P["fear_greed"]["label"], C["fear_greed"]["label"]),
    ]
    for k in ("red", "amber", "green"):
        rows.append(_num_row(f"rag_{k}", f"RAG {k}", P["rag"][k], C["rag"][k], 0, "count"))
    for b in CHANGE_BANDS:
        rows.append(_num_row(f"band_{b.lower()}", f"Fragility band {b} (instruments)",
                             P["fragility"]["band_counts"][b], C["fragility"]["band_counts"][b], 0, "count"))
    rows.append(_text_row("regime", "Regime", P["regime"]["label"], C["regime"]["label"]))
    rows.append(_text_row("regime_days", "Days in regime", P["regime"]["days_in_regime"],
                          C["regime"]["days_in_regime"], "sessions"))
    rows.append(_text_row("market_tone", "Market tone", P["market_tone"], C["market_tone"]))
    events = []
    for label, a, b in (("Fragility band", P["fragility"]["band"], C["fragility"]["band"]),
                        ("Regime", P["regime"]["label"], C["regime"]["label"]),
                        ("Market tone", P["market_tone"], C["market_tone"]),
                        ("Fear and Greed label", P["fear_greed"]["label"], C["fear_greed"]["label"])):
        if a != b:
            events.append(f"{label}: {a} to {b}")
    was = {x["ticker"]: x for x in P.get("critical") or []}
    now = {x["ticker"]: x for x in C.get("critical") or []}
    entered = [now[t] for t in now if t not in was]
    left = [was[t] for t in was if t not in now]
    if entered:
        events.append(f"Entered CRITICAL: {_names(entered)}")
    if left:
        events.append(f"Left CRITICAL: {_names(left)}")
    return {"previous_date": P["price_as_of_date"], "current_date": C["price_as_of_date"],
            "rows": rows, "events": events, "rule": "what_changed"}


def add_what_changed(payload: dict, old: "dict | None") -> None:
    """Set payload['previous'] and payload['what_changed'] in place. Never raises (both null on error)."""
    try:
        meta = payload["meta"]
        prev = build_previous(old, meta["price_as_of_date"])
        stale = str(meta["price_as_of_date"]) < str(meta["last_completed_nyse_session"])
        payload["previous"] = prev
        payload["what_changed"] = build_what_changed(prev, summarize_site(payload), stale)
    except Exception as e:
        print(f"[Site]   what_changed not built ({type(e).__name__}: {e})")
        payload["previous"] = None
        payload["what_changed"] = None


def export_site_json(bk, *, out_path: Path = None, **kw) -> bool:
    """Build and atomically write docs/data/site.json. Returns True when written.
    Any failure is printed and the previous file is kept. The file already on disk is read first
    for `previous` / `what_changed` (#11d)."""
    out_path = Path(out_path) if out_path else REPO_DIR / "docs" / "data" / SITE_JSON_NAME
    try:
        old = read_site_file(out_path)
        payload = build_site_payload(bk, docs_data=out_path.parent, **kw)
        add_what_changed(payload, old)
        text = dumps(payload)
        if len(text.encode("utf-8")) > MAX_BYTES:
            print(f"[Site]   WARNING site.json is {len(text.encode('utf-8'))} bytes (limit {MAX_BYTES})")
        write_atomic(text, out_path)
        print(f"[Site]   site.json written -> {out_path} ({len(text.encode('utf-8'))} bytes)")
        return True
    except Exception as e:
        print(f"[Site]   ERROR building site.json ({type(e).__name__}: {e}) -> previous file kept")
        return False
