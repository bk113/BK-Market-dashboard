"""
BK Market Dashboard — Consolidated
====================================
114-instrument universe · 15 asset classes · Performance, Risk & Fragility.
Last updated: 2026-09-20

Outputs:
  docs/index.html   3-tab web page (GitHub Pages — auto-updated daily)
  PNG + PDF         visual report
  PPTX              PowerPoint deck
  Email             HTML brief via Gmail

Usage:
  python bk_market_dashboard.py --html                      # Generate web page (10yr history)
  python bk_market_dashboard.py --html --lookback 504       # GitHub Actions (2yr, faster)
  python bk_market_dashboard.py --pptx                      # PowerPoint deck
  python bk_market_dashboard.py --email            # Send HTML email brief
  python bk_market_dashboard.py --html --pptx      # Web page + PowerPoint
  python bk_market_dashboard.py --schedule         # Daily scheduler at 07:00 SGT Mon–Fri
  python bk_market_dashboard.py --now --html       # Run once immediately (testing)

Dependencies:
  pip install yfinance pandas numpy matplotlib schedule pytz python-pptx
"""

from __future__ import annotations

import argparse
import os
import smtplib
import time
import warnings
from datetime import datetime
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from io import BytesIO

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.backends.backend_pdf import PdfPages
from matplotlib.patches import Rectangle
import numpy as np
import pandas as pd
import pytz
import schedule
import yfinance as yf
# Shared freshness rules (NYSE session, latest-bar gap repair, fresh flag): market_freshness.py,
# also used by scripts/fetch_ai_pulse.py. Imported under the old private names.
from market_freshness import (  # noqa: E402
    GAP_LOOKBACK_DAYS, GAP_MIN_COVERAGE, GAP_MAX_JUMP, GAP_FRESH_MIN, GAP_FALLBACK_MIN_UTC_HOUR,
    gap_fetch as _gap_fetch, gap_meta_time as _gap_meta_time, gap_repair as _gap_repair,
    gap_repair_print as _gap_repair_print, gap_repair_volumes as _gap_repair_volumes,
    close_coverage as _close_coverage, fresh_rule,
    last_completed_nyse_session as _last_completed_nyse_session,
)

warnings.filterwarnings("ignore")


# ══════════════════════════════════════════════════════════════════════════════
#  V2.3 FRAGILITY ENGINE (Phase 3 integration, 08 Sep 2026)
# ══════════════════════════════════════════════════════════════════════════════
# fragility_v23.py lives at the repo root, imported unmodified (integration
# plan decision 3). build_canonical_panel.py lives in
# tools/fragility_migration/ (not a package -- its directory is added to
# sys.path directly rather than making it one, to keep this a minimal,
# reversible change).
#
# The import itself is guarded (not just the later compute-time call) because
# this file also generates the Performance/Risk tabs and several other cards
# that have nothing to do with fragility -- a hard ImportError here (missing
# fragility_v23.py, or scipy/scikit-learn/hmmlearn not installed in whatever
# environment this runs in, e.g. a GitHub Actions runner before its pip
# install step is updated) must not take down the entire daily dashboard.
# USE_V23_FRAGILITY is the intended one-line rollback switch; _V23_AVAILABLE
# is the automatic one for when the switch is left on but the environment
# genuinely can't run v23 -- both gate the dispatch in compute_fragility()/
# compute_fragility_trend() below, which fall back to the legacy engine.
import sys as _sys
from pathlib import Path as _Path

_V23_IMPORT_ERROR = None
try:
    _frag_migration_dir = _Path(__file__).resolve().parent / "tools" / "fragility_migration"
    if str(_frag_migration_dir) not in _sys.path:
        _sys.path.insert(0, str(_frag_migration_dir))
    import fragility_v23 as ifm23
    import build_canonical_panel as _panel_builder
    _V23_AVAILABLE = True
except Exception as _e:
    _V23_AVAILABLE = False
    _V23_IMPORT_ERROR = _e

USE_V23_FRAGILITY = True   # Phase 3 rollout flag. Set False to force the legacy
                          # 6-pillar engine even when v23 imports cleanly. The
                          # dispatch also auto-falls-back on any v23 exception
                          # or import failure regardless of this flag's value.


DEVELOPMENT_MODE = False  # Set True to skip Claude API calls during development

# ══════════════════════════════════════════════════════════════════════════════
#  CONFIG — EDIT THESE
# ══════════════════════════════════════════════════════════════════════════════

RECIPIENT_EMAIL = "your@email.com"           # Who receives the brief
SENDER_EMAIL    = "your.gmail@gmail.com"     # Your Gmail address
GMAIL_APP_PASS  = "xxxx xxxx xxxx xxxx"      # Gmail App Password (not login password)
                                              # Get: myaccount.google.com > Security > App Passwords
SEND_TIME_SGT   = "07:00"                    # Daily send time (SGT)
OUT_DIR         = "."                         # Output folder for PNG/PDF (current directory)
RISK_FREE_RATE  = 0.045                      # 4.5%: backtest rf and the Sharpe fallback when ^IRX is missing

# ══════════════════════════════════════════════════════════════════════════════

SGT = pytz.timezone("Asia/Singapore")


# ── UNIVERSE ──────────────────────────────────────────────────────────────────
# (section_key, ticker, display_name, bucket)
# Bucket feeds dynamic allocation + regime-fit matrix + BK Composite Score.

UNIVERSE = [
    # ── EQ_US — US Equity (4) ────────────────────────────────
    ("EQ_US",    "QQQ",      "Nasdaq 100",              "EQ Growth"),
    ("EQ_US",    "IWM",      "Russell 2000",            "EQ Growth"),
    ("EQ_US",    "SPY",      "S&P 500",                 "EQ Growth"),
    ("EQ_US",    "ACWI",     "World (ACWI)",            "EQ Growth"),

    # ── EQ_SECT — US Sectors, all 11 GICS (11) ───────────────
    ("EQ_SECT",  "XLE",      "Energy",                  "EQ Defensive"),
    ("EQ_SECT",  "XLF",      "Financials",              "EQ Growth"),
    ("EQ_SECT",  "VNQ",      "Real Estate (REITs)",     "Real Assets"),
    ("EQ_SECT",  "XLU",      "Utilities",               "EQ Defensive"),
    ("EQ_SECT",  "XLV",      "Healthcare",              "EQ Defensive"),
    ("EQ_SECT",  "XLK",      "Technology",              "EQ Growth"),
    ("EQ_SECT",  "XLP",      "Consumer Staples",        "EQ Defensive"),
    ("EQ_SECT",  "XLY",      "Consumer Discretionary",  "EQ Growth"),
    ("EQ_SECT",  "XLI",      "Industrials",             "EQ Growth"),
    ("EQ_SECT",  "XLB",      "Materials",               "Real Assets"),
    ("EQ_SECT",  "XLC",      "Communications",          "EQ Growth"),

    # ── EQ_DM — Developed Markets (7) ────────────────────────
    ("EQ_DM",    "EWA",      "Australia",               "EQ Growth"),
    ("EQ_DM",    "EFA",      "Developed ex-US (EAFE)",        "EQ Growth"),
    ("EQ_DM",    "EZU",      "Eurozone",                "EQ Growth"),
    ("EQ_DM",    "EWG",      "Germany",                 "EQ Growth"),
    ("EQ_DM",    "EWJ",      "Japan",                   "EQ Growth"),
    ("EQ_DM",    "EWS",      "Singapore",               "EQ Growth"),
    ("EQ_DM",    "EWU",      "UK",                      "EQ Defensive"),
    ("EQ_DM",    "FLGB",     "UK (FTSE UK)",           "EQ Defensive"),

    # ── EQ_IDX — Specialist & Thematic (6) ──────────────────
    ("EQ_IDX",   "GURU",     "Global X Guru ETF",       "EQ Growth"),
    ("EQ_IDX",   "ARKK",     "ARK Innovation",          "EQ Growth"),
    ("EQ_IDX",   "SKYY",     "Cloud Computing",         "EQ Growth"),
    ("EQ_IDX",   "ICLN",     "Clean Energy",            "EQ Growth"),
    ("EQ_IDX",   "GRID",     "Smart Grid Infra",        "EQ Growth"),
    ("EQ_IDX",   "SOXX",     "Semiconductors",          "EQ Growth"),

    # ── EQ_EM — Emerging Markets (12) ────────────────────────
    ("EQ_EM",    "EWZ",      "Brazil",                  "EQ Growth"),
    ("EQ_EM",    "FXI",      "China",                   "EQ Growth"),
    ("EQ_EM",    "EEM",      "EM Broad",                "EQ Growth"),
    ("EQ_EM",    "INDA",     "India",                   "EQ Growth"),
    ("EQ_EM",    "EWY",      "Korea",                   "EQ Growth"),
    ("EQ_EM",    "EZA",      "South Africa",            "EQ Growth"),
    ("EQ_EM",    "EWT",      "Taiwan",                  "EQ Growth"),
    ("EQ_EM",    "EWW",      "Mexico",                  "EQ Growth"),
    ("EQ_EM",    "EIDO",     "Indonesia",               "EQ Growth"),
    ("EQ_EM",    "VNM",      "Vietnam",                 "EQ Growth"),
    ("EQ_EM",    "KSA",      "Saudi Arabia",            "Real Assets"),
    ("EQ_EM",    "SMIN",     "India Small Cap",         "EQ Growth"),

    # ── EQ_APAC — Asia Pacific (7) ──────────────────────────
    ("EQ_APAC",  "AAXJ",     "Asia ex-Japan",           "EQ Growth"),
    ("EQ_APAC",  "EWH",      "Hong Kong (MSCI)",          "EQ Growth"),
    ("EQ_APAC",  "VPL",      "Asia Pacific",            "EQ Growth"),
    ("EQ_APAC",  "CNYA",     "China A-Shares",          "EQ Growth"),
    ("EQ_APAC",  "ASEA",     "ASEAN",                   "EQ Growth"),
    ("EQ_APAC",  "THD",      "Thailand",                "EQ Growth"),
    ("EQ_APAC",  "EPHE",     "Philippines",             "EQ Growth"),

    # ── DEFENCE — Defence & Geopolitical (2) ─────────────────
    ("DEFENCE",  "XAR",      "S&P Aerospace & Defence", "Alts"),
    ("DEFENCE",  "ITA",      "US Aerospace & Defence",  "Alts"),

    # ── FI — Fixed Income & Credit (15) ──────────────────────
    ("FI",       "BIL",      "Cash (T-Bills)",          "Cash"),
    ("FI",       "EMLC",     "EM Local Currency",       "Fixed Income"),
    ("FI",       "EMB",      "EM USD Sovereign",        "Fixed Income"),
    ("FI",       "HYG",      "HY Credit",               "EQ Growth"),
    ("FI",       "LQD",      "IG Credit",               "Fixed Income"),
    ("FI",       "BKLN",     "Senior Loans",            "Fixed Income"),
    ("FI",       "SHY",      "Treasuries 1-3Y",         "Cash"),
    ("FI",       "TLT",      "Treasuries 20Y+",         "Fixed Income"),
    ("FI",       "IEF",      "Treasuries 7-10Y",        "Fixed Income"),
    ("FI",       "AGG",      "US Aggregate",            "Fixed Income"),
    ("FI",       "TIP",      "US TIPS",                 "Real Assets"),
    ("FI",       "MUB",      "Municipal Bonds",         "Fixed Income"),
    ("FI",       "CWB",      "Convertible Bonds",       "EQ Growth"),
    ("FI",       "VCSH",     "ST IG Corporates",        "Fixed Income"),
    ("FI",       "PFF",      "Preferred Securities",    "Fixed Income"),
    ("FI",       "HYD",      "Municipal HY",            "Fixed Income"),

    # ── FI_INTL — FI International (5) ───────────────────────
    ("FI_INTL",  "BNDW",     "Global Aggregate",        "Fixed Income"),
    ("FI_INTL",  "IHY",      "Intl High Yield",         "EQ Growth"),
    ("FI_INTL",  "IGIB",     "US IG Corp 5-10Y",     "Fixed Income"),
    ("FI_INTL",  "BNDX",     "Intl Bonds",              "Fixed Income"),
    ("FI_INTL",  "IGOV",     "Intl Govt Bonds",         "Fixed Income"),

    # ── RATES — Sovereign Rates (4) NEW ──────────────────────
    ("RATES",    "^TNX",     "10Y Treasury Yield",      "Fixed Income"),
    ("RATES",    "^IRX",     "13-Week T-Bill Yield",    "Fixed Income"),
    ("RATES",    "^FVX",     "5Y Treasury Yield",       "Fixed Income"),
    ("RATES",    "^TYX",     "30Y Treasury Yield",      "Fixed Income"),

    # ── CMD — Commodities (12) and CMD_EQ — Commodity Equities (4) ──
    # Rows keep their original order (it sets the price-panel column order);
    # COPX, URA, LIT and VALE are miners / resource-equity ETFs and carry
    # their own group key so they are not shown or summarised as commodities.
    ("CMD",      "DBA",      "Agriculture",             "Real Assets"),
    ("CMD",      "DBC",      "Broad Commodities",       "Real Assets"),
    ("CMD_EQ",   "COPX",     "Copper Miners",           "Real Assets"),
    ("CMD",      "GLD",      "Gold",                    "Real Assets"),
    ("CMD",      "UNG",      "Natural Gas",             "Real Assets"),
    ("CMD",      "SLV",      "Silver",                  "Real Assets"),
    ("CMD",      "BNO",      "Brent Oil (BNO)",         "Real Assets"),
    ("CMD",      "PPLT",     "Platinum",                "Real Assets"),
    ("CMD_EQ",   "URA",      "Uranium (equities)",                 "Alts"),
    ("CMD",      "WEAT",     "Wheat",                   "Real Assets"),
    ("CMD_EQ",   "LIT",      "Lithium & Battery (equities)",                 "Alts"),
    ("CMD_EQ",   "VALE",     "Iron Ore (VALE)",         "Real Assets"),
    ("CMD",      "CORN",     "Corn",                    "Real Assets"),
    ("CMD",      "SOYB",     "Soybeans",                "Real Assets"),
    ("CMD",      "PALL",     "Palladium",               "Real Assets"),
    ("CMD",      "CPER",     "Copper ETF",              "Real Assets"),

    # ── CRYPTO (3) ───────────────────────────────────────────
    ("CRYPTO",   "BTC-USD",  "Bitcoin",                 "Alts"),
    ("CRYPTO",   "ETH-USD",  "Ethereum",                "Alts"),
    ("CRYPTO",   "SOL-USD",  "Solana",                  "Alts"),

    # ── FX (12) ──────────────────────────────────────────────
    ("FX",       "AUDUSD=X", "AUD/USD (USD per AUD)",   "Alts"),
    ("FX",       "EURUSD=X", "EUR/USD (USD per EUR)",   "Alts"),
    ("FX",       "GBPUSD=X", "GBP/USD (USD per GBP)",   "Alts"),
    ("FX",       "DX-Y.NYB", "US Dollar Index (higher = USD stronger)", "Cash"),
    ("FX",       "CHF=X",    "USD/CHF (CHF per USD)",   "Cash"),
    ("FX",       "JPY=X",    "USD/JPY (JPY per USD)",   "Cash"),
    ("FX",       "SGD=X",    "USD/SGD (SGD per USD)",   "Alts"),
    ("FX",       "CAD=X",    "USD/CAD (CAD per USD)",   "Real Assets"),
    ("FX",       "MXN=X",    "USD/MXN (MXN per USD)",   "Alts"),
    ("FX",       "KRW=X",    "USD/KRW (KRW per USD)",   "Alts"),
    ("FX",       "BRL=X",    "USD/BRL (BRL per USD)",   "Alts"),

    # ── VOL — Volatility (5; GVZ/OVX computed from GLD/BNO) ─
    ("VOL",      "^VIX",     "VIX Index",               "Alts"),
    ("VOL",      "^VIX3M",   "VIX 3-Month Index",       "Alts"),
    ("VOL",      "VXX",      "VIX Futures ETN",         "Alts"),
    ("VOL",      "VIXY",     "ST VIX ETF",              "Alts"),
    ("VOL",      "GVZ",      "Gold Volatility (proxy)", "Alts"),
    ("VOL",      "OVX",      "Oil Volatility (proxy)",  "Alts"),

    # ── ALT — Listed Alternatives (7) ────────────────────────
    ("ALT",      "IFRA",     "US Infrastructure",       "Real Assets"),
    ("ALT",      "PSP",      "Listed Private Equity",   "Alts"),
    ("ALT",      "AMLP",     "Energy Infrastructure",   "Real Assets"),
    ("ALT",      "REET",     "Global REITs",            "Real Assets"),
    ("ALT",      "BCI",      "Commodities Index",       "Real Assets"),
    ("ALT",      "PDBC",     "Diversified Commodity",   "Real Assets"),
    ("ALT",      "KBWY",     "High Yield REIT",         "Real Assets"),
]

SECTION_ORDER = ["EQ_US", "EQ_SECT", "EQ_DM", "EQ_IDX", "EQ_APAC", "EQ_EM", "DEFENCE",
                 "FI", "FI_INTL", "RATES", "CMD", "CMD_EQ", "CRYPTO", "FX", "VOL", "ALT"]

SECTION_LABELS = {
    "EQ_US":   "EQUITIES — US BROAD",
    "EQ_SECT": "EQUITIES — US SECTORS",
    "EQ_DM":   "EQUITIES — DEVELOPED MARKETS",
    "EQ_IDX":  "EQUITIES — SPECIALIST & THEMATIC",
    "EQ_APAC": "EQUITIES — ASIA PACIFIC",
    "EQ_EM":   "EQUITIES — EMERGING MARKETS",
    "DEFENCE": "DEFENCE & GEOPOLITICAL",
    "FI":      "FIXED INCOME & CREDIT",
    "FI_INTL": "FIXED INCOME — INTERNATIONAL",
    "RATES":   "SOVEREIGN RATES",
    "CMD":     "COMMODITIES",
    "CMD_EQ":  "COMMODITY EQUITIES",
    "CRYPTO":  "CRYPTO",
    "FX":      "FX",
    "VOL":     "VOLATILITY",
    "ALT":     "LISTED ALTERNATIVES",
}

# N_INSTRUMENTS is derived after DISPLAY_EXCLUSIONS is defined (see below).

# ── BUCKET + REGIME FIT ──────────────────────────────────────────────────────
INSTRUMENT_BUCKETS = {t: b for _sec, t, _n, b in UNIVERSE}

BUCKET_TICKERS = {
    "EQ Growth":    [t for _s, t, _n, b in UNIVERSE if b == "EQ Growth"],
    "EQ Defensive": [t for _s, t, _n, b in UNIVERSE if b == "EQ Defensive"],
    "Fixed Income": [t for _s, t, _n, b in UNIVERSE if b == "Fixed Income"],
    "Real Assets":  [t for _s, t, _n, b in UNIVERSE if b == "Real Assets"],
    "Cash":         [t for _s, t, _n, b in UNIVERSE if b == "Cash"],
    "Alts":         [t for _s, t, _n, b in UNIVERSE if b == "Alts"],
}

REGIME_FIT_MATRIX = {
    "EQ Growth":    {"Bull": 100, "Neutral":  50, "Volatile":  25, "Bear":   0, "Crisis":   0},
    "EQ Defensive": {"Bull":  50, "Neutral": 100, "Volatile":  75, "Bear":  75, "Crisis":  50},
    "Fixed Income": {"Bull":  25, "Neutral":  75, "Volatile":  75, "Bear": 100, "Crisis": 100},
    "Real Assets":  {"Bull":  75, "Neutral":  75, "Volatile":  75, "Bear":  50, "Crisis":  50},
    "Cash":         {"Bull":  10, "Neutral":  50, "Volatile":  75, "Bear": 100, "Crisis": 100},
    "Alts":         {"Bull": 100, "Neutral":  25, "Volatile":  50, "Bear":   0, "Crisis":   0},
}

# Map internal regime labels onto the matrix's 5 states.
INTERNAL_REGIME_TO_FIT = {"Calm": "Neutral", "Stressed": "Bear", "Crisis": "Crisis"}


def get_regime_fit_score(ticker: str, current_regime: str) -> int:
    bucket = INSTRUMENT_BUCKETS.get(ticker, "EQ Growth")
    regime = INTERNAL_REGIME_TO_FIT.get(current_regime, current_regime)
    return REGIME_FIT_MATRIX.get(bucket, {}).get(regime, 50)


# ── SPECIAL TICKERS ───────────────────────────────────────────────────────────
# Yield tickers from yfinance come back x10 (45.0 = 4.5%). Divide after download.
YIELD_TICKERS = ["^TNX", "^IRX", "^FVX", "^TYX"]
# The cache already holds yields in percent (^TNX 5.028), so after the /10 above
# the price panels hold percent / 10. Display-only bp changes multiply back.
YIELD_PANEL_TO_PCT = 10.0
# YTD base: last close on or before 31 Dec of the prior year, at most this many
# calendar days before it (else NaN).
YTD_BASE_MAX_GAP_DAYS = 7

# Displayed 1D/1W/1M/3M/YTD for yields: change in level in basis points.
BP_COLUMNS = {"ret_1d": "chg_bp_1d", "ret_1w": "chg_bp_1w", "ret_1m": "chg_bp_1m",
              "ret_3m": "chg_bp_3m", "ret_ytd": "chg_bp_ytd"}
# Rows whose 1D..YTD figures are changes in an index or yield level, not price
# returns: the yields and the VOL-section ^ indices (^VIX). VXX/VIXY are traded
# securities and are not marked.
LEVEL_CHANGE_TICKERS = frozenset(t for s, t, _n, _b in UNIVERSE
                                 if t in YIELD_TICKERS or (s == "VOL" and t.startswith("^")))
# Signal legend addendum (no change to the rule).
SIGNAL_SERIES_NOTE = ("For volatility indices, volatility funds and FX pairs the signal is the "
                      "self-relative drawdown of that series.")
LEVEL_CHANGE_FOOTNOTE = ("\u2020 Change in an index or yield level, not the price return of a traded "
                         "security (yields in basis points; volatility indices in percent).")


def _bp_text(v, na: str = "-") -> str:
    """Basis-point change for display, e.g. '+86 bp'."""
    return na if v is None or pd.isna(v) else f"{v:+.0f} bp"


def _perf_value(row, col: str):
    """(value, is_bp) for a Performance column: bp change for yields, else the return."""
    if row.get("ticker") in YIELD_TICKERS and col in BP_COLUMNS:
        return row.get(BP_COLUMNS[col], np.nan), True
    return row.get(col, np.nan), False

# Synthetic tickers — NOT fetched from yfinance. Computed from underlying series.
SYNTHETIC_TICKERS = {"GVZ": "GLD", "OVX": "BNO"}  # proxy -> source for 20D vol

# ── RANKING EXCLUSIONS ────────────────────────────────────────────────────────
# Tickers excluded from Top 5 Gainers/Losers, Top Picks, RSR rankings.
# These are data/index instruments — not directly investable ETFs.
RANKING_EXCLUSIONS = [
    # Computed vol proxies
    "GVZ", "OVX",
    # Yield indices (divided by 10 for display, but not investable)
    "^TNX", "^IRX", "^FVX", "^TYX",
    # Volatility instruments — ranking them confuses "up = bad"
    "^VIX", "^VIX3M", "VIXY", "VXX",
    # FX pairs — not investable ETFs, must never appear in any ranking
    "EURUSD=X", "GBPUSD=X", "AUDUSD=X", "SGD=X", "CHF=X",
    "JPY=X", "CAD=X", "MXN=X", "KRW=X", "BRL=X", "DX-Y.NYB",
]


def is_rankable(ticker: str) -> bool:
    """True if instrument is eligible for performance / opportunity rankings."""
    return ticker not in RANKING_EXCLUSIONS


# Tickers for which fragility scoring is meaningless (computed proxies,
# fear-gauge indices). These show N/A in the Fragility tab.
FRAGILITY_EXCLUSIONS = ["GVZ", "OVX", "^VIX", "^VIX3M"]


# Tickers entirely hidden from all user-facing tabs (Performance, Risk,
# Fragility, Analysis RSR, accordion headers). These are computed proxies
# held internally for vol-regime signals but never shown as instruments.
DISPLAY_EXCLUSIONS = ["GVZ", "OVX", "^VIX3M"]


def is_displayable(ticker: str) -> bool:
    return ticker not in DISPLAY_EXCLUSIONS

# Displayable instrument count: total universe minus hidden computed proxies.
# Derived dynamically so it stays correct whenever UNIVERSE or DISPLAY_EXCLUSIONS changes.
N_INSTRUMENTS = len([t for _, t, _, _ in UNIVERSE if t not in DISPLAY_EXCLUSIONS])


# Tickers for which the Sharpe ratio is meaningless or misleading.
# Yield indices are rate levels, not tradable returns.
# BIL/SHY: T-Bill ETFs whose total return is almost entirely distributions;
# yfinance auto_adjust does not reliably capture dividend adjustments for these,
# so price-return Sharpe produces deeply negative values that are economically wrong.
SHARPE_EXCLUSIONS = ["^TNX", "^IRX", "^FVX", "^TYX", "BIL", "SHY"]


# Vol-of-vol is not a sensible display metric for volatility indices
# themselves (they routinely swing 50%+ in a day). Show N/A for their
# vol columns in the Risk tab and Performance sparkline.
VOL_VALUE_EXCLUSIONS = ["^VIX", "^VIX3M"]


# ── CURRENCY MAP ──────────────────────────────────────────────────────────────
# Returns are price return in the instrument's local currency
CURRENCY_MAP = {
    "EQ_US": "USD", "EQ_SECT": "USD", "EQ_IDX": "USD",
    "EQ_DM": "USD", "EQ_EM": "USD", "DEFENCE": "USD",
    "FI": "USD", "FI_INTL": "USD", "RATES": "USD", "CMD": "USD", "CMD_EQ": "USD",
    "CRYPTO": "USD", "VOL": "USD", "FX": "USD", "ALT": "USD",
}
# Per-ticker currency override for FX / cross-currency instruments
FX_CCY_MAP = {
    "EURUSD=X": "EUR", "GBPUSD=X": "GBP", "JPY=X": "JPY",
    "SGD=X": "SGD", "AUDUSD=X": "AUD", "CHF=X": "CHF",
    "CAD=X": "CAD", "MXN=X": "MXN", "KRW=X": "KRW", "BRL=X": "BRL",
    "DX-Y.NYB": "USD",
    # EQ_DM / EQ_EM display currencies (underlying local market)
    "EWA": "AUD", "EWG": "EUR", "EWJ": "JPY", "EWS": "SGD", "EWU": "GBP",
    "EWZ": "BRL", "FXI": "CNY", "EWY": "KRW",
    "EZA": "ZAR", "EWT": "TWD", "EWW": "MXN", "EIDO": "IDR", "VNM": "VND",
    "KSA": "SAR", "EWH": "HKD", "FLGB": "GBP",
    # INDA and SMIN are NYSE Arca USD-priced ETFs — no override needed (default is USD)
}


def _breadth_universe(columns) -> list:
    """Tradeable price instruments for breadth counts: no yields, no VOL-section series."""
    _sec = {t: s for s, t, _n, _b in UNIVERSE}
    return [t for t in columns
            if t in _sec and _sec[t] not in ("RATES", "VOL") and t not in DISPLAY_EXCLUSIONS]




# ── COLORS (report) ───────────────────────────────────────────────────────────

BG    = "#0d1117"
CARD  = "#161b22"
DARK  = "#21262d"
WHITE = "#e6edf3"
GREY  = "#8b949e"
ACNT  = "#58a6ff"
RED   = "#f85149"
AMBER = "#e3b341"
GREEN = "#3fb950"


def _ret_color(v: float) -> str:
    if pd.isna(v):   return GREY
    if v >=  0.02:   return "#3fb950"
    if v >=  0.005:  return "#7ee787"
    if v >=  0.0:    return "#a8d5b0"
    if v >= -0.005:  return "#ffa657"
    if v >= -0.02:   return "#ff7b72"
    return RED


def _sharpe_color(v: float) -> str:
    if pd.isna(v): return GREY
    if v > 1.0:    return GREEN
    if v > 0.0:    return AMBER
    return RED


_UNIVERSAL_AMBER = -0.07
_UNIVERSAL_RED   = -0.15

# Per-asset-class fragility RAG thresholds (watch, elevated, critical).
# v1 placeholder values pending re-calibration once the v2.3 engine is wired
# up (build_canonical_panel.build_panel() rename — see §1.2 of handoff doc).
# Sections not listed here (FX, RATES, VOL, ALT, DEFENCE) fall back to the
# universal (40, 55, 70) defaults.
_CLASS_RAG_THRESHOLDS = {
    "EQ":     (40, 55, 70),
    "FI":     (25, 38, 55),
    "CMD":    (40, 58, 75),
    "CRYPTO": (50, 65, 80),
}


def _historical_dd_percentiles(prices_df: pd.DataFrame, min_obs: int = 300) -> dict:
    """
    Per-instrument P10/P30 of the rolling-252-day-peak drawdown time series.
    Returns {ticker: (amber_thresh, red_thresh)} — both negative floats.
    Falls back to (_UNIVERSAL_AMBER, _UNIVERSAL_RED) when history is thin.
    Instruments are judged against their own distribution so Fixed Income
    flags at small absolute drawdowns and Crypto requires larger ones.
    """
    result = {}
    lv = prices_df.ffill(limit=5)
    for ticker in lv.columns:
        col = lv[ticker].dropna()
        if len(col) < min_obs:
            result[ticker] = (_UNIVERSAL_AMBER, _UNIVERSAL_RED)
            continue
        peak      = col.rolling(252, min_periods=1).max()
        dd_series = (col / peak - 1).dropna()
        if len(dd_series) < min_obs:
            result[ticker] = (_UNIVERSAL_AMBER, _UNIVERSAL_RED)
            continue
        p30 = float(np.percentile(dd_series, 30))
        p10 = float(np.percentile(dd_series, 10))
        if p30 >= 0 or p10 >= p30:
            result[ticker] = (_UNIVERSAL_AMBER, _UNIVERSAL_RED)
        else:
            result[ticker] = (p30, p10)
    return result


def _rag(dd: float, amber: float = _UNIVERSAL_AMBER, red: float = _UNIVERSAL_RED) -> tuple[str, str]:
    """RAG signal based on the drawdown from the 1Y high (252-session peak; not a maximum over a period).
    amber/red default to universal thresholds; pass per-instrument percentiles
    from _historical_dd_percentiles() for self-relative assessment.
    Missing data falls back to AMBER so every instrument has a signal
    and the RED/AMBER/GREEN counts reconcile with the universe size.
    """
    if pd.isna(dd): return AMBER, "AMBER"
    if dd < red:    return RED,   " RED "
    if dd < amber:  return AMBER, "AMBER"
    return GREEN, "GREEN"


# ── MARKET TONE (three-way gate) ──────────────────────────────────────────────
# Supports both the briefing's 5-state regime labels and the internal
# "Calm / Stressed / Crisis" labels produced by compute_regime().
REGIME_SCORE_MAP = {
    'Bull': 5, 'Neutral': 4, 'Volatile': 3, 'Bear': 2, 'Crisis': 1,
    'Calm': 4, 'Stressed': 2,
}


def calculate_market_tone(regime, fragility_score, rising_risk_count, total_instruments):
    """
    Three-way gate. ALL conditions must align for RISK-ON.
    Any single condition failing -> MIXED.
    Multiple conditions failing badly -> RISK-OFF.
    Returns (label, fg_color, bg_color).
    """
    rising_risk_pct = (rising_risk_count / total_instruments) if total_instruments > 0 else 0
    r_score = REGIME_SCORE_MAP.get(regime, 3)

    regime_ok    = r_score >= 4           # Calm / Neutral / Bull
    fragility_ok = fragility_score < 55   # below Stressed threshold
    risk_ok      = rising_risk_pct < 0.40

    if regime_ok and fragility_ok and risk_ok:
        return 'RISK-ON', '#3fb950', '#0d2318'

    # RISK-OFF only when conditions are genuinely severe — was previously
    # too aggressive (firing on a single gate). Now requires Crisis regime
    # or Crisis-level fragility (>= 75). Stressed regime alone maps to MIXED.
    if r_score <= 1 or fragility_score >= 75:
        return 'RISK-OFF', '#f85149', '#2d0f0e'

    return 'MIXED', '#e3b341', '#2d2106'


# ── Volatility direction (one rule, Dec 2026 D15) ────────────────────────────
# r = vol_20d / vol_1m_ago (both 21-return windows; displayed as "Vol 21D").
VOL_RISING_RATIO = 1.10
VOL_EASING_RATIO = 0.90


def vol_direction(vol_now, vol_ago) -> str:
    """'rising' (r >= 1.10), 'easing' (r <= 0.90), 'stable', or 'n/a' (missing or base <= 0)."""
    try:
        nv, av = float(vol_now), float(vol_ago)
    except (TypeError, ValueError):
        return "n/a"
    if not (np.isfinite(nv) and np.isfinite(av)) or av <= 0:
        return "n/a"
    r = round(nv / av, 12)   # so 0.11 / 0.10 counts as exactly 1.10
    if r >= VOL_RISING_RATIO:
        return "rising"
    if r <= VOL_EASING_RATIO:
        return "easing"
    return "stable"


def vol_direction_of_row(row) -> str:
    """vol_direction() for a metrics row; rows whose Vol 21D cell is shown N/A
    (VOL_VALUE_EXCLUSIONS, e.g. ^VIX) are 'n/a'."""
    if row.get("ticker") in VOL_VALUE_EXCLUSIONS:
        return "n/a"
    return vol_direction(row.get("vol_20d", np.nan), row.get("vol_1m_ago", np.nan))


def vol_direction_counts(df) -> dict:
    """Counts per class over the rows whose Vol 21D cell is displayed; n/a rows listed."""
    out = {"rising": 0, "stable": 0, "easing": 0, "na_tickers": []}
    for _, row in df.iterrows():
        d = vol_direction_of_row(row)
        if d == "n/a":
            out["na_tickers"].append(row.get("ticker"))
        else:
            out[d] += 1
    return out


def _median_shown(vals) -> tuple:
    """(median, n) over the values that are shown (NaN dropped); (None, 0) if none.
    The Risk and Fragility group rows use it ("n of N" when n < N)."""
    v = pd.Series(vals, dtype=float).dropna()
    if v.empty:
        return None, 0
    return float(v.median()), int(len(v))


def _count_rising_risk(df) -> int:
    """Instruments with rising vol under vol_direction() (r >= 1.10)."""
    return vol_direction_counts(df)["rising"]


# ══════════════════════════════════════════════════════════════════════════════
#  DATA  (with price cache for fast daily runs + full history)
# ══════════════════════════════════════════════════════════════════════════════

CACHE_FILE        = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "prices_cache.csv")
VOLUME_CACHE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "volumes_cache.csv")

# ── Corporate-action guard for the incremental cache refresh (see download()) ──
# A split re-adjusts ALL of a ticker's history at the source, but the incremental
# refresh only rewrites the last 60 days, leaving unadjusted older rows behind.
CA_RATIO_TOL      = 0.02   # flag if |median(fetched/cached) - 1| > 2% on overlapping dates
CA_MIN_OVERLAP    = 5      # need at least this many overlapping valid dates to judge
CA_SPLIT_FACTORS  = (2, 3, 4, 5, 6, 8, 10, 15, 20, 25, 50, 100)
CA_SPLIT_TOL      = 0.01   # ratio within 1% of a simple factor -> named as a split
CA_SANITY_MAX_RET = 0.40   # post-merge warning: |single-day return| above this ...
CA_SANITY_DAYS    = 90     # ... within the last N calendar days
CA_SANITY_EXCL_SECTIONS = {"CRYPTO", "FX", "VOL", "RATES"}

# ── Weekly full refresh (see download()) ──
# Yahoo re-scales all earlier closes at every distribution; the incremental refresh only
# rewrites 60 days and the 2% guard misses small steps, so old rows drift. A full refresh
# (Mondays UTC, or BK_FULL_REFRESH=1/true) re-bases every cached column on a full fetch.
FULL_REFRESH_MIN_ROWS    = 0.80   # per ticker: keep the cached column if the fresh fetch covers fewer of its valid dates
FULL_REFRESH_MIN_TICKERS = 0.90   # whole refresh: fall back to incremental if fewer tickers come back usable
FULL_REFRESH_REPORT_TOL  = 0.001  # report tickers whose oldest-10 fresh/old ratio is > 0.1% from 1

# ── IFM CANONICAL 43-ETF UNIVERSE ─────────────────────────────────────────────
# Used exclusively for system-level fragility score and regime detection.
# Matches institutional_fragility_monitor.py exactly — do not modify without
# updating IFM as well. Scores derived from this universe are CRO/GARP-comparable.
IFM_43_TICKERS = [
    # Global equity
    "ACWI", "SPY", "QQQ", "IWM", "EFA", "EEM", "VGK", "EWJ",
    # Asia / EM
    "MCHI", "INDA", "EWZ", "EWT",
    # Sectors
    "XLF", "XLE", "XLK", "XLV", "XLU", "XLP",
    # Fixed income
    "AGG", "LQD", "HYG", "TLT", "IEF", "SHY", "EMB",
    # Rates / inflation
    "TIP", "MBB",
    # Commodities
    "GLD", "SLV", "USO", "DBC", "DBA", "PDBC",
    # FX / alternatives
    "UUP", "FXE", "FXY",
    # Real assets
    "VNQ", "REET",
    # Crypto
    "IBIT", "ETHA",
    # Volatility / hedges
    "VIXY",
]


def _yf_download_safe(tickers, start, field="Close", batch_size=20, max_retries=3):
    """
    Download price or volume data with batching and retry logic.
    field: "Close" for prices, "Volume" for volumes.
    Never raises — returns what it can.
    """
    all_data = {}
    ticker_list = list(tickers)
    batches = [ticker_list[i:i+batch_size] for i in range(0, len(ticker_list), batch_size)]

    for batch in batches:
        for attempt in range(max_retries):
            try:
                data = yf.download(batch, start=start, auto_adjust=True, progress=False, timeout=30)
                if not data.empty:
                    if field in data.columns:
                        col_data = data[field]
                    else:
                        col_data = data.xs(field, axis=1, level=0)
                    if isinstance(col_data, pd.Series):
                        col_data = col_data.to_frame(name=batch[0])
                    if col_data.index.tz is not None:
                        col_data.index = col_data.index.tz_localize(None)
                    for t in batch:
                        if t in col_data.columns:
                            s = col_data[t].dropna()
                            if len(s) > 0:
                                all_data[t] = s
                break  # success
            except Exception as e:
                print(f"  Batch {field} download attempt {attempt+1} failed: {e}")
                if attempt < max_retries - 1:
                    time.sleep(3)
                else:
                    # Final fallback — try one by one
                    for t in batch:
                        try:
                            tk   = yf.Ticker(t)
                            hist = tk.history(start=start, auto_adjust=True)
                            if len(hist) > 0:
                                s = hist[field].dropna() if field in hist.columns else pd.Series(dtype=float)
                                if s.index.tz is not None:
                                    s.index = s.index.tz_localize(None)
                                if len(s) > 0:
                                    all_data[t] = s
                        except Exception:
                            print(f"    Failed individual {field}: {t}")

    if all_data:
        result = pd.DataFrame(all_data).sort_index()
        return result
    return pd.DataFrame()


def validate_cache(cache_path):
    """Check cache integrity. Returns True if cache is usable."""
    if not os.path.exists(cache_path):
        print("[Cache]  Missing — will download fresh")
        return False
    try:
        df = pd.read_csv(cache_path, index_col=0, parse_dates=True)
        if df.empty:
            print("[Cache]  Empty — rebuilding")
            return False
        latest = df.index.max()
        today = pd.Timestamp.today().normalize()
        age_days = (today - latest).days
        if age_days > 3:
            print(f"[Cache]  {age_days} days old — refreshing")
            return False
        print(f"[Cache]  Valid — {len(df.columns)} tickers, latest {latest.date()}")
        return True
    except Exception as e:
        print(f"[Cache]  Corrupt ({e}) — rebuilding")
        return False


def format_stale_badge(last_date):
    """HTML badge for data freshness based on last data date."""
    if last_date is None:
        return ''
    today = pd.Timestamp.today().normalize()
    if today.weekday() >= 5:
        today = today - pd.Timedelta(days=today.weekday() - 4)
    days_old = (today - last_date).days
    if days_old <= 1:
        return ''
    elif days_old <= 3:
        return (' <span style="font-size:8px;padding:1px 4px;border:1px solid #e3b341;'
                'border-radius:3px;color:#e3b341;margin-left:4px;">T-2</span>')
    else:
        return (' <span style="font-size:8px;padding:1px 4px;border:1px solid #f85149;'
                'border-radius:3px;color:#f85149;margin-left:4px;">STALE</span>')


def _split_label(ratio: float) -> str:
    """Name the simple split factor nearest to ratio = fetched/cached, within
    CA_SPLIT_TOL, or "non-split adjustment"."""
    if not np.isfinite(ratio) or ratio <= 0:
        return "non-split adjustment"
    for k in CA_SPLIT_FACTORS:
        if abs((1.0 / ratio) / k - 1.0) <= CA_SPLIT_TOL:
            return f"{k}:1 split"
        if abs(ratio / k - 1.0) <= CA_SPLIT_TOL:
            return f"1:{k} reverse split"
    return "non-split adjustment"


def _corporate_action_check(cached: pd.DataFrame, fetched: pd.DataFrame) -> tuple:
    """Compare freshly fetched closes with cached closes on the dates both hold
    (non-NaN, cached != 0). The ratio is the median of fetched/cached over the
    OLDEST min(10, n_overlap) of those dates, not the whole overlap: a split or
    distribution re-adjusts every date before its ex-date, so the oldest
    overlapping dates carry the full step even when most of the window is
    already post-event (a whole-overlap median would then sit near 1.0 and miss
    it). A median over 10 dates still ignores a single bad tick.
    Returns (flagged, skipped, ratios):
      flagged: [(ticker, median_ratio)] with |median_ratio - 1| > CA_RATIO_TOL
      skipped: [(ticker, n_overlap)] with fewer than CA_MIN_OVERLAP dates
      ratios:  {ticker: median_ratio} for every ticker that was checked
    Read-only."""
    flagged, skipped, ratios = [], [], {}
    for t in fetched.columns:
        if t not in cached.columns:
            continue
        f = fetched[t].dropna()
        c = cached[t].reindex(f.index)
        ok = c.notna() & (c != 0)
        n_ok = int(ok.sum())
        if n_ok < CA_MIN_OVERLAP:
            skipped.append((t, n_ok))
            continue
        # Oldest overlapping dates only: they precede any ex-date inside the window,
        # so they show the full adjustment step (see docstring).
        oldest = f.index[ok.values].sort_values()[:min(10, n_ok)]
        r = float((f[oldest] / c[oldest]).median())
        ratios[t] = r
        if abs(r - 1.0) > CA_RATIO_TOL:
            flagged.append((t, r))
    return flagged, skipped, ratios


def _large_move_warnings(prices: pd.DataFrame) -> None:
    """Warning only: single-day |return| > CA_SANITY_MAX_RET in the last
    CA_SANITY_DAYS days for equities/ETFs (crypto, FX, vol and rate indices
    excluded). Does not change any data."""
    cutoff = prices.index.max() - pd.Timedelta(days=CA_SANITY_DAYS)
    for sec, t, _n, _b in UNIVERSE:
        if sec in CA_SANITY_EXCL_SECTIONS or t in SYNTHETIC_TICKERS or t not in prices.columns:
            continue
        r = prices[t].dropna().pct_change()
        hits = r[(r.index > cutoff) & (r.abs() > CA_SANITY_MAX_RET)]
        for d, v in hits.items():
            print(f"[Data Sanity] {t} {v*100:+.1f}% on {d.date()} -- single-day move > "
                  f"{CA_SANITY_MAX_RET*100:.0f}%; check for an unadjusted corporate action")


def _utc_now() -> pd.Timestamp:
    """Current time in UTC (separate function so tests can patch the date)."""
    return pd.Timestamp.now(tz="UTC")


def _full_refresh_enabled() -> tuple:
    """(enabled, reason): env BK_FULL_REFRESH is "1"/"true" (any case), or today (UTC) is a Monday."""
    env = os.environ.get("BK_FULL_REFRESH", "").strip().lower()
    if env in ("1", "true"):
        return True, f"BK_FULL_REFRESH={env}"
    if _utc_now().weekday() == 0:
        return True, "Monday (UTC)"
    return False, ""


def _full_refresh_columns(cached: pd.DataFrame, fresh: pd.DataFrame, cols: list) -> tuple:
    """Re-base cached columns on a fresh full-history fetch. For each column in cols with
    cached data: if the fresh series covers at least FULL_REFRESH_MIN_ROWS of the column's
    cached valid dates, its values replace the cached ones on those dates (PR #9 method:
    the cache's index, NaN pattern and column order are kept; no dates added); otherwise
    the cached column is kept. Returns (new_df, refreshed, kept, ratios):
      refreshed: [ticker], kept: [(ticker, n_covered, n_cached)],
      ratios: {ticker: median fresh/old over the oldest 10 shared non-zero dates}.
    Does not modify `cached`."""
    new = cached.copy()
    refreshed, kept, ratios = [], [], {}
    for t in cols:
        c = cached[t].dropna()
        if len(c) == 0:
            continue
        f = fresh[t].dropna() if t in fresh.columns else pd.Series(dtype=float)
        sh = c.index.intersection(f.index).sort_values()
        if len(f) == 0 or len(sh) < FULL_REFRESH_MIN_ROWS * len(c):
            kept.append((t, len(sh), len(c)))
            continue
        new.loc[sh, t] = f.loc[sh].values
        refreshed.append(t)
        nz = sh[(c.loc[sh] != 0).values][:10]
        if len(nz):
            ratios[t] = float((f.loc[nz] / c.loc[nz]).median())
    return new, refreshed, kept, ratios


def download(lookback_days: int = 2520) -> tuple:
    """
    Download price and volume data for all universe instruments.
    Returns (prices, volumes) DataFrames.
    Uses smart incremental cache — only fetches new data when cache is fresh.
    Volume tickers: excludes synthetic, yield, and vol-index tickers (no meaningful volume).
    """
    # Real fetch list excludes synthetic tickers (computed post-download)
    tickers = [t for _s, t, _n, _b in UNIVERSE if t not in SYNTHETIC_TICKERS]
    # Volume is not meaningful for yield indices or vol fear gauges
    NO_VOLUME_TICKERS = set(YIELD_TICKERS) | {"^VIX", "^VIX3M", "GVZ", "OVX"}
    vol_tickers = [t for t in tickers if t not in NO_VOLUME_TICKERS]
    print(f"[Download] {len(tickers)} price tickers | {len(vol_tickers)} volume tickers | lookback={lookback_days} days ...")

    # ── PRICES ─────────────────────────────────────────────────────────────────
    cached = None
    cache_valid = validate_cache(CACHE_FILE)
    if cache_valid:
        try:
            cached = pd.read_csv(CACHE_FILE, index_col=0, parse_dates=True)
            if cached.index.tz is not None:
                cached.index = cached.index.tz_localize(None)
            print(f"[Cache]  Prices loaded {len(cached)} days (last: {cached.index[-1].date()})")
        except Exception as e:
            print(f"[Cache]  Price load failed: {e}")
            cached = None

    # Full refresh (weekly, or forced by env): re-base every cached price and volume
    # column on a fresh full-history fetch, then continue with the normal incremental
    # path below (which adds new dates). Aborted as a whole if too few tickers come back.
    fr_vol_fresh = None   # fresh full volume history, applied to the volume cache below
    fr_on, fr_why = _full_refresh_enabled()
    if fr_on and cached is not None:
        _fr_px = [t for t in tickers if t in cached.columns]
        _fr_vx = [t for t in vol_tickers if t in cached.columns]
        _fr_start = min(pd.Timestamp.today() - pd.Timedelta(days=lookback_days),
                        cached.index.min()).strftime("%Y-%m-%d")
        print(f"[Full Refresh] enabled ({fr_why}) -- full price and volume history for "
              f"{len(_fr_px)} tickers from {_fr_start}")
        _fr_p = _yf_download_safe(_fr_px, start=_fr_start, field="Close")
        _fr_v = _yf_download_safe(_fr_vx, start=_fr_start, field="Volume")
        _fr_new, _fr_ok, _fr_kept, _fr_r = _full_refresh_columns(
            cached, _fr_p if not _fr_p.empty else pd.DataFrame(index=cached.index), _fr_px)
        _fr_n = len(_fr_ok) + len(_fr_kept)
        _fr_vn = sum(1 for t in _fr_vx if t in _fr_v.columns)
        if _fr_n == 0 or len(_fr_ok) < FULL_REFRESH_MIN_TICKERS * _fr_n or \
                _fr_vn < FULL_REFRESH_MIN_TICKERS * len(_fr_vx):
            print(f"[Data Sanity] !!! FULL REFRESH ABORTED: usable price history for {len(_fr_ok)}/{_fr_n} "
                  f"tickers, volume history for {_fr_vn}/{len(_fr_vx)} (need {FULL_REFRESH_MIN_TICKERS:.0%}) "
                  f"-> caches unchanged, normal incremental refresh !!!")
        else:
            for t, n_cov, n_c in _fr_kept:
                print(f"[Data Sanity] Full refresh kept cached {t} prices: fresh covers {n_cov}/{n_c} "
                      f"cached dates (< {FULL_REFRESH_MIN_ROWS:.0%})")
            cached = _fr_new
            fr_vol_fresh = _fr_v
            _moved = sorted(((t, r) for t, r in _fr_r.items() if abs(r - 1.0) > FULL_REFRESH_REPORT_TOL),
                            key=lambda x: abs(x[1] - 1.0), reverse=True)
            print(f"[Full Refresh] prices: {len(_fr_ok)}/{_fr_n} tickers refreshed, {len(_fr_kept)} kept | "
                  f"oldest-10 fresh/old ratio off by > {FULL_REFRESH_REPORT_TOL:.1%}: {len(_moved)} tickers")
            for t, r in _moved:
                print(f"[Full Refresh]   {t:10s} {r:.4f}")

    new_tickers = []
    stale_tickers = []
    if cached is not None:
        new_tickers = [t for t in tickers if t not in cached.columns]
        if new_tickers:
            print(f"[Download] New price tickers (full history): {len(new_tickers)} -> "
                  f"{', '.join(new_tickers[:8])}{'...' if len(new_tickers) > 8 else ''}")
        # Tickers present in the cache but whose last data lags the cache max date by >30 days
        # have silently lost their refresh window (e.g. a batch failure left NaN rows).
        # Re-download them with the full lookback so no instrument stays silently stale.
        cache_max = cached.index.max()
        for t in tickers:
            if t in cached.columns:
                last_valid = cached[t].dropna()
                if len(last_valid) > 0 and (cache_max - last_valid.index[-1]).days > 30:
                    stale_tickers.append(t)
        if stale_tickers:
            print(f"[Download] Stale price tickers (re-fetching full history): {len(stale_tickers)} -> "
                  f"{', '.join(stale_tickers[:8])}{'...' if len(stale_tickers) > 8 else ''}")

    _needs_full = new_tickers + stale_tickers
    if cached is not None and len(cached) >= 756 and not _needs_full:
        start = (pd.Timestamp.today() - pd.Timedelta(days=60)).strftime("%Y-%m-%d")
        print(f"[Download] Price cache hit — refreshing last 60 days ...")
        fetch_list = tickers
    elif cached is not None and _needs_full:
        full_start = (pd.Timestamp.today() - pd.Timedelta(days=lookback_days)).strftime("%Y-%m-%d")
        full_prices = _yf_download_safe(_needs_full, start=full_start, field="Close")
        if not full_prices.empty:
            # Drop stale columns from cache before joining so fresh full-history data replaces them.
            cols_to_drop = [t for t in stale_tickers if t in cached.columns]
            if cols_to_drop:
                cached = cached.drop(columns=cols_to_drop)
            cached = cached.join(full_prices, how="outer")
        start = (pd.Timestamp.today() - pd.Timedelta(days=60)).strftime("%Y-%m-%d")
        fetch_list = [t for t in tickers if t in cached.columns and t not in _needs_full]
    else:
        start = (pd.Timestamp.today() - pd.Timedelta(days=lookback_days)).strftime("%Y-%m-%d")
        print(f"[Download] No price cache — full {lookback_days}-day download ...")
        fetch_list = tickers

    prices_new = _yf_download_safe(fetch_list, start=start, field="Close")
    if prices_new.empty and cached is None:
        raise RuntimeError("No price data returned from Yahoo Finance.")

    # Corporate-action guard: a split re-adjusts all history at the source, but the
    # merge below rewrites only the fetched window. If the fetched window disagrees
    # with the cache on its oldest overlapping dates (which hold the full step even
    # when the ex-date is mid-window), re-fetch that ticker's full history and
    # replace its column instead of keeping the old rows.
    ca_flagged = []   # every flagged ticker; its volume column is replaced below too
    if cached is not None and not prices_new.empty:
        _ca_flagged, _ca_skipped, _ = _corporate_action_check(cached, prices_new)
        if _ca_skipped:
            print(f"[Data Sanity] Corporate-action check skipped (< {CA_MIN_OVERLAP} overlapping dates): "
                  + ", ".join(f"{t} ({n})" for t, n in _ca_skipped))
        if _ca_flagged:
            _ca_tks = [t for t, _r in _ca_flagged]
            ca_flagged = list(_ca_tks)
            # Same fetch path as new/stale tickers; start no later than the cache's
            # first date so the replaced column keeps the cache's full span.
            _ca_start = min(pd.Timestamp.today() - pd.Timedelta(days=lookback_days),
                            cached.index.min()).strftime("%Y-%m-%d")
            _ca_full = _yf_download_safe(_ca_tks, start=_ca_start, field="Close")
            for t, r in _ca_flagged:
                if t in _ca_full.columns:
                    _idx = cached.index.union(_ca_full.index)
                    cached = cached.reindex(_idx)
                    cached[t] = _ca_full[t].reindex(_idx)
                    _what = "re-fetched"
                else:
                    # Never keep the unadjusted rows: drop the column; the next run
                    # sees a missing ticker and fetches its full history.
                    cached = cached.drop(columns=[t])
                    _what = "re-fetch FAILED -- column dropped, full fetch next run"
                print(f"[Data Sanity] {t} median fetched/cached = {r:.4f} -> {_split_label(r)} -> {_what}")

    if not prices_new.empty:
        if cached is not None:
            # Use update() rather than concat+dedup: concat with keep="last" would overwrite
            # freshly-joined stale-ticker data (e.g. SOXX/SMIN) with NaN rows from prices_new,
            # because prices_new excludes those tickers. update() only writes non-NaN values
            # from prices_new, leaving stale-ticker columns in cached untouched.
            all_idx = cached.index.union(prices_new.index)
            prices = cached.reindex(all_idx).copy()
            prices.update(prices_new, overwrite=True)
            prices = prices.sort_index()
        else:
            prices = prices_new
    else:
        prices = cached

    # Latest-bar gap repair: Yahoo can return a bar with close = null for a few tickers
    # (dropped above, so the cell stays NaN). Fill such holes on recent, well-covered
    # dates only; a later real bar overwrites the value through update() above.
    gap_cells, gap_hist = [], {}
    try:
        _gp_cols = [t for t in tickers if t in prices.columns]
        prices, _gp_rep, gap_hist = _gap_repair(prices, _gp_cols, _utc_now())
        gap_cells = [(d, t) for d, _n, _c, g in _gp_rep["checked"] for t in g]
        _gap_repair_print(_gp_rep)
    except Exception as e:
        print(f"[Gap Repair] failed, cache left as merged: {e}")

    _large_move_warnings(prices)

    try:
        os.makedirs(os.path.dirname(CACHE_FILE), exist_ok=True)
        prices.to_csv(CACHE_FILE)
        print(f"[Cache]  Prices saved {len(prices)} days")
    except Exception as e:
        print(f"[Cache]  Price save failed: {e}")

    prices = prices.ffill(limit=3).dropna(how="all")
    prices = prices[[t for t in tickers if t in prices.columns]]
    prices = _finish_price_panel(prices)

    print(f"[Download] Prices: {len(prices)} days | last close: {prices.index[-1].date()} | cols: {len(prices.columns)}")

    # ── VOLUMES ────────────────────────────────────────────────────────────────
    vcached = None
    vcache_valid = validate_cache(VOLUME_CACHE_FILE)
    if vcache_valid:
        try:
            vcached = pd.read_csv(VOLUME_CACHE_FILE, index_col=0, parse_dates=True)
            if vcached.index.tz is not None:
                vcached.index = vcached.index.tz_localize(None)
            print(f"[Cache]  Volumes loaded {len(vcached)} days (last: {vcached.index[-1].date()})")
        except Exception as e:
            print(f"[Cache]  Volume load failed: {e}")
            vcached = None

    # Full refresh, volume side (decided together with prices above).
    if fr_vol_fresh is not None and vcached is not None:
        _fv_cols = [t for t in vol_tickers if t in vcached.columns]
        _fv_new, _fv_ok, _fv_kept, _ = _full_refresh_columns(vcached, fr_vol_fresh, _fv_cols)
        for t, n_cov, n_c in _fv_kept:
            print(f"[Data Sanity] Full refresh kept cached {t} volumes: fresh covers {n_cov}/{n_c} "
                  f"cached dates (< {FULL_REFRESH_MIN_ROWS:.0%})")
        _fv_chg = sum(1 for t in _fv_ok if not _fv_new[t].equals(vcached[t]))
        print(f"[Full Refresh] volumes: {len(_fv_ok)}/{len(_fv_ok) + len(_fv_kept)} tickers refreshed, "
              f"{len(_fv_kept)} kept, {_fv_chg} columns changed")
        vcached = _fv_new

    new_vol_tickers = []
    if vcached is not None:
        new_vol_tickers = [t for t in vol_tickers if t not in vcached.columns]

    if vcached is not None and len(vcached) >= 756 and not new_vol_tickers:
        vstart = (pd.Timestamp.today() - pd.Timedelta(days=60)).strftime("%Y-%m-%d")
        vfetch_list = vol_tickers
    elif vcached is not None and new_vol_tickers:
        vstart = (pd.Timestamp.today() - pd.Timedelta(days=60)).strftime("%Y-%m-%d")
        vfull_start = (pd.Timestamp.today() - pd.Timedelta(days=lookback_days)).strftime("%Y-%m-%d")
        new_vols = _yf_download_safe(new_vol_tickers, start=vfull_start, field="Volume")
        if not new_vols.empty:
            vcached = vcached.join(new_vols, how="outer")
        vfetch_list = [t for t in vol_tickers if t in vcached.columns]
    else:
        vstart = (pd.Timestamp.today() - pd.Timedelta(days=lookback_days)).strftime("%Y-%m-%d")
        vfetch_list = vol_tickers

    # Corporate-action guard: replace the volume column of every ticker flagged
    # above (volumes are split-adjusted at the source too).
    _ca_vol = [t for t in ca_flagged if t in vol_tickers and vcached is not None
               and t in vcached.columns]
    if _ca_vol:
        _cav_start = min(pd.Timestamp.today() - pd.Timedelta(days=lookback_days),
                         vcached.index.min()).strftime("%Y-%m-%d")
        _cav_full = _yf_download_safe(_ca_vol, start=_cav_start, field="Volume")
        for t in _ca_vol:
            if t in _cav_full.columns:
                _vidx = vcached.index.union(_cav_full.index)
                vcached = vcached.reindex(_vidx)
                vcached[t] = _cav_full[t].reindex(_vidx)
                print(f"[Data Sanity] {t} volume history re-fetched")
            else:
                vcached = vcached.drop(columns=[t])
                print(f"[Data Sanity] {t} volume re-fetch FAILED -- column dropped, full fetch next run")
        vfetch_list = [t for t in vfetch_list if t in vcached.columns or t in new_vol_tickers]

    vols_new = _yf_download_safe(vfetch_list, start=vstart, field="Volume")

    if not vols_new.empty:
        volumes = pd.concat([vcached, vols_new]) if vcached is not None else vols_new
        volumes = volumes[~volumes.index.duplicated(keep="last")].sort_index()
    elif vcached is not None:
        volumes = vcached
    else:
        # Fallback: zero volumes — fragility engine handles gracefully
        print("[Download] WARNING: No volume data — liquidity pillar will be zero")
        volumes = pd.DataFrame(0.0, index=prices.index, columns=prices.columns)

    # Gap repair, volume side: only (date, ticker) cells that were price gaps AND are NaN here.
    if gap_cells:
        try:
            _gv_cells = [(d, t) for d, t in gap_cells if t in vol_tickers]
            volumes, _gv_filled, _gv_found = _gap_repair_volumes(volumes, _gv_cells, gap_hist)
            if not _gv_found:
                print(f"[Gap Repair] volumes: no NaN volume on the {len(_gv_cells)} price-gap cell(s) -> untouched")
            else:
                print(f"[Gap Repair] volumes: {len(_gv_found)} NaN on price-gap cells, {len(_gv_filled)} filled from history")
                for d, t, v in _gv_filled:
                    print(f"[Gap Repair]   {d.date()} {t:10s} volume {v:.0f}")
        except Exception as e:
            print(f"[Gap Repair] volume repair failed, volumes left as merged: {e}")

    try:
        volumes.to_csv(VOLUME_CACHE_FILE)
        print(f"[Cache]  Volumes saved {len(volumes)} days")
    except Exception as e:
        print(f"[Cache]  Volume save failed: {e}")

    volumes = volumes.reindex(prices.index).ffill(limit=3).fillna(0.0)
    # Align columns: only tickers present in prices and not excluded
    shared_cols = [t for t in prices.columns if t in volumes.columns and t not in NO_VOLUME_TICKERS]
    volumes = volumes.reindex(columns=prices.columns, fill_value=0.0)

    print(f"[Download] Volumes: {len(volumes)} days | vol cols with data: {(volumes > 0).any().sum()}")
    return prices, volumes


def _finish_price_panel(prices: pd.DataFrame, correct_yields: bool = True) -> pd.DataFrame:
    """Apply the yield /10 correction and add the synthetic GVZ/OVX columns."""
    # Yield ticker correction: yfinance returns x10 values
    if correct_yields:
        for yt in YIELD_TICKERS:
            if yt in prices.columns:
                prices[yt] = prices[yt] / 10.0

    # Synthetic tickers: compute GVZ/OVX as 20D rolling vol of GLD/BNO
    for proxy, source in SYNTHETIC_TICKERS.items():
        if source in prices.columns:
            rets = prices[source].pct_change()
            rolling_vol = rets.rolling(window=20).std() * (252 ** 0.5) * 100.0
            prices[proxy] = rolling_vol.bfill()
    return prices


def cut_to_last_completed_session(frame, now_utc=None):
    """New frame holding only the rows dated on or before the last completed
    NYSE session at now_utc (market_freshness.last_completed_nyse_session();
    None = now). Drops a still-open session (e.g. a row with only crypto/FX
    prices before the US close) and, on a weekend or holiday run, the
    calendar rows after the last session. In memory only: the input is not
    modified and nothing is written. None or an empty frame is returned as is."""
    if frame is None or len(frame.index) == 0:
        return frame
    if now_utc is not None and getattr(now_utc, "tzinfo", None) is not None:
        now_utc = pd.Timestamp(now_utc).tz_convert("UTC").tz_localize(None).to_pydatetime()
    cut = pd.Timestamp(_last_completed_nyse_session(now_utc))
    return frame.loc[frame.index <= cut].copy()


def load_trading_day_panel(calendar_prices: pd.DataFrame) -> pd.DataFrame:
    """
    Price panel with one row per completed NYSE session, for anything that
    counts rows as trading days (returns, vol, moving averages, breadth).

    download() returns a calendar-daily panel forward-filled across weekends
    and holidays. This one is rebuilt from the raw cache: weekend, holiday and
    still-open-session rows are dropped. Within the remaining rows an
    instrument with no print is carried for at most 3 sessions, except on the
    last row, which is left as reported so a missing close stays missing.
    """
    from_cache = True
    try:
        raw = pd.read_csv(CACHE_FILE, index_col=0, parse_dates=True)
        if raw.index.tz is not None:
            raw.index = raw.index.tz_localize(None)
        raw = raw[[t for t in calendar_prices.columns if t in raw.columns]]
    except Exception as e:
        print(f"[Panel]  Raw cache unreadable ({e}) -- trading-day panel built from the filled panel")
        raw = calendar_prices.drop(columns=[c for c in SYNTHETIC_TICKERS if c in calendar_prices.columns])
        from_cache = False

    raw = raw[raw.index <= pd.Timestamp(_last_completed_nyse_session())]
    sessions = None
    try:
        import pandas_market_calendars as _mcal
        _sched = _mcal.get_calendar("NYSE").schedule(
            start_date=str(raw.index[0].date()), end_date=str(raw.index[-1].date()))
        sessions = raw.index.intersection(pd.DatetimeIndex(_sched.index))
    except Exception:
        pass
    if sessions is None or len(sessions) == 0:
        # No calendar library: a weekday on which at least half the panel printed.
        _wk = raw[raw.index.dayofweek < 5]
        sessions = _wk.index[_wk.notna().sum(axis=1) >= _wk.shape[1] * 0.5]

    td = raw.loc[sessions].dropna(how="all")
    filled = td.ffill(limit=3)
    filled.iloc[-1] = td.iloc[-1]
    filled = _finish_price_panel(filled, correct_yields=from_cache)
    filled = filled[[c for c in calendar_prices.columns if c in filled.columns]]
    print(f"[Panel]  Trading-day panel: {len(filled)} sessions | last: {filled.index[-1].date()} "
          f"| cols: {len(filled.columns)}")
    return filled


RF_WINDOW_SESSIONS = 252
RF_FALLBACK_TEXT = "rf 4.5% (fallback: ^IRX unavailable)"


def _risk_free_from_panel(prices: pd.DataFrame) -> tuple:
    """(rf as a decimal, display text) from the trailing RF_WINDOW_SESSIONS-session
    mean of ^IRX on a session panel (stored as percent / 10)."""
    if "^IRX" in prices.columns:
        irx = prices["^IRX"].tail(RF_WINDOW_SESSIONS).dropna()
        if len(irx):
            pct = float(irx.mean()) * YIELD_PANEL_TO_PCT
            if np.isfinite(pct):
                return pct / 100.0, (f"rf {pct:.2f}% = trailing {RF_WINDOW_SESSIONS}-session "
                                     f"mean of the 13-week bill")
    print("[Sharpe] ^IRX unavailable -> rf 4.5% fallback")
    return RISK_FREE_RATE, RF_FALLBACK_TEXT


def _rf_text(df) -> str:
    """Display text for the rf behind df["sharpe"] (set by compute_metrics)."""
    return getattr(df, "attrs", {}).get("rf_text", RF_FALLBACK_TEXT)


def compute_metrics(prices: pd.DataFrame) -> pd.DataFrame:
    today = prices.index[-1]

    # BUG FIX (08 Sep 2026): the "latest" row (today) is frequently mostly
    # NaN when this runs intraday -- Yahoo hasn't posted closes for most
    # tickers yet (confirmed: 99/112 columns NaN on a same-day run). Every
    # point-in-time ratio below (_ret, ytd, max_dd) used prices.iloc[-1]
    # directly, so a sparse "today" row silently produced NaN for almost
    # every instrument's 1W/1M/3M/YTD -- rendered as "--" on the Performance
    # tab -- AND fed max_dd=NaN into _rag(), which *defaults missing data to
    # AMBER by design* ("every instrument has a signal"). The combination
    # meant the RED/AMBER/GREEN signal column was silently defaulting to
    # AMBER for the majority of instruments on affected runs, not genuinely
    # reflecting drawdown. Fixed the same way as the fragility pillar fix:
    # read each column's last KNOWN-VALID price (bounded ffill, not
    # unlimited, so a genuinely stale/delisted ticker still shows as missing
    # rather than being silently carried forward indefinitely) instead of
    # the literal last row. Rolling-window stats below (vol/Sharpe, which
    # use .pct_change() over a window) are left on raw `prices` -- pandas'
    # std() already skips an isolated NaN correctly there, same reasoning
    # as the fragility engine's window-tolerant pillars vs point-in-time
    # ratio pillars.
    #
    # Limit chosen as 5, not 3: verified directly against the real
    # 08 Sep 2026 cache that a 3-day gap (Sat/Sun/Mon-holiday, e.g. US Labor
    # Day) plus an intraday "today" row is a normal 4-consecutive-NaN
    # sequence for US equity tickers -- a limit of 3 would still leave
    # "today" unfilled in that exact, common case. 5 comfortably bridges a
    # long weekend + a not-yet-closed today, while still capping a
    # genuinely stale/delisted ticker rather than carrying it forward
    # indefinitely -- same bound already used for the FRED level series fix.
    prices_lv     = prices.ffill(limit=5)
    dd_thresholds = _historical_dd_percentiles(prices)
    _stale_today  = prices.iloc[-1].isna() & prices_lv.iloc[-1].notna()
    if _stale_today.any():
        print(f"[Data Sanity] {_stale_today.sum()}/{len(_stale_today)} tickers had no "
              f"price for {today.date()} yet -- using last known close (<=5 days back) "
              f"for 1W/1M/3M/YTD/drawdown instead of showing a false gap")

    def _ret(n: int) -> pd.Series:
        if len(prices) <= n:
            return pd.Series(np.nan, index=prices.columns)
        if n == 1:
            # 1D return needs an actual fresh close to mean anything -- if
            # we ffilled a stale price forward, numerator == denominator and
            # this would silently report a fake "+0.0%" instead of honestly
            # showing no data yet. Keep this one strict (unfilled).
            return prices.iloc[-1] / prices.iloc[-1 - n] - 1
        return prices_lv.iloc[-1] / prices.iloc[-1 - n] - 1

    # YTD vs the prior year-end close (Dec 2026, D11): per ticker, the last valid
    # close on or before 31 Dec of the previous year. The base may sit at most
    # YTD_BASE_MAX_GAP_DAYS calendar days before 31 Dec; a ticker with no close in
    # that window (e.g. listed after year-end) gets NaN and the cell shows "-".
    # Was the first close of the current year (bfill within the year slice).
    # Numerator unchanged: each column's last known close (prices_lv).
    _ye = pd.Timestamp(year=today.year - 1, month=12, day=31)
    _pre = prices[prices.index <= _ye]
    ytd_base = pd.Series(np.nan, index=prices.columns)
    for _c in prices.columns:
        _lv = _pre[_c].last_valid_index() if len(_pre) else None
        if _lv is not None and (_ye - _lv).days <= YTD_BASE_MAX_GAP_DAYS:
            ytd_base[_c] = _pre[_c].loc[_lv]
    ytd = prices_lv.iloc[-1] / ytd_base - 1

    # Yields: change in level in basis points for display (ret_* stay as computed).
    # The panel holds yields /10 (_finish_price_panel), so x YIELD_PANEL_TO_PCT
    # gives percent and x100 gives bp. Same windows and fills as _ret() / ytd.
    def _bp(then: pd.Series, now: pd.Series) -> pd.Series:
        return (now - then) * YIELD_PANEL_TO_PCT * 100.0
    _nan_s = pd.Series(np.nan, index=prices.columns)
    chg_bp = {
        "chg_bp_1d":  _bp(prices.iloc[-2], prices.iloc[-1]) if len(prices) > 1 else _nan_s,
        "chg_bp_1w":  _bp(prices.iloc[-6], prices_lv.iloc[-1]) if len(prices) > 5 else _nan_s,
        "chg_bp_1m":  _bp(prices.iloc[-22], prices_lv.iloc[-1]) if len(prices) > 21 else _nan_s,
        "chg_bp_3m":  _bp(prices.iloc[-64], prices_lv.iloc[-1]) if len(prices) > 63 else _nan_s,
        "chg_bp_ytd": _bp(ytd_base, prices_lv.iloc[-1]),
    }

    # Displayed returns are the raw adjusted-close returns for every ticker. The old
    # RETURN_SANITY_MAX blanking (BNO/UNG/SLV/GLD/DBC/DBA/COPX) was removed in Dec 2026:
    # BNO's +107.7% YTD matched Yahoo's raw and adjusted closes; corporate actions are
    # now caught in download() (PR #12 guard, weekly full refresh).
    _ret_1m_series = _ret(21)
    _ret_3m_series = _ret(63)

    # Vol computations use prices_lv (ffill limit=5) so a sparse intraday "today"
    # row — the common case when this runs before all closes are posted — does not
    # create a missing return that silently deflates vol_now or skews vol_20d.
    # Consistent with how drawdown peak already uses prices_lv.
    ret_chg  = prices_lv.pct_change()

    # Vol as of latest date: 5-day realised vol annualised (captures current regime)
    vol_now  = prices_lv.pct_change().tail(6).std() * np.sqrt(252)

    # Vol 1 month ago: 21 returns ending 21 trading days back
    vol_1m_ago = (
        ret_chg.iloc[-42:-21].std() * np.sqrt(252)
        if len(ret_chg) >= 42
        else pd.Series(np.nan, index=prices.columns)
    )

    # 21-return annualised vol ("Vol 21D"; short-term, for the signal column)
    vol_20d = ret_chg.tail(21).std() * np.sqrt(252)

    # Risk-free rate for the displayed Sharpe (Dec 2026 D16): mean of the 13-week
    # bill yield (^IRX) over the last 252 sessions of this panel, as a decimal.
    # The panel holds yields / 10, so x YIELD_PANEL_TO_PCT gives percent (as the
    # bp display). Missing ^IRX -> RISK_FREE_RATE (4.5%) with a printed fallback.
    rf_rate, rf_text = _risk_free_from_panel(prices)

    # 1-year annualised vol + Sharpe
    daily_ret_1y = prices_lv.pct_change().tail(252)
    vol_1y       = daily_ret_1y.std() * np.sqrt(252)
    ann_ret_1y   = daily_ret_1y.mean() * 252
    # For very low-vol instruments (e.g. T-Bills), cap vol at 0.5% minimum to prevent extreme Sharpe
    vol_1y_adj   = vol_1y.clip(lower=0.005)
    sharpe       = ((ann_ret_1y - rf_rate) / vol_1y_adj.replace(0, np.nan)).clip(-5, 5)

    # Drawdown from the 1Y high (252-session rolling peak) -- the current
    # drawdown, not the maximum drawdown over a period. Labelled "DD 1Y high".
    # THIRD BUG FIX (08 Sep 2026, found while verifying the fix above):
    # cummax() does NOT backfill a NaN input position -- peak.iloc[-1] was
    # itself NaN for every ticker whose "today" row was NaN (confirmed:
    # 101/115), independent of the numerator fix above. Compute the rolling
    # peak on the ffilled series so the running max at the last position
    # reflects the true peak through the last known-valid close.
    # Raw adjusted closes only: the old +/-15% daily cap for PALL/PPLT/SLV/GLD was
    # removed in Dec 2026 (it trimmed real moves, e.g. SLV -28.5% on 30 Jan 2026).
    prices_lv_dd = prices_lv
    window  = min(252, len(prices))
    peak    = prices_lv_dd.tail(window).cummax()
    max_dd  = prices_lv_dd.iloc[-1] / peak.iloc[-1] - 1

    # Sparkline data: last 20 trading days, normalised to first value
    spark_window = min(20, len(prices))
    spark_prices = prices.tail(spark_window)

    # Detect if market was closed today
    # Only check equity tickers (FX/Crypto trade 24/7 and skew the signal)
    ret1d_vals = _ret(1)
    _non_eq_sections = {"FX", "CRYPTO", "VOL", "RATES"}
    eq_tickers = [t for s, t, _n, _b in UNIVERSE
                  if t in prices.columns and s not in _non_eq_sections
                  and t not in SYNTHETIC_TICKERS]
    eq_ret1d = ret1d_vals.reindex(eq_tickers).dropna()
    nonzero_eq = (eq_ret1d.abs() > 1e-4).sum()
    market_open_today = nonzero_eq >= max(3, len(eq_ret1d) * 0.15)

    rows = []
    for sec, ticker, name, _bucket in UNIVERSE:
        if ticker not in prices.columns:
            continue
        # Internal-only tickers (GVZ/OVX proxies) — never surface as rows.
        if ticker in DISPLAY_EXCLUSIONS:
            continue
        _amber, _red = dd_thresholds.get(ticker, (_UNIVERSAL_AMBER, _UNIVERSAL_RED))
        rc, rl = _rag(max_dd.get(ticker, np.nan), amber=_amber, red=_red)
        # Normalised sparkline series (percent from 20-day-ago base)
        sp = spark_prices[ticker].dropna()
        spark = list((sp / sp.iloc[0] - 1) * 100) if len(sp) > 1 else []
        rows.append({
            "section":          sec,
            "ticker":           ticker,
            "name":             name,
            "ret_1d":           ret1d_vals.get(ticker, np.nan),
            "ret_1w":           _ret(5).get(ticker, np.nan),
            "ret_1m":           _ret_1m_series.get(ticker, np.nan),
            "ret_3m":           _ret_3m_series.get(ticker, np.nan),
            "ret_ytd":          ytd.get(ticker, np.nan),
            "vol_20d":          vol_20d.get(ticker, np.nan),
            "vol_now":          vol_now.get(ticker, np.nan),
            "vol_1m_ago":       vol_1m_ago.get(ticker, np.nan),
            "max_dd":           max_dd.get(ticker, np.nan),
            "sharpe":           sharpe.get(ticker, np.nan),
            "rag_color":        rc,
            "rag_label":        rl,
            "spark":            spark,
            "market_open":      market_open_today,
            "currency":         FX_CCY_MAP.get(ticker, CURRENCY_MAP.get(sec, "USD")),
            **{k: (v.get(ticker, np.nan) if ticker in YIELD_TICKERS else np.nan)
               for k, v in chg_bp.items()},
        })

    ord_map = {s: i for i, s in enumerate(SECTION_ORDER)}
    df = pd.DataFrame(rows)
    df["_o"] = df["section"].map(ord_map).fillna(99)
    df = df.sort_values(["_o", "name"]).drop(columns="_o").reset_index(drop=True)
    df.attrs["rf"] = rf_rate
    df.attrs["rf_text"] = rf_text
    return df


# ══════════════════════════════════════════════════════════════════════════════
#  VISUAL REPORT (PNG + PDF)
# ══════════════════════════════════════════════════════════════════════════════

def _fmt(v: float, signed: bool = True, dec: int = 1, pct: bool = True) -> str:
    if pd.isna(v): return "-"
    if pct:
        return f"{v * 100:+.{dec}f}%" if signed else f"{v * 100:.{dec}f}%"
    return f"{v:+.{dec}f}" if signed else f"{v:.{dec}f}"


def render_report(df: pd.DataFrame, as_of: str, out_dir: str) -> tuple[str, str]:
    # ── Layout constants ──
    FIG_W     = 28.0   # wider canvas
    HDR_ROWS  = 3.2
    COLHDR_R  = 1.2
    SEC_ROWS  = 1.0
    DATA_ROWS = 1.5    # tall rows → readable text
    FOOT_ROWS = 0.8
    ROW_INCH  = 0.36   # inches per row-unit → controls overall height

    n_sections = df["section"].nunique()
    n_assets   = len(df)
    total_h    = HDR_ROWS + COLHDR_R + n_sections * SEC_ROWS + n_assets * DATA_ROWS + FOOT_ROWS
    FIG_H      = total_h * ROW_INCH

    # Font sizes
    FS_TITLE   = 24
    FS_SUB     = 11
    FS_RAG_N   = 22
    FS_RAG_L   = 10
    FS_COLHDR  = 11
    FS_SECHDR  = 10
    FS_NAME    = 11
    FS_TICKER  = 10
    FS_DATA    = 11
    FS_FOOT    = 9

    # Detect market closed (all 1D returns ~0)
    market_open = bool(df["market_open"].iloc[0]) if "market_open" in df.columns else True

    # ── Column x positions (0–100 scale) ──
    # Trend sparkline always shown; 1D suppressed when market closed
    if market_open:
        CX = {
            "name":    1.5,
            "ticker":  27.0,
            "trend":   33.5,
            "1d":      39.5,
            "1w":      46.0,
            "1m":      52.5,
            "3m":      59.0,
            "ytd":     65.5,
            "vol":     72.0,
            "dd":      79.0,
            "sharpe":  86.0,
            "sig":     94.0,
        }
    else:
        CX = {
            "name":    1.5,
            "ticker":  27.0,
            "trend":   33.5,
            "1w":      41.0,
            "1m":      49.0,
            "3m":      57.0,
            "ytd":     65.0,
            "vol":     73.0,
            "dd":      80.5,
            "sharpe":  88.0,
            "sig":     95.5,
        }

    fig = plt.figure(figsize=(FIG_W, FIG_H), facecolor=BG)
    ax  = fig.add_axes([0.0, 0.0, 1.0, 1.0])
    ax.set_xlim(0, 100)
    ax.set_ylim(0, total_h)
    ax.set_facecolor(BG)
    ax.axis("off")

    # ── Header ──
    y     = total_h
    hdr_y = y - HDR_ROWS
    ax.add_patch(Rectangle((0, hdr_y), 100, HDR_ROWS, facecolor="#1c2128", zorder=0))

    ax.text(2, hdr_y + HDR_ROWS * 0.70,
            "BK  MARKET  DASHBOARD",
            fontsize=FS_TITLE, fontweight="bold", color=WHITE,
            ha="left", va="center", family="monospace")
    ax.text(2, hdr_y + HDR_ROWS * 0.26,
            f"As of  {as_of}   |   {N_INSTRUMENTS}-instrument universe   |   "
            f"Source: Yahoo Finance   |   Price return, local currency",
            fontsize=FS_SUB, color=GREY, ha="left", va="center")

    # RAG summary counts (top-right of header)
    n_red   = (df["rag_label"].str.strip() == "RED").sum()
    n_amber = (df["rag_label"].str.strip() == "AMBER").sum()
    n_green = (df["rag_label"].str.strip() == "GREEN").sum()
    for xi, (lbl, cnt, col) in enumerate([
        ("RED",   n_red,   RED),
        ("AMBER", n_amber, AMBER),
        ("GREEN", n_green, GREEN),
    ]):
        xp = 77 + xi * 8
        ax.text(xp, hdr_y + HDR_ROWS * 0.72, str(cnt),
                fontsize=FS_RAG_N, fontweight="bold", color=col, ha="center", va="center")
        ax.text(xp, hdr_y + HDR_ROWS * 0.26, lbl,
                fontsize=FS_RAG_L, color=GREY, ha="center", va="center")

    y = hdr_y

    # ── Column header bar ──
    ch_y = y - COLHDR_R
    ax.add_patch(Rectangle((0, ch_y), 100, COLHDR_R, facecolor=DARK, zorder=0))
    col_hdrs = [
        ("name",   "Asset",      "left"),
        ("ticker", "Ticker",     "center"),
        ("trend",  "20D Trend",  "center"),
    ]
    if market_open:
        col_hdrs.append(("1d", "1D", "center"))
    col_hdrs += [
        ("1w",     "1W",      "center"),
        ("1m",     "1M",      "center"),
        ("3m",     "3M",      "center"),
        ("ytd",    "YTD",     "center"),
        ("vol",    "Vol 21D", "center"),
        ("dd",     "DD 1Y high",  "center"),
        ("sharpe", "Sharpe",  "center"),
        ("sig",    "Signal",  "center"),
    ]
    for key, lbl, ha in col_hdrs:
        ax.text(CX[key], ch_y + COLHDR_R * 0.5, lbl,
                fontsize=FS_COLHDR, fontweight="bold", color=ACNT, ha=ha, va="center")

    y        = ch_y
    prev_sec = None

    # ── Data rows ──
    for _, row in df.iterrows():

        # Section divider
        if row["section"] != prev_sec:
            prev_sec = row["section"]
            s_y      = y - SEC_ROWS
            ax.add_patch(Rectangle((0, s_y), 100, SEC_ROWS, facecolor=CARD, zorder=0))
            ax.text(CX["name"], s_y + SEC_ROWS * 0.5,
                    SECTION_LABELS.get(row["section"], row["section"]),
                    fontsize=FS_SECHDR, fontweight="bold", color=ACNT,
                    ha="left", va="center", alpha=0.9)
            y = s_y

        r_y = y - DATA_ROWS
        ax.add_patch(Rectangle((0, r_y), 100, DATA_ROWS, facecolor=BG, zorder=0))
        ax.axhline(r_y, color=DARK, lw=0.5, xmin=0.01, xmax=0.99)
        mid = r_y + DATA_ROWS * 0.5

        # Name + ticker
        ax.text(CX["name"],   mid, row["name"][:32]
                + (" \u2020" if row["ticker"] in LEVEL_CHANGE_TICKERS else ""),
                fontsize=FS_NAME, color=WHITE, ha="left", va="center")
        ax.text(CX["ticker"], mid, row["ticker"],
                fontsize=FS_TICKER, color=GREY, ha="center", va="center", family="monospace")

        # ── Sparkline (20-day trend mini chart) ──────────────────────────────
        spark = row.get("spark", [])
        if len(spark) > 1:
            sp_arr   = np.array(spark)
            sp_color = GREEN if sp_arr[-1] >= 0 else RED
            # Convert data coords → axes (0-100 x, 0-total_h y)
            sp_w   = 4.5   # width in data-x units
            sp_h   = DATA_ROWS * 0.65
            sp_x0  = CX["trend"] - sp_w / 2
            sp_y0  = mid - sp_h / 2
            sp_x1  = CX["trend"] + sp_w / 2
            sp_y1  = mid + sp_h / 2
            # Normalise data to fit in box
            mn, mx = sp_arr.min(), sp_arr.max()
            rng    = mx - mn if mx != mn else 1.0
            xs = np.linspace(sp_x0, sp_x1, len(sp_arr))
            ys = sp_y0 + (sp_arr - mn) / rng * sp_h
            # Shaded fill under/over zero line
            zero_y = sp_y0 + (0 - mn) / rng * sp_h
            zero_y = np.clip(zero_y, sp_y0, sp_y1)
            ax.fill_between(xs, zero_y, ys,
                            where=(ys >= zero_y), color=GREEN, alpha=0.18, linewidth=0)
            ax.fill_between(xs, zero_y, ys,
                            where=(ys < zero_y),  color=RED,   alpha=0.18, linewidth=0)
            ax.plot(xs, ys, color=sp_color, linewidth=0.9, solid_capstyle="round")
            # Zero baseline
            ax.axhline(zero_y, xmin=(sp_x0 / 100), xmax=(sp_x1 / 100),
                       color=GREY, linewidth=0.3, alpha=0.5)

        # Return columns
        ret_cols = []
        if market_open:
            ret_cols.append(("1d", "ret_1d"))
        ret_cols += [("1w", "ret_1w"), ("1m", "ret_1m"), ("3m", "ret_3m"), ("ytd", "ret_ytd")]
        for key, col_key in ret_cols:
            v = row[col_key]
            _pv, _is_bp = _perf_value(row, col_key)   # yields: bp change as text
            ax.text(CX[key], mid, _bp_text(_pv) if _is_bp else _fmt(v),
                    fontsize=FS_DATA, color=_ret_color(v), ha="center", va="center",
                    family="monospace")

        # Vol 21D (21 daily returns; unsigned, grey — informational)
        ax.text(CX["vol"], mid, _fmt(row["vol_20d"], signed=False),
                fontsize=FS_DATA, color=GREY, ha="center", va="center", family="monospace")

        # Drawdown from 1Y high
        v_dd = row["max_dd"]
        ax.text(CX["dd"], mid, _fmt(v_dd),
                fontsize=FS_DATA, color=_ret_color(v_dd), ha="center", va="center",
                family="monospace")

        # Sharpe
        v_sh = row["sharpe"]
        ax.text(CX["sharpe"], mid, _fmt(v_sh, pct=False, dec=2),
                fontsize=FS_DATA, color=_sharpe_color(v_sh), ha="center", va="center",
                family="monospace")

        # Signal (dot + label)
        rc = row["rag_color"]
        ax.text(CX["sig"] - 2.5, mid, "●", fontsize=FS_DATA + 2, color=rc, ha="center", va="center")
        ax.text(CX["sig"] + 2.5, mid, row["rag_label"].strip(),
                fontsize=FS_DATA - 1, color=rc, ha="center", va="center")

        y = r_y

    # ── Footer ──
    ax.text(2, FOOT_ROWS * 0.5,
            "Signal: Self-relative to each instrument's own drawdown history (P10/P30 = red/amber) — falls back to RED < -15% / AMBER -15% to -7% / GREEN > -7% only when history is thin (<14mo). " + SIGNAL_SERIES_NOTE + "   |   "
            "Vol 21D = annualised vol of the last 21 daily returns   |   Sharpe = 1Y excess return / vol  (" + _rf_text(df) + ")   |   "
            + LEVEL_CHANGE_FOOTNOTE,
            fontsize=FS_FOOT, color=GREY, ha="left", va="center")
    ax.text(98, FOOT_ROWS * 0.5,
            f"Generated {datetime.now().strftime('%Y-%m-%d %H:%M')}   |   CONFIDENTIAL",
            fontsize=FS_FOOT, color=GREY, ha="right", va="center")

    # ── Save ──
    os.makedirs(out_dir, exist_ok=True)
    tag      = datetime.now().strftime("%Y%m%d_%H%M")
    png_path = os.path.join(out_dir, f"market_dashboard_{tag}.png")
    pdf_path = os.path.join(out_dir, f"market_dashboard_{tag}.pdf")

    fig.savefig(png_path, dpi=150, bbox_inches="tight", facecolor=BG)
    with PdfPages(pdf_path) as pdf:
        pdf.savefig(fig, bbox_inches="tight", facecolor=BG)
    plt.close(fig)

    return png_path, pdf_path


# ══════════════════════════════════════════════════════════════════════════════
#  EMAIL BRIEF (HTML)
# ══════════════════════════════════════════════════════════════════════════════

def _ec_ret(v):
    """Email color + formatted string for a return (fraction)."""
    if v is None or (isinstance(v, float) and np.isnan(v)):
        return "#6b7280", "-"
    pct  = v * 100
    sign = "+" if pct > 0 else ""
    if pct >=  3.0: return "#065f46", f"{sign}{pct:.2f}%"
    if pct >=  1.5: return "#059669", f"{sign}{pct:.2f}%"
    if pct >=  0.0: return "#374151", f"{sign}{pct:.2f}%"
    if pct >= -1.5: return "#dc2626", f"{sign}{pct:.2f}%"
    if pct >= -3.0: return "#b91c1c", f"{sign}{pct:.2f}%"
    return "#7f1d1d", f"{sign}{pct:.2f}%"


def _ec_vol(v):
    if v is None or (isinstance(v, float) and np.isnan(v)):
        return "#6b7280", "-"
    pct = v * 100
    c   = "#dc2626" if pct > 30 else "#d97706" if pct > 18 else "#059669"
    return c, f"{pct:.1f}%"


def _ec_dd(v):
    if v is None or (isinstance(v, float) and np.isnan(v)):
        return "#6b7280", "-"
    pct = v * 100
    c   = "#dc2626" if pct < -15 else "#d97706" if pct < -7 else "#059669"
    return c, f"{pct:.1f}%"


def _ec_sharpe(v):
    if v is None or (isinstance(v, float) and np.isnan(v)):
        return "#6b7280", "-"
    c = "#059669" if v > 1 else "#d97706" if v > 0 else "#dc2626"
    return c, f"{v:.2f}"


def build_email_html(df: pd.DataFrame) -> str:
    now      = datetime.now(SGT)
    date_str = now.strftime("%a %d %b %Y · %H:%M SGT")

    ret_abs = df["ret_1d"].abs() * 100
    n_alerts  = int((ret_abs >= 3.0).sum())
    n_watches = int(((ret_abs >= 1.5) & (ret_abs < 3.0)).sum())
    n_stable  = int((ret_abs < 1.5).sum())

    def _td(color, val, extra_style=""):
        return (
            f'<td style="padding:7px 9px;font-family:monospace;font-size:11px;'
            f'text-align:right;color:{color};border-right:1px solid #e2e6ea;{extra_style}">'
            f'{val}</td>'
        )

    rows_html = ""
    prev_sec  = None

    for _, row in df.iterrows():
        if row["section"] != prev_sec:
            prev_sec  = row["section"]
            sec_label = SECTION_LABELS.get(row["section"], row["section"])
            rows_html += (
                f'<tr><td colspan="11" style="background:#f1f3f5;font-size:9px;font-weight:700;'
                f'letter-spacing:2px;text-transform:uppercase;color:#6b7280;'
                f'padding:7px 12px;border-top:2px solid #cbd2d9;">{sec_label}</td></tr>'
            )

        def _ecp(col):
            # Yields: bp change as text, colour from the return as before.
            v, is_bp = _perf_value(row, col)
            c, t = _ec_ret(row[col])
            return (c, _bp_text(v)) if is_bp else (c, t)
        c1d,  v1d  = _ecp("ret_1d")
        c1w,  v1w  = _ecp("ret_1w")
        c1m,  v1m  = _ecp("ret_1m")
        c3m,  v3m  = _ecp("ret_3m")
        cytd, vytd = _ecp("ret_ytd")
        cvol, vvol = _ec_vol(row["vol_20d"])
        cdd,  vdd  = _ec_dd(row["max_dd"])
        csh,  vsh  = _ec_sharpe(row["sharpe"])
        rc         = row["rag_color"]
        rl         = row["rag_label"].strip()

        rows_html += (
            f'<tr style="border-bottom:1px solid #e2e6ea;">'
            f'<td style="padding:7px 9px;font-size:11px;color:#111827;'
            f'border-right:1px solid #e2e6ea;white-space:nowrap;">{row["name"]}'
            f'{" &#8224;" if row["ticker"] in LEVEL_CHANGE_TICKERS else ""}</td>'
            f'<td style="padding:7px 9px;font-family:monospace;font-size:11px;font-weight:700;'
            f'color:#374151;border-right:1px solid #e2e6ea;">{row["ticker"]}</td>'
            f'{_td(c1d,v1d)}{_td(c1w,v1w)}{_td(c1m,v1m)}{_td(c3m,v3m)}{_td(cytd,vytd)}'
            f'{_td(cvol,vvol,"border-left:2px solid #dbeafe;")}'
            f'{_td(cdd,vdd)}{_td(csh,vsh)}'
            f'<td style="padding:7px 9px;font-family:monospace;font-size:10px;'
            f'text-align:center;color:{rc};">&#9679; {rl}</td>'
            f'</tr>'
        )

    return f"""<!DOCTYPE html>
<html>
<head><meta charset="UTF-8"></head>
<body style="margin:0;padding:0;background:#f4f5f7;font-family:'IBM Plex Sans',Arial,sans-serif;">
<div style="max-width:1000px;margin:0 auto;padding:20px 12px;">

  <!-- HEADER -->
  <div style="background:#111827;padding:18px 24px;">
    <div style="display:flex;justify-content:space-between;align-items:center;">
      <div>
        <div style="font-size:15px;font-weight:700;color:#fff;letter-spacing:1px;font-family:monospace;">
          BK <span style="color:#34d399;">MARKET</span> DASHBOARD
        </div>
        <div style="font-size:9px;color:#6b7280;letter-spacing:2px;margin-top:4px;">
          {N_INSTRUMENTS}-INSTRUMENT UNIVERSE &nbsp;·&nbsp; PERFORMANCE &amp; RISK &amp; FRAGILITY
        </div>
      </div>
      <div style="text-align:right;">
        <div style="font-size:10px;color:#9ca3af;font-family:monospace;">{date_str}</div>
        <div style="font-size:9px;color:#6b7280;font-family:monospace;margin-top:3px;">
          AUTO-BRIEF &nbsp;·&nbsp; {SEND_TIME_SGT} SGT
        </div>
      </div>
    </div>
  </div>

  <!-- SUMMARY STRIP -->
  <div style="background:#fff;border:1px solid #e2e6ea;border-top:none;
    padding:10px 24px;display:flex;gap:28px;margin-bottom:14px;">
    <div>
      <div style="font-size:8px;letter-spacing:2px;text-transform:uppercase;color:#9ca3af;">Alerts &ge;3%</div>
      <div style="font-size:20px;font-weight:700;color:#dc2626;font-family:monospace;">{n_alerts}</div>
    </div>
    <div>
      <div style="font-size:8px;letter-spacing:2px;text-transform:uppercase;color:#9ca3af;">Watch 1.5–3%</div>
      <div style="font-size:20px;font-weight:700;color:#d97706;font-family:monospace;">{n_watches}</div>
    </div>
    <div>
      <div style="font-size:8px;letter-spacing:2px;text-transform:uppercase;color:#9ca3af;">Stable</div>
      <div style="font-size:20px;font-weight:700;color:#059669;font-family:monospace;">{n_stable}</div>
    </div>
    <div>
      <div style="font-size:8px;letter-spacing:2px;text-transform:uppercase;color:#9ca3af;">Instruments</div>
      <div style="font-size:20px;font-weight:700;color:#111827;font-family:monospace;">{len(df)}/{N_INSTRUMENTS}</div>
    </div>
  </div>

  <!-- TABLE -->
  <table style="width:100%;border-collapse:collapse;background:#fff;border:1px solid #e2e6ea;">
    <thead>
      <tr style="background:#111827;">
        <th style="padding:9px 9px;text-align:left;color:#9ca3af;font-size:8px;
          letter-spacing:1.5px;text-transform:uppercase;font-family:monospace;
          min-width:130px;border-right:1px solid #1f2937;">Asset</th>
        <th style="padding:9px 9px;text-align:left;color:#9ca3af;font-size:8px;
          letter-spacing:1.5px;font-family:monospace;border-right:1px solid #1f2937;">Ticker</th>
        <th style="padding:9px 9px;text-align:right;color:#6b9fd4;font-size:8px;
          letter-spacing:1.5px;font-family:monospace;border-right:1px solid #1f2937;">1D</th>
        <th style="padding:9px 9px;text-align:right;color:#9ca3af;font-size:8px;
          font-family:monospace;border-right:1px solid #1f2937;">1W</th>
        <th style="padding:9px 9px;text-align:right;color:#9ca3af;font-size:8px;
          font-family:monospace;border-right:1px solid #1f2937;">1M</th>
        <th style="padding:9px 9px;text-align:right;color:#9ca3af;font-size:8px;
          font-family:monospace;border-right:1px solid #1f2937;">3M</th>
        <th style="padding:9px 9px;text-align:right;color:#9ca3af;font-size:8px;
          font-family:monospace;border-right:1px solid #1f2937;">YTD</th>
        <th style="padding:9px 9px;text-align:right;color:#f87171;font-size:8px;
          font-family:monospace;border-left:2px solid #3a1a1a;
          border-right:1px solid #1f2937;">Vol 21D</th>
        <th style="padding:9px 9px;text-align:right;color:#9ca3af;font-size:8px;
          font-family:monospace;border-right:1px solid #1f2937;">DD 1Y high</th>
        <th style="padding:9px 9px;text-align:right;color:#9ca3af;font-size:8px;
          font-family:monospace;border-right:1px solid #1f2937;">Sharpe</th>
        <th style="padding:9px 9px;text-align:center;color:#9ca3af;font-size:8px;
          font-family:monospace;">Signal</th>
      </tr>
    </thead>
    <tbody>{rows_html}</tbody>
  </table>

  <!-- FOOTER -->
  <div style="margin-top:14px;padding:10px 0;border-top:1px solid #e2e6ea;
    display:flex;justify-content:space-between;align-items:center;">
    <div style="font-size:9px;color:#9ca3af;font-family:monospace;line-height:1.9;">
      Signal: Self-relative to each instrument's own drawdown history (P10/P30 = red/amber) &mdash; falls back to RED &lt; &minus;15% / AMBER &minus;15% to &minus;7% / GREEN &gt; &minus;7% only when history is thin (&lt;14mo)<br>
      {SIGNAL_SERIES_NOTE}<br>
      Sharpe = 1Y annualised excess return / vol &nbsp;({_rf_text(df)})<br>
      {LEVEL_CHANGE_FOOTNOTE.replace(chr(8224), "&#8224;")}<br>
      Prices via Yahoo Finance (15 min delay)
    </div>
    <div style="text-align:right;">
      <div style="font-size:18px;font-weight:700;color:#111827;letter-spacing:-1px;">BK</div>
      <div style="font-size:9px;color:#6b7280;">Institutional Risk &nbsp;·&nbsp; Singapore</div>
      <div style="font-size:8px;color:#9ca3af;margin-top:2px;letter-spacing:1px;">
        CONFIDENTIAL &nbsp;·&nbsp; INTERNAL USE ONLY
      </div>
    </div>
  </div>

</div>
</body>
</html>"""



# ══════════════════════════════════════════════════════════════════════════════
#  BK FRAGILITY ENGINE
# ══════════════════════════════════════════════════════════════════════════════

FRAGILITY_WEIGHTS = {"dd":0.22,"vol":0.15,"cvar":0.20,"trend":0.15,"corr":0.18,"volz":0.10}

def _frag_logistic(x):
    return 1.0 / (1.0 + np.exp(-x))

def _robust_zscore(s: pd.Series, window: int = 504, clip: float = 4.0) -> pd.Series:
    """
    Robust rolling z-score using median/MAD normalisation (IFM standard).
    - Window: 504 days (2yr) — fixed, matches institutional_fragility_monitor.py
    - Immune to distortion by the extreme events it is measuring
    - 1.4826 factor makes MAD equivalent to std under normality
    - Clipped at ±4 to prevent any single pillar dominating the composite
    """
    min_p = max(60, window // 3)
    med   = s.rolling(window, min_periods=min_p).median()
    mad   = s.rolling(window, min_periods=min_p).apply(
        lambda x: np.nanmedian(np.abs(x - np.nanmedian(x))), raw=True)
    return ((s - med) / (1.4826 * mad.replace(0, 1e-6))).clip(-clip, clip)

def compute_fragility_legacy(prices: pd.DataFrame,
                      volumes: pd.DataFrame = None) -> pd.DataFrame:
    """
    LEGACY ENGINE (pre-v23). Kept, not deleted, as the Phase 3 rollback path
    -- see USE_V23_FRAGILITY near the top of this file. Per-instrument
    fragility scores (0-100) aligned to IFM methodology.

    Methodology (matches institutional_fragility_monitor.py exactly):
    - Six pillars: Drawdown (22%), Tail Risk/CVaR (20%), Transmission (18%),
      Volatility (15%), Trend Deviation (15%), Liquidity/Volume (10%)
    - Robust rolling z-scores: median/MAD normalisation, 504-day window
    - Clipped at ±4 before weighting — no pillar dominates
    - Coverage check: score suppressed if <60% of weighted pillars have valid data
    - Logistic mapping to 0–100 with EWMA(span=10) smoothing
    - NO scaling factor — IFM standard (no × 0.5 compression)

    System-level fragility (frag_df.attrs["system_score"]) is derived from
    IFM_43_TICKERS only — comparable to CRO/GARP reports.
    Per-instrument scores for all 97 instruments are display-only.
    """
    if volumes is None:
        volumes = pd.DataFrame(0.0, index=prices.index, columns=prices.columns)

    # ── Sanity-clip corrupt tickers before pillar computations ───────────────
    # PALL/PPLT/SLV/GLD have unadjusted corporate-action price spikes in
    # yfinance (the display-side RETURN_SANITY_MAX / DD caps in compute_metrics
    # were removed in Dec 2026; this legacy-engine cap is unchanged). Clip ±15% daily return here so all six fragility
    # pillars see clean data, not just the display returns. Reconstruct the
    # price level from capped returns so price-level pillars (dd, dist200)
    # are also clean — a single corporate-action spike in the raw price would
    # otherwise push dd and dist200 permanently high for 252+ trading days.
    _FRAG_DAILY_CAP = {'PALL': 0.15, 'PPLT': 0.15, 'SLV': 0.15, 'GLD': 0.15}
    prices_c = prices.copy()
    for _tk, _cap in _FRAG_DAILY_CAP.items():
        if _tk not in prices_c.columns:
            continue
        _r_raw  = prices_c[_tk].pct_change()
        _r_cap  = _r_raw.clip(-_cap, _cap)
        _fi     = prices_c[_tk].first_valid_index()
        if _fi is None:
            continue
        _base   = float(prices_c[_tk].loc[_fi])
        _cum    = (1 + _r_cap.fillna(0)).cumprod()          # fillna(0) = no-move on gap days
        prices_c[_tk] = _base * _cum / float(_cum.loc[_fi]) # anchor to first real price

    # ── Pillar computations ────────────────────────────────────────────────────
    rets    = prices_c.pct_change().replace([np.inf, -np.inf], np.nan)
    wdd     = min(252, len(prices_c))
    peak    = prices_c.rolling(wdd, min_periods=20).max()
    dd      = (prices_c / peak - 1.0).abs()                            # drawdown magnitude
    vol20   = rets.rolling(20, min_periods=10).std() * np.sqrt(252)    # annualised vol

    def _cvar(x):
        q    = np.nanquantile(x, 0.05)
        tail = x[x <= q]
        return abs(np.nanmean(tail)) if len(tail) > 0 else np.nan

    cvar60  = rets.rolling(60, min_periods=20).apply(_cvar, raw=False)  # expected shortfall
    ma200   = prices_c.rolling(200, min_periods=50).mean()
    # Two-sided distance from MA200: positive = below MA200 (stress), negative = above (no stress).
    # clip(lower=0) was removed because a one-sided distribution (always ≥0) collapses the
    # robust z-score: the rolling median is 0 for instruments mostly above MA200, MAD ≈ 0,
    # and any below-MA200 event clips to ±4 → 89% of scores were +60.0 or 0.0 (near-binary).
    # The two-sided version gives a continuous, meaningful z-score across the full universe.
    dist200 = -(prices_c / ma200 - 1.0)

    # Transmission: correlation to world proxy — positive coupling only
    wcol   = "ACWI" if "ACWI" in rets.columns else rets.columns[0]
    corr_w = pd.DataFrame(index=rets.index, columns=rets.columns, dtype=float)
    for c in rets.columns:
        corr_w[c] = rets[c].rolling(60, min_periods=20).corr(rets[wcol]).clip(lower=0)

    # Liquidity: actual volume z-score (IFM method)
    # For tickers with no volume data, pillar contributes zero (handled via coverage)
    vol_mu  = volumes.rolling(60, min_periods=20).mean()
    vol_sd  = volumes.rolling(60, min_periods=20).std().replace(0, np.nan)
    volz    = ((volumes - vol_mu) / vol_sd).abs()
    # Zero out tickers with no volume data (yield indices, synthetics)
    no_vol_mask = (volumes == 0.0).all(axis=0)
    volz.loc[:, no_vol_mask] = np.nan

    # ── Z-score window: 504 days (IFM standard, fixed) ────────────────────────
    ZW              = 504
    MIN_COVERAGE    = 0.60   # suppress score if <60% of weights have valid data
    w               = FRAGILITY_WEIGHTS
    total_w         = sum(w.values())
    t2m             = {t: (s, n) for s, t, n, _b in UNIVERSE}
    rows            = []

    for col in prices.columns:
        if col in DISPLAY_EXCLUSIONS:
            continue
        if col in FRAGILITY_EXCLUSIONS:
            sec, name = t2m.get(col, ("", col))
            rows.append({
                "ticker": col, "name": name, "section": sec,
                "fragility": np.nan, "rag": "N/A",
                "pillar_dd": 0.0, "pillar_vol": 0.0, "pillar_cvar": 0.0,
                "pillar_trend": 0.0, "pillar_corr": 0.0, "pillar_volz": 0.0,
            })
            continue

        zd = _robust_zscore(dd[col],      ZW)
        zv = _robust_zscore(vol20[col],   ZW)
        zc = _robust_zscore(cvar60[col],  ZW)
        zt = _robust_zscore(dist200[col], ZW)
        zr = _robust_zscore(corr_w[col],  ZW)
        zz = _robust_zscore(volz[col],    ZW) if col in volz.columns else pd.Series(np.nan, index=prices.index)

        # Coverage check: suppress if insufficient pillar data
        w_valid = (
            w["dd"]    * zd.notna().astype(float) +
            w["vol"]   * zv.notna().astype(float) +
            w["cvar"]  * zc.notna().astype(float) +
            w["trend"] * zt.notna().astype(float) +
            w["corr"]  * zr.notna().astype(float) +
            w["volz"]  * zz.notna().astype(float)
        )
        coverage = w_valid / total_w

        latent = (
            w["dd"]    * zd.fillna(0)    +
            w["vol"]   * zv.fillna(0)    +
            w["cvar"]  * zc.fillna(0)    +
            w["trend"] * zt.fillna(0)    +
            w["corr"]  * zr.fillna(0)    +
            w["volz"]  * zz.fillna(0)
        )
        # Rescale by actual coverage weight
        latent_adj  = (latent / w_valid.replace(0, np.nan)) * total_w
        latent_adj  = latent_adj.where(coverage >= MIN_COVERAGE)

        # IFM logistic — no scaling factor
        sc = 100.0 * _frag_logistic(latent_adj.ewm(span=10, adjust=False).mean())
        v  = float(sc.ffill().iloc[-1]) if not sc.empty else np.nan
        if pd.isna(v):
            continue

        sec, name = t2m.get(col, ("", col))
        _w, _e, _c = _CLASS_RAG_THRESHOLDS.get(sec.split("_")[0], (40, 55, 70))
        rag     = "CRITICAL" if v >= _c else "ELEVATED" if v >= _e else "WATCH" if v >= _w else "LOW"

        def _p(z, k):
            val = z.iloc[-1] if not z.empty else np.nan
            return round(float(w[k] * val / total_w * 100), 1) if not pd.isna(val) else 0.0

        rows.append({
            "ticker": col, "name": name, "section": sec,
            "fragility": round(v, 1), "rag": rag,
            "pillar_dd":    _p(zd, "dd"),
            "pillar_vol":   _p(zv, "vol"),
            "pillar_cvar":  _p(zc, "cvar"),
            "pillar_trend": _p(zt, "trend"),
            "pillar_corr":  _p(zr, "corr"),
            "pillar_volz":  _p(zz, "volz"),
        })

    fdf = pd.DataFrame(rows).sort_values("fragility", ascending=False).reset_index(drop=True)

    if not fdf.empty:
        # System score: IFM 43-ticker universe only — CRO/GARP comparable
        ifm_scores = fdf[fdf["ticker"].isin(IFM_43_TICKERS)]["fragility"].dropna()
        ss = float(ifm_scores.median()) if not ifm_scores.empty else float(fdf["fragility"].dropna().median())
        fdf.attrs["system_score"] = round(ss, 1)
        fdf.attrs["regime"]       = "CRITICAL" if ss >= 70 else "ELEVATED" if ss >= 55 else "WATCH" if ss >= 40 else "LOW"

    return fdf



# ══════════════════════════════════════════════════════════════════════════════
#  3-TAB WEB PAGE  (Performance | Risk | Fragility)
# ══════════════════════════════════════════════════════════════════════════════

# ══════════════════════════════════════════════════════════════════════════════
#  REGIME ENGINE — INSTITUTIONAL MULTI-MODEL FRAMEWORK
# ══════════════════════════════════════════════════════════════════════════════
#
#  Architecture (aligned with BK Institutional Fragility Monitor):
#  ────────────────────────────────────────────────────────────────
#  This regime engine implements a 3-tier detection framework used by
#  institutional multi-asset desks (Man AHL, AQR, Bridgewater-style):
#
#  TIER 1 — DETERMINISTIC STATE MACHINE (governance / headline)
#    - Expanding-quantile thresholds on 20-day vol + 1Y-peak drawdown
#    - No look-ahead bias (ex-ante calibration, shifted by 1 day)
#    - Fully deterministic, auditable, explainable to CIO/board
#    - States: Calm / Stressed / Crisis
#
#  TIER 2 — HIDDEN MARKOV MODEL (probabilistic / conviction)
#    - 3-state Gaussian HMM on [returns, vol, drawdown]
#    - Walk-forward: retrained every 21 trading days on expanding window
#    - Outputs posterior probabilities (p_calm, p_stressed, p_crisis)
#    - High-entropy posteriors = regime uncertainty = low conviction
#    - Requires: pip install hmmlearn (graceful fallback if missing)
#
#  TIER 3 — GAUSSIAN MIXTURE MODEL (cross-validation / fragility-aware)
#    - 3-component GMM on [returns, fragility_score]
#    - Captures non-linear regime clusters that HMM may miss
#    - Walk-forward with rolling retrain every 21 days
#    - Requires: sklearn (graceful fallback if missing)
#
#  CONSENSUS — "UNION OF RISK" AGGREGATION
#    - If ANY model signals Crisis → consensus = Crisis
#    - If ANY model signals Stressed (none Crisis) → consensus = Stressed
#    - Otherwise → Calm
#    - Conservative by design: false positives (early warnings) preferred
#      over false negatives (missed crises)
#
#  MODEL AGREEMENT — CONVICTION GAUGE
#    - Count of models agreeing on the same regime (1/3 to 3/3)
#    - 3/3 agreement = high conviction → position with confidence
#    - 1/3 agreement = low conviction → hedge, reduce sizing
#    - Displayed as badge on the regime tab for at-a-glance reading
#
#  TRANSITION RISK — DIVERGENCE FLAG (not displayed)
#    - Compares the SM label with the HMM filtered posterior
#    - Example: SM says "Calm" but HMM p_stressed > 40% → "Elevated"
#    - Three levels: Low / Elevated / High
#    - Retired from the Regime tab until a lead-time test exists
#
#  The deterministic SM remains the headline/governance regime.
#  HMM and GMM provide conviction, early-warning, and confirmation.
# ══════════════════════════════════════════════════════════════════════════════

# ── Optional ML imports (graceful degradation) ────────────────────────────
_HAS_HMM = False
try:
    from hmmlearn.hmm import GaussianHMM as _GaussianHMM
    _HAS_HMM = True
except ImportError:
    pass

_HAS_GMM = False
try:
    from sklearn.mixture import GaussianMixture as _GaussianMixture
    _HAS_GMM = True
except ImportError:
    pass


HMM_FILTER_WINDOW = 252   # rows scored as a sequence for the filtered posterior


def _detect_regime_hmm(rets: pd.Series, vol20: pd.Series, dd: pd.Series,
                       n_states: int = 3, seed: int = 42,
                       min_history: int = 504, retrain_step: int = 21,
                       n_iter: int = 200) -> tuple:
    """
    Hidden Markov Model regime detection — walk-forward, no look-ahead.

    Methodology (institutional standard):
    1. Features: daily returns, 20-day realised vol, drawdown from 1Y peak
    2. Z-score normalisation using only data available at each point (expanding)
    3. Model retrained every `retrain_step` days on the full expanding window
    4. State-to-regime mapping: rank HMM states by avg(vol) + avg(|dd|)
       → lowest risk = Calm, mid = Stressed, highest = Crisis
    5. Daily call and probabilities = filtered posterior P(state_t | x_1..x_t):
       the trailing HMM_FILTER_WINDOW rows (all rows if fewer) of z-scored
       features are scored as one sequence and the last row is taken

    Returns:
        (regime_series, probs_dict)
        - regime_series: pd.Series of "Calm"/"Stressed"/"Crisis" (or empty)
        - probs_dict: dict with keys p_calm, p_stressed, p_crisis, entropy
          (latest day's values), or None if HMM unavailable
    """
    if not _HAS_HMM:
        return pd.Series(dtype="object"), None

    X = pd.DataFrame({"ret": rets, "vol": vol20, "dd": dd}).dropna()
    if len(X) < min_history + 10:
        return pd.Series(dtype="object"), None

    regimes = pd.Series(index=rets.index, dtype="object")
    latest_probs = None
    model = None; mu = None; sd = None; mapping = None

    for i in range(min_history, len(X)):
        idx_t = X.index[i]
        train = X.iloc[:i]
        x_t = X.iloc[[i]]

        do_retrain = (model is None) or ((i - min_history) % retrain_step == 0)
        if do_retrain:
            try:
                mu = train.mean()
                sd = train.std(ddof=0).replace(0, np.nan).fillna(1.0)
                train_z = ((train - mu) / sd).replace([np.inf, -np.inf], np.nan).dropna()
                if len(train_z) < max(60, n_states * 20):
                    continue
                model = _GaussianHMM(n_components=n_states, covariance_type="full",
                                     n_iter=n_iter, random_state=seed)
                model.fit(train_z.values)
                # Map HMM integer states → regime names by risk ranking
                train_states = pd.Series(model.predict(train_z.values), index=train_z.index)
                tmp = train.loc[train_z.index].copy()
                tmp["state"] = train_states.values
                risk_score = (tmp.groupby("state")["vol"].mean()
                              + tmp.groupby("state")["dd"].mean().abs()).sort_values()
                ordered = list(risk_score.index)
                state_names = ["Calm", "Stressed", "Crisis"][:n_states]
                mapping = {st: state_names[j] for j, st in enumerate(ordered)}
            except Exception:
                model = None; mapping = None
                continue

        if model is None or mu is None or sd is None or mapping is None:
            continue
        try:
            xz = ((x_t - mu) / sd).replace([np.inf, -np.inf], np.nan).dropna()
            if xz.empty:
                continue
            # Filtered posterior: score the trailing window (ending at t) as one
            # sequence. For the last row the forward-backward posterior equals the
            # forward (filtered) posterior, so no future data is used. A single
            # row would return startprob x emission, i.e. the start state.
            seq = X.iloc[max(0, i - HMM_FILTER_WINDOW + 1): i + 1]
            seq_z = ((seq - mu) / sd).replace([np.inf, -np.inf], np.nan).dropna()
            post = model.predict_proba(seq_z.values)[-1]
            pred_state = int(np.argmax(post))
            regimes.loc[idx_t] = mapping.get(pred_state, np.nan)
            # Store latest posteriors for dashboard display
            eps = 1e-12
            p_dict = {"entropy": float(-(post * np.log(post + eps)).sum())}
            for st_num, st_name in mapping.items():
                p_dict[f"p_{st_name.lower()}"] = float(post[int(st_num)])
            latest_probs = p_dict
        except Exception:
            continue

    return regimes.reindex(rets.index), latest_probs


def _detect_regime_gmm(rets: pd.Series, vol20: pd.Series, dd: pd.Series,
                       n_states: int = 3, seed: int = 42,
                       min_history: int = 252, retrain_step: int = 21) -> pd.Series:
    """
    Gaussian Mixture Model regime detection — walk-forward, no look-ahead.

    Uses returns + vol + drawdown as features (same as HMM for consistency).
    GMM captures non-linear cluster boundaries that HMM's sequential assumption
    may miss — acts as cross-validation for the HMM.

    Returns:
        pd.Series of "Calm"/"Stressed"/"Crisis" (or empty if sklearn missing)
    """
    if not _HAS_GMM:
        return pd.Series(dtype="object")

    X = pd.DataFrame({"ret": rets, "vol": vol20, "dd": dd}).dropna()
    if len(X) < min_history + 10:
        return pd.Series(dtype="object")

    model = None; mu = None; sd = None; cluster_map = None
    labels = pd.Series(index=rets.index, dtype="object")

    for i in range(min_history, len(X)):
        idx_t = X.index[i]
        train = X.iloc[:i]
        x_t = X.iloc[[i]]

        do_retrain = (model is None) or ((i - min_history) % retrain_step == 0)
        if do_retrain:
            try:
                mu = train.mean()
                sd = train.std(ddof=0).replace(0, np.nan).fillna(1.0)
                train_z = ((train - mu) / sd).replace([np.inf, -np.inf], np.nan).dropna()
                if len(train_z) < max(60, n_states * 20):
                    continue
                model = _GaussianMixture(n_components=n_states, random_state=seed)
                model.fit(train_z.values)
                # Map clusters → regime names by vol + |dd| risk ranking
                train_labels = model.predict(train_z.values)
                tmp = train.loc[train_z.index].copy()
                tmp["cluster"] = train_labels
                risk_score = (tmp.groupby("cluster")["vol"].mean()
                              + tmp.groupby("cluster")["dd"].mean().abs()).sort_values()
                ordered = list(risk_score.index)
                state_names = ["Calm", "Stressed", "Crisis"][:n_states]
                cluster_map = {c: nm for c, nm in zip(ordered, state_names)}
            except Exception:
                model = None; cluster_map = None
                continue

        if model is None or mu is None or sd is None or cluster_map is None:
            continue
        try:
            xz = ((x_t - mu) / sd).replace([np.inf, -np.inf], np.nan).dropna()
            if xz.empty:
                continue
            labels.loc[idx_t] = cluster_map.get(int(model.predict(xz.values)[0]), np.nan)
        except Exception:
            continue

    return labels.reindex(rets.index)


def _regime_consensus(sm: str, hmm: str, gmm: str) -> tuple:
    """
    Compute consensus regime and model agreement from 3 independent detectors.

    Consensus logic: "Union of Risk" — the most severe call wins.
    This is intentionally conservative: institutional risk management prefers
    false positives (early defensive moves) over false negatives (missed crises).

    Returns:
        (consensus_regime, agreement_count, models_available)
    """
    severity = {"Calm": 0, "Stressed": 1, "Crisis": 2}
    inv_map  = {0: "Calm", 1: "Stressed", 2: "Crisis"}

    models = []
    if sm:
        models.append(sm)
    if hmm and hmm in severity:
        models.append(hmm)
    if gmm and gmm in severity:
        models.append(gmm)

    n_available = len(models)
    if n_available == 0:
        return "Calm", 0, 0

    # Consensus = max severity across all available models
    max_sev = max(severity.get(m, 0) for m in models)
    consensus = inv_map[max_sev]

    # Agreement = how many models agree on the consensus label
    agreement = sum(1 for m in models if m == consensus)

    return consensus, agreement, n_available


def _transition_risk(sm_regime: str, hmm_probs: dict) -> tuple:
    """
    Divergence flag between the SM label and the HMM filtered posterior.
    Not displayed on the Regime tab (retired until a lead-time test exists).

    Logic:
    - SM=Calm:     p_crisis > 25% → High; p_stressed+p_crisis > 40% → Elevated; else Low
    - SM=Stressed: p_crisis > 40% → High; p_calm > 50% → Low;
                   HMM most likely state Stressed (aligned) → Low; else Elevated
    - SM=Crisis:   p_calm > 40% → Elevated; else Low

    Returns:
        (risk_level, risk_description)
        risk_level: "Low" / "Elevated" / "High"
    """
    if not hmm_probs:
        return "N/A", "HMM unavailable — install hmmlearn for transition alerts"

    p_calm     = hmm_probs.get("p_calm", 0.5)
    p_stressed = hmm_probs.get("p_stressed", 0.3)
    p_crisis   = hmm_probs.get("p_crisis", 0.2)

    if sm_regime == "Calm":
        if p_crisis > 0.25:
            return "High", f"SM: Calm but HMM sees {p_crisis*100:.0f}% crisis probability — significant divergence"
        if p_stressed + p_crisis > 0.40:
            return "Elevated", f"SM: Calm but HMM sees {(p_stressed+p_crisis)*100:.0f}% stressed/crisis probability"
        return "Low", "All models aligned — no transition signal"
    elif sm_regime == "Stressed":
        if p_crisis > 0.40:
            return "High", f"SM: Stressed and HMM sees {p_crisis*100:.0f}% crisis probability — escalation risk"
        if p_calm > 0.50:
            return "Low", f"HMM p_calm {p_calm*100:.0f}%"
        if p_stressed >= p_calm and p_stressed >= p_crisis:
            return "Low", f"HMM p_stressed {p_stressed*100:.0f}% (aligned with SM)"
        return "Elevated", f"HMM p_calm {p_calm*100:.0f}%, p_stressed {p_stressed*100:.0f}%, p_crisis {p_crisis*100:.0f}%"
    else:  # Crisis
        if p_calm > 0.40:
            return "Elevated", f"HMM sees {p_calm*100:.0f}% calm probability — crisis may be easing"
        return "Low", "All models confirm crisis conditions"


# Stress-ranking exclusions: ticker -> reason. A name is excluded only where a data
# defect is shown in the cached prices; the reason must give the date and size of the
# bad print, and is shown on the Regime tab. Empty since 29 Dec 2026: the nine names
# excluded before as "known-corrupted" (BNO UNG SLV GLD DBC DBA COPX PALL PPLT) were
# checked on the cache. Each one's largest one-day move is the same in Yahoo's raw and
# adjusted closes and appears in a second series on the same date, so none is a defect:
#   SLV  -28.5% 30 Jan 2026 (SIVR -28.6%, SI=F -31.4%)   GLD  -10.3% 30 Jan 2026 (IAU -10.2%, GC=F -10.8%)
#   BNO  -21.9%  9 Mar 2020 (USO -25.3%, BZ=F -24.1%)    UNG  -24.9%  2 Feb 2026 (NG=F -25.7%)
#   DBC   -7.9%  9 Mar 2022 (PDBC -7.9%)                 DBA   -4.9% 13 May 2024 (CC=F cocoa -17.5%)
#   COPX -17.4% 16 Mar 2020 (FCX -17.1%)                 PALL +21.0% 25 Mar 2020 (PA=F +25.4%)
#   PPLT -18.4% 30 Jan 2026 (PLTM -19.0%, PL=F -19.0%)
_STRESS_RANK_EXCLUSIONS: dict = {}


def rank_stress(prices: pd.DataFrame, exclusions: dict = None) -> dict:
    """
    Rank UNIVERSE instruments by stress: per instrument, the higher of two
    whole-sample percentiles of its own history -- 20-row annualised vol
    (higher = more stressed) and drawdown from the 252-row peak (deeper =
    more stressed). Rows are those of `prices` (the calendar-daily panel,
    weekend/holiday rows forward-filled). Not an input of the regime state
    machine, which uses ACWI alone on NYSE sessions. Never uses fragility data.

    Returns {"rows": every ranked instrument, highest stress first,
             "n_ranked": len(rows), "excluded": [{"ticker", "reason"}],
             "hist_start": earliest first-price date of the ranked rows (YYYY-MM-DD)}.
    Percentiles are kept to one decimal.
    """
    exclusions = _STRESS_RANK_EXCLUSIONS if exclusions is None else exclusions
    rows, excluded = [], []
    for sec, ticker, name, _bucket in UNIVERSE:
        if ticker not in prices.columns or ticker in DISPLAY_EXCLUSIONS:
            continue
        if ticker in exclusions:
            excluded.append({"ticker": ticker, "reason": exclusions[ticker]})
            continue
        col = prices[ticker].ffill(limit=5).dropna()
        if len(col) < 252:
            continue
        rets         = col.pct_change().replace([np.inf, -np.inf], np.nan)
        vol20_series = rets.rolling(20, min_periods=10).std() * np.sqrt(252)
        cur_vol      = float(vol20_series.iloc[-1]) if not pd.isna(vol20_series.iloc[-1]) else np.nan
        if pd.isna(cur_vol):
            continue
        peak      = col.rolling(252, min_periods=20).max()
        dd_series = col / peak - 1.0
        cur_dd    = float(dd_series.iloc[-1]) if not pd.isna(dd_series.iloc[-1]) else np.nan
        if pd.isna(cur_dd):
            continue
        vol_pct = float((vol20_series.dropna() <= cur_vol).mean() * 100)
        # dd_pct: fraction of history with smaller (less severe) drawdown
        dd_pct  = float((dd_series.dropna() >= cur_dd).mean() * 100)
        stress  = max(vol_pct, dd_pct)
        rows.append({
            "ticker":  ticker,
            "name":    name,
            "section": sec,
            "vol_pct": round(vol_pct, 1),
            "dd_pct":  round(dd_pct, 1),
            "cur_vol": round(cur_vol * 100, 1),
            "cur_dd":  round(cur_dd * 100, 1),
            "stress":  stress,
            "driver":  "VOL" if vol_pct >= dd_pct else "DD",
            "hist_start": str(col.index[0].date()),
        })
    rows.sort(key=lambda x: x["stress"], reverse=True)
    starts = [r["hist_start"] for r in rows]
    return {"rows": rows, "n_ranked": len(rows), "excluded": excluded,
            "hist_start": min(starts) if starts else None}


def compute_stress_contributors(prices: pd.DataFrame, top_n: int = 7) -> list:
    """Top top_n rows of rank_stress(prices), highest stress first."""
    return rank_stress(prices)["rows"][:top_n]


# Regime-tab "Class" column. Same section keys as the Performance tab (SECTION_LABELS);
# commodity equities (COPX, URA, LIT, VALE) are equities, not commodities.
_STRESS_CLASS_LABELS = {
    "EQ_US": "US Eq", "EQ_SECT": "Sector", "EQ_DM": "Dev Mkt",
    "EQ_IDX": "Thematic", "EQ_APAC": "Asia Pac", "EQ_EM": "EM",
    "DEFENCE": "Defence", "FI": "Fixed Inc", "FI_INTL": "FI Intl",
    "RATES": "Rates", "CMD": "Commodities", "CMD_EQ": "Commodity equities",
    "CRYPTO": "Crypto", "FX": "FX", "VOL": "Vol", "ALT": "Alts",
}


def stress_class_label(section: str) -> str:
    return _STRESS_CLASS_LABELS.get(section, section)


def fmt_stress_pct(p) -> str:
    """Stress percentile to one decimal, e.g. 98.8."""
    return f"{float(p):.1f}"


def stress_cut_text(ranking: dict, top_n: int = 7, span_to: int = 10) -> str:
    """'Top 7 of N ranked; ranks 1 to 10 span a to b' (stress percentiles, one decimal)."""
    rows = (ranking or {}).get("rows") or []
    if not rows:
        return ""
    k = min(span_to, len(rows))
    hi, lo = rows[0]["stress"], rows[k - 1]["stress"]
    return (f"Top {min(top_n, len(rows))} of {len(rows)} ranked; "
            f"ranks 1 to {k} span {lo:.1f} to {hi:.1f}")


REGIME_SPLICE_OVERLAP = 20   # overlapping sessions used for the deep-history scale factor


def _splice_deep_history(cache_px: pd.Series, ticker: str, tag: str = "[Regime]",
                         user: str = "state machine"):
    """Splice data/deep_history/<ticker>.csv in front of a session-indexed close series.

    The older deep-history closes (before the first cache date) are scaled by the
    median cache/deep price ratio over the first REGIME_SPLICE_OVERLAP overlapping
    sessions (at least 5 required). The factor is recomputed on every call and
    never stored. Missing file or too little overlap: the cache series is returned
    unchanged. Used by the regime state machine and the Edge backtest.
    Returns (series, info dict).
    """
    info = {"cache_start": str(cache_px.index[0].date()) if len(cache_px) else None,
            "deep_start": None, "factor": None, "n_overlap": 0}
    path = os.path.join(os.path.dirname(os.path.abspath(CACHE_FILE)), "deep_history",
                        ticker.replace("=", "_") + ".csv")
    try:
        deep = pd.read_csv(path, index_col=0, parse_dates=True)["Close"].astype(float).dropna()
        if deep.index.tz is not None:
            deep.index = deep.index.tz_localize(None)
        deep.index = deep.index.normalize()
        overlap = cache_px.index.intersection(deep.index)[:REGIME_SPLICE_OVERLAP]
        if len(cache_px) and len(overlap) >= 5:
            factor = float((cache_px.loc[overlap] / deep.loc[overlap]).median())
            older = deep[deep.index < cache_px.index[0]] * factor
            if len(older):
                cache_px = pd.concat([older, cache_px])
                info.update(deep_start=str(older.index[0].date()), factor=factor,
                            n_overlap=int(len(overlap)))
                print(f"{tag}  {ticker} deep history spliced: {older.index[0].date()} -> "
                      f"{info['cache_start']} scaled by {factor:.4f} (median of first "
                      f"{len(overlap)} overlapping sessions)")
    except FileNotFoundError:
        print(f"{tag}  No deep history for {ticker}: {user} uses the cache only")
    except Exception as e:
        print(f"{tag}  Deep history not used ({e}): {user} uses the cache only")
    return cache_px, info


def _regime_world_sessions(prices: pd.DataFrame, prices_td, world_col: str):
    """ACWI closes for the regime state machine: one row per NYSE session.

    The cache part comes from the trading-day panel with NaN rows dropped (no
    weekend or holiday rows); _splice_deep_history() puts data/deep_history/<ticker>.csv
    in front. Used by the state machine only. Returns (series, info dict).
    """
    if prices_td is None:
        prices_td = load_trading_day_panel(prices[[world_col]])
    cache_px = prices_td[world_col].dropna() if world_col in prices_td.columns else pd.Series(dtype=float)
    return _splice_deep_history(cache_px, world_col)


def compute_regime(prices: pd.DataFrame, prices_td: pd.DataFrame = None) -> dict:
    """
    Institutional multi-model regime detection engine.

    Runs 3 independent regime detectors + consensus + transition risk:
      1. Deterministic State Machine  (headline — always available)
      2. Hidden Markov Model          (conviction — requires hmmlearn)
      3. Gaussian Mixture Model       (cross-validation — requires sklearn)

    The SM is always the governance/headline regime. HMM and GMM provide
    probabilistic conviction and early-warning signals. If ML libraries
    are not installed, the engine gracefully degrades to SM-only mode.

    Returns dict with:
      regime, days_in_regime, timeline, stats, drivers, episodes,
      hmm_probs, consensus, model_agreement, models_available,
      transition_risk, transition_desc, hmm_regime, gmm_regime

    The state machine runs on NYSE sessions (prices_td, or built from the raw
    cache when not passed) with ACWI deep history spliced in front, so its
    20-row vol, 252-row high, streak, statistics, episodes and regime_series
    count sessions. HMM and GMM keep their calendar-panel inputs (unchanged).
    """
    world_col = "ACWI" if "ACWI" in prices.columns else prices.columns[0]
    # HMM / GMM features: calendar panel, as before (not changed here).
    rets  = prices[world_col].pct_change().replace([np.inf,-np.inf], np.nan)
    vol20 = rets.rolling(20, min_periods=10).std() * np.sqrt(252)
    peak  = prices[world_col].rolling(252, min_periods=20).max()
    dd    = prices[world_col] / peak - 1.0

    # State-machine features: NYSE sessions only (NaN rows dropped), deep history spliced.
    px_s, splice_info = _regime_world_sessions(prices, prices_td, world_col)
    rets_s  = px_s.pct_change().replace([np.inf, -np.inf], np.nan)
    vol20_s = rets_s.rolling(20, min_periods=10).std() * np.sqrt(252)
    dd_s    = px_s / px_s.rolling(252, min_periods=20).max() - 1.0

    # ── TIER 1: Deterministic State Machine ───────────────────────────────
    # Governance-friendly, auditable, no ML dependencies.
    # Uses expanding quantile thresholds so each day's classification
    # only uses data available up to t−1 (no look-ahead bias).
    s = pd.DataFrame({"vol": vol20_s, "dd": dd_s}).dropna()
    min_history = 252

    vol70 = s["vol"].expanding(min_periods=min_history).quantile(0.70).shift(1)
    vol90 = s["vol"].expanding(min_periods=min_history).quantile(0.90).shift(1)
    dd30  = s["dd"].expanding(min_periods=min_history).quantile(0.30).shift(1)
    dd10  = s["dd"].expanding(min_periods=min_history).quantile(0.10).shift(1)

    valid  = vol70.notna() & vol90.notna() & dd30.notna() & dd10.notna()
    regime = pd.Series("Calm", index=s.index, dtype="object")
    regime.loc[~valid] = np.nan
    stressed = valid & ((s["vol"] >= vol70) | (s["dd"] <= dd30))
    crisis   = valid & ((s["vol"] >= vol90) | (s["dd"] <= dd10))
    regime.loc[stressed] = "Stressed"
    regime.loc[crisis]   = "Crisis"
    regime = regime.dropna()

    if regime.empty:
        return {"regime": "Calm", "days_in_regime": 0, "timeline": [], "stats": {},
                "drivers": {}, "hmm_probs": None, "consensus": "Calm",
                "model_agreement": 0, "models_available": 0,
                "transition_risk": "N/A", "transition_desc": "",
                "hmm_regime": None, "gmm_regime": None}

    current = regime.iloc[-1]

    # Days in current streak
    streak = 1
    for i in range(len(regime)-2, -1, -1):
        if regime.iloc[i] == current:
            streak += 1
        else:
            break

    regime_since = regime.index[-streak]

    # Timeline: last 504 sessions — daily regime
    timeline_raw = regime.tail(504)
    timeline = []
    for date, reg in timeline_raw.items():
        timeline.append({
            "date": date.strftime("%Y-%m-%d"),
            "regime": reg,
            "color": "#f85149" if reg=="Crisis" else "#e3b341" if reg=="Stressed" else "#3fb950"
        })

    # Stats: days in each regime over full history
    total = len(regime)
    stats = {
        "Calm":     {"days": int((regime=="Calm").sum()),     "pct": round((regime=="Calm").sum()/total*100,1)},
        "Stressed": {"days": int((regime=="Stressed").sum()), "pct": round((regime=="Stressed").sum()/total*100,1)},
        "Crisis":   {"days": int((regime=="Crisis").sum()),   "pct": round((regime=="Crisis").sum()/total*100,1)},
    }

    # Spell lengths per regime (sessions)
    durations = {"Calm":[], "Stressed":[], "Crisis":[]}
    cur_reg = regime.iloc[0]; cur_len = 1
    for i in range(1, len(regime)):
        if regime.iloc[i] == cur_reg:
            cur_len += 1
        else:
            durations[cur_reg].append(cur_len)
            cur_reg = regime.iloc[i]; cur_len = 1
    durations[cur_reg].append(cur_len)
    for r in durations:
        stats[r]["avg_duration"] = round(float(np.mean(durations[r])), 1) if durations[r] else 0
        stats[r]["median_duration"] = round(float(np.median(durations[r])), 1) if durations[r] else 0
        stats[r]["spells"] = len(durations[r])

    # Drivers: current session vol and dd vs their session history, plus today's
    # thresholds (expanding quantiles through the previous session).
    cur_vol = float(vol20_s.iloc[-1]) if not pd.isna(vol20_s.iloc[-1]) else 0
    cur_dd  = float(dd_s.iloc[-1])    if not pd.isna(dd_s.iloc[-1])    else 0
    vol_pct = float((vol20_s.dropna() <= cur_vol).mean() * 100)
    dd_pct  = float((dd_s.dropna()   >= cur_dd).mean()  * 100)
    _t = s.index[-1]
    thresholds = {"vol_p70": float(vol70.loc[_t]), "vol_p90": float(vol90.loc[_t]),
                  "dd_p30": float(dd30.loc[_t]), "dd_p10": float(dd10.loc[_t]),
                  "vol": float(s["vol"].iloc[-1]), "dd": float(s["dd"].iloc[-1])}
    thresholds["vol_test"] = ("Crisis" if thresholds["vol"] >= thresholds["vol_p90"] else
                              "Stressed" if thresholds["vol"] >= thresholds["vol_p70"] else "Calm")
    thresholds["dd_test"] = ("Crisis" if thresholds["dd"] <= thresholds["dd_p10"] else
                             "Stressed" if thresholds["dd"] <= thresholds["dd_p30"] else "Calm")

    # Crisis episodes: drawdown from the 252-session high; an episode runs from the
    # first close below -15% to the first close at or above -10%, both counted, and
    # is kept when that span is at least MIN_EPISODE_DAYS sessions (rule unchanged,
    # now on sessions).
    MIN_EPISODE_DAYS = 5
    episodes = []
    in_ep = False; ep_start = None
    for date, val in dd_s.items():
        if val < -0.15 and not in_ep:
            in_ep = True; ep_start = date
        elif val >= -0.10 and in_ep:
            in_ep = False
            _seg = dd_s[ep_start:date]
            if len(_seg) < MIN_EPISODE_DAYS:
                continue
            try:
                day_fmt = "%#d" if os.name == "nt" else "%-d"
                if ep_start.year == date.year and ep_start.month == date.month:
                    _range_ascii = f"{ep_start.strftime(day_fmt)}-{date.strftime(day_fmt + ' %b %Y')}"
                    _range_html  = f"{ep_start.strftime(day_fmt)}&ndash;{date.strftime(day_fmt + ' %b %Y')}"
                else:
                    _range_ascii = f"{ep_start.strftime('%b %Y')} -> {date.strftime('%b %Y')}"
                    _range_html  = f"{ep_start.strftime('%b %Y')} &rarr; {date.strftime('%b %Y')}"
            except Exception:
                _range_ascii = f"{ep_start} -> {date}"
                _range_html  = _range_ascii
            episodes.append({"start": ep_start.strftime("%b %Y"),
                              "end":   date.strftime("%b %Y"),
                              "range": _range_html,
                              "depth": round(float(_seg.min()*100),1),
                              "sessions": int(len(_seg))})
            print(f"[Regime Episode] {_range_ascii} | depth {round(float(_seg.min()*100),1)}% | {len(_seg)} sessions")
    if in_ep:
        _seg = dd_s[ep_start:]
        episodes.append({"start": ep_start.strftime("%b %Y"),
                          "end":   "Ongoing",
                          "range": f"{ep_start.strftime('%b %Y')} &rarr; Ongoing",
                          "depth": round(float(_seg.min()*100),1),
                          "sessions": int(len(_seg))})
        print(f"[Regime Episode] {ep_start.strftime('%b %Y')} -> Ongoing | "
              f"depth {round(float(_seg.min()*100),1)}% | {len(_seg)} sessions")

    # ── TIER 2: Hidden Markov Model ──────────────────────────────────────
    # Provides posterior probabilities (conviction) and early-warning signal.
    # Walk-forward retrain every 21 days. Graceful fallback if hmmlearn missing.
    print("[Regime]  Running HMM regime detector ..." if _HAS_HMM else "[Regime]  HMM skipped (hmmlearn not installed)")
    hmm_series, hmm_probs = _detect_regime_hmm(rets, vol20, dd)
    hmm_current = None
    if hmm_series is not None and not hmm_series.dropna().empty:
        hmm_current = hmm_series.dropna().iloc[-1]
        print(f"[Regime]  HMM regime: {hmm_current}")

    # ── TIER 3: Gaussian Mixture Model ───────────────────────────────────
    # Cross-validates HMM. Uses same features for consistency.
    # Graceful fallback if sklearn missing.
    print("[Regime]  Running GMM regime detector ..." if _HAS_GMM else "[Regime]  GMM skipped (sklearn not installed)")
    gmm_series = _detect_regime_gmm(rets, vol20, dd)
    gmm_current = None
    if gmm_series is not None and not gmm_series.dropna().empty:
        gmm_current = gmm_series.dropna().iloc[-1]
        print(f"[Regime]  GMM regime: {gmm_current}")

    # ── CONSENSUS + MODEL AGREEMENT ──────────────────────────────────────
    # Union-of-risk: most severe model call wins (conservative by design).
    # Agreement count tells the PM how much conviction to assign.
    consensus, agreement, n_models = _regime_consensus(current, hmm_current, gmm_current)
    print(f"[Regime]  Consensus: {consensus} | Agreement: {agreement}/{n_models} models")

    # ── TRANSITION RISK ──────────────────────────────────────────────────
    # Divergence flag between SM and HMM. Returned for logs/tests only; not
    # displayed (retired until a lead-time test exists).
    tr_level, tr_desc = _transition_risk(current, hmm_probs)
    if tr_level != "Low" and tr_level != "N/A":
        print(f"[Regime]  >> Transition risk: {tr_level} -- {tr_desc}")

    return {
        "regime":           current,
        "days_in_regime":   streak,
        "timeline":         timeline,
        "stats":            stats,
        "drivers": {
            "vol_now":   round(cur_vol*100, 1),
            "vol_pct":   round(vol_pct, 0),
            "dd_now":    round(cur_dd*100,  1),
            "dd_pct":    round(dd_pct,  0),
        },
        "episodes":         episodes,
        "thresholds":       thresholds,
        "regime_since":     str(regime_since.date()),
        "first_label_date": str(regime.index[0].date()),
        "last_label_date":  str(regime.index[-1].date()),
        "world_history":    {**splice_info, "first_close": str(px_s.index[0].date())},
        # Full daily rule-based labels (same engine, whole history) for the Edge backtest
        "regime_series":    regime,
        # ── Multi-model outputs ──
        "hmm_probs":        hmm_probs,          # dict: p_calm, p_stressed, p_crisis, entropy
        "hmm_regime":       hmm_current,         # str or None
        "gmm_regime":       gmm_current,         # str or None
        "consensus":        consensus,           # str: most severe across all models
        "model_agreement":  agreement,           # int: how many models agree on consensus
        "models_available": n_models,            # int: how many models ran (1–3)
        "transition_risk":  tr_level,            # str: Low / Elevated / High / N/A
        "transition_desc":  tr_desc,             # str: human-readable explanation
    }


# ══════════════════════════════════════════════════════════════════════════════
#  FEAR & GREED ENGINE
# ══════════════════════════════════════════════════════════════════════════════

# Fear & Greed bands: a score up to and including each edge takes that label
# (<= 25 Extreme Fear, <= 45 Fear, <= 55 Neutral, <= 75 Greed, above 75 Extreme Greed).
# compute_fear_greed() labels with fg_band_label(); the page footnote is fg_band_text().
FG_BAND_EDGES = (25, 45, 55, 75)
FG_BAND_LABELS = ("Extreme Fear", "Fear", "Neutral", "Greed", "Extreme Greed")


def fg_band_label(score: float) -> str:
    """Fear & Greed label of a composite score under FG_BAND_EDGES."""
    for edge, label in zip(FG_BAND_EDGES, FG_BAND_LABELS):
        if score <= edge:
            return label
    return FG_BAND_LABELS[-1]


def fg_band_text(sep: str = " &nbsp;&middot;&nbsp; ") -> str:
    """Footnote text of the bands, built from FG_BAND_EDGES / FG_BAND_LABELS."""
    e, lab = FG_BAND_EDGES, FG_BAND_LABELS
    parts = [f"0 to {e[0]} = {lab[0]}"]
    parts += [f"above {e[k - 1]} to {e[k]} = {lab[k]}" for k in range(1, len(e))]
    parts.append(f"above {e[-1]} = {lab[-1]}")
    return sep.join(parts)


def compute_fear_greed(prices: pd.DataFrame) -> dict:
    """
    7-component Fear & Greed Index (0=Extreme Fear, 100=Extreme Greed).
    Each component scored 0-100 then equally weighted.
    """
    rets = prices.pct_change().replace([np.inf,-np.inf], np.nan)
    scores = {}
    details = {}

    # Same bounded-ffill fix as compute_metrics() (see the detailed comment
    # there, 08 Sep 2026): "today" is frequently a mostly-NaN row intraday,
    # and several point-in-time comparisons below (Breadth, Strength) used
    # prices.iloc[-1] directly -- NaN > x and NaN/x >= 0.95 both evaluate
    # False, so affected tickers were silently excluded from the numerator
    # while still counted in the denominator, understating both sub-scores
    # (and Safe Haven / Junk Bonds' pct_change(20) would return NaN at
    # "today" for the same reason, silently defaulting those to a neutral
    # 50 via _pct_rank's NaN guard rather than reflecting the last real
    # reading). Same 5-day bound as compute_metrics, for the same reason.
    prices_lv = prices.ffill(limit=5)

    def _pct_rank(series, val):
        """Where does val sit in historical distribution? 0-100."""
        clean = series.dropna()
        if clean.empty or pd.isna(val): return 50.0
        return float((clean <= val).mean() * 100)

    # ── 1. Volatility: ^VIX vs its 50-session mean (high vol = fear) ─────────
    # Dec 2026 (D9): ^VIX itself, not the VIXY futures ETF (roll decay). Missing
    # ^VIX -> component omitted (n_components drops); no fallback to VIXY.
    _vix = prices["^VIX"].dropna() if "^VIX" in prices.columns else pd.Series(dtype=float)
    if not _vix.empty:
        ma50 = _vix.rolling(50, min_periods=20).mean()
        ratio = _vix / ma50 - 1
        cur   = float(ratio.iloc[-1]) if not ratio.empty else 0
        # High ratio = high vol vs norm = fear → invert (percentile rank over history)
        raw = _pct_rank(ratio, cur)
        scores["Volatility"] = max(0, min(100, 100 - raw))
        details["Volatility"] = {"value": f"^VIX {cur*100:+.1f}% vs 50D MA", "score": scores["Volatility"]}

    # RAS input only (not displayed, not exported): the pre-D9 Volatility
    # component on VIXY, so the Risk Appetite Score and its allocation bucket
    # stay unchanged (fix/risk-rules). Same formula as before.
    _vol_legacy = None
    if "VIXY" in prices.columns:
        _vixy = prices["VIXY"].dropna()
        _ratio_l = _vixy / _vixy.rolling(50, min_periods=20).mean() - 1
        _cur_l = float(_ratio_l.iloc[-1]) if not _ratio_l.empty else 0
        _vol_legacy = max(0, min(100, 100 - _pct_rank(_ratio_l, _cur_l)))

    # ── 2. Market Momentum: SPY vs 125D MA ───────────────────────────────────
    if "SPY" in prices.columns:
        spy  = prices["SPY"].dropna()
        ma125= spy.rolling(125, min_periods=50).mean()
        ratio= spy / ma125 - 1
        cur  = float(ratio.iloc[-1]) if not ratio.empty else 0
        raw  = _pct_rank(ratio, cur)
        scores["Momentum"] = max(0, min(100, raw))
        details["Momentum"] = {"value": f"SPY {cur*100:+.1f}% vs 125D MA", "score": scores["Momentum"]}

    # ── 3. Market Breadth: % instruments above their 50D MA ──────────────────
    # Breadth and Strength count tradeable price instruments only (no yields,
    # no VOL-section series) that have both a last price and the reference level.
    _uni  = _breadth_universe(prices.columns)
    _last = prices_lv[_uni].iloc[-1]
    _ma50 = prices[_uni].rolling(50, min_periods=20).mean().iloc[-1]
    _ok   = _last.notna() & _ma50.notna()
    above = int((_last[_ok] > _ma50[_ok]).sum())
    breadth_n = int(_ok.sum())
    breadth_pct = above / breadth_n * 100 if breadth_n > 0 else 50
    scores["Breadth"] = float(breadth_pct)
    details["Breadth"] = {"value": f"{above}/{breadth_n} above 50D MA", "score": scores["Breadth"],
                          "n_instruments": breadth_n}

    # ── 4. Safe Haven Demand: TLT outperformance vs SPY (20D) ────────────────
    if "TLT" in prices.columns and "SPY" in prices.columns:
        tlt_ret = prices_lv["TLT"].pct_change(20)
        spy_ret = prices_lv["SPY"].pct_change(20)
        spread  = tlt_ret - spy_ret  # positive = bonds beating equities = fear
        cur     = float(spread.iloc[-1]) if not spread.dropna().empty else 0
        raw     = _pct_rank(spread.dropna(), cur)
        # High spread (bonds beating) = fear → invert
        scores["Safe Haven"] = max(0, min(100, 100 - raw))
        details["Safe Haven"] = {"value": f"TLT vs SPY 20D: {cur*100:+.1f}%", "score": scores["Safe Haven"]}

    # ── 5. Junk Bond Demand: HYG vs IEF (credit risk appetite) ──────────────
    if "HYG" in prices.columns and "IEF" in prices.columns:
        hyg_ret = prices_lv["HYG"].pct_change(20)
        ief_ret = prices_lv["IEF"].pct_change(20)
        spread  = hyg_ret - ief_ret  # positive = junk beating govt = greed
        cur     = float(spread.iloc[-1]) if not spread.dropna().empty else 0
        raw     = _pct_rank(spread.dropna(), cur)
        scores["Junk Bonds"] = max(0, min(100, raw))
        details["Junk Bonds"] = {"value": f"HYG vs IEF 20D: {cur*100:+.1f}%", "score": scores["Junk Bonds"]}

    # ── 6. Market Strength: % instruments within 5% of 52W high ─────────────
    _hi52 = prices[_uni].rolling(252, min_periods=100).max().iloc[-1]
    _ok   = _last.notna() & _hi52.notna()
    near_high = int(((_last[_ok] / _hi52[_ok]) >= 0.95).sum())
    strength_n = int(_ok.sum())
    strength_pct = near_high / strength_n * 100 if strength_n > 0 else 50
    scores["Strength"] = float(strength_pct)
    details["Strength"] = {"value": f"{near_high}/{strength_n} within 5% of 52W high", "score": scores["Strength"],
                           "n_instruments": strength_n}

    # ── 7. Term Structure: VIX/VIX3M ratio (backwardation = panic) ──────────
    if "^VIX" in prices.columns and "^VIX3M" in prices.columns:
        ratio_ts = (prices["^VIX"] / prices["^VIX3M"].replace(0, np.nan)).dropna()
        # Use 2-year rolling window (≈504 trading days)
        window_2y = ratio_ts.iloc[-504:] if len(ratio_ts) >= 504 else ratio_ts
        cur       = float(ratio_ts.iloc[-1]) if not ratio_ts.empty else 1.0
        raw       = _pct_rank(window_2y, cur)
        # High ratio = backwardation = panic = fear → invert
        scores["Term Structure"] = max(0, min(100, (1 - raw / 100) * 100))
        details["Term Structure"] = {"value": f"VIX/VIX3M ratio: {cur:.2f}", "score": scores["Term Structure"]}

    # ── Composite ─────────────────────────────────────────────────────────────
    if not scores:
        return {"score": 50, "label": "Neutral", "details": {}}

    # Equal weight across available components
    score_vals = list(scores.values())
    composite  = float(np.mean(score_vals)) if score_vals else 50.0
    # Legacy composite for the RAS (same component order as before D9).
    _legacy_vals = ([_vol_legacy] if _vol_legacy is not None else []) + \
                   [v for k, v in scores.items() if k != "Volatility"]
    composite_ras = float(np.mean(_legacy_vals)) if _legacy_vals else 50.0

    label = fg_band_label(composite)
    color = {"Extreme Fear": "#f85149", "Fear": "#ff7b72", "Neutral": "#e3b341",
             "Greed": "#7ee787", "Extreme Greed": "#3fb950"}[label]

    return {
        "score":   round(composite, 1),
        "label":   label,
        "color":   color,
        "details": details,
        "n_components": len(score_vals),
        "score_ras_input": round(composite_ras, 1),
    }


# ══════════════════════════════════════════════════════════════════════════════
#  FRAGILITY HISTORICAL TREND ENGINE
# ══════════════════════════════════════════════════════════════════════════════

def compute_fragility_trend_legacy(prices: pd.DataFrame,
                            volumes: pd.DataFrame = None) -> dict:
    """
    LEGACY ENGINE (pre-v23). Kept, not deleted, as the Phase 3 rollback path
    -- see USE_V23_FRAGILITY near the top of this file. System-level
    fragility score timeseries (last 504 days = 2 years).
    Driven by IFM_43_TICKERS only — consistent with institutional reporting.
    Methodology matches institutional_fragility_monitor.py exactly.
    Returns daily scores + regime for chart rendering.
    """
    if volumes is None:
        volumes = pd.DataFrame(0.0, index=prices.index, columns=prices.columns)

    # Restrict to IFM 43-ticker universe for system score
    ifm_cols = [c for c in IFM_43_TICKERS if c in prices.columns]
    if not ifm_cols:
        ifm_cols = list(prices.columns)  # fallback

    p   = prices[ifm_cols]
    v   = volumes.reindex(columns=ifm_cols, fill_value=0.0)

    rets    = p.pct_change().replace([np.inf, -np.inf], np.nan)
    wdd     = min(252, len(p))
    peak    = p.rolling(wdd, min_periods=20).max()
    dd      = (p / peak - 1.0).abs()
    vol20   = rets.rolling(20, min_periods=10).std() * np.sqrt(252)

    def _cvar(x):
        q    = np.nanquantile(x, 0.05)
        tail = x[x <= q]
        return abs(np.nanmean(tail)) if len(tail) > 0 else np.nan

    cvar60  = rets.rolling(60, min_periods=20).apply(_cvar, raw=False)
    ma200   = p.rolling(200, min_periods=50).mean()
    dist200 = (-(p / ma200 - 1.0)).clip(lower=0)

    wcol   = "ACWI" if "ACWI" in rets.columns else rets.columns[0]
    corr_w = pd.DataFrame(index=rets.index, columns=p.columns, dtype=float)
    for c in p.columns:
        corr_w[c] = rets[c].rolling(60, min_periods=20).corr(rets[wcol]).clip(lower=0)

    vol_mu  = v.rolling(60, min_periods=20).mean()
    vol_sd  = v.rolling(60, min_periods=20).std().replace(0, np.nan)
    volz    = ((v - vol_mu) / vol_sd).abs()
    no_vol_mask = (v == 0.0).all(axis=0)
    volz.loc[:, no_vol_mask] = np.nan

    w   = FRAGILITY_WEIGHTS
    ZW  = 504
    MIN_COVERAGE = 0.60
    total_w = sum(w.values())

    latents = pd.DataFrame(index=p.index)
    for col in p.columns:
        zd = _robust_zscore(dd[col],      ZW)
        zv = _robust_zscore(vol20[col],   ZW)
        zc = _robust_zscore(cvar60[col],  ZW)
        zt = _robust_zscore(dist200[col], ZW)
        zr = _robust_zscore(corr_w[col],  ZW)
        zz = _robust_zscore(volz[col],    ZW) if col in volz.columns else pd.Series(np.nan, index=p.index)

        w_valid  = (
            w["dd"]    * zd.notna().astype(float) +
            w["vol"]   * zv.notna().astype(float) +
            w["cvar"]  * zc.notna().astype(float) +
            w["trend"] * zt.notna().astype(float) +
            w["corr"]  * zr.notna().astype(float) +
            w["volz"]  * zz.notna().astype(float)
        )
        coverage = w_valid / total_w
        latent   = (
            w["dd"]    * zd.fillna(0) +
            w["vol"]   * zv.fillna(0) +
            w["cvar"]  * zc.fillna(0) +
            w["trend"] * zt.fillna(0) +
            w["corr"]  * zr.fillna(0) +
            w["volz"]  * zz.fillna(0)
        )
        latent_adj = (latent / w_valid.replace(0, np.nan)) * total_w
        latent_adj = latent_adj.where(coverage >= MIN_COVERAGE)
        latents[col] = latent_adj

    # Cross-sectional median over IFM universe — IFM logistic, no scaling
    sys_lat   = latents.median(axis=1).ewm(span=10, adjust=False).mean()
    sys_score = 100.0 * _frag_logistic(sys_lat)

    trend_raw = sys_score.tail(504).dropna()
    trend = []
    for date, val in trend_raw.items():
        reg = "Crisis" if val >= 70 else "Stressed" if val >= 55 else "Moderate"
        trend.append({
            "date":   date.strftime("%Y-%m-%d"),
            "score":  round(float(val), 1),
            "regime": reg,
            "color":  "#f85149" if reg == "Crisis" else "#e3b341" if reg == "Stressed" else "#3fb950",
        })

    return {
        "trend":     trend,
        "current":   round(float(sys_score.iloc[-1]), 1) if not sys_score.empty else 50,
        "peak_2y":   round(float(sys_score.tail(504).max()), 1),
        "trough_2y": round(float(sys_score.tail(504).min()), 1),
        "avg_2y":    round(float(sys_score.tail(504).mean()), 1),
    }


# ══════════════════════════════════════════════════════════════════════════════
#  V2.3 FRAGILITY ENGINE — ADAPTER  (Phase 3, 08 Sep 2026)
# ══════════════════════════════════════════════════════════════════════════════
# Wires institutional_fragility_monitor_v23 (imported unmodified as ifm23,
# see the guarded import near the top of this file) into the exact frag_df /
# trend-dict contracts the rest of this file already consumes at ~9 call
# sites, so nothing downstream of compute_fragility()/compute_fragility_trend()
# needs to change. Full rationale, the T1/T2/T6 validation findings, and the
# native-vs-extended-universe comparison that ruled out the universe
# extension as their cause all live in the project's fragility handoff doc,
# not repeated here.
#
# Ticker <-> canonical "Prefix | Name" lookup comes from
# tools/fragility_migration/ticker_mapping.json (built by ticker_mapping.py).
# Categories that used to get a REAL fragility score under the legacy engine
# but are outside v23's scored universe (EQ | / FI | / CMD | / CRYPTO | only)
# now correctly show N/A instead: the 4 RATES yield tickers (decision 5 --
# they stay on Yahoo, unchanged, on Performance/Risk; only fragility SCORING
# excludes them) and the 11 FX pairs (decision 7 -- system-context only, not
# scored) and 2 VOL-group products (VXX, VIXY -- outside v23's scored prefixes
# entirely; GVZ/OVX/^VIX/^VIX3M were already excluded under the legacy engine
# too, unchanged). This is a real, locked, expected behaviour change, not a
# bug -- flagged prominently in the Phase 3 dry-run report, not buried here.

_V23_OUTPUT_CACHE: dict = {}  # {panel_dir: full compute_v23() output dict} -- memoised per process so
                              # compute_fragility_v23() and compute_fragility_trend_v23() (both called
                              # once per run_once() invocation) don't each separately pay v23's ~90s
                              # compute cost and a duplicate panel rebuild.


def _v23_data_dir() -> str:
    return os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")


def _load_ticker_mapping() -> tuple:
    """Returns (mapped_rows, excluded_rows) from
    tools/fragility_migration/ticker_mapping.json -- the same file
    build_canonical_panel.py's load_mapping() reads, loaded independently
    here since the adapter needs the raw rows (ticker/name/section/
    canonical_name/scored), not just the panel CSVs built from them."""
    import json
    mapping_path = _frag_migration_dir / "ticker_mapping.json"
    with open(mapping_path) as f:
        mp = json.load(f)
    return mp["mapped"], mp["excluded"]


_V23_SESSION_PREFIXES = ("EQ |", "FI |", "CMD |")   # exchange-listed columns (not crypto/FX)


def _v23_session_index(panel_prices: pd.DataFrame, now_utc=None) -> pd.DatetimeIndex:
    """US exchange sessions among the v2.3 panel's weekday rows, up to and
    including the last completed NYSE session at now_utc (market_freshness
    last_completed_nyse_session(); None = now), so a session still open (e.g.
    a row carrying only crypto/FX prices before the US close) is never scored.
    NYSE calendar (pandas_market_calendars) when installed; otherwise a row is a
    session when at least half the exchange-listed (EQ/FI/CMD) columns have a
    price (holiday rows have none); the same cut applies to both paths. Passed to
    compute_v23() so non-session rows are dropped before scoring (score and trend)."""
    idx = panel_prices.index
    if len(idx) == 0:
        return idx
    if now_utc is not None and getattr(now_utc, "tzinfo", None) is not None:
        now_utc = pd.Timestamp(now_utc).tz_convert("UTC").tz_localize(None).to_pydatetime()
    cut = pd.Timestamp(_last_completed_nyse_session(now_utc))
    try:
        import pandas_market_calendars as _mcal
        _sched = _mcal.get_calendar("NYSE").schedule(
            start_date=str(idx[0].date()), end_date=str(idx[-1].date()))
        sess = idx[idx.isin(pd.DatetimeIndex(_sched.index))]
        if len(sess):
            return sess[sess <= cut]
    except Exception:
        pass
    cols = [c for c in panel_prices.columns if str(c).startswith(_V23_SESSION_PREFIXES)]
    if not cols:
        return idx[idx <= cut]
    sub = panel_prices[cols]
    sess = idx[(sub.notna().sum(axis=1) >= len(cols) * 0.5).to_numpy()]
    return sess[sess <= cut]


def _get_v23_output(panel_dir: str = None) -> dict:
    """Rebuilds the canonical panel from whatever is currently on disk
    (prices_cache.csv/volumes_cache.csv just refreshed by download(), plus
    the manually-downloaded FRED files and the static ticker mapping), then
    runs compute_v23() against it on US exchange sessions only (non-session
    holiday rows dropped, _v23_session_index()). Memoised per process -- see
    _V23_OUTPUT_CACHE above. Raises on any failure; callers (compute_fragility()/
    compute_fragility_trend() below) catch and fall back to the legacy engine
    rather than letting a v23 problem take down the whole daily run."""
    panel_dir = panel_dir or _v23_data_dir()
    if panel_dir in _V23_OUTPUT_CACHE:
        return _V23_OUTPUT_CACHE[panel_dir]
    _panel_builder.build_panel()
    out = ifm23.compute_v23(panel_dir, sessions=_v23_session_index)
    _V23_OUTPUT_CACHE[panel_dir] = out
    return out


def _na_reason(ticker: str) -> str:
    """Accurate 'why is this N/A' text for the Fragility tab's per-row
    message (line ~3227 in build_web_html) -- the legacy engine only ever
    had one N/A category (computed proxies / fear indices: GVZ, OVX, VIX),
    so a single hardcoded message was accurate. v23 introduces two more N/A
    categories (RATES yield tickers, and real VOL-group products outside
    v23's scored prefixes) for which that same message would now be
    actively wrong -- a real instrument, or a real yield, is not a
    'computed proxy'."""
    if ticker in YIELD_TICKERS:
        return "N/A &mdash; yield/rate instrument, not in v23&#39;s scored universe (see Performance &amp; Risk tabs)"
    if ticker in FRAGILITY_EXCLUSIONS:
        return "N/A &mdash; computed proxy / fear index (not scored)"
    return "N/A &mdash; not in v23&#39;s scored universe (EQ / FI / CMD / CRYPTO prefixes only)"


def compute_fragility_v23(panel_dir: str = None) -> pd.DataFrame:
    """V2.3-sourced replacement for compute_fragility_legacy(), reshaped into
    the exact same frag_df contract every downstream consumer expects."""
    out = _get_v23_output(panel_dir)
    score = out["score"]
    pillars_z = out["pillars_z"]
    latest_date = score.index[-1]

    # Last-known-VALID value per column, per pillar -- not strictly "today".
    # Real, confirmed-live finding: the panel's own latest calendar row is
    # frequently mostly-NaN (99/112 columns on the 2026-09-08 run that
    # surfaced this) because the same-day fetch often lands before Yahoo has
    # posted a close for many tickers -- an ordinary, recurring same-day-data
    # artifact, not a bug. pillar_vol/cvar/corr are rolling-window
    # aggregates that tolerate one sparse endpoint and were unaffected
    # (0/95 NaN); pillar_dd/trend/volz are direct today's-value ratios that
    # are NOT window-tolerant and came back 92-97% NaN on that same date --
    # even though v23's own composite score (EWMA-smoothed before the
    # logistic mapping) was fully populated the whole time. Reading pillar
    # values via .ffill().iloc[-1] instead of .at[latest_date] carries
    # forward each column's last real reading, matching how the composite
    # score already behaves, instead of misleadingly showing "0.0
    # contribution" (indistinguishable from "no stress") on a day when the
    # true state is simply "data not in yet."
    pillars_last_valid = {pk: df.ffill().iloc[-1] for pk, df in pillars_z.items()}

    mapped_rows, excluded_rows = _load_ticker_mapping()
    ticker_to_row = {r["ticker"]: r for r in mapped_rows}
    for e in excluded_rows:
        ticker_to_row.setdefault(e["ticker"], {
            "ticker": e["ticker"], "bkiq_name": e["name"], "category": e["category"],
            "canonical_name": None, "scored": False,
        })

    W = ifm23.WEIGHTS  # {"vol":.278,"cvar":.264,"dd":.188,"trend":.118,"corr":.103,"volz":.049}
    pillar_key_map = {"pillar_dd": "dd", "pillar_vol": "vol", "pillar_cvar": "cvar",
                       "pillar_trend": "trend", "pillar_corr": "corr", "pillar_volz": "volz"}

    rows = []
    for sec, ticker, name, _bucket in UNIVERSE:
        if ticker in DISPLAY_EXCLUSIONS:
            continue  # matches legacy exactly: never even an N/A row

        r = ticker_to_row.get(ticker)
        canon = r["canonical_name"] if r else None

        if canon is None or canon not in score.columns:
            rows.append({
                "ticker": ticker, "name": name, "section": sec,
                "fragility": np.nan, "rag": "N/A",
                "pillar_dd": 0.0, "pillar_vol": 0.0, "pillar_cvar": 0.0,
                "pillar_trend": 0.0, "pillar_corr": 0.0, "pillar_volz": 0.0,
            })
            continue

        v = score.at[latest_date, canon]
        if pd.isna(v):
            rows.append({
                "ticker": ticker, "name": name, "section": sec,
                "fragility": np.nan, "rag": "N/A",
                "pillar_dd": 0.0, "pillar_vol": 0.0, "pillar_cvar": 0.0,
                "pillar_trend": 0.0, "pillar_corr": 0.0, "pillar_volz": 0.0,
            })
            continue

        _w, _e, _c = _CLASS_RAG_THRESHOLDS.get(sec.split("_")[0], (40, 55, 70))
        rag = "CRITICAL" if v >= _c else "ELEVATED" if v >= _e else "WATCH" if v >= _w else "LOW"

        def _p(pkey):
            z = pillars_last_valid[pkey].get(canon, np.nan)
            return round(float(W[pkey] * z * 100), 1) if pd.notna(z) else 0.0

        rows.append({
            "ticker": ticker, "name": name, "section": sec,
            "fragility": round(float(v), 1), "rag": rag,
            "pillar_dd":    _p("dd"),
            "pillar_vol":   _p("vol"),
            "pillar_cvar":  _p("cvar"),
            "pillar_trend": _p("trend"),
            "pillar_corr":  _p("corr"),
            "pillar_volz":  _p("volz"),
        })

    fdf = pd.DataFrame(rows).sort_values("fragility", ascending=False).reset_index(drop=True)

    if not fdf.empty:
        # System score: v23's own native 47-asset score_universe() subset only
        # (decision 6) -- replaces the legacy engine's IFM_43_TICKERS, 9 of
        # whose 43 tickers no longer exist under those names.
        native_cols = [c for c in ifm23.YAHOO_TICKERS.keys() if c in score.columns]
        native_latest = score.loc[latest_date, native_cols].dropna() if native_cols else pd.Series(dtype=float)
        ss = float(native_latest.median()) if not native_latest.empty else float(fdf["fragility"].dropna().median())
        fdf.attrs["system_score"] = round(ss, 1)
        fdf.attrs["n_system"]     = int(len(native_latest))   # names in the system median (44 today)
        fdf.attrs["regime"] = "CRITICAL" if ss >= 70 else "ELEVATED" if ss >= 55 else "WATCH" if ss >= 40 else "LOW"
        fdf.attrs["as_of"]  = str(pd.Timestamp(latest_date).date())   # last session row scored

    return fdf


def fragility_v23_scope(v23_df: pd.DataFrame) -> pd.DataFrame:
    """Only the instruments the v2.3 engine scored (D19/D21): no legacy rows and no
    N/A rows, so the Fragility tab's band counts equal its table rows and every
    per-name reader (screens, Opportunity score) sees the same 44 names. attrs kept."""
    scoped = v23_df[v23_df["fragility"].notna()].reset_index(drop=True)
    scoped.attrs = dict(v23_df.attrs)
    return scoped


def compute_fragility_trend_v23(panel_dir: str = None) -> dict:
    """V2.3-sourced replacement for compute_fragility_trend_legacy(), same
    {trend, current, peak_2y, trough_2y, avg_2y} output shape. System score
    timeseries = median across v23's native 47-asset subset each day
    (decision 6), sourced from out['score']'s full date history rather than
    recomputed independently -- one engine, one number, no drift between the
    headline score and the trend chart."""
    out = _get_v23_output(panel_dir)
    score = out["score"]
    native_cols = [c for c in ifm23.YAHOO_TICKERS.keys() if c in score.columns]
    sys_score = score[native_cols].median(axis=1) if native_cols else score.median(axis=1)

    trend_raw = sys_score.tail(504).dropna()
    trend = []
    for date, val in trend_raw.items():
        reg = "Crisis" if val >= 70 else "Stressed" if val >= 55 else "Moderate"
        trend.append({
            "date":   date.strftime("%Y-%m-%d"),
            "score":  round(float(val), 1),
            "regime": reg,
            "color":  "#f85149" if reg == "Crisis" else "#e3b341" if reg == "Stressed" else "#3fb950",
        })

    return {
        "trend":     trend,
        "current":   round(float(sys_score.iloc[-1]), 1) if not sys_score.empty else 50,
        "peak_2y":   round(float(sys_score.tail(504).max()), 1),
        "trough_2y": round(float(sys_score.tail(504).min()), 1),
        "avg_2y":    round(float(sys_score.tail(504).mean()), 1),
    }


def compute_fragility_hybrid(prices: pd.DataFrame, volumes: pd.DataFrame = None) -> pd.DataFrame:
    """28 Sep 2026: v2.3 for its native 47-asset universe (IC-derived weights,
    validated T1-T7 + crash backtest -- the only instruments those weights
    were ever fit on), legacy for every other BKIQ instrument. Replaces the
    old all-or-nothing dispatcher (which, once fragility_v23.py's
    score_universe() was scoped back to native-47, would otherwise blank out
    fragility for the ~65+ instruments outside the native set). Nothing
    regresses versus the pre-v23 baseline: every instrument that had a
    legacy score before still gets one; the native 47 simply get the
    better-validated engine's number instead.
    """
    legacy_df = compute_fragility_legacy(prices, volumes)
    try:
        v23_df = compute_fragility_v23()
    except Exception as e:
        print(f"[Fragility] hybrid: v23 engine failed ({e!r}) -- legacy only for this run")
        return legacy_df

    v23_valid = v23_df[v23_df["fragility"].notna()].set_index("ticker")
    merged_rows = []
    for _, row in legacy_df.iterrows():
        ticker = row["ticker"]
        if ticker in v23_valid.index:
            r = v23_valid.loc[ticker].to_dict()
            r["ticker"] = ticker
        else:
            r = row.to_dict()
        merged_rows.append(r)

    fdf = pd.DataFrame(merged_rows).sort_values("fragility", ascending=False).reset_index(drop=True)
    if "system_score" in v23_df.attrs:
        fdf.attrs["system_score"] = v23_df.attrs["system_score"]
        fdf.attrs["regime"] = v23_df.attrs["regime"]
        if "n_system" in v23_df.attrs:
            fdf.attrs["n_system"] = v23_df.attrs["n_system"]
    else:
        fdf.attrs["system_score"] = legacy_df.attrs.get("system_score")
        fdf.attrs["regime"] = legacy_df.attrs.get("regime")
    return fdf


def compute_fragility(prices: pd.DataFrame, volumes: pd.DataFrame = None) -> pd.DataFrame:
    """Dispatcher: the v2.3 engine's scored instruments only (fragility_v23_scope();
    44 today) when v23 is available and enabled. The legacy engine is no longer
    shown next to it (compute_fragility_hybrid() is kept in code, not called); it
    runs only as the rollback path (USE_V23_FRAGILITY = False) or when v23 fails
    -- see the guarded import and flag near the top of this file."""
    if USE_V23_FRAGILITY and _V23_AVAILABLE:
        try:
            return fragility_v23_scope(compute_fragility_v23())
        except Exception as e:
            print(f"[Fragility] v23 engine failed ({e!r}) -- falling back to the legacy engine for this run")
    elif USE_V23_FRAGILITY and not _V23_AVAILABLE:
        print(f"[Fragility] v23 unavailable ({_V23_IMPORT_ERROR!r}) -- using the legacy engine")
    return compute_fragility_legacy(prices, volumes)


def compute_fragility_trend(prices: pd.DataFrame, volumes: pd.DataFrame = None) -> dict:
    """Dispatcher -- see compute_fragility() above."""
    if USE_V23_FRAGILITY and _V23_AVAILABLE:
        try:
            return compute_fragility_trend_v23()
        except Exception as e:
            print(f"[Fragility] v23 trend engine failed ({e!r}) -- falling back to the legacy engine for this run")
    elif USE_V23_FRAGILITY and not _V23_AVAILABLE:
        pass  # already logged once in compute_fragility() above
    return compute_fragility_trend_legacy(prices, volumes)


# ══════════════════════════════════════════════════════════════════════════════
#  AI COMMENTARY ENGINE — Claude API
# ══════════════════════════════════════════════════════════════════════════════

def generate_ai_commentary(market_data: dict) -> dict:
    """
    Generate AI-powered market commentary using Claude API.
    Falls back to empty strings if API unavailable.
    """
    import os, json
    if DEVELOPMENT_MODE:
        print("[AI] DEVELOPMENT_MODE — skipping Claude API call")
        return {}

    api_key = os.environ.get("ANTHROPIC_API_KEY", "")

    if not api_key:
        print("[AI] No API key found — skipping AI commentary")
        return {}
    
    try:
        import urllib.request
        
        prompt = f"""You are a quantitative research assistant producing a personal, non-commercial daily market observation log. This is a private research tool — not a client-facing document and not financial advice.

Current model outputs as of {market_data.get('date', 'today')}:
- Market Regime: {market_data.get('regime', 'Unknown')} (for {market_data.get('regime_days', 0)} consecutive trading days)
- System Fragility Score: {market_data.get('fragility_score', 50)}/100 ({market_data.get('fragility_label', 'STRESSED')})
- Fear & Greed Index: {market_data.get('fg_score', 50)}/100 ({market_data.get('fg_label', 'Neutral')})
- World Volatility Percentile: {market_data.get('vol_pct', 50)}{_ordinal_suffix(market_data.get('vol_pct', 50))} percentile of 10-year history
- World Drawdown: {market_data.get('dd_pct', 0):.1f}% from peak
- Instruments in RED signal: {market_data.get('n_red', 0)} of {market_data.get('n_total', 60)}
- Instruments with Rising Vol: {market_data.get('vol_rising', 0)}
- Top 1M Gainers: {', '.join(market_data.get('top_gainers', []))}
- Top 1M Losers: {', '.join(market_data.get('top_losers', []))}
- Backtest (full history, {market_data.get('bt_years', 'N/A')} years): BK Allocation {market_data.get('bt_bk', 'N/A')}, SPY {market_data.get('bt_spy', 'N/A')}, 60/40 {market_data.get('bt_6040', 'N/A')}

Generate a JSON response with exactly these fields:
{{
  "narrative": "4-5 sentences describing what the model outputs and cross-asset data show today. Be specific — reference actual instruments and numbers. Use purely observational language: what is elevated, what has declined, what correlations suggest. Do NOT use the words: buy, sell, invest, allocate, position, exposure, recommend, opportunity, should, or must.",
  "actions": [
    "Observation 1: what the framework scores show for a specific instrument and why",
    "Observation 2: what the framework scores show for a specific instrument and why",
    "Observation 3: what the framework scores show for a specific instrument and why",
    "Observation 4: what the framework scores show for a specific instrument and why"
  ],
  "watchlist": [
    {{"instrument": "Name", "reason": "Data-driven observation — what the model flags and why it is notable"}},
    {{"instrument": "Name", "reason": "Data-driven observation — what the model flags and why it is notable"}},
    {{"instrument": "Name", "reason": "Data-driven observation — what the model flags and why it is notable"}}
  ],
  "fg_summary": "One sentence describing what a Fear & Greed score of {market_data.get('fg_score', 50)} indicates about current market sentiment dynamics",
  "regime_interpretation": "2-3 sentences describing what characterises the current regime, what data points drove the classification, and what a regime shift would look like",
  "edge_rationale": "2-3 sentences describing why the current framework weights reflect the regime and fragility readings, referencing specific asset classes and model outputs"
}}

Return ONLY valid JSON. No preamble, no markdown, no explanation."""

        payload = json.dumps({
            "model": "claude-sonnet-4-20250514",
            "max_tokens": 1000,
            "messages": [{"role": "user", "content": prompt}]
        }).encode()
        
        req = urllib.request.Request(
            "https://api.anthropic.com/v1/messages",
            data=payload,
            headers={
                "Content-Type": "application/json",
                "x-api-key": api_key,
                "anthropic-version": "2023-06-01"
            }
        )
        
        with urllib.request.urlopen(req, timeout=30) as resp:
            result = json.loads(resp.read())
            text = result["content"][0]["text"]
            # Clean any markdown fences
            text = text.replace("```json", "").replace("```", "").strip()
            commentary = json.loads(text)
            print(f"[AI] Commentary generated successfully")
            return commentary
            
    except Exception as e:
        print(f"[AI] Commentary generation failed: {e}")
        return {}


# ── D-08: News headlines ──────────────────────────────────────────────────────

_HEADLINE_TICKERS = [
    "SPY", "QQQ", "IWM", "EEM", "VEA",
    "TLT", "HYG", "LQD",
    "GLD", "USO",
    "^VIX", "DX-Y.NYB",
]

def fetch_news_pool(tickers: list = None, max_per_ticker: int = 3) -> list:
    """
    Fetch recent news from yfinance for a curated subset of tickers.
    Returns a deduplicated list of article dicts: title, publisher, link, published_ts.
    Handles both legacy yfinance schema and the newer nested 'content' schema.
    """
    tickers = tickers or _HEADLINE_TICKERS
    seen_titles: set = set()
    pool: list = []
    for tk in tickers:
        try:
            articles = yf.Ticker(tk).news or []
            count = 0
            for art in articles:
                # New yfinance schema: data lives under art["content"]
                if "content" in art and isinstance(art["content"], dict):
                    c       = art["content"]
                    title   = c.get("title", "").strip()
                    pub     = c.get("provider", {}).get("displayName", "")
                    link    = (c.get("canonicalUrl") or c.get("clickThroughUrl") or {}).get("url", "")
                    pub_dt  = c.get("pubDate", "") or c.get("displayTime", "")
                    # Convert ISO string to unix timestamp
                    try:
                        import datetime as _dt
                        ts = int(_dt.datetime.fromisoformat(pub_dt.replace("Z", "+00:00")).timestamp()) if pub_dt else 0
                    except Exception:
                        ts = 0
                else:
                    # Legacy schema
                    title   = art.get("title", "").strip()
                    pub     = art.get("publisher", "")
                    link    = art.get("link", "")
                    ts      = art.get("providerPublishTime", 0)
                if not title or title in seen_titles:
                    continue
                seen_titles.add(title)
                pool.append({
                    "title":        title,
                    "publisher":    pub,
                    "link":         link,
                    "published_ts": ts,
                })
                count += 1
                if count >= max_per_ticker:
                    break
        except Exception:
            pass
    # Sort by recency
    pool.sort(key=lambda x: x["published_ts"], reverse=True)
    return pool


def select_top_headlines(news_pool: list, regime: str = "Unknown", api_key: str = "") -> list:
    """
    Use Claude API to select the 3 most market-relevant headlines from the pool.
    Returns article dicts verbatim — no generated commentary is added.
    Falls back to the 3 most recent articles if API is unavailable.
    """
    import os, json
    if not api_key:
        api_key = os.environ.get("ANTHROPIC_API_KEY", "")
    if not news_pool:
        return []
    fallback = news_pool[:3]
    if not api_key or DEVELOPMENT_MODE:
        return fallback

    # Build the article list for the prompt (cap at 30 to stay within token budget)
    articles_text = "\n".join(
        f'{i+1}. [{a["publisher"]}] {a["title"]}'
        for i, a in enumerate(news_pool[:30])
    )
    prompt = (
        f"You are a quantitative research assistant. The current market regime is {regime}.\n\n"
        f"Below are recent financial news headlines. Select the 3 that are most relevant to "
        f"understanding current cross-asset market conditions.\n\n"
        f"{articles_text}\n\n"
        f"Return ONLY a JSON array of exactly 3 integers — the 1-based index numbers of the "
        f"selected articles. Example: [4, 12, 7]. No preamble, no markdown, no explanation."
    )
    try:
        import urllib.request
        payload = json.dumps({
            "model": "claude-haiku-4-5-20251001",
            "max_tokens": 60,
            "messages": [{"role": "user", "content": prompt}]
        }).encode()
        req = urllib.request.Request(
            "https://api.anthropic.com/v1/messages",
            data=payload,
            headers={
                "Content-Type": "application/json",
                "x-api-key": api_key,
                "anthropic-version": "2023-06-01"
            }
        )
        with urllib.request.urlopen(req, timeout=20) as resp:
            result = json.loads(resp.read())
            text = result["content"][0]["text"].replace("```json","").replace("```","").strip()
            indices = json.loads(text)
            output = []
            for idx in indices[:3]:
                i = int(idx) - 1
                if 0 <= i < len(news_pool):
                    output.append(dict(news_pool[i]))  # verbatim, no observation field added
            return output if output else fallback
    except Exception as e:
        print(f"[Headlines] Selection failed: {e}")
        return fallback


# ══════════════════════════════════════════════════════════════════════════════
#  BACKTESTING ENGINE
# ══════════════════════════════════════════════════════════════════════════════

BACKTEST_SESSIONS = 1260   # Edge backtest "last 5 years" window: last 1260 NYSE sessions
BACKTEST_TICKERS = ["SPY", "TLT", "GLD", "BIL", "HYG", "EEM"]
BACKTEST_FFILL_LIMIT = 5   # sessions a missing close may be carried forward inside the window
BACKTEST_RF = RISK_FREE_RATE   # constant risk-free rate used in the backtest Sharpe ratio
# Allocation weights per regime label (fixed by the author, not fitted). "Calm" is
# the internal key of the regime displayed as "Moderate".
BACKTEST_ALLOC = {
    "Crisis":   {"SPY": 0.10, "TLT": 0.20, "GLD": 0.25, "BIL": 0.35, "HYG": 0.05, "EEM": 0.05},
    "Stressed": {"SPY": 0.25, "TLT": 0.20, "GLD": 0.15, "BIL": 0.20, "HYG": 0.15, "EEM": 0.05},
    "Calm":     {"SPY": 0.45, "TLT": 0.10, "GLD": 0.10, "BIL": 0.05, "HYG": 0.15, "EEM": 0.15},
}
BACKTEST_SUBPERIODS = [("2009-04-27", "2013-12-31"), ("2014-01-01", "2019-12-31"),
                       ("2020-01-01", "2021-12-31"), ("2022-01-01", None)]
_BACKTEST_STATUS = {"reason": None}   # why the last compute_backtest() returned {} (Edge shows it)


def _bt_unavailable(reason: str) -> dict:
    """Print the reason, remember it for the Edge tab, return {} (no substitution)."""
    _BACKTEST_STATUS["reason"] = reason
    print(f"[Backtest] unavailable: {reason}")
    return {}


def _bt_stats(vals) -> dict:
    """Stats of a cumulative value path (first value = start). CAGR from 252-session
    years; vol = root-mean-square of daily returns x sqrt(252); Sharpe =
    (CAGR - BACKTEST_RF) / vol; max drawdown over the whole path."""
    vals = np.asarray(vals, dtype=float)
    total_ret = vals[-1] / vals[0] - 1
    n_years   = (len(vals) - 1) / 252
    cagr      = (vals[-1] / vals[0]) ** (1 / max(n_years, 0.1)) - 1
    daily     = vals[1:] / vals[:-1] - 1
    vol       = float(np.sqrt(np.mean(daily ** 2)) * np.sqrt(252)) if len(daily) else 0.0
    sharpe    = (cagr - BACKTEST_RF) / max(vol, 0.001)
    max_dd    = float(np.min(vals / np.maximum.accumulate(vals) - 1))
    return {
        "total":  round(total_ret * 100, 1),
        "cagr":   round(cagr * 100, 1),
        "vol":    round(vol * 100, 1),
        "sharpe": round(sharpe, 2),
        "max_dd": round(max_dd * 100, 1),
    }


def _bt_path(rets: pd.Series) -> np.ndarray:
    """Cumulative value path starting at 1.0 from daily returns (first return = day 1)."""
    return np.concatenate([[1.0], np.cumprod(1 + rets.to_numpy(dtype=float))])


def _backtest_panel(prices_td: pd.DataFrame):
    """Closes of BACKTEST_TICKERS on SPY's NYSE sessions, each ticker's cache series
    (NaN rows dropped) with data/deep_history/<ticker>.csv spliced in front by
    _splice_deep_history(). Returns (panel, splice info, reason) - panel None on failure."""
    missing = [t for t in BACKTEST_TICKERS if t not in prices_td.columns or prices_td[t].dropna().empty]
    if missing:
        return None, {}, f"missing tickers in the price panel: {', '.join(missing)}"
    cols, info = {}, {}
    for t in BACKTEST_TICKERS:
        cols[t], info[t] = _splice_deep_history(prices_td[t].dropna(), t, tag="[Backtest]", user="backtest")
    panel = pd.DataFrame(cols).reindex(cols["SPY"].index)
    return panel, info, None


def compute_backtest(prices: pd.DataFrame, regime_series: pd.Series) -> dict:
    """
    Regime allocation backtest vs SPY buy-and-hold and 60/40, on NYSE sessions.

    prices: the trading-session panel (prices_td). The six BACKTEST_TICKERS come
    from it with data/deep_history/<ticker>.csv spliced in front (same helper and
    factor rule as the regime); sessions = SPY's sessions. regime_series: the full
    session-indexed label history from compute_regime() (rule-based, expanding
    percentiles, no look-ahead).

    Method (unchanged): weights reset on the first session of each month from the
    PREVIOUS session's label (BACKTEST_ALLOC), then held constant, i.e. daily
    rebalanced to those weights; 60/40 = 0.6 SPY + 0.4 TLT daily rebalanced. The
    window runs from the first session with a lagged label to the last session
    (full history); "last5y" re-uses the same labels and weights on the last
    BACKTEST_SESSIONS sessions. A close missing inside the window is carried
    forward at most BACKTEST_FFILL_LIMIT sessions, otherwise the backtest is
    unavailable. A missing ticker or a missing/unknown label also makes it
    unavailable: it prints "[Backtest] unavailable: <reason>" and returns {}
    (nothing is substituted).
    """
    _BACKTEST_STATUS["reason"] = None
    if prices is None or prices.empty:
        return _bt_unavailable("no price panel")
    if regime_series is None or len(regime_series) == 0:
        return _bt_unavailable("no regime labels")
    panel, splice_info, reason = _backtest_panel(prices)
    if reason:
        return _bt_unavailable(reason)

    reg_all = regime_series.reindex(panel.index).ffill(limit=BACKTEST_FFILL_LIMIT)
    sig_all = reg_all.shift(1)                  # label known at the close of session t-1
    first = sig_all.first_valid_index()
    if first is None:
        return _bt_unavailable("no session has a prior-session regime label")
    sig = sig_all.loc[first:]
    reg = reg_all.loc[first:]
    if sig.isna().any():
        return _bt_unavailable(f"regime label missing for {int(sig.isna().sum())} sessions "
                               f"(first {sig[sig.isna()].index[0].date()})")
    bad = sorted(set(sig.unique()) - set(BACKTEST_ALLOC))
    if bad:
        return _bt_unavailable(f"regime label not in the allocation table: {', '.join(map(str, bad))}")

    # Window prices: forward-fill at most BACKTEST_FFILL_LIMIT sessions, then fail loudly.
    # The session before the window is kept for the conditional SPY returns.
    pos0 = panel.index.get_loc(first)
    full_px = panel.ffill(limit=BACKTEST_FFILL_LIMIT).iloc[max(pos0 - 1, 0):]
    win_px = full_px.loc[first:]
    if win_px.isna().any().any():
        gaps = win_px.isna().sum()
        gaps = gaps[gaps > 0]
        return _bt_unavailable("closes missing for more than "
                               f"{BACKTEST_FFILL_LIMIT} sessions: "
                               + ", ".join(f"{t} ({int(n)})" for t, n in gaps.items()))
    if len(win_px) < 2:
        return _bt_unavailable("fewer than two sessions with a regime label")

    rets = win_px.pct_change().iloc[1:]         # returns of sessions 1..n-1 of the window
    # Weights in force for each session's return: reset on the first session of each
    # month (and on the window's first session) from the prior-session label, then held.
    is_reset = pd.Series(win_px.index.to_period("M"), index=win_px.index)
    is_reset = is_reset != is_reset.shift()
    held_lbl = sig.where(is_reset).ffill()      # label of the weights held on each session
    held = held_lbl.iloc[1:]
    W = pd.DataFrame([BACKTEST_ALLOC[l] for l in held], index=held.index)[BACKTEST_TICKERS]
    n_rebalances = int(is_reset.iloc[1:].sum())

    bk_ret   = (W * rets).sum(axis=1)
    spy_ret  = rets["SPY"]
    p6040_ret = 0.6 * rets["SPY"] + 0.4 * rets["TLT"]

    def _window(idx_slice):
        """Stats, held days and controls on the return days of a window (labels unchanged)."""
        r = rets.loc[idx_slice]
        w = W.loc[idx_slice]
        avg_w = w.mean()
        static_avg = (r[BACKTEST_TICKERS] * avg_w).sum(axis=1)
        static_mod = (r[BACKTEST_TICKERS] * pd.Series(BACKTEST_ALLOC["Calm"])).sum(axis=1)
        sessions = [win_px.index[win_px.index.get_loc(r.index[0]) - 1]] + list(r.index)
        return {
            "start": sessions[0].strftime("%Y-%m-%d"), "end": sessions[-1].strftime("%Y-%m-%d"),
            "n_sessions": int(len(sessions)),
            "bk": _bt_stats(_bt_path(bk_ret.loc[idx_slice])),
            "spy": _bt_stats(_bt_path(spy_ret.loc[idx_slice])),
            "p6040": _bt_stats(_bt_path(p6040_ret.loc[idx_slice])),
            "held_days": {k: int(v) for k, v in held.loc[idx_slice].value_counts().items()},
            "controls": {
                "static_avg_held": {"weights": {t: round(float(avg_w[t]), 4) for t in BACKTEST_TICKERS},
                                    "stats": _bt_stats(_bt_path(static_avg))},
                "static_moderate": {"weights": dict(BACKTEST_ALLOC["Calm"]),
                                    "stats": _bt_stats(_bt_path(static_mod))},
            },
        }

    full = _window(rets.index)
    last5y = _window(rets.index[-(BACKTEST_SESSIONS - 1):]) if len(win_px) >= BACKTEST_SESSIONS else None

    subperiods = []
    for a, b in BACKTEST_SUBPERIODS:
        s_idx = win_px.loc[a:b].index if b else win_px.loc[a:].index
        if len(s_idx) < 2:
            continue
        r_idx = s_idx[1:]                       # rebased at the period's first session
        subperiods.append({
            "start": s_idx[0].strftime("%Y-%m-%d"), "end": s_idx[-1].strftime("%Y-%m-%d"),
            "bk": _bt_stats(_bt_path(bk_ret.loc[r_idx])),
            "spy": _bt_stats(_bt_path(spy_ret.loc[r_idx])),
            "p6040": _bt_stats(_bt_path(p6040_ret.loc[r_idx])),
        })

    # SPY next-session behaviour by the lagged label: every session with a prior-session
    # label, its SPY return from the previous close (full history).
    spy_next = full_px["SPY"].pct_change().loc[first:]
    conditional = {}
    for lbl in ("Calm", "Stressed", "Crisis"):
        x = spy_next[sig == lbl].dropna()
        n = int(len(x))
        sd = float(x.std()) if n > 1 else float("nan")
        conditional[lbl] = {
            "n": n,
            "vol_ann": round(sd * np.sqrt(252) * 100, 1) if n > 1 else None,
            "mean_ann": round(float(x.mean()) * 252 * 100, 1) if n else None,
            "se_mean_ann": round(sd / np.sqrt(n) * 252 * 100, 1) if n > 1 else None,
        }

    # Values for the chart and the monthly grid (full window, start = 1.0)
    bk_val, spy_val, p_val = _bt_path(bk_ret), _bt_path(spy_ret), _bt_path(p6040_ret)
    dates = win_px.index
    timeline = []
    step = max(1, len(dates) // 60)
    for i in range(0, len(dates), step):
        timeline.append({
            "date":  dates[i].strftime("%Y-%m"),
            "bk":    round(float(bk_val[i]), 4),
            "spy":   round(float(spy_val[i]), 4),
            "p6040": round(float(p_val[i]), 4),
            "regime": sig.iloc[i],
        })

    regime_start = pd.Timestamp(regime_series.index.min())
    return {
        # SINGLE SOURCE OF TRUTH: the Intel snapshot, the Edge tab and the AI prompt
        # read these full-history stats; nothing recomputes them elsewhere.
        "bk":     full["bk"],
        "spy":    full["spy"],
        "p6040":  full["p6040"],
        "timeline": timeline,
        "daily_bk": pd.Series(bk_val, index=dates),
        "years":  round((len(dates) - 1) / 252, 2),
        "start":  full["start"],
        "end":    full["end"],
        "n_sessions":   full["n_sessions"],
        "n_rebalances": n_rebalances,
        "regime_days":  {k: int(v) for k, v in reg.value_counts().items()},
        "held_days":    full["held_days"],
        "regime_start": regime_start.strftime("%Y-%m-%d"),
        # sessions of the price cache (prices_td) before the first label
        "warmup_sessions": int((prices.index < regime_start).sum()),
        "windows":     {"full": full, "last5y": last5y},
        "subperiods":  subperiods,
        "controls":    {"full": full["controls"], "last5y": last5y["controls"] if last5y else None},
        "conditional": conditional,
        "splice":      splice_info,
    }


def _backtest_period_text(bt: dict) -> dict:
    """Display strings for the Edge backtest, all taken from compute_backtest()'s
    output (no hard-coded dates): period, years, regime_start, warmup, n_ret."""
    if not bt or not bt.get("start"):
        return {"period": "n/a", "years": "n/a", "regime_start": "n/a", "warmup": "n/a", "n_ret": "n/a",
                "warmup_clause": ""}
    _f = lambda d: pd.Timestamp(d).strftime("%d %b %Y")
    return {
        "period":       f'{_f(bt["start"])} &ndash; {_f(bt["end"])}',
        "years":        f'{bt["years"]:.1f}',
        "regime_start": _f(bt["regime_start"]),
        "warmup":       f'{bt.get("warmup_sessions", 0)}-session',
        # Labels can start before the price panel (ACWI deep history): no warm-up inside the panel.
        "warmup_clause": (f' after a {bt.get("warmup_sessions", 0)}-session warm-up'
                          if bt.get("warmup_sessions", 0) else
                          ', before the first session of the price panel (ACWI deep history)'),
        "n_ret":        f'{bt.get("n_sessions", 1) - 1}',
    }


# ══════════════════════════════════════════════════════════════════════════════
#  BK OPPORTUNITY SCORE + RISK APPETITE SCORE (S2)
# ══════════════════════════════════════════════════════════════════════════════

def compute_bk_opportunity_scores(df: pd.DataFrame,
                                  prices: pd.DataFrame,
                                  frag_df: pd.DataFrame,
                                  current_regime: str) -> tuple:
    """
    BK Composite Score — 5-factor composite ranking model (0–100).

    Returns:
        (scores_dict, factors_dict)
        - scores_dict:  {ticker: total_score}        for ranking
        - factors_dict: {ticker: {factor: raw_0_100}} for decomposition display

    ── FACTOR DECOMPOSITION (what each bar means) ─────────────────────────
    Each factor is scored 0–100 independently, then weighted:

      MOMENTUM (30%)
        Blended price return over 21 / 63 / 126 daily rows (weights 0.2 / 0.5 / 0.3).
        The rows are on the calendar panel passed in (weekend rows included), so
        the windows are about 3 / 9 / 18 weeks, not 1M / 3M / 6M.
        Then percentile-ranked across the scored universe (0=worst, 100=best).
        Scored universe = the instruments with a Fragility score in frag_df (the
        44 v2.3 names); only they get an Opportunity score. Without frag_df,
        every column of `prices` is ranked (Fragility input 50).
        The 63-row return gets the heaviest weight.
        Bar shows: percentile rank of the blended momentum.

      FRAGILITY INVERTED (25%)
        100 minus the BK Fragility Score. A fragility of 20 → bar at 80.
        Rewards low-risk instruments. This is the risk-overlay — momentum
        alone would chase into fragile assets; this penalises them.
        Bar shows: inverse fragility (higher = safer).

      REGIME FIT (20%)
        Matrix lookup: how well the asset's bucket (EQ Growth, FI, CMD, etc.)
        historically performs in the current regime (Calm/Stressed/Crisis).
        Example: Fixed Income scores high in Stressed; EQ Growth in Calm.
        Bar shows: regime-fit score from the bucket × regime matrix.

      SIGNAL (15%)
        Dashboard RAG signal mapped to score: GREEN=100, AMBER=50, RED=0.
        Ensures the model doesn't recommend assets the signal system has
        flagged as deteriorating. Acts as a binary quality gate.
        Bar shows: signal strength (green/amber/red → 100/50/0).

      VOL TREND (10%)
        Binary: 100 if current 21D vol < 1-month-ago vol, else 0.
        Rewards instruments where volatility is compressing (de-risking).
        Penalises those with expanding vol (risk is increasing).
        Bar shows: 100 (vol falling) or 0 (vol rising).
    ─────────────────────────────────────────────────────────────────────────
    """
    scores: dict = {}
    factors: dict = {}

    # Map fragility
    frag_map = {}
    if frag_df is not None and not frag_df.empty and "ticker" in frag_df.columns:
        frag_map = dict(zip(frag_df["ticker"], frag_df["fragility"]))
    # Scope: Fragility-scored names only (all columns when no frag_df).
    _scope = ([tk for tk in prices.columns if tk in frag_map and pd.notna(frag_map[tk])]
              if frag_map else list(prices.columns))

    # Pre-compute momentum blend across the scope for percentile ranking
    momentum_raw = {}
    for tk in _scope:
        p = prices[tk].dropna()
        if len(p) < 126:
            continue
        r1 = (p.iloc[-1] / p.iloc[-21]  - 1) * 100 if len(p) >= 21  else 0
        r3 = (p.iloc[-1] / p.iloc[-63]  - 1) * 100 if len(p) >= 63  else 0
        r6 = (p.iloc[-1] / p.iloc[-126] - 1) * 100 if len(p) >= 126 else 0
        momentum_raw[tk] = r1 * 0.20 + r3 * 0.50 + r6 * 0.30
    all_mom = sorted(momentum_raw.values())

    def _pct_rank(v):
        if not all_mom:
            return 50.0
        below = sum(1 for x in all_mom if x <= v)
        return below / len(all_mom) * 100.0

    # Map df rag_label by ticker for signal scoring
    rag_map = dict(zip(df["ticker"], df["rag_label"].str.strip()))
    # vol_20d (21 returns) vs vol_1m_ago (21 returns): same window length.
    vol_now_map    = dict(zip(df["ticker"], df["vol_20d"]))
    vol_prev_map   = dict(zip(df["ticker"], df["vol_1m_ago"]))

    for tk, mom_raw in momentum_raw.items():
        try:
            mom_score = _pct_rank(mom_raw)

            frag_val = frag_map.get(tk, 50.0)
            if pd.isna(frag_val):
                frag_val = 50.0
            frag_inv = 100.0 - float(frag_val)

            regime_fit = get_regime_fit_score(tk, current_regime)

            rag = rag_map.get(tk, "AMBER")
            sig_score = {"GREEN": 100, "AMBER": 50, "RED": 0}.get(rag, 50)

            vn = vol_now_map.get(tk, float("nan"))
            vp = vol_prev_map.get(tk, float("nan"))
            if pd.isna(vn) or pd.isna(vp):
                vol_trend = 50
            else:
                vol_trend = 100 if vn < vp else 0

            total = (mom_score   * 0.30 +
                     frag_inv    * 0.25 +
                     regime_fit  * 0.20 +
                     sig_score   * 0.15 +
                     vol_trend   * 0.10)
            scores[tk] = round(total, 1)

            # Store raw factor scores (0–100 each) for decomposition bars
            factors[tk] = {
                "mom":       round(mom_score, 1),
                "frag_inv":  round(frag_inv, 1),
                "regime_fit": round(regime_fit, 1),
                "signal":    round(sig_score, 1),
                "vol_trend": round(vol_trend, 1),
            }
        except Exception as e:
            print(f"[BK Opp] error {tk}: {e}")
    return scores, factors


def compute_risk_appetite_score(regime: str,
                                fragility_score: float,
                                fear_greed: float,
                                vol_percentile: float) -> float:
    """
    RAS (0-100):
      regime_norm   35%  (score 1..5 normalised)
      fragility_inv 30%
      fear_greed    20%
      vol_inv       15%
    """
    _r5 = REGIME_SCORE_MAP.get(regime, 3)
    regime_norm   = (_r5 / 5.0) * 100.0
    fragility_inv = max(0.0, 100.0 - float(fragility_score))
    vol_inv       = max(0.0, 100.0 - float(vol_percentile))
    ras = (regime_norm   * 0.35 +
           fragility_inv * 0.30 +
           float(fear_greed) * 0.20 +
           vol_inv       * 0.15)
    return round(ras, 1)


def get_allocation_weights(ras: float):
    """Map RAS to (label, bucket-weight dict)."""
    if ras >= 75:
        return ("Risk-On", {
            "EQ Growth": 45, "EQ Defensive": 10, "Fixed Income": 15,
            "Real Assets": 15, "Cash": 5, "Alts": 10})
    if ras >= 55:
        return ("Mild Risk-On", {
            "EQ Growth": 35, "EQ Defensive": 15, "Fixed Income": 20,
            "Real Assets": 15, "Cash": 10, "Alts": 5})
    if ras >= 40:
        return ("Neutral", {
            "EQ Growth": 25, "EQ Defensive": 20, "Fixed Income": 25,
            "Real Assets": 15, "Cash": 15, "Alts": 0})
    if ras >= 25:
        return ("Defensive", {
            "EQ Growth": 15, "EQ Defensive": 25, "Fixed Income": 30,
            "Real Assets": 15, "Cash": 15, "Alts": 0})
    return ("Risk-Off", {
        "EQ Growth": 5, "EQ Defensive": 20, "Fixed Income": 35,
        "Real Assets": 20, "Cash": 20, "Alts": 0})


CASH_PRIORITY = ["BIL", "SHY"]  # prefer real cash instruments over FX pairs


def get_top_instruments_per_bucket(bk_opp_scores: dict, bucket: str, n: int = 2):
    """
    Return top-N *investable* tickers in a bucket by BK Opp Score desc.
    Strict bucket membership: a ticker can only be picked for its assigned bucket.
    Cash bucket has a priority override — if BIL or SHY have non-None scores,
    they are surfaced first regardless of score rank (FX pairs like CHF=X are
    real safe-haven proxies but the Cash bucket should display cash-like assets).
    """
    tks = BUCKET_TICKERS.get(bucket, [])
    scored = [(t, bk_opp_scores[t]) for t in tks
              if t in bk_opp_scores and bk_opp_scores[t] is not None
              and is_rankable(t)]
    scored.sort(key=lambda x: x[1], reverse=True)

    if bucket == "Cash":
        priority_hits = [s for s in scored if s[0] in CASH_PRIORITY]
        others        = [s for s in scored if s[0] not in CASH_PRIORITY]
        scored = priority_hits + others

    return scored[:n]


def _build_headlines_html(headlines: list) -> str:
    """Render the Today's Headlines card for the Intel tab."""
    if not headlines:
        return ""
    import datetime as _dt
    cards = ""
    for art in headlines[:3]:
        title     = art.get("title", "")
        publisher = art.get("publisher", "")
        link      = art.get("link", "#")
        ts        = art.get("published_ts", 0)
        try:
            ts_str = _dt.datetime.utcfromtimestamp(ts).strftime("%d %b %Y") if ts else ""
        except Exception:
            ts_str = ""
        cards += (
            f'<div style="background:#1c2128;border:1px solid #21262d;border-radius:6px;padding:12px 14px;margin-bottom:8px;">'
            f'<div style="display:flex;justify-content:space-between;align-items:flex-start;margin-bottom:6px;">'
            f'<span style="font-size:9px;color:#58a6ff;font-family:monospace;text-transform:uppercase;">{publisher}</span>'
            f'<span style="font-size:9px;color:#6e7681;font-family:monospace;">{ts_str}</span>'
            f'</div>'
            f'<a href="{link}" target="_blank" rel="noopener noreferrer" '
            f'style="font-size:12px;font-weight:600;color:#e6edf3;text-decoration:none;line-height:1.5;">'
            f'{title}</a>'
            f'</div>'
        )
    return (
        f'<div class="fc" style="margin-bottom:14px;">'
        f'<div class="lbl" style="margin-bottom:4px;">TODAY\'S HEADLINES</div>'
        f'<div style="font-size:8px;color:#8b949e;font-family:monospace;margin-bottom:8px;">'
        f'Selection by rule &middot; Headlines verbatim from Yahoo Finance &middot; No commentary by BKIQ</div>'
        + cards
        + f'<div style="font-size:9px;color:#6e7681;font-family:monospace;margin-top:4px;">'
        f'Headlines shown verbatim from original publishers via Yahoo Finance. '
        f'BKIQ does not curate, endorse, or verify these headlines. Not investment advice.</div>'
        + f'</div>'
    )


def _ordinal_suffix(n: float) -> str:
    """Return the English ordinal suffix (st/nd/rd/th) for n, rounded the same
    way as an f"{n:.0f}" display so the suffix matches the shown number."""
    n = int(round(n))
    if 11 <= n % 100 <= 13:
        return "th"
    return {1: "st", 2: "nd", 3: "rd"}.get(n % 10, "th")


CLIP_RECENT_SESSIONS = 5   # Data Health "tail trim" headline window (NYSE sessions)


def _last_n_nyse_sessions(n: int, now_utc=None) -> pd.DatetimeIndex:
    """The n most recent completed NYSE sessions up to now (NYSE calendar via
    market_freshness; business days if pandas_market_calendars is missing)."""
    if now_utc is not None and getattr(now_utc, "tzinfo", None) is not None:
        now_utc = pd.Timestamp(now_utc).tz_convert("UTC").tz_localize(None).to_pydatetime()
    end = pd.Timestamp(_last_completed_nyse_session(now_utc))
    try:
        import pandas_market_calendars as _mcal
        sched = _mcal.get_calendar("NYSE").schedule(
            start_date=str((end - pd.Timedelta(days=4 * n + 10)).date()), end_date=str(end.date()))
        days = pd.DatetimeIndex(sched.index).normalize()
    except Exception:
        days = pd.bdate_range(end=end, periods=n)
    days = pd.DatetimeIndex(days)
    if days.tz is not None:
        days = days.tz_localize(None)
    return days[days <= end][-n:]


def _build_data_health_strip(data_dir: str) -> str:
    """Read-only: build the Data Health status strip HTML rendered above all tabs."""
    from pathlib import Path
    from datetime import timezone

    data_dir          = Path(data_dir)
    now_utc           = datetime.now(timezone.utc)
    clip_log_path     = data_dir / "clip_log.csv"
    panel_prices_path = data_dir / "panel_v22_prices.csv"

    # ── 1. Last refresh timestamp ─────────────────────────────────────────────
    last_run_ts    = None
    clip_log_valid = False

    # The clip log is rewritten every panel build (layer1_data.ClipLog.flush); a
    # header-only file is a real "0 clipped" run, so it counts as present.
    if clip_log_path.exists() and clip_log_path.stat().st_size > 10:
        try:
            clog = pd.read_csv(clip_log_path)
            if "run_ts" in clog.columns:
                clip_log_valid = True
                if not clog.empty:
                    last_run_ts = pd.to_datetime(clog["run_ts"], utc=True).max().to_pydatetime()
        except Exception:
            pass

    if last_run_ts is None and panel_prices_path.exists():
        try:
            last_run_ts = datetime.fromtimestamp(panel_prices_path.stat().st_mtime, tz=timezone.utc)
        except Exception:
            pass

    if last_run_ts is not None:
        age_h   = (now_utc - last_run_ts).total_seconds() / 3600
        stale   = age_h > 24
        ts_sgt  = last_run_ts.astimezone(SGT).strftime("%d %b %Y %H:%M SGT")
        s_icon  = "⚠" if stale else "✓"
        s_col   = "#e3b341" if stale else "#3fb950"
        refresh_h = (
            f'<span style="color:{s_col};font-weight:700;">{s_icon}</span>'
            f'&nbsp;<span style="color:#8b949e;">Last run:</span>'
            f'&nbsp;<span style="color:#e6edf3;">{ts_sgt}</span>'
            + (f'&nbsp;<span style="color:#e3b341;">({age_h:.0f}h ago)</span>' if stale else "")
        )
    else:
        refresh_h = '<span style="color:#8b949e;">Last run: <span style="color:#e3b341;">unknown</span></span>'

    # ── 2. Tail trim (Layer 1 winsorization) ─────────────────────────────────
    # Headline = clips dated in the last CLIP_RECENT_SESSIONS NYSE sessions, in a
    # neutral colour: the bounds are full-sample 0.1%/99.9% quantiles, so every
    # run trims a fixed set of real historical tail days; that total is context
    # (tooltip), not an alarm.
    n_recent     = 0
    n_total      = 0
    clip_tip_txt = ""

    if clip_log_valid:
        try:
            clog          = pd.read_csv(clip_log_path)
            latest_ts_str = clog["run_ts"].max() if not clog.empty else None
            latest_rows   = clog[clog["run_ts"] == latest_ts_str] if latest_ts_str else clog
            n_total       = len(latest_rows)
            recent_days   = _last_n_nyse_sessions(CLIP_RECENT_SESSIONS, now_utc)
            rdates        = pd.to_datetime(latest_rows["date"], errors="coerce")
            recent_rows   = latest_rows[rdates.dt.normalize().isin(recent_days)]
            n_recent      = len(recent_rows)
            detail_parts  = [
                f"{r.get('ticker','?')} {r.get('date','?')} "
                f"{float(r.get('raw_value', 0)):+.2%} -> {float(r.get('clipped_value', 0)):+.2%}"
                for _, r in recent_rows.head(8).iterrows()
            ]
            if n_recent > 8:
                detail_parts.append(f"... +{n_recent - 8} more")
            clip_tip_txt = (
                f"Tail trim: daily returns outside each instrument's full-sample 0.1%/99.9% "
                f"quantiles (look-ahead; real tail days) are clipped in the Fragility inputs only. "
                f"Last {CLIP_RECENT_SESSIONS} sessions: {n_recent}"
                + (" (" + " | ".join(detail_parts) + ")" if detail_parts else "")
                + f". Whole history this run: {n_total}."
            )
        except Exception:
            pass

    if clip_log_valid:
        clip_h = (f'<span style="color:#8b949e;">tail trim:</span>&nbsp;'
                  f'<span style="color:#c9d1d9;">{n_recent} in last {CLIP_RECENT_SESSIONS} sessions</span>')
        if clip_tip_txt:
            clip_h += f'&nbsp;<span style="color:#444d56;cursor:help;" title="{clip_tip_txt}">[details]</span>'
    else:
        # No clip log on disk: do not imply a "0".
        clip_h = ('<span style="color:#8b949e;cursor:help;" '
                  'title="data/clip_log.csv is absent; winsorization status unknown">'
                  'clip log: not recorded</span>')

    # ── 3. FRED staleness ─────────────────────────────────────────────────────
    fred_path    = data_dir / "fred_staleness_report.csv"
    fred_entries = []
    fred_discontinued = []

    if fred_path.exists():
        try:
            fred = pd.read_csv(fred_path)
            if not fred.empty and "status" in fred.columns:
                _disc = fred[fred["status"].astype(str).str.startswith("discontinued")]
                fred_discontinued = [str(r.get("name", r.get("code", "?"))) for _, r in _disc.iterrows()]
            if not fred.empty and "flagged_stale" in fred.columns:
                for _, row in fred[fred["flagged_stale"] == True].iterrows():
                    fred_entries.append((
                        str(row.get("name", row.get("code", "?"))),
                        int(row.get("staleness_days_vs_panel_end", 0)),
                    ))
        except Exception:
            pass

    actively_stale = [(n, d) for n, d in fred_entries if d <= 500]
    legacy_retired = [(n, d) for n, d in fred_entries if d > 500]

    if not fred_entries:
        fred_h = '<span style="color:#3fb950;">FRED: current</span>'
        if fred_discontinued:
            _disc_tip = " | ".join(f"{n} — discontinued (expected)" for n in fred_discontinued)
            fred_h += (f'&nbsp;<span style="color:#8b949e;cursor:help;" title="{_disc_tip}">'
                       f'(+{len(fred_discontinued)} discontinued)</span>')
    else:
        if actively_stale and legacy_retired:
            fred_col = "#e3b341"
            fred_lbl = f"FRED: {len(actively_stale)} stale (+{len(legacy_retired)} legacy)"
        elif actively_stale:
            fred_col = "#e3b341"
            fred_lbl = f"FRED: {len(actively_stale)} stale"
        else:
            fred_col = "#8b949e"
            fred_lbl = f"FRED: {len(legacy_retired)} legacy only"
        tip_parts  = [f"{n} ({d}d)" for n, d in actively_stale[:8]]
        if legacy_retired:
            tip_parts += [f"{n} ({d}d — retired)" for n, d in legacy_retired]
        tip_parts += [f"{n} — discontinued (expected)" for n in fred_discontinued]
        fred_tip = " | ".join(tip_parts)
        fred_h   = (
            f'<span style="color:{fred_col};">{fred_lbl}</span>'
            f'&nbsp;<span style="color:#444d56;cursor:help;" title="{fred_tip}">[details]</span>'
        )

    # ── 4. Excluded instruments ───────────────────────────────────────────────
    # Mirrors layer1_data._PANEL_EXCLUDE_UNTIL_VALIDATED — update if that set changes.
    _excluded = {"SOXX", "SMIN"}
    excl_tip  = (f"{', '.join(sorted(_excluded))}: added post-v2.3, excluded from scored panel "
                 f"pending regression validation")
    excl_h    = (
        f'<span style="color:#8b949e;">Excl:</span>'
        f'&nbsp;<span style="color:#e3b341;cursor:help;" title="{excl_tip}">'
        f'{len(_excluded)} pending validation</span>'
    )

    # ── 5. Coverage disclaimer ────────────────────────────────────────────────
    cov_tip = ("Monitors the Fragility tail trim and FRED staleness. "
               "Does not yet detect missing fetches or non-FRED staleness/delisting.")
    cov_h   = (
        f'<span style="color:#444d56;cursor:help;" title="{cov_tip}">'
        f'&#9432;&nbsp;coverage: partial</span>'
    )

    # ── Assemble ──────────────────────────────────────────────────────────────
    items = [refresh_h, clip_h, fred_h, excl_h, cov_h]
    cells = []
    for i, item in enumerate(items):
        border = "border-left:1px solid #21262d;" if i > 0 else ""
        cells.append(
            f'<div style="display:flex;align-items:center;padding:0 10px;{border}">{item}</div>'
        )

    return (
        '<div style="display:flex;align-items:center;flex-wrap:wrap;'
        'background:#161b22;border:1px solid #30363d;border-radius:5px;'
        'padding:5px 4px;margin-bottom:8px;font-size:11px;font-family:monospace;line-height:1.4;">'
        + "".join(cells)
        + "</div>"
    )


# Correlation heatmap (Analysis tab) and site.json `correlation` block: key-20 names grouped
# by asset class (module level since feat/correlation-block; same values as before).
HEATMAP_ORDER = [
    # EQ bloc (8)
    "SPY", "QQQ", "IWM", "ACWI", "EEM", "XLK", "XLV", "XLU",
    # FI bloc (4)
    "TLT", "HYG", "LQD", "BIL",
    # CMD bloc (3)
    "GLD", "BNO", "DBC",
    # ALT bloc (5)
    "BTC-USD", "EURUSD=X", "JPY=X", "VXX", "ITA",
]
HEATMAP_GROUPS_ORDERED = [
    ("EQ",  8),   # first 8 cells
    ("FI",  4),
    ("CMD", 3),
    ("ALT", 5),
]
HEATMAP_DISPLAY_NAMES = {
    "SPY": "SPY", "QQQ": "QQQ", "IWM": "IWM", "ACWI": "ACWI", "EEM": "EEM",
    "XLK": "Tech", "XLV": "Health", "XLU": "Util",
    "TLT": "TLT", "HYG": "HYG", "LQD": "LQD", "BIL": "BIL",
    "GLD": "Gold", "BNO": "Oil", "DBC": "CMD",
    "BTC-USD": "BTC", "EURUSD=X": "EUR", "JPY=X": "JPY",
    "VXX": "VIX", "ITA": "DEF",
}


def build_web_html(df: pd.DataFrame, frag_df: pd.DataFrame = None, prices: pd.DataFrame = None, regime_data: dict = None, fg_data: dict = None, frag_trend: dict = None, ai_commentary: dict = None, backtest_data: dict = None, headlines_data: list = None, facts: dict = None) -> str:
    """`facts` (optional dict) is filled with values computed here that the page
    shows, for site_contract.py (docs/data/site.json). It never changes the HTML."""
    import math
    _facts = {} if facts is None else facts
    # Instruments the RAS allocation can pick from (rankable universe), for display text.
    _n_rankable = sum(1 for _, _t, _, _ in UNIVERSE if is_rankable(_t))
    now         = datetime.now(SGT)
    date_str    = now.strftime("%A, %d %b %Y %H:%M SGT")
    gen_ts      = now.strftime("%Y-%m-%dT%H:%M:%S")
    try:
        _cut = pd.Timestamp(_last_completed_nyse_session())
        _price_date_txt = _panel_price_as_of(prices[prices.index <= _cut]).strftime("%Y-%m-%d")
        _price_as_of_txt = "US close " + _price_date_txt
        if prices.index[-1] > _cut:
            _price_as_of_txt += f" (plus intraday {prices.index[-1].strftime('%Y-%m-%d')})"
    except Exception:
        _price_as_of_txt = "n/a"
        _price_date_txt = "n/a"
    market_open = bool(df["market_open"].iloc[0]) if "market_open" in df.columns else True
    GA          = ""  # Set your GA4 ID here e.g. "G-XXXXXXXXXX"
    _health_strip = _build_data_health_strip(_v23_data_dir())

    # ── S2: BK Composite Score + Risk Appetite Score + Dynamic Allocation ──
    _cur_regime = regime_data.get("regime", "Calm") if regime_data else "Calm"
    _frag_sys   = (frag_df.attrs.get("system_score", float(frag_df["fragility"].median()))
                   if frag_df is not None and not frag_df.empty else 50.0)
    _fg_score   = round(fg_data.get("score", 50)) if fg_data else 50
    # RAS keeps the pre-D9 F&G input (VIXY volatility component), see compute_fear_greed().
    _fg_ras     = round(fg_data.get("score_ras_input", fg_data.get("score", 50))) if fg_data else 50
    # Vol percentile: median 20D vol now vs 1Y history
    _vol_pct = 50.0
    try:
        if prices is not None and not prices.empty:
            _rets_all = prices.pct_change()
            _vol_series = _rets_all.rolling(20, min_periods=10).std().median(axis=1) * (252 ** 0.5) * 100
            _vol_series = _vol_series.dropna().tail(252)
            if len(_vol_series) >= 20:
                _cur_vol = float(_vol_series.iloc[-1])
                _vol_pct = float((_vol_series <= _cur_vol).sum() / len(_vol_series) * 100)
    except Exception as _e:
        print(f"[RAS] vol percentile fallback: {_e}")

    bk_opp_scores = {}
    bk_opp_factors = {}  # {ticker: {mom, frag_inv, regime_fit, signal, vol_trend}} for decomposition bars
    if prices is not None and not prices.empty:
        try:
            bk_opp_scores, bk_opp_factors = compute_bk_opportunity_scores(df, prices, frag_df, _cur_regime)
        except Exception as _e:
            print(f"[BK Opp] compute error: {_e}")

    ras_score = compute_risk_appetite_score(_cur_regime, _frag_sys, _fg_ras, _vol_pct)
    ras_label, bucket_weights = get_allocation_weights(ras_score)
    print(f"[RAS]  regime={_cur_regime}  fragility={_frag_sys:.1f}  "
          f"fear_greed(RAS input)={_fg_ras}  vol_pct={_vol_pct:.1f}  "
          f"-> RAS={ras_score}  label={ras_label}")
    print(f"[RAS]  weights = {bucket_weights}")
    _facts.update(price_date=_price_date_txt, market_open=market_open, vol_pct=_vol_pct,
                  fg_ras=_fg_ras, frag_sys=_frag_sys, regime=_cur_regime,
                  opp_scores=bk_opp_scores, opp_factors=bk_opp_factors,
                  ras_score=ras_score, ras_label=ras_label, bucket_weights=bucket_weights)

    # ── shared cell helpers ───────────────────────────────────────────────────
    def _rc(v, fmt="ret"):
        if pd.isna(v): return '<td class="num gr">&mdash;</td>'
        if fmt == "ret":
            p=v*100; s="+" if p>0 else ""
            cl="ps" if p>=2 else "pl" if p>=0 else "ng" if p>=-2 else "nr"
            return f'<td class="num {cl}">{s}{p:.2f}%</td>'
        if fmt == "vol":
            p=v*100
            return f'<td class="num {"nr" if p>30 else "am" if p>18 else "gr"}">{p:.1f}%</td>'
        if fmt == "dd":
            p=v*100
            return f'<td class="num {"nr" if p<-15 else "am" if p<-7 else "ps"}">{p:.1f}%</td>'
        if fmt == "sh":
            return f'<td class="num {"ps" if v>1 else "am" if v>0 else "nr"}">{v:.2f}</td>'
        return f'<td class="num gr">{v}</td>'

    def _sig(rl, rc_col):
        rl=rl.strip()
        dot={"RED":"#f85149","AMBER":"#e3b341","GREEN":"#3fb950"}.get(rl,"#8b949e")
        cl={"RED":"sr","AMBER":"sa","GREEN":"sg"}.get(rl,"")
        return f'<td class="sig {cl}"><span style="color:{dot};">&#9679;</span> {rl}</td>'

    def _srow(sec, cs=14):
        return f'<tr class="sh"><td colspan="{cs}">{SECTION_LABELS.get(sec,sec)}</td></tr>'

    def _srow_acc(sec, tab_prefix, summary, count, cs=14, first=False):
        """Accordion-header variant of _srow. Wraps each section in <tbody>."""
        key = f"{tab_prefix}_{sec.lower()}"
        label = SECTION_LABELS.get(sec, sec)
        prefix = '' if first else '</tbody>'
        return (
            f'{prefix}<tbody class="bk-accordion-section">'
            f'<tr class="bk-accordion-header" data-key="{key}">'
            f'<td colspan="{cs}">'
            f'<span class="bk-accordion-icon">&#9654;</span>'
            f'{label}'
            f'<span class="bk-accordion-count">({count})</span>'
            f'<span class="bk-accordion-summary">{summary}</span>'
            f'<span class="bk-accordion-hint">Click to expand</span>'
            f'</td></tr>'
        )

    def _acc_controls(tab_prefix):
        return (f'<div class="bk-acc-controls">'
                f'<button class="bk-acc-btn" onclick="bkSetAllAccordions(\'open\',\'{tab_prefix}\')">Expand All</button>'
                f'<button class="bk-acc-btn" onclick="bkSetAllAccordions(\'closed\',\'{tab_prefix}\')">Collapse All</button>'
                f'</div>')

    def _bar(nm, val, mx, color):
        # Proportional scaling capped at 75% (prevents outlier dominance /
        # tight-cluster bunching), with 5% floor for visibility when val != 0.
        if mx > 0:
            w = abs(val) / mx * 75
            if val != 0:
                w = max(5, w)
            w = min(75, w)
        else:
            w = 0
        s="+" if val>=0 else ""
        return (f'<div style="display:flex;align-items:center;gap:10px;padding:7px 0;border-bottom:1px solid #21262d;">'
                f'<div style="width:150px;font-size:11px;color:#e6edf3;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">{nm}</div>'
                f'<div style="flex:1;background:#21262d;border-radius:3px;height:8px;">'
                f'<div style="width:{w:.0f}%;background:{color};height:8px;border-radius:3px;"></div></div>'
                f'<div style="width:62px;text-align:right;font-family:monospace;font-size:12px;font-weight:700;color:{color};">{s}{val*100:.2f}%</div>'
                f'</div>')

    # ══ TAB 1: PERFORMANCE ════════════════════════════════════════════════════
    nr=int((df["rag_label"].str.strip()=="RED").sum())
    na=int((df["rag_label"].str.strip()=="AMBER").sum())
    ng=int((df["rag_label"].str.strip()=="GREEN").sum())
    tot=len(df)

    # Market tone: three-way gate over regime, fragility, and rising-risk share.
    _regime_now_tone = regime_data.get("regime", "Calm") if regime_data else "Calm"
    _frag_sys_tone = (frag_df.attrs.get("system_score", float(frag_df["fragility"].median()))
                      if frag_df is not None and not frag_df.empty else 50.0)
    _rising_tone = _count_rising_risk(df)
    tone, tc, tb = calculate_market_tone(_regime_now_tone, _frag_sys_tone, _rising_tone, tot)

    # Rolling-1M gainers / losers — exclude non-investable tickers
    # (yield indices, vol instruments, computed proxies, raw FX index).
    _rankable = df[df["ticker"].apply(is_rankable)]
    mtd=_rankable[["name","ticker","ret_1m"]].dropna(subset=["ret_1m"])
    gain=mtd.nlargest(5,"ret_1m"); loss=mtd.nsmallest(5,"ret_1m")
    gm=gain["ret_1m"].abs().max(); lm=loss["ret_1m"].abs().max()
    _facts.update(tone=tone, rising_count=_rising_tone,
                  gainers_1m=list(gain["ticker"]), laggards_1m=list(loss["ticker"]))
    gh="".join(_bar(r["name"],r["ret_1m"],gm,"#3fb950") for _,r in gain.iterrows())
    lh="".join(_bar(r["name"],r["ret_1m"],lm,"#f85149") for _,r in loss.iterrows())

    d1th="<th>1D</th>" if market_open else ""
    def _sparkline(spark_data, width=80, height=24):
        """Generate inline SVG sparkline from 20-day normalised data."""
        if not spark_data or len(spark_data) < 2:
            return '<td style="padding:7px 8px;color:#8b949e;">&mdash;</td>'
        mn, mx = min(spark_data), max(spark_data)
        rng = mx - mn if mx != mn else 1.0
        pts = []
        for i, v in enumerate(spark_data):
            x = i / (len(spark_data)-1) * width
            y = height - (v - mn) / rng * (height - 4) - 2
            pts.append(f"{x:.1f},{y:.1f}")
        color = "#3fb950" if spark_data[-1] >= spark_data[0] else "#f85149"
        polyline = " ".join(pts)
        last_x, last_y = pts[-1].split(",")
        svg = (f'<svg width="{width}" height="{height}" viewBox="0 0 {width} {height}" '
               f'style="display:block;">'
               f'<polyline points="{polyline}" fill="none" stroke="{color}" stroke-width="1.5" stroke-linejoin="round"/>'
               f'<circle cx="{last_x}" cy="{last_y}" r="2" fill="{color}"/>'
               f'</svg>')
        return f'<td style="padding:4px 8px;">{svg}</td>'

    # Per-section summaries for Performance accordion headers
    # FX: no Best/Worst (pairs are quoted both ways, so a higher number is not
    # comparable across rows). RATES: Best/Worst picked by the 1M bp change
    # (chg_bp_1m) and shown in bp.
    _perf_sum = {}
    for _sec in df["section"].unique():
        _sub = df[df["section"] == _sec].dropna(subset=["ret_1m"])
        if _sec == "FX":
            _perf_sum[_sec] = ('<span style="color:#8b949e;">Mixed quote conventions</span>',
                               int((df["section"] == _sec).sum()))
            continue
        if _sub.empty:
            _perf_sum[_sec] = ("", len(df[df["section"] == _sec]))
            continue
        _rank_col = "ret_1m"
        if _sec == "RATES":
            _rank_col = "chg_bp_1m"
            _sub = _sub.dropna(subset=[_rank_col])
            if _sub.empty:
                _perf_sum[_sec] = ("", int((df["section"] == _sec).sum()))
                continue
        _best = _sub.loc[_sub[_rank_col].idxmax()]
        _worst = _sub.loc[_sub[_rank_col].idxmin()]
        def _bw(r):
            v, is_bp = _perf_value(r, "ret_1m")
            return _bp_text(v, na="&mdash;") if is_bp else f'{v*100:+.1f}%'
        _txt = (f'Best: <span style="color:#3fb950;">{_best["name"]} {_bw(_best)}</span>'
                f' &nbsp;|&nbsp; Worst: <span style="color:#f85149;">{_worst["name"]} {_bw(_worst)}</span>')
        _perf_sum[_sec] = (_txt, int((df["section"] == _sec).sum()))
        _facts.setdefault("perf_best_worst", {})[_sec] = {
            "best": _best["ticker"], "worst": _worst["ticker"], "rank_col": _rank_col}

    def _pc(row, col):
        """Performance cell: the return, or for yields the bp change (colour band
        from the return, as before)."""
        v, is_bp = _perf_value(row, col)
        if not is_bp:
            return _rc(v)
        r = row.get(col, np.nan)
        if pd.isna(v) or pd.isna(r):
            return '<td class="num gr">&mdash;</td>'
        p = r * 100
        cl = "ps" if p >= 2 else "pl" if p >= 0 else "ng" if p >= -2 else "nr"
        return f'<td class="num {cl}">{_bp_text(v)}</td>'

    _perf_cs = 10  # colspan: Asset,Ticker,CCY,Trend,[1D],1W,1M,3M,YTD,Signal
    pr=""; pv=None; _perf_first=True
    for _,row in df.iterrows():
        if row["section"]!=pv:
            pv=row["section"]
            _sum, _cnt = _perf_sum.get(pv, ("", 0))
            pr += _srow_acc(pv, "perf", _sum, _cnt, cs=_perf_cs, first=_perf_first)
            _perf_first=False
        d1=_pc(row, "ret_1d") if market_open else ""
        ccy = row.get("currency","USD")
        spark_td = _sparkline(row.get("spark",[]))
        _dr_badge = ''
        # BNO (Brent oil fund): flag elevated vol as market dislocation, not bad data
        _disloc_badge = (' <span title="Vol elevated — reflects recent crude market dislocation" '
                         'style="color:#e3b341;font-size:9px;font-weight:700;">&#9888; VOL DISLOCATION</span>'
                         if row.get("ticker") == "BNO" and not pd.isna(row.get("vol_now", float("nan")))
                         and row.get("vol_now", 0) > 0.50 else '')
        _dg = ' &#8224;' if row["ticker"] in LEVEL_CHANGE_TICKERS else ''
        pr+=(f'<tr class="bk-accordion-body"><td class="an">{row["name"]}{_dg}{_dr_badge}{_disloc_badge}</td><td class="tk">{row["ticker"]}</td>'
             f'<td class="num gr" style="font-size:9px;">{ccy}</td>'
             f'{spark_td}'
             f'{d1}{_pc(row, "ret_1w")}{_pc(row, "ret_1m")}{_pc(row, "ret_3m")}{_pc(row, "ret_ytd")}'
             f'{_sig(row["rag_label"],row["rag_color"])}</tr>')

    perf=(f'<div class="tbar"><div><div class="lbl">MARKET TONE</div>'
          f'<div class="pill" style="background:{tb};color:{tc};border:1px solid {tc};" title="RISK-ON gate: Regime ≥ Neutral (score ≥4), Fragility &lt;55, Rising-risk &lt;40% of instruments — all three must hold">{tone}</div></div>'
          f'<div class="dvdr"></div><div class="rb">'
          f'<div class="ri"><div class="rn" style="color:#f85149;">{nr}</div><div class="rl">RED</div></div>'
          f'<div class="ri"><div class="rn" style="color:#e3b341;">{na}</div><div class="rl">AMBER</div></div>'
          f'<div class="ri"><div class="rn" style="color:#3fb950;">{ng}</div><div class="rl">GREEN</div></div>'
          f'<div class="ri"><div class="rn" style="color:#e6edf3;">{tot}</div><div class="rl">TOTAL</div></div>'
          f'</div></div>'
          f'<div class="gl"><div class="gc"><div class="gt"><span class="gd" style="background:#3fb950;"></span>'
          f'Top 5 &mdash; Rolling 1M &nbsp;<span style="color:#8b949e;font-weight:400;">(21 trading days)</span></div>{gh}</div>'
          f'<div class="gc"><div class="gt"><span class="gd" style="background:#f85149;"></span>'
          f'Top 5 Laggards &mdash; Rolling 1M &nbsp;<span style="color:#8b949e;font-weight:400;">(21 trading days)</span></div>{lh}</div></div>'
          + _acc_controls("perf")
          + f'<div class="tw"><table><thead><tr><th style="text-align:left;">Asset</th><th>Ticker</th><th>CCY</th><th style="min-width:80px;">Trend 20D</th>'
          f'{d1th}<th>1W</th><th>1M</th><th>3M</th><th>YTD</th><th>Signal</th>'
          f'</tr></thead>{pr}</tbody></table></div>'
          + (
             f'<div style="margin-top:8px;font-size:9px;color:#8b949e;line-height:1.7;">'
             f'{LEVEL_CHANGE_FOOTNOTE.replace(chr(8224), "&#8224;")}</div>'
             if df["ticker"].isin(LEVEL_CHANGE_TICKERS).any() else ''
          )
          + (
             '<div style="margin-top:8px;font-size:9px;color:#8b949e;line-height:1.7;">'
             'BNO is the United States Brent Oil Fund (front-month Brent futures, rolled monthly); '
             'its returns are Yahoo adjusted closes like every other row and can differ from spot Brent.'
             '</div>'
             if not df[df["ticker"]=="BNO"].empty else ''
          )
          )

    # ══ TAB 2: RISK ═══════════════════════════════════════════════════════════
    # Vol direction: one rule for the whole site (vol_direction(), r = Vol 21D / Vol 1M ago).
    _VDIR_ARROW = {"rising": ("nr", "&#9650;"), "stable": ("gr", "&#9658;"),
                   "easing": ("ps", "&#9660;"), "n/a": ("gr", "-")}

    def _varrow(row):
        d = vol_direction_of_row(row)
        cl, arrow = _VDIR_ARROW[d]
        nv, av = row.get("vol_20d", float("nan")), row.get("vol_1m_ago", float("nan"))
        pct = "&mdash;" if pd.isna(nv) or pd.isna(av) else f"{(nv - av) * 100:+.1f}pp"
        return cl, arrow, pct

    _vdc = vol_direction_counts(df)
    rising, stable, falling = _vdc["rising"], _vdc["stable"], _vdc["easing"]
    _na_tk = [t for t in _vdc["na_tickers"] if t is not None]
    _na_txt = (f'<div class="vc" style="border-color:#30363d;"><div class="vn" style="color:#8b949e;">{len(_na_tk)}</div>'
               f'<div class="vl">N/A</div><div class="vs">{", ".join(_na_tk)}</div></div>') if _na_tk else ''

    vsumm=(f'<div style="display:flex;gap:14px;margin-bottom:14px;flex-wrap:wrap;">'
           f'<div class="vc" style="border-color:#f85149;"><div class="vn" style="color:#f85149;">{rising}</div>'
           f'<div class="vl">VOL RISING &#9650;</div><div class="vs">ratio &ge; 1.10</div></div>'
           f'<div class="vc" style="border-color:#8b949e;"><div class="vn" style="color:#8b949e;">{stable}</div>'
           f'<div class="vl">VOL STABLE &#9658;</div><div class="vs">0.90 &lt; ratio &lt; 1.10</div></div>'
           f'<div class="vc" style="border-color:#3fb950;"><div class="vn" style="color:#3fb950;">{falling}</div>'
           f'<div class="vl">VOL EASING &#9660;</div><div class="vs">ratio &le; 0.90</div></div>'
           f'{_na_txt}'
           f'</div>')

    # Per-section summaries for Risk accordion headers: medians over the cells
    # that are displayed (N/A and missing cells excluded), "(n of N)" when n < N.
    def _med_txt(vals, n_all, fmt):
        med, n = _median_shown(vals)
        if med is None:
            return "n/a"
        t = fmt(med)
        return t if n == n_all else f"{t} ({n} of {n_all})"

    _risk_sum = {}
    for _sec in df["section"].unique():
        _sub = df[df["section"] == _sec]
        _n = int(len(_sub))
        _vols = [r["vol_20d"] for _, r in _sub.iterrows() if r["ticker"] not in VOL_VALUE_EXCLUSIONS]
        _shs  = [r["sharpe"] for _, r in _sub.iterrows() if r["ticker"] not in SHARPE_EXCLUSIONS]
        _vol_txt = _med_txt(_vols, _n, lambda x: f"{x*100:.1f}%")
        _dd_txt  = _med_txt(list(_sub["max_dd"]), _n, lambda x: f"{x*100:.1f}%")
        _sh_txt  = _med_txt(_shs, _n, lambda x: f"{x:.2f}")
        _facts.setdefault("risk_group_cells", {})[_sec] = {
            "vol": _vols, "dd": list(_sub["max_dd"]), "sharpe": _shs, "n": _n}
        _risk_sum[_sec] = (
            f'Median vol: {_vol_txt} &nbsp;|&nbsp; Median DD 1Y high: {_dd_txt} &nbsp;|&nbsp; Median Sharpe: {_sh_txt}',
            _n
        )

    rr=""; rv=None; _risk_first=True
    for _,row in df.iterrows():
        if row["section"]!=rv:
            rv=row["section"]
            _sum, _cnt = _risk_sum.get(rv, ("", 0))
            rr += _srow_acc(rv, "risk", _sum, _cnt, cs=8, first=_risk_first)
            _risk_first=False
        cl,arrow,pct=_varrow(row)
        # Vol indices: vol-of-vol is not a sensible metric — show N/A
        if row["ticker"] in VOL_VALUE_EXCLUSIONS:
            vn = va = "N/A"; cl = "gr"; arrow = "-"; pct = "N/A"
        else:
            vn=f'{row["vol_20d"]*100:.1f}%' if not pd.isna(row.get("vol_20d",float("nan"))) else "—"
            va=f'{row["vol_1m_ago"]*100:.1f}%' if not pd.isna(row.get("vol_1m_ago",float("nan"))) else "—"
        # Yield indices: Sharpe is meaningless for rate levels — show N/A
        _sharpe_cell = ('<td class="num gr" style="font-style:italic;">N/A</td>'
                        if row["ticker"] in SHARPE_EXCLUSIONS
                        else _rc(row["sharpe"],"sh"))
        rr+=(f'<tr class="bk-accordion-body"><td class="an">{row["name"]}</td><td class="tk">{row["ticker"]}</td>'
             f'<td class="num gr">{vn}</td><td class="num gr">{va}</td>'
             f'<td class="num {cl}" style="font-family:monospace;">{arrow}&nbsp;{pct}</td>'
             f'{_rc(row["max_dd"],"dd")}{_sharpe_cell}'
             f'{_sig(row["rag_label"],row["rag_color"])}</tr>')

    risk=(vsumm+
          _acc_controls("risk") +
          f'<div class="tw"><table><thead><tr><th style="text-align:left;">Asset</th><th>Ticker</th>'
          f'<th>Vol 21D</th><th>Vol 1M Ago</th><th>30D &Delta; Vol</th>'
          f'<th title="Drawdown from 1Y high (252-session peak)">DD 1Y high</th><th>Sharpe</th><th>Signal</th></tr></thead>{rr}</tbody></table></div>'
          f'<div style="margin-top:10px;font-size:9px;color:#8b949e;font-family:monospace;line-height:1.8;">'
          f'Direction: ratio = Vol&nbsp;21D / Vol&nbsp;1M&nbsp;Ago &nbsp;&#183;&nbsp; &#9650; rising (ratio &ge; 1.10) &nbsp;&#183;&nbsp; '
          f'&#9658; stable (0.90 &lt; ratio &lt; 1.10) &nbsp;&#183;&nbsp; &#9660; easing (ratio &le; 0.90) &nbsp;&#183;&nbsp; '
          f'- n/a (missing or zero base; volatility indices shown N/A) &nbsp;&#183;&nbsp; '
          f'30D &Delta; Vol = arithmetic difference in pp (Vol&nbsp;21D&nbsp;&minus;&nbsp;Vol&nbsp;1M&nbsp;Ago) &nbsp;&#183;&nbsp; '
          f'Sharpe = 1Y excess return / vol ({_rf_text(df)})<br>'
          f'Vol 21D = standard deviation of the last 21 daily returns x sqrt(252); '
          f'Vol 1M ago = the same on the 21 returns ending 21 sessions earlier. &nbsp;&#183;&nbsp; '
          f'Group rows: medians over the cells shown (N/A excluded; "n of N" when some are excluded).</div>')


    # ── Build Fragility Trend SVG chart ──────────────────────────────────────
    if frag_trend and frag_trend.get("trend"):
        trend_pts  = frag_trend["trend"]
        ft_current = frag_trend.get("current", 50)
        ft_peak    = frag_trend.get("peak_2y", 50)
        ft_trough  = frag_trend.get("trough_2y", 50)
        ft_avg     = frag_trend.get("avg_2y", 50)
        ft_color   = "#f85149" if ft_current>=70 else "#e3b341" if ft_current>=55 else "#3fb950"

        # Build SVG
        svg_w = 900; svg_h = 180; pad_l = 40; pad_r = 10; pad_t = 10; pad_b = 30
        chart_w = svg_w - pad_l - pad_r
        chart_h = svg_h - pad_t - pad_b
        n_pts   = len(trend_pts)

        def _x(i):   return pad_l + i / max(n_pts-1,1) * chart_w
        def _y(val): return pad_t + (1 - val/100) * chart_h

        # Background regime bands
        bands = []
        band_start = 0; band_reg = trend_pts[0]["regime"] if trend_pts else "Moderate"
        for i, pt in enumerate(trend_pts):
            if pt["regime"] != band_reg or i == n_pts-1:
                x1 = _x(band_start); x2 = _x(i)
                bc = {"Crisis":"rgba(248,81,73,0.12)","Stressed":"rgba(227,179,65,0.10)","Moderate":"rgba(63,185,80,0.06)"}.get(band_reg,"rgba(0,0,0,0)")
                bands.append(f'<rect x="{x1:.1f}" y="{pad_t}" width="{x2-x1:.1f}" height="{chart_h}" fill="{bc}"/>')
                band_start = i; band_reg = pt["regime"]

        # Threshold lines
        y50 = _y(50); y70 = _y(70)
        thresholds = (
            f'<line x1="{pad_l}" y1="{y70:.1f}" x2="{svg_w-pad_r}" y2="{y70:.1f}" stroke="#f85149" stroke-width="0.8" stroke-dasharray="4,3" opacity="0.6"/>'
            f'<text x="{pad_l-4}" y="{y70+3:.1f}" text-anchor="end" font-size="8" fill="#f85149" opacity="0.8">70</text>'
            f'<line x1="{pad_l}" y1="{y50:.1f}" x2="{svg_w-pad_r}" y2="{y50:.1f}" stroke="#e3b341" stroke-width="0.8" stroke-dasharray="4,3" opacity="0.6"/>'
            f'<text x="{pad_l-4}" y="{y50+3:.1f}" text-anchor="end" font-size="8" fill="#e3b341" opacity="0.8">50</text>'
        )

        # Y axis labels
        y_labels = "".join(
            f'<text x="{pad_l-4}" y="{_y(v)+3:.1f}" text-anchor="end" font-size="8" fill="#8b949e">{v}</text>'
            for v in [0, 25, 75, 100]
        )

        # X axis month labels every ~21 pts
        x_labels = ""
        prev_month = ""
        for i, pt in enumerate(trend_pts):
            m = pt["date"][:7]
            if m != prev_month and i % 42 == 0:
                prev_month = m
                x_labels += f'<text x="{_x(i):.1f}" y="{svg_h-4}" text-anchor="middle" font-size="8" fill="#8b949e">{m}</text>'

        # Line path + fill
        pts_str = " ".join(f"{_x(i):.1f},{_y(pt['score']):.1f}" for i, pt in enumerate(trend_pts))
        fill_pts = f"{_x(0):.1f},{pad_t+chart_h} " + pts_str + f" {_x(n_pts-1):.1f},{pad_t+chart_h}"
        line_color = ft_color

        # Last point dot
        last_x = _x(n_pts-1); last_y = _y(ft_current)
        dot = f'<circle cx="{last_x:.1f}" cy="{last_y:.1f}" r="4" fill="{ft_color}" stroke="#0d1117" stroke-width="2"/>'

        svg_parts = (
            f'<svg viewBox="0 0 {svg_w} {svg_h}" width="100%" style="max-width:{svg_w}px;display:block;overflow:visible;">'
            + "".join(bands)
            + thresholds + y_labels + x_labels
            + f'<polyline points="{fill_pts}" fill="{ft_color}" opacity="0.08" stroke="none"/>'
            + f'<polyline points="{pts_str}" fill="none" stroke="{ft_color}" stroke-width="1.8" stroke-linejoin="round" stroke-linecap="round"/>'
            + dot
            + '</svg>'
        )

        frag_trend_html = (
            f'<div class="fc" style="margin-bottom:14px;">'
            f'<div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:12px;flex-wrap:wrap;gap:8px;">'
            f'<div class="lbl">SYSTEM FRAGILITY TREND — LAST 2 YEARS</div>'
            f'<div style="display:flex;gap:16px;">'
            f'<div style="text-align:center;"><div style="font-size:9px;color:#8b949e;">CURRENT</div>'
            f'<div style="font-size:18px;font-weight:700;color:{ft_color};font-family:monospace;">{ft_current:.0f}</div></div>'
            f'<div style="text-align:center;"><div style="font-size:9px;color:#8b949e;">2Y PEAK</div>'
            f'<div style="font-size:18px;font-weight:700;color:#f85149;font-family:monospace;">{ft_peak:.0f}</div></div>'
            f'<div style="text-align:center;"><div style="font-size:9px;color:#8b949e;">2Y AVG</div>'
            f'<div style="font-size:18px;font-weight:700;color:#8b949e;font-family:monospace;">{ft_avg:.0f}</div></div>'
            f'<div style="text-align:center;"><div style="font-size:9px;color:#8b949e;">2Y LOW</div>'
            f'<div style="font-size:18px;font-weight:700;color:#3fb950;font-family:monospace;">{ft_trough:.0f}</div></div>'
            f'</div></div>'
            f'{svg_parts}'
            f'<div style="display:flex;gap:16px;margin-top:6px;font-size:9px;color:#8b949e;">'
            f'<span><span style="color:#f85149;">&#9632;</span> CRITICAL &#8805;70</span>'
            f'<span><span style="color:#e3b341;">&#9632;</span> ELEVATED 55&#8211;69</span>'
            f'<span><span style="color:#3fb950;">&#9632;</span> WATCH 40&#8211;54 / LOW &lt;40 (one band; the chart does not split at 40)</span>'
            f'<span style="margin-left:8px;">Dashed lines: 70 = CRITICAL threshold; 50 = reference line (ELEVATED starts at 55)</span>'
            f'</div></div>'
        )
    else:
        frag_trend_html = ""


    # ══ TAB 3: FRAGILITY ══════════════════════════════════════════════════════
    if frag_df is not None and not frag_df.empty:
        ss=frag_df.attrs.get("system_score",float(frag_df["fragility"].median()))
        reg=frag_df.attrs.get("regime","LOW")
        rc_={"CRITICAL":"#f85149","ELEVATED":"#f0883e","WATCH":"#e3b341","LOW":"#3fb950"}.get(reg,"#8b949e")
        rb_={"CRITICAL":"#2d0f0e","ELEVATED":"#2d1a0e","WATCH":"#2d2106","LOW":"#0d2318"}.get(reg,"#161b22")
        ncrit=int((frag_df["rag"]=="CRITICAL").sum())
        nelev=int((frag_df["rag"]=="ELEVATED").sum())
        nwat =int((frag_df["rag"]=="WATCH").sum())
        nlow =int((frag_df["rag"]=="LOW").sum())

        def _arc(deg,r=75,cx=100,cy=100):
            rad=math.radians(180-deg)
            return cx+r*math.cos(rad), cy-r*math.sin(rad)
        ga=max(1,min(179,int(ss/100*180))); gc="#f85149" if ss>=70 else "#f0883e" if ss>=55 else "#e3b341" if ss>=40 else "#3fb950"
        _frag_label = "CRITICAL" if ss>=70 else "ELEVATED" if ss>=55 else "WATCH" if ss>=40 else "LOW"
        ax,ay=_arc(ga); lg=1 if ga>90 else 0
        gauge=(f'<svg viewBox="0 0 200 130" width="200" height="130">'
               f'<path d="M 25 100 A 75 75 0 0 1 175 100" fill="none" stroke="#21262d" stroke-width="12" stroke-linecap="round"/>'
               f'<path d="M 25 100 A 75 75 0 {lg} 1 {ax:.1f} {ay:.1f}" fill="none" stroke="{gc}" stroke-width="12" stroke-linecap="round"/>'
               f'<text x="100" y="88" text-anchor="middle" font-size="28" font-weight="bold" fill="{gc}" font-family="monospace">{ss:.0f}</text>'
               f'<text x="100" y="104" text-anchor="middle" font-size="9" fill="#8b949e" font-family="monospace">/ 100</text>'
               f'<text x="100" y="122" text-anchor="middle" font-size="11" font-weight="700" fill="{gc}" font-family="monospace">{_frag_label}</text>'
               f'<text x="25" y="115" text-anchor="middle" font-size="8" fill="#555">0</text>'
               f'<text x="175" y="115" text-anchor="middle" font-size="8" fill="#555">100</text></svg>')

        t5h=""
        for _,r in frag_df[frag_df["ticker"].apply(is_rankable)].head(5).iterrows():
            fc="#f85149" if r["rag"]=="CRITICAL" else "#f0883e" if r["rag"]=="ELEVATED" else "#e3b341" if r["rag"]=="WATCH" else "#3fb950"
            bw=min(100,r["fragility"])
            t5h+=(f'<div style="display:flex;align-items:center;gap:10px;padding:7px 0;border-bottom:1px solid #21262d;">'
                  f'<div style="width:150px;font-size:11px;color:#e6edf3;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">{r["name"]}</div>'
                  f'<div style="flex:1;background:#21262d;border-radius:3px;height:8px;">'
                  f'<div style="width:{bw:.0f}%;background:{fc};height:8px;border-radius:3px;"></div></div>'
                  f'<div style="width:48px;text-align:right;font-family:monospace;font-size:12px;font-weight:700;color:{fc};">{r["fragility"]:.0f}</div>'
                  f'<div style="width:70px;text-align:center;font-size:9px;font-family:monospace;color:{fc};'
                  f'background:{rb_};border:1px solid {fc};border-radius:10px;padding:1px 6px;">{r["rag"]}</div></div>')

        PL={"pillar_dd":"Drawdown","pillar_vol":"Volatility","pillar_cvar":"Tail risk (CVaR)",
            "pillar_trend":"Trend","pillar_corr":"Co-movement","pillar_volz":"Volume"}

        # Group frag_df by section (preserve fragility ordering within section)
        _frag_sorted = frag_df.copy()
        _frag_sorted["_sec_order"] = _frag_sorted["section"].map(
            {s: i for i, s in enumerate(SECTION_ORDER)}).fillna(99)
        _frag_sorted = _frag_sorted.sort_values(
            ["_sec_order", "fragility"], ascending=[True, False])

        # FX excluded from Fragility tab: currency pair pillars (Contagion, Trend,
        # Liquidity) return 0.0 or meaningless values for FX pairs.
        _frag_display = _frag_sorted[_frag_sorted["section"] != "FX"]
        # TOTAL = table rows with a score (= CRITICAL + ELEVATED + WATCH + LOW).
        _n_frag_scored = int(_frag_display["fragility"].notna().sum())
        _facts.update(frag_n_scored=_n_frag_scored, frag_pillar_labels=dict(PL))

        # Per-section summaries for Fragility accordion headers
        _frag_sum = {}
        for _sec in _frag_display["section"].unique():
            _sub = _frag_display[_frag_display["section"] == _sec]
            # median over scored rows (N/A rows excluded), "(n of N)" when n < N
            _med = _med_txt(list(_sub["fragility"]), int(len(_sub)), lambda x: f"{x:.0f}")
            _top = _sub.iloc[0]
            _facts.setdefault("frag_group_cells", {})[_sec] = {
                "score": list(_sub["fragility"]), "n": int(len(_sub)), "top": _top["ticker"]}
            _frag_sum[_sec] = (
                f'Median score: <span style="color:#e3b341;">{_med}</span> '
                f'&nbsp;|&nbsp; Highest: <span style="color:#f85149;">{_top["name"]} ({_top["fragility"]:.0f})</span>',
                int(len(_sub))
            )

        fr=""; _frag_pv = None; _frag_first=True
        for _,r in _frag_display.iterrows():
            _sec = r["section"]
            if _sec != _frag_pv:
                _frag_pv = _sec
                _sum, _cnt = _frag_sum.get(_sec, ("", 0))
                fr += _srow_acc(_sec, "frag", _sum, _cnt, cs=12, first=_frag_first)
                _frag_first=False
            if r.get("rag") == "N/A" or pd.isna(r.get("fragility")):
                # Not scored -- reason varies by category (computed proxy/fear
                # index under either engine; yield ticker or a real VOL-group
                # product outside v23's scored prefixes, new since Phase 3).
                fr += (f'<tr class="bk-accordion-body"><td class="an">{r["name"]}</td><td class="tk">{r["ticker"]}</td>'
                       f'<td class="num gr" colspan="10" style="font-style:italic;">'
                       f'{_na_reason(r["ticker"])}</td></tr>')
                continue
            fc="#f85149" if r["rag"]=="CRITICAL" else "#f0883e" if r["rag"]=="ELEVATED" else "#e3b341" if r["rag"]=="WATCH" else "#3fb950"
            bw=min(100,r["fragility"])
            pv={k:r.get(k,0) for k in PL}; top=PL[max(pv,key=pv.get)]
            _facts.setdefault("frag_top_driver", {})[r["ticker"]] = top
            pc="".join(f'<td class="num {"ps" if r.get(k,0)>1 else "am" if r.get(k,0)>0 else "gr"}">{r.get(k,0):+.1f}</td>' for k in PL)
            fr+=(f'<tr class="bk-accordion-body"><td class="an">{r["name"]}</td><td class="tk">{r["ticker"]}</td>'
                 f'<td class="num" style="color:{fc};font-weight:700;">{r["fragility"]:.0f}</td>'
                 f'<td style="padding:7px 8px;"><div style="background:#21262d;border-radius:3px;height:6px;width:80px;">'
                 f'<div style="width:{bw:.0f}%;background:{fc};height:6px;border-radius:3px;"></div></div></td>'
                 f'<td style="text-align:center;"><span style="font-size:9px;font-family:monospace;color:{fc};'
                 f'background:{rb_};border:1px solid {fc};border-radius:10px;padding:1px 8px;">{r["rag"]}</span></td>'
                 f'<td class="num gr" style="font-size:10px;">{top}</td>{pc}</tr>')

        frag= frag_trend_html + (f'<div style="display:grid;grid-template-columns:auto 1fr 1fr 1fr 1fr 1fr;gap:14px;margin-bottom:14px;align-items:stretch;">'
              f'<div class="fc" style="text-align:center;"><div class="lbl" style="margin-bottom:8px;">SYSTEM FRAGILITY</div>'
              f'{gauge}<div class="pill" style="background:{rb_};color:{rc_};border:1px solid {rc_};margin-top:6px;">{reg}</div></div>'
              f'<div class="fc" style="text-align:center;"><div class="lbl">CRITICAL</div>'
              f'<div style="font-size:28px;font-weight:700;color:#f85149;font-family:monospace;">{ncrit}</div>'
              f'<div style="font-size:9px;color:#8b949e;margin-top:4px;">Score &#8805; 70</div></div>'
              f'<div class="fc" style="text-align:center;"><div class="lbl">ELEVATED</div>'
              f'<div style="font-size:28px;font-weight:700;color:#f0883e;font-family:monospace;">{nelev}</div>'
              f'<div style="font-size:9px;color:#8b949e;margin-top:4px;">Score 55&#8211;69</div></div>'
              f'<div class="fc" style="text-align:center;"><div class="lbl">WATCH</div>'
              f'<div style="font-size:28px;font-weight:700;color:#e3b341;font-family:monospace;">{nwat}</div>'
              f'<div style="font-size:9px;color:#8b949e;margin-top:4px;">Score 40&#8211;54</div></div>'
              f'<div class="fc" style="text-align:center;"><div class="lbl">LOW</div>'
              f'<div style="font-size:28px;font-weight:700;color:#3fb950;font-family:monospace;">{nlow}</div>'
              f'<div style="font-size:9px;color:#8b949e;margin-top:4px;">Score &lt; 40</div></div>'
              f'<div class="fc" style="text-align:center;"><div class="lbl">TOTAL</div>'
              f'<div style="font-size:28px;font-weight:700;color:#e6edf3;font-family:monospace;">{_n_frag_scored}</div>'
              f'<div style="font-size:9px;color:#8b949e;margin-top:4px;">{_n_frag_scored} of {N_INSTRUMENTS} instruments scored</div></div></div>'
              f'<div class="fc" style="margin-bottom:14px;">'
              f'<div style="font-size:9px;font-weight:700;letter-spacing:2px;color:#8b949e;margin-bottom:12px;text-transform:uppercase;">&#9888; Top 5 Most Fragile</div>'
              f'{t5h}</div>'
              + _acc_controls("frag") +
              f'<div class="tw"><table><thead><tr><th style="text-align:left;">Asset</th><th>Ticker</th>'
              f'<th>Score</th><th>Bar</th><th>Status</th><th>Top Driver</th>'
              f'<th>Drawdown</th><th>Volatility</th><th>Tail risk (CVaR)</th><th>Trend</th><th>Co-movement</th><th>Volume</th>'
              f'</tr></thead>{fr}</tbody></table></div>'
              f'<div style="margin-top:14px;padding:12px 14px;background:#0d1117;border-left:3px solid #58a6ff;font-size:10px;color:#9aa3b8;line-height:1.7;">'
              f'<strong style="color:#c8cfe0;">What fragility measures:</strong> Fragility tracks '
              f'<em>price stress characteristics</em> &mdash; not the safety or quality of an instrument. '
              f'A safe-haven asset can show elevated fragility when its price is declining.<br>'
              f'<strong style="color:#c8cfe0;">FX pairs:</strong> Excluded from this tab — '
              f'FX is used as system-context only (correlation-pillar PC1 fitting), not directly scored. '
              f'FX instruments appear on Performance, Risk, and Analysis tabs.<br>'
              f'<strong style="color:#c8cfe0;">Yield tickers (^TNX etc.):</strong> Excluded from this tab — '
              f'not in the v2.3 engine\'s scored universe. Shown unchanged on Performance and Risk tabs.'
              f'</div>'
              f'<div style="margin-top:10px;font-size:9px;color:#8b949e;font-family:monospace;line-height:1.8;">'
              f'BK Fragility Framework &#183; {(str(frag_df.attrs["n_system"]) + " scored instruments") if frag_df.attrs.get("n_system") else "Scored instruments"}: v2.3 engine, six pillars Volatility 27.8% + Tail risk (CVaR) 26.4% + Drawdown 18.8% + Trend 11.8% + Co-movement 10.3% + Volume 4.9% (walk-forward IC-derived weights) &#183; '
              f'Thresholds (critical/elevated/watch): EQ 70/55/40 &#183; FI 55/38/25 &#183; CMD 75/58/40 &#183; CRYPTO 80/65/50 &#183; FX/Rates/other 70/55/40 &#183; LOW = below watch<br>'
              f'Pillar numbers are contribution points = pillar weight &#215; robust z-score &#215; 100; positive = above-average stress &#183; '
              f'Top Driver = highest contributing pillar &#183; '
              f'Negative scores = below historical stress average (healthy signal)</div>')
    else:
        frag='<div style="padding:40px;text-align:center;color:#8b949e;">Fragility data unavailable.</div>'



    _BT_LBL = {"Calm": "Moderate", "Stressed": "Stressed", "Crisis": "Crisis"}
    _BT_TH = 'style="text-align:right;padding:6px 10px;font-size:9px;color:#8b949e;border-bottom:1px solid #30363d;"'
    _BT_TD = 'style="text-align:right;padding:6px 10px;font-family:monospace;font-size:11px;color:#e6edf3;"'
    _BT_TL = 'style="text-align:left;padding:6px 10px;font-size:11px;color:#8b949e;"'

    def _bt_table(title, head, rows, note=''):
        """Plain numbers table for the Edge backtest (no generated text)."""
        h = ''.join(f'<th {_BT_TH}>{c}</th>' for c in head)
        b = ''.join('<tr>' + f'<td {_BT_TL}>{r[0]}</td>' + ''.join(f'<td {_BT_TD}>{c}</td>' for c in r[1:]) + '</tr>'
                    for r in rows)
        return (f'<div style="margin-top:16px;"><div style="font-size:9px;color:#8b949e;letter-spacing:3px;margin-bottom:8px;">{title}</div>'
                f'<div style="overflow-x:auto;"><table style="width:100%;border-collapse:collapse;">'
                f'<thead><tr><th {_BT_TH.replace("text-align:right", "text-align:left")}></th>{h}</tr></thead><tbody>{b}</tbody></table></div>'
                + (f'<div style="font-size:9px;color:#8b949e;margin-top:4px;">{note}</div>' if note else '') + '</div>')

    def _bt_stat_rows(cols):
        """Rows Total return / CAGR / Volatility / Sharpe / Max drawdown for a list of stats dicts."""
        _f = [("Total return", "total", "{:+.1f}%"), ("CAGR", "cagr", "{:+.1f}%"), ("Volatility", "vol", "{:.1f}%"),
              ("Sharpe", "sharpe", "{:.2f}"), ("Max drawdown", "max_dd", "{:.1f}%")]
        return [[lbl] + [(fmt.format(c[k]) if c and c.get(k) is not None else 'n/a') for c in cols] for lbl, k, fmt in _f]

    def _bt_window_table(title, w):
        if not w:
            return ''
        c = w.get("controls", {})
        cols = [w.get("bk"), w.get("spy"), w.get("p6040"),
                c.get("static_avg_held", {}).get("stats"), c.get("static_moderate", {}).get("stats")]
        return _bt_table(title, ["BK", "SPY", "60/40", "Static mix (BK avg held weights)", "Static Moderate weights"],
                         _bt_stat_rows(cols))

    def _build_edge_backtest(bt):
        """Build full backtest section for Edge tab."""
        if not bt:
            _why = _BACKTEST_STATUS.get("reason")
            return (f'<div class="fc" style="margin-top:14px;color:#8b949e;font-size:12px;">Backtest unavailable: {_why}</div>'
                    if _why else '')
        bk_s=bt.get('bk',{}); spy_s=bt.get('spy',{}); p_s=bt.get('p6040',{})
        _bt_txt=_backtest_period_text(bt); tl=bt.get('timeline',[])
        # Build chart SVG
        svg_w=900; svg_h=200; pad_l=50; pad_r=10; pad_t=10; pad_b=30
        cw=svg_w-pad_l-pad_r; ch=svg_h-pad_t-pad_b
        if not tl: return ''
        all_v=[pt['bk'] for pt in tl]+[pt['spy'] for pt in tl]+[pt['p6040'] for pt in tl]
        mn=min(all_v); mx=max(all_v); rng=max(mx-mn,0.01)
        def _x(i): return pad_l+i/max(len(tl)-1,1)*cw
        def _y(v): return pad_t+(1-(v-mn)/rng)*ch
        bk_pts=' '.join(f'{_x(i):.1f},{_y(pt["bk"]):.1f}' for i,pt in enumerate(tl))
        spy_pts=' '.join(f'{_x(i):.1f},{_y(pt["spy"]):.1f}' for i,pt in enumerate(tl))
        p_pts=' '.join(f'{_x(i):.1f},{_y(pt["p6040"]):.1f}' for i,pt in enumerate(tl))
        # X labels
        xlabels=''
        prev_y=''
        for i,pt in enumerate(tl):
            yr=pt['date'][:4]
            if yr!=prev_y:
                prev_y=yr
                xlabels+=f'<text x="{_x(i):.1f}" y="{svg_h-4}" text-anchor="middle" font-size="9" fill="#8b949e">{yr}</text>'
        svg=(f'<svg viewBox="0 0 {svg_w} {svg_h}" width="100%" style="max-width:{svg_w}px;display:block;">'
             f'<polyline points="{bk_pts}" fill="none" stroke="#58a6ff" stroke-width="2"/>'
             f'<polyline points="{spy_pts}" fill="none" stroke="#8b949e" stroke-width="1.5" stroke-dasharray="4,3"/>'
             f'<polyline points="{p_pts}" fill="none" stroke="#3fb950" stroke-width="1.5" stroke-dasharray="2,3"/>'
             f'{xlabels}</svg>')
        # Tables (numbers only)
        _win = bt.get("windows", {})
        _w5 = _win.get("last5y") or {}
        _p5 = (f' ({pd.Timestamp(_w5["start"]).strftime("%d %b %Y")} &ndash; {pd.Timestamp(_w5["end"]).strftime("%d %b %Y")}, '
               f'{_w5["n_sessions"]:,} sessions, full-history labels)') if _w5 else ''
        _t1 = _bt_window_table(f'FULL HISTORY ({_bt_txt["period"]}, {bt.get("n_sessions", 0):,} sessions)', _win.get("full"))
        _t2 = _bt_window_table(f'LAST {BACKTEST_SESSIONS:,} SESSIONS{_p5}', _w5)
        _sp_rows = []
        for sp in bt.get("subperiods", []):
            _sp_rows.append([f'{pd.Timestamp(sp["start"]).strftime("%d %b %Y")} &ndash; {pd.Timestamp(sp["end"]).strftime("%d %b %Y")}']
                            + [f'{sp[k]["total"]:+.1f}% / {sp[k]["sharpe"]:.2f} / {sp[k]["max_dd"]:.1f}%' for k in ("bk", "spy", "p6040")])
        _t3 = _bt_table('SUB-PERIODS (EACH REBASED AT ITS FIRST SESSION): TOTAL RETURN / SHARPE / MAX DRAWDOWN',
                        ["BK", "SPY", "60/40"], _sp_rows) if _sp_rows else ''
        _hd_rows = []
        for _nm, _w in (("Full history", _win.get("full")), (f"Last {BACKTEST_SESSIONS:,} sessions", _w5)):
            if not _w:
                continue
            _hd = _w.get("held_days", {})
            _aw = _w.get("controls", {}).get("static_avg_held", {}).get("weights", {})
            _hd_rows.append([_nm] + [f'{_hd.get(k, 0):,}' for k in ("Calm", "Stressed", "Crisis")]
                            + [f'{_aw.get(t, 0) * 100:.1f}%' for t in BACKTEST_TICKERS])
        _t4 = _bt_table('SESSIONS HELD IN EACH REGIME AND AVERAGE HELD WEIGHTS',
                        ["Moderate", "Stressed", "Crisis"] + BACKTEST_TICKERS, _hd_rows,
                        'Sessions held = return sessions earned under each regime\'s weights.') if _hd_rows else ''
        _cd = bt.get("conditional", {})
        _cd_rows = [[_BT_LBL[k], f'{_cd[k]["n"]:,}',
                     (f'{_cd[k]["vol_ann"]:.1f}%' if _cd[k]["vol_ann"] is not None else 'n/a'),
                     (f'{_cd[k]["mean_ann"]:+.1f}%' if _cd[k]["mean_ann"] is not None else 'n/a'),
                     (f'{_cd[k]["se_mean_ann"]:.1f} pts' if _cd[k]["se_mean_ann"] is not None else 'n/a')]
                    for k in ("Calm", "Stressed", "Crisis") if k in _cd]
        _t5 = _bt_table('SPY NEXT-SESSION RETURN BY PRIOR-SESSION REGIME LABEL (FULL HISTORY)',
                        ["Sessions (n)", "Volatility (ann.)", "Mean return (ann.)", "Std. error of mean (ann.)"], _cd_rows,
                        'Volatility = standard deviation x &radic;252; mean x 252; standard error = standard deviation / &radic;n x 252.') if _cd_rows else ''
        _bt_names = {"SPY": "US Equities", "TLT": "Long Treasuries", "GLD": "Gold", "BIL": "Cash / T-Bills",
                     "HYG": "High Yield Credit", "EEM": "Emerging Markets"}
        _wt_rows = [[f'{t} ({_bt_names.get(t, t)})'] + [f'{BACKTEST_ALLOC[k][t] * 100:.0f}%' for k in ("Calm", "Stressed", "Crisis")]
                    for t in BACKTEST_TICKERS]
        _wc = {"Calm": "#3fb950", "Stressed": "#e3b341", "Crisis": "#f85149"}
        _t_w = (
            f'<div style="margin-top:16px;">'
            f'<div style="font-size:9px;color:#8b949e;letter-spacing:3px;margin-bottom:10px;">REGIME ALLOCATION WEIGHTS</div>'
            f'<table style="width:100%;border-collapse:collapse;font-size:11px;">'
            f'<thead><tr style="border-bottom:1px solid #30363d;">'
            f'<th style="text-align:left;padding:6px 8px;color:#8b949e;">Instrument</th>'
            + ''.join(f'<th style="text-align:center;padding:6px 8px;color:{_wc[k]};">{_BT_LBL.get(k, k).upper()}</th>'
                      for k in ("Calm", "Stressed", "Crisis"))
            + '</tr></thead><tbody>'
            + ''.join(
                (f'<tr style="border-bottom:0.5px solid #21262d;">' if i < len(_wt_rows) - 1 else '<tr>')
                + f'<td style="padding:5px 8px;color:#e6edf3;">{row[0]}</td>'
                + ''.join(f'<td style="padding:5px 8px;text-align:center;color:{_wc[k]};font-family:monospace;">{v}</td>'
                          for k, v in zip(("Calm", "Stressed", "Crisis"), row[1:]))
                + '</tr>'
                for i, row in enumerate(_wt_rows))
            + '</tbody></table></div>'
        )
        return (
            f'<div class="fc" style="margin-top:14px;">'
            f'<div class="lbl" style="margin-bottom:10px;">REGIME ALLOCATION BACKTEST, {_bt_txt["period"]} ({_bt_txt["years"]} YEARS, {len(BACKTEST_TICKERS)} INSTRUMENTS, IN-SAMPLE)</div>'
            f'<div style="display:flex;gap:16px;margin-bottom:8px;font-size:10px;">'
            f'<span><span style="color:#58a6ff;">&#9472;&#9472;</span> BK Regime Allocation</span>'
            f'<span><span style="color:#8b949e;">- - -</span> SPY Buy & Hold</span>'
            f'<span><span style="color:#3fb950;">&#183;&#183;&#183;</span> 60/40 Portfolio</span>'
            f'</div>'
            f'{svg}'
            f'{_t1}{_t2}{_t3}{_t4}{_t5}'
            f'<div style="margin-top:10px;padding:10px 12px;background:#0d1117;border-left:3px solid #e3b341;font-size:10px;color:#8b949e;line-height:1.6;">'
            f'<strong style="color:#e3b341;">&#9888; Backtest model note:</strong> This {_bt_txt["years"]}-year simulation ({_bt_txt["period"]}) uses '
            f'a simplified <strong style="color:#c8cfe0;">3-regime, 6-instrument</strong> allocation '
            f'(SPY &middot; TLT &middot; GLD &middot; BIL &middot; HYG &middot; EEM) with hardcoded '
            f'regime weights &mdash; <strong style="color:#c8cfe0;">separate from the live BK Dynamic '
            f'Allocation model shown above</strong>, which uses the full {_n_rankable}-instrument rankable universe and '
            f'the RAS formula. Assumptions: monthly rebalancing &middot; zero transaction costs &middot; '
            f'rf = {BACKTEST_RF * 100:.1f}% &middot; gross of fees &middot; one-day execution lag applied (regime signal '
            f'from day i executes on day i+1).<br>'
            f'Allocation weights per regime are fixed by the author (not fitted). Result is historical and '
            f'illustrative, in-sample, with no claim of predictive power. Regime history (rule-based engine, '
            f'expanding percentiles, no look-ahead) begins {_bt_txt["regime_start"]}{_bt_txt["warmup_clause"]}; '
            f'the backtest starts once a regime label exists. '
            f'{_bt_txt["n_ret"]} NYSE trading-day returns, annualised with 252; '
            f'constant risk-free rate {BACKTEST_RF * 100:.1f}%.<br>'
            f'</div>'
            # ── Backtest methodology disclosure ──
            f'<div style="background:#161b22;border:1px solid #30363d;border-radius:10px;padding:16px 20px;margin-top:16px;">'
            f'<div style="font-size:9px;color:#e3b341;letter-spacing:3px;font-weight:700;margin-bottom:12px;">'
            f'&#9888; BACKTEST METHODOLOGY &mdash; READ BEFORE ACTING</div>'
            f'<div style="display:grid;grid-template-columns:1fr 1fr;gap:16px;margin-bottom:14px;">'
            f'<div>'
            f'<div style="font-size:10px;color:#8b949e;margin-bottom:6px;letter-spacing:2px;">WHAT WAS TESTED</div>'
            f'<div style="font-size:11px;color:#e6edf3;line-height:1.8;">'
            f'Model: 3-regime allocation (Moderate/Stressed/Crisis)<br>'
            f'Universe: 6 instruments only<br>'
            f'&nbsp;&nbsp;SPY &middot; TLT &middot; GLD &middot; BIL &middot; HYG &middot; EEM<br>'
            f'Period: {_bt_txt["period"]} ({_bt_txt["years"]} years, NYSE sessions)<br>'
            f'Rebalancing: Monthly &middot; First trading day</div></div>'
            f'<div>'
            f'<div style="font-size:10px;color:#8b949e;margin-bottom:6px;letter-spacing:2px;">ASSUMPTIONS &amp; LIMITATIONS</div>'
            f'<div style="font-size:11px;color:#e6edf3;line-height:1.8;">'
            f'Weights reset on the first session of each month from the previous session&#39;s regime label, '
            f'then held constant (daily rebalancing to target). The label known at the close of session t-1 sets '
            f'the weights that earn session t&#39;s return; no slippage, zero transaction costs, gross of fees. '
            f'Constant risk-free rate {BACKTEST_RF * 100:.1f}% (the backtest keeps this constant; the Risk tab Sharpe uses the trailing 252-session mean of the 13-week bill). Volatility is the root-mean-square of daily returns. '
            f'Regime weights are fixed by the author, not fitted. In-sample; no claim of predictive power. '
            f'The static-mix rows hold the same average weights without switching.<br>'
            f'&#9888; Does NOT test the live {_n_rankable}-instrument RAS model<br>'
            f'&#9888; Regime weights are hardcoded, not dynamic<br>'
            f'&#9888; Past performance &#8800; future results</div></div></div>'
            f'<div style="border-top:1px solid #21262d;padding-top:10px;">'
            f'<div style="font-size:10px;color:#8b949e;margin-bottom:6px;letter-spacing:2px;">WHAT HAS NOT YET BEEN BACKTESTED</div>'
            f'<div style="font-size:11px;color:#8b949e;line-height:1.8;">'
            f'&middot; BK Fragility Framework predictive validity (hit rate, false positive rate, avg drawdown after CRISIS signal)<br>'
            f'&middot; BK Composite Score forward returns (top quintile vs bottom quintile, 21-day holding period)<br>'
            f'&middot; Full {_n_rankable}-instrument RAS model backtest</div></div></div>'
            f'{_t_w}'
            + _build_monthly_returns_grid(bt.get('daily_bk'))
            + f'</div>'
        )

    def _build_monthly_returns_grid(daily_bk_series):
        """Build monthly returns heatmap from full daily cumulative BK values."""
        if daily_bk_series is None or len(daily_bk_series) < 2:
            return ''
        daily_ret = daily_bk_series.pct_change().dropna()
        if daily_ret.empty:
            return ''
        # Aggregate to monthly
        monthly = daily_ret.resample('ME').apply(lambda x: (1 + x).prod() - 1)
        months_names = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec']
        years = sorted(monthly.index.year.unique())

        # Header
        hdr = '<tr><th style="padding:5px 8px;font-size:9px;color:#8b949e;text-align:left;">Year</th>'
        for m in months_names:
            hdr += f'<th style="padding:5px 4px;font-size:9px;color:#8b949e;text-align:center;">{m}</th>'
        hdr += '<th style="padding:5px 8px;font-size:9px;color:#8b949e;text-align:center;border-left:1px solid #30363d;">Full Year</th></tr>'

        _current_year = pd.Timestamp.today().year
        body = ''
        for yr in years:
            yr_data = monthly[monthly.index.year == yr]
            annual = float((1 + yr_data).prod() - 1)
            _yr_label = "YTD" if yr == _current_year else str(yr)
            row = f'<tr><td style="padding:4px 8px;font-weight:700;color:#e6edf3;font-size:11px;">{_yr_label}</td>'
            for m_num in range(1, 13):
                m_vals = yr_data[yr_data.index.month == m_num]
                if m_vals.empty:
                    row += '<td style="padding:4px;text-align:center;color:#30363d;font-size:10px;">&mdash;</td>'
                else:
                    ret = float(m_vals.iloc[0])
                    intensity = min(abs(ret) * 500, 100)
                    if ret >= 0:
                        bg = f'rgba(63,185,80,{intensity/100:.2f})'
                        color = '#3fb950' if ret > 0.02 else '#e6edf3'
                    else:
                        bg = f'rgba(248,81,73,{intensity/100:.2f})'
                        color = '#f85149' if ret < -0.02 else '#e6edf3'
                    row += (f'<td style="background:{bg};color:{color};font-family:monospace;'
                            f'font-size:10px;text-align:center;padding:4px 3px;">'
                            f'{ret*100:+.1f}%</td>')
            ann_color = '#3fb950' if annual >= 0 else '#f85149'
            row += (f'<td style="font-family:monospace;font-weight:700;font-size:11px;color:{ann_color};'
                    f'text-align:center;border-left:1px solid #30363d;padding:4px 8px;">'
                    f'{annual*100:+.1f}%</td></tr>')
            body += row

        return (
            f'<div style="margin-top:20px;">'
            f'<div style="font-size:9px;color:#8b949e;letter-spacing:3px;text-transform:uppercase;margin-bottom:10px;">'
            f'Monthly Returns &mdash; BK Allocation Strategy</div>'
            f'<div style="overflow-x:auto;">'
            f'<table style="border-collapse:collapse;width:100%;font-size:11px;color:#8b949e;">'
            f'<thead style="border-bottom:1px solid #30363d;">{hdr}</thead>'
            f'<tbody>{body}</tbody></table></div>'
            f'<div style="margin-top:8px;font-size:9px;color:#30363d;">'
            f'Monthly returns based on simplified 6-instrument backtest model. '
            f'Gross of fees &#183; Zero transaction costs assumed &#183; rf = {BACKTEST_RF * 100:.1f}%</div>'
            f'</div>'
        )

    def _build_rsr(df_in):
        """Build Relative Strength Rankings — sorted within each asset class."""
        sections_order = SECTION_ORDER
        html = (
            '<div style="margin-top:14px;">'
            '<div style="font-size:9px;font-weight:700;letter-spacing:2px;color:#8b949e;'
            'text-transform:uppercase;margin-bottom:4px;">RELATIVE STRENGTH RANKINGS — BY ASSET CLASS</div>'
            '<div style="font-size:8px;color:#8b949e;font-family:monospace;margin-bottom:12px;">Ranked by 1-month price return within each asset class</div>'
            '<div style="display:grid;grid-template-columns:repeat(auto-fill,minmax(280px,1fr));gap:12px;">'
        )
        for sec in sections_order:
            sec_df = df_in[df_in["section"]==sec].copy()
            if sec_df.empty: continue
            sec_df = sec_df.dropna(subset=["ret_1m"]).sort_values("ret_1m", ascending=False)
            if sec_df.empty: continue
            sec_label = SECTION_LABELS.get(sec, sec)
            best_ret  = sec_df["ret_1m"].max()
            worst_ret = sec_df["ret_1m"].min()
            rng       = max(abs(best_ret), abs(worst_ret), 0.001)
            rows_html = ""
            for rank, (_, r) in enumerate(sec_df.iterrows(), 1):
                v     = r["ret_1m"]; s = "+" if v>=0 else ""
                color = "#3fb950" if v>=0 else "#f85149"
                bar_w = min(100, abs(v)/rng*100)
                bar_dir = "right" if v>=0 else "left"
                medal = str(rank)
                rows_html += (
                    f'<div style="display:flex;align-items:center;gap:8px;padding:5px 0;border-bottom:1px solid #21262d;">'
                    f'<div style="width:16px;font-size:10px;text-align:center;">{medal}</div>'
                    f'<div style="flex:1;font-size:10px;color:#e6edf3;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">{r["name"]}</div>'
                    f'<div style="width:50px;text-align:right;font-family:monospace;font-size:10px;font-weight:700;color:{color};">{s}{v*100:.1f}%</div>'
                    f'</div>'
                )
            # Positive return must never be red — relabel "Worst" as "Weakest"
            # and colour amber when the whole bucket is positive.
            if worst_ret >= 0:
                worst_html = (f'<span>Weakest: <span style="color:#e3b341;">'
                              f'{worst_ret*100:+.1f}%</span> '
                              f'<span style="color:#6a7485;font-style:italic;">(all positive)</span></span>')
            else:
                worst_html = (f'<span>Worst: <span style="color:#f85149;">'
                              f'{worst_ret*100:+.1f}%</span></span>')
            html += (
                f'<div style="background:#161b22;border:1px solid #30363d;border-radius:8px;padding:12px 14px;">'
                f'<div style="font-size:9px;font-weight:700;letter-spacing:1px;color:#58a6ff;'
                f'text-transform:uppercase;margin-bottom:8px;">{sec_label}</div>'
                f'{rows_html}'
                f'<div style="display:flex;justify-content:space-between;margin-top:6px;font-size:9px;color:#8b949e;">'
                f'<span>Best: <span style="color:#3fb950;">{best_ret*100:+.1f}%</span></span>'
                f'{worst_html}'
                f'</div></div>'
            )
        html += '</div></div>'
        return html


    # PCA placeholder (replaces RSR per F1)
    _pca_placeholder = (
        '<div style="margin-top:20px;background:#161b22;border:1px solid #30363d;border-radius:10px;padding:24px;text-align:center;">'
        '<div style="font-size:14px;font-weight:700;color:#58a6ff;letter-spacing:1px;margin-bottom:8px;">'
        'Advanced Factor Analysis &mdash; Principal Component Analysis (PCA)</div>'
        '<div style="font-size:12px;color:#8b949e;line-height:1.8;max-width:600px;margin:0 auto;">'
        'PCA reveals hidden risk factors driving cross-asset moves &mdash; '
        'identifying which latent factors explain the majority of portfolio variance.<br>'
        'On the roadmap, sequenced after the Layer 1/2 data architecture work (see Research tab).</div>'
        '<div style="font-size:9px;color:#6a7485;margin-top:12px;font-family:monospace;">'
        'Factor decomposition &#183; Eigenvalue spectrum &#183; Variance explained &#183; Coming soon</div>'
        '</div>'
    )

    # ══ TAB 4: ANALYSIS — Correlation Heatmap ════════════════════════════════
    # Key-20 matrix grouped by asset class for institutional readability.
    def _build_heatmap(prices_df):
        tickers = [t for t in HEATMAP_ORDER if t in prices_df.columns]
        if len(tickers) < 4:
            return None, None
        rets    = prices_df[tickers].pct_change().dropna()
        corr_df = rets.tail(60).corr()
        return corr_df, tickers

    def _corr_cell_style(v):
        """Red/white/blue diverging scale for a correlation value."""
        if abs(v) < 0.10:
            return "#161b22", "#4a5568", ""  # near-zero cells: suppressed
        if v > 0:
            # white -> deep red
            intensity = min(int(abs(v) * 180), 180)
            bg = f"rgb({180+intensity//3},{80 - intensity//3 if intensity < 120 else 30},{80 - intensity//3 if intensity < 120 else 30})"
            text = "#ffffff" if intensity > 90 else "#1a1a1a"
        else:
            intensity = min(int(abs(v) * 180), 180)
            bg = f"rgb({80 - intensity//3 if intensity < 120 else 30},{110 - intensity//4 if intensity < 120 else 80},{180+intensity//3})"
            text = "#ffffff" if intensity > 90 else "#1a1a1a"
        return bg, text, f"{v:+.2f}"

    corr_df, hm_names = _build_heatmap(prices)

    if corr_df is not None:
        n = len(hm_names)
        cell_size = 28   # per briefing spec
        label_w   = 90
        pad_top   = 70   # space for rotated column labels
        total_w   = label_w + n * cell_size + 20
        total_h   = pad_top + n * cell_size + 20

        # Group boundary indices (where one asset class ends and next begins)
        group_bounds = []
        _cum = 0
        for _g, _sz in HEATMAP_GROUPS_ORDERED:
            _cum += _sz
            group_bounds.append((_cum, _g))
        div_indices = [b[0] for b in group_bounds[:-1]]  # exclude final boundary

        svg_parts = [
            f'<svg viewBox="0 0 {total_w} {total_h}" width="100%" '
            f'style="max-width:{total_w}px;font-family:system-ui,sans-serif;">'
        ]

        # Column labels — rotated 45°
        for j, tk in enumerate(hm_names):
            x = label_w + j * cell_size + cell_size / 2
            label = HEATMAP_DISPLAY_NAMES.get(tk, tk)
            svg_parts.append(
                f'<text x="{x}" y="{pad_top - 6}" text-anchor="end" '
                f'transform="rotate(-45,{x},{pad_top-6})" '
                f'font-size="10" font-weight="600" fill="#c8cfe0">{label}</text>'
            )

        # Row labels + cells
        for i, row_tk in enumerate(hm_names):
            y_top = pad_top + i * cell_size
            row_label = HEATMAP_DISPLAY_NAMES.get(row_tk, row_tk)
            svg_parts.append(
                f'<text x="{label_w - 8}" y="{y_top + cell_size/2 + 3}" '
                f'text-anchor="end" font-size="10" font-weight="600" fill="#c8cfe0">'
                f'{row_label}</text>'
            )
            for j, col_tk in enumerate(hm_names):
                v = corr_df.loc[row_tk, col_tk]
                x = label_w + j * cell_size
                y = y_top
                if i == j:
                    # Diagonal: dark grey, no value shown
                    svg_parts.append(
                        f'<rect x="{x}" y="{y}" width="{cell_size}" height="{cell_size}" '
                        f'fill="#21262d" rx="1"/>'
                    )
                    continue
                bg, tc, disp = _corr_cell_style(float(v))
                svg_parts.append(
                    f'<rect x="{x}" y="{y}" width="{cell_size}" height="{cell_size}" '
                    f'fill="{bg}" rx="1">'
                    f'<title>{HEATMAP_DISPLAY_NAMES.get(row_tk, row_tk)} vs '
                    f'{HEATMAP_DISPLAY_NAMES.get(col_tk, col_tk)}: {v:+.2f}</title></rect>'
                )
                if disp:
                    svg_parts.append(
                        f'<text x="{x + cell_size/2}" y="{y + cell_size/2 + 3}" '
                        f'text-anchor="middle" font-size="9" fill="{tc}" '
                        f'style="pointer-events:none;">{disp}</text>'
                    )

        # Asset-class group dividers (2px white lines between groups)
        for idx in div_indices:
            xd = label_w + idx * cell_size
            yd = pad_top + idx * cell_size
            # vertical divider
            svg_parts.append(
                f'<line x1="{xd}" y1="{pad_top}" x2="{xd}" '
                f'y2="{pad_top + n*cell_size}" stroke="#e6edf3" stroke-width="2"/>'
            )
            # horizontal divider
            svg_parts.append(
                f'<line x1="{label_w}" y1="{yd}" x2="{label_w + n*cell_size}" '
                f'y2="{yd}" stroke="#e6edf3" stroke-width="2"/>'
            )

        # Group labels along top
        _acc = 0
        for g_name, g_size in HEATMAP_GROUPS_ORDERED:
            x_mid = label_w + (_acc + g_size/2) * cell_size
            svg_parts.append(
                f'<text x="{x_mid}" y="14" text-anchor="middle" font-size="10" '
                f'font-weight="700" fill="#58a6ff" letter-spacing="1">{g_name}</text>'
            )
            _acc += g_size

        svg_parts.append('</svg>')
        heatmap_svg = "".join(svg_parts)

        as_of_date = now.strftime("%d %b %Y")
        legend_svg = (
            f'<div style="display:flex;align-items:center;gap:12px;margin-top:12px;flex-wrap:wrap;">'
            f'<span style="font-size:10px;color:#8b949e;font-family:monospace;">-1.0</span>'
            f'<div style="width:220px;height:12px;border-radius:4px;'
            f'background:linear-gradient(to right,rgb(30,80,210),#161b22 45%,#161b22 55%,rgb(210,80,30));">'
            f'</div>'
            f'<span style="font-size:10px;color:#8b949e;font-family:monospace;">+1.0</span>'
            f'<span style="font-size:10px;color:#8b949e;margin-left:16px;">'
            f'60-day rolling correlation &#183; as of {as_of_date}'
            f'</span>'
            f'</div>'
        )

        # Top correlations (most correlated pairs, excluding diagonal)
        pairs = []
        for i in range(n):
            for j in range(i+1, n):
                v = float(corr_df.iloc[i, j])
                pairs.append((v,
                              HEATMAP_DISPLAY_NAMES.get(hm_names[i], hm_names[i]),
                              HEATMAP_DISPLAY_NAMES.get(hm_names[j], hm_names[j])))
        pairs.sort(key=lambda x: abs(x[0]), reverse=True)

        top_pairs_html = ""
        for v, a, b in pairs[:8]:
            color = "#f85149" if v > 0 else "#58a6ff"
            sign  = "+" if v > 0 else ""
            top_pairs_html += (
                f'<div style="display:flex;justify-content:space-between;align-items:center;'
                f'padding:5px 0;border-bottom:1px solid #21262d;">'
                f'<div style="font-size:11px;color:#e6edf3;">{a} <span style="color:#8b949e;">vs</span> {b}</div>'
                f'<div style="font-family:monospace;font-size:12px;font-weight:700;color:{color};">{sign}{v:.2f}</div>'
                f'</div>'
            )

        low_pairs_html = ""
        for v, a, b in sorted(pairs, key=lambda x: abs(x[0]))[:8]:
            color = "#f85149" if v > 0 else "#58a6ff"
            sign  = "+" if v > 0 else ""
            low_pairs_html += (
                f'<div style="display:flex;justify-content:space-between;align-items:center;'
                f'padding:5px 0;border-bottom:1px solid #21262d;">'
                f'<div style="font-size:11px;color:#e6edf3;">{a} <span style="color:#8b949e;">vs</span> {b}</div>'
                f'<div style="font-family:monospace;font-size:12px;font-weight:700;color:{color};">{sign}{v:.2f}</div>'
                f'</div>'
            )

        analysis_tab = (
            # Summary stats
            f'<div style="display:grid;grid-template-columns:1fr 1fr 1fr;gap:14px;margin-bottom:14px;">'
            f'<div class="fc"><div class="lbl">CORRELATION WINDOW</div>'
            f'<div style="font-size:22px;font-weight:700;color:#e6edf3;font-family:monospace;">60D</div>'
            f'<div style="font-size:9px;color:#8b949e;margin-top:4px;">Rolling daily returns</div></div>'
            f'<div class="fc"><div class="lbl">INSTRUMENTS</div>'
            f'<div style="font-size:22px;font-weight:700;color:#e6edf3;font-family:monospace;">{n}</div>'
            f'<div style="font-size:9px;color:#8b949e;margin-top:4px;">Key representatives</div></div>'
            f'<div class="fc"><div class="lbl">AVG CORRELATION</div>'
            f'<div style="font-size:22px;font-weight:700;'
            f'color:{"#f85149" if corr_df.values[corr_df.values < 1].mean() > 0.5 else "#e3b341" if corr_df.values[corr_df.values < 1].mean() > 0.3 else "#3fb950"};font-family:monospace;">'
            f'{corr_df.values[corr_df.values < 1].mean():.2f}</div>'
            f'<div style="font-size:9px;color:#8b949e;margin-top:4px;">Ex-diagonal (high = contagion risk)</div></div>'
            f'</div>'
            # Heatmap
            f'<div class="fc" style="margin-bottom:14px;overflow-x:auto;">'
            f'<div class="lbl" style="margin-bottom:12px;">CROSS-ASSET CORRELATION MATRIX — 60D</div>'
            f'{heatmap_svg}'
            f'<div style="margin-top:6px;">{legend_svg}</div>'
            f'</div>'
            # Top / bottom correlated pairs + legend
            f'<div style="display:grid;grid-template-columns:1fr 1fr 1fr;gap:14px;">'
            f'<div class="fc"><div class="lbl" style="margin-bottom:10px;">STRONGEST CORRELATIONS</div>'
            f'{top_pairs_html}</div>'
            f'<div class="fc"><div class="lbl" style="margin-bottom:10px;">LEAST CORRELATED</div>'
            f'{low_pairs_html}</div>'
            f'<div class="fc"><div class="lbl" style="margin-bottom:10px;">HOW TO READ</div>'
            f'<div style="font-size:11px;color:#8b949e;line-height:1.9;">'
            f'<span style="color:#f85149;">&#9632;</span> Red = move together (+1.0)<br>'
            f'<span style="color:#aaa;">&#9632;</span> White = no relationship (0.0)<br>'
            f'<span style="color:#58a6ff;">&#9632;</span> Blue = move opposite (&#8722;1.0)<br><br>'
            f'High average correlation = contagion risk<br>'
            f'Diversification works when colours are mixed<br>'
            f'60-day window captures current market regime'
            f'</div></div></div>'
            f'<div style="margin-top:10px;font-size:9px;color:#8b949e;font-family:monospace;">'
            f'Correlation = 60-day rolling Pearson correlation of daily returns &#183; '
            f'Key {len(hm_names)} instruments selected as representatives of each asset class</div>'
        ) + _pca_placeholder
    else:
        analysis_tab = '<div style="padding:40px;text-align:center;color:#8b949e;">Insufficient data for correlation analysis.</div>' + _pca_placeholder



    # ══ TAB 5: REGIME — INSTITUTIONAL MULTI-MODEL FRAMEWORK ═════════════════
    #
    # Layout (top → bottom):
    #   1. HERO CARD — headline regime (SM) + days-in-regime counter
    #   2. MODEL CONVICTION ROW — agreement badge + HMM probability bars
    #      + consensus regime (transition risk not displayed)
    #   3. DRIVERS — vol percentile + drawdown percentile (unchanged)
    #   4. TIMELINE — 2-year colour strip (unchanged)
    #   5. STATS + EPISODES — regime distribution + crisis history (unchanged)
    #   6. METHODOLOGY FOOTER — explains all 3 tiers + consensus logic
    #
    if regime_data:
        reg      = regime_data.get("regime","Calm")
        streak   = regime_data.get("days_in_regime", 0)
        stats    = regime_data.get("stats", {})
        drivers  = regime_data.get("drivers", {})
        timeline = regime_data.get("timeline", [])
        episodes = regime_data.get("episodes", [])

        # ── Multi-model data ─────────────────────────────────────────────────
        hmm_probs       = regime_data.get("hmm_probs")          # dict or None
        hmm_regime      = regime_data.get("hmm_regime")          # str or None
        gmm_regime      = regime_data.get("gmm_regime")          # str or None
        consensus       = regime_data.get("consensus", reg)
        model_agreement = regime_data.get("model_agreement", 1)
        models_avail    = regime_data.get("models_available", 1)
        stress_contributors = regime_data.get("stress_contributors", [])
        _stress_rank = regime_data.get("stress_ranking") or {}
        _stress_cut  = stress_cut_text(_stress_rank, top_n=len(stress_contributors) or 7)
        _stress_since = _stress_rank.get("hist_start")
        try:
            _stress_since = pd.Timestamp(_stress_since).strftime("%d %b %Y") if _stress_since else None
        except Exception:
            pass
        _stress_excl = _stress_rank.get("excluded")
        if _stress_excl is None:
            _stress_excl_txt = ""
        elif _stress_excl:
            _stress_excl_txt = "Excluded: " + "; ".join(f'{e["ticker"]} ({e["reason"]})' for e in _stress_excl) + "."
        else:
            _stress_excl_txt = ("Excluded: none. A name is excluded only where a data defect "
                                "(date and size of the bad print) is shown in the cached prices.")

        # Pre-build stress contributor rows
        _stress_rows = ""
        for _sc in stress_contributors:
            _pct   = _sc["stress"]
            _sc_c  = "#f85149" if _pct >= 90 else "#e3b341" if _pct >= 70 else "#3fb950"
            _drv   = _sc["driver"]
            _drv_v = f'{_sc["cur_vol"]:.1f}% ann vol' if _drv == "VOL" else f'{_sc["cur_dd"]:.1f}% from peak'
            _stress_rows += (
                f'<tr style="border-bottom:1px solid #21262d;">'
                f'<td style="padding:5px 10px;font-weight:700;font-family:monospace;color:#e6edf3;">{_sc["ticker"]}</td>'
                f'<td style="padding:5px 10px;color:#8b949e;font-size:10px;">{stress_class_label(_sc["section"])}</td>'
                f'<td style="padding:5px 10px;">'
                f'<span style="font-size:9px;font-weight:700;letter-spacing:1px;color:{_sc_c};">{_drv}</span>'
                f'<span style="font-size:9px;color:#8b949e;margin-left:5px;">{_drv_v}</span>'
                f'</td>'
                f'<td style="padding:5px 10px;text-align:right;">'
                f'<span style="color:{_sc_c};font-weight:700;font-family:monospace;">{fmt_stress_pct(_pct)}</span>'
                f'</td>'
                f'<td style="padding:5px 14px;width:80px;">'
                f'<div style="background:#21262d;border-radius:3px;height:5px;">'
                f'<div style="width:{min(100,_pct):.0f}%;background:{_sc_c};height:5px;border-radius:3px;"></div>'
                f'</div></td>'
                f'</tr>'
            )

        # Display-only rename: internal key "Calm" shown as "Moderate"
        _disp = {"Calm": "Moderate"}
        reg_display  = _disp.get(reg, reg)
        cons_display = _disp.get(consensus, consensus)
        hmm_display  = _disp.get(hmm_regime, hmm_regime) if hmm_regime else None
        gmm_display  = _disp.get(gmm_regime, gmm_regime) if gmm_regime else None

        rc_ = {"Crisis":"#f85149","Stressed":"#e3b341","Calm":"#3fb950"}.get(reg,"#8b949e")
        rb_ = {"Crisis":"#2d0f0e","Stressed":"#2d2106","Calm":"#0d2318"}.get(reg,"#161b22")
        _rc_cons = {"Crisis":"#f85149","Stressed":"#e3b341","Calm":"#3fb950"}.get(consensus,"#8b949e")

        # ── Regime timeline SVG ───────────────────────────────────────────────
        if timeline:
            tl_w = 900; tl_h = 60; bar_w = max(1, tl_w // len(timeline))
            tl_parts = [f'<svg viewBox="0 0 {tl_w} {tl_h}" width="100%" style="max-width:{tl_w}px;display:block;">']
            for i, pt in enumerate(timeline):
                x = i * bar_w
                tl_parts.append(f'<rect x="{x}" y="0" width="{bar_w+1}" height="{tl_h}" fill="{pt["color"]}" opacity="0.85"/>')
            prev_month = ""; label_count = 0
            for i, pt in enumerate(timeline):
                month = pt["date"][:7]
                if month != prev_month:
                    prev_month = month
                    label_count += 1
                    if label_count % 2 == 1:
                        x = i * bar_w
                        tl_parts.append(f'<text x="{x+2}" y="{tl_h-4}" font-size="8" fill="#e6edf3" opacity="0.7">{month}</text>')
            tl_parts.append('</svg>')
            timeline_svg = "".join(tl_parts)
        else:
            timeline_svg = "<div style='color:#8b949e;'>Insufficient history for timeline.</div>"

        # ── Stats table ───────────────────────────────────────────────────────
        stats_rows = ""
        for rkey, rname, rcolor in [("Calm","Moderate","#3fb950"),("Stressed","Stressed","#e3b341"),("Crisis","Crisis","#f85149")]:
            rs = stats.get(rkey, {})
            stats_rows += (
                f'<tr><td style="padding:8px 12px;color:{rcolor};font-weight:700;font-family:monospace;">{rname}</td>'
                f'<td class="num gr">{rs.get("days",0):,}</td>'
                f'<td class="num gr">{rs.get("pct",0):.1f}%</td>'
                f'<td class="num gr">{rs.get("spells",0):,}</td>'
                f'<td class="num gr">{rs.get("avg_duration",0):.1f}</td>'
                f'<td class="num gr">{rs.get("median_duration",0):.0f}</td></tr>'
            )

        # ── Episodes table ────────────────────────────────────────────────────
        ep_rows = ""
        for ep in reversed(episodes):
            _range_txt = ep.get("range") or f"{ep['start']} &rarr; {ep['end']}"
            ep_rows += (
                f'<tr><td style="padding:7px 12px;color:#e6edf3;font-size:11px;" colspan="2">{_range_txt}</td>'
                f'<td class="num gr" style="font-size:11px;">{ep.get("sessions", 0):,}</td>'
                f'<td class="num nr" style="font-size:11px;">{ep["depth"]:.1f}%</td></tr>'
            )

        # Statistics header: calendar span from the first to the last labelled session.
        def _fmt_d(x):
            try:
                return pd.Timestamp(x).strftime("%d %b %Y").lstrip("0")
            except Exception:
                return ""
        _first_lbl = regime_data.get("first_label_date")
        _last_lbl  = regime_data.get("last_label_date")
        if _first_lbl and _last_lbl:
            _span_y = (pd.Timestamp(_last_lbl) - pd.Timestamp(_first_lbl)).days / 365.25
            _years_label = f"{_fmt_d(_first_lbl).upper()} TO {_fmt_d(_last_lbl).upper()} ({_span_y:.1f} YEARS)"
        else:
            _years_label = "HISTORY"
        _wh = regime_data.get("world_history", {}) or {}
        _since_txt = _fmt_d(regime_data.get("regime_since")) if regime_data.get("regime_since") else ""
        _th = regime_data.get("thresholds") or {}
        _tl_txt = (f'{_fmt_d(timeline[0]["date"])} to {_fmt_d(timeline[-1]["date"])}' if timeline else "")
        if _wh.get("factor"):
            _hist_note = (f'First labelled session {_fmt_d(_first_lbl)}. ACWI closes from {_fmt_d(_wh.get("first_close"))}: '
                          f'deep history to {_fmt_d(_wh.get("cache_start"))} scaled by {_wh["factor"]:.4f} '
                          f'(median price ratio over the first {_wh.get("n_overlap", 0)} overlapping sessions), cache after.')
        else:
            _hist_note = (f'First labelled session {_fmt_d(_first_lbl)}. ACWI closes from {_fmt_d(_wh.get("first_close"))} (cache only).'
                          if _first_lbl else "")
        if _th:
            _vol_th_html = (f'<div style="font-size:9px;color:#8b949e;margin-top:6px;font-family:monospace;">'
                            f'Stressed &ge; P70 {_th["vol_p70"]*100:.1f}% &nbsp;&#183;&nbsp; Crisis &ge; P90 {_th["vol_p90"]*100:.1f}% '
                            f'&nbsp;&#183;&nbsp; now {_th["vol"]*100:.2f}% &rarr; {_disp.get(_th["vol_test"], _th["vol_test"])}</div>')
            _dd_th_html = (f'<div style="font-size:9px;color:#8b949e;margin-top:6px;font-family:monospace;">'
                           f'Stressed &le; P30 {_th["dd_p30"]*100:.1f}% &nbsp;&#183;&nbsp; Crisis &le; P10 {_th["dd_p10"]*100:.1f}% '
                           f'&nbsp;&#183;&nbsp; now {_th["dd"]*100:.2f}% &rarr; {_disp.get(_th["dd_test"], _th["dd_test"])}</div>')
            _th_note = ('<div style="font-size:8px;color:#6a7485;margin-top:2px;">Thresholds: expanding quantiles '
                        'of ACWI session history through the previous session.</div>')
        else:
            _vol_th_html = _dd_th_html = _th_note = ""

        vol_pct_color = "#f85149" if drivers.get("vol_pct",0)>90 else "#e3b341" if drivers.get("vol_pct",0)>70 else "#3fb950"
        _vol_rag_lbl  = "RED" if drivers.get("vol_pct",0)>90 else "AMBER" if drivers.get("vol_pct",0)>70 else "GREEN"
        _dd_now = drivers.get("dd_now", 0)
        dd_pct_color  = "#8b949e" if abs(_dd_now) < 1.0 else "#f85149" if drivers.get("dd_pct",0)<20 else "#e3b341"

        # ── MODEL AGREEMENT BADGE ─────────────────────────────────────────────
        # Colour: green=all agree, amber=partial, red=disagreement
        _agree_color = "#3fb950" if model_agreement == models_avail else "#e3b341" if model_agreement >= 2 else "#f85149"
        _agree_label = f"{model_agreement}/{models_avail}"

        # ── HMM PROBABILITY BARS ─────────────────────────────────────────────
        # Shows the posterior probability distribution across all 3 states.
        # High entropy (flat bars) = regime uncertainty = reduce sizing.
        # Sharp spike on one state = high conviction = position with confidence.
        if hmm_probs:
            _pc = hmm_probs.get("p_calm", 0) * 100
            _ps = hmm_probs.get("p_stressed", 0) * 100
            _px = hmm_probs.get("p_crisis", 0) * 100
            _entropy = hmm_probs.get("entropy", 0)
            # Entropy: 0 = perfect certainty, ln(3)≈1.10 = maximum uncertainty
            _ent_pct = min(100, _entropy / 1.10 * 100)
            _ent_color = "#f85149" if _ent_pct > 70 else "#e3b341" if _ent_pct > 40 else "#3fb950"
            hmm_bars_html = (
                f'<div style="margin-top:6px;">'
                # Moderate (Calm) bar
                f'<div style="display:flex;align-items:center;gap:8px;margin-bottom:4px;">'
                f'<div style="width:65px;font-size:9px;color:#3fb950;font-family:monospace;">Moderate</div>'
                f'<div style="flex:1;background:#21262d;border-radius:3px;height:10px;">'
                f'<div style="width:{_pc:.0f}%;background:#3fb950;height:10px;border-radius:3px;transition:width 0.3s;"></div></div>'
                f'<div style="width:36px;text-align:right;font-size:10px;font-family:monospace;color:#3fb950;">{_pc:.0f}%</div></div>'
                # Stressed bar
                f'<div style="display:flex;align-items:center;gap:8px;margin-bottom:4px;">'
                f'<div style="width:65px;font-size:9px;color:#e3b341;font-family:monospace;">Stressed</div>'
                f'<div style="flex:1;background:#21262d;border-radius:3px;height:10px;">'
                f'<div style="width:{_ps:.0f}%;background:#e3b341;height:10px;border-radius:3px;transition:width 0.3s;"></div></div>'
                f'<div style="width:36px;text-align:right;font-size:10px;font-family:monospace;color:#e3b341;">{_ps:.0f}%</div></div>'
                # Crisis bar
                f'<div style="display:flex;align-items:center;gap:8px;margin-bottom:6px;">'
                f'<div style="width:65px;font-size:9px;color:#f85149;font-family:monospace;">Crisis</div>'
                f'<div style="flex:1;background:#21262d;border-radius:3px;height:10px;">'
                f'<div style="width:{_px:.0f}%;background:#f85149;height:10px;border-radius:3px;transition:width 0.3s;"></div></div>'
                f'<div style="width:36px;text-align:right;font-size:10px;font-family:monospace;color:#f85149;">{_px:.0f}%</div></div>'
                # Entropy indicator
                f'<div style="display:flex;align-items:center;gap:8px;margin-top:4px;padding-top:6px;border-top:1px solid #21262d;">'
                f'<div style="width:65px;font-size:8px;color:#8b949e;font-family:monospace;">Entropy</div>'
                f'<div style="flex:1;background:#21262d;border-radius:3px;height:6px;">'
                f'<div style="width:{_ent_pct:.0f}%;background:{_ent_color};height:6px;border-radius:3px;"></div></div>'
                f'<div style="width:36px;text-align:right;font-size:9px;font-family:monospace;color:{_ent_color};">{round(_entropy, 2) + 0.0:.2f}</div></div>'
                f'<div style="font-size:8px;color:#6a7485;margin-top:2px;">Low entropy = high conviction &nbsp;&#183;&nbsp; High entropy = regime uncertainty</div>'
                f'</div>'
            )
        else:
            hmm_bars_html = (
                f'<div style="padding:12px 0;font-size:10px;color:#8b949e;font-style:italic;">'
                f'HMM probabilities unavailable &mdash; install <code style="background:#21262d;padding:2px 5px;border-radius:3px;">pip install hmmlearn</code> for conviction bars</div>'
            )

        # Transition risk (compute_regime "transition_risk") is not displayed:
        # retired until a lead-time test exists.

        # ── PER-MODEL CALL TABLE ─────────────────────────────────────────────
        # Shows what each model is saying independently — transparency for the PM.
        _model_rows = ""
        _sm_c = {"Crisis":"#f85149","Stressed":"#e3b341","Calm":"#3fb950"}.get(reg,"#8b949e")
        _model_rows += (
            f'<tr><td style="padding:5px 10px;font-size:10px;color:#e6edf3;">State Machine</td>'
            f'<td style="padding:5px 10px;font-size:10px;color:{_sm_c};font-weight:700;font-family:monospace;">{reg_display}</td>'
            f'<td style="padding:5px 10px;font-size:9px;color:#8b949e;">Deterministic &middot; governance headline</td></tr>'
        )
        if hmm_regime:
            _hc = {"Crisis":"#f85149","Stressed":"#e3b341","Calm":"#3fb950"}.get(hmm_regime,"#8b949e")
            _model_rows += (
                f'<tr><td style="padding:5px 10px;font-size:10px;color:#e6edf3;">Hidden Markov</td>'
                f'<td style="padding:5px 10px;font-size:10px;color:{_hc};font-weight:700;font-family:monospace;">{hmm_display}</td>'
                f'<td style="padding:5px 10px;font-size:9px;color:#8b949e;">Probabilistic &middot; conviction signal</td></tr>'
            )
        else:
            _model_rows += (
                f'<tr><td style="padding:5px 10px;font-size:10px;color:#8b949e;">Hidden Markov</td>'
                f'<td style="padding:5px 10px;font-size:10px;color:#8b949e;font-family:monospace;">&mdash;</td>'
                f'<td style="padding:5px 10px;font-size:9px;color:#6a7485;">Not available (install hmmlearn)</td></tr>'
            )
        if gmm_regime:
            _gc = {"Crisis":"#f85149","Stressed":"#e3b341","Calm":"#3fb950"}.get(gmm_regime,"#8b949e")
            _model_rows += (
                f'<tr><td style="padding:5px 10px;font-size:10px;color:#e6edf3;">Gaussian Mixture</td>'
                f'<td style="padding:5px 10px;font-size:10px;color:{_gc};font-weight:700;font-family:monospace;">{gmm_display}</td>'
                f'<td style="padding:5px 10px;font-size:9px;color:#8b949e;">Cross-validation &middot; cluster-based</td></tr>'
            )
        else:
            _model_rows += (
                f'<tr><td style="padding:5px 10px;font-size:10px;color:#8b949e;">Gaussian Mixture</td>'
                f'<td style="padding:5px 10px;font-size:10px;color:#8b949e;font-family:monospace;">&mdash;</td>'
                f'<td style="padding:5px 10px;font-size:9px;color:#6a7485;">Not available (install sklearn)</td></tr>'
            )

        regime_tab = (
            # ── 1. HERO CARD — headline regime + streak ───────────────────────
            f'<div style="background:{rb_};border:2px solid {rc_};border-radius:12px;padding:24px 28px;margin-bottom:14px;display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:16px;">'
            f'<div>'
            f'<div style="font-size:9px;color:{rc_};letter-spacing:3px;font-family:monospace;margin-bottom:8px;">CURRENT MARKET REGIME</div>'
            f'<div style="font-size:42px;font-weight:700;color:{rc_};font-family:monospace;letter-spacing:2px;">{reg_display.upper()}</div>'
            f'</div>'
            f'<div style="text-align:center;">'
            f'<div style="font-size:9px;color:#8b949e;letter-spacing:2px;margin-bottom:6px;">DAYS IN REGIME</div>'
            f'<div style="font-size:48px;font-weight:700;color:{rc_};font-family:monospace;">{streak}</div>'
            f'<div style="font-size:9px;color:#8b949e;margin-top:4px;">consecutive NYSE sessions{(" since " + _since_txt) if _since_txt else ""}</div>'
            f'</div></div>'

            # ── 2. MODEL CONVICTION ROW ───────────────────────────────────────
            # This is the institutional value-add: multi-model conviction at a glance.
            # Left: agreement badge + per-model calls.
            # Centre: HMM posterior probability bars (conviction gauge).
            # Right: consensus regime (transition risk not displayed).
            f'<div style="display:grid;grid-template-columns:1fr 1fr 1fr;gap:14px;margin-bottom:14px;">'

            # ── Left panel: Model Agreement + Per-Model Table ─────────────────
            f'<div class="fc">'
            f'<div class="lbl">MODEL AGREEMENT</div>'
            f'<div style="display:flex;align-items:center;gap:14px;margin:10px 0;">'
            f'<div style="font-size:36px;font-weight:700;color:{_agree_color};font-family:monospace;">{_agree_label}</div>'
            f'<div style="font-size:11px;color:#8b949e;line-height:1.5;">models on the consensus call</div>'
            f'</div>'
            f'<div style="font-size:9px;color:#8b949e;line-height:1.6;margin-bottom:10px;border-top:1px solid #21262d;padding-top:8px;">'
            f'Three independent models vote on the current regime. '
            f'<strong style="color:#c8cfe0;">State Machine</strong> is deterministic (vol + drawdown thresholds &mdash; the headline call). '
            f'<strong style="color:#c8cfe0;">HMM</strong> and <strong style="color:#c8cfe0;">GMM</strong> are statistical; '
            f'they cross-validate the deterministic call. '
            f'Full agreement = high conviction. '
            f'When models diverge, the most severe call wins (conservative by design) &mdash; '
            f'treat the divergence itself as a signal worth examining. '
            f'<a href="#regime-methodology" style="color:#58a6ff;text-decoration:none;">Methodology &darr;</a>'
            f'</div>'
            f'<table style="width:100%;border-collapse:collapse;font-size:11px;">'
            f'<thead><tr>'
            f'<th style="text-align:left;padding:4px 10px;font-size:8px;color:#8b949e;border-bottom:1px solid #30363d;">Model</th>'
            f'<th style="text-align:left;padding:4px 10px;font-size:8px;color:#8b949e;border-bottom:1px solid #30363d;">Call</th>'
            f'<th style="text-align:left;padding:4px 10px;font-size:8px;color:#8b949e;border-bottom:1px solid #30363d;">Role</th>'
            f'</tr></thead><tbody>{_model_rows}</tbody></table>'
            f'</div>'

            # ── Centre panel: HMM Probability Bars ────────────────────────────
            # These posteriors are the "conviction gauge" — institutional PMs use
            # this to calibrate position sizing. A 90% p_stressed is very different
            # from a 55% p_stressed even though both map to "Stressed".
            f'<div class="fc">'
            f'<div class="lbl">HMM REGIME PROBABILITIES</div>'
            f'{hmm_bars_html}'
            f'</div>'

            # ── Right panel: Consensus ────────────────────────────────────────
            f'<div class="fc">'
            f'<div class="lbl">MODEL CONSENSUS</div>'
            # Consensus regime box
            f'<div style="background:#161b22;border:1px solid {_rc_cons};border-radius:8px;padding:12px 14px;margin-top:8px;">'
            f'<div style="display:flex;align-items:center;gap:8px;">'
            f'<div style="font-size:9px;color:#8b949e;letter-spacing:2px;font-family:monospace;">CONSENSUS</div>'
            f'<div style="font-size:14px;font-weight:700;color:{_rc_cons};font-family:monospace;">{cons_display.upper()}</div></div>'
            f'<div style="font-size:9px;color:#8b949e;margin-top:4px;">Union-of-risk: most severe model call wins</div>'
            f'</div>'
            f'</div>'

            f'</div>'  # close 3-column grid

            # ── 3. DRIVERS ────────────────────────────────────────────────────
            f'<div style="display:grid;grid-template-columns:1fr 1fr;gap:14px;margin-bottom:14px;">'
            f'<div class="fc">'
            f'<div class="lbl">VOL DRIVER — WORLD (ACWI)</div>'
            f'<div style="display:flex;align-items:baseline;gap:10px;margin:8px 0;">'
            f'<div style="font-size:28px;font-weight:700;color:{vol_pct_color};font-family:monospace;">{drivers.get("vol_now",0):.1f}%</div>'
            f'<div style="font-size:12px;color:#8b949e;">annualised vol</div></div>'
            f'<div style="font-size:11px;color:#e6edf3;">At <span style="color:{vol_pct_color};font-weight:700;">{drivers.get("vol_pct",0):.0f}{_ordinal_suffix(drivers.get("vol_pct",0))} percentile</span> of history'
            f' &nbsp;<span style="font-size:9px;font-weight:700;letter-spacing:1px;color:{vol_pct_color};">{_vol_rag_lbl}</span></div>'
            f'<div style="background:#21262d;border-radius:4px;height:8px;margin-top:10px;">'
            f'<div style="width:{min(100,drivers.get("vol_pct",0)):.0f}%;background:{vol_pct_color};height:8px;border-radius:4px;"></div></div>'
            f'{_vol_th_html}{_th_note}'
            f'</div>'
            f'<div class="fc">'
            f'<div class="lbl">DRAWDOWN DRIVER — WORLD (ACWI)</div>'
            f'<div style="display:flex;align-items:baseline;gap:10px;margin:8px 0;">'
            f'<div style="font-size:28px;font-weight:700;color:{dd_pct_color};font-family:monospace;">{drivers.get("dd_now",0):.1f}%</div>'
            f'<div style="font-size:12px;color:#8b949e;">from 252-session high</div></div>'
            f'<div style="font-size:11px;color:#e6edf3;"><span style="color:{dd_pct_color};font-weight:700;">{drivers.get("dd_pct",0):.0f}%</span> of history had smaller drawdowns</div>'
            f'<div style="background:#21262d;border-radius:4px;height:8px;margin-top:10px;">'
            f'<div style="width:{min(100, max(0, abs(_dd_now) * 5)):.0f}%;background:{dd_pct_color};height:8px;border-radius:4px;"></div></div>'
            f'{_dd_th_html}{_th_note}'
            + (f'<div style="font-size:9px;color:#8b949e;margin-top:6px;font-style:italic;">'
               f'Regime triggered by vol signal ({drivers.get("vol_pct",0):.0f}{_ordinal_suffix(drivers.get("vol_pct",0))} pct) &mdash; market near 1Y peak</div>'
               if abs(_dd_now) < 1.0 else '')
            + f'</div></div>'

            # ── 3b. TOP STRESS CONTRIBUTORS ───────────────────────────────────
            + (f'<div class="fc" style="margin-bottom:14px;">'
               f'<div class="lbl" style="margin-bottom:8px;">TOP STRESS CONTRIBUTORS — VOL &amp; DRAWDOWN (per-instrument, self-relative)</div>'
               f'<div style="font-size:9px;color:#8b949e;margin-bottom:8px;">'
               f'Stress percentile = the higher of two whole-sample percentiles of each instrument&rsquo;s own history'
               f'{(" (from " + _stress_since + ", or its first price date if later)") if _stress_since else ""}: 20-row annualised vol (higher = more stressed) '
               f'and drawdown from the 252-row peak (deeper = more stressed), on the daily calendar price panel '
               f'(weekend and holiday rows carried forward). The regime state machine uses ACWI alone, on NYSE '
               f'sessions; this ranking is not one of its inputs.'
               f'{("<br>" + _stress_cut + ".") if _stress_cut else ""}'
               f'</div>'
               f'<table style="width:100%;border-collapse:collapse;font-size:11px;">'
               f'<thead><tr style="border-bottom:1px solid #30363d;">'
               f'<th style="text-align:left;padding:4px 10px;font-size:8px;color:#8b949e;">Ticker</th>'
               f'<th style="text-align:left;padding:4px 10px;font-size:8px;color:#8b949e;">Class</th>'
               f'<th style="text-align:left;padding:4px 10px;font-size:8px;color:#8b949e;">Driver</th>'
               f'<th style="text-align:right;padding:4px 10px;font-size:8px;color:#8b949e;">Stress percentile</th>'
               f'<th style="padding:4px 14px;font-size:8px;color:#8b949e;"></th>'
               f'</tr></thead>'
               f'<tbody>{_stress_rows if _stress_rows else "<tr><td colspan=5 style=padding:8px;color:#8b949e;>Insufficient history for ranking</td></tr>"}</tbody>'
               f'</table>'
               + (f'<div style="font-size:9px;color:#8b949e;margin-top:6px;">{_stress_excl_txt}</div>' if _stress_excl_txt else '')
               + f'</div>'
               if stress_contributors else '')

            # ── 4. TIMELINE ───────────────────────────────────────────────────
            + f'<div class="fc" style="margin-bottom:14px;">'
            f'<div class="lbl" style="margin-bottom:10px;">REGIME TIMELINE — LAST {len(timeline)} SESSIONS{(" (" + _tl_txt + ")") if _tl_txt else ""}</div>'
            f'<div style="display:flex;gap:16px;margin-bottom:8px;">'
            f'<span style="font-size:10px;color:#3fb950;">&#9632; MODERATE</span>'
            f'<span style="font-size:10px;color:#e3b341;">&#9632; STRESSED</span>'
            f'<span style="font-size:10px;color:#f85149;">&#9632; CRISIS</span>'
            f'</div>'
            f'{timeline_svg}</div>'

            # ── 5. STATS + EPISODES ───────────────────────────────────────────
            f'<div style="display:grid;grid-template-columns:1fr 1fr;gap:14px;">'
            f'<div class="fc">'
            f'<div class="lbl" style="margin-bottom:10px;">REGIME STATISTICS — {_years_label}</div>'
            f'<table style="width:100%;border-collapse:collapse;font-size:12px;">'
            f'<thead><tr><th style="text-align:left;padding:6px 12px;font-size:9px;color:#8b949e;border-bottom:1px solid #30363d;">Regime</th>'
            f'<th style="text-align:right;padding:6px 12px;font-size:9px;color:#8b949e;border-bottom:1px solid #30363d;">Sessions</th>'
            f'<th style="text-align:right;padding:6px 12px;font-size:9px;color:#8b949e;border-bottom:1px solid #30363d;">% Time</th>'
            f'<th style="text-align:right;padding:6px 12px;font-size:9px;color:#8b949e;border-bottom:1px solid #30363d;">Spells</th>'
            f'<th style="text-align:right;padding:6px 12px;font-size:9px;color:#8b949e;border-bottom:1px solid #30363d;">Mean length</th>'
            f'<th style="text-align:right;padding:6px 12px;font-size:9px;color:#8b949e;border-bottom:1px solid #30363d;">Median length</th>'
            f'</tr></thead><tbody>{stats_rows}</tbody></table>'
            f'<div style="font-size:8px;color:#6a7485;margin-top:6px;">Lengths in NYSE sessions. {_hist_note}</div></div>'
            f'<div class="fc">'
            f'<div class="lbl" style="margin-bottom:10px;">CRISIS EPISODES — WORLD DRAWDOWN &lt; &#8722;15%</div>'
            f'<table style="width:100%;border-collapse:collapse;font-size:12px;">'
            f'<thead><tr>'
            f'<th style="text-align:left;padding:6px 12px;font-size:9px;color:#8b949e;border-bottom:1px solid #30363d;">Start</th>'
            f'<th style="text-align:left;padding:6px 12px;font-size:9px;color:#8b949e;border-bottom:1px solid #30363d;">End</th>'
            f'<th style="text-align:right;padding:6px 12px;font-size:9px;color:#8b949e;border-bottom:1px solid #30363d;">Sessions</th>'
            f'<th style="text-align:right;padding:6px 12px;font-size:9px;color:#8b949e;border-bottom:1px solid #30363d;">Peak DD</th>'
            f'</tr></thead><tbody>{ep_rows if ep_rows else "<tr><td colspan=4 style=padding:8px;color:#8b949e;>No episodes detected</td></tr>"}</tbody></table>'
            f'<div style="font-size:8px;color:#6a7485;margin-top:6px;">Drawdown from the 252-session high: first close below &#8722;15% '
            f'to the first close at or above &#8722;10%, both counted; at least 5 sessions. '
            f'The first episode is measured from ACWI&#8217;s first close{(" (" + _fmt_d(_wh.get("first_close")) + ")") if _wh.get("first_close") else ""}, '
            f'not from a full 252-session high.</div></div></div>'

            # ── 6. METHODOLOGY FOOTER ─────────────────────────────────────────
            # Full transparency on how each model works — institutional standard.
            f'<div id="regime-methodology" style="margin-top:14px;background:#0d1117;border:1px solid #21262d;border-radius:8px;padding:14px 16px;">'
            f'<div style="font-size:9px;font-weight:700;letter-spacing:2px;color:#8b949e;margin-bottom:10px;">METHODOLOGY — 3-TIER INSTITUTIONAL REGIME FRAMEWORK</div>'
            f'<div style="font-size:9px;color:#8b949e;font-family:monospace;line-height:2;">'
            f'<strong style="color:#c8cfe0;">Tier 1 &mdash; State Machine (headline):</strong> '
            f'Deterministic classifier on ACWI NYSE sessions (20-session vol, drawdown from the 252-session high). Stressed: vol &ge; 70th pct OR dd &le; 30th pct. '
            f'Crisis: vol &ge; 90th pct OR dd &le; 10th pct. Ex-ante expanding quantiles, shifted t&minus;1. '
            f'Auditable, no ML dependencies.<br>'
            f'<strong style="color:#c8cfe0;">Tier 2 &mdash; Hidden Markov Model (conviction):</strong> '
            f'3-state Gaussian HMM on [returns, vol, dd]. Walk-forward retrain every 21 days. '
            f'Probabilities = filtered posterior over the trailing 252 rows (data to today only). '
            f'Posterior probabilities = conviction gauge. High entropy = regime uncertainty.<br>'
            f'<strong style="color:#c8cfe0;">Tier 3 &mdash; Gaussian Mixture (cross-validation):</strong> '
            f'3-component GMM on [returns, vol, dd]. Walk-forward retrain every 21 days. '
            f'Captures non-linear clusters that HMM may miss.<br>'
            f'<strong style="color:#c8cfe0;">Consensus:</strong> '
            f'Union-of-risk &mdash; most severe model call wins. '
            f'Conservative by design: false positives preferred over missed crises.<br>'
            f'<strong style="color:#c8cfe0;">Model Agreement:</strong> '
            f'Count of models on same call. 3/3 = full model consensus. 1/3 = models diverge.'
            f'</div></div>'
        )
    else:
        regime_tab = '<div style="padding:40px;text-align:center;color:#8b949e;">Regime data unavailable.</div>'


    # ── Build Fear & Greed HTML ───────────────────────────────────────────────
    if fg_data:
        fg_score  = round(fg_data.get("score", 50))
        fg_label  = fg_data.get("label", "Neutral")
        # emoji removed per B3
        fg_color  = fg_data.get("color", "#e3b341")
        fg_details= fg_data.get("details", {})

        # Gauge needle SVG
        fg_angle  = int(fg_score / 100 * 180)
        fg_bg     = "#2d0f0e" if fg_score<=25 else "#2d1a0e" if fg_score<=45 else "#2d2106" if fg_score<=55 else "#0d2318" if fg_score<=75 else "#052e16"

        # Component definitions
        _comp_defs = {
            'Momentum':       'percentile rank: SPY vs its 125-session average',
            'Breadth':        'raw share: % of instruments above their 50-session average',
            'Safe Haven':     'percentile rank (inverted): TLT minus SPY 20-session return',
            'Volatility':     'percentile rank (inverted): ^VIX vs its 50-session average',
            'Junk Bonds':     'percentile rank: HYG minus IEF 20-session return',
            'Strength':       'raw share: % of instruments within 5% of their 252-session high',
            'Term Structure':  'percentile rank (inverted, last 504 sessions): VIX/VIX3M ratio',
        }

        _facts["fg_component_defs"] = dict(_comp_defs)
        # Component bars
        comp_bars = ""
        for comp_name, comp_data in fg_details.items():
            cs = comp_data.get("score", 50)
            cv = comp_data.get("value", "")
            cc = "#f85149" if cs<=25 else "#ff7b72" if cs<=45 else "#e3b341" if cs<=55 else "#7ee787" if cs<=75 else "#3fb950"
            defn = _comp_defs.get(comp_name, "")
            comp_bars += (
                f'<div style="margin-bottom:8px;">'
                f'<div style="display:flex;justify-content:space-between;margin-bottom:3px;">'
                f'<span style="font-size:10px;color:#e6edf3;">{comp_name}'
                f'<span style="font-size:8px;color:#8b949e;margin-left:6px;">{defn}</span></span>'
                f'<span style="font-size:10px;font-family:monospace;color:{cc};">{cs:.0f}</span></div>'
                f'<div style="background:#21262d;border-radius:3px;height:6px;">'
                f'<div style="width:{cs:.0f}%;background:{cc};height:6px;border-radius:3px;"></div></div>'
                f'<div style="font-size:9px;color:#8b949e;margin-top:2px;">{cv}</div>'
                f'</div>'
            )

        # Gradient scale bar
        scale_html = (
            '<div style="margin:10px 0 4px;">'
            '<div style="height:10px;border-radius:5px;background:linear-gradient(to right,#f85149,#ff7b72,#e3b341,#7ee787,#3fb950);position:relative;">'
            f'<div style="position:absolute;left:{fg_score:.0f}%;top:-4px;transform:translateX(-50%);">'
            '<div style="width:3px;height:18px;background:#fff;border-radius:2px;"></div></div></div>'
            '<div style="display:flex;justify-content:space-between;font-size:8px;color:#8b949e;margin-top:3px;">'
            '<span>Extreme Fear</span><span>Fear</span><span>Neutral</span><span>Greed</span><span>Extreme Greed</span>'
            '</div></div>'
        )

        fg_html = (
            f'<div style="background:{fg_bg};border:1px solid {fg_color};border-radius:10px;'
            f'padding:18px 20px;margin-bottom:14px;">'
            f'<div style="display:grid;grid-template-columns:auto 1fr;gap:20px;align-items:start;">'
            # Left: score display
            f'<div style="text-align:center;min-width:140px;">'
            f'<div style="font-size:9px;color:{fg_color};letter-spacing:2px;margin-bottom:6px;font-family:monospace;">FEAR & GREED INDEX</div>'
            f'<div style="font-size:36px;font-weight:700;color:{fg_color};font-family:monospace;line-height:1;">{fg_score:.0f}</div>'
            f'<div style="font-size:12px;font-weight:700;color:{fg_color};margin-top:4px;">{fg_label}</div>'
            f'{scale_html}'
            f'</div>'
            # Right: components
            f'<div>'
            f'<div style="font-size:9px;color:#8b949e;letter-spacing:2px;text-transform:uppercase;margin-bottom:10px;">COMPONENT BREAKDOWN</div>'
            f'{comp_bars}'
            f'</div>'
            f'</div>'
            # Methodology footnote
            f'<div style="margin-top:12px;padding-top:10px;border-top:1px solid #21262d;'
            f'font-size:9px;color:#8b949e;line-height:1.6;">'
            f'Methodology: equal-weighted mean of the {fg_data.get("n_components", len(fg_details))} available components (0&ndash;100). '
            f'Volatility, Momentum, Safe Haven, Junk Bonds and Term Structure are percentile ranks of today&#39;s reading '
            f'in its own history (full history; Term Structure the last 504 sessions); Breadth and Strength are raw shares of instruments. '
            f'&nbsp;&middot;&nbsp; '
            f'{fg_band_text()} &nbsp;&middot;&nbsp; Updated daily'
            f'</div>'
            f'</div>'
        )
    else:
        fg_html = ""


    # ══ TAB 1: INTEL — DAILY INTELLIGENCE ══════════════════════════════════════
    #
    #  Restructured layout — 3 clear zones, top-to-bottom:
    #
    #  ZONE 1 — DASHBOARD PULSE (quantitative, at-a-glance)
    #    5-card row: Tone | Regime | Fragility | Fear & Greed | RAG Signals
    #    Everything the PM needs in 3 seconds.
    #
    #  ZONE 2 — QUANT SIGNALS (model-driven, actionable)
    #    Left column:
    #      REDUCE EXPOSURE — fragility ≥ 70 AND regime fit ≤ 25
    #      CONTRARIAN WATCH — F&G ≤ 25 AND 3M return < -10%
    #    Right column:
    #      INCREASE EXPOSURE — regime fit ≥ 75 AND fragility ≤ 55 AND GREEN
    #        Ranked by BK Composite Score with factor decomposition bars.
    #        (Merged: old Signal-to-Trade INCREASE + old BK Top Picks)
    #      TOP RISKS — highest fragility instruments with pillar decomposition bars.
    #
    #    Factor bars on INCREASE cards show *why* an instrument scores high:
    #      Mom (30%) | Frag Inv (25%) | Fit (20%) | Signal (15%) | Vol (10%)
    #    Pillar bars on RISK cards show *what's driving* the fragility (v2.3 weights):
    #      Vol (27.8%) | CVaR (26.4%) | Drawdown (18.8%) | Trend (11.8%) | Contagion (10.3%) | Liquidity (4.9%)
    #
    #  ZONE 3 — AI INTELLIGENCE (LLM-generated, contextual)
    #    Market Narrative + Recommended Actions
    #    Fear & Greed component breakdown
    #    Backtest mini snapshot
    #
    #  KILLED:
    #    - "Instruments to Watch" (was AI-generated with no model, overlapped with picks)
    #    - 3 hardcoded "historical context" boxes (were static text, not live data)
    #    - Separate BK Top Picks section (merged into INCREASE)
    # ══════════════════════════════════════════════════════════════════════════════

    ai = ai_commentary or {}
    ai_narrative      = ai.get("narrative", "")
    ai_actions        = ai.get("actions", [])
    ai_fg_summary     = ai.get("fg_summary", "")
    ai_regime_interp  = ai.get("regime_interpretation", "")

    # Signal variables
    reg_now   = regime_data.get("regime","Calm") if regime_data else "Calm"
    reg_color = {"Crisis":"#f85149","Stressed":"#e3b341","Calm":"#3fb950"}.get(reg_now,"#8b949e")
    reg_bg    = {"Crisis":"#2d0f0e","Stressed":"#2d2106","Calm":"#0d2318"}.get(reg_now,"#161b22")
    frag_sys  = frag_df.attrs.get("system_score", float(frag_df["fragility"].median())) if frag_df is not None and not frag_df.empty else 50.0
    frag_reg  = frag_df.attrs.get("regime","MODERATE") if frag_df is not None and not frag_df.empty else "MODERATE"

    # RAG counts
    nr = int((df["rag_label"].str.strip()=="RED").sum())
    na = int((df["rag_label"].str.strip()=="AMBER").sum())
    ng = int((df["rag_label"].str.strip()=="GREEN").sum())

    # RAG by asset class — sorted by stress (%Red+Amber) descending so the
    # worst-hit classes lead; the old "{R}R {A}A {G}G" counts were redundant
    # with the bar itself and caused right-edge crowding — replaced with one
    # "% stressed" figure.
    _rag_class_data = []
    for _sk in SECTION_ORDER:
        _sl  = SECTION_LABELS.get(_sk, _sk)
        _sdf = df[df["section"] == _sk]
        if _sdf.empty:
            continue
        _sr = int((_sdf["rag_label"].str.strip() == "RED").sum())
        _sa = int((_sdf["rag_label"].str.strip() == "AMBER").sum())
        _sg = int((_sdf["rag_label"].str.strip() == "GREEN").sum())
        _st = _sr + _sa + _sg
        if _st == 0:
            continue
        _stress_pct = (_sr + _sa) / _st * 100
        _rag_class_data.append((_sl, _sr, _sa, _sg, _st, _stress_pct))
    _rag_class_data.sort(key=lambda x: x[5], reverse=True)
    _facts["rag_by_class"] = [dict(zip(("label", "red", "amber", "green", "n", "stress_pct"), _r))
                              for _r in _rag_class_data]

    _rag_rows = ""
    for _sl, _sr, _sa, _sg, _st, _stress_pct in _rag_class_data:
        _rp = _sr / _st * 100
        _ap = _sa / _st * 100
        _gp = _sg / _st * 100
        _stress_color = "#f85149" if _stress_pct >= 50 else "#e3b341" if _stress_pct >= 25 else "#3fb950"
        _rag_rows += (
            f'<div style="display:flex;align-items:center;gap:10px;margin-bottom:6px;">'
            f'<div style="font-size:9px;color:#8b949e;width:190px;min-width:190px;">{_sl} <span style="color:#6a7485;">({_st})</span></div>'
            f'<div style="flex:1;background:#21262d;border-radius:3px;height:6px;display:flex;overflow:hidden;">'
            f'<div style="width:{_rp:.1f}%;background:#f85149;height:6px;"></div>'
            f'<div style="width:{_ap:.1f}%;background:#e3b341;height:6px;"></div>'
            f'<div style="width:{_gp:.1f}%;background:#3fb950;height:6px;"></div>'
            f'</div>'
            f'<div style="font-size:9px;font-family:monospace;white-space:nowrap;'
            f'width:65px;min-width:65px;text-align:right;color:{_stress_color};">'
            f'{_stress_pct:.0f}% stressed'
            f'</div>'
            f'</div>'
        )
    rag_class_html = (
        f'<div class="fc" style="margin-bottom:14px;">'
        f'<div style="font-size:9px;color:#8b949e;letter-spacing:2px;text-transform:uppercase;'
        f'margin-bottom:10px;">RAG SIGNALS BY ASSET CLASS</div>'
        f'{_rag_rows}'
        f'</div>'
    ) if _rag_rows else ""

    # Tone
    _rising_intel = _count_rising_risk(df)
    tone, tc, tb = calculate_market_tone(reg_now, frag_sys, _rising_intel, len(df))

    # Fear & Greed for pulse row
    _fg_score = round(fg_data.get("score", 50)) if fg_data else 50
    _fg_label = fg_data.get("label", "Neutral") if fg_data else "Neutral"
    _fg_color = fg_data.get("color", "#e3b341") if fg_data else "#e3b341"

    _df_lookup = df.set_index("ticker")

    # ── REDUCE EXPOSURE ──────────────────────────────────────────────────────
    # Gate: fragility ≥ 70 AND regime fit ≤ 25
    # These are instruments under stress that don't fit the current regime.
    _frag_map = {}
    reduce_items = []
    if frag_df is not None and not frag_df.empty:
        _frag_map = dict(zip(frag_df["ticker"], frag_df["fragility"]))
        for _, r in frag_df.iterrows():
            tk = r["ticker"]
            if not is_rankable(tk):
                continue
            rf = get_regime_fit_score(tk, reg_now)
            if r["fragility"] >= 70 and rf <= 25:
                reduce_items.append((r["name"], tk, r["fragility"], rf))
        reduce_items = reduce_items[:5]

    # ── INCREASE EXPOSURE (merged: Signal-to-Trade INCREASE + BK Top Picks) ─
    # Gate: regime fit ≥ 75 AND fragility ≤ 55 AND RAG = GREEN
    # Ranked by: BK Composite Score (5-factor composite)
    # This merges the old binary filter with the continuous scorer —
    # instruments must PASS the gates AND are ranked by Opp Score.
    increase_items = []
    if frag_df is not None and not frag_df.empty:
        for _, r in df.iterrows():
            tk = r["ticker"]
            if not is_rankable(tk):
                continue
            rf = get_regime_fit_score(tk, reg_now)
            fr_val = _frag_map.get(tk)
            if fr_val is None or pd.isna(fr_val):
                continue   # Fragility-scored names only (no default 50)
            opp_sc = bk_opp_scores.get(tk)
            if rf >= 75 and fr_val <= 55 and r["rag_label"].strip() == "GREEN" and opp_sc is not None:
                increase_items.append((r["name"], tk, opp_sc, fr_val, rf))
        # Sort by Opp Score descending — best opportunities first
        increase_items = sorted(increase_items, key=lambda x: x[2], reverse=True)[:5]

    # ── CONTRARIAN WATCH ─────────────────────────────────────────────────────
    # Gate: F&G ≤ 25 AND 3M return < -10%
    # Mean-reversion candidates during extreme fear — not a timing tool.
    _fg_score_val = round(fg_data.get("score", 50)) if fg_data else 50
    contrarian_items = []
    if _fg_score_val <= 25:
        for _, r in df.iterrows():
            tk = r["ticker"]
            if not is_rankable(tk):
                continue
            ret_3m = r.get("ret_3m", float("nan"))
            if pd.notna(ret_3m) and ret_3m < -0.10:
                contrarian_items.append((r["name"], tk, ret_3m * 100))
        contrarian_items = sorted(contrarian_items, key=lambda x: x[2])[:5]

    # ── TOP RISKS ────────────────────────────────────────────────────────────
    risks_df = (frag_df[frag_df["rag"].isin(["CRITICAL","ELEVATED"]) & frag_df["ticker"].apply(is_rankable)].head(5)
                if frag_df is not None and not frag_df.empty else pd.DataFrame())
    _facts.update(reduce_items=list(reduce_items), increase_items=list(increase_items),
                  contrarian_items=list(contrarian_items),
                  top_risks=list(risks_df["ticker"]) if not risks_df.empty else [])

    # ── Opportunity factor decomposition bar builder ─────────────────────────
    # Each factor is drawn as a thin coloured bar (0–100 width) with a label.
    # The bars are stacked vertically inside each card so the PM can
    # instantly compare factor profiles across picks.
    #
    # Factor key (what each bar means):
    #   Mom (30%)       — momentum percentile rank across universe (blue #58a6ff)
    #                     Blended: 21 / 63 / 126 daily rows (calendar panel, about
    #                     3 / 9 / 18 weeks) x 0.2 / 0.5 / 0.3. Higher = stronger trend.
    #   Frag Inv (25%)  — 100 minus fragility score (green #3fb950)
    #                     Higher = safer instrument. Penalises high-risk momentum plays.
    #   Fit (20%)       — regime-fit matrix: how well this bucket performs in current regime (purple #bc8cff)
    #                     Example: Fixed Income scores high in Stressed; EQ Growth in Calm.
    #   Signal (15%)    — RAG signal mapped to score: GREEN=100, AMBER=50, RED=0 (amber #e3b341)
    #                     Quality gate — prevents recommending deteriorating assets.
    #   Vol (10%)       — vol trend: 100 if 21D vol < 1M-ago vol, else 0 (cyan #56d4dd)
    #                     Rewards compressing volatility (de-risking environment).
    _FACTOR_META = [
        ("mom",        "Mom",      "#58a6ff", "30%"),
        ("frag_inv",   "Frag Inv", "#3fb950", "25%"),
        ("regime_fit", "Fit",      "#bc8cff", "20%"),
        ("signal",     "Signal",   "#e3b341", "15%"),
        ("vol_trend",  "Vol",      "#56d4dd", "10%"),
    ]

    def _factor_bars(tk: str) -> str:
        """Build inline factor decomposition bars for a single ticker."""
        fdata = bk_opp_factors.get(tk)
        if not fdata:
            return ""
        bars = ""
        for fkey, flabel, fcolor, fweight in _FACTOR_META:
            val = fdata.get(fkey, 0)
            bars += (
                f'<div style="display:flex;align-items:center;gap:4px;margin-top:3px;">'
                f'<div style="width:50px;font-size:9px;color:#8b949e;font-family:monospace;text-align:right;">{flabel}</div>'
                f'<div style="flex:1;background:#21262d;border-radius:2px;height:6px;">'
                f'<div style="width:{min(100, val):.0f}%;background:{fcolor};height:6px;border-radius:2px;"></div></div>'
                f'<div style="width:22px;font-size:9px;color:{fcolor};font-family:monospace;text-align:right;">{val:.0f}</div>'
                f'</div>'
            )
        return f'<div style="margin-top:6px;padding-top:6px;border-top:1px solid #21262d;">{bars}</div>'

    # ── Fragility pillar decomposition bar builder ────────────────────────────
    # Mirrors the opportunity factor bars for visual consistency.
    # Shows *what's driving the fragility* for each risk instrument.
    #
    # Pillar key (what each bar means) -- v2.3 engine, walk-forward
    # IC-derived weights (Phase 3, 08 Sep 2026; supersedes the legacy
    # engine's asserted 22/20/18/15/15/10 split):
    #   Vol (27.8%)     — 20-day annualised realised volatility (amber #e3b341)
    #                     Highest-IC pillar, most informative on its own.
    #   CVaR (26.4%)    — 60-day Conditional Value-at-Risk / expected shortfall (orange #e3734d)
    #                     Average loss in the worst 5% of days. Captures fat-tail risk.
    #   DD (18.8%)      — drawdown magnitude from rolling 120-day peak (red #f85149)
    #                     How deep the instrument has fallen. Higher = deeper drawdown.
    #   Trend (11.8%)   — distance below 200-day moving average (blue #58a6ff)
    #                     How far the asset has broken its long-term trend.
    #   Contagion (10.3%) — 60-day correlation to PC1 of the system-wide universe
    #                     (purple #bc8cff). Higher = more coupled to broad risk-off.
    #   Liq (4.9%)      — 60-day volume z-score, clipped at zero (cyan #56d4dd)
    #                     Abnormally HIGH volume only (floor pillar for robustness).
    _PILLAR_META = [
        ("pillar_vol",   "Vol",       "#e3b341", "27.8%"),
        ("pillar_cvar",  "CVaR",      "#e3734d", "26.4%"),
        ("pillar_dd",    "DD",        "#f85149", "18.8%"),
        ("pillar_trend", "Trend",     "#58a6ff", "11.8%"),
        ("pillar_corr",  "Co-movement", "#bc8cff", "10.3%"),
        ("pillar_volz",  "Volume",    "#56d4dd", "4.9%"),
    ]

    def _pillar_bars(row) -> str:
        """Build inline fragility pillar decomposition bars for a risk instrument."""
        bars = ""
        # Pillar values are weighted z-score contributions (can range roughly 0–30+).
        # Normalise to 0–100 by capping at the fragility score itself for bar width,
        # but show the raw contribution value for transparency.
        frag_total = max(float(row.get("fragility", 1)), 1)
        for pkey, plabel, pcolor, pweight in _PILLAR_META:
            val = float(row.get(pkey, 0))
            # Bar width: proportion of total fragility score, capped at 100%
            bar_pct = min(100, max(0, val / frag_total * 100)) if frag_total > 0 else 0
            bars += (
                f'<div style="display:flex;align-items:center;gap:4px;margin-top:3px;">'
                f'<div style="width:72px;font-size:9px;color:#8b949e;font-family:monospace;text-align:right;">{plabel}</div>'
                f'<div style="flex:1;background:#21262d;border-radius:2px;height:6px;">'
                f'<div style="width:{bar_pct:.0f}%;background:{pcolor};height:6px;border-radius:2px;"></div></div>'
                f'<div style="width:26px;font-size:9px;color:{pcolor};font-family:monospace;text-align:right;">{val:.1f}</div>'
                f'</div>'
            )
        return f'<div style="margin-top:6px;padding-top:6px;border-top:1px solid #21262d;">{bars}</div>'

    # ── Build REDUCE HTML ────────────────────────────────────────────────────
    reduce_html = ""
    for nm, tk, frag_score, rf in reduce_items:
        reduce_html += (
            f'<div style="display:flex;justify-content:space-between;padding:6px 0;border-bottom:1px solid #21262d;">'
            f'<span style="font-size:11px;color:#e6edf3;">{nm} <span style="color:#8b949e;font-size:9px;">{tk}</span></span>'
            f'<span style="font-size:10px;font-family:monospace;color:#f85149;">Frag {frag_score:.0f} &middot; Fit {rf}</span></div>'
        )

    # ── Build INCREASE HTML (with factor decomposition bars) ─────────────────
    increase_html = ""
    for nm, tk, opp_sc, fr_val, rf in increase_items:
        increase_html += (
            f'<div style="background:#0d2318;border:1px solid #238636;border-radius:6px;padding:10px 12px;margin-bottom:6px;">'
            f'<div style="display:flex;justify-content:space-between;align-items:flex-start;">'
            f'<div>'
            f'<div style="font-size:11px;color:#e6edf3;font-weight:600;">{nm}</div>'
            f'<div style="font-family:monospace;font-size:8px;color:#8b949e;">{tk} &middot; Frag {fr_val:.0f} &middot; Fit {rf}</div>'
            f'</div>'
            f'<div style="font-size:18px;font-weight:700;color:#3fb950;font-family:monospace;">{opp_sc:.0f}<span style="font-size:9px;">/100</span></div>'
            f'</div>'
            f'{_factor_bars(tk)}'
            f'</div>'
        )

    # ── Build CONTRARIAN HTML ────────────────────────────────────────────────
    contrarian_html = ""
    for nm, tk, ret3m in contrarian_items:
        contrarian_html += (
            f'<div style="display:flex;justify-content:space-between;padding:6px 0;border-bottom:1px solid #21262d;">'
            f'<span style="font-size:11px;color:#e6edf3;">{nm} <span style="color:#8b949e;font-size:9px;">{tk}</span></span>'
            f'<span style="font-size:10px;font-family:monospace;color:#e3b341;">{ret3m:+.1f}% 3M</span></div>'
        )

    # ── Build TOP RISKS HTML (with pillar decomposition bars) ────────────────
    risk_cards = ""
    for _, r in risks_df.iterrows():
        fc = "#f85149" if r["rag"]=="CRITICAL" else "#f0883e" if r["rag"]=="ELEVATED" else "#e3b341"
        rb = "#2d0f0e" if r["rag"]=="CRITICAL" else "#2d1a0e" if r["rag"]=="ELEVATED" else "#2d2106"
        risk_cards += (
            f'<div style="background:{rb};border:1px solid {fc};border-radius:6px;padding:10px 12px;margin-bottom:6px;">'
            f'<div style="display:flex;justify-content:space-between;align-items:flex-start;">'
            f'<div>'
            f'<div style="font-size:11px;color:#e6edf3;font-weight:600;">{r["name"]}</div>'
            f'<div style="font-family:monospace;font-size:8px;color:#8b949e;">{r["ticker"]} &middot; {r["rag"]}</div>'
            f'</div>'
            f'<div style="font-size:18px;font-weight:700;color:{fc};font-family:monospace;">{r["fragility"]:.0f}<span style="font-size:9px;">/100</span></div>'
            f'</div>'
            f'{_pillar_bars(r)}'
            f'</div>'
        )

    # ── Build FRAMEWORK OBSERVATIONS (deterministic) ──────────────────────────
    # Two largest gainers and two largest decliners over the last 21 sessions
    # (rankable instruments), by ret_1m.
    _pillar_label_map = {
        "pillar_dd": "Drawdown", "pillar_cvar": "Tail risk (CVaR)", "pillar_corr": "Co-movement",
        "pillar_vol": "Volatility", "pillar_trend": "Trend", "pillar_volz": "Volume",
    }
    _frag_idx = (frag_df.set_index("ticker") if frag_df is not None and not frag_df.empty else pd.DataFrame())
    _obs_rows = []
    _df_rankable_obs = df[df["ticker"].apply(is_rankable) & df["ret_1m"].notna()].copy()
    if not _df_rankable_obs.empty:
        _top2_gain = _df_rankable_obs.nlargest(2, "ret_1m")
        _top2_loss = _df_rankable_obs.nsmallest(2, "ret_1m")
        for _, _row in pd.concat([_top2_gain, _top2_loss]).iterrows():
            _tk   = _row["ticker"]
            _nm   = _row.get("name", _tk)
            _mom  = _row["ret_1m"] * 100
            # Fragility
            _frag_val = "N/A"
            _lead_pill = "N/A"
            if not _frag_idx.empty and _tk in _frag_idx.index:
                _fr = _frag_idx.loc[_tk]
                _frag_val = f'{float(_fr.get("fragility", 0)):.0f}'
                # Leading pillar = highest pillar value
                _pill_vals = {k: float(_fr.get(k, 0)) for k in _pillar_label_map if k in _fr}
                if _pill_vals:
                    _lead_pill = _pillar_label_map[max(_pill_vals, key=_pill_vals.get)]
            # Regime fit
            _rf = get_regime_fit_score(_tk, reg_now)
            _obs_rows.append(
                f'<div style="padding:8px 0;border-bottom:1px solid #21262d;font-family:monospace;font-size:11px;color:#e6edf3;">'
                f'<span style="color:#58a6ff;font-weight:700;">{_tk}</span>'
                f' <span style="color:#8b949e;">({_nm})</span>'
                f' &mdash; 21 sessions <span style="color:{"#3fb950" if _mom >= 0 else "#f85149"};font-weight:700;">{_mom:+.1f}%</span>'
                f' &middot; Fragility <span style="color:#e3b341;">{_frag_val}</span>'
                f' &middot; Regime Fit <span style="color:#8b949e;">{_rf}</span>'
                f' &middot; Leading pillar: <span style="color:#bc8cff;">{_lead_pill}</span>'
                f'</div>'
            )
    action_items = "".join(_obs_rows) if _obs_rows else '<div style="font-size:11px;color:#8b949e;padding:8px 0;">Insufficient data.</div>'

    # ── Build Backtest mini snapshot ─────────────────────────────────────────
    bt_html = ""
    if backtest_data:
        bk_s  = backtest_data.get("bk",{})
        spy_s = backtest_data.get("spy",{})
        p_s   = backtest_data.get("p6040",{})
        _bt_txt = _backtest_period_text(backtest_data)
        bt_html = (
            f'<div class="fc" style="margin-bottom:14px;">'
            f'<div class="lbl" style="margin-bottom:10px;">REGIME ALLOCATION BACKTEST — {_bt_txt["period"]} ({_bt_txt["years"]} YEARS)</div>'
            f'<table style="width:100%;border-collapse:collapse;font-size:12px;">'
            f'<thead><tr>'
            f'<th style="text-align:left;padding:8px 12px;font-size:9px;color:#8b949e;border-bottom:1px solid #30363d;"></th>'
            f'<th style="text-align:right;padding:8px 12px;font-size:9px;color:#58a6ff;border-bottom:1px solid #30363d;">BK ALLOCATION</th>'
            f'<th style="text-align:right;padding:8px 12px;font-size:9px;color:#8b949e;border-bottom:1px solid #30363d;">SPY B&H</th>'
            f'<th style="text-align:right;padding:8px 12px;font-size:9px;color:#8b949e;border-bottom:1px solid #30363d;">60/40</th>'
            f'</tr></thead><tbody>'
        )
        for label, bk_v, spy_v, p_v in [
            ("Total Return", f'{bk_s.get("total",0):+.1f}%', f'{spy_s.get("total",0):+.1f}%', f'{p_s.get("total",0):+.1f}%'),
            ("CAGR",         f'{bk_s.get("cagr",0):+.1f}%',  f'{spy_s.get("cagr",0):+.1f}%',  f'{p_s.get("cagr",0):+.1f}%'),
            ("Sharpe",       f'{bk_s.get("sharpe",0):.2f}',   f'{spy_s.get("sharpe",0):.2f}',   f'{p_s.get("sharpe",0):.2f}'),
            ("Max Drawdown", f'{bk_s.get("max_dd",0):.1f}%',  f'{spy_s.get("max_dd",0):.1f}%',  f'{p_s.get("max_dd",0):.1f}%'),
        ]:
            bt_html += (
                f'<tr><td style="padding:7px 12px;color:#8b949e;font-size:11px;">{label}</td>'
                f'<td style="text-align:right;padding:7px 12px;font-family:monospace;font-size:12px;font-weight:700;color:#58a6ff;">{bk_v}</td>'
                f'<td style="text-align:right;padding:7px 12px;font-family:monospace;font-size:11px;color:#8b949e;">{spy_v}</td>'
                f'<td style="text-align:right;padding:7px 12px;font-family:monospace;font-size:11px;color:#8b949e;">{p_v}</td></tr>'
            )
        bt_html += (
            f'</tbody></table>'
            f'<div style="font-size:9px;color:#8b949e;margin-top:6px;font-family:monospace;">'
            f'Regime-aware monthly rebalancing &#183; rf={BACKTEST_RF * 100:.1f}% &#183; Full detail in Edge tab &#183; Past performance not indicative of future results</div>'
            f'</div>'
        )

    # Date header
    now_sgt  = pd.Timestamp.now(tz=SGT)
    date_hdr = now_sgt.strftime("%A, %d %b %Y · %H:%M SGT")

    # ══════════════════════════════════════════════════════════════════════════
    #  ASSEMBLE INTEL TAB
    # ══════════════════════════════════════════════════════════════════════════

    summary_tab = (
        # Date header
        f'<div style="font-size:9px;color:#8b949e;font-family:monospace;letter-spacing:2px;margin-bottom:16px;">'
        f'BKIQ DAILY INTELLIGENCE &#183; {date_hdr}</div>'

        # ── ZONE 1: DASHBOARD PULSE ──────────────────────────────────────────
        # 5 metrics the PM reads in 3 seconds. Added F&G to the pulse row
        # (was previously buried in a side panel).
        f'<div style="display:grid;grid-template-columns:repeat(5,1fr);gap:12px;margin-bottom:14px;">'
        f'<div class="fc" style="text-align:center;">'
        f'<div class="lbl">MARKET TONE</div>'
        f'<div class="pill" style="background:{tb};color:{tc};border:1px solid {tc};margin-top:6px;font-size:13px;" title="RISK-ON gate: Regime ≥ Neutral (score ≥4), Fragility &lt;55, Rising-risk &lt;40% of instruments — all three must hold">{tone}</div>'
        f'</div>'
        f'<div class="fc" style="text-align:center;">'
        f'<div class="lbl">REGIME</div>'
        f'<div class="pill" style="background:{reg_bg};color:{reg_color};border:1px solid {reg_color};margin-top:6px;font-size:13px;">{"MODERATE" if reg_now=="Calm" else reg_now.upper()}</div>'
        f'</div>'
        f'<div class="fc" style="text-align:center;">'
        f'<div class="lbl">FRAGILITY</div>'
        f'<div style="font-size:28px;font-weight:700;color:{rc_};font-family:monospace;margin-top:4px;">{frag_sys:.0f}</div>'
        f'<div style="font-size:9px;color:#8b949e;">{"CRITICAL" if frag_sys>=70 else "ELEVATED" if frag_sys>=55 else "WATCH" if frag_sys>=40 else "LOW"}</div>'
        f'</div>'
        f'<div class="fc" style="text-align:center;">'
        f'<div class="lbl">FEAR &amp; GREED</div>'
        f'<div style="font-size:28px;font-weight:700;color:{_fg_color};font-family:monospace;margin-top:4px;">{_fg_score}</div>'
        f'<div style="font-size:9px;color:#8b949e;">{_fg_label}</div>'
        f'</div>'
        f'<div class="fc" style="text-align:center;">'
        f'<div class="lbl">RAG SIGNALS</div>'
        f'<div style="display:flex;justify-content:center;gap:10px;margin-top:8px;">'
        f'<span style="color:#f85149;font-size:18px;font-weight:700;font-family:monospace;">{nr}</span>'
        f'<span style="color:#8b949e;font-size:18px;">&middot;</span>'
        f'<span style="color:#e3b341;font-size:18px;font-weight:700;font-family:monospace;">{na}</span>'
        f'<span style="color:#8b949e;font-size:18px;">&middot;</span>'
        f'<span style="color:#3fb950;font-size:18px;font-weight:700;font-family:monospace;">{ng}</span>'
        f'</div>'
        f'<div style="font-size:9px;color:#8b949e;margin-top:2px;">R &middot; A &middot; G</div>'
        f'</div></div>'

        # ── RAG BY ASSET CLASS ────────────────────────────────────────────────
        # Full-width panel: one row per SECTION_LABELS entry, proportional
        # R/A/G stacked bar, counts on right. Mirrors F&G component breakdown.
        + rag_class_html

        # ── ZONE 2: QUANT SIGNALS ────────────────────────────────────────────
        # Two-column layout: defensive actions (left) + opportunities (right)
        + f'<div style="display:grid;grid-template-columns:1fr 1fr;gap:14px;margin-bottom:14px;">'

        # ── Left column: REDUCE + CONTRARIAN ─────────────────────────────────
        + f'<div style="display:flex;flex-direction:column;gap:14px;">'

        # REDUCE card
        + f'<div class="fc">'
        + f'<div style="font-size:9px;font-weight:700;letter-spacing:2px;color:#f85149;text-transform:uppercase;margin-bottom:4px;">STRESSED INSTRUMENTS</div>'
        + f'<div style="font-size:8px;color:#8b949e;font-family:monospace;margin-bottom:8px;">Fragility &ge; 70 AND Regime Fit &le; 25</div>'
        + (reduce_html if reduce_html else '<div style="font-size:11px;color:#8b949e;padding:6px 0;">None currently</div>')
        + f'</div>'

        # CONTRARIAN card
        + f'<div class="fc">'
        + f'<div style="font-size:9px;font-weight:700;letter-spacing:2px;color:#e3b341;text-transform:uppercase;margin-bottom:4px;">OBSERVED FLAGS</div>'
        + f'<div style="font-size:8px;color:#8b949e;font-family:monospace;margin-bottom:8px;">F&amp;G &le; 25 AND 3M return &lt; -10%</div>'
        + (contrarian_html if contrarian_html else f'<div style="font-size:11px;color:#8b949e;padding:6px 0;">{"F&G at " + str(_fg_score) + " — no extreme fear signal" if _fg_score_val > 25 else "No instruments down >10% in 3M"}</div>')
        + f'</div>'

        # TOP RISKS card (with pillar bars)
        + f'<div class="fc">'
        + f'<div style="font-size:9px;font-weight:700;letter-spacing:2px;color:#f85149;text-transform:uppercase;margin-bottom:4px;">HIGHEST FRAGILITY INSTRUMENTS</div>'
        + f'<div style="font-size:8px;color:#8b949e;font-family:monospace;margin-bottom:8px;">Highest fragility &middot; pillar decomposition</div>'
        + (f'<div style="display:flex;flex-direction:column;gap:4px;">{risk_cards}</div>' if risk_cards else '<div style="font-size:11px;color:#8b949e;padding:6px 0;">None identified</div>')
        + f'</div>'

        + f'</div>'  # close left column

        # ── Right column: INCREASE ───────────────────────────────────────────
        + f'<div>'
        + f'<div class="fc">'
        + f'<div style="font-size:9px;font-weight:700;letter-spacing:2px;color:#3fb950;text-transform:uppercase;margin-bottom:4px;">HIGH FRAMEWORK SCORES</div>'
        + f'<div style="font-size:8px;color:#8b949e;font-family:monospace;margin-bottom:8px;">Fit &ge; 75 AND Frag &le; 55 AND GREEN &middot; ranked by BK Opp Score</div>'
        + f'<div style="font-size:8px;color:#6e7681;font-style:italic;margin-bottom:6px;">Ranked by composite BK score. Descriptive only &mdash; not a recommendation to invest.</div>'
        + (f'<div style="display:flex;flex-direction:column;gap:4px;">{increase_html}</div>' if increase_html else '<div style="font-size:11px;color:#8b949e;padding:6px 0;">No instruments pass all gates</div>')
        + f'</div>'
        + f'</div>'  # close right column

        + f'</div>'  # close 2-column grid

        # ── ZONE 3: FRAMEWORK OBSERVATIONS + EVIDENCE ────────────────────────
        # Framework Observations (deterministic)
        + f'<div class="fc" style="margin-bottom:14px;">'
        + f'<div class="lbl" style="margin-bottom:4px;">FRAMEWORK OBSERVATIONS</div>'
        + f'<div style="font-size:8px;color:#8b949e;font-family:monospace;margin-bottom:6px;">Deterministic &middot; 21 sessions &middot; Descriptive only</div>'
        + f'<div style="font-size:11px;color:#6e7681;font-style:italic;margin-bottom:8px;">Two largest gainers and two largest decliners over the last 21 sessions (rankable instruments), with current pillar context.</div>'
        + action_items
        + f'</div>'

        # Fear & Greed component breakdown
        + fg_html

        # Backtest snapshot
        + bt_html

        # ── D-08: Today's Headlines ──────────────────────────────────────────
        + _build_headlines_html(headlines_data)

        # Footer
        + f'<div style="font-size:9px;color:#8b949e;font-family:monospace;line-height:1.8;">'
        + f'Data via Yahoo Finance &#183; Quant signals are model-driven &#183; '
        + f'For informational purposes only &#183; Not investment advice</div>'
    )
    # ══ TAB 7: EDGE — Portfolio Optimisation ══════════════════════════════════
    # The BK Dynamic Allocation card (RAS-driven, 6-bucket) built above is the
    # single allocation source. The old hardcoded regime-bucket grid was
    # removed — keeping two contradictory allocations on one tab was a defect.
    reg_now_e = regime_data.get("regime","Calm") if regime_data else "Calm"
    rc_e = {"Crisis":"#f85149","Stressed":"#e3b341","Calm":"#3fb950"}.get(reg_now_e,"#8b949e")
    rb_e = {"Crisis":"#2d0f0e","Stressed":"#2d2106","Calm":"#0d2318"}.get(reg_now_e,"#161b22")
    # Display-only rename, same as the Intel tab (see "_disp" above): internal
    # key "Calm" shown as "Moderate" so this tab doesn't contradict Intel's
    # regime pill for the same underlying state. Was previously missing here
    # -- this tab printed the raw internal key ("CALM REGIME") while Intel
    # correctly showed "MODERATE".
    reg_now_e_disp = {"Calm": "Moderate"}.get(reg_now_e, reg_now_e)

    _df_rankable = df[df["ticker"].apply(is_rankable)]
    top_gain  = _df_rankable.nlargest(1,"ret_1m")["name"].iloc[0] if not _df_rankable.empty else "N/A"
    _frag_rankable = frag_df[frag_df["ticker"].apply(is_rankable)] if frag_df is not None and not frag_df.empty else pd.DataFrame()
    top_risk  = _frag_rankable.iloc[0]["name"] if not _frag_rankable.empty else "N/A"
    # Same rule as the Risk tab (vol_direction(), ratio >= 1.10).
    _vdc_i = vol_direction_counts(df)
    vol_count = _vdc_i["rising"]
    vol_n     = _vdc_i["rising"] + _vdc_i["stable"] + _vdc_i["easing"]
    # Deterministic template — no LLM call. Variables sourced from state already computed above.
    _vp_val = int(drivers.get("vol_pct", 0))
    _vp_sfx = _ordinal_suffix(_vp_val)
    _dd_abs = abs(drivers.get("dd_now", 0))
    commentary = (
        f"Framework state: fragility score {frag_sys:.1f}, volatility at the "
        f"{_vp_val}{_vp_sfx} percentile, drawdown {_dd_abs:.1f}% from peak. "
        f"Signal distribution: {nr} RED, {na} AMBER, {ng} GREEN. "
        f"Rising-volatility instruments: {vol_count} of {vol_n}."
    )

    # Key metrics for context (rankable subset only — excludes indices/proxies)
    best_asset  = _df_rankable.nlargest(1,"ret_1m")[["name","ret_1m"]].iloc[0]
    # Highest risk: use BK Fragility Score (top fragility instrument)
    if not _frag_rankable.empty:
        top_frag = _frag_rankable.iloc[0]
        highest_risk_name  = top_frag["name"]
        # Use round(), not int(), so this matches the :.0f format used in the
        # Fragility tab. Previously int() truncated while :.0f rounded, giving
        # 79 here vs 80 on the Fragility tab for the same underlying value.
        highest_risk_score = round(float(top_frag["fragility"]))
        highest_risk_label = top_frag.get("rag","CRITICAL")
        use_fragility_risk = True
    else:
        worst_asset = _df_rankable.nsmallest(1,"ret_1m")[["name","ret_1m"]].iloc[0]
        use_fragility_risk = False

    # ── BK Dynamic Allocation card (RAS-driven) ──────────────────────────────
    _ras_color = ("#3fb950" if ras_score >= 55 else
                  "#e3b341" if ras_score >= 40 else
                  "#f85149")
    _bucket_order = ["EQ Growth", "EQ Defensive", "Fixed Income",
                     "Real Assets", "Cash", "Alts"]
    _alloc_rows_html = ""
    for _bk in _bucket_order:
        _w = bucket_weights.get(_bk, 0)
        _tops = get_top_instruments_per_bucket(bk_opp_scores, _bk, n=1)
        _facts.setdefault("alloc_picks", {})[_bk] = _tops[0] if _tops else None
        if _tops:
            _tk, _sc = _tops[0]
            _pick_html = (f'<span style="color:#58a6ff;font-weight:700;font-family:monospace;">{_tk}</span>'
                          f' <span style="color:#8b949e;font-family:monospace;">(Score {_sc:.0f})</span>')
        else:
            _pick_html = '<span style="color:#8b949e;">—</span>'
        _alloc_rows_html += (
            f'<div style="display:flex;align-items:center;gap:10px;padding:8px 0;'
            f'border-bottom:1px solid #21262d;">'
            f'<div style="width:130px;font-size:11px;color:#e6edf3;">{_bk}</div>'
            f'<div style="width:44px;text-align:right;font-family:monospace;font-size:12px;'
            f'font-weight:700;color:{_ras_color};">{_w}%</div>'
            f'<div style="flex:1;background:#21262d;border-radius:3px;height:8px;">'
            f'<div style="width:{_w*2}%;max-width:100%;background:{_ras_color};'
            f'height:8px;border-radius:3px;"></div></div>'
            f'<div style="flex:1.2;text-align:right;font-size:11px;">{_pick_html}</div>'
            f'</div>')

    dynamic_alloc_card = (
        f'<div class="fc" style="margin-bottom:14px;border:1px solid {_ras_color};">'
        f'<div style="display:flex;justify-content:space-between;align-items:baseline;margin-bottom:10px;">'
        f'<div class="lbl">REGIME-WEIGHTED FRAMEWORK OUTPUT &mdash; ILLUSTRATIVE</div>'
        f'<div style="font-size:11px;color:#8b949e;font-family:monospace;">Worked example of how the Risk Appetite Score translates regime state into asset-class weights</div>'
        f'</div>'
        f'<div style="display:flex;align-items:baseline;gap:14px;margin-bottom:14px;">'
        f'<div style="font-size:9px;color:#8b949e;letter-spacing:2px;">RISK APPETITE SCORE</div>'
        f'<div style="font-size:30px;font-weight:700;color:{_ras_color};font-family:monospace;">{ras_score:.0f}</div>'
        f'<div style="font-size:13px;color:{_ras_color};font-weight:700;letter-spacing:1px;">&rarr; {ras_label.upper()}</div>'
        f'</div>'
        f'<div style="background:#2d2106;border:2px solid #e3b341;border-radius:8px;padding:14px 16px;margin-bottom:14px;font-size:11px;color:#e6edf3;line-height:1.7;">'
        f'<div style="font-size:10px;font-weight:700;letter-spacing:2px;color:#e3b341;margin-bottom:8px;">&#9888; ILLUSTRATIVE METHODOLOGY OUTPUT &mdash; NOT A PORTFOLIO RECOMMENDATION</div>'
        f'The weights and instruments below illustrate how the Risk Appetite Score formula translates a regime state into bucket weights and representative instruments. '
        f'This is a worked example of the framework&apos;s output, not a recommended portfolio, not a backtested strategy, and not a set of positions the reader should hold.<br><br>'
        f'Specific instruments named are the highest-scoring instrument in each bucket on the composite metric as of today. They are not recommendations. '
        f'Weights are a deterministic function of the regime state; they do not account for transaction costs, liquidity, correlation, or individual circumstances.<br><br>'
        f'No reader should interpret this card as investment advice.'
        f'</div>'
        f'{_alloc_rows_html}'
        f'<div style="margin-top:10px;font-size:9px;color:#8b949e;font-family:monospace;line-height:1.6;">'
        f'RAS = Regime(35%) + Fragility Inv(30%) + Fear &amp; Greed(20%) + Vol Inv(15%) &#183; '
        f'F&amp;G input to the RAS = {_fg_ras} (composite with the earlier VIXY volatility component, kept so the RAS is unchanged; displayed F&amp;G {_fg_score}) &#183; '
        f'Highest composite score per bucket = highest BK Composite Score'
        f'</div>'
        f'</div>'
        f'<div style="font-size:9px;color:#8b949e;font-family:monospace;line-height:1.6;margin-bottom:14px;padding:8px 12px;border:1px solid #21262d;border-radius:6px;">'
        f'This methodology example is one of several research directions documented on the Research tab. '
        f'It is not the output of a live or recommended strategy. '
        f'BKIQ is a personal research project &mdash; see About tab for full disclosure.'
        f'</div>'
    )

    edge_tab = (
        dynamic_alloc_card
        + f'<div style="background:{rb_e};border:2px solid {rc_e};border-radius:10px;padding:18px 24px;margin-bottom:14px;">'
        f'<div style="font-size:9px;color:{rc_e};letter-spacing:3px;font-family:monospace;margin-bottom:6px;">CURRENT REGIME CONTEXT</div>'
        f'<div style="font-size:9px;color:#8b949e;font-family:monospace;margin-bottom:8px;font-style:italic;">Factual state summary &mdash; no model interpretation</div>'
        f'<div style="font-size:22px;font-weight:700;color:{rc_e};font-family:monospace;">{reg_now_e_disp.upper()} REGIME</div>'
        f'<div style="font-size:11px;color:#e6edf3;margin-top:8px;line-height:1.7;">{commentary}</div>'
        f'</div>'
        # Key signals (3 cards side-by-side) — duplicate "Suggested Portfolio
        # Allocation" card removed; the BK Dynamic Allocation card above is the
        # single source of truth for allocation.
        f'<div style="display:grid;grid-template-columns:1fr 1fr 1fr;gap:14px;margin-bottom:14px;">'
        f'<div class="fc">'
        f'<div class="lbl" style="margin-bottom:8px;">HIGHEST 21-SESSION PERFORMER</div>'
        f'<div style="font-size:18px;font-weight:700;color:#3fb950;font-family:monospace;">{best_asset["name"]}</div>'
        f'<div style="font-size:24px;font-weight:700;color:#3fb950;font-family:monospace;">{best_asset["ret_1m"]*100:+.1f}%</div>'
        f'<div style="font-size:9px;color:#8b949e;margin-top:4px;">Rolling 1M Return (21 trading days)</div>'
        f'</div>'
        f'<div class="fc">'
        f'<div class="lbl" style="margin-bottom:8px;">HIGHEST FRAGILITY SCORE</div>'
        + (f'<div style="font-size:18px;font-weight:700;color:#f85149;font-family:monospace;">{highest_risk_name}</div>'
           f'<div style="font-size:24px;font-weight:700;color:#f85149;font-family:monospace;">{highest_risk_score}/100</div>'
           f'<div style="font-size:9px;color:#8b949e;margin-top:4px;">BK Fragility Score · {highest_risk_label}</div>'
           if use_fragility_risk else
           f'<div style="font-size:18px;font-weight:700;color:#f85149;font-family:monospace;">{worst_asset["name"]}</div>'
           f'<div style="font-size:24px;font-weight:700;color:#f85149;font-family:monospace;">{worst_asset["ret_1m"]*100:+.1f}%</div>'
           f'<div style="font-size:9px;color:#8b949e;margin-top:4px;">Rolling 1M Return (21 trading days)</div>')
        + f'</div>'
        f'<div class="fc">'
        f'<div class="lbl" style="margin-bottom:8px;">INSTRUMENTS WITH RISING VOL</div>'
        f'<div style="font-size:32px;font-weight:700;color:#e3b341;font-family:monospace;">{vol_count}</div>'
        f'<div style="font-size:9px;color:#8b949e;margin-top:4px;">of {vol_n} with Vol 21D shown</div>'
        f'<div style="font-size:8px;color:#8b949e;font-family:monospace;margin-top:2px;">Rising = Vol 21D / Vol 1M ago &ge; 1.10 (Risk tab rule)</div>'
        f'</div>'
        f'</div>'
        # Full backtest in Edge tab
        + _build_edge_backtest(backtest_data)   # shows "Backtest unavailable: <reason>" when empty
        # Model transparency note
        + f'<div style="background:#161b22;border:1px solid #30363d;border-radius:10px;padding:16px 20px;margin:16px 0;">'
        + f'<div style="font-size:10px;font-weight:700;letter-spacing:2px;color:#8b949e;margin-bottom:10px;">MODELS ON THIS PAGE</div>'
        + f'<div style="font-size:11px;color:#e6edf3;line-height:2.2;">'
        + f'<strong style="color:#58a6ff;">1. Regime-Weighted Framework Output (Illustrative)</strong> &mdash; LIVE. '
        + f'Risk Appetite Score = Regime(35%) + Fragility Inv(30%) + Fear &amp; Greed(20%) + Vol Inv(15%); '
        + f'its F&amp;G input keeps the earlier VIXY volatility component ({_fg_ras}; displayed F&amp;G {_fg_score}). '
        + f'Drives bucket weights. Highest composite score per bucket selected by BK Composite Score (5-factor composite on Intel tab).<br>'
        + f'<strong style="color:#58a6ff;">2. Regime Allocation Backtest</strong> &mdash; IN-SAMPLE RESULT. '
        + f'Simplified 6-instrument model with monthly rebalancing, {_backtest_period_text(backtest_data)["period"]} '
        + f'({_backtest_period_text(backtest_data)["years"]} years). '
        + f'Six-instrument in-sample model with monthly weight resets; not a replica of the live RAS model.<br>'
        + f'<strong style="color:#e3b341;">Status:</strong> '
        + f'RAS allocation is live but not yet backtested as a full {_n_rankable}-instrument model. '
        + f'The backtest above is in-sample and uses six instruments only.'
        + f'</div></div>'
        + f'<div style="font-size:9px;color:#8b949e;font-family:monospace;line-height:1.8;">'
        + f'Edge = regime-aware portfolio intelligence &#183; '
        + f'Allocation shifts automatically as market regime changes &#183; '
        + f'For informational purposes only &#183; Not investment advice &#183; Past performance not indicative of future results'
        + f'</div>'
    )

    # ══ TAB 9: RESEARCH DIRECTIONS ═══════════════════════════════════════════
    future_tab = (
        f'<div style="max-width:900px;margin:0 auto;">'
        f'<div style="background:linear-gradient(135deg,#1c2128,#161b22);border:1px solid #30363d;'
        f'border-radius:12px;padding:28px 32px;margin-bottom:20px;">'
        f'<div style="font-size:10px;font-weight:700;letter-spacing:3px;color:#58a6ff;text-transform:uppercase;margin-bottom:8px;">Open Questions</div>'
        f'<div style="font-size:22px;font-weight:700;color:#e6edf3;margin-bottom:8px;">Research Directions</div>'
        f'<div style="font-size:13px;color:#8b949e;line-height:1.7;">'
        f'Analytical questions this framework has not yet answered. Each section below identifies a research gap, '
        f'the methodology being explored, and what evidence would be needed to validate it.'
        f'</div></div>'

        # ── 1. Portfolio Construction ──────────────────────────────────────
        f'<div style="background:#161b22;border:1px solid #30363d;border-radius:10px;padding:24px 28px;margin-bottom:16px;">'
        f'<div style="display:flex;align-items:center;gap:12px;margin-bottom:14px;">'
        f'<div style="width:36px;height:36px;border-radius:8px;background:#0d2318;border:1px solid #238636;'
        f'display:flex;align-items:center;justify-content:center;font-size:16px;">&#9878;</div>'
        f'<div>'
        f'<div style="font-size:9px;font-weight:700;letter-spacing:2px;color:#3fb950;text-transform:uppercase;">Research Area 1</div>'
        f'<div style="font-size:16px;font-weight:700;color:#e6edf3;">Portfolio Construction Under Regime Constraints</div>'
        f'</div></div>'
        f'<div style="display:grid;grid-template-columns:1fr 1fr;gap:10px;">'
        + ''.join(
            f'<div style="background:#1c2128;border:1px solid #21262d;border-radius:6px;padding:12px 14px;">'
            f'<div style="font-size:10px;font-weight:700;color:#58a6ff;margin-bottom:4px;">{title}</div>'
            f'<div style="font-size:11px;color:#8b949e;line-height:1.6;">{desc}</div></div>'
            for title, desc in [
                ("Does regime-conditioned mean-variance outperform unconditional?", "Research question: does applying Markowitz within each regime state produce better risk-adjusted outcomes than a single static frontier?"),
                ("Does risk parity hold up in Stressed regimes?", "Equal risk contribution weighting tends to concentrate in low-vol assets. Exploring whether this is protective or deceptive in crisis."),
                ("What is the rebalancing frequency that maximises Sharpe net of costs?", "Monthly vs quarterly vs threshold-based rebalancing. Transaction cost sensitivity across different regime states."),
                ("How much does correlation structure change between Calm and Stressed?", "Rolling 60/120-day correlation matrix. Hypothesis: diversification degrades precisely when it is needed most."),
                ("Does beta to benchmark vary predictably with fragility score?", "Exploring time-varying beta using 63/126-day windows against SPY and AGG. Is rising beta a leading fragility indicator?"),
                ("What is the marginal value of adding a new bucket to the RAS model?", "Current model has 6 buckets. Research question: does adding Alts or Crypto change regime-adjusted Sharpe materially?"),
            ]
        )
        + f'</div></div>'

        # ── 2. Signal Research ─────────────────────────────────────────────
        f'<div style="background:#161b22;border:1px solid #30363d;border-radius:10px;padding:24px 28px;margin-bottom:16px;">'
        f'<div style="display:flex;align-items:center;gap:12px;margin-bottom:14px;">'
        f'<div style="width:36px;height:36px;border-radius:8px;background:#0d1a2d;border:1px solid #1f6feb;'
        f'display:flex;align-items:center;justify-content:center;font-size:16px;">&#9654;</div>'
        f'<div>'
        f'<div style="font-size:9px;font-weight:700;letter-spacing:2px;color:#58a6ff;text-transform:uppercase;">Research Area 2</div>'
        f'<div style="font-size:16px;font-weight:700;color:#e6edf3;">Cross-Asset Signal Persistence</div>'
        f'</div></div>'
        f'<div style="display:grid;grid-template-columns:1fr 1fr;gap:10px;">'
        + ''.join(
            f'<div style="background:#1c2128;border:1px solid #21262d;border-radius:6px;padding:12px 14px;">'
            f'<div style="font-size:10px;font-weight:700;color:#58a6ff;margin-bottom:4px;">{title}</div>'
            f'<div style="font-size:11px;color:#8b949e;line-height:1.6;">{desc}</div></div>'
            for title, desc in [
                ("Does 12-1 momentum persist within the BK universe?", f"Cross-sectional momentum ranking across {N_INSTRUMENTS} instruments. Research question: does the signal decay faster in high-fragility regimes?"),
                ("Do cointegrated pairs offer regime-independent return?", "Exploring EWJ/EFA, GLD/SLV and similar pairs. Hypothesis: spread mean-reversion weakens during Crisis regime."),
                ("Does RSI divergence from price predict reversal at the asset-class level?", "Mean-reversion screening. Quantifying false positive rate across regime states."),
                ("How much of the BK GREEN signal decays within 5 trading days?", "Signal half-life analysis. Measuring whether composite scores lead or lag price by regime."),
                ("Is COT commercial positioning a leading indicator for commodity fragility?", "Exploring CFTC data for crude, gold, wheat. Hypothesis: extreme commercial short correlates with fragility spikes."),
                ("Do earnings surprise magnitudes vary with the fragility score?", "Exploring whether HIGH fragility periods coincide with larger post-earnings moves. Potential volatility timing signal."),
            ]
        )
        + f'</div></div>'

        # ── 3. Regime Detection ────────────────────────────────────────────
        f'<div style="background:#161b22;border:1px solid #30363d;border-radius:10px;padding:24px 28px;margin-bottom:16px;">'
        f'<div style="display:flex;align-items:center;gap:12px;margin-bottom:14px;">'
        f'<div style="width:36px;height:36px;border-radius:8px;background:#2d1f06;border:1px solid #e3b341;'
        f'display:flex;align-items:center;justify-content:center;font-size:16px;">&#128161;</div>'
        f'<div>'
        f'<div style="font-size:9px;font-weight:700;letter-spacing:2px;color:#e3b341;text-transform:uppercase;">Research Area 3</div>'
        f'<div style="font-size:16px;font-weight:700;color:#e6edf3;">Regime Detection Accuracy &amp; Transition Lead Time</div>'
        f'</div></div>'
        f'<div style="display:grid;grid-template-columns:1fr 1fr;gap:10px;">'
        + ''.join(
            f'<div style="background:#1c2128;border:1px solid #21262d;border-radius:6px;padding:12px 14px;">'
            f'<div style="font-size:10px;font-weight:700;color:#e3b341;margin-bottom:4px;">{title}</div>'
            f'<div style="font-size:11px;color:#8b949e;line-height:1.6;">{desc}</div></div>'
            for title, desc in [
                ("How early does HMM detect regime transitions vs GMM?", "Comparing HMM and GMM lead times on the 2020 and 2022 episodes. Research question: which model minimises false positives?"),
                ("Does a 3-state model outperform a 2-state model in real time?", "Current model uses 3 states. Exploring whether adding a 4th (Recovery) state improves out-of-sample transition accuracy."),
                ("What is the false positive rate for transition risk flags?", "Currently flagged as Elevated when models disagree. Measuring how often this precedes actual regime change vs mean-reverts."),
                ("Does analyst consensus data lead or lag the regime signal?", "Exploring yfinance consensus ratios as a sentiment crosscheck on HMM/GMM regime classification."),
                ("Can macro event timing improve regime change probability estimates?", "FOMC, CPI, NFP dates as covariates in regime transition probabilities. Do they add explanatory power?"),
                ("Is the current 3-model consensus robust to instrument universe changes?", "Testing whether adding or removing asset classes materially shifts regime classification on historical episodes."),
            ]
        )
        + f'</div></div>'

        # ── 4. Fragility Model ─────────────────────────────────────────────
        f'<div style="background:#161b22;border:1px solid #30363d;border-radius:10px;padding:24px 28px;margin-bottom:16px;">'
        f'<div style="display:flex;align-items:center;gap:12px;margin-bottom:14px;">'
        f'<div style="width:36px;height:36px;border-radius:8px;background:#2d0a1e;border:1px solid #da3633;'
        f'display:flex;align-items:center;justify-content:circle;font-size:16px;">&#9654;</div>'
        f'<div>'
        f'<div style="font-size:9px;font-weight:700;letter-spacing:2px;color:#f85149;text-transform:uppercase;">Research Area 4</div>'
        f'<div style="font-size:16px;font-weight:700;color:#e6edf3;">Fragility Score Validation &amp; Factor Decomposition</div>'
        f'</div></div>'
        f'<div style="display:grid;grid-template-columns:1fr 1fr;gap:10px;">'
        + ''.join(
            f'<div style="background:#1c2128;border:1px solid #21262d;border-radius:6px;padding:12px 14px;">'
            f'<div style="font-size:10px;font-weight:700;color:#f85149;margin-bottom:4px;">{title}</div>'
            f'<div style="font-size:11px;color:#8b949e;line-height:1.6;">{desc}</div></div>'
            for title, desc in [
                ("Does a high fragility score predict subsequent drawdown within 30 days?", "Core validation question. Measuring hit rate on score &gt; 70 → max drawdown &gt; 10% within 21 trading days."),
                ("Which fragility pillars are most predictive of drawdown vs volatility?", "Factor attribution: decomposing which of the six pillar components explains most of subsequent loss."),
                ("Is the current IC-derived pillar weighting optimal?", "Research question: does periodically re-deriving the walk-forward IC weights (vs. the current fixed 27.8/26.4/18.8/11.8/10.3/4.9% split) improve out-of-sample predictive power?"),
                ("Does fragility dispersion across asset classes predict regime transition?", "Hypothesis: rising cross-asset fragility dispersion (not just mean) is a leading regime indicator."),
                ("How does the fragility score behave for FX instruments excluded from display?", "FX is excluded from the fragility tab. Research question: does including it change the system-level fragility reading?"),
                ("Can the fragility score be extended to individual equities?", "Current model is ETF/index-based. Exploring whether pillar methodology transfers to single-stock screening."),
            ]
        )
        + f'</div></div>'

        # Footer note
        f'<div style="text-align:center;padding:16px;font-size:10px;color:#4a5568;font-family:monospace;">'
        f'Research questions only &#183; No conclusions implied &#183; All analysis uses Yahoo Finance data &#183; Scope subject to revision'
        f'</div>'
        f'</div>'
    )

    # ══ TAB 8: ABOUT ══════════════════════════════════════════════════════════
    about_tab = (
        f'<div style="max-width:800px;margin:0 auto;">'
        # Header
        f'<div style="background:linear-gradient(135deg,#1c2128,#161b22);border:1px solid #30363d;'
        f'border-radius:12px;padding:32px;margin-bottom:20px;text-align:center;">'
        f'<div style="width:80px;height:80px;border-radius:50%;background:linear-gradient(135deg,#58a6ff,#3fb950);'
        f'margin:0 auto 16px;display:flex;align-items:center;justify-content:center;">'
        f'<div style="font-size:28px;font-weight:700;color:#fff;font-family:monospace;">BK</div></div>'
        f'<div style="font-size:22px;font-weight:700;color:#e6edf3;font-family:monospace;letter-spacing:1px;">Bhavesh Kamdar</div>'
        f'<div style="font-size:12px;color:#58a6ff;margin-top:6px;letter-spacing:2px;text-transform:uppercase;">FRM · CQF · Risk Manager</div>'
        f'</div>'
        # Philosophy
        f'<div class="fc" style="margin-bottom:14px;">'
        f'<div class="lbl" style="margin-bottom:12px;">INVESTMENT PHILOSOPHY</div>'
        f'<div style="font-size:13px;color:#e6edf3;line-height:1.9;">'
        f'<em style="color:#58a6ff;">"Risk is not something to be avoided — it is something to be understood, '
        f'measured and navigated. After 25 years managing risk across global asset management firms, '
        f'I have seen every market cycle, every crisis and every recovery. The pattern is always the same: '
        f'fragility builds slowly, then breaks suddenly."</em>'
        f'</div>'
        f'<div style="font-size:12px;color:#8b949e;margin-top:16px;line-height:1.8;">'
        f'Bhavesh Kamdar is a senior risk professional with 25 years of experience in global asset management, '
        f'spent building risk frameworks across equities, fixed income, commodities, and alternatives.<br><br>'
        f'Holding both the Financial Risk Manager (FRM) designation and the Certificate in Quantitative Finance (CQF), '
        f'Bhavesh combines deep quantitative expertise with practical investment risk management experience '
        f'across equities, fixed income, commodities and alternatives.<br><br>'
        f'The BK Fragility Framework was born from a simple observation: traditional risk models measure volatility '
        f'after it has arrived. Bhavesh built the framework to detect structural vulnerability before it crystallises into loss.</div>'
        f'</div>'

        # ── Related: AI Pulse page ───────────────────────────────────────────
        f'<div class="fc" style="margin-bottom:14px;">'
        f'<div class="lbl" style="margin-bottom:8px;">RELATED</div>'
        f'<div style="font-size:12px;color:#8b949e;line-height:1.7;">'
        f'<a href="ai.html" style="color:#58a6ff;text-decoration:none;font-weight:700;">AI Pulse &rarr;</a>'
        f'<br>Daily-refreshed AI-markets equity/credit basket, plus manually curated private-company '
        f'valuations and circular-deal tracking.'
        f'</div></div>'

        # ── Data Infrastructure ──────────────────────────────────────────────────
        f'<div class="fc" style="margin-bottom:14px;">'
        f'<div class="lbl" style="margin-bottom:8px;">DATA INFRASTRUCTURE</div>'
        f'<div style="font-size:12px;color:#8b949e;line-height:1.7;">'
        f'Every instrument on this dashboard &mdash; currently {N_INSTRUMENTS} &mdash; is sourced from a single, '
        f'centrally-maintained data layer with one instrument registry, rather than several independently-maintained pipelines. '
        f'This replaced an earlier setup where different parts of the dashboard (including the Fragility engine) each handled '
        f'price history, corporate-action adjustments, and data cleaning separately. '
        f'The migration was validated by comparing every affected instrument&#39;s output against its prior production value '
        f'before going live, not assumed to match. '
        f'Price data uses dividend- and split-adjusted closes uniformly across all instrument types.'
        f'</div></div>'

        # ── D-05: Six disclosure blocks ────────────────────────────────────────
        f'<div style="margin-top:24px;display:flex;flex-direction:column;gap:12px;">'

        # 1. Nature of this tool
        f'<div style="background:#161b22;border:1px solid #30363d;border-radius:8px;padding:16px 20px;">'
        f'<div style="font-size:9px;font-weight:700;letter-spacing:2px;color:#8b949e;text-transform:uppercase;margin-bottom:8px;">1. Nature of This Tool</div>'
        f'<div style="font-size:11px;color:#8b949e;line-height:1.8;">'
        f'This dashboard is a <strong style="color:#e6edf3;">personal, non-commercial research project</strong>. '
        f'It is built and maintained by Bhavesh Kamdar for private analytical use. '
        f'It is not a financial product, not a regulated service, and is not offered commercially to any third party.'
        f'</div></div>'

        # 2. No investment advice
        f'<div style="background:#161b22;border:1px solid #30363d;border-radius:8px;padding:16px 20px;">'
        f'<div style="font-size:9px;font-weight:700;letter-spacing:2px;color:#8b949e;text-transform:uppercase;margin-bottom:8px;">2. Not Investment Advice</div>'
        f'<div style="font-size:11px;color:#8b949e;line-height:1.8;">'
        f'Nothing on this dashboard constitutes investment advice, a solicitation to buy or sell any security, '
        f'or a recommendation of any investment strategy. '
        f'All content is <strong style="color:#e6edf3;">observational and descriptive</strong> — it describes what the models output, '
        f'not what any person should do with their capital.'
        f'</div></div>'

        # 3. Model outputs are not predictions
        f'<div style="background:#161b22;border:1px solid #30363d;border-radius:8px;padding:16px 20px;">'
        f'<div style="font-size:9px;font-weight:700;letter-spacing:2px;color:#8b949e;text-transform:uppercase;margin-bottom:8px;">3. Model Outputs Are Not Predictions</div>'
        f'<div style="font-size:11px;color:#8b949e;line-height:1.8;">'
        f'Framework scores (fragility, regime, fear &amp; greed, composite) are <strong style="color:#e6edf3;">quantitative model outputs</strong> '
        f'derived from historical price and volume data. They describe current statistical conditions — '
        f'they do not predict future prices, returns, or market behaviour. '
        f'Past model performance is not indicative of future results.'
        f'</div></div>'

        # 4. Data limitations
        f'<div style="background:#161b22;border:1px solid #30363d;border-radius:8px;padding:16px 20px;">'
        f'<div style="font-size:9px;font-weight:700;letter-spacing:2px;color:#8b949e;text-transform:uppercase;margin-bottom:8px;">4. Data Limitations</div>'
        f'<div style="font-size:11px;color:#8b949e;line-height:1.8;">'
        f'Price and volume data is sourced from Yahoo Finance via yfinance. '
        f'Data may contain errors, gaps, stale prices, or corporate-action anomalies '
        f'(the download step re-fetches a ticker\'s full history when it detects a corporate-action step). '
        f'<strong style="color:#e6edf3;">No warranty is made as to data accuracy or completeness.</strong>'
        f'</div></div>'

        # 5. No commercial relationship
        f'<div style="background:#161b22;border:1px solid #30363d;border-radius:8px;padding:16px 20px;">'
        f'<div style="font-size:9px;font-weight:700;letter-spacing:2px;color:#8b949e;text-transform:uppercase;margin-bottom:8px;">5. No Commercial Relationship</div>'
        f'<div style="font-size:11px;color:#8b949e;line-height:1.8;">'
        f'This tool is not affiliated with, endorsed by, or sponsored by any employer or institution. '
        f'It is developed independently in a personal capacity. '
        f'<strong style="color:#e6edf3;">No subscription, payment, or commercial arrangement exists or is offered.</strong>'
        f'</div></div>'

        # 6. Personal use only
        f'<div style="background:#161b22;border:1px solid #30363d;border-radius:8px;padding:16px 20px;">'
        f'<div style="font-size:9px;font-weight:700;letter-spacing:2px;color:#8b949e;text-transform:uppercase;margin-bottom:8px;">6. Personal Use Only</div>'
        f'<div style="font-size:11px;color:#8b949e;line-height:1.8;">'
        f'This dashboard is hosted publicly solely for technical convenience (GitHub Pages). '
        f'It is <strong style="color:#e6edf3;">not distributed, marketed, or promoted</strong> to any audience. '
        f'Any person accessing it does so for their own information and takes sole responsibility for any use they make of the content.'
        f'</div></div>'

        f'</div>'  # close disclosure blocks container

        f'</div>'
    )


    # ══ ASSEMBLE HTML ══════════════════════════════════════════════════════════
    mn="" if market_open else ' <span style="color:#e3b341;font-size:10px;">&#9888; Markets closed</span>'

    css=(":root{--bg:#0d1117;--ca:#161b22;--dk:#21262d;--br:#30363d;--w:#e6edf3;--g:#8b949e;--ac:#58a6ff;}"
         "*{box-sizing:border-box;margin:0;padding:0;}"
         "body{background:var(--bg);color:var(--w);font-family:'Segoe UI',system-ui,sans-serif;font-size:13px;}"
         ".wrap{max-width:1400px;margin:0 auto;padding:16px 12px;}"
         ".hdr{background:var(--ca);border:1px solid var(--br);border-radius:8px;padding:18px 24px;"
         "margin-bottom:14px;display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:12px;}"
         ".logo{font-family:monospace;font-size:20px;font-weight:700;letter-spacing:2px;}"
         ".logo span{color:#3fb950;}"
         ".sub{font-size:10px;color:var(--g);letter-spacing:2px;margin-top:4px;}"
         ".badge{display:inline-flex;align-items:center;gap:6px;background:var(--dk);border:1px solid var(--br);"
         "border-radius:20px;padding:3px 10px;font-size:9px;font-family:monospace;color:var(--g);margin-top:6px;}"
         ".dot{width:6px;height:6px;border-radius:50%;background:#3fb950;animation:pulse 2s infinite;display:inline-block;}"
         "@keyframes pulse{0%,100%{opacity:1}50%{opacity:0.3}}"
         ".tabs{display:flex;gap:2px;margin-bottom:16px;border-bottom:3px solid var(--br);"
         "overflow-x:auto;-webkit-overflow-scrolling:touch;}"
         ".tb{padding:14px 22px;font-size:14px;font-weight:700;font-family:'Segoe UI',sans-serif;letter-spacing:0.3px;"
         "border:none;background:transparent;color:var(--g);cursor:pointer;flex-shrink:0;white-space:nowrap;"
         "border-bottom:3px solid transparent;margin-bottom:-3px;border-radius:6px 6px 0 0;transition:all 0.15s;}"
         ".tb:hover{color:var(--w);background:#1c2128;}"
         ".tb.on{color:var(--ac);border-bottom:3px solid var(--ac);background:#1c2128;}"
         ".tab{display:none;}.tab.on{display:block;}"
         ".tbar{display:flex;align-items:center;gap:12px;background:var(--ca);border:1px solid var(--br);"
         "border-radius:8px;padding:12px 24px;margin-bottom:14px;flex-wrap:wrap;}"
         ".lbl{font-size:9px;color:var(--g);letter-spacing:1px;text-transform:uppercase;margin-bottom:6px;}"
         ".pill{padding:4px 14px;border-radius:20px;font-size:11px;font-weight:700;font-family:monospace;letter-spacing:1px;}"
         ".dvdr{width:1px;height:40px;background:var(--br);margin:0 8px;}"
         ".rb{display:flex;gap:20px;}"
         ".ri{text-align:center;}"
         ".rn{font-size:22px;font-weight:700;font-family:monospace;}"
         ".rl{font-size:9px;color:var(--g);letter-spacing:1px;margin-top:2px;}"
         ".gl{display:grid;grid-template-columns:1fr 1fr;gap:14px;margin-bottom:14px;}"
         "@media(max-width:700px){.gl{grid-template-columns:1fr;}}"
         ".gc{background:var(--ca);border:1px solid var(--br);border-radius:8px;padding:16px 18px;}"
         ".gt{font-size:9px;font-weight:700;letter-spacing:2px;color:var(--g);margin-bottom:12px;"
         "display:flex;align-items:center;gap:8px;text-transform:uppercase;}"
         ".gd{width:8px;height:8px;border-radius:50%;display:inline-block;}"
         ".tw{background:var(--ca);border:1px solid var(--br);border-radius:8px;overflow-x:auto;}"
         "table{width:100%;border-collapse:collapse;font-size:12px;}"
         "th{background:#1c2128;padding:10px 8px;font-size:9px;letter-spacing:1px;text-transform:uppercase;"
         "color:var(--g);font-family:monospace;white-space:nowrap;border-bottom:2px solid var(--br);}"
         "th:first-child{text-align:left;padding-left:14px;}"
         "td{padding:7px 8px;border-bottom:1px solid var(--br);white-space:nowrap;}"
         "tr:last-child td{border-bottom:none;}"
         "tr:hover td{background:#1c2128;}"
         "td.an{text-align:left;padding-left:14px;color:var(--w);min-width:150px;}"
         "td.tk{font-family:monospace;font-size:10px;color:var(--g);font-weight:700;}"
         "td.num{font-family:monospace;text-align:right;}"
         "td.sig{font-family:monospace;font-size:10px;text-align:center;}"
         ".ps{color:#3fb950;}.pl{color:#7ee787;}.ng{color:#ff7b72;}.nr{color:#f85149;}"
         ".am{color:#e3b341;}.gr{color:#8b949e;}"
         ".sg{color:#3fb950;}.sa{color:#e3b341;}.sr{color:#f85149;}"
         "tr.sh td{background:#1c2128;font-size:9px;font-weight:700;letter-spacing:2px;"
         "text-transform:uppercase;color:var(--ac);padding:8px 14px;border-top:2px solid var(--br);}"
         "tr.bk-accordion-header{cursor:pointer;user-select:none;}"
         "tr.bk-accordion-header:hover td{background:#222840;}"
         ".bk-accordion-icon{display:inline-block;width:12px;margin-right:8px;color:#7a8499;font-size:10px;}"
         ".bk-accordion-summary{margin-left:14px;font-size:9px;color:#9aa3b8;font-weight:400;"
         "letter-spacing:0;text-transform:none;}"
         ".bk-accordion-count{margin-left:6px;font-size:9px;color:#7a8499;font-weight:400;"
         "letter-spacing:0;text-transform:none;}"
         ".bk-accordion-hint{float:right;font-size:9px;color:#4a5568;font-style:italic;font-weight:400;"
         "letter-spacing:0;text-transform:none;}"
         ".bk-acc-controls{margin:0 0 8px 0;display:flex;gap:6px;}"
         ".bk-acc-btn{font-size:10px;padding:4px 12px;background:#1a1f2e;color:#9aa3b8;"
         "border:1px solid #2a3040;border-radius:3px;cursor:pointer;font-family:monospace;}"
         ".bk-acc-btn:hover{background:#222840;color:#c8cfe0;}"
         ".vc{background:var(--ca);border:1px solid;border-radius:8px;padding:14px 20px;text-align:center;min-width:140px;}"
         ".vn{font-size:26px;font-weight:700;font-family:monospace;}"
         ".vl{font-size:9px;font-weight:700;letter-spacing:1px;margin-top:4px;}"
         ".vs{font-size:9px;color:var(--g);margin-top:2px;}"
         ".fc{background:var(--ca);border:1px solid var(--br);border-radius:8px;padding:16px 20px;}"
         ".footer{margin-top:14px;padding:12px 0;border-top:1px solid var(--br);"
         "display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px;}"
         ".fn{font-size:9px;color:var(--g);line-height:1.9;font-family:monospace;}"
         ".fb{font-size:20px;font-weight:700;letter-spacing:-1px;font-family:monospace;}"
         ".fs{font-size:9px;color:var(--g);margin-top:2px;}"
         "@media(max-width:600px){"
         ".logo{font-size:15px;}.hdr{padding:12px 16px;}.wrap{padding:10px 8px;}"
         "th,td{padding:5px 6px;font-size:11px;}td.an{min-width:100px;}"
         ".tb{padding:10px 14px;font-size:11px;font-weight:700;}.rn{font-size:16px;}}")

    return (
        "<!DOCTYPE html><html lang='en'><head>"
        "<meta charset='UTF-8'>"
        "<meta name='viewport' content='width=device-width,initial-scale=1'>"
        "<!-- auto-refresh disabled for institutional use -->"
        "<title>BK Market Dashboard</title>"
        + (f"<script async src='https://www.googletagmanager.com/gtag/js?id={GA}'></script>"
           f"<script>window.dataLayer=window.dataLayer||[];function gtag(){{dataLayer.push(arguments);}}"
           f"gtag('js',new Date());gtag('config','{GA}');</script>" if GA else "<!-- GA not configured -->")
        + f"<style>{css}</style>"
        + "</head><body><div class='wrap'>"
        + "<div class='hdr'><div>"
        + "<div class='logo'>BKIQ <span>MARKETS</span></div>"
        + f"<div class='sub'>{N_INSTRUMENTS}-INSTRUMENT UNIVERSE &nbsp;&#183;&nbsp; Daily snapshot</div>"
        + f"<div class='badge'><span class='dot'></span> Last updated: {date_str}</div>"
        + "</div><div style='text-align:right;'>"
        f"<div style='font-family:monospace;font-size:13px;color:#e6edf3;font-weight:600;'>{date_str}</div>"
        f"<div style='font-size:9px;color:#8b949e;margin-top:4px;'>Updated daily after the US close. Price date: {_price_date_txt}{mn}</div>"
        "</div></div>"
        "<div class='tabs'>"
        "<button class='tb on' onclick=\"sw('intel',this)\">Intel</button>"
        "<button class='tb' onclick=\"sw('perf',this)\">Performance</button>"
        "<button class='tb' onclick=\"sw('risk',this)\">Risk</button>"
        "<button class='tb' onclick=\"sw('frag',this)\">Fragility</button>"
        "<button class='tb' onclick=\"sw('analysis',this)\">Analysis</button>"
        "<button class='tb' onclick=\"sw('regime',this)\">Regime</button>"
        "<button class='tb' onclick=\"sw('edge',this)\">Edge</button>"
        "<button class='tb' onclick=\"sw('about',this)\">About</button>"
        "<button class='tb' onclick=\"sw('future',this)\">Research</button>"
        "<a class='tb' href='ai.html' style='text-decoration:none;display:inline-flex;align-items:center;'>AI Pulse &rarr;</a>"
        "</div>"
        + _health_strip
        + f"<div id='t-intel' class='tab on'>{summary_tab}</div>"
        f"<div id='t-perf' class='tab'>{perf}</div>"
        f"<div id='t-risk' class='tab'>{risk}</div>"
        f"<div id='t-frag' class='tab'>{frag}</div>"
        f"<div id='t-analysis' class='tab'>{analysis_tab}</div>"
        f"<div id='t-regime' class='tab'>{regime_tab}</div>"
        f"<div id='t-edge' class='tab'>{edge_tab}</div>"
        f"<div id='t-about' class='tab'>{about_tab}</div>"
        f"<div id='t-future' class='tab'>{future_tab}</div>"
        "<div class='footer'><div class='fn'>"
        "Returns are price return in USD (ETF prices) &#183; FX returns reflect USD rate changes &#183; Trend = 20-day normalised sparkline<br>"
        "Signal: Self-relative to each instrument's own drawdown history (P10/P30 = red/amber) &#183; falls back to RED &lt; &#8722;15% / AMBER &#8722;15% to &#8722;7% / GREEN &gt; &#8722;7% only when history is thin (&lt;14mo)<br>"
        + SIGNAL_SERIES_NOTE + "<br>"
        "Fragility: CRITICAL &#8805;70 &#183; ELEVATED 55&#8211;69 &#183; WATCH 40&#8211;54 &#183; LOW &lt;40 &#183; BK Fragility Framework<br>"
        ""
        f"Generated: {gen_ts} SGT &#183; Prices to {_price_as_of_txt} &#183; Prices via Yahoo Finance &#183; Updated daily after the US close"
        "</div><div style='text-align:right;'>"
        "<div class='fb'>BK</div>"
        "<div class='fs'>Risk Research &#183; Singapore</div>"
        "</div></div></div>"
        "<script>"
        "function sw(n,b){"
        "document.querySelectorAll('.tab').forEach(t=>t.classList.remove('on'));"
        "document.querySelectorAll('.tb').forEach(x=>x.classList.remove('on'));"
        "document.getElementById('t-'+n).classList.add('on');b.classList.add('on');}"
        "function bkSetState(h,state){"
        "  var section=h.closest('.bk-accordion-section');"
        "  var rows=section?section.querySelectorAll('.bk-accordion-body'):[];"
        "  var icon=h.querySelector('.bk-accordion-icon');"
        "  var open=(state==='open');"
        "  rows.forEach(function(r){r.style.display=open?'':'none';});"
        "  if(icon){icon.innerHTML=open?'\\u25BC':'\\u25B6';}"
        "  try{sessionStorage.setItem('bk_acc_'+h.dataset.key,state);}catch(e){}"
        "}"
        "function bkInitAccordions(){"
        "  document.querySelectorAll('tr.bk-accordion-header').forEach(function(h){"
        "    var saved='closed';try{saved=sessionStorage.getItem('bk_acc_'+h.dataset.key)||'closed';}catch(e){}"
        "    bkSetState(h,saved);"
        "    h.addEventListener('click',function(){"
        "      var cur='closed';try{cur=sessionStorage.getItem('bk_acc_'+h.dataset.key)||'closed';}catch(e){}"
        "      bkSetState(h,cur==='open'?'closed':'open');"
        "    });"
        "  });"
        "}"
        "function bkSetAllAccordions(state,prefix){"
        "  document.querySelectorAll('tr.bk-accordion-header').forEach(function(h){"
        "    if(h.dataset.key && h.dataset.key.indexOf(prefix+'_')===0){bkSetState(h,state);}"
        "  });"
        "}"
        "document.addEventListener('DOMContentLoaded',bkInitAccordions);"
        "</script>"
        # ── D-06: Persistent footer strip ─────────────────────────────────────
        '<div style="position:fixed;bottom:0;left:0;right:0;z-index:9999;'
        'background:#0d1117;border-top:1px solid #30363d;'
        'padding:6px 16px;text-align:center;font-size:9px;color:#6e7681;font-family:monospace;'
        'letter-spacing:1px;">'
        'Personal research &nbsp;&middot;&nbsp; Not investment advice &nbsp;&middot;&nbsp; No commercial offering'
        '</div>'
        # Spacer so page content is not obscured by the fixed footer
        '<div style="height:28px;"></div>'
        "</body></html>"
    )


def send_email(html_body: str) -> bool:
    now      = datetime.now(SGT)
    date_str = now.strftime("%a %d %b %Y")
    subject  = f"BK Market Dashboard · Daily Brief · {date_str}"
    try:
        msg = MIMEMultipart("alternative")
        msg["Subject"] = subject
        msg["From"]    = SENDER_EMAIL
        msg["To"]      = RECIPIENT_EMAIL
        msg.attach(MIMEText(html_body, "html"))

        with smtplib.SMTP_SSL("smtp.gmail.com", 465) as server:
            server.login(SENDER_EMAIL, GMAIL_APP_PASS)
            server.sendmail(SENDER_EMAIL, RECIPIENT_EMAIL, msg.as_string())

        print(f"[Email]  Sent to {RECIPIENT_EMAIL}")
        return True

    except Exception as e:
        print(f"[Email]  ERROR: {e}")
        print("  Check SENDER_EMAIL, GMAIL_APP_PASS.")
        print("  Get an App Password at: myaccount.google.com > Security > App Passwords")
        return False


# ══════════════════════════════════════════════════════════════════════════════
#  POWERPOINT REPORT
# ══════════════════════════════════════════════════════════════════════════════

def render_pptx(df: pd.DataFrame, prices: pd.DataFrame, as_of: str, out_dir: str) -> str:
    try:
        from pptx import Presentation
        from pptx.util import Inches, Pt
        from pptx.dml.color import RGBColor
        from pptx.enum.text import PP_ALIGN
        from pptx.oxml.ns import qn
        from lxml import etree
    except ImportError:
        raise ImportError("python-pptx not installed. Run: pip install python-pptx")

    prs = Presentation()
    prs.slide_width  = Inches(13.33)
    prs.slide_height = Inches(7.5)
    blank = prs.slide_layouts[6]

    # ── Low-level helpers ────────────────────────────────────────────────────

    def _rgb(h: str) -> RGBColor:
        h = h.lstrip("#")
        return RGBColor(int(h[0:2], 16), int(h[2:4], 16), int(h[4:6], 16))

    def _set_bg(slide, h: str):
        fill = slide.background.fill
        fill.solid()
        fill.fore_color.rgb = _rgb(h)

    def _rect(slide, l, t, w, h, fill_h: str):
        shp = slide.shapes.add_shape(1, Inches(l), Inches(t), Inches(w), Inches(h))
        shp.fill.solid()
        shp.fill.fore_color.rgb = _rgb(fill_h)
        shp.line.fill.background()
        return shp

    def _txbox(slide, text, l, t, w, h,
               size=14, bold=False, color="e6edf3",
               align=PP_ALIGN.LEFT, italic=False):
        tb = slide.shapes.add_textbox(Inches(l), Inches(t), Inches(w), Inches(h))
        tf = tb.text_frame
        tf.word_wrap = False
        p = tf.paragraphs[0]
        p.alignment = align
        run = p.add_run()
        run.text = str(text)
        run.font.size = Pt(size)
        run.font.bold = bold
        run.font.italic = italic
        run.font.color.rgb = _rgb(color)
        run.font.name = "Calibri"

    def _set_cell(cell, text, bg_h="0d1117", fg_h="e6edf3",
                  size=10, bold=False, align=PP_ALIGN.CENTER):
        tc   = cell._tc
        tcPr = tc.get_or_add_tcPr()
        for child in list(tcPr):
            tag = child.tag.split("}")[-1]
            if tag in ("solidFill", "gradFill", "pattFill", "noFill"):
                tcPr.remove(child)
        sf = etree.SubElement(tcPr, qn("a:solidFill"))
        sr = etree.SubElement(sf, qn("a:srgbClr"))
        sr.set("val", bg_h.lstrip("#"))
        tf = cell.text_frame
        tf.word_wrap = False
        p  = tf.paragraphs[0]
        p.alignment = align
        p.clear()
        run = p.add_run()
        run.text = str(text)
        run.font.size = Pt(size)
        run.font.bold = bold
        run.font.color.rgb = _rgb(fg_h)
        run.font.name = "Calibri"

    # ── Cell color maps ──────────────────────────────────────────────────────

    def _cc_ret(v):
        if pd.isna(v): return "21262d", "8b949e"
        p = v * 100
        if p >=  3.0: return "065f46", "6ee7b7"
        if p >=  1.0: return "166534", "86efac"
        if p >=  0.0: return "1c3829", "bbf7d0"
        if p >= -1.0: return "3b1111", "fca5a5"
        if p >= -3.0: return "5a1a1a", "f87171"
        return "7f1d1d", "fca5a5"

    def _cc_vol(v):
        if pd.isna(v): return "21262d", "8b949e"
        p = v * 100
        if p > 30: return "7f1d1d", "fca5a5"
        if p > 18: return "78350f", "fde68a"
        return "14532d", "86efac"

    def _cc_dd(v):
        if pd.isna(v): return "21262d", "8b949e"
        p = v * 100
        if p < -15: return "7f1d1d", "fca5a5"
        if p <  -7: return "78350f", "fde68a"
        return "14532d", "86efac"

    def _cc_sharpe(v):
        if pd.isna(v): return "21262d", "8b949e"
        if v >  1.0: return "14532d", "86efac"
        if v >  0.0: return "78350f", "fde68a"
        return "7f1d1d", "fca5a5"

    def _cc_rag(label):
        rl = label.strip()
        if rl == "RED":   return "7f1d1d", "f87171"
        if rl == "AMBER": return "78350f", "fde68a"
        return "14532d", "86efac"

    def _fr(v):  return "—" if pd.isna(v) else f"{v*100:+.1f}%"
    def _frp(r, col):
        """Return cell text; yields show the bp change."""
        v, is_bp = _perf_value(r, col)
        return _bp_text(v, na="—") if is_bp else _fr(v)
    def _fp(v):  return "—" if pd.isna(v) else f"{v*100:.1f}%"
    def _fs(v):  return "—" if pd.isna(v) else f"{v:.2f}"

    # ── Sparkline image helper ────────────────────────────────────────────────

    def _sparkline_img(spark: list, rag_label: str, w_in=1.0, h_in=0.28) -> BytesIO | None:
        """Render a tiny sparkline as a PNG BytesIO for embedding in PPTX."""
        if not spark or len(spark) < 2:
            return None
        sp  = np.array(spark)
        col = "#3fb950" if sp[-1] >= 0 else "#f85149"
        fig2, ax2 = plt.subplots(figsize=(w_in, h_in), facecolor="#0d1117")
        ax2.set_facecolor("#0d1117")
        mn, mx = sp.min(), sp.max()
        rng    = mx - mn if mx != mn else 1.0
        xs     = np.arange(len(sp))
        zero_y = (0 - mn) / rng  # normalised 0-line position
        zero_y = np.clip(zero_y, 0, 1)
        sp_n   = (sp - mn) / rng
        ax2.fill_between(xs, zero_y, sp_n,
                         where=(sp_n >= zero_y), color="#3fb950", alpha=0.25, linewidth=0)
        ax2.fill_between(xs, zero_y, sp_n,
                         where=(sp_n < zero_y),  color="#f85149", alpha=0.25, linewidth=0)
        ax2.plot(xs, sp_n, color=col, linewidth=1.2)
        ax2.axhline(zero_y, color="#8b949e", linewidth=0.4, alpha=0.6)
        ax2.set_xlim(0, len(sp) - 1)
        ax2.set_ylim(-0.05, 1.05)
        ax2.axis("off")
        fig2.subplots_adjust(left=0, right=1, top=1, bottom=0)
        buf2 = BytesIO()
        fig2.savefig(buf2, format="png", dpi=120, bbox_inches="tight", facecolor="#0d1117")
        plt.close(fig2)
        buf2.seek(0)
        return buf2

    # Market open flag
    market_open = bool(df["market_open"].iloc[0]) if "market_open" in df.columns else True

    # ── Shared slide header ──────────────────────────────────────────────────

    def _slide_header(slide, title, subtitle):
        _set_bg(slide, "0d1117")
        _rect(slide, 0, 0, 13.33, 0.07, "58a6ff")
        _rect(slide, 0, 0.07, 13.33, 0.73, "161b22")
        _txbox(slide, title, 0.3, 0.10, 9.5, 0.44, size=20, bold=True, color="e6edf3")
        _txbox(slide, subtitle, 0.3, 0.52, 9.5, 0.26, size=10, color="8b949e")
        _txbox(slide, as_of, 10.2, 0.28, 2.9, 0.30,
               size=10, color="4b5563", align=PP_ALIGN.RIGHT)

    # ── Chart helpers ────────────────────────────────────────────────────────

    def _ytd_chart_img(ytd_slice: pd.DataFrame) -> BytesIO:
        """Render a YTD bar chart for a subset of instruments."""
        n = len(ytd_slice)
        fig_h = max(3.5, n * 0.22)
        fig, ax = plt.subplots(figsize=(12.5, fig_h), facecolor="#0d1117")
        ax.set_facecolor("#161b22")
        bar_colors = ["#f85149" if v < 0 else "#3fb950" for v in ytd_slice["ret_ytd"]]
        bars = ax.barh(ytd_slice["name"], ytd_slice["ret_ytd"] * 100,
                       color=bar_colors, edgecolor="none", height=0.72)
        for bar, val in zip(bars, ytd_slice["ret_ytd"] * 100):
            xpos = val + (0.4 if val >= 0 else -0.4)
            ax.text(xpos, bar.get_y() + bar.get_height() / 2,
                    f"{val:+.1f}%", va="center",
                    ha="left" if val >= 0 else "right",
                    color="#e6edf3", fontsize=9, fontweight="bold")
        ax.axvline(0, color="#8b949e", linewidth=0.8)
        ax.set_xlabel("YTD Return (%)", color="#8b949e", fontsize=10)
        ax.tick_params(colors="#8b949e", labelsize=9)
        for sp in ax.spines.values(): sp.set_edgecolor("#30363d")
        ax.grid(axis="x", color="#21262d", linewidth=0.5, alpha=0.7)
        fig.tight_layout(pad=0.5)
        buf = BytesIO()
        fig.savefig(buf, format="png", dpi=150, bbox_inches="tight", facecolor="#0d1117")
        plt.close(fig)
        buf.seek(0)
        return buf

    def _risk_scatter_img():
        from matplotlib.lines import Line2D
        plot_df = df.dropna(subset=["vol_20d", "sharpe"]).copy()
        fig, ax = plt.subplots(figsize=(12.5, 5.8), facecolor="#0d1117")
        ax.set_facecolor("#161b22")
        color_map = {"RED": "#f85149", "AMBER": "#e3b341", "GREEN": "#3fb950"}

        # Clip axes to keep chart readable — outliers plotted at boundary with annotation
        VOL_MAX   = 75.0   # cap x-axis at 75% vol
        SHARPE_MIN = -4.0  # cap y-axis at -4 Sharpe

        for _, row in plot_df.iterrows():
            rag = row["rag_label"].strip()
            c   = color_map.get(rag, "#8b949e")
            sz  = max(40, min(350, abs(row["max_dd"]) * 1800)) if not pd.isna(row["max_dd"]) else 60
            vol_x   = min(row["vol_20d"] * 100, VOL_MAX * 0.97)
            sharpe_y = max(row["sharpe"], SHARPE_MIN * 0.97)
            ax.scatter(vol_x, sharpe_y,
                       s=sz, color=c, alpha=0.75, edgecolors="#30363d", linewidths=0.5)
            ax.annotate(row["ticker"],
                        (vol_x, sharpe_y),
                        fontsize=7, color="#e6edf3", alpha=0.85,
                        xytext=(4, 4), textcoords="offset points")
        ax.axhline(0, color="#8b949e", linestyle="--", linewidth=0.8, alpha=0.5)
        ax.axhline(1, color="#3fb950", linestyle=":", linewidth=0.8, alpha=0.4)
        ax.set_xlim(0, VOL_MAX)
        ax.set_ylim(SHARPE_MIN, ax.get_ylim()[1])
        ax.set_xlabel("Volatility 21D Annualised (%)", color="#8b949e", fontsize=10)
        ax.set_ylabel("Sharpe Ratio (1Y)", color="#8b949e", fontsize=10)
        ax.tick_params(colors="#8b949e", labelsize=9)
        for sp in ax.spines.values(): sp.set_edgecolor("#30363d")
        ax.grid(color="#21262d", linewidth=0.5, alpha=0.6)
        legend_elements = [
            Line2D([0], [0], marker="o", color="w", markerfacecolor="#f85149",
                   markersize=9, label="RED  —  DD 1Y high < −15%"),
            Line2D([0], [0], marker="o", color="w", markerfacecolor="#e3b341",
                   markersize=9, label="AMBER  —  DD 1Y high −15% to −7%"),
            Line2D([0], [0], marker="o", color="w", markerfacecolor="#3fb950",
                   markersize=9, label="GREEN  —  DD 1Y high > −7%"),
        ]
        ax.legend(handles=legend_elements, fontsize=9, framealpha=0.4,
                  facecolor="#0d1117", labelcolor="#e6edf3", loc="upper right")
        ax.text(0.01, 0.97, "Bubble size ∝ magnitude of drawdown from 1Y high  ·  Extreme outliers clipped to axis bounds",
                transform=ax.transAxes, fontsize=8, color="#6b7280", va="top")
        fig.tight_layout(pad=0.4)
        buf = BytesIO()
        fig.savefig(buf, format="png", dpi=150, bbox_inches="tight", facecolor="#0d1117")
        plt.close(fig)
        buf.seek(0)
        return buf

    # ── Grouped returns/risk table ────────────────────────────────────────────

    def _add_grouped_table(slide, sec_keys, col_defs, spark_col_idx=None,
                           slide_title="", slide_subtitle="", rows_per_slide=10):
        """Paginated table — max rows_per_slide data rows per slide.
        First slide is pre-created and passed in; overflow slides auto-created.
        Row height 0.52", font size 11pt for clean readability.
        """
        ROW_H    = 0.52   # generous data row height
        COLHDR_H = 0.36   # column header row
        SECHDR_H = 0.30   # section divider rows

        # Build flat ordered list: ("hdr", label) | ("data", row)
        all_specs = []
        for sec in sec_keys:
            sub = df[df["section"] == sec]
            if sub.empty:
                continue
            all_specs.append(("hdr", SECTION_LABELS.get(sec, sec)))
            for _, row in sub.iterrows():
                all_specs.append(("data", row))

        # Paginate: split on data-row count, carry section header to next page
        pages        = []
        cur_page     = []
        data_count   = 0
        pending_hdr  = None

        for spec in all_specs:
            if spec[0] == "hdr":
                pending_hdr = spec
            else:
                if pending_hdr is not None:
                    cur_page.append(pending_hdr)
                    pending_hdr = None
                cur_page.append(spec)
                data_count += 1
                if data_count >= rows_per_slide:
                    pages.append(cur_page)
                    cur_page    = []
                    data_count  = 0
                    pending_hdr = None
        if cur_page:
            pages.append(cur_page)

        total_pages = len(pages)

        def _render_page(sl, page_specs, page_num):
            n_rows  = len(page_specs) + 1   # +1 for column header row
            n_cols  = len(col_defs)
            total_w = sum(c[1] for c in col_defs)

            # Heights per row type
            row_heights = [COLHDR_H]
            for rtype, _ in page_specs:
                row_heights.append(SECHDR_H if rtype == "hdr" else ROW_H)
            tbl_h = sum(row_heights)

            tbl = sl.shapes.add_table(
                n_rows, n_cols,
                Inches(0.18), Inches(0.88),
                Inches(total_w), Inches(tbl_h)
            ).table

            for ci, (_, cw, _, _) in enumerate(col_defs):
                tbl.columns[ci].width = Inches(cw)
            for ri, rh in enumerate(row_heights):
                tbl.rows[ri].height = Inches(rh)

            # Column header
            for ci, (hdr, _, ha, _) in enumerate(col_defs):
                _set_cell(tbl.cell(0, ci), hdr, bg_h="161b22", fg_h="58a6ff",
                          size=11, bold=True, align=ha)

            # Accumulated top offset for sparkline positioning
            row_top_offset = 0.88 + COLHDR_H

            for ri, (rtype, rdata) in enumerate(page_specs, start=1):
                rh = row_heights[ri]
                if rtype == "hdr":
                    for ci in range(n_cols):
                        txt = rdata if ci == 0 else ""
                        _set_cell(tbl.cell(ri, ci), txt, bg_h="1c2128", fg_h="58a6ff",
                                  size=10, bold=True, align=PP_ALIGN.LEFT)
                else:
                    for ci, (_, cw, ha, fn) in enumerate(col_defs):
                        if spark_col_idx is not None and ci == spark_col_idx:
                            _set_cell(tbl.cell(ri, ci), "", bg_h="0d1117", fg_h="0d1117", size=6)
                            buf_sp = _sparkline_img(
                                rdata.get("spark", []), rdata["rag_label"],
                                w_in=cw * 0.88, h_in=rh * 0.68
                            )
                            if buf_sp:
                                col_left = Inches(0.18 + sum(col_defs[k][1] for k in range(ci)))
                                sp_w_in  = cw * 0.84
                                sp_h_in  = rh * 0.64
                                sp_l = col_left + Inches((cw - sp_w_in) / 2)
                                sp_t = Inches(row_top_offset) + Inches((rh - sp_h_in) / 2)
                                sl.shapes.add_picture(buf_sp, sp_l, sp_t,
                                                      Inches(sp_w_in), Inches(sp_h_in))
                        else:
                            text, bg, fg = fn(rdata)
                            _set_cell(tbl.cell(ri, ci), text, bg_h=bg, fg_h=fg,
                                      size=11, align=ha)
                row_top_offset += rh

            # Level-change footnote when a yield / volatility-index row is on this page
            if any(rt == "data" and rd.get("ticker") in LEVEL_CHANGE_TICKERS
                   for rt, rd in page_specs):
                _txbox(sl, LEVEL_CHANGE_FOOTNOTE, 0.18, 7.20, 10.0, 0.22,
                       size=9, color="8b949e")

            # Page indicator
            if total_pages > 1:
                _txbox(sl, f"Page {page_num} of {total_pages}",
                       10.5, 7.20, 2.6, 0.22, size=9, color="4b5563",
                       align=PP_ALIGN.RIGHT)

        for pi, page_specs in enumerate(pages):
            if pi == 0:
                sl = slide
            else:
                sl = prs.slides.add_slide(blank)
                pg_sub = f"{slide_subtitle}  ·  {pi + 1}/{total_pages}"
                _slide_header(sl, slide_title, pg_sub)
            _render_page(sl, page_specs, pi + 1)

    # ════════════════════════════════════════════════════════════════════════
    #  SLIDE 1 — Cover
    # ════════════════════════════════════════════════════════════════════════
    slide = prs.slides.add_slide(blank)
    _set_bg(slide, "0d1117")
    _rect(slide, 0, 0, 13.33, 0.07, "58a6ff")

    _txbox(slide, "BK MARKET DASHBOARD", 0.7, 1.55, 12.0, 1.2,
           size=52, bold=True, color="e6edf3", align=PP_ALIGN.LEFT)
    _txbox(slide, f"Daily Brief  ·  {as_of}", 0.7, 2.85, 10.0, 0.6,
           size=22, color="8b949e")
    _txbox(slide,
           f"{N_INSTRUMENTS}-Instrument Universe  ·  10 Asset Classes  ·  Returns, Risk & Signal",
           0.7, 3.52, 11.5, 0.45, size=15, color="6b7280")

    n_red_t   = (df["rag_label"].str.strip() == "RED").sum()
    n_amber_t = (df["rag_label"].str.strip() == "AMBER").sum()
    n_green_t = (df["rag_label"].str.strip() == "GREEN").sum()

    # ── Market call narrative ──
    total = n_red_t + n_amber_t + n_green_t
    pct_red   = n_red_t   / total * 100 if total else 0
    pct_green = n_green_t / total * 100 if total else 0
    if pct_red >= 40:
        market_tone = "RISK-OFF"
        tone_color  = "f87171"
        tone_desc   = f"{n_red_t} instruments in drawdown >15% — broad risk-off conditions."
    elif pct_green >= 50:
        market_tone = "RISK-ON"
        tone_color  = "86efac"
        tone_desc   = f"{n_green_t} of {total} instruments within 7% of 52-week highs."
    else:
        market_tone = "MIXED"
        tone_color  = "fde68a"
        tone_desc   = f"Split signals: {n_red_t} RED · {n_amber_t} AMBER · {n_green_t} GREEN."

    _txbox(slide, f"Market Tone: {market_tone}", 0.7, 3.95, 12.0, 0.45,
           size=16, bold=True, color=tone_color)
    _txbox(slide, tone_desc, 0.7, 4.42, 12.0, 0.30, size=11, color="8b949e")

    for xi, (lbl, cnt, bg, fg) in enumerate([
        ("RED",   n_red_t,   "450a0a", "f87171"),
        ("AMBER", n_amber_t, "451a03", "fde68a"),
        ("GREEN", n_green_t, "052e16", "86efac"),
    ]):
        x = 0.7 + xi * 2.9
        _rect(slide, x, 4.90, 2.5, 1.4, bg)
        _txbox(slide, str(cnt), x, 4.92, 2.5, 0.85,
               size=42, bold=True, color=fg, align=PP_ALIGN.CENTER)
        _txbox(slide, lbl, x, 5.80, 2.5, 0.35,
               size=12, color=fg, align=PP_ALIGN.CENTER)

    _txbox(slide,
           "Signal: Self-relative to each instrument's own drawdown history (P10/P30 = red/amber) — falls back to RED < −15% / AMBER −15% to −7% / GREEN > −7% only when history is thin (<14mo)",
           0.7, 6.30, 12.0, 0.30, size=9, color="4b5563")
    _txbox(slide, SIGNAL_SERIES_NOTE, 0.7, 6.62, 12.0, 0.30, size=9, color="4b5563")
    _txbox(slide, "Source: Yahoo Finance  ·  Price return, local currency  ·  CONFIDENTIAL",
           0.7, 7.12, 12.0, 0.28, size=9, color="374151")

    # ════════════════════════════════════════════════════════════════════════
    #  SLIDES 2+ — Equities Returns (10 rows per slide)
    # ════════════════════════════════════════════════════════════════════════
    def _fv(v):
        """Format vol as XX.X%"""
        return "—" if pd.isna(v) else f"{v*100:.1f}%"

    def _cc_vol_chg(now, ago):
        """Color vol change arrow: red if vol rose, green if fell."""
        if pd.isna(now) or pd.isna(ago): return "21262d", "8b949e"
        return ("7f1d1d", "f87171") if now > ago else ("14532d", "86efac")

    def _vol_chg_str(now, ago):
        """Show vol now + arrow direction vs 1m ago."""
        if pd.isna(now) or pd.isna(ago): return "—"
        arrow = "▲" if now > ago else "▼"
        return f"{now*100:.1f}% {arrow}"

    EQ_TITLE    = "EQUITIES — RETURNS"
    EQ_SUBTITLE = "US Broad · US Sectors · Dev Mkts · EM · Defence  ·  Trend / 1W / 1M / 3M / YTD / Vol / Signal"
    slide = prs.slides.add_slide(blank)
    _slide_header(slide, EQ_TITLE, EQ_SUBTITLE)
    eq_cols = [
        ("Asset",   3.2, PP_ALIGN.LEFT,   lambda r: (r["name"] + (" \u2020" if r["ticker"] in LEVEL_CHANGE_TICKERS else ""),
                                                     "0d1117", "e6edf3")),
        ("Ticker",  0.9, PP_ALIGN.CENTER, lambda r: (r["ticker"], "161b22", "8b949e")),
        ("Trend",   1.4, PP_ALIGN.CENTER, lambda r: ("",          "0d1117", "0d1117")),
    ]
    if market_open:
        eq_cols.append(("1D", 1.0, PP_ALIGN.CENTER,
                        lambda r: (_frp(r, "ret_1d"), *_cc_ret(r["ret_1d"]))))
    eq_cols += [
        ("1W",      1.1, PP_ALIGN.CENTER, lambda r: (_frp(r, "ret_1w"), *_cc_ret(r["ret_1w"]))),
        ("1M",      1.1, PP_ALIGN.CENTER, lambda r: (_frp(r, "ret_1m"), *_cc_ret(r["ret_1m"]))),
        ("3M",      1.1, PP_ALIGN.CENTER, lambda r: (_frp(r, "ret_3m"), *_cc_ret(r["ret_3m"]))),
        ("YTD",     1.2, PP_ALIGN.CENTER, lambda r: (_frp(r, "ret_ytd"), *_cc_ret(r["ret_ytd"]))),
        ("Vol (vs 1M)", 1.4, PP_ALIGN.CENTER,
         lambda r: (_vol_chg_str(r["vol_20d"], r["vol_1m_ago"]),
                    *_cc_vol_chg(r["vol_20d"], r["vol_1m_ago"]))),
        ("Signal",  1.3, PP_ALIGN.CENTER,
         lambda r: (r["rag_label"].strip(), *_cc_rag(r["rag_label"]))),
    ]
    _add_grouped_table(slide, ["EQ_US", "EQ_SECT", "EQ_DM", "EQ_EM", "DEFENCE"],
                       eq_cols, spark_col_idx=2,
                       slide_title=EQ_TITLE, slide_subtitle=EQ_SUBTITLE,
                       rows_per_slide=10)

    # ════════════════════════════════════════════════════════════════════════
    #  SLIDES — Fixed Income, Commodities & Other (10 rows per slide)
    # ════════════════════════════════════════════════════════════════════════
    FI_TITLE    = "FIXED INCOME, COMMODITIES & OTHER — RETURNS"
    FI_SUBTITLE = "Fixed Income & Credit · Commodities · Commodity Equities · Crypto · FX · Volatility  ·  Trend / 1W / 1M / 3M / YTD / Vol / Signal"
    slide = prs.slides.add_slide(blank)
    _slide_header(slide, FI_TITLE, FI_SUBTITLE)
    fi_cols = [
        ("Asset",   3.2, PP_ALIGN.LEFT,   lambda r: (r["name"] + (" \u2020" if r["ticker"] in LEVEL_CHANGE_TICKERS else ""),
                                                     "0d1117", "e6edf3")),
        ("Ticker",  0.9, PP_ALIGN.CENTER, lambda r: (r["ticker"], "161b22", "8b949e")),
        ("Trend",   1.4, PP_ALIGN.CENTER, lambda r: ("",          "0d1117", "0d1117")),
    ]
    if market_open:
        fi_cols.append(("1D", 1.0, PP_ALIGN.CENTER,
                        lambda r: (_frp(r, "ret_1d"), *_cc_ret(r["ret_1d"]))))
    fi_cols += [
        ("1W",      1.1, PP_ALIGN.CENTER, lambda r: (_frp(r, "ret_1w"), *_cc_ret(r["ret_1w"]))),
        ("1M",      1.1, PP_ALIGN.CENTER, lambda r: (_frp(r, "ret_1m"), *_cc_ret(r["ret_1m"]))),
        ("3M",      1.1, PP_ALIGN.CENTER, lambda r: (_frp(r, "ret_3m"), *_cc_ret(r["ret_3m"]))),
        ("YTD",     1.2, PP_ALIGN.CENTER, lambda r: (_frp(r, "ret_ytd"), *_cc_ret(r["ret_ytd"]))),
        ("Vol (vs 1M)", 1.4, PP_ALIGN.CENTER,
         lambda r: (_vol_chg_str(r["vol_20d"], r["vol_1m_ago"]),
                    *_cc_vol_chg(r["vol_20d"], r["vol_1m_ago"]))),
        ("Signal",  1.3, PP_ALIGN.CENTER,
         lambda r: (r["rag_label"].strip(), *_cc_rag(r["rag_label"]))),
    ]
    _add_grouped_table(slide, ["FI", "CMD", "CMD_EQ", "CRYPTO", "FX", "VOL"],
                       fi_cols, spark_col_idx=2,
                       slide_title=FI_TITLE, slide_subtitle=FI_SUBTITLE,
                       rows_per_slide=10)

    # ════════════════════════════════════════════════════════════════════════
    #  SLIDE 4 — Risk Snapshot (scatter: vol vs Sharpe, all instruments)
    # ════════════════════════════════════════════════════════════════════════
    slide = prs.slides.add_slide(blank)
    _slide_header(slide, "RISK SNAPSHOT — ALL INSTRUMENTS",
                  "Volatility (21D ann.) vs Sharpe Ratio (1Y)  ·  "
                  "Bubble size = drawdown from 1Y high  ·  Colour = Signal")
    buf = _risk_scatter_img()
    if buf:
        slide.shapes.add_picture(buf, Inches(0.2), Inches(0.88),
                                 Inches(12.93), Inches(6.40))

    # ════════════════════════════════════════════════════════════════════════
    #  SLIDES — YTD Performance (15 instruments per slide, sorted best→worst)
    # ════════════════════════════════════════════════════════════════════════
    YTD_PER_SLIDE = 15
    ytd_all = df[["name", "ret_ytd"]].dropna(subset=["ret_ytd"]).copy()
    ytd_all = ytd_all.sort_values("ret_ytd", ascending=False).reset_index(drop=True)
    ytd_pages = [ytd_all.iloc[i:i + YTD_PER_SLIDE]
                 for i in range(0, len(ytd_all), YTD_PER_SLIDE)]
    ytd_total = len(ytd_pages)
    for pi, ytd_slice in enumerate(ytd_pages):
        # Sort slice bottom-to-top for horizontal bar chart
        ytd_slice = ytd_slice.sort_values("ret_ytd").reset_index(drop=True)
        slide = prs.slides.add_slide(blank)
        pg_lbl = f"  ·  {pi + 1}/{ytd_total}" if ytd_total > 1 else ""
        _slide_header(slide,
                      "YTD PERFORMANCE — ALL INSTRUMENTS",
                      f"Year-to-Date Return  ·  Sorted best to worst{pg_lbl}")
        buf = _ytd_chart_img(ytd_slice)
        slide.shapes.add_picture(buf, Inches(0.2), Inches(0.88),
                                 Inches(12.93), Inches(6.40))

    # ── Save ─────────────────────────────────────────────────────────────────
    os.makedirs(out_dir, exist_ok=True)
    tag  = datetime.now().strftime("%Y%m%d_%H%M")
    path = os.path.join(out_dir, f"market_dashboard_{tag}.pptx")
    prs.save(path)
    print(f"[PPTX]   {path}")
    return path


# ══════════════════════════════════════════════════════════════════════════════
#  ORCHESTRATION
# ══════════════════════════════════════════════════════════════════════════════

def _now_sgt() -> str:
    return datetime.now(SGT).strftime("%H:%M:%S SGT")


# ══════════════════════════════════════════════════════════════════════════════
#  MARKET PULSE EXPORT
# ══════════════════════════════════════════════════════════════════════════════

def _panel_price_as_of(prices: pd.DataFrame):
    """Latest index date on which at least half the panel has an unfilled close."""
    _valid = prices.notna().sum(axis=1)
    _dates = prices.index[_valid >= len(prices.columns) * 0.5]
    return _dates[-1] if len(_dates) > 0 else prices.index[-1]


def _market_pulse_is_fresh() -> bool:
    """True if docs/data/market_pulse.json already holds the last completed NYSE session."""
    import json
    try:
        _p = _Path(__file__).resolve().parent / "docs" / "data" / "market_pulse.json"
        _meta = json.loads(_p.read_text(encoding="utf-8")).get("metadata") or {}
        return (_meta.get("fresh") is True
                and _meta.get("price_as_of_date") == str(_last_completed_nyse_session()))
    except Exception:
        return False


def export_market_pulse(
    prices: pd.DataFrame,
    df: pd.DataFrame,
    fg_data: dict | None = None,
) -> None:
    """
    Write docs/data/market_pulse.json atomically on every run.
    Provides a machine-readable market overview for the AI Leverage Loop
    brief. Any section failure is recorded in an 'errors' list; the
    dashboard run is never aborted because of this export.

    Intentionally excluded: Fragility score, Fragility instruments,
    regime, market tone, BK Composite.
    """
    import json
    import tempfile
    import datetime as _dt

    errors: list[str] = []
    out: dict = {}

    # ── Atomic write helper ───────────────────────────────────────────────────
    def _write_pulse(payload: dict) -> None:
        try:
            _docs_data = _Path(__file__).resolve().parent / "docs" / "data"
            _docs_data.mkdir(parents=True, exist_ok=True)
            _out_path  = _docs_data / "market_pulse.json"

            class _NpEncoder(json.JSONEncoder):
                def default(self, o):
                    if isinstance(o, (np.integer,)):  return int(o)
                    if isinstance(o, (np.floating,)):
                        return None if not np.isfinite(float(o)) else float(o)
                    if isinstance(o, (np.bool_,)):    return bool(o)
                    return super().default(o)

            _pl = json.dumps(payload, indent=2, cls=_NpEncoder,
                             allow_nan=False, ensure_ascii=True)
            with tempfile.NamedTemporaryFile(
                "wb", dir=_docs_data, suffix=".json.tmp", delete=False
            ) as _fh:
                _fh.write(_pl.encode("utf-8"))
                _tmp = _fh.name
            _Path(_tmp).replace(_out_path)
            print(f"[Pulse]  market_pulse.json written -> {_out_path}")
        except Exception as _we:
            print(f"[Pulse]  ERROR writing market_pulse.json: {_we}")

    # ── Setup (all setup failures are caught; write an errors-only file) ──────
    try:
        def _jv(v, dp: int = 2):
            if v is None:
                return None
            try:
                f = float(v)
                if not np.isfinite(f):
                    return None
                return round(f, dp)
            except (TypeError, ValueError):
                return None

        # Determine the latest COMPLETED NYSE session by checking market_close.
        # An in-progress session (market still open) is not counted so the file
        # never contains intraday prices.
        _official_cutoff = _last_completed_nyse_session()

        # Filter to official closes only; never include the current session
        # while it is still in progress.
        _cutoff_ts = pd.Timestamp(_official_cutoff)
        prices_official = prices[prices.index <= _cutoff_ts]
        if prices_official.empty:
            prices_official = prices

        # Yield-corrected copy: download() divides YIELD_TICKERS by 10, but
        # yfinance already returns them in percentage units (e.g. ^TNX = 4.998
        # for 4.998 %), so they end up 10x too small in prices. Multiply back
        # so the JSON shows real yield levels and correct bp changes. This copy
        # is local to the export and does not affect any other calculation.
        prices_ep = prices_official.copy()
        for _yt in YIELD_TICKERS:
            if _yt in prices_ep.columns:
                prices_ep[_yt] = prices_ep[_yt] * 10.0

        # run_once() passes the trading-day panel, so row offsets are sessions.
        # The weekday filter only matters if a calendar panel is passed instead.
        # "Does this instrument have a real close on this date" is read from
        # the raw cache, because earlier rows of the panel are carried forward.
        prices_lv = prices_ep[prices_ep.index.dayofweek < 5]
        _real = None
        try:
            _raw = pd.read_csv(CACHE_FILE, index_col=0, parse_dates=True)
            _real = _raw[(_raw.index <= _cutoff_ts) & (_raw.index.dayofweek < 5)].notna()
            _real = _real[[c for c in _real.columns if c in prices_lv.columns]]
            _hits = _real.index[_real.sum(axis=1) >= len(_real.columns) * 0.5]
            _pad_ts = _hits[-1]
        except Exception as _re:
            _real = None
            _pad_ts = _panel_price_as_of(prices_lv)
            errors.append(f"raw cache unreadable, closes may be forward-filled: {_re}")
        prices_lv  = prices_lv[prices_lv.index <= _pad_ts]
        last_close = prices_lv.iloc[-1]

        def _has_close(ticker: str) -> bool:
            """True if the ticker has a real (not forward-filled) close on _pad_ts."""
            if _real is None or ticker not in _real.columns:
                return True   # synthetic proxies are not in the cache
            return bool(_real.loc[_pad_ts, ticker])

        _RATE_TICKERS = set(YIELD_TICKERS)
        _VOL_TICKERS  = {t for s, t, _, _ in UNIVERSE if s == "VOL"}

        def _unit(ticker: str) -> str:
            if ticker in _RATE_TICKERS: return "bp"
            if ticker in _VOL_TICKERS:  return "pts"
            return "%"

        def _chg(curr_v, prev_v, unit: str) -> float | None:
            if curr_v is None or prev_v is None: return None
            try:
                c, p = float(curr_v), float(prev_v)
            except (TypeError, ValueError):
                return None
            if not (np.isfinite(c) and np.isfinite(p)): return None
            if unit == "%":
                if p == 0: return None
                return _jv((c - p) / p * 100, dp=2)
            if unit == "bp":
                return _jv((c - p) * 100, dp=1)
            return _jv(c - p, dp=2)

        # In the export only: fix instrument names that are wrong in UNIVERSE.
        # ^IRX is the 13-week T-bill rate, not the 2Y. BNO tracks Brent, not WTI.
        _NAME_OVERRIDES: dict[str, str] = {
            "^IRX": "13-week T-bill",
            "BNO":  "Brent (BNO)",
        }

    except Exception as _setup_e:
        errors.append(f"setup: {_setup_e}")
        out["errors"] = errors
        _write_pulse(out)
        return

    # ── 1. Metadata ───────────────────────────────────────────────────────────
    try:
        generated_at = _dt.datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")

        price_as_of_date = str(_pad_ts.date())
        instrument_count = sum(
            1 for _s, _t, _n, _b in UNIVERSE
            if _t not in DISPLAY_EXCLUSIONS and _t in prices_lv.columns
            and _has_close(_t) and _jv(last_close.get(_t)) is not None
        )

        # Shared rule (market_freshness.fresh_rule): last completed session AND enough
        # closes on it (a date with many missing closes would carry them forward).
        _cov_n, _cov_c = _close_coverage(_real, _pad_ts)
        fresh = fresh_rule(price_as_of_date, _official_cutoff, _cov_n, _cov_c)
        if not fresh_rule(price_as_of_date, price_as_of_date, _cov_n, _cov_c):   # coverage part only
            print(f"[Completeness] {price_as_of_date}: {_cov_n}/{_cov_c} price columns have a close "
                  f"(< {GAP_FRESH_MIN:.0%}) -> fresh=false")

        out["metadata"] = {
            "generated_at":     generated_at,
            "price_as_of_date": price_as_of_date,
            "fresh":            fresh,
            "instrument_count": instrument_count,
            "source":           "Yahoo Finance",
        }
    except Exception as _e:
        errors.append(f"metadata: {_e}")
        out["metadata"] = None

    # ── 2. Fear & Greed ───────────────────────────────────────────────────────
    try:
        # The caller's fg_data matches the dashboard exactly, so use it when the
        # panel ends on price_as_of_date. If the panel has later rows (a run
        # while a session is open), recompute on official closes only.
        _fg_panel = prices[prices.index <= _pad_ts]
        if fg_data is not None and prices.index[-1] <= _pad_ts:
            _fg = fg_data
        else:
            _fg = compute_fear_greed(_fg_panel)

        # 1 and 5 trading days ago: truncate the same calendar panel by date.
        _score_1d, _score_5d = None, None
        try:
            if len(prices_lv) >= 2:
                _score_1d = _jv(compute_fear_greed(
                    _fg_panel[_fg_panel.index <= prices_lv.index[-2]]).get("score"))
        except Exception:
            pass
        try:
            if len(prices_lv) >= 6:
                _score_5d = _jv(compute_fear_greed(
                    _fg_panel[_fg_panel.index <= prices_lv.index[-6]]).get("score"))
        except Exception:
            pass

        _comps: dict = {}
        for _cname, _cdata in (_fg.get("details") or {}).items():
            _sv = _cdata.get("score") if isinstance(_cdata, dict) else _cdata
            _comps[_cname] = _jv(_sv)

        out["fear_greed"] = {
            "score":        _jv(_fg.get("score")),
            "label":        _fg.get("label"),
            "components":   _comps,
            "score_1d_ago": _score_1d,
            "score_5d_ago": _score_5d,
            "components_used":        _fg.get("n_components"),
            "breadth_n_instruments":  ((_fg.get("details") or {}).get("Breadth") or {}).get("n_instruments"),
            "strength_n_instruments": ((_fg.get("details") or {}).get("Strength") or {}).get("n_instruments"),
        }
    except Exception as _e:
        errors.append(f"fear_greed: {_e}")
        out["fear_greed"] = None

    # ── 3. Breadth ────────────────────────────────────────────────────────────
    try:
        _BREADTH_EXCL_SECTIONS = {"RATES", "VOL"}

        _ticker_to_ac: dict[str, str] = {}
        try:
            _meta_p = _Path(__file__).resolve().parent / "data" / "panel_v22_metadata.csv"
            if _meta_p.exists():
                _meta_df = pd.read_csv(_meta_p)
                for _, _row in _meta_df.iterrows():
                    if str(_row.get("data_type", "")).strip() == "tradeable":
                        _ticker_to_ac[str(_row["ticker"])] = str(_row["asset_class"])
        except Exception:
            pass

        _breadth_tks = _breadth_universe(prices_lv.columns)

        _ma50_last  = prices_lv.rolling(50,  min_periods=20).mean().iloc[-1]
        _ma200_last = prices_lv.rolling(200, min_periods=100).mean().iloc[-1]

        def _bstat(tks):
            _valid = [t for t in tks if _has_close(t) and _jv(last_close.get(t)) is not None]
            if not _valid:
                return {"n_instruments": 0, "above_50dma_n": 0, "above_50dma_pct": None,
                        "above_200dma_n": 0, "above_200dma_pct": None}
            _n   = len(_valid)
            _a50 = sum(1 for t in _valid
                       if pd.notna(_ma50_last.get(t)) and last_close[t] > _ma50_last[t])
            _a200= sum(1 for t in _valid
                       if pd.notna(_ma200_last.get(t)) and last_close[t] > _ma200_last[t])
            return {
                "n_instruments":   _n,
                "above_50dma_n":   _a50,
                "above_50dma_pct": _jv(_a50 / _n * 100),
                "above_200dma_n":  _a200,
                "above_200dma_pct":_jv(_a200 / _n * 100),
            }

        _sec_map = {t: s for s, t, _, _ in UNIVERSE}
        _ac_buckets: dict[str, list] = {}
        for _t in _breadth_tks:
            _ac = _ticker_to_ac.get(_t) or _sec_map.get(_t, "OTHER").split("_")[0]
            _ac_buckets.setdefault(_ac, []).append(_t)

        out["breadth"] = {
            "overall":           _bstat(_breadth_tks),
            "by_asset_class":    {_ac: _bstat(_tks) for _ac, _tks in sorted(_ac_buckets.items())},
            "excluded_sections": sorted(_BREADTH_EXCL_SECTIONS),
        }
    except Exception as _e:
        errors.append(f"breadth: {_e}")
        out["breadth"] = None

    # ── 4. Moves (all instruments) + 5. Headline moves ───────────────────────
    try:
        # prices_lv holds weekday rows up to price_as_of_date, so row offsets
        # are trading days.
        _prev_1d = prices_lv.iloc[-2] if len(prices_lv) >= 2 else pd.Series(dtype=float)
        _prev_5d = prices_lv.iloc[-6] if len(prices_lv) >= 6 else pd.Series(dtype=float)

        # MTD base: last valid close of the PRIOR calendar month.
        # Filter on BOTH year and month so a 10-year panel never picks up a
        # row from a previous November as the "first row of this November".
        _today_ts    = prices_lv.index[-1]
        _this_m_rows = prices_lv[
            (prices_lv.index.month == _today_ts.month) &
            (prices_lv.index.year  == _today_ts.year)
        ]
        if len(_this_m_rows) > 0:
            _first_this_m = _this_m_rows.index[0]
            _prior_rows   = prices_lv[prices_lv.index < _first_this_m]
            _mtd_base     = _prior_rows.iloc[-1] if len(_prior_rows) > 0 else pd.Series(dtype=float)
        else:
            _mtd_base = pd.Series(dtype=float)

        _moves = []
        for _sec, _tk, _name, _ in UNIVERSE:
            if _tk in DISPLAY_EXCLUSIONS or _tk not in prices_lv.columns:
                continue
            _u    = _unit(_tk)
            # An instrument with no real close on price_as_of_date gets a null
            # close and null changes, never a forward-filled value.
            _c    = last_close.get(_tk) if _has_close(_tk) else None
            _moves.append({
                "name":       _NAME_OVERRIDES.get(_tk, _name),
                "ticker":     _tk,
                "asset_class": _sec,
                "close":      _jv(_c),
                "unit":       _u,
                "chg_1d":     _chg(_c, _prev_1d.get(_tk),  _u),
                "chg_5d":     _chg(_c, _prev_5d.get(_tk),  _u),
                "chg_mtd":    _chg(_c, _mtd_base.get(_tk), _u),
            })

        out["moves"] = _moves

        _HEADLINE_TICKERS = [
            "^IRX",     # 13-week T-bill
            "^TNX",     # 10Y Treasury yield
            "HYG",      # HY Credit (OAS proxy)
            "LQD",      # IG Credit
            "DX-Y.NYB", # US Dollar Index
            "JPY=X",    # USD/JPY
            "GLD",      # Gold
            "BNO",      # Brent crude (BNO)
            "^VIX",     # VIX
            "SPY",      # S&P 500
            "QQQ",      # Nasdaq 100
            "SOXX",     # Semiconductors
            "BTC-USD",  # Bitcoin
        ]
        _mv_by_tk = {m["ticker"]: m for m in _moves}
        out["headline_moves"] = [_mv_by_tk[t] for t in _HEADLINE_TICKERS if t in _mv_by_tk]

    except Exception as _e:
        errors.append(f"moves: {_e}")
        out["moves"]          = None
        out["headline_moves"] = None

    # ── 6. Top movers ─────────────────────────────────────────────────────────
    try:
        _tradeable = [
            m for m in (out.get("moves") or [])
            if is_rankable(m["ticker"])
            and m.get("unit") == "%"
            and m.get("chg_1d") is not None
        ]
        _tradeable.sort(key=lambda m: m["chg_1d"])
        out["top_movers"] = {
            "losers":  _tradeable[:5],
            "gainers": list(reversed(_tradeable[-5:])),
        }
    except Exception as _e:
        errors.append(f"top_movers: {_e}")
        out["top_movers"] = None

    if errors:
        out["errors"] = errors

    _write_pulse(out)


def run_once(send_email_flag: bool = False, pptx_flag: bool = False,
             html_flag: bool = False, out_dir: str = OUT_DIR,
             lookback_days: int = 2520) -> None:
    print("=" * 60)
    print(f"  BK Market Dashboard  |  {_now_sgt()}")
    print("=" * 60)

    prices, volumes = download(lookback_days=lookback_days)
    # Every consumer sees completed sessions only (caches on disk keep all rows).
    prices  = cut_to_last_completed_session(prices)
    volumes = cut_to_last_completed_session(volumes)
    # Row-count windows (returns, vol, moving averages, breadth) need trading-day
    # rows. Fragility, regime, backtest and the HTML tabs still take `prices`.
    prices_td = load_trading_day_panel(prices)
    df     = compute_metrics(prices_td)

    n_red   = (df["rag_label"].str.strip() == "RED").sum()
    n_amber = (df["rag_label"].str.strip() == "AMBER").sum()
    n_green = (df["rag_label"].str.strip() == "GREEN").sum()
    print(f"[Signal]  RED={n_red}  AMBER={n_amber}  GREEN={n_green}  ({len(df)}/{N_INSTRUMENTS} fetched)")

    as_of    = datetime.now().strftime("%d %B %Y  %H:%M")
    png, pdf = render_report(df, as_of, out_dir)
    print(f"[Report]  PNG: {png}")
    print(f"[Report]  PDF: {pdf}")

    if pptx_flag:
        render_pptx(df, prices, as_of, out_dir)

    if html_flag:
        print("[HTML]   Computing fragility scores...")
        frag_df     = compute_fragility(prices, volumes)
        print("[HTML]   Computing market regime...")
        regime_data = compute_regime(prices, prices_td)
        _stress_ranking = rank_stress(prices)
        regime_data["stress_ranking"] = _stress_ranking
        regime_data["stress_contributors"] = _stress_ranking["rows"][:7]
        print("[HTML]   Computing Fear & Greed index...")
        fg_data     = compute_fear_greed(prices_td)
        print("[HTML]   Computing fragility trend...")
        frag_trend  = compute_fragility_trend(prices, volumes)
        print("[HTML]   Generating AI commentary...")
        # Build market data dict for AI
        _reg        = regime_data.get("regime","Calm") if regime_data else "Calm"
        _streak     = regime_data.get("days_in_regime",0) if regime_data else 0
        _drivers    = regime_data.get("drivers",{}) if regime_data else {}
        _frag_s     = frag_df.attrs.get("system_score",50) if frag_df is not None and not frag_df.empty else 50
        _frag_l     = frag_df.attrs.get("regime","LOW") if frag_df is not None and not frag_df.empty else "LOW"
        _fg_s       = round(fg_data.get("score",50)) if fg_data else 50
        _fg_l       = fg_data.get("label","Neutral") if fg_data else "Neutral"
        _df_ai_rank = df[df["ticker"].apply(is_rankable)]
        _gainers    = [f'{r["name"]} {r["ret_1m"]*100:+.1f}%' for _,r in _df_ai_rank.nlargest(3,"ret_1m").iterrows()]
        _losers     = [f'{r["name"]} {r["ret_1m"]*100:+.1f}%' for _,r in _df_ai_rank.nsmallest(3,"ret_1m").iterrows()]
        _n_red      = int((df["rag_label"].str.strip()=="RED").sum())
        _vol_rise   = vol_direction_counts(df)["rising"]   # same rule as the Risk tab
        market_data_for_ai = {
            "date":          pd.Timestamp.now(tz=SGT).strftime("%A %d %b %Y"),
            "regime":        _reg,
            "regime_days":   _streak,
            "fragility_score": round(_frag_s,1),
            "fragility_label": _frag_l,
            "fg_score":      _fg_s,
            "fg_label":      _fg_l,
            "vol_pct":       round(_drivers.get("vol_pct",50),0),
            "dd_pct":        round(_drivers.get("dd_now",0),1),
            "n_red":         _n_red,
            "n_total":       len(df),
            "vol_rising":    _vol_rise,
            "top_gainers":   _gainers,
            "top_losers":    _losers,
            "bt_years":      "N/A",
            "bt_bk":         "N/A",
            "bt_spy":        "N/A",
            "bt_6040":       "N/A",
        }
        ai_commentary = generate_ai_commentary(market_data_for_ai)
        print("[HTML]   Computing backtest...")
        # Trading-session panel + the regime engine's full label history
        # (not the 504-row display timeline), so no backtest date defaults to Calm.
        backtest_data = compute_backtest(
            prices_td, regime_data.get("regime_series") if regime_data else None)
        # Update AI market data with backtest results
        if backtest_data:
            market_data_for_ai["bt_years"] = f'{backtest_data["years"]:.1f}'
            market_data_for_ai["bt_bk"]   = f'{backtest_data["bk"]["total"]:+.1f}%'
            market_data_for_ai["bt_spy"]  = f'{backtest_data["spy"]["total"]:+.1f}%'
            market_data_for_ai["bt_6040"] = f'{backtest_data["p6040"]["total"]:+.1f}%'
        # D-08: Fetch and select today's headlines
        print("[HTML]   Fetching today's headlines...")
        _regime_label = (regime_data.get("regime", "Unknown") if regime_data else "Unknown")
        _news_pool    = fetch_news_pool()
        headlines_data = select_top_headlines(_news_pool, _regime_label)
        print(f"[HTML]   Headlines: {len(headlines_data)} selected from {len(_news_pool)} articles")
        _web_facts  = {}   # values build_web_html() shows, for docs/data/site.json
        web_html    = build_web_html(df, frag_df, prices, regime_data, fg_data, frag_trend, ai_commentary, backtest_data, headlines_data, facts=_web_facts)
        docs_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "docs")
        os.makedirs(docs_dir, exist_ok=True)
        html_path = os.path.join(docs_dir, "index.html")
        with open(html_path, "w", encoding="utf-8") as fh:
            fh.write(web_html)
        # Always write CNAME to preserve custom domain
        cname_path = os.path.join(docs_dir, "CNAME")
        with open(cname_path, "w") as fh:
            fh.write("dashboard.bkiqmarkets.com")
        print("[HTML]   CNAME written: dashboard.bkiqmarkets.com")
        print(f"[HTML]   {html_path}")
        # docs/data/site.json (site_contract.py): same in-memory objects as index.html.
        # A failure is logged and the previous site.json kept; the run goes on.
        try:
            import site_contract
            site_contract.export_site_json(
                _sys.modules[__name__], df=df, frag_df=frag_df, prices_td=prices_td,
                regime_data=regime_data, fg_data=fg_data, frag_trend=frag_trend, facts=_web_facts)
        except Exception as _se:
            print(f"[Site]   ERROR site.json not written ({_se}) -> previous file kept")

    if send_email_flag:
        html = build_email_html(df)
        send_email(html)

    # Export machine-readable market overview. Runs on every invocation so
    # the AI Leverage Loop brief can read structured data instead of scraping
    # docs/index.html. fg_data already computed above in html mode; for
    # non-html runs the function computes it internally.
    _fg_export = fg_data if html_flag else None
    try:
        export_market_pulse(prices_td, df, fg_data=_fg_export)
    except Exception as _ep:
        print(f"[Pulse]  FATAL (outer guard): {_ep}")

    print("[Done]")


def run_scheduler(out_dir: str = OUT_DIR) -> None:
    print("=" * 60)
    print("  BK Market Dashboard · Daily Scheduler")
    print(f"  Send time : {SEND_TIME_SGT} SGT  (Mon–Fri)")
    print(f"  Recipient : {RECIPIENT_EMAIL}")
    print(f"  Output    : {os.path.abspath(out_dir)}")
    print("=" * 60)

    job = lambda: run_once(send_email_flag=True, out_dir=out_dir)
    for day in ["monday", "tuesday", "wednesday", "thursday", "friday"]:
        getattr(schedule.every(), day).at(SEND_TIME_SGT).do(job)

    print(f"\n[{_now_sgt()}] Scheduler running. Next run: {schedule.next_run()}")
    print("  Press Ctrl+C to stop.\n")

    while True:
        schedule.run_pending()
        time.sleep(30)


# ══════════════════════════════════════════════════════════════════════════════
#  ENTRY POINT
# ══════════════════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="BK Market Dashboard — visual report + email brief",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
examples:
  python bk_market_dashboard.py                   # PNG + PDF only
  python bk_market_dashboard.py --pptx            # + PowerPoint deck
  python bk_market_dashboard.py --email           # + send HTML email
  python bk_market_dashboard.py --pptx --email    # all outputs
  python bk_market_dashboard.py --schedule        # daily scheduler at 07:00 SGT
  python bk_market_dashboard.py --now --pptx      # run immediately with PPTX
        """,
    )
    parser.add_argument("--email",    action="store_true",
                        help="Send HTML email after generating report")
    parser.add_argument("--pptx",     action="store_true",
                        help="Generate PowerPoint deck (5 slides per asset class)")
    parser.add_argument("--html",     action="store_true",
                        help="Generate docs/index.html for GitHub Pages")
    parser.add_argument("--lookback",  type=int, default=2520, metavar="DAYS",
                        help="Price history lookback in days (default: 2520 = 10yr, use 504 for 2yr)")
    parser.add_argument("--schedule", action="store_true",
                        help=f"Start daily scheduler at {SEND_TIME_SGT} SGT Mon–Fri")
    parser.add_argument("--now",      action="store_true",
                        help="Run once immediately (bypasses scheduler wait)")
    parser.add_argument("--out-dir",  default=OUT_DIR, metavar="DIR",
                        help=f"Output directory for outputs (default: {OUT_DIR}/)")
    parser.add_argument("--skip-if-fresh", action="store_true",
                        help="Exit without running if docs/data/market_pulse.json already "
                             "holds the last completed NYSE session")
    args = parser.parse_args()

    if args.skip_if_fresh and _market_pulse_is_fresh():
        print("[Skip]   market_pulse.json already holds the last completed NYSE session — nothing to do.")
    elif args.schedule and not args.now:
        run_scheduler(out_dir=args.out_dir)
    else:
        run_once(send_email_flag=args.email, pptx_flag=args.pptx,
                 html_flag=args.html, out_dir=args.out_dir,
                 lookback_days=args.lookback)


# ── BACKGROUND EXECUTION ──────────────────────────────────────────────────────
# Mac/Linux:  nohup python bk_market_dashboard.py --schedule &
#             (logs to nohup.out)
# Windows:    pythonw bk_market_dashboard.py --schedule
# Test now:   python bk_market_dashboard.py --now --email
