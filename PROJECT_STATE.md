# PROJECT_STATE.md

Last updated: 2026-12-21 (cache step repair)

## Merged
- PR #1 `feature/timing-fix-and-ai-page-refresh`: AI Pulse timing fix and page refresh.
- PR #2 `feature/market-pulse-json`: `docs/data/market_pulse.json` export and daily FRED refresh.
- PR #3 `fix/trading-day-windows`: metrics, Fear & Greed and breadth on NYSE trading days.
- PR #4 `feature/fred-manual-credit-panel`: AI Pulse credit panel uses the later of the manual
  CSV and the live fetch, OAS in bps, source/age/stale per series, FRED-only refresh when
  prices are already captured.
- PR #5 `chore/claude-md`: CLAUDE.md and PROJECT_STATE.md.
- PR #6 `chore/archive-gitignore`: ignore local report outputs, regression dumps and backups.
- PR #7 `fix/workflow-git-add-split`: one `git add` per path in the daily_dashboard commit step.
- PR #8 `fix/data-health-clip-label`: Data Health strip shows "clip log: not recorded" when no
  clip log exists.
- PR #9 `fix/split-repair-ita-soxx` (3e84a9e): ITA and SOXX history in the price and volume
  caches repaired for the unadjusted 3:1 split of 2026-09-08 (data only).
- PR #10 `fix/vol-trading-day-returns` (754d3c9): Risk tab "Vol 20D" column and section-header
  "Avg vol" show `vol_20d`; every comparison with `vol_1m_ago` uses `vol_20d` (21 vs 21
  returns), not `vol_now` (6 returns).
- PR #11 `fix/copy-labels` (c9043fd): ordinal suffixes, entropy -0.00, BNO and ^IRX names, Edge
  Sharpe/drawdown note from the numbers, "IN-SAMPLE RESULT" label, derived instrument counts,
  six-pillar text, AI Pulse layer/instrument counts from the JSON.
- PR #12 `fix/corporate-action-guard` (6654b95): `download()` re-fetches a ticker's full price and
  volume history when the fetched 60-day window disagrees with the cache by > 2% (median ratio on
  the oldest min(10, n_overlap) overlapping dates); post-merge `[Data Sanity]` warning for
  |1-day move| > 40% in 90 days.

## Open
- fix/cache-step-repair (until merged), data only: `data/prices_cache.csv` closes replaced with a
  fresh full-history fetch (on the cache's existing non-NaN dates, PR #9 method) for the 29 tickers
  whose oldest-10 fresh/cached ratio was > 1% from 1: PDBC EWY EWT EWZ IGOV EIDO AMLP PFF FXI EWA
  EWS EWW KSA HYG KBWY AAXJ REET EMB THD EEM CNYA IGIB LQD TLT EWU BKLN EMLC AGG IEF.
  `volumes_cache.csv` re-fetched for the same tickers: identical, unchanged. Removes PDBC's fake
  -24.2% day on 2026-10-12. Stubbed build: Fragility 67.7 -> 67.3, regime Stressed (unchanged),
  RAG AMBER->GREEN for EWW EMLC LQD IGIB, PDBC RED->AMBER.
- Reported only, BK to decide (oldest-10 ratio 0.5%-1% from 1, not changed): IHY 0.9901, SHY
  0.9906, TIP 0.9914, VCSH 0.9922, EPHE 0.9922, SMIN 0.9922, HYD 0.9929, CWB 0.9929, ACWI 0.9932,
  BIL 0.9934, EFA 0.9938, BNDW 0.9939, MUB 0.9943, IFRA 0.9947.

## Known issues
- AI Pulse lands 3-11 h after its cron time because of GitHub Actions queue lag.
- `docs/data/manual_indicators.json`: all values are null.
- Breadth history has no marker for the basket change from 25 to 27 equity names.
- `CODE_MAP.md` §13.x needs a review against the current code.
- Layer 1 winsorization is OFF since 2026-10-12: build_canonical_panel.py:443 overwrites
  winsorization_report.csv with an empty table every run; _load_winsor_bounds() treats <10 bytes
  as missing; ClipLog.flush() and refresh_winsor_bounds() are never called. Needs BK go-ahead +
  before/after Fragility regression.
- Distribution steps from before the guard: 29 tickers > 1% repaired on fix/cache-step-repair;
  14 tickers 0.5%-1% left as they are (see Open).
- Small distributions recur: with auto_adjust=True every distribution re-adjusts all earlier
  closes at the source. Monthly bond-ETF payouts (~0.3-0.5% each) stay under the guard's 2%
  tolerance, so the rows older than the 60-day window drift a little every month (the bond ETFs
  above showed 2-5 separate steps since 2026-08-24). Not fixed; a periodic full re-fetch or a
  lower tolerance would be needed.
- Guard caveat: the overlap check sees only the fetched window. Using the oldest 10 overlap dates,
  it catches a split or distribution while most of those dates precede the ex-date (ex-date within
  roughly the last ~50 calendar days), so missed runs are fine. A step already outside the window
  is only caught by the 40% warning, and distributions below 40% not at all.
- Calendar-panel vol (weekend rows forward-filled, so 0% filler returns dilute 20-row vol): Fragility
  legacy pillars (~1631), `compute_stress_contributors()` (~2074), `compute_regime()` ACWI vol20
  (~2122), `compute_fragility_trend_legacy()` (~2451), RAS median vol percentile (~3573). Not fixed.
- Trading-day panel drops weekend rows for 24/7 tickers (BTC/ETH/SOL), so their weekend moves fold
  into Monday returns (BTC-USD vol_20d 75.8% trading-day vs 80.5% calendar on 2026-12-18 data).
- `compute_metrics()` vol/Sharpe have no min_periods: a ticker with 3 returns gets a vol from 3
  returns and Sharpe clipped to 5.0, not NaN.
- Risk accordion headers ("Avg vol", "Avg DD", "Avg Sharpe") use the mean, not the median, and the VOL
  section's "Avg vol" includes ^VIX/^VIX3M, whose cells show N/A. BNO dislocation badge uses `vol_now`
  (6-return vol) > 50%.
- Market tone rising-risk share is 45/115 = 39.1% after the vol window fix, just under the 40% gate.
- `market_pulse.json` export still has `_NAME_OVERRIDES` for ^IRX and BNO (bk_market_dashboard.py
  ~6970); now redundant with the corrected UNIVERSE names but harmless. Its comment still says the
  UNIVERSE names are wrong.
- Module docstrings still say "114-instrument" (line 4) and "all 97 instruments" (~1604).
- Old names "2Y Treasury Yield" (^IRX) and "WTI Oil (BNO proxy)" remain outside the dashboard UNIVERSE:
  `layer1_data.py` INSTRUMENT_REGISTRY (lines 183, 194) -> `data/panel_v22_metadata.csv` (^IRX row;
  export reads only `asset_class` from it), and `tools/fragility_migration/ticker_mapping.json`
  (`bkiq_name`, copied from UNIVERSE when ticker_mapping.py was last run; matched by ticker, not shown).
- Archived 2026-12-19 to C:\Users\bhave\Python trial\_archive_2026-12-19\ (outside the repo);
  refresh_volumes_cache.py still untracked, decision pending.

## Backlog (status not re-verified)
- N4: Edge-tab Calm->Moderate label (verify live).
- Data Health strip v2.
- TEDRATE retirement.
- Layer 2 (calculated fields), then Opportunity Score rebuild.
- Backtests: Opportunity Score; Fragility predictive validity.
- Cosmetic items #46, #48.
- "REDUCE/INCREASE EXPOSURE" labels vs the no-advice disclaimer.

## Next
1. Decide on AI Pulse timing.
2. Then core enhancement work.
