# PROJECT_STATE.md

Last updated: 2026-12-21 (copy and label fixes)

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

## Open
- fix/copy-labels (until merged): ordinal suffixes, entropy -0.00, BNO and ^IRX names, Edge
  Sharpe/drawdown note from the numbers, "IN-SAMPLE RESULT" label, derived instrument counts,
  six-pillar text, AI Pulse layer/instrument counts from the JSON.

## Known issues
- AI Pulse lands 3-11 h after its cron time because of GitHub Actions queue lag.
- `docs/data/manual_indicators.json`: all values are null.
- Breadth history has no marker for the basket change from 25 to 27 equity names.
- `CODE_MAP.md` §13.x needs a review against the current code.
- Layer 1 winsorization is OFF since 2026-10-12: build_canonical_panel.py:443 overwrites
  winsorization_report.csv with an empty table every run; _load_winsor_bounds() treats <10 bytes
  as missing; ClipLog.flush() and refresh_winsor_bounds() are never called. Needs BK go-ahead +
  before/after Fragility regression.
- No split guard yet: on a cache hit `download()` re-fetches only the last 60 days
  (bk_market_dashboard.py:727) and `update()`s them into the cache (:758); older rows are never
  re-adjusted, so a split leaves a step in the cache (ITA and SOXX 3:1 on 2026-09-08, repaired
  by hand in fix/split-repair-ita-soxx). Guard planned as PR C2.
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
