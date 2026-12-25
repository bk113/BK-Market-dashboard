# PROJECT_STATE.md

Last updated: 2026-12-25 (Layer 1 winsorization restored)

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
- PR #13 `fix/cache-step-repair` (27da634), data only: `data/prices_cache.csv` closes of 29
  tickers (oldest-10 fresh/cached ratio > 1% from 1) replaced with a fresh full-history fetch on the
  cache's existing non-NaN dates; removed PDBC's fake -24.2% day on 2026-10-12. Volumes unchanged.
- PR #14 `fix/weekly-full-refresh` (b651002): `download()` full-refresh mode (Mondays UTC, or env
  `BK_FULL_REFRESH` 1/true; workflow_dispatch input `full_refresh`) re-bases every cached price and
  volume column on a full-history fetch, then runs the normal incremental refresh.
- PR #15 `fix/latest-bar-gap-repair` (15354e2): `download()` fills latest-bar NaN closes (Yahoo bars
  with close = null) on recent dates with >= 80% coverage, from history(period=10d), else gated chart
  metadata; volume cells only where the same cell was a price gap; market_pulse.json fresh=false if
  < 95% of price columns have a close on price_as_of_date.
- PR #16 `refactor/shared-freshness` (1488776): `market_freshness.py` holds the NYSE session rule,
  session_close_utc(), gap repair and fresh_rule() for the dashboard and AI Pulse; AI Pulse uses the
  newest date across names, lists basket_stale_tickers and fails when stale past close + 90 min.
- PR #17 `fix/edge-backtest-trading-days` (4d5de97): Edge backtest on NYSE sessions, last 1260
  sessions with labels from the full rule-based regime history (no Calm default), period text from data.
- PR #18 `fix/labels-accuracy` (15aa1a5): text only: "DD 1Y high" labels, momentum rows, Fragility
  and pillar captions, trend legend, Edge backtest Moderate wording.

## Open
- fix/restore-winsorization (PR B, until merged): Layer 1 daily-return winsorization back on.
  Bounds (0.1%/99.9% whole-sample quantiles, layer1_data.py:879-880) are kept between runs and
  refit only when the file is missing/empty or on Mondays UTC; data/clip_log.csv is written every
  run and the Data Health strip shows the real count. clip_daily_returns() no longer fills NaN rows.
  Same cache: 497 clips / 112 instruments, system Fragility 68.8 both sides, max core change SLV +1.3,
  no label change. The first CI run after merge writes winsorization_report.csv (112 rows) and
  clip_log.csv (both already in the workflow's git add list).
- Look-ahead: winsorization bounds are fitted on the full history and applied back to it. Fine for
  the live score; the Fragility out-of-sample test must use point-in-time bounds.
- Calculation fix pending (calendar-panel PR): Opportunity momentum uses 21/63/126 rows of the
  calendar panel (bk compute_bk_opportunity_scores, called from build_web_html with `prices`); it
  should move to trading sessions (1M/3M/6M = 21/63/126 sessions). Text now describes it as is.

## Known issues
- AI Pulse lands 3-11 h after its cron time because of GitHub Actions queue lag.
- `docs/data/manual_indicators.json`: all values are null.
- Breadth history has no marker for the basket change from 25 to 27 equity names.
- `CODE_MAP.md` §13.x needs a review against the current code.
- Winsorization side notes (PR B, not changed): BIL gets ~40 clips a run because its bounds
  (-0.0002/+0.0007) are rounded to 4 dp on a series that moves in 0.0002 steps; the Data Health
  strip colours any count > 5 red, so it will show ~497 red although 0 clips fall in the last 21
  sessions (all are historical); FRAGILITY_V23_SCORED has 44 tickers (BND, EWQ and USO of
  the native 47 are not scored in the registry), so the "median of 47" is a median of 44; EWT 2026-11-20 -11.0%
  then 2026-11-23 +18.0% in prices_cache looks like a bad print (clipped to +7.8%).
- Distribution drift (Yahoo re-adjusts all earlier closes at every distribution; the 2% guard
  misses monthly bond-ETF steps of ~0.3-0.5%): fixed by the weekly full refresh (PR #14);
  between Mondays old rows can drift by one week of payouts.
- Guard caveat (between full refreshes): the overlap check sees only the fetched window. Using
  the oldest 10 overlap dates, it catches a split or distribution while most of those dates
  precede the ex-date (ex-date within roughly the last ~50 calendar days), so missed runs are
  fine. A step already outside the window is only caught by the 40% warning (or the next
  weekly full refresh).
- Cache writes in `download()` are plain `to_csv()` on the live file (prices and volumes), not
  temp file + `os.replace`; a crash mid-write could truncate a cache. Not changed (scope).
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
- Half-day sessions (e.g. 2026-12-24, close 18:00Z): the gap-repair metadata fallback requires
  regularMarketTime >= 20:00Z, so it never fires on a half day (history path still works).
- volumes_cache.csv 2026-12-23: BTC-USD, ETH-USD, SOL-USD volume NaN while their prices exist; not a
  price gap, so gap repair leaves it. Volume merge uses concat + keep="last" (whole-row replace), unlike
  the price update() merge.
- Gap-repair coverage counts every cached price column (crypto included), so weekend rows (~6/116) and
  pre-close rows are always skipped, as intended.
- AI Pulse timing vs the new red rule: in summer (close 20:00Z) the 21:30Z primary cron is exactly at
  close + 90 min, so a stale primary run goes red before the 22:45Z safety retry. In winter (21:00Z)
  the primary only warns. gap_repair() only checks today's date after 22:00Z, so only the safety run
  can repair same-day lagging names.
- AI Pulse full run writes ai_pulse.json with plain open()/json.dump (not atomic, NaN allowed);
  only the FRED-only path uses _write_json_atomic(). Not changed (scope).
- daily_dashboard.yml installs unpinned yfinance (and every other package); not changed.
- pandas_market_calendars is not installed in the local Python, so local dashboard runs use the
  weekday/21:00Z fallback (no holidays, no early closes); CI installs it.
- Regime engine inputs (ACWI vol20 and drawdown) are computed on the calendar panel (weekend rows
  forward-filled, 0% returns dilute vol); the Edge backtest uses those labels as is. Its warm-up is
  252 calendar rows of valid vol/dd (first label 2020-08-22 on the current cache, 187 sessions after
  the first price).
- Backtest vol is the root mean square of daily returns (not the demeaned std); kept as is.
- build_web_html() raises if frag_df or regime_data is None (unbound rc_ / drivers).
- PPTX bubble legend states fixed DD thresholds (-15% / -7%), but the RAG signal is self-relative
  (P10/P30 of each instrument's own history); PPTX tone text "instruments in drawdown >15%" counts
  RED signals, not drawdowns > 15%.
- Regime drivers (ACWI drawdown) use a 252-row peak on the calendar panel (~8 months), while the
  HMM docstring says "drawdown from 1Y peak"; AI prompt says "from peak" (accurate). Not changed.
- Fragility trend chart: dashed reference line at 50 (ELEVATED starts at 55) and no band split at 40;
  legend now says so. Trend data labels are still Moderate/Stressed/Crisis internally (not shown).
- docs/index.html shows the new labels only after the next dashboard run (not committed here).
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
