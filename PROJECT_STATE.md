# PROJECT_STATE.md

Last updated: 2026-12-19 (after archiving untracked files)

## Merged
- PR #1 `feature/timing-fix-and-ai-page-refresh`: AI Pulse timing fix and page refresh.
- PR #2 `feature/market-pulse-json`: `docs/data/market_pulse.json` export and daily FRED refresh.
- PR #3 `fix/trading-day-windows`: metrics, Fear & Greed and breadth on NYSE trading days.
- PR #4 `feature/fred-manual-credit-panel`: AI Pulse credit panel uses the later of the manual
  CSV and the live fetch, OAS in bps, source/age/stale per series, FRED-only refresh when
  prices are already captured.

## Open
- chore/archive-gitignore (until merged)

## Known issues
- AI Pulse lands 3-11 h after its cron time because of GitHub Actions queue lag.
- `docs/data/manual_indicators.json`: all values are null.
- Breadth history has no marker for the basket change from 25 to 27 equity names.
- `CODE_MAP.md` §13.x needs a review against the current code.
- `daily_dashboard.yml` has 3 multi-path `git add` lines (index+caches, panel_v22 x5, reports);
  a missing file silently aborts that whole add; needs a separate PR splitting them.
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
