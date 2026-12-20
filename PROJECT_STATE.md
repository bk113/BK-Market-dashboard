# PROJECT_STATE.md

Last updated: 2026-12-20 (ITA/SOXX split repair)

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

## Open
- fix/split-repair-ita-soxx (until merged)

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
