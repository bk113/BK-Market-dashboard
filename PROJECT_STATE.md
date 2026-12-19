# PROJECT_STATE.md

Last updated: 2026-12-19

## Merged
- PR #1 `feature/timing-fix-and-ai-page-refresh`: AI Pulse timing fix and page refresh.
- PR #2 `feature/market-pulse-json`: `docs/data/market_pulse.json` export and daily FRED refresh.
- PR #3 `fix/trading-day-windows`: metrics, Fear & Greed and breadth on NYSE trading days.
- PR #4 `feature/fred-manual-credit-panel`: AI Pulse credit panel reads the manual FRED CSVs
  (live fetch as fallback), OAS in bps, source/age/stale per series, FRED-only refresh when
  prices are already captured.

## Open
- Nothing.

## Known issues
- AI Pulse lands 3-11 h after its cron time because of GitHub Actions queue lag.
- `docs/data/manual_indicators.json`: all values are null.
- Breadth history has no marker for the basket change from 25 to 27 equity names.
- `CODE_MAP.md` §13.x needs a review against the current code.

## Next
1. Decide on AI Pulse timing.
2. Then core enhancement work.
