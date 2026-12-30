# CLAUDE.md — BK-Market-dashboard

## Session start
1. Read the section headers of `CODE_MAP.md` (`grep -n "^## \|^### " CODE_MAP.md`), then `README.md` and `PROJECT_STATE.md`.
2. Run `git status` and `git branch`.
3. Before starting any branch: `git checkout main && git pull --ff-only`, then branch from main.

## Repo map
- `bk_market_dashboard.py` → `docs/index.html`, `data/prices_cache.csv`, `docs/data/market_pulse.json`
  (run daily by `.github/workflows/daily_dashboard.yml`).
- `scripts/fetch_ai_pulse.py` → `docs/data/ai_pulse.json`; with `docs/data/manual_indicators.json`
  feeds `docs/ai.html` (run by `.github/workflows/update-ai-pulse.yml`).
- FRED CSVs: `tools/fragility_migration/fred_manual/<ID>.csv` (header `observation_date,<ID>`).
- Function-level detail: `CODE_MAP.md` (§13 = AI Pulse).

## Rules
- Never merge. Push the branch and report the compare link.
- Test runs: never run the dashboard in the main checkout. Use a throwaway worktree
  (`git worktree add ../md_scratch main`), run there, delete it after. If a tracked file is
  modified by a test run, `git restore` it before committing.
- Workflows: one `git add` per path.
- Official closes only. Never publish intraday values with `fresh: true`.
- JSON output: no NaN (`allow_nan=False`) and atomic writes (temp file + `os.replace`).
- Basket aggregates use the median, not the mean.
- FRED OAS series are published in percent; show them in bps (x100).
- In `print()`, keep ASCII `->`; do not replace it with Unicode arrows (the Windows console
  codepage cannot encode them).
- Do not remove any page or data file without asking.
- Do not change Fragility, regime or RAG logic unless asked.
- Strict scope: note adjacent issues in the report; do not fix them unasked.
- After each merge, fast-forward local main to origin/main; the CODE_MAP check test must pass before a PR is opened.

## End of every task
1. Update `CODE_MAP.md` for what changed (sections + §12 update log).
2. Update `PROJECT_STATE.md`.
3. Report: branch, commit hash, files changed, compare link
   (`https://github.com/bk113/BK-Market-dashboard/compare/main...<branch>`),
   what was verified, and what was NOT run.

## docs/next (new site) is built by CI
- Do not commit docs/next/* in a PR. The daily workflow builds and commits it from docs/data/site.json.
- A PR that changes site_src/, tools/build_site.py or tools/next_charts.py (or the site.json contract) is published by BK clicking Run workflow once after the merge; say so in the PR report.
- Since #13 the site root is also built by CI (`python tools/build_site.py --out docs --in-place --root-prefix ""`) and so is the legacy page (`bk_market_dashboard.py --html` writes docs/legacy/index.html). Do not commit in a PR: docs/index.html (the new Overview after the swap), docs/performance, docs/risk, docs/opportunities, docs/ai-pulse, docs/trust, docs/assets/site.* and tokens.css, docs/legacy/ and docs/next. docs/assets/og-card.png is the one committed file there (made by hand with tools/make_og_card.py).
- A PR that changes bk_market_dashboard.py legacy output is also published by BK clicking Run workflow once after the merge.
