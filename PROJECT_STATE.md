# PROJECT_STATE.md

Last updated: 2026-12-30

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
- PR #19 `fix/display-accuracy` (cbc8d99): displayed returns and DD 1Y high use raw adjusted closes
  for every ticker (RETURN_SANITY_MAX blanking and the +/-15% DD cap removed; BNO YTD now +108.18%,
  SLV DD 1Y high -56.5% -> -63.7%, PPLT -48.3% -> -50.4%, PALL -54.3% -> -54.7%); DATA REVIEW
  badge/note replaced by one neutral BNO line; Fragility caption "44 scored instruments" from
  frag_df.attrs n_system; display names fixed (XAR, IGIB, SHY, EFA, EWH, FLGB, LIT, URA, USD/BRL,
  USD/CAD, USD/KRW, USD/MXN). Fragility, regime and Opportunity values unchanged.
- PR #20 `docs/audit-2` (517b7e8): docs only; Audit 2 (25 Dec) findings below.
- PR #21 `fix/restore-winsorization` (8a7ec4f): Layer 1 daily-return winsorization back on (full-sample
  0.1%/99.9% bounds, refit when missing/empty or on Mondays UTC); clip_log.csv written every run; Data
  Health "tail trim: N in last 5 sessions". Clipped returns feed the Fragility inputs only. Same cache:
  461 clips / 112 instruments, system Fragility 68.8 both sides, no label change.
- PR #22 `fix/hmm-filtered-posterior` (a807404): HMM probabilities = filtered posterior over the trailing
  252 rows (was the fitted start state: always Moderate, entropy 0). Same cache: Stressed 99.93% /
  Crisis 0.07%; agreement 2/3 -> 3/3; consensus Stressed both. Transition risk not displayed.
- PR #26 `fix/performance-display` (b116297): YTD from the prior 31 Dec close, yields in bp with a
  dagger on yield and volatility-index rows, COMMODITY EQUITIES group, FX quote-direction names, "Vol 21D".
- PR #23 `fix/regime-sessions` (e0483bd): regime state machine on ACWI NYSE sessions with
  data/deep_history/ACWI.csv spliced in front (median ratio over the first 20 overlapping sessions,
  ~0.9932, recomputed each run). 4,446 labels from 24 Apr 2009; Stressed 4 sessions since 21 Dec; 10
  episodes from 2008; Edge BK +31.7% / Sharpe 0.12 / max DD -20.6%. HMM, GMM, Fragility, Opportunity
  and market tone unchanged.

## Workflow: docs/next (from #12c-2)
- docs/next is built and committed by the daily workflow (`daily_dashboard.yml`, step "Build new site (docs/next)",
  non-blocking). PRs that change `site_src/`, `tools/build_site.py` or `tools/next_charts.py` must NOT commit
  docs/next; after such a PR merges, BK clicks Run workflow once to publish it.

## Open
- Branch `feat/site-root` (Task #13; pushed, no PR; from origin/main 7e45cb6). The new site goes to the docs root:
  `tools/build_site.py --out docs --in-place --root-prefix ""` (new daily-workflow step after the docs/next build)
  writes only the six pages and docs/assets/site.css, site.js, tokens.css; the legacy page moves to
  docs/legacy/index.html (ai.html links one level up, noindex, notice "This is the previous version of the site.
  Open the current version."). Root pages carry canonical / Open Graph tags and the committed social card
  docs/assets/og-card.png; every page has a description meta with the tracked count. AI Pulse: one note "Manual
  sections: being rebuilt for 2027" replaces the four manual sections when all four are unavailable (from 29 Dec
  2026 with the current data). Trust shows the disclosure once. Tests find the legacy page through
  tests/legacy_page.py, so they pass before and after the first run. After the merge BK clicks Run workflow once:
  that run replaces the root page with the new site and creates /legacy/. Rollback: revert the merge commit on main
  and click Run workflow once (docs/index.html is the legacy page again at the next run; the CI-built root folders
  and docs/legacy/ stay on disk until removed by hand).
- Merged as PR #42 (f969e5c): branch `feat/pre-share` (Task #14; from origin/main 208136c). AI Pulse Lessons section is a manual
  block (as-of 2026-10-29, "Oct 2026", same 60-day rule, existing `applyManualExpiry`): hidden from 29 Dec 2026,
  one line "Not shown: no data, or as-of Oct 2026 older than 60 days"; text kept in ai.html. Trust About shows four
  paragraphs (about.json); disclosure items 1 and 6 reworded (BK approved, items 2-5 unchanged). RiskLive EWJ/GLD
  pin replaced by fmt_num(site.json score, 1). Changes site_src/: after the merge BK clicks Run workflow once.
  To show Lessons again: re-review the text and move `data-asof` on `#watch` forward.
- Branch `feat/what-changed` (Task #11d; pushed, no PR; from main 8a5ed82). site.json `previous` (summary of the
  file published for the previous price date; carried forward on a same-date re-run) and `what_changed` (14 rows,
  events); Overview strip "What changed since the previous session". `generate_ai_commentary()` retired (output
  shown nowhere); workflow env line kept (`ANTHROPIC_API_KEY` still used by `select_top_headlines()` and
  `scripts/fetch_ai_pulse.py`). Contrarian gate on the raw F&G score; F&G colour chains from `FG_BAND_EDGES`;
  check_code_map checks signature-like anchors as defs; "pages" wording in `universe.excluded`. Replay main vs branch
  (same cache, clock pinned): index.html, ai.html, market_pulse.json, ai_pulse.json byte-identical. A run on the
  same price date as the committed file (e.g. the Run workflow click) gives previous = null (nothing to carry);
  the strip first appears on the first run with a newer price date.
- Merged as PR #40 (0f58d68): branch `feat/next-site-d` (Task #12d; from main 290354a). site.json schema 1.1:
  `performance.rows[].trend_20d` (legacy spark, 2 dp) and `regime_history` (compute_regime stats, episodes, header and
  note), 559,732 bytes on 2026-12-28 data. Performance Trend 20D sparklines; Risk fragility-by-class, regime
  statistics and crisis episode tables; Expand / Collapse all on Performance and the Risk volatility table; Trust
  validation labels; title-form stress class; LinkedIn URL in about.json; CLAUDE.md docs/next section. Not built: the
  Exposure ccy column (B3), because 26 rows' currency differs from the instrument's USD quote. After the merge BK clicks Run
  workflow once: the build needs a 1.1 site.json, so until then the build keeps the previous docs/next.
  #12d-fix: the class median score and regime median length show 1 dp (Stressed 4.5).
- Merged as PR #39 (9c06a90): branch `feat/next-site-ci` (Task #12c-2; from main 7bccd93). Daily workflow: jinja2==3.1.6 on the
  pip line, build step after "Run dashboard" (continue-on-error, 5 min), `git add -A docs/next || true`. build_site:
  old output restored if the swap fails, all 10 files checked, exit 1 on any error. Tests: `BuildFailSafe`,
  `tests/test_workflow_ci.py` (needs PyYAML, which md_venv lacks: skipped there). Fresh venv with only jinja2 builds
  the same bytes. No docs/next in this PR.
- Branch `feat/correlation-block` (Tasks #11b, #11c; pushed, awaiting review; from main f803216). #11b: site.json
  `correlation` block (change in 60-session correlation of the 20 heatmap names vs 21 and 63 sessions earlier, pair
  table with a conservative Fisher z flag, 504-session history; PIT audit pass) and Risk chart `correlation_change`;
  legacy heatmap unchanged. Heatmap constants now module level.
  #11c: daily refresh of the three credit OAS CSVs (separate list; levels panel and staleness report
  unchanged); F&G footnote now states the code's bands (<=25/<=45/<=55/<=75); F&G components chart moved to Overview.
- Branch `feat/next-site-a` (Task #12a; pushed, awaiting review; from main d17e3bd). `tools/build_site.py`
  builds `docs/next/` (generated, committed; preview /next/ after merge, noindex) from site.json: Overview (strip,
  definitions, RAG-by-class and Fear and Greed exhibits) and Performance (gainers/declines exhibit, sortable table by
  class); Risk, Opportunities, AI Pulse, Trust are "Not built yet" stubs. Same live data vs docs/index.html: 689
  Performance cells and 10 strip values equal; one cell differs by rule (SHY 1M legacy "-0.00%", new "0.00%").
  Disclosure: D29 phrase removed together with its sentence "It is ... to any audience." (BK to confirm).
  Not in 12a: Risk/Opportunities/AI Pulse/Trust content, correlation exhibit, "What changed" (#11d), workflow (12c).
  Jinja2 is required (installed in md_venv; the workflow does not install it yet).
  Follow-up: merged origin/main (#35); disclosure uses the compliance wording (no "dashboard"); charts scroll
  inside their container below 700 px (SVG min-width 760 px; 400 px: no page scroll, chart text >= 8 px).
  Merged origin/main 15ff598 (site.json with `correlation`, 29 Dec 06:53 UTC run); "They are built and maintained";
  docs/next rebuilt from that file. Same data vs docs/index.html: 689 Performance cells and 10 strip values equal.
- Branch `feat/next-site-b` (Task #12b; pushed, awaiting review; from main 3f49884). Risk page (volatility and
  correlation-change exhibits with 21 / 63 tabs, correlation tables, fragility table, regime panel, stress
  contributors, vol / drawdown / Sharpe by class, F&G components) and Opportunities page (ranking, screens; no
  allocation, D28); RAG shown as pills with the A5 legend, return text green / red only in price classes. RAG
  calculation unchanged (RAG v2 is a separate PR). Live parity vs docs/index.html: 423 Risk cells equal, 7 pillar
  "+0.0" -> "0.0" and 2 exact-half scores (EWJ 82.5, GLD 62.5: legacy 82 / 62, new 83 / 63) differ by rule.
  Risk page is ~437 KB (two 20 x 20 heatmaps). Not in 12b: AI Pulse, Trust (12c), workflow (12c).
  Follow-up #12b-fix: fragility table fits 1100 px (class under the name), scores 1 dp (EWJ 82.5, GLD 62.5), volatility
  title in title form, pair tables aligned. Legacy parity: 425 Risk cells equal, 7 pillar "+0.0" differ by rule.
- Branch `feat/next-site-c1` (Task #12c-1; pushed, no PR; from main de6c74c). Trust page (disclosure, sources and
  freshness, validation, point-in-time table, all 48 definitions verbatim with anchors, limitations grouped from the
  registry; About only when `site_src/content/about.json` is filled: LinkedIn URL left empty for BK) and the AI Pulse
  wrapper (docs/ai.html unchanged, same-origin iframe; `--root-prefix` "../" now, "" after the swap). Class labels in
  title form in Performance / Risk group headings, chart rows and the RAG title; disclosure sentence now "They are
  not a financial product ...". axe-core: 0 violations before and after (6 pages x light / dark); heading levels,
  captions, tab keys and print fixed. Parity unchanged: 689 Performance cells, 10 strip values, 425 Risk cells,
  2,087 Risk / Opportunities numbers. Not in 12c-1: workflow (#12c-2), change log, RAG v2, Fragility trend and
  credit charts, what-changed strip (#11d). ai.html shows its own header inside the frame and overflows by 4 px at
  400 px (release 2).
- Branch `feat/data-contract` (Task #11; pushed, awaiting review; from main b089908, merged with main 59b49d5 incl.
  `fix/panel-cut`). New `docs/data/site.json` (schema 1.0, ~322 KB) for the six-page site, written by `run_once()`
  via `site_contract.py` on `--html` runs; field reference `docs/data/SITE_SCHEMA.md`; workflow commits it. Parity
  test: 2,164 displayed values of index.html = site.json. Same cache vs main: index.html, market_pulse.json
  differ only in timestamps; ai.html untouched. PIT audit (`tools/PIT_AUDIT.md`): regime history, backtest labels,
  robust z, HMM/GMM pass; Fragility trend fails on all inputs (whole-sample winsorization bounds, max 0.14 pt) so
  it is not charted; credit spreads not audited. Credit OAS CSVs (IG, B, CCC) end 17 Dec: not refreshed daily.
- Branch `feat/next-kit` (Task #12-kit; pushed, awaiting review; from main 59b49d5). New files only:
  `tools/next_charts.py` (inline-SVG chart kit for docs/next/, D30; `fmt_num()` = the new site's rounding rule,
  Decimal ROUND_HALF_UP, U+2212), `site_src/static/tokens.css` (light/dark/system tokens, exhibit classes),
  `tools/build_kit_gallery.py` (fixture-data gallery, output outside docs/ and data/, not committed),
  `tests/test_next_charts.py`. No existing code touched; no dashboard run. Not wired into any build yet
  (`tools/build_site.py` comes later). Built in parallel with #11 `feat/data-contract`. Follow-up: merged
  origin/main (#11); trend_line threshold names in the right margin; heatmap column labels rotated -45 degrees
  when they do not fit (uncut at n = 20); gallery adds a 20 x 20 correlation exhibit. Known: a one-column
  heatmap group name is still cut ("Cryp..." in the 20 x 20 gallery).
- Branch `fix/ai-copy-refs` (Task #8b; pushed, awaiting review; from main 1165cae). ai.html: the two sentences that
  point at the circular-deals table read, while that block is hidden (today): "...(tied to its OpenAI cloud
  commitment; circular-deals table not shown: as-of older than 60 days) is a direct example." (credit note, 2nd
  commit) and "(circular-deals table not shown: as-of older than 60 days)" (Lessons card); original wording when shown. Regime stress subtitle: "own history
  (from 24 Nov 2019, or its first price date if later)", date from the data. Same cache vs main: only that subtitle
  and timestamps differ in index.html; market_pulse.json and all computed outputs identical (HMM last-digit noise).
- Branch `fix/session-cut` (Task #7c; pushed, awaiting review; from main d63d5bd). `_v23_session_index()` drops
  sessions after `last_completed_nyse_session(now_utc)` on both paths. Same cache (29 Dec bot commit), offline
  run_once(html) with now pinned to 2026-12-29 02:50Z (last completed session 28 Dec), main -> branch: system
  68.3 ELEVATED as of 29 Dec -> 66.6 ELEVATED as of 28 Dec (the page's price date); bands CRITICAL/ELEVATED/WATCH/LOW
  23/14/5/2 -> 25/13/4/2 (CPER, EMB ELEVATED -> CRITICAL; BNO WATCH -> ELEVATED); per name mean |chg| 1.78, max UNG
  -7.1; trend last 3 (24, 28, 29 Dec) 67.4/66.6/68.3 -> (23, 24, 28 Dec) 68.4/67.4/66.6, current 68.3 -> 66.6, 2Y peak
  89.2, trough 30.1, avg 57.3 unchanged; RAS 39.7 Defensive -> 40.2 Neutral (weights EQ Growth 15 -> 25, EQ Defensive
  25 -> 20, Fixed Income 30 -> 25); Opportunity mean |chg| 0.43 (max UNG +1.8), picks unchanged; INCREASE passing 3 ->
  2 (EMB out), REDUCE 15 both (top EWT, was SPY); tone MIXED both; AI prompt fragility 68.3 -> 66.6. Regime, backtest,
  F&G, metrics, signals 16/44/55, stress ranking, market_pulse.json identical; Performance, Risk, Analysis, Regime,
  About and Future tabs byte-identical.
- Session-cut follow-ups (not fixed): the calendar panel `prices` (download()) still carries the unfinished
  session as a forward-filled row (29 Dec: 118 columns, ETFs = 28 Dec close, crypto/FX live), read by the HMM/GMM
  inputs (ACWI return 0 that day), `rank_stress()`, the RAS vol percentile, Opportunity momentum and the legacy
  Fragility fallback; the page footer still says "(plus intraday ...)".
- Branch `fix/panel-cut` (Task #7d; pushed, awaiting review; from main b089908). `run_once()` cuts `prices` and
  `volumes` from `download()` in memory to rows <= `last_completed_nyse_session()` (`cut_to_last_completed_session()`,
  new) before any consumer, on every path (html, email, pptx). Cache, `panel_v22_*` and winsorization files are not
  written by the cut (byte-identical before/after the run, and main == branch). Weekend or holiday run: the last
  completed session becomes the last row; the crypto/FX (and forward-filled ETF) calendar rows after it are dropped
  from the in-memory panel only. Same cache, now pinned 2026-12-29 04:00Z, main -> branch: RAS 40.2 Neutral -> 38.6
  Defensive (vol percentile 57.1 -> 67.9: main's 29 Dec row added zero ETF returns; weights EQ Growth 25 -> 15, EQ
  Defensive 20 -> 25, Fixed Income 25 -> 30); stress ranking same top-10 names, KRW=X 97.4 -> 98.0 moves above GLD
  and BNDX; regime Stressed, HMM/GMM both Stressed, agreement 3 unchanged, HMM p_stressed 0.99938 -> 0.99932;
  Opportunity 20 of 44 scores move (max EWH 54.9 -> 52.1), top 5 EMB 78.0 replaces TLT 77.4; REDUCE 15 and INCREASE
  LQD, AGG unchanged; Alts pick ETH-USD 18.5 -> 19.2; correlation heatmap 244 of 380 cells (max BIL vs Gold +0.02 ->
  -0.05), avg 0.14 -> 0.13; footer "(plus intraday 2026-12-29)" gone. Fragility, trend, backtest, F&G, metrics,
  signals, tone, AI prompt and market_pulse.json identical; Performance, Risk, Fragility and About tabs
  byte-identical. Not fixed: HMM/GMM still fitted on the calendar panel with forward-filled weekend rows; heatmap
  caption "as of" uses the wall clock (29 Dec) while its data now end 28 Dec.
- Merged as PR #29: `fix/ai-pulse-and-stress` (Tasks #8, #9; from main 9621c49). Two commits.
  #9 Stress contributors (Regime tab): the nine names excluded as "known-corrupted" were checked on the cache;
  each largest one-day move is identical in Yahoo raw and adjusted closes and appears in a second series on
  that date (SLV -28.5% 30 Jan 2026 vs SIVR -28.6%, SI=F -31.4%; DBA -4.9% 13 May 2024 vs cocoa -17.5%), so
  `_STRESS_RANK_EXCLUSIONS` is empty (dict ticker -> defect with date and size). Ranked 106 -> 115. Top 7 before:
  VALE 98.8, URA 98.6, LIT 98.5, ICLN 98.4, KRW=X 98.1, EWY 98.0, EWT 97.6; after: SLV 99.4, VALE, URA, LIT, ICLN,
  KRW=X, EWY (EWT 8th, GLD 9th 97.6). Percentiles 1 dp, cut line "Top 7 of 115 ranked; ranks 1 to 10 span 97.2
  to 99.4", subtitle (calendar panel, whole-sample since 24 Nov 2019, not a state-machine input), Class
  "Commodity equities"/"Commodities", Excluded line. Offline run_once(html) on main vs branch, same cache:
  Fragility, trend, regime (bar HMM last-digit noise), backtest, Opportunity, RAS, allocation, F&G, metrics,
  signals 15/43/57, AI prompt and market_pulse.json identical; index.html differs only in timestamps and panel 3b.
  #8 AI Pulse: four vol figures labelled (pooled std is the headline; mean of per-name vol is the benchmark row);
  new equal-weight basket vol key and tile (18 Dec: pooled 76.99 / mean 71.40 / median 69.24 / EW 53.59;
  24 Dec: 56.84 / 53.36 / 51.90 / 37.13; 21 returns, 27 names). Counts and layer list from the JSON. Manual
  content expires 60 days after its as-of date at page load: all 7 manual indicators (no data), Privates and
  Circular deals (as of Sep 2026) collapse today to one "Not shown" line each (content kept in the file).
  Template synthesis without judgement words. bk generate_ai_commentary() output is not displayed (call order
  unchanged); its `dd_pct` prompt field is the ACWI drawdown % (dd_now), not a percentile.
- AI Pulse follow-ups (found on `fix/ai-pulse-and-stress`, not fixed): new vol keys appear only after the next
  AI Pulse workflow run; history entries hold the pooled figure only; lead/lag and breadth extremes still pick
  n=1 layers and credit layers; typed editorial sentences with judgement words kept on ai.html (Lessons,
  section notes, caveats); the full run still
  writes ai_pulse.json non-atomically with NaN allowed; manual_indicators.json has 7 entries (brief said 8).
- Branch `feat/fragility-44-scope` (Task #7; pushed, awaiting review; from main f2a3c33). Same cache (24 Dec
  session), offline run_once(html) on main vs branch:
  A. v2.3 score and trend run on US sessions only (`_v23_session_index()` -> `compute_v23(sessions=)` ->
     `drop_non_session_rows()`, 70 holiday rows dropped, returns not recomputed). System 68.84 ELEVATED (25 Dec
     holiday row) -> 71.25 CRITICAL as of 24 Dec (old 24 Dec row 70.99). Per name vs the old 24 Dec row: mean
     |chg| 0.98, max 3.26 (TLT); vs what the site showed (25 Dec row): mean 2.39, max 7.17 (EMB). Trend ends 24
     Dec (current 68.8 -> 71.2, 2Y peak 90.9 -> 89.8, trough 31.6 -> 31.3, avg 57.4 -> 57.6).
  B. (D19/D21) Fragility display, screens and Opportunity on the 44 v2.3 names only; legacy engine kept in code
     (rollback flag / v23 failure), `compute_fragility_hybrid()` unused. Tab rows 104 -> 44, bands 27/10/6/1 =
     44 = TOTAL; caption "44 scored instruments", no legacy text. Opportunity scores 118 -> 44 (momentum ranked
     within the 44); INCREASE passing 7 -> 2 (LQD, AGG); REDUCE passing 30 -> 16; top risk SPY -> EWT.
  C. `_compute_validation_summary()` T1/T2 from the same run (`validation.json`), not 0.074 / 0.005. All-rows
     run (CLI default): T1 0.0825, EW 0.0999, gain -0.0173. Session run (dashboard): T1 0.0967, EW 0.0802,
     gain +0.0165.
  D. RAS 39.5 -> 38.7, Defensive both, bucket weights unchanged; market tone MIXED both; AI prompt fragility
     68.8 ELEVATED -> 71.2 CRITICAL. Allocation picks: EQ Defensive XLP -> XLV, Alts ITA -> ETH-USD (score 19).
     Regime (bar HMM `hmm_probs` last-digit run-to-run noise, reproduced on main alone), backtest, F&G,
     metrics, signal counts 15/43/57 byte-identical; Performance, Risk, Analysis, Regime, About tabs identical.
  E. (Task #7b, 2nd commit) Cross-holiday return restored on the sessions path:
     `fragility_v23.restore_cross_gap_returns()` after `drop_non_session_rows()` fills NaN return cells that have
     a price on the row and on an earlier kept row with `prices.ffill().pct_change(fill_method=None)`, clipped to
     the Layer 1 winsorization bounds; no other cell changes; the CLI (`sessions=None`) path is unchanged. Same
     cache: 6,728 cells in 70 rows (69 post-holiday rows + 10 FX cells on 22 Apr 2025), 6 already at the bound.
     Against fe3b1c7: system 71.2 CRITICAL -> 67.4 ELEVATED; bands 27/10/6/1 -> 25/13/5/1 (XLF, XLV CRITICAL ->
     ELEVATED; EZA WATCH -> ELEVATED); per name mean |chg| 1.12 (median 0.5), max XLV -10.3, EWZ +8.3; trend 24 Dec 67.4, 2Y
     peak 89.2 / trough 30.1 / avg 57.2; T1 0.0967 -> 0.1002 (pass), T2 gain +0.0165 -> +0.0210. Against main:
     RAS 39.5 -> 39.9 (fe3b1c7 38.7), Defensive, weights unchanged; tone MIXED; picks EQ Defensive XLP -> XLV,
     Alts ITA -> ETH-USD; REDUCE 30 -> 15 (fe3b1c7 16; XLF out), INCREASE 7 -> 2 (LQD, AGG); Opportunity 118 ->
     44 (vs fe3b1c7 mean |chg| 0.28, max XLV +2.6). Regime (HMM last-digit noise only), backtest, F&G, metrics,
     signals 15/43/57 and the Performance, Risk, Analysis, Regime and About tabs identical to main.
- Fragility-scope follow-ups (found on `feat/fragility-44-scope`, not fixed):
  - Fixed in the session path (Task #7b, `restore_cross_gap_returns()`): the return on the session after a US
    holiday is restored there. Root cause stays: `build_panel_from_layer1()` writes `panel_v22_returns.csv` as
    `prices.pct_change()` without fill, so the file (and the CLI `sessions=None` path) still has NaN on those
    rows. Crypto's holiday-day return is still dropped with the row.
  - The v2.3 panel is not cut at the last completed NYSE session (unlike `load_trading_day_panel()`): a run
    during an open session scores a partial row.
  - `fragility_v23.py` CLI (`compute_v23()` without `sessions`) still scores holiday rows.
  - `_compute_validation_summary()` < 100-row fallback still returns constants for T5/T6 (0.679 / 0.048); the
    engine dashboard's crash backtest block is placeholder values.
  - On a v23 failure (or `USE_V23_FRAGILITY = False`) the legacy frame (115 rows with N/A rows) is shown.
  - Framework Observations shows "Fragility N/A" for names outside the 44 (3 of 4 today).
  - Adapter comments in bk (~2996-3018, "imported unmodified", hybrid wording) and `_na_reason()` (reachable on
    the fallback only) describe the old display; `IFM_43_TICKERS` is legacy-only.
  - HMM `hmm_probs` differs in the 15th digit between runs of the same code (floating point; regime label,
    consensus and Regime tab unaffected).
- Branch `fix/risk-rules` (merged as PR #27). Same cache (24 Dec session), before
  -> after: one vol-direction rule (ratio Vol 21D / Vol 1M ago, rising >= 1.10, easing <= 0.90): Risk tab
  14/18/83 -> 14/18/82 + N/A ^VIX (ratio 0.53, easing in the 115-row count); `_count_rising_risk()` 16 -> 14;
  AI `vol_rising` and Edge "rising-volatility instruments" 23 of 115 -> 14 of 114; tone MIXED both sides.
  Displayed Sharpe rf = trailing 252-session mean of ^IRX = 3.77% (was 4.5%; fallback 4.5% printed): SPY
  0.33 -> 0.37, QQQ 0.33 -> 0.36, TLT -0.87 -> -0.79, BTC-USD -1.06 -> -1.04; backtest keeps 4.5%. Risk and
  Fragility group rows show medians over displayed cells ("n of N"). F&G Volatility on ^VIX: 50.9 -> 98.4,
  composite 57.3 -> 64.1 (Greed both); RAS kept on the old F&G input (score_ras_input) so RAS/bucket are
  unchanged. Pillar display names Volume / Co-movement / Tail risk (CVaR). Header, Framework Observations
  and Risk-note text fixes; Signal legend note. Fragility, regime, Opportunity, factors, backtest, RAG,
  allocation identical.
- Branch `fix/backtest-session-labels` (local commit, NOT pushed; awaiting review): Edge backtest on the
  full session-label history (27 Apr 2009 - 24 Dec 2026, 4,445 sessions): BK +405.7% / CAGR 9.6 / vol 9.7
  / Sharpe 0.53 / max DD -20.6; SPY +1,080.6 / 15.0 / 17.2 / 0.61 / -33.7; 60/40 +470.3 / 10.4 / 10.4 /
  0.57 / -27.2; held 3,566 / 674 / 204. Last 1,260 sessions unchanged from before (BK +31.7 / Sharpe 0.12).
  Adds controls (static mix at BK average held weights +411.9 / 0.49; static Moderate +465.8 / 0.50),
  sub-periods and SPY next-session stats by label; no SPY substitution or Calm fallback (unavailable ->
  {} with the reason on the Edge tab); hard-coded 0.30 correlation removed. Shared
  `_splice_deep_history()`; regime output unchanged.
- Backtest follow-ups (not done): volatility is the RMS of daily returns, not the standard deviation;
  rf is a constant 4.5% (`BACKTEST_RF`; the displayed Sharpe uses the trailing ^IRX mean since
  `fix/risk-rules`); `generate_ai_commentary()` runs before `compute_backtest()`
  in run_once, so the AI prompt's backtest fields (incl. years) are always "N/A" (its output is not displayed
  anywhere, so left as is on `fix/ai-pulse-and-stress`).
- Look-ahead: winsorization bounds are fitted on the full history and applied back to it. Fine for
  the live score; the Fragility out-of-sample test must use point-in-time bounds.
- Calculation fix pending (calendar-panel PR): Opportunity momentum uses 21/63/126 rows of the
  calendar panel (bk compute_bk_opportunity_scores, called from build_web_html with `prices`); it
  should move to trading sessions (1M/3M/6M = 21/63/126 sessions). Text now describes it as is.

## Parked
- (a) compute_fragility_legacy() still clips PALL/PPLT/SLV/GLD at +/-15% per day (_FRAG_DAILY_CAP,
  bk:1831): their DD 1Y high is now raw, but their legacy Fragility is not. SLV and GLD are shown
  with the v2.3 score, so the cap reaches the displayed Fragility of PALL and PPLT only. Since
  `feat/fragility-44-scope` PALL/PPLT are not shown (legacy retired from display); fallback path only.
- (b) Done on `fix/ai-pulse-and-stress`: _STRESS_RANK_EXCLUSIONS empty after a per-name defect check.
- (c) tools/fragility_migration/ticker_mapping.json keeps the old bkiq_name values; canonical names
  (panel/bounds keys) still say "EQ | BAE Aerospace & Defence", "FI | US IG Credit (Intl)",
  "EQ | FTSE 100 (UK)"; IGIB sits in section FI_INTL.
- (d) Done on `fix/performance-display`: YTD base is the prior year-end close (BNO +107.66%).
- (e) pptx "Vol (vs 1M)" arrows (`_vol_chg_str()`) still use any rise, not `vol_direction()`.
- (f) RAS reads the pre-D9 F&G (VIXY volatility, `score_ras_input`); decide whether to move it to the
  displayed F&G (RAS 40 Defensive -> 41 Neutral on the 24 Dec cache, bucket weights change).

## Audit 2 (25 Dec)
Read-only, on main 4133b4a's code (bk line numbers are main's) and the 2026-12-24 cache. No code change.

1. Market tone. Site tone = calculate_market_tone() (bk:518-541): RISK-ON needs regime score >= 4,
   system Fragility < 55 and rising-risk share < 40%; RISK-OFF needs Crisis regime or Fragility >= 75;
   else MIXED. Used by the Overview pill (bk:3986-3990) and the Intelligence tab (bk:5541-5542).
   Today: regime Stressed (score 2), Fragility 68.8 -> MIXED. The second rule (RED >= 40% ->
   RISK-OFF, GREEN >= 50% -> RISK-ON) is only in render_pptx() (bk:6934-6958). render_pptx runs only
   with --pptx (bk:7511-7512); the workflow runs --html only (daily_dashboard.yml:52), so it is not on
   the site, in emails or in the AI prompt. Today it would also say MIXED (RED 15/115 = 13%, GREEN
   56/115 = 49%). Its text "drawdown >15%" / "within 7% of 52-week highs" does not match the
   self-relative RAG cut-offs (item 3).
2. Rising risk. _count_rising_risk() (bk:544-555): vol_20d >= 1.05 x vol_1m_ago. Today 16 of 115
   (13.9%; denominator len(df), bk:3983); all 115 have both values. Risk tab "VOL RISING" (bk:4108-4119)
   uses a different rule, (vol_20d - vol_1m_ago) >= +1pp: 14 rising, 18 stable, 83 easing. The AI
   prompt's vol_rising (bk:7537) uses a third rule, vol_20d > vol_1m_ago: 23.
3. RAG (bk:467-507). Signal = drawdown of the latest close from its rolling 252-row (trading-day panel)
   peak. Cut-offs are per instrument from its own drawdown history (trading-day panel from 2019-11-25,
   ffill limit 5): AMBER below its 30th percentile, RED below its 10th. Fixed -7% / -15%
   (bk:451-452) apply only with < 300 observations or a degenerate distribution: 0 tickers today.
   Missing drawdown -> AMBER. Examples (P30 / P10 / now / label): SPY -5.3% / -14.8% / -4.7% GREEN;
   TLT -12.7% / -23.6% / -8.5% GREEN; GLD -10.1% / -17.5% / -33.0% RED; BTC -35.8% / -54.1% /
   -51.4% AMBER. Today GREEN 56, AMBER 44, RED 15.
4. Engines. compute_fragility() (bk:3049, called bk:7516) -> compute_fragility_hybrid (bk:3010).
   v2.3 (44): ACWI AGG BNDX BNO BTC-USD CPER DBA DBC EEM EFA EMB EMLC ETH-USD EWA EWG EWH EWJ EWS EWT
   EWU EWW EWY EWZ EZA EZU FXI GLD HYG IEF INDA IWM LQD QQQ SHY SLV SPY TIP TLT UNG VNQ XLE XLF XLK
   XLV. Legacy (70): AAXJ AMLP ARKK ASEA AUDUSD=X BCI BIL BKLN BNDW BRL=X CAD=X CHF=X CNYA COPX CORN
   CWB DX-Y.NYB EIDO EPHE EURUSD=X FLGB GBPUSD=X GRID GURU HYD ICLN IFRA IGIB IGOV IHY ITA JPY=X KBWY
   KRW=X KSA LIT MUB MXN=X PALL PDBC PFF PPLT PSP REET SGD=X SKYY SMIN SOL-USD SOXX SOYB THD URA VALE
   VCSH VIXY VNM VPL VXX WEAT XAR XLB XLC XLI XLP XLU XLY ^FVX ^IRX ^TNX ^TYX. Unscored: ^VIX.
   SOXX legacy 92.9, SMIN legacy 30.7. Highest Fragility Instruments (bk:5602) and the Highest
   Fragility Score card (bk:5958-5981) rank the hybrid frame, so both engines compete: top 5 = SPY 94.5
   (v2.3), EWT 94.4 (v2.3), SOXX 92.9 (legacy), QQQ 92.7 (v2.3), XLI 92.3 (legacy); card = SPY.
   No per-name "Fragility < 55" screen exists in bk; the only < 55 test is the tone gate on the
   system score (bk:530). Opportunity uses 100 - per-name hybrid Fragility (bk:3545).
5. Score mapping (fragility_v23.py:1030-1063): intensity = coverage-aware weighted mean of clipped z
   (missing pillars' weight is spread over the rest); smoothed = EWMA span 10 (adjust=False);
   score = 100 / (1 + exp(-1 x smoothed)). Confirmed. SPY: raw intensity 2.660, smoothed 2.853,
   score 94.55 (100 x logistic(2.853) = 94.55). The last row is 25 Dec (holiday): SPY's dd, trend and
   volz z are NaN, so the raw 2.660 = 1.716 / 0.645 over vol, cvar and corr only; on 24 Dec, with
   all 6 pillars, raw was 2.375. Intensity at the EQ band edges: 40 -> -0.405, 55 -> +0.201,
   70 -> +0.847.
6. Fear & Greed (compute_fear_greed bk:2563, fed with prices_td at bk:7521; composite = plain mean,
   bk:2673). _pct_rank (bk:2584-2588) = share of the full available history <= today.
   Volatility (bk:2591-2599): percentile vs history, VIXY / its 50D MA, inverted; uses VIXY, not
   ^VIX. Momentum (bk:2601-2609): percentile, SPY / 125D MA. Breadth (bk:2611-2622): raw share above
   50D MA (108 names). Safe Haven (bk:2624-2634): percentile of TLT - SPY 20D, inverted. Junk Bonds
   (bk:2636-2644): percentile of HYG - IEF 20D. Strength (bk:2646-2653): raw share within 5% of the
   252-row high. Term Structure (bk:2655-2665): percentile of ^VIX / ^VIX3M over the last 504 rows,
   inverted. Today: 57.3 Greed (Vol 50.9, Mom 19.5, Breadth 43.5, Safe Haven 81.5, Junk 78.4,
   Strength 29.6, Term 98.0).
7. Framework Observations (bk:5749-5760): top-2 and bottom-2 rankable names by ret_1m = _ret(21) on
   the trading-day panel = rolling 21 sessions. Confirmed: not month-to-date and not the top 4 by
   absolute move. The caption (bk:5924) says "four largest absolute movers", and the code comment
   (bk:5749) says "top 4 by |MoM|"; both are wrong. The card at bk:6065 says "HIGHEST MONTH-TO-DATE
   PERFORMER" over a rolling 21-session return.
8. Header. build_web_html (bk:3859): "Daily snapshot · 07:00 SGT" (bk:6446), "Updated daily before
   market open" (bk:6450) and "07:00 SGT · MON-FRI" (bk:6451); the footer (bk:6480) says "Updated
   daily after the US close". 07:00 SGT is the local --schedule time (SEND_TIME_SGT, bk:7616), unused
   in CI. Workflow cron 22:17 and 22:47 UTC Mon-Fri (daily_dashboard.yml:7,10) = 06:17/06:47 SGT
   Tue-Sat. Actual scheduled starts 17-25 Dec: 01:22-03:33 UTC (09:22-11:33 SGT), 3-5 h late (GitHub
   queue), plus manual runs to 04:33 UTC. "Before market open" holds for the US, not for Asia (SGX
   opens 09:00 SGT).

## Performance-display follow-ups (found on fix/performance-display, not fixed)
- Yield unit: the cache holds yields in percent (^TNX 5.028), but `_finish_price_panel()` still divides
  YIELD_TICKERS by 10, so every price panel holds percent/10 (0.5028). bp display multiplies back
  (YIELD_PANEL_TO_PCT); `export_market_pulse()` does the same. ret_* (% change of the yield) is unaffected.
- Dagger footnote text is applied to the whole VOL group, but VXX and VIXY are ETN/ETF prices (their
  1D..YTD are price returns); only ^VIX is an index level, and it shows a % change, not points.
- BNDX -2.16% / BNDW -1.43% on 17 Dec 2026 (AGG -0.40%), step persists, earlier closes still raw: looks
  like an unadjusted December distribution, not a split, stale print or currency move. Next weekly full
  refresh (Mon) should re-base it; verify. 252-session vol: BNDX 4.43%, BNDW 4.03%, AGG 4.28%.
- pptx: RATES, FI_INTL, EQ_IDX, EQ_APAC and ALT are on no pptx table slide; the YTD bar chart includes
  yields (% change of the yield) and every other row; the cover says "10 Asset Classes".
- PNG/PDF report truncates names at 32 characters: "US Dollar Index (higher = USD stronger)" is cut.
- ticker_mapping.json bkiq_name differs from UNIVERSE for 24 tickers (17 before this branch; 11 FX now
  carry the quote direction); SOXX and SMIN are not in the mapping; yields have no bkiq_name. Not shown.
- `_build_rsr()` (relative-strength rankings by section) is defined but never called.
- Rates Best/Worst on the Performance header are still picked by % change of the yield, shown in bp, so
  "Best" may not be the largest bp move.
- BCI and PDBC (commodity index funds) stay in LISTED ALTERNATIVES.

## Known issues
- Regime follow-ups (not fixed): HMM and GMM still use the calendar panel (holiday rows); the
  AI prompt field "dd_pct" carries drivers["dd_now"] (bk run_once market_data_for_ai); the Regime
  tab keeps "Regime triggered by vol signal ... market near 1Y peak" (shown when |dd| < 1%);
  data/deep_history/ACWI.csv ends 9 Oct 2026 and is refreshed by hand only (tools/fetch_deep_history.py;
  no workflow runs it). Only the start matters: the cache takes over from 25 Nov 2019.
- HMM follow-ups (not fixed): (1) the walk-forward HMM's state labels can shift at a refit: the
  last 10 sessions read Crisis 11-18 Dec, then Stressed from the 19 Dec refit on (label = state ranked
  by vol + |dd| on the training fit). (2) Regime tab text still carries judgement: "Full agreement =
  high conviction ... treat the divergence itself as a signal worth examining", "Low entropy = high
  conviction / High entropy = regime uncertainty", "Regime triggered by vol signal ... market near 1Y
  peak", methodology "Posterior probabilities = conviction gauge" and "Conservative by design".
  (3) The HMM features use the calendar panel (holiday rows return 0). (4) Research page question
  "How early does HMM detect regime transitions vs GMM?" mentions lead times (a question, kept).
- AI Pulse lands 3-11 h after its cron time because of GitHub Actions queue lag.
- `docs/data/manual_indicators.json`: all values and as-of dates are null (hidden on ai.html since `fix/ai-pulse-and-stress`).
- Breadth history has no marker for the basket change from 25 to 27 equity names.
- `CODE_MAP.md` §13.x needs a review against the current code.
- Winsorization side note (PR B): FRAGILITY_V23_SCORED has 44 tickers (BND, EWQ and USO of the
  native 47 are not scored in the registry), so the system "median of 47" is a median of 44.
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
- Market tone rising-risk share on 2026-12-25 (Audit 2): 16 of 115 = 13.9% (rule: 20D vol at least 5% above
  1M ago), under the 40% gate; the Risk tab +1pp rule gives 14 and the AI prompt rule gives 23.
- `market_pulse.json` export still has `_NAME_OVERRIDES` for ^IRX and BNO (bk_market_dashboard.py
  ~6970); now redundant with the corrected UNIVERSE names but harmless. Its comment still says the
  UNIVERSE names are wrong.
- Module docstrings still say "114-instrument" (line 4) and "all 97 instruments" (~1604).
- Old names "2Y Treasury Yield" (^IRX) and "WTI Oil (BNO proxy)" remain outside the dashboard UNIVERSE
  (the `layer1_data.py` INSTRUMENT_REGISTRY names were fixed in PR #19) in
  `tools/fragility_migration/ticker_mapping.json`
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
- Calibration audit 2026-12-25 (read-only, parked; numbers on the 2026-12-24 cache):
  A. CVaR pillar saturates: SPY CVaR-5% 3.66% (worst 3 of 60: -4.41% 5 Nov, -3.64% 20 Nov, -2.93%
     10 Dec) vs a trailing-252 median 1.67% and 1.4826*MAD 0.33% -> z 5.97, capped at 4 (QQQ z 7.66).
     A 60-day tail statistic moves slowly, so its 252-day MAD is tiny; the cap binds on 4/44 names for
     CVaR (vol 1, dd 2, corr 2). Today's value is inside its own window. Percentile-rank variant (not
     shipped): SPY 91.7 vs 94.5, system 66.6 vs 68.8.
  B. System score 2020-06-08..2026-12-25 (1710 days): median 48.9, p90 76.1; >=55 on 36.7% of days,
     >=70 on 15.3%; today 68.8 = 83.8th percentile. Class bands are uneven: FI (25/38/55) is CRITICAL
     on 43.4% of days on average (EQ 20.6%, CMD 12.2%, CRYPTO 8.8%).
  C. HMM 100/0/0, entropy 0.00 is an artefact: predict_proba() on a single row (bk:2109) returns
     startprob x emission, and the fitted startprob is Calm=1.0, so the label is always Calm. Emission
     alone favours Stressed (loglik -2.3 vs Calm -30.4); filtered over 200 days: Stressed 99.9%.
     Transition text "Low, de-escalation likely" = SM Stressed and p_calm > 0.5 (bk:2257-2259).
     Today's feature row is 25 Dec (calendar holiday, return 0).
  D. Avg correlation 0.13 = signed mean of 190 off-diagonal pairs of 20 fixed tickers, last 60 calendar
     rows (27 Oct-25 Dec, ~43 sessions, bk:4685-4691); 40% of pairs negative (|corr| mean 0.34).
     PC1 share 44%; equity-only (9 names) pairwise 0.69 (0.63 on NYSE sessions). AI prompt hard-codes
     avg_corr = 0.3 (bk:7479).
  H. Trend chart x labels every 42 points (YYYY-MM, not at month starts, last label 2026-10);
     y ticks 0/25/75/100 plus 50/70 threshold labels; last point 2026-12-25 (holiday weekday row).
  J. DD 1Y high: trading-day panel, 252 sessions (24 Dec 2025-24 Dec 2026) = 1 year.
  K. AI Pulse: TSM 1M is a real -0.0017% (348.11 vs 348.12), not missing data. Headline basket vol
     = std of all names' 21d returns pooled (fetch_ai_pulse.py:875-877); the 53.36% row = mean of
     per-name vols (:933); a true equal-weight basket vol is ~39.9%. Lead/lag picks n=1 layers and
     includes credit layers; an n>=3 rule (equity layers) gives lead Memory +15.0%, lag China AI +1.9%,
     breadth high Hyperscaler 75%, low Memory 0%.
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
