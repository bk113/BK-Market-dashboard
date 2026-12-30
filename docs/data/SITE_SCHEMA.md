# docs/data/site.json: schema 1.1

One data file for the six-page site (Overview, Performance, Risk, Opportunities,
AI Pulse, Trust). Written by `run_once()` in `bk_market_dashboard.py` on every
`--html` run, next to `market_pulse.json`, by `site_contract.export_site_json()`.

- **Source of every number:** the in-memory objects that build `docs/index.html` in
  the same run (`compute_metrics()` df, `frag_df`, `regime_data`, `fg_data`,
  `frag_trend`, and the `facts` dict `build_web_html()` fills). Nothing is parsed
  back from the HTML. `tests/test_site_contract.py` compares the page with the file.
- **No judgement text:** numbers, labels from published thresholds, counts, and the
  definition id (`rule` / `definition` / `fields`) for each value.
- **Write:** atomic (temp file + `os.replace`), `allow_nan=False`, keys sorted,
  indent 1. Missing values are `null`. On a build error the previous file is kept
  and the run continues (`[Site] ERROR ...` in the log).
- **Units:** `pct` = percent (1.23 means 1.23 %); `bp` = basis points; `pp` =
  percentage points; `score 0-100`; `ratio`. Values are stored unrounded; the page
  rounding is given per field.
- **Dates:** `YYYY-MM-DD` (NYSE session dates); `generated_at` is UTC ISO 8601.

Top-level keys: `meta`, `definitions`, `overview`, `performance`, `risk`,
`fragility`, `opportunities`, `charts`, `ai_pulse`, `credit_spreads`, `correlation`
(added in Task #11b; schema_version stays "1.0": a new key only), `regime_history` (Task #12d).

Schema 1.1 (Task #12d): `performance.rows[].trend_20d`, `performance.fields.trend_20d`, top-level
`regime_history`, definitions `trend_20d`, `regime_statistics`, `crisis_episodes`.

Task #11d (schema stays 1.1; both keys optional, the build accepts a file without them): top-level `previous`
and `what_changed`, definition `what_changed`; `meta.universe.excluded[].reason` says "pages" where the legacy
text says "tabs".

---

## meta

| Field | Type | Unit / definition |
|---|---|---|
| `schema_version` | string | `"1.0"` |
| `generated_at` | string | UTC time of the write, e.g. `2026-12-29T22:30:05Z` |
| `price_as_of_date` | string | the page's "Price date": latest panel date with closes for at least half the columns, on or before the last completed NYSE session |
| `last_completed_nyse_session` | string | `market_freshness.last_completed_nyse_session()` at build time |
| `source` | string | `"Yahoo Finance"` (prices) |
| `sources` | object | `prices`, `credit_spreads`, `fragility_levels` |
| `engine_versions` | object | `fragility` (`v2.3`, or `legacy` when the v2.3 engine failed in this run), `regime`, `fear_greed`, `opportunity`, `site_contract` |
| `pit_audit` | string | where the point-in-time audit is documented |
| `pit_status` | object | verdict per history series (`pass` / `fail` / `not_audited`), see "Point-in-time" below |
| `universe.tracked` | int | instruments on the page (`N_INSTRUMENTS`, 115) |
| `universe.with_price_data` | int | definition `with_price_data` |
| `universe.scored_fragility` | int | rows in `fragility.rows` (44) |
| `universe.excluded[]` | array | `{ticker, scope, reason}`; `scope` `display` (hidden proxies, not tracked) or `fragility` (tracked, not scored; reason text from `_na_reason()`) |

## definitions

Object keyed by definition id. Each entry: `name`, `formula` (one line), `window`,
`inputs`, `source`, optional `unit`, optional `thresholds` (list of `{label, rule}`)
or `thresholds_by_class`, optional `weights` / `factors`, and `limitations` (texts
that already exist on the site or in the code docstrings). Ids:

`price_return`, `yield_change_bp`, `vol21d`, `vol_1m_ago`, `vol_direction`
(1.10 / 0.90), `vol_change_pp`, `rf`, `sharpe_1y`, `drawdown_1y`, `rag_signal`
(own P10 / P30, fallback -15 % / -7 %), `market_tone`, `regime_labels`,
`regime_hmm`, `regime_gmm`, `model_agreement`, `fragility_score`,
`fragility_band` (per class critical / elevated / watch: EQ 70/55/40, FI 55/38/25,
CMD 75/58/40, CRYPTO 80/65/50, default 70/55/40), `fragility_system`
(70 / 55 / 40), `fragility_pillar_contribution`, `pillar_dd`, `pillar_vol`,
`pillar_cvar`, `pillar_trend`, `pillar_corr`, `pillar_volz`,
`fragility_validation`, `fear_greed` (25 / 45 / 55 / 75), `fg_volatility`,
`fg_momentum`, `fg_breadth`, `fg_safe_haven`, `fg_junk_bonds`, `fg_strength`,
`fg_term_structure`, `rankable`, `perf_best_worst`, `group_median`,
`stress_rank`, `opp_score`, `opp_screens`, `risk_appetite_score`,
`rag_share_stressed`, `credit_oas`, `with_price_data`, `corr_window`,
`corr_pair_change`, `pc1_share`, `corr_noise_rule`.

## overview

| Field | Type | Unit / definition |
|---|---|---|
| `header.n_instruments` | int | `N_INSTRUMENTS` ("115-INSTRUMENT UNIVERSE") |
| `header.price_date` | string | = `meta.price_as_of_date` |
| `header.market_open` | bool | the 1D column is shown when true |
| `market_tone.label` | string | `RISK-ON` / `MIXED` / `RISK-OFF`; `market_tone` |
| `market_tone.inputs` | object | `regime`, `regime_score`, `fragility_system` (score), `rising_count`, `total_instruments`, `rising_share_pct` (pct) |
| `regime.label` | string | `Moderate` / `Stressed` / `Crisis` (page wording); `regime_labels` |
| `regime.label_internal` | string | `Calm` / `Stressed` / `Crisis` |
| `regime.days_in_regime` | int | consecutive NYSE sessions; `regime.since` date |
| `regime.model_agreement`, `regime.models_available` | int | `model_agreement` (page "3/3") |
| `regime.consensus`, `regime.models.{state_machine,hmm,gmm}` | string | labels |
| `regime.hmm_probs_pct` | object | `moderate`, `stressed`, `crisis` (pct), `entropy` (nats); `regime_hmm` |
| `regime.drivers` | object | `vol_now` (pct), `vol_pct` (percentile), `dd_now` (pct), `dd_pct` (percentile), as `compute_regime()` returns them |
| `fragility.system_score` | float | score 0-100 (page: 0 dp); `fragility_system` |
| `fragility.band`, `.as_of`, `.n_system` | | band label, last session scored, names in the median |
| `fear_greed.score` | float | score 0-100 (1 dp); `score_displayed` = `round(score)` as on the page |
| `fear_greed.label`, `.n_components` | | `fear_greed` |
| `fear_greed.components[]` | array | `{id, name, score (0-100, page 0 dp), reading (the page's value text), n_instruments (Breadth, Strength), rule}` |
| `rag_counts` | object | `red`, `amber`, `green`, `total`; `rag_signal` |
| `gainers_21d[]`, `laggards_21d[]` | array | 5 each: `{ticker, name, ret_21d_pct}` (pct, page 2 dp); rankable instruments only (`rankable`) |

## performance

| Field | Type | Unit / definition |
|---|---|---|
| `one_day_column_shown` | bool | = `overview.header.market_open` |
| `rows[]` | array | one per tracked instrument, page order |
| `rows[].ticker`, `.name`, `.currency` | string | |
| `rows[].class_key`, `.class_label` | string | UNIVERSE section and its page label |
| `rows[].level_change` | bool | dagger rows (yields, `^VIX`) |
| `rows[].returns.{1D,1W,1M,3M,YTD}` | object | `{value, unit}`; unit `pct` (page 2 dp; `price_return`) or `bp` for yields (page 0 dp; `yield_change_bp`) |
| `rows[].rag` | string | `RED` / `AMBER` / `GREEN`; `rag_signal` |
| `rows[].quote_direction` | string / null | FX only, e.g. `JPY per USD` |
| `rows[].trend_20d` | array | 20 numbers, pct (2 dp): `compute_metrics()` `spark` = (close / first of the last 20 session closes - 1) x 100 on the session panel (the legacy Performance sparkline); `[]` unless 20 finite points; `trend_20d` |
| `groups[]` | array | `{class_key, class_label, n, best, worst, rule}`; `best` / `worst` = `{ticker, name, value, unit}` on 1M (page 1 dp, bp 0 dp); `null` for FX (`note`: "Mixed quote conventions"); `perf_best_worst` |

## risk

| Field | Type | Unit / definition |
|---|---|---|
| `rows[].vol_21d` | float / null | pct (page 1 dp); `vol21d`; null where shown N/A (`shown_na`) |
| `rows[].vol_1m_ago` | float / null | pct (1 dp); `vol_1m_ago` |
| `rows[].vol_ratio` | float / null | ratio; `vol_direction` |
| `rows[].vol_direction` | string | `rising` / `stable` / `easing` / `n/a`; `vol_direction` |
| `rows[].vol_change_pp` | float / null | pp (page `+1 dp pp`); `vol_change_pp` |
| `rows[].dd_1y_high` | float | pct (1 dp); `drawdown_1y` |
| `rows[].sharpe_1y` | float / null | ratio (2 dp); `sharpe_1y`; null for `SHARPE_EXCLUSIONS` |
| `rows[].shown_na` | array | fields the page shows as N/A |
| `groups[]` | array | per class: `vol_21d`, `dd_1y_high` (pct), `sharpe_1y` (ratio), each `{median, n, n_total}` over the cells shown; `group_median` |
| `rf` | object | `value_pct`, `text` (page wording), `source` (`^IRX` or `fallback`); `rf` |
| `vol_direction_counts` | object | `rising`, `stable`, `easing`, `n_a`, `n_a_tickers` |
| `stress.rows[]` | array | every ranked instrument: `{rank, ticker, name, class_key, class_label, stress_pct (1 dp on page), vol_pct, dd_pct, cur_vol_pct, cur_dd_pct, driver, hist_start}`; `stress_rank` |
| `stress.shown_top_n`, `.n_ranked`, `.cut_text`, `.hist_start`, `.excluded` | | as on the Regime tab |

## fragility

| Field | Type | Unit / definition |
|---|---|---|
| `rows[]` | array | the 44 scored names, highest score first |
| `rows[].score` | float | score 0-100 (page 0 dp); `fragility_score` |
| `rows[].band` | string | `CRITICAL` / `ELEVATED` / `WATCH` / `LOW`; `fragility_band` |
| `rows[].pillars.{dd,vol,cvar,trend,corr,volz}` | float | contribution points (page `+1 dp`); `fragility_pillar_contribution` |
| `rows[].top_driver` | string | page label of the largest pillar |
| `rows[].shown_in_table` | bool | false for FX rows (none today) |
| `pillar_labels` | object | page labels per pillar key |
| `band_counts` | object | `CRITICAL`, `ELEVATED`, `WATCH`, `LOW`, `total` |
| `top5_rankable` | array | tickers of the "Top 5 Most Fragile" card |
| `system` | object | `score`, `band`, `as_of`, `n_system`; `fragility_system` |
| `groups[]` | array | `score {median, n, n_total}` (legacy page 0 dp; new site 1 dp), `highest {ticker, name, score}` |
| `validation` | object / null | `T1_composite_ic`, `T1_pass`, `T2_baseline_ic`, `T2_gain`, `T2_pass` from the same compute run (`_t1_t2_from_run()`); null when the v2.3 engine did not run |

## opportunities

| Field | Type | Unit / definition |
|---|---|---|
| `regime_used` | string | internal regime label fed to the regime-fit factor |
| `rows[]` | array | every scored name, score descending: `{ticker, name, bucket, score, factors {mom, frag_inv, regime_fit, signal, vol_trend}, regime_fit, rankable}`, all 0-100; `opp_score` |
| `screens.increase[]` | array | `{ticker, name, opp_score, fragility, regime_fit}` (page cards); `opp_screens` |
| `screens.reduce[]` | array | `{ticker, name, fragility, regime_fit}` |
| `screens.contrarian[]` | array | `{ticker, name, ret_3m_pct}` |
| `screens.top_risks` | array | tickers |
| `allocation` | object | `ras_score` (page 0 dp), `ras_label`, `inputs`, `weights_pct` per bucket, `picks` per bucket `{ticker, score}` or null; `risk_appetite_score` |

## charts

Array; each chart: `id`, `page`, `title_facts` (the numbers a title may quote),
`unit`, `as_of`, `source`, `pit_status`, `definition`, and `points` (`[[date, value]]`),
`rows` or `series`. At most two exhibits per page (tested for every page): today Overview
`rag_by_asset_class` + `fear_greed_components`, Performance `gainers_laggards_21d`, Risk
`volatility_by_class` + `correlation_change`.

| id | page | content |
|---|---|---|
| `rag_by_asset_class` | overview | per class `{class_key, label, n, n_stressed, red, amber, green, pct}`, page order (pct descending); `rag_share_stressed` |
| `fragility_trend_2y` | overview | only when `meta.pit_status.fragility_trend_2y == "pass"` (absent in 1.0: verdict `fail`) |
| `gainers_laggards_21d` | performance | 5 gains then 5 declines `{ticker, name, ret_21d_pct, side}`; rankable instruments (FX excluded) |
| `volatility_by_class` | risk | per class `{vol_21d_median, n_vol_21d, vol_1m_ago_median, n_vol_1m_ago, n_total}` (pct), over the cells shown |
| `fear_greed_components` | overview | `{id, name, score}` (on Overview since Task #11c; was Risk) |
| `correlation_change` | risk | top 5 increases then top 5 decreases of pair correlation over 21 sessions: `{tickers, labels, r_now, r_21, delta, flagged, side}`; unit "correlation points"; `title_facts`: `window_sessions`, `lag_sessions`, `n_pairs`, `n_compared`, `n_flagged`, `avg_signed_now`, `avg_signed_21`, `avg_signed_63`, `largest_increase`, `largest_decrease` (`{tickers, labels, r_now, r_21, delta, flagged}`); `pit_status` = `meta.pit_status.correlation_history`; `corr_pair_change` |
| `credit_spreads` | risk | only when every credit series is `fresh` and `meta.pit_status.credit_spreads == "pass"` (absent in 1.0) |

`pit_status` is `not_applicable` for current-value charts. A chart with history is
included only with `pass`.

## ai_pulse

`{"file": "ai_pulse.json", "as_of": <ai_pulse.json as_of>}`. AI Pulse data is not
copied; `ai_pulse.json` is unchanged.

## credit_spreads

| Field | Type | Unit / definition |
|---|---|---|
| `rule` | string | `credit_oas` |
| `pit_status` | string | `not_audited` in 1.0 (raw FRED observations, no computation; FRED revises past values and vintages were not checked) |
| `series[]` | array | `BAMLC0A0CM` (IG OAS), `BAMLH0A2HYB` (Single-B OAS), `BAMLH0A3HYC` (CCC OAS) |
| `series[].points` | array | `[[date, bp]]`, last 2 years (730 calendar days to `price_as_of_date`), FRED percent x 100, 2 dp |
| `series[].last_obs_date` | string | last observation on or before `price_as_of_date` |
| `series[].weekdays_before_price_date` | int | `numpy.busday_count(last_obs_date, price_as_of_date)` |
| `series[].fresh` | bool | `weekdays_before_price_date <= 5` |
| `series[].error` | string | only when the CSV could not be read |

Read from `tools/fragility_migration/fred_manual/<ID>.csv`, refreshed before each daily
run by `tools/refresh_fred_manual.py` (`CREDIT_CODES`, since Task #11c; older rows kept).

## correlation

Change in cross-asset correlation for the Risk page (the legacy Analysis-tab heatmap on
index.html is unchanged and is computed separately). Inputs: the NYSE session panel
(`prices_td`) of the run, the 20 `HEATMAP_ORDER` names that exist, simple returns
`pct_change(fill_method=None)` (no fill). All values unrounded; `null` = missing.

| Field | Type | Unit / definition |
|---|---|---|
| `rule`, `window_sessions`, `min_obs` | | `corr_window`; 60 returns; 50 pairwise-complete returns needed for a value |
| `as_of` | object | `now` (= `meta.price_as_of_date`), `minus_21`, `minus_63`: the session each window ends at (21 and 63 sessions earlier) |
| `tickers`, `labels` | array | HEATMAP_ORDER names present, in order; `HEATMAP_DISPLAY_NAMES` labels |
| `groups[]` | array | `{name, size, tickers}` from `HEATMAP_GROUPS_ORDERED` (EQ 8, FI 4, CMD 3, ALT 5) |
| `matrix_now`, `matrix_21`, `matrix_63` | k x k | Pearson correlation on the pairwise-complete returns among the 60 ending at that session; diagonal 1 (null if the name has fewer than 50 returns) |
| `n_obs_now` | k x k int | joint non-missing returns per pair in the `now` window |
| `delta_21`, `delta_63` | k x k | `matrix_now - matrix_21`, `matrix_now - matrix_63` (correlation points) |
| `summary.{now,minus_21,minus_63}` | object | `avg_pairwise_signed` (mean of the non-null upper-triangle values), `avg_pairwise_abs`, `avg_ex_vxx` (signed, pairs without VXX), `equity_block_avg` (signed, pairs within the first 8 names = EQ bloc), `pc1_share` (largest eigenvalue / k; null if any cell is null; `pc1_share`), `n_pairs` (non-null pairs), `n_negative_pairs` |
| `pairs.rows[]` | array | all k(k-1)/2 pairs (190): `tickers`, `labels`, `r_now`, `r_21`, `n_obs_now`, `n_obs_21`, `n_min` (smaller of the two), `delta` = r_now - r_21, `dz` = atanh(r_now) - atanh(r_21) with r clipped to +/-0.999999, `threshold` = 1.96 x sqrt(2 / (n_min - 3)), `flagged` = abs(dz) > threshold (null when either r is null); `corr_pair_change`, `corr_noise_rule` |
| `pairs.top_increases`, `pairs.top_decreases` | array | 5 pairs each with the largest / smallest `delta`, flagged or not (ties by tickers) |
| `pairs.n_pairs`, `.n_compared`, `.n_flagged` | int | pairs, pairs with both values, flagged pairs |
| `history` | object | `columns` = `[date, avg_pairwise_signed, avg_pairwise_abs, equity_block_avg, pc1_share]`; `points` = last 504 sessions to `as_of.now` of the daily rolling-60 values (pandas `rolling(60, min_periods=50).corr()`, same pairwise rule); `pit_status` |

**Noise rule is conservative.** The threshold treats the two windows as independent samples
of n returns (variance of a Fisher z difference 2 / (n - 3)), but the `now` window and the
window 21 sessions earlier share 39 of their 60 returns. Their z values are positively
correlated, so the true sampling variance of `dz` is smaller than 2 / (n - 3): the rule
flags fewer pairs than a test that took the overlap into account. A single correlation
near zero on 60 returns has a standard error near 0.13.

## regime_history

Regime statistics and crisis episodes of the legacy Regime tab, from the same `compute_regime()` result
(`stats`, `episodes`, `first_label_date`, `last_label_date`, `world_history`). `null` when the run has no
regime statistics.

| Field | Type | Unit / definition |
|---|---|---|
| `as_of`, `first_label_date`, `last_label_date` | date | first and last labelled ACWI session (`as_of` = last) |
| `span_years` | float | (last - first) calendar days / 365.25 |
| `years_label` | string | the Statistics header text, e.g. `24 APR 2009 TO 28 DEC 2026 (17.7 YEARS)` |
| `history_note` | string | the note after "Lengths in NYSE sessions." on the Regime tab |
| `world_history` | object | `first_close`, `cache_start`, `factor`, `n_overlap` (ACWI deep-history splice) |
| `stats[]` | array | Calm (shown Moderate), Stressed, Crisis: `{key, label, sessions, pct_time (1 dp), spells, mean_length (1 dp), median_length (legacy page 0 dp, half to even; new site 1 dp)}`, lengths in NYSE sessions; `regime_statistics` |
| `episodes[]` | array | chronological (the Regime tab lists newest first): `{start, end ("Ongoing" if open), range (page text), sessions, peak_dd_pct (1 dp)}`; `crisis_episodes` |
| `pit_status` | string | = `meta.pit_status.regime_history` |
| `rules` | object | `{stats: "regime_statistics", episodes: "crisis_episodes"}` |

## previous

Summary of the site.json that was already on disk when this run wrote its own (read by
`export_site_json()` before the write). P = that file's `meta.price_as_of_date`, C = this run's:

- P < C: `previous` = the summary below of that file.
- P = C (a re-run on the same price date): that file's own `previous`, carried forward unchanged.
- P > C, file missing or unreadable, `schema_version` older than 1.1, or nothing to carry: `null`.
  Never raises: on any error `previous` and `what_changed` are `null` and the run continues.

| Field | Type | Unit / definition |
|---|---|---|
| `price_as_of_date`, `generated_at` | string | from that file's `meta` |
| `fragility` | object | `score`, `band` (`fragility.system`), `band_counts` {CRITICAL, ELEVATED, WATCH, LOW} |
| `fear_greed` | object | `score`, `label` (`overview.fear_greed`) |
| `rag` | object | `red`, `amber`, `green` (`overview.rag_counts`) |
| `regime` | object | `label`, `days_in_regime`, `since` (`overview.regime`) |
| `market_tone` | string | `overview.market_tone.label` |
| `critical[]` | array | `{ticker, name}` of `fragility.rows` in band CRITICAL, sorted by name |

## what_changed

`null` when `previous` is null or the data are stale (`meta.price_as_of_date` before
`meta.last_completed_nyse_session`). Otherwise `{previous_date, current_date, rows, events, rule}`; `rule` =
`what_changed`.

| Field | Type | Unit / definition |
|---|---|---|
| `rows[]` | array | fixed order, each `{key, label, previous, current, change, unit, dp}`: `fragility_score` (1 dp, points), `fragility_band` (text), `fear_greed_score` (1 dp, points), `fear_greed_label` (text), `rag_red`, `rag_amber`, `rag_green`, `band_critical`, `band_elevated`, `band_watch`, `band_low` (integers, count), `regime` (text), `regime_days` (`days_in_regime` of each file, sessions; no change number), `market_tone` (text) |
| `rows[].previous`, `.current` | number / string | numbers rounded to `dp` with Decimal ROUND_HALF_UP |
| `rows[].change` | number / null | `current - previous` of the rounded values (Decimal, exact at `dp`); `null` on text rows and `regime_days` |
| `events[]` | array of string | state changes only, in this order: "Fragility band: {prev} to {now}", "Regime: {prev} to {now}", "Market tone: {prev} to {now}", "Fear and Greed label: {prev} to {now}", "Entered CRITICAL: {names}", "Left CRITICAL: {names}"; names = "Name (TICKER)" sorted by name, at most 8 then "and {n} more". Empty list: the page prints "No state changes since {previous_date}." |

## Point-in-time

`tools/pit_audit.py` truncates the inputs at past dates (fixed seed) and recomputes;
results and verdicts are in `tools/PIT_AUDIT.md`. `site_contract.PIT_STATUS` holds
the verdicts; update it when the audit is re-run.
