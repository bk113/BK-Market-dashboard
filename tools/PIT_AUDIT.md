# Point-in-time audit (Task #11)

**Run:** 2026-12-29, `tools/pit_audit.py --repo <worktree of main b089908>` (offline, md_venv), on the
data of the 29 Dec 2026 bot commit after an offline run with the clock pinned to 2026-12-29 02:50 UTC
(last completed NYSE session 28 Dec). Seed 20261229, tolerance 1e-9, runtime 27 min (includes a pause
of the machine). Not published; the verdicts feed `site_contract.PIT_STATUS` (`meta.pit_status` in
`docs/data/site.json`). Failures are reported here, not fixed.

**Question:** would the value published for date D have been the same if it had been computed on D,
with only the data available on D?

**Method:** for each series, pick dates with a fixed seed, cut the inputs at D, recompute, and compare
with the published value at D (and, for label series, every published label up to D).

## Results

| Series | Variant | Dates | Max abs diff | Verdict |
|---|---|---|---|---|
| `fragility_trend_2y` (system score) | engine only: stored canonical panel cut at D | 5 | 0.0 points | pass |
| `fragility_trend_2y` (system score) | all inputs cut at D: caches, winsorization bounds re-estimated, Layer 1 panel rebuilt | 5 | **0.143 points** (2026-06-03) | **fail** |
| `robust_z_inputs` | six pillar robust z at D, every native name | 5 | 0.0 | pass |
| `winsorization_bounds` | bounds re-estimated on returns up to D vs stored | 5 | **0.0443** (return units; 4.4 pp) | **fail** |
| `regime_history` (state machine) | price cache and deep history cut at D, `compute_regime()` | 5 | 0 label mismatches (of 3,945 to 4,363) | pass |
| `backtest_regime_labels` | same, dates from the 1,260-session Edge backtest window | 5 | 0 label mismatches (of 3,245 to 4,311) | pass |
| `hmm_gmm_labels` | walk-forward HMM and GMM on features cut at D, label at D | 3 | 0 mismatches | pass |
| `credit_spreads` | (not in the audit) | 0 | n/a | not_audited |
| `correlation_history` (site.json, added in Task #11b) | price cache cut at D, session panel rebuilt, rolling-60 values at D | 5 | 1.1e-15 | pass |

Control: the audit's replication of the `compute_v23()` score lines vs `compute_v23()` itself, all
504 trend sessions: max abs diff 0.

## Evidence

**Fragility system score, engine only (pass).** The score at D uses no row after D:

| D | Published | Recomputed | Diff | Robust z max diff |
|---|---|---|---|---|
| 2025-02-18 | 51.145501 | 51.145501 | 0 | 0 |
| 2025-10-10 | 32.288712 | 32.288712 | 0 | 0 |
| 2025-12-16 | 48.016282 | 48.016282 | 0 | 0 |
| 2026-06-03 | 71.752617 | 71.752617 | 0 | 0 |
| 2026-10-21 | 51.283669 | 51.283669 | 0 | 0 |

**Fragility system score, all inputs (fail).** The panel is winsorized with bounds estimated on the
whole sample (`layer1_data.refresh_winsor_bounds()`, `data/winsorization_report.csv`), so the bounds
used for a 2025 return depend on returns after 2025:

| D | Max bound diff | Returns clipped differently | Published | Recomputed | Diff |
|---|---|---|---|---|---|
| 2025-02-18 | 0.0443 | 68 | 51.145501 | 51.155246 | 0.0097 |
| 2025-10-10 | 0.0370 | 23 | 32.288712 | 32.301663 | 0.0130 |
| 2025-12-16 | 0.0375 | 22 | 48.016282 | 48.007946 | 0.0083 |
| 2026-06-03 | 0.0333 | 12 | 71.752617 | 71.609646 | 0.1430 |
| 2026-10-21 | 0.0354 | 9 | 51.283669 | 51.285775 | 0.0021 |

The effect is small (no band change at these dates; the largest diff is 0.14 points), but the series is
not point-in-time, so `fragility_trend_2y` is `fail` and the site does not chart it
(`charts.fragility_trend_2y` is absent in site.json 1.0).

**Regime labels (pass).** The state machine uses expanding quantiles to t-1, so labels up to D do not
change when later prices are removed. The deep-history file (`data/deep_history/ACWI.csv`, from 2008)
must be cut at D as well: a first audit run that cut only the price cache lost the 2008-2019 splice and
showed 115 to 125 mismatches. That came from the audit setup, not look-ahead, and it was fixed in the
script before the run reported here. The splice factor uses the first 20 cache sessions (Nov 2019), which
come before every audited D. The backtest applies the labels with `shift(1)`.

**HMM / GMM (pass, 3 dates).** Both are fitted walk-forward on rows before i; the label at D on
features cut at D equals the full-run label (HMM and GMM: Calm, Stressed, Stressed).

**Correlation history (pass; Task #11b, `--only correlation_history --as-of 2026-12-28`, same data, run
alone; the other rows above were not re-run).** For each D the price cache is cut at D, `run_once()`'s
session panel is rebuilt with the last completed session pinned to D, and the four history values at D
(avg pairwise signed, avg pairwise abs, equity block average, PC1 share) are recomputed:

| D | Max abs diff of the four values |
|---|---|
| 2025-02-18 | 1.1e-16 |
| 2025-10-10 | 1.1e-15 |
| 2025-12-16 | 1.0e-15 |
| 2026-06-03 | 6.7e-16 |
| 2026-10-21 | 5.6e-16 |

The values use only returns up to D (trailing 60-session window); the differences are floating-point
rounding of the rolling sums. Adjusted-close revisions are not covered (see below).

## Not audited / limits

- Adjusted-close vintages: Yahoo restates adjusted closes after dividends and splits; the cache holds
  one vintage, so past values are not reproducible as they were on D. Not auditable with this data.
- Credit spreads (BAMLC0A0CM, BAMLH0A2HYB, BAMLH0A3HYC): raw FRED observations with no calculation, but
  FRED revises past values and vintages (ALFRED) were not checked: `not_audited`. With the rule "a
  history series is charted only if pass", the credit chart is not emitted (it is also not fresh today).
- RAG thresholds (own P10/P30 drawdown percentiles over the whole history) are a current-value rule, not
  a history series; not audited here (see the report's adjacent issues).
- Five dates per series (three for HMM/GMM): a sample, not a proof.
