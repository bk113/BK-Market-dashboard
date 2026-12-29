# BK-Market-dashboard
tracking indices for investments

## Data files (docs/data/)

| File | Written by | Contents |
|---|---|---|
| `market_pulse.json` | `bk_market_dashboard.py`, every run | market overview for the AI Leverage Loop brief (below) |
| `site.json` | `bk_market_dashboard.py --html` (`site_contract.py`) | every number of the six-page site, one file; field reference in `docs/data/SITE_SCHEMA.md` |
| `ai_pulse.json` | `scripts/fetch_ai_pulse.py` | AI Pulse page data (`docs/ai.html`) |
| `manual_indicators.json` | by hand | AI Pulse manual indicators |

---

## docs/data/market_pulse.json

Machine-readable market overview written on every dashboard run by `bk_market_dashboard.py`. Intended for the AI Leverage Loop brief to read instead of scraping `docs/index.html`. Intentionally **excludes** the Fragility score, Fragility instruments, regime label, market tone, and BK Composite.

### Top-level fields

| Field | Description |
|---|---|
| `metadata` | Run provenance (see below) |
| `fear_greed` | Fear & Greed composite and 7 components |
| `breadth` | Above-50dma / above-200dma counts, overall and by asset class |
| `moves` | Per-instrument close and changes |
| `headline_moves` | Curated subset of key cross-asset tickers |
| `top_movers` | 5 largest 1-day gainers and 5 largest 1-day losers |
| `errors` | List of section-level error strings if any section failed; absent when clean |

---

### `metadata`

| Field | Type | Unit / Notes |
|---|---|---|
| `generated_at` | string | ISO 8601 UTC timestamp of the run, e.g. `"2026-11-11T23:04:17Z"` |
| `price_as_of_date` | string | YYYY-MM-DD of the latest date with valid closes for ≥ 50 % of instruments |
| `fresh` | bool | `true` if `price_as_of_date` equals the most recently completed NYSE session at run time |
| `instrument_count` | integer | Number of instruments with a valid close on `price_as_of_date` |
| `source` | string | Always `"Yahoo Finance"` |

---

### `fear_greed`

| Field | Type | Unit / Notes |
|---|---|---|
| `score` | float | Composite 0–100 (0 = Extreme Fear, 100 = Extreme Greed); rounded to 2 dp. All windows are NYSE trading days |
| `label` | string | One of: `"Extreme Fear"`, `"Fear"`, `"Neutral"`, `"Greed"`, `"Extreme Greed"` |
| `components` | object | Seven sub-scores (0–100 each): `Volatility`, `Momentum`, `Breadth`, `Safe Haven`, `Junk Bonds`, `Strength`, `Term Structure`. Volatility (^VIX vs its 50-session mean, inverted), Momentum, Safe Haven (inverted), Junk Bonds and Term Structure (inverted, last 504 sessions) are percentile ranks of the current reading in its own history; Breadth and Strength are raw shares of instruments (%). A component whose input is missing is omitted (see `components_used`) |
| `score_1d_ago` | float \| null | F&G score computed on the panel one trading day earlier; null if history is insufficient |
| `score_5d_ago` | float \| null | F&G score computed on the panel five trading days earlier; null if history is insufficient |
| `components_used` | integer | Number of the seven components that could be computed and were averaged into `score` |
| `breadth_n_instruments` | integer | Instruments counted in the `Breadth` component (tradeable price instruments only: no yields, no `VOL` section) |
| `strength_n_instruments` | integer | Instruments counted in the `Strength` component, same universe |

---

### `breadth`

| Field | Type | Unit / Notes |
|---|---|---|
| `overall.n_instruments` | integer | Count of breadth-eligible instruments (excludes `RATES` and `VOL` sections) |
| `overall.above_50dma_n` | integer | Count above 50-day moving average |
| `overall.above_50dma_pct` | float | Percentage above 50dma; rounded to 2 dp |
| `overall.above_200dma_n` | integer | Count above 200-day moving average |
| `overall.above_200dma_pct` | float | Percentage above 200dma; rounded to 2 dp |
| `by_asset_class` | object | Same four fields per asset-class key (e.g. `"EQ"`, `"FI"`, `"CMD"`, `"CRYPTO"`, `"FX"`, `"ALT"`) |
| `excluded_sections` | array | Sections omitted from breadth: `["RATES", "VOL"]` |

**Why RATES and VOL are excluded:** sovereign yield indices and volatility indices are not price-return series with meaningful above/below MA breadth signals.

---

### `moves` and `headline_moves`

Each entry is an object:

| Field | Type | Unit / Notes |
|---|---|---|
| `name` | string | Human-readable instrument name |
| `ticker` | string | Yahoo Finance ticker symbol |
| `asset_class` | string | UNIVERSE section (e.g. `"EQ_US"`, `"RATES"`, `"CMD"`, `"CMD_EQ"`, `"FX"`) |
| `close` | float \| null | Official close on the last panel row, in native units (yields in percent); rounded to 2 dp. Null if the instrument has no close on that row; never forward-filled |
| `unit` | string | Unit of the three change fields: `"%"` for prices, `"bp"` for yields, `"pts"` for volatility instruments (the `VOL` section) |
| `chg_1d` | float \| null | 1-day change. **%**: percentage change (e.g. `1.23`), 2 dp. **bp**: basis-point change (e.g. `10.5`), 1 dp. **pts**: change in index points, 2 dp. Null if there is no official close (never intraday). |
| `chg_5d` | float \| null | Change against the close five NYSE sessions earlier, same units as `chg_1d` |
| `chg_mtd` | float \| null | Month-to-date change against the last close of the previous calendar month, same units |

`headline_moves` is a filtered subset of `moves` for key cross-asset tickers: 13-week T-bill (`^IRX`) and 10Y Treasury yield, HYG (HY credit), LQD (IG credit), DXY, USD/JPY, Gold, Brent (BNO), VIX, SPY, QQQ, SOXX (semiconductors), Bitcoin.

---

### `top_movers`

| Field | Type | Notes |
|---|---|---|
| `gainers` | array (5) | Largest 1-day % gainers among rankable (investable) instruments, descending |
| `losers` | array (5) | Largest 1-day % losers, ascending |

Each entry has the same fields as `moves`. Yield indices, vol indices, non-investable FX pairs, and computed proxies are excluded (see `RANKING_EXCLUSIONS` in `bk_market_dashboard.py`).

---

### Rounding rules

| Measure | Decimal places |
|---|---|
| Prices and closes | 2 dp |
| Percentage changes | 2 dp |
| Basis-point changes | 1 dp |
| Volatility point changes | 2 dp |
| F&G scores | 2 dp |
| Breadth percentages | 2 dp |

`null` in JSON means the value was unavailable (NaN, missing close, insufficient history). There are no `NaN` literals in the file.

---

## Monthly FRED refresh

The AI Pulse credit panel (`docs/ai.html`, written by `scripts/fetch_ai_pulse.py`) reads five FRED series from manually downloaded CSVs in:

`tools/fragility_migration/fred_manual/<ID>.csv`

| Series ID | Panel label | Unit shown |
|---|---|---|
| `DGS2` | 2Y Treasury yield | % |
| `BAMLC0A0CM` | IG OAS | bps |
| `BAMLH0A0HYM2` | HY OAS | bps |
| `BAMLH0A3HYC` | CCC OAS | bps |
| `BAMLH0A2HYB` | Single-B OAS | bps |

Once a month, download each series from its FRED page (`https://fred.stlouisfed.org/series/<ID>`, Download → CSV) and save it as `<ID>.csv` in that folder, keeping FRED's header `observation_date,<ID>`. Commit the files.

Each run also tries FRED's live endpoint (20 s timeout; up to 3 attempts, retrying only timeouts and HTTP 5xx, not 4xx) and uses whichever source has the later observation date. The JSON records which one was used (`source`: `live` or `manual`) and `age_days`. A series is marked stale (amber on the page) when its latest observation is more than 35 days old if it came from the manual file, or more than 7 days old if it came from the live fetch. All 1M changes are in bp.

`DGS2` and `BAMLH0A0HYM2` are also refreshed daily by `tools/refresh_fred_manual.py` (the series list of the Fragility panel, `FRED_CODE_TO_NAME`). Since Task #11c the same script also refreshes `BAMLC0A0CM`, `BAMLH0A2HYB` and `BAMLH0A3HYC` daily from a separate list (`CREDIT_CODES`, read by `site.json` `credit_spreads`), with the same endpoint and the same carry-over of older rows (FRED serves these as a rolling window). The Fragility panel builder reads only its own series list, so these CSVs don't change `panel_v22_*`, `fred_staleness_report.csv` or any Fragility output. The monthly manual download is now needed only if the daily refresh fails for a long period.
