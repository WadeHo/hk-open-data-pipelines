# HK Open Data Pipelines

[![Cat 1](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat1_hk_weather_env.yml/badge.svg)](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat1_hk_weather_env.yml)
[![Cat 2](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat2_hk_transport_border.yml/badge.svg)](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat2_hk_transport_border.yml)
[![Cat 3](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat3_hk_public_civic.yml/badge.svg)](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat3_hk_public_civic.yml)
[![Cat 4](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat4_hk_daily_macro.yml/badge.svg)](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat4_hk_daily_macro.yml)
[![Cat 5](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat5_global_grid_cloud.yml/badge.svg)](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat5_global_grid_cloud.yml)
[![Watchdog](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/watchdog.yml/badge.svg)](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/watchdog.yml)
[![Hugging Face Datasets](https://img.shields.io/badge/Hugging%20Face-31%20Datasets-FFD21E?logo=huggingface&logoColor=black)](https://huggingface.co/WadeHo)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

A zero-cost (**`HK$0` budget**) **31-feed time-series ETL monorepo** archiving official Hong Kong public data, APAC/UK power grids, global cloud outage feeds, and space weather into schema-normalized, monthly-partitioned **Apache Parquet** datasets on **Hugging Face Datasets**.

> **摘要**：本專案為零成本（`HK$0`）自動化開源時間序列資料管線，定時彙整 31 個官方公開資料源並轉存為標準化 **Apache Parquet**（託管於 Hugging Face，支援 **DuckDB** 與 Python 免下載直接查詢）。涵蓋香港天文台（HKO）**微氣候**與資料中心自然冷卻（ASHRAE TC 9.9 A1）**熱力學指標**、**環保署（EPD）AQHI** 與空氣污染物、**醫院管理局（HA）急症室輪候時間**、**港鐵（MTR）／運輸署（TD）／入境處（ImmD)** 交通與過境輪候、**消費者委員會（消委會）油價與超市格價**，以及亞太／英國電網負荷與全球雲端故障紀錄。

---

## Architecture & Zero-Cost Hybrid Scheduling

GitHub Actions free-tier `schedule` cron triggers frequently experience 15–90 minute queuing delays and silent drops during peak UTC hours. To achieve reliable hourly snapshot coverage while keeping operating cost at **`HK$0`**, this monorepo separates **scheduling** from **compute** and **storage**:

```mermaid
flowchart LR
    CF["Cloudflare Worker Cron<br/>(hk-open-data-cron)<br/>Hourly :07 & Daily 01:17 UTC"] -->|GitHub REST API<br/>workflow_dispatch| GHA["GitHub Actions Runners<br/>Cat 1–5 Isolated Workflows"]
    GHA -->|Normalize + Pre-Write<br/>Schema Quality Gate| HF["Hugging Face Datasets<br/>data/YYYY-MM.parquet (Snappy)"]
    GHA -->|5-Retry Rebase + Jitter| LOG["Per-Category CSV Logs<br/>quality_log_cat1..5.csv"]
    WD["Watchdog v2<br/>Every 2h (:53 UTC)"] -->|Audit Coverage & Schema| HF
    WD -->|Audit Run Health| LOG
```

| Layer | Service (Free Tier) | Responsibility |
| :--- | :--- | :--- |
| **Scheduler** | **Cloudflare Workers Cron Triggers** | Deterministic triggers (`7 * * * *` hourly for Cat 1, 2, 3, 5; `17 1 * * *` daily for Cat 4) dispatching GitHub workflows via a least-privilege Fine-Grained PAT (`Actions: Read and write`). |
| **Compute / ETL** | **GitHub Actions (`ubuntu-latest`)** | Fetches upstream APIs/XML/CSV/JSON, runs domain calculations and strict schema normalizers, merges with existing monthly Parquet, and logs run health. |
| **Storage** | **Hugging Face Datasets** | Hosts all monthly-partitioned Snappy Parquet files (`data/YYYY-MM.parquet`) across 31 public dataset repositories, keeping `.git` history lightweight. |
| **Observability** | **Watchdog v2 (`watchdog.yml`)** | Runs every 2 hours (`:53 UTC`) to audit 24h snapshot coverage, staleness, schema hygiene, and row regressions, publishing a Markdown report to `$GITHUB_STEP_SUMMARY`. |

### Concurrency & Reliability Design
- **Per-Workflow Concurrency Isolation**: Every category workflow uses `concurrency: group: ${{ github.workflow }}` with `cancel-in-progress: false` so simultaneous dispatches across Cat 1–5 never cancel each other.
- **Conflict-Resilient Logging**: Each category writes to its own `quality_log_cat*.csv` and pushes back with a 5-attempt randomized-jitter (`3–12s`) `git pull --rebase && git push` retry loop.
- **Single-Feed Manual Dispatch**: Every workflow supports `workflow_dispatch` with an optional `feed` dropdown so any individual dataset can be re-run or backfilled on demand.

---

## Data Quality & Schema Contract

All 31 feeds share [`hf_sync.py`](hf_sync.py) and enforce a strict schema contract before any Parquet file is written:

1. **Clean English `snake_case` Columns Only**:
   - Zero CJK or trilingual duplicate headers (`hk-lightning` reduced from 53 raw HKO columns to 9 clean English columns; `hk-traffic-news` and `hk-gld-tenders` drop `*_CN` / `*Chinese` duplicates; `tw-taipower-generation` translates all Chinese headers to English; `hk-water-suspension` parses pipe-delimited bilingual notices into English fields; `hk-passenger-traffic` strips `Unnamed:*` artifacts).
2. **Strict Numeric, Boolean & Timestamp Typing**:
   - All numeric measurements (temperatures, counts, speeds, prices, MW, waiting times, pollutants, indices, coordinates) are cast to `float64` or nullable `Int64` (never left as `string`/`large_string`).
   - Flag fields (`ashrae_a1_recommended`, `main`, `valid`, `is_delay`, `manage_t1`/`t2`, GLD tender flags) are cast to nullable `boolean`.
   - Every feed standardizes canonical `timestamp_utc` (`timestamp[us, tz=UTC]`) and `timestamp_hkt` (ISO-8601 `YYYY-MM-DDTHH:MM:SS+08:00`), alongside `ingested_utc` / `ingested_hkt`.
3. **Automatic Idempotent In-Place Migration**:
   - On every sync, `hf_sync.py` downloads the existing `data/YYYY-MM.parquet` and passes historical rows through the feed's normalizer *before* `pd.concat` and primary-key deduplication—upgrading legacy schemas automatically with **zero historical row loss** (`len(merged_df) >= len(existing_unique_df)` asserted before upload).
4. **Pre-Write Schema Quality Gate**:
   - `validate_schema_quality_gate` blocks any Parquet write containing CJK headers, duplicate or malformed column names (`Unnamed:*`, `\n`, `|`), non-numeric dtypes on numeric columns, non-boolean dtypes on boolean columns, or non-timezone-aware `timestamp_utc`.

---

## Quick Start: Query Directly with DuckDB or Python

All 31 datasets are public on [Hugging Face (`WadeHo`)](https://huggingface.co/WadeHo) and require **no authentication** to query.

### DuckDB (Zero-Download SQL Query)
```sql
-- Query Hong Kong microclimate & ASHRAE A1 data center free-cooling hours directly over HTTPS
SELECT
  station_name,
  ROUND(AVG(air_temp_c), 2) AS avg_temp_c,
  ROUND(AVG(wet_bulb_c), 2) AS avg_wet_bulb_c,
  ROUND(100.0 * AVG(CAST(ashrae_a1_recommended AS DOUBLE)), 1) AS ashrae_a1_pct
FROM read_parquet('https://huggingface.co/datasets/WadeHo/hk-microclimate/resolve/main/data/2026-12.parquet')
GROUP BY station_name
ORDER BY ashrae_a1_pct DESC
LIMIT 10;
```

### Python (`pandas` + `huggingface_hub`)
```python
import pandas as pd
from huggingface_hub import hf_hub_download

path = hf_hub_download(
    repo_id="WadeHo/hk-traffic-speed",
    filename="data/2026-12.parquet",
    repo_type="dataset",
    force_download=True,  # ensures latest snapshot rather than local cache
)
df = pd.read_parquet(path)
print(df.dtypes)
print(df.tail())
```

---

## Dataset Catalog (31 Feeds across 5 Categories)

### Category 1 — Hong Kong Weather, Microclimate & Air Environment (11 Hourly Feeds)
| Dataset | Source | Key Metrics & Normalized Schema Highlights |
| :--- | :--- | :--- |
| [`hk-microclimate`](https://huggingface.co/datasets/WadeHo/hk-microclimate) | HKO（香港天文台） | Regional temp, RH, wind (`float64`) + derived **dew point (Magnus-Tetens), wet-bulb (Stull), humidity ratio, enthalpy (`kJ/kg`), and ASHRAE TC 9.9 A1 flag (`boolean`)** |
| [`hk-rainfall`](https://huggingface.co/datasets/WadeHo/hk-rainfall) | HKO（香港天文台 `rhrread`） | District past-hour rainfall (`max_mm`, `min_mm` as `float64`, `main` as `boolean`) |
| [`hk-visibility`](https://huggingface.co/datasets/WadeHo/hk-visibility) | HKO（香港天文台 `LTMV`） | 10-min mean visibility parsed to `visibility_km` (`float64`) + `visibility_raw`, `station_name` |
| [`hk-solar-uv`](https://huggingface.co/datasets/WadeHo/hk-solar-uv) | HKO（香港天文台） | 1-min `global_solar_radiation_wm2`, `direct_solar_radiation_wm2`, `diffuse_radiation_wm2` (`float64`) |
| [`hk-lightning`](https://huggingface.co/datasets/WadeHo/hk-lightning) | HKO（香港天文台） | English-only hourly `lightning_count` (`Int64`), `lightning_type`, `region`, `window_end_hkt`/`utc` |
| [`hk-tide`](https://huggingface.co/datasets/WadeHo/hk-tide) | HKO（香港天文台） | Coastal tidal `height_m` (`float64`) by `tide_station` with unified `timestamp_utc`/`hkt` |
| [`hk-pressure`](https://huggingface.co/datasets/WadeHo/hk-pressure) | HKO（香港天文台） | Regional `mean_sea_level_pressure_hpa` (`float64`) by `station_name` |
| [`hk-heat-index`](https://huggingface.co/datasets/WadeHo/hk-heat-index) | HKO（香港天文台） | 10-min `hk_heat_index` (`float64`) by `station_name` |
| [`hk-aqhi`](https://huggingface.co/datasets/WadeHo/hk-aqhi) | EPD（環境保護署） | Past-24h self-healing AQHI（空氣質素健康指數）`aqhi_num` (`float64`, general & roadside stations) |
| [`hk-epd-pollutants`](https://huggingface.co/datasets/WadeHo/hk-epd-pollutants) | EPD（環境保護署） | Past-24h `no2_ug_m3`, `o3_ug_m3`, `so2_ug_m3`, `co_ug_m3`, `pm10_ug_m3`, `pm25_ug_m3` (`float64`) |
| [`hk-weather-warnings`](https://huggingface.co/datasets/WadeHo/hk-weather-warnings) | HKO（香港天文台 `warnsum`） | Active typhoon, rainstorm, and extreme weather warning event flags (`warning_code`, `name`, `action_code`) |

### Category 2 — Hong Kong Transport, Rail & Border Traffic (6 Hourly Feeds)
| Dataset | Source | Key Metrics & Normalized Schema Highlights |
| :--- | :--- | :--- |
| [`hk-mtr-status`](https://huggingface.co/datasets/WadeHo/hk-mtr-status) | MTR（港鐵 Next Train API） | 10-line service status, `is_delay` (`boolean`), `up_next_min` & `down_next_min` (`float64`) |
| [`hk-journey-time`](https://huggingface.co/datasets/WadeHo/hk-journey-time) | TD（運輸署 v2） | Cross-harbour tunnel & trunk road `journey_minutes` (`float64`) and `colour_id` (`Int64`) |
| [`hk-traffic-speed`](https://huggingface.co/datasets/WadeHo/hk-traffic-speed) | TD（運輸署 v2） | Strategic road segment `speed` (`float64`), `valid` (`boolean`), `segment_id`, and `timestamp_utc`/`hkt` |
| [`hk-traffic-news`](https://huggingface.co/datasets/WadeHo/hk-traffic-news) | TD（運輸署 v2） | English-only special traffic incidents (`*_CN` duplicates dropped, `latitude`/`longitude` as `float64`) |
| [`hk-carpark-vacancy`](https://huggingface.co/datasets/WadeHo/hk-carpark-vacancy) | TD（運輸署） | Private car `vacancy`, `vacancy_ev`, `vacancy_dis` (`float64`) by `park_id` |
| [`hk-border-waiting`](https://huggingface.co/datasets/WadeHo/hk-border-waiting) | ImmD（入境事務處） | Land boundary `arr_queue` & `dep_queue` (`Int64`) by `passenger_type` & `control_point` |

### Category 3 — Hong Kong Public Healthcare & Civic Utilities (2 Hourly Feeds)
| Dataset | Source | Key Metrics & Normalized Schema Highlights |
| :--- | :--- | :--- |
| [`hk-ae-waiting`](https://huggingface.co/datasets/WadeHo/hk-ae-waiting) | Hospital Authority（醫院管理局 v2） | 18 public hospitals 急症室輪候時間: `manage_t1`/`t2` (`boolean`), `t3_p50_min`, `t3_p95_min`, `t45_p50_hr`, `t45_p95_hr` (`float64`) |
| [`hk-water-suspension`](https://huggingface.co/datasets/WadeHo/hk-water-suspension) | WSD（水務署）*(Soft-fail)* | Pipe-delimited notices parsed to English `case_id`, `water_type`, `district`, `suspension_type`, `location`, `reason`, `status` |

### Category 4 — Hong Kong Daily Macro, Prices, Aviation & Forecast (6 Daily Feeds)
| Dataset | Source | Key Metrics & Normalized Schema Highlights |
| :--- | :--- | :--- |
| [`hk-weather-forecast`](https://huggingface.co/datasets/WadeHo/hk-weather-forecast) | HKO（香港天文台 `fnd`） | Daily snapshots of 9-day `max_temp_c`, `min_temp_c`, `max_rh_pct`, `min_rh_pct` (`float64`), `forecast_date` (`YYYY-MM-DD`) |
| [`hk-passenger-traffic`](https://huggingface.co/datasets/WadeHo/hk-passenger-traffic) | ImmD（入境事務處） | Daily `hk_residents`, `mainland_visitors`, `other_visitors`, `total` (`Int64`) by `control_point` & `direction` |
| [`hk-oil-prices`](https://huggingface.co/datasets/WadeHo/hk-oil-prices) | Consumer Council（消費者委員會） | Retail 燃油牌價 `pump_price_hkd_l` (`float64`) by `fuel_type` & `oil_company` |
| [`hk-airport-flights`](https://huggingface.co/datasets/WadeHo/hk-airport-flights) | AAHK（香港機場管理局） | Previous-day HKIA (HKG) passenger departure/arrival records with derived `timestamp_utc`/`hkt` |
| [`hk-supermarket-prices`](https://huggingface.co/datasets/WadeHo/hk-supermarket-prices) | Consumer Council（消費者委員會） | Online Price Watch（網上價格一覽通）超市格價 `price` (`float64`), `brand_en`, `name_en`, `supermarket`, `offer` |
| [`hk-gld-tenders`](https://huggingface.co/datasets/WadeHo/hk-gld-tenders) | GLD（政府物流服務署 ETB） | English-only open government tenders (`*Chinese` duplicates dropped, indicator flags as `boolean`) |

### Category 5 — Global Power Grids, Cloud Outages & Space Weather (6 Hourly Feeds)
| Dataset | Source | Key Metrics & Normalized Schema Highlights |
| :--- | :--- | :--- |
| [`sg-nea-wbgt`](https://huggingface.co/datasets/WadeHo/sg-nea-wbgt) | NEA Singapore（新加坡國家環境局） | 15-min WBGT & air temperature `value` (`float64`) with `timestamp_utc`/`hkt` |
| [`jp-tepco-grid`](https://huggingface.co/datasets/WadeHo/jp-tepco-grid) | TEPCO Japan（東京電力） | `actual_demand_10mw`, `forecast_demand_10mw`, `usage_rate_pct`, `supply_capacity_10mw` (`float64`) + JST-to-UTC/HKT timestamps |
| [`uk-grid-carbon`](https://huggingface.co/datasets/WadeHo/uk-grid-carbon) | NESO UK（英國國家能源系統運營商） | Great Britain `intensity_forecast_gco2_kwh`, `intensity_actual_gco2_kwh`, and 9 fuel mix `*_pct` columns (`float64`) |
| [`global-cloud-incidents`](https://huggingface.co/datasets/WadeHo/global-cloud-incidents) | GCP, Cloudflare, GitHub, Azure, AWS | Unified multi-cloud & edge outage incident log with normalized ISO-8601 UTC timestamps |
| [`noaa-space-weather`](https://huggingface.co/datasets/WadeHo/noaa-space-weather) | NOAA SWPC（美國太空天氣預報中心） | Planetary `kp`, `a_running`, `proton_speed`, `proton_density`, `proton_temperature` (`float64`) |
| [`tw-taipower-generation`](https://huggingface.co/datasets/WadeHo/tw-taipower-generation) | Taipower（台灣電力公司）*(Soft-fail)* | English `fuel_type`, `unit_name`, `installed_capacity_mw`, `net_generation_mw`, `utilization_pct` (`float64`), `remark` |

---

## Engineering Highlights

### Psychrometrics & Data Center Free-Cooling (`hk-microclimate`)
Beyond raw API ingestion, `hk-microclimate` derives sea-level (101.325 kPa) thermodynamic metrics for every Hong Kong weather station snapshot:
- **Dew Point (`dew_point_c`)**: Magnus-Tetens formula
- **Wet-Bulb Temperature (`wet_bulb_c`)**: Stull (2011) empirical equation
- **Humidity Ratio (`humidity_ratio_g_kg`)** & **Specific Enthalpy (`enthalpy_kj_kg`)**: Tetens saturation vapor pressure
- **ASHRAE TC 9.9 A1 Flag (`ashrae_a1_recommended`)**: Flags when ambient air lies within the recommended data center envelope (`18.0–27.0 °C` dry-bulb, `5.5–15.0 °C` dew point, `<= 60%` RH) to quantify free-cooling / economizer hours across districts.

### Read-Only Watchdog v2 (`watchdog.py`)
Runs every 2 hours across all 5 category quality logs and Hugging Face monthly Parquet files:
1. **Hard Errors (`RUN_ERROR`)**: Flags failed runs and escalates consecutive failures to `CRITICAL`.
2. **Staleness (`STALE_DATA`)**: Alerts if hourly feeds exceed `12h` or daily feeds exceed `36h` without an `OK` run.
3. **24h Snapshot Coverage (`LOW_COVERAGE_24H`)**: Measures distinct snapshot hours over the last 24h (`/ 24`) for all hourly feeds; emits `WARN` below `75%` (`< 18/24`) and blocking `FAIL` below `50%` (`< 12/24`) for core hourly feeds.
4. **Schema Hygiene & Drift (`SCHEMA_CJK_HEADER`, `SCHEMA_HYGIENE`, `SCHEMA_DRIFT`)**: Verifies remote Parquet files remain free of CJK headers, bilingual duplicates, malformed headers, and unexpected column-count drift.
5. **Zero-Row & Overwrite Guards (`ZERO_ROWS`, `ROW_REGRESSION`)**: Catches unexpected empty responses on non-event feeds and same-month row-count regressions.

---

## Repository Structure

```text
.
├── .github/workflows/
│   ├── cat1_hk_weather_env.yml
│   ├── cat2_hk_transport_border.yml
│   ├── cat3_hk_public_civic.yml
│   ├── cat4_hk_daily_macro.yml
│   ├── cat5_global_grid_cloud.yml
│   ├── watchdog.yml
│   └── update_cards.yml
├── scripts/
│   └── audit_hf_schemas.py
├── tests/
│   └── test_schema_normalization.py
├── hf_sync.py
├── run_cat1_hk_weather_env.py
├── run_cat2_hk_transport_border.py
├── run_cat3_hk_public_civic.py
├── run_cat4_hk_daily_macro.py
├── run_cat5_global_grid_cloud.py
├── watchdog.py
├── update_hf_cards.py
└── requirements.txt
```

---

## Local Usage, Audit & Offline Verification

```bash
pip install -r requirements.txt

# 1. Run offline parser, formula & schema self-tests (no network or HF token required)
python run_cat1_hk_weather_env.py --self-test
python run_cat2_hk_transport_border.py --self-test
python run_cat3_hk_public_civic.py --self-test
python run_cat4_hk_daily_macro.py --self-test
python run_cat5_global_grid_cloud.py --self-test
python watchdog.py --self-test

# 2. Run offline legacy-migration & Pre-Write Schema Quality Gate tests
python -m unittest discover -s tests -v

# 3. Audit live public Hugging Face Parquet schemas & 48h coverage locally (no HF_TOKEN required)
python scripts/audit_hf_schemas.py --month 2026-12

# 4. Run a single feed against Hugging Face (requires HF_TOKEN)
HF_TOKEN=hf_xxx HF_USERNAME=WadeHo python run_cat1_hk_weather_env.py --feed hk-microclimate
```

---

## Frequently Asked Questions (FAQ / 常見問題)

### Q1: How can I query Hong Kong HKO, traffic speed, or A&E waiting time Parquet files directly with DuckDB?（如何用 DuckDB 免下載直接查詢香港天文台、車速或急症室 Parquet 資料？）
Every dataset is publicly hosted on Hugging Face under `data/YYYY-MM.parquet` and can be queried directly via HTTP without cloning the repo or setting an API token:
```sql
SELECT timestamp_hkt, segment_id, speed, valid
FROM read_parquet('https://huggingface.co/datasets/WadeHo/hk-traffic-speed/resolve/main/data/2026-12.parquet')
WHERE valid = TRUE
ORDER BY timestamp_utc DESC
LIMIT 10;
```

### Q2: How does `hk-microclimate` evaluate data center free-cooling (`ashrae_a1_recommended`)?（`hk-microclimate` 如何計算資料中心自然冷卻 ASHRAE A1 指標？）
For each HKO weather station observation, the pipeline computes sea-level (101.325 kPa) dew point (Magnus-Tetens), wet-bulb temperature (Stull 2011), humidity ratio (`g/kg`), and specific enthalpy (`kJ/kg`), then flags `ashrae_a1_recommended = True` when ambient conditions satisfy ASHRAE TC 9.9 Class A1 (`18.0–27.0 °C` dry-bulb, `5.5–15.0 °C` dew point, and `<= 60%` RH).

### Q3: Why are there no Chinese duplicate columns or string-typed numbers in the Parquet files?（為什麼 Parquet 沒有重複中文欄位或字串型別數字？）
Many Hong Kong government feeds ship trilingual headers or stringified numbers/dates. Before any Parquet write, `hf_sync.py` normalizes headers to clean English `snake_case`, casts measurements to `float64`/`Int64`, flags to `boolean`, and timestamps to `timestamp[us, tz=UTC]`, enforced by a Pre-Write Schema Quality Gate and Watchdog v2 schema hygiene checks.

### Q4: How does this pipeline run reliably at `HK$0` without GitHub Actions cron drops?（為何能在零成本下避免 GitHub Actions 排程漏跑？）
Scheduling is offloaded to a free-tier **Cloudflare Worker Cron Trigger** that invokes each workflow via GitHub's `workflow_dispatch` API, while GitHub Actions handles ETL compute and Hugging Face Datasets stores all monthly Parquet files. Watchdog v2 audits 24-hour snapshot coverage every 2 hours.

### Q5: What are the licensing terms for the code and datasets?（程式碼與公開資料的授權條款為何？）
Repository source code is released under the **MIT License**. Underlying datasets remain the intellectual property of their respective official providers (HKSAR Government / DATA.GOV.HK, NEA Singapore, NESO UK, NOAA SWPC, TEPCO, Taipower, and cloud status providers) and are archived as-is for research and analytics.

---

## Notes & Attribution

- **Data Sources**:
  - *Official Government & Grid Open-Data Portals*: Hong Kong public datasets via [DATA.GOV.HK](https://data.gov.hk/en/terms-and-conditions) (HKO, EPD, TD, HA, ImmD, Consumer Council, GLD, AAHK, MTR), National Environment Agency (NEA Singapore), National Energy System Operator (NESO, formerly National Grid ESO), and NOAA Space Weather Prediction Center (SWPC).
  - *Public Utility & Operational Status Feeds*: Tokyo Electric Power Company (TEPCO) electricity demand disclosures, Taipower Open Data, and official public cloud status feeds.
- **Licensing & Attribution**:
  - Repository code is licensed under the [MIT License](LICENSE), separately from the ingested datasets. All intellectual property rights in the underlying data remain with the respective governments, agencies, and data providers, and datasets are archived "as-is" without implying any official endorsement.
  - **Hong Kong (DATA.GOV.HK)**: Reused in accordance with the [DATA.GOV.HK Terms and Conditions of Use](https://data.gov.hk/en/terms-and-conditions); intellectual property rights remain with the Government of the HKSAR and the respective providing organizations.
  - **Singapore (NEA)**: Contains information from NEA made available under the [Singapore Open Data Licence v1.0](https://www.nea.gov.sg/open-data-licence).
  - **United Kingdom (NESO / formerly National Grid ESO)**: Supported by NESO Open Data under the [NESO Open Data Licence v1.0](https://www.neso.energy/data-portal/neso-open-licence).
  - **United States (NOAA SWPC)**: Public domain data (CC0-1.0).
  - **TEPCO, Taipower & Cloud Status Feeds**: Publicly disclosed operational metrics archived for research and monitoring reference only, subject to each provider's published terms.
