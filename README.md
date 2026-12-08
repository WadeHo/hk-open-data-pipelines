# Open Data Pipelines

[![Cat 1](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat1_hk_weather_env.yml/badge.svg)](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat1_hk_weather_env.yml)
[![Cat 2](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat2_hk_transport_border.yml/badge.svg)](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat2_hk_transport_border.yml)
[![Cat 3](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat3_hk_public_civic.yml/badge.svg)](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat3_hk_public_civic.yml)
[![Cat 4](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat4_hk_daily_macro.yml/badge.svg)](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat4_hk_daily_macro.yml)
[![Cat 5](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat5_global_grid_cloud.yml/badge.svg)](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat5_global_grid_cloud.yml)
[![Watchdog](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/watchdog.yml/badge.svg)](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/watchdog.yml)

Zero-cost (**HK\$0 budget**) **31-feed time-series ETL monorepo** collecting official Hong Kong public data, APAC/UK power grids, global cloud outage feeds, and space weather into schema-normalized, monthly-partitioned **Apache Parquet** datasets hosted on **Hugging Face Datasets**.

---

## Update Cadence & Free-Tier SLA

> **Important**: This pipeline operates at **HK\$0** on **GitHub Actions free-tier `schedule` cron**. It is a **Best-Effort Hourly / Daily** ingestion system—**not** a guaranteed or exact-minute real-time SLA.

- **Platform Scheduling Jitter**: GitHub Actions free-tier cron triggers experience queuing delays and occasional dropped runs during peak UTC hours. To minimize contention and avoid top-of-hour traffic spikes, workflows are staggered to off-peak odd minutes:
  - **Cat 1** (11 feeds): Best-effort hourly at `:07`
  - **Cat 2** (6 feeds): Best-effort hourly at `:19`
  - **Cat 3** (2 feeds): Best-effort hourly at `:31`
  - **Cat 4** (6 feeds): Best-effort daily at `01:13 UTC` (`09:13 HKT`)
  - **Cat 5** (6 feeds): Best-effort hourly at `:43`
  - **Watchdog v2**: Every 2 hours at `:53`
- **Per-Workflow Concurrency Isolation**: Each workflow uses its own `concurrency: group: ${{ github.workflow }}` with `cancel-in-progress: false` so delayed runs in one category never cancel another category. Quality-log commits use a 5-attempt `git pull --rebase && git push` retry loop with randomized jitter (`3–12s`).
- **24h Coverage Monitoring (No False Greens)**: `watchdog.py` audits **24h Snapshot Coverage %** (distinct snapshot hours in the past 24h / 24) alongside hard-outage staleness (`12h` hourly / `36h` daily). Hourly coverage `< 75%` (`< 18/24`) raises `WARN`, and core hourly coverage `< 50%` (`< 12/24`) raises a blocking `FAIL`.
- **External Trigger Ready**: Every workflow exposes `workflow_dispatch` (with optional single-feed selection) so external cron services (e.g., Cloudflare Workers, cron-job.org) can invoke runs deterministically via the GitHub API if tighter SLAs are ever required.

---

## Data Quality & Schema Contract

All 31 feeds enforce a unified schema contract inside [`hf_sync.py`](hf_sync.py) and per-category normalizers before any Parquet file is written:

1. **English `snake_case` Headers Only**: Zero CJK/trilingual duplicate columns (e.g., `hk-lightning` reduced from 53 raw HKO columns to 9 clean English columns; `hk-traffic-news` and `hk-gld-tenders` drop redundant `_CN`/`*Chinese` duplicates; `tw-taipower-generation` translates all 6 Chinese headers to English; `hk-water-suspension` parses pipe-delimited bilingual records into English fields; `hk-passenger-traffic` strips `Unnamed:*` artifacts).
2. **Strict Numeric, Boolean & Timestamp Typing**:
   - All numeric measurements (temperatures, counts, speeds, prices, MW, waiting times, pollutants, indices, coordinates) are coerced via `pd.to_numeric(..., errors="coerce")` to `float64` or nullable `Int64` (never left as `string`/`large_string`).
   - Flag columns (`ashrae_a1_recommended`, `main`, `valid`, `is_delay`, `manage_t1`/`t2`, GLD tender flags) are cast to nullable `boolean`.
   - Every feed provides canonical `timestamp_utc` (`timestamp[us, tz=UTC]`) and `timestamp_hkt` (ISO-8601 `YYYY-MM-DDTHH:MM:SS+08:00`), alongside `ingested_utc` / `ingested_hkt` where applicable.
3. **Automatic Idempotent In-Place Migration**: On every sync, `hf_sync.py` pulls the existing `data/YYYY-MM.parquet` from Hugging Face and passes the historical DataFrame through the feed's idempotent normalizer *before* `pd.concat` and primary-key deduplication—automatically cleaning legacy schemas in-place with **zero historical row loss** (`len(merged_df) >= len(existing_unique_df)` asserted before upload).
4. **Pre-Write Schema Quality Gate**: Before writing Snappy-compressed Parquet, `validate_schema_quality_gate` blocks any write containing CJK column names, duplicate/malformed headers (`Unnamed:*`, `\n`, `|`), non-numeric dtypes on declared numeric columns, non-boolean dtypes on declared boolean columns, or non-timezone-aware `timestamp_utc`.
5. **Storage Separation (Zero `.git` Bloat)**: Raw Parquet files (`data/YYYY-MM.parquet`) live exclusively on [Hugging Face Datasets](https://huggingface.co/WadeHo); this repository stores only code, workflows, tests, and lightweight CSV quality logs.

---

## Dataset Catalog (31 Feeds across 5 Categories)

### Category 1 — Hong Kong Weather, Microclimate & Air Environment (11 Best-Effort Hourly Feeds, `:07`)
| Dataset | Source | Key Metrics & Normalized Schema Highlights |
| :--- | :--- | :--- |
| [`hk-microclimate`](https://huggingface.co/datasets/WadeHo/hk-microclimate) | HKO | Regional temp, RH, wind (`float64`) + derived **dew point (Magnus-Tetens), wet-bulb (Stull), humidity ratio, enthalpy (kJ/kg), and ASHRAE TC 9.9 A1 flag (`boolean`)** |
| [`hk-rainfall`](https://huggingface.co/datasets/WadeHo/hk-rainfall) | HKO (`rhrread`) | District past-hour rainfall (`max_mm`, `min_mm` as `float64`, `main` as `boolean`) |
| [`hk-visibility`](https://huggingface.co/datasets/WadeHo/hk-visibility) | HKO (`LTMV`) | 10-min mean visibility parsed to `visibility_km` (`float64`) + `visibility_raw`, `station_name` |
| [`hk-solar-uv`](https://huggingface.co/datasets/WadeHo/hk-solar-uv) | HKO | 1-min `global_solar_radiation_wm2`, `direct_solar_radiation_wm2`, `diffuse_radiation_wm2` (`float64`) |
| [`hk-lightning`](https://huggingface.co/datasets/WadeHo/hk-lightning) | HKO | English-only hourly `lightning_count` (`Int64`), `lightning_type`, `region`, `window_end_hkt`/`utc` (34 CJK duplicate columns stripped) |
| [`hk-tide`](https://huggingface.co/datasets/WadeHo/hk-tide) | HKO | Coastal tidal `height_m` (`float64`) by `tide_station` with unified `timestamp_utc`/`hkt` |
| [`hk-pressure`](https://huggingface.co/datasets/WadeHo/hk-pressure) | HKO | Regional `mean_sea_level_pressure_hpa` (`float64`) by `station_name` |
| [`hk-heat-index`](https://huggingface.co/datasets/WadeHo/hk-heat-index) | HKO | 10-min `hk_heat_index` (`float64`) by `station_name` |
| [`hk-aqhi`](https://huggingface.co/datasets/WadeHo/hk-aqhi) | EPD | Past-24h self-healing AQHI (`aqhi_num` as `float64`, general & roadside stations) |
| [`hk-epd-pollutants`](https://huggingface.co/datasets/WadeHo/hk-epd-pollutants) | EPD | Past-24h `no2_ug_m3`, `o3_ug_m3`, `so2_ug_m3`, `co_ug_m3`, `pm10_ug_m3`, `pm25_ug_m3` (`float64`) |
| [`hk-weather-warnings`](https://huggingface.co/datasets/WadeHo/hk-weather-warnings) | HKO (`warnsum`) | Active typhoon, rainstorm, and extreme weather warning event flags (`warning_code`, `name`, `action_code`) |

### Category 2 — Hong Kong Transport, Rail & Border Traffic (6 Best-Effort Hourly Feeds, `:19`)
| Dataset | Source | Key Metrics & Normalized Schema Highlights |
| :--- | :--- | :--- |
| [`hk-mtr-status`](https://huggingface.co/datasets/WadeHo/hk-mtr-status) | MTR (Next Train API) | 10-line service status, `is_delay` (`boolean`), `up_next_min` & `down_next_min` (`float64`) |
| [`hk-journey-time`](https://huggingface.co/datasets/WadeHo/hk-journey-time) | TD (v2) | Cross-harbour tunnel & trunk road `journey_minutes` (`float64`) and `colour_id` (`Int64`) |
| [`hk-traffic-speed`](https://huggingface.co/datasets/WadeHo/hk-traffic-speed) | TD (v2) | Strategic road segment `speed` (`float64`), `valid` (`boolean`), `segment_id`, and `timestamp_utc`/`hkt` |
| [`hk-traffic-news`](https://huggingface.co/datasets/WadeHo/hk-traffic-news) | TD (v2) | English-only special traffic incidents (`*_CN` duplicates dropped, `latitude`/`longitude` as `float64`) |
| [`hk-carpark-vacancy`](https://huggingface.co/datasets/WadeHo/hk-carpark-vacancy) | TD | Private car `vacancy`, `vacancy_ev`, `vacancy_dis` (`float64`) by `park_id` |
| [`hk-border-waiting`](https://huggingface.co/datasets/WadeHo/hk-border-waiting) | ImmD | Land boundary `arr_queue` & `dep_queue` (`Int64`) by `passenger_type` & `control_point` |

### Category 3 — Hong Kong Public Healthcare & Civic Utilities (2 Best-Effort Hourly Feeds, `:31`)
| Dataset | Source | Key Metrics & Normalized Schema Highlights |
| :--- | :--- | :--- |
| [`hk-ae-waiting`](https://huggingface.co/datasets/WadeHo/hk-ae-waiting) | Hospital Authority (v2) | 18 public hospitals: `manage_t1`/`t2` (`boolean`), `t3_p50_min`, `t3_p95_min`, `t45_p50_hr`, `t45_p95_hr` (`float64`) |
| [`hk-water-suspension`](https://huggingface.co/datasets/WadeHo/hk-water-suspension) | WSD *(Soft-fail)* | Pipe-delimited notices parsed to English `case_id`, `water_type`, `district`, `suspension_type`, `location`, `reason`, `status` |

### Category 4 — Hong Kong Daily Macro, Prices, Aviation & Forecast (6 Best-Effort Daily Feeds, `09:13 HKT`)
| Dataset | Source | Key Metrics & Normalized Schema Highlights |
| :--- | :--- | :--- |
| [`hk-weather-forecast`](https://huggingface.co/datasets/WadeHo/hk-weather-forecast) | HKO (`fnd`) | Daily snapshots of 9-day `max_temp_c`, `min_temp_c`, `max_rh_pct`, `min_rh_pct` (`float64`), `forecast_date` (`YYYY-MM-DD`) |
| [`hk-passenger-traffic`](https://huggingface.co/datasets/WadeHo/hk-passenger-traffic) | ImmD | Daily `hk_residents`, `mainland_visitors`, `other_visitors`, `total` (`Int64`) by `control_point` & `direction` (`Unnamed:*` dropped) |
| [`hk-oil-prices`](https://huggingface.co/datasets/WadeHo/hk-oil-prices) | Consumer Council | Retail `pump_price_hkd_l` (`float64`) by `fuel_type` & `oil_company` |
| [`hk-airport-flights`](https://huggingface.co/datasets/WadeHo/hk-airport-flights) | AAHK | Previous-day HKIA (HKG) passenger departure/arrival records with derived `timestamp_utc`/`hkt` |
| [`hk-supermarket-prices`](https://huggingface.co/datasets/WadeHo/hk-supermarket-prices) | Consumer Council | Online Price Watch retail `price` (`float64`), `brand_en`, `name_en`, `supermarket`, `offer` |
| [`hk-gld-tenders`](https://huggingface.co/datasets/WadeHo/hk-gld-tenders) | GLD (ETB) | English-only open government tenders (`*Chinese` duplicates dropped, indicator flags as `boolean`) |

### Category 5 — Global Power Grids, Cloud Outages & Space Weather (6 Best-Effort Hourly Feeds, `:43`)
| Dataset | Source | Key Metrics & Normalized Schema Highlights |
| :--- | :--- | :--- |
| [`sg-nea-wbgt`](https://huggingface.co/datasets/WadeHo/sg-nea-wbgt) | NEA Singapore | 15-min WBGT & air temperature `value` (`float64`) with `timestamp_utc`/`hkt` |
| [`jp-tepco-grid`](https://huggingface.co/datasets/WadeHo/jp-tepco-grid) | TEPCO Japan | `actual_demand_10mw`, `forecast_demand_10mw`, `usage_rate_pct`, `supply_capacity_10mw` (`float64`) + JST-to-UTC/HKT timestamps |
| [`uk-grid-carbon`](https://huggingface.co/datasets/WadeHo/uk-grid-carbon) | NESO (UK) | Great Britain `intensity_forecast_gco2_kwh`, `intensity_actual_gco2_kwh`, and 9 fuel mix `*_pct` columns (`float64`) |
| [`global-cloud-incidents`](https://huggingface.co/datasets/WadeHo/global-cloud-incidents) | GCP, Cloudflare, GitHub, Azure, AWS | Unified multi-cloud & edge outage incident log with normalized ISO-8601 UTC timestamps |
| [`noaa-space-weather`](https://huggingface.co/datasets/WadeHo/noaa-space-weather) | NOAA SWPC | Planetary `kp`, `a_running`, `proton_speed`, `proton_density`, `proton_temperature` (`float64`) |
| [`tw-taipower-generation`](https://huggingface.co/datasets/WadeHo/tw-taipower-generation) | Taipower *(Soft-fail)* | English `fuel_type`, `unit_name`, `installed_capacity_mw`, `net_generation_mw`, `utilization_pct` (`float64`), `remark` |

---

## Engineering Highlights

### Psychrometrics & Data Center Free-Cooling (`hk-microclimate`)
Beyond raw API ingestion, `hk-microclimate` computes engineering thermodynamics metrics at 101.325 kPa sea-level pressure for every station snapshot:
- **Dew Point (`dew_point_c`)**: Magnus-Tetens formula
- **Wet-Bulb Temperature (`wet_bulb_c`)**: Stull (2011) empirical equation
- **Humidity Ratio (`humidity_ratio_g_kg`)** & **Specific Enthalpy (`enthalpy_kj_kg`)**: Tetens saturation vapor pressure
- **ASHRAE TC 9.9 A1 Flag (`ashrae_a1_recommended`)**: Evaluates whether ambient air falls within the recommended data center envelope (`18.0–27.0 °C` dry-bulb, `5.5–15.0 °C` dew point, `<= 60%` RH) to quantify economizer / free-cooling potential across Hong Kong.

### Data Quality Gates & Read-Only Watchdog v2
`watchdog.py` runs every 2 hours (`:53`) across all 5 category logs and Hugging Face monthly Parquet files:
1. **Hard Errors (`RUN_ERROR`)**: Flags failed runs and escalates consecutive failures to `CRITICAL`.
2. **Staleness (`STALE_DATA`)**: Hard-outage alerts if hourly feeds exceed `12h` or daily feeds exceed `36h` without an `OK` run.
3. **24h Snapshot Coverage (`LOW_COVERAGE_24H`)**: Computes distinct snapshot hours in the past 24h (`/ 24`) for every hourly feed and prints a full 31-feed coverage table to `$GITHUB_STEP_SUMMARY`; flags `WARN` at `< 75%` (`< 18/24`) and blocking `FAIL` at `< 50%` (`< 12/24`) for core hourly feeds.
4. **Schema Hygiene & Drift (`SCHEMA_CJK_HEADER`, `SCHEMA_HYGIENE`, `SCHEMA_DRIFT`)**: Inspects remote Parquet schemas for CJK column names, bilingual duplicate headers, malformed headers, and unexpected column-count drift.
5. **Zero-Row & Overwrite Guards (`ZERO_ROWS`, `ROW_REGRESSION`)**: Catches unexpected empty fetches on non-event feeds and same-month `total_hf_rows` regressions.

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

# Run offline unit/formula/schema self-tests (no network or HF token required)
python run_cat1_hk_weather_env.py --self-test
python run_cat2_hk_transport_border.py --self-test
python run_cat3_hk_public_civic.py --self-test
python run_cat4_hk_daily_macro.py --self-test
python run_cat5_global_grid_cloud.py --self-test
python watchdog.py --self-test

# Run offline legacy migration + Pre-Write Quality Gate test suite
python -m unittest discover -s tests -v

# Audit live public Hugging Face Parquet schemas & 48h coverage locally (NO HF_TOKEN required)
python scripts/audit_hf_schemas.py --month 2026-12

# Run a single feed against Hugging Face (requires HF_TOKEN)
HF_TOKEN=hf_xxx HF_USERNAME=WadeHo python run_cat1_hk_weather_env.py --feed hk-microclimate
```

---

## Notes & Attribution

- **Data Sources**:
  - *Official Government & Grid Open-Data Portals*: Hong Kong public datasets via [DATA.GOV.HK](https://data.gov.hk/en/terms-and-conditions) (HKO, EPD, TD, HA, ImmD, Consumer Council, GLD, AAHK, MTR), National Environment Agency (NEA Singapore), National Energy System Operator (NESO, formerly National Grid ESO), and NOAA Space Weather Prediction Center (SWPC).
  - *Public Utility & Operational Status Feeds*: Tokyo Electric Power Company (TEPCO) electricity demand disclosures, Taipower Open Data, and official public cloud status feeds.
- **Licensing & Attribution**:
  - Repository code is licensed separately from the ingested datasets. All intellectual property rights in the underlying data remain with the respective governments, agencies, and data providers, and datasets are archived "as-is" without implying any official endorsement.
  - **Hong Kong (DATA.GOV.HK)**: Reused in accordance with the [DATA.GOV.HK Terms and Conditions of Use](https://data.gov.hk/en/terms-and-conditions); intellectual property rights remain with the Government of the HKSAR and the respective providing organizations.
  - **Singapore (NEA)**: Contains information from NEA made available under the [Singapore Open Data Licence v1.0](https://www.nea.gov.sg/open-data-licence).
  - **United Kingdom (NESO / formerly National Grid ESO)**: Supported by NESO Open Data under the [NESO Open Data Licence v1.0](https://www.neso.energy/data-portal/neso-open-licence).
  - **United States (NOAA SWPC)**: Public domain data (CC0-1.0).
  - **TEPCO, Taipower & Cloud Status Feeds**: Publicly disclosed operational metrics archived for research and monitoring reference only, subject to each provider's published terms.
- **Development Workflow**: System architecture, domain formulas, data contracts, and verification gates are designed and audited by the repository owner; Python ETL implementation is produced via spec-driven, AI-assisted development.
