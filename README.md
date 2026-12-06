# Open Data Pipelines

[[https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat1_hk_weather_env.yml/badge.svg]](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat1_hk_weather_env.yml)
[[https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat2_hk_transport_border.yml/badge.svg]](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat2_hk_transport_border.yml)
[[https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat3_hk_public_civic.yml/badge.svg]](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat3_hk_public_civic.yml)
[[https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat4_hk_daily_macro.yml/badge.svg]](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat4_hk_daily_macro.yml)
[[https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat5_global_grid_cloud.yml/badge.svg]](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/cat5_global_grid_cloud.yml)
[[https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/watchdog.yml/badge.svg]](https://github.com/WadeHo/hk-open-data-pipelines/actions/workflows/watchdog.yml)

Zero-cost, fully automated **31-feed time-series ETL monorepo** collecting official Hong Kong public data, APAC/UK power grids, global cloud outage feeds, and space weather into versioned monthly **Apache Parquet** datasets hosted on **Hugging Face Datasets**.

---

## Architecture (Zero-Cost Serverless Design)

- **Compute & Orchestration**: GitHub Actions scheduled workflows organized into **5 domain categories** with staggered cron slots (`:15`, `:25`, `:35`, `:45`, and daily `09:15 HKT`).
- **Storage Separation (Zero `.git` Bloat)**: Raw Parquet files (`data/YYYY-MM.parquet`, Snappy-compressed) are pushed directly to [Hugging Face Datasets](https://huggingface.co/WadeHo) via `hf_sync.py`. This GitHub repository stores **only code, workflows, and lightweight CSV quality logs**.
- **Idempotent Atomic Sync**: Every run pulls the current month's Parquet from Hugging Face, enforces schema/column hygiene, deduplicates on primary keys, asserts zero key violations, and writes atomically.
- **Concurrency-Safe Monorepo Pushes**: All ingestion workflows share a single `monorepo-main-push` concurrency group (`cancel-in-progress: false`) with a 3-retry `git pull --rebase && git push` loop to prevent log-commit collisions.
- **Independent Read-Only Watchdog**: `watchdog.py` runs every 2 hours (`:05`) to audit all 31 feeds across all 5 category logs plus Hugging Face Parquet file existence and non-zero size, surfacing a Markdown health table in GitHub Actions Step Summary and triggering native failure email alerts on anomalies.

---

## Dataset Catalog (31 Feeds across 5 Categories)

### Category 1 — Hong Kong Weather, Microclimate & Air Environment (11 Hourly Feeds, `:15`)
| Dataset | Source | Key Metrics |
| :--- | :--- | :--- |
| [`hk-microclimate`](https://huggingface.co/datasets/WadeHo/hk-microclimate) | HKO | Regional temp, RH, wind + derived **dew point (Magnus-Tetens), wet-bulb (Stull), humidity ratio, specific enthalpy (kJ/kg), and ASHRAE TC 9.9 A1 free-cooling flag** |
| [`hk-rainfall`](https://huggingface.co/datasets/WadeHo/hk-rainfall) | HKO (`rhrread`) | Regional past-hour rainfall (mm) by district |
| [`hk-visibility`](https://huggingface.co/datasets/WadeHo/hk-visibility) | HKO (`LTMV`) | 10-minute mean visibility (Central, Chek Lap Kok, Sai Wan Ho, Waglan Island) |
| [`hk-solar-uv`](https://huggingface.co/datasets/WadeHo/hk-solar-uv) | HKO | 1-minute global, direct, and diffuse solar radiation (W/m²) |
| [`hk-lightning`](https://huggingface.co/datasets/WadeHo/hk-lightning) | HKO | Regional hourly cloud-to-ground and cloud-to-cloud lightning counts |
| [`hk-tide`](https://huggingface.co/datasets/WadeHo/hk-tide) | HKO | Real-time coastal tidal height readings |
| [`hk-pressure`](https://huggingface.co/datasets/WadeHo/hk-pressure) | HKO | Regional mean sea-level barometric pressure (hPa) |
| [`hk-heat-index`](https://huggingface.co/datasets/WadeHo/hk-heat-index) | HKO | 10-minute Hong Kong Heat Index (HKHI) |
| [`hk-aqhi`](https://huggingface.co/datasets/WadeHo/hk-aqhi) | EPD | Past-24h self-healing Air Quality Health Index (general & roadside stations) |
| [`hk-epd-pollutants`](https://huggingface.co/datasets/WadeHo/hk-epd-pollutants) | EPD | Past-24h raw pollutant concentrations (SO₂, NO₂, O₃, PM2.5, PM10) |
| [`hk-weather-warnings`](https://huggingface.co/datasets/WadeHo/hk-weather-warnings) | HKO (`warnsum`) | Active typhoon, rainstorm, and extreme weather warning event flags |

### Category 2 — Hong Kong Transport, Rail & Border Traffic (6 Hourly Feeds, `:25`)
| Dataset | Source | Key Metrics |
| :--- | :--- | :--- |
| [`hk-mtr-status`](https://huggingface.co/datasets/WadeHo/hk-mtr-status) | MTR (Next Train API) | 10-line service status, `isdelay` flag, and next-train headway (UP/DOWN minutes) |
| [`hk-journey-time`](https://huggingface.co/datasets/WadeHo/hk-journey-time) | TD (v2) | Cross-harbour tunnel and major trunk road journey times & congestion indicators |
| [`hk-traffic-speed`](https://huggingface.co/datasets/WadeHo/hk-traffic-speed) | TD (v2) | Strategic and major road network segment average speeds |
| [`hk-traffic-news`](https://huggingface.co/datasets/WadeHo/hk-traffic-news) | TD (v2) | Special traffic incident and road closure notices |
| [`hk-carpark-vacancy`](https://huggingface.co/datasets/WadeHo/hk-carpark-vacancy) | TD | Private car, EV, and accessible parking vacancy counts |
| [`hk-border-waiting`](https://huggingface.co/datasets/WadeHo/hk-border-waiting) | ImmD | Land boundary control point queue times (residents & visitors) |

### Category 3 — Hong Kong Public Healthcare & Civic Utilities (2 Hourly Feeds, `:35`)
| Dataset | Source | Key Metrics |
| :--- | :--- | :--- |
| [`hk-ae-waiting`](https://huggingface.co/datasets/WadeHo/hk-ae-waiting) | Hospital Authority (v2) | Public hospital A&E waiting times across 18 hospitals (T1–T5, p50 & p95) |
| [`hk-water-suspension`](https://huggingface.co/datasets/WadeHo/hk-water-suspension) | WSD *(Soft-fail)* | Temporary fresh/salt water supply suspension notices across 18 districts |

### Category 4 — Hong Kong Daily Macro, Prices, Aviation & Forecast (6 Daily Feeds, `09:15 HKT`)
| Dataset | Source | Key Metrics |
| :--- | :--- | :--- |
| [`hk-weather-forecast`](https://huggingface.co/datasets/WadeHo/hk-weather-forecast) | HKO (`fnd`) | Daily snapshots of official 9-day temperature, RH, and rain probability forecasts |
| [`hk-passenger-traffic`](https://huggingface.co/datasets/WadeHo/hk-passenger-traffic) | ImmD | Daily inbound/outbound passenger counts by control point and residency |
| [`hk-oil-prices`](https://huggingface.co/datasets/WadeHo/hk-oil-prices) | Consumer Council | Retail auto-fuel pump prices (Standard Petrol, Premium Petrol, Diesel) |
| [`hk-airport-flights`](https://huggingface.co/datasets/WadeHo/hk-airport-flights) | AAHK | Previous-day HKIA (HKG) passenger departure and arrival flight records |
| [`hk-supermarket-prices`](https://huggingface.co/datasets/WadeHo/hk-supermarket-prices) | Consumer Council | Online Price Watch retail product prices and promotional offers |
| [`hk-gld-tenders`](https://huggingface.co/datasets/WadeHo/hk-gld-tenders) | GLD (ETB) | Open Hong Kong Government public tender notices |

### Category 5 — Global Power Grids, Cloud Outages & Space Weather (6 Hourly Feeds, `:45`)
| Dataset | Source | Key Metrics |
| :--- | :--- | :--- |
| [`sg-nea-wbgt`](https://huggingface.co/datasets/WadeHo/sg-nea-wbgt) | NEA Singapore | 15-min Wet-Bulb Globe Temperature (WBGT) & air temperature (APAC cooling benchmark) |
| [`jp-tepco-grid`](https://huggingface.co/datasets/WadeHo/jp-tepco-grid) | TEPCO Japan | Regional power grid actual demand, forecast, usage rate, and supply capacity |
| [`uk-grid-carbon`](https://huggingface.co/datasets/WadeHo/uk-grid-carbon) | National Grid ESO | Great Britain grid carbon intensity (gCO₂/kWh) and generation fuel mix (%) |
| [`global-cloud-incidents`](https://huggingface.co/datasets/WadeHo/global-cloud-incidents) | GCP, Cloudflare, GitHub, Azure, AWS | Unified multi-cloud & edge outage incident log |
| [`noaa-space-weather`](https://huggingface.co/datasets/WadeHo/noaa-space-weather) | NOAA SWPC | Planetary geomagnetic Kp-index and 1-min solar wind plasma metrics |
| [`tw-taipower-generation`](https://huggingface.co/datasets/WadeHo/tw-taipower-generation) | Taipower *(Soft-fail)* | Unit-level power generation and installed capacity |

---

## Engineering Highlights

### Psychrometrics & Data Center Free-Cooling (`hk-microclimate`)
Beyond raw API ingestion, `hk-microclimate` computes engineering thermodynamics metrics at 101.325 kPa sea-level pressure for every station snapshot:
- **Dew Point (`dew_point_c`)**: Magnus-Tetens formula
- **Wet-Bulb Temperature (`wet_bulb_c`)**: Stull (2011) empirical equation
- **Humidity Ratio (`humidity_ratio_g_kg`)** & **Specific Enthalpy (`enthalpy_kj_kg`)**: Tetens saturation vapor pressure
- **ASHRAE TC 9.9 A1 Flag (`ashrae_a1_recommended`)**: Evaluates whether ambient air falls within the recommended data center envelope (`18.0–27.0 °C` dry-bulb, `5.5–15.0 °C` dew point, `<= 60%` RH) to quantify economizer / free-cooling potential across Hong Kong.

### Data Quality Gates & Read-Only Watchdog
`watchdog.py` audits all 5 category logs and Hugging Face monthly Parquet files every 2 hours:
1. **Hard Errors (`RUN_ERROR`)**: Flags failed runs and escalates consecutive failures to `CRITICAL`.
2. **Staleness (`STALE_DATA`)**: Alerts if hourly feeds exceed `12h` or daily feeds exceed `36h` without an `OK` run (tuned for GitHub Actions free-tier cron jitter).
3. **Zero-Row Guard (`ZERO_ROWS`)**: Catches unexpected empty fetches on non-event feeds while allowing legitimate `EMPTY_OK` on event feeds.
4. **Overwrite Guard (`ROW_REGRESSION`)**: Flags same-month `total_hf_rows` drops to detect destructive overwrites.
5. **Remote Artifact Check**: Verifies `data/YYYY-MM.parquet` exists on Hugging Face with non-zero byte size.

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

## Local Usage & Self-Tests

```bash
pip install -r requirements.txt

# Run offline unit/formula/schema self-tests (no network or HF token required)
python run_cat1_hk_weather_env.py --self-test
python run_cat2_hk_transport_border.py --self-test
python run_cat3_hk_public_civic.py --self-test
python run_cat4_hk_daily_macro.py --self-test
python run_cat5_global_grid_cloud.py --self-test
python watchdog.py --self-test

# Run a single feed against Hugging Face (requires HF_TOKEN)
HF_TOKEN=hf_xxx HF_USERNAME=WadeHo python run_cat1_hk_weather_env.py --feed hk-microclimate
```

---

## Notes & Attribution

- **Data Sources**:
  - *Official Government & Grid Open-Data Portals*: Hong Kong public datasets via [DATA.GOV.HK](https://data.gov.hk/en/terms-and-conditions) (HKO, EPD, TD, HA, ImmD, Consumer Council, GLD, AAHK, MTR), National Environment Agency (NEA Singapore), National Energy System Operator (NESO, formerly National Grid ESO), and NOAA Space Weather Prediction Center (SWPC).
  - *Public Utility & Operational Status Feeds*: Tokyo Electric Power Company (TEPCO) electricity demand disclosures and official public cloud status feeds.
- **Licensing & Attribution**:
  - Repository code is licensed separately from the ingested datasets. All intellectual property rights in the underlying data remain with the respective governments, agencies, and data providers, and datasets are archived "as-is" without implying any official endorsement.
  - **Hong Kong (DATA.GOV.HK)**: Reused in accordance with the [DATA.GOV.HK Terms and Conditions of Use](https://data.gov.hk/en/terms-and-conditions); intellectual property rights remain with the Government of the HKSAR and the respective providing organizations.
  - **Singapore (NEA)**: Contains information from NEA made available under the [Singapore Open Data Licence v1.0](https://www.nea.gov.sg/open-data-licence).
  - **United Kingdom (NESO / formerly National Grid ESO)**: Supported by NESO Open Data under the [NESO Open Data Licence v1.0](https://www.neso.energy/data-portal/neso-open-licence).
  - **United States (NOAA SWPC)**: Public domain data (CC0-1.0).
  - **TEPCO & Cloud Status Feeds**: Publicly disclosed operational metrics archived for research and monitoring reference only, subject to each provider's published terms.
- **Development Workflow**: System architecture, domain formulas, data contracts, and verification gates are designed and audited by the repository owner; Python ETL implementation is produced via spec-driven, AI-assisted development.
