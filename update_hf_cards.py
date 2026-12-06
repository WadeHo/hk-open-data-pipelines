import io
import os
from huggingface_hub import HfApi

FENCE = "`" * 3

DATASETS = {
    "hk-microclimate": ("Hong Kong Regional Microclimate & Data Center Cooling Load", "Hourly HKO temperature, humidity, wind, psychrometric metrics (dew point, wet-bulb, enthalpy) and ASHRAE A1 free-cooling flags.", "Hourly (:15 HKT)", "Hong Kong Observatory (DATA.GOV.HK)", ["hong-kong", "weather", "microclimate", "data-center", "ashrae", "psychrometrics", "parquet", "time-series"]),
    "hk-ae-waiting": ("Hong Kong Public Hospital A&E Waiting Time", "Hourly Hospital Authority A&E v2 waiting times across 18 public hospitals (T1-T5 p50/p95).", "Hourly (:15 HKT)", "Hospital Authority Hong Kong (DATA.GOV.HK)", ["hong-kong", "healthcare", "hospital", "emergency", "parquet", "time-series"]),
    "hk-carpark-vacancy": ("Hong Kong Real-Time Carpark & EV Vacancy", "Hourly Transport Department private car and EV parking vacancy across Hong Kong carparks.", "Hourly (:15 HKT)", "Transport Department HK (DATA.GOV.HK)", ["hong-kong", "transport", "parking", "ev", "smart-city", "parquet", "time-series"]),
    "hk-journey-time": ("Hong Kong Cross-Harbour Tunnel & Major Road Journey Time", "Hourly Transport Department 2nd-gen journey time indicators across major tunnels and trunk roads.", "Hourly (:15 HKT)", "Transport Department HK (DATA.GOV.HK)", ["hong-kong", "transport", "traffic", "tunnels", "parquet", "time-series"]),
    "hk-aqhi": ("Hong Kong Air Quality Health Index (AQHI)", "Hourly self-healing past-24h EPD Air Quality Health Index across general and roadside monitoring stations.", "Hourly (:15 HKT)", "Environmental Protection Department HK (DATA.GOV.HK)", ["hong-kong", "air-quality", "environment", "aqhi", "parquet", "time-series"]),
    "hk-solar-uv": ("Hong Kong 1-Minute Regional Solar Radiation", "Hourly snapshots of HKO global, direct, and diffuse solar radiation (W/m2) for solar heat gain and PV modeling.", "Hourly (:40 HKT)", "Hong Kong Observatory (DATA.GOV.HK)", ["hong-kong", "solar", "radiation", "weather", "energy", "parquet", "time-series"]),
    "hk-lightning": ("Hong Kong Hourly Lightning Count", "Hourly HKO cloud-to-ground and cloud-to-cloud lightning counts by region.", "Hourly (:40 HKT)", "Hong Kong Observatory (DATA.GOV.HK)", ["hong-kong", "lightning", "weather", "extreme-weather", "parquet", "time-series"]),
    "hk-tide": ("Hong Kong Real-Time Tidal Height", "Hourly HKO tidal height readings across Quarry Bay, Tai O, Tai Po Kau, Waglan Island and coastal stations.", "Hourly (:40 HKT)", "Hong Kong Observatory (DATA.GOV.HK)", ["hong-kong", "tide", "coastal", "flood-risk", "weather", "parquet", "time-series"]),
    "hk-water-suspension": ("Hong Kong Temporary Water Suspension Notices", "WSD temporary fresh/salt water supply suspension notices across 18 Hong Kong districts.", "Hourly (:40 HKT, best-effort)", "Water Supplies Department HK (DATA.GOV.HK)", ["hong-kong", "water", "utilities", "infrastructure", "parquet", "time-series"]),
    "hk-pressure": ("Hong Kong Regional Mean Sea Level Pressure", "Hourly HKO regional barometric pressure (hPa) for psychrometric enthalpy and typhoon pressure drop tracking.", "Hourly (:40 HKT)", "Hong Kong Observatory (DATA.GOV.HK)", ["hong-kong", "pressure", "weather", "psychrometrics", "parquet", "time-series"]),
    "hk-heat-index": ("Hong Kong Heat Index (HKHI)", "Hourly ingestion of HKO 10-minute Hong Kong Heat Index for outdoor heat stress and cooling peak analysis.", "Hourly (:40 HKT)", "Hong Kong Observatory (DATA.GOV.HK)", ["hong-kong", "heat-index", "weather", "occupational-safety", "parquet", "time-series"]),
    "hk-epd-pollutants": ("Hong Kong Raw Air Pollutant Concentrations (SO2, NO2, O3, PM2.5, PM10)", "Hourly past-24h raw pollutant concentrations across HK monitoring stations (aligned with ASHRAE TC 9.9 corrosion risk).", "Hourly (:40 HKT)", "Environmental Protection Department HK (DATA.GOV.HK)", ["hong-kong", "air-quality", "pollutants", "ashrae", "environment", "parquet", "time-series"]),
    "hk-weather-warnings": ("Hong Kong Active Weather Warning Summary", "Hourly snapshots of active HKO weather warnings (Typhoon Signals, Rainstorms, Very Hot Weather) as event flags.", "Hourly (:40 HKT)", "Hong Kong Observatory (DATA.GOV.HK)", ["hong-kong", "weather-warnings", "typhoon", "rainstorm", "parquet", "time-series"]),
    "hk-border-waiting": ("Hong Kong Land Boundary Control Points Waiting Time", "Hourly Immigration Department waiting time status for Hong Kong residents and visitors across land control points.", "Hourly (:45 HKT)", "Immigration Department HK (DATA.GOV.HK)", ["hong-kong", "border", "immigration", "transport", "parquet", "time-series"]),
    "hk-traffic-speed": ("Hong Kong Strategic & Major Roads Traffic Speed (v2)", "Hourly Transport Department 2nd-gen average traffic speeds across Hong Kong road network segments.", "Hourly (:45 HKT)", "Transport Department HK (DATA.GOV.HK)", ["hong-kong", "traffic", "speed", "transport", "parquet", "time-series"]),
    "hk-traffic-news": ("Hong Kong Special Traffic News (v2)", "Hourly Transport Department 2nd-gen real-time traffic incident and road closure notices.", "Hourly (:45 HKT)", "Transport Department HK (DATA.GOV.HK)", ["hong-kong", "traffic", "incidents", "transport", "parquet", "time-series"]),
    "hk-airport-flights": ("Hong Kong International Airport Daily Flight Operations", "Daily archive of previous-day passenger departure and arrival flight status at HKIA (HKG).", "Daily (09:15 HKT)", "Airport Authority Hong Kong (DATA.GOV.HK)", ["hong-kong", "aviation", "flights", "airport", "hkia", "parquet", "time-series"]),
    "hk-supermarket-prices": ("Hong Kong Consumer Council Online Price Watch", "Daily supermarket product prices and promotional offers across major Hong Kong retail chains.", "Daily (09:15 HKT)", "Consumer Council HK (DATA.GOV.HK)", ["hong-kong", "retail", "prices", "inflation", "consumer", "parquet", "time-series"]),
    "hk-gld-tenders": ("Hong Kong Government Logistics Department Open Tenders", "Daily snapshot of open public tenders issued via the HKSAR GLD e-Tender Box (ETB).", "Daily (09:15 HKT)", "Government Logistics Department HK (DATA.GOV.HK)", ["hong-kong", "government", "tenders", "procurement", "parquet", "time-series"]),
    "sg-nea-wbgt": ("Singapore NEA Real-Time WBGT & Air Temperature", "Hourly Singapore NEA 15-min Wet Bulb Globe Temperature (WBGT) and air temperature for APAC data center cooling benchmarks.", "Hourly (:50 HKT)", "NEA Singapore (data.gov.sg)", ["singapore", "weather", "wbgt", "data-center", "cooling", "parquet", "time-series"]),
    "tw-taipower-generation": ("Taiwan Taipower Unit-Level Power Generation", "Hourly unit-level power generation and installed capacity across Taiwan power plants.", "Hourly (:50 HKT, best-effort)", "Taiwan Power Company Open Data", ["taiwan", "energy", "power-grid", "electricity", "parquet", "time-series"]),
    "jp-tepco-grid": ("Japan TEPCO Regional Power Grid Demand", "Hourly Tokyo Electric Power Company (TEPCO) actual demand, forecast, and supply capacity.", "Hourly (:50 HKT)", "TEPCO Power Grid", ["japan", "tokyo", "energy", "power-grid", "electricity", "parquet", "time-series"]),
    "global-cloud-incidents": ("Global Cloud & Edge Outage Incident Log (GCP & Cloudflare)", "Hourly structured incident history aggregated from Google Cloud and Cloudflare official status feeds.", "Hourly (:50 HKT)", "Google Cloud Status & Cloudflare Status", ["cloud", "sre", "incidents", "outages", "gcp", "cloudflare", "parquet", "time-series"]),
    "noaa-space-weather": ("NOAA SWPC Space Weather (Kp-Index & Solar Wind)", "Hourly NOAA SWPC planetary K-index and 1-minute real-time solar wind plasma metrics.", "Hourly (:50 HKT)", "NOAA Space Weather Prediction Center", ["space-weather", "noaa", "geomagnetic", "solar-wind", "infrastructure", "parquet", "time-series"]),
}


def build_card(repo_id: str, title: str, desc: str, freq: str, source: str, tags: list[str]) -> str:
    lines = [
        "---",
        "license: cc-by-4.0",
        f"pretty_name: {title}",
        "tags:",
    ]
    lines.extend(f"- {t}" for t in tags)
    lines.extend([
        "---",
        "",
        f"# {title}",
        "",
        desc,
        "",
        "## Dataset Details",
        f"- **Update Frequency**: {freq}",
        "- **Storage Format**: Monthly partitioned Apache Parquet (`data/YYYY-MM.parquet`)",
        f"- **Upstream Source**: {source}",
        "- **Pipeline**: Automated zero-cost GitHub Actions ETL with atomic deduplication.",
        "",
        "## Quick Start (Pandas)",
        f"{FENCE}python",
        "import pandas as pd",
        "",
        f'df = pd.read_parquet("hf://datasets/{repo_id}/data/2026-12.parquet")',
        "print(df.head())",
        FENCE,
        "",
    ])
    return "\n".join(lines)


def main() -> None:
    user = os.environ["HF_USERNAME"].strip()
    api = HfApi(token=os.environ["HF_TOKEN"])
    for slug, (title, desc, freq, source, tags) in DATASETS.items():
        repo_id = f"{user}/{slug}"
        content = build_card(repo_id, title, desc, freq, source, tags).encode("utf-8")
        try:
            api.upload_file(
                path_or_fileobj=io.BytesIO(content),
                path_in_repo="README.md",
                repo_id=repo_id,
                repo_type="dataset",
                commit_message="docs: add Hugging Face Dataset Card & tags",
            )
            print(f"[Card OK] {repo_id}")
        except Exception as e:
            print(f"[Card SKIP] {repo_id}: {e}")


if __name__ == "__main__":
    main()
