import io
import os
import time
from huggingface_hub import HfApi

FENCE = "`" * 3
SOURCE_REPO_URL = "https://github.com/WadeHo/hk-open-data-pipelines"

# All 31 feeds in hk-open-data-pipelines (aligned with Cloudflare Worker 5-min UTC schedule)
# Schema per entry:
#   title, desc, freq, source, region, category, use_cases, tags
DATASETS = {
    # -------------------------------------------------------------------------
    # Cat 1 — HK Weather, Microclimate & Air Environment (:05 HKT / :05 UTC)
    # -------------------------------------------------------------------------
    "hk-microclimate": {
        "title": "Hong Kong Regional Microclimate & Data Center Cooling Load",
        "desc": "Hourly Hong Kong Observatory (HKO) regional temperature, relative humidity, and wind observations enriched with psychrometric metrics (dew point, wet-bulb temperature, specific enthalpy) and ASHRAE A1 data center free-cooling flags.",
        "freq": "Hourly (:05 HKT / :05 UTC)",
        "source": "Hong Kong Observatory (DATA.GOV.HK)",
        "region": "Hong Kong",
        "category": "Cat 1 — HK Weather, Microclimate & Air Environment",
        "use_cases": [
            "HVAC psychrometric modeling and ASHRAE TC 9.9 / Standard 90.4 data center economizer (free-cooling) feasibility studies in Hong Kong.",
            "Urban heat island and district-level microclimate time-series analysis across HKO regional stations.",
            "Energy demand, chiller load, and weather-normalized building cooling benchmarks.",
        ],
        "tags": ["hong-kong", "weather", "microclimate", "data-center", "ashrae", "psychrometrics", "open-data", "point-in-time", "parquet", "time-series"],
    },
    "hk-rainfall": {
        "title": "Hong Kong Regional Hourly Rainfall",
        "desc": "Hourly Hong Kong Observatory (HKO) district-level rainfall accumulation snapshots archived from the official rhrread open-data feed.",
        "freq": "Hourly (:05 HKT / :05 UTC)",
        "source": "Hong Kong Observatory (DATA.GOV.HK)",
        "region": "Hong Kong",
        "category": "Cat 1 — HK Weather, Microclimate & Air Environment",
        "use_cases": [
            "Historical storm intensity, rainstorm warning validation, and urban flood-risk modeling across Hong Kong districts.",
            "Cross-domain correlation between hourly precipitation and road traffic delays, MTR disruptions, or A&E hospital demand.",
        ],
        "tags": ["hong-kong", "rainfall", "precipitation", "weather", "flood-risk", "open-data", "point-in-time", "parquet", "time-series"],
    },
    "hk-visibility": {
        "title": "Hong Kong 10-Minute Regional Visibility",
        "desc": "Hourly snapshots of Hong Kong Observatory (HKO) 10-minute mean visibility readings across regional monitoring stations.",
        "freq": "Hourly (:05 HKT / :05 UTC)",
        "source": "Hong Kong Observatory (DATA.GOV.HK)",
        "region": "Hong Kong",
        "category": "Cat 1 — HK Weather, Microclimate & Air Environment",
        "use_cases": [
            "Aviation (HKIA), marine harbour navigation, and fog/haze frequency analysis in Hong Kong.",
            "Joint air-quality and meteorological visibility degradation studies paired with EPD PM2.5 / AQHI records.",
        ],
        "tags": ["hong-kong", "visibility", "weather", "aviation", "marine", "open-data", "point-in-time", "parquet", "time-series"],
    },
    "hk-solar-uv": {
        "title": "Hong Kong 1-Minute Regional Solar Radiation",
        "desc": "Hourly point-in-time snapshots of Hong Kong Observatory (HKO) global, direct, and diffuse solar radiation (W/m2) for solar heat gain and photovoltaic modeling.",
        "freq": "Hourly (:05 HKT / :05 UTC)",
        "source": "Hong Kong Observatory (DATA.GOV.HK)",
        "region": "Hong Kong",
        "category": "Cat 1 — HK Weather, Microclimate & Air Environment",
        "use_cases": [
            "Rooftop solar PV yield estimation and urban solar irradiance benchmarking in Hong Kong.",
            "Building envelope solar heat gain and peak cooling-load modeling alongside regional microclimate data.",
        ],
        "tags": ["hong-kong", "solar", "radiation", "weather", "energy", "open-data", "point-in-time", "parquet", "time-series"],
    },
    "hk-lightning": {
        "title": "Hong Kong Hourly Lightning Count",
        "desc": "Hourly Hong Kong Observatory (HKO) cloud-to-ground and cloud-to-cloud lightning strike counts by region.",
        "freq": "Hourly (:05 HKT / :05 UTC)",
        "source": "Hong Kong Observatory (DATA.GOV.HK)",
        "region": "Hong Kong",
        "category": "Cat 1 — HK Weather, Microclimate & Air Environment",
        "use_cases": [
            "Severe convective weather, thunderstorm climatology, and outdoor/aviation ramp-closure risk analysis.",
            "Power-grid and outdoor infrastructure resilience studies during Hong Kong summer monsoon seasons.",
        ],
        "tags": ["hong-kong", "lightning", "weather", "extreme-weather", "open-data", "point-in-time", "parquet", "time-series"],
    },
    "hk-tide": {
        "title": "Hong Kong Real-Time Tidal Height",
        "desc": "Hourly Hong Kong Observatory (HKO) tidal height observations across Quarry Bay, Tai O, Tai Po Kau, Waglan Island, and other coastal tide gauges.",
        "freq": "Hourly (:05 HKT / :05 UTC)",
        "source": "Hong Kong Observatory (DATA.GOV.HK)",
        "region": "Hong Kong",
        "category": "Cat 1 — HK Weather, Microclimate & Air Environment",
        "use_cases": [
            "Typhoon storm-surge tracking and low-lying coastal flood-risk assessment (e.g., Tai O, Lei Yue Mun).",
            "Long-term sea-level anomaly and harbour tidal-cycle time-series analysis.",
        ],
        "tags": ["hong-kong", "tide", "coastal", "flood-risk", "weather", "open-data", "point-in-time", "parquet", "time-series"],
    },
    "hk-pressure": {
        "title": "Hong Kong Regional Mean Sea Level Pressure",
        "desc": "Hourly Hong Kong Observatory (HKO) regional barometric pressure (hPa) for psychrometric enthalpy calculation and tropical cyclone pressure-drop tracking.",
        "freq": "Hourly (:05 HKT / :05 UTC)",
        "source": "Hong Kong Observatory (DATA.GOV.HK)",
        "region": "Hong Kong",
        "category": "Cat 1 — HK Weather, Microclimate & Air Environment",
        "use_cases": [
            "Tropical cyclone approach detection and pressure-gradient modeling across Hong Kong stations.",
            "Exact barometric correction for moist-air psychrometric enthalpy and HVAC engineering calculations.",
        ],
        "tags": ["hong-kong", "pressure", "weather", "psychrometrics", "open-data", "point-in-time", "parquet", "time-series"],
    },
    "hk-heat-index": {
        "title": "Hong Kong Heat Index (HKHI)",
        "desc": "Hourly ingestion of the official Hong Kong Observatory (HKO) 10-minute Hong Kong Heat Index for outdoor heat-stress and peak cooling analysis.",
        "freq": "Hourly (:05 HKT / :05 UTC)",
        "source": "Hong Kong Observatory (DATA.GOV.HK)",
        "region": "Hong Kong",
        "category": "Cat 1 — HK Weather, Microclimate & Air Environment",
        "use_cases": [
            "Occupational heat-stress compliance analysis for Hong Kong construction and outdoor workers.",
            "Cross-comparison with hospital A&E waiting times and summer electricity/cooling demand spikes.",
        ],
        "tags": ["hong-kong", "heat-index", "weather", "occupational-safety", "open-data", "point-in-time", "parquet", "time-series"],
    },
    "hk-aqhi": {
        "title": "Hong Kong Air Quality Health Index (AQHI)",
        "desc": "Hourly self-healing past-24h archive of Environmental Protection Department (EPD) Air Quality Health Index readings across Hong Kong general and roadside stations.",
        "freq": "Hourly (:05 HKT / :05 UTC)",
        "source": "Environmental Protection Department HK (DATA.GOV.HK)",
        "region": "Hong Kong",
        "category": "Cat 1 — HK Weather, Microclimate & Air Environment",
        "use_cases": [
            "Longitudinal roadside vs. ambient air-quality trend analysis across Hong Kong districts.",
            "Public health and emergency-room utilization modeling linked to high-AQHI episodes.",
        ],
        "tags": ["hong-kong", "air-quality", "environment", "aqhi", "open-data", "point-in-time", "parquet", "time-series"],
    },
    "hk-epd-pollutants": {
        "title": "Hong Kong Raw Air Pollutant Concentrations (SO2, NO2, O3, PM2.5, PM10)",
        "desc": "Hourly past-24h raw gaseous and particulate air pollutant concentrations across Hong Kong EPD monitoring stations, aligned with ASHRAE TC 9.9 data center corrosion guidelines.",
        "freq": "Hourly (:05 HKT / :05 UTC)",
        "source": "Environmental Protection Department HK (DATA.GOV.HK)",
        "region": "Hong Kong",
        "category": "Cat 1 — HK Weather, Microclimate & Air Environment",
        "use_cases": [
            "Data center airside economizer filtration and gaseous corrosion risk assessment (ASHRAE TC 9.9).",
            "Fine-grained urban NO2, O3, and PM2.5 forecasting and traffic-emission attribution.",
        ],
        "tags": ["hong-kong", "air-quality", "pollutants", "ashrae", "environment", "open-data", "point-in-time", "parquet", "time-series"],
    },
    "hk-weather-warnings": {
        "title": "Hong Kong Active Weather Warning Summary",
        "desc": "Hourly point-in-time snapshots of active Hong Kong Observatory (HKO) weather warnings (Tropical Cyclone Signals, Rainstorm Warnings, Very Hot Weather) stored as structured event flags.",
        "freq": "Hourly (:05 HKT / :05 UTC)",
        "source": "Hong Kong Observatory (DATA.GOV.HK)",
        "region": "Hong Kong",
        "category": "Cat 1 — HK Weather, Microclimate & Air Environment",
        "use_cases": [
            "Machine-readable event-flag joins for measuring typhoon/rainstorm impacts on Hong Kong transport, flights, and retail.",
            "Historical verification of warning issuance durations and seasonal extreme-weather frequency.",
        ],
        "tags": ["hong-kong", "weather-warnings", "typhoon", "rainstorm", "open-data", "point-in-time", "parquet", "time-series"],
    },

    # -------------------------------------------------------------------------
    # Cat 2 — HK Transport, Rail & Border (:20 HKT / :20 UTC)
    # -------------------------------------------------------------------------
    "hk-mtr-status": {
        "title": "Hong Kong MTR Real-Time Service & Delay Probe (10 Lines)",
        "desc": "Hourly MTR Next Train API probe across 10 Hong Kong railway lines capturing train arrival intervals, operational status, and delay flags.",
        "freq": "Hourly (:20 HKT / :20 UTC)",
        "source": "MTR Corporation (DATA.GOV.HK)",
        "region": "Hong Kong",
        "category": "Cat 2 — HK Transport, Rail & Border",
        "use_cases": [
            "Empirical reliability, headway consistency, and peak-hour delay analysis across 10 MTR lines.",
            "Multi-modal disruption studies comparing MTR service status against cross-harbour road congestion.",
        ],
        "tags": ["hong-kong", "transport", "rail", "mtr", "delays", "smart-city", "open-data", "point-in-time", "parquet", "time-series"],
    },
    "hk-journey-time": {
        "title": "Hong Kong Cross-Harbour Tunnel & Major Road Journey Time",
        "desc": "Hourly Transport Department 2nd-generation journey time indicators across Hong Kong cross-harbour tunnels (CHT, EHC, WHC) and major trunk corridors.",
        "freq": "Hourly (:20 HKT / :20 UTC)",
        "source": "Transport Department HK (DATA.GOV.HK)",
        "region": "Hong Kong",
        "category": "Cat 2 — HK Transport, Rail & Border",
        "use_cases": [
            "Time-varying toll and rush-hour congestion evaluation across Hong Kong's three cross-harbour tunnels.",
            "Commute travel-time forecasting conditioned on weekday patterns, holidays, and HKO rainfall.",
        ],
        "tags": ["hong-kong", "transport", "traffic", "tunnels", "open-data", "point-in-time", "parquet", "time-series"],
    },
    "hk-traffic-speed": {
        "title": "Hong Kong Strategic & Major Roads Traffic Speed (v2)",
        "desc": "Hourly Transport Department 2nd-generation average link speeds across Hong Kong strategic routes and major road segments.",
        "freq": "Hourly (:20 HKT / :20 UTC)",
        "source": "Transport Department HK (DATA.GOV.HK)",
        "region": "Hong Kong",
        "category": "Cat 2 — HK Transport, Rail & Border",
        "use_cases": [
            "Bottleneck detection and spatial-temporal traffic speed modeling across Hong Kong road networks.",
            "Evaluating weather and special-incident shock propagation on urban road speeds.",
        ],
        "tags": ["hong-kong", "traffic", "speed", "transport", "open-data", "point-in-time", "parquet", "time-series"],
    },
    "hk-traffic-news": {
        "title": "Hong Kong Special Traffic News (v2)",
        "desc": "Hourly archive of Transport Department 2nd-generation real-time special traffic news, road accidents, and lane-closure notices.",
        "freq": "Hourly (:20 HKT / :20 UTC)",
        "source": "Transport Department HK (DATA.GOV.HK)",
        "region": "Hong Kong",
        "category": "Cat 2 — HK Transport, Rail & Border",
        "use_cases": [
            "NLP classification and geospatial hotspot mapping of recurring Hong Kong traffic incidents.",
            "Event-study alignment linking road closures to tunnel journey-time and speed spikes.",
        ],
        "tags": ["hong-kong", "traffic", "incidents", "transport", "open-data", "point-in-time", "parquet", "time-series"],
    },
    "hk-carpark-vacancy": {
        "title": "Hong Kong Real-Time Carpark & EV Vacancy",
        "desc": "Hourly Transport Department private-car and electric-vehicle (EV) parking vacancy snapshots across participating Hong Kong carparks.",
        "freq": "Hourly (:20 HKT / :20 UTC)",
        "source": "Transport Department HK (DATA.GOV.HK)",
        "region": "Hong Kong",
        "category": "Cat 2 — HK Transport, Rail & Border",
        "use_cases": [
            "Commercial district footfall proxy, weekend retail parking saturation, and EV charger utilization analysis.",
            "Smart-city parking availability forecasting by district and time-of-day.",
        ],
        "tags": ["hong-kong", "transport", "parking", "ev", "smart-city", "open-data", "point-in-time", "parquet", "time-series"],
    },
    "hk-border-waiting": {
        "title": "Hong Kong Land Boundary Control Points Waiting Time",
        "desc": "Hourly Hong Kong Immigration Department waiting-time status for Hong Kong residents and visitors across land boundary control points.",
        "freq": "Hourly (:20 HKT / :20 UTC)",
        "source": "Immigration Department HK (DATA.GOV.HK)",
        "region": "Hong Kong",
        "category": "Cat 2 — HK Transport, Rail & Border",
        "use_cases": [
            "Cross-border Hong Kong–Shenzhen weekend and public-holiday congestion forecasting.",
            "High-frequency tracking of northbound resident travel pulses paired with daily passenger totals.",
        ],
        "tags": ["hong-kong", "border", "immigration", "transport", "open-data", "point-in-time", "parquet", "time-series"],
    },

    # -------------------------------------------------------------------------
    # Cat 3 — HK Public Healthcare & Civic Utilities (:30 HKT / :30 UTC)
    # -------------------------------------------------------------------------
    "hk-ae-waiting": {
        "title": "Hong Kong Public Hospital A&E Waiting Time",
        "desc": "Hourly Hospital Authority A&E v2 waiting-time distributions (triage categories T1–T5, p50 and p95) across all 18 Hong Kong public hospitals.",
        "freq": "Hourly (:30 HKT / :30 UTC)",
        "source": "Hospital Authority Hong Kong (DATA.GOV.HK)",
        "region": "Hong Kong",
        "category": "Cat 3 — HK Public Healthcare & Civic Utilities",
        "use_cases": [
            "Short-horizon (2–4 hour) emergency-department waiting-time forecasting conditioned on weather, AQHI, and calendar effects.",
            "Hospital-by-hospital capacity benchmarking and seasonal flu/cold-surge stress analysis.",
        ],
        "tags": ["hong-kong", "healthcare", "hospital", "emergency", "open-data", "point-in-time", "parquet", "time-series"],
    },
    "hk-water-suspension": {
        "title": "Hong Kong Temporary Water Suspension Notices",
        "desc": "Hourly Water Supplies Department (WSD) temporary fresh and salt water supply suspension notices across Hong Kong's 18 districts.",
        "freq": "Hourly (:30 HKT / :30 UTC, best-effort)",
        "source": "Water Supplies Department HK (DATA.GOV.HK)",
        "region": "Hong Kong",
        "category": "Cat 3 — HK Public Healthcare & Civic Utilities",
        "use_cases": [
            "Municipal water-main outage frequency, planned vs. emergency suspension ratios, and district infrastructure reliability tracking.",
            "Facility management and urban resilience historical event logs.",
        ],
        "tags": ["hong-kong", "water", "utilities", "infrastructure", "open-data", "point-in-time", "parquet", "time-series"],
    },

    # -------------------------------------------------------------------------
    # Cat 4 — HK Daily Macro, Prices, Aviation & Forecast (09:15 HKT / 01:15 UTC)
    # -------------------------------------------------------------------------
    "hk-weather-forecast": {
        "title": "Hong Kong Observatory 9-Day Weather Forecast Snapshots",
        "desc": "Daily point-in-time archive of official Hong Kong Observatory (HKO) 9-day weather forecasts (temperature range, humidity, wind, rain probability) for forecast-revision and accuracy verification.",
        "freq": "Daily (09:15 HKT / 01:15 UTC)",
        "source": "Hong Kong Observatory (DATA.GOV.HK)",
        "region": "Hong Kong",
        "category": "Cat 4 — HK Daily Macro, Prices, Aviation & Forecast",
        "use_cases": [
            "Forecast-skill and lead-time error evaluation by comparing archived HKO 9-day predictions against realized microclimate observations.",
            "Point-in-time weather-revision modeling without lookahead bias.",
        ],
        "tags": ["hong-kong", "weather", "forecast", "point-in-time", "open-data", "parquet", "time-series"],
    },
    "hk-passenger-traffic": {
        "title": "Hong Kong Daily Passenger Traffic by Control Point",
        "desc": "Daily Hong Kong Immigration Department arrival and departure counts broken down by control point and residency (Hong Kong residents, Mainland visitors, other visitors).",
        "freq": "Daily (09:15 HKT / 01:15 UTC)",
        "source": "Immigration Department HK (DATA.GOV.HK)",
        "region": "Hong Kong",
        "category": "Cat 4 — HK Daily Macro, Prices, Aviation & Forecast",
        "use_cases": [
            "High-frequency tracking of Hong Kong inbound tourism recovery and resident northbound outbound travel trends.",
            "Macro consumption and retail/hospitality demand proxy analysis.",
        ],
        "tags": ["hong-kong", "immigration", "tourism", "border", "macro", "open-data", "point-in-time", "parquet", "time-series"],
    },
    "hk-oil-prices": {
        "title": "Hong Kong Consumer Council Auto-Fuel & Oil Price Watch",
        "desc": "Daily retail petrol and diesel pump prices and promotional discounts across major fuel brands in Hong Kong.",
        "freq": "Daily (09:15 HKT / 01:15 UTC)",
        "source": "Consumer Council HK (DATA.GOV.HK)",
        "region": "Hong Kong",
        "category": "Cat 4 — HK Daily Macro, Prices, Aviation & Forecast",
        "use_cases": [
            "Pass-through speed analysis comparing global crude oil benchmarks against Hong Kong retail pump prices.",
            "Consumer energy-cost inflation and brand-level price dispersion tracking.",
        ],
        "tags": ["hong-kong", "fuel", "oil-prices", "energy", "inflation", "consumer", "open-data", "point-in-time", "parquet", "time-series"],
    },
    "hk-airport-flights": {
        "title": "Hong Kong International Airport Daily Flight Operations",
        "desc": "Daily archive of previous-day passenger departure and arrival flight operations, destinations, and cancellation/delay status at Hong Kong International Airport (HKG).",
        "freq": "Daily (09:15 HKT / 01:15 UTC)",
        "source": "Airport Authority Hong Kong (DATA.GOV.HK)",
        "region": "Hong Kong",
        "category": "Cat 4 — HK Daily Macro, Prices, Aviation & Forecast",
        "use_cases": [
            "Aviation capacity recovery, route-level frequency tracking, and typhoon flight-cancellation impact studies at HKIA.",
            "Cross-validation with daily airport passenger arrivals and meteorological visibility/warnings.",
        ],
        "tags": ["hong-kong", "aviation", "flights", "airport", "hkia", "open-data", "point-in-time", "parquet", "time-series"],
    },
    "hk-supermarket-prices": {
        "title": "Hong Kong Consumer Council Online Price Watch",
        "desc": "Daily supermarket product prices and promotional offers across major Hong Kong retail chains.",
        "freq": "Daily (09:15 HKT / 01:15 UTC)",
        "source": "Consumer Council HK (DATA.GOV.HK)",
        "region": "Hong Kong",
        "category": "Cat 4 — HK Daily Macro, Prices, Aviation & Forecast",
        "use_cases": [
            "High-frequency grocery CPI nowcasting and SKU-level food inflation tracking in Hong Kong.",
            "Retail chain pricing dispersion and promotional-cycle analytics.",
        ],
        "tags": ["hong-kong", "retail", "prices", "inflation", "consumer", "open-data", "point-in-time", "parquet", "time-series"],
    },
    "hk-gld-tenders": {
        "title": "Hong Kong Government Logistics Department Open Tenders",
        "desc": "Daily point-in-time snapshots of open public procurement tenders issued via the HKSAR Government Logistics Department e-Tender Box (ETB).",
        "freq": "Daily (09:15 HKT / 01:15 UTC)",
        "source": "Government Logistics Department HK (DATA.GOV.HK)",
        "region": "Hong Kong",
        "category": "Cat 4 — HK Daily Macro, Prices, Aviation & Forecast",
        "use_cases": [
            "Public-sector procurement demand tracking across IT, healthcare, engineering, and facility contracts in Hong Kong.",
            "Historical tender volume and closing-window analytics.",
        ],
        "tags": ["hong-kong", "government", "tenders", "procurement", "open-data", "point-in-time", "parquet", "time-series"],
    },

    # -------------------------------------------------------------------------
    # Cat 5 — Global Power Grids, Cloud Outages & Space Weather (:45 HKT / :45 UTC)
    # -------------------------------------------------------------------------
    "sg-nea-wbgt": {
        "title": "Singapore NEA Real-Time WBGT & Air Temperature",
        "desc": "Hourly Singapore National Environment Agency (NEA) 15-minute Wet Bulb Globe Temperature (WBGT) and air temperature readings for APAC tropical data center cooling benchmarks.",
        "freq": "Hourly (:45 HKT / :45 UTC)",
        "source": "NEA Singapore (data.gov.sg)",
        "region": "Singapore",
        "category": "Cat 5 — Global Power Grids, Cloud Outages & Space Weather",
        "use_cases": [
            "Cross-hub APAC tropical cooling benchmark comparing Singapore WBGT against Hong Kong psychrometric enthalpy.",
            "Outdoor heat-stress monitoring and tropical HVAC load modeling.",
        ],
        "tags": ["singapore", "weather", "wbgt", "data-center", "cooling", "open-data", "point-in-time", "parquet", "time-series"],
    },
    "jp-tepco-grid": {
        "title": "Japan TEPCO Regional Power Grid Demand",
        "desc": "Hourly Tokyo Electric Power Company (TEPCO) actual electricity demand, forecast demand, and reserve supply capacity.",
        "freq": "Hourly (:45 HKT / :45 UTC)",
        "source": "TEPCO Power Grid",
        "region": "Japan (Tokyo / Kanto)",
        "category": "Cat 5 — Global Power Grids, Cloud Outages & Space Weather",
        "use_cases": [
            "Electricity load-forecasting accuracy, reserve-margin tightness, and seasonal peak-demand studies in the Kanto region.",
            "Cross-regional APAC grid stress benchmarking.",
        ],
        "tags": ["japan", "tokyo", "energy", "power-grid", "electricity", "open-data", "point-in-time", "parquet", "time-series"],
    },
    "uk-grid-carbon": {
        "title": "UK National Grid Carbon Intensity & Generation Mix",
        "desc": "Hourly UK National Grid ESO carbon intensity (gCO2/kWh) and fuel-type electricity generation mix (wind, solar, gas, nuclear, interconnectors).",
        "freq": "Hourly (:45 HKT / :45 UTC)",
        "source": "National Grid ESO Carbon Intensity API",
        "region": "United Kingdom",
        "category": "Cat 5 — Global Power Grids, Cloud Outages & Space Weather",
        "use_cases": [
            "Carbon-aware computing workload scheduling and renewable intermittency time-series forecasting.",
            "Electricity generation mix and grid decarbonization analytics.",
        ],
        "tags": ["uk", "energy", "power-grid", "carbon-intensity", "renewables", "open-data", "point-in-time", "parquet", "time-series"],
    },
    "global-cloud-incidents": {
        "title": "Global Cloud & Edge Outage Incident Log (GCP, Cloudflare, GitHub, Azure, AWS)",
        "desc": "Hourly structured incident history aggregated from Google Cloud, Cloudflare, GitHub, Microsoft Azure, and AWS official status feeds.",
        "freq": "Hourly (:45 HKT / :45 UTC)",
        "source": "GCP, Cloudflare, GitHub, Azure & AWS Official Status Feeds",
        "region": "Global",
        "category": "Cat 5 — Global Power Grids, Cloud Outages & Space Weather",
        "use_cases": [
            "Multi-cloud SRE reliability benchmarking, MTTR distribution analysis, and cross-provider outage correlation.",
            "Enterprise cloud-resilience risk reporting using standardized Parquet incident histories.",
        ],
        "tags": ["cloud", "sre", "incidents", "outages", "gcp", "cloudflare", "github", "azure", "aws", "open-data", "point-in-time", "parquet", "time-series"],
    },
    "noaa-space-weather": {
        "title": "NOAA SWPC Space Weather (Kp-Index & Solar Wind)",
        "desc": "Hourly NOAA Space Weather Prediction Center (SWPC) planetary K-index (geomagnetic storm intensity) and real-time solar wind plasma telemetry.",
        "freq": "Hourly (:45 HKT / :45 UTC)",
        "source": "NOAA Space Weather Prediction Center",
        "region": "Global",
        "category": "Cat 5 — Global Power Grids, Cloud Outages & Space Weather",
        "use_cases": [
            "Geomagnetic storm (G1–G5) event tagging for power-grid, satellite, GNSS, and HF-communications reliability studies.",
            "Solar-wind velocity and IMF Bz time-series forecasting.",
        ],
        "tags": ["space-weather", "noaa", "geomagnetic", "solar-wind", "infrastructure", "open-data", "point-in-time", "parquet", "time-series"],
    },
    "tw-taipower-generation": {
        "title": "Taiwan Taipower Unit-Level Power Generation",
        "desc": "Hourly unit-level power generation output and installed capacity across Taiwan Power Company (Taipower) power plants.",
        "freq": "Hourly (:45 HKT / :45 UTC, best-effort)",
        "source": "Taiwan Power Company Open Data",
        "region": "Taiwan",
        "category": "Cat 5 — Global Power Grids, Cloud Outages & Space Weather",
        "use_cases": [
            "Unit-level thermal, nuclear, hydro, and renewable dispatch modeling across Taiwan's power grid.",
            "APAC semiconductor/industrial hub electricity supply-margin analysis.",
        ],
        "tags": ["taiwan", "energy", "power-grid", "electricity", "open-data", "point-in-time", "parquet", "time-series"],
    },
}


def get_related_slugs(slug: str, category: str, limit: int = 4) -> list[str]:
    return [s for s, m in DATASETS.items() if m["category"] == category and s != slug][:limit]


def build_card(user: str, slug: str, meta: dict) -> str:
    repo_id = f"{user}/{slug}"
    title = meta["title"]
    desc = meta["desc"]
    freq = meta["freq"]
    source = meta["source"]
    region = meta["region"]
    category = meta["category"]
    use_cases = meta["use_cases"]
    tags = meta["tags"]
    related = get_related_slugs(slug, category)

    languages = ["en", "zh"] if region == "Hong Kong" else ["en"]

    lines = [
        "---",
        "license: cc-by-4.0",
        f"pretty_name: {title}",
        "language:",
    ]
    lines.extend(f"- {lang}" for lang in languages)
    lines.extend([
        "task_categories:",
        "- time-series-forecasting",
        "- tabular-regression",
        "tags:",
    ])
    lines.extend(f"- {t}" for t in tags)
    lines.extend([
        "---",
        "",
        f"# {title}",
        "",
        (
            f"**{title}** (`{repo_id}`) is an automated, point-in-time (PIT) open dataset "
            f"covering **{region}**, sourced directly from **{source}** and updated **{freq}**. "
            f"{desc} Because official live endpoints typically overwrite or expire recent snapshots, "
            "this archive preserves clean, deduplicated monthly Apache Parquet files (`data/YYYY-MM.parquet`) "
            "for reproducible historical analytics, machine learning, and engineering research."
        ),
        "",
        "## Dataset Specification",
        "",
        "| Field | Value |",
        "| :--- | :--- |",
        f"| **Dataset ID** | `{repo_id}` |",
        f"| **Collection Category** | {category} |",
        f"| **Geographic Scope** | {region} |",
        f"| **Official Upstream Source** | {source} |",
        f"| **Update Cadence** | {freq} |",
        "| **File Format & Layout** | Monthly partitioned Apache Parquet (`data/YYYY-MM.parquet`, ZSTD/Snappy) |",
        "| **Pipeline & QA** | Automated Cloudflare Workers + GitHub Actions ETL with atomic PK deduplication and 2-hourly read-only Watchdog audits |",
        "| **License** | CC-BY-4.0 (attribution to official upstream source required) |",
        f"| **Pipeline Source Code** | [{user}/hk-open-data-pipelines]({SOURCE_REPO_URL}) |",
        "",
        "## Key Research & Engineering Use Cases",
        "",
    ])
    lines.extend(f"- {uc}" for uc in use_cases)
    lines.extend([
        "",
        "## Quick Start",
        "",
        "### DuckDB (Zero-Download Wildcard Query)",
        f"{FENCE}sql",
        f"SELECT * FROM read_parquet('hf://datasets/{repo_id}/data/*.parquet') LIMIT 10;",
        FENCE,
        "",
        "### Python (Pandas)",
        f"{FENCE}python",
        "import pandas as pd",
        "",
        f'df = pd.read_parquet("hf://datasets/{repo_id}/data/2026-12.parquet")',
        "print(df.info())",
        "print(df.head())",
        FENCE,
        "",
        "## Frequently Asked Questions (FAQ)",
        "",
        f"**Where can I download historical {title} data in Parquet format?**  ",
        f"All monthly historical partitions are publicly hosted on Hugging Face at `https://huggingface.co/datasets/{repo_id}` under `data/YYYY-MM.parquet` and can be queried directly via DuckDB or Pandas without manual downloads.",
        "",
        "**How is data freshness and integrity ensured?**  ",
        f"The collection pipeline runs on a fixed schedule ({freq}) via Cloudflare Workers and GitHub Actions using pull-merge-deduplicate atomic writes, monitored every 2 hours by an independent read-only Watchdog checking partition freshness and non-regression row counts.",
        "",
        "**How do I query multiple months at once?**  ",
        f"Use DuckDB's glob syntax `read_parquet('hf://datasets/{repo_id}/data/*.parquet')` to scan across all monthly Parquet files seamlessly.",
        "",
        "## Related Open-Data Datasets in This Collection",
        "",
    ])
    for rel in related:
        rel_title = DATASETS[rel]["title"]
        lines.append(f"- [{rel_title}](https://huggingface.co/datasets/{user}/{rel})")
    lines.extend([
        f"- Full 31-Feed ETL Monorepo & Schema Docs: [{user}/hk-open-data-pipelines]({SOURCE_REPO_URL})",
        "",
        "## Citation",
        "",
        f"{FENCE}bibtex",
        f"@dataset{{{slug.replace('-', '_')},",
        "  author       = {Wade Ho},",
        f"  title        = {{{title}}},",
        "  year         = {2026},",
        "  publisher    = {Hugging Face},",
        f"  url          = {{https://huggingface.co/datasets/{repo_id}}},",
        f"  note         = {{Automated point-in-time archive sourced from {source}}}",
        "}",
        FENCE,
        "",
    ])
    return "\n".join(lines)


def main() -> None:
    user = os.environ["HF_USERNAME"].strip()
    api = HfApi(token=os.environ["HF_TOKEN"])
    ok_cnt = 0
    skip_cnt = 0

    for slug, meta in DATASETS.items():
        repo_id = f"{user}/{slug}"
        content = build_card(user, slug, meta).encode("utf-8")
        try:
            api.upload_file(
                path_or_fileobj=io.BytesIO(content),
                path_in_repo="README.md",
                repo_id=repo_id,
                repo_type="dataset",
                commit_message="docs: upgrade Hugging Face Dataset Card with GEO metadata, FAQ & citation",
            )
            ok_cnt += 1
            print(f"[Card OK] {repo_id}")
        except Exception as e:
            skip_cnt += 1
            print(f"[Card SKIP] {repo_id}: {e}")
        time.sleep(0.5)

    print(f"Done: {ok_cnt}/{len(DATASETS)} updated, {skip_cnt} skipped.")


if __name__ == "__main__":
    main()
