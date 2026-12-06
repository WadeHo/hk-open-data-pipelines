"""Category 4 — Hong Kong Daily Macro, Prices, Aviation & Forecast (6 Daily Feeds).

Feeds:
  - hk-weather-forecast   (HKO 9-day weather forecast JSON) [NEW]
  - hk-passenger-traffic  (ImmD daily passenger traffic by control point CSV) [NEW]
  - hk-oil-prices         (Consumer Council Oil Price Watch auto-fuel CSV) [NEW]
  - hk-airport-flights    (HKIA previous-day passenger flights JSON)
  - hk-supermarket-prices (Consumer Council Online Price Watch JSON)
  - hk-gld-tenders        (GLD e-Tender Box open tenders XML)
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import sys
import traceback
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from hf_sync import sync_monthly_parquet_to_hf

HKT = timezone(timedelta(hours=8))
LOG_PATH = Path("quality_log_cat4_hk_daily_macro.csv")

HKO_FND_URL = "https://data.weather.gov.hk/weatherAPI/opendata/weather.php?dataType=fnd&lang=en"
IMMD_PASSENGER_URL = "https://www.immd.gov.hk/opendata/eng/transport/immigration_clearance/statistics_on_daily_passenger_traffic.csv"
OIL_PRICE_URL = "https://www.consumer.org.hk/pricewatch/oilwatch/opendata/oilprice_en.csv"
PRICEWATCH_URL = "https://online-price-watch.consumer.org.hk/opw/opendata/pricewatch.json"
GLD_TENDER_URL = "https://pcms2.gld.gov.hk/iportal/TenderNotice.xml"

ALL_FEEDS = [
    "hk-weather-forecast",
    "hk-passenger-traffic",
    "hk-oil-prices",
    "hk-airport-flights",
    "hk-supermarket-prices",
    "hk-gld-tenders",
]


def build_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(total=3, backoff_factor=1.5, status_forcelist=[429, 500, 502, 503, 504])
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers.update({"User-Agent": "hk-open-data-pipelines/2.0"})
    return session


def _strip_ns(tag: str) -> str:
    return tag.split("}", 1)[-1].strip()


def append_log(row: dict) -> None:
    file_exists = LOG_PATH.exists()
    fieldnames = ["run_utc", "feed", "rows_fetched", "total_hf_rows", "status", "note"]
    with LOG_PATH.open("a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if not file_exists:
            writer.writeheader()
        writer.writerow(row)


# --- hk-weather-forecast (NEW) ---
def parse_hko_forecast(payload: Dict[str, Any], snapshot_date: str) -> pd.DataFrame:
    update_time = str(payload.get("updateTime", ""))
    rows = []
    for item in payload.get("weatherForecast") or []:
        if not isinstance(item, dict):
            continue
        rows.append(
            {
                "snapshot_date": snapshot_date,
                "update_time": update_time,
                "forecast_date": str(item.get("forecastDate", "")),
                "week": str(item.get("week", "")),
                "max_temp_c": pd.to_numeric((item.get("forecastMaxtemp") or {}).get("value"), errors="coerce"),
                "min_temp_c": pd.to_numeric((item.get("forecastMintemp") or {}).get("value"), errors="coerce"),
                "max_rh_pct": pd.to_numeric((item.get("forecastMaxrh") or {}).get("value"), errors="coerce"),
                "min_rh_pct": pd.to_numeric((item.get("forecastMinrh") or {}).get("value"), errors="coerce"),
                "psr": str(item.get("PSR", "")),
                "forecast_weather": str(item.get("forecastWeather", "")),
                "forecast_wind": str(item.get("forecastWind", "")),
            }
        )
    return pd.DataFrame(rows)


def fetch_weather_forecast(session: requests.Session, today_hkt: str) -> pd.DataFrame:
    resp = session.get(HKO_FND_URL, timeout=(10, 25))
    resp.raise_for_status()
    return parse_hko_forecast(resp.json(), today_hkt)


# --- hk-passenger-traffic (NEW) ---
def parse_passenger_csv(csv_text: str, cutoff_date: datetime) -> pd.DataFrame:
    df = pd.read_csv(io.StringIO(csv_text))
    df.columns = [str(c).strip() for c in df.columns]
    if df.empty:
        return df
    date_col = next((c for c in df.columns if "date" in c.lower()), df.columns[0])
    parsed_dt = pd.to_datetime(df[date_col], dayfirst=True, format="mixed", errors="coerce")
    # Keep recent 35 days so monthly Parquet stays compact & self-healing
    mask = parsed_dt >= pd.Timestamp(cutoff_date.date())
    out = df.loc[mask].copy() if mask.any() else df.tail(500).copy()
    return out.reset_index(drop=True)


def fetch_passenger_traffic(session: requests.Session, now_hkt: datetime) -> pd.DataFrame:
    resp = session.get(IMMD_PASSENGER_URL, timeout=(15, 45))
    resp.raise_for_status()
    text = resp.content.decode("utf-8-sig", errors="replace").strip()
    if not text:
        return pd.DataFrame()
    return parse_passenger_csv(text, now_hkt - timedelta(days=35))


# --- hk-oil-prices (NEW) ---
def parse_oil_prices_csv(csv_text: str, today_hkt: str) -> pd.DataFrame:
    df = pd.read_csv(io.StringIO(csv_text))
    df.columns = [str(c).strip() for c in df.columns]
    if df.empty:
        return df
    df.insert(0, "snapshot_date", today_hkt)
    return df


def fetch_oil_prices(session: requests.Session, today_hkt: str) -> pd.DataFrame:
    resp = session.get(OIL_PRICE_URL, timeout=(10, 25))
    resp.raise_for_status()
    text = resp.content.decode("utf-8-sig", errors="replace").strip()
    if not text:
        return pd.DataFrame()
    return parse_oil_prices_csv(text, today_hkt)


# --- hk-airport-flights ---
def fetch_airport_flights(session: requests.Session, target_date: str) -> pd.DataFrame:
    rows = []
    for arrival_flag, direction in [("false", "departure"), ("true", "arrival")]:
        url = (
            f"https://www.hongkongairport.com/flightinfo-rest/rest/flights/past"
            f"?date={target_date}&lang=en&cargo=false&arrival={arrival_flag}"
        )
        resp = session.get(url, timeout=(10, 30))
        resp.raise_for_status()
        blocks = resp.json()
        if not isinstance(blocks, list):
            continue
        for block in blocks:
            fdate = block.get("date", target_date)
            for item in block.get("list", []):
                flights = item.get("flight", [])
                flight_nos = ",".join(f.get("no", "") for f in flights if isinstance(f, dict))
                airlines = ",".join(f.get("airline", "") for f in flights if isinstance(f, dict))
                dest_or_orig = item.get("destination") or item.get("origin") or []
                rows.append(
                    {
                        "flight_date": str(fdate),
                        "direction": direction,
                        "scheduled_time": str(item.get("time", "")),
                        "flight_no": flight_nos,
                        "airline": airlines,
                        "status": str(item.get("status", "")),
                        "status_code": str(item.get("statusCode", "")),
                        "airport_codes": ",".join(dest_or_orig) if isinstance(dest_or_orig, list) else str(dest_or_orig),
                        "terminal": str(item.get("terminal", "")),
                        "gate": str(item.get("gate", "")),
                        "aisle": str(item.get("aisle", "")),
                        "baggage": str(item.get("baggage", "")),
                    }
                )
    return pd.DataFrame(rows)


# --- hk-supermarket-prices ---
def fetch_supermarket_prices(session: requests.Session, today_hkt: str) -> pd.DataFrame:
    resp = session.get(PRICEWATCH_URL, timeout=(15, 45))
    resp.raise_for_status()
    data = resp.json()
    if not isinstance(data, list):
        return pd.DataFrame()
    rows = []
    for item in data:
        if not isinstance(item, dict):
            continue
        base = {
            "snapshot_date": today_hkt,
            "code": str(item.get("code", "")),
            "brand_en": str((item.get("brand") or {}).get("en", "")) if isinstance(item.get("brand"), dict) else str(item.get("brand", "")),
            "name_en": str((item.get("name") or {}).get("en", "")) if isinstance(item.get("name"), dict) else str(item.get("name", "")),
            "cat1_en": str((item.get("cat1Name") or {}).get("en", "")) if isinstance(item.get("cat1Name"), dict) else "",
            "cat2_en": str((item.get("cat2Name") or {}).get("en", "")) if isinstance(item.get("cat2Name"), dict) else "",
            "cat3_en": str((item.get("cat3Name") or {}).get("en", "")) if isinstance(item.get("cat3Name"), dict) else "",
        }
        prices = item.get("prices", [])
        offers = item.get("offers", [])
        offer_map = {}
        if isinstance(offers, list):
            for o in offers:
                if isinstance(o, dict):
                    sc = str(o.get("supermarketCode", ""))
                    offer_map[sc] = str((o.get("en") or o.get("zh-Hant") or ""))
        if isinstance(prices, list) and prices:
            for p in prices:
                if isinstance(p, dict):
                    sc = str(p.get("supermarketCode", ""))
                    row = dict(base)
                    row["supermarket"] = sc
                    row["price"] = str(p.get("price", ""))
                    row["offer"] = offer_map.get(sc, "")
                    rows.append(row)
        else:
            row = dict(base)
            row["supermarket"] = ""
            row["price"] = json.dumps(prices, ensure_ascii=False)
            row["offer"] = ""
            rows.append(row)
    return pd.DataFrame(rows)


# --- hk-gld-tenders ---
def fetch_gld_tenders(session: requests.Session, today_hkt: str) -> pd.DataFrame:
    resp = session.get(GLD_TENDER_URL, timeout=(10, 30))
    resp.raise_for_status()
    root = ET.fromstring(resp.content)
    records = [el for el in root if len(list(el)) >= 2]
    if not records:
        records = [el for el in root.iter() if _strip_ns(el.tag).lower() in ("tendernotice", "tender")]
    rows = []
    for rec in records:
        row = {"snapshot_date": today_hkt}
        for child in rec:
            tag = _strip_ns(child.tag)
            if len(list(child)) > 0:
                row[tag] = " | ".join(
                    f"{_strip_ns(gc.tag)}:{(gc.text or '').strip()}" for gc in child
                )
            else:
                row[tag] = child.text.strip() if child.text else None
        rows.append(row)
    return pd.DataFrame(rows)


def run_self_test() -> None:
    df_f = parse_hko_forecast(
        {
            "updateTime": "2026-12-06T11:30:00+08:00",
            "weatherForecast": [
                {
                    "forecastDate": "20261207",
                    "week": "Monday",
                    "forecastMaxtemp": {"value": 24},
                    "forecastMintemp": {"value": 18},
                    "forecastMaxrh": {"value": 80},
                    "forecastMinrh": {"value": 55},
                    "PSR": "Low",
                }
            ],
        },
        "2026-12-06",
    )
    assert len(df_f) == 1 and df_f.loc[0, "max_temp_c"] == 24

    df_p = parse_passenger_csv(
        "Date,Control Point,Arrival / Departure,Hong Kong Residents,Mainland Visitors,Other Visitors,Total\n"
        "05-12-2026,Airport,Arrival,30000,12000,15000,57000\n",
        datetime(2026, 11, 1, tzinfo=HKT),
    )
    assert len(df_p) == 1

    df_o = parse_oil_prices_csv(
        "Auto-fuel Type,Oil Company,Pump Price (HKD / Litre)\nStandard Petrol,Shell,34.72\n",
        "2026-12-06",
    )
    assert len(df_o) == 1 and df_o.loc[0, "snapshot_date"] == "2026-12-06"
    print("[PASS] Category 4 (HK Daily Macro) self-test passed.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Category 4: HK Daily Macro, Prices, Aviation & Forecast.")
    parser.add_argument("--feed", choices=ALL_FEEDS)
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()

    if args.self_test:
        run_self_test()
        return

    hf_user = os.environ.get("HF_USERNAME", "WadeHo").strip()
    now_utc = datetime.now(timezone.utc)
    now_hkt = now_utc.astimezone(HKT)
    today_hkt = now_hkt.strftime("%Y-%m-%d")
    yesterday_hkt = (now_hkt - timedelta(days=1)).strftime("%Y-%m-%d")
    month_str = now_hkt.strftime("%Y-%m")
    run_utc_str = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    run_hkt_str = now_hkt.strftime("%Y-%m-%dT%H:%M:%S+08:00")

    session = build_session()
    jobs = {
        "hk-weather-forecast": (lambda s: fetch_weather_forecast(s, today_hkt), ["snapshot_date", "forecast_date"]),
        "hk-passenger-traffic": (lambda s: fetch_passenger_traffic(s, now_hkt), None),
        "hk-oil-prices": (lambda s: fetch_oil_prices(s, today_hkt), None),
        "hk-airport-flights": (lambda s: fetch_airport_flights(s, yesterday_hkt), None),
        "hk-supermarket-prices": (lambda s: fetch_supermarket_prices(s, today_hkt), None),
        "hk-gld-tenders": (lambda s: fetch_gld_tenders(s, today_hkt), None),
    }
    target_feeds = [args.feed] if args.feed else ALL_FEEDS

    failed: List[str] = []
    for feed in target_feeds:
        repo_id = f"{hf_user}/{feed}"
        try:
            fn, pk_cols = jobs[feed]
            df = fn(session)
            if df.empty:
                append_log({
                    "run_utc": run_utc_str,
                    "feed": feed,
                    "rows_fetched": 0,
                    "total_hf_rows": 0,
                    "status": "EMPTY_OK",
                    "note": "No records",
                })
                continue

            df["ingested_utc"] = run_utc_str
            df["ingested_hkt"] = run_hkt_str
            total = sync_monthly_parquet_to_hf(
                new_df=df,
                repo_id=repo_id,
                month_str=month_str,
                pk_cols=pk_cols,
            )
            append_log({
                "run_utc": run_utc_str,
                "feed": feed,
                "rows_fetched": len(df),
                "total_hf_rows": total,
                "status": "OK",
                "note": "",
            })
        except Exception as exc:
            failed.append(feed)
            traceback.print_exc()
            append_log({
                "run_utc": run_utc_str,
                "feed": feed,
                "rows_fetched": 0,
                "total_hf_rows": 0,
                "status": "ERROR",
                "note": str(exc)[:180],
            })

    if failed:
        print(f"Category 4 finished with errors in: {failed}")
        sys.exit(1)
    print("Category 4 completed successfully.")


if __name__ == "__main__":
    main()
