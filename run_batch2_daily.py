import argparse
import csv
import json
import os
import sys
import traceback
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from hf_sync import sync_monthly_parquet_to_hf

HKT = timezone(timedelta(hours=8))
LOG_PATH = Path("quality_log_batch2_daily.csv")

PRICEWATCH_URL = "https://online-price-watch.consumer.org.hk/opw/opendata/pricewatch.json"
GLD_TENDER_URL = "https://pcms2.gld.gov.hk/iportal/TenderNotice.xml"


def build_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(total=3, backoff_factor=1.5, status_forcelist=[429, 500, 502, 503, 504])
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers.update({"User-Agent": "hk-open-data-pipelines/1.0"})
    return session


def _strip_ns(tag: str) -> str:
    return tag.split("}")[-1].strip()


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
                rows.append({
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
                })
    return pd.DataFrame(rows)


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


def append_log(row: dict) -> None:
    file_exists = LOG_PATH.exists()
    fieldnames = ["run_utc", "feed", "rows_fetched", "total_hf_rows", "status", "note"]
    with LOG_PATH.open("a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if not file_exists:
            writer.writeheader()
        writer.writerow(row)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--feed", help="只執行單一資料源（選填）")
    args = parser.parse_args()

    hf_user = os.environ["HF_USERNAME"].strip()
    now_utc = datetime.now(timezone.utc)
    now_hkt = now_utc.astimezone(HKT)
    today_hkt = now_hkt.strftime("%Y-%m-%d")
    yesterday_hkt = (now_hkt - timedelta(days=1)).strftime("%Y-%m-%d")
    month_str = now_hkt.strftime("%Y-%m")
    run_utc_str = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    run_hkt_str = now_hkt.strftime("%Y-%m-%dT%H:%M:%S+08:00")

    session = build_session()
    jobs = {
        "hk-airport-flights": lambda s: fetch_airport_flights(s, yesterday_hkt),
        "hk-supermarket-prices": lambda s: fetch_supermarket_prices(s, today_hkt),
        "hk-gld-tenders": lambda s: fetch_gld_tenders(s, today_hkt),
    }
    target_feeds = [args.feed] if args.feed else list(jobs.keys())

    failed = []
    for feed in target_feeds:
        repo_id = f"{hf_user}/{feed}"
        try:
            df = jobs[feed](session)
            if df.empty:
                append_log({
                    "run_utc": run_utc_str,
                    "feed": feed,
                    "rows_fetched": 0,
                    "total_hf_rows": 0,
                    "status": "EMPTY_OK",
                    "note": "No records",
                })
                print(f"[EMPTY_OK] {feed}: 0 rows")
                continue

            df["ingested_utc"] = run_utc_str
            df["ingested_hkt"] = run_hkt_str
            total = sync_monthly_parquet_to_hf(new_df=df, repo_id=repo_id, month_str=month_str)
            append_log({
                "run_utc": run_utc_str,
                "feed": feed,
                "rows_fetched": len(df),
                "total_hf_rows": total,
                "status": "OK",
                "note": "",
            })
        except Exception as e:
            failed.append(feed)
            traceback.print_exc()
            append_log({
                "run_utc": run_utc_str,
                "feed": feed,
                "rows_fetched": 0,
                "total_hf_rows": 0,
                "status": "ERROR",
                "note": str(e)[:180],
            })

    if failed:
        print(f"Batch 2 Daily finished with errors in: {failed}")
        sys.exit(1)
    print("Batch 2 Daily all feeds completed successfully.")


if __name__ == "__main__":
    main()
