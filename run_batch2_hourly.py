import argparse
import csv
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
LOG_PATH = Path("quality_log_batch2_hourly.csv")

IMMD_RESIDENT_URL = "https://secure1.info.gov.hk/immd/mobileapps/2bb9ae17/data/CPQueueTimeR.json"
IMMD_VISITOR_URL = "https://secure1.info.gov.hk/immd/mobileapps/2bb9ae17/data/CPQueueTimeV.json"
TD_SPEED_URL = "https://resource.data.one.gov.hk/td/traffic-detectors/irnAvgSpeed-all.xml"
TD_NEWS_URL = "https://www.td.gov.hk/tc/special_news/trafficnews.xml"


def build_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(total=3, backoff_factor=1.5, status_forcelist=[429, 500, 502, 503, 504])
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers.update({"User-Agent": "hk-open-data-pipelines/1.0"})
    return session


def _strip_ns(tag: str) -> str:
    return tag.split("}")[-1].strip()


def fetch_border_waiting(session: requests.Session) -> pd.DataFrame:
    rows = []
    for ptype, url in [("resident", IMMD_RESIDENT_URL), ("visitor", IMMD_VISITOR_URL)]:
        resp = session.get(url, timeout=(10, 25))
        resp.raise_for_status()
        data = resp.json()
        if isinstance(data, dict):
            for cp_code, info in data.items():
                if isinstance(info, dict):
                    row = {"passenger_type": ptype, "control_point": str(cp_code)}
                    for k, v in info.items():
                        row[str(k)] = str(v) if isinstance(v, (dict, list)) else v
                    rows.append(row)
        elif isinstance(data, list):
            for item in data:
                if isinstance(item, dict):
                    row = {"passenger_type": ptype}
                    for k, v in item.items():
                        row[str(k)] = str(v) if isinstance(v, (dict, list)) else v
                    rows.append(row)
    return pd.DataFrame(rows)


def fetch_traffic_speed(session: requests.Session) -> pd.DataFrame:
    resp = session.get(TD_SPEED_URL, timeout=(10, 30))
    resp.raise_for_status()
    root = ET.fromstring(resp.content)
    meta = {}
    for child in root:
        if len(list(child)) == 0 and child.text:
            meta[_strip_ns(child.tag)] = child.text.strip()

    records = [el for el in root.iter() if _strip_ns(el.tag).lower() == "segment"]
    rows = []
    for rec in records:
        row = dict(meta)
        for child in rec:
            row[_strip_ns(child.tag)] = child.text.strip() if child.text else None
        if row:
            rows.append(row)
    return pd.DataFrame(rows)


def fetch_traffic_news(session: requests.Session) -> pd.DataFrame:
    resp = session.get(TD_NEWS_URL, timeout=(10, 25))
    resp.raise_for_status()
    root = ET.fromstring(resp.content)
    records = [el for el in root.iter() if _strip_ns(el.tag).lower() == "message"]
    rows = []
    for rec in records:
        row = {}
        for child in rec:
            row[_strip_ns(child.tag)] = child.text.strip() if child.text else None
        if row:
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
    month_str = now_hkt.strftime("%Y-%m")
    run_utc_str = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    run_hkt_str = now_hkt.strftime("%Y-%m-%dT%H:%M:%S+08:00")

    session = build_session()
    fetchers = {
        "hk-border-waiting": fetch_border_waiting,
        "hk-traffic-speed": fetch_traffic_speed,
        "hk-traffic-news": fetch_traffic_news,
    }
    target_feeds = [args.feed] if args.feed else list(fetchers.keys())

    failed = []
    for feed in target_feeds:
        repo_id = f"{hf_user}/{feed}"
        try:
            df = fetchers[feed](session)
            if df.empty:
                append_log({
                    "run_utc": run_utc_str,
                    "feed": feed,
                    "rows_fetched": 0,
                    "total_hf_rows": 0,
                    "status": "EMPTY_OK",
                    "note": "No active records",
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
        print(f"Batch 2 Hourly finished with errors in: {failed}")
        sys.exit(1)
    print("Batch 2 Hourly all feeds completed successfully.")


if __name__ == "__main__":
    main()
