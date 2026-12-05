import argparse
import csv
import io
import os
import ssl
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
LOG_PATH = Path("quality_log.csv")
SOFT_FAIL_FEEDS = {"hk-water-suspension"}

CSV_FEEDS = {
    "hk-solar-uv": "https://data.weather.gov.hk/weatherAPI/hko_data/regional-weather/latest_1min_solar.csv",
    "hk-lightning": "https://data.weather.gov.hk/weatherAPI/hko_data/csdi/dataset/latest_hourly_lightning_count_csdi_5.csv",
    "hk-tide": "https://data.weather.gov.hk/weatherAPI/hko_data/tide/ALL_en.csv",
    "hk-water-suspension": "https://www.esd.wsd.gov.hk/wsms_open_data/WSMS_OPEN_DATA(all).csv",
    "hk-pressure": "https://data.weather.gov.hk/weatherAPI/hko_data/regional-weather/latest_1min_pressure.csv",
    "hk-heat-index": "https://data.weather.gov.hk/weatherAPI/hko_data/regional-weather/recent10_10min_hkhi.csv",
}

EPD_XML_URL = "https://www.aqhi.gov.hk/epd/ddata/html/out/24pc_Eng.xml"
HKO_WARNSUM_URL = "https://data.weather.gov.hk/weatherAPI/opendata/weather.php?dataType=warnsum&lang=en"


class LegacyTLSAdapter(HTTPAdapter):
    def init_poolmanager(self, *args, **kwargs):
        ctx = ssl.create_default_context()
        ctx.set_ciphers("DEFAULT:@SECLEVEL=1")
        ctx.options |= getattr(ssl, "OP_LEGACY_SERVER_CONNECT", 0x4)
        kwargs["ssl_context"] = ctx
        return super().init_poolmanager(*args, **kwargs)


def build_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=3,
        backoff_factor=1.5,
        status_forcelist=[429, 500, 502, 503, 504],
    )
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.mount("https://www.esd.wsd.gov.hk", LegacyTLSAdapter(max_retries=retry))
    session.headers.update({"User-Agent": "hk-open-data-pipelines/1.0"})
    return session


def fetch_csv_feed(session: requests.Session, url: str) -> pd.DataFrame:
    resp = session.get(url, timeout=(10, 25))
    resp.raise_for_status()
    text = resp.content.decode("utf-8-sig", errors="replace").strip()
    if not text:
        return pd.DataFrame()
    df = pd.read_csv(io.StringIO(text))
    df.columns = [str(c).strip() for c in df.columns]
    return df


def fetch_wsd_csv(session: requests.Session, url: str) -> pd.DataFrame:
    resp = session.get(url, timeout=(15, 25))
    resp.raise_for_status()
    text = resp.content.decode("utf-8-sig", errors="replace").strip()
    if not text:
        return pd.DataFrame()
    all_rows = [r for r in csv.reader(io.StringIO(text)) if any(cell.strip() for cell in r)]
    if not all_rows:
        return pd.DataFrame()
    header_idx = next((i for i, r in enumerate(all_rows) if len(r) >= 5), 0)
    headers = [c.strip() or f"col_{idx}" for idx, c in enumerate(all_rows[header_idx])]
    n_cols = len(headers)
    data_rows = []
    for r in all_rows[header_idx + 1:]:
        if len(r) == n_cols:
            data_rows.append([c.strip() for c in r])
        elif len(r) > n_cols:
            data_rows.append(
                [c.strip() for c in r[: n_cols - 1]]
                + [", ".join(c.strip() for c in r[n_cols - 1:])]
            )
    return pd.DataFrame(data_rows, columns=headers)


def fetch_epd_pollutants(session: requests.Session) -> pd.DataFrame:
    resp = session.get(EPD_XML_URL, timeout=(10, 25))
    resp.raise_for_status()
    root = ET.fromstring(resp.content)
    records = root.findall(".//PollutantConcentration")
    if not records:
        records = [el for el in root.iter() if len(list(el)) >= 3 and el is not root]
    rows = []
    for rec in records:
        row = {child.tag.strip(): (child.text.strip() if child.text else None) for child in rec}
        if row:
            rows.append(row)
    return pd.DataFrame(rows)


def fetch_weather_warnings(session: requests.Session, now_hkt: datetime) -> pd.DataFrame:
    resp = session.get(HKO_WARNSUM_URL, timeout=(10, 25))
    resp.raise_for_status()
    payload = resp.json()
    snap_hkt = now_hkt.strftime("%Y-%m-%dT%H:00:00+08:00")
    if not payload or not isinstance(payload, dict):
        return pd.DataFrame([{
            "snapshot_hkt": snap_hkt,
            "warning_code": "NONE",
            "name": "No Active Warning",
            "action_code": "",
            "issue_time": "",
            "update_time": "",
        }])
    rows = []
    for code, info in payload.items():
        if isinstance(info, dict):
            rows.append({
                "snapshot_hkt": snap_hkt,
                "warning_code": str(code),
                "name": str(info.get("name", "")),
                "action_code": str(info.get("actionCode", "")),
                "issue_time": str(info.get("issueTime", "")),
                "update_time": str(info.get("updateTime", "")),
            })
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
    all_feeds = list(CSV_FEEDS.keys()) + ["hk-epd-pollutants", "hk-weather-warnings"]
    target_feeds = [args.feed] if args.feed else all_feeds

    failed = []
    for feed in target_feeds:
        repo_id = f"{hf_user}/{feed}"
        try:
            if feed == "hk-water-suspension":
                df = fetch_wsd_csv(session, CSV_FEEDS[feed])
                pk_cols = None
            elif feed in CSV_FEEDS:
                df = fetch_csv_feed(session, CSV_FEEDS[feed])
                pk_cols = None
            elif feed == "hk-epd-pollutants":
                df = fetch_epd_pollutants(session)
                pk_cols = None
            elif feed == "hk-weather-warnings":
                df = fetch_weather_warnings(session, now_hkt)
                pk_cols = ["snapshot_hkt", "warning_code"]
            else:
                raise ValueError(f"Unknown feed: {feed}")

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
        except Exception as e:
            failed.append(feed)
            status = "SOFT_ERROR" if feed in SOFT_FAIL_FEEDS else "ERROR"
            traceback.print_exc()
            append_log({
                "run_utc": run_utc_str,
                "feed": feed,
                "rows_fetched": 0,
                "total_hf_rows": 0,
                "status": status,
                "note": str(e)[:180],
            })

    hard_failed = [f for f in failed if f not in SOFT_FAIL_FEEDS]
    if hard_failed:
        print(f"Batch 1 finished with hard errors in: {hard_failed}")
        sys.exit(1)
    print(f"Batch 1 completed. Soft-failed (if any): {failed}")


if __name__ == "__main__":
    main()
