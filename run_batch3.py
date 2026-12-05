import argparse
import csv
import io
import os
import re
import sys
import traceback
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from hf_sync import sync_monthly_parquet_to_hf

HKT = timezone(timedelta(hours=8))
LOG_PATH = Path("quality_log_batch3.csv")
SOFT_FAIL_FEEDS = {"tw-taipower-generation"}

SG_WBGT_URL = "https://api-open.data.gov.sg/v2/real-time/api/weather?api=wbgt"
SG_TEMP_URL = "https://api-open.data.gov.sg/v2/real-time/api/air-temperature"
TW_TAIPOWER_URL = "https://service.taipower.com.tw/data/opendata/apply/file/d006001/001.json"
JP_TEPCO_URL = "https://www.tepco.co.jp/forecast/html/images/juyo-d1-j.csv"
GCP_INCIDENTS_URL = "https://status.cloud.google.com/incidents.json"
CF_INCIDENTS_URL = "https://www.cloudflarestatus.com/api/v2/incidents.json"
NOAA_KP_URL = "https://services.swpc.noaa.gov/products/noaa-planetary-k-index.json"
NOAA_WIND_URL = "https://services.swpc.noaa.gov/json/rtsw/rtsw_wind_1m.json"


def build_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(total=3, backoff_factor=1.5, status_forcelist=[429, 500, 502, 503, 504])
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers.update({"User-Agent": "hk-open-data-pipelines/1.0"})
    return session


def fetch_sg_nea_wbgt(session: requests.Session) -> pd.DataFrame:
    rows = []
    # 1. WBGT (15-min)
    r1 = session.get(SG_WBGT_URL, timeout=(10, 25))
    r1.raise_for_status()
    d1 = r1.json().get("data", {})
    for rec in d1.get("records", []):
        ts = str(rec.get("datetime") or rec.get("updatedTimestamp") or "")
        item = rec.get("item", {})
        for r in item.get("readings", []):
            st = r.get("station", {})
            rows.append({
                "metric_type": "wbgt",
                "timestamp": ts,
                "station_id": str(st.get("id", "")),
                "station_name": str(st.get("name", "")),
                "value": str(r.get("wbgt", "")),
                "heat_stress": str(r.get("heatStress", "")),
            })

    # 2. Air Temperature
    r2 = session.get(SG_TEMP_URL, timeout=(10, 25))
    r2.raise_for_status()
    d2 = r2.json().get("data", {})
    station_map = {str(s.get("id", "")): str(s.get("name", "")) for s in d2.get("stations", [])}
    for block in d2.get("readings", []):
        ts = str(block.get("timestamp", ""))
        for item in block.get("data", []):
            sid = str(item.get("stationId", ""))
            rows.append({
                "metric_type": "air_temperature_c",
                "timestamp": ts,
                "station_id": sid,
                "station_name": station_map.get(sid, ""),
                "value": str(item.get("value", "")),
                "heat_stress": "",
            })
    return pd.DataFrame(rows)


def fetch_tw_taipower(session: requests.Session, now_hkt: datetime) -> pd.DataFrame:
    resp = session.get(TW_TAIPOWER_URL, timeout=(10, 30))
    resp.raise_for_status()
    payload = resp.json()
    snap_time = now_hkt.strftime("%Y-%m-%dT%H:00:00+08:00")
    if isinstance(payload, list):
        df = pd.DataFrame(payload)
        df["snapshot_hkt"] = snap_time
        return df
    if isinstance(payload, dict):
        ts = str(payload.get("", snap_time))
        records = payload.get("aaData") or payload.get("dataset") or []
        if records and isinstance(records[0], dict):
            df = pd.DataFrame(records)
            df["snapshot_hkt"] = snap_time
            return df
        if records and isinstance(records[0], list):
            rows = [{"snapshot_hkt": ts, **{f"col_{i}": str(v) for i, v in enumerate(r)}} for r in records]
            return pd.DataFrame(rows)
    return pd.DataFrame()


def fetch_jp_tepco(session: requests.Session) -> pd.DataFrame:
    resp = session.get(JP_TEPCO_URL, timeout=(10, 25))
    resp.raise_for_status()
    text = resp.content.decode("cp932", errors="replace")
    date_pat = re.compile(r"^\d{4}/\d{1,2}/\d{1,2}$")
    time_pat = re.compile(r"^\d{1,2}:\d{2}$")
    rows = []
    for r in csv.reader(io.StringIO(text)):
        if len(r) >= 3 and date_pat.match(r[0].strip()) and time_pat.match(r[1].strip()):
            actual_10mw = r[2].strip()
            if not actual_10mw or actual_10mw == "0":
                continue
            rows.append({
                "grid_area": "TEPCO",
                "date_jst": r[0].strip(),
                "time_jst": r[1].strip(),
                "actual_demand_10mw": actual_10mw,
                "forecast_demand_10mw": r[3].strip() if len(r) > 3 else "",
                "usage_rate_pct": r[4].strip() if len(r) > 4 else "",
                "supply_capacity_10mw": r[5].strip() if len(r) > 5 else "",
            })
    return pd.DataFrame(rows)


def fetch_cloud_incidents(session: requests.Session) -> pd.DataFrame:
    rows = []
    # 1. Google Cloud (recent 50)
    r_gcp = session.get(GCP_INCIDENTS_URL, timeout=(10, 25))
    r_gcp.raise_for_status()
    gcp_list = r_gcp.json()
    if isinstance(gcp_list, list):
        for inc in gcp_list[:50]:
            rows.append({
                "provider": "GCP",
                "incident_id": str(inc.get("id", "")),
                "title": str(inc.get("external_desc", "")),
                "status": str(inc.get("status_impact", "")),
                "severity": str(inc.get("severity", "")),
                "service_or_region": str(inc.get("service_name", "")),
                "begin_utc": str(inc.get("begin", "")),
                "end_utc": str(inc.get("end", "")),
                "updated_utc": str(inc.get("modified", "")),
            })

    # 2. Cloudflare (recent 50)
    r_cf = session.get(CF_INCIDENTS_URL, timeout=(10, 25))
    r_cf.raise_for_status()
    for inc in r_cf.json().get("incidents", [])[:50]:
        rows.append({
            "provider": "Cloudflare",
            "incident_id": str(inc.get("id", "")),
            "title": str(inc.get("name", "")),
            "status": str(inc.get("status", "")),
            "severity": str(inc.get("impact", "")),
            "service_or_region": str(inc.get("shortlink", "")),
            "begin_utc": str(inc.get("created_at", "")),
            "end_utc": str(inc.get("resolved_at", "") or ""),
            "updated_utc": str(inc.get("updated_at", "")),
        })
    return pd.DataFrame(rows)


def fetch_noaa_space_weather(session: requests.Session) -> pd.DataFrame:
    rows = []
    # 1. Planetary K-index
    r_kp = session.get(NOAA_KP_URL, timeout=(10, 25))
    r_kp.raise_for_status()
    kp_data = r_kp.json()
    if isinstance(kp_data, list) and len(kp_data) > 1:
        headers = [str(h) for h in kp_data[0]]
        for item in kp_data[1:]:
            rec = dict(zip(headers, item))
            rows.append({
                "source": "kp_index",
                "time_tag": str(rec.get("time_tag", "")),
                "kp": str(rec.get("Kp", "")),
                "a_running": str(rec.get("a_running", "")),
                "proton_speed": "",
                "proton_density": "",
                "proton_temperature": "",
            })

    # 2. Solar wind 1-min (latest 60 rows)
    r_w = session.get(NOAA_WIND_URL, timeout=(10, 25))
    r_w.raise_for_status()
    wind_data = r_w.json()
    if isinstance(wind_data, list):
        for item in wind_data[-60:]:
            rows.append({
                "source": "solar_wind_1m",
                "time_tag": str(item.get("time_tag", "")),
                "kp": "",
                "a_running": "",
                "proton_speed": str(item.get("proton_speed", "")),
                "proton_density": str(item.get("proton_density", "")),
                "proton_temperature": str(item.get("proton_temperature", "")),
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
    jobs = {
        "sg-nea-wbgt": (fetch_sg_nea_wbgt, ["metric_type", "timestamp", "station_id"]),
        "tw-taipower-generation": (lambda s: fetch_tw_taipower(s, now_hkt), None),
        "jp-tepco-grid": (fetch_jp_tepco, ["grid_area", "date_jst", "time_jst"]),
        "global-cloud-incidents": (fetch_cloud_incidents, ["provider", "incident_id", "updated_utc"]),
        "noaa-space-weather": (fetch_noaa_space_weather, ["source", "time_tag"]),
    }
    target_feeds = [args.feed] if args.feed else list(jobs.keys())

    failed = []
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
        print(f"Batch 3 finished with hard errors in: {hard_failed}")
        sys.exit(1)
    print(f"Batch 3 completed. Soft-failed (if any): {failed}")


if __name__ == "__main__":
    main()
