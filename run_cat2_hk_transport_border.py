"""Category 2 — Hong Kong Transport, Rail & Border Traffic (6 Hourly Feeds).

Feeds:
  - hk-mtr-status       (MTR Next Train API 10-line service/delay probe) [NEW]
  - hk-journey-time     (TD 2nd-gen cross-harbour & trunk road journey time XML)
  - hk-traffic-speed    (TD 2nd-gen strategic road average speed XML)
  - hk-traffic-news     (TD 2nd-gen special traffic news XML)
  - hk-carpark-vacancy  (TD private car & EV parking vacancy JSON)
  - hk-border-waiting   (ImmD land boundary control point queue times JSON)
"""

from __future__ import annotations

import argparse
import csv
import os
import sys
import traceback
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Tuple

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from hf_sync import sync_monthly_parquet_to_hf

HKT = timezone(timedelta(hours=8))
LOG_PATH = Path("quality_log_cat2_hk_transport_border.csv")

MTR_SCHEDULE_URL = "https://rt.data.gov.hk/v1/transport/mtr/getSchedule.php"
MTR_PROBES: List[Tuple[str, str]] = [
    ("AEL", "HOK"),  # Airport Express — Hong Kong
    ("TCL", "HOK"),  # Tung Chung Line — Hong Kong
    ("TML", "HUH"),  # Tuen Ma Line — Hung Hom
    ("TKL", "TKO"),  # Tseung Kwan O Line — Tseung Kwan O
    ("EAL", "ADM"),  # East Rail Line — Admiralty
    ("SIL", "ADM"),  # South Island Line — Admiralty
    ("TWL", "ADM"),  # Tsuen Wan Line — Admiralty
    ("ISL", "ADM"),  # Island Line — Admiralty
    ("KTL", "KOT"),  # Kwun Tong Line — Kowloon Tong
    ("DRL", "SUN"),  # Disneyland Resort Line — Sunny Bay
]

JOURNEY_URL = "https://resource.data.one.gov.hk/td/jss/Journeytimev2.xml"
TD_SPEED_URL = "https://resource.data.one.gov.hk/td/traffic-detectors/irnAvgSpeed-all.xml"
TD_NEWS_URL = "https://www.td.gov.hk/tc/special_news/trafficnews.xml"
CARPARK_URL = "https://api.data.gov.hk/v1/carpark-info-vacancy?data=vacancy&vehicleTypes=privateCar&lang=en_US"
IMMD_RESIDENT_URL = "https://secure1.info.gov.hk/immd/mobileapps/2bb9ae17/data/CPQueueTimeR.json"
IMMD_VISITOR_URL = "https://secure1.info.gov.hk/immd/mobileapps/2bb9ae17/data/CPQueueTimeV.json"

ALL_FEEDS = [
    "hk-mtr-status",
    "hk-journey-time",
    "hk-traffic-speed",
    "hk-traffic-news",
    "hk-carpark-vacancy",
    "hk-border-waiting",
]


def build_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(total=3, backoff_factor=1.5, status_forcelist=[429, 500, 502, 503, 504])
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers.update({"User-Agent": "hk-open-data-pipelines/2.0"})
    return session


def _strip_ns(tag: str) -> str:
    return tag.split("}", 1)[-1].strip()


def _to_hkt_and_utc(series: pd.Series) -> Tuple[pd.Series, pd.Series]:
    dt = pd.to_datetime(series, errors="coerce")
    if dt.dt.tz is None:
        hkt = dt.dt.tz_localize("Asia/Hong_Kong", ambiguous="NaT", nonexistent="NaT")
    else:
        hkt = dt.dt.tz_convert("Asia/Hong_Kong")
    return hkt, hkt.dt.tz_convert("UTC")


def append_log(row: dict) -> None:
    file_exists = LOG_PATH.exists()
    fieldnames = ["run_utc", "feed", "rows_fetched", "total_hf_rows", "status", "note"]
    with LOG_PATH.open("a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if not file_exists:
            writer.writeheader()
        writer.writerow(row)


# --- hk-mtr-status (NEW) ---
def parse_mtr_probe(line: str, sta: str, payload: Dict[str, Any], snap_hkt: str) -> Dict[str, Any]:
    key = f"{line}-{sta}"
    block = (payload.get("data") or {}).get(key) if isinstance(payload.get("data"), dict) else None
    up_list = (block or {}).get("UP") or []
    down_list = (block or {}).get("DOWN") or []
    up_ttnt = pd.to_numeric(up_list[0].get("ttnt"), errors="coerce") if up_list and isinstance(up_list[0], dict) else None
    down_ttnt = pd.to_numeric(down_list[0].get("ttnt"), errors="coerce") if down_list and isinstance(down_list[0], dict) else None
    return {
        "snapshot_hkt": snap_hkt,
        "line": line,
        "probe_station": sta,
        "api_status": str(payload.get("status", "")),
        "is_delay": str(payload.get("isdelay", "")).strip(),
        "message": str(payload.get("message", "")).strip(),
        "curr_time": str(payload.get("curr_time", "")).strip(),
        "up_next_min": float(up_ttnt) if pd.notna(up_ttnt) else None,
        "down_next_min": float(down_ttnt) if pd.notna(down_ttnt) else None,
    }


def fetch_mtr_status(session: requests.Session, now_hkt: datetime) -> pd.DataFrame:
    snap_hkt = now_hkt.strftime("%Y-%m-%dT%H:00:00+08:00")
    rows = []
    for line, sta in MTR_PROBES:
        try:
            resp = session.get(
                MTR_SCHEDULE_URL,
                params={"line": line, "sta": sta, "lang": "en"},
                timeout=(10, 20),
            )
            resp.raise_for_status()
            rows.append(parse_mtr_probe(line, sta, resp.json(), snap_hkt))
        except Exception as exc:
            rows.append(
                {
                    "snapshot_hkt": snap_hkt,
                    "line": line,
                    "probe_station": sta,
                    "api_status": "FETCH_ERR",
                    "is_delay": "",
                    "message": str(exc)[:140],
                    "curr_time": "",
                    "up_next_min": None,
                    "down_next_min": None,
                }
            )
    return pd.DataFrame(rows)


# --- hk-journey-time ---
def parse_journey_xml(xml_text: str) -> pd.DataFrame:
    root = ET.fromstring(xml_text)
    rows = []
    for elem in root.iter():
        if _strip_ns(elem.tag).lower() == "jtis_journey_time":
            rec = {_strip_ns(c.tag).upper(): (c.text or "").strip() for c in elem}
            if rec.get("LOCATION_ID") and rec.get("DESTINATION_ID"):
                rows.append(
                    {
                        "capture_date": rec.get("CAPTURE_DATE"),
                        "location_id": rec.get("LOCATION_ID"),
                        "destination_id": rec.get("DESTINATION_ID"),
                        "journey_type": rec.get("JOURNEY_TYPE", ""),
                        "journey_minutes": pd.to_numeric(rec.get("JOURNEY_DATA"), errors="coerce"),
                        "colour_id": pd.to_numeric(rec.get("COLOUR_ID"), errors="coerce"),
                    }
                )
    df = pd.DataFrame(rows)
    if df.empty:
        return df
    df["timestamp_hkt"], df["timestamp_utc"] = _to_hkt_and_utc(df["capture_date"])
    return df[
        ["timestamp_hkt", "timestamp_utc", "location_id", "destination_id", "journey_type", "journey_minutes", "colour_id"]
    ].dropna(subset=["timestamp_hkt", "location_id", "destination_id"]).reset_index(drop=True)


def fetch_journey_time(session: requests.Session) -> pd.DataFrame:
    resp = session.get(JOURNEY_URL, timeout=(10, 25))
    resp.raise_for_status()
    resp.encoding = resp.apparent_encoding or "utf-8"
    return parse_journey_xml(resp.text)


# --- hk-traffic-speed ---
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


# --- hk-traffic-news ---
def fetch_traffic_news(session: requests.Session) -> pd.DataFrame:
    resp = session.get(TD_NEWS_URL, timeout=(10, 25))
    resp.raise_for_status()
    root = ET.fromstring(resp.content)
    records = [el for el in root.iter() if _strip_ns(el.tag).lower() == "message"]
    rows = []
    for rec in records:
        row = {_strip_ns(child.tag): (child.text.strip() if child.text else None) for child in rec}
        if row:
            rows.append(row)
    return pd.DataFrame(rows)


# --- hk-carpark-vacancy ---
def parse_carpark_payload(payload: Dict[str, Any]) -> pd.DataFrame:
    rows = []
    for cp in payload.get("results") or []:
        park_id = str(cp.get("park_Id", "")).strip()
        for entry in cp.get("privateCar") or []:
            rows.append(
                {
                    "lastupdate": entry.get("lastupdate"),
                    "park_id": park_id,
                    "vacancy_type": str(entry.get("vacancy_type", "")).strip(),
                    "vacancy": pd.to_numeric(entry.get("vacancy"), errors="coerce"),
                    "vacancy_ev": pd.to_numeric(entry.get("vacancyEV"), errors="coerce"),
                    "vacancy_dis": pd.to_numeric(entry.get("vacancyDIS"), errors="coerce"),
                }
            )
    df = pd.DataFrame(rows)
    if df.empty:
        return df
    df["timestamp_hkt"], df["timestamp_utc"] = _to_hkt_and_utc(df["lastupdate"])
    return df[
        ["timestamp_hkt", "timestamp_utc", "park_id", "vacancy_type", "vacancy", "vacancy_ev", "vacancy_dis"]
    ].dropna(subset=["timestamp_hkt", "park_id"]).reset_index(drop=True)


def fetch_carpark_vacancy(session: requests.Session) -> pd.DataFrame:
    resp = session.get(CARPARK_URL, timeout=(10, 25))
    resp.raise_for_status()
    return parse_carpark_payload(resp.json())


# --- hk-border-waiting ---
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


def run_self_test() -> None:
    row = parse_mtr_probe(
        "TKL",
        "TKO",
        {"status": 1, "isdelay": "N", "message": "successful", "curr_time": "2026-12-06 21:00:00", "data": {"TKL-TKO": {"UP": [{"ttnt": "2"}], "DOWN": [{"ttnt": "4"}]}}},
        "2026-12-06T21:00:00+08:00",
    )
    assert row["is_delay"] == "N" and row["up_next_min"] == 2.0 and row["down_next_min"] == 4.0
    print("[PASS] Category 2 (HK Transport & Border) self-test passed.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Category 2: HK Transport, Rail & Border.")
    parser.add_argument("--feed", choices=ALL_FEEDS)
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()

    if args.self_test:
        run_self_test()
        return

    hf_user = os.environ.get("HF_USERNAME", "WadeHo").strip()
    now_utc = datetime.now(timezone.utc)
    now_hkt = now_utc.astimezone(HKT)
    month_str = now_hkt.strftime("%Y-%m")
    run_utc_str = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    run_hkt_str = now_hkt.strftime("%Y-%m-%dT%H:%M:%S+08:00")

    session = build_session()
    target_feeds = [args.feed] if args.feed else ALL_FEEDS

    failed: List[str] = []
    for feed in target_feeds:
        repo_id = f"{hf_user}/{feed}"
        try:
            if feed == "hk-journey-time":
                df = fetch_journey_time(session)
                if df.empty:
                    raise ValueError("Parsed 0 journey time rows.")
                total = sync_monthly_parquet_to_hf(
                    new_df=df,
                    repo_id=repo_id,
                    month_str=month_str,
                    pk_cols=["timestamp_hkt", "location_id", "destination_id"],
                    sort_by_pk=True,
                    assert_unique_pk=True,
                )
            elif feed == "hk-carpark-vacancy":
                df = fetch_carpark_vacancy(session)
                if df.empty:
                    raise ValueError("Parsed 0 carpark rows.")
                total = sync_monthly_parquet_to_hf(
                    new_df=df,
                    repo_id=repo_id,
                    month_str=month_str,
                    pk_cols=["timestamp_hkt", "park_id", "vacancy_type"],
                    sort_by_pk=True,
                    assert_unique_pk=True,
                )
            else:
                if feed == "hk-mtr-status":
                    df = fetch_mtr_status(session, now_hkt)
                    pk_cols = ["snapshot_hkt", "line"]
                elif feed == "hk-traffic-speed":
                    df = fetch_traffic_speed(session)
                    pk_cols = None
                elif feed == "hk-traffic-news":
                    df = fetch_traffic_news(session)
                    pk_cols = None
                elif feed == "hk-border-waiting":
                    df = fetch_border_waiting(session)
                    pk_cols = None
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
        print(f"Category 2 finished with errors in: {failed}")
        sys.exit(1)
    print("Category 2 completed successfully.")


if __name__ == "__main__":
    main()
