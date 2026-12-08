"""Category 2 — Hong Kong Transport, Rail & Border Traffic (6 Hourly Feeds).

Feeds:
  - hk-mtr-status       (MTR Next Train API 10-line service/delay probe)
  - hk-journey-time     (TD 2nd-gen cross-harbour & trunk road journey time XML)
  - hk-traffic-speed    (TD 2nd-gen strategic road average speed XML — typed float64 + timestamp)
  - hk-traffic-news     (TD 2nd-gen special traffic news XML — English snake_case only)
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
from typing import Any, Callable, Dict, List, Tuple

import numpy as np
import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from hf_sync import (
    drop_cjk_and_unnamed_cols,
    parse_bool_series,
    parse_int_series,
    parse_numeric_series,
    sync_monthly_parquet_to_hf,
    to_hkt_and_utc_columns,
)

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


def _find_col(df: pd.DataFrame, *candidates: str) -> str | None:
    lower_map = {str(c).strip().lower(): c for c in df.columns}
    for cand in candidates:
        if cand.lower() in lower_map:
            return lower_map[cand.lower()]
    return None


def _attach_ingested(out: pd.DataFrame, src: pd.DataFrame) -> pd.DataFrame:
    for col in ("ingested_utc", "ingested_hkt"):
        if col in src.columns:
            out[col] = src[col].astype("string")
    return out


def append_log(row: dict) -> None:
    file_exists = LOG_PATH.exists()
    fieldnames = ["run_utc", "feed", "rows_fetched", "total_hf_rows", "status", "note"]
    with LOG_PATH.open("a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if not file_exists:
            writer.writeheader()
        writer.writerow(row)


# --- hk-mtr-status ---
def normalize_mtr_status(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)
    ts_col = _find_col(src, "timestamp_hkt", "snapshot_hkt")
    ts_hkt, ts_utc = to_hkt_and_utc_columns(src[ts_col], default_tz="Asia/Hong_Kong")
    curr_col = _find_col(src, "curr_time")
    curr_hkt = to_hkt_and_utc_columns(src[curr_col], default_tz="Asia/Hong_Kong")[0] if curr_col else pd.Series(pd.NA, index=src.index, dtype="string")
    out = pd.DataFrame(
        {
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "line": src[_find_col(src, "line")].astype("string").str.strip(),
            "probe_station": src[_find_col(src, "probe_station")].astype("string").str.strip(),
            "api_status": src[_find_col(src, "api_status")].astype("string").str.strip(),
            "is_delay": parse_bool_series(src[_find_col(src, "is_delay")]),
            "message": src[_find_col(src, "message")].astype("string").str.strip() if _find_col(src, "message") else pd.Series("", index=src.index, dtype="string"),
            "curr_time": curr_hkt,
            "up_next_min": parse_numeric_series(src[_find_col(src, "up_next_min")]),
            "down_next_min": parse_numeric_series(src[_find_col(src, "down_next_min")]),
        },
        index=src.index,
    )
    return _attach_ingested(out, src)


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
    return normalize_mtr_status(pd.DataFrame(rows))


# --- hk-journey-time ---
def normalize_journey_time(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)
    ts_col = _find_col(src, "timestamp_hkt", "capture_date", "timestamp_utc")
    ts_hkt, ts_utc = to_hkt_and_utc_columns(src[ts_col], default_tz="Asia/Hong_Kong")
    out = pd.DataFrame(
        {
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "location_id": src[_find_col(src, "location_id")].astype("string").str.strip(),
            "destination_id": src[_find_col(src, "destination_id")].astype("string").str.strip(),
            "journey_type": src[_find_col(src, "journey_type")].astype("string").str.strip() if _find_col(src, "journey_type") else pd.Series("", index=src.index, dtype="string"),
            "journey_minutes": parse_numeric_series(src[_find_col(src, "journey_minutes")]),
            "colour_id": parse_int_series(src[_find_col(src, "colour_id")], allow_nullable=True),
        },
        index=src.index,
    )
    return out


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
    df = normalize_journey_time(df)
    return df.dropna(subset=["timestamp_hkt", "location_id", "destination_id"]).reset_index(drop=True)


def fetch_journey_time(session: requests.Session) -> pd.DataFrame:
    resp = session.get(JOURNEY_URL, timeout=(10, 25))
    resp.raise_for_status()
    resp.encoding = resp.apparent_encoding or "utf-8"
    return parse_journey_xml(resp.text)


# --- hk-traffic-speed (P0) ---
def normalize_traffic_speed(df: pd.DataFrame) -> pd.DataFrame:
    """Cast speed -> float64, valid -> boolean, date+time -> canonical timestamp_hkt & timestamp_utc."""
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)

    if "timestamp_hkt" in src.columns:
        ts_hkt, ts_utc = to_hkt_and_utc_columns(src["timestamp_hkt"], default_tz="Asia/Hong_Kong")
    elif "date" in src.columns and "time" in src.columns:
        dt_str = src["date"].astype("string").str.strip() + " " + src["time"].astype("string").str.strip()
        ts_hkt, ts_utc = to_hkt_and_utc_columns(dt_str, default_tz="Asia/Hong_Kong")
    elif "date" in src.columns:
        ts_hkt, ts_utc = to_hkt_and_utc_columns(src["date"], default_tz="Asia/Hong_Kong")
    elif "timestamp_utc" in src.columns:
        ts_hkt, ts_utc = to_hkt_and_utc_columns(src["timestamp_utc"], default_tz="UTC")
    else:
        ts_hkt, ts_utc = to_hkt_and_utc_columns(src["ingested_hkt"], default_tz="Asia/Hong_Kong")

    seg_col = _find_col(src, "segment_id", "SEGMENT_ID")
    spd_col = _find_col(src, "speed", "SPEED")
    val_col = _find_col(src, "valid", "VALID")
    irn_col = _find_col(src, "irn_version", "IRN_VERSION")

    out = pd.DataFrame(
        {
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "segment_id": src[seg_col].astype("string").str.strip() if seg_col else pd.Series(pd.NA, index=src.index, dtype="string"),
            "speed": parse_numeric_series(src[spd_col]) if spd_col else pd.Series(np.nan, index=src.index, dtype="float64"),
            "valid": parse_bool_series(src[val_col]) if val_col else pd.Series(pd.NA, index=src.index, dtype="boolean"),
            "irn_version": src[irn_col].astype("string").str.strip() if irn_col else pd.Series(pd.NA, index=src.index, dtype="string"),
        },
        index=src.index,
    )
    return _attach_ingested(out, src)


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
    return normalize_traffic_speed(pd.DataFrame(rows))


# --- hk-traffic-news ---
def normalize_traffic_news(df: pd.DataFrame) -> pd.DataFrame:
    """Drop all *_CN duplicate columns and output clean English snake_case with float64 coordinates."""
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)

    ts_col = _find_col(src, "timestamp_hkt", "ANNOUNCEMENT_DATE", "ingested_hkt")
    ts_hkt, ts_utc = to_hkt_and_utc_columns(src[ts_col], default_tz="Asia/Hong_Kong")

    def _str_col(*cands: str) -> pd.Series:
        c = _find_col(src, *cands)
        if c is None:
            return pd.Series(pd.NA, index=src.index, dtype="string")
        return src[c].astype("string").str.strip()

    def _num_col(*cands: str) -> pd.Series:
        c = _find_col(src, *cands)
        if c is None:
            return pd.Series(np.nan, index=src.index, dtype="float64")
        return parse_numeric_series(src[c])

    out = pd.DataFrame(
        {
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "incident_id": _str_col("incident_id", "ID"),
            "incident_number": _str_col("incident_number", "INCIDENT_NUMBER"),
            "incident_heading": _str_col("incident_heading", "INCIDENT_HEADING_EN"),
            "incident_detail": _str_col("incident_detail", "INCIDENT_DETAIL_EN"),
            "location": _str_col("location", "LOCATION_EN"),
            "district": _str_col("district", "DISTRICT_EN"),
            "direction": _str_col("direction", "DIRECTION_EN"),
            "incident_status": _str_col("incident_status", "INCIDENT_STATUS_EN"),
            "near_landmark": _str_col("near_landmark", "NEAR_LANDMARK_EN"),
            "between_landmark": _str_col("between_landmark", "BETWEEN_LANDMARK_EN"),
            "content": _str_col("content", "CONTENT_EN"),
            "latitude": _num_col("latitude", "LATITUDE"),
            "longitude": _num_col("longitude", "LONGITUDE"),
        },
        index=src.index,
    )
    return _attach_ingested(out, src)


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
    return normalize_traffic_news(pd.DataFrame(rows))


# --- hk-carpark-vacancy ---
def normalize_carpark_vacancy(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)
    ts_col = _find_col(src, "timestamp_hkt", "lastupdate", "timestamp_utc")
    ts_hkt, ts_utc = to_hkt_and_utc_columns(src[ts_col], default_tz="Asia/Hong_Kong")
    out = pd.DataFrame(
        {
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "park_id": src[_find_col(src, "park_id")].astype("string").str.strip(),
            "vacancy_type": src[_find_col(src, "vacancy_type")].astype("string").str.strip(),
            "vacancy": parse_numeric_series(src[_find_col(src, "vacancy")]),
            "vacancy_ev": parse_numeric_series(src[_find_col(src, "vacancy_ev")]),
            "vacancy_dis": parse_numeric_series(src[_find_col(src, "vacancy_dis")]),
        },
        index=src.index,
    )
    return out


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
    df = normalize_carpark_vacancy(df)
    return df.dropna(subset=["timestamp_hkt", "park_id"]).reset_index(drop=True)


def fetch_carpark_vacancy(session: requests.Session) -> pd.DataFrame:
    resp = session.get(CARPARK_URL, timeout=(10, 25))
    resp.raise_for_status()
    return parse_carpark_payload(resp.json())


# --- hk-border-waiting ---
def normalize_border_waiting(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)
    ts_col = _find_col(src, "timestamp_hkt", "ingested_hkt", "ingested_utc")
    if ts_col is not None:
        default_tz = "UTC" if ts_col.lower() == "ingested_utc" else "Asia/Hong_Kong"
        ts_hkt, ts_utc = to_hkt_and_utc_columns(src[ts_col], default_tz=default_tz)
    else:
        ts_hkt = pd.Series(pd.NA, index=src.index, dtype="string")
        ts_utc = pd.Series(pd.NaT, index=src.index, dtype="datetime64[us, UTC]")

    arr_col = _find_col(src, "arr_queue", "arrQueue")
    dep_col = _find_col(src, "dep_queue", "depQueue")
    out = pd.DataFrame(
        {
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "passenger_type": src[_find_col(src, "passenger_type")].astype("string").str.strip(),
            "control_point": src[_find_col(src, "control_point")].astype("string").str.strip(),
            "arr_queue": parse_int_series(src[arr_col], allow_nullable=True) if arr_col else pd.Series(pd.NA, index=src.index, dtype="Int64"),
            "dep_queue": parse_int_series(src[dep_col], allow_nullable=True) if dep_col else pd.Series(pd.NA, index=src.index, dtype="Int64"),
        },
        index=src.index,
    )
    return _attach_ingested(out, src)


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


FEED_CONFIGS: Dict[str, Dict[str, Any]] = {
    "hk-mtr-status": {
        "normalizer": normalize_mtr_status,
        "pk_cols": ["timestamp_hkt", "line"],
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "line": "string",
            "probe_station": "string",
            "api_status": "string",
            "is_delay": "boolean",
            "message": "string",
            "curr_time": "string",
            "up_next_min": "float64",
            "down_next_min": "float64",
        },
    },
    "hk-journey-time": {
        "normalizer": normalize_journey_time,
        "pk_cols": ["timestamp_hkt", "location_id", "destination_id"],
        "sort_by_pk": True,
        "assert_unique_pk": True,
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "location_id": "string",
            "destination_id": "string",
            "journey_type": "string",
            "journey_minutes": "float64",
            "colour_id": "Int64",
        },
    },
    "hk-traffic-speed": {
        "normalizer": normalize_traffic_speed,
        "pk_cols": ["timestamp_hkt", "segment_id"],
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "segment_id": "string",
            "speed": "float64",
            "valid": "boolean",
            "irn_version": "string",
        },
    },
    "hk-traffic-news": {
        "normalizer": normalize_traffic_news,
        "pk_cols": ["incident_id", "incident_number", "timestamp_hkt"],
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "incident_id": "string",
            "incident_number": "string",
            "incident_heading": "string",
            "incident_detail": "string",
            "location": "string",
            "district": "string",
            "direction": "string",
            "incident_status": "string",
            "near_landmark": "string",
            "between_landmark": "string",
            "content": "string",
            "latitude": "float64",
            "longitude": "float64",
        },
    },
    "hk-carpark-vacancy": {
        "normalizer": normalize_carpark_vacancy,
        "pk_cols": ["timestamp_hkt", "park_id", "vacancy_type"],
        "sort_by_pk": True,
        "assert_unique_pk": True,
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "park_id": "string",
            "vacancy_type": "string",
            "vacancy": "float64",
            "vacancy_ev": "float64",
            "vacancy_dis": "float64",
        },
    },
    "hk-border-waiting": {
        "normalizer": normalize_border_waiting,
        "pk_cols": ["timestamp_hkt", "passenger_type", "control_point"],
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "passenger_type": "string",
            "control_point": "string",
            "arr_queue": "Int64",
            "dep_queue": "Int64",
        },
    },
}


def run_self_test() -> None:
    row = parse_mtr_probe(
        "TKL",
        "TKO",
        {"status": 1, "isdelay": "N", "message": "successful", "curr_time": "2026-12-06 21:00:00", "data": {"TKL-TKO": {"UP": [{"ttnt": "2"}], "DOWN": [{"ttnt": "4"}]}}},
        "2026-12-06T21:00:00+08:00",
    )
    df_mtr = normalize_mtr_status(pd.DataFrame([row]))
    assert bool(df_mtr.loc[0, "is_delay"]) is False and df_mtr.loc[0, "up_next_min"] == 2.0 and df_mtr.loc[0, "down_next_min"] == 4.0

    df_spd = normalize_traffic_speed(
        pd.DataFrame([{"date": "2026-12-05", "time": "15:59:00", "irn_version": "20221210", "segment_id": "103495", "speed": "67.6", "valid": "Y"}])
    )
    assert df_spd["speed"].dtype == "float64" and df_spd.loc[0, "speed"] == 67.6
    assert bool(df_spd.loc[0, "valid"]) is True
    assert df_spd.loc[0, "timestamp_hkt"] == "2026-12-05T15:59:00+08:00"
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
        cfg = FEED_CONFIGS[feed]
        normalizer: Callable[[pd.DataFrame], pd.DataFrame] = cfg["normalizer"]
        try:
            if feed == "hk-journey-time":
                df = fetch_journey_time(session)
                if df.empty:
                    raise ValueError("Parsed 0 journey time rows.")
            elif feed == "hk-carpark-vacancy":
                df = fetch_carpark_vacancy(session)
                if df.empty:
                    raise ValueError("Parsed 0 carpark rows.")
            elif feed == "hk-mtr-status":
                df = fetch_mtr_status(session, now_hkt)
            elif feed == "hk-traffic-speed":
                df = fetch_traffic_speed(session)
            elif feed == "hk-traffic-news":
                df = fetch_traffic_news(session)
            elif feed == "hk-border-waiting":
                df = fetch_border_waiting(session)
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

            if feed not in ("hk-journey-time", "hk-carpark-vacancy"):
                df["ingested_utc"] = run_utc_str
                df["ingested_hkt"] = run_hkt_str

            total = sync_monthly_parquet_to_hf(
                new_df=df,
                repo_id=repo_id,
                month_str=month_str,
                pk_cols=cfg["pk_cols"],
                enforce_dtypes=cfg["dtypes"],
                normalizer=normalizer,
                sort_by_pk=bool(cfg.get("sort_by_pk", False)),
                assert_unique_pk=bool(cfg.get("assert_unique_pk", False)),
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
