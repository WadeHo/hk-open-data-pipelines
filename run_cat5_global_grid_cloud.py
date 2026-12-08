"""Category 5 — Global Power Grids, Cloud Outages & Space Weather (6 Hourly Feeds).

Feeds:
  - sg-nea-wbgt             (Singapore NEA WBGT & Air Temperature)
  - jp-tepco-grid           (Japan TEPCO Regional Power Grid Demand)
  - uk-grid-carbon          (UK National Grid Carbon Intensity & Fuel Mix)
  - global-cloud-incidents  (GCP + Cloudflare + GitHub + Azure + AWS)
  - noaa-space-weather      (NOAA SWPC Kp-index & 1-min solar wind)
  - tw-taipower-generation  (Taiwan Taipower unit generation — English snake_case, Soft-fail)
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import re
import sys
import traceback
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List

import numpy as np
import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from hf_sync import (
    drop_cjk_and_unnamed_cols,
    parse_numeric_series,
    sync_monthly_parquet_to_hf,
    to_hkt_and_utc_columns,
)

HKT = timezone(timedelta(hours=8))
LOG_PATH = Path("quality_log_cat5_global_grid_cloud.csv")
SOFT_FAIL_FEEDS = {"tw-taipower-generation"}

SG_WBGT_URL = "https://api-open.data.gov.sg/v2/real-time/api/weather?api=wbgt"
SG_TEMP_URL = "https://api-open.data.gov.sg/v2/real-time/api/air-temperature"
TW_TAIPOWER_URL = "https://service.taipower.com.tw/data/opendata/apply/file/d006001/001.json"
JP_TEPCO_URL = "https://www.tepco.co.jp/forecast/html/images/juyo-d1-j.csv"
UK_INTENSITY_URL = "https://api.carbonintensity.org.uk/intensity"
UK_GENERATION_URL = "https://api.carbonintensity.org.uk/generation"
GCP_INCIDENTS_URL = "https://status.cloud.google.com/incidents.json"
CF_INCIDENTS_URL = "https://www.cloudflarestatus.com/api/v2/incidents.json"
GH_INCIDENTS_URL = "https://www.githubstatus.com/api/v2/incidents.json"
AZURE_RSS_URL = "https://azure.status.microsoft/en-us/status/feed/"
AWS_RSS_URL = "https://status.aws.amazon.com/rss/all.rss"
NOAA_KP_URL = "https://services.swpc.noaa.gov/products/noaa-planetary-k-index.json"
NOAA_WIND_URL = "https://services.swpc.noaa.gov/json/rtsw/rtsw_wind_1m.json"

ALL_FEEDS = [
    "sg-nea-wbgt",
    "jp-tepco-grid",
    "uk-grid-carbon",
    "global-cloud-incidents",
    "noaa-space-weather",
    "tw-taipower-generation",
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


# --- sg-nea-wbgt ---
def normalize_sg_nea_wbgt(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)
    ts_col = _find_col(src, "timestamp_hkt", "timestamp", "ingested_hkt")
    ts_hkt, ts_utc = to_hkt_and_utc_columns(src[ts_col], default_tz="Asia/Singapore")
    out = pd.DataFrame(
        {
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "metric_type": src[_find_col(src, "metric_type")].astype("string").str.strip(),
            "station_id": src[_find_col(src, "station_id")].astype("string").str.strip(),
            "station_name": src[_find_col(src, "station_name")].astype("string").str.strip(),
            "value": parse_numeric_series(src[_find_col(src, "value")]),
            "heat_stress": src[_find_col(src, "heat_stress")].astype("string").str.strip() if _find_col(src, "heat_stress") else pd.Series("", index=src.index, dtype="string"),
        },
        index=src.index,
    )
    return _attach_ingested(out, src)


def fetch_sg_nea_wbgt(session: requests.Session) -> pd.DataFrame:
    rows = []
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
                "value": r.get("wbgt"),
                "heat_stress": str(r.get("heatStress", "")),
            })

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
                "value": item.get("value"),
                "heat_stress": "",
            })
    return normalize_sg_nea_wbgt(pd.DataFrame(rows))


# --- tw-taipower-generation ---
def normalize_tw_taipower(df: pd.DataFrame) -> pd.DataFrame:
    """Translate Traditional Chinese Taipower headers to clean English snake_case & float64 MW/pct."""
    if df is None or df.empty:
        return pd.DataFrame()
    # Map BEFORE dropping CJK headers so legacy Chinese columns are preserved cleanly
    col_map = {
        "機組類型": "fuel_type",
        "機組名稱": "unit_name",
        "裝置容量(MW)": "installed_capacity_mw",
        "淨發電量(MW)": "net_generation_mw",
        "淨發電量/裝置容量比(%)": "utilization_pct",
        "備註": "remark",
        "col_0": "fuel_type",
        "col_1": "unit_name",
        "col_2": "installed_capacity_mw",
        "col_3": "net_generation_mw",
        "col_4": "utilization_pct",
        "col_5": "remark",
    }
    src = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns}).copy()
    src = src.loc[:, ~src.columns.duplicated()]
    src = drop_cjk_and_unnamed_cols(src)

    ts_col = _find_col(src, "timestamp_hkt", "snapshot_hkt", "ingested_hkt")
    ts_hkt, ts_utc = to_hkt_and_utc_columns(src[ts_col], default_tz="Asia/Taipei")

    def _s(col: str) -> pd.Series:
        c = _find_col(src, col)
        return src[c].astype("string").str.strip() if c else pd.Series("", index=src.index, dtype="string")

    def _n(col: str) -> pd.Series:
        c = _find_col(src, col)
        return parse_numeric_series(src[c]) if c else pd.Series(np.nan, index=src.index, dtype="float64")

    out = pd.DataFrame(
        {
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "fuel_type": _s("fuel_type"),
            "unit_name": _s("unit_name"),
            "installed_capacity_mw": _n("installed_capacity_mw"),
            "net_generation_mw": _n("net_generation_mw"),
            "utilization_pct": _n("utilization_pct"),
            "remark": _s("remark"),
        },
        index=src.index,
    )
    return _attach_ingested(out, src)


def parse_tw_taipower_bytes(raw_bytes: bytes, now_hkt: datetime) -> pd.DataFrame:
    payload = json.loads(raw_bytes.decode("utf-8-sig"))
    snap_time = now_hkt.strftime("%Y-%m-%dT%H:00:00+08:00")
    if isinstance(payload, list):
        df = pd.DataFrame(payload)
        df["snapshot_hkt"] = snap_time
        return normalize_tw_taipower(df)
    if isinstance(payload, dict):
        ts = str(payload.get("datetime") or payload.get("") or snap_time).strip() or snap_time
        records = payload.get("aaData") or payload.get("dataset") or []
        if records and isinstance(records[0], dict):
            df = pd.DataFrame(records)
            df["snapshot_hkt"] = ts
            return normalize_tw_taipower(df)
        if records and isinstance(records[0], list):
            rows = [{"snapshot_hkt": ts, **{f"col_{i}": str(v) for i, v in enumerate(r)}} for r in records]
            return normalize_tw_taipower(pd.DataFrame(rows))
    return pd.DataFrame()


def fetch_tw_taipower(session: requests.Session, now_hkt: datetime) -> pd.DataFrame:
    resp = session.get(TW_TAIPOWER_URL, timeout=(10, 30))
    resp.raise_for_status()
    return parse_tw_taipower_bytes(resp.content, now_hkt)


# --- jp-tepco-grid ---
def normalize_jp_tepco(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)

    if "timestamp_hkt" in src.columns:
        ts_hkt, ts_utc = to_hkt_and_utc_columns(src["timestamp_hkt"], default_tz="Asia/Hong_Kong")
    else:
        dt_jst = src["date_jst"].astype("string").str.strip() + " " + src["time_jst"].astype("string").str.strip()
        ts_hkt, ts_utc = to_hkt_and_utc_columns(dt_jst, default_tz="Asia/Tokyo")

    out = pd.DataFrame(
        {
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "grid_area": src["grid_area"].astype("string").str.strip() if "grid_area" in src.columns else pd.Series("TEPCO", index=src.index, dtype="string"),
            "date_jst": src["date_jst"].astype("string").str.strip() if "date_jst" in src.columns else pd.Series("", index=src.index, dtype="string"),
            "time_jst": src["time_jst"].astype("string").str.strip() if "time_jst" in src.columns else pd.Series("", index=src.index, dtype="string"),
            "actual_demand_10mw": parse_numeric_series(src["actual_demand_10mw"]),
            "forecast_demand_10mw": parse_numeric_series(src["forecast_demand_10mw"]),
            "usage_rate_pct": parse_numeric_series(src["usage_rate_pct"]),
            "supply_capacity_10mw": parse_numeric_series(src["supply_capacity_10mw"]),
        },
        index=src.index,
    )
    return _attach_ingested(out, src)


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
    return normalize_jp_tepco(pd.DataFrame(rows))


# --- uk-grid-carbon ---
UK_FUEL_COLS = [
    "biomass_pct",
    "coal_pct",
    "imports_pct",
    "gas_pct",
    "nuclear_pct",
    "other_pct",
    "hydro_pct",
    "solar_pct",
    "wind_pct",
]


def normalize_uk_grid_carbon(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)
    ts_col = _find_col(src, "from_utc", "timestamp_utc", "timestamp_hkt")
    ts_hkt, ts_utc = to_hkt_and_utc_columns(src[ts_col], default_tz="UTC")

    data: Dict[str, Any] = {
        "timestamp_hkt": ts_hkt,
        "timestamp_utc": ts_utc,
        "from_utc": src["from_utc"].astype("string").str.strip() if "from_utc" in src.columns else pd.Series("", index=src.index, dtype="string"),
        "to_utc": src["to_utc"].astype("string").str.strip() if "to_utc" in src.columns else pd.Series("", index=src.index, dtype="string"),
        "intensity_forecast_gco2_kwh": parse_numeric_series(src["intensity_forecast_gco2_kwh"]),
        "intensity_actual_gco2_kwh": parse_numeric_series(src["intensity_actual_gco2_kwh"]),
        "intensity_index": src["intensity_index"].astype("string").str.strip() if "intensity_index" in src.columns else pd.Series("", index=src.index, dtype="string"),
    }
    extra_pct_cols = [c for c in src.columns if str(c).endswith("_pct") and c not in UK_FUEL_COLS]
    for fc in UK_FUEL_COLS + extra_pct_cols:
        if fc in src.columns:
            data[fc] = parse_numeric_series(src[fc])
        else:
            data[fc] = pd.Series(np.nan, index=src.index, dtype="float64")

    out = pd.DataFrame(data, index=src.index)
    return _attach_ingested(out, src)


def parse_uk_grid(intensity_payload: Dict[str, Any], gen_payload: Dict[str, Any]) -> pd.DataFrame:
    i_data = (intensity_payload.get("data") or [{}])[0]
    g_data = gen_payload.get("data") or {}
    inten = i_data.get("intensity") or {}
    row: Dict[str, Any] = {
        "from_utc": str(i_data.get("from") or g_data.get("from") or ""),
        "to_utc": str(i_data.get("to") or g_data.get("to") or ""),
        "intensity_forecast_gco2_kwh": pd.to_numeric(inten.get("forecast"), errors="coerce"),
        "intensity_actual_gco2_kwh": pd.to_numeric(inten.get("actual"), errors="coerce"),
        "intensity_index": str(inten.get("index", "")),
    }
    for fuel in g_data.get("generationmix") or []:
        if isinstance(fuel, dict) and fuel.get("fuel"):
            key = f"{str(fuel['fuel']).strip().lower()}_pct"
            row[key] = pd.to_numeric(fuel.get("perc"), errors="coerce")
    return normalize_uk_grid_carbon(pd.DataFrame([row])) if row["from_utc"] else pd.DataFrame()


def fetch_uk_grid_carbon(session: requests.Session) -> pd.DataFrame:
    r_i = session.get(UK_INTENSITY_URL, timeout=(10, 25))
    r_i.raise_for_status()
    r_g = session.get(UK_GENERATION_URL, timeout=(10, 25))
    r_g.raise_for_status()
    return parse_uk_grid(r_i.json(), r_g.json())


# --- global-cloud-incidents ---
def _to_iso_utc_str(series: pd.Series) -> pd.Series:
    raw = series.astype("string").str.strip()
    _, dt_utc = to_hkt_and_utc_columns(raw, default_tz="UTC")
    iso = dt_utc.dt.strftime("%Y-%m-%dT%H:%M:%SZ").astype("string")
    return iso.where(dt_utc.notna(), raw.fillna(""))


def normalize_cloud_incidents(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)
    upd_raw = src["updated_utc"] if "updated_utc" in src.columns else pd.Series("", index=src.index, dtype="string")
    beg_raw = src["begin_utc"] if "begin_utc" in src.columns else pd.Series("", index=src.index, dtype="string")
    end_raw = src["end_utc"] if "end_utc" in src.columns else pd.Series("", index=src.index, dtype="string")

    ts_hkt, ts_utc = to_hkt_and_utc_columns(upd_raw, default_tz="UTC")
    if ts_utc.isna().any():
        b_hkt, b_utc = to_hkt_and_utc_columns(beg_raw, default_tz="UTC")
        ts_hkt = ts_hkt.fillna(b_hkt)
        ts_utc = ts_utc.fillna(b_utc)
    if ts_utc.isna().any() and "ingested_utc" in src.columns:
        i_hkt, i_utc = to_hkt_and_utc_columns(src["ingested_utc"], default_tz="UTC")
        ts_hkt = ts_hkt.fillna(i_hkt)
        ts_utc = ts_utc.fillna(i_utc)

    def _s(col: str) -> pd.Series:
        return src[col].astype("string").str.strip() if col in src.columns else pd.Series("", index=src.index, dtype="string")

    out = pd.DataFrame(
        {
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "provider": _s("provider"),
            "incident_id": _s("incident_id"),
            "title": _s("title"),
            "status": _s("status"),
            "severity": _s("severity"),
            "service_or_region": _s("service_or_region"),
            "begin_utc": _to_iso_utc_str(beg_raw),
            "end_utc": _to_iso_utc_str(end_raw),
            "updated_utc": _to_iso_utc_str(upd_raw),
        },
        index=src.index,
    )
    return _attach_ingested(out, src)


def _parse_rss_incidents(xml_bytes: bytes, provider: str, limit: int = 30) -> List[Dict[str, Any]]:
    root = ET.fromstring(xml_bytes)
    rows: List[Dict[str, Any]] = []
    for item in root.iter():
        if _strip_ns(item.tag).lower() != "item":
            continue
        rec = {_strip_ns(c.tag).lower(): (c.text or "").strip() for c in item}
        title = rec.get("title", "")
        pub = rec.get("pubdate", "")
        guid = rec.get("guid") or rec.get("link") or f"{provider}:{title[:60]}:{pub}"
        rows.append(
            {
                "provider": provider,
                "incident_id": guid[:160],
                "title": title[:240],
                "status": "rss_notice",
                "severity": "",
                "service_or_region": rec.get("link", "")[:160],
                "begin_utc": pub,
                "end_utc": "",
                "updated_utc": pub,
            }
        )
        if len(rows) >= limit:
            break
    return rows


def fetch_cloud_incidents(session: requests.Session) -> pd.DataFrame:
    rows: List[Dict[str, Any]] = []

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

    # 3. GitHub Status (recent 50)
    try:
        r_gh = session.get(GH_INCIDENTS_URL, timeout=(10, 25))
        r_gh.raise_for_status()
        for inc in r_gh.json().get("incidents", [])[:50]:
            rows.append({
                "provider": "GitHub",
                "incident_id": str(inc.get("id", "")),
                "title": str(inc.get("name", "")),
                "status": str(inc.get("status", "")),
                "severity": str(inc.get("impact", "")),
                "service_or_region": str(inc.get("shortlink", "")),
                "begin_utc": str(inc.get("created_at", "")),
                "end_utc": str(inc.get("resolved_at", "") or ""),
                "updated_utc": str(inc.get("updated_at", "")),
            })
    except Exception as exc:
        print(f"[WARN] GitHub Status fetch skipped: {exc}")

    # 4. Microsoft Azure Status RSS
    try:
        r_az = session.get(AZURE_RSS_URL, timeout=(10, 25))
        r_az.raise_for_status()
        rows.extend(_parse_rss_incidents(r_az.content, "Azure", limit=30))
    except Exception as exc:
        print(f"[WARN] Azure RSS fetch skipped: {exc}")

    # 5. AWS Health RSS
    try:
        r_aws = session.get(AWS_RSS_URL, timeout=(10, 25))
        r_aws.raise_for_status()
        rows.extend(_parse_rss_incidents(r_aws.content, "AWS", limit=30))
    except Exception as exc:
        print(f"[WARN] AWS RSS fetch skipped: {exc}")

    return normalize_cloud_incidents(pd.DataFrame(rows))


# --- noaa-space-weather ---
def normalize_noaa_space_weather(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)
    ts_col = _find_col(src, "time_tag", "timestamp_utc", "timestamp_hkt")
    ts_hkt, ts_utc = to_hkt_and_utc_columns(src[ts_col], default_tz="UTC")
    out = pd.DataFrame(
        {
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "source": src["source"].astype("string").str.strip(),
            "time_tag": src["time_tag"].astype("string").str.strip() if "time_tag" in src.columns else ts_utc.dt.strftime("%Y-%m-%dT%H:%M:%SZ").astype("string"),
            "kp": parse_numeric_series(src["kp"]),
            "a_running": parse_numeric_series(src["a_running"]),
            "proton_speed": parse_numeric_series(src["proton_speed"]),
            "proton_density": parse_numeric_series(src["proton_density"]),
            "proton_temperature": parse_numeric_series(src["proton_temperature"]),
        },
        index=src.index,
    )
    return _attach_ingested(out, src)


def fetch_noaa_space_weather(session: requests.Session) -> pd.DataFrame:
    rows = []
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
                "kp": rec.get("Kp"),
                "a_running": rec.get("a_running"),
                "proton_speed": np.nan,
                "proton_density": np.nan,
                "proton_temperature": np.nan,
            })

    r_w = session.get(NOAA_WIND_URL, timeout=(10, 25))
    r_w.raise_for_status()
    wind_data = r_w.json()
    if isinstance(wind_data, list):
        for item in wind_data[-60:]:
            rows.append({
                "source": "solar_wind_1m",
                "time_tag": str(item.get("time_tag", "")),
                "kp": np.nan,
                "a_running": np.nan,
                "proton_speed": item.get("proton_speed"),
                "proton_density": item.get("proton_density"),
                "proton_temperature": item.get("proton_temperature"),
            })
    return normalize_noaa_space_weather(pd.DataFrame(rows))


FEED_CONFIGS: Dict[str, Dict[str, Any]] = {
    "sg-nea-wbgt": {
        "normalizer": normalize_sg_nea_wbgt,
        "pk_cols": ["metric_type", "timestamp_hkt", "station_id"],
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "metric_type": "string",
            "station_id": "string",
            "station_name": "string",
            "value": "float64",
            "heat_stress": "string",
        },
    },
    "jp-tepco-grid": {
        "normalizer": normalize_jp_tepco,
        "pk_cols": ["grid_area", "timestamp_hkt"],
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "grid_area": "string",
            "date_jst": "string",
            "time_jst": "string",
            "actual_demand_10mw": "float64",
            "forecast_demand_10mw": "float64",
            "usage_rate_pct": "float64",
            "supply_capacity_10mw": "float64",
        },
    },
    "uk-grid-carbon": {
        "normalizer": normalize_uk_grid_carbon,
        "pk_cols": ["from_utc", "to_utc"],
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "from_utc": "string",
            "to_utc": "string",
            "intensity_forecast_gco2_kwh": "float64",
            "intensity_actual_gco2_kwh": "float64",
            "intensity_index": "string",
            **{fc: "float64" for fc in UK_FUEL_COLS},
        },
    },
    "global-cloud-incidents": {
        "normalizer": normalize_cloud_incidents,
        "pk_cols": ["provider", "incident_id", "updated_utc"],
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "provider": "string",
            "incident_id": "string",
            "title": "string",
            "status": "string",
            "severity": "string",
            "service_or_region": "string",
            "begin_utc": "string",
            "end_utc": "string",
            "updated_utc": "string",
        },
    },
    "noaa-space-weather": {
        "normalizer": normalize_noaa_space_weather,
        "pk_cols": ["source", "timestamp_hkt"],
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "source": "string",
            "time_tag": "string",
            "kp": "float64",
            "a_running": "float64",
            "proton_speed": "float64",
            "proton_density": "float64",
            "proton_temperature": "float64",
        },
    },
    "tw-taipower-generation": {
        "normalizer": normalize_tw_taipower,
        "pk_cols": ["timestamp_hkt", "fuel_type", "unit_name"],
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "fuel_type": "string",
            "unit_name": "string",
            "installed_capacity_mw": "float64",
            "net_generation_mw": "float64",
            "utilization_pct": "float64",
            "remark": "string",
        },
    },
}


def run_self_test() -> None:
    df_uk = parse_uk_grid(
        {"data": [{"from": "2026-12-06T12:00Z", "to": "2026-12-06T12:30Z", "intensity": {"forecast": 140, "actual": 135, "index": "moderate"}}]},
        {"data": {"from": "2026-12-06T12:00Z", "to": "2026-12-06T12:30Z", "generationmix": [{"fuel": "wind", "perc": 45.2}, {"fuel": "gas", "perc": 25.1}]}},
    )
    assert len(df_uk) == 1 and df_uk.loc[0, "wind_pct"] == 45.2

    rss_rows = _parse_rss_incidents(
        b"<rss><channel><item><title>Service issue</title><guid>id-1</guid><pubDate>Sun, 06 Dec 2026 12:00:00 GMT</pubDate></item></channel></rss>",
        "AWS",
    )
    assert len(rss_rows) == 1 and rss_rows[0]["provider"] == "AWS"

    bom_payload = '\ufeff{"datetime": "2026-12-07 10:50", "aaData": [["核能", "核三#1", "951.0", "940.0", "98.8%", ""]]}'.encode("utf-8")
    df_tw = parse_tw_taipower_bytes(bom_payload, datetime(2026, 12, 7, 11, 0, tzinfo=HKT))
    assert len(df_tw) == 1 and df_tw.loc[0, "timestamp_hkt"] == "2026-12-07T10:50:00+08:00"
    assert df_tw.loc[0, "installed_capacity_mw"] == 951.0 and df_tw.loc[0, "utilization_pct"] == 98.8
    print("[PASS] Category 5 (Global Grid & Cloud) self-test passed.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Category 5: Global Power Grids, Cloud Outages & Space Weather.")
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
    fetchers: Dict[str, Callable[[requests.Session], pd.DataFrame]] = {
        "sg-nea-wbgt": fetch_sg_nea_wbgt,
        "jp-tepco-grid": fetch_jp_tepco,
        "uk-grid-carbon": fetch_uk_grid_carbon,
        "global-cloud-incidents": fetch_cloud_incidents,
        "noaa-space-weather": fetch_noaa_space_weather,
        "tw-taipower-generation": lambda s: fetch_tw_taipower(s, now_hkt),
    }
    target_feeds = [args.feed] if args.feed else ALL_FEEDS

    failed: List[str] = []
    for feed in target_feeds:
        repo_id = f"{hf_user}/{feed}"
        cfg = FEED_CONFIGS[feed]
        try:
            df = fetchers[feed](session)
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
                pk_cols=cfg["pk_cols"],
                enforce_dtypes=cfg["dtypes"],
                normalizer=cfg["normalizer"],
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
            status = "SOFT_ERROR" if feed in SOFT_FAIL_FEEDS else "ERROR"
            traceback.print_exc()
            append_log({
                "run_utc": run_utc_str,
                "feed": feed,
                "rows_fetched": 0,
                "total_hf_rows": 0,
                "status": status,
                "note": str(exc)[:180],
            })

    hard_failed = [f for f in failed if f not in SOFT_FAIL_FEEDS]
    if hard_failed:
        print(f"Category 5 finished with hard errors in: {hard_failed}")
        sys.exit(1)
    print(f"Category 5 completed. Soft-failed (if any): {failed}")


if __name__ == "__main__":
    main()
