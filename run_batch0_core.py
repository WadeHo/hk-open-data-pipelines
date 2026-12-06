"""Hourly Batch 0 — Core 5 Hong Kong Public Data Pipelines.

Consolidated from the original 5 standalone repositories while preserving their
exact Hugging Face Dataset repo IDs, Parquet schemas, primary keys, and quality
assertions:
  1. hk-microclimate     (HKO regional temp/RH/wind + psychrometrics + ASHRAE A1)
  2. hk-ae-waiting       (HA A&E v2 waiting times across 18 public hospitals)
  3. hk-carpark-vacancy  (TD private car & EV parking vacancy)
  4. hk-journey-time     (TD 2nd-gen cross-harbour & trunk road journey times)
  5. hk-aqhi             (EPD self-healing past-24h AQHI)

Usage:
    python run_batch0_core.py                     # Run all 5 feeds & sync to HF
    python run_batch0_core.py --feed hk-aqhi      # Run a single feed
    python run_batch0_core.py --self-test         # Run offline unit/formula tests
"""

from __future__ import annotations

import argparse
import io
import math
import os
import re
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

from hf_sync import sync_monthly_parquet_to_hf

HKT = timezone(timedelta(hours=8))
LOG_PATH = Path("quality_log_batch0_core.csv")
STANDARD_PRESSURE_KPA = 101.325

HKO_URLS: Dict[str, str] = {
    "temperature": "https://data.weather.gov.hk/weatherAPI/hko_data/regional-weather/latest_1min_temperature.csv",
    "humidity": "https://data.weather.gov.hk/weatherAPI/hko_data/regional-weather/latest_1min_humidity.csv",
    "wind": "https://data.weather.gov.hk/weatherAPI/hko_data/regional-weather/latest_10min_wind.csv",
}
AE_URL = "https://www.ha.org.hk/opendata/aed/aedwtdata2-en.json"
CARPARK_URL = "https://api.data.gov.hk/v1/carpark-info-vacancy?data=vacancy&vehicleTypes=privateCar&lang=en_US"
JOURNEY_URL = "https://resource.data.one.gov.hk/td/jss/Journeytimev2.xml"
AQHI_URL = "https://www.aqhi.gov.hk/epd/ddata/html/out/24aqhi_Eng.xml"

MICROCLIMATE_DTYPES: Dict[str, str] = {
    "timestamp_utc": "string",
    "timestamp_hkt": "string",
    "station_name": "string",
    "dew_point_c": "float64",
    "wet_bulb_c": "float64",
    "enthalpy_kj_kg": "float64",
    "ashrae_a1_recommended": "boolean",
}


def build_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=3,
        backoff_factor=1.5,
        status_forcelist=[429, 500, 502, 503, 504],
    )
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers.update({"User-Agent": "hk-open-data-pipelines/2.0"})
    return session


def _to_hkt_and_utc(series: pd.Series) -> Tuple[pd.Series, pd.Series]:
    dt = pd.to_datetime(series, errors="coerce")
    if dt.dt.tz is None:
        hkt = dt.dt.tz_localize("Asia/Hong_Kong", ambiguous="NaT", nonexistent="NaT")
    else:
        hkt = dt.dt.tz_convert("Asia/Hong_Kong")
    return hkt, hkt.dt.tz_convert("UTC")


def _strip_ns(tag: str) -> str:
    return tag.split("}", 1)[-1] if "}" in tag else tag


def append_log(metrics: Dict[str, Any], log_path: Path = LOG_PATH) -> None:
    row_df = pd.DataFrame([metrics])
    if log_path.exists():
        out = pd.concat([pd.read_csv(log_path), row_df], ignore_index=True)
    else:
        out = row_df
    tmp_path = log_path.with_suffix(".csv.tmp")
    out.to_csv(tmp_path, index=False)
    os.replace(tmp_path, log_path)


# =============================================================================
# 1. hk-microclimate
# =============================================================================
def _normalize_col(df: pd.DataFrame, keyword: str) -> str | None:
    for col in df.columns:
        if keyword in col.strip().lower():
            return col
    return None


def parse_hko_timestamp(series: pd.Series) -> pd.Series:
    cleaned = series.astype(str).str.strip().str.replace(r"\.0$", "", regex=True)
    dt_naive = pd.to_datetime(cleaned, format="%Y%m%d%H%M", errors="coerce")
    return dt_naive.dt.tz_localize("Asia/Hong_Kong")


def parse_temperature_csv(csv_text: str) -> pd.DataFrame:
    df = pd.read_csv(io.StringIO(csv_text))
    df.columns = [c.strip() for c in df.columns]
    dt_col = _normalize_col(df, "date time") or df.columns[0]
    st_col = _normalize_col(df, "station") or df.columns[1]
    val_col = _normalize_col(df, "temperature") or df.columns[2]
    out = pd.DataFrame(
        {
            "timestamp_hkt": parse_hko_timestamp(df[dt_col]),
            "station_name": df[st_col].astype(str).str.strip(),
            "air_temp_c": pd.to_numeric(df[val_col], errors="coerce"),
        }
    )
    return out.dropna(subset=["timestamp_hkt", "station_name"])


def parse_humidity_csv(csv_text: str) -> pd.DataFrame:
    df = pd.read_csv(io.StringIO(csv_text))
    df.columns = [c.strip() for c in df.columns]
    dt_col = _normalize_col(df, "date time") or df.columns[0]
    st_col = _normalize_col(df, "station") or df.columns[1]
    val_col = _normalize_col(df, "humidity") or df.columns[2]
    out = pd.DataFrame(
        {
            "timestamp_hkt": parse_hko_timestamp(df[dt_col]),
            "station_name": df[st_col].astype(str).str.strip(),
            "rel_humidity_pct": pd.to_numeric(df[val_col], errors="coerce"),
        }
    )
    return out.dropna(subset=["timestamp_hkt", "station_name"])


def parse_wind_csv(csv_text: str) -> pd.DataFrame:
    df = pd.read_csv(io.StringIO(csv_text))
    df.columns = [c.strip() for c in df.columns]
    dt_col = _normalize_col(df, "date time") or df.columns[0]
    st_col = _normalize_col(df, "station") or df.columns[1]
    dir_col = _normalize_col(df, "direction")
    spd_col = _normalize_col(df, "mean speed") or _normalize_col(df, "speed")
    gust_col = _normalize_col(df, "gust")
    out = pd.DataFrame(
        {
            "timestamp_hkt": parse_hko_timestamp(df[dt_col]),
            "station_name": df[st_col].astype(str).str.strip(),
            "wind_direction": df[dir_col].astype(str).str.strip() if dir_col else np.nan,
            "wind_speed_kmh": pd.to_numeric(df[spd_col], errors="coerce") if spd_col else np.nan,
            "wind_gust_kmh": pd.to_numeric(df[gust_col], errors="coerce") if gust_col else np.nan,
        }
    )
    return out.dropna(subset=["timestamp_hkt", "station_name"])


def add_psychrometric_features(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    t = out["air_temp_c"].astype(float)
    rh = out["rel_humidity_pct"].astype(float)
    valid = t.notna() & rh.notna() & (rh > 0) & (rh <= 100)

    # 1. Dew Point (Magnus-Tetens, °C)
    a, b = 17.625, 243.04
    gamma = np.where(valid, np.log(rh / 100.0) + (a * t) / (b + t), np.nan)
    dew_point = np.where(valid, (b * gamma) / (a - gamma), np.nan)

    # 2. Wet-Bulb Temperature (Stull 2011, °C)
    wet_bulb = np.where(
        valid,
        t * np.arctan(0.151977 * np.sqrt(rh + 8.313659))
        + np.arctan(t + rh)
        - np.arctan(rh - 1.676331)
        + 0.00391838 * np.power(rh, 1.5) * np.arctan(0.023101 * rh)
        - 4.686035,
        np.nan,
    )

    # 3. Saturation vapor pressure (Tetens, kPa), humidity ratio (g/kg), specific enthalpy (kJ/kg)
    e_s = np.where(valid, 0.61078 * np.exp((17.27 * t) / (t + 237.3)), np.nan)
    e_v = np.where(valid, (rh / 100.0) * e_s, np.nan)
    w_kg_kg = np.where(valid, 0.62198 * e_v / (STANDARD_PRESSURE_KPA - e_v), np.nan)
    enthalpy = np.where(valid, 1.006 * t + w_kg_kg * (2501.0 + 1.86 * t), np.nan)

    # 4. ASHRAE TC 9.9 Recommended Data Center Envelope (18-27°C, DP 5.5-15°C, RH <= 60%)
    ashrae_ok = pd.Series(pd.NA, index=out.index, dtype="boolean")
    ashrae_ok.loc[valid] = (
        (t.loc[valid] >= 18.0)
        & (t.loc[valid] <= 27.0)
        & (pd.Series(dew_point, index=out.index).loc[valid] >= 5.5)
        & (pd.Series(dew_point, index=out.index).loc[valid] <= 15.0)
        & (rh.loc[valid] <= 60.0)
    )

    out["dew_point_c"] = np.round(dew_point, 2)
    out["wet_bulb_c"] = np.round(wet_bulb, 2)
    out["humidity_ratio_g_kg"] = np.round(w_kg_kg * 1000.0, 2)
    out["enthalpy_kj_kg"] = np.round(enthalpy, 2)
    out["ashrae_a1_recommended"] = ashrae_ok
    return out


def merge_hko_feeds(temp_df: pd.DataFrame, hum_df: pd.DataFrame, wind_df: pd.DataFrame) -> pd.DataFrame:
    merged = temp_df.merge(hum_df, on=["timestamp_hkt", "station_name"], how="outer")
    merged = merged.merge(wind_df, on=["timestamp_hkt", "station_name"], how="outer")
    merged["timestamp_utc"] = merged["timestamp_hkt"].dt.tz_convert("UTC")
    merged = add_psychrometric_features(merged)

    cols = [
        "timestamp_hkt",
        "timestamp_utc",
        "station_name",
        "air_temp_c",
        "rel_humidity_pct",
        "wind_direction",
        "wind_speed_kmh",
        "wind_gust_kmh",
        "dew_point_c",
        "wet_bulb_c",
        "humidity_ratio_g_kg",
        "enthalpy_kj_kg",
        "ashrae_a1_recommended",
    ]
    merged = merged[cols].drop_duplicates(subset=["timestamp_hkt", "station_name"], keep="last")
    return merged.sort_values(["timestamp_hkt", "station_name"]).reset_index(drop=True)


def validate_microclimate(df: pd.DataFrame) -> str:
    if df.empty:
        raise ValueError("Merged HKO dataframe is empty.")
    dup_count = int(df.duplicated(subset=["timestamp_hkt", "station_name"]).sum())
    if dup_count != 0:
        raise AssertionError(f"Primary key violation: {dup_count} duplicate rows found.")
    valid_t = df["air_temp_c"].dropna()
    if not valid_t.empty and ((valid_t < 0.0) | (valid_t > 45.0)).any():
        raise AssertionError("Temperature out of physical Hong Kong bounds (0..45 C).")
    valid_rh = df["rel_humidity_pct"].dropna()
    if not valid_rh.empty and ((valid_rh < 0.0) | (valid_rh > 100.0)).any():
        raise AssertionError("Relative humidity out of bounds (0..100%).")

    n_temp = int(df["air_temp_c"].notna().sum())
    n_rh = int(df["rel_humidity_pct"].notna().sum())
    n_psy = int(df["enthalpy_kj_kg"].notna().sum())
    n_ashrae = int(df["ashrae_a1_recommended"].fillna(False).sum())
    return f"temp={n_temp},rh={n_rh},psy={n_psy},ashrae_a1={n_ashrae}"


def fetch_microclimate(session: requests.Session) -> Tuple[pd.DataFrame, str]:
    texts = {}
    for key, url in HKO_URLS.items():
        resp = session.get(url, timeout=(10, 25))
        resp.raise_for_status()
        resp.encoding = "utf-8-sig"
        texts[key] = resp.text
    df = merge_hko_feeds(
        parse_temperature_csv(texts["temperature"]),
        parse_humidity_csv(texts["humidity"]),
        parse_wind_csv(texts["wind"]),
    )
    note = validate_microclimate(df)
    return df, note


# =============================================================================
# 2. hk-ae-waiting
# =============================================================================
def _extract_num(val: Any) -> float:
    if val is None:
        return np.nan
    m = re.search(r"(\d+(?:\.\d+)?)", str(val))
    return float(m.group(1)) if m else np.nan


def parse_ae_payload(payload: Dict[str, Any]) -> pd.DataFrame:
    items = payload.get("waitTime") or payload.get("waitingTime") or []
    if not items and isinstance(payload, list):
        items = payload
    raw_update = payload.get("updateTime") if isinstance(payload, dict) else None
    raw_update = raw_update or datetime.now(timezone.utc).isoformat()

    rows: List[Dict[str, Any]] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        hosp = str(item.get("hospName", "")).strip()
        if not hosp:
            continue
        rows.append(
            {
                "raw_update_time": raw_update,
                "hospital_name": hosp,
                "t1wt": str(item.get("t1wt", "")).strip(),
                "manage_t1": str(item.get("manageT1case", "")).strip(),
                "t2wt": str(item.get("t2wt", "")).strip(),
                "manage_t2": str(item.get("manageT2case", "")).strip(),
                "t3_p50_raw": str(item.get("t3p50", "")).strip(),
                "t3_p50_min": _extract_num(item.get("t3p50")),
                "t3_p95_raw": str(item.get("t3p95", "")).strip(),
                "t3_p95_min": _extract_num(item.get("t3p95")),
                "t45_p50_raw": str(item.get("t45p50", "")).strip(),
                "t45_p50_hr": _extract_num(item.get("t45p50")),
                "t45_p95_raw": str(item.get("t45p95", "")).strip(),
                "t45_p95_hr": _extract_num(item.get("t45p95")),
            }
        )

    df = pd.DataFrame(rows)
    if df.empty:
        return df

    parsed = pd.to_datetime(df["raw_update_time"], dayfirst=True, format="mixed", errors="coerce")
    if parsed.isna().all():
        parsed = pd.Series([pd.Timestamp.now(tz="Asia/Hong_Kong")] * len(df))
    df["timestamp_hkt"], df["timestamp_utc"] = _to_hkt_and_utc(parsed)

    cols = [
        "timestamp_hkt",
        "timestamp_utc",
        "hospital_name",
        "t1wt",
        "manage_t1",
        "t2wt",
        "manage_t2",
        "t3_p50_raw",
        "t3_p50_min",
        "t3_p95_raw",
        "t3_p95_min",
        "t45_p50_raw",
        "t45_p50_hr",
        "t45_p95_raw",
        "t45_p95_hr",
    ]
    return df[cols].dropna(subset=["timestamp_hkt", "hospital_name"]).reset_index(drop=True)


def fetch_ae_waiting(session: requests.Session) -> Tuple[pd.DataFrame, str]:
    resp = session.get(AE_URL, timeout=(10, 25))
    resp.raise_for_status()
    payload = resp.json()
    df = parse_ae_payload(payload)
    if df.empty:
        keys = list(payload.keys()) if isinstance(payload, dict) else type(payload).__name__
        raise ValueError(f"Parsed 0 A&E rows from {AE_URL}. Top-level structure: {keys}")
    return df, ""


# =============================================================================
# 3. hk-carpark-vacancy
# =============================================================================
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


def fetch_carpark_vacancy(session: requests.Session) -> Tuple[pd.DataFrame, str]:
    resp = session.get(CARPARK_URL, timeout=(10, 25))
    resp.raise_for_status()
    df = parse_carpark_payload(resp.json())
    if df.empty:
        raise ValueError("Parsed 0 carpark rows.")
    return df, ""


# =============================================================================
# 4. hk-journey-time
# =============================================================================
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


def fetch_journey_time(session: requests.Session) -> Tuple[pd.DataFrame, str]:
    resp = session.get(JOURNEY_URL, timeout=(10, 25))
    resp.raise_for_status()
    resp.encoding = resp.apparent_encoding or "utf-8"
    df = parse_journey_xml(resp.text)
    if df.empty:
        raise ValueError("Parsed 0 journey time rows.")
    return df, ""


# =============================================================================
# 5. hk-aqhi
# =============================================================================
def parse_aqhi_xml(xml_text: str) -> pd.DataFrame:
    root = ET.fromstring(xml_text)
    rows = []
    for elem in root.iter():
        if _strip_ns(elem.tag).lower() == "item":
            rec = {_strip_ns(c.tag).lower(): (c.text or "").strip() for c in elem}
            station = rec.get("stationname") or rec.get("station")
            dt_str = rec.get("datetime") or rec.get("date")
            aqhi_raw = rec.get("aqhi")
            if station and dt_str and aqhi_raw is not None:
                rows.append(
                    {
                        "raw_dt": dt_str,
                        "station_name": station,
                        "station_type": rec.get("type", ""),
                        "aqhi_raw": aqhi_raw,
                        "aqhi_num": 11.0 if aqhi_raw == "10+" else pd.to_numeric(aqhi_raw, errors="coerce"),
                    }
                )
    df = pd.DataFrame(rows)
    if df.empty:
        return df
    df["timestamp_hkt"], df["timestamp_utc"] = _to_hkt_and_utc(df["raw_dt"])
    return df[
        ["timestamp_hkt", "timestamp_utc", "station_name", "station_type", "aqhi_raw", "aqhi_num"]
    ].dropna(subset=["timestamp_hkt", "station_name"]).reset_index(drop=True)


def fetch_aqhi(session: requests.Session) -> Tuple[pd.DataFrame, str]:
    resp = session.get(AQHI_URL, timeout=(10, 25))
    resp.raise_for_status()
    resp.encoding = resp.apparent_encoding or "utf-8"
    df = parse_aqhi_xml(resp.text)
    if df.empty:
        raise ValueError("Parsed 0 AQHI rows.")
    return df, ""


# =============================================================================
# Feed Registry (preserves exact HF Dataset repo IDs & PKs)
# =============================================================================
FEEDS: Dict[str, Dict[str, Any]] = {
    "hk-microclimate": {
        "fetcher": fetch_microclimate,
        "pk_cols": ["timestamp_hkt", "station_name"],
        "enforce_dtypes": MICROCLIMATE_DTYPES,
    },
    "hk-ae-waiting": {
        "fetcher": fetch_ae_waiting,
        "pk_cols": ["timestamp_hkt", "hospital_name"],
        "enforce_dtypes": None,
    },
    "hk-carpark-vacancy": {
        "fetcher": fetch_carpark_vacancy,
        "pk_cols": ["timestamp_hkt", "park_id", "vacancy_type"],
        "enforce_dtypes": None,
    },
    "hk-journey-time": {
        "fetcher": fetch_journey_time,
        "pk_cols": ["timestamp_hkt", "location_id", "destination_id"],
        "enforce_dtypes": None,
    },
    "hk-aqhi": {
        "fetcher": fetch_aqhi,
        "pk_cols": ["timestamp_hkt", "station_name"],
        "enforce_dtypes": None,
    },
}


# =============================================================================
# Offline Self-Test (all 5 feeds)
# =============================================================================
def run_self_test() -> None:
    # 1. hk-microclimate
    sample_temp = (
        "Date time,Automatic Weather Station,Air Temperature(degree Celsius)\n"
        "202612050000,Tseung Kwan O,22.0\n"
        "202612050000,Chek Lap Kok,24.5\n"
        "202612050000,HK Observatory,29.0\n"
    )
    sample_hum = (
        "Date time,Automatic Weather Station,Relative Humidity(percent)\n"
        "202612050000,Tseung Kwan O,50\n"
        "202612050000,Chek Lap Kok,82\n"
        "202612050000,HK Observatory,85\n"
    )
    sample_wind = (
        "Date time,Automatic Weather Station,10-Minute Mean Wind Direction(Compass points),"
        "10-Minute Mean Speed(km/hour),10-Minute Maximum Gust(km/hour)\n"
        "202612050000,Tseung Kwan O,Northeast,12,21\n"
        "202612050000,Chek Lap Kok,East,18,29\n"
    )
    df_mc = merge_hko_feeds(
        parse_temperature_csv(sample_temp),
        parse_humidity_csv(sample_hum),
        parse_wind_csv(sample_wind),
    )
    note_mc = validate_microclimate(df_mc)
    tko = df_mc.loc[df_mc["station_name"] == "Tseung Kwan O"].iloc[0]
    hko = df_mc.loc[df_mc["station_name"] == "HK Observatory"].iloc[0]
    assert math.isclose(tko["dew_point_c"], 11.09, abs_tol=0.15)
    assert bool(tko["ashrae_a1_recommended"]) is True
    assert bool(hko["ashrae_a1_recommended"]) is False
    print(f"[PASS] hk-microclimate ({len(df_mc)} rows; {note_mc})")

    # 2. hk-ae-waiting
    df_ae = parse_ae_payload(
        {
            "waitTime": [
                {
                    "hospName": "Queen Mary Hospital",
                    "t1wt": "0 minute",
                    "manageT1case": "Y",
                    "t2wt": "less than 15 minutes",
                    "manageT2case": "Y",
                    "t3p50": "25 minutes",
                    "t3p95": "68 minutes",
                    "t45p50": "1.5 hours",
                    "t45p95": "4.0 hours",
                }
            ],
            "updateTime": "5/12/2026 12:45AM",
        }
    )
    assert len(df_ae) == 1 and df_ae.loc[0, "t3_p50_min"] == 25.0 and df_ae.loc[0, "t45_p95_hr"] == 4.0
    print(f"[PASS] hk-ae-waiting ({len(df_ae)} rows)")

    # 3. hk-carpark-vacancy
    df_cp = parse_carpark_payload(
        {
            "results": [
                {
                    "park_Id": "tdc123",
                    "privateCar": [
                        {"vacancy_type": "A", "vacancy": 42, "vacancyEV": 4, "vacancyDIS": 2, "lastupdate": "2026-12-05 00:30:00"}
                    ],
                }
            ]
        }
    )
    assert len(df_cp) == 1 and df_cp.loc[0, "vacancy_ev"] == 4
    print(f"[PASS] hk-carpark-vacancy ({len(df_cp)} rows)")

    # 4. hk-journey-time
    df_jt = parse_journey_xml(
        """<?xml version="1.0" encoding="UTF-8"?>
        <jtis_journey_list><jtis_journey_time>
          <LOCATION_ID>H1</LOCATION_ID><DESTINATION_ID>CH</DESTINATION_ID>
          <CAPTURE_DATE>2026-12-05T00:30:00</CAPTURE_DATE>
          <JOURNEY_TYPE>1</JOURNEY_TYPE><JOURNEY_DATA>14</JOURNEY_DATA><COLOUR_ID>3</COLOUR_ID>
        </jtis_journey_time></jtis_journey_list>"""
    )
    assert len(df_jt) == 1 and df_jt.loc[0, "journey_minutes"] == 14
    print(f"[PASS] hk-journey-time ({len(df_jt)} rows)")

    # 5. hk-aqhi
    df_aq = parse_aqhi_xml(
        """<?xml version="1.0" encoding="UTF-8"?>
        <AQHI24HrReport>
          <item><type>General Stations</type><StationName>Central/Western</StationName><DateTime>2026-12-05 00:00</DateTime><aqhi>4</aqhi></item>
          <item><type>Roadside Stations</type><StationName>Causeway Bay</StationName><DateTime>2026-12-05 00:00</DateTime><aqhi>10+</aqhi></item>
        </AQHI24HrReport>"""
    )
    assert len(df_aq) == 2 and float(df_aq.loc[df_aq["station_name"] == "Causeway Bay", "aqhi_num"].iloc[0]) == 11.0
    print(f"[PASS] hk-aqhi ({len(df_aq)} rows)")

    print("ALL 5 BATCH 0 CORE SELF-TESTS PASSED.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Batch 0 Core 5 HK public data feeds.")
    parser.add_argument("--feed", choices=list(FEEDS.keys()), help="Run only one feed.")
    parser.add_argument("--self-test", action="store_true", help="Run offline self-tests for all 5 feeds.")
    args = parser.parse_args()

    if args.self_test:
        run_self_test()
        return

    hf_user = os.environ.get("HF_USERNAME", "WadeHo")
    now_utc = datetime.now(timezone.utc)
    now_hkt = now_utc.astimezone(HKT)
    month_str = now_hkt.strftime("%Y-%m")
    run_utc_str = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")

    session = build_session()
    target_feeds = [args.feed] if args.feed else list(FEEDS.keys())

    failed: List[str] = []
    for feed in target_feeds:
        cfg = FEEDS[feed]
        repo_id = f"{hf_user}/{feed}"
        fetcher: Callable[[requests.Session], Tuple[pd.DataFrame, str]] = cfg["fetcher"]
        try:
            df, note = fetcher(session)
            if df.empty:
                raise ValueError(f"Hard Fail: {feed} returned 0 rows.")

            total = sync_monthly_parquet_to_hf(
                new_df=df,
                repo_id=repo_id,
                month_str=month_str,
                pk_cols=cfg["pk_cols"],
                enforce_dtypes=cfg["enforce_dtypes"],
                sort_by_pk=True,
                assert_unique_pk=True,
            )
            append_log(
                {
                    "run_utc": run_utc_str,
                    "feed": feed,
                    "rows_fetched": int(len(df)),
                    "total_hf_rows": int(total),
                    "status": "OK",
                    "note": note,
                }
            )
        except Exception as exc:
            failed.append(feed)
            traceback.print_exc()
            append_log(
                {
                    "run_utc": run_utc_str,
                    "feed": feed,
                    "rows_fetched": 0,
                    "total_hf_rows": 0,
                    "status": "ERROR",
                    "note": str(exc)[:180],
                }
            )

    if failed:
        print(f"Batch 0 Core finished with errors in: {failed}")
        sys.exit(1)
    print("Batch 0 Core completed successfully for all 5 feeds.")


if __name__ == "__main__":
    main()
