"""Category 1 — Hong Kong Weather, Microclimate & Air Environment (11 Hourly Feeds).

Feeds:
  - hk-microclimate      (HKO temp/RH/wind + psychrometrics + ASHRAE A1)
  - hk-rainfall          (HKO rhrread regional hourly rainfall)
  - hk-visibility        (HKO 10-min mean visibility CSV)
  - hk-solar-uv          (HKO 1-min solar radiation CSV)
  - hk-lightning         (HKO hourly lightning count CSV — English snake_case only)
  - hk-tide              (HKO tidal height CSV)
  - hk-pressure          (HKO 1-min mean sea level pressure CSV)
  - hk-heat-index        (HKO 10-min Hong Kong Heat Index CSV)
  - hk-aqhi              (EPD past-24h AQHI XML)
  - hk-epd-pollutants    (EPD past-24h raw pollutant concentrations XML)
  - hk-weather-warnings  (HKO active weather warning summary JSON)
"""

from __future__ import annotations

import argparse
import csv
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

from hf_sync import (
    drop_cjk_and_unnamed_cols,
    parse_bool_series,
    parse_int_series,
    parse_numeric_series,
    sync_monthly_parquet_to_hf,
    to_hkt_and_utc_columns,
)

HKT = timezone(timedelta(hours=8))
LOG_PATH = Path("quality_log_cat1_hk_weather_env.csv")
STANDARD_PRESSURE_KPA = 101.325

HKO_URLS = {
    "temperature": "https://data.weather.gov.hk/weatherAPI/hko_data/regional-weather/latest_1min_temperature.csv",
    "humidity": "https://data.weather.gov.hk/weatherAPI/hko_data/regional-weather/latest_1min_humidity.csv",
    "wind": "https://data.weather.gov.hk/weatherAPI/hko_data/regional-weather/latest_10min_wind.csv",
}
HKO_RHRREAD_URL = "https://data.weather.gov.hk/weatherAPI/opendata/weather.php?dataType=rhrread&lang=en"
HKO_WARNSUM_URL = "https://data.weather.gov.hk/weatherAPI/opendata/weather.php?dataType=warnsum&lang=en"
EPD_AQHI_URL = "https://www.aqhi.gov.hk/epd/ddata/html/out/24aqhi_Eng.xml"
EPD_POLLUTANTS_URL = "https://www.aqhi.gov.hk/epd/ddata/html/out/24pc_Eng.xml"

CSV_FEEDS = {
    "hk-visibility": "https://data.weather.gov.hk/weatherAPI/opendata/opendata.php?dataType=LTMV&lang=en&rformat=csv",
    "hk-solar-uv": "https://data.weather.gov.hk/weatherAPI/hko_data/regional-weather/latest_1min_solar.csv",
    "hk-lightning": "https://data.weather.gov.hk/weatherAPI/hko_data/csdi/dataset/latest_hourly_lightning_count_csdi_5.csv",
    "hk-tide": "https://data.weather.gov.hk/weatherAPI/hko_data/tide/ALL_en.csv",
    "hk-pressure": "https://data.weather.gov.hk/weatherAPI/hko_data/regional-weather/latest_1min_pressure.csv",
    "hk-heat-index": "https://data.weather.gov.hk/weatherAPI/hko_data/regional-weather/recent10_10min_hkhi.csv",
}

ALL_FEEDS = [
    "hk-microclimate",
    "hk-rainfall",
    "hk-visibility",
    "hk-solar-uv",
    "hk-lightning",
    "hk-tide",
    "hk-pressure",
    "hk-heat-index",
    "hk-aqhi",
    "hk-epd-pollutants",
    "hk-weather-warnings",
]


def build_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(total=3, backoff_factor=1.5, status_forcelist=[429, 500, 502, 503, 504])
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers.update({"User-Agent": "hk-open-data-pipelines/2.0"})
    return session


def _strip_ns(tag: str) -> str:
    return tag.split("}", 1)[-1] if "}" in tag else tag


def _find_col(df: pd.DataFrame, *candidates: str, contains: Tuple[str, ...] = ()) -> str | None:
    lower_map = {str(c).strip().lower(): c for c in df.columns}
    for cand in candidates:
        if cand.lower() in lower_map:
            return lower_map[cand.lower()]
    for sub in contains:
        for low, orig in lower_map.items():
            if sub.lower() in low:
                return orig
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


# --- hk-microclimate ---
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
    return pd.DataFrame(
        {
            "timestamp_hkt": parse_hko_timestamp(df[dt_col]),
            "station_name": df[st_col].astype(str).str.strip(),
            "air_temp_c": pd.to_numeric(df[val_col], errors="coerce"),
        }
    ).dropna(subset=["timestamp_hkt", "station_name"])


def parse_humidity_csv(csv_text: str) -> pd.DataFrame:
    df = pd.read_csv(io.StringIO(csv_text))
    df.columns = [c.strip() for c in df.columns]
    dt_col = _normalize_col(df, "date time") or df.columns[0]
    st_col = _normalize_col(df, "station") or df.columns[1]
    val_col = _normalize_col(df, "humidity") or df.columns[2]
    return pd.DataFrame(
        {
            "timestamp_hkt": parse_hko_timestamp(df[dt_col]),
            "station_name": df[st_col].astype(str).str.strip(),
            "rel_humidity_pct": pd.to_numeric(df[val_col], errors="coerce"),
        }
    ).dropna(subset=["timestamp_hkt", "station_name"])


def parse_wind_csv(csv_text: str) -> pd.DataFrame:
    df = pd.read_csv(io.StringIO(csv_text))
    df.columns = [c.strip() for c in df.columns]
    dt_col = _normalize_col(df, "date time") or df.columns[0]
    st_col = _normalize_col(df, "station") or df.columns[1]
    dir_col = _normalize_col(df, "direction")
    spd_col = _normalize_col(df, "mean speed") or _normalize_col(df, "speed")
    gust_col = _normalize_col(df, "gust")
    return pd.DataFrame(
        {
            "timestamp_hkt": parse_hko_timestamp(df[dt_col]),
            "station_name": df[st_col].astype(str).str.strip(),
            "wind_direction": df[dir_col].astype(str).str.strip() if dir_col else np.nan,
            "wind_speed_kmh": pd.to_numeric(df[spd_col], errors="coerce") if spd_col else np.nan,
            "wind_gust_kmh": pd.to_numeric(df[gust_col], errors="coerce") if gust_col else np.nan,
        }
    ).dropna(subset=["timestamp_hkt", "station_name"])


def add_psychrometric_features(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    t = out["air_temp_c"].astype(float)
    rh = out["rel_humidity_pct"].astype(float)
    valid = t.notna() & rh.notna() & (rh > 0) & (rh <= 100)

    a, b = 17.625, 243.04
    gamma = np.where(valid, np.log(rh / 100.0) + (a * t) / (b + t), np.nan)
    dew_point = np.where(valid, (b * gamma) / (a - gamma), np.nan)

    wet_bulb = np.where(
        valid,
        t * np.arctan(0.151977 * np.sqrt(rh + 8.313659))
        + np.arctan(t + rh)
        - np.arctan(rh - 1.676331)
        + 0.00391838 * np.power(rh, 1.5) * np.arctan(0.023101 * rh)
        - 4.686035,
        np.nan,
    )

    e_s = np.where(valid, 0.61078 * np.exp((17.27 * t) / (t + 237.3)), np.nan)
    e_v = np.where(valid, (rh / 100.0) * e_s, np.nan)
    w_kg_kg = np.where(valid, 0.62198 * e_v / (STANDARD_PRESSURE_KPA - e_v), np.nan)
    enthalpy = np.where(valid, 1.006 * t + w_kg_kg * (2501.0 + 1.86 * t), np.nan)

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


def normalize_microclimate(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)
    ts_source = src["timestamp_hkt"] if "timestamp_hkt" in src.columns else src["timestamp_utc"]
    ts_hkt, ts_utc = to_hkt_and_utc_columns(ts_source, default_tz="Asia/Hong_Kong")
    out = pd.DataFrame(
        {
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "station_name": src["station_name"].astype("string").str.strip(),
            "air_temp_c": parse_numeric_series(src["air_temp_c"]),
            "rel_humidity_pct": parse_numeric_series(src["rel_humidity_pct"]),
            "wind_direction": src["wind_direction"].astype("string").str.strip() if "wind_direction" in src.columns else pd.Series(pd.NA, index=src.index, dtype="string"),
            "wind_speed_kmh": parse_numeric_series(src["wind_speed_kmh"]) if "wind_speed_kmh" in src.columns else pd.Series(np.nan, index=src.index, dtype="float64"),
            "wind_gust_kmh": parse_numeric_series(src["wind_gust_kmh"]) if "wind_gust_kmh" in src.columns else pd.Series(np.nan, index=src.index, dtype="float64"),
            "dew_point_c": parse_numeric_series(src["dew_point_c"]),
            "wet_bulb_c": parse_numeric_series(src["wet_bulb_c"]),
            "humidity_ratio_g_kg": parse_numeric_series(src["humidity_ratio_g_kg"]),
            "enthalpy_kj_kg": parse_numeric_series(src["enthalpy_kj_kg"]),
            "ashrae_a1_recommended": parse_bool_series(src["ashrae_a1_recommended"]),
        },
        index=src.index,
    )
    return out


def merge_hko_feeds(temp_df: pd.DataFrame, hum_df: pd.DataFrame, wind_df: pd.DataFrame) -> pd.DataFrame:
    merged = temp_df.merge(hum_df, on=["timestamp_hkt", "station_name"], how="outer")
    merged = merged.merge(wind_df, on=["timestamp_hkt", "station_name"], how="outer")
    merged["timestamp_utc"] = merged["timestamp_hkt"].dt.tz_convert("UTC")
    merged = add_psychrometric_features(merged)
    merged = normalize_microclimate(merged)
    merged = merged.drop_duplicates(subset=["timestamp_hkt", "station_name"], keep="last")
    return merged.sort_values(["timestamp_hkt", "station_name"]).reset_index(drop=True)


def validate_microclimate(df: pd.DataFrame) -> str:
    if df.empty:
        raise ValueError("Merged HKO dataframe is empty.")
    dup_count = int(df.duplicated(subset=["timestamp_hkt", "station_name"]).sum())
    if dup_count != 0:
        raise AssertionError(f"Primary key violation: {dup_count} duplicate rows found.")
    bad_t = df[df["air_temp_c"].notna() & ((df["air_temp_c"] < -10.0) | (df["air_temp_c"] > 45.0))]
    if not bad_t.empty:
        samples = ", ".join(
            f"{row.station_name}={row.air_temp_c:.1f}C"
            for row in bad_t[["station_name", "air_temp_c"]].head(5).itertuples(index=False)
        )
        raise AssertionError(
            f"Temperature out of physical Hong Kong bounds (-10..45 C): {samples}."
        )
    bad_rh = df[df["rel_humidity_pct"].notna() & ((df["rel_humidity_pct"] < 0.0) | (df["rel_humidity_pct"] > 100.0))]
    if not bad_rh.empty:
        samples = ", ".join(
            f"{row.station_name}={row.rel_humidity_pct:.1f}%"
            for row in bad_rh[["station_name", "rel_humidity_pct"]].head(5).itertuples(index=False)
        )
        raise AssertionError(
            f"Relative humidity out of bounds (0..100%): {samples}."
        )
    return (
        f"temp={int(df['air_temp_c'].notna().sum())},"
        f"rh={int(df['rel_humidity_pct'].notna().sum())},"
        f"psy={int(df['enthalpy_kj_kg'].notna().sum())},"
        f"ashrae_a1={int(df['ashrae_a1_recommended'].fillna(False).sum())}"
    )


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
    return df, validate_microclimate(df)


# --- hk-rainfall ---
def normalize_rainfall(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)
    end_col = _find_col(src, "end_time", "timestamp_hkt")
    start_col = _find_col(src, "start_time")
    ts_hkt, ts_utc = to_hkt_and_utc_columns(src[end_col], default_tz="Asia/Hong_Kong")
    start_hkt = to_hkt_and_utc_columns(src[start_col], default_tz="Asia/Hong_Kong")[0] if start_col else pd.Series(pd.NA, index=src.index, dtype="string")
    out = pd.DataFrame(
        {
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "start_time": start_hkt,
            "end_time": ts_hkt,
            "place": src[_find_col(src, "place")].astype("string").str.strip(),
            "max_mm": parse_numeric_series(src[_find_col(src, "max_mm", "max")]),
            "min_mm": parse_numeric_series(src[_find_col(src, "min_mm", "min")]) if _find_col(src, "min_mm", "min") else pd.Series(np.nan, index=src.index, dtype="float64"),
            "main": parse_bool_series(src[_find_col(src, "main")]) if _find_col(src, "main") else pd.Series(pd.NA, index=src.index, dtype="boolean"),
            "unit": src[_find_col(src, "unit")].astype("string").str.strip() if _find_col(src, "unit") else pd.Series("mm", index=src.index, dtype="string"),
        },
        index=src.index,
    )
    return _attach_ingested(out, src)


def parse_rainfall_payload(payload: Dict[str, Any]) -> pd.DataFrame:
    rf = payload.get("rainfall") or {}
    start_time = str(rf.get("startTime", ""))
    end_time = str(rf.get("endTime", ""))
    rows = []
    for item in rf.get("data") or []:
        if not isinstance(item, dict):
            continue
        place = str(item.get("place", "")).strip()
        if not place:
            continue
        rows.append(
            {
                "start_time": start_time,
                "end_time": end_time,
                "place": place,
                "max_mm": pd.to_numeric(item.get("max"), errors="coerce"),
                "min_mm": pd.to_numeric(item.get("min"), errors="coerce"),
                "main": str(item.get("main", "")),
                "unit": str(item.get("unit", "mm")),
            }
        )
    return normalize_rainfall(pd.DataFrame(rows))


def fetch_rainfall(session: requests.Session) -> pd.DataFrame:
    resp = session.get(HKO_RHRREAD_URL, timeout=(10, 25))
    resp.raise_for_status()
    return parse_rainfall_payload(resp.json())


# --- Generic CSV fetch + per-feed normalizers ---
def fetch_csv_feed(session: requests.Session, url: str) -> pd.DataFrame:
    resp = session.get(url, timeout=(10, 25))
    resp.raise_for_status()
    text = resp.content.decode("utf-8-sig", errors="replace").strip()
    if not text:
        return pd.DataFrame()
    df = pd.read_csv(io.StringIO(text))
    df.columns = [str(c).strip() for c in df.columns]
    return df


def _parse_visibility_km(val: Any) -> float:
    if val is None or pd.isna(val):
        return np.nan
    s = str(val).strip().lower()
    if not s:
        return np.nan
    m = re.search(r"(\d+(?:\.\d+)?)", s)
    if not m:
        return np.nan
    num = float(m.group(1))
    if "km" in s:
        return num
    if re.search(r"\b(m|metre|metres|meter|meters)\b", s):
        return round(num / 1000.0, 3)
    return num


def normalize_visibility(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)
    ts_col = _find_col(src, "timestamp_hkt", "Date time", contains=("date time", "datetime"))
    st_col = _find_col(src, "station_name", "Automatic Weather Station", contains=("station",))
    km_col = _find_col(src, "visibility_km")
    raw_col = _find_col(src, "visibility_raw", "10 minute mean visibility", contains=("visibility",))

    ts_hkt, ts_utc = to_hkt_and_utc_columns(src[ts_col], default_tz="Asia/Hong_Kong")
    if km_col is not None:
        vis_km = parse_numeric_series(src[km_col])
    else:
        vis_km = pd.Series([_parse_visibility_km(v) for v in src[raw_col]], index=src.index, dtype="float64")
    vis_raw = src[raw_col].astype("string").str.strip() if raw_col else vis_km.astype("string")

    out = pd.DataFrame(
        {
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "station_name": src[st_col].astype("string").str.strip(),
            "visibility_km": vis_km,
            "visibility_raw": vis_raw,
        },
        index=src.index,
    )
    return _attach_ingested(out, src)


def normalize_solar_uv(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)
    ts_col = _find_col(src, "timestamp_hkt", "Date time", contains=("date time", "datetime"))
    st_col = _find_col(src, "station_name", "Automatic Weather Station", contains=("station",))
    g_col = _find_col(src, "global_solar_radiation_wm2", contains=("global",))
    d_col = _find_col(src, "direct_solar_radiation_wm2", contains=("direct",))
    df_col = _find_col(src, "diffuse_radiation_wm2", contains=("diffuse",))

    ts_hkt, ts_utc = to_hkt_and_utc_columns(src[ts_col], default_tz="Asia/Hong_Kong")
    out = pd.DataFrame(
        {
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "station_name": src[st_col].astype("string").str.strip(),
            "global_solar_radiation_wm2": parse_numeric_series(src[g_col]) if g_col else pd.Series(np.nan, index=src.index, dtype="float64"),
            "direct_solar_radiation_wm2": parse_numeric_series(src[d_col]) if d_col else pd.Series(np.nan, index=src.index, dtype="float64"),
            "diffuse_radiation_wm2": parse_numeric_series(src[df_col]) if df_col else pd.Series(np.nan, index=src.index, dtype="float64"),
        },
        index=src.index,
    )
    return _attach_ingested(out, src)


def _compose_lightning_ts(
    src: pd.DataFrame,
    y_col: str | None,
    m_col: str | None,
    d_col: str | None,
    h_col: str | None,
    min_col: str | None,
    s_col: str | None,
) -> Tuple[pd.Series, pd.Series]:
    parts = pd.DataFrame(
        {
            "year": parse_numeric_series(src[y_col]) if y_col else np.nan,
            "month": parse_numeric_series(src[m_col]) if m_col else np.nan,
            "day": parse_numeric_series(src[d_col]) if d_col else np.nan,
            "hour": parse_numeric_series(src[h_col]).fillna(0) if h_col else 0,
            "minute": parse_numeric_series(src[min_col]).fillna(0) if min_col else 0,
            "second": parse_numeric_series(src[s_col]).fillna(0) if s_col else 0,
        },
        index=src.index,
    )
    dt_naive = pd.to_datetime(parts, errors="coerce")
    return to_hkt_and_utc_columns(dt_naive, default_tz="Asia/Hong_Kong")


def normalize_lightning(df: pd.DataFrame) -> pd.DataFrame:
    """Drop all 34+ CJK duplicate columns from HKO CSDI lightning CSV -> crisp English snake_case."""
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)

    from_y = _find_col(src, "DateTime from (Year)")
    if from_y is not None:
        ts_hkt, ts_utc = _compose_lightning_ts(
            src,
            from_y,
            _find_col(src, "DateTime from (Month)"),
            _find_col(src, "DateTime from (Day)"),
            _find_col(src, "DateTime from (Hour)", "DateTimefrom (Hour)"),
            _find_col(src, "DateTime from (Minute)"),
            _find_col(src, "DateTime from (Second)"),
        )
        end_hkt, end_utc = _compose_lightning_ts(
            src,
            _find_col(src, "DateTime to (Year)"),
            _find_col(src, "DateTime to (Month)"),
            _find_col(src, "DateTime to (Day)"),
            _find_col(src, "DateTime to (Hour)", "DateTimeto (Hour)"),
            _find_col(src, "DateTime to (Minute)"),
            _find_col(src, "DateTime to (Second)"),
        )
    else:
        ts_src = src["timestamp_hkt"] if "timestamp_hkt" in src.columns else src["timestamp_utc"]
        ts_hkt, ts_utc = to_hkt_and_utc_columns(ts_src, default_tz="Asia/Hong_Kong")
        if "window_end_hkt" in src.columns:
            end_hkt, end_utc = to_hkt_and_utc_columns(src["window_end_hkt"], default_tz="Asia/Hong_Kong")
        elif "window_end_utc" in src.columns:
            end_hkt, end_utc = to_hkt_and_utc_columns(src["window_end_utc"], default_tz="UTC")
        else:
            end_hkt = pd.Series(pd.NA, index=src.index, dtype="string")
            end_utc = pd.Series(pd.NaT, index=src.index, dtype="datetime64[us, UTC]")

    type_col = _find_col(src, "lightning_type", "Type")
    reg_col = _find_col(src, "region", "Region")
    cnt_col = _find_col(src, "lightning_count", "lightning count", contains=("count",))

    out = pd.DataFrame(
        {
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "window_end_hkt": end_hkt,
            "window_end_utc": end_utc,
            "lightning_type": src[type_col].astype("string").str.strip() if type_col else pd.Series(pd.NA, index=src.index, dtype="string"),
            "region": src[reg_col].astype("string").str.strip() if reg_col else pd.Series(pd.NA, index=src.index, dtype="string"),
            "lightning_count": parse_int_series(src[cnt_col], allow_nullable=True) if cnt_col else pd.Series(pd.NA, index=src.index, dtype="Int64"),
        },
        index=src.index,
    )
    return _attach_ingested(out, src)


def normalize_tide(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)
    if "timestamp_hkt" in src.columns:
        ts_hkt, ts_utc = to_hkt_and_utc_columns(src["timestamp_hkt"], default_tz="Asia/Hong_Kong")
    else:
        date_col = _find_col(src, "Date")
        time_col = _find_col(src, "Time")
        dt_str = src[date_col].astype("string").str.strip() + " " + src[time_col].astype("string").str.strip()
        ts_hkt, ts_utc = to_hkt_and_utc_columns(dt_str, default_tz="Asia/Hong_Kong")

    st_col = _find_col(src, "tide_station", "Tide Station", contains=("station",))
    h_col = _find_col(src, "height_m", "Height(m)", contains=("height",))
    out = pd.DataFrame(
        {
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "tide_station": src[st_col].astype("string").str.strip(),
            "height_m": parse_numeric_series(src[h_col]),
        },
        index=src.index,
    )
    return _attach_ingested(out, src)


def normalize_pressure(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)
    ts_col = _find_col(src, "timestamp_hkt", "Date time", contains=("date time", "datetime"))
    st_col = _find_col(src, "station_name", "Automatic Weather Station", contains=("station",))
    p_col = _find_col(src, "mean_sea_level_pressure_hpa", contains=("pressure",))
    ts_hkt, ts_utc = to_hkt_and_utc_columns(src[ts_col], default_tz="Asia/Hong_Kong")
    out = pd.DataFrame(
        {
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "station_name": src[st_col].astype("string").str.strip(),
            "mean_sea_level_pressure_hpa": parse_numeric_series(src[p_col]),
        },
        index=src.index,
    )
    return _attach_ingested(out, src)


def normalize_heat_index(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)
    ts_col = _find_col(src, "timestamp_hkt", "Date time", contains=("date time", "datetime"))
    st_col = _find_col(src, "station_name", "Automatic Weather Station", contains=("station",))
    hi_col = _find_col(src, "hk_heat_index", contains=("heat index", "hkhi"))
    ts_hkt, ts_utc = to_hkt_and_utc_columns(src[ts_col], default_tz="Asia/Hong_Kong")
    out = pd.DataFrame(
        {
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "station_name": src[st_col].astype("string").str.strip(),
            "hk_heat_index": parse_numeric_series(src[hi_col]),
        },
        index=src.index,
    )
    return _attach_ingested(out, src)


# --- hk-aqhi ---
def normalize_aqhi(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)
    ts_src = src["timestamp_hkt"] if "timestamp_hkt" in src.columns else src["timestamp_utc"]
    ts_hkt, ts_utc = to_hkt_and_utc_columns(ts_src, default_tz="Asia/Hong_Kong")
    out = pd.DataFrame(
        {
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "station_name": src["station_name"].astype("string").str.strip(),
            "station_type": src["station_type"].astype("string").str.strip() if "station_type" in src.columns else pd.Series("", index=src.index, dtype="string"),
            "aqhi_raw": src["aqhi_raw"].astype("string").str.strip(),
            "aqhi_num": parse_numeric_series(src["aqhi_num"]),
        },
        index=src.index,
    )
    return out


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
    df["timestamp_hkt"], df["timestamp_utc"] = to_hkt_and_utc_columns(df["raw_dt"], default_tz="Asia/Hong_Kong")
    df = normalize_aqhi(df)
    return df.dropna(subset=["timestamp_hkt", "station_name"]).reset_index(drop=True)


def fetch_aqhi(session: requests.Session) -> pd.DataFrame:
    resp = session.get(EPD_AQHI_URL, timeout=(10, 25))
    resp.raise_for_status()
    resp.encoding = resp.apparent_encoding or "utf-8"
    return parse_aqhi_xml(resp.text)


# --- hk-epd-pollutants ---
def normalize_epd_pollutants(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)
    ts_col = _find_col(src, "timestamp_hkt", "DateTime", contains=("datetime", "date"))
    st_col = _find_col(src, "station_name", "StationName", contains=("station",))
    ts_hkt, ts_utc = to_hkt_and_utc_columns(src[ts_col], default_tz="Asia/Hong_Kong")

    def _poll(col_new: str, *legacy: str) -> pd.Series:
        c = _find_col(src, col_new, *legacy)
        return parse_numeric_series(src[c]) if c else pd.Series(np.nan, index=src.index, dtype="float64")

    out = pd.DataFrame(
        {
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "station_name": src[st_col].astype("string").str.strip(),
            "no2_ug_m3": _poll("no2_ug_m3", "NO2"),
            "o3_ug_m3": _poll("o3_ug_m3", "O3"),
            "so2_ug_m3": _poll("so2_ug_m3", "SO2"),
            "co_ug_m3": _poll("co_ug_m3", "CO"),
            "pm10_ug_m3": _poll("pm10_ug_m3", "PM10"),
            "pm25_ug_m3": _poll("pm25_ug_m3", "PM2.5", "PM25"),
        },
        index=src.index,
    )
    return _attach_ingested(out, src)


def fetch_epd_pollutants(session: requests.Session) -> pd.DataFrame:
    resp = session.get(EPD_POLLUTANTS_URL, timeout=(10, 25))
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
    return normalize_epd_pollutants(pd.DataFrame(rows))


# --- hk-weather-warnings ---
def normalize_weather_warnings(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)
    ts_col = _find_col(src, "timestamp_hkt", "snapshot_hkt")
    ts_hkt, ts_utc = to_hkt_and_utc_columns(src[ts_col], default_tz="Asia/Hong_Kong")
    out = pd.DataFrame(
        {
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "warning_code": src[_find_col(src, "warning_code")].astype("string").str.strip(),
            "name": src[_find_col(src, "name")].astype("string").str.strip(),
            "action_code": src[_find_col(src, "action_code")].astype("string").str.strip() if _find_col(src, "action_code") else pd.Series("", index=src.index, dtype="string"),
            "issue_time": src[_find_col(src, "issue_time")].astype("string").str.strip() if _find_col(src, "issue_time") else pd.Series("", index=src.index, dtype="string"),
            "update_time": src[_find_col(src, "update_time")].astype("string").str.strip() if _find_col(src, "update_time") else pd.Series("", index=src.index, dtype="string"),
        },
        index=src.index,
    )
    return _attach_ingested(out, src)


def fetch_weather_warnings(session: requests.Session, now_hkt: datetime) -> pd.DataFrame:
    resp = session.get(HKO_WARNSUM_URL, timeout=(10, 25))
    resp.raise_for_status()
    payload = resp.json()
    snap_hkt = now_hkt.strftime("%Y-%m-%dT%H:00:00+08:00")
    if not payload or not isinstance(payload, dict):
        return normalize_weather_warnings(
            pd.DataFrame(
                [
                    {
                        "snapshot_hkt": snap_hkt,
                        "warning_code": "NONE",
                        "name": "No Active Warning",
                        "action_code": "",
                        "issue_time": "",
                        "update_time": "",
                    }
                ]
            )
        )
    rows = []
    for code, info in payload.items():
        if isinstance(info, dict):
            rows.append(
                {
                    "snapshot_hkt": snap_hkt,
                    "warning_code": str(code),
                    "name": str(info.get("name", "")),
                    "action_code": str(info.get("actionCode", "")),
                    "issue_time": str(info.get("issueTime", "")),
                    "update_time": str(info.get("updateTime", "")),
                }
            )
    return normalize_weather_warnings(pd.DataFrame(rows))


FEED_CONFIGS: Dict[str, Dict[str, Any]] = {
    "hk-microclimate": {
        "normalizer": normalize_microclimate,
        "pk_cols": ["timestamp_hkt", "station_name"],
        "sort_by_pk": True,
        "assert_unique_pk": True,
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "station_name": "string",
            "air_temp_c": "float64",
            "rel_humidity_pct": "float64",
            "wind_direction": "string",
            "wind_speed_kmh": "float64",
            "wind_gust_kmh": "float64",
            "dew_point_c": "float64",
            "wet_bulb_c": "float64",
            "humidity_ratio_g_kg": "float64",
            "enthalpy_kj_kg": "float64",
            "ashrae_a1_recommended": "boolean",
        },
    },
    "hk-rainfall": {
        "normalizer": normalize_rainfall,
        "pk_cols": ["timestamp_hkt", "place"],
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "start_time": "string",
            "end_time": "string",
            "place": "string",
            "max_mm": "float64",
            "min_mm": "float64",
            "main": "boolean",
            "unit": "string",
        },
    },
    "hk-visibility": {
        "normalizer": normalize_visibility,
        "pk_cols": ["timestamp_hkt", "station_name"],
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "station_name": "string",
            "visibility_km": "float64",
            "visibility_raw": "string",
        },
    },
    "hk-solar-uv": {
        "normalizer": normalize_solar_uv,
        "pk_cols": ["timestamp_hkt", "station_name"],
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "station_name": "string",
            "global_solar_radiation_wm2": "float64",
            "direct_solar_radiation_wm2": "float64",
            "diffuse_radiation_wm2": "float64",
        },
    },
    "hk-lightning": {
        "normalizer": normalize_lightning,
        "pk_cols": ["timestamp_hkt", "lightning_type", "region"],
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "window_end_hkt": "string",
            "window_end_utc": "datetime64[us, UTC]",
            "lightning_type": "string",
            "region": "string",
            "lightning_count": "Int64",
        },
    },
    "hk-tide": {
        "normalizer": normalize_tide,
        "pk_cols": ["timestamp_hkt", "tide_station"],
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "tide_station": "string",
            "height_m": "float64",
        },
    },
    "hk-pressure": {
        "normalizer": normalize_pressure,
        "pk_cols": ["timestamp_hkt", "station_name"],
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "station_name": "string",
            "mean_sea_level_pressure_hpa": "float64",
        },
    },
    "hk-heat-index": {
        "normalizer": normalize_heat_index,
        "pk_cols": ["timestamp_hkt", "station_name"],
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "station_name": "string",
            "hk_heat_index": "float64",
        },
    },
    "hk-aqhi": {
        "normalizer": normalize_aqhi,
        "pk_cols": ["timestamp_hkt", "station_name"],
        "sort_by_pk": True,
        "assert_unique_pk": True,
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "station_name": "string",
            "station_type": "string",
            "aqhi_raw": "string",
            "aqhi_num": "float64",
        },
    },
    "hk-epd-pollutants": {
        "normalizer": normalize_epd_pollutants,
        "pk_cols": ["timestamp_hkt", "station_name"],
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "station_name": "string",
            "no2_ug_m3": "float64",
            "o3_ug_m3": "float64",
            "so2_ug_m3": "float64",
            "co_ug_m3": "float64",
            "pm10_ug_m3": "float64",
            "pm25_ug_m3": "float64",
        },
    },
    "hk-weather-warnings": {
        "normalizer": normalize_weather_warnings,
        "pk_cols": ["timestamp_hkt", "warning_code"],
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "warning_code": "string",
            "name": "string",
            "action_code": "string",
            "issue_time": "string",
            "update_time": "string",
        },
    },
}


def run_self_test() -> None:
    df_rf = parse_rainfall_payload(
        {
            "rainfall": {
                "startTime": "2026-12-06T12:45:00+08:00",
                "endTime": "2026-12-06T13:45:00+08:00",
                "data": [{"unit": "mm", "place": "Central & Western District", "max": 2, "main": "FALSE"}],
            }
        }
    )
    assert len(df_rf) == 1 and df_rf.loc[0, "max_mm"] == 2.0 and bool(df_rf.loc[0, "main"]) is False

    df_mc = merge_hko_feeds(
        parse_temperature_csv(
            "Date time,Automatic Weather Station,Air Temperature(degree Celsius)\n"
            "202612050000,Tseung Kwan O,22.0\n"
            "202612270400,Tai Mo Shan,-2.0\n"
        ),
        parse_humidity_csv(
            "Date time,Automatic Weather Station,Relative Humidity(percent)\n"
            "202612050000,Tseung Kwan O,50\n"
            "202612270400,Tai Mo Shan,85\n"
        ),
        parse_wind_csv(
            "Date time,Automatic Weather Station,10-Minute Mean Wind Direction(Compass points),10-Minute Mean Speed(km/hour),10-Minute Maximum Gust(km/hour)\n"
            "202612050000,Tseung Kwan O,Northeast,12,21\n"
            "202612270400,Tai Mo Shan,North,25,38\n"
        ),
    )
    validate_microclimate(df_mc)
    tko = df_mc[df_mc["station_name"] == "Tseung Kwan O"].iloc[0]
    tms = df_mc[df_mc["station_name"] == "Tai Mo Shan"].iloc[0]
    assert math.isclose(tko["dew_point_c"], 11.09, abs_tol=0.15)
    assert bool(tko["ashrae_a1_recommended"]) is True
    assert pd.notna(tms["dew_point_c"]) and pd.notna(tms["wet_bulb_c"]) and pd.notna(tms["enthalpy_kj_kg"])
    assert bool(tms["ashrae_a1_recommended"]) is False

    df_bad_t = df_mc.copy()
    df_bad_t.loc[df_bad_t["station_name"] == "Tai Mo Shan", "air_temp_c"] = -15.0
    try:
        validate_microclimate(df_bad_t)
        raise AssertionError("Expected out-of-bounds temperature to fail validation.")
    except AssertionError as exc:
        assert "Tai Mo Shan=-15.0C" in str(exc)

    df_lt = normalize_lightning(
        pd.DataFrame(
            [
                {
                    "DateTime from (Year)": 2026,
                    "DateTime from (Month)": 12,
                    "DateTime from (Day)": 5,
                    "DateTime from (Hour)": 14,
                    "DateTime from (Minute)": 0,
                    "DateTime to (Year)": 2026,
                    "DateTime to (Month)": 12,
                    "DateTime to (Day)": 5,
                    "DateTimeto (Hour)": 14,
                    "DateTime to (Minute)": 59,
                    "Type": "Cloud-to-cloud",
                    "Region": "Hong Kong territory",
                    "lightning count": "3",
                    "閃電次數": "3",
                    "闪电次数": "3",
                }
            ]
        )
    )
    assert list(df_lt.columns) == [
        "timestamp_hkt",
        "timestamp_utc",
        "window_end_hkt",
        "window_end_utc",
        "lightning_type",
        "region",
        "lightning_count",
    ]
    assert int(df_lt.loc[0, "lightning_count"]) == 3
    print("[PASS] Category 1 (HK Weather & Env) self-test passed.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Category 1: HK Weather, Microclimate & Environment.")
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
            note = ""
            if feed == "hk-microclimate":
                df, note = fetch_microclimate(session)
            elif feed == "hk-aqhi":
                df = fetch_aqhi(session)
                if df.empty:
                    raise ValueError("Parsed 0 AQHI rows.")
            elif feed == "hk-rainfall":
                df = fetch_rainfall(session)
            elif feed in CSV_FEEDS:
                df = normalizer(fetch_csv_feed(session, CSV_FEEDS[feed]))
            elif feed == "hk-epd-pollutants":
                df = fetch_epd_pollutants(session)
            elif feed == "hk-weather-warnings":
                df = fetch_weather_warnings(session, now_hkt)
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

            if feed not in ("hk-microclimate", "hk-aqhi"):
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
                "note": note,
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
        print(f"Category 1 finished with errors in: {failed}")
        sys.exit(1)
    print("Category 1 completed successfully.")


if __name__ == "__main__":
    main()
