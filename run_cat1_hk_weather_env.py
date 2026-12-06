"""Category 1 — Hong Kong Weather, Microclimate & Air Environment (11 Hourly Feeds).

Feeds:
  - hk-microclimate      (HKO temp/RH/wind + psychrometrics + ASHRAE A1)
  - hk-rainfall          (HKO rhrread regional hourly rainfall) [NEW]
  - hk-visibility        (HKO 10-min mean visibility CSV) [NEW]
  - hk-solar-uv          (HKO 1-min solar radiation CSV)
  - hk-lightning         (HKO hourly lightning count CSV)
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
import sys
import traceback
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Tuple

import numpy as np
import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from hf_sync import sync_monthly_parquet_to_hf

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

MICROCLIMATE_DTYPES = {
    "timestamp_utc": "string",
    "timestamp_hkt": "string",
    "station_name": "string",
    "dew_point_c": "float64",
    "wet_bulb_c": "float64",
    "enthalpy_kj_kg": "float64",
    "ashrae_a1_recommended": "boolean",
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


# --- hk-rainfall (NEW) ---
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
    return pd.DataFrame(rows)


def fetch_rainfall(session: requests.Session) -> pd.DataFrame:
    resp = session.get(HKO_RHRREAD_URL, timeout=(10, 25))
    resp.raise_for_status()
    return parse_rainfall_payload(resp.json())


# --- Generic CSV feeds ---
def fetch_csv_feed(session: requests.Session, url: str) -> pd.DataFrame:
    resp = session.get(url, timeout=(10, 25))
    resp.raise_for_status()
    text = resp.content.decode("utf-8-sig", errors="replace").strip()
    if not text:
        return pd.DataFrame()
    df = pd.read_csv(io.StringIO(text))
    df.columns = [str(c).strip() for c in df.columns]
    return df


# --- hk-aqhi ---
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


def fetch_aqhi(session: requests.Session) -> pd.DataFrame:
    resp = session.get(EPD_AQHI_URL, timeout=(10, 25))
    resp.raise_for_status()
    resp.encoding = resp.apparent_encoding or "utf-8"
    return parse_aqhi_xml(resp.text)


# --- hk-epd-pollutants ---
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
    return pd.DataFrame(rows)


# --- hk-weather-warnings ---
def fetch_weather_warnings(session: requests.Session, now_hkt: datetime) -> pd.DataFrame:
    resp = session.get(HKO_WARNSUM_URL, timeout=(10, 25))
    resp.raise_for_status()
    payload = resp.json()
    snap_hkt = now_hkt.strftime("%Y-%m-%dT%H:00:00+08:00")
    if not payload or not isinstance(payload, dict):
        return pd.DataFrame(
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
    return pd.DataFrame(rows)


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
    assert len(df_rf) == 1 and df_rf.loc[0, "max_mm"] == 2

    df_mc = merge_hko_feeds(
        parse_temperature_csv("Date time,Automatic Weather Station,Air Temperature(degree Celsius)\n202612050000,Tseung Kwan O,22.0\n"),
        parse_humidity_csv("Date time,Automatic Weather Station,Relative Humidity(percent)\n202612050000,Tseung Kwan O,50\n"),
        parse_wind_csv("Date time,Automatic Weather Station,10-Minute Mean Wind Direction(Compass points),10-Minute Mean Speed(km/hour),10-Minute Maximum Gust(km/hour)\n202612050000,Tseung Kwan O,Northeast,12,21\n"),
    )
    assert math.isclose(df_mc.loc[0, "dew_point_c"], 11.09, abs_tol=0.15)
    assert bool(df_mc.loc[0, "ashrae_a1_recommended"]) is True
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
        try:
            note = ""
            if feed == "hk-microclimate":
                df, note = fetch_microclimate(session)
                total = sync_monthly_parquet_to_hf(
                    new_df=df,
                    repo_id=repo_id,
                    month_str=month_str,
                    pk_cols=["timestamp_hkt", "station_name"],
                    enforce_dtypes=MICROCLIMATE_DTYPES,
                    sort_by_pk=True,
                    assert_unique_pk=True,
                )
            elif feed == "hk-aqhi":
                df = fetch_aqhi(session)
                if df.empty:
                    raise ValueError("Parsed 0 AQHI rows.")
                total = sync_monthly_parquet_to_hf(
                    new_df=df,
                    repo_id=repo_id,
                    month_str=month_str,
                    pk_cols=["timestamp_hkt", "station_name"],
                    sort_by_pk=True,
                    assert_unique_pk=True,
                )
            else:
                if feed == "hk-rainfall":
                    df = fetch_rainfall(session)
                    pk_cols = ["end_time", "place"]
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
