"""Category 4 — Hong Kong Daily Macro, Prices, Aviation & Forecast (6 Daily Feeds).

Feeds:
  - hk-weather-forecast   (HKO 9-day weather forecast JSON)
  - hk-passenger-traffic  (ImmD daily passenger traffic by control point CSV)
  - hk-oil-prices         (Consumer Council Oil Price Watch auto-fuel CSV)
  - hk-airport-flights    (HKIA previous-day passenger flights JSON)
  - hk-supermarket-prices (Consumer Council Online Price Watch JSON)
  - hk-gld-tenders        (GLD e-Tender Box open tenders XML — English snake_case only)
"""

from __future__ import annotations

import argparse
import csv
import io
import os
import sys
import traceback
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List
import socket
from contextlib import contextmanager
import urllib3.util.connection as urllib3_cn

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
LOG_PATH = Path("quality_log_cat4_hk_daily_macro.csv")

HKO_FND_URL = "https://data.weather.gov.hk/weatherAPI/opendata/weather.php?dataType=fnd&lang=en"
IMMD_PASSENGER_URL = "https://www.immd.gov.hk/opendata/eng/transport/immigration_clearance/statistics_on_daily_passenger_traffic.csv"
OIL_PRICE_URL = "https://www.consumer.org.hk/pricewatch/oilwatch/opendata/oilprice_en.csv"
PRICEWATCH_URL = "https://online-price-watch.consumer.org.hk/opw/opendata/pricewatch.json"
GLD_TENDER_URL = "https://pcms2.gld.gov.hk/iportal/TenderNotice.xml"
DATA_GOV_ARCHIVE_LIST_URL = "https://api.data.gov.hk/v1/historical-archive/list-file-versions"
DATA_GOV_ARCHIVE_GET_URL = "https://api.data.gov.hk/v1/historical-archive/get-file"

ALL_FEEDS = [
    "hk-weather-forecast",
    "hk-passenger-traffic",
    "hk-oil-prices",
    "hk-airport-flights",
    "hk-supermarket-prices",
    "hk-gld-tenders",
]


def build_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(total=3, backoff_factor=1.5, status_forcelist=[429, 500, 502, 503, 504])
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers.update({"User-Agent": "hk-open-data-pipelines/2.0"})
    return session

@contextmanager
def _force_ipv4():
    """Temporarily restrict urllib3 DNS resolution to IPv4 (avoids Errno 101 on IPv4-only CI runners)."""
    orig_allowed_gai_family = urllib3_cn.allowed_gai_family
    urllib3_cn.allowed_gai_family = lambda: socket.AF_INET
    try:
        yield
    finally:
        urllib3_cn.allowed_gai_family = orig_allowed_gai_family

def _strip_ns(tag: str) -> str:
    return tag.split("}", 1)[-1].strip()


def _find_col(df: pd.DataFrame, *candidates: str, contains: tuple[str, ...] = ()) -> str | None:
    lower_map = {str(c).replace("\r", " ").replace("\n", " ").strip().lower(): c for c in df.columns}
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


def _normalize_date_str(series: pd.Series, dayfirst: bool = False) -> pd.Series:
    raw = series.astype("string").str.strip()
    dt = pd.to_datetime(raw, format="mixed", dayfirst=dayfirst, errors="coerce")
    out = dt.dt.strftime("%Y-%m-%d").astype("string")
    return out.where(dt.notna(), raw)


def append_log(row: dict) -> None:
    file_exists = LOG_PATH.exists()
    fieldnames = ["run_utc", "feed", "rows_fetched", "total_hf_rows", "status", "note"]
    with LOG_PATH.open("a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if not file_exists:
            writer.writeheader()
        writer.writerow(row)


# --- hk-weather-forecast ---
def normalize_weather_forecast(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)
    ts_col = _find_col(src, "timestamp_hkt", "update_time", "ingested_hkt", "snapshot_date")
    ts_hkt, ts_utc = to_hkt_and_utc_columns(src[ts_col], default_tz="Asia/Hong_Kong")
    upd_col = _find_col(src, "update_time")
    upd_hkt = to_hkt_and_utc_columns(src[upd_col], default_tz="Asia/Hong_Kong")[0] if upd_col else ts_hkt

    out = pd.DataFrame(
        {
            "snapshot_date": _normalize_date_str(src[_find_col(src, "snapshot_date")]),
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "update_time": upd_hkt,
            "forecast_date": _normalize_date_str(src[_find_col(src, "forecast_date")]),
            "week": src[_find_col(src, "week")].astype("string").str.strip() if _find_col(src, "week") else pd.Series("", index=src.index, dtype="string"),
            "max_temp_c": parse_numeric_series(src[_find_col(src, "max_temp_c")]),
            "min_temp_c": parse_numeric_series(src[_find_col(src, "min_temp_c")]),
            "max_rh_pct": parse_numeric_series(src[_find_col(src, "max_rh_pct")]),
            "min_rh_pct": parse_numeric_series(src[_find_col(src, "min_rh_pct")]),
            "psr": src[_find_col(src, "psr")].astype("string").str.strip() if _find_col(src, "psr") else pd.Series("", index=src.index, dtype="string"),
            "forecast_weather": src[_find_col(src, "forecast_weather")].astype("string").str.strip() if _find_col(src, "forecast_weather") else pd.Series("", index=src.index, dtype="string"),
            "forecast_wind": src[_find_col(src, "forecast_wind")].astype("string").str.strip() if _find_col(src, "forecast_wind") else pd.Series("", index=src.index, dtype="string"),
        },
        index=src.index,
    )
    return _attach_ingested(out, src)


def parse_hko_forecast(payload: Dict[str, Any], snapshot_date: str) -> pd.DataFrame:
    update_time = str(payload.get("updateTime", ""))
    rows = []
    for item in payload.get("weatherForecast") or []:
        if not isinstance(item, dict):
            continue
        rows.append(
            {
                "snapshot_date": snapshot_date,
                "update_time": update_time,
                "forecast_date": str(item.get("forecastDate", "")),
                "week": str(item.get("week", "")),
                "max_temp_c": pd.to_numeric((item.get("forecastMaxtemp") or {}).get("value"), errors="coerce"),
                "min_temp_c": pd.to_numeric((item.get("forecastMintemp") or {}).get("value"), errors="coerce"),
                "max_rh_pct": pd.to_numeric((item.get("forecastMaxrh") or {}).get("value"), errors="coerce"),
                "min_rh_pct": pd.to_numeric((item.get("forecastMinrh") or {}).get("value"), errors="coerce"),
                "psr": str(item.get("PSR", "")),
                "forecast_weather": str(item.get("forecastWeather", "")),
                "forecast_wind": str(item.get("forecastWind", "")),
            }
        )
    return normalize_weather_forecast(pd.DataFrame(rows))


def fetch_weather_forecast(session: requests.Session, today_hkt: str) -> pd.DataFrame:
    resp = session.get(HKO_FND_URL, timeout=(10, 25))
    resp.raise_for_status()
    return parse_hko_forecast(resp.json(), today_hkt)


# --- hk-passenger-traffic ---
def normalize_passenger_traffic(df: pd.DataFrame) -> pd.DataFrame:
    """Drop Unnamed garbage columns, normalize to snake_case, and cast counts to Int64."""
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)

    date_col = _find_col(src, "date", "Date", contains=("date",))
    cp_col = _find_col(src, "control_point", "Control Point", contains=("control",))
    dir_col = _find_col(src, "direction", "Arrival / Departure", contains=("arrival", "direction"))
    hkr_col = _find_col(src, "hk_residents", "Hong Kong Residents", contains=("residents",))
    mv_col = _find_col(src, "mainland_visitors", "Mainland Visitors", contains=("mainland",))
    ov_col = _find_col(src, "other_visitors", "Other Visitors", contains=("other",))
    tot_col = _find_col(src, "total", "Total", contains=("total",))

    norm_date = _normalize_date_str(src[date_col], dayfirst=True)
    ts_hkt, ts_utc = to_hkt_and_utc_columns(norm_date, default_tz="Asia/Hong_Kong")

    out = pd.DataFrame(
        {
            "date": norm_date,
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "control_point": src[cp_col].astype("string").str.strip(),
            "direction": src[dir_col].astype("string").str.strip(),
            "hk_residents": parse_int_series(src[hkr_col], allow_nullable=True),
            "mainland_visitors": parse_int_series(src[mv_col], allow_nullable=True),
            "other_visitors": parse_int_series(src[ov_col], allow_nullable=True),
            "total": parse_int_series(src[tot_col], allow_nullable=True),
        },
        index=src.index,
    )
    return _attach_ingested(out, src)


def parse_passenger_csv(csv_text: str, cutoff_date: datetime) -> pd.DataFrame:
    df = pd.read_csv(io.StringIO(csv_text))
    df.columns = [str(c).strip() for c in df.columns]
    if df.empty:
        return df
    df = drop_cjk_and_unnamed_cols(df)
    date_col = next((c for c in df.columns if "date" in c.lower()), df.columns[0])
    parsed_dt = pd.to_datetime(df[date_col], dayfirst=True, format="mixed", errors="coerce")
    # Keep recent 35 days so monthly Parquet stays compact & self-healing
    mask = parsed_dt >= pd.Timestamp(cutoff_date.date())
    out = df.loc[mask].copy() if mask.any() else df.tail(500).copy()
    return normalize_passenger_traffic(out.reset_index(drop=True))


def fetch_passenger_traffic(session: requests.Session, now_hkt: datetime) -> pd.DataFrame:
    resp = session.get(IMMD_PASSENGER_URL, timeout=(15, 45))
    resp.raise_for_status()
    text = resp.content.decode("utf-8-sig", errors="replace").strip()
    if not text:
        return pd.DataFrame()
    return parse_passenger_csv(text, now_hkt - timedelta(days=35))


# --- hk-oil-prices ---
def normalize_oil_prices(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)

    snap_col = _find_col(src, "snapshot_date")
    ft_col = _find_col(src, "fuel_type", "Auto-fuel Type", contains=("fuel",))
    co_col = _find_col(src, "oil_company", "Oil Company", contains=("company",))
    pr_col = _find_col(src, "pump_price_hkd_l", contains=("pump price", "price"))

    snap_date = _normalize_date_str(src[snap_col]) if snap_col else pd.Series(pd.NA, index=src.index, dtype="string")
    ts_col = _find_col(src, "timestamp_hkt", "ingested_hkt", "snapshot_date")
    ts_hkt, ts_utc = to_hkt_and_utc_columns(src[ts_col], default_tz="Asia/Hong_Kong")

    out = pd.DataFrame(
        {
            "snapshot_date": snap_date,
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "fuel_type": src[ft_col].astype("string").str.strip(),
            "oil_company": src[co_col].astype("string").str.strip(),
            "pump_price_hkd_l": parse_numeric_series(src[pr_col]),
        },
        index=src.index,
    )
    return _attach_ingested(out, src)


def parse_oil_prices_csv(csv_text: str, today_hkt: str) -> pd.DataFrame:
    df = pd.read_csv(io.StringIO(csv_text))
    df.columns = [str(c).strip() for c in df.columns]
    if df.empty:
        return df
    df.insert(0, "snapshot_date", today_hkt)
    return normalize_oil_prices(df)


def fetch_oil_prices(session: requests.Session, today_hkt: str) -> pd.DataFrame:
    resp = session.get(OIL_PRICE_URL, timeout=(10, 25))
    resp.raise_for_status()
    text = resp.content.decode("utf-8-sig", errors="replace").strip()
    if not text:
        return pd.DataFrame()
    return parse_oil_prices_csv(text, today_hkt)


# --- hk-airport-flights ---
def normalize_airport_flights(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)

    fdate = _normalize_date_str(src[_find_col(src, "flight_date")])
    stime = src[_find_col(src, "scheduled_time")].astype("string").str.strip() if _find_col(src, "scheduled_time") else pd.Series("", index=src.index, dtype="string")

    if "timestamp_hkt" in src.columns:
        ts_hkt, ts_utc = to_hkt_and_utc_columns(src["timestamp_hkt"], default_tz="Asia/Hong_Kong")
    else:
        combined_dt = (fdate.fillna("") + " " + stime.fillna("")).str.strip()
        ts_hkt, ts_utc = to_hkt_and_utc_columns(combined_dt, default_tz="Asia/Hong_Kong")
        if ts_utc.isna().any() and "ingested_hkt" in src.columns:
            ihkt, iutc = to_hkt_and_utc_columns(src["ingested_hkt"], default_tz="Asia/Hong_Kong")
            ts_hkt = ts_hkt.fillna(ihkt)
            ts_utc = ts_utc.fillna(iutc)

    def _s(col: str) -> pd.Series:
        c = _find_col(src, col)
        if c is None:
            return pd.Series("", index=src.index, dtype="string")
        ser = src[c].astype("string").str.strip()
        return ser.replace({"None": ""})

    out = pd.DataFrame(
        {
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "flight_date": fdate,
            "direction": _s("direction"),
            "scheduled_time": stime,
            "flight_no": _s("flight_no"),
            "airline": _s("airline"),
            "status": _s("status"),
            "status_code": _s("status_code"),
            "airport_codes": _s("airport_codes"),
            "terminal": _s("terminal"),
            "gate": _s("gate"),
            "aisle": _s("aisle"),
            "baggage": _s("baggage"),
        },
        index=src.index,
    )
    return _attach_ingested(out, src)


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
                sc = item.get("statusCode")
                rows.append(
                    {
                        "flight_date": str(fdate),
                        "direction": direction,
                        "scheduled_time": str(item.get("time", "")),
                        "flight_no": flight_nos,
                        "airline": airlines,
                        "status": str(item.get("status", "")),
                        "status_code": "" if sc is None else str(sc),
                        "airport_codes": ",".join(dest_or_orig) if isinstance(dest_or_orig, list) else str(dest_or_orig),
                        "terminal": str(item.get("terminal", "")),
                        "gate": str(item.get("gate", "")),
                        "aisle": str(item.get("aisle", "")),
                        "baggage": str(item.get("baggage", "")),
                    }
                )
    return normalize_airport_flights(pd.DataFrame(rows))


# --- hk-supermarket-prices ---
def normalize_supermarket_prices(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)

    snap_date = _normalize_date_str(src[_find_col(src, "snapshot_date")])
    ts_col = _find_col(src, "timestamp_hkt", "ingested_hkt", "snapshot_date")
    ts_hkt, ts_utc = to_hkt_and_utc_columns(src[ts_col], default_tz="Asia/Hong_Kong")

    def _s(col: str) -> pd.Series:
        c = _find_col(src, col)
        return src[c].astype("string").str.strip() if c else pd.Series("", index=src.index, dtype="string")

    out = pd.DataFrame(
        {
            "snapshot_date": snap_date,
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "code": _s("code"),
            "brand_en": _s("brand_en"),
            "name_en": _s("name_en"),
            "cat1_en": _s("cat1_en"),
            "cat2_en": _s("cat2_en"),
            "cat3_en": _s("cat3_en"),
            "supermarket": _s("supermarket"),
            "price": parse_numeric_series(src[_find_col(src, "price")]),
            "offer": _s("offer"),
        },
        index=src.index,
    )
    return _attach_ingested(out, src)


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
                    offer_map[sc] = str(o.get("en") or "")
        if isinstance(prices, list) and prices:
            for p in prices:
                if isinstance(p, dict):
                    sc = str(p.get("supermarketCode", ""))
                    row = dict(base)
                    row["supermarket"] = sc
                    row["price"] = pd.to_numeric(p.get("price"), errors="coerce")
                    row["offer"] = offer_map.get(sc, "")
                    rows.append(row)
        else:
            row = dict(base)
            row["supermarket"] = ""
            row["price"] = np.nan
            row["offer"] = ""
            rows.append(row)
    return normalize_supermarket_prices(pd.DataFrame(rows))


# --- hk-gld-tenders ---
def normalize_gld_tenders(df: pd.DataFrame) -> pd.DataFrame:
    """Drop all *Chinese duplicate columns, normalize to English snake_case, cast Y/N flags to boolean."""
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)

    snap_date = _normalize_date_str(src[_find_col(src, "snapshot_date")])
    issue_col = _find_col(src, "issue_datetime_hkt", "IssueDateTime")
    close_col = _find_col(src, "closing_datetime_hkt", "ClosingDateTime")
    issue_hkt = to_hkt_and_utc_columns(src[issue_col], default_tz="Asia/Hong_Kong")[0] if issue_col else pd.Series(pd.NA, index=src.index, dtype="string")
    close_hkt = to_hkt_and_utc_columns(src[close_col], default_tz="Asia/Hong_Kong")[0] if close_col else pd.Series(pd.NA, index=src.index, dtype="string")

    ts_col = _find_col(src, "timestamp_hkt", "ingested_hkt", "snapshot_date")
    ts_hkt, ts_utc = to_hkt_and_utc_columns(src[ts_col], default_tz="Asia/Hong_Kong")

    def _s(*cands: str) -> pd.Series:
        c = _find_col(src, *cands)
        return src[c].astype("string").str.strip() if c else pd.Series(pd.NA, index=src.index, dtype="string")

    def _b(*cands: str) -> pd.Series:
        c = _find_col(src, *cands)
        return parse_bool_series(src[c]) if c else pd.Series(pd.NA, index=src.index, dtype="boolean")

    out = pd.DataFrame(
        {
            "snapshot_date": snap_date,
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "tender_no": _s("tender_no", "TenderNo"),
            "issue_datetime_hkt": issue_hkt,
            "closing_datetime_hkt": close_hkt,
            "subject": _s("subject", "SubjectEnglish"),
            "qty_description": _s("qty_description", "ETQtyDescriptionEnglish"),
            "application": _s("application", "ETApplicationEnglish"),
            "delivery_schedule": _s("delivery_schedule", "DeliveryScheduleEnglish"),
            "req_department": _s("req_department", "ReqDepartmentNameEnglish"),
            "issuing_department": _s("issuing_department", "IssuingDepartmentNameEnglish"),
            "telephone_number": _s("telephone_number", "TelephoneNumber"),
            "fax": _s("fax", "Fax"),
            "email": _s("email", "Email"),
            "download_only": _b("download_only", "DownloadOnly"),
            "rev_closing_date_indicator": _b("rev_closing_date_indicator", "RevClosingDateIndicator"),
            "new_tender_indicator": _b("new_tender_indicator", "NewTenderIndicator"),
            "new_addendum_indicator": _b("new_addendum_indicator", "NewAddendumIndicator"),
            "status": _s("status", "Status"),
            "link": _s("link", "Link"),
        },
        index=src.index,
    )
    return _attach_ingested(out, src)


def parse_gld_tenders_xml(xml_bytes: bytes, today_hkt: str) -> pd.DataFrame:
    root = ET.fromstring(xml_bytes)
    records = [el for el in root if len(list(el)) >= 2]
    if not records:
        records = [el for el in root.iter() if _strip_ns(el.tag).lower() in ("tendernotice", "tender")]
    rows = []
    for rec in records:
        row = {"snapshot_date": today_hkt}
        for child in rec:
            tag = _strip_ns(child.tag)
            if tag.endswith("Chinese"):
                continue
            if len(list(child)) > 0:
                row[tag] = " | ".join(
                    f"{_strip_ns(gc.tag)}:{(gc.text or '').strip()}" for gc in child
                )
            else:
                row[tag] = child.text.strip() if child.text else None
        rows.append(row)
    return normalize_gld_tenders(pd.DataFrame(rows))


def _fetch_gld_tenders_from_archive(session: requests.Session, today_hkt: str) -> bytes:
    """Fallback to DATA.GOV.HK Historical Archive API when direct pcms2.gld.gov.hk access fails."""
    # DATA.GOV.HK Historical Archive API strictly rejects end >= today (HKT).
    end_dt = datetime.strptime(today_hkt, "%Y-%m-%d") - timedelta(days=1)
    start_str = (end_dt - timedelta(days=14)).strftime("%Y%m%d")
    end_str = end_dt.strftime("%Y%m%d")

    list_resp = session.get(
        DATA_GOV_ARCHIVE_LIST_URL,
        params={"url": GLD_TENDER_URL, "start": start_str, "end": end_str},
        timeout=(10, 25),
    )
    list_resp.raise_for_status()
    payload = list_resp.json()
    timestamps = payload.get("timestamps") if isinstance(payload, dict) else None
    if not timestamps:
        raise ValueError(
            f"DATA.GOV.HK archive returned no versions for {GLD_TENDER_URL} ({start_str}..{end_str})"
        )
    latest_ts = sorted(str(ts) for ts in timestamps)[-1]

    file_resp = session.get(
        DATA_GOV_ARCHIVE_GET_URL,
        params={"url": GLD_TENDER_URL, "time": latest_ts},
        timeout=(10, 30),
    )
    file_resp.raise_for_status()
    print(f"[INFO] hk-gld-tenders loaded via DATA.GOV.HK archive fallback (version={latest_ts}).")
    return file_resp.content


def fetch_gld_tenders(session: requests.Session, today_hkt: str) -> pd.DataFrame:
    try:
        with _force_ipv4():
            resp = session.get(GLD_TENDER_URL, timeout=(15, 30))
            resp.raise_for_status()
            xml_bytes = resp.content
    except requests.RequestException as direct_exc:
        print(
            f"[WARN] hk-gld-tenders direct IPv4 fetch failed ({direct_exc}); "
            "falling back to DATA.GOV.HK historical archive."
        )
        try:
            xml_bytes = _fetch_gld_tenders_from_archive(session, today_hkt)
        except Exception as archive_exc:
            raise RuntimeError(
                f"Direct IPv4 ({type(direct_exc).__name__}); "
                f"Archive fallback ({archive_exc})"
            ) from archive_exc
    return parse_gld_tenders_xml(xml_bytes, today_hkt)


FEED_CONFIGS: Dict[str, Dict[str, Any]] = {
    "hk-weather-forecast": {
        "normalizer": normalize_weather_forecast,
        "pk_cols": ["snapshot_date", "forecast_date"],
        "dtypes": {
            "snapshot_date": "string",
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "update_time": "string",
            "forecast_date": "string",
            "week": "string",
            "max_temp_c": "float64",
            "min_temp_c": "float64",
            "max_rh_pct": "float64",
            "min_rh_pct": "float64",
            "psr": "string",
            "forecast_weather": "string",
            "forecast_wind": "string",
        },
    },
    "hk-passenger-traffic": {
        "normalizer": normalize_passenger_traffic,
        "pk_cols": ["date", "control_point", "direction"],
        "dtypes": {
            "date": "string",
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "control_point": "string",
            "direction": "string",
            "hk_residents": "Int64",
            "mainland_visitors": "Int64",
            "other_visitors": "Int64",
            "total": "Int64",
        },
    },
    "hk-oil-prices": {
        "normalizer": normalize_oil_prices,
        "pk_cols": ["snapshot_date", "fuel_type", "oil_company"],
        "dtypes": {
            "snapshot_date": "string",
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "fuel_type": "string",
            "oil_company": "string",
            "pump_price_hkd_l": "float64",
        },
    },
    "hk-airport-flights": {
        "normalizer": normalize_airport_flights,
        "pk_cols": ["flight_date", "direction", "scheduled_time", "flight_no"],
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "flight_date": "string",
            "direction": "string",
            "scheduled_time": "string",
            "flight_no": "string",
            "airline": "string",
            "status": "string",
            "status_code": "string",
            "airport_codes": "string",
            "terminal": "string",
            "gate": "string",
            "aisle": "string",
            "baggage": "string",
        },
    },
    "hk-supermarket-prices": {
        "normalizer": normalize_supermarket_prices,
        "pk_cols": ["snapshot_date", "code", "supermarket"],
        "dtypes": {
            "snapshot_date": "string",
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "code": "string",
            "brand_en": "string",
            "name_en": "string",
            "cat1_en": "string",
            "cat2_en": "string",
            "cat3_en": "string",
            "supermarket": "string",
            "price": "float64",
            "offer": "string",
        },
    },
    "hk-gld-tenders": {
        "normalizer": normalize_gld_tenders,
        "pk_cols": ["snapshot_date", "tender_no"],
        "dtypes": {
            "snapshot_date": "string",
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "tender_no": "string",
            "issue_datetime_hkt": "string",
            "closing_datetime_hkt": "string",
            "subject": "string",
            "qty_description": "string",
            "application": "string",
            "delivery_schedule": "string",
            "req_department": "string",
            "issuing_department": "string",
            "telephone_number": "string",
            "fax": "string",
            "email": "string",
            "download_only": "boolean",
            "rev_closing_date_indicator": "boolean",
            "new_tender_indicator": "boolean",
            "new_addendum_indicator": "boolean",
            "status": "string",
            "link": "string",
        },
    },
}


def run_self_test() -> None:
    df_f = parse_hko_forecast(
        {
            "updateTime": "2026-12-06T11:30:00+08:00",
            "weatherForecast": [
                {
                    "forecastDate": "20261207",
                    "week": "Monday",
                    "forecastMaxtemp": {"value": 24},
                    "forecastMintemp": {"value": 18},
                    "forecastMaxrh": {"value": 80},
                    "forecastMinrh": {"value": 55},
                    "PSR": "Low",
                }
            ],
        },
        "2026-12-06",
    )
    assert len(df_f) == 1 and df_f.loc[0, "max_temp_c"] == 24.0 and df_f.loc[0, "forecast_date"] == "2026-12-07"

    df_p = parse_passenger_csv(
        "Date,Control Point,Arrival / Departure,Hong Kong Residents,Mainland Visitors,Other Visitors,Total,Unnamed: 7\n"
        "05-12-2026,Airport,Arrival,30000,12000,15000,57000,\n",
        datetime(2026, 11, 1, tzinfo=HKT),
    )
    assert len(df_p) == 1 and "Unnamed: 7" not in df_p.columns and int(df_p.loc[0, "total"]) == 57000

    df_o = parse_oil_prices_csv(
        "Auto-fuel Type,Oil Company,\"Pump Price\n(HKD / Litre)\"\nStandard Petrol,Shell,34.72\n",
        "2026-12-06",
    )
    assert len(df_o) == 1 and df_o.loc[0, "pump_price_hkd_l"] == 34.72
    sample_gld_xml = (
        b"<TenderNoticeList>"
        b"<GenerationDate>2026-12-30 13:56:15</GenerationDate>"
        b"<TenderNoticeRecord>"
        b"<TenderNo>A0600222026</TenderNo>"
        b"<IssueDateTime>2026-11-20 00:00:00</IssueDateTime>"
        b"<ClosingDateTime>2026-12-31 12:00:00</ClosingDateTime>"
        b"<SubjectEnglish>Supply of recycled paper</SubjectEnglish>"
        b"<SubjectChinese>\xe4\xbe\x9b\xe6\x87\x89\xe5\x86\x8d\xe9\x80\xa0\xe7\xb4\x99</SubjectChinese>"
        b"<DownloadOnly>N</DownloadOnly>"
        b"</TenderNoticeRecord>"
        b"</TenderNoticeList>"
    )
    df_g = parse_gld_tenders_xml(sample_gld_xml, "2026-12-30")
    assert len(df_g) == 1 and df_g.loc[0, "tender_no"] == "A0600222026" and bool(df_g.loc[0, "download_only"]) is False

    orig_gai = urllib3_cn.allowed_gai_family
    with _force_ipv4():
        assert urllib3_cn.allowed_gai_family() == socket.AF_INET
    assert urllib3_cn.allowed_gai_family is orig_gai

    class _MockResp:
        def __init__(self, *, content: bytes = b"", json_data: Any = None):
            self.content = content
            self._json = json_data

        def raise_for_status(self) -> None:
            return None

        def json(self) -> Any:
            return self._json

    class _MockSession:
        def __init__(self) -> None:
            self.calls: List[str] = []

        def get(self, url: str, **kwargs: Any) -> _MockResp:
            self.calls.append(url)
            if url == GLD_TENDER_URL:
                raise requests.ConnectionError("[Errno 101] Network is unreachable")
            if url == DATA_GOV_ARCHIVE_LIST_URL:
                params = kwargs.get("params", {})
                assert params.get("end") == "20261229", f"Expected yesterday end date, got {params}"
                assert params.get("start") == "20261215", f"Expected 14d lookback start date, got {params}"
                return _MockResp(json_data={"timestamps": ["20261228-1007", "20261229-1405"]})
            if url == DATA_GOV_ARCHIVE_GET_URL:
                assert kwargs.get("params", {}).get("time") == "20261229-1405"
                return _MockResp(content=sample_gld_xml)
            raise AssertionError(f"Unexpected URL: {url}")

    mock_sess = _MockSession()
    df_g_fb = fetch_gld_tenders(mock_sess, "2026-12-30")  # type: ignore[arg-type]
    assert len(df_g_fb) == 1 and df_g_fb.loc[0, "tender_no"] == "A0600222026"
    assert mock_sess.calls == [GLD_TENDER_URL, DATA_GOV_ARCHIVE_LIST_URL, DATA_GOV_ARCHIVE_GET_URL]
    print("[PASS] Category 4 (HK Daily Macro) self-test passed.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Category 4: HK Daily Macro, Prices, Aviation & Forecast.")
    parser.add_argument("--feed", choices=ALL_FEEDS)
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()

    if args.self_test:
        run_self_test()
        return

    hf_user = os.environ.get("HF_USERNAME", "WadeHo").strip()
    now_utc = datetime.now(timezone.utc)
    now_hkt = now_utc.astimezone(HKT)
    today_hkt = now_hkt.strftime("%Y-%m-%d")
    yesterday_hkt = (now_hkt - timedelta(days=1)).strftime("%Y-%m-%d")
    month_str = now_hkt.strftime("%Y-%m")
    run_utc_str = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    run_hkt_str = now_hkt.strftime("%Y-%m-%dT%H:%M:%S+08:00")

    session = build_session()
    fetchers: Dict[str, Callable[[requests.Session], pd.DataFrame]] = {
        "hk-weather-forecast": lambda s: fetch_weather_forecast(s, today_hkt),
        "hk-passenger-traffic": lambda s: fetch_passenger_traffic(s, now_hkt),
        "hk-oil-prices": lambda s: fetch_oil_prices(s, today_hkt),
        "hk-airport-flights": lambda s: fetch_airport_flights(s, yesterday_hkt),
        "hk-supermarket-prices": lambda s: fetch_supermarket_prices(s, today_hkt),
        "hk-gld-tenders": lambda s: fetch_gld_tenders(s, today_hkt),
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
        print(f"Category 4 finished with errors in: {failed}")
        sys.exit(1)
    print("Category 4 completed successfully.")


if __name__ == "__main__":
    main()
