"""Category 3 — Hong Kong Public Healthcare & Civic Utilities (2 Hourly Feeds).

Feeds:
  - hk-ae-waiting        (HA A&E v2 waiting times across 18 public hospitals)
  - hk-water-suspension  (WSD temporary water suspension notices pipe-delimited CSV, Soft-fail)
"""

from __future__ import annotations

import argparse
import csv
import io
import os
import re
import ssl
import sys
import traceback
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
    parse_bool_series,
    parse_numeric_series,
    sync_monthly_parquet_to_hf,
    to_hkt_and_utc_columns,
)

HKT = timezone(timedelta(hours=8))
LOG_PATH = Path("quality_log_cat3_hk_public_civic.csv")
SOFT_FAIL_FEEDS = {"hk-water-suspension"}

AE_URL = "https://www.ha.org.hk/opendata/aed/aedwtdata2-en.json"
WSD_URL = "https://www.esd.wsd.gov.hk/wsms_open_data/WSMS_OPEN_DATA(all).csv"
ALL_FEEDS = ["hk-ae-waiting", "hk-water-suspension"]


class LegacyTLSAdapter(HTTPAdapter):
    def init_poolmanager(self, *args, **kwargs):
        ctx = ssl.create_default_context()
        ctx.set_ciphers("DEFAULT:@SECLEVEL=1")
        ctx.options |= getattr(ssl, "OP_LEGACY_SERVER_CONNECT", 0x4)
        kwargs["ssl_context"] = ctx
        return super().init_poolmanager(*args, **kwargs)


def build_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(total=3, backoff_factor=1.5, status_forcelist=[429, 500, 502, 503, 504])
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.mount("https://www.esd.wsd.gov.hk", LegacyTLSAdapter(max_retries=retry))
    session.headers.update({"User-Agent": "hk-open-data-pipelines/2.0"})
    return session


def _extract_num(val: Any) -> float:
    if val is None or pd.isna(val):
        return np.nan
    m = re.search(r"(\d+(?:\.\d+)?)", str(val))
    return float(m.group(1)) if m else np.nan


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


# --- hk-ae-waiting ---
def normalize_ae_waiting(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    src = drop_cjk_and_unnamed_cols(df)
    ts_src = src["timestamp_hkt"] if "timestamp_hkt" in src.columns else src["timestamp_utc"]
    ts_hkt, ts_utc = to_hkt_and_utc_columns(ts_src, default_tz="Asia/Hong_Kong", dayfirst=True)
    out = pd.DataFrame(
        {
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "hospital_name": src["hospital_name"].astype("string").str.strip(),
            "t1wt": src["t1wt"].astype("string").str.strip() if "t1wt" in src.columns else pd.Series("", index=src.index, dtype="string"),
            "manage_t1": parse_bool_series(src["manage_t1"]) if "manage_t1" in src.columns else pd.Series(pd.NA, index=src.index, dtype="boolean"),
            "t2wt": src["t2wt"].astype("string").str.strip() if "t2wt" in src.columns else pd.Series("", index=src.index, dtype="string"),
            "manage_t2": parse_bool_series(src["manage_t2"]) if "manage_t2" in src.columns else pd.Series(pd.NA, index=src.index, dtype="boolean"),
            "t3_p50_raw": src["t3_p50_raw"].astype("string").str.strip() if "t3_p50_raw" in src.columns else pd.Series("", index=src.index, dtype="string"),
            "t3_p50_min": parse_numeric_series(src["t3_p50_min"]),
            "t3_p95_raw": src["t3_p95_raw"].astype("string").str.strip() if "t3_p95_raw" in src.columns else pd.Series("", index=src.index, dtype="string"),
            "t3_p95_min": parse_numeric_series(src["t3_p95_min"]),
            "t45_p50_raw": src["t45_p50_raw"].astype("string").str.strip() if "t45_p50_raw" in src.columns else pd.Series("", index=src.index, dtype="string"),
            "t45_p50_hr": parse_numeric_series(src["t45_p50_hr"]),
            "t45_p95_raw": src["t45_p95_raw"].astype("string").str.strip() if "t45_p95_raw" in src.columns else pd.Series("", index=src.index, dtype="string"),
            "t45_p95_hr": parse_numeric_series(src["t45_p95_hr"]),
        },
        index=src.index,
    )
    return out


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

    ts_hkt, ts_utc = to_hkt_and_utc_columns(df["raw_update_time"], default_tz="Asia/Hong_Kong", dayfirst=True)
    if ts_utc.isna().all():
        now_ts = pd.Series([pd.Timestamp.now(tz="Asia/Hong_Kong")] * len(df))
        ts_hkt, ts_utc = to_hkt_and_utc_columns(now_ts, default_tz="Asia/Hong_Kong")
    df["timestamp_hkt"] = ts_hkt
    df["timestamp_utc"] = ts_utc

    df = normalize_ae_waiting(df)
    return df.dropna(subset=["timestamp_hkt", "hospital_name"]).reset_index(drop=True)


def fetch_ae_waiting(session: requests.Session) -> pd.DataFrame:
    resp = session.get(AE_URL, timeout=(10, 25))
    resp.raise_for_status()
    return parse_ae_payload(resp.json())


# --- hk-water-suspension ---
def _parse_wsd_pipe_fields(parts: List[str]) -> Dict[str, str]:
    def _at(i: int) -> str:
        return parts[i].strip() if i < len(parts) else ""

    return {
        "case_id": _at(0),
        "water_type": _at(1),
        "district": _at(3),
        "suspension_type": _at(5),
        "start_time_hkt": _at(7),
        "end_time_hkt": _at(8),
        "location": _at(9),
        "reason": _at(11),
        "status": _at(13),
    }


def _decode_wsd_bytes(raw_bytes: bytes) -> str:
    for enc in ("utf-8-sig", "big5hkscs", "cp950"):
        try:
            text = raw_bytes.decode(enc)
            if "\ufffd" not in text:
                return text
        except UnicodeDecodeError:
            continue
    return raw_bytes.decode("utf-8-sig", errors="replace")


def parse_wsd_pipe_bytes(raw_bytes: bytes) -> pd.DataFrame:
    """Parse WSD pipe-delimited bilingual records, keeping English snake_case columns only."""
    text = _decode_wsd_bytes(raw_bytes).strip()
    if not text:
        return pd.DataFrame()
    rows: List[Dict[str, str]] = []
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        parts = line.split("|")
        if len(parts) < 8:
            continue
        first = parts[0].strip().lower()
        if first in ("case_id", "case no", "case no.", "ref no", "ref_no", "case number"):
            continue
        rows.append(_parse_wsd_pipe_fields(parts))
    return normalize_water_suspension(pd.DataFrame(rows))


def normalize_water_suspension(df: pd.DataFrame) -> pd.DataFrame:
    """Idempotently normalize WSD records, including recovery of legacy comma-split pipe rows."""
    if df is None or df.empty:
        return pd.DataFrame()

    if "case_id" not in df.columns and any("|" in str(c) for c in df.columns):
        # Recover legacy corrupted Parquet where comma-splitting pushed pipe rows into headers
        data_cols = [c for c in df.columns if c not in ("ingested_utc", "ingested_hkt")]
        reconstructed: List[Dict[str, Any]] = []
        for _, row in df.iterrows():
            cells = [str(row[c]).strip() for c in data_cols if pd.notna(row[c]) and str(row[c]).strip() != ""]
            raw_line = ", ".join(cells)
            parsed = _parse_wsd_pipe_fields(raw_line.split("|"))
            for ic in ("ingested_utc", "ingested_hkt"):
                if ic in df.columns:
                    parsed[ic] = row[ic]
            reconstructed.append(parsed)
        src = pd.DataFrame(reconstructed, index=df.index)
    else:
        src = drop_cjk_and_unnamed_cols(df)

    start_raw = src["start_time_hkt"] if "start_time_hkt" in src.columns else pd.Series(pd.NA, index=src.index, dtype="string")
    end_raw = src["end_time_hkt"] if "end_time_hkt" in src.columns else pd.Series(pd.NA, index=src.index, dtype="string")
    start_hkt, start_utc = to_hkt_and_utc_columns(start_raw, default_tz="Asia/Hong_Kong", dayfirst=True)
    end_hkt, _ = to_hkt_and_utc_columns(end_raw, default_tz="Asia/Hong_Kong", dayfirst=True)

    if "timestamp_hkt" in src.columns:
        ts_hkt, ts_utc = to_hkt_and_utc_columns(src["timestamp_hkt"], default_tz="Asia/Hong_Kong")
    else:
        ts_hkt, ts_utc = start_hkt.copy(), start_utc.copy()

    if ts_utc.isna().any() and "ingested_hkt" in src.columns:
        ing_hkt, ing_utc = to_hkt_and_utc_columns(src["ingested_hkt"], default_tz="Asia/Hong_Kong")
        ts_hkt = ts_hkt.fillna(ing_hkt)
        ts_utc = ts_utc.fillna(ing_utc)

    def _s(col: str) -> pd.Series:
        return src[col].astype("string").str.strip() if col in src.columns else pd.Series("", index=src.index, dtype="string")

    out = pd.DataFrame(
        {
            "timestamp_hkt": ts_hkt,
            "timestamp_utc": ts_utc,
            "case_id": _s("case_id"),
            "water_type": _s("water_type"),
            "district": _s("district"),
            "suspension_type": _s("suspension_type"),
            "start_time_hkt": start_hkt,
            "end_time_hkt": end_hkt,
            "location": _s("location"),
            "reason": _s("reason"),
            "status": _s("status"),
        },
        index=src.index,
    )
    return _attach_ingested(out, src)


def fetch_wsd_csv(session: requests.Session) -> pd.DataFrame:
    resp = session.get(WSD_URL, timeout=(15, 25))
    resp.raise_for_status()
    return parse_wsd_pipe_bytes(resp.content)


FEED_CONFIGS: Dict[str, Dict[str, Any]] = {
    "hk-ae-waiting": {
        "normalizer": normalize_ae_waiting,
        "pk_cols": ["timestamp_hkt", "hospital_name"],
        "sort_by_pk": True,
        "assert_unique_pk": True,
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "hospital_name": "string",
            "t1wt": "string",
            "manage_t1": "boolean",
            "t2wt": "string",
            "manage_t2": "boolean",
            "t3_p50_raw": "string",
            "t3_p50_min": "float64",
            "t3_p95_raw": "string",
            "t3_p95_min": "float64",
            "t45_p50_raw": "string",
            "t45_p50_hr": "float64",
            "t45_p95_raw": "string",
            "t45_p95_hr": "float64",
        },
    },
    "hk-water-suspension": {
        "normalizer": normalize_water_suspension,
        "pk_cols": ["case_id", "start_time_hkt", "status"],
        "dtypes": {
            "timestamp_hkt": "string",
            "timestamp_utc": "datetime64[us, UTC]",
            "case_id": "string",
            "water_type": "string",
            "district": "string",
            "suspension_type": "string",
            "start_time_hkt": "string",
            "end_time_hkt": "string",
            "location": "string",
            "reason": "string",
            "status": "string",
        },
    },
}


def run_self_test() -> None:
    df = parse_ae_payload(
        {
            "waitTime": [{"hospName": "Queen Mary Hospital", "manageT1case": "N", "manageT2case": "Y", "t3p50": "25 minutes", "t45p95": "4.0 hours"}],
            "updateTime": "5/12/2026 12:45AM",
        }
    )
    assert len(df) == 1 and df.loc[0, "t3_p50_min"] == 25.0 and bool(df.loc[0, "manage_t2"]) is True

    wsd_sample = (
        "2026120316709|Salt Water|鹹水|Eastern|東區|Emergency|緊急停水|03-12-2026 15:40|03-12-2026 22:30|"
        "Model Lane|模範里|Main burst|爆水管|Supply resumed|供水已恢復\n"
    ).encode("utf-8")
    df_w = parse_wsd_pipe_bytes(wsd_sample)
    assert len(df_w) == 1 and df_w.loc[0, "case_id"] == "2026120316709" and df_w.loc[0, "district"] == "Eastern"
    print("[PASS] Category 3 (HK Public & Civic) self-test passed.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Category 3: HK Public Healthcare & Civic Utilities.")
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
            if feed == "hk-ae-waiting":
                df = fetch_ae_waiting(session)
                if df.empty:
                    raise ValueError("Parsed 0 A&E rows.")
            elif feed == "hk-water-suspension":
                df = fetch_wsd_csv(session)
                if df.empty:
                    append_log({
                        "run_utc": run_utc_str,
                        "feed": feed,
                        "rows_fetched": 0,
                        "total_hf_rows": 0,
                        "status": "EMPTY_OK",
                        "note": "No active records",
                    })
                    continue
                df["ingested_utc"] = run_utc_str
                df["ingested_hkt"] = run_hkt_str
            else:
                raise ValueError(f"Unknown feed: {feed}")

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
        print(f"Category 3 finished with hard errors in: {hard_failed}")
        sys.exit(1)
    print(f"Category 3 completed. Soft-failed (if any): {failed}")


if __name__ == "__main__":
    main()
