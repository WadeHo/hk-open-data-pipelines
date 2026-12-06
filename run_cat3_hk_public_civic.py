"""Category 3 — Hong Kong Public Healthcare & Civic Utilities (2 Hourly Feeds).

Feeds:
  - hk-ae-waiting        (HA A&E v2 waiting times across 18 public hospitals)
  - hk-water-suspension  (WSD temporary water suspension notices CSV, Soft-fail)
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
from typing import Any, Dict, List, Tuple

import numpy as np
import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from hf_sync import sync_monthly_parquet_to_hf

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


def _to_hkt_and_utc(series: pd.Series) -> Tuple[pd.Series, pd.Series]:
    dt = pd.to_datetime(series, errors="coerce")
    if dt.dt.tz is None:
        hkt = dt.dt.tz_localize("Asia/Hong_Kong", ambiguous="NaT", nonexistent="NaT")
    else:
        hkt = dt.dt.tz_convert("Asia/Hong_Kong")
    return hkt, hkt.dt.tz_convert("UTC")


def _extract_num(val: Any) -> float:
    if val is None:
        return np.nan
    m = re.search(r"(\d+(?:\.\d+)?)", str(val))
    return float(m.group(1)) if m else np.nan


def append_log(row: dict) -> None:
    file_exists = LOG_PATH.exists()
    fieldnames = ["run_utc", "feed", "rows_fetched", "total_hf_rows", "status", "note"]
    with LOG_PATH.open("a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if not file_exists:
            writer.writeheader()
        writer.writerow(row)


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


def fetch_ae_waiting(session: requests.Session) -> pd.DataFrame:
    resp = session.get(AE_URL, timeout=(10, 25))
    resp.raise_for_status()
    return parse_ae_payload(resp.json())


def fetch_wsd_csv(session: requests.Session) -> pd.DataFrame:
    resp = session.get(WSD_URL, timeout=(15, 25))
    resp.raise_for_status()
    text = resp.content.decode("utf-8-sig", errors="replace").strip()
    if not text:
        return pd.DataFrame()
    all_rows = [r for r in csv.reader(io.StringIO(text)) if any(cell.strip() for cell in r)]
    if not all_rows:
        return pd.DataFrame()
    header_idx = next((i for i, r in enumerate(all_rows) if len(r) >= 5), 0)
    raw_headers = [c.strip() or f"col_{idx}" for idx, c in enumerate(all_rows[header_idx])]
    # Deduplicate any repeated header names
    seen: Dict[str, int] = {}
    headers: List[str] = []
    for h in raw_headers:
        count = seen.get(h, 0)
        headers.append(h if count == 0 else f"{h}_{count}")
        seen[h] = count + 1
    n_cols = len(headers)
    data_rows = []
    for r in all_rows[header_idx + 1 :]:
        if len(r) == n_cols:
            data_rows.append([c.strip() for c in r])
        elif len(r) > n_cols:
            data_rows.append(
                [c.strip() for c in r[: n_cols - 1]]
                + [", ".join(c.strip() for c in r[n_cols - 1 :])]
            )
    return pd.DataFrame(data_rows, columns=headers)


def run_self_test() -> None:
    df = parse_ae_payload(
        {
            "waitTime": [{"hospName": "Queen Mary Hospital", "t3p50": "25 minutes", "t45p95": "4.0 hours"}],
            "updateTime": "5/12/2026 12:45AM",
        }
    )
    assert len(df) == 1 and df.loc[0, "t3_p50_min"] == 25.0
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
        try:
            if feed == "hk-ae-waiting":
                df = fetch_ae_waiting(session)
                if df.empty:
                    raise ValueError("Parsed 0 A&E rows.")
                total = sync_monthly_parquet_to_hf(
                    new_df=df,
                    repo_id=repo_id,
                    month_str=month_str,
                    pk_cols=["timestamp_hkt", "hospital_name"],
                    sort_by_pk=True,
                    assert_unique_pk=True,
                )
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
                total = sync_monthly_parquet_to_hf(new_df=df, repo_id=repo_id, month_str=month_str)
            else:
                raise ValueError(f"Unknown feed: {feed}")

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
