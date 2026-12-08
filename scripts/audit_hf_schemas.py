#!/usr/bin/env python3
"""Read-only local audit script for public Hugging Face monthly Parquet datasets (No HF_TOKEN required).

Prints a Markdown table summarizing rows, column count, 48h unique snapshot coverage %,
CJK/bilingual duplicate column flags, and string-typed numeric column flags across all 31 feeds.
"""

from __future__ import annotations

import argparse
import io
import re
import sys
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Tuple

import pandas as pd
import pyarrow.parquet as pq
import requests

HKT = timezone(timedelta(hours=8))
CJK_RE = re.compile(r"[\u3400-\u9fff\uf900-\ufaff]")
NUMERIC_STR_RE = re.compile(r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)%?$")

# (category_label, cadence, feeds)
CATALOG: List[Tuple[str, str, List[str]]] = [
    (
        "Cat 1",
        "hourly",
        [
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
        ],
    ),
    (
        "Cat 2",
        "hourly",
        [
            "hk-mtr-status",
            "hk-journey-time",
            "hk-traffic-speed",
            "hk-traffic-news",
            "hk-carpark-vacancy",
            "hk-border-waiting",
        ],
    ),
    (
        "Cat 3",
        "hourly",
        [
            "hk-ae-waiting",
            "hk-water-suspension",
        ],
    ),
    (
        "Cat 4",
        "daily",
        [
            "hk-weather-forecast",
            "hk-passenger-traffic",
            "hk-oil-prices",
            "hk-airport-flights",
            "hk-supermarket-prices",
            "hk-gld-tenders",
        ],
    ),
    (
        "Cat 5",
        "hourly",
        [
            "sg-nea-wbgt",
            "jp-tepco-grid",
            "uk-grid-carbon",
            "global-cloud-incidents",
            "noaa-space-weather",
            "tw-taipower-generation",
        ],
    ),
]

# Columns legitimately stored as strings even when values look numeric (IDs, codes, dates, phone numbers)
EXEMPT_STRING_NUMERIC_COLS = {
    "segment_id",
    "irn_version",
    "park_id",
    "station_id",
    "location_id",
    "destination_id",
    "incident_id",
    "incident_number",
    "id",
    "case_id",
    "tender_no",
    "code",
    "flight_no",
    "gate",
    "terminal",
    "aisle",
    "baggage",
    "journey_type",
    "api_status",
    "status_code",
    "aqhi_raw",
    "visibility_raw",
    "telephone_number",
    "telephonenumber",
    "fax",
    "forecast_date",
    "date",
    "date_jst",
    "time_jst",
    "time",
    "scheduled_time",
    "snapshot_date",
    "flight_date",
}


def _detect_header_issues(cols: List[str]) -> List[str]:
    issues: List[str] = []
    col_set = set(cols)
    for c in cols:
        cs = str(c)
        if CJK_RE.search(cs):
            issues.append(f"CJK:{cs[:20]}")
        elif cs.endswith("_CN") and (cs[:-3] + "_EN") in col_set:
            issues.append(f"CN_DUP:{cs}")
        elif cs.endswith("Chinese") and (cs[:-7] + "English") in col_set:
            issues.append(f"CN_DUP:{cs}")
        elif cs.strip().lower().startswith("unnamed:") or "\n" in cs or "|" in cs:
            issues.append(f"MALFORMED:{cs[:20]}")
    return issues


def _detect_string_numeric_cols(df: pd.DataFrame) -> List[str]:
    flagged: List[str] = []
    for col in df.columns:
        low = str(col).strip().lower()
        if low in EXEMPT_STRING_NUMERIC_COLS:
            continue
        if any(
            k in low
            for k in (
                "timestamp",
                "ingested",
                "snapshot",
                "datetime",
                "update_time",
                "begin_utc",
                "end_utc",
                "from_utc",
                "to_utc",
                "time_tag",
                "start_time",
                "end_time",
                "issue_time",
                "curr_time",
                "window_end",
                "_raw",
                "_id",
            )
        ):
            continue
        ser = df[col]
        if pd.api.types.is_numeric_dtype(ser) or pd.api.types.is_bool_dtype(ser) or pd.api.types.is_datetime64_any_dtype(ser):
            continue
        vals = (
            ser.dropna()
            .astype(str)
            .str.strip()
            .loc[lambda s: ~s.isin(["", "-", "--", "N/A", "None", "nan", "<NA>"])]
        )
        if len(vals) == 0:
            continue
        sample = vals.head(200)
        num_hits = sample.str.replace(",", "", regex=False).str.match(NUMERIC_STR_RE).mean()
        if num_hits >= 0.8:
            flagged.append(str(col))
    return flagged


def _extract_utc_timestamps(df: pd.DataFrame) -> Optional[pd.Series]:
    # Prefer canonical timestamp_utc / timestamp_hkt, fallback to ingested_utc or legacy fields
    for col in ("timestamp_utc", "timestamp_hkt", "ingested_utc", "ingested_hkt", "snapshot_hkt", "end_time", "from_utc", "time_tag", "DateTime", "ANNOUNCEMENT_DATE", "snapshot_date", "Date"):
        if col in df.columns:
            s = df[col]
            if isinstance(s.dtype, pd.DatetimeTZDtype):
                return s.dt.tz_convert("UTC")
            dt = pd.to_datetime(s, utc=True, format="mixed", errors="coerce")
            if dt.notna().any():
                return dt
    if "Date time" in df.columns:
        c = df["Date time"].astype(str).str.strip().str.replace(r"\.0$", "", regex=True)
        dt = pd.to_datetime(c, format="%Y%m%d%H%M", errors="coerce")
        if dt.notna().any():
            return dt.dt.tz_localize("Asia/Hong_Kong", ambiguous="NaT", nonexistent="NaT").dt.tz_convert("UTC")
    return None


def _compute_window_coverage(df: pd.DataFrame, cadence: str, now_utc: datetime, window_hours: int) -> Tuple[str, Optional[float]]:
    ts = _extract_utc_timestamps(df)
    if ts is None or ts.dropna().empty:
        return "N/A", None
    ts_valid = ts.dropna()
    cutoff = pd.Timestamp(now_utc - timedelta(hours=window_hours))
    recent = ts_valid[ts_valid >= cutoff]
    if cadence == "daily":
        expected = max(1, round(window_hours / 24))
        distinct = int(recent.dt.floor("D").nunique())
    else:
        expected = max(1, window_hours)
        distinct = int(recent.dt.floor("h").nunique())
    pct = min(100.0, (distinct / expected) * 100.0)
    return f"{distinct}/{expected} ({pct:.1f}%)", pct


def audit_feed(
    session: requests.Session,
    hf_user: str,
    feed: str,
    cadence: str,
    month_str: str,
    now_utc: datetime,
    window_hours: int,
) -> Dict[str, object]:
    url = f"https://huggingface.co/datasets/{hf_user}/{feed}/resolve/main/data/{month_str}.parquet"
    try:
        resp = session.get(url, timeout=(10, 30))
        if resp.status_code != 200:
            return {
                "feed": feed,
                "rows": 0,
                "cols": 0,
                "coverage": f"HTTP {resp.status_code}",
                "coverage_pct": None,
                "cjk_flag": "ERR",
                "str_num_flag": "ERR",
            }
        table = pq.read_table(io.BytesIO(resp.content))
        df = table.to_pandas()
        header_issues = _detect_header_issues(list(df.columns))
        str_num_cols = _detect_string_numeric_cols(df)
        cov_str, cov_pct = _compute_window_coverage(df, cadence, now_utc, window_hours)

        cjk_flag = "OK" if not header_issues else f"FLAG ({len(header_issues)}: {', '.join(header_issues[:3])})"
        str_num_flag = "OK" if not str_num_cols else f"FLAG ({', '.join(str_num_cols[:4])})"
        return {
            "feed": feed,
            "rows": len(df),
            "cols": len(df.columns),
            "coverage": cov_str,
            "coverage_pct": cov_pct,
            "cjk_flag": cjk_flag,
            "str_num_flag": str_num_flag,
        }
    except Exception as exc:
        return {
            "feed": feed,
            "rows": 0,
            "cols": 0,
            "coverage": f"ERR: {str(exc)[:40]}",
            "coverage_pct": None,
            "cjk_flag": "ERR",
            "str_num_flag": "ERR",
        }


def main() -> None:
    now_utc = datetime.now(timezone.utc)
    default_month = now_utc.astimezone(HKT).strftime("%Y-%m")

    parser = argparse.ArgumentParser(description="Read-only local schema & coverage audit for public HF Parquet files.")
    parser.add_argument("--hf-user", default="WadeHo", help="Hugging Face username/org (default: WadeHo)")
    parser.add_argument("--month", default=default_month, help="Parquet month YYYY-MM (default: current HKT month)")
    parser.add_argument("--hours", type=int, default=48, help="Coverage lookback window in hours (default: 48)")
    parser.add_argument("--feeds", default="", help="Optional comma-separated subset of feed slugs")
    args = parser.parse_args()

    filter_set = {f.strip() for f in args.feeds.split(",") if f.strip()} if args.feeds else None
    session = requests.Session()
    session.headers.update({"User-Agent": "hk-open-data-pipelines-audit/1.0"})

    print(f"# Hugging Face Public Schema & Coverage Audit (`{args.hf_user}`, `data/{args.month}.parquet`)")
    print(f"- Audited at: `{now_utc.strftime('%Y-%m-%dT%H:%M:%SZ')}` | Coverage window: `{args.hours}h` (no token required)\n")
    print("| Cat | Feed | Cadence | Rows | Cols | 48h Snapshot Coverage | CJK / Dup Headers | String-Typed Numerics |")
    print("| :--- | :--- | :--- | ---: | ---: | :--- | :--- | :--- |")

    hourly_covs: List[float] = []
    cjk_flagged = 0
    str_num_flagged = 0
    total_audited = 0

    for cat, cadence, feeds in CATALOG:
        for feed in feeds:
            if filter_set and feed not in filter_set:
                continue
            res = audit_feed(session, args.hf_user, feed, cadence, args.month, now_utc, args.hours)
            total_audited += 1
            if cadence == "hourly" and isinstance(res["coverage_pct"], float):
                hourly_covs.append(res["coverage_pct"])
            if str(res["cjk_flag"]).startswith("FLAG"):
                cjk_flagged += 1
            if str(res["str_num_flag"]).startswith("FLAG"):
                str_num_flagged += 1
            cjk_cell = str(res["cjk_flag"]).replace("|", "\\|").replace("\n", " ")
            num_cell = str(res["str_num_flag"]).replace("|", "\\|").replace("\n", " ")
            cov_cell = str(res["coverage"]).replace("|", "\\|").replace("\n", " ")
            print(
                f"| {cat} | `{res['feed']}` | {cadence} | {res['rows']} | {res['cols']} | "
                f"{cov_cell} | {cjk_cell} | {num_cell} |"
            )

    avg_cov = (sum(hourly_covs) / len(hourly_covs)) if hourly_covs else 0.0
    print(
        f"\n**Summary**: Audited `{total_audited}` feeds | "
        f"Avg hourly {args.hours}h coverage: `{avg_cov:.1f}%` | "
        f"CJK/dup header flags: `{cjk_flagged}` | "
        f"String-typed numeric flags: `{str_num_flagged}`"
    )


if __name__ == "__main__":
    main()
