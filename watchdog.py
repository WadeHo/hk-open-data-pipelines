"""Read-Only Data Quality Watchdog for hk-open-data-pipelines v2 (31 Feeds, 5 Categories).

Audits all 5 domain category quality logs + Hugging Face monthly Parquet
existence, size, 24h snapshot coverage %, and schema hygiene (CJK/bilingual
duplicate headers and column-count drift). Writes a detailed Markdown report
to GitHub Actions Step Summary and exits non-zero on any blocking anomaly
(FAIL / HIGH / CRITICAL) so GitHub automatically notifies the repository owner.
"""

from __future__ import annotations

import argparse
import os
import re
import smtplib
import sys
import tempfile
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

import pandas as pd
import pyarrow.parquet as pq

HKT = timezone(timedelta(hours=8))
CJK_RE = re.compile(r"[\u3400-\u9fff\uf900-\ufaff]")

# Coverage thresholds for hourly feeds (distinct snapshot hours in past 24h / 24)
COVERAGE_WARN_PCT = 75.0   # < 18/24 -> WARN
COVERAGE_FAIL_PCT = 50.0   # < 12/24 -> FAIL (core hourly feeds)
BLOCKING_SEVERITIES = {"FAIL", "HIGH", "CRITICAL"}

# Day-1 HKT grace hours before requiring the new month's Parquet file on HF
# (Cat 4 daily runs at 09:15 HKT -> allow until 12:00 HKT; hourly runs at :05-:45 -> allow until 02:00 HKT)
ROLLOVER_GRACE_HOURS_HKT: Dict[str, int] = {
    "hourly": 2,
    "daily": 12,
}

# (log_file, expected_max_age_hours, cadence, feeds_list)
CATEGORY_SPECS: List[Tuple[str, float, str, List[str]]] = [
    (
        "quality_log_cat1_hk_weather_env.csv",
        12.0,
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
        "quality_log_cat2_hk_transport_border.csv",
        12.0,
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
        "quality_log_cat3_hk_public_civic.csv",
        12.0,
        "hourly",
        [
            "hk-ae-waiting",
            "hk-water-suspension",
        ],
    ),
    (
        "quality_log_cat4_hk_daily_macro.csv",
        36.0,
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
        "quality_log_cat5_global_grid_cloud.csv",
        12.0,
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

# Expected clean column count ranges (min_cols, max_cols) per feed for drift detection
EXPECTED_COL_RANGES: Dict[str, Tuple[int, int]] = {
    "hk-microclimate": (13, 15),
    "hk-rainfall": (9, 11),
    "hk-visibility": (5, 7),
    "hk-solar-uv": (6, 8),
    "hk-lightning": (7, 9),
    "hk-tide": (4, 6),
    "hk-pressure": (4, 6),
    "hk-heat-index": (4, 6),
    "hk-aqhi": (6, 8),
    "hk-epd-pollutants": (9, 11),
    "hk-weather-warnings": (7, 9),
    "hk-mtr-status": (10, 12),
    "hk-journey-time": (7, 9),
    "hk-traffic-speed": (6, 8),
    "hk-traffic-news": (15, 17),
    "hk-carpark-vacancy": (7, 9),
    "hk-border-waiting": (6, 8),
    "hk-ae-waiting": (15, 17),
    "hk-water-suspension": (11, 13),
    "hk-weather-forecast": (13, 15),
    "hk-passenger-traffic": (9, 11),
    "hk-oil-prices": (6, 8),
    "hk-airport-flights": (14, 16),
    "hk-supermarket-prices": (12, 14),
    "hk-gld-tenders": (21, 23),
    "sg-nea-wbgt": (7, 9),
    "jp-tepco-grid": (9, 11),
    "uk-grid-carbon": (16, 20),
    "global-cloud-incidents": (11, 13),
    "noaa-space-weather": (9, 11),
    "tw-taipower-generation": (8, 10),
}

SOFT_FAIL_FEEDS = {"hk-water-suspension", "tw-taipower-generation"}
EVENT_EMPTY_OK_FEEDS = {
    "hk-weather-warnings",
    "hk-traffic-news",
    "hk-water-suspension",
    "global-cloud-incidents",
}


@dataclass
class AlertItem:
    feed: str
    category_log: str
    issue_type: str
    severity: str
    detail: str
    last_ok_hkt: str


@dataclass
class FeedCoverageStat:
    feed: str
    cadence: str
    snapshots_24h: int
    expected_24h: int
    coverage_pct: float
    coverage_status: str
    last_ok_hkt: str
    schema_status: str = "N/A"
    col_count: Optional[int] = None


def _fmt_hkt(dt: Optional[pd.Timestamp]) -> str:
    if dt is None or pd.isna(dt):
        return "Never"
    if dt.tzinfo is None:
        dt = dt.tz_localize("UTC")
    return dt.tz_convert("Asia/Hong_Kong").strftime("%Y-%m-%d %H:%M HKT")


def _prev_month_str(now_hkt: datetime) -> str:
    first_of_month = now_hkt.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    return (first_of_month - timedelta(days=1)).strftime("%Y-%m")


def resolve_hf_target_months(now_hkt: datetime, cadence: str) -> Tuple[str, Optional[str]]:
    """Return (primary_month, fallback_month) for HF Parquet verification.

    On Day 1 of a new HKT month before the cadence grace cutoff, allow falling
    back to the previous month's Parquet if the new month's file is not yet created.
    """
    curr_month = now_hkt.strftime("%Y-%m")
    grace_hour = ROLLOVER_GRACE_HOURS_HKT.get(cadence, 2)
    if now_hkt.day == 1 and now_hkt.hour < grace_hour:
        return curr_month, _prev_month_str(now_hkt)
    return curr_month, None


def audit_schema_columns(
    feed: str,
    category_log: str,
    columns: Sequence[str],
) -> Tuple[List[AlertItem], str]:
    """Check a feed's Parquet column list for CJK headers, bilingual duplicates, and column drift."""
    cols = [str(c) for c in columns]
    col_set = set(cols)
    alerts: List[AlertItem] = []
    flags: List[str] = []
    is_soft = feed in SOFT_FAIL_FEEDS

    cjk_cols = [c for c in cols if CJK_RE.search(c)]
    if cjk_cols:
        flags.append(f"CJK({len(cjk_cols)})")
        alerts.append(
            AlertItem(
                feed=feed,
                category_log=category_log,
                issue_type="SCHEMA_CJK_HEADER",
                severity="WARN" if is_soft else "HIGH",
                detail=f"Found {len(cjk_cols)} CJK column name(s): {', '.join(cjk_cols[:4])}",
                last_ok_hkt="Schema Check",
            )
        )

    dup_cn = [
        c
        for c in cols
        if (c.endswith("_CN") and (c[:-3] + "_EN") in col_set)
        or (c.endswith("Chinese") and (c[:-7] + "English") in col_set)
    ]
    malformed = [
        c
        for c in cols
        if c.strip().lower().startswith("unnamed:") or "\n" in c or "\r" in c or "|" in c
    ]
    if dup_cn or malformed:
        bad = dup_cn + malformed
        flags.append(f"HYGIENE({len(bad)})")
        alerts.append(
            AlertItem(
                feed=feed,
                category_log=category_log,
                issue_type="SCHEMA_HYGIENE",
                severity="WARN" if is_soft else "HIGH",
                detail=f"Found {len(bad)} uncleaned/duplicate header(s): {', '.join(bad[:4])}",
                last_ok_hkt="Schema Check",
            )
        )

    expected = EXPECTED_COL_RANGES.get(feed)
    if expected is not None:
        min_c, max_c = expected
        if not (min_c <= len(cols) <= max_c):
            flags.append(f"DRIFT({len(cols)} vs {min_c}-{max_c})")
            alerts.append(
                AlertItem(
                    feed=feed,
                    category_log=category_log,
                    issue_type="SCHEMA_DRIFT",
                    severity="WARN" if (is_soft or len(cols) <= max_c * 2) else "HIGH",
                    detail=f"Column count {len(cols)} outside expected range [{min_c}, {max_c}].",
                    last_ok_hkt="Schema Check",
                )
            )

    status_str = "OK" if not flags else "; ".join(flags)
    return alerts, status_str


def audit_logs(
    base_dir: Path,
    now_utc: Optional[datetime] = None,
) -> Tuple[List[AlertItem], Dict[str, str], Dict[str, FeedCoverageStat]]:
    now_utc = now_utc or datetime.now(timezone.utc)
    now_ts = pd.Timestamp(now_utc)
    cutoff_24h = now_ts - pd.Timedelta(hours=24)
    alerts: List[AlertItem] = []
    soft_notes: Dict[str, str] = {}
    coverage_stats: Dict[str, FeedCoverageStat] = {}

    for log_name, max_age_hours, cadence, feeds in CATEGORY_SPECS:
        log_path = base_dir / log_name
        expected_24h = 24 if cadence == "hourly" else 1

        if not log_path.exists():
            for feed in feeds:
                coverage_stats[feed] = FeedCoverageStat(
                    feed=feed,
                    cadence=cadence,
                    snapshots_24h=0,
                    expected_24h=expected_24h,
                    coverage_pct=0.0,
                    coverage_status="SOFT" if feed in SOFT_FAIL_FEEDS else "FAIL",
                    last_ok_hkt="Never",
                )
                if feed in SOFT_FAIL_FEEDS:
                    soft_notes[feed] = f"Log missing ({log_name})"
                    continue
                alerts.append(
                    AlertItem(
                        feed=feed,
                        category_log=log_name,
                        issue_type="LOG_MISSING",
                        severity="CRITICAL",
                        detail=f"Expected log file `{log_name}` does not exist.",
                        last_ok_hkt="Never",
                    )
                )
            continue

        try:
            df = pd.read_csv(log_path)
        except Exception as exc:
            alerts.append(
                AlertItem(
                    feed=log_name,
                    category_log=log_name,
                    issue_type="LOG_CORRUPT",
                    severity="CRITICAL",
                    detail=f"Failed to parse CSV: {exc}",
                    last_ok_hkt="N/A",
                )
            )
            continue

        if df.empty or "feed" not in df.columns or "run_utc" not in df.columns:
            alerts.append(
                AlertItem(
                    feed=log_name,
                    category_log=log_name,
                    issue_type="LOG_EMPTY",
                    severity="CRITICAL",
                    detail=f"Log file `{log_name}` is empty or missing required columns.",
                    last_ok_hkt="N/A",
                )
            )
            continue

        df["run_dt"] = pd.to_datetime(df["run_utc"], utc=True, errors="coerce")
        df["rows_fetched_num"] = pd.to_numeric(df.get("rows_fetched"), errors="coerce").fillna(0)
        df["total_hf_num"] = pd.to_numeric(df.get("total_hf_rows"), errors="coerce").fillna(0)

        for feed in feeds:
            fdf = df[df["feed"] == feed].dropna(subset=["run_dt"]).sort_values("run_dt")
            if fdf.empty:
                coverage_stats[feed] = FeedCoverageStat(
                    feed=feed,
                    cadence=cadence,
                    snapshots_24h=0,
                    expected_24h=expected_24h,
                    coverage_pct=0.0,
                    coverage_status="SOFT" if feed in SOFT_FAIL_FEEDS else "FAIL",
                    last_ok_hkt="Never",
                )
                if feed in SOFT_FAIL_FEEDS:
                    soft_notes[feed] = "No records yet"
                    continue
                alerts.append(
                    AlertItem(
                        feed=feed,
                        category_log=log_name,
                        issue_type="NO_RECORDS",
                        severity="CRITICAL",
                        detail=f"Feed `{feed}` has 0 logged runs in `{log_name}`.",
                        last_ok_hkt="Never",
                    )
                )
                continue

            latest = fdf.iloc[-1]
            status = str(latest.get("status", "")).strip().upper()
            note = str(latest.get("note", "")).strip()
            if note.lower() == "nan":
                note = ""

            ok_df = fdf[fdf["status"].astype(str).str.upper().isin(["OK", "EMPTY_OK"])]
            last_ok_dt = ok_df["run_dt"].iloc[-1] if not ok_df.empty else None
            last_ok_str = _fmt_hkt(last_ok_dt)

            # 24h Snapshot Coverage %
            recent_ok = ok_df[(ok_df["run_dt"] >= cutoff_24h) & (ok_df["run_dt"] <= now_ts)]
            if cadence == "hourly":
                distinct_24h = int(recent_ok["run_dt"].dt.floor("h").nunique())
            else:
                distinct_24h = int(recent_ok["run_dt"].dt.floor("D").nunique())
            cov_pct = min(100.0, (distinct_24h / expected_24h) * 100.0)

            cov_status = "OK"
            if cadence == "hourly":
                if cov_pct < COVERAGE_FAIL_PCT:
                    cov_status = "SOFT" if feed in SOFT_FAIL_FEEDS else "FAIL"
                elif cov_pct < COVERAGE_WARN_PCT:
                    cov_status = "SOFT" if feed in SOFT_FAIL_FEEDS else "WARN"
            else:
                if distinct_24h < 1 and last_ok_dt is not None and (now_ts - last_ok_dt).total_seconds() / 3600.0 > max_age_hours:
                    cov_status = "FAIL"

            coverage_stats[feed] = FeedCoverageStat(
                feed=feed,
                cadence=cadence,
                snapshots_24h=distinct_24h,
                expected_24h=expected_24h,
                coverage_pct=cov_pct,
                coverage_status=cov_status,
                last_ok_hkt=last_ok_str,
            )

            if feed in SOFT_FAIL_FEEDS:
                soft_notes[feed] = f"status={status}, cov24h={distinct_24h}/{expected_24h}, last_ok={last_ok_str}"
                continue

            # Coverage alerting for core hourly feeds (eliminates false green)
            if cadence == "hourly":
                if cov_pct < COVERAGE_FAIL_PCT:
                    alerts.append(
                        AlertItem(
                            feed=feed,
                            category_log=log_name,
                            issue_type="LOW_COVERAGE_24H",
                            severity="FAIL",
                            detail=f"24h snapshot coverage is {distinct_24h}/24 ({cov_pct:.1f}%), below 50% (<12/24) FAIL threshold.",
                            last_ok_hkt=last_ok_str,
                        )
                    )
                elif cov_pct < COVERAGE_WARN_PCT:
                    alerts.append(
                        AlertItem(
                            feed=feed,
                            category_log=log_name,
                            issue_type="LOW_COVERAGE_24H",
                            severity="WARN",
                            detail=f"24h snapshot coverage is {distinct_24h}/24 ({cov_pct:.1f}%), below 75% (<18/24) WARN threshold.",
                            last_ok_hkt=last_ok_str,
                        )
                    )

            if status in ("ERROR", "FAIL", "FAILED"):
                trailing_errs = 0
                for st in reversed(fdf["status"].astype(str).str.upper().tolist()):
                    if st in ("ERROR", "FAIL", "FAILED"):
                        trailing_errs += 1
                    else:
                        break
                alerts.append(
                    AlertItem(
                        feed=feed,
                        category_log=log_name,
                        issue_type="RUN_ERROR",
                        severity="CRITICAL" if trailing_errs >= 2 else "HIGH",
                        detail=f"Latest run ERROR ({trailing_errs} consecutive). Note: {note or 'none'}",
                        last_ok_hkt=last_ok_str,
                    )
                )

            if last_ok_dt is None:
                alerts.append(
                    AlertItem(
                        feed=feed,
                        category_log=log_name,
                        issue_type="NEVER_SUCCEEDED",
                        severity="CRITICAL",
                        detail=f"No OK run found in `{log_name}`.",
                        last_ok_hkt="Never",
                    )
                )
            else:
                age_hours = (now_ts - last_ok_dt).total_seconds() / 3600.0
                if age_hours > max_age_hours:
                    alerts.append(
                        AlertItem(
                            feed=feed,
                            category_log=log_name,
                            issue_type="STALE_DATA",
                            severity="CRITICAL" if age_hours > max_age_hours * 2 else "HIGH",
                            detail=f"Last OK run was {age_hours:.1f}h ago (threshold: {max_age_hours:.0f}h).",
                            last_ok_hkt=last_ok_str,
                        )
                    )

            if status in ("OK", "EMPTY_OK") and feed not in EVENT_EMPTY_OK_FEEDS:
                if float(latest["rows_fetched_num"]) <= 0:
                    alerts.append(
                        AlertItem(
                            feed=feed,
                            category_log=log_name,
                            issue_type="ZERO_ROWS",
                            severity="HIGH",
                            detail=f"Non-event feed returned 0 rows (status={status}).",
                            last_ok_hkt=last_ok_str,
                        )
                    )

            strict_ok = fdf[fdf["status"].astype(str).str.upper() == "OK"]
            if len(strict_ok) >= 2:
                prev_row = strict_ok.iloc[-2]
                curr_row = strict_ok.iloc[-1]
                prev_month = prev_row["run_dt"].tz_convert("Asia/Hong_Kong").strftime("%Y-%m")
                curr_month = curr_row["run_dt"].tz_convert("Asia/Hong_Kong").strftime("%Y-%m")
                prev_total = int(prev_row["total_hf_num"])
                curr_total = int(curr_row["total_hf_num"])
                if prev_month == curr_month and prev_total > 0 and curr_total < prev_total:
                    alerts.append(
                        AlertItem(
                            feed=feed,
                            category_log=log_name,
                            issue_type="ROW_REGRESSION",
                            severity="CRITICAL",
                            detail=f"Same-month HF row count dropped {prev_total} -> {curr_total} in {curr_month}.",
                            last_ok_hkt=last_ok_str,
                        )
                    )

    return alerts, soft_notes, coverage_stats


def audit_hf_parquet(
    hf_user: str,
    month_str: str,
    coverage_stats: Optional[Dict[str, FeedCoverageStat]] = None,
    now_hkt: Optional[datetime] = None,
) -> List[AlertItem]:
    from huggingface_hub import HfApi, hf_hub_download

    token = os.environ.get("HF_TOKEN") or None
    api = HfApi(token=token)
    alerts: List[AlertItem] = []

    for log_name, _, cadence, feeds in CATEGORY_SPECS:
        fallback_month: Optional[str] = None
        if now_hkt is not None and now_hkt.strftime("%Y-%m") == month_str:
            _, fallback_month = resolve_hf_target_months(now_hkt, cadence)

        primary_path = f"data/{month_str}.parquet"
        fallback_path = f"data/{fallback_month}.parquet" if fallback_month else None

        for feed in feeds:
            repo_id = f"{hf_user}/{feed}"
            is_soft = feed in SOFT_FAIL_FEEDS
            is_event = feed in EVENT_EMPTY_OK_FEEDS
            checked_path = primary_path
            used_fallback = False

            try:
                infos = api.get_paths_info(repo_id=repo_id, paths=[primary_path], repo_type="dataset")
                if not infos and fallback_path is not None:
                    fb_infos = api.get_paths_info(repo_id=repo_id, paths=[fallback_path], repo_type="dataset")
                    if fb_infos:
                        infos = fb_infos
                        checked_path = fallback_path
                        used_fallback = True

                if not infos:
                    if coverage_stats and feed in coverage_stats:
                        coverage_stats[feed].schema_status = "MISSING"
                    if not (is_soft or is_event):
                        missing_label = (
                            f"`{repo_id}/{primary_path}` (and fallback `{fallback_path}`)"
                            if fallback_path
                            else f"`{repo_id}/{primary_path}`"
                        )
                        alerts.append(
                            AlertItem(
                                feed=feed,
                                category_log=log_name,
                                issue_type="HF_FILE_MISSING",
                                severity="CRITICAL",
                                detail=f"{missing_label} not found on Hugging Face.",
                                last_ok_hkt="Check HF",
                            )
                        )
                    continue

                if (getattr(infos[0], "size", 0) or 0) <= 0:
                    if coverage_stats and feed in coverage_stats:
                        coverage_stats[feed].schema_status = "EMPTY"
                    if not (is_soft or is_event):
                        alerts.append(
                            AlertItem(
                                feed=feed,
                                category_log=log_name,
                                issue_type="HF_FILE_EMPTY",
                                severity="CRITICAL",
                                detail=f"`{repo_id}/{checked_path}` has size 0 bytes.",
                                last_ok_hkt="Check HF",
                            )
                        )
                    continue

                # Schema hygiene audit directly on the remote Parquet schema
                local_path = hf_hub_download(
                    repo_id=repo_id,
                    filename=checked_path,
                    repo_type="dataset",
                    token=token,
                )
                schema = pq.read_schema(local_path)
                schema_alerts, schema_status = audit_schema_columns(feed, log_name, schema.names)
                alerts.extend(schema_alerts)
                if coverage_stats and feed in coverage_stats:
                    coverage_stats[feed].schema_status = (
                        f"{schema_status} (prev: {fallback_month})" if used_fallback else schema_status
                    )
                    coverage_stats[feed].col_count = len(schema.names)
            except Exception as exc:
                if coverage_stats and feed in coverage_stats:
                    coverage_stats[feed].schema_status = "ERR"
                if not (is_soft or is_event):
                    alerts.append(
                        AlertItem(
                            feed=feed,
                            category_log=log_name,
                            issue_type="HF_CHECK_ERROR",
                            severity="HIGH",
                            detail=f"Failed to verify `{repo_id}/{checked_path}`: {str(exc)[:160]}",
                            last_ok_hkt="Check HF",
                        )
                    )
    return alerts


def write_github_summary(
    alerts: List[AlertItem],
    soft_notes: Dict[str, str],
    now_hkt: datetime,
    coverage_stats: Optional[Dict[str, FeedCoverageStat]] = None,
    is_test: bool = False,
) -> None:
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY", "").strip()
    ts_str = now_hkt.strftime("%Y-%m-%d %H:%M HKT")
    blocking = [a for a in alerts if a.severity in BLOCKING_SEVERITIES]
    warnings = [a for a in alerts if a.severity not in BLOCKING_SEVERITIES]

    if is_test:
        md = f"## [TEST] HK Open Data Watchdog Alert\n\n- **Checked at**: `{ts_str}`\n"
    else:
        lines: List[str] = []
        if blocking:
            lines.append(f"## 🚨 HK Open Data Watchdog — {len(blocking)} Blocking Issue(s), {len(warnings)} Warning(s)")
        elif warnings:
            lines.append(f"## ⚠️ HK Open Data Watchdog — {len(warnings)} Warning(s) (No Hard Outages)")
        else:
            lines.append("## ✅ HK Open Data Watchdog — All 29 Core Feeds Healthy (31 Total)")
        lines.extend(["", f"- **Checked at**: `{ts_str}`", ""])

        if alerts:
            lines.extend([
                "### Alerts & Warnings",
                "",
                "| Severity | Feed | Issue | Detail | Last OK |",
                "| :--- | :--- | :--- | :--- | :--- |",
            ])
            for a in alerts:
                safe_detail = a.detail.replace("|", "\\|").replace("\n", " ")
                lines.append(
                    f"| **{a.severity}** | `{a.feed}` | `{a.issue_type}` | {safe_detail} | {a.last_ok_hkt} |"
                )
            lines.append("")

        if coverage_stats:
            lines.extend([
                "### 24h Snapshot Coverage & Schema Hygiene (All 31 Feeds)",
                "",
                "| Feed | Cadence | 24h Coverage | Status | Cols | Schema Hygiene | Last OK |",
                "| :--- | :--- | :--- | :--- | ---: | :--- | :--- |",
            ])
            for _, _, _, feeds in CATEGORY_SPECS:
                for f in feeds:
                    st = coverage_stats.get(f)
                    if st is None:
                        continue
                    cols_str = str(st.col_count) if st.col_count is not None else "—"
                    cov_str = f"{st.snapshots_24h}/{st.expected_24h} ({st.coverage_pct:.1f}%)"
                    lines.append(
                        f"| `{st.feed}` | {st.cadence} | {cov_str} | **{st.coverage_status}** | {cols_str} | {st.schema_status} | {st.last_ok_hkt} |"
                    )
            lines.append("")

        if soft_notes:
            lines.append("**Soft-fail FYI**: " + ", ".join(f"`{k}` ({v})" for k, v in soft_notes.items()))
        md = "\n".join(lines) + "\n"

    if summary_path:
        with open(summary_path, "a", encoding="utf-8") as f:
            f.write(md)


def maybe_send_gmail_alert(alerts: List[AlertItem], now_hkt: datetime, is_test: bool = False) -> None:
    smtp_user = os.environ.get("ALERT_EMAIL_USER", "").strip()
    smtp_pass = os.environ.get("ALERT_EMAIL_PASS", "").strip()
    if not smtp_user or not smtp_pass:
        return
    to_addr = os.environ.get("ALERT_EMAIL_TO", "").strip() or smtp_user
    ts_str = now_hkt.strftime("%Y-%m-%d %H:%M HKT")
    subject = f"[TEST] HK Data Watchdog ({ts_str})" if is_test else f"[WATCHDOG ALERT] {len(alerts)} issue(s) - {ts_str}"
    plain = "Test alert." if is_test else "\n".join(
        f"- [{a.severity}] {a.feed} ({a.issue_type}): {a.detail} | Last OK: {a.last_ok_hkt}" for a in alerts
    )
    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = f"HK Data Watchdog <{smtp_user}>"
    msg["To"] = to_addr
    msg.set_content(plain)
    with smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=25) as server:
        server.login(smtp_user, smtp_pass)
        server.send_message(msg)


def run_self_test() -> None:
    now = datetime(2026, 12, 6, 12, 0, 0, tzinfo=timezone.utc)
    stale_time = (now - timedelta(hours=14)).strftime("%Y-%m-%dT%H:%M:%SZ")

    with tempfile.TemporaryDirectory() as tmp:
        tmp_dir = Path(tmp)
        for log_name, _, cadence, feeds in CATEGORY_SPECS:
            rows = []
            for f in feeds:
                if cadence == "daily":
                    t_ok = (now - timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%SZ")
                    rows.append((t_ok, f, 10, 100, "OK", ""))
                else:
                    # 20 distinct hourly snapshots in past 24h (83.3% >= 75% OK)
                    for h in range(20, 0, -1):
                        ts = (now - timedelta(hours=h, minutes=-15)).strftime("%Y-%m-%dT%H:%M:%SZ")
                        if f in SOFT_FAIL_FEEDS:
                            rows.append((ts, f, 0, 0, "SOFT_ERROR", "timeout"))
                        elif f in EVENT_EMPTY_OK_FEEDS:
                            rows.append((ts, f, 0, 0, "EMPTY_OK", "No active records"))
                        else:
                            rows.append((ts, f, 10, 100 + (20 - h) * 10, "OK", ""))
            pd.DataFrame(rows, columns=["run_utc", "feed", "rows_fetched", "total_hf_rows", "status", "note"]).to_csv(tmp_dir / log_name, index=False)

        alerts, _, stats = audit_logs(tmp_dir, now_utc=now)
        assert len(alerts) == 0, f"Expected 0 alerts, got: {alerts}"
        assert stats["hk-lightning"].snapshots_24h == 20 and stats["hk-lightning"].coverage_status == "OK"

        # 1) Stale data test (>12h)
        c1 = pd.read_csv(tmp_dir / "quality_log_cat1_hk_weather_env.csv")
        c1.loc[c1["feed"] == "hk-rainfall", "run_utc"] = stale_time
        # 2) Coverage WARN test (15/24 = 62.5%)
        lt_idx = c1.index[c1["feed"] == "hk-lightning"].tolist()
        c1 = c1.drop(index=lt_idx[:5])
        # 3) Coverage FAIL test (8/24 = 33.3%)
        uv_idx = c1.index[c1["feed"] == "hk-solar-uv"].tolist()
        c1 = c1.drop(index=uv_idx[:12])
        c1.to_csv(tmp_dir / "quality_log_cat1_hk_weather_env.csv", index=False)

        alerts2, _, _ = audit_logs(tmp_dir, now_utc=now)
        assert any(a.feed == "hk-rainfall" and a.issue_type == "STALE_DATA" for a in alerts2)
        assert any(a.feed == "hk-lightning" and a.issue_type == "LOW_COVERAGE_24H" and a.severity == "WARN" for a in alerts2)
        assert any(a.feed == "hk-solar-uv" and a.issue_type == "LOW_COVERAGE_24H" and a.severity == "FAIL" for a in alerts2)

        # 4) Schema hygiene check test (CJK + column drift)
        s_alerts, s_status = audit_schema_columns(
            "hk-lightning",
            "quality_log_cat1_hk_weather_env.csv",
            ["DateTime from (Year)", "閃電次數", "闪电次数"] + [f"c{i}" for i in range(50)],
        )
        assert any(a.issue_type == "SCHEMA_CJK_HEADER" for a in s_alerts)
        assert any(a.issue_type == "SCHEMA_DRIFT" for a in s_alerts)
        assert "CJK" in s_status and "DRIFT" in s_status

        # 5) Month/year rollover grace window test (Day 1 HKT before/after cutoff)
        assert resolve_hf_target_months(datetime(2027, 1, 1, 4, 55, tzinfo=HKT), "daily") == ("2027-01", "2026-12")
        assert resolve_hf_target_months(datetime(2027, 1, 1, 12, 0, tzinfo=HKT), "daily") == ("2027-01", None)
        assert resolve_hf_target_months(datetime(2027, 1, 1, 0, 55, tzinfo=HKT), "hourly") == ("2027-01", "2026-12")
        assert resolve_hf_target_months(datetime(2027, 1, 1, 2, 0, tzinfo=HKT), "hourly") == ("2027-01", None)
        assert resolve_hf_target_months(datetime(2027, 1, 2, 4, 55, tzinfo=HKT), "daily") == ("2027-01", None)

    print("[PASS] Watchdog v2 (31 feeds, 5 categories, 24h coverage, schema hygiene & rollover grace) self-test passed.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Read-only Watchdog for hk-open-data-pipelines v2.")
    parser.add_argument("--self-test", action="store_true")
    parser.add_argument("--skip-hf", action="store_true")
    parser.add_argument("--test-alert", action="store_true")
    args = parser.parse_args()

    if args.self_test:
        run_self_test()
        return

    now_utc = datetime.now(timezone.utc)
    now_hkt = now_utc.astimezone(HKT)

    if args.test_alert:
        write_github_summary([], {}, now_hkt, is_test=True)
        maybe_send_gmail_alert([], now_hkt, is_test=True)
        sys.exit(1)

    alerts, soft_notes, coverage_stats = audit_logs(Path("."), now_utc=now_utc)
    if not args.skip_hf:
        alerts.extend(
            audit_hf_parquet(
                os.environ.get("HF_USERNAME", "WadeHo"),
                now_hkt.strftime("%Y-%m"),
                coverage_stats=coverage_stats,
                now_hkt=now_hkt,
            )
        )

    write_github_summary(alerts, soft_notes, now_hkt, coverage_stats=coverage_stats)

    blocking = [a for a in alerts if a.severity in BLOCKING_SEVERITIES]
    warnings = [a for a in alerts if a.severity not in BLOCKING_SEVERITIES]

    for a in alerts:
        print(f"[{a.severity}] {a.feed} ({a.issue_type}): {a.detail} | Last OK: {a.last_ok_hkt}")

    if not blocking:
        print(
            f"[WATCHDOG OK] All 29 core feeds passed blocking checks ({len(warnings)} warning(s)) "
            f"at {now_hkt.strftime('%Y-%m-%d %H:%M HKT')}."
        )
        return

    maybe_send_gmail_alert(blocking, now_hkt)
    sys.exit(1)


if __name__ == "__main__":
    main()
