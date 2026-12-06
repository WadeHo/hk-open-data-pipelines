"""Read-Only Data Quality Watchdog for hk-open-data-pipelines v2 (31 Feeds, 5 Categories).

Audits all 5 domain category quality logs + Hugging Face monthly Parquet
existence/size. Zero-config by default: writes a Markdown summary table to
GitHub Actions Step Summary and exits non-zero on any anomaly so GitHub
automatically emails your GitHub account.
"""

from __future__ import annotations

import argparse
import os
import smtplib
import sys
import tempfile
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import pandas as pd

HKT = timezone(timedelta(hours=8))

# (log_file, expected_max_age_hours, feeds_list)
CATEGORY_SPECS: List[Tuple[str, float, List[str]]] = [
    (
        "quality_log_cat1_hk_weather_env.csv",
        12.0,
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
        [
            "hk-ae-waiting",
            "hk-water-suspension",
        ],
    ),
    (
        "quality_log_cat4_hk_daily_macro.csv",
        36.0,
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


def _fmt_hkt(dt: Optional[pd.Timestamp]) -> str:
    if dt is None or pd.isna(dt):
        return "Never"
    if dt.tzinfo is None:
        dt = dt.tz_localize("UTC")
    return dt.tz_convert("Asia/Hong_Kong").strftime("%Y-%m-%d %H:%M HKT")


def audit_logs(
    base_dir: Path,
    now_utc: Optional[datetime] = None,
) -> Tuple[List[AlertItem], Dict[str, str]]:
    now_utc = now_utc or datetime.now(timezone.utc)
    now_ts = pd.Timestamp(now_utc)
    alerts: List[AlertItem] = []
    soft_notes: Dict[str, str] = {}

    for log_name, max_age_hours, feeds in CATEGORY_SPECS:
        log_path = base_dir / log_name
        if not log_path.exists():
            for feed in feeds:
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

            if feed in SOFT_FAIL_FEEDS:
                soft_notes[feed] = f"status={status}, last_ok={last_ok_str}"
                continue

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

    return alerts, soft_notes


def audit_hf_parquet(hf_user: str, month_str: str) -> List[AlertItem]:
    from huggingface_hub import HfApi

    api = HfApi(token=os.environ.get("HF_TOKEN"))
    remote_path = f"data/{month_str}.parquet"
    alerts: List[AlertItem] = []

    for log_name, _, feeds in CATEGORY_SPECS:
        for feed in feeds:
            if feed in SOFT_FAIL_FEEDS or feed in EVENT_EMPTY_OK_FEEDS:
                continue
            repo_id = f"{hf_user}/{feed}"
            try:
                infos = api.get_paths_info(repo_id=repo_id, paths=[remote_path], repo_type="dataset")
                if not infos:
                    alerts.append(
                        AlertItem(
                            feed=feed,
                            category_log=log_name,
                            issue_type="HF_FILE_MISSING",
                            severity="CRITICAL",
                            detail=f"`{repo_id}/{remote_path}` not found on Hugging Face.",
                            last_ok_hkt="Check HF",
                        )
                    )
                elif (getattr(infos[0], "size", 0) or 0) <= 0:
                    alerts.append(
                        AlertItem(
                            feed=feed,
                            category_log=log_name,
                            issue_type="HF_FILE_EMPTY",
                            severity="CRITICAL",
                            detail=f"`{repo_id}/{remote_path}` has size 0 bytes.",
                            last_ok_hkt="Check HF",
                        )
                    )
            except Exception as exc:
                alerts.append(
                    AlertItem(
                        feed=feed,
                        category_log=log_name,
                        issue_type="HF_CHECK_ERROR",
                        severity="HIGH",
                        detail=f"Failed to verify `{repo_id}/{remote_path}`: {str(exc)[:160]}",
                        last_ok_hkt="Check HF",
                    )
                )
    return alerts


def write_github_summary(
    alerts: List[AlertItem],
    soft_notes: Dict[str, str],
    now_hkt: datetime,
    is_test: bool = False,
) -> None:
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY", "").strip()
    ts_str = now_hkt.strftime("%Y-%m-%d %H:%M HKT")
    if is_test:
        md = f"## [TEST] HK Open Data Watchdog Alert\n\n- **Checked at**: `{ts_str}`\n"
    elif not alerts:
        md = f"## ✅ HK Open Data Watchdog — All 29 Core Feeds Healthy (31 Total)\n\n- **Checked at**: `{ts_str}`\n"
    else:
        lines = [
            f"## 🚨 HK Open Data Watchdog — {len(alerts)} Issue(s) Detected",
            "",
            f"- **Checked at**: `{ts_str}`",
            "",
            "| Severity | Feed | Issue | Detail | Last OK |",
            "| :--- | :--- | :--- | :--- | :--- |",
        ]
        for a in alerts:
            safe_detail = a.detail.replace("|", "\\|").replace("\n", " ")
            lines.append(
                f"| **{a.severity}** | `{a.feed}` | `{a.issue_type}` | {safe_detail} | {a.last_ok_hkt} |"
            )
        if soft_notes:
            lines.append("")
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
    ok_time = (now - timedelta(minutes=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
    prev_time = (now - timedelta(hours=1, minutes=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
    stale_time = (now - timedelta(hours=14)).strftime("%Y-%m-%dT%H:%M:%SZ")

    with tempfile.TemporaryDirectory() as tmp:
        tmp_dir = Path(tmp)
        for log_name, _, feeds in CATEGORY_SPECS:
            rows = []
            for f in feeds:
                if f in SOFT_FAIL_FEEDS:
                    rows.append((ok_time, f, 0, 0, "SOFT_ERROR", "timeout"))
                elif f in EVENT_EMPTY_OK_FEEDS:
                    rows.append((ok_time, f, 0, 0, "EMPTY_OK", "No active records"))
                else:
                    rows.append((prev_time, f, 10, 100, "OK", ""))
                    rows.append((ok_time, f, 10, 110, "OK", ""))
            pd.DataFrame(rows, columns=["run_utc", "feed", "rows_fetched", "total_hf_rows", "status", "note"]).to_csv(tmp_dir / log_name, index=False)

        alerts, _ = audit_logs(tmp_dir, now_utc=now)
        assert len(alerts) == 0, f"Expected 0 alerts, got: {alerts}"

        c1 = pd.read_csv(tmp_dir / "quality_log_cat1_hk_weather_env.csv")
        c1.loc[c1["feed"] == "hk-rainfall", "run_utc"] = stale_time
        c1.to_csv(tmp_dir / "quality_log_cat1_hk_weather_env.csv", index=False)
        alerts2, _ = audit_logs(tmp_dir, now_utc=now)
        assert any(a.feed == "hk-rainfall" and a.issue_type == "STALE_DATA" for a in alerts2)

    print("[PASS] Watchdog v2 (31 feeds, 5 categories) self-test passed.")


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

    alerts, soft_notes = audit_logs(Path("."), now_utc=now_utc)
    if not args.skip_hf:
        alerts.extend(audit_hf_parquet(os.environ.get("HF_USERNAME", "WadeHo"), now_hkt.strftime("%Y-%m")))

    write_github_summary(alerts, soft_notes, now_hkt)

    if not alerts:
        print(f"[WATCHDOG OK] All 29 core feeds healthy (31 total) at {now_hkt.strftime('%Y-%m-%d %H:%M HKT')}.")
        return

    for a in alerts:
        print(f"[{a.severity}] {a.feed} ({a.issue_type}): {a.detail} | Last OK: {a.last_ok_hkt}")

    maybe_send_gmail_alert(alerts, now_hkt)
    sys.exit(1)


if __name__ == "__main__":
    main()
