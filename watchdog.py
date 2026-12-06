"""Read-Only Data Quality Watchdog for hk-open-data-pipelines (24 Feeds).

Audits all 5 batch quality logs + Hugging Face monthly Parquet existence/size,
and sends a concise Gmail SMTP alert ONLY when a core feed is bugged.

Checks performed per core feed:
  1. ERROR status on latest run (hard failure).
  2. Freshness / silent stall (>3h for hourly feeds, >30h for daily feeds).
  3. Unexpected 0 rows on non-event feeds.
  4. Row-count regression within the same month (destructive overwrite guard).
  5. Hugging Face `data/YYYY-MM.parquet` file existence & non-zero size check.

Usage:
    python watchdog.py                   # Full audit + email on anomaly
    python watchdog.py --skip-hf         # Audit local quality logs only
    python watchdog.py --test-email      # Send a test alert email immediately
    python watchdog.py --self-test       # Run offline unit tests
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
BATCH_SPECS: List[Tuple[str, float, List[str]]] = [
    (
        "quality_log_batch0_core.csv",
        3.0,
        [
            "hk-microclimate",
            "hk-ae-waiting",
            "hk-carpark-vacancy",
            "hk-journey-time",
            "hk-aqhi",
        ],
    ),
    (
        "quality_log.csv",
        3.0,
        [
            "hk-solar-uv",
            "hk-lightning",
            "hk-tide",
            "hk-water-suspension",
            "hk-pressure",
            "hk-heat-index",
            "hk-epd-pollutants",
            "hk-weather-warnings",
        ],
    ),
    (
        "quality_log_batch2_hourly.csv",
        3.0,
        [
            "hk-border-waiting",
            "hk-traffic-speed",
            "hk-traffic-news",
        ],
    ),
    (
        "quality_log_batch2_daily.csv",
        30.0,
        [
            "hk-airport-flights",
            "hk-supermarket-prices",
            "hk-gld-tenders",
        ],
    ),
    (
        "quality_log_batch3.csv",
        3.0,
        [
            "sg-nea-wbgt",
            "tw-taipower-generation",
            "jp-tepco-grid",
            "global-cloud-incidents",
            "noaa-space-weather",
        ],
    ),
]

# Known best-effort feeds that should NOT trigger alert emails on their own
SOFT_FAIL_FEEDS = {"hk-water-suspension", "tw-taipower-generation"}

# Event-driven feeds where EMPTY_OK (0 active alerts/incidents) is completely normal
EVENT_EMPTY_OK_FEEDS = {
    "hk-weather-warnings",
    "hk-traffic-news",
    "hk-water-suspension",
    "global-cloud-incidents",
}


@dataclass
class AlertItem:
    feed: str
    batch_log: str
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
    """Audit all batch CSV logs and return (alerts, soft_fail_notes)."""
    now_utc = now_utc or datetime.now(timezone.utc)
    now_ts = pd.Timestamp(now_utc)
    alerts: List[AlertItem] = []
    soft_notes: Dict[str, str] = {}

    for log_name, max_age_hours, feeds in BATCH_SPECS:
        log_path = base_dir / log_name
        if not log_path.exists():
            for feed in feeds:
                if feed in SOFT_FAIL_FEEDS:
                    soft_notes[feed] = f"Log missing ({log_name})"
                    continue
                alerts.append(
                    AlertItem(
                        feed=feed,
                        batch_log=log_name,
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
                    batch_log=log_name,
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
                    batch_log=log_name,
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
                        batch_log=log_name,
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

            # Check 1: Hard ERROR on latest run
            if status in ("ERROR", "FAIL", "FAILED"):
                # Count consecutive trailing errors
                trailing_errs = 0
                for st in reversed(fdf["status"].astype(str).str.upper().tolist()):
                    if st in ("ERROR", "FAIL", "FAILED"):
                        trailing_errs += 1
                    else:
                        break
                sev = "CRITICAL" if trailing_errs >= 2 else "HIGH"
                alerts.append(
                    AlertItem(
                        feed=feed,
                        batch_log=log_name,
                        issue_type="RUN_ERROR",
                        severity=sev,
                        detail=f"Latest run ERROR ({trailing_errs} consecutive). Note: {note or 'none'}",
                        last_ok_hkt=last_ok_str,
                    )
                )

            # Check 2: Freshness / silent stall
            if last_ok_dt is None:
                alerts.append(
                    AlertItem(
                        feed=feed,
                        batch_log=log_name,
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
                            batch_log=log_name,
                            issue_type="STALE_DATA",
                            severity="CRITICAL" if age_hours > max_age_hours * 2 else "HIGH",
                            detail=f"Last OK run was {age_hours:.1f}h ago (threshold: {max_age_hours:.0f}h).",
                            last_ok_hkt=last_ok_str,
                        )
                    )

            # Check 3: Unexpected zero rows on non-event feeds
            if status in ("OK", "EMPTY_OK") and feed not in EVENT_EMPTY_OK_FEEDS:
                if float(latest["rows_fetched_num"]) <= 0:
                    alerts.append(
                        AlertItem(
                            feed=feed,
                            batch_log=log_name,
                            issue_type="ZERO_ROWS",
                            severity="HIGH",
                            detail=f"Non-event feed returned 0 rows (status={status}).",
                            last_ok_hkt=last_ok_str,
                        )
                    )

            # Check 4: Same-month total_hf_rows regression (destructive overwrite guard)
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
                            batch_log=log_name,
                            issue_type="ROW_REGRESSION",
                            severity="CRITICAL",
                            detail=(
                                f"Same-month HF row count dropped from {prev_total} -> {curr_total} "
                                f"in {curr_month} (possible overwrite/corruption)."
                            ),
                            last_ok_hkt=last_ok_str,
                        )
                    )

    return alerts, soft_notes


def audit_hf_parquet(hf_user: str, month_str: str) -> List[AlertItem]:
    """Verify current-month Parquet exists and is non-empty on Hugging Face."""
    from huggingface_hub import HfApi

    hf_token = os.environ.get("HF_TOKEN")
    api = HfApi(token=hf_token)
    remote_path = f"data/{month_str}.parquet"
    alerts: List[AlertItem] = []

    for log_name, _, feeds in BATCH_SPECS:
        for feed in feeds:
            if feed in SOFT_FAIL_FEEDS or feed in EVENT_EMPTY_OK_FEEDS:
                continue
            repo_id = f"{hf_user}/{feed}"
            try:
                infos = api.get_paths_info(
                    repo_id=repo_id,
                    paths=[remote_path],
                    repo_type="dataset",
                )
                if not infos:
                    alerts.append(
                        AlertItem(
                            feed=feed,
                            batch_log=log_name,
                            issue_type="HF_FILE_MISSING",
                            severity="CRITICAL",
                            detail=f"`{repo_id}/{remote_path}` not found on Hugging Face.",
                            last_ok_hkt="Check HF",
                        )
                    )
                else:
                    size_bytes = getattr(infos[0], "size", 0) or 0
                    if size_bytes <= 0:
                        alerts.append(
                            AlertItem(
                                feed=feed,
                                batch_log=log_name,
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
                        batch_log=log_name,
                        issue_type="HF_CHECK_ERROR",
                        severity="HIGH",
                        detail=f"Failed to verify `{repo_id}/{remote_path}`: {str(exc)[:160]}",
                        last_ok_hkt="Check HF",
                    )
                )

    return alerts


def format_alert_email(
    alerts: List[AlertItem],
    soft_notes: Dict[str, str],
    now_hkt: datetime,
    is_test: bool = False,
) -> Tuple[str, str, str]:
    ts_str = now_hkt.strftime("%Y-%m-%d %H:%M HKT")
    if is_test:
        subject = f"[TEST] HK Open Data Watchdog Alert Check ({ts_str})"
        plain = (
            f"This is a test alert from hk-open-data-pipelines Watchdog at {ts_str}.\n"
            "Your Gmail SMTP notification channel is configured and working properly."
        )
        html = (
            f"<h3>[TEST] HK Open Data Watchdog</h3>"
            f"<p>Timestamp: <b>{ts_str}</b></p>"
            f"<p>Your Gmail SMTP notification channel is configured and working properly.</p>"
        )
        return subject, plain, html

    n_crit = sum(1 for a in alerts if a.severity == "CRITICAL")
    affected = sorted({a.feed for a in alerts})
    subject = (
        f"[WATCHDOG ALERT] {len(alerts)} issue(s) across {len(affected)} feed(s) "
        f"({n_crit} CRITICAL) - {ts_str}"
    )

    lines = [
        f"hk-open-data-pipelines Watchdog detected {len(alerts)} issue(s) at {ts_str}:",
        "",
    ]
    for a in alerts:
        lines.append(
            f"- [{a.severity}] {a.feed} ({a.issue_type}): {a.detail} | Last OK: {a.last_ok_hkt} | Log: {a.batch_log}"
        )
    if soft_notes:
        lines.append("")
        lines.append("Soft-fail feeds (FYI only):")
        for k, v in soft_notes.items():
            lines.append(f"- {k}: {v}")
    plain = "\n".join(lines)

    rows_html = "".join(
        f"<tr>"
        f"<td style='padding:6px;border:1px solid #ddd;'><b>{a.severity}</b></td>"
        f"<td style='padding:6px;border:1px solid #ddd;'><code>{a.feed}</code></td>"
        f"<td style='padding:6px;border:1px solid #ddd;'>{a.issue_type}</td>"
        f"<td style='padding:6px;border:1px solid #ddd;'>{a.detail}</td>"
        f"<td style='padding:6px;border:1px solid #ddd;'>{a.last_ok_hkt}</td>"
        f"</tr>"
        for a in alerts
    )
    html = f"""
    <html><body style="font-family: -apple-system, BlinkMacSystemFont, sans-serif;">
      <h3 style="color:#b91c1c;">hk-open-data-pipelines Watchdog Alert</h3>
      <p>Checked at: <b>{ts_str}</b> | Issues: <b>{len(alerts)}</b> | Affected feeds: <b>{len(affected)}</b></p>
      <table style="border-collapse:collapse;font-size:13px;">
        <thead>
          <tr style="background:#f3f4f6;">
            <th style="padding:6px;border:1px solid #ddd;">Severity</th>
            <th style="padding:6px;border:1px solid #ddd;">Feed</th>
            <th style="padding:6px;border:1px solid #ddd;">Issue</th>
            <th style="padding:6px;border:1px solid #ddd;">Detail</th>
            <th style="padding:6px;border:1px solid #ddd;">Last OK</th>
          </tr>
        </thead>
        <tbody>{rows_html}</tbody>
      </table>
      <p style="font-size:12px;color:#6b7280;margin-top:12px;">
        Soft-fail FYI: {', '.join(f'{k} ({v})' for k, v in soft_notes.items()) or 'None'}
      </p>
    </body></html>
    """
    return subject, plain, html


def send_gmail_alert(subject: str, plain_body: str, html_body: str) -> None:
    smtp_user = os.environ.get("ALERT_EMAIL_USER", "").strip()
    smtp_pass = os.environ.get("ALERT_EMAIL_PASS", "").strip()
    to_addr = os.environ.get("ALERT_EMAIL_TO", "").strip() or smtp_user

    if not smtp_user or not smtp_pass:
        raise RuntimeError(
            "Missing ALERT_EMAIL_USER or ALERT_EMAIL_PASS in environment/GitHub Secrets."
        )

    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = f"HK Data Watchdog <{smtp_user}>"
    msg["To"] = to_addr
    msg.set_content(plain_body)
    msg.add_alternative(html_body, subtype="html")

    with smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=25) as server:
        server.login(smtp_user, smtp_pass)
        server.send_message(msg)
    print(f"[EMAIL SENT] To={to_addr} | Subject={subject}")


def run_self_test() -> None:
    now = datetime(2026, 12, 6, 12, 0, 0, tzinfo=timezone.utc)
    ok_time = (now - timedelta(minutes=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
    prev_time = (now - timedelta(hours=1, minutes=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
    stale_time = (now - timedelta(hours=5)).strftime("%Y-%m-%dT%H:%M:%SZ")

    with tempfile.TemporaryDirectory() as tmp:
        tmp_dir = Path(tmp)
        # 1. All healthy (with soft-fail ERROR and event EMPTY_OK) -> 0 alerts
        for log_name, _, feeds in BATCH_SPECS:
            rows = []
            for f in feeds:
                if f in SOFT_FAIL_FEEDS:
                    rows.append((ok_time, f, 0, 0, "SOFT_ERROR", "timeout"))
                elif f in EVENT_EMPTY_OK_FEEDS:
                    rows.append((ok_time, f, 0, 0, "EMPTY_OK", "No active records"))
                else:
                    rows.append((prev_time, f, 10, 100, "OK", ""))
                    rows.append((ok_time, f, 10, 110, "OK", ""))
            pd.DataFrame(
                rows,
                columns=["run_utc", "feed", "rows_fetched", "total_hf_rows", "status", "note"],
            ).to_csv(tmp_dir / log_name, index=False)

        alerts, _ = audit_logs(tmp_dir, now_utc=now)
        assert len(alerts) == 0, f"Expected 0 alerts on healthy logs, got: {alerts}"

        # 2. Inject 3 bugs in batch0: ERROR + STALE + ROW_REGRESSION
        b0 = pd.read_csv(tmp_dir / "quality_log_batch0_core.csv")
        # Bug A: hk-aqhi latest run ERROR
        b0 = pd.concat(
            [
                b0,
                pd.DataFrame(
                    [(ok_time, "hk-aqhi", 0, 0, "ERROR", "502 Bad Gateway")],
                    columns=b0.columns,
                ),
            ],
            ignore_index=True,
        )
        # Bug B: hk-ae-waiting stale (5h old)
        b0.loc[b0["feed"] == "hk-ae-waiting", "run_utc"] = stale_time
        # Bug C: hk-microclimate row regression (100 -> 80)
        b0.loc[(b0["feed"] == "hk-microclimate") & (b0["run_utc"] == ok_time), "total_hf_rows"] = 80
        b0.to_csv(tmp_dir / "quality_log_batch0_core.csv", index=False)

        alerts2, _ = audit_logs(tmp_dir, now_utc=now)
        found = {(a.feed, a.issue_type) for a in alerts2}
        assert ("hk-aqhi", "RUN_ERROR") in found, f"Missing RUN_ERROR: {found}"
        assert ("hk-ae-waiting", "STALE_DATA") in found, f"Missing STALE_DATA: {found}"
        assert ("hk-microclimate", "ROW_REGRESSION") in found, f"Missing ROW_REGRESSION: {found}"

    print("[PASS] Watchdog offline self-test passed (healthy=0 alerts, injected 3/3 bugs caught).")


def main() -> None:
    parser = argparse.ArgumentParser(description="Read-only Watchdog for hk-open-data-pipelines.")
    parser.add_argument("--self-test", action="store_true", help="Run offline unit tests.")
    parser.add_argument("--skip-hf", action="store_true", help="Skip Hugging Face Parquet file checks.")
    parser.add_argument("--no-email", action="store_true", help="Print alerts only without sending email.")
    parser.add_argument("--test-email", action="store_true", help="Send a test email and exit.")
    args = parser.parse_args()

    if args.self_test:
        run_self_test()
        return

    now_utc = datetime.now(timezone.utc)
    now_hkt = now_utc.astimezone(HKT)

    if args.test_email:
        subj, plain, html = format_alert_email([], {}, now_hkt, is_test=True)
        send_gmail_alert(subj, plain, html)
        return

    base_dir = Path(".")
    alerts, soft_notes = audit_logs(base_dir, now_utc=now_utc)

    if not args.skip_hf:
        hf_user = os.environ.get("HF_USERNAME", "WadeHo")
        month_str = now_hkt.strftime("%Y-%m")
        alerts.extend(audit_hf_parquet(hf_user=hf_user, month_str=month_str))

    if not alerts:
        print(f"[WATCHDOG OK] All core feeds healthy at {now_hkt.strftime('%Y-%m-%d %H:%M HKT')}.")
        return

    subj, plain, html = format_alert_email(alerts, soft_notes, now_hkt)
    print(plain)

    if not args.no_email:
        send_gmail_alert(subj, plain, html)

    # Exit non-zero so GitHub Actions also marks the Watchdog run red for visibility
    sys.exit(1)


if __name__ == "__main__":
    main()
