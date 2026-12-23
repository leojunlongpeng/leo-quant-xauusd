#!/usr/bin/env python3
"""MR-DGS v1.0 Daily Pre-Market Readiness & Calendar Sync Utility.

Performs:
  1. Optional remote USD high-impact economic calendar sync into `config/news_blackout.json`
  2. Automatic export of `execution/news_blackout.csv` (unix_utc,event) for `MRDGS_XAUUSD.mq5`
  3. Audit of yesterday's JSONL execution logs (`logs/mrdgs_execution_*.jsonl`) for average
     live slippage vs threshold, order failures, reconciliation alerts, and kill-switches
  4. Holiday / low-liquidity calendar check & concise Markdown pre-market brief generation
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import requests
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.data_loader import load_config
from src.news_guard import NewsGuard

TIER1_KEYWORDS = ("NFP", "NON-FARM", "PAYROLL", "CPI", "PCE", "FOMC", "GDP", "RETAIL SALES", "PPI")


def sync_remote_calendar(news_json_path: Path, feed_url: str) -> tuple[bool, str]:
    """Optionally fetch JSON macro calendar feed and merge high-impact USD Tier-1 events."""
    if not feed_url:
        return False, "MACRO_CALENDAR_URL not configured in .env; using local news_blackout.json."
    try:
        resp = requests.get(feed_url, timeout=10)
        resp.raise_for_status()
        incoming = resp.json()
        existing = json.loads(news_json_path.read_text(encoding="utf-8")) if news_json_path.exists() else {"events": []}
        seen = {(e["timestamp_utc"], e["event"]) for e in existing.get("events", [])}
        added = 0
        items = incoming if isinstance(incoming, list) else incoming.get("events", [])
        for row in items:
            cur = str(row.get("currency", row.get("country", ""))).upper()
            imp = str(row.get("impact", "")).upper()
            title = str(row.get("event", row.get("title", "")))
            ts_raw = row.get("timestamp_utc", row.get("date", ""))
            if cur == "USD" and ("HIGH" in imp or imp == "3") and any(k in title.upper() for k in TIER1_KEYWORDS):
                ts_iso = pd.Timestamp(ts_raw).tz_convert("UTC").strftime("%Y-%m-%dT%H:%M:%SZ") if pd.Timestamp(ts_raw).tzinfo else pd.Timestamp(ts_raw, tz="UTC").strftime("%Y-%m-%dT%H:%M:%SZ")
                if (ts_iso, title) not in seen:
                    existing.setdefault("events", []).append(
                        {"event": title, "category": "MACRO", "impact": "HIGH", "currency": "USD", "timestamp_utc": ts_iso}
                    )
                    seen.add((ts_iso, title))
                    added += 1
        existing["events"] = sorted(existing.get("events", []), key=lambda x: x["timestamp_utc"])
        news_json_path.write_text(json.dumps(existing, indent=2, ensure_ascii=False), encoding="utf-8")
        return True, f"Synced remote calendar feed; added {added} new Tier-1 USD event(s)."
    except Exception as exc:
        return False, f"Remote calendar sync failed ({exc}); retained local news_blackout.json."


def export_mql5_news_csv(news_guard: NewsGuard, out_csv_path: Path) -> int:
    """Export Tier-1 USD macro timestamps to `execution/news_blackout.csv` for MQL5 EA."""
    out_csv_path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with out_csv_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        for ev in news_guard.events:
            if ev.impact == "HIGH" and ev.currency == "USD":
                writer.writerow([int(ev.timestamp_utc.timestamp()), ev.event.replace(",", " ")])
                count += 1
    return count


def inspect_yesterday_logs(log_dir: Path, as_of_utc: datetime) -> dict[str, Any]:
    yday = (as_of_utc - timedelta(days=1)).strftime("%Y-%m-%d")
    today = as_of_utc.strftime("%Y-%m-%d")
    candidates = [log_dir / f"mrdgs_execution_{yday}.jsonl", log_dir / f"mrdgs_execution_{today}.jsonl"]
    log_file = next((p for p in candidates if p.exists()), None)

    summary: dict[str, Any] = {
        "log_file": str(log_file.name) if log_file else "None (no recent execution logs)",
        "fills": 0,
        "avg_slippage_usd": None,
        "max_slippage_usd": None,
        "killswitch_events": 0,
        "reconcile_alerts": 0,
        "order_failures": 0,
    }
    if log_file is None:
        return summary

    slips: list[float] = []
    for line in log_file.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        try:
            rec = json.loads(line)
        except json.JSONDecodeError:
            continue
        ev = rec.get("event", "")
        if ev == "order_filled":
            summary["fills"] += 1
            if rec.get("slippage_usd") is not None:
                slips.append(float(rec["slippage_usd"]))
        elif ev == "killswitch_force_close":
            summary["killswitch_events"] += 1
        elif ev == "position_reconciliation_mismatch":
            summary["reconcile_alerts"] += 1
        elif ev == "order_submission_failed":
            summary["order_failures"] += 1

    if slips:
        summary["avg_slippage_usd"] = round(sum(slips) / len(slips), 4)
        summary["max_slippage_usd"] = round(max(slips), 4)
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description="MR-DGS v1.0 Pre-Market Readiness Check")
    parser.add_argument("--as-of", type=str, default=None, help="Override UTC timestamp (e.g. 2026-12-23T06:00:00Z)")
    args = parser.parse_args()

    load_dotenv(PROJECT_ROOT / ".env")
    cfg = load_config(PROJECT_ROOT / "config" / "strategy_config.yaml")
    news_json = PROJECT_ROOT / "config" / "news_blackout.json"
    mql5_csv = PROJECT_ROOT / "execution" / "news_blackout.csv"

    now_utc = (
        pd.Timestamp(args.as_of).tz_convert("UTC").to_pydatetime()
        if args.as_of
        else datetime.now(timezone.utc)
    )
    ts_now = pd.Timestamp(now_utc)

    _, sync_msg = sync_remote_calendar(news_json, os.getenv("MACRO_CALENDAR_URL", "").strip())
    ng = NewsGuard.from_json(
        news_json,
        before_minutes=int(cfg["risk"]["news_before_minutes"]),
        after_minutes=int(cfg["risk"]["news_after_minutes"]),
    )
    exported_n = export_mql5_news_csv(ng, mql5_csv)
    upcoming = ng.get_upcoming_events(ts_now, horizon_hours=24.0)

    log_summary = inspect_yesterday_logs(PROJECT_ROOT / "logs", now_utc)
    max_slip_thresh = float(os.getenv("MAX_ACCEPTABLE_AVG_SLIPPAGE_USD", "0.35"))
    slip_flag = "OK"
    if log_summary["avg_slippage_usd"] is not None and log_summary["avg_slippage_usd"] > max_slip_thresh:
        slip_flag = f"ALERT (Avg slippage ${log_summary['avg_slippage_usd']:.3f} > ${max_slip_thresh:.2f} limit)"

    mmdd = now_utc.month * 100 + now_utc.day
    in_holiday = (mmdd >= 1223) or (mmdd <= 102)
    dry_run = os.getenv("DRY_RUN", "true").strip().lower() != "false"

    event_lines = (
        "\n".join(
            f"- **{ev.timestamp_utc.strftime('%Y-%m-%d %H:%M UTC')}** — {ev.event} "
            f"(Blackout: `{(ev.timestamp_utc - pd.Timedelta(minutes=ng.before_minutes)).strftime('%H:%M')}`–"
            f"`{(ev.timestamp_utc + pd.Timedelta(minutes=ng.after_minutes)).strftime('%H:%M UTC')}`)"
            for ev in upcoming
        )
        if upcoming
        else "- None scheduled within the next 24 hours."
    )

    brief = f"""# MR-DGS v1.0 Daily Pre-Market Status Brief

- **Generated (UTC)**: `{now_utc.strftime('%Y-%m-%d %H:%M:%S UTC')}`
- **Execution Mode**: `{'DRY_RUN (Simulation/Safe)' if dry_run else 'LIVE/DEMO ACTIVE'}`
- **Holiday Low-Liquidity Mode (Dec 23 – Jan 2)**: `{'ACTIVE (0.5x Risk Multiplier — Thin Book Caution!)' if in_holiday else 'INACTIVE (Normal 1.0x Liquidity)'}`
- **Calendar Sync**: {sync_msg} (`{exported_n}` events exported to `execution/news_blackout.csv`)

## 1. Upcoming Tier-1 USD Macro Blackout Windows (Next 24h)
{event_lines}

## 2. Prior Session Execution & Slippage Telemetry
- **Inspected Log**: `{log_summary['log_file']}`
- **Total Fills**: `{log_summary['fills']}` | **Order Failures**: `{log_summary['order_failures']}`
- **Average Live Slippage**: `{log_summary['avg_slippage_usd']}` USD/oz (`Threshold <= ${max_slip_thresh:.2f}`) → **{slip_flag}**
- **Max Single-Fill Slippage**: `{log_summary['max_slippage_usd']}` USD/oz
- **Kill-Switch Triggers**: `{log_summary['killswitch_events']}` | **Reconciliation Alerts (>3s)**: `{log_summary['reconcile_alerts']}`

## 3. Pre-Session Operator Checklist
1. Confirm `execution/news_blackout.csv` is synced to MT5 `MQL5/Files/` if running native `MRDGS_XAUUSD.mq5`.
2. Confirm live broker XAUUSD spread is `< 1.2 bps` (`~$0.43/oz` at `$3,600`) prior to London Open (`08:00 Europe/London`).
3. {'**HOLIDAY GUARD ACTIVE**: Keep `DRY_RUN=true` or Demo-only until early January 2027 normal interbank liquidity returns.' if in_holiday else 'Verify VPS latency < 50ms and webhook alerting channel online.'}
"""

    out_path = PROJECT_ROOT / "reports" / "premarket_brief_latest.md"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(brief, encoding="utf-8")
    print(brief)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
