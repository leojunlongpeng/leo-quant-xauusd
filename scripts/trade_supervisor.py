#!/usr/bin/env python3
"""Trade Activity Supervisor ("防偷懒督工") for XAUUSD HFT Scalper v2.0 & MR-DGS.

Audits:
  - MQL5/Files/mrdgs_live_heartbeat.txt (tick rate, mode, spread, Algo ON/OFF, risk status)
  - MQL5/Files/signal_funnel.csv        (5-minute evaluation & rejection funnel)
  - MQL5/Files/trade_journal.csv        (closed deal latency, PnL, velocity ratio)

Flags idle/stalled states (e.g., Algo OFF, heartbeat stale > 180s, 0 evaluations during live session)
and writes structured telemetry to `logs/supervisor_status.json`.
"""

from __future__ import annotations

import argparse
import csv
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[1]
MT5_FILES_DIR = (
    Path.home()
    / "Library/Application Support/net.metaquotes.wine.metatrader5/drive_c/Program Files/MetaTrader 5/MQL5/Files"
)
HB_FILE = MT5_FILES_DIR / "mrdgs_live_heartbeat.txt"
FUNNEL_FILE = MT5_FILES_DIR / "signal_funnel.csv"
JOURNAL_FILE = MT5_FILES_DIR / "trade_journal.csv"
STATUS_OUT = PROJECT_ROOT / "logs/supervisor_status.json"


def _parse_kv(line: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for p in line.strip().split("|"):
        if "=" in p:
            k, v = p.split("=", 1)
            out[k.strip()] = v.strip()
    return out


def _is_weekend_utc(now_utc: datetime) -> bool:
    d, h = now_utc.weekday(), now_utc.hour
    return (d == 4 and h >= 22) or d == 5 or (d == 6 and h < 23)


def inspect_once() -> dict[str, Any]:
    now_utc = datetime.now(timezone.utc)
    weekend = _is_weekend_utc(now_utc)

    hb: dict[str, str] = {}
    hb_age_sec: float | None = None
    if HB_FILE.exists():
        hb_age_sec = round(max(0.0, time.time() - HB_FILE.stat().st_mtime), 1)
        hb = _parse_kv(HB_FILE.read_text(encoding="utf-8", errors="ignore"))

    funnel_rows: list[dict[str, str]] = []
    if FUNNEL_FILE.exists() and FUNNEL_FILE.stat().st_size > 0:
        try:
            with FUNNEL_FILE.open("r", encoding="utf-8", errors="ignore") as fh:
                funnel_rows = list(csv.DictReader(fh))
        except Exception:
            funnel_rows = []
    latest_funnel = funnel_rows[-1] if funnel_rows else {}

    journal_count = 0
    if JOURNAL_FILE.exists() and JOURNAL_FILE.stat().st_size > 0:
        try:
            with JOURNAL_FILE.open("r", encoding="utf-8", errors="ignore") as fh:
                journal_count = sum(1 for _ in csv.DictReader(fh))
        except Exception:
            journal_count = 0

    algo_on = hb.get("ALGO", "OFF") == "ON"
    risk = hb.get("RISK", "UNKNOWN")
    eval_cnt = int(float(latest_funnel.get("eval_count", 0) or 0))
    orders_5m = int(float(latest_funnel.get("orders_sent", 0) or 0))

    if weekend:
        verdict = "WEEKEND_MARKET_CLOSED"
    elif hb_age_sec is None or hb_age_sec > 180.0:
        verdict = "ALERT_STALLED_HEARTBEAT"
    elif not algo_on:
        verdict = "ALERT_ALGO_TRADING_OFF"
    elif "BLOCKED_BY_NEWS" in risk or "BLOCKED_BY_ROLLOVER" in risk:
        verdict = "SHIELD_ACTIVE_BLACKOUT"
    elif "BLOCKED_BY_SPREAD" in risk:
        verdict = "BLOCKED_HIGH_SPREAD"
    elif "BLOCKED_BY_DAILY_DD" in risk or "BLOCKED_BY_COOLDOWN" in risk:
        verdict = "RISK_BRAKE_ACTIVE"
    elif "IN_POSITION" in risk or orders_5m > 0:
        verdict = "ACTIVE_TRADING"
    elif "WARMING_UP" in risk:
        verdict = "WARMING_UP_RING_BUFFER"
    elif latest_funnel and eval_cnt == 0:
        verdict = "WARN_ZERO_EVALUATIONS"
    else:
        verdict = "ACTIVE_HFT_MONITORING"

    status = {
        "ts_utc": now_utc.isoformat(),
        "verdict": verdict,
        "ea": hb.get("EA", "MRDGS_XAUUSD"),
        "mode": hb.get("MODE", "DEFAULT"),
        "symbol": hb.get("SYMBOL", "XAUUSD"),
        "algo": hb.get("ALGO", "OFF"),
        "risk_status": risk,
        "spread": hb.get("SPREAD", "—"),
        "tps": hb.get("TPS", "—"),
        "min_sl": hb.get("MIN_SL", "—"),
        "min_tp": hb.get("MIN_TP", "—"),
        "trades_today": hb.get("TRADES", "—"),
        "heartbeat_age_sec": hb_age_sec,
        "journal_closed_trades": journal_count,
        "funnel_rows_total": len(funnel_rows),
        "latest_funnel": latest_funnel,
    }
    STATUS_OUT.parent.mkdir(parents=True, exist_ok=True)
    STATUS_OUT.write_text(json.dumps(status, indent=2, ensure_ascii=False), encoding="utf-8")
    return status


def main() -> int:
    parser = argparse.ArgumentParser(description="XAUUSD HFT Trade Activity Supervisor")
    parser.add_argument("--once", action="store_true", help="Inspect once and exit")
    parser.add_argument("--interval", type=int, default=300, help="Polling interval seconds in daemon mode")
    args = parser.parse_args()

    while True:
        st = inspect_once()
        print(
            f"[Supervisor] {st['verdict']} | EA={st['ea']} ({st['mode']}) | Sym={st['symbol']} "
            f"| Algo={st['algo']} | TPS={st['tps']} | Spread={st['spread']} "
            f"| MinSL={st['min_sl']} MinTP={st['min_tp']} | Trades={st['trades_today']} "
            f"| FunnelRows={st['funnel_rows_total']} | HB_Age={st['heartbeat_age_sec']}s",
            flush=True,
        )
        if args.once:
            return 0
        time.sleep(max(30, args.interval))


if __name__ == "__main__":
    raise SystemExit(main())
