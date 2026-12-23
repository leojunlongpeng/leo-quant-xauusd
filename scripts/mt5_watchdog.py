#!/usr/bin/env python3
"""24/7 Anti-Crash & Stall Watchdog Daemon for macOS Desktop MetaTrader 5 (MR-DGS v2.0).

Checks every 15s:
  1. `terminal64.exe` process liveness
  2. Heartbeat freshness from `MQL5/Files/mrdgs_live_heartbeat.txt` or `MQL5/logs/*.log`
     (>180s stale outside weekend closed hours -> considered frozen/hung)
  3. On crash or stall: snapshots crash context to `logs/watchdog_events.jsonl`,
     gracefully stops zombie processes, cleans duplicate charts, and restarts via `deploy_mt5_mac.sh --launch`.
  4. Anti-Loop Circuit Breaker: >3 restarts within a 10-minute rolling window ->
     HALT auto-restarts and emit CRITICAL webhook/log alert.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import requests
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
MT5_DIR = Path.home() / "Library/Application Support/net.metaquotes.wine.metatrader5/drive_c/Program Files/MetaTrader 5"
HB_FILE = MT5_DIR / "MQL5/Files/mrdgs_live_heartbeat.txt"
MQL_LOGS_DIR = MT5_DIR / "MQL5/logs"
TERM_LOGS_DIR = MT5_DIR / "logs"
DEPLOY_SH = PROJECT_ROOT / "scripts/deploy_mt5_mac.sh"
WATCHDOG_LOG = PROJECT_ROOT / "logs/watchdog_events.jsonl"
WATCHDOG_STATUS = PROJECT_ROOT / "logs/watchdog_status.json"

POLL_INTERVAL_SEC = 15
HEARTBEAT_STALE_SEC = 180
MAX_RESTARTS_WINDOW = 3
WINDOW_SEC = 600


def _is_weekend_closed_utc(now_utc: datetime) -> bool:
    dow = now_utc.weekday()  # Mon=0 .. Fri=4, Sat=5, Sun=6
    h = now_utc.hour
    return (dow == 4 and h >= 22) or (dow == 5) or (dow == 6 and h < 23)


def _log_event(level: str, event: str, **fields: Any) -> None:
    WATCHDOG_LOG.parent.mkdir(parents=True, exist_ok=True)
    rec = {"ts_utc": datetime.now(timezone.utc).isoformat(), "level": level, "event": event, **fields}
    line = json.dumps(rec, ensure_ascii=False, default=str)
    with WATCHDOG_LOG.open("a", encoding="utf-8") as fh:
        fh.write(line + "\n")
    print(line, flush=True)


def _send_alert(title: str, body: str, severity: str = "WARNING") -> None:
    msg = f"[MR-DGS Watchdog | {severity}] {title}\n{body}"
    tg_tok = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    tg_chat = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    fs_url = os.getenv("FEISHU_WEBHOOK_URL", "").strip()
    if tg_tok and tg_chat:
        try:
            requests.post(f"https://api.telegram.org/bot{tg_tok}/sendMessage", json={"chat_id": tg_chat, "text": msg}, timeout=5)
        except Exception:
            pass
    if fs_url:
        try:
            requests.post(fs_url, json={"msg_type": "text", "content": {"text": msg}}, timeout=5)
        except Exception:
            pass


def _is_mt5_running() -> bool:
    res = subprocess.run(["pgrep", "-f", "terminal64.exe"], capture_output=True, text=True)
    return res.returncode == 0 and bool(res.stdout.strip())


def _get_heartbeat_age_sec() -> tuple[Optional[float], str]:
    now_ts = time.time()
    best_mtime: Optional[float] = None
    src = "none"
    if HB_FILE.exists():
        best_mtime = HB_FILE.stat().st_mtime
        src = "mrdgs_live_heartbeat.txt"
    if MQL_LOGS_DIR.exists():
        logs = sorted(MQL_LOGS_DIR.glob("20*.log"), key=lambda p: p.stat().st_mtime, reverse=True)
        if logs:
            lm = logs[0].stat().st_mtime
            if best_mtime is None or lm > best_mtime:
                best_mtime = lm
                src = logs[0].name
    if best_mtime is None:
        return None, src
    return max(0.0, now_ts - best_mtime), src


def _capture_tail(path: Path, n_lines: int = 12) -> list[str]:
    if not path.exists():
        return []
    raw = path.read_bytes()
    txt = raw.decode("utf-16-le", errors="replace") if b"\x00" in raw[:128] else raw.decode("utf-8", errors="replace")
    return [ln.strip() for ln in txt.lstrip("\ufeff").splitlines() if ln.strip()][-n_lines:]


def _write_status(payload: dict[str, Any]) -> None:
    WATCHDOG_STATUS.parent.mkdir(parents=True, exist_ok=True)
    WATCHDOG_STATUS.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")


def _perform_restart(reason: str) -> bool:
    # Capture forensic tail before restart
    t_logs = sorted(TERM_LOGS_DIR.glob("20*.log"), key=lambda p: p.stat().st_mtime, reverse=True) if TERM_LOGS_DIR.exists() else []
    tail = _capture_tail(t_logs[0], 10) if t_logs else []
    _log_event("WARNING", "mt5_restart_initiated", reason=reason, terminal_log_tail=tail)
    _send_alert("MT5 Watchdog Restart", f"Reason: {reason}", severity="WARNING")

    # Graceful shutdown of stale terminal
    subprocess.run(["pkill", "-TERM", "-f", "terminal64.exe"], capture_output=True)
    time.sleep(3)
    if _is_mt5_running():
        subprocess.run(["pkill", "-KILL", "-f", "terminal64.exe"], capture_output=True)
        time.sleep(2)

    res = subprocess.run([str(DEPLOY_SH), "--launch"], capture_output=True, text=True)
    ok = res.returncode == 0
    _log_event("INFO" if ok else "ERROR", "mt5_restart_result", ok=ok, rc=res.returncode, stderr=(res.stderr or "")[-300:])
    return ok


def run_watchdog(once: bool = False, max_checks: Optional[int] = None) -> int:
    load_dotenv(PROJECT_ROOT / ".env")
    restart_times: deque[float] = deque()
    halted = False
    checks = 0
    _log_event("INFO", "watchdog_started", poll_s=POLL_INTERVAL_SEC, stale_s=HEARTBEAT_STALE_SEC, max_restarts_10m=MAX_RESTARTS_WINDOW)

    while True:
        checks += 1
        now_utc = datetime.now(timezone.utc)
        now_mono = time.time()
        weekend = _is_weekend_closed_utc(now_utc)
        alive = _is_mt5_running()
        hb_age, hb_src = _get_heartbeat_age_sec()
        hb_text = HB_FILE.read_text(encoding="utf-8", errors="ignore").strip() if HB_FILE.exists() else ""

        status = {
            "ts_utc": now_utc.isoformat(),
            "mt5_alive": alive,
            "weekend_closed": weekend,
            "heartbeat_age_sec": None if hb_age is None else round(hb_age, 1),
            "heartbeat_source": hb_src,
            "latest_heartbeat": hb_text,
            "restarts_last_10m": sum(1 for t in restart_times if now_mono - t <= WINDOW_SEC),
            "circuit_breaker_halted": halted,
            "checks_completed": checks,
        }
        _write_status(status)

        if once or (max_checks is not None and checks >= max_checks):
            _log_event("INFO", "watchdog_check_snapshot", **{k: v for k, v in status.items() if k != "latest_heartbeat"})
            return 0

        # Prune rolling 10-minute restart window
        while restart_times and (now_mono - restart_times[0]) > WINDOW_SEC:
            restart_times.popleft()

        needs_restart = False
        reason = ""
        if not alive:
            needs_restart = True
            reason = "PROCESS_DEAD"
        elif (not weekend) and (hb_age is not None) and (hb_age > HEARTBEAT_STALE_SEC):
            needs_restart = True
            reason = f"HEARTBEAT_STALE_{hb_age:.0f}S_GT_{HEARTBEAT_STALE_SEC}S"

        if needs_restart and not halted:
            if len(restart_times) >= MAX_RESTARTS_WINDOW:
                halted = True
                _log_event("CRITICAL", "circuit_breaker_tripped", restarts_in_10m=len(restart_times), reason=reason)
                _send_alert(
                    "CRITICAL Watchdog Circuit Breaker Tripped",
                    f"MT5 crashed/stalled >{MAX_RESTARTS_WINDOW} times in 10 minutes (last={reason}). Auto-restart HALTED to protect host.",
                    severity="CRITICAL",
                )
            else:
                restart_times.append(now_mono)
                _perform_restart(reason)
                time.sleep(30)  # Grace period for MT5 startup & first heartbeat
                continue

        time.sleep(POLL_INTERVAL_SEC)


def main() -> int:
    parser = argparse.ArgumentParser(description="MR-DGS v2.0 MT5 24/7 Anti-Crash Watchdog")
    parser.add_argument("--once", action="store_true", help="Run a single health check and exit")
    parser.add_argument("--max-checks", type=int, default=None, help="Stop after N checks (testing)")
    args = parser.parse_args()
    return run_watchdog(once=args.once, max_checks=args.max_checks)


if __name__ == "__main__":
    raise SystemExit(main())
