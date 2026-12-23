#!/usr/bin/env python3
"""Every-5-Minute Gmail Account & Trade Status Reporter (MR-DGS v2.0).

Uses standard library `smtplib` + `email.message.EmailMessage` (zero external deps).
Reads credentials strictly from `xauusd leo/.env`:
  GMAIL_USER=yourname@gmail.com
  GMAIL_APP_PASSWORD=xxxx xxxx xxxx xxxx   (16-char Google App Password, NOT main password!)
  GMAIL_TO=yourname@gmail.com              (defaults to GMAIL_USER if blank)
"""

from __future__ import annotations

import argparse
import json
import os
import smtplib
import ssl
import sys
import time
from datetime import datetime, timezone
from email.message import EmailMessage
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from scripts.mobile_monitor import collect_snapshot

STATUS_LOG = PROJECT_ROOT / "logs/gmail_reporter.jsonl"


def _log(level: str, event: str, **fields: Any) -> None:
    STATUS_LOG.parent.mkdir(parents=True, exist_ok=True)
    rec = {"ts_utc": datetime.now(timezone.utc).isoformat(), "level": level, "event": event, **fields}
    line = json.dumps(rec, ensure_ascii=False, default=str)
    with STATUS_LOG.open("a", encoding="utf-8") as fh:
        fh.write(line + "\n")
    print(line, flush=True)


def _build_email_content(data: dict[str, Any]) -> tuple[str, str, str]:
    now_cst = datetime.now(timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S")
    subj = f"[XAUUSD] 净值 ${data['equity']} | {data['trades_today']} | {data['session']} | {data['risk']}"

    deal_lines = []
    for d in data["deals"][:6]:
        action = "开仓" if d.get("ENTRY") == "IN" else "平仓"
        pnl_part = f" | PnL: {float(d.get('PNL', 0)):+.2f} USD" if d.get("ENTRY") == "OUT" else ""
        tag = " [测试]" if "SMOKE" in d.get("CMT", "").upper() or d.get("MAGIC") == "20261299" else ""
        deal_lines.append(
            f"- {d.get('TIME', '')} | {d.get('TYPE', '')} {action} {d.get('VOL', '')}手 @ {d.get('PX', '')}{pnl_part}{tag}"
        )
    deals_txt = "\n".join(deal_lines) if deal_lines else "- 暂无订单记录"

    plain = (
        f"XAUUSD MR-DGS v2.0 账户定时报告 ({now_cst})\n"
        f"------------------------------------------------\n"
        f"账户: {data['account_masked']} ({data['server']} · DEMO)\n"
        f"净值: ${data['equity']}\n"
        f"状态: ALGO={data['algo']} | RISK={data['risk']} | MT5存活={data['mt5_alive']}\n"
        f"盘口: {data['symbol']} | 点差 {data['spread']} | 时段 {data['session']}\n"
        f"今日单数: {data['trades_today']}\n\n"
        f"最近订单:\n{deals_txt}\n"
    )

    row_list = []
    for d in data["deals"][:8]:
        act = "开仓" if d.get("ENTRY") == "IN" else "平仓"
        pnl_str = f"{float(d.get('PNL', 0)):+.2f}$" if d.get("ENTRY") == "OUT" else "—"
        row_list.append(
            f"<tr><td style='padding:6px 8px;border-bottom:1px solid #eee'>{d.get('TIME','')}</td>"
            f"<td style='padding:6px 8px;border-bottom:1px solid #eee'>{d.get('TYPE','')} {act}</td>"
            f"<td style='padding:6px 8px;border-bottom:1px solid #eee'>{d.get('VOL','')}</td>"
            f"<td style='padding:6px 8px;border-bottom:1px solid #eee'>{d.get('PX','')}</td>"
            f"<td style='padding:6px 8px;border-bottom:1px solid #eee'>{pnl_str}</td></tr>"
        )
    deal_rows_html = "".join(row_list) or "<tr><td colspan='5' style='padding:8px;color:#888'>暂无订单记录</td></tr>"

    html_body = f"""
    <div style="font-family:-apple-system,PingFang SC,sans-serif;max-width:560px;color:#111827">
      <h2 style="margin:0 0 8px 0">XAUUSD 账户报告 <span style="font-size:13px;color:#6b7280">({now_cst})</span></h2>
      <p style="margin:4px 0;font-size:14px">
        <b>账户：</b>{data['account_masked']} ({data['server']} · DEMO)<br/>
        <b>净值：</b><span style="font-size:18px;font-weight:700">${data['equity']}</span><br/>
        <b>状态：</b>ALGO=<b>{data['algo']}</b> | RISK=<b>{data['risk']}</b> | MT5存活=<b>{data['mt5_alive']}</b><br/>
        <b>盘口：</b>{data['symbol']} | 点差 {data['spread']} | 时段 {data['session']} | 今日单数 {data['trades_today']}
      </p>
      <h3 style="margin:14px 0 6px 0;font-size:14px">最近成交记录</h3>
      <table style="width:100%;border-collapse:collapse;font-size:13px">
        <tr style="background:#f3f4f6;text-align:left">
          <th style="padding:6px 8px">时间(UTC+2)</th><th style="padding:6px 8px">方向</th>
          <th style="padding:6px 8px">手数</th><th style="padding:6px 8px">成交价</th><th style="padding:6px 8px">盈亏</th>
        </tr>
        {deal_rows_html}
      </table>
    </div>
    """
    return subj, plain, html_body


def send_once(user: str, app_pwd: str, recipient: str) -> None:
    data = collect_snapshot()
    subj, plain, html_body = _build_email_content(data)

    msg = EmailMessage()
    msg["From"] = user
    msg["To"] = recipient
    msg["Subject"] = subj
    msg.set_content(plain)
    msg.add_alternative(html_body, subtype="html")

    ctx = ssl.create_default_context()
    # Gmail SSL (465) with clean TLS fallback (587)
    try:
        with smtplib.SMTP_SSL("smtp.gmail.com", 465, context=ctx, timeout=15) as server:
            server.login(user, app_pwd)
            server.send_message(msg)
    except Exception:
        with smtplib.SMTP("smtp.gmail.com", 587, timeout=15) as server:
            server.starttls(context=ctx)
            server.login(user, app_pwd)
            server.send_message(msg)

    _log("INFO", "email_sent", to=recipient, subject=subj, equity=data["equity"], trades=data["trades_today"])


def main() -> int:
    parser = argparse.ArgumentParser(description="Send XAUUSD account status to Gmail every 5 minutes")
    parser.add_argument("--interval-sec", type=int, default=300)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()

    load_dotenv(PROJECT_ROOT / ".env")
    user = os.getenv("GMAIL_USER", "").strip()
    app_pwd = os.getenv("GMAIL_APP_PASSWORD", "").replace(" ", "").strip()
    recipient = os.getenv("GMAIL_TO", "").strip() or user

    if not user or not app_pwd:
        print(
            "[ERROR] Missing GMAIL_USER or GMAIL_APP_PASSWORD in `xauusd leo/.env`.\n"
            "Please add:\n"
            "  GMAIL_USER=你的邮箱@gmail.com\n"
            "  GMAIL_APP_PASSWORD=16位Google应用专用密码\n"
            "  GMAIL_TO=接收邮箱@gmail.com",
            file=sys.stderr,
        )
        return 2

    _log("INFO", "gmail_reporter_started", to=recipient, interval_sec=args.interval_sec)
    while True:
        try:
            send_once(user, app_pwd, recipient)
        except Exception as exc:
            _log("ERROR", "email_send_failed", error=str(exc))
            if args.once:
                return 1
        if args.once:
            return 0
        time.sleep(max(60, int(args.interval_sec)))


if __name__ == "__main__":
    raise SystemExit(main())
