#!/usr/bin/env python3
"""Ultra-Minimal Read-Only Mobile Trade Monitor for XAUUSD MR-DGS v2.0.

Zero external dependencies (Python stdlib only). Reads MT5's flushed read-only files:
  - MQL5/Files/mrdgs_live_heartbeat.txt
  - MQL5/Files/mrdgs_history_check.txt
  - MQL5/Files/trade_journal.csv

Security:
  - Strictly READ-ONLY (no trading endpoints, never reads credentials/.env passwords)
  - Optional access token (`?token=...`) saved to `logs/mobile_monitor_token.txt` (chmod 600)
  - Masks account login to last 4 digits (`***4525`)
"""

from __future__ import annotations

import argparse
import csv
import html
import json
import secrets
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

PROJECT_ROOT = Path(__file__).resolve().parents[1]
MT5_FILES_DIR = (
    Path.home()
    / "Library/Application Support/net.metaquotes.wine.metatrader5/drive_c/Program Files/MetaTrader 5/MQL5/Files"
)
HB_FILE = MT5_FILES_DIR / "mrdgs_live_heartbeat.txt"
HIST_FILE = MT5_FILES_DIR / "mrdgs_history_check.txt"
JOURNAL_FILE = MT5_FILES_DIR / "trade_journal.csv"
WATCHDOG_FILE = PROJECT_ROOT / "logs/watchdog_status.json"
TOKEN_FILE = PROJECT_ROOT / "logs/mobile_monitor_token.txt"


def _load_or_create_token() -> str:
    TOKEN_FILE.parent.mkdir(parents=True, exist_ok=True)
    if TOKEN_FILE.exists():
        tok = TOKEN_FILE.read_text(encoding="utf-8").strip()
        if len(tok) >= 12:
            return tok
    tok = secrets.token_urlsafe(12)
    TOKEN_FILE.write_text(tok, encoding="utf-8")
    TOKEN_FILE.chmod(0o600)
    return tok


def _parse_kv_line(line: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for part in line.strip().split("|"):
        if "=" in part:
            k, v = part.split("=", 1)
            out[k.strip()] = v.strip()
    return out


def _mask_login(login_str: str) -> str:
    s = login_str.strip()
    if len(s) <= 4:
        return "****"
    return "***" + s[-4:]


def collect_snapshot() -> dict[str, Any]:
    hb: dict[str, str] = {}
    if HB_FILE.exists():
        hb = _parse_kv_line(HB_FILE.read_text(encoding="utf-8", errors="ignore"))

    acct: dict[str, str] = {}
    deals: list[dict[str, str]] = []
    if HIST_FILE.exists():
        for ln in HIST_FILE.read_text(encoding="utf-8", errors="ignore").splitlines():
            s = ln.strip()
            if not s:
                continue
            kv = _parse_kv_line(s)
            if s.startswith("ACCOUNT="):
                acct = kv
            elif s.startswith("DEAL="):
                # Skip BALANCE deposit line from order cards or label cleanly
                if kv.get("TYPE") == "BALANCE":
                    continue
                deals.append(kv)

    # Latest orders on top
    deals.reverse()

    journal_rows: list[dict[str, str]] = []
    if JOURNAL_FILE.exists() and JOURNAL_FILE.stat().st_size > 0:
        try:
            with JOURNAL_FILE.open("r", encoding="utf-8", errors="ignore") as fh:
                reader = csv.DictReader(fh)
                journal_rows = list(reader)[::-1][:30]
        except Exception:
            journal_rows = []

    wd: dict[str, Any] = {}
    if WATCHDOG_FILE.exists():
        try:
            wd = json.loads(WATCHDOG_FILE.read_text(encoding="utf-8"))
        except Exception:
            wd = {}

    return {
        "account_masked": _mask_login(acct.get("ACCOUNT", "")),
        "server": acct.get("SERVER", "MetaQuotes-Demo"),
        "equity": hb.get("EQ") or acct.get("EQUITY", "—"),
        "symbol": hb.get("SYMBOL", "XAUUSD"),
        "spread": hb.get("SPREAD", "—"),
        "session": hb.get("SESSION", "—"),
        "risk": hb.get("RISK", "—"),
        "algo": hb.get("ALGO", acct.get("ALGO_EA", "—")),
        "trades_today": hb.get("TRADES", "0/120"),
        "ea": hb.get("EA", acct.get("EA", "MRDGS")),
        "mode": hb.get("MODE", acct.get("MODE", "")),
        "tps": hb.get("TPS", ""),
        "gmt": hb.get("GMT", acct.get("GMT", "—")),
        "mt5_alive": bool(wd.get("mt5_alive", True)),
        "deals": deals[:40],
        "journal": journal_rows,
    }


def render_html(data: dict[str, Any], token: str) -> str:
    esc = html.escape
    alive = data["mt5_alive"] and data["algo"] == "ON"
    in_pos = "IN_POSITION" in data["risk"]
    dot_color = "#10b981" if alive else "#f43f5e"

    # Active position banner (only shown when holding an order)
    pos_banner = (
        f'<div class="pos-banner">持仓中：{esc(data["risk"])}</div>'
        if in_pos
        else '<div class="pos-flat">当前空仓 · 等待符合风控的信号</div>'
    )

    # Deals cards (ultra clean, order-only)
    cards = []
    for d in data["deals"]:
        dtype = d.get("TYPE", "")
        entry = d.get("ENTRY", "")
        vol = d.get("VOL", "")
        px = d.get("PX", "")
        pnl_raw = d.get("PNL", "0.00")
        try:
            pnl_val = float(pnl_raw)
        except ValueError:
            pnl_val = 0.0
        tm = d.get("TIME", "")
        # Show compact HH:MM:SS + MM-DD
        tm_short = tm[5:] if len(tm) >= 16 else tm
        cmt = d.get("CMT", "")
        is_test = "SMOKE" in cmt.upper() or d.get("MAGIC") == "20261299"
        is_hft = d.get("MAGIC") == "20261224" or cmt.upper().startswith("HFT_")
        tag = '<span class="tag test">测试</span>' if is_test else (
            '<span class="tag hft">高频</span>' if is_hft else (
                '<span class="tag strat">策略</span>' if d.get("MAGIC") == "20261223" else ""
            )
        )
        dir_cls = "buy" if dtype == "BUY" else "sell"
        entry_label = "开仓" if entry == "IN" else "平仓"
        pnl_html = ""
        if entry == "OUT":
            p_cls = "pos" if pnl_val > 0 else ("neg" if pnl_val < 0 else "flat")
            pnl_html = f'<div class="pnl {p_cls}">{pnl_val:+.2f} $</div>'
        else:
            pnl_html = '<div class="pnl flat">—</div>'

        cards.append(
            f"""
            <div class="row">
              <div class="left">
                <div class="top">
                  <span class="side {dir_cls}">{esc(dtype)}</span>
                  <span class="act">{entry_label} {esc(vol)} 手</span>
                  {tag}
                </div>
                <div class="meta">{esc(d.get('SYM', 'XAUUSD'))} · @ {esc(px)} · {esc(tm_short)}</div>
              </div>
              <div class="right">{pnl_html}</div>
            </div>
            """
        )
    deals_html = "\n".join(cards) if cards else '<div class="empty">暂无订单记录</div>'

    return f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1,viewport-fit=cover" />
  <meta name="apple-mobile-web-app-capable" content="yes" />
  <meta name="theme-color" content="#090d16" />
  <meta http-equiv="refresh" content="5" />
  <title>XAUUSD 订单监控</title>
  <style>
    * {{ box-sizing:border-box; margin:0; padding:0; }}
    body {{
      background:#090d16; color:#f1f5f9;
      font-family:-apple-system,BlinkMacSystemFont,"SF Pro Text","PingFang SC",sans-serif;
      padding:16px 14px 36px; max-width:520px; margin:0 auto;
    }}
    .header {{ display:flex; justify-content:space-between; align-items:center; margin-bottom:14px; }}
    .title {{ font-size:18px; font-weight:700; display:flex; align-items:center; gap:8px; }}
    .dot {{ width:9px; height:9px; border-radius:50%; background:{dot_color}; box-shadow:0 0 8px {dot_color}; }}
    .acct {{ font-size:12px; color:#94a3b8; }}
    .summary {{
      display:grid; grid-template-columns:1.3fr 1fr 0.8fr; gap:8px; margin-bottom:12px;
    }}
    .stat {{ background:#111827; border:1px solid #1e293b; border-radius:12px; padding:11px 12px; }}
    .stat .k {{ font-size:11px; color:#64748b; margin-bottom:3px; }}
    .stat .v {{ font-size:16px; font-weight:700; font-variant-numeric:tabular-nums; }}
    .pos-banner {{
      background:rgba(56,189,248,0.14); border:1px solid #38bdf8; color:#e0f2fe;
      border-radius:12px; padding:12px; font-size:14px; font-weight:600; text-align:center; margin-bottom:14px;
    }}
    .pos-flat {{
      background:#111827; border:1px dashed #334155; color:#94a3b8;
      border-radius:12px; padding:11px; font-size:13px; text-align:center; margin-bottom:14px;
    }}
    .sec-title {{ font-size:12px; color:#64748b; margin:4px 2px 8px; display:flex; justify-content:space-between; }}
    .list {{ display:flex; flex-direction:column; gap:8px; }}
    .row {{
      display:flex; justify-content:space-between; align-items:center;
      background:#111827; border:1px solid #1e293b; border-radius:12px; padding:12px 13px;
    }}
    .top {{ display:flex; align-items:center; gap:7px; margin-bottom:4px; }}
    .side {{ font-size:12px; font-weight:700; padding:2px 7px; border-radius:6px; }}
    .side.buy {{ background:rgba(16,185,129,0.18); color:#34d399; }}
    .side.sell {{ background:rgba(244,63,94,0.18); color:#fb7185; }}
    .act {{ font-size:14px; font-weight:600; }}
    .tag {{ font-size:10px; padding:1px 6px; border-radius:5px; }}
    .tag.test {{ background:#334155; color:#cbd5e1; }}
    .tag.strat {{ background:rgba(56,189,248,0.2); color:#7dd3fc; }}
    .tag.hft {{ background:rgba(245,158,11,0.22); color:#fcd34d; }}
    .meta {{ font-size:12px; color:#64748b; font-variant-numeric:tabular-nums; }}
    .pnl {{ font-size:16px; font-weight:700; font-variant-numeric:tabular-nums; }}
    .pnl.pos {{ color:#34d399; }}
    .pnl.neg {{ color:#fb7185; }}
    .pnl.flat {{ color:#64748b; }}
    .empty {{ text-align:center; color:#64748b; padding:28px 0; font-size:13px; }}
    .foot {{ margin-top:16px; text-align:center; font-size:11px; color:#475569; }}
  </style>
</head>
<body>
  <div class="header">
    <div class="title"><span class="dot"></span>XAUUSD 订单监控</div>
    <div class="acct">{esc(data['account_masked'])} · DEMO</div>
  </div>

  <div class="summary">
    <div class="stat"><div class="k">净值 (USD)</div><div class="v">${esc(data['equity'])}</div></div>
    <div class="stat"><div class="k">点差</div><div class="v" style="font-size:13px">{esc(data['spread'].split(' ')[0])}</div></div>
    <div class="stat"><div class="k">今日单数</div><div class="v">{esc(data['trades_today'])}</div></div>
  </div>

  {pos_banner}

  <div class="sec-title">
    <span>最近订单（自动 5s 刷新）</span>
    <span>GMT {esc(data['gmt'][-8:] if len(data['gmt']) >= 8 else data['gmt'])}</span>
  </div>

  <div class="list">
    {deals_html}
  </div>

  <div class="foot">只读监控 · {esc(data['ea'])} {esc(data['mode'])} · 策略 {esc(data['algo'])} · {esc(data['session'])}{(" · " + esc(data["tps"]) + " t/s") if data.get("tps") else ""}</div>
</body>
</html>
"""


def make_handler(token: str):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            qs = parse_qs(parsed.query)
            req_tok = (qs.get("token") or [""])[0]
            if req_tok != token:
                self.send_response(403)
                self.send_header("Content-Type", "text/plain; charset=utf-8")
                self.end_headers()
                self.wfile.write(b"403 Forbidden: missing or invalid ?token=")
                return

            data = collect_snapshot()
            if parsed.path == "/api/orders":
                body = json.dumps(data, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(body)
                return

            body = render_html(data, token).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

    return Handler


def main() -> int:
    parser = argparse.ArgumentParser(description="Ultra-Minimal Read-Only Mobile Order Monitor")
    parser.add_argument("--host", type=str, default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8787)
    args = parser.parse_args()

    token = _load_or_create_token()
    server = ThreadingHTTPServer((args.host, args.port), make_handler(token))
    print(f"[MobileMonitor] Read-only order monitor listening on http://{args.host}:{args.port}/?token={token}", flush=True)
    server.serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
