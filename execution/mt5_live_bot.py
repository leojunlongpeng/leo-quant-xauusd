#!/usr/bin/env python3
"""MR-DGS v1.0 Production Demo/Live Execution Daemon for MetaTrader 5.

SAFETY DEFAULTS:
- DRY_RUN=true by default (never sends live orders unless explicitly disabled in .env)
- Credentials loaded EXCLUSIVELY from environment / `.env` (never hardcoded)
- Every entry strictly routed through `RiskManager` (5 hard kill-switches)
- Includes: 1s tick/spread monitor, 1m bar-close strategy trigger, auto-reconnect,
  >3s local-vs-broker position reconciliation alarm, retry + persistent Idempotency Key lock,
  structured JSONL logging, and Telegram / Feishu webhook alerts.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import signal
import sys
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import numpy as np
import pandas as pd
import requests
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.data_loader import clean_ohlcv_1m, generate_synthetic_xauusd, load_config
from src.features import compute_features
from src.news_guard import NewsGuard
from src.risk_manager import RiskManager
from src.strategy_mrdgs import MRDGSStrategy, TradeSignal


class StructuredLogger:
    """Structured JSONL logger writing daily files under `logs/` plus console summaries."""

    def __init__(self, log_dir: Path) -> None:
        self.log_dir = log_dir
        self.log_dir.mkdir(parents=True, exist_ok=True)

    def emit(self, level: str, event: str, **fields: Any) -> None:
        now = datetime.now(timezone.utc)
        record = {
            "ts_utc": now.isoformat(),
            "level": level.upper(),
            "event": event,
            **fields,
        }
        line = json.dumps(record, ensure_ascii=False, default=str)
        log_file = self.log_dir / f"mrdgs_execution_{now.strftime('%Y-%m-%d')}.jsonl"
        with log_file.open("a", encoding="utf-8") as fh:
            fh.write(line + "\n")
        print(line, flush=True)


class WebhookNotifier:
    """Asynchronous-safe Telegram & Feishu alert dispatcher."""

    def __init__(self, logger: StructuredLogger) -> None:
        self.logger = logger
        self.tg_token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
        self.tg_chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
        self.feishu_url = os.getenv("FEISHU_WEBHOOK_URL", "").strip()

    def send(self, title: str, body: str, severity: str = "INFO") -> None:
        text = f"[MR-DGS v1.0 | {severity}] {title}\n{body}"
        if self.tg_token and self.tg_chat_id:
            try:
                requests.post(
                    f"https://api.telegram.org/bot{self.tg_token}/sendMessage",
                    json={"chat_id": self.tg_chat_id, "text": text},
                    timeout=5,
                )
            except Exception as exc:
                self.logger.emit("WARNING", "telegram_webhook_failed", error=str(exc))

        if self.feishu_url:
            try:
                requests.post(
                    self.feishu_url,
                    json={"msg_type": "text", "content": {"text": text}},
                    timeout=5,
                )
            except Exception as exc:
                self.logger.emit("WARNING", "feishu_webhook_failed", error=str(exc))


class IdempotencyStore:
    """Persistent idempotency lock preventing duplicate order submission across retries/restarts."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._keys: dict[str, dict[str, Any]] = {}
        if self.path.exists():
            try:
                self._keys = json.loads(self.path.read_text(encoding="utf-8"))
            except Exception:
                self._keys = {}

    @staticmethod
    def build_key(symbol: str, engine: str, direction: int, bar_ts_utc: pd.Timestamp) -> str:
        raw = f"{symbol}|{engine}|{direction}|{bar_ts_utc.isoformat()}"
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]

    def seen(self, key: str) -> bool:
        return key in self._keys

    def record(self, key: str, payload: dict[str, Any]) -> None:
        self._keys[key] = {**payload, "recorded_at_utc": datetime.now(timezone.utc).isoformat()}
        # Retain most recent 500 keys
        if len(self._keys) > 500:
            items = list(self._keys.items())[-500:]
            self._keys = dict(items)
        self.path.write_text(json.dumps(self._keys, indent=2, default=str), encoding="utf-8")


@dataclass
class TrackedLivePosition:
    ticket: int
    engine: str
    direction: int
    entry_time_utc: pd.Timestamp
    signal_price: float
    entry_price: float
    initial_lots: float
    lots_remaining: float
    sl_price: float
    tp_price: Optional[float]
    partial_tp_price: Optional[float]
    risk_dollars: float
    best_favorable_price: float
    partial_done: bool = False
    partial_realized_pnl: float = 0.0


class BrokerAdapter:
    """Abstract MT5 broker interface with live MetaTrader5 implementation & safe DRY_RUN sandbox."""

    def __init__(self, symbol: str, magic: int, dry_run: bool, logger: StructuredLogger) -> None:
        self.symbol = symbol
        self.magic = magic
        self.dry_run = dry_run
        self.logger = logger
        self._mt5: Any = None
        self._connected = False
        self._dry_equity = 100_000.0
        self._dry_positions: list[dict[str, Any]] = []
        self._dry_ticket_seq = 900_000
        self._sim_df: Optional[pd.DataFrame] = None
        self._sim_ptr = 0

    def connect(self, simulate_mode: bool = False) -> bool:
        if simulate_mode:
            self._connected = True
            self.logger.emit("INFO", "broker_connected", mode="SIMULATE_SANDBOX", dry_run=self.dry_run)
            return True

        try:
            import MetaTrader5 as mt5  # type: ignore
        except ImportError:
            self.logger.emit(
                "WARNING",
                "mt5_package_missing",
                detail="MetaTrader5 package unavailable on this OS. Use `--simulate-steps N` for local dry-run verification.",
            )
            return False

        self._mt5 = mt5
        login = os.getenv("MT5_LOGIN", "").strip()
        password = os.getenv("MT5_PASSWORD", "").strip()
        server = os.getenv("MT5_SERVER", "").strip()
        terminal_path = os.getenv("MT5_TERMINAL_PATH", "").strip()

        kwargs: dict[str, Any] = {}
        if terminal_path:
            kwargs["path"] = terminal_path
        if login and password and server:
            kwargs["login"] = int(login)
            kwargs["password"] = password
            kwargs["server"] = server

        for attempt in range(1, 6):
            if mt5.initialize(**kwargs):
                mt5.symbol_select(self.symbol, True)
                acc = mt5.account_info()
                if acc is not None and (not self.dry_run) and acc.trade_mode == mt5.ACCOUNT_TRADE_MODE_REAL:
                    self.logger.emit(
                        "ERROR",
                        "live_real_account_blocked_safety",
                        detail="Refusing non-DRY_RUN connection to REAL account unless ENVIRONMENT=production.",
                    )
                    if os.getenv("ENVIRONMENT", "demo").lower() != "production":
                        mt5.shutdown()
                        return False
                self._connected = True
                self.logger.emit(
                    "INFO",
                    "mt5_connected",
                    attempt=attempt,
                    server=server or "terminal_default",
                    dry_run=self.dry_run,
                    equity=None if acc is None else float(acc.equity),
                )
                return True
            backoff = min(30, 2**attempt)
            self.logger.emit("WARNING", "mt5_connect_retry", attempt=attempt, error=str(mt5.last_error()), backoff_s=backoff)
            time.sleep(backoff)
        return False

    def ensure_connected(self, simulate_mode: bool = False) -> bool:
        if simulate_mode:
            return self._connected
        if self._mt5 is None:
            return self.connect(simulate_mode=False)
        info = self._mt5.terminal_info()
        if info is None or not info.connected:
            self._connected = False
            self.logger.emit("WARNING", "mt5_disconnected_reconnecting")
            self._mt5.shutdown()
            return self.connect(simulate_mode=False)
        return True

    def attach_simulation_bars(self, df: pd.DataFrame, start_offset: int) -> None:
        self._sim_df = df
        self._sim_ptr = start_offset

    def get_tick(self) -> Optional[dict[str, Any]]:
        if self._sim_df is not None:
            row = self._sim_df.iloc[min(self._sim_ptr, len(self._sim_df) - 1)]
            return {
                "ts_utc": row.name,
                "bid": float(row["bid"]),
                "ask": float(row["ask"]),
                "spread": float(row["ask"] - row["bid"]),
            }
        tick = self._mt5.symbol_info_tick(self.symbol)
        if tick is None:
            return None
        return {
            "ts_utc": pd.Timestamp(tick.time, unit="s", tz="UTC"),
            "bid": float(tick.bid),
            "ask": float(tick.ask),
            "spread": float(tick.ask - tick.bid),
        }

    def get_account_equity(self) -> float:
        if self._sim_df is not None or self.dry_run:
            return self._dry_equity
        acc = self._mt5.account_info()
        return float(acc.equity) if acc is not None else self._dry_equity

    def get_recent_m1_bars(self, count: int = 8000) -> pd.DataFrame:
        if self._sim_df is not None:
            end_i = min(self._sim_ptr + 1, len(self._sim_df))
            start_i = max(0, end_i - count)
            return self._sim_df.iloc[start_i:end_i].copy()
        rates = self._mt5.copy_rates_from_pos(self.symbol, self._mt5.TIMEFRAME_M1, 1, count)
        if rates is None or len(rates) == 0:
            raise RuntimeError(f"copy_rates_from_pos failed: {self._mt5.last_error()}")
        df = pd.DataFrame(rates)
        df["timestamp"] = pd.to_datetime(df["time"], unit="s", utc=True)
        sinfo = self._mt5.symbol_info(self.symbol)
        point = float(sinfo.point) if sinfo is not None else 0.01
        if "spread" in df.columns:
            df["spread"] = df["spread"].astype(float) * point
        return clean_ohlcv_1m(df)

    def get_broker_positions(self) -> list[dict[str, Any]]:
        if self._sim_df is not None or self.dry_run:
            return list(self._dry_positions)
        raw_pos = self._mt5.positions_get(symbol=self.symbol)
        if raw_pos is None:
            return []
        return [
            {
                "ticket": int(p.ticket),
                "direction": 1 if p.type == self._mt5.POSITION_TYPE_BUY else -1,
                "lots": float(p.volume),
                "price_open": float(p.price_open),
                "sl": float(p.sl),
                "tp": float(p.tp),
                "profit": float(p.profit),
                "magic": int(p.magic),
            }
            for p in raw_pos
            if int(p.magic) == self.magic
        ]

    def submit_market_order(
        self,
        direction: int,
        lots: float,
        sl: float,
        tp: Optional[float],
        comment: str,
        idempotency_key: str,
        max_retries: int = 3,
    ) -> dict[str, Any]:
        tick = self.get_tick()
        if tick is None:
            return {"ok": False, "error": "NO_TICK"}
        exec_price = tick["ask"] if direction == 1 else tick["bid"]

        if self.dry_run or self._sim_df is not None:
            self._dry_ticket_seq += 1
            pos = {
                "ticket": self._dry_ticket_seq,
                "direction": direction,
                "lots": lots,
                "price_open": exec_price,
                "sl": sl,
                "tp": 0.0 if tp is None else tp,
                "profit": 0.0,
                "magic": self.magic,
                "idempotency_key": idempotency_key,
            }
            self._dry_positions.append(pos)
            return {"ok": True, "ticket": pos["ticket"], "fill_price": exec_price, "dry_run": True}

        mt5 = self._mt5
        order_type = mt5.ORDER_TYPE_BUY if direction == 1 else mt5.ORDER_TYPE_SELL
        for attempt in range(1, max_retries + 1):
            t = mt5.symbol_info_tick(self.symbol)
            px = float(t.ask) if direction == 1 else float(t.bid)
            req = {
                "action": mt5.TRADE_ACTION_DEAL,
                "symbol": self.symbol,
                "volume": float(lots),
                "type": order_type,
                "price": px,
                "sl": round(float(sl), 2),
                "tp": 0.0 if tp is None else round(float(tp), 2),
                "deviation": 25,
                "magic": self.magic,
                "comment": comment[:31],
                "type_time": mt5.ORDER_TIME_GTC,
                "type_filling": mt5.ORDER_FILLING_IOC,
            }
            res = mt5.order_send(req)
            if res is not None and res.retcode in (mt5.TRADE_RETCODE_DONE, mt5.TRADE_RETCODE_DONE_PARTIAL):
                return {
                    "ok": True,
                    "ticket": int(res.order),
                    "fill_price": float(res.price),
                    "retcode": int(res.retcode),
                    "dry_run": False,
                }
            self.logger.emit(
                "WARNING",
                "order_send_retry",
                attempt=attempt,
                retcode=None if res is None else int(res.retcode),
                comment=None if res is None else str(res.comment),
            )
            time.sleep(0.5 * attempt)
        return {"ok": False, "error": "MAX_RETRIES_EXCEEDED"}

    def modify_sl(self, ticket: int, new_sl: float, tp: Optional[float]) -> bool:
        if self.dry_run or self._sim_df is not None:
            for p in self._dry_positions:
                if p["ticket"] == ticket:
                    p["sl"] = round(new_sl, 2)
                    return True
            return False
        mt5 = self._mt5
        req = {
            "action": mt5.TRADE_ACTION_SLTP,
            "symbol": self.symbol,
            "position": int(ticket),
            "sl": round(float(new_sl), 2),
            "tp": 0.0 if tp is None else round(float(tp), 2),
        }
        res = mt5.order_send(req)
        return res is not None and res.retcode == mt5.TRADE_RETCODE_DONE

    def close_position(self, ticket: int, direction: int, lots: float, reason: str) -> dict[str, Any]:
        tick = self.get_tick()
        close_px = tick["bid"] if direction == 1 else tick["ask"] if tick else 0.0

        if self.dry_run or self._sim_df is not None:
            for p in list(self._dry_positions):
                if p["ticket"] == ticket:
                    if lots >= p["lots"] - 1e-6:
                        self._dry_positions.remove(p)
                    else:
                        p["lots"] = round(p["lots"] - lots, 2)
                    return {"ok": True, "fill_price": close_px, "reason": reason, "dry_run": True}
            return {"ok": False, "error": "TICKET_NOT_FOUND"}

        mt5 = self._mt5
        close_type = mt5.ORDER_TYPE_SELL if direction == 1 else mt5.ORDER_TYPE_BUY
        req = {
            "action": mt5.TRADE_ACTION_DEAL,
            "symbol": self.symbol,
            "position": int(ticket),
            "volume": float(lots),
            "type": close_type,
            "price": close_px,
            "deviation": 35,
            "magic": self.magic,
            "comment": f"CLS_{reason}"[:31],
            "type_time": mt5.ORDER_TIME_GTC,
            "type_filling": mt5.ORDER_FILLING_IOC,
        }
        res = mt5.order_send(req)
        if res is not None and res.retcode == mt5.TRADE_RETCODE_DONE:
            return {"ok": True, "fill_price": float(res.price), "reason": reason, "dry_run": False}
        return {"ok": False, "error": f"CLOSE_FAILED_{None if res is None else res.retcode}"}

    def shutdown(self) -> None:
        if self._mt5 is not None:
            self._mt5.shutdown()


class MRDGSLiveBot:
    """1s tick-polling & 1m bar-close execution daemon with >3s reconciliation safety guard."""

    def __init__(self, config_path: Path, news_path: Path, simulate_mode: bool = False) -> None:
        load_dotenv(PROJECT_ROOT / ".env")
        self.cfg = load_config(config_path)
        self.news_guard = NewsGuard.from_json(
            news_path,
            before_minutes=int(self.cfg["risk"]["news_before_minutes"]),
            after_minutes=int(self.cfg["risk"]["news_after_minutes"]),
        )
        self.dry_run = os.getenv("DRY_RUN", "true").strip().lower() != "false"
        self.symbol = os.getenv("MT5_SYMBOL", self.cfg["instrument"]["symbol"]).strip()
        self.magic = int(os.getenv("MT5_MAGIC_NUMBER", "20261223"))
        self.simulate_mode = simulate_mode

        self.logger = StructuredLogger(PROJECT_ROOT / "logs")
        self.notifier = WebhookNotifier(self.logger)
        self.idempotency = IdempotencyStore(PROJECT_ROOT / "logs" / "idempotency_state.json")
        self.broker = BrokerAdapter(self.symbol, self.magic, self.dry_run, self.logger)
        self.strategy = MRDGSStrategy(self.cfg)
        self.risk_mgr = RiskManager(self.cfg)

        self.local_pos: Optional[TrackedLivePosition] = None
        self._last_processed_bar_ts: Optional[pd.Timestamp] = None
        self._reconcile_mismatch_since: Optional[float] = None
        self._safety_halted: bool = False
        self._running: bool = True

    def _reconcile_positions(self) -> None:
        """Compare local tracked position vs broker open positions. Trigger safety alert if diverged > 3s."""
        broker_pos = self.broker.get_broker_positions()
        local_count = 0 if self.local_pos is None else 1
        broker_count = len(broker_pos)

        mismatch = False
        if local_count != broker_count:
            mismatch = True
        elif local_count == 1 and self.local_pos is not None:
            bp = broker_pos[0]
            if bp["ticket"] != self.local_pos.ticket or abs(bp["lots"] - self.local_pos.lots_remaining) > 0.005:
                mismatch = True

        if mismatch:
            now_mono = time.monotonic()
            if self._reconcile_mismatch_since is None:
                self._reconcile_mismatch_since = now_mono
            elapsed = now_mono - self._reconcile_mismatch_since
            if elapsed > 3.0:
                self._safety_halted = True
                msg = f"Local/Broker mismatch persisted {elapsed:.1f}s (local={local_count}, broker={broker_count})"
                self.logger.emit("CRITICAL", "position_reconciliation_mismatch", elapsed_s=round(elapsed, 2), local_count=local_count, broker_count=broker_count)
                self.notifier.send("CRITICAL Position Reconciliation Mismatch", msg, severity="CRITICAL")
                # Resync local view cleanly if broker closed position via hard server-side SL/TP
                if broker_count == 0 and self.local_pos is not None:
                    self.local_pos = None
                    self._reconcile_mismatch_since = None
                    self._safety_halted = False
                    self.logger.emit("INFO", "position_resynced_flat", detail="Broker closed via server-side SL/TP; local cleared.")
        else:
            self._reconcile_mismatch_since = None

    def _process_closed_bar(self, feats: pd.DataFrame, tick: dict[str, Any]) -> None:
        row = feats.iloc[-1]
        ts_utc: pd.Timestamp = row.name
        bar_idx = len(feats) - 1
        equity = self.broker.get_account_equity()
        c_size = float(self.cfg["instrument"]["contract_size"])
        comm_side = 0.5 * float(self.cfg["backtest"]["commission_per_lot_roundtrip"])

        # 1. Manage existing open position (Kill-switch, partial TP, Chandelier trail, time stop)
        if self.local_pos is not None:
            p = self.local_pos
            mark_px = tick["bid"] if p.direction == 1 else tick["ask"]
            unrl = p.direction * (mark_px - p.entry_price) * p.lots_remaining * c_size - comm_side * p.lots_remaining

            must_flat, flat_reason = self.risk_mgr.check_force_close(
                ts_utc=ts_utc,
                equity=equity,
                unrealized_pnl=unrl,
                is_news_blackout=bool(row["is_news_blackout"]),
                is_rollover_force_flat=bool(row["is_rollover_force_flat"]),
                has_open_position=True,
            )
            if must_flat:
                res = self.broker.close_position(p.ticket, p.direction, p.lots_remaining, flat_reason)
                self.logger.emit("WARNING", "killswitch_force_close", reason=flat_reason, ticket=p.ticket, result=res)
                self.notifier.send(f"Kill-Switch Force Close: {flat_reason}", f"Ticket={p.ticket} Lots={p.lots_remaining}", severity="WARNING")
                if res.get("ok"):
                    self.risk_mgr.on_trade_closed(ts_utc, unrl, p.partial_realized_pnl + unrl, equity + unrl)
                    self.local_pos = None
                return

            # Time stops & Engine A partial/trailing management
            held_min = (ts_utc - p.entry_time_utc).total_seconds() / 60.0
            if p.engine == "EngineA":
                if (not p.partial_done) and p.partial_tp_price is not None:
                    hit_ptp = (p.direction == 1 and mark_px >= p.partial_tp_price) or (p.direction == -1 and mark_px <= p.partial_tp_price)
                    if hit_ptp:
                        p_lots = round(math.floor((p.lots_remaining * float(self.cfg["engine_a"]["partial_close_frac"])) / 0.01 + 1e-12) * 0.01, 2)
                        if p_lots >= 0.01 and (p.lots_remaining - p_lots) >= 0.01:
                            res_p = self.broker.close_position(p.ticket, p.direction, p_lots, "PARTIAL_1.5R")
                            if res_p.get("ok"):
                                p.lots_remaining = round(p.lots_remaining - p_lots, 2)
                                p.partial_done = True
                                be_sl = p.entry_price * (1.0 + p.direction * (float(self.cfg["engine_a"]["breakeven_offset_bps"]) / 10000.0))
                                p.sl_price = max(p.sl_price, be_sl) if p.direction == 1 else min(p.sl_price, be_sl)
                                self.broker.modify_sl(p.ticket, p.sl_price, p.tp_price)
                                self.logger.emit("INFO", "partial_tp_executed", ticket=p.ticket, closed_lots=p_lots, new_sl=p.sl_price)

                if held_min >= float(self.cfg["engine_a"]["time_stop_minutes"]):
                    curr_r = (p.partial_realized_pnl + unrl) / max(p.risk_dollars, 1e-6)
                    if curr_r < float(self.cfg["engine_a"]["time_stop_min_r"]):
                        res_ts = self.broker.close_position(p.ticket, p.direction, p.lots_remaining, "TIME_STOP_A")
                        if res_ts.get("ok"):
                            self.logger.emit("INFO", "time_stop_close", engine="EngineA", ticket=p.ticket, held_min=round(held_min, 1))
                            self.risk_mgr.on_trade_closed(ts_utc, unrl, p.partial_realized_pnl + unrl, equity + unrl)
                            self.local_pos = None
                            return

                # Update Chandelier Trailing SL
                if p.direction == 1:
                    p.best_favorable_price = max(p.best_favorable_price, float(row["high"]))
                    if p.partial_done and np.isfinite(row["atr_1m"]):
                        cand = p.best_favorable_price - float(self.cfg["engine_a"]["chandelier_atr1m_mult"]) * float(row["atr_1m"])
                        if cand > p.sl_price + 0.05:
                            if self.broker.modify_sl(p.ticket, cand, p.tp_price):
                                p.sl_price = cand
                else:
                    p.best_favorable_price = min(p.best_favorable_price, float(row["low"]))
                    if p.partial_done and np.isfinite(row["atr_1m"]):
                        cand = p.best_favorable_price + float(self.cfg["engine_a"]["chandelier_atr1m_mult"]) * float(row["atr_1m"])
                        if cand < p.sl_price - 0.05:
                            if self.broker.modify_sl(p.ticket, cand, p.tp_price):
                                p.sl_price = cand

            elif p.engine == "EngineB" and held_min >= float(self.cfg["engine_b"]["time_stop_minutes"]) and p.tp_price is not None:
                prog = (p.direction * (mark_px - p.entry_price)) / max(abs(p.tp_price - p.entry_price), 1e-9)
                if prog < float(self.cfg["engine_b"]["time_stop_min_progress"]):
                    res_ts = self.broker.close_position(p.ticket, p.direction, p.lots_remaining, "TIME_STOP_B")
                    if res_ts.get("ok"):
                        self.logger.emit("INFO", "time_stop_close", engine="EngineB", ticket=p.ticket, progress=round(prog, 3))
                        self.risk_mgr.on_trade_closed(ts_utc, unrl, unrl, equity + unrl)
                        self.local_pos = None
                        return

        # 2. Evaluate new signal only if flat and not safety-halted
        if self._safety_halted:
            return

        live_spread = max(float(tick["spread"]), 0.01)
        mid_live = 0.5 * (float(tick["bid"]) + float(tick["ask"]))
        live_spread_bps = (live_spread / max(mid_live, 1e-6)) * 10000.0

        sig = self.strategy.evaluate_bar(
            bar_idx=bar_idx,
            ts_utc=ts_utc,
            high=float(row["high"]),
            low=float(row["low"]),
            close=float(row["close"]),
            atr_1m=float(row["atr_1m"]),
            atr_15m=float(row["atr_15m"]),
            vol_ratio=float(row["vol_ratio"]),
            trend_bias=int(row["trend_bias"]),
            vwap_intraday=float(row["vwap_intraday"]),
            vwap_std=float(row["vwap_std"]),
            vwap_bar_count=int(row["vwap_bar_count"]),
            vwap_upper_20=float(row["vwap_upper_20"]),
            vwap_lower_20=float(row["vwap_lower_20"]),
            vwap_upper_22=float(row["vwap_upper_22"]),
            vwap_lower_22=float(row["vwap_lower_22"]),
            ofi_zscore=float(row["ofi_zscore"]),
            spread_usd=live_spread,
            is_low_liquidity=bool(row["is_low_liquidity"]),
            is_london_orb_window=bool(row["is_london_orb_window"]),
            is_ny_orb_window=bool(row["is_ny_orb_window"]),
            is_mr_window=bool(row["is_mr_window"]),
            or_high=float(row["or_high"]),
            or_low=float(row["or_low"]),
            or_valid=bool(row["or_valid"]),
            or_session_id=str(row["or_session_id"]),
            prev_high_120=float(row["prev_high_120"]),
            prev_low_120=float(row["prev_low_120"]),
            dxy_zscore=float(row["dxy_zscore"]),
            us10y_zscore=float(row["us10y_zscore"]),
            has_open_position=(self.local_pos is not None),
        )
        if sig is None:
            return

        idem_key = self.idempotency.build_key(self.symbol, sig.engine, sig.direction, ts_utc)
        if self.idempotency.seen(idem_key):
            self.logger.emit("WARNING", "duplicate_signal_blocked_idempotency", idempotency_key=idem_key)
            return

        dec = self.risk_mgr.approve_entry(
            ts_utc=ts_utc,
            equity=equity,
            open_positions_count=0 if self.local_pos is None else 1,
            sl_distance_usd=sig.sl_distance_usd,
            risk_mult_bias=sig.risk_mult_bias,
            risk_mult_liq=sig.risk_mult_liq,
            spread_bps=live_spread_bps,
            spread_median_60m=float(row["spread_median_60m"]),
            vol_ratio=float(row["vol_ratio"]),
            is_news_blackout=bool(row["is_news_blackout"]),
            is_rollover_blackout=bool(row["is_rollover_blackout"]),
        )
        if not dec.approved:
            self.logger.emit("INFO", "signal_rejected_by_risk_manager", engine=sig.engine, reason=dec.reason, spread_bps=round(live_spread_bps, 3))
            return

        res = self.broker.submit_market_order(
            direction=sig.direction,
            lots=dec.lots,
            sl=sig.sl_price,
            tp=sig.tp_price,
            comment=f"MRDGS_{sig.engine}",
            idempotency_key=idem_key,
        )
        if res.get("ok"):
            fill_px = float(res["fill_price"])
            slippage_dev = round(sig.direction * (fill_px - sig.entry_ref_price), 4)
            self.idempotency.record(idem_key, {"ticket": res["ticket"], "engine": sig.engine, "fill_price": fill_px})
            self.risk_mgr.on_trade_opened(ts_utc, equity, entry_commission_usd=comm_side * dec.lots)
            self.strategy.confirm_entry(sig)
            self.local_pos = TrackedLivePosition(
                ticket=int(res["ticket"]),
                engine=sig.engine,
                direction=sig.direction,
                entry_time_utc=ts_utc,
                signal_price=sig.entry_ref_price,
                entry_price=fill_px,
                initial_lots=dec.lots,
                lots_remaining=dec.lots,
                sl_price=sig.sl_price,
                tp_price=sig.tp_price,
                partial_tp_price=sig.partial_tp_price,
                risk_dollars=sig.sl_distance_usd * dec.lots * c_size,
                best_favorable_price=fill_px,
            )
            self.logger.emit(
                "INFO",
                "order_filled",
                dry_run=self.dry_run,
                ticket=res["ticket"],
                engine=sig.engine,
                direction="LONG" if sig.direction == 1 else "SHORT",
                lots=dec.lots,
                signal_price=sig.entry_ref_price,
                fill_price=fill_px,
                slippage_usd=slippage_dev,
                sl=sig.sl_price,
                tp=sig.tp_price,
                idempotency_key=idem_key,
            )
            self.notifier.send(
                f"{'DRY-RUN ' if self.dry_run else ''}Fill: {sig.engine} {'LONG' if sig.direction == 1 else 'SHORT'}",
                f"Lots={dec.lots} | Signal={sig.entry_ref_price:.2f} | Fill={fill_px:.2f} | Slip={slippage_dev:+.3f} | SL={sig.sl_price:.2f}",
                severity="INFO",
            )
        else:
            self.logger.emit("ERROR", "order_submission_failed", engine=sig.engine, error=res.get("error"))
            self.notifier.send("Order Submission Failed", f"Engine={sig.engine} Error={res.get('error')}", severity="ERROR")

    def run_forever(self, simulate_steps: Optional[int] = None) -> None:
        if not self.broker.connect(simulate_mode=self.simulate_mode):
            raise SystemExit(1)

        if self.simulate_mode:
            synth = generate_synthetic_xauusd(
                start_utc="2026-12-01 00:00:00",
                end_utc="2026-12-16 18:00:00",
                seed=77,
                news_json_path=PROJECT_ROOT / "config" / "news_blackout.json",
            )
            start_ptr = max(8500, len(synth) - (simulate_steps or 60) - 1)
            self.broker.attach_simulation_bars(synth, start_ptr)

        def _stop_handler(signum: int, _frame: Any) -> None:
            self.logger.emit("INFO", "daemon_shutdown_signal", signum=signum)
            self._running = False

        signal.signal(signal.SIGINT, _stop_handler)
        signal.signal(signal.SIGTERM, _stop_handler)

        steps_done = 0
        self.logger.emit("INFO", "daemon_started", symbol=self.symbol, dry_run=self.dry_run, simulate_mode=self.simulate_mode)

        try:
            while self._running:
                if not self.broker.ensure_connected(simulate_mode=self.simulate_mode):
                    time.sleep(5.0)
                    continue

                tick = self.broker.get_tick()
                if tick is not None:
                    self._reconcile_positions()
                    bars = self.broker.get_recent_m1_bars(count=8000)
                    latest_ts = bars.index[-1]
                    if self._last_processed_bar_ts is None or latest_ts > self._last_processed_bar_ts:
                        feats = compute_features(bars, self.cfg, news_guard=self.news_guard)
                        self._process_closed_bar(feats, tick)
                        self._last_processed_bar_ts = latest_ts

                if self.simulate_mode:
                    steps_done += 1
                    self.broker._sim_ptr += 1
                    if simulate_steps is not None and steps_done >= simulate_steps:
                        self.logger.emit("INFO", "simulate_dry_run_completed", steps=steps_done)
                        break
                else:
                    time.sleep(1.0)
        finally:
            self.broker.shutdown()
            self.logger.emit("INFO", "daemon_stopped")


def main() -> int:
    parser = argparse.ArgumentParser(description="MR-DGS v1.0 MT5 Live/Demo Execution Daemon")
    parser.add_argument("--config", type=str, default=str(PROJECT_ROOT / "config" / "strategy_config.yaml"))
    parser.add_argument("--news", type=str, default=str(PROJECT_ROOT / "config" / "news_blackout.json"))
    parser.add_argument("--simulate-steps", type=int, default=None, help="Run N simulated 1m steps locally in DRY_RUN sandbox")
    args = parser.parse_args()

    bot = MRDGSLiveBot(
        config_path=Path(args.config),
        news_path=Path(args.news),
        simulate_mode=(args.simulate_steps is not None),
    )
    bot.run_forever(simulate_steps=args.simulate_steps)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
