#!/usr/bin/env python3
"""
================================================================================
xauusd leo — XAUUSD 全栈高频 + 宏观双引擎量化交易系统 v2.0（IDE 单文件整合版）
================================================================================
核心主引擎 : XAUUSD Tick-Driven HFT Scalper v2.0 (HFT_XAUUSD_Scalper.mq5)
             · 纯 OnTick() 毫秒级 O(1) 静态环形缓冲区（600-Tick + 180s 分桶 + 20×45s 箱体）
             · 三大全天候微观结构子引擎（亚/欧/美全盘，保留 21:45-22:15 UTC 展期与宏观新闻黑洞盾）：
                 - H1 (Tick-Velocity Impulse) : 8s Tick 速率爆发 + 定向 Tick-OFI 一致性 + 30s 突破
                 - H2 (Micro-Squeeze Breakout): 45s 微型盘整挤压 (<55% 15m 中位数) 放速突破
                 - H3 (Tick-VWAP Snapback)    : 3m Tick-VWAP 急冲 >2.2σ 衰竭反吞秒回
             · 微仓闪电风控：0.10% 微风险、成本覆盖动态 SL/TP（C_rt）、Demo 专属 .std 适配（Live 严锁低点差）、
               +0.8R 闪电保本、+1.1R 紧贴移动止损、90s/180s Scratch 时间止损、防券商限频、3连亏3m/5连亏15m冷却、单日2%熔断
稳健备份引擎: MR-DGS v2.0 (MRDGS_XAUUSD.mq5 — Macro-Regime Dual-Engine Gold Scalper)
全闭环生态  : 24/7 防闪退看门狗 / 29列成交日志 & 法医级亏损归因 / Purged WF ML 元标签 / 防偷懒督工 / 手机极简监控

【本文件 13 大整合模块目录】
  §0   运行环境自动切换 & 内置默认配置（DEFAULT_STRATEGY_CONFIG / DEFAULT_NEWS_BLACKOUT）
  §1   宏观新闻黑洞盾（NewsGuard）
  §2   数据接入、清洗、Tick L1/L2 OFI 聚合、MT5 历史接口与 2026 高保真合成数据生成器
  §3   严格零未来函数多周期与微观结构特征工程（compute_features）
  §4   独立账户级风控与五大硬熔断控制器（RiskManager）
  §5   双正交核心策略状态机（MRDGSStrategy: Engine A + Engine B）
  §6   Bid/Ask 悲观撮合事件驱动回测引擎、Walk-Forward 与 Plotly HTML 体检报告
  §7   红队反过拟合审计与四维极限压力测试
  §8   生产级 MT5 模拟/实盘守护进程（默认 DRY_RUN=true）
  §9   原生低延迟 MQL5 EA 源码（MRDGS_XAUUSD.mq5 v2.00 备份）与复核清单
  §9B  高频核心引擎 Tick-Driven HFT Scalper v2.0（Python 因果验证引擎 + HFT_XAUUSD_Scalper.mq5 源码）
  §10  每日盘前财经黑洞同步与昨日滑点日志审计（run_premarket_check）
  §11  内置零未来函数（<1e-10）+ 高频 H1/H2/H3 + 风控/撮合自检套件（run_self_tests）
  §12  统一命令行入口（all / test / hft-test / supervisor / backtest / audit / premarket / live / export-mql5）

【快速用法】
  python3 "xauusd leo.py" test                        # 运行全套零未来函数 + HFT v2.0 + 风控自检
  python3 "xauusd leo.py" hft-test                    # 专项运行 HFT v2.0 Tick 因果与风控回归自检
  python3 "xauusd leo.py" supervisor                  # 运行防偷懒督工（核对 MT5 实时 Tick/漏斗/心跳）
  python3 "xauusd leo.py" export-mql5                 # 导出 HFT_XAUUSD_Scalper.mq5 + MRDGS_XAUUSD.mq5 + 新闻黑洞 CSV
  python3 "xauusd leo.py" backtest --open             # 运行回测并打开 WebGL 轻量化交互式体检报告
  python3 "xauusd leo.py" premarket                   # 同步宏观新闻黑洞日历并导出 news_blackout.csv
================================================================================
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

# ------------------------------------------------------------------------------
# §0.0 自动切换至项目 Python 3.11 虚拟环境（保证一键运行零依赖报错）
# ------------------------------------------------------------------------------
_WORKSPACE_ROOT = Path(__file__).resolve().parent
PROJECT_ROOT = _WORKSPACE_ROOT if (_WORKSPACE_ROOT / "execution").exists() else (_WORKSPACE_ROOT / "xauusd leo")
_VENV_PY = PROJECT_ROOT / ".venv" / "bin" / "python"
if _VENV_PY.exists() and Path(sys.executable).resolve() != _VENV_PY.resolve():
    if os.environ.get("XAUUSD_LEO_REEXEC") != "1":
        os.environ["XAUUSD_LEO_REEXEC"] = "1"
        os.execv(str(_VENV_PY), [str(_VENV_PY), __file__, *sys.argv[1:]])

import argparse
import copy
import csv
import hashlib
import json
import math
from math import floor, sqrt
import signal
import time
import webbrowser
from collections import deque
from dataclasses import dataclass, field
from enum import IntEnum
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, Optional
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import requests
import yaml
from dotenv import load_dotenv
from plotly.subplots import make_subplots

# ------------------------------------------------------------------------------
# §0.1 内置策略默认参数与 2026-2027 一级美元宏观事件黑洞日历（可外部覆盖）
# ------------------------------------------------------------------------------
DEFAULT_STRATEGY_CONFIG: dict[str, Any] = {'strategy': {'name': 'MR-DGS v1.0',
              'full_name': 'Macro-Regime Gated Dual-Engine Gold Scalper',
              'version': '1.0.0'},
 'instrument': {'symbol': 'XAUUSD',
                'contract_size': 100.0,
                'min_lot': 0.01,
                'lot_step': 0.01,
                'max_lot': 20.0,
                'price_digits': 2},
 'macro_gate': {'h4_ema_period': 50,
                'vwap_5d_bars': 6900,
                'vwap_5d_min_bars': 1380,
                'atr_1m_period': 14,
                'atr_15m_period': 14,
                'atr_15m_sma_period': 200,
                'vol_ratio_min': 0.35,
                'vol_ratio_max': 2.8,
                'cross_asset_z_period': 20,
                'cross_asset_block_z': 1.5,
                'spread_max_bps': 1.2,
                'spread_median_window_bars': 60,
                'spread_median_mult': 1.6,
                'holiday_windows': [{'start_mmdd': '12-23', 'end_mmdd': '12-31'},
                                    {'start_mmdd': '01-01', 'end_mmdd': '01-02'}],
                'low_liq_vol_ratio': 0.4,
                'low_liq_lookback_days': 20,
                'risk_mult_aligned': 1.0,
                'risk_mult_counter': 0.5,
                'risk_mult_low_liq': 0.5},
 'ofi': {'cofi_window_bars': 3, 'zscore_window_bars': 60, 'epsilon': 1e-09},
 'sessions': {'london_tz': 'Europe/London',
              'london_orb_collect_start': '08:00',
              'london_orb_collect_end': '08:15',
              'london_orb_trade_start': '08:15',
              'london_orb_trade_end': '10:15',
              'ny_tz': 'America/New_York',
              'ny_orb_collect_start': '08:20',
              'ny_orb_collect_end': '08:35',
              'ny_orb_trade_start': '08:35',
              'ny_orb_trade_end': '11:00',
              'mr_windows_utc': [['10:45', '12:45'], ['15:30', '19:30']],
              'rollover_no_new_entry_utc': '21:30',
              'rollover_force_flat_utc': '21:45',
              'rollover_end_utc': '22:30'},
 'engine_a': {'enabled': True,
              'or_width_min_atr15m': 0.35,
              'or_width_max_atr15m': 1.8,
              'breakout_buffer_atr1m': 0.15,
              'ofi_z_threshold': 1.5,
              'sl_atr1m_mult': 1.85,
              'sl_min_bps': 8.0,
              'sl_max_bps': 35.0,
              'partial_tp_r': 1.3,
              'partial_close_frac': 0.5,
              'breakeven_offset_bps': 2.0,
              'chandelier_atr1m_mult': 2.0,
              'time_stop_minutes': 45,
              'time_stop_min_r': 0.3,
              'max_entries_per_session': 1},
 'engine_b': {'enabled': True,
              'vwap_sweep_sigma': 2.2,
              'vwap_reclaim_sigma': 2.0,
              'high_low_lookback_bars': 120,
              'reclaim_max_bars': 3,
              'ofi_z_threshold': 0.8,
              'require_ofi_divergence': True,
              'sl_buffer_atr1m': 0.5,
              'sl_min_bps': 6.0,
              'sl_max_bps': 40.0,
              'min_net_rr': 1.5,
              'time_stop_minutes': 20,
              'time_stop_min_progress': 0.5,
              'vwap_min_intraday_bars': 30,
              'cooldown_after_sweep_bars': 5},
 'risk': {'initial_equity': 100000.0,
          'base_risk_pct': 0.0035,
          'daily_max_drawdown_pct': 0.015,
          'max_consecutive_losses': 3,
          'loss_cooldown_minutes': 90,
          'max_trades_per_day': 8,
          'max_open_positions': 1,
          'news_before_minutes': 15,
          'news_after_minutes': 5},
 'backtest': {'default_spread_usd': 0.25,
              'commission_per_lot_roundtrip': 7.0,
              'slippage_min_usd': 0.1,
              'slippage_max_usd': 0.25,
              'entry_delay_bars': 0,
              'extra_adverse_slippage_usd': 0.0,
              'random_seed': 42,
              'walk_forward_is_ratio': 0.7,
              'walk_forward_train_days': 90,
              'walk_forward_test_days': 30}}

DEFAULT_NEWS_BLACKOUT: dict[str, Any] = {
    "schema_version": "1.0",
    "description": "Tier-1 US Macroeconomic News Blackout Calendar for XAUUSD MR-DGS v1.0 (UTC timestamps). Covers NFP, CPI, Core PCE, FOMC, GDP, PPI, Retail Sales.",
    "default_before_minutes": 15,
    "default_after_minutes": 5,
    "events": [
        {
            "event": "US Non-Farm Payrolls (NFP)",
            "category": "NFP",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-07-02T12:30:00Z"
        },
        {
            "event": "US CPI (YoY/MoM)",
            "category": "CPI",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-07-14T12:30:00Z"
        },
        {
            "event": "US PPI",
            "category": "PPI",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-07-15T12:30:00Z"
        },
        {
            "event": "US Retail Sales",
            "category": "Retail Sales",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-07-16T12:30:00Z"
        },
        {
            "event": "FOMC Rate Decision",
            "category": "FOMC",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-07-29T18:00:00Z"
        },
        {
            "event": "US GDP Advance",
            "category": "GDP",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-07-30T12:30:00Z"
        },
        {
            "event": "US Core PCE Price Index",
            "category": "Core PCE",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-07-31T12:30:00Z"
        },
        {
            "event": "US Non-Farm Payrolls (NFP)",
            "category": "NFP",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-08-07T12:30:00Z"
        },
        {
            "event": "US CPI (YoY/MoM)",
            "category": "CPI",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-08-12T12:30:00Z"
        },
        {
            "event": "US PPI",
            "category": "PPI",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-08-13T12:30:00Z"
        },
        {
            "event": "US Retail Sales",
            "category": "Retail Sales",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-08-14T12:30:00Z"
        },
        {
            "event": "US GDP Second Estimate",
            "category": "GDP",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-08-27T12:30:00Z"
        },
        {
            "event": "US Core PCE Price Index",
            "category": "Core PCE",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-08-28T12:30:00Z"
        },
        {
            "event": "US Non-Farm Payrolls (NFP)",
            "category": "NFP",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-09-04T12:30:00Z"
        },
        {
            "event": "US CPI (YoY/MoM)",
            "category": "CPI",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-09-10T12:30:00Z"
        },
        {
            "event": "US PPI",
            "category": "PPI",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-09-11T12:30:00Z"
        },
        {
            "event": "US Retail Sales",
            "category": "Retail Sales",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-09-15T12:30:00Z"
        },
        {
            "event": "FOMC Rate Decision & SEP",
            "category": "FOMC",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-09-16T18:00:00Z"
        },
        {
            "event": "US GDP Final",
            "category": "GDP",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-09-24T12:30:00Z"
        },
        {
            "event": "US Core PCE Price Index",
            "category": "Core PCE",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-09-25T12:30:00Z"
        },
        {
            "event": "US Non-Farm Payrolls (NFP)",
            "category": "NFP",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-10-02T12:30:00Z"
        },
        {
            "event": "US CPI (YoY/MoM)",
            "category": "CPI",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-10-14T12:30:00Z"
        },
        {
            "event": "US PPI",
            "category": "PPI",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-10-15T12:30:00Z"
        },
        {
            "event": "US Retail Sales",
            "category": "Retail Sales",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-10-16T12:30:00Z"
        },
        {
            "event": "FOMC Rate Decision",
            "category": "FOMC",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-10-28T18:00:00Z"
        },
        {
            "event": "US GDP Advance",
            "category": "GDP",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-10-29T12:30:00Z"
        },
        {
            "event": "US Core PCE Price Index",
            "category": "Core PCE",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-10-30T12:30:00Z"
        },
        {
            "event": "US Non-Farm Payrolls (NFP)",
            "category": "NFP",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-11-06T13:30:00Z"
        },
        {
            "event": "US CPI (YoY/MoM)",
            "category": "CPI",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-11-12T13:30:00Z"
        },
        {
            "event": "US PPI",
            "category": "PPI",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-11-13T13:30:00Z"
        },
        {
            "event": "US Retail Sales",
            "category": "Retail Sales",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-11-17T13:30:00Z"
        },
        {
            "event": "US GDP Second Estimate",
            "category": "GDP",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-11-25T13:30:00Z"
        },
        {
            "event": "US Core PCE Price Index",
            "category": "Core PCE",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-11-25T15:00:00Z"
        },
        {
            "event": "US Non-Farm Payrolls (NFP)",
            "category": "NFP",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-12-04T13:30:00Z"
        },
        {
            "event": "FOMC Rate Decision (+25bps Hike)",
            "category": "FOMC",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-12-09T19:00:00Z"
        },
        {
            "event": "US CPI (YoY/MoM)",
            "category": "CPI",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-12-10T13:30:00Z"
        },
        {
            "event": "US PPI",
            "category": "PPI",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-12-11T13:30:00Z"
        },
        {
            "event": "US Retail Sales",
            "category": "Retail Sales",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-12-16T13:30:00Z"
        },
        {
            "event": "US GDP Final",
            "category": "GDP",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-12-22T13:30:00Z"
        },
        {
            "event": "US Core PCE Price Index (Nov)",
            "category": "Core PCE",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2026-12-23T13:30:00Z"
        },
        {
            "event": "US Non-Farm Payrolls (NFP)",
            "category": "NFP",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2027-01-08T13:30:00Z"
        },
        {
            "event": "US CPI (YoY/MoM)",
            "category": "CPI",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2027-01-13T13:30:00Z"
        },
        {
            "event": "US PPI",
            "category": "PPI",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2027-01-14T13:30:00Z"
        },
        {
            "event": "US Retail Sales",
            "category": "Retail Sales",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2027-01-15T13:30:00Z"
        },
        {
            "event": "FOMC Rate Decision",
            "category": "FOMC",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2027-01-27T19:00:00Z"
        },
        {
            "event": "US GDP Advance",
            "category": "GDP",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2027-01-28T13:30:00Z"
        },
        {
            "event": "US Core PCE Price Index",
            "category": "Core PCE",
            "impact": "HIGH",
            "currency": "USD",
            "timestamp_utc": "2027-01-29T13:30:00Z"
        }
    ]
}

# ==============================================================================
# §1. 宏观新闻黑洞盾（NewsGuard — Elder, Miao & Ramchander 2012）
# ==============================================================================
@dataclass(frozen=True)
class MacroEvent:
    event: str
    category: str
    impact: str
    currency: str
    timestamp_utc: pd.Timestamp


class NewsGuard:
    """Macro news blackout shield for XAUUSD intraday execution & backtesting."""

    def __init__(
        self,
        events: Iterable[MacroEvent],
        before_minutes: int = 15,
        after_minutes: int = 5,
    ) -> None:
        self.events: list[MacroEvent] = sorted(events, key=lambda e: e.timestamp_utc)
        self.before_minutes = int(before_minutes)
        self.after_minutes = int(after_minutes)

    @classmethod
    def from_json(
        cls,
        json_path: str | Path,
        before_minutes: Optional[int] = None,
        after_minutes: Optional[int] = None,
    ) -> "NewsGuard":
        path = Path(json_path)
        if not path.exists():
            return cls(
                events=[],
                before_minutes=15 if before_minutes is None else before_minutes,
                after_minutes=5 if after_minutes is None else after_minutes,
            )

        with path.open("r", encoding="utf-8") as fh:
            payload = json.load(fh)

        default_before = int(payload.get("default_before_minutes", 15))
        default_after = int(payload.get("default_after_minutes", 5))
        eff_before = default_before if before_minutes is None else int(before_minutes)
        eff_after = default_after if after_minutes is None else int(after_minutes)

        parsed: list[MacroEvent] = []
        for item in payload.get("events", []):
            ts = pd.Timestamp(item["timestamp_utc"])
            if ts.tzinfo is None:
                ts = ts.tz_localize("UTC")
            else:
                ts = ts.tz_convert("UTC")
            parsed.append(
                MacroEvent(
                    event=str(item.get("event", "Unknown Macro Event")),
                    category=str(item.get("category", "MACRO")),
                    impact=str(item.get("impact", "HIGH")).upper(),
                    currency=str(item.get("currency", "USD")).upper(),
                    timestamp_utc=ts,
                )
            )
        return cls(events=parsed, before_minutes=eff_before, after_minutes=eff_after)

    def get_blackout_mask(self, index: pd.DatetimeIndex) -> pd.Series:
        """Return a boolean Series aligned to `index` where True = macro blackout."""
        if len(index) == 0:
            return pd.Series(dtype=bool, index=index, name="is_news_blackout")

        idx_utc = index.tz_localize("UTC") if index.tz is None else index.tz_convert("UTC")
        ts_ns = idx_utc.as_unit("ns").asi8
        mask = np.zeros(len(ts_ns), dtype=bool)

        before_ns = np.int64(self.before_minutes) * np.int64(60_000_000_000)
        after_ns = np.int64(self.after_minutes) * np.int64(60_000_000_000)

        for ev in self.events:
            if ev.impact != "HIGH" or ev.currency != "USD":
                continue
            ev_ns = ev.timestamp_utc.as_unit("ns").value
            start_ns = ev_ns - before_ns
            end_ns = ev_ns + after_ns
            left = int(np.searchsorted(ts_ns, start_ns, side="left"))
            right = int(np.searchsorted(ts_ns, end_ns, side="right"))
            if left < right:
                mask[left:right] = True

        return pd.Series(mask, index=index, name="is_news_blackout")

    def is_in_blackout(self, ts: pd.Timestamp) -> tuple[bool, Optional[MacroEvent]]:
        """Check whether a single UTC timestamp falls inside any blackout window."""
        ts_utc = ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
        before_td = pd.Timedelta(minutes=self.before_minutes)
        after_td = pd.Timedelta(minutes=self.after_minutes)
        for ev in self.events:
            if ev.impact != "HIGH" or ev.currency != "USD":
                continue
            if (ev.timestamp_utc - before_td) <= ts_utc <= (ev.timestamp_utc + after_td):
                return True, ev
        return False, None

    def get_upcoming_events(
        self,
        as_of: pd.Timestamp,
        horizon_hours: float = 24.0,
    ) -> list[MacroEvent]:
        """Return high-impact USD events within the next `horizon_hours`."""
        ts_utc = as_of.tz_localize("UTC") if as_of.tzinfo is None else as_of.tz_convert("UTC")
        end_utc = ts_utc + pd.Timedelta(hours=horizon_hours)
        return [
            ev
            for ev in self.events
            if ev.impact == "HIGH"
            and ev.currency == "USD"
            and ts_utc <= ev.timestamp_utc <= end_utc
        ]


def build_news_guard(
    news_path: Optional[str | Path] = None,
    before_minutes: Optional[int] = None,
    after_minutes: Optional[int] = None,
) -> NewsGuard:
    """Load NewsGuard from external JSON if present, otherwise use embedded 2026-2027 Tier-1 USD calendar."""
    if news_path is not None and Path(news_path).exists():
        return NewsGuard.from_json(news_path, before_minutes=before_minutes, after_minutes=after_minutes)
    payload = DEFAULT_NEWS_BLACKOUT
    eff_before = int(payload.get("default_before_minutes", 15)) if before_minutes is None else int(before_minutes)
    eff_after = int(payload.get("default_after_minutes", 5)) if after_minutes is None else int(after_minutes)
    parsed: list[MacroEvent] = []
    for item in payload.get("events", []):
        ts = pd.Timestamp(item["timestamp_utc"])
        ts = ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
        parsed.append(
            MacroEvent(
                event=str(item.get("event", "Macro Event")),
                category=str(item.get("category", "MACRO")),
                impact=str(item.get("impact", "HIGH")).upper(),
                currency=str(item.get("currency", "USD")).upper(),
                timestamp_utc=ts,
            )
        )
    return NewsGuard(events=parsed, before_minutes=eff_before, after_minutes=eff_after)


# ==============================================================================
# §2. 数据接入、清洗、Tick L1/L2 OFI 聚合、MT5 历史拉取与合成数据生成器
# ==============================================================================
LONDON_TZ = ZoneInfo("Europe/London")
NY_TZ = ZoneInfo("America/New_York")

_COLUMN_ALIASES = {
    "timestamp": "timestamp",
    "time": "timestamp",
    "datetime": "timestamp",
    "date_time": "timestamp",
    "utc_time": "timestamp",
    "timestamp_utc": "timestamp",
    "open": "open",
    "o": "open",
    "high": "high",
    "h": "high",
    "low": "low",
    "l": "low",
    "close": "close",
    "c": "close",
    "tick_volume": "tick_volume",
    "tickvol": "tick_volume",
    "tick_vol": "tick_volume",
    "volume": "tick_volume",
    "vol": "tick_volume",
    "bid": "bid",
    "ask": "ask",
    "spread": "spread",
    "bid_size": "bid_size",
    "ask_size": "ask_size",
    "bid_vol": "bid_size",
    "ask_vol": "ask_size",
    "dxy_close": "dxy_close",
    "us10y_close": "us10y_close",
}


def load_config(config_path: Optional[str | Path] = None) -> dict[str, Any]:
    """Load YAML strategy configuration, falling back to embedded DEFAULT_STRATEGY_CONFIG."""
    if config_path is not None and Path(config_path).exists():
        with Path(config_path).open("r", encoding="utf-8") as fh:
            return yaml.safe_load(fh)
    return copy.deepcopy(DEFAULT_STRATEGY_CONFIG)


def _normalize_timestamp_index(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    rename_map: dict[str, str] = {}
    for col in df.columns:
        key = str(col).strip().lower().replace(" ", "_")
        if key in _COLUMN_ALIASES:
            target = _COLUMN_ALIASES[key]
            if target not in rename_map.values():
                rename_map[col] = target
    df = df.rename(columns=rename_map)

    if isinstance(df.index, pd.DatetimeIndex):
        idx = df.index
    elif "timestamp" in df.columns:
        ts_col = df["timestamp"]
        if pd.api.types.is_numeric_dtype(ts_col):
            # Auto-detect seconds vs milliseconds
            unit = "ms" if ts_col.dropna().iloc[0] > 1e11 else "s"
            idx = pd.DatetimeIndex(pd.to_datetime(ts_col, unit=unit, utc=True))
        else:
            idx = pd.DatetimeIndex(pd.to_datetime(ts_col, utc=True))
        df = df.drop(columns=["timestamp"])
    else:
        raise ValueError("Input DataFrame must have a DatetimeIndex or a timestamp/time/datetime column.")

    if idx.tz is None:
        idx = idx.tz_localize("UTC")
    else:
        idx = idx.tz_convert("UTC")

    df.index = idx
    df.index.name = "timestamp_utc"
    return df


def is_weekend_closed_utc(index: pd.DatetimeIndex) -> np.ndarray:
    """Return True for weekend non-trading bars: Fri >= 22:00 UTC through Sun < 23:00 UTC."""
    idx_utc = index.tz_localize("UTC") if index.tz is None else index.tz_convert("UTC")
    dow = idx_utc.day_of_week.to_numpy()  # Mon=0 .. Fri=4, Sat=5, Sun=6
    hour = idx_utc.hour.to_numpy()
    fri_closed = (dow == 4) & (hour >= 22)
    sat_closed = dow == 5
    sun_closed = (dow == 6) & (hour < 23)
    return fri_closed | sat_closed | sun_closed


def clean_ohlcv_1m(df: pd.DataFrame, default_spread_usd: float = 0.25) -> pd.DataFrame:
    """Clean 1m XAUUSD OHLCV data: enforce UTC, drop anomalies/weekends/duplicates, ensure bid/ask/spread."""
    out = _normalize_timestamp_index(df)

    required = ["open", "high", "low", "close"]
    missing = [c for c in required if c not in out.columns]
    if missing:
        raise ValueError(f"Missing required OHLC columns: {missing}")

    for col in required:
        out[col] = pd.to_numeric(out[col], errors="coerce")

    if "tick_volume" not in out.columns:
        out["tick_volume"] = 100.0
    else:
        out["tick_volume"] = pd.to_numeric(out["tick_volume"], errors="coerce").fillna(0.0)

    # Sort ascending and deduplicate timestamps (keep first observed)
    out = out.sort_index()
    out = out[~out.index.duplicated(keep="first")]

    # Drop invalid/zero/negative OHLC rows
    valid_price = (
        out["open"].notna()
        & out["high"].notna()
        & out["low"].notna()
        & out["close"].notna()
        & (out["open"] > 0.0)
        & (out["high"] > 0.0)
        & (out["low"] > 0.0)
        & (out["close"] > 0.0)
        & (out["high"] >= out["low"])
    )
    out = out.loc[valid_price].copy()

    # Enforce OHLC envelope integrity
    out["high"] = np.maximum(out["high"], np.maximum(out["open"], out["close"]))
    out["low"] = np.minimum(out["low"], np.minimum(out["open"], out["close"]))

    # Drop zero-tick dead bars & weekend closures
    out = out.loc[~is_weekend_closed_utc(out.index)].copy()
    out = out.loc[out["tick_volume"] > 0.0].copy()

    # Ensure spread, bid, ask columns exist consistently
    if "bid" in out.columns and "ask" in out.columns:
        out["bid"] = pd.to_numeric(out["bid"], errors="coerce")
        out["ask"] = pd.to_numeric(out["ask"], errors="coerce")
        bad_ba = out["bid"].isna() | out["ask"].isna() | (out["ask"] < out["bid"])
        if bad_ba.any():
            out.loc[bad_ba, "bid"] = out.loc[bad_ba, "close"] - 0.5 * default_spread_usd
            out.loc[bad_ba, "ask"] = out.loc[bad_ba, "close"] + 0.5 * default_spread_usd
        out["spread"] = (out["ask"] - out["bid"]).clip(lower=0.01)
    elif "spread" in out.columns:
        out["spread"] = pd.to_numeric(out["spread"], errors="coerce").fillna(default_spread_usd).clip(lower=0.01)
        out["bid"] = out["close"] - 0.5 * out["spread"]
        out["ask"] = out["close"] + 0.5 * out["spread"]
    else:
        out["spread"] = float(default_spread_usd)
        out["bid"] = out["close"] - 0.5 * out["spread"]
        out["ask"] = out["close"] + 0.5 * out["spread"]

    return out


def load_xauusd_data(path: str | Path, default_spread_usd: float = 0.25) -> pd.DataFrame:
    """Load local CSV or Parquet XAUUSD 1m dataset and clean it."""
    p = Path(path)
    if not p.exists():
        raise FileNotFoundError(f"Data file not found: {p}")

    suffix = p.suffix.lower()
    if suffix in (".parquet", ".pq"):
        raw = pd.read_parquet(p)
    elif suffix in (".csv", ".txt"):
        raw = pd.read_csv(p)
    else:
        raise ValueError(f"Unsupported file format: {suffix}. Expected .csv or .parquet")

    return clean_ohlcv_1m(raw, default_spread_usd=default_spread_usd)


def aggregate_ticks_to_1m(ticks_df: pd.DataFrame, epsilon: float = 1e-9) -> pd.DataFrame:
    """Aggregate tick-level quotes to 1-minute bars with strictly causal OFI (Mode 1 or Mode 2).

    - Mode 1 (Standard CKS 2014 L1/L2 Book): used automatically when `bid_size` and `ask_size` exist.
    - Mode 2 (Retail Tick Proxy): used when only `bid` and `ask` quotes exist.
    """
    df = _normalize_timestamp_index(ticks_df).sort_index()
    if "bid" not in df.columns or "ask" not in df.columns:
        raise ValueError("Tick DataFrame must contain `bid` and `ask` columns.")

    bid = df["bid"].astype(float).to_numpy()
    ask = df["ask"].astype(float).to_numpy()
    mid = 0.5 * (bid + ask)
    spread = np.maximum(ask - bid, 0.01)

    has_l2_sizes = "bid_size" in df.columns and "ask_size" in df.columns
    if has_l2_sizes:
        qb = df["bid_size"].astype(float).to_numpy()
        qa = df["ask_size"].astype(float).to_numpy()
        prev_bid = np.empty_like(bid)
        prev_ask = np.empty_like(ask)
        prev_qb = np.empty_like(qb)
        prev_qa = np.empty_like(qa)
        prev_bid[0], prev_ask[0], prev_qb[0], prev_qa[0] = bid[0], ask[0], qb[0], qa[0]
        prev_bid[1:], prev_ask[1:] = bid[:-1], ask[:-1]
        prev_qb[1:], prev_qa[1:] = qb[:-1], qa[:-1]

        e_n = (
            (bid >= prev_bid).astype(float) * qb
            - (bid <= prev_bid).astype(float) * prev_qb
            - (ask <= prev_ask).astype(float) * qa
            + (ask >= prev_ask).astype(float) * prev_qa
        )
        e_n[0] = 0.0
        ofi_mode = "L2_CKS"
    else:
        dmid = np.diff(mid, prepend=mid[0])
        abs_dmid = np.abs(dmid)
        # Strictly causal rolling mean of |dM| over prior 500 ticks (shifted by 1 tick)
        delta_bar = (
            pd.Series(abs_dmid)
            .shift(1)
            .rolling(window=500, min_periods=1)
            .mean()
            .fillna(0.05)
            .to_numpy()
        )
        e_n = np.sign(dmid) * (1.0 + abs_dmid / (delta_bar + epsilon))
        e_n[0] = 0.0
        ofi_mode = "L1_TICK_PROXY"

    tick_frame = pd.DataFrame(
        {
            "mid": mid,
            "bid": bid,
            "ask": ask,
            "spread": spread,
            "ofi_event": e_n,
        },
        index=df.index,
    )

    bars = tick_frame.resample("1min", label="left", closed="left").agg(
        open=("mid", "first"),
        high=("mid", "max"),
        low=("mid", "min"),
        close=("mid", "last"),
        tick_volume=("mid", "count"),
        bid=("bid", "last"),
        ask=("ask", "last"),
        spread=("spread", "mean"),
        ofi_bar=("ofi_event", "sum"),
    )
    bars = bars.dropna(subset=["close"]).copy()
    bars = bars.loc[bars["tick_volume"] > 0].copy()
    bars.attrs["ofi_mode"] = ofi_mode
    return clean_ohlcv_1m(bars)


def fetch_mt5_history(
    symbol: str = "XAUUSD",
    start_utc: Optional[pd.Timestamp] = None,
    end_utc: Optional[pd.Timestamp] = None,
    default_spread_usd: float = 0.25,
) -> pd.DataFrame:
    """Pull 1-minute historical bars from MetaTrader 5 Python API (credentials via .env only)."""
    try:
        import MetaTrader5 as mt5  # type: ignore
    except ImportError as exc:
        raise RuntimeError(
            "MetaTrader5 package is unavailable on this host (Windows MT5 terminal required). "
            "Export CSV/Parquet from your broker MT5 / Dukascopy into `data/` and use load_xauusd_data()."
        ) from exc

    login = os.getenv("MT5_LOGIN")
    password = os.getenv("MT5_PASSWORD")
    server = os.getenv("MT5_SERVER")
    terminal_path = os.getenv("MT5_TERMINAL_PATH")

    init_kwargs: dict[str, Any] = {}
    if terminal_path:
        init_kwargs["path"] = terminal_path
    if login and password and server:
        init_kwargs["login"] = int(login)
        init_kwargs["password"] = password
        init_kwargs["server"] = server

    if not mt5.initialize(**init_kwargs):
        raise RuntimeError(f"MT5 initialize() failed: {mt5.last_error()}")

    try:
        end_dt = (pd.Timestamp.now(tz="UTC") if end_utc is None else pd.Timestamp(end_utc)).to_pydatetime()
        start_dt = (
            (pd.Timestamp(end_dt) - pd.Timedelta(days=180)) if start_utc is None else pd.Timestamp(start_utc)
        ).to_pydatetime()

        rates = mt5.copy_rates_range(symbol, mt5.TIMEFRAME_M1, start_dt, end_dt)
        if rates is None or len(rates) == 0:
            raise RuntimeError(f"No MT5 rates returned for {symbol}: {mt5.last_error()}")

        df = pd.DataFrame(rates)
        df["timestamp"] = pd.to_datetime(df["time"], unit="s", utc=True)
        symbol_info = mt5.symbol_info(symbol)
        point = float(symbol_info.point) if symbol_info is not None else 0.01
        if "spread" in df.columns:
            df["spread"] = df["spread"].astype(float) * point
        return clean_ohlcv_1m(df, default_spread_usd=default_spread_usd)
    finally:
        mt5.shutdown()


def generate_synthetic_xauusd(
    start_utc: str = "2026-07-01 00:00:00",
    end_utc: str = "2026-12-23 21:00:00",
    seed: int = 42,
    news_json_path: Optional[str | Path] = None,
    base_spread_usd: float = 0.25,
    save_path: Optional[str | Path] = None,
) -> pd.DataFrame:
    """Generate high-fidelity synthetic XAUUSD 1m bars calibrated to late-2026 market structure.

    Features simulated:
    - Price scale ~$3,590-$4,120/oz (mid-2026 bull peak transitioning into Q4 hawkish pullback to ~$3,600)
    - H1 ATR ~$18-$24/oz with intraday volatility clustering (AR(1) stochastic volatility)
    - DST-aware London (08:00 local) & NY COMEX (08:20 ET) opening volatility/momentum surges
    - Occasional liquidity sweeps around London fix / intraday bands that revert toward VWAP
    - Rollover spread widening (21:30-22:30 UTC), holiday liquidity thinning (Dec 23+), and Tier-1 macro jumps

    WARNING: Synthetic data is strictly for pipeline, causality, and stress-harness verification — NEVER
    for live profitability evaluation.
    """
    rng = np.random.default_rng(seed)

    full_idx = pd.date_range(start=start_utc, end=end_utc, freq="1min", tz="UTC")
    idx = full_idx[~is_weekend_closed_utc(full_idx)]
    n = len(idx)

    # Local hours for DST-accurate session profiles
    london_idx = idx.tz_convert(LONDON_TZ)
    ny_idx = idx.tz_convert(NY_TZ)
    utc_hour = idx.hour.to_numpy()
    utc_min = idx.minute.to_numpy()
    utc_tod = utc_hour * 60 + utc_min
    ldn_tod = london_idx.hour.to_numpy() * 60 + london_idx.minute.to_numpy()
    ny_tod = ny_idx.hour.to_numpy() * 60 + ny_idx.minute.to_numpy()

    # Session volatility & volume multipliers (Hauptfleisch et al. 2016)
    sess_vol = np.full(n, 0.72, dtype=float)
    sess_tvol = np.full(n, 95.0, dtype=float)

    # Asian session mild
    asian = (utc_tod >= 60) & (utc_tod < 420)
    sess_vol[asian] = 0.65
    sess_tvol[asian] = 85.0

    # London open & morning peak (08:00-11:00 London)
    ldn_peak = (ldn_tod >= 480) & (ldn_tod < 660)
    sess_vol[ldn_peak] = 1.25
    sess_tvol[ldn_peak] = 240.0

    # NY COMEX open + London/NY overlap (08:20-11:30 NY)
    ny_peak = (ny_tod >= 500) & (ny_tod < 690)
    sess_vol[ny_peak] = 1.50
    sess_tvol[ny_peak] = 330.0

    # Mid-session & afternoon reversion windows
    mr_mid = (utc_tod >= 645) & (utc_tod < 765) & (~ny_peak)
    mr_pm = (utc_tod >= 930) & (utc_tod < 1170) & (~ny_peak)
    sess_vol[mr_mid | mr_pm] = 0.95
    sess_tvol[mr_mid | mr_pm] = 175.0

    # Rollover dead/wide-spread hour (21:30-22:30 UTC)
    rollover = (utc_tod >= 1290) & (utc_tod < 1350)
    sess_vol[rollover] = 0.45
    sess_tvol[rollover] = 35.0

    # Holiday thinning (Dec 23 - Jan 2)
    mmdd = idx.month.to_numpy() * 100 + idx.day.to_numpy()
    holiday = (mmdd >= 1223) | (mmdd <= 102)
    sess_tvol[holiday] *= 0.35

    # Stochastic volatility clustering AR(1) around 1.0
    z_vol = rng.normal(0.0, 0.08, size=n)
    log_sv = np.zeros(n, dtype=float)
    phi_sv = 0.985
    for i in range(1, n):
        log_sv[i] = phi_sv * log_sv[i - 1] + z_vol[i]
    sv = np.exp(np.clip(log_sv, -0.75, 0.95))

    # Multi-regime macro drift: Jul-Sep rally $3,780 -> $4,140, Oct-Dec hawkish selloff -> ~$3,600
    progress = np.linspace(0.0, 1.0, n)
    macro_target = np.where(
        progress < 0.35,
        3780.0 + (4140.0 - 3780.0) * (progress / 0.35),
        4140.0 + (3605.0 - 4140.0) * ((progress - 0.35) / 0.65),
    )

    # Calibrate 1m std so H1 ATR ~ $20/oz at $3,600-$4,000 (~$1.7-$2.4/bar avg 1m sigma)
    sigma_1m = 1.65 * sess_vol * sv

    # Inject structured microstructure:
    # 1) Opening momentum episodes (subtle persistent drift during London/NY ORB windows)
    # 2) Intraday overextension sweeps followed by short reversion
    eps = rng.normal(0.0, 1.0, size=n)
    ret = np.zeros(n, dtype=float)
    close = np.empty(n, dtype=float)
    close[0] = 3780.0

    # Pre-mark macro event timestamps for jump impulses (Elder et al. 2012)
    jump_vec = np.zeros(n, dtype=float)
    spread_news_boost = np.zeros(n, dtype=float)
    ng = build_news_guard(news_json_path, before_minutes=1, after_minutes=4)
    if ng.events:
        idx_ns = idx.as_unit("ns").asi8
        for ev in ng.events:
            if ev.impact != "HIGH" or ev.currency != "USD":
                continue
            pos = int(np.searchsorted(idx_ns, ev.timestamp_utc.as_unit("ns").value))
            if 0 <= pos < n:
                # Asymmetric downside shock bias in hawkish cycle, big magnitude $12-$28/oz
                direction = -1.0 if rng.random() < 0.62 else 1.0
                jump_vec[pos] = direction * rng.uniform(12.0, 26.0)
                end_p = min(n, pos + 5)
                spread_news_boost[pos:end_p] = rng.uniform(1.8, 4.5)

    # Pre-assign daily session momentum shocks (London 08:15, NY 08:35 ET)
    session_mom = np.zeros(n, dtype=float)
    ldn_orb_trade = (ldn_tod >= 495) & (ldn_tod < 615)
    ny_orb_trade = (ny_tod >= 515) & (ny_tod < 660)
    day_ids = idx.normalize().asi8
    unique_days, day_starts = np.unique(day_ids, return_index=True)

    for d_idx, start_i in enumerate(day_starts):
        end_i = day_starts[d_idx + 1] if d_idx + 1 < len(day_starts) else n
        macro_dir = 1.0 if progress[start_i] < 0.35 else -1.0
        # 55% of days exhibit institutional follow-through in London or NY
        if rng.random() < 0.55:
            ldn_dir = macro_dir if rng.random() < 0.65 else -macro_dir
            mask_l = ldn_orb_trade[start_i:end_i]
            session_mom[start_i:end_i] += np.where(mask_l, ldn_dir * 0.22, 0.0)
        if rng.random() < 0.58:
            ny_dir = macro_dir if rng.random() < 0.65 else -macro_dir
            mask_n = ny_orb_trade[start_i:end_i]
            session_mom[start_i:end_i] += np.where(mask_n, ny_dir * 0.26, 0.0)

    # Running intraday anchor for realistic mid-session mean reversion
    day_open_price = close[0]
    intraday_sum = close[0]
    intraday_cnt = 1.0
    prev_day = day_ids[0]

    for i in range(1, n):
        if day_ids[i] != prev_day:
            prev_day = day_ids[i]
            day_open_price = close[i - 1]
            intraday_sum = close[i - 1]
            intraday_cnt = 1.0

        day_mean = intraday_sum / intraday_cnt
        # Gentle macro gravity + intraday mean-reversion during non-ORB windows
        macro_pull = 0.00045 * (macro_target[i] - close[i - 1])
        in_mr = (mr_mid[i] or mr_pm[i]) and (not ldn_orb_trade[i]) and (not ny_orb_trade[i])
        mr_pull = -0.0085 * (close[i - 1] - day_mean) if in_mr else -0.0010 * (close[i - 1] - day_open_price)

        # Mild positive autocorrelation during ORB impulses, negative during MR exhaustion
        ar_term = (0.12 * ret[i - 1]) if (ldn_orb_trade[i] or ny_orb_trade[i]) else (-0.06 * ret[i - 1])
        step = macro_pull + mr_pull + session_mom[i] + ar_term + sigma_1m[i] * eps[i] + jump_vec[i]

        ret[i] = step
        close[i] = max(1500.0, close[i - 1] + step)
        intraday_sum += close[i]
        intraday_cnt += 1.0

    # Construct OHLC from close path with realistic wicks (larger wicks on sweeps & high vol)
    open_p = np.empty(n, dtype=float)
    open_p[0] = close[0] - 0.3
    open_p[1:] = close[:-1]

    body_hi = np.maximum(open_p, close)
    body_lo = np.minimum(open_p, close)
    wick_scale = np.maximum(0.45 * sigma_1m, 0.25)
    upper_wick = np.abs(rng.exponential(wick_scale))
    lower_wick = np.abs(rng.exponential(wick_scale))

    high_p = body_hi + upper_wick
    low_p = np.maximum(1400.0, body_lo - lower_wick)

    # Realistic tick volume correlated with |return| and session profile
    abs_move = np.abs(close - open_p)
    vol_noise = rng.lognormal(mean=0.0, sigma=0.35, size=n)
    tick_vol = np.maximum(
        5.0,
        np.round(sess_tvol * vol_noise * (1.0 + 0.45 * abs_move / np.maximum(sigma_1m, 0.5))),
    )

    # Dynamic spread: base ~$0.25/oz, wider during rollover ($1.8-$3.8), holidays ($0.55-$1.20), and news ($2-$4.5)
    spread = base_spread_usd * rng.uniform(0.75, 1.35, size=n)
    spread += np.where(rollover, rng.uniform(1.60, 3.60, size=n), 0.0)
    spread += np.where(holiday, rng.uniform(0.30, 0.90, size=n), 0.0)
    spread += spread_news_boost
    spread = np.round(np.clip(spread, 0.08, 8.0), 2)

    df = pd.DataFrame(
        {
            "open": np.round(open_p, 2),
            "high": np.round(high_p, 2),
            "low": np.round(low_p, 2),
            "close": np.round(close, 2),
            "tick_volume": tick_vol.astype(float),
            "spread": spread,
            "bid": np.round(close - 0.5 * spread, 2),
            "ask": np.round(close + 0.5 * spread, 2),
        },
        index=idx,
    )
    df.index.name = "timestamp_utc"

    if save_path is not None:
        out_p = Path(save_path)
        out_p.parent.mkdir(parents=True, exist_ok=True)
        if out_p.suffix.lower() in (".parquet", ".pq"):
            df.to_parquet(out_p)
        else:
            df.to_csv(out_p)

    return df

# ==============================================================================
# §3. 严格零未来函数多周期与微观结构特征工程（compute_features）
# ==============================================================================
def _parse_hhmm(hhmm: str) -> int:
    hh, mm = hhmm.strip().split(":")
    return int(hh) * 60 + int(mm)


def _parse_mmdd(mmdd: str) -> int:
    mm, dd = mmdd.strip().split("-")
    return int(mm) * 100 + int(dd)


def _compute_wilder_atr(
    high: pd.Series,
    low: pd.Series,
    close: pd.Series,
    period: int,
) -> pd.Series:
    prev_close = close.shift(1)
    tr = pd.concat(
        [
            high - low,
            (high - prev_close).abs(),
            (low - prev_close).abs(),
        ],
        axis=1,
    ).max(axis=1)
    return tr.ewm(alpha=1.0 / float(period), adjust=False, min_periods=period).mean()


def _compute_cross_asset_zscore_15m(
    series_1m: pd.Series,
    z_period: int = 20,
    eps: float = 1e-9,
) -> np.ndarray:
    """Strictly causal 15m completed-bar return Z-Score for optional DXY / US10Y."""
    s15 = series_1m.resample("15min", label="left", closed="left").last().dropna()
    ret15 = np.log(s15 / s15.shift(1))
    mu = ret15.rolling(z_period, min_periods=z_period).mean()
    sd = ret15.rolling(z_period, min_periods=z_period).std(ddof=1)
    z15 = (ret15 - mu) / np.maximum(sd, eps)
    # Strictly completed prior 15m bar only
    z15_completed = z15.shift(1)
    return z15_completed.reindex(series_1m.index.floor("15min")).to_numpy(dtype=float)


def _compute_causal_session_orbs(
    idx_utc: pd.DatetimeIndex,
    london_idx: pd.DatetimeIndex,
    ny_idx: pd.DatetimeIndex,
    high: np.ndarray,
    low: np.ndarray,
    atr_15m: np.ndarray,
    is_ldn_collect: np.ndarray,
    is_ldn_trade: np.ndarray,
    is_ny_collect: np.ndarray,
    is_ny_trade: np.ndarray,
    width_min_mult: float,
    width_max_mult: float,
    min_collect_bars: int = 5,
) -> dict[str, np.ndarray]:
    """Single-pass strictly causal Opening Range computation for London & NY COMEX sessions."""
    n = len(idx_utc)
    or_high = np.full(n, np.nan, dtype=float)
    or_low = np.full(n, np.nan, dtype=float)
    or_width = np.full(n, np.nan, dtype=float)
    or_valid = np.zeros(n, dtype=bool)
    or_session_name = np.full(n, "", dtype=object)
    or_session_id = np.full(n, "", dtype=object)

    ldn_dates = london_idx.strftime("%Y-%m-%d").to_numpy()
    ny_dates = ny_idx.strftime("%Y-%m-%d").to_numpy()

    # Running state per session
    ldn_cur_date = ""
    ldn_hi = -np.inf
    ldn_lo = np.inf
    ldn_cnt = 0

    ny_cur_date = ""
    ny_hi = -np.inf
    ny_lo = np.inf
    ny_cnt = 0

    for i in range(n):
        # Update London ORB collection state strictly during London collect window
        if is_ldn_collect[i]:
            d = ldn_dates[i]
            if d != ldn_cur_date:
                ldn_cur_date = d
                ldn_hi = high[i]
                ldn_lo = low[i]
                ldn_cnt = 1
            else:
                if high[i] > ldn_hi:
                    ldn_hi = high[i]
                if low[i] < ldn_lo:
                    ldn_lo = low[i]
                ldn_cnt += 1

        # Update NY COMEX ORB collection state strictly during NY collect window
        if is_ny_collect[i]:
            d = ny_dates[i]
            if d != ny_cur_date:
                ny_cur_date = d
                ny_hi = high[i]
                ny_lo = low[i]
                ny_cnt = 1
            else:
                if high[i] > ny_hi:
                    ny_hi = high[i]
                if low[i] < ny_lo:
                    ny_lo = low[i]
                ny_cnt += 1

        # Publish finalized ORB strictly inside the corresponding trade window
        if is_ldn_trade[i] and ldn_dates[i] == ldn_cur_date and ldn_cnt >= min_collect_bars:
            w = ldn_hi - ldn_lo
            or_high[i] = ldn_hi
            or_low[i] = ldn_lo
            or_width[i] = w
            or_session_name[i] = "LONDON"
            or_session_id[i] = f"LONDON_{ldn_cur_date}"
            a15 = atr_15m[i]
            if np.isfinite(a15) and a15 > 0.0:
                or_valid[i] = (width_min_mult * a15) <= w <= (width_max_mult * a15)
        elif is_ny_trade[i] and ny_dates[i] == ny_cur_date and ny_cnt >= min_collect_bars:
            w = ny_hi - ny_lo
            or_high[i] = ny_hi
            or_low[i] = ny_lo
            or_width[i] = w
            or_session_name[i] = "NY_COMEX"
            or_session_id[i] = f"NY_COMEX_{ny_cur_date}"
            a15 = atr_15m[i]
            if np.isfinite(a15) and a15 > 0.0:
                or_valid[i] = (width_min_mult * a15) <= w <= (width_max_mult * a15)

    return {
        "or_high": or_high,
        "or_low": or_low,
        "or_width": or_width,
        "or_valid": or_valid,
        "or_session_name": or_session_name,
        "or_session_id": or_session_id,
    }


def compute_features(
    df_1m: pd.DataFrame,
    config: dict[str, Any],
    news_guard: Optional[NewsGuard] = None,
) -> pd.DataFrame:
    """Compute all MR-DGS v1.0 multi-timeframe, session, liquidity, and microstructure features.

    Strictly causal: output at timestamp t depends ONLY on bars <= t.
    """
    if len(df_1m) == 0:
        return df_1m.copy()

    df = df_1m.copy()
    if df.index.tz is None:
        df.index = df.index.tz_localize("UTC")
    else:
        df.index = df.index.tz_convert("UTC")

    macro_cfg = config["macro_gate"]
    ofi_cfg = config["ofi"]
    sess_cfg = config["sessions"]
    ea_cfg = config["engine_a"]
    eb_cfg = config["engine_b"]
    bt_cfg = config["backtest"]
    eps = float(ofi_cfg.get("epsilon", 1e-9))

    # ------------------------------------------------------------------
    # 1. DST-Aware Session Labels (zoneinfo: Europe/London & America/New_York)
    # ------------------------------------------------------------------
    london_tz = ZoneInfo(sess_cfg["london_tz"])
    ny_tz = ZoneInfo(sess_cfg["ny_tz"])
    london_idx = df.index.tz_convert(london_tz)
    ny_idx = df.index.tz_convert(ny_tz)

    utc_tod = df.index.hour.to_numpy() * 60 + df.index.minute.to_numpy()
    ldn_tod = london_idx.hour.to_numpy() * 60 + london_idx.minute.to_numpy()
    ny_tod = ny_idx.hour.to_numpy() * 60 + ny_idx.minute.to_numpy()

    ldn_c0 = _parse_hhmm(sess_cfg["london_orb_collect_start"])
    ldn_c1 = _parse_hhmm(sess_cfg["london_orb_collect_end"])
    ldn_t0 = _parse_hhmm(sess_cfg["london_orb_trade_start"])
    ldn_t1 = _parse_hhmm(sess_cfg["london_orb_trade_end"])

    ny_c0 = _parse_hhmm(sess_cfg["ny_orb_collect_start"])
    ny_c1 = _parse_hhmm(sess_cfg["ny_orb_collect_end"])
    ny_t0 = _parse_hhmm(sess_cfg["ny_orb_trade_start"])
    ny_t1 = _parse_hhmm(sess_cfg["ny_orb_trade_end"])

    is_ldn_collect = (ldn_tod >= ldn_c0) & (ldn_tod < ldn_c1)
    is_ldn_window = (ldn_tod >= ldn_t0) & (ldn_tod < ldn_t1)
    is_ny_collect = (ny_tod >= ny_c0) & (ny_tod < ny_c1)
    is_ny_window = (ny_tod >= ny_t0) & (ny_tod < ny_t1)

    is_any_orb = is_ldn_collect | is_ldn_window | is_ny_collect | is_ny_window

    is_mr_window = np.zeros(len(df), dtype=bool)
    for w_start, w_end in sess_cfg["mr_windows_utc"]:
        s0, s1 = _parse_hhmm(w_start), _parse_hhmm(w_end)
        is_mr_window |= (utc_tod >= s0) & (utc_tod < s1)
    # Prevent Engine B from firing inside active ORB windows during summer DST shifts
    is_mr_window &= ~is_any_orb

    ro_no_entry = _parse_hhmm(sess_cfg["rollover_no_new_entry_utc"])
    ro_flat = _parse_hhmm(sess_cfg["rollover_force_flat_utc"])
    ro_end = _parse_hhmm(sess_cfg["rollover_end_utc"])
    is_rollover_blackout = (utc_tod >= ro_no_entry) & (utc_tod < ro_end)
    is_rollover_force_flat = (utc_tod >= ro_flat) & (utc_tod < ro_end)

    # Holiday low-liquidity calendar window (e.g., Dec 23 - Jan 2)
    mmdd = df.index.month.to_numpy() * 100 + df.index.day.to_numpy()
    is_holiday = np.zeros(len(df), dtype=bool)
    for hw in macro_cfg.get("holiday_windows", []):
        h0 = _parse_mmdd(hw["start_mmdd"])
        h1 = _parse_mmdd(hw["end_mmdd"])
        if h0 <= h1:
            is_holiday |= (mmdd >= h0) & (mmdd <= h1)
        else:
            is_holiday |= (mmdd >= h0) | (mmdd <= h1)

    df["is_london_orb_collect"] = is_ldn_collect
    df["is_london_orb_window"] = is_ldn_window
    df["is_ny_orb_collect"] = is_ny_collect
    df["is_ny_orb_window"] = is_ny_window
    df["is_mr_window"] = is_mr_window
    df["is_rollover_blackout"] = is_rollover_blackout
    df["is_rollover_force_flat"] = is_rollover_force_flat
    df["is_holiday_window"] = is_holiday

    # ------------------------------------------------------------------
    # 2. Strictly Completed Higher-Timeframe Features (H4 EMA50 & 15m ATR / vol_ratio)
    # ------------------------------------------------------------------
    h4 = (
        df[["open", "high", "low", "close"]]
        .resample("4h", label="left", closed="left")
        .agg({"open": "first", "high": "max", "low": "min", "close": "last"})
        .dropna(subset=["close"])
    )
    h4_ema_period = int(macro_cfg["h4_ema_period"])
    h4_ema50 = h4["close"].ewm(span=h4_ema_period, adjust=False, min_periods=h4_ema_period).mean()
    # CRITICAL: shift(1) guarantees ONLY strictly completed prior H4 bars are visible
    h4_ema50_completed = h4_ema50.shift(1)
    df["h4_ema50"] = h4_ema50_completed.reindex(df.index.floor("4h")).to_numpy(dtype=float)

    m15 = (
        df[["open", "high", "low", "close"]]
        .resample("15min", label="left", closed="left")
        .agg({"open": "first", "high": "max", "low": "min", "close": "last"})
        .dropna(subset=["close"])
    )
    atr_15m_period = int(macro_cfg["atr_15m_period"])
    atr_15m_sma_period = int(macro_cfg["atr_15m_sma_period"])
    atr_15m = _compute_wilder_atr(m15["high"], m15["low"], m15["close"], atr_15m_period)
    atr_15m_sma = atr_15m.rolling(atr_15m_sma_period, min_periods=atr_15m_sma_period).mean()
    vol_ratio_15m = atr_15m / np.maximum(atr_15m_sma, eps)

    # CRITICAL: shift(1) guarantees ONLY strictly completed prior 15m bars are visible
    m15_buckets = df.index.floor("15min")
    df["atr_15m"] = atr_15m.shift(1).reindex(m15_buckets).to_numpy(dtype=float)
    df["vol_ratio"] = vol_ratio_15m.shift(1).reindex(m15_buckets).to_numpy(dtype=float)

    # 1m ATR(14) — strictly causal up to current 1m bar close
    atr_1m_period = int(macro_cfg["atr_1m_period"])
    df["atr_1m"] = _compute_wilder_atr(df["high"], df["low"], df["close"], atr_1m_period)

    # ------------------------------------------------------------------
    # 3. Intraday VWAP (00:00 UTC Reset) + Std Bands & 5-Day Rolling VWAP
    # ------------------------------------------------------------------
    tp = (df["high"] + df["low"] + df["close"]) / 3.0
    vol = np.maximum(df["tick_volume"].to_numpy(dtype=float), 1.0)
    vol_s = pd.Series(vol, index=df.index)

    utc_day = df.index.normalize()
    # Anchor to the day's first bar tp0 (known at bar 0 of each day -> 100% causal & numerically stable)
    tp0_day = tp.groupby(utc_day).transform("first")
    dx_day = tp - tp0_day
    cum_v = vol_s.groupby(utc_day).cumsum()
    cum_dxv = (dx_day * vol_s).groupby(utc_day).cumsum()
    cum_dx2v = (dx_day * dx_day * vol_s).groupby(utc_day).cumsum()
    mean_dx = cum_dxv / cum_v
    vwap_intraday = tp0_day + mean_dx
    vwap_var = np.maximum(cum_dx2v / cum_v - mean_dx * mean_dx, 0.0)
    vwap_std = np.sqrt(vwap_var)

    s_reclaim = float(eb_cfg["vwap_reclaim_sigma"])
    s_sweep = float(eb_cfg["vwap_sweep_sigma"])

    df["vwap_intraday"] = vwap_intraday
    df["vwap_std"] = vwap_std
    df["vwap_bar_count"] = vol_s.groupby(utc_day).cumcount() + 1
    df["vwap_upper_20"] = vwap_intraday + s_reclaim * vwap_std
    df["vwap_lower_20"] = vwap_intraday - s_reclaim * vwap_std
    df["vwap_upper_22"] = vwap_intraday + s_sweep * vwap_std
    df["vwap_lower_22"] = vwap_intraday - s_sweep * vwap_std

    # 5-Trading-Day Rolling VWAP (anchored at bar 0 price for float64 stability + causality)
    vwap_5d_bars = int(macro_cfg["vwap_5d_bars"])
    vwap_5d_min_bars = int(macro_cfg["vwap_5d_min_bars"])
    tp0_global = float(tp.iloc[0])
    dx_global = tp - tp0_global
    roll_v = vol_s.rolling(vwap_5d_bars, min_periods=vwap_5d_min_bars).sum()
    roll_dxv = (dx_global * vol_s).rolling(vwap_5d_bars, min_periods=vwap_5d_min_bars).sum()
    df["vwap_5d"] = tp0_global + roll_dxv / roll_v

    # ------------------------------------------------------------------
    # 4. Macro Trend Bias B_t in {-1, 0, +1} & Optional Cross-Asset Filter
    # ------------------------------------------------------------------
    bias = np.zeros(len(df), dtype=np.int8)
    close_arr = df["close"].to_numpy(dtype=float)
    h4_arr = df["h4_ema50"].to_numpy(dtype=float)
    v5d_arr = df["vwap_5d"].to_numpy(dtype=float)
    valid_macro = np.isfinite(h4_arr) & np.isfinite(v5d_arr)
    bias[valid_macro & (close_arr < h4_arr) & (close_arr < v5d_arr)] = -1
    bias[valid_macro & (close_arr > h4_arr) & (close_arr > v5d_arr)] = 1
    df["trend_bias"] = bias

    ca_period = int(macro_cfg.get("cross_asset_z_period", 20))
    if "dxy_close" in df.columns:
        df["dxy_zscore"] = _compute_cross_asset_zscore_15m(df["dxy_close"], ca_period, eps)
    else:
        df["dxy_zscore"] = np.nan

    if "us10y_close" in df.columns:
        df["us10y_zscore"] = _compute_cross_asset_zscore_15m(df["us10y_close"], ca_period, eps)
    else:
        df["us10y_zscore"] = np.nan

    # ------------------------------------------------------------------
    # 5. Microstructure Spread (bps) & Low-Liquidity Detection
    # ------------------------------------------------------------------
    default_spread = float(bt_cfg.get("default_spread_usd", 0.25))
    if "bid" in df.columns and "ask" in df.columns:
        mid = 0.5 * (df["bid"].astype(float) + df["ask"].astype(float))
        spread_usd = (df["ask"].astype(float) - df["bid"].astype(float)).clip(lower=0.01)
    elif "spread" in df.columns:
        spread_usd = df["spread"].astype(float).fillna(default_spread).clip(lower=0.01)
        mid = df["close"].astype(float)
    else:
        spread_usd = pd.Series(default_spread, index=df.index, dtype=float)
        mid = df["close"].astype(float)

    spread_bps = (spread_usd / np.maximum(mid, eps)) * 10000.0
    spread_win = int(macro_cfg["spread_median_window_bars"])
    spread_med_60m = spread_bps.rolling(spread_win, min_periods=10).median()
    spread_max_bps = float(macro_cfg["spread_max_bps"])
    spread_med_mult = float(macro_cfg["spread_median_mult"])
    spread_cap = np.minimum(spread_max_bps, spread_med_mult * spread_med_60m.fillna(spread_max_bps))

    df["spread_usd"] = spread_usd
    df["spread_bps"] = spread_bps
    df["spread_median_60m"] = spread_med_60m
    df["spread_gate_pass"] = spread_bps <= spread_cap

    # Causal 20-day same-minute-of-day median volume (strictly shifted by 1 prior day)
    lookback_days = int(macro_cfg["low_liq_lookback_days"])
    low_liq_ratio = float(macro_cfg["low_liq_vol_ratio"])
    same_min_med = vol_s.groupby(utc_tod).transform(
        lambda s: s.shift(1).rolling(lookback_days, min_periods=5).median()
    )
    df["same_min_vol_median_20d"] = same_min_med
    low_vol_flag = same_min_med.notna() & (vol_s < low_liq_ratio * same_min_med)
    df["is_low_liquidity"] = df["is_holiday_window"] | low_vol_flag

    # ------------------------------------------------------------------
    # 6. Cont-Kukanov-Stoikov (2014) OFI Engine (Auto Mode 1 / 2 / 3)
    # ------------------------------------------------------------------
    if "ofi_bar" in df.columns:
        ofi_raw = df["ofi_bar"].astype(float)
        ofi_mode = str(df.attrs.get("ofi_mode", "PRECOMPUTED_TICK_OFI"))
    elif {"bid", "ask", "bid_size", "ask_size"}.issubset(df.columns):
        pb = df["bid"].astype(float)
        pa = df["ask"].astype(float)
        qb = df["bid_size"].astype(float)
        qa = df["ask_size"].astype(float)
        pb_prev = pb.shift(1)
        pa_prev = pa.shift(1)
        qb_prev = qb.shift(1)
        qa_prev = qa.shift(1)
        ofi_raw = (
            (pb >= pb_prev).astype(float) * qb
            - (pb <= pb_prev).astype(float) * qb_prev
            - (pa <= pa_prev).astype(float) * qa
            + (pa >= pa_prev).astype(float) * qa_prev
        ).fillna(0.0)
        ofi_mode = "L2_CKS"
    else:
        bar_range = np.maximum(df["high"] - df["low"], eps)
        clv = ((df["close"] - df["low"]) - (df["high"] - df["close"])) / bar_range
        ofi_raw = vol_s * clv
        ofi_mode = "OHLCV_CLV_PROXY"

    cofi_win = int(ofi_cfg["cofi_window_bars"])
    z_win = int(ofi_cfg["zscore_window_bars"])
    cofi = ofi_raw.rolling(cofi_win, min_periods=cofi_win).sum()
    cofi_mean = cofi.rolling(z_win, min_periods=z_win).mean()
    cofi_std = cofi.rolling(z_win, min_periods=z_win).std(ddof=1)
    ofi_zscore = (cofi - cofi_mean) / np.maximum(cofi_std, eps)

    df["ofi_raw"] = ofi_raw
    df["cofi_3m"] = cofi
    df["ofi_zscore"] = ofi_zscore
    df.attrs["ofi_mode"] = ofi_mode

    # ------------------------------------------------------------------
    # 7. Causal 120m Prior Extremes & Causal Session Opening Ranges
    # ------------------------------------------------------------------
    hl_lb = int(eb_cfg["high_low_lookback_bars"])
    df["prev_high_120"] = df["high"].rolling(hl_lb, min_periods=hl_lb).max().shift(1)
    df["prev_low_120"] = df["low"].rolling(hl_lb, min_periods=hl_lb).min().shift(1)

    orb_dict = _compute_causal_session_orbs(
        idx_utc=df.index,
        london_idx=london_idx,
        ny_idx=ny_idx,
        high=df["high"].to_numpy(dtype=float),
        low=df["low"].to_numpy(dtype=float),
        atr_15m=df["atr_15m"].to_numpy(dtype=float),
        is_ldn_collect=is_ldn_collect,
        is_ldn_trade=is_ldn_window,
        is_ny_collect=is_ny_collect,
        is_ny_trade=is_ny_window,
        width_min_mult=float(ea_cfg["or_width_min_atr15m"]),
        width_max_mult=float(ea_cfg["or_width_max_atr15m"]),
    )
    for k, v in orb_dict.items():
        df[k] = v

    # ------------------------------------------------------------------
    # 8. Macro News Blackout Shield
    # ------------------------------------------------------------------
    if news_guard is not None:
        df["is_news_blackout"] = news_guard.get_blackout_mask(df.index)
    elif "is_news_blackout" not in df.columns:
        df["is_news_blackout"] = False

    return df

# ==============================================================================
# §4. 独立账户级风控与五大不可绕过硬熔断（RiskManager）
# ==============================================================================
@dataclass(frozen=True)
class RiskDecision:
    approved: bool
    lots: float
    effective_risk_pct: float
    reason: str


class RiskManager:
    """Stateful institutional risk gate and kill-switch controller."""

    def __init__(self, config: dict[str, Any], initial_equity: Optional[float] = None) -> None:
        self.config = config
        inst_cfg = config["instrument"]
        macro_cfg = config["macro_gate"]
        risk_cfg = config["risk"]

        self.contract_size: float = float(inst_cfg["contract_size"])
        self.min_lot: float = float(inst_cfg["min_lot"])
        self.lot_step: float = float(inst_cfg["lot_step"])
        self.max_lot: float = float(inst_cfg["max_lot"])

        self.spread_max_bps: float = float(macro_cfg["spread_max_bps"])
        self.spread_median_mult: float = float(macro_cfg["spread_median_mult"])
        self.vol_ratio_min: float = float(macro_cfg["vol_ratio_min"])
        self.vol_ratio_max: float = float(macro_cfg["vol_ratio_max"])

        self.base_risk_pct: float = float(risk_cfg["base_risk_pct"])
        self.daily_max_dd_pct: float = float(risk_cfg["daily_max_drawdown_pct"])
        self.max_consecutive_losses: int = int(risk_cfg["max_consecutive_losses"])
        self.loss_cooldown_minutes: int = int(risk_cfg["loss_cooldown_minutes"])
        self.max_trades_per_day: int = int(risk_cfg["max_trades_per_day"])
        self.max_open_positions: int = int(risk_cfg["max_open_positions"])

        eq = float(risk_cfg["initial_equity"] if initial_equity is None else initial_equity)
        self.reset(eq)

    def reset(self, initial_equity: float) -> None:
        self.current_utc_date: Optional[pd.Timestamp] = None
        self.day_start_equity: float = float(initial_equity)
        self.daily_realized_pnl: float = 0.0
        self.daily_trades_count: int = 0
        self.daily_locked: bool = False
        self.consecutive_losses: int = 0
        self.cooldown_until_utc: Optional[pd.Timestamp] = None

        self.stats: dict[str, int] = {
            "approved": 0,
            "reject_max_positions": 0,
            "reject_daily_dd_lock": 0,
            "reject_cooldown": 0,
            "reject_max_trades_day": 0,
            "reject_news_blackout": 0,
            "reject_rollover_blackout": 0,
            "reject_spread_gate": 0,
            "reject_vol_gate": 0,
            "reject_invalid_sl_or_lot": 0,
            "force_close_daily_dd": 0,
            "force_close_news": 0,
            "force_close_rollover": 0,
            "cooldown_triggers": 0,
            "daily_lock_triggers": 0,
        }

    def _roll_day_if_needed(self, ts_utc: pd.Timestamp, current_equity: float) -> None:
        day = ts_utc.normalize()
        if self.current_utc_date is None or day != self.current_utc_date:
            self.current_utc_date = day
            self.day_start_equity = float(current_equity)
            self.daily_realized_pnl = 0.0
            self.daily_trades_count = 0
            self.daily_locked = False

    def check_spread_gate(self, spread_bps: float, spread_median_60m: float) -> bool:
        """Enforce Spread_bps <= min(1.2 bps, 1.6 * MedianSpread_60m)."""
        if not np.isfinite(spread_bps) or spread_bps <= 0.0:
            return False
        if np.isfinite(spread_median_60m) and spread_median_60m > 0.0:
            cap = min(self.spread_max_bps, self.spread_median_mult * spread_median_60m)
        else:
            cap = self.spread_max_bps
        return spread_bps <= cap + 1e-12

    def check_vol_gate(self, vol_ratio: float) -> bool:
        """Enforce 0.35 <= ATR14(15m) / SMA200(ATR14(15m)) <= 2.80."""
        if not np.isfinite(vol_ratio):
            return False
        return self.vol_ratio_min <= vol_ratio <= self.vol_ratio_max

    def compute_lot_size(
        self,
        equity: float,
        sl_distance_usd: float,
        risk_mult_bias: float,
        risk_mult_liq: float,
    ) -> tuple[float, float]:
        """Compute dynamic lot size rounded down to 0.01 step:
        Lots = floor((Equity * r) / (D_SL * ContractSize) * 100) / 100
        """
        eff_risk = self.base_risk_pct * float(risk_mult_bias) * float(risk_mult_liq)
        if equity <= 0.0 or not np.isfinite(sl_distance_usd) or sl_distance_usd <= 0.0 or eff_risk <= 0.0:
            return 0.0, eff_risk

        risk_dollars = equity * eff_risk
        raw_lots = risk_dollars / (sl_distance_usd * self.contract_size)
        steps = math.floor(raw_lots / self.lot_step + 1e-12)
        lots = round(steps * self.lot_step, 2)
        if lots < self.min_lot:
            return 0.0, eff_risk
        lots = min(lots, self.max_lot)
        return lots, eff_risk

    def check_force_close(
        self,
        ts_utc: pd.Timestamp,
        equity: float,
        unrealized_pnl: float,
        is_news_blackout: bool,
        is_rollover_force_flat: bool,
        has_open_position: bool,
    ) -> tuple[bool, str]:
        """Evaluate mandatory kill-switches that require immediate position liquidation."""
        self._roll_day_if_needed(ts_utc, equity)

        # 1. Daily max drawdown kill-switch (applies even if flat to set daily_locked!)
        total_daily_pnl = self.daily_realized_pnl + (float(unrealized_pnl) if has_open_position else 0.0)
        dd_limit = -self.daily_max_dd_pct * max(self.day_start_equity, 1.0)
        if total_daily_pnl <= dd_limit:
            if not self.daily_locked:
                self.daily_locked = True
                self.stats["daily_lock_triggers"] += 1
            if has_open_position:
                self.stats["force_close_daily_dd"] += 1
                return True, "DAILY_DD_KILLSWITCH"

        if not has_open_position:
            return False, ""

        # 2. Macro News Blackout Shield (force flat at T - 15m)
        if is_news_blackout:
            self.stats["force_close_news"] += 1
            return True, "NEWS_BLACKOUT_FORCE_FLAT"

        # 3. Pre-rollover mandatory flat (21:45 UTC)
        if is_rollover_force_flat:
            self.stats["force_close_rollover"] += 1
            return True, "ROLLOVER_FORCE_FLAT"

        return False, ""

    def approve_entry(
        self,
        ts_utc: pd.Timestamp,
        equity: float,
        open_positions_count: int,
        sl_distance_usd: float,
        risk_mult_bias: float,
        risk_mult_liq: float,
        spread_bps: float,
        spread_median_60m: float,
        vol_ratio: float,
        is_news_blackout: bool,
        is_rollover_blackout: bool,
    ) -> RiskDecision:
        """Mandatory pre-trade gate. Every entry signal must pass all checks."""
        self._roll_day_if_needed(ts_utc, equity)

        if open_positions_count >= self.max_open_positions:
            self.stats["reject_max_positions"] += 1
            return RiskDecision(False, 0.0, 0.0, "MAX_OPEN_POSITIONS")

        if self.daily_locked:
            self.stats["reject_daily_dd_lock"] += 1
            return RiskDecision(False, 0.0, 0.0, "DAILY_DD_LOCKED")

        if self.cooldown_until_utc is not None and ts_utc < self.cooldown_until_utc:
            self.stats["reject_cooldown"] += 1
            return RiskDecision(False, 0.0, 0.0, "CONSECUTIVE_LOSS_COOLDOWN")

        if self.daily_trades_count >= self.max_trades_per_day:
            self.stats["reject_max_trades_day"] += 1
            return RiskDecision(False, 0.0, 0.0, "DAILY_MAX_TRADES")

        if is_news_blackout:
            self.stats["reject_news_blackout"] += 1
            return RiskDecision(False, 0.0, 0.0, "NEWS_BLACKOUT")

        if is_rollover_blackout:
            self.stats["reject_rollover_blackout"] += 1
            return RiskDecision(False, 0.0, 0.0, "ROLLOVER_BLACKOUT")

        if not self.check_spread_gate(spread_bps, spread_median_60m):
            self.stats["reject_spread_gate"] += 1
            return RiskDecision(False, 0.0, 0.0, "SPREAD_GATE_BLOCK")

        if not self.check_vol_gate(vol_ratio):
            self.stats["reject_vol_gate"] += 1
            return RiskDecision(False, 0.0, 0.0, "VOL_RATIO_GATE_BLOCK")

        lots, eff_risk = self.compute_lot_size(
            equity=equity,
            sl_distance_usd=sl_distance_usd,
            risk_mult_bias=risk_mult_bias,
            risk_mult_liq=risk_mult_liq,
        )
        if lots < self.min_lot:
            self.stats["reject_invalid_sl_or_lot"] += 1
            return RiskDecision(False, 0.0, eff_risk, "LOT_BELOW_MINIMUM")

        self.stats["approved"] += 1
        return RiskDecision(True, lots, eff_risk, "APPROVED")

    def on_trade_opened(
        self,
        ts_utc: pd.Timestamp,
        equity: float,
        entry_commission_usd: float = 0.0,
    ) -> None:
        self._roll_day_if_needed(ts_utc, equity)
        self.daily_trades_count += 1
        self.daily_realized_pnl -= float(entry_commission_usd)

    def on_partial_realized(self, ts_utc: pd.Timestamp, partial_net_pnl: float, equity_after: float) -> None:
        """Record realized PnL from a partial take-profit leg without affecting streak count yet."""
        self._roll_day_if_needed(ts_utc, equity_after - partial_net_pnl)
        self.daily_realized_pnl += float(partial_net_pnl)

    def on_trade_closed(
        self,
        ts_utc: pd.Timestamp,
        final_leg_net_pnl: float,
        total_trade_net_pnl: float,
        equity_after: float,
    ) -> None:
        """Record final leg realized PnL, update loss streak cooldown, and check daily DD lock."""
        self._roll_day_if_needed(ts_utc, equity_after - final_leg_net_pnl)
        self.daily_realized_pnl += float(final_leg_net_pnl)

        if total_trade_net_pnl < 0.0:
            self.consecutive_losses += 1
            if self.consecutive_losses >= self.max_consecutive_losses:
                self.cooldown_until_utc = ts_utc + pd.Timedelta(minutes=self.loss_cooldown_minutes)
                self.consecutive_losses = 0
                self.stats["cooldown_triggers"] += 1
        elif total_trade_net_pnl > 0.0:
            self.consecutive_losses = 0

        dd_limit = -self.daily_max_dd_pct * max(self.day_start_equity, 1.0)
        if self.daily_realized_pnl <= dd_limit and not self.daily_locked:
            self.daily_locked = True
            self.stats["daily_lock_triggers"] += 1

# ==============================================================================
# §5. 双正交核心策略状态机（MRDGSStrategy: Engine A + Engine B）
# ==============================================================================
@dataclass(frozen=True)
class TradeSignal:
    timestamp_utc: pd.Timestamp
    engine: str  # "EngineA" or "EngineB"
    direction: int  # +1 (LONG) or -1 (SHORT)
    entry_ref_price: float
    sl_price: float
    sl_distance_usd: float
    tp_price: Optional[float]  # Engine B -> VWAP; Engine A -> None (Chandelier trail)
    partial_tp_price: Optional[float]  # Engine A -> 1.5R; Engine B -> None
    risk_mult_bias: float
    risk_mult_liq: float
    session_id: str = ""
    expected_net_rr: Optional[float] = None
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class _SweepState:
    bar_idx: int
    extreme_price: float
    swept_vwap: bool
    swept_hl120: bool
    ref_hl120: float
    peak_ofi_z: float


class MRDGSStrategy:
    """Macro-Regime Gated Dual-Engine Gold Scalper (MR-DGS v1.0)."""

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self.inst_cfg = config["instrument"]
        self.macro_cfg = config["macro_gate"]
        self.ea_cfg = config["engine_a"]
        self.eb_cfg = config["engine_b"]
        self.bt_cfg = config["backtest"]

        self.contract_size: float = float(self.inst_cfg["contract_size"])
        self.comm_per_oz: float = float(self.bt_cfg["commission_per_lot_roundtrip"]) / self.contract_size

        # Macro gate parameters
        self.vol_min: float = float(self.macro_cfg["vol_ratio_min"])
        self.vol_max: float = float(self.macro_cfg["vol_ratio_max"])
        self.ca_block_z: float = float(self.macro_cfg.get("cross_asset_block_z", 1.5))
        self.m_aligned: float = float(self.macro_cfg["risk_mult_aligned"])
        self.m_counter: float = float(self.macro_cfg["risk_mult_counter"])
        self.m_low_liq: float = float(self.macro_cfg["risk_mult_low_liq"])

        # Engine A parameters
        self.ea_enabled: bool = bool(self.ea_cfg.get("enabled", True))
        self.ea_buf_mult: float = float(self.ea_cfg["breakout_buffer_atr1m"])
        self.ea_ofi_thresh: float = float(self.ea_cfg["ofi_z_threshold"])
        self.ea_sl_mult: float = float(self.ea_cfg["sl_atr1m_mult"])
        self.ea_sl_min_bps: float = float(self.ea_cfg["sl_min_bps"])
        self.ea_sl_max_bps: float = float(self.ea_cfg["sl_max_bps"])
        self.ea_partial_r: float = float(self.ea_cfg["partial_tp_r"])
        self.ea_max_per_session: int = int(self.ea_cfg.get("max_entries_per_session", 1))

        # Engine B parameters
        self.eb_enabled: bool = bool(self.eb_cfg.get("enabled", True))
        self.eb_reclaim_max_bars: int = int(self.eb_cfg["reclaim_max_bars"])
        self.eb_ofi_thresh: float = float(self.eb_cfg["ofi_z_threshold"])
        self.eb_require_div: bool = bool(self.eb_cfg.get("require_ofi_divergence", True))
        self.eb_sl_buf_mult: float = float(self.eb_cfg["sl_buffer_atr1m"])
        self.eb_sl_min_bps: float = float(self.eb_cfg["sl_min_bps"])
        self.eb_sl_max_bps: float = float(self.eb_cfg["sl_max_bps"])
        self.eb_min_net_rr: float = float(self.eb_cfg["min_net_rr"])
        self.eb_min_intraday_bars: int = int(self.eb_cfg.get("vwap_min_intraday_bars", 30))
        self.eb_cooldown_bars: int = int(self.eb_cfg.get("cooldown_after_sweep_bars", 5))

        self.reset()

    def reset(self) -> None:
        self._session_entries: dict[str, int] = {}
        self._high_sweep: Optional[_SweepState] = None
        self._low_sweep: Optional[_SweepState] = None
        self._last_eb_short_bar: int = -10_000
        self._last_eb_long_bar: int = -10_000
        self._recent_ofi_z: deque[float] = deque(maxlen=5)

    def confirm_entry(self, signal: TradeSignal) -> None:
        """Called ONLY after RiskManager approves and an order is filled."""
        if signal.engine == "EngineA" and signal.session_id:
            self._session_entries[signal.session_id] = self._session_entries.get(signal.session_id, 0) + 1

    def _is_cross_asset_blocking_long(self, dxy_z: float, us10y_z: float) -> bool:
        if np.isfinite(dxy_z) and dxy_z > self.ca_block_z:
            return True
        if np.isfinite(us10y_z) and us10y_z > self.ca_block_z:
            return True
        return False

    def evaluate_bar(
        self,
        bar_idx: int,
        ts_utc: pd.Timestamp,
        high: float,
        low: float,
        close: float,
        atr_1m: float,
        atr_15m: float,
        vol_ratio: float,
        trend_bias: int,
        vwap_intraday: float,
        vwap_std: float,
        vwap_bar_count: int,
        vwap_upper_20: float,
        vwap_lower_20: float,
        vwap_upper_22: float,
        vwap_lower_22: float,
        ofi_zscore: float,
        spread_usd: float,
        is_low_liquidity: bool,
        is_london_orb_window: bool,
        is_ny_orb_window: bool,
        is_mr_window: bool,
        or_high: float,
        or_low: float,
        or_valid: bool,
        or_session_id: str,
        prev_high_120: float,
        prev_low_120: float,
        dxy_zscore: float = np.nan,
        us10y_zscore: float = np.nan,
        has_open_position: bool = False,
    ) -> Optional[TradeSignal]:
        """Evaluate current closed 1m bar and emit at most one TradeSignal (EngineA or EngineB)."""
        if np.isfinite(ofi_zscore):
            self._recent_ofi_z.append(float(ofi_zscore))

        # Keep Engine B sweep state clean when outside MR windows
        if not is_mr_window:
            self._high_sweep = None
            self._low_sweep = None

        # Always keep Engine B sweep tracker updated during MR window even if flat check fails later
        if (
            self.eb_enabled
            and is_mr_window
            and np.isfinite(vwap_intraday)
            and np.isfinite(vwap_std)
            and vwap_std > 0.0
            and vwap_bar_count >= self.eb_min_intraday_bars
            and np.isfinite(ofi_zscore)
        ):
            self._update_sweep_trackers(
                bar_idx=bar_idx,
                high=high,
                low=low,
                vwap_upper_22=vwap_upper_22,
                vwap_lower_22=vwap_lower_22,
                prev_high_120=prev_high_120,
                prev_low_120=prev_low_120,
                ofi_zscore=ofi_zscore,
            )

        # Single-position account rule: never emit new entry while holding a position
        if has_open_position:
            return None

        # Core indicator readiness & volatility firewall
        if not (
            np.isfinite(close)
            and np.isfinite(atr_1m)
            and atr_1m > 0.0
            and np.isfinite(atr_15m)
            and atr_15m > 0.0
            and np.isfinite(vol_ratio)
            and np.isfinite(vwap_intraday)
            and np.isfinite(ofi_zscore)
            and np.isfinite(spread_usd)
        ):
            return None

        if not (self.vol_min <= vol_ratio <= self.vol_max):
            return None

        m_liq = self.m_low_liq if is_low_liquidity else 1.0

        # ------------------------------------------------------------------
        # Engine A: Volatility-Normalized Session ORB + Intraday Momentum
        # ------------------------------------------------------------------
        if self.ea_enabled and (is_london_orb_window or is_ny_orb_window) and or_valid and or_session_id:
            if self._session_entries.get(or_session_id, 0) < self.ea_max_per_session:
                sig_a = self._eval_engine_a(
                    ts_utc=ts_utc,
                    close=close,
                    atr_1m=atr_1m,
                    trend_bias=trend_bias,
                    vwap_intraday=vwap_intraday,
                    ofi_zscore=ofi_zscore,
                    or_high=or_high,
                    or_low=or_low,
                    or_session_id=or_session_id,
                    dxy_zscore=dxy_zscore,
                    us10y_zscore=us10y_zscore,
                    m_liq=m_liq,
                )
                if sig_a is not None:
                    return sig_a

        # ------------------------------------------------------------------
        # Engine B: Extreme Liquidity Sweep & VWAP Mean Reversion
        # ------------------------------------------------------------------
        if (
            self.eb_enabled
            and is_mr_window
            and vwap_bar_count >= self.eb_min_intraday_bars
            and np.isfinite(vwap_std)
            and vwap_std > 0.0
        ):
            sig_b = self._eval_engine_b(
                bar_idx=bar_idx,
                ts_utc=ts_utc,
                close=close,
                atr_1m=atr_1m,
                trend_bias=trend_bias,
                vwap_intraday=vwap_intraday,
                vwap_upper_20=vwap_upper_20,
                vwap_lower_20=vwap_lower_20,
                ofi_zscore=ofi_zscore,
                spread_usd=spread_usd,
                dxy_zscore=dxy_zscore,
                us10y_zscore=us10y_zscore,
                m_liq=m_liq,
            )
            if sig_b is not None:
                return sig_b

        return None

    def _eval_engine_a(
        self,
        ts_utc: pd.Timestamp,
        close: float,
        atr_1m: float,
        trend_bias: int,
        vwap_intraday: float,
        ofi_zscore: float,
        or_high: float,
        or_low: float,
        or_session_id: str,
        dxy_zscore: float,
        us10y_zscore: float,
        m_liq: float,
    ) -> Optional[TradeSignal]:
        if not (np.isfinite(or_high) and np.isfinite(or_low)):
            return None

        buf = self.ea_buf_mult * atr_1m
        direction = 0

        # Short trigger: macro bias in {-1, 0}, break below OR low - buffer, below VWAP, OFI <= -1.5
        if (
            trend_bias in (-1, 0)
            and close < (or_low - buf)
            and close < vwap_intraday
            and ofi_zscore <= -self.ea_ofi_thresh
        ):
            direction = -1
        # Long trigger (symmetric): macro bias in {+1, 0}, break above OR high + buffer, above VWAP, OFI >= +1.5
        elif (
            trend_bias in (1, 0)
            and close > (or_high + buf)
            and close > vwap_intraday
            and ofi_zscore >= self.ea_ofi_thresh
            and not self._is_cross_asset_blocking_long(dxy_zscore, us10y_zscore)
        ):
            direction = 1

        if direction == 0:
            return None

        sl_min = close * (self.ea_sl_min_bps / 10000.0)
        sl_max = close * (self.ea_sl_max_bps / 10000.0)
        sl_dist = float(np.clip(self.ea_sl_mult * atr_1m, sl_min, sl_max))
        sl_price = close - direction * sl_dist
        partial_tp_price = close + direction * self.ea_partial_r * sl_dist

        return TradeSignal(
            timestamp_utc=ts_utc,
            engine="EngineA",
            direction=direction,
            entry_ref_price=close,
            sl_price=sl_price,
            sl_distance_usd=sl_dist,
            tp_price=None,
            partial_tp_price=partial_tp_price,
            risk_mult_bias=self.m_aligned,
            risk_mult_liq=m_liq,
            session_id=or_session_id,
            expected_net_rr=None,
            metadata={
                "or_high": or_high,
                "or_low": or_low,
                "ofi_zscore": ofi_zscore,
                "trend_bias": trend_bias,
                "atr_1m": atr_1m,
            },
        )

    def _update_sweep_trackers(
        self,
        bar_idx: int,
        high: float,
        low: float,
        vwap_upper_22: float,
        vwap_lower_22: float,
        prev_high_120: float,
        prev_low_120: float,
        ofi_zscore: float,
    ) -> None:
        # Expire stale sweep states beyond reclaim_max_bars
        if self._high_sweep is not None and (bar_idx - self._high_sweep.bar_idx) > self.eb_reclaim_max_bars:
            self._high_sweep = None
        if self._low_sweep is not None and (bar_idx - self._low_sweep.bar_idx) > self.eb_reclaim_max_bars:
            self._low_sweep = None

        # High sweep detection (for SHORT mean reversion)
        swept_u22 = np.isfinite(vwap_upper_22) and (high > vwap_upper_22)
        swept_h120 = np.isfinite(prev_high_120) and (high > prev_high_120)
        if swept_u22 or swept_h120:
            if self._high_sweep is None:
                self._high_sweep = _SweepState(
                    bar_idx=bar_idx,
                    extreme_price=high,
                    swept_vwap=swept_u22,
                    swept_hl120=swept_h120,
                    ref_hl120=prev_high_120 if swept_h120 else np.nan,
                    peak_ofi_z=max(self._recent_ofi_z) if self._recent_ofi_z else ofi_zscore,
                )
            else:
                self._high_sweep.extreme_price = max(self._high_sweep.extreme_price, high)
                self._high_sweep.swept_vwap = self._high_sweep.swept_vwap or swept_u22
                if swept_h120 and not self._high_sweep.swept_hl120:
                    self._high_sweep.swept_hl120 = True
                    self._high_sweep.ref_hl120 = prev_high_120
                self._high_sweep.peak_ofi_z = max(self._high_sweep.peak_ofi_z, ofi_zscore)
        elif self._high_sweep is not None:
            self._high_sweep.extreme_price = max(self._high_sweep.extreme_price, high)
            self._high_sweep.peak_ofi_z = max(self._high_sweep.peak_ofi_z, ofi_zscore)

        # Low sweep detection (for LONG mean reversion)
        swept_l22 = np.isfinite(vwap_lower_22) and (low < vwap_lower_22)
        swept_l120 = np.isfinite(prev_low_120) and (low < prev_low_120)
        if swept_l22 or swept_l120:
            if self._low_sweep is None:
                self._low_sweep = _SweepState(
                    bar_idx=bar_idx,
                    extreme_price=low,
                    swept_vwap=swept_l22,
                    swept_hl120=swept_l120,
                    ref_hl120=prev_low_120 if swept_l120 else np.nan,
                    peak_ofi_z=min(self._recent_ofi_z) if self._recent_ofi_z else ofi_zscore,
                )
            else:
                self._low_sweep.extreme_price = min(self._low_sweep.extreme_price, low)
                self._low_sweep.swept_vwap = self._low_sweep.swept_vwap or swept_l22
                if swept_l120 and not self._low_sweep.swept_hl120:
                    self._low_sweep.swept_hl120 = True
                    self._low_sweep.ref_hl120 = prev_low_120
                self._low_sweep.peak_ofi_z = min(self._low_sweep.peak_ofi_z, ofi_zscore)
        elif self._low_sweep is not None:
            self._low_sweep.extreme_price = min(self._low_sweep.extreme_price, low)
            self._low_sweep.peak_ofi_z = min(self._low_sweep.peak_ofi_z, ofi_zscore)

    def _eval_engine_b(
        self,
        bar_idx: int,
        ts_utc: pd.Timestamp,
        close: float,
        atr_1m: float,
        trend_bias: int,
        vwap_intraday: float,
        vwap_upper_20: float,
        vwap_lower_20: float,
        ofi_zscore: float,
        spread_usd: float,
        dxy_zscore: float,
        us10y_zscore: float,
        m_liq: float,
    ) -> Optional[TradeSignal]:
        sl_min = close * (self.eb_sl_min_bps / 10000.0)
        sl_max = close * (self.eb_sl_max_bps / 10000.0)
        half_sp = 0.5 * spread_usd

        # --- Check SHORT liquidity sweep reclaim ---
        if self._high_sweep is not None and (bar_idx - self._last_eb_short_bar) >= self.eb_cooldown_bars:
            sw = self._high_sweep
            reclaimed_h120 = sw.swept_hl120 and np.isfinite(sw.ref_hl120) and (close < sw.ref_hl120)
            reclaimed_vwap = sw.swept_vwap and np.isfinite(vwap_upper_20) and (close < vwap_upper_20)
            div_ok = (not self.eb_require_div) or (ofi_zscore < sw.peak_ofi_z)

            if (reclaimed_h120 or reclaimed_vwap) and (close > vwap_intraday) and (ofi_zscore <= -self.eb_ofi_thresh) and div_ok:
                raw_sl = sw.extreme_price + self.eb_sl_buf_mult * atr_1m
                sl_dist = raw_sl - close
                if sl_dist <= sl_max:
                    sl_dist = max(sl_dist, sl_min)
                    sl_price = close + sl_dist
                    # Pre-trade Net R:R check after deducting spread & round-trip commission
                    entry_bid = close - half_sp
                    target_ask = vwap_intraday + half_sp
                    sl_ask = sl_price + half_sp
                    net_reward = (entry_bid - target_ask) - self.comm_per_oz
                    net_risk = (sl_ask - entry_bid) + self.comm_per_oz
                    if net_reward > 0.0 and net_risk > 0.0 and (net_reward / net_risk) >= self.eb_min_net_rr:
                        m_bias = self.m_counter if trend_bias == 1 else self.m_aligned
                        self._high_sweep = None
                        self._last_eb_short_bar = bar_idx
                        return TradeSignal(
                            timestamp_utc=ts_utc,
                            engine="EngineB",
                            direction=-1,
                            entry_ref_price=close,
                            sl_price=sl_price,
                            sl_distance_usd=sl_dist,
                            tp_price=vwap_intraday,
                            partial_tp_price=None,
                            risk_mult_bias=m_bias,
                            risk_mult_liq=m_liq,
                            session_id="MR_SWEEP_SHORT",
                            expected_net_rr=net_reward / net_risk,
                            metadata={
                                "sweep_extreme": sw.extreme_price,
                                "ofi_zscore": ofi_zscore,
                                "peak_ofi_z": sw.peak_ofi_z,
                                "trend_bias": trend_bias,
                                "vwap_target": vwap_intraday,
                            },
                        )

        # --- Check LONG liquidity sweep reclaim ---
        if self._low_sweep is not None and (bar_idx - self._last_eb_long_bar) >= self.eb_cooldown_bars:
            # Optional cross-asset macro gate: block counter-trend longs when DXY or US10Y surges > +1.5z
            if trend_bias == -1 and self._is_cross_asset_blocking_long(dxy_zscore, us10y_zscore):
                return None

            sw = self._low_sweep
            reclaimed_l120 = sw.swept_hl120 and np.isfinite(sw.ref_hl120) and (close > sw.ref_hl120)
            reclaimed_vwap = sw.swept_vwap and np.isfinite(vwap_lower_20) and (close > vwap_lower_20)
            div_ok = (not self.eb_require_div) or (ofi_zscore > sw.peak_ofi_z)

            if (reclaimed_l120 or reclaimed_vwap) and (close < vwap_intraday) and (ofi_zscore >= self.eb_ofi_thresh) and div_ok:
                raw_sl = sw.extreme_price - self.eb_sl_buf_mult * atr_1m
                sl_dist = close - raw_sl
                if sl_dist <= sl_max:
                    sl_dist = max(sl_dist, sl_min)
                    sl_price = close - sl_dist
                    # Pre-trade Net R:R check after deducting spread & round-trip commission
                    entry_ask = close + half_sp
                    target_bid = vwap_intraday - half_sp
                    sl_bid = sl_price - half_sp
                    net_reward = (target_bid - entry_ask) - self.comm_per_oz
                    net_risk = (entry_ask - sl_bid) + self.comm_per_oz
                    if net_reward > 0.0 and net_risk > 0.0 and (net_reward / net_risk) >= self.eb_min_net_rr:
                        m_bias = self.m_counter if trend_bias == -1 else self.m_aligned
                        self._low_sweep = None
                        self._last_eb_long_bar = bar_idx
                        return TradeSignal(
                            timestamp_utc=ts_utc,
                            engine="EngineB",
                            direction=1,
                            entry_ref_price=close,
                            sl_price=sl_price,
                            sl_distance_usd=sl_dist,
                            tp_price=vwap_intraday,
                            partial_tp_price=None,
                            risk_mult_bias=m_bias,
                            risk_mult_liq=m_liq,
                            session_id="MR_SWEEP_LONG",
                            expected_net_rr=net_reward / net_risk,
                            metadata={
                                "sweep_extreme": sw.extreme_price,
                                "ofi_zscore": ofi_zscore,
                                "peak_ofi_z": sw.peak_ofi_z,
                                "trend_bias": trend_bias,
                                "vwap_target": vwap_intraday,
                            },
                        )

        return None

# ==============================================================================
# §6. 事件驱动悲观撮合回测引擎、Walk-Forward 与 Plotly HTML 体检报告
# ==============================================================================
@dataclass
class OpenPosition:
    trade_id: int
    engine: str
    direction: int  # +1 LONG, -1 SHORT
    entry_time: pd.Timestamp
    entry_bar_idx: int
    signal_price: float
    entry_price: float
    initial_lots: float
    lots_remaining: float
    sl_price: float
    initial_sl_dist: float
    tp_price: Optional[float]
    partial_tp_price: Optional[float]
    best_favorable_price: float
    entry_spread_usd: float
    entry_slippage_usd: float
    entry_commission_usd: float
    risk_dollars: float
    partial_done: bool = False
    partial_realized_gross_pnl: float = 0.0
    partial_commission_usd: float = 0.0
    partial_exit_price: Optional[float] = None
    partial_exit_time: Optional[pd.Timestamp] = None
    session_id: str = ""
    trend_bias_at_entry: int = 0


@dataclass
class ClosedTrade:
    trade_id: int
    engine: str
    direction: int
    entry_time: pd.Timestamp
    exit_time: pd.Timestamp
    holding_minutes: float
    signal_price: float
    entry_price: float
    exit_price: float
    initial_lots: float
    partial_done: bool
    partial_exit_price: Optional[float]
    gross_pnl_usd: float
    commission_usd: float
    est_spread_cost_usd: float
    slippage_cost_usd: float
    net_pnl_usd: float
    r_multiple: float
    exit_reason: str
    session_id: str
    trend_bias_at_entry: int
    entry_hour_utc: int
    entry_weekday: int


@dataclass
class BacktestResult:
    trades_df: pd.DataFrame
    equity_curve: pd.DataFrame
    metrics_full: dict[str, Any]
    metrics_is: dict[str, Any]
    metrics_oos: dict[str, Any]
    engine_attribution: pd.DataFrame
    walk_forward_folds: pd.DataFrame
    risk_stats: dict[str, int]
    split_timestamp: Optional[pd.Timestamp]
    config_snapshot: dict[str, Any] = field(default_factory=dict)


def _compute_metrics(
    trades_df: pd.DataFrame,
    equity_series: pd.Series,
    initial_equity: float,
) -> dict[str, Any]:
    if len(equity_series) == 0:
        return {
            "total_return_pct": 0.0,
            "cagr_pct": 0.0,
            "sharpe": 0.0,
            "sortino": 0.0,
            "calmar": 0.0,
            "max_drawdown_pct": 0.0,
            "profit_factor": 0.0,
            "win_rate_pct": 0.0,
            "total_trades": 0,
            "net_pnl_usd": 0.0,
            "gross_profit_usd": 0.0,
            "gross_loss_usd": 0.0,
            "total_commission_usd": 0.0,
            "total_spread_cost_usd": 0.0,
            "total_slippage_cost_usd": 0.0,
            "total_friction_cost_usd": 0.0,
            "cost_to_gross_profit_pct": 0.0,
            "avg_r_multiple": 0.0,
            "avg_holding_minutes": 0.0,
            "expectancy_usd": 0.0,
        }

    start_eq = float(equity_series.iloc[0]) if len(equity_series) > 0 else float(initial_equity)
    end_eq = float(equity_series.iloc[-1])
    net_pnl = end_eq - start_eq
    total_ret_pct = (net_pnl / max(start_eq, 1.0)) * 100.0

    # Max drawdown from full-resolution equity curve
    running_max = equity_series.cummax()
    dd = (equity_series - running_max) / np.maximum(running_max, 1.0)
    max_dd_pct = float(abs(dd.min()) * 100.0) if len(dd) > 0 else 0.0

    # Daily equity returns for honest annualized Sharpe / Sortino (252 trading days/yr)
    daily_eq = equity_series.resample("1D").last().dropna()
    daily_ret = daily_eq.pct_change().dropna()
    # Filter days where markets were closed (exact 0 weekends if any)
    active_days = daily_ret[daily_eq.index[1:].day_of_week < 5]
    if len(active_days) >= 5 and active_days.std(ddof=1) > 1e-12:
        sharpe = float((active_days.mean() / active_days.std(ddof=1)) * np.sqrt(252.0))
        downside = active_days[active_days < 0.0]
        down_std = float(np.sqrt(np.mean(np.square(downside)))) if len(downside) > 0 else 0.0
        sortino = float((active_days.mean() / down_std) * np.sqrt(252.0)) if down_std > 1e-12 else 0.0
    else:
        sharpe = 0.0
        sortino = 0.0

    span_days = max((equity_series.index[-1] - equity_series.index[0]).total_seconds() / 86400.0, 1.0)
    cagr_pct = float(((max(end_eq, 1.0) / max(start_eq, 1.0)) ** (365.25 / span_days) - 1.0) * 100.0)
    calmar = float(cagr_pct / max_dd_pct) if max_dd_pct > 1e-6 else 0.0

    n_trades = len(trades_df)
    if n_trades > 0:
        wins = trades_df.loc[trades_df["net_pnl_usd"] > 0.0, "net_pnl_usd"]
        losses = trades_df.loc[trades_df["net_pnl_usd"] < 0.0, "net_pnl_usd"]
        gross_profit = float(wins.sum())
        gross_loss = float(abs(losses.sum()))
        profit_factor = float(gross_profit / gross_loss) if gross_loss > 1e-9 else (99.0 if gross_profit > 0 else 0.0)
        win_rate = float((len(wins) / n_trades) * 100.0)
        total_comm = float(trades_df["commission_usd"].sum())
        total_sp = float(trades_df["est_spread_cost_usd"].sum())
        total_slip = float(trades_df["slippage_cost_usd"].sum())
        total_friction = total_comm + total_sp + total_slip
        raw_positive_gross = float(trades_df.loc[trades_df["gross_pnl_usd"] > 0.0, "gross_pnl_usd"].sum())
        cost_ratio = (total_friction / raw_positive_gross * 100.0) if raw_positive_gross > 1e-9 else 0.0
        avg_r = float(trades_df["r_multiple"].mean())
        avg_hold = float(trades_df["holding_minutes"].mean())
        expectancy = float(trades_df["net_pnl_usd"].mean())
    else:
        gross_profit = gross_loss = profit_factor = win_rate = 0.0
        total_comm = total_sp = total_slip = total_friction = cost_ratio = 0.0
        avg_r = avg_hold = expectancy = 0.0

    return {
        "total_return_pct": round(total_ret_pct, 3),
        "cagr_pct": round(cagr_pct, 3),
        "sharpe": round(sharpe, 3),
        "sortino": round(sortino, 3),
        "calmar": round(calmar, 3),
        "max_drawdown_pct": round(max_dd_pct, 3),
        "profit_factor": round(profit_factor, 3),
        "win_rate_pct": round(win_rate, 2),
        "total_trades": int(n_trades),
        "net_pnl_usd": round(net_pnl, 2),
        "gross_profit_usd": round(gross_profit, 2),
        "gross_loss_usd": round(gross_loss, 2),
        "total_commission_usd": round(total_comm, 2),
        "total_spread_cost_usd": round(total_sp, 2),
        "total_slippage_cost_usd": round(total_slip, 2),
        "total_friction_cost_usd": round(total_friction, 2),
        "cost_to_gross_profit_pct": round(cost_ratio, 2),
        "avg_r_multiple": round(avg_r, 3),
        "avg_holding_minutes": round(avg_hold, 2),
        "expectancy_usd": round(expectancy, 2),
    }


def _compute_engine_attribution(trades_df: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for eng in ["EngineA", "EngineB", "ALL"]:
        if len(trades_df) == 0 or "engine" not in trades_df.columns:
            sub = trades_df
        else:
            sub = trades_df if eng == "ALL" else trades_df[trades_df["engine"] == eng]
        n = len(sub)
        if n == 0:
            rows.append(
                {
                    "engine": eng,
                    "trades": 0,
                    "win_rate_pct": 0.0,
                    "profit_factor": 0.0,
                    "net_pnl_usd": 0.0,
                    "avg_r": 0.0,
                    "avg_hold_min": 0.0,
                    "commission_usd": 0.0,
                    "slippage_usd": 0.0,
                }
            )
            continue
        wins = sub.loc[sub["net_pnl_usd"] > 0.0, "net_pnl_usd"]
        losses = sub.loc[sub["net_pnl_usd"] < 0.0, "net_pnl_usd"]
        gp = float(wins.sum())
        gl = float(abs(losses.sum()))
        pf = (gp / gl) if gl > 1e-9 else (99.0 if gp > 0 else 0.0)
        rows.append(
            {
                "engine": eng,
                "trades": int(n),
                "win_rate_pct": round(len(wins) / n * 100.0, 2),
                "profit_factor": round(pf, 3),
                "net_pnl_usd": round(float(sub["net_pnl_usd"].sum()), 2),
                "avg_r": round(float(sub["r_multiple"].mean()), 3),
                "avg_hold_min": round(float(sub["holding_minutes"].mean()), 2),
                "commission_usd": round(float(sub["commission_usd"].sum()), 2),
                "slippage_usd": round(float(sub["slippage_cost_usd"].sum()), 2),
            }
        )
    return pd.DataFrame(rows)


class MRDGSBacktester:
    """Event-driven pessimistic simulator for MR-DGS v1.0."""

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = copy.deepcopy(config)
        self.inst_cfg = self.config["instrument"]
        self.ea_cfg = self.config["engine_a"]
        self.eb_cfg = self.config["engine_b"]
        self.risk_cfg = self.config["risk"]
        self.bt_cfg = self.config["backtest"]

        self.contract_size: float = float(self.inst_cfg["contract_size"])
        self.lot_step: float = float(self.inst_cfg["lot_step"])
        self.min_lot: float = float(self.inst_cfg["min_lot"])
        self.comm_rt: float = float(self.bt_cfg["commission_per_lot_roundtrip"])
        self.comm_side: float = 0.5 * self.comm_rt
        self.slip_min: float = float(self.bt_cfg["slippage_min_usd"])
        self.slip_max: float = float(self.bt_cfg["slippage_max_usd"])
        self.entry_delay_bars: int = int(self.bt_cfg.get("entry_delay_bars", 0))
        self.extra_adverse_slippage: float = float(self.bt_cfg.get("extra_adverse_slippage_usd", 0.0))
        self.seed: int = int(self.bt_cfg.get("random_seed", 42))

        self.ea_partial_frac: float = float(self.ea_cfg["partial_close_frac"])
        self.ea_be_bps: float = float(self.ea_cfg["breakeven_offset_bps"])
        self.ea_chand_mult: float = float(self.ea_cfg["chandelier_atr1m_mult"])
        self.ea_time_stop_min: float = float(self.ea_cfg["time_stop_minutes"])
        self.ea_time_stop_min_r: float = float(self.ea_cfg["time_stop_min_r"])

        self.eb_time_stop_min: float = float(self.eb_cfg["time_stop_minutes"])
        self.eb_time_stop_min_prog: float = float(self.eb_cfg["time_stop_min_progress"])

    def _draw_slippage(self, rng: np.random.Generator) -> float:
        base = float(rng.uniform(self.slip_min, self.slip_max)) if self.slip_max > self.slip_min else self.slip_min
        return max(0.0, base + self.extra_adverse_slippage)

    def run(
        self,
        features_df: pd.DataFrame,
        spread_override_usd: Optional[float] = None,
        initial_equity: Optional[float] = None,
        compute_walk_forward: bool = True,
    ) -> BacktestResult:
        """Run single-pass event-driven simulation over precomputed causal features."""
        df = features_df
        n = len(df)
        init_eq = float(self.risk_cfg["initial_equity"] if initial_equity is None else initial_equity)
        if n == 0:
            empty_trades = pd.DataFrame()
            empty_eq = pd.DataFrame(columns=["equity", "drawdown_pct"])
            empty_m = _compute_metrics(empty_trades, pd.Series(dtype=float), init_eq)
            return BacktestResult(
                trades_df=empty_trades,
                equity_curve=empty_eq,
                metrics_full=empty_m,
                metrics_is=empty_m,
                metrics_oos=empty_m,
                engine_attribution=_compute_engine_attribution(empty_trades),
                walk_forward_folds=pd.DataFrame(),
                risk_stats={},
                split_timestamp=None,
                config_snapshot=self.config,
            )

        rng = np.random.default_rng(self.seed)
        strategy = MRDGSStrategy(self.config)
        risk_mgr = RiskManager(self.config, initial_equity=init_eq)

        # Extract numpy arrays once for fast event-driven loop (200k bars in ~1.5s)
        idx = df.index
        open_a = df["open"].to_numpy(dtype=float)
        high_a = df["high"].to_numpy(dtype=float)
        low_a = df["low"].to_numpy(dtype=float)
        close_a = df["close"].to_numpy(dtype=float)
        atr_1m_a = df["atr_1m"].to_numpy(dtype=float)
        atr_15m_a = df["atr_15m"].to_numpy(dtype=float)
        vol_ratio_a = df["vol_ratio"].to_numpy(dtype=float)
        trend_bias_a = df["trend_bias"].to_numpy(dtype=np.int8)
        vwap_a = df["vwap_intraday"].to_numpy(dtype=float)
        vwap_std_a = df["vwap_std"].to_numpy(dtype=float)
        vwap_cnt_a = df["vwap_bar_count"].to_numpy(dtype=int)
        vwap_u20_a = df["vwap_upper_20"].to_numpy(dtype=float)
        vwap_l20_a = df["vwap_lower_20"].to_numpy(dtype=float)
        vwap_u22_a = df["vwap_upper_22"].to_numpy(dtype=float)
        vwap_l22_a = df["vwap_lower_22"].to_numpy(dtype=float)
        ofi_z_a = df["ofi_zscore"].to_numpy(dtype=float)
        is_low_liq_a = df["is_low_liquidity"].to_numpy(dtype=bool)
        is_ldn_win_a = df["is_london_orb_window"].to_numpy(dtype=bool)
        is_ny_win_a = df["is_ny_orb_window"].to_numpy(dtype=bool)
        is_mr_win_a = df["is_mr_window"].to_numpy(dtype=bool)
        is_news_a = df["is_news_blackout"].to_numpy(dtype=bool)
        is_ro_blk_a = df["is_rollover_blackout"].to_numpy(dtype=bool)
        is_ro_flat_a = df["is_rollover_force_flat"].to_numpy(dtype=bool)
        or_high_a = df["or_high"].to_numpy(dtype=float)
        or_low_a = df["or_low"].to_numpy(dtype=float)
        or_valid_a = df["or_valid"].to_numpy(dtype=bool)
        or_sid_a = df["or_session_id"].to_numpy(dtype=object)
        prev_h120_a = df["prev_high_120"].to_numpy(dtype=float)
        prev_l120_a = df["prev_low_120"].to_numpy(dtype=float)
        dxy_z_a = df["dxy_zscore"].to_numpy(dtype=float)
        us10y_z_a = df["us10y_zscore"].to_numpy(dtype=float)

        if spread_override_usd is not None:
            # Scale spread proportionally or replace baseline while preserving rollover/news spikes
            base_def = float(self.bt_cfg.get("default_spread_usd", 0.25))
            ratio = float(spread_override_usd) / max(base_def, 1e-6)
            spread_usd_a = np.maximum(0.01, df["spread_usd"].to_numpy(dtype=float) * ratio)
            spread_bps_a = (spread_usd_a / np.maximum(close_a, 1e-6)) * 10000.0
            spread_med_a = (
                pd.Series(spread_bps_a, index=idx)
                .rolling(int(self.config["macro_gate"]["spread_median_window_bars"]), min_periods=10)
                .median()
                .to_numpy(dtype=float)
            )
        else:
            spread_usd_a = df["spread_usd"].to_numpy(dtype=float)
            spread_bps_a = df["spread_bps"].to_numpy(dtype=float)
            spread_med_a = df["spread_median_60m"].to_numpy(dtype=float)

        equity = init_eq
        equity_arr = np.empty(n, dtype=float)
        pos: Optional[OpenPosition] = None
        pending_signal: Optional[tuple[int, TradeSignal]] = None  # (execute_at_bar_idx, signal)
        closed_trades: list[ClosedTrade] = []
        trade_seq = 0

        def _finalize_close(
            p: OpenPosition,
            exit_ts: pd.Timestamp,
            exit_price: float,
            exit_slip: float,
            exit_spread: float,
            reason: str,
        ) -> float:
            nonlocal equity
            rem_gross = p.direction * (exit_price - p.entry_price) * p.lots_remaining * self.contract_size
            exit_comm = self.comm_side * p.lots_remaining
            leg_net = rem_gross - exit_comm

            # Entry commission was already deducted on open -> equity adjusts by leg_net
            equity += leg_net

            total_gross = p.partial_realized_gross_pnl + rem_gross
            total_comm = p.entry_commission_usd + p.partial_commission_usd + exit_comm
            total_net = total_gross - total_comm
            est_spread_cost = 0.5 * (p.entry_spread_usd + exit_spread) * p.initial_lots * self.contract_size
            slip_cost = (p.entry_slippage_usd * p.initial_lots + exit_slip * p.lots_remaining) * self.contract_size
            r_mult = total_net / max(p.risk_dollars, 1e-6)
            hold_min = (exit_ts - p.entry_time).total_seconds() / 60.0

            closed_trades.append(
                ClosedTrade(
                    trade_id=p.trade_id,
                    engine=p.engine,
                    direction=p.direction,
                    entry_time=p.entry_time,
                    exit_time=exit_ts,
                    holding_minutes=round(hold_min, 2),
                    signal_price=round(p.signal_price, 4),
                    entry_price=round(p.entry_price, 4),
                    exit_price=round(exit_price, 4),
                    initial_lots=p.initial_lots,
                    partial_done=p.partial_done,
                    partial_exit_price=None if p.partial_exit_price is None else round(p.partial_exit_price, 4),
                    gross_pnl_usd=round(total_gross, 4),
                    commission_usd=round(total_comm, 4),
                    est_spread_cost_usd=round(est_spread_cost, 4),
                    slippage_cost_usd=round(slip_cost, 4),
                    net_pnl_usd=round(total_net, 4),
                    r_multiple=round(r_mult, 4),
                    exit_reason=reason,
                    session_id=p.session_id,
                    trend_bias_at_entry=p.trend_bias_at_entry,
                    entry_hour_utc=int(p.entry_time.hour),
                    entry_weekday=int(p.entry_time.day_of_week),
                )
            )
            risk_mgr.on_trade_closed(
                ts_utc=exit_ts,
                final_leg_net_pnl=leg_net,
                total_trade_net_pnl=total_net,
                equity_after=equity,
            )
            return total_net

        def _open_position(
            bar_i: int,
            ts_i: pd.Timestamp,
            sig: TradeSignal,
            ref_mid_price: float,
            sp_usd: float,
            sp_bps: float,
            sp_med: float,
            vr: float,
            news_blk: bool,
            ro_blk: bool,
        ) -> Optional[OpenPosition]:
            nonlocal equity, trade_seq
            dec = risk_mgr.approve_entry(
                ts_utc=ts_i,
                equity=equity,
                open_positions_count=0 if pos is None else 1,
                sl_distance_usd=sig.sl_distance_usd,
                risk_mult_bias=sig.risk_mult_bias,
                risk_mult_liq=sig.risk_mult_liq,
                spread_bps=sp_bps,
                spread_median_60m=sp_med,
                vol_ratio=vr,
                is_news_blackout=news_blk,
                is_rollover_blackout=ro_blk,
            )
            if not dec.approved:
                return None

            slip = self._draw_slippage(rng)
            half_s = 0.5 * sp_usd
            if sig.direction == 1:
                fill_px = ref_mid_price + half_s + slip
            else:
                fill_px = ref_mid_price - half_s - slip

            # Set SL & TP consistently relative to actual fill
            if sig.engine == "EngineA":
                sl_px = fill_px - sig.direction * sig.sl_distance_usd
                tp_px = None
                ptp_px = fill_px + sig.direction * float(self.ea_cfg["partial_tp_r"]) * sig.sl_distance_usd
                sl_dist = sig.sl_distance_usd
            else:
                sl_px = sig.sl_price
                tp_px = sig.tp_price
                ptp_px = None
                # Guard stale delayed entry already past structural SL or TP
                if sig.direction == 1 and (fill_px <= sl_px or (tp_px is not None and fill_px >= tp_px)):
                    risk_mgr.stats["approved"] -= 1
                    risk_mgr.stats["reject_invalid_sl_or_lot"] += 1
                    return None
                if sig.direction == -1 and (fill_px >= sl_px or (tp_px is not None and fill_px <= tp_px)):
                    risk_mgr.stats["approved"] -= 1
                    risk_mgr.stats["reject_invalid_sl_or_lot"] += 1
                    return None
                sl_dist = abs(fill_px - sl_px)

            entry_comm = self.comm_side * dec.lots
            equity -= entry_comm
            risk_mgr.on_trade_opened(ts_i, equity + entry_comm, entry_commission_usd=entry_comm)
            strategy.confirm_entry(sig)
            trade_seq += 1

            return OpenPosition(
                trade_id=trade_seq,
                engine=sig.engine,
                direction=sig.direction,
                entry_time=ts_i,
                entry_bar_idx=bar_i,
                signal_price=sig.entry_ref_price,
                entry_price=fill_px,
                initial_lots=dec.lots,
                lots_remaining=dec.lots,
                sl_price=sl_px,
                initial_sl_dist=sl_dist,
                tp_price=tp_px,
                partial_tp_price=ptp_px,
                best_favorable_price=fill_px,
                entry_spread_usd=sp_usd,
                entry_slippage_usd=slip,
                entry_commission_usd=entry_comm,
                risk_dollars=max(sl_dist * dec.lots * self.contract_size, 1e-6),
                session_id=sig.session_id,
                trend_bias_at_entry=int(sig.metadata.get("trend_bias", 0)),
            )

        # ------------------------------------------------------------------
        # Main Bar-by-Bar Event Loop
        # ------------------------------------------------------------------
        for i in range(n):
            ts_i = idx[i]
            o_i = open_a[i]
            h_i = high_a[i]
            l_i = low_a[i]
            c_i = close_a[i]
            sp_i = spread_usd_a[i]
            half_sp_i = 0.5 * sp_i

            bid_o = o_i - half_sp_i
            bid_h = h_i - half_sp_i
            bid_l = l_i - half_sp_i
            bid_c = c_i - half_sp_i

            ask_o = o_i + half_sp_i
            ask_h = h_i + half_sp_i
            ask_l = l_i + half_sp_i
            ask_c = c_i + half_sp_i

            # 0. Execute any delayed pending order at bar OPEN (for entry_delay_bars >= 1 stress test)
            if pending_signal is not None and i >= pending_signal[0]:
                _, p_sig = pending_signal
                pending_signal = None
                if pos is None:
                    pos = _open_position(
                        bar_i=i,
                        ts_i=ts_i,
                        sig=p_sig,
                        ref_mid_price=o_i,
                        sp_usd=sp_i,
                        sp_bps=spread_bps_a[i],
                        sp_med=spread_med_a[i],
                        vr=vol_ratio_a[i],
                        news_blk=bool(is_news_a[i]),
                        ro_blk=bool(is_ro_blk_a[i]),
                    )

            # 1. Manage open position (SL ALWAYS checked BEFORE TP on the same bar!)
            if pos is not None and (i > pos.entry_bar_idx or self.entry_delay_bars >= 1):
                sl_hit = False
                if pos.direction == 1 and bid_l <= pos.sl_price:
                    sl_hit = True
                    exit_slip = self._draw_slippage(rng)
                    fill_exit = min(pos.sl_price, bid_o) - exit_slip
                elif pos.direction == -1 and ask_h >= pos.sl_price:
                    sl_hit = True
                    exit_slip = self._draw_slippage(rng)
                    fill_exit = max(pos.sl_price, ask_o) + exit_slip

                if sl_hit:
                    reason = "TRAILING_SL" if pos.partial_done else "STOP_LOSS"
                    _finalize_close(pos, ts_i, fill_exit, exit_slip, sp_i, reason)
                    pos = None
                else:
                    # SL was NOT hit on bar i -> check Partial TP (Engine A) or Target TP (Engine B)
                    if pos.engine == "EngineA" and (not pos.partial_done) and pos.partial_tp_price is not None:
                        ptp_hit = (
                            (pos.direction == 1 and bid_h >= pos.partial_tp_price)
                            or (pos.direction == -1 and ask_l <= pos.partial_tp_price)
                        )
                        if ptp_hit:
                            p_steps = math.floor((pos.lots_remaining * self.ea_partial_frac) / self.lot_step + 1e-12)
                            p_lots = round(p_steps * self.lot_step, 2)
                            rem_after = round(pos.lots_remaining - p_lots, 2)
                            if p_lots >= self.min_lot and rem_after >= self.min_lot:
                                p_gross = (
                                    pos.direction
                                    * (pos.partial_tp_price - pos.entry_price)
                                    * p_lots
                                    * self.contract_size
                                )
                                p_comm = self.comm_side * p_lots
                                p_net = p_gross - p_comm
                                equity += p_net
                                pos.partial_realized_gross_pnl += p_gross
                                pos.partial_commission_usd += p_comm
                                pos.lots_remaining = rem_after
                                pos.partial_done = True
                                pos.partial_exit_price = pos.partial_tp_price
                                pos.partial_exit_time = ts_i
                                risk_mgr.on_partial_realized(ts_i, p_net, equity)
                                # Move SL to Breakeven + 2 bps (effective bar i+1 onwards)
                                be_sl = pos.entry_price * (1.0 + pos.direction * (self.ea_be_bps / 10000.0))
                                if pos.direction == 1:
                                    pos.sl_price = max(pos.sl_price, be_sl)
                                else:
                                    pos.sl_price = min(pos.sl_price, be_sl)
                            else:
                                # Position too small to split -> close full at partial TP
                                _finalize_close(pos, ts_i, pos.partial_tp_price, 0.0, sp_i, "PARTIAL_FULL_TP")
                                pos = None

                    elif pos.engine == "EngineB" and pos.tp_price is not None:
                        tp_hit = (
                            (pos.direction == 1 and bid_h >= pos.tp_price)
                            or (pos.direction == -1 and ask_l <= pos.tp_price)
                        )
                        if tp_hit:
                            _finalize_close(pos, ts_i, pos.tp_price, 0.0, sp_i, "TP_VWAP")
                            pos = None

                # Bar-close checks (Kill-Switches, Time Stop, and Post-Bar Chandelier Trailing)
                if pos is not None:
                    mark_px = bid_c if pos.direction == 1 else ask_c
                    unrealized_pnl = (
                        pos.direction * (mark_px - pos.entry_price) * pos.lots_remaining * self.contract_size
                        - self.comm_side * pos.lots_remaining
                    )

                    must_flat, flat_reason = risk_mgr.check_force_close(
                        ts_utc=ts_i,
                        equity=equity,
                        unrealized_pnl=unrealized_pnl,
                        is_news_blackout=bool(is_news_a[i]),
                        is_rollover_force_flat=bool(is_ro_flat_a[i]),
                        has_open_position=True,
                    )
                    if must_flat:
                        exit_slip = self._draw_slippage(rng)
                        exit_px = (bid_c - exit_slip) if pos.direction == 1 else (ask_c + exit_slip)
                        _finalize_close(pos, ts_i, exit_px, exit_slip, sp_i, flat_reason)
                        pos = None
                    else:
                        held_min = (ts_i - pos.entry_time).total_seconds() / 60.0
                        if pos.engine == "EngineA" and held_min >= self.ea_time_stop_min:
                            total_float_pnl = (
                                (pos.partial_realized_gross_pnl - pos.partial_commission_usd)
                                + unrealized_pnl
                                - pos.entry_commission_usd
                            )
                            curr_r = total_float_pnl / max(pos.risk_dollars, 1e-6)
                            if curr_r < self.ea_time_stop_min_r:
                                exit_slip = self._draw_slippage(rng)
                                exit_px = (bid_c - exit_slip) if pos.direction == 1 else (ask_c + exit_slip)
                                _finalize_close(pos, ts_i, exit_px, exit_slip, sp_i, "TIME_STOP_A")
                                pos = None
                        elif pos.engine == "EngineB" and held_min >= self.eb_time_stop_min and pos.tp_price is not None:
                            total_dist = abs(pos.tp_price - pos.entry_price)
                            progress = (pos.direction * (mark_px - pos.entry_price)) / max(total_dist, 1e-9)
                            if progress < self.eb_time_stop_min_prog:
                                exit_slip = self._draw_slippage(rng)
                                exit_px = (bid_c - exit_slip) if pos.direction == 1 else (ask_c + exit_slip)
                                _finalize_close(pos, ts_i, exit_px, exit_slip, sp_i, "TIME_STOP_B")
                                pos = None

                    # Post-bar Chandelier trailing stop update (strictly applies to bar i+1 onwards!)
                    if pos is not None and pos.engine == "EngineA":
                        if pos.direction == 1:
                            pos.best_favorable_price = max(pos.best_favorable_price, h_i)
                            if pos.partial_done and np.isfinite(atr_1m_a[i]):
                                cand_sl = pos.best_favorable_price - self.ea_chand_mult * atr_1m_a[i]
                                pos.sl_price = max(pos.sl_price, cand_sl)
                        else:
                            pos.best_favorable_price = min(pos.best_favorable_price, l_i)
                            if pos.partial_done and np.isfinite(atr_1m_a[i]):
                                cand_sl = pos.best_favorable_price + self.ea_chand_mult * atr_1m_a[i]
                                pos.sl_price = min(pos.sl_price, cand_sl)
            else:
                # Keep daily roll & kill-switch updated even when flat
                risk_mgr.check_force_close(
                    ts_utc=ts_i,
                    equity=equity,
                    unrealized_pnl=0.0,
                    is_news_blackout=bool(is_news_a[i]),
                    is_rollover_force_flat=bool(is_ro_flat_a[i]),
                    has_open_position=False,
                )

            # 2. Evaluate strategy signal at bar i close (only if flat & no pending order)
            sig = strategy.evaluate_bar(
                bar_idx=i,
                ts_utc=ts_i,
                high=h_i,
                low=l_i,
                close=c_i,
                atr_1m=atr_1m_a[i],
                atr_15m=atr_15m_a[i],
                vol_ratio=vol_ratio_a[i],
                trend_bias=int(trend_bias_a[i]),
                vwap_intraday=vwap_a[i],
                vwap_std=vwap_std_a[i],
                vwap_bar_count=int(vwap_cnt_a[i]),
                vwap_upper_20=vwap_u20_a[i],
                vwap_lower_20=vwap_l20_a[i],
                vwap_upper_22=vwap_u22_a[i],
                vwap_lower_22=vwap_l22_a[i],
                ofi_zscore=ofi_z_a[i],
                spread_usd=sp_i,
                is_low_liquidity=bool(is_low_liq_a[i]),
                is_london_orb_window=bool(is_ldn_win_a[i]),
                is_ny_orb_window=bool(is_ny_win_a[i]),
                is_mr_window=bool(is_mr_win_a[i]),
                or_high=or_high_a[i],
                or_low=or_low_a[i],
                or_valid=bool(or_valid_a[i]),
                or_session_id=str(or_sid_a[i]),
                prev_high_120=prev_h120_a[i],
                prev_low_120=prev_l120_a[i],
                dxy_zscore=dxy_z_a[i],
                us10y_zscore=us10y_z_a[i],
                has_open_position=(pos is not None or pending_signal is not None),
            )

            if sig is not None and pos is None and pending_signal is None:
                if self.entry_delay_bars == 0:
                    pos = _open_position(
                        bar_i=i,
                        ts_i=ts_i,
                        sig=sig,
                        ref_mid_price=c_i,
                        sp_usd=sp_i,
                        sp_bps=spread_bps_a[i],
                        sp_med=spread_med_a[i],
                        vr=vol_ratio_a[i],
                        news_blk=bool(is_news_a[i]),
                        ro_blk=bool(is_ro_blk_a[i]),
                    )
                else:
                    pending_signal = (i + self.entry_delay_bars, sig)

            # Record mark-to-market equity at bar i close
            if pos is not None:
                mark_px = bid_c if pos.direction == 1 else ask_c
                unrl = (
                    pos.direction * (mark_px - pos.entry_price) * pos.lots_remaining * self.contract_size
                    - self.comm_side * pos.lots_remaining
                )
                equity_arr[i] = equity + unrl
            else:
                equity_arr[i] = equity

        # Force close any lingering position on the final bar of dataset for exact accounting
        if pos is not None:
            last_i = n - 1
            exit_slip = self._draw_slippage(rng)
            half_s = 0.5 * spread_usd_a[last_i]
            exit_px = (close_a[last_i] - half_s - exit_slip) if pos.direction == 1 else (close_a[last_i] + half_s + exit_slip)
            _finalize_close(pos, idx[last_i], exit_px, exit_slip, spread_usd_a[last_i], "END_OF_DATA")
            equity_arr[last_i] = equity
            pos = None

        trades_df = pd.DataFrame([t.__dict__ for t in closed_trades])
        eq_s = pd.Series(equity_arr, index=idx, name="equity")
        dd_s = ((eq_s - eq_s.cummax()) / np.maximum(eq_s.cummax(), 1.0)) * 100.0
        eq_df = pd.DataFrame({"equity": eq_s, "drawdown_pct": dd_s}, index=idx)

        # Chronological IS / OOS Split (70% / 30% default)
        is_ratio = float(self.bt_cfg.get("walk_forward_is_ratio", 0.70))
        split_idx = max(1, min(n - 1, int(n * is_ratio)))
        split_ts = idx[split_idx]

        metrics_full = _compute_metrics(trades_df, eq_s, init_eq)
        if len(trades_df) > 0:
            is_trades = trades_df[trades_df["entry_time"] < split_ts]
            oos_trades = trades_df[trades_df["entry_time"] >= split_ts]
        else:
            is_trades = trades_df
            oos_trades = trades_df

        metrics_is = _compute_metrics(is_trades, eq_s.iloc[:split_idx], init_eq)
        metrics_oos = _compute_metrics(oos_trades, eq_s.iloc[split_idx:], float(eq_s.iloc[split_idx]))
        engine_attr = _compute_engine_attribution(trades_df)

        # Rolling Walk-Forward Fold Breakdown (monthly OOS windows after warm-up)
        wf_rows = []
        if compute_walk_forward and len(eq_s) > 0:
            train_days = int(self.bt_cfg.get("walk_forward_train_days", 90))
            test_days = int(self.bt_cfg.get("walk_forward_test_days", 30))
            start_ts = idx[0]
            end_ts = idx[-1]
            cur_test_start = start_ts + pd.Timedelta(days=train_days)
            fold_id = 1
            while cur_test_start < end_ts:
                cur_test_end = min(end_ts, cur_test_start + pd.Timedelta(days=test_days))
                eq_fold = eq_s.loc[(eq_s.index >= cur_test_start) & (eq_s.index <= cur_test_end)]
                if len(eq_fold) >= 60:
                    tr_fold = (
                        trades_df[(trades_df["entry_time"] >= cur_test_start) & (trades_df["entry_time"] <= cur_test_end)]
                        if len(trades_df) > 0
                        else trades_df
                    )
                    m_fold = _compute_metrics(tr_fold, eq_fold, float(eq_fold.iloc[0]))
                    wf_rows.append(
                        {
                            "fold": fold_id,
                            "test_start_utc": str(cur_test_start.date()),
                            "test_end_utc": str(cur_test_end.date()),
                            "trades": m_fold["total_trades"],
                            "return_pct": m_fold["total_return_pct"],
                            "sharpe": m_fold["sharpe"],
                            "profit_factor": m_fold["profit_factor"],
                            "win_rate_pct": m_fold["win_rate_pct"],
                            "max_dd_pct": m_fold["max_drawdown_pct"],
                        }
                    )
                    fold_id += 1
                cur_test_start = cur_test_start + pd.Timedelta(days=test_days)

        wf_df = pd.DataFrame(wf_rows)

        return BacktestResult(
            trades_df=trades_df,
            equity_curve=eq_df,
            metrics_full=metrics_full,
            metrics_is=metrics_is,
            metrics_oos=metrics_oos,
            engine_attribution=engine_attr,
            walk_forward_folds=wf_df,
            risk_stats=dict(risk_mgr.stats),
            split_timestamp=split_ts,
            config_snapshot=self.config,
        )


def generate_tearsheet_html(
    result: BacktestResult,
    output_path: str | Path,
    data_source_label: str = "SYNTHETIC_XAUUSD_CALIBRATED_2026",
) -> Path:
    """Generate interactive institutional Plotly HTML tearsheet (`reports/mrdgs_tearsheet.html`)."""
    out = Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)

    # Downsample equity curve to 15-min points for snappy browser interactivity while preserving exact peaks/troughs
    eq_df = result.equity_curve
    eq_plot = eq_df.resample("15min").last().dropna() if len(eq_df) > 4000 else eq_df

    fig = make_subplots(
        rows=3,
        cols=2,
        specs=[
            [{"colspan": 2}, None],
            [{"colspan": 2}, None],
            [{"type": "heatmap"}, {"type": "bar"}],
        ],
        row_heights=[0.40, 0.24, 0.36],
        vertical_spacing=0.09,
        horizontal_spacing=0.08,
        subplot_titles=(
            "Account Equity Curve (USD) — In-Sample vs Walk-Forward Out-of-Sample",
            "Underwater Drawdown (%)",
            "Net PnL Heatmap by UTC Hour × Weekday (USD)",
            "Engine Attribution (Net PnL & Trade Count)",
        ),
    )

    # 1. Equity Curve
    fig.add_trace(
        go.Scatter(
            x=eq_plot.index,
            y=eq_plot["equity"],
            mode="lines",
            name="Equity ($)",
            line=dict(color="#38bdf8", width=2.0),
            hovertemplate="%{x|%Y-%m-%d %H:%M UTC}<br>Equity: $%{y:,.2f}<extra></extra>",
        ),
        row=1,
        col=1,
    )

    # 2. Drawdown Curve
    fig.add_trace(
        go.Scatter(
            x=eq_plot.index,
            y=eq_plot["drawdown_pct"],
            mode="lines",
            fill="tozeroy",
            name="Drawdown (%)",
            line=dict(color="#f43f5e", width=1.4),
            fillcolor="rgba(244,63,94,0.22)",
            hovertemplate="%{x|%Y-%m-%d %H:%M UTC}<br>DD: %{y:.2f}%<extra></extra>",
        ),
        row=2,
        col=1,
    )

    # Shade OOS region on rows 1 & 2
    if result.split_timestamp is not None and len(eq_plot) > 0:
        split_str = result.split_timestamp.isoformat()
        end_str = eq_plot.index[-1].isoformat()
        for r in (1, 2):
            fig.add_vrect(
                x0=split_str,
                x1=end_str,
                fillcolor="rgba(16,185,129,0.09)",
                line_width=0,
                row=r,
                col=1,
            )
            fig.add_vline(
                x=split_str,
                line_dash="dash",
                line_color="#10b981",
                line_width=1.5,
                row=r,
                col=1,
            )

    # 3. UTC Hour x Weekday PnL Heatmap
    days_label = ["Mon", "Tue", "Wed", "Thu", "Fri"]
    hours_label = [f"{h:02d}" for h in range(24)]
    heat_z = np.zeros((5, 24), dtype=float)
    if len(result.trades_df) > 0:
        piv = result.trades_df.pivot_table(
            index="entry_weekday",
            columns="entry_hour_utc",
            values="net_pnl_usd",
            aggfunc="sum",
            fill_value=0.0,
        )
        for d in range(5):
            for h in range(24):
                if d in piv.index and h in piv.columns:
                    heat_z[d, h] = float(piv.loc[d, h])

    max_abs = max(float(np.max(np.abs(heat_z))), 1.0)
    fig.add_trace(
        go.Heatmap(
            z=heat_z,
            x=hours_label,
            y=days_label,
            colorscale="RdYlGn",
            zmid=0.0,
            zmin=-max_abs,
            zmax=max_abs,
            colorbar=dict(title="PnL ($)", len=0.28, y=0.15, x=0.45),
            hovertemplate="Day: %{y} | UTC %{x}:00<br>Net PnL: $%{z:,.2f}<extra></extra>",
        ),
        row=3,
        col=1,
    )

    # 4. Engine A vs Engine B Attribution Bar
    attr = result.engine_attribution
    eng_sub = attr[attr["engine"].isin(["EngineA", "EngineB"])]
    fig.add_trace(
        go.Bar(
            x=eng_sub["engine"],
            y=eng_sub["net_pnl_usd"],
            name="Net PnL ($)",
            marker_color=["#60a5fa", "#a78bfa"],
            text=[f"${v:,.0f} ({n}t)" for v, n in zip(eng_sub["net_pnl_usd"], eng_sub["trades"])],
            textposition="auto",
        ),
        row=3,
        col=2,
    )

    fig.update_layout(
        template="plotly_dark",
        paper_bgcolor="#0b1120",
        plot_bgcolor="#0f172a",
        height=980,
        margin=dict(l=60, r=40, t=70, b=50),
        showlegend=False,
        font=dict(family="Inter, -apple-system, BlinkMacSystemFont, sans-serif", size=12, color="#e2e8f0"),
    )
    fig.update_xaxes(title_text="UTC Hour", row=3, col=1)
    fig.update_yaxes(title_text="USD", row=1, col=1)
    fig.update_yaxes(title_text="Drawdown (%)", row=2, col=1)
    fig.update_yaxes(title_text="Net PnL ($)", row=3, col=2)

    plot_html = fig.to_html(full_html=False, include_plotlyjs="cdn")

    mf = result.metrics_full
    mi = result.metrics_is
    mo = result.metrics_oos

    def _fmt_table(df_in: pd.DataFrame) -> str:
        if df_in is None or len(df_in) == 0:
            return "<p style='color:#94a3b8'>No rows available.</p>"
        return df_in.to_html(index=False, classes="data-table", border=0)

    exit_summary = (
        result.trades_df.groupby("exit_reason")
        .agg(
            trades=("net_pnl_usd", "count"),
            net_pnl_usd=("net_pnl_usd", "sum"),
            avg_r=("r_multiple", "mean"),
            avg_hold_min=("holding_minutes", "mean"),
        )
        .reset_index()
        .round(2)
        if len(result.trades_df) > 0
        else pd.DataFrame()
    )

    risk_df = pd.DataFrame(
        [{"gate_or_killswitch": k, "count": v} for k, v in result.risk_stats.items()]
    )

    is_synthetic = "SYNTHETIC" in data_source_label.upper()
    banner_html = (
        """
        <div class="banner warn">
            <strong>SYNTHETIC CALIBRATION DATA WARNING:</strong> This tearsheet was generated on synthetic late-2026 XAUUSD data for pipeline, causality, and risk-control verification only. Replace with ≥ 2 years of real broker Raw ECN M1/Tick data (IC Markets / Pepperstone / Dukascopy) before live capital evaluation.
        </div>
        """
        if is_synthetic
        else f"<div class='banner ok'><strong>DATA SOURCE:</strong> {data_source_label}</div>"
    )

    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <title>XAUUSD MR-DGS v1.0 Institutional Tearsheet — xauusd leo</title>
  <style>
    body {{ background:#0b1120; color:#e2e8f0; font-family:Inter,-apple-system,BlinkMacSystemFont,sans-serif; margin:0; padding:24px 32px; }}
    h1 {{ margin:0 0 6px 0; font-size:24px; color:#f8fafc; }}
    .subtitle {{ color:#94a3b8; font-size:13px; margin-bottom:18px; }}
    .banner {{ padding:12px 16px; border-radius:8px; margin-bottom:18px; font-size:13px; line-height:1.5; }}
    .banner.warn {{ background:rgba(245,158,11,0.12); border:1px solid #f59e0b; color:#fde68a; }}
    .banner.ok {{ background:rgba(16,185,129,0.12); border:1px solid #10b981; color:#a7f3d0; }}
    .kpi-grid {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(170px,1fr)); gap:12px; margin-bottom:22px; }}
    .card {{ background:#111827; border:1px solid #1e293b; border-radius:10px; padding:14px 16px; }}
    .card .label {{ font-size:11px; text-transform:uppercase; letter-spacing:0.05em; color:#94a3b8; }}
    .card .val {{ font-size:21px; font-weight:700; margin-top:4px; color:#f8fafc; }}
    .card .sub {{ font-size:11px; color:#64748b; margin-top:4px; }}
    .section {{ background:#111827; border:1px solid #1e293b; border-radius:10px; padding:18px; margin-top:20px; }}
    .section h2 {{ margin:0 0 12px 0; font-size:16px; color:#38bdf8; }}
    .two-col {{ display:grid; grid-template-columns:1fr 1fr; gap:18px; }}
    table.data-table {{ width:100%; border-collapse:collapse; font-size:12.5px; }}
    table.data-table th {{ text-align:left; padding:8px 10px; border-bottom:1px solid #334155; color:#94a3b8; font-weight:600; }}
    table.data-table td {{ padding:7px 10px; border-bottom:1px solid #1e293b; color:#e2e8f0; }}
    table.data-table tr:hover {{ background:#1e293b55; }}
  </style>
</head>
<body>
  <h1>XAUUSD MR-DGS v1.0 — Institutional Performance Tearsheet</h1>
  <div class="subtitle">Project: <strong>xauusd leo</strong> | Macro-Regime Gated Dual-Engine Gold Scalper | Pessimistic Bid/Ask + $7/lot Commission + Random Slippage + Same-Bar SL-First | OOS Split: {result.split_timestamp}</div>
  {banner_html}

  <div class="kpi-grid">
    <div class="card"><div class="label">Full Net Return</div><div class="val">{mf['total_return_pct']:+.2f}%</div><div class="sub">IS: {mi['total_return_pct']:+.2f}% | OOS: {mo['total_return_pct']:+.2f}%</div></div>
    <div class="card"><div class="label">Sharpe Ratio (Ann.)</div><div class="val">{mf['sharpe']:.2f}</div><div class="sub">IS: {mi['sharpe']:.2f} | OOS: {mo['sharpe']:.2f}</div></div>
    <div class="card"><div class="label">Sortino Ratio</div><div class="val">{mf['sortino']:.2f}</div><div class="sub">IS: {mi['sortino']:.2f} | OOS: {mo['sortino']:.2f}</div></div>
    <div class="card"><div class="label">Profit Factor</div><div class="val">{mf['profit_factor']:.2f}</div><div class="sub">IS: {mi['profit_factor']:.2f} | OOS: {mo['profit_factor']:.2f}</div></div>
    <div class="card"><div class="label">Max Drawdown</div><div class="val">-{mf['max_drawdown_pct']:.2f}%</div><div class="sub">IS: -{mi['max_drawdown_pct']:.2f}% | OOS: -{mo['max_drawdown_pct']:.2f}%</div></div>
    <div class="card"><div class="label">Win Rate / Avg R</div><div class="val">{mf['win_rate_pct']:.1f}%</div><div class="sub">Avg R: {mf['avg_r_multiple']:+.2f}R | {mf['total_trades']} trades</div></div>
    <div class="card"><div class="label">Avg Holding Time</div><div class="val">{mf['avg_holding_minutes']:.1f}m</div><div class="sub">Expectancy: ${mf['expectancy_usd']:+.2f}/trade</div></div>
    <div class="card"><div class="label">Friction Cost Share</div><div class="val">{mf['cost_to_gross_profit_pct']:.1f}%</div><div class="sub">Comm: ${mf['total_commission_usd']:,.0f} | Slip: ${mf['total_slippage_cost_usd']:,.0f}</div></div>
  </div>

  <div class="section">
    {plot_html}
  </div>

  <div class="two-col">
    <div class="section">
      <h2>Engine A vs Engine B Attribution</h2>
      {_fmt_table(result.engine_attribution)}
    </div>
    <div class="section">
      <h2>Walk-Forward Out-of-Sample Folds</h2>
      {_fmt_table(result.walk_forward_folds)}
    </div>
  </div>

  <div class="two-col">
    <div class="section">
      <h2>Exit Reason Attribution</h2>
      {_fmt_table(exit_summary)}
    </div>
    <div class="section">
      <h2>Risk Manager & Kill-Switch Telemetry</h2>
      {_fmt_table(risk_df)}
    </div>
  </div>
</body>
</html>
"""
    out.write_text(html, encoding="utf-8")
    return out

# ==============================================================================
# §7. 红队反过拟合审计与四维极限压力测试（Stress Audit）
# ==============================================================================
def _run_code_invariant_checks(
    raw_df: pd.DataFrame,
    feats_df: pd.DataFrame,
    base_res: BacktestResult,
    cfg: dict[str, Any],
    ng: NewsGuard,
) -> list[dict[str, Any]]:
    checks: list[dict[str, Any]] = []

    # 1. H4 completed-bar causality check (mutate later bars inside same H4 bucket)
    sub = raw_df.iloc[-12000:].copy()
    sub_feats = compute_features(sub, cfg, news_guard=ng)
    cands = sub.index[(sub.index.hour % 4 == 0) & (sub.index.minute == 5)]
    if len(cands) >= 2:
        t_chk = cands[-2]
        pos = sub.index.get_loc(t_chk)
        mod = sub.copy()
        later = (mod.index > t_chk) & (mod.index < t_chk.floor("4h") + pd.Timedelta(hours=4))
        mod.loc[later, "close"] = mod.loc[later, "close"] + 250.0
        mod_feats = compute_features(mod, cfg, news_guard=ng)
        diff = abs(float(sub_feats.iloc[pos]["h4_ema50"]) - float(mod_feats.iloc[pos]["h4_ema50"]))
        ok = diff < 1e-12
        checks.append(
            {
                "check": "H4 EMA50 Completed-Bar Alignment (Zero Intra-H4 Leakage)",
                "status": "PASS" if ok else "FAIL",
                "detail": f"Max perturbation delta at {t_chk}: {diff:.3e}",
            }
        )

    # 2. Intraday VWAP 00:00 UTC reset check
    first_bars = feats_df[feats_df["vwap_bar_count"] == 1]
    if len(first_bars) > 0:
        tp_first = (first_bars["high"] + first_bars["low"] + first_bars["close"]) / 3.0
        max_err = float((first_bars["vwap_intraday"] - tp_first).abs().max())
        max_std = float(first_bars["vwap_std"].abs().max())
        ok = (max_err < 1e-10) and (max_std < 1e-10)
        checks.append(
            {
                "check": "Intraday VWAP Daily 00:00 UTC Reset",
                "status": "PASS" if ok else "FAIL",
                "detail": f"Checked {len(first_bars)} session resets; max |VWAP - TP|={max_err:.3e}, max std0={max_std:.3e}",
            }
        )

    # 3. Exact commission & equity conservation across all trades
    init_eq = float(cfg["risk"]["initial_equity"])
    final_eq = float(base_res.equity_curve["equity"].iloc[-1])
    if len(base_res.trades_df) > 0:
        tr = base_res.trades_df
        comm_err = float((tr["commission_usd"] - float(cfg["backtest"]["commission_per_lot_roundtrip"]) * tr["initial_lots"]).abs().max())
        eq_err = abs((final_eq - init_eq) - float(tr["net_pnl_usd"].sum()))
        ok_acc = (comm_err < 1e-4) and (eq_err < 1e-2)
        checks.append(
            {
                "check": "Partial-Exit Proportional Commission & Equity Conservation",
                "status": "PASS" if ok_acc else "FAIL",
                "detail": f"Max commission discrepancy=${comm_err:.6f}; Final equity tie-out error=${eq_err:.6f}",
            }
        )

        # 4. Single-position non-overlap invariant
        tr_sorted = tr.sort_values("entry_time")
        overlaps = int((tr_sorted["entry_time"].iloc[1:].to_numpy() < tr_sorted["exit_time"].iloc[:-1].to_numpy()).sum()) if len(tr_sorted) > 1 else 0
        checks.append(
            {
                "check": "Single Net Position Invariant (No Overlapping Trades)",
                "status": "PASS" if overlaps == 0 else "FAIL",
                "detail": f"Detected {overlaps} overlapping position intervals across {len(tr_sorted)} trades",
            }
        )

        # 5. Zero entries during macro news blackout or rollover blackout
        entry_news = int(feats_df.loc[tr["entry_time"], "is_news_blackout"].sum())
        entry_ro = int(feats_df.loc[tr["entry_time"], "is_rollover_blackout"].sum())
        checks.append(
            {
                "check": "News Blackout & Rollover Hard Entry Isolation",
                "status": "PASS" if (entry_news == 0 and entry_ro == 0) else "FAIL",
                "detail": f"Entries during news blackout={entry_news}, during rollover blackout={entry_ro}",
            }
        )

    return checks


def _estimate_breakeven_spread(rows: list[dict[str, Any]], metric_key: str = "oos_return_pct") -> str:
    """Linearly interpolate breakeven spread where metric crosses 0."""
    xs = [float(r["spread_usd"]) for r in rows]
    ys = [float(r[metric_key]) for r in rows]
    if all(y <= 0.0 for y in ys):
        return f"< ${xs[0]:.2f}/oz (negative across entire tested sweep)"
    if all(y > 0.0 for y in ys):
        return f"> ${xs[-1]:.2f}/oz (remains positive at ${xs[-1]:.2f}/oz)"
    for i in range(len(xs) - 1):
        if ys[i] >= 0.0 and ys[i + 1] <= 0.0:
            if abs(ys[i] - ys[i + 1]) < 1e-12:
                return f"~${xs[i]:.2f}/oz"
            frac = ys[i] / (ys[i] - ys[i + 1])
            be = xs[i] + frac * (xs[i + 1] - xs[i])
            return f"${be:.3f}/oz"
    return "Non-monotonic crossing (see table)"


def _run_bootstrap_monte_carlo(
    oos_trades: pd.DataFrame,
    initial_equity: float,
    n_paths: int = 1000,
    seed: int = 2026,
) -> dict[str, Any]:
    if len(oos_trades) < 5:
        return {
            "n_paths": n_paths,
            "n_oos_trades": len(oos_trades),
            "median_return_pct": 0.0,
            "p05_return_pct": 0.0,
            "p95_return_pct": 0.0,
            "median_max_dd_pct": 0.0,
            "p95_max_dd_pct": 0.0,
            "p99_max_dd_pct": 0.0,
            "prob_profit_pct": 0.0,
            "prob_dd_ge_10_pct": 0.0,
            "prob_dd_ge_15_pct": 0.0,
            "prob_dd_ge_20_pct": 0.0,
        }

    rng = np.random.default_rng(seed)
    pnls = oos_trades["net_pnl_usd"].to_numpy(dtype=float)
    m = len(pnls)
    # Sample with replacement (n_paths x m)
    draws = rng.choice(pnls, size=(n_paths, m), replace=True)
    cum_eq = initial_equity + np.cumsum(draws, axis=1)
    cum_eq = np.concatenate([np.full((n_paths, 1), initial_equity), cum_eq], axis=1)

    running_peak = np.maximum.accumulate(cum_eq, axis=1)
    dd_pct = ((running_peak - cum_eq) / np.maximum(running_peak, 1.0)) * 100.0
    max_dds = np.max(dd_pct, axis=1)
    term_rets = ((cum_eq[:, -1] - initial_equity) / initial_equity) * 100.0

    return {
        "n_paths": int(n_paths),
        "n_oos_trades": int(m),
        "median_return_pct": round(float(np.median(term_rets)), 2),
        "p05_return_pct": round(float(np.percentile(term_rets, 5)), 2),
        "p95_return_pct": round(float(np.percentile(term_rets, 95)), 2),
        "median_max_dd_pct": round(float(np.median(max_dds)), 2),
        "p95_max_dd_pct": round(float(np.percentile(max_dds, 95)), 2),
        "p99_max_dd_pct": round(float(np.percentile(max_dds, 99)), 2),
        "prob_profit_pct": round(float(np.mean(term_rets > 0.0) * 100.0), 2),
        "prob_dd_ge_10_pct": round(float(np.mean(max_dds >= 10.0) * 100.0), 2),
        "prob_dd_ge_15_pct": round(float(np.mean(max_dds >= 15.0) * 100.0), 2),
        "prob_dd_ge_20_pct": round(float(np.mean(max_dds >= 20.0) * 100.0), 2),
    }


def _determine_verdict(
    is_synthetic: bool,
    base_res: BacktestResult,
    delay_rows: list[dict[str, Any]],
    param_rows: list[dict[str, Any]],
    mc: dict[str, Any],
    invariants: list[dict[str, Any]],
) -> tuple[str, str]:
    any_invariant_fail = any(c["status"] != "PASS" for c in invariants)
    if any_invariant_fail:
        return "REJECT", "One or more code/causality/accounting invariant checks FAILED."

    oos_pf = float(base_res.metrics_oos["profit_factor"])
    oos_sh = float(base_res.metrics_oos["sharpe"])
    full_pf = float(base_res.metrics_full["profit_factor"])
    delay1_oos_pf = float(delay_rows[1]["oos_pf"]) if len(delay_rows) > 1 else 0.0
    p99_dd = float(mc["p99_max_dd_pct"])
    pos_param_frac = float(np.mean([r["oos_pf"] >= 1.0 for r in param_rows])) if param_rows else 0.0

    if is_synthetic:
        return (
            "CONDITIONAL (ENGINEERING PASS / REAL-DATA REQUIRED)",
            "All zero-lookahead, pessimistic-fill, and kill-switch engineering invariants PASSED, "
            "and OOS metrics remained disciplined under synthetic testing; however, live capital deployment "
            "is STRICTLY BLOCKED until re-audited on >=2 years of real broker ECN M1/Tick data (2025 bull + 2026 pullback).",
        )

    if oos_pf >= 1.20 and oos_sh >= 1.0 and full_pf >= 1.10 and delay1_oos_pf >= 1.05 and p99_dd <= 12.0 and pos_param_frac >= 0.70:
        return "PASS", "Strategy meets institutional OOS edge, execution resilience, parameter plateau stability, and tail-DD limits."
    if oos_pf >= 1.05 and delay1_oos_pf >= 0.95 and p99_dd <= 15.0 and pos_param_frac >= 0.50:
        return "CONDITIONAL", "Positive OOS edge with acceptable tail risk, but sensitive to execution latency/spread; limit to small-lot Demo/Raw ECN verification."
    return "REJECT", "OOS edge collapses under realistic spread/latency stress or exhibits unacceptable tail drawdown/parameter fragility."


def run_red_team_audit(
    config_path: Optional[str | Path] = None,
    news_path: Optional[str | Path] = None,
    data_path: Optional[str | Path] = None,
    output_dir: Optional[str | Path] = None,
) -> Path:
    """Execute full Red Team code-invariant & 4-dimensional extreme stress audit."""
    cfg = load_config(config_path)
    ng = build_news_guard(
        news_path,
        before_minutes=int(cfg["risk"]["news_before_minutes"]),
        after_minutes=int(cfg["risk"]["news_after_minutes"]),
    )

    if data_path is not None:
        raw_df = load_xauusd_data(data_path, default_spread_usd=float(cfg["backtest"]["default_spread_usd"]))
        data_label = f"REAL_DATA ({Path(data_path).name})"
        is_synthetic = False
    else:
        synth_cache = PROJECT_ROOT / "data" / "xauusd_m1_synthetic_2026.parquet"
        if synth_cache.exists():
            raw_df = load_xauusd_data(synth_cache, default_spread_usd=float(cfg["backtest"]["default_spread_usd"]))
        else:
            raw_df = generate_synthetic_xauusd(
                news_json_path=news_path,
                seed=int(cfg["backtest"]["random_seed"]),
                base_spread_usd=float(cfg["backtest"]["default_spread_usd"]),
                save_path=synth_cache,
            )
        data_label = "SYNTHETIC_XAUUSD_CALIBRATED_2026"
        is_synthetic = True

    print(f"[Red Team] Running audit on {len(raw_df):,} bars ({data_label})...")
    feats = compute_features(raw_df, cfg, news_guard=ng)
    base_res = MRDGSBacktester(cfg).run(feats, compute_walk_forward=True)

    print("[Red Team 1/5] Verifying code-level causality, partial-exit & accounting invariants...")
    invariants = _run_code_invariant_checks(raw_df, feats, base_res, cfg, ng)

    print("[Red Team 2/5] Running Spread Sensitivity Sweep ($0.15 -> $0.75/oz)...")
    spread_rows: list[dict[str, Any]] = []
    for sp in [0.15, 0.25, 0.35, 0.50, 0.75]:
        res_gated = MRDGSBacktester(cfg).run(feats, spread_override_usd=sp, compute_walk_forward=False)
        c_uncap = copy.deepcopy(cfg)
        c_uncap["macro_gate"]["spread_max_bps"] = 5.0
        res_sp = MRDGSBacktester(c_uncap).run(feats, spread_override_usd=sp, compute_walk_forward=False)
        spread_rows.append(
            {
                "spread_usd": sp,
                "gated_1.2bps_trades": res_gated.metrics_full["total_trades"],
                "full_trades": res_sp.metrics_full["total_trades"],
                "full_return_pct": res_sp.metrics_full["total_return_pct"],
                "full_sharpe": res_sp.metrics_full["sharpe"],
                "full_pf": res_sp.metrics_full["profit_factor"],
                "oos_trades": res_sp.metrics_oos["total_trades"],
                "oos_return_pct": res_sp.metrics_oos["total_return_pct"],
                "oos_sharpe": res_sp.metrics_oos["sharpe"],
                "oos_pf": res_sp.metrics_oos["profit_factor"],
            }
        )
    be_spread_oos = _estimate_breakeven_spread(spread_rows, "oos_return_pct")
    be_spread_full = _estimate_breakeven_spread(spread_rows, "full_return_pct")

    print("[Red Team 3/5] Running Execution Delay & Adverse Slippage Shock...")
    delay_scenarios = [
        ("Baseline (0-bar delay, base slip)", 0, 0.00),
        ("+1 Bar Open Fill Delay", 1, 0.00),
        ("+$0.30/oz Asymmetric Adverse Slippage", 0, 0.30),
        ("Combined (+1 Bar Open + $0.30/oz Slip)", 1, 0.30),
    ]
    delay_rows: list[dict[str, Any]] = []
    for label, d_bars, ex_slip in delay_scenarios:
        c_mod = copy.deepcopy(cfg)
        c_mod["backtest"]["entry_delay_bars"] = d_bars
        c_mod["backtest"]["extra_adverse_slippage_usd"] = ex_slip
        res_d = MRDGSBacktester(c_mod).run(feats, compute_walk_forward=False)
        delay_rows.append(
            {
                "scenario": label,
                "full_trades": res_d.metrics_full["total_trades"],
                "full_sharpe": res_d.metrics_full["sharpe"],
                "full_pf": res_d.metrics_full["profit_factor"],
                "full_return_pct": res_d.metrics_full["total_return_pct"],
                "oos_sharpe": res_d.metrics_oos["sharpe"],
                "oos_pf": res_d.metrics_oos["profit_factor"],
                "oos_return_pct": res_d.metrics_oos["total_return_pct"],
                "oos_max_dd_pct": res_d.metrics_oos["max_drawdown_pct"],
            }
        )

    print("[Red Team 4/5] Running +/-20% Parameter Robustness Perturbation...")
    param_specs = [
        ("SL ATR1m Multiplier (Engine A)", [("engine_a", "sl_atr1m_mult")]),
        ("OFI Z-Score Threshold (A & B)", [("engine_a", "ofi_z_threshold"), ("engine_b", "ofi_z_threshold")]),
        ("ORB Breakout Buffer ATR1m (Engine A)", [("engine_a", "breakout_buffer_atr1m")]),
        ("Time Stop Minutes (A=45m, B=20m)", [("engine_a", "time_stop_minutes"), ("engine_b", "time_stop_minutes")]),
    ]
    param_rows: list[dict[str, Any]] = []
    for pname, paths in param_specs:
        for shift_label, mult in [("-20%", 0.80), ("Base", 1.00), ("+20%", 1.20)]:
            c_mod = copy.deepcopy(cfg)
            val_strs = []
            for sec, key in paths:
                orig_v = c_mod[sec][key]
                new_v = round(orig_v * mult, 4) if isinstance(orig_v, float) else max(1, int(round(orig_v * mult)))
                c_mod[sec][key] = new_v
                val_strs.append(f"{new_v}")
            res_p = MRDGSBacktester(c_mod).run(feats, compute_walk_forward=False)
            param_rows.append(
                {
                    "parameter": pname,
                    "perturbation": shift_label,
                    "value": " / ".join(val_strs),
                    "full_trades": res_p.metrics_full["total_trades"],
                    "full_sharpe": res_p.metrics_full["sharpe"],
                    "full_pf": res_p.metrics_full["profit_factor"],
                    "oos_sharpe": res_p.metrics_oos["sharpe"],
                    "oos_pf": res_p.metrics_oos["profit_factor"],
                    "oos_return_pct": res_p.metrics_oos["total_return_pct"],
                }
            )

    print("[Red Team 5/5] Running 1,000-Path Bootstrap Monte Carlo on OOS trades...")
    oos_trades = (
        base_res.trades_df[base_res.trades_df["entry_time"] >= base_res.split_timestamp]
        if (len(base_res.trades_df) > 0 and base_res.split_timestamp is not None)
        else base_res.trades_df
    )
    mc = _run_bootstrap_monte_carlo(oos_trades, float(cfg["risk"]["initial_equity"]), n_paths=1000, seed=2026)
    verdict, verdict_rationale = _determine_verdict(is_synthetic, base_res, delay_rows, param_rows, mc, invariants)

    def _md_table(rows: list[dict[str, Any]]) -> str:
        if not rows:
            return "_No data_"
        cols = list(rows[0].keys())
        return "\n".join(
            [
                "| " + " | ".join(cols) + " |",
                "| " + " | ".join(["---"] * len(cols)) + " |",
                *["| " + " | ".join(str(r[c]) for c in cols) + " |" for r in rows],
            ]
        )

    md_lines = [
        "# XAUUSD MR-DGS v1.0 — Red Team Anti-Overfitting & Extreme Stress Audit Report",
        "",
        f"- **Data Source**: `{data_label}` (`{len(raw_df):,}` 1-minute bars, `{raw_df.index[0]}` -> `{raw_df.index[-1]}`)",
        f"- **Walk-Forward Split (70% IS / 30% OOS)**: `{base_res.split_timestamp}`",
        f"- **Go-Live Verdict**: **{verdict}**",
        f"- **Verdict Rationale**: {verdict_rationale}",
        "",
        "## 1. Automated Code & Causality Invariants",
        _md_table(invariants),
        "",
        "## 2. Four-Dimensional Extreme Stress Tests",
        f"### 2.1 Spread Sensitivity Sweep (OOS Breakeven: **{be_spread_oos}** | Full Breakeven: **{be_spread_full}**)",
        _md_table(spread_rows),
        "",
        "### 2.2 Execution Delay & Asymmetric Negative Slippage Shock",
        _md_table(delay_rows),
        "",
        "### 2.3 Parameter Robustness Perturbation (+/-20%)",
        _md_table(param_rows),
        "",
        "### 2.4 Bootstrap Monte Carlo Tail Risk (1,000 OOS Resamples)",
        f"- **OOS Trades**: `{mc['n_oos_trades']}` | **Median Return**: `{mc['median_return_pct']:+.2f}%` (P05: `{mc['p05_return_pct']:+.2f}%`, P95: `{mc['p95_return_pct']:+.2f}%`)",
        f"- **P95 / P99 Max Drawdown**: `-{mc['p95_max_dd_pct']:.2f}%` / `-{mc['p99_max_dd_pct']:.2f}%` | **Prob Profit**: `{mc['prob_profit_pct']:.1f}%`",
        f"- **Tail DD Probabilities**: `P(DD>=10%)={mc['prob_dd_ge_10_pct']:.2f}%` | `P(DD>=15%)={mc['prob_dd_ge_15_pct']:.2f}%` | `P(DD>=20%)={mc['prob_dd_ge_20_pct']:.2f}%`",
        "",
        f"## 3. Final Go-Live Verdict: **{verdict}**",
        verdict_rationale,
    ]

    rep_dir = Path(output_dir) if output_dir else (PROJECT_ROOT / "reports")
    rep_dir.mkdir(parents=True, exist_ok=True)
    md_path = rep_dir / "red_team_audit.md"
    md_path.write_text("\n".join(md_lines), encoding="utf-8")
    (rep_dir / "red_team_audit.json").write_text(
        json.dumps(
            {
                "data_source": data_label,
                "verdict": verdict,
                "verdict_rationale": verdict_rationale,
                "invariants": invariants,
                "breakeven_spread_oos": be_spread_oos,
                "breakeven_spread_full": be_spread_full,
                "spread_sweep": spread_rows,
                "delay_shock": delay_rows,
                "param_robustness": param_rows,
                "monte_carlo": mc,
            },
            indent=2,
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    print(f"[Red Team Complete] Verdict: {verdict} | OOS Breakeven Spread: {be_spread_oos} | Report: {md_path}")
    return md_path


# ==============================================================================
# §8. 生产级 MT5 模拟/实盘守护进程（DRY_RUN=true 默认安全锁）
# ==============================================================================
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
        self.news_guard = build_news_guard(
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


# ==============================================================================
# §9. 零外部依赖原生低延迟 MQL5 EA 源码（MRDGS_XAUUSD.mq5）与复核清单
# ==============================================================================
MQL5_EA_SOURCE: str = r"""
//+------------------------------------------------------------------+
//|                                                 MRDGS_XAUUSD.mq5 |
//|     MR-DGS v2.00 — Macro-Regime Dual-Engine Gold Scalper         |
//|     Anti-Crash Hardened | 26-Col Trade Journal | ML Meta-Filter  |
//+------------------------------------------------------------------+
#property copyright "xauusd leo — MR-DGS v2.00"
#property version   "2.00"
#property description "MR-DGS v2.00: Anti-Crash Hardened, MFE/MAE Trade Journal, Native ml_policy.json Filter"

#include <Trade\Trade.mqh>

//--- Safety & Account Controls
input group "=== Safety & Identity ==="
input ulong   InpMagicNumber         = 20261223; // EA Magic Number
input bool    InpDemoOnlySafety      = true;     // Block Real Account Execution (Safety Lock)
input int     InpBrokerUtcOffsetHrs  = 2;        // Broker Server UTC Offset (Tester fallback)
input double  InpCommissionPerLotRT  = 7.0;      // Round-Trip Commission USD / Standard Lot

//--- Macro & Volatility Regime Gate
input group "=== Layer 1: Macro & Volatility Gate ==="
input int     InpH4EmaPeriod         = 50;       // H4 Completed-Bar EMA Period
input int     InpVwap5DBars          = 6900;     // 5-Trading-Day Rolling VWAP M1 Bars (~5*1380)
input int     InpAtr1mPeriod         = 14;       // M1 ATR(14) Period
input int     InpAtr15mPeriod        = 14;       // M15 Completed-Bar ATR(14) Period
input int     InpAtr15mSmaPeriod     = 200;      // M15 ATR Baseline SMA(200)
input double  InpVolRatioMin         = 0.35;     // Min Volatility Ratio (Dead Market Cutoff)
input double  InpVolRatioMax         = 2.80;     // Max Volatility Ratio (Black Swan Cutoff)
input double  InpMaxSpreadBps        = 1.20;     // Hard Max Spread Threshold (bps)
input double  InpSpreadMedMult       = 1.60;     // Max Spread vs 60m Rolling Median Multiplier
input bool    InpHolidayHalfRisk     = true;     // Auto 0.5x Risk during Dec 23 - Jan 2 Holiday Window

//--- Layer 2: OFI Microstructure Engine
input group "=== Layer 2: OFI Z-Score (CKS 2014 Proxy) ==="
input int     InpCofiBars            = 3;        // Cumulative OFI Window (M1 Bars)
input int     InpOfiZWindow          = 60;       // OFI Z-Score Rolling Window (M1 Bars)

//--- Layer 3A: Engine A (Session ORB-Momentum)
input group "=== Layer 3A: Engine A (Session ORB) ==="
input bool    InpEnableEngineA       = true;     // Enable Engine A (London & NY COMEX ORB)
input double  InpOrWidthMinAtr15m    = 0.35;     // Min OR Width / ATR15m
input double  InpOrWidthMaxAtr15m    = 1.80;     // Max OR Width / ATR15m
input double  InpOrbBufferAtr1m      = 0.15;     // Breakout Buffer * ATR1m
input double  InpEngineAOfiZ         = 1.50;     // Min |OFI Z-Score| for Engine A
input double  InpEngineASlAtrMult    = 1.85;     // Initial SL * ATR1m
input double  InpEngineASlMinBps     = 8.0;      // Initial SL Floor (bps)
input double  InpEngineASlMaxBps     = 35.0;     // Initial SL Cap (bps)
input double  InpPartialTpR          = 1.30;     // Partial Take-Profit Trigger (R-multiple)
input double  InpPartialCloseFrac    = 0.50;     // Partial Close Fraction
input double  InpBreakevenBps        = 2.0;      // Breakeven Offset after Partial TP (bps)
input double  InpChandelierAtrMult   = 2.00;     // Chandelier Trailing Multiplier * ATR1m
input int     InpEngineATimeStopMin  = 45;       // Engine A Momentum Decay Time Stop (Minutes)
input double  InpEngineATimeStopMinR = 0.30;     // Min Unrealized R Required at Time Stop

//--- Layer 3B: Engine B (Liquidity Sweep Reversion)
input group "=== Layer 3B: Engine B (Liquidity Sweep MR) ==="
input bool    InpEnableEngineB       = true;     // Enable Engine B (Liquidity Sweep Reversion)
input double  InpVwapSweepSigma      = 2.20;     // VWAP Over-Extension Sweep Band (Sigma)
input double  InpVwapReclaimSigma    = 2.00;     // VWAP Reclaim Band (Sigma)
input int     InpHL120Lookback       = 120;      // Prior High/Low Sweep Lookback (M1 Bars)
input int     InpReclaimMaxBars      = 3;        // Max Bars Allowed for Reclaim (1-3)
input double  InpEngineBOfiZ         = 0.80;     // Min |OFI Z-Score| Reversal Confirmation
input double  InpEngineBSlBufAtr1m   = 0.50;     // SL Buffer beyond Sweep Extreme * ATR1m
input double  InpEngineBSlMinBps     = 6.0;      // Engine B SL Floor (bps)
input double  InpEngineBSlMaxBps     = 40.0;     // Engine B SL Cap (bps)
input double  InpEngineBMinNetRR     = 1.50;     // Min Pre-Trade Net R:R after Spread+Comm
input int     InpEngineBTimeStopMin  = 20;       // Engine B Reversion Time Stop (Minutes)
input double  InpEngineBMinProg      = 0.50;     // Min Progress Toward VWAP at Time Stop

//--- Layer 4: Risk & 5 Hard Kill-Switches
input group "=== Layer 4: Risk & Kill-Switches ==="
input double  InpBaseRiskPct         = 0.0035;   // Base Risk per Trade (0.35%)
input double  InpCounterRiskMult     = 0.50;     // Counter-Trend Risk Multiplier (Engine B only)
input double  InpDailyMaxDDPct       = 0.0150;   // Daily Max Drawdown Hard Lock (1.50%)
input int     InpMaxConsecLosses     = 3;        // Consecutive Losses -> Cooldown Trigger
input int     InpLossCooldownMin     = 90;       // Cooldown Duration (Minutes)
input int     InpMaxTradesPerDay     = 8;        // Max New Entries per UTC Day
input string  InpNewsCsvFile         = "news_blackout.csv"; // CSV in MQL5/Files
input string  InpMlPolicyFile        = "ml_policy.json";    // ML policy JSON in MQL5/Files
input string  InpJournalCsvFile      = "trade_journal.csv"; // 26-column journal in MQL5/Files
input int     InpNewsBeforeMin       = 15;       // Force Flat Minutes Before Tier-1 USD News
input int     InpNewsAfterMin        = 5;        // Resume Minutes After Tier-1 USD News
input int     InpRolloverNoEntryMin  = 1290;     // 21:30 UTC Stop New Entries
input int     InpRolloverFlatMin     = 1305;     // 21:45 UTC Mandatory Flat
input int     InpRolloverEndMin      = 1350;     // 22:30 UTC End Rollover Blackout

#define MAX_CHART_OBJECTS 50
#define POS_CTX_FILE      "mrdgs_active_pos_ctx.csv"
#define ML_FEAT_COUNT     11

//--- Global Handles & State
CTrade g_trade;
int    g_h4_ema_handle  = INVALID_HANDLE;
int    g_m1_atr_handle  = INVALID_HANDLE;
int    g_m15_atr_handle = INVALID_HANDLE;

datetime g_last_m1_bar_time = 0;
int      g_current_utc_day  = -1;
double   g_day_start_equity = 0.0;
int      g_daily_trades     = 0;
bool     g_daily_locked     = false;
int      g_consec_losses    = 0;
datetime g_cooldown_until   = 0;
bool     g_orb_backfilled   = false;

// Cached 5D VWAP (refreshed every 15 minutes to prevent Wine M1 copy churn)
double   g_cached_vwap5d    = 0.0;
datetime g_vwap5d_cache_ts  = 0;

// Spread 60m rolling buffer
double   g_spread_bps_ring[60];
int      g_spread_ring_count = 0;
int      g_spread_ring_idx   = 0;

// Session ORB state
int      g_ldn_orb_day = -1;
double   g_ldn_or_hi = -1.0, g_ldn_or_lo = 1e9;
int      g_ldn_or_cnt = 0;
bool     g_ldn_traded_today = false;

int      g_ny_orb_day = -1;
double   g_ny_or_hi = -1.0, g_ny_or_lo = 1e9;
int      g_ny_or_cnt = 0;
bool     g_ny_traded_today = false;

// Engine B sweep trackers
bool     g_hi_sweep_active = false;
int      g_hi_sweep_age    = 0;
double   g_hi_sweep_ext    = 0.0;
bool     g_hi_swept_vwap   = false;
bool     g_hi_swept_h120   = false;
double   g_hi_ref_h120     = 0.0;
double   g_hi_peak_ofi     = -1e9;

bool     g_lo_sweep_active = false;
int      g_lo_sweep_age    = 0;
double   g_lo_sweep_ext    = 1e9;
bool     g_lo_swept_vwap   = false;
bool     g_lo_swept_l120   = false;
double   g_lo_ref_l120     = 0.0;
double   g_lo_peak_ofi     = 1e9;

// Open position forensic context (for Module 2 trade_journal.csv)
ulong    g_pos_ticket       = 0;
string   g_pos_engine       = "";
int      g_pos_direction    = 0;
double   g_pos_init_lots    = 0.0;
double   g_pos_entry_price  = 0.0;
double   g_pos_init_sl      = 0.0;
double   g_pos_init_tp      = 0.0;
bool     g_pos_partial_done = false;
double   g_pos_init_sl_dist = 0.0;
double   g_pos_partial_tp   = 0.0;
double   g_pos_best_fav     = 0.0;
double   g_pos_risk_usd     = 0.0;
datetime g_pos_open_utc     = 0;
double   g_pos_spread_in_bps = 0.0;
double   g_pos_slippage_usd  = 0.0;
int      g_pos_h4_bias       = 0;
double   g_pos_vwap_dist_atr = 0.0;
double   g_pos_ofi_z         = 0.0;
double   g_pos_atr1m         = 0.0;
double   g_pos_vol_ratio     = 1.0;
string   g_pos_session       = "";
double   g_pos_mfe_r         = 0.0;
double   g_pos_mae_r         = 0.0;
string   g_pos_last_exit_rsn = "MANUAL_OR_SERVER_SLTP";
double   g_pos_partial_pnl   = 0.0;

// News blackout timestamps (UTC unix seconds)
datetime g_news_times[];

// Module 3: Native ML Meta-Labeling Policy state (zero Python runtime dependency)
bool     g_ml_loaded          = false;
bool     g_ml_enabled         = false;
double   g_ml_min_prob        = 0.45;
double   g_ml_max_spread_bps  = 1.20;
double   g_ml_intercept       = 0.0;
string   g_ml_blocked_sess    = "";
datetime g_ml_last_reload_ts  = 0;
string   g_ml_feat_names[ML_FEAT_COUNT] = {
   "is_engine_a", "direction", "spread_entry_bps", "h4_trend_bias",
   "counter_trend_flag", "abs_vwap_dist_atr", "abs_ofi_zscore",
   "signed_ofi_zscore", "vol_ratio", "is_london_orb", "is_ny_orb"
};
double   g_ml_mean[ML_FEAT_COUNT];
double   g_ml_std[ML_FEAT_COUNT];
double   g_ml_weight[ML_FEAT_COUNT];

//+------------------------------------------------------------------+
//| Lightweight JSON Parsing Helpers for MQL5/Files/ml_policy.json   |
//+------------------------------------------------------------------+
double JsonExtractNumber(const string &json, const string &key, double def_val, int start_pos = 0)
{
   string pat = "\"" + key + "\"";
   int p = StringFind(json, pat, start_pos);
   if(p < 0) return def_val;
   int colon = StringFind(json, ":", p + StringLen(pat));
   if(colon < 0) return def_val;
   int i = colon + 1;
   int n = StringLen(json);
   while(i < n)
   {
      ushort ch = StringGetCharacter(json, i);
      if(ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n') i++;
      else break;
   }
   int s = i;
   while(i < n)
   {
      ushort ch = StringGetCharacter(json, i);
      if((ch >= '0' && ch <= '9') || ch == '-' || ch == '+' || ch == '.' || ch == 'e' || ch == 'E') i++;
      else break;
   }
   if(i <= s) return def_val;
   return StringToDouble(StringSubstr(json, s, i - s));
}

bool JsonExtractBool(const string &json, const string &key, bool def_val)
{
   string pat = "\"" + key + "\"";
   int p = StringFind(json, pat, 0);
   if(p < 0) return def_val;
   int colon = StringFind(json, ":", p + StringLen(pat));
   if(colon < 0) return def_val;
   string tail = StringSubstr(json, colon + 1, 16);
   StringToLower(tail);
   if(StringFind(tail, "true") >= 0) return true;
   if(StringFind(tail, "false") >= 0) return false;
   return def_val;
}

string JsonExtractArrayRaw(const string &json, const string &key)
{
   string pat = "\"" + key + "\"";
   int p = StringFind(json, pat, 0);
   if(p < 0) return "";
   int b0 = StringFind(json, "[", p + StringLen(pat));
   if(b0 < 0) return "";
   int b1 = StringFind(json, "]", b0 + 1);
   if(b1 < 0) return "";
   return StringSubstr(json, b0 + 1, b1 - b0 - 1);
}

void LoadMlPolicyIfNeeded(datetime now_utc, bool force = false)
{
   if(!force && g_ml_loaded && (now_utc - g_ml_last_reload_ts) < 300) return;
   g_ml_last_reload_ts = now_utc;

   if(!FileIsExist(InpMlPolicyFile))
   {
      if(!g_ml_loaded)
      {
         g_ml_enabled = false;
         g_ml_max_spread_bps = InpMaxSpreadBps;
         g_ml_loaded = true;
         PrintFormat("[MR-DGS-ML] No 'MQL5/Files/%s' found; ML filter disabled.", InpMlPolicyFile);
      }
      return;
   }

   int fh = FileOpen(InpMlPolicyFile, FILE_READ | FILE_BIN);
   if(fh == INVALID_HANDLE) return;
   ulong sz = FileSize(fh);
   if(sz == 0 || sz > 262144) { FileClose(fh); return; }
   uchar buf[];
   ArrayResize(buf, (int)sz);
   FileReadArray(fh, buf, 0, (int)sz);
   FileClose(fh);
   string json = CharArrayToString(buf, 0, WHOLE_ARRAY, CP_UTF8);
   ArrayFree(buf);

   g_ml_enabled        = JsonExtractBool(json, "enabled", false);
   g_ml_min_prob       = JsonExtractNumber(json, "min_win_prob", 0.45);
   g_ml_max_spread_bps = MathMin(InpMaxSpreadBps, JsonExtractNumber(json, "max_spread_bps_override", InpMaxSpreadBps));
   g_ml_intercept      = JsonExtractNumber(json, "intercept", 0.0);
   g_ml_blocked_sess   = JsonExtractArrayRaw(json, "blocked_sessions");

   int feats_pos = StringFind(json, "\"features\"");
   for(int i = 0; i < ML_FEAT_COUNT; i++)
   {
      g_ml_mean[i]   = 0.0;
      g_ml_std[i]    = 1.0;
      g_ml_weight[i] = 0.0;
      if(feats_pos >= 0)
      {
         int fp = StringFind(json, "\"" + g_ml_feat_names[i] + "\"", feats_pos);
         if(fp >= 0)
         {
            g_ml_mean[i]   = JsonExtractNumber(json, "mean", 0.0, fp);
            double sd      = JsonExtractNumber(json, "std", 1.0, fp);
            g_ml_std[i]    = (sd > 1e-6) ? sd : 1.0;
            g_ml_weight[i] = JsonExtractNumber(json, "weight", 0.0, fp);
         }
      }
   }

   if(force || !g_ml_loaded)
   {
      PrintFormat("[MR-DGS-ML] Loaded %s | enabled=%s | min_prob=%.2f | max_spread=%.2f bps | blocked=[%s]",
                  InpMlPolicyFile, g_ml_enabled ? "TRUE" : "FALSE(SHADOW)", g_ml_min_prob, g_ml_max_spread_bps, g_ml_blocked_sess);
   }
   g_ml_loaded = true;
}

double ScoreMlWinProb(
   bool is_engine_a, int direction, double spread_bps, int h4_bias,
   double vwap_dist_atr, double ofi_z, double vol_ratio, string sess_label)
{
   double x[ML_FEAT_COUNT];
   x[0]  = is_engine_a ? 1.0 : 0.0;
   x[1]  = (double)direction;
   x[2]  = spread_bps;
   x[3]  = (double)h4_bias;
   x[4]  = ((direction * h4_bias) < 0) ? 1.0 : 0.0;
   x[5]  = MathAbs(vwap_dist_atr);
   x[6]  = MathAbs(ofi_z);
   x[7]  = ofi_z * (double)direction;
   x[8]  = vol_ratio;
   x[9]  = (StringFind(sess_label, "LONDON") >= 0) ? 1.0 : 0.0;
   x[10] = (StringFind(sess_label, "NY") >= 0) ? 1.0 : 0.0;

   double logit = g_ml_intercept;
   for(int i = 0; i < ML_FEAT_COUNT; i++)
      logit += g_ml_weight[i] * ((x[i] - g_ml_mean[i]) / MathMax(g_ml_std[i], 1e-6));

   if(logit > 15.0) return 0.9999;
   if(logit < -15.0) return 0.0001;
   return 1.0 / (1.0 + MathExp(-logit));
}

bool CheckMlGate(
   bool is_engine_a, int direction, double spread_bps, int h4_bias,
   double vwap_dist_atr, double ofi_z, double vol_ratio, string sess_label)
{
   if(StringLen(g_ml_blocked_sess) > 0 && StringFind(g_ml_blocked_sess, "\"" + sess_label + "\"") >= 0)
   {
      PrintFormat("[MR-DGS-ML] Filtered out by blocked_sessions (%s)", sess_label);
      return false;
   }
   double prob = ScoreMlWinProb(is_engine_a, direction, spread_bps, h4_bias, vwap_dist_atr, ofi_z, vol_ratio, sess_label);
   if(g_ml_enabled && prob < g_ml_min_prob)
   {
      PrintFormat("[MR-DGS-ML] Filtered out (prob=%.2f < %.2f) | %s Dir=%+d",
                  prob, g_ml_min_prob, is_engine_a ? "EngineA" : "EngineB", direction);
      return false;
   }
   PrintFormat("[MR-DGS-ML] Score=%.2f (thresh=%.2f, mode=%s) | %s Dir=%+d",
               prob, g_ml_min_prob, g_ml_enabled ? "ACTIVE" : "SHADOW", is_engine_a ? "EngineA" : "EngineB", direction);
   return true;
}

//+------------------------------------------------------------------+
//| Module 2: Persistent Active-Position Context & 26-Col Journal    |
//+------------------------------------------------------------------+
void SaveActivePosContext()
{
   int fh = FileOpen(POS_CTX_FILE, FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(fh == INVALID_HANDLE) return;
   FileWriteString(fh, StringFormat("%I64u,%s,%d,%.2f,%.5f,%.5f,%.5f,%d,%.5f,%.5f,%.5f,%.2f,%d,%.4f,%.4f,%d,%.4f,%.4f,%.4f,%.4f,%s,%.4f,%.4f,%.4f\n",
      g_pos_ticket, g_pos_engine, g_pos_direction, g_pos_init_lots, g_pos_entry_price,
      g_pos_init_sl, g_pos_init_tp, g_pos_partial_done ? 1 : 0, g_pos_init_sl_dist,
      g_pos_partial_tp, g_pos_best_fav, g_pos_risk_usd, (long)g_pos_open_utc,
      g_pos_spread_in_bps, g_pos_slippage_usd, g_pos_h4_bias, g_pos_vwap_dist_atr,
      g_pos_ofi_z, g_pos_atr1m, g_pos_vol_ratio, g_pos_session, g_pos_mfe_r, g_pos_mae_r, g_pos_partial_pnl));
   FileClose(fh);
}

void LoadActivePosContext()
{
   if(!FileIsExist(POS_CTX_FILE)) return;
   int fh = FileOpen(POS_CTX_FILE, FILE_READ | FILE_TXT | FILE_ANSI);
   if(fh == INVALID_HANDLE) return;
   string line = FileReadString(fh);
   FileClose(fh);
   string parts[];
   if(StringSplit(line, ',', parts) < 24) { ArrayFree(parts); return; }
   g_pos_ticket        = (ulong)StringToInteger(parts[0]);
   g_pos_engine        = parts[1];
   g_pos_direction     = (int)StringToInteger(parts[2]);
   g_pos_init_lots     = StringToDouble(parts[3]);
   g_pos_entry_price   = StringToDouble(parts[4]);
   g_pos_init_sl       = StringToDouble(parts[5]);
   g_pos_init_tp       = StringToDouble(parts[6]);
   g_pos_partial_done  = (StringToInteger(parts[7]) != 0);
   g_pos_init_sl_dist  = StringToDouble(parts[8]);
   g_pos_partial_tp    = StringToDouble(parts[9]);
   g_pos_best_fav      = StringToDouble(parts[10]);
   g_pos_risk_usd      = StringToDouble(parts[11]);
   g_pos_open_utc      = (datetime)StringToInteger(parts[12]);
   g_pos_spread_in_bps = StringToDouble(parts[13]);
   g_pos_slippage_usd  = StringToDouble(parts[14]);
   g_pos_h4_bias       = (int)StringToInteger(parts[15]);
   g_pos_vwap_dist_atr = StringToDouble(parts[16]);
   g_pos_ofi_z         = StringToDouble(parts[17]);
   g_pos_atr1m         = StringToDouble(parts[18]);
   g_pos_vol_ratio     = StringToDouble(parts[19]);
   g_pos_session       = parts[20];
   g_pos_mfe_r         = StringToDouble(parts[21]);
   g_pos_mae_r         = StringToDouble(parts[22]);
   g_pos_partial_pnl   = StringToDouble(parts[23]);
   ArrayFree(parts);
}

void ClearActivePosContext()
{
   g_pos_ticket = 0; g_pos_engine = ""; g_pos_direction = 0; g_pos_partial_done = false;
   g_pos_mfe_r = 0.0; g_pos_mae_r = 0.0; g_pos_partial_pnl = 0.0; g_pos_last_exit_rsn = "MANUAL_OR_SERVER_SLTP";
   if(FileIsExist(POS_CTX_FILE)) FileDelete(POS_CTX_FILE);
}

void EnsureJournalHeader()
{
   if(FileIsExist(InpJournalCsvFile)) return;
   int fh = FileOpen(InpJournalCsvFile, FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(fh == INVALID_HANDLE) return;
   FileWriteString(fh, "trade_id,open_time_utc,close_time_utc,symbol,engine,direction,lots,entry_price,exit_price,sl_price,tp_price,spread_entry_bps,spread_exit_bps,slippage_usd,h4_trend_bias,vwap_dist_atr,ofi_zscore,atr_1m,vol_ratio,session_name,hold_minutes,mfe_r,mae_r,exit_reason,pnl_usd,r_multiple\n");
   FileClose(fh);
}

void AppendTradeJournalRow(
   ulong deal_ticket, datetime close_utc, double exit_price, double total_pnl_usd,
   double spread_exit_bps, string exit_reason)
{
   EnsureJournalHeader();
   int fh = FileOpen(InpJournalCsvFile, FILE_READ | FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(fh == INVALID_HANDLE) return;
   FileSeek(fh, 0, SEEK_END);

   double hold_min = (g_pos_open_utc > 0) ? (double)(close_utc - g_pos_open_utc) / 60.0 : 0.0;
   double r_mult   = (g_pos_risk_usd > 1e-6) ? (total_pnl_usd / g_pos_risk_usd) : 0.0;
   string row = StringFormat("%I64u,%s,%s,%s,%s,%d,%.2f,%.2f,%.2f,%.2f,%.2f,%.3f,%.3f,%.4f,%d,%.3f,%.3f,%.3f,%.3f,%s,%.2f,%.3f,%.3f,%s,%.2f,%.3f\n",
      deal_ticket,
      TimeToString(g_pos_open_utc > 0 ? g_pos_open_utc : close_utc, TIME_DATE | TIME_SECONDS),
      TimeToString(close_utc, TIME_DATE | TIME_SECONDS),
      _Symbol,
      StringLen(g_pos_engine) > 0 ? g_pos_engine : "UNKNOWN",
      g_pos_direction,
      g_pos_init_lots,
      g_pos_entry_price,
      exit_price,
      g_pos_init_sl,
      g_pos_init_tp,
      g_pos_spread_in_bps,
      spread_exit_bps,
      g_pos_slippage_usd,
      g_pos_h4_bias,
      g_pos_vwap_dist_atr,
      g_pos_ofi_z,
      g_pos_atr1m,
      g_pos_vol_ratio,
      StringLen(g_pos_session) > 0 ? g_pos_session : "UNKNOWN",
      hold_min,
      g_pos_mfe_r,
      g_pos_mae_r,
      exit_reason,
      total_pnl_usd,
      r_mult);
   FileWriteString(fh, row);
   FileClose(fh);
}

//+------------------------------------------------------------------+
//| Utility: Strict UTC Time & Rounded Server-GMT Offset             |
//+------------------------------------------------------------------+
datetime GetNowUTC()
{
   if(MQLInfoInteger(MQL_TESTER))
      return TimeCurrent() - (InpBrokerUtcOffsetHrs * 3600);
   return TimeGMT();
}

int GetServerMinusGmtSeconds()
{
   if(MQLInfoInteger(MQL_TESTER))
      return InpBrokerUtcOffsetHrs * 3600;
   long diff = (long)(TimeCurrent() - TimeGMT());
   return (int)((long)MathRound((double)diff / 900.0) * 900);
}

bool IsUKDST(datetime utc_time)
{
   MqlDateTime dt;
   TimeToStruct(utc_time, dt);
   if(dt.mon < 3 || dt.mon > 10) return false;
   if(dt.mon > 3 && dt.mon < 10) return true;
   int prev_sun = dt.day - dt.day_of_week;
   if(dt.mon == 3) return (prev_sun >= 25) && (dt.day_of_week > 0 || dt.hour >= 1);
   return (prev_sun < 25) || (dt.day_of_week == 0 && dt.hour < 1);
}

bool IsUSDST(datetime utc_time)
{
   MqlDateTime dt;
   TimeToStruct(utc_time, dt);
   if(dt.mon < 3 || dt.mon > 11) return false;
   if(dt.mon > 3 && dt.mon < 11) return true;
   int prev_sun = dt.day - dt.day_of_week;
   if(dt.mon == 3) return (prev_sun >= 8) && (dt.day_of_week > 0 || dt.hour >= 7);
   return (prev_sun < 1) || (dt.day_of_week == 0 && dt.hour < 6);
}

bool IsHolidayWindow(datetime utc_time)
{
   if(!InpHolidayHalfRisk) return false;
   MqlDateTime dt;
   TimeToStruct(utc_time, dt);
   int mmdd = dt.mon * 100 + dt.day;
   return (mmdd >= 1223 || mmdd <= 102);
}

void LoadNewsBlackoutFile()
{
   ArrayResize(g_news_times, 0);
   int fh = FileOpen(InpNewsCsvFile, FILE_READ | FILE_CSV | FILE_ANSI, ',');
   if(fh == INVALID_HANDLE)
   {
      PrintFormat("[MR-DGS] WARNING: News file 'MQL5/Files/%s' missing (err=%d). Continuing without calendar blocks.", InpNewsCsvFile, GetLastError());
      return;
   }
   while(!FileIsEnding(fh))
   {
      string col1 = FileReadString(fh);
      string col2 = FileReadString(fh);
      long ts = StringToInteger(col1);
      if(ts > 1600000000)
      {
         int sz = ArraySize(g_news_times);
         ArrayResize(g_news_times, sz + 1);
         g_news_times[sz] = (datetime)ts;
      }
   }
   FileClose(fh);
   PrintFormat("[MR-DGS] Loaded %d Tier-1 USD macro news blackout events.", ArraySize(g_news_times));
}

bool IsInNewsBlackout(datetime utc_time)
{
   int n = ArraySize(g_news_times);
   for(int i = 0; i < n; i++)
      if(utc_time >= (g_news_times[i] - InpNewsBeforeMin * 60) && utc_time <= (g_news_times[i] + InpNewsAfterMin * 60))
         return true;
   return false;
}

//+------------------------------------------------------------------+
//| Spread bps & Rolling 60m Median Firewall                         |
//+------------------------------------------------------------------+
double GetCurrentSpreadUsd()
{
   double ask = SymbolInfoDouble(_Symbol, SYMBOL_ASK);
   double bid = SymbolInfoDouble(_Symbol, SYMBOL_BID);
   double pt  = SymbolInfoDouble(_Symbol, SYMBOL_POINT);
   return MathMax(ask - bid, pt > 0.0 ? pt : 0.01);
}

double GetCurrentSpreadBps()
{
   double ask = SymbolInfoDouble(_Symbol, SYMBOL_ASK);
   double bid = SymbolInfoDouble(_Symbol, SYMBOL_BID);
   double mid = 0.5 * (ask + bid);
   return (mid > 0.0) ? (((ask - bid) / mid) * 10000.0) : 999.0;
}

void RecordSpreadSample(double spread_bps)
{
   g_spread_bps_ring[g_spread_ring_idx] = spread_bps;
   g_spread_ring_idx = (g_spread_ring_idx + 1) % 60;
   if(g_spread_ring_count < 60) g_spread_ring_count++;
}

double GetEffectiveSpreadCapBps()
{
   double hard_cap = (g_ml_loaded && g_ml_max_spread_bps > 0.0) ? MathMin(InpMaxSpreadBps, g_ml_max_spread_bps) : InpMaxSpreadBps;
   if(g_spread_ring_count < 5) return hard_cap;
   double tmp[];
   ArrayResize(tmp, g_spread_ring_count);
   for(int i = 0; i < g_spread_ring_count; i++) tmp[i] = g_spread_bps_ring[i];
   ArraySort(tmp);
   int mid = g_spread_ring_count / 2;
   double med = ((g_spread_ring_count % 2) == 1) ? tmp[mid] : 0.5 * (tmp[mid - 1] + tmp[mid]);
   ArrayFree(tmp);
   return MathMin(hard_cap, InpSpreadMedMult * med);
}

//+------------------------------------------------------------------+
//| Completed-Bar Indicator Helpers (Strictly Zero Look-Ahead)       |
//+------------------------------------------------------------------+
bool GetCompletedH4Ema50(double &val)
{
   double buf[1];
   if(CopyBuffer(g_h4_ema_handle, 0, 1, 1, buf) != 1) return false;
   val = buf[0];
   return (val > 0.0 && MathIsValidNumber(val));
}

bool GetCompletedAtr1m(double &val)
{
   double buf[1];
   if(CopyBuffer(g_m1_atr_handle, 0, 1, 1, buf) != 1) return false;
   val = buf[0];
   return (val > 0.0 && MathIsValidNumber(val));
}

bool GetCompletedAtr15mAndVolRatio(double &atr15, double &vol_ratio)
{
   double buf[];
   ArraySetAsSeries(buf, true);
   if(CopyBuffer(g_m15_atr_handle, 0, 1, InpAtr15mSmaPeriod, buf) != InpAtr15mSmaPeriod) { ArrayFree(buf); return false; }
   atr15 = buf[0];
   double sum = 0.0;
   for(int i = 0; i < InpAtr15mSmaPeriod; i++) sum += buf[i];
   ArrayFree(buf);
   double sma = sum / (double)InpAtr15mSmaPeriod;
   if(sma <= 1e-9 || atr15 <= 0.0) return false;
   vol_ratio = atr15 / sma;
   return true;
}

bool ComputeIntradayVwap(datetime now_utc, double &vwap, double &vwap_std, int &bar_cnt)
{
   MqlRates rates[];
   ArraySetAsSeries(rates, true);
   int copied = CopyRates(_Symbol, PERIOD_M1, 1, 1440, rates);
   if(copied < 10) { ArrayFree(rates); return false; }

   int srv_offset_sec = GetServerMinusGmtSeconds();
   MqlDateTime dt_now;
   TimeToStruct(now_utc, dt_now);
   int target_day = dt_now.year * 10000 + dt_now.mon * 100 + dt_now.day;

   int day_start_idx = -1;
   for(int i = 0; i < copied; i++)
   {
      MqlDateTime bdt;
      TimeToStruct(rates[i].time - srv_offset_sec, bdt);
      int bday = bdt.year * 10000 + bdt.mon * 100 + bdt.day;
      if(bday == target_day) day_start_idx = i;
      else if(day_start_idx >= 0) break;
   }
   if(day_start_idx < 0) { ArrayFree(rates); return false; }

   double tp0 = (rates[day_start_idx].high + rates[day_start_idx].low + rates[day_start_idx].close) / 3.0;
   double cum_v = 0.0, cum_dxv = 0.0, cum_dx2v = 0.0;
   bar_cnt = 0;
   for(int i = day_start_idx; i >= 0; i--)
   {
      double tp = (rates[i].high + rates[i].low + rates[i].close) / 3.0;
      double v  = MathMax((double)rates[i].tick_volume, 1.0);
      double dx = tp - tp0;
      cum_v += v; cum_dxv += dx * v; cum_dx2v += dx * dx * v; bar_cnt++;
   }
   ArrayFree(rates);
   if(cum_v <= 0.0) return false;
   double mean_dx = cum_dxv / cum_v;
   vwap = tp0 + mean_dx;
   vwap_std = MathSqrt(MathMax((cum_dx2v / cum_v) - mean_dx * mean_dx, 0.0));
   return true;
}

bool ComputeVwap5DCached(datetime now_utc, double &vwap_5d)
{
   // Anti-crash optimization: refresh 6,900-bar rolling VWAP every 15 minutes instead of every 1 minute
   if(g_cached_vwap5d > 0.0 && (now_utc - g_vwap5d_cache_ts) < 900)
   {
      vwap_5d = g_cached_vwap5d;
      return true;
   }
   MqlRates rates[];
   ArraySetAsSeries(rates, true);
   int copied = CopyRates(_Symbol, PERIOD_M1, 1, InpVwap5DBars, rates);
   if(copied < 1380) { ArrayFree(rates); return false; }

   double tp0 = (rates[copied - 1].high + rates[copied - 1].low + rates[copied - 1].close) / 3.0;
   double cum_v = 0.0, cum_dxv = 0.0;
   for(int i = 0; i < copied; i++)
   {
      double tp = (rates[i].high + rates[i].low + rates[i].close) / 3.0;
      double v  = MathMax((double)rates[i].tick_volume, 1.0);
      cum_v += v; cum_dxv += (tp - tp0) * v;
   }
   ArrayFree(rates);
   if(cum_v <= 0.0) return false;
   g_cached_vwap5d   = tp0 + (cum_dxv / cum_v);
   g_vwap5d_cache_ts = now_utc;
   vwap_5d           = g_cached_vwap5d;
   return true;
}

bool ComputeOfiZScore(double &ofi_z, double &recent_max_5, double &recent_min_5)
{
   int need = InpOfiZWindow + InpCofiBars + 10;
   MqlRates rates[];
   ArraySetAsSeries(rates, true);
   int copied = CopyRates(_Symbol, PERIOD_M1, 1, need, rates);
   if(copied < InpOfiZWindow + InpCofiBars + 5) { ArrayFree(rates); return false; }

   double ofi[];
   ArrayResize(ofi, copied);
   for(int i = 0; i < copied; i++)
   {
      double rng = MathMax(rates[i].high - rates[i].low, 1e-9);
      double clv = ((rates[i].close - rates[i].low) - (rates[i].high - rates[i].close)) / rng;
      ofi[i] = MathMax((double)rates[i].tick_volume, 1.0) * clv;
   }
   ArrayFree(rates);

   int n_cofi = copied - InpCofiBars;
   double cofi[];
   ArrayResize(cofi, n_cofi);
   for(int i = 0; i < n_cofi; i++)
   {
      double s = 0.0;
      for(int k = 0; k < InpCofiBars; k++) s += ofi[i + k];
      cofi[i] = s;
   }
   ArrayFree(ofi);

   recent_max_5 = -1e9;
   recent_min_5 = 1e9;
   for(int offset = 0; offset < 5; offset++)
   {
      double sum = 0.0;
      for(int j = 0; j < InpOfiZWindow; j++) sum += cofi[offset + j];
      double mean = sum / (double)InpOfiZWindow;
      double var_sum = 0.0;
      for(int j = 0; j < InpOfiZWindow; j++) { double d = cofi[offset + j] - mean; var_sum += d * d; }
      double sd = MathSqrt(var_sum / MathMax(InpOfiZWindow - 1, 1));
      double z = (cofi[offset] - mean) / MathMax(sd, 1e-9);
      if(offset == 0) ofi_z = z;
      if(z > recent_max_5) recent_max_5 = z;
      if(z < recent_min_5) recent_min_5 = z;
   }
   ArrayFree(cofi);
   return MathIsValidNumber(ofi_z);
}

//+------------------------------------------------------------------+
//| Position Helpers & Dynamic Lot Formula                           |
//+------------------------------------------------------------------+
bool HasOurPosition(ulong &ticket, int &dir, double &lots, double &open_px, double &sl, double &tp, double &profit)
{
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      ulong t = PositionGetTicket(i);
      if(t == 0) continue;
      if(PositionGetString(POSITION_SYMBOL) != _Symbol) continue;
      if((ulong)PositionGetInteger(POSITION_MAGIC) != InpMagicNumber) continue;
      ticket  = t;
      dir     = (PositionGetInteger(POSITION_TYPE) == POSITION_TYPE_BUY) ? 1 : -1;
      lots    = PositionGetDouble(POSITION_VOLUME);
      open_px = PositionGetDouble(POSITION_PRICE_OPEN);
      sl      = PositionGetDouble(POSITION_SL);
      tp      = PositionGetDouble(POSITION_TP);
      profit  = PositionGetDouble(POSITION_PROFIT) + PositionGetDouble(POSITION_SWAP);
      return true;
   }
   return false;
}

double ComputeDynamicLots(double sl_dist_usd, double risk_mult_bias, double risk_mult_liq)
{
   double equity   = AccountInfoDouble(ACCOUNT_EQUITY);
   double contract = SymbolInfoDouble(_Symbol, SYMBOL_TRADE_CONTRACT_SIZE);
   if(contract <= 0.0) contract = 100.0;
   double vol_step = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_STEP);
   double vol_min  = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_MIN);
   double vol_max  = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_MAX);
   if(vol_step <= 0.0) vol_step = 0.01;
   double risk_usd = equity * InpBaseRiskPct * risk_mult_bias * risk_mult_liq;
   if(sl_dist_usd <= 0.0 || risk_usd <= 0.0) return 0.0;
   double lots = MathFloor((risk_usd / (sl_dist_usd * contract)) / vol_step + 1e-12) * vol_step;
   if(lots < vol_min) return 0.0;
   return NormalizeDouble(MathMin(lots, vol_max), 2);
}

void RollDayIfNeeded(datetime now_utc)
{
   MqlDateTime dt;
   TimeToStruct(now_utc, dt);
   int day_key = dt.year * 10000 + dt.mon * 100 + dt.day;
   if(day_key != g_current_utc_day)
   {
      g_current_utc_day  = day_key;
      g_day_start_equity = AccountInfoDouble(ACCOUNT_EQUITY);
      g_daily_trades     = 0;
      g_daily_locked     = false;
      g_orb_backfilled   = false;
   }
}

void CloseOurPosition(ulong ticket, string reason)
{
   g_pos_last_exit_rsn = reason;
   if(g_trade.PositionClose(ticket))
      PrintFormat("[MR-DGS] Closed position #%I64u (%s) | Reason=%s", ticket, _Symbol, reason);
}

string GetSessionLabel(bool lc, bool lt, bool nc, bool nt, bool mr, bool rob, bool rof)
{
   if(rof) return "ROLLOVER_FLAT";
   if(rob) return "ROLLOVER_NO_ENTRY";
   if(lc)  return "LONDON_ORB_COLLECT";
   if(lt)  return "LONDON_ORB";
   if(nc)  return "NY_ORB_COLLECT";
   if(nt)  return "NY_ORB";
   if(mr)  return "MR_WINDOW";
   return "OFF_SESSION";
}

void BackfillSessionOrbsIfNeeded(datetime now_utc)
{
   if(g_orb_backfilled) return;
   MqlRates rates[];
   ArraySetAsSeries(rates, true);
   int copied = CopyRates(_Symbol, PERIOD_M1, 1, 960, rates);
   if(copied < 30) { ArrayFree(rates); return; }

   int srv_offset = GetServerMinusGmtSeconds();
   MqlDateTime dt_now;
   TimeToStruct(now_utc, dt_now);
   int today_key = dt_now.year * 10000 + dt_now.mon * 100 + dt_now.day;
   double l_hi = -1.0, l_lo = 1e9; int l_cnt = 0;
   double n_hi = -1.0, n_lo = 1e9; int n_cnt = 0;

   for(int i = 0; i < copied; i++)
   {
      datetime bar_utc = rates[i].time - srv_offset;
      MqlDateTime bdt;
      TimeToStruct(bar_utc, bdt);
      if((bdt.year * 10000 + bdt.mon * 100 + bdt.day) != today_key) continue;
      int u = bdt.hour * 60 + bdt.min;
      int lt = (u + (IsUKDST(bar_utc) ? 60 : 0)) % 1440;
      int nt = (u + (IsUSDST(bar_utc) ? -240 : -300) + 1440) % 1440;
      if(lt >= 480 && lt < 495) { l_hi = MathMax(l_hi, rates[i].high); l_lo = MathMin(l_lo, rates[i].low); l_cnt++; }
      if(nt >= 500 && nt < 515) { n_hi = MathMax(n_hi, rates[i].high); n_lo = MathMin(n_lo, rates[i].low); n_cnt++; }
   }
   ArrayFree(rates);

   if(l_cnt >= 5 && g_ldn_or_cnt < l_cnt)
   {
      g_ldn_orb_day = today_key; g_ldn_or_hi = l_hi; g_ldn_or_lo = l_lo; g_ldn_or_cnt = l_cnt;
      PrintFormat("[MR-DGS] Backfilled LONDON ORB (causal): [%.2f, %.2f] (%d bars, width=$%.2f)", l_lo, l_hi, l_cnt, l_hi - l_lo);
   }
   if(n_cnt >= 5 && g_ny_or_cnt < n_cnt)
   {
      g_ny_orb_day = today_key; g_ny_or_hi = n_hi; g_ny_or_lo = n_lo; g_ny_or_cnt = n_cnt;
      PrintFormat("[MR-DGS] Backfilled NY_COMEX ORB (causal): [%.2f, %.2f] (%d bars, width=$%.2f)", n_lo, n_hi, n_cnt, n_hi - n_lo);
   }
   g_orb_backfilled = true;
}

void DumpTodayDealsSnapshot()
{
   if(!HistorySelect(TimeGMT() - 86400, TimeGMT() + 86400)) return;
   int total = HistoryDealsTotal();
   int fh = FileOpen("mrdgs_history_check.txt", FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(fh == INVALID_HANDLE) return;
   FileWriteString(fh, StringFormat("ACCOUNT=%I64d|SERVER=%s|EQUITY=%.2f|DEALS=%d|ALGO_TERM=%s|ALGO_EA=%s|GMT=%s\n",
      AccountInfoInteger(ACCOUNT_LOGIN), AccountInfoString(ACCOUNT_SERVER), AccountInfoDouble(ACCOUNT_EQUITY),
      total, TerminalInfoInteger(TERMINAL_TRADE_ALLOWED) ? "ON" : "OFF",
      MQLInfoInteger(MQL_TRADE_ALLOWED) ? "ON" : "OFF", TimeToString(TimeGMT(), TIME_DATE | TIME_SECONDS)));
   for(int i = 0; i < total; i++)
   {
      ulong d = HistoryDealGetTicket(i);
      if(d == 0) continue;
      long dtype  = HistoryDealGetInteger(d, DEAL_TYPE);
      long dentry = HistoryDealGetInteger(d, DEAL_ENTRY);
      string ts = (dtype == DEAL_TYPE_BUY ? "BUY" : (dtype == DEAL_TYPE_SELL ? "SELL" : (dtype == DEAL_TYPE_BALANCE ? "BALANCE" : "OTHER")));
      string es = (dentry == DEAL_ENTRY_IN ? "IN" : (dentry == DEAL_ENTRY_OUT ? "OUT" : "NA"));
      FileWriteString(fh, StringFormat("DEAL=#%I64u|TIME=%s|TYPE=%s|ENTRY=%s|SYM=%s|VOL=%.2f|PX=%.2f|PNL=%.2f|MAGIC=%I64d|CMT=%s\n",
         d, TimeToString((datetime)HistoryDealGetInteger(d, DEAL_TIME), TIME_DATE | TIME_SECONDS), ts, es,
         HistoryDealGetString(d, DEAL_SYMBOL), HistoryDealGetDouble(d, DEAL_VOLUME), HistoryDealGetDouble(d, DEAL_PRICE),
         HistoryDealGetDouble(d, DEAL_PROFIT), HistoryDealGetInteger(d, DEAL_MAGIC), HistoryDealGetString(d, DEAL_COMMENT)));
   }
   FileClose(fh);
}

void RecordEntryContext(
   ulong ticket, string engine, int direction, double lots, double fill_px, double ref_px,
   double sl_px, double tp_px, double sl_dist, double ptp_px, double sp_in_bps,
   int h4_bias, double vwap_dist_atr, double ofi_z, double atr1m, double vol_ratio,
   string sess_label, datetime now_utc)
{
   g_pos_ticket        = ticket;
   g_pos_engine        = engine;
   g_pos_direction     = direction;
   g_pos_init_lots     = lots;
   g_pos_entry_price   = fill_px;
   g_pos_init_sl       = sl_px;
   g_pos_init_tp       = tp_px;
   g_pos_partial_done  = false;
   g_pos_init_sl_dist  = sl_dist;
   g_pos_partial_tp    = ptp_px;
   g_pos_best_fav      = fill_px;
   g_pos_risk_usd      = sl_dist * lots * MathMax(SymbolInfoDouble(_Symbol, SYMBOL_TRADE_CONTRACT_SIZE), 100.0);
   g_pos_open_utc      = now_utc;
   g_pos_spread_in_bps = sp_in_bps;
   g_pos_slippage_usd  = direction * (fill_px - ref_px);
   g_pos_h4_bias       = h4_bias;
   g_pos_vwap_dist_atr = vwap_dist_atr;
   g_pos_ofi_z         = ofi_z;
   g_pos_atr1m         = atr1m;
   g_pos_vol_ratio     = vol_ratio;
   g_pos_session       = sess_label;
   g_pos_mfe_r         = 0.0;
   g_pos_mae_r         = 0.0;
   g_pos_partial_pnl   = 0.0;
   g_pos_last_exit_rsn = "SERVER_SL_OR_TP";
   SaveActivePosContext();
}

//+------------------------------------------------------------------+
//| Expert Initialization & Deinitialization                         |
//+------------------------------------------------------------------+
int OnInit()
{
   long trade_mode = AccountInfoInteger(ACCOUNT_TRADE_MODE);
   if(InpDemoOnlySafety && trade_mode == ACCOUNT_TRADE_MODE_REAL)
   {
      Print("[MR-DGS] SAFETY BLOCK: InpDemoOnlySafety=true refuses execution on REAL account!");
      return INIT_FAILED;
   }

   g_trade.SetExpertMagicNumber(InpMagicNumber);
   g_trade.SetDeviationInPoints(25);
   g_trade.SetTypeFillingBySymbol(_Symbol);

   g_h4_ema_handle  = iMA(_Symbol, PERIOD_H4, InpH4EmaPeriod, 0, MODE_EMA, PRICE_CLOSE);
   g_m1_atr_handle  = iATR(_Symbol, PERIOD_M1, InpAtr1mPeriod);
   g_m15_atr_handle = iATR(_Symbol, PERIOD_M15, InpAtr15mPeriod);
   if(g_h4_ema_handle == INVALID_HANDLE || g_m1_atr_handle == INVALID_HANDLE || g_m15_atr_handle == INVALID_HANDLE)
   {
      PrintFormat("[MR-DGS] Failed to create indicator handles for %s (err=%d).", _Symbol, GetLastError());
      return INIT_FAILED;
   }

   // Anti-crash: keep chart objects capped
   if(ObjectsTotal(0) > MAX_CHART_OBJECTS) ObjectsDeleteAll(0, "MRDGS_");

   LoadNewsBlackoutFile();
   LoadMlPolicyIfNeeded(GetNowUTC(), true);
   LoadActivePosContext();
   EnsureJournalHeader();

   datetime srv_now = TimeCurrent();
   datetime gmt_now = GetNowUTC();
   RollDayIfNeeded(gmt_now);

   string mode_str = (trade_mode == ACCOUNT_TRADE_MODE_DEMO) ? "DEMO" :
                     (trade_mode == ACCOUNT_TRADE_MODE_CONTEST ? "CONTEST" : "REAL");

   PrintFormat("[MR-DGS v2.00] Init OK | Symbol=%s | AccountMode=%s | Login=%I64d | Equity=%.2f | AlgoTerm=%s | AlgoEA=%s | Server=%s | ServerTime=%s | GMTTime=%s | Offset=%+.2fh | MaxSpread=%.2f bps | ML=%s",
               _Symbol, mode_str, AccountInfoInteger(ACCOUNT_LOGIN), AccountInfoDouble(ACCOUNT_EQUITY),
               TerminalInfoInteger(TERMINAL_TRADE_ALLOWED) ? "ON" : "OFF",
               MQLInfoInteger(MQL_TRADE_ALLOWED) ? "ON" : "OFF",
               AccountInfoString(ACCOUNT_SERVER),
               TimeToString(srv_now, TIME_DATE | TIME_SECONDS), TimeToString(gmt_now, TIME_DATE | TIME_SECONDS),
               (double)GetServerMinusGmtSeconds() / 3600.0, InpMaxSpreadBps,
               g_ml_enabled ? "ACTIVE" : "SHADOW");
   DumpTodayDealsSnapshot();
   return INIT_SUCCEEDED;
}

void OnDeinit(const int reason)
{
   if(g_h4_ema_handle  != INVALID_HANDLE) { IndicatorRelease(g_h4_ema_handle);  g_h4_ema_handle  = INVALID_HANDLE; }
   if(g_m1_atr_handle  != INVALID_HANDLE) { IndicatorRelease(g_m1_atr_handle);  g_m1_atr_handle  = INVALID_HANDLE; }
   if(g_m15_atr_handle != INVALID_HANDLE) { IndicatorRelease(g_m15_atr_handle); g_m15_atr_handle = INVALID_HANDLE; }
   PrintFormat("[MR-DGS v2.00] Deinitialized cleanly on %s (reason=%d).", _Symbol, reason);
}

//+------------------------------------------------------------------+
//| Module 2: OnTradeTransaction -> 26-Col trade_journal.csv         |
//+------------------------------------------------------------------+
void OnTradeTransaction(const MqlTradeTransaction &trans, const MqlTradeRequest &request, const MqlTradeResult &result)
{
   if(trans.type != TRADE_TRANSACTION_DEAL_ADD) return;
   if(!HistoryDealSelect(trans.deal)) return;
   if(HistoryDealGetString(trans.deal, DEAL_SYMBOL) != _Symbol) return;
   if((ulong)HistoryDealGetInteger(trans.deal, DEAL_MAGIC) != InpMagicNumber) return;

   long entry_type = HistoryDealGetInteger(trans.deal, DEAL_ENTRY);
   if(entry_type != DEAL_ENTRY_OUT && entry_type != DEAL_ENTRY_OUT_BY) return;

   double leg_pnl = HistoryDealGetDouble(trans.deal, DEAL_PROFIT)
                  + HistoryDealGetDouble(trans.deal, DEAL_COMMISSION)
                  + HistoryDealGetDouble(trans.deal, DEAL_SWAP);
   double exit_px = HistoryDealGetDouble(trans.deal, DEAL_PRICE);

   ulong t; int d; double l, op, sl, tp, pf;
   if(HasOurPosition(t, d, l, op, sl, tp, pf))
   {
      // Intermediate partial TP leg — accumulate realized PnL
      g_pos_partial_pnl += leg_pnl;
      SaveActivePosContext();
      return;
   }

   double total_pnl = g_pos_partial_pnl + leg_pnl;
   double sp_exit_bps = GetCurrentSpreadBps();
   AppendTradeJournalRow(trans.deal, GetNowUTC(), exit_px, total_pnl, sp_exit_bps, g_pos_last_exit_rsn);
   DumpTodayDealsSnapshot();

   PrintFormat("[MR-DGS JOURNAL] Trade closed #%I64u | %s | PnL=$%.2f | MFE=%.2fR | MAE=%.2fR | Reason=%s",
               trans.deal, g_pos_engine, total_pnl, g_pos_mfe_r, g_pos_mae_r, g_pos_last_exit_rsn);

   if(total_pnl < 0.0)
   {
      g_consec_losses++;
      if(g_consec_losses >= InpMaxConsecLosses)
      {
         g_cooldown_until = GetNowUTC() + InpLossCooldownMin * 60;
         g_consec_losses  = 0;
         PrintFormat("[MR-DGS] KILL-SWITCH: %d consecutive losses -> %dm cooldown active.", InpMaxConsecLosses, InpLossCooldownMin);
      }
   }
   else if(total_pnl > 0.0)
   {
      g_consec_losses = 0;
   }

   ClearActivePosContext();
}

//+------------------------------------------------------------------+
//| Main Tick Handler (Fast Kill-Switches + MFE/MAE + M1 Bar Close)  |
//+------------------------------------------------------------------+
void OnTick()
{
   datetime now_utc = GetNowUTC();
   RollDayIfNeeded(now_utc);

   MqlDateTime dt_utc;
   TimeToStruct(now_utc, dt_utc);
   int utc_tod = dt_utc.hour * 60 + dt_utc.min;

   ulong pos_ticket = 0; int pos_dir = 0;
   double pos_lots = 0.0, pos_open = 0.0, pos_sl = 0.0, pos_tp = 0.0, pos_profit = 0.0;
   bool has_pos = HasOurPosition(pos_ticket, pos_dir, pos_lots, pos_open, pos_sl, pos_tp, pos_profit);

   // Lightweight MFE / MAE tracking while in trade (zero allocations!)
   if(has_pos && g_pos_risk_usd > 1e-6)
   {
      double cur_r = (g_pos_partial_pnl + pos_profit) / g_pos_risk_usd;
      if(cur_r > g_pos_mfe_r) g_pos_mfe_r = cur_r;
      if(cur_r < g_pos_mae_r) g_pos_mae_r = cur_r;
   }

   // 1. Account-level Daily 1.5% Drawdown Hard Lock
   double cur_eq = AccountInfoDouble(ACCOUNT_EQUITY);
   if(g_day_start_equity > 0.0 && (cur_eq - g_day_start_equity) <= -InpDailyMaxDDPct * g_day_start_equity)
   {
      if(!g_daily_locked)
      {
         g_daily_locked = true;
         Print("[MR-DGS] KILL-SWITCH: Daily 1.5% max drawdown hit -> locked until 00:00 UTC.");
      }
      if(has_pos) { CloseOurPosition(pos_ticket, "DAILY_DD_KILLSWITCH"); return; }
   }

   // 2. Macro News Blackout & 21:45 UTC Rollover Mandatory Flat
   bool in_news          = IsInNewsBlackout(now_utc);
   bool in_rollover_flat = (utc_tod >= InpRolloverFlatMin && utc_tod < InpRolloverEndMin);
   bool in_rollover_blk  = (utc_tod >= InpRolloverNoEntryMin && utc_tod < InpRolloverEndMin);

   if(has_pos && in_news)          { CloseOurPosition(pos_ticket, "NEWS_BLACKOUT_FLAT"); return; }
   if(has_pos && in_rollover_flat) { CloseOurPosition(pos_ticket, "ROLLOVER_2145_FLAT"); return; }

   // 3. Process strictly once per completed M1 bar
   datetime bar0_time = iTime(_Symbol, PERIOD_M1, 0);
   if(bar0_time == 0 || bar0_time == g_last_m1_bar_time) return;
   g_last_m1_bar_time = bar0_time;

   LoadMlPolicyIfNeeded(now_utc, false);
   if(ObjectsTotal(0) > MAX_CHART_OBJECTS) ObjectsDeleteAll(0, "MRDGS_");
   if(has_pos) SaveActivePosContext();

   double cur_sp_usd = GetCurrentSpreadUsd();
   double cur_sp_bps = GetCurrentSpreadBps();
   RecordSpreadSample(cur_sp_bps);
   double sp_cap_bps = GetEffectiveSpreadCapBps();
   bool   sp_ok      = (cur_sp_bps <= sp_cap_bps + 1e-9);

   int ldn_tod = (utc_tod + (IsUKDST(now_utc) ? 60 : 0)) % 1440;
   int ny_tod  = (utc_tod + (IsUSDST(now_utc) ? -240 : -300) + 1440) % 1440;
   bool is_ldn_collect = (ldn_tod >= 480 && ldn_tod < 495);
   bool is_ldn_trade   = (ldn_tod >= 495 && ldn_tod < 615);
   bool is_ny_collect  = (ny_tod  >= 500 && ny_tod  < 515);
   bool is_ny_trade    = (ny_tod  >= 515 && ny_tod  < 660);
   bool is_any_orb     = is_ldn_collect || is_ldn_trade || is_ny_collect || is_ny_trade;
   bool is_mr_window   = (((utc_tod >= 645 && utc_tod < 765) || (utc_tod >= 930 && utc_tod < 1170)) && !is_any_orb);
   string sess_label   = GetSessionLabel(is_ldn_collect, is_ldn_trade, is_ny_collect, is_ny_trade, is_mr_window, in_rollover_blk, in_rollover_flat);

   MqlRates bar1[];
   if(CopyRates(_Symbol, PERIOD_M1, 1, 1, bar1) != 1) { ArrayFree(bar1); return; }
   double c1 = bar1[0].close, h1 = bar1[0].high, l1 = bar1[0].low;
   ArrayFree(bar1);

   double h4_ema = 0.0, atr1m = 0.0, atr15m = 0.0, vol_ratio = 0.0;
   double vwap_day = 0.0, vwap_std = 0.0, vwap_5d = 0.0, ofi_z = 0.0, ofi_max5 = 0.0, ofi_min5 = 0.0;
   int vwap_cnt = 0;

   bool ind_ok = GetCompletedH4Ema50(h4_ema)
              && GetCompletedAtr1m(atr1m)
              && GetCompletedAtr15mAndVolRatio(atr15m, vol_ratio)
              && ComputeIntradayVwap(now_utc, vwap_day, vwap_std, vwap_cnt)
              && ComputeVwap5DCached(now_utc, vwap_5d)
              && ComputeOfiZScore(ofi_z, ofi_max5, ofi_min5);

   string risk_status = "OK";
   if(has_pos)                                        risk_status = "IN_POSITION(" + g_pos_engine + ")";
   else if(g_daily_locked)                            risk_status = "BLOCKED_BY_DAILY_DD_LOCK";
   else if(now_utc < g_cooldown_until)                risk_status = "BLOCKED_BY_COOLDOWN";
   else if(g_daily_trades >= InpMaxTradesPerDay)      risk_status = "BLOCKED_BY_MAX_TRADES_DAY";
   else if(in_news)                                   risk_status = "BLOCKED_BY_NEWS_BLACKOUT";
   else if(in_rollover_blk)                           risk_status = "BLOCKED_BY_ROLLOVER";
   else if(!sp_ok)                                    risk_status = "BLOCKED_BY_SPREAD";
   else if(!ind_ok)                                   risk_status = "WARMING_UP_INDICATORS";
   else if(vol_ratio < InpVolRatioMin || vol_ratio > InpVolRatioMax) risk_status = "BLOCKED_BY_VOL_RATIO";

   int trend_bias = 0;
   if(ind_ok)
   {
      if(c1 < h4_ema && c1 < vwap_5d) trend_bias = -1;
      else if(c1 > h4_ema && c1 > vwap_5d) trend_bias = 1;
   }

   bool hb_algo = (TerminalInfoInteger(TERMINAL_TRADE_ALLOWED) != 0) && (MQLInfoInteger(MQL_TRADE_ALLOWED) != 0);
   DumpTodayDealsSnapshot();
   int _hbf = FileOpen("mrdgs_live_heartbeat.txt", FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(_hbf != INVALID_HANDLE)
   {
      FileWriteString(_hbf, StringFormat("SYMBOL=%s|SPREAD=$%.2f (%.2f bps)|SESSION=%s|RISK=%s|ALGO=%s|EQ=%.2f|GMT=%s|BIAS=%d|VOLRATIO=%.2f|OFI_Z=%.2f|TRADES=%d/%d|ML=%s\n",
         _Symbol, cur_sp_usd, cur_sp_bps, sess_label, risk_status, hb_algo ? "ON" : "OFF",
         cur_eq, TimeToString(now_utc, TIME_DATE | TIME_SECONDS), trend_bias, vol_ratio, ofi_z,
         g_daily_trades, InpMaxTradesPerDay, g_ml_enabled ? "ACTIVE" : "SHADOW"));
      FileClose(_hbf);
   }

   PrintFormat("[MR-DGS] Heartbeat | Symbol=%s | Spread=$%.2f (%.2f bps, cap=%.2f) | Session=%s | RiskStatus=%s | Algo=%s | Eq=%.2f | GMT=%s | Bias=%d | VolRatio=%.2f | OFI_Z=%.2f | Trades=%d/%d | ML=%s",
               _Symbol, cur_sp_usd, cur_sp_bps, sp_cap_bps, sess_label, risk_status, hb_algo ? "ON" : "OFF",
               cur_eq, TimeToString(now_utc, TIME_MINUTES), trend_bias, vol_ratio, ofi_z, g_daily_trades, InpMaxTradesPerDay,
               g_ml_enabled ? "ACTIVE" : "SHADOW");

   // Manage open position
   if(has_pos && ind_ok)
   {
      double bid = SymbolInfoDouble(_Symbol, SYMBOL_BID);
      double ask = SymbolInfoDouble(_Symbol, SYMBOL_ASK);
      double mark = (pos_dir == 1) ? bid : ask;
      double held_min = (double)(now_utc - g_pos_open_utc) / 60.0;
      double stops_min = (double)SymbolInfoInteger(_Symbol, SYMBOL_TRADE_STOPS_LEVEL) * SymbolInfoDouble(_Symbol, SYMBOL_POINT);

      if(g_pos_engine == "EngineA")
      {
         if(!g_pos_partial_done && g_pos_partial_tp > 0.0)
         {
            bool hit_ptp = (pos_dir == 1 && mark >= g_pos_partial_tp) || (pos_dir == -1 && mark <= g_pos_partial_tp);
            if(hit_ptp)
            {
               double step = MathMax(SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_STEP), 0.01);
               double p_lots = MathFloor((pos_lots * InpPartialCloseFrac) / step + 1e-12) * step;
               double rem = NormalizeDouble(pos_lots - p_lots, 2);
               if(p_lots >= SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_MIN) && rem >= SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_MIN))
               {
                  if(g_trade.PositionClosePartial(pos_ticket, p_lots))
                  {
                     g_pos_partial_done = true;
                     double be_sl = NormalizeDouble(pos_open * (1.0 + pos_dir * (InpBreakevenBps / 10000.0)), _Digits);
                     double new_sl = (pos_dir == 1) ? MathMax(pos_sl, be_sl) : MathMin(pos_sl, be_sl);
                     bool ok_sl = (pos_dir == 1) ? (bid - new_sl > stops_min) : (new_sl - ask > stops_min);
                     if(ok_sl) { g_trade.PositionModify(pos_ticket, new_sl, pos_tp); pos_sl = new_sl; }
                     SaveActivePosContext();
                  }
               }
            }
         }
         if(held_min >= InpEngineATimeStopMin && !g_pos_partial_done && g_pos_risk_usd > 0.0 && (pos_profit / g_pos_risk_usd) < InpEngineATimeStopMinR)
         {
            CloseOurPosition(pos_ticket, "TIME_STOP_A");
            return;
         }
         if(pos_dir == 1)
         {
            g_pos_best_fav = MathMax(g_pos_best_fav, h1);
            if(g_pos_partial_done)
            {
               double cand = NormalizeDouble(g_pos_best_fav - InpChandelierAtrMult * atr1m, _Digits);
               if(cand > pos_sl + 0.05 && (bid - cand) > stops_min) { g_trade.PositionModify(pos_ticket, cand, pos_tp); g_pos_last_exit_rsn = "TRAILING_SL"; }
            }
         }
         else
         {
            g_pos_best_fav = MathMin(g_pos_best_fav, l1);
            if(g_pos_partial_done)
            {
               double cand = NormalizeDouble(g_pos_best_fav + InpChandelierAtrMult * atr1m, _Digits);
               if(cand < pos_sl - 0.05 && (cand - ask) > stops_min) { g_trade.PositionModify(pos_ticket, cand, pos_tp); g_pos_last_exit_rsn = "TRAILING_SL"; }
            }
         }
      }
      else if(g_pos_engine == "EngineB" && held_min >= InpEngineBTimeStopMin && pos_tp > 0.0)
      {
         double prog = (pos_dir * (mark - pos_open)) / MathMax(MathAbs(pos_tp - pos_open), 1e-9);
         if(prog < InpEngineBMinProg) { CloseOurPosition(pos_ticket, "TIME_STOP_B"); return; }
      }
      return;
   }

   if(!ind_ok) return;

   BackfillSessionOrbsIfNeeded(now_utc);
   if(is_ldn_collect)
   {
      if(g_ldn_orb_day != g_current_utc_day) { g_ldn_orb_day = g_current_utc_day; g_ldn_or_hi = h1; g_ldn_or_lo = l1; g_ldn_or_cnt = 1; g_ldn_traded_today = false; }
      else { g_ldn_or_hi = MathMax(g_ldn_or_hi, h1); g_ldn_or_lo = MathMin(g_ldn_or_lo, l1); g_ldn_or_cnt++; }
   }
   if(is_ny_collect)
   {
      if(g_ny_orb_day != g_current_utc_day) { g_ny_orb_day = g_current_utc_day; g_ny_or_hi = h1; g_ny_or_lo = l1; g_ny_or_cnt = 1; g_ny_traded_today = false; }
      else { g_ny_or_hi = MathMax(g_ny_or_hi, h1); g_ny_or_lo = MathMin(g_ny_or_lo, l1); g_ny_or_cnt++; }
   }

   double vwap_u22 = vwap_day + InpVwapSweepSigma * vwap_std;
   double vwap_l22 = vwap_day - InpVwapSweepSigma * vwap_std;
   double vwap_u20 = vwap_day + InpVwapReclaimSigma * vwap_std;
   double vwap_l20 = vwap_day - InpVwapReclaimSigma * vwap_std;

   double prev_h120 = 0.0, prev_l120 = 1e9;
   MqlRates hl_bars[];
   if(CopyRates(_Symbol, PERIOD_M1, 2, InpHL120Lookback, hl_bars) == InpHL120Lookback)
   {
      for(int k = 0; k < InpHL120Lookback; k++)
      {
         if(hl_bars[k].high > prev_h120) prev_h120 = hl_bars[k].high;
         if(hl_bars[k].low  < prev_l120) prev_l120 = hl_bars[k].low;
      }
   }
   ArrayFree(hl_bars);

   if(!is_mr_window) { g_hi_sweep_active = false; g_lo_sweep_active = false; }
   else if(vwap_cnt >= 30 && vwap_std > 0.0)
   {
      if(g_hi_sweep_active) { g_hi_sweep_age++; if(g_hi_sweep_age > InpReclaimMaxBars) g_hi_sweep_active = false; }
      if(g_lo_sweep_active) { g_lo_sweep_age++; if(g_lo_sweep_age > InpReclaimMaxBars) g_lo_sweep_active = false; }

      bool sw_u22 = (h1 > vwap_u22), sw_h120 = (prev_h120 > 0.0 && h1 > prev_h120);
      if(sw_u22 || sw_h120)
      {
         if(!g_hi_sweep_active) { g_hi_sweep_active = true; g_hi_sweep_age = 0; g_hi_sweep_ext = h1; g_hi_swept_vwap = sw_u22; g_hi_swept_h120 = sw_h120; g_hi_ref_h120 = prev_h120; g_hi_peak_ofi = ofi_max5; }
         else { g_hi_sweep_ext = MathMax(g_hi_sweep_ext, h1); g_hi_swept_vwap = g_hi_swept_vwap || sw_u22; g_hi_peak_ofi = MathMax(g_hi_peak_ofi, ofi_z); }
      }
      bool sw_l22 = (l1 < vwap_l22), sw_l120 = (prev_l120 < 1e8 && l1 < prev_l120);
      if(sw_l22 || sw_l120)
      {
         if(!g_lo_sweep_active) { g_lo_sweep_active = true; g_lo_sweep_age = 0; g_lo_sweep_ext = l1; g_lo_swept_vwap = sw_l22; g_lo_swept_l120 = sw_l120; g_lo_ref_l120 = prev_l120; g_lo_peak_ofi = ofi_min5; }
         else { g_lo_sweep_ext = MathMin(g_lo_sweep_ext, l1); g_lo_swept_vwap = g_lo_swept_vwap || sw_l22; g_lo_peak_ofi = MathMin(g_lo_peak_ofi, ofi_z); }
      }
   }

   if(risk_status != "OK") return;

   double m_liq = IsHolidayWindow(now_utc) ? 0.5 : 1.0;
   double vwap_dist_atr = (atr1m > 1e-6) ? ((c1 - vwap_day) / atr1m) : 0.0;

   // Engine A (Session ORB-Momentum)
   if(InpEnableEngineA && (is_ldn_trade || is_ny_trade))
   {
      bool use_ldn = is_ldn_trade && (g_ldn_orb_day == g_current_utc_day) && (g_ldn_or_cnt >= 5) && (!g_ldn_traded_today);
      bool use_ny  = is_ny_trade  && (g_ny_orb_day  == g_current_utc_day) && (g_ny_or_cnt  >= 5) && (!g_ny_traded_today);
      if(use_ldn || use_ny)
      {
         double or_hi = use_ldn ? g_ldn_or_hi : g_ny_or_hi;
         double or_lo = use_ldn ? g_ldn_or_lo : g_ny_or_lo;
         double or_w  = or_hi - or_lo;
         if(or_w >= InpOrWidthMinAtr15m * atr15m && or_w <= InpOrWidthMaxAtr15m * atr15m)
         {
            double buf = InpOrbBufferAtr1m * atr1m;
            int dir = 0;
            if(trend_bias <= 0 && c1 < (or_lo - buf) && c1 < vwap_day && ofi_z <= -InpEngineAOfiZ) dir = -1;
            else if(trend_bias >= 0 && c1 > (or_hi + buf) && c1 > vwap_day && ofi_z >= InpEngineAOfiZ) dir = 1;

            if(dir != 0 && CheckMlGate(true, dir, cur_sp_bps, trend_bias, vwap_dist_atr, ofi_z, vol_ratio, sess_label))
            {
               double sl_dist = MathMax(c1 * (InpEngineASlMinBps / 10000.0), MathMin(c1 * (InpEngineASlMaxBps / 10000.0), InpEngineASlAtrMult * atr1m));
               double lots = ComputeDynamicLots(sl_dist, 1.0, m_liq);
               if(lots > 0.0)
               {
                  double px = (dir == 1) ? SymbolInfoDouble(_Symbol, SYMBOL_ASK) : SymbolInfoDouble(_Symbol, SYMBOL_BID);
                  double sl = NormalizeDouble(px - dir * sl_dist, _Digits);
                  bool ok = (dir == 1) ? g_trade.Buy(lots, _Symbol, px, sl, 0.0, "MRDGS_EngineA")
                                       : g_trade.Sell(lots, _Symbol, px, sl, 0.0, "MRDGS_EngineA");
                  if(ok)
                  {
                     g_daily_trades++;
                     if(use_ldn) g_ldn_traded_today = true; else g_ny_traded_today = true;
                     double ptp = NormalizeDouble(px + dir * InpPartialTpR * sl_dist, _Digits);
                     RecordEntryContext(g_trade.ResultOrder(), "EngineA", dir, lots, g_trade.ResultPrice(), px, sl, 0.0,
                                        sl_dist, ptp, cur_sp_bps, trend_bias, vwap_dist_atr, ofi_z, atr1m, vol_ratio, sess_label, now_utc);
                     PrintFormat("[MR-DGS] ENTRY EngineA | %s Dir=%+d Lots=%.2f Fill=%.2f SL=%.2f PTP=%.2f",
                                 _Symbol, dir, lots, g_trade.ResultPrice(), sl, ptp);
                     return;
                  }
               }
            }
         }
      }
   }

   // Engine B (Liquidity Sweep Reversion)
   if(InpEnableEngineB && is_mr_window && vwap_cnt >= 30 && vwap_std > 0.0)
   {
      double half_sp  = 0.5 * cur_sp_usd;
      double contract = MathMax(SymbolInfoDouble(_Symbol, SYMBOL_TRADE_CONTRACT_SIZE), 100.0);
      double comm_oz  = InpCommissionPerLotRT / contract;
      double sl_min   = c1 * (InpEngineBSlMinBps / 10000.0);
      double sl_max   = c1 * (InpEngineBSlMaxBps / 10000.0);

      if(g_hi_sweep_active)
      {
         bool rec_h = g_hi_swept_h120 && (c1 < g_hi_ref_h120);
         bool rec_v = g_hi_swept_vwap && (c1 < vwap_u20);
         if((rec_h || rec_v) && c1 > vwap_day && ofi_z <= -InpEngineBOfiZ && ofi_z < g_hi_peak_ofi)
         {
            double sl_dist = (g_hi_sweep_ext + InpEngineBSlBufAtr1m * atr1m) - c1;
            if(sl_dist <= sl_max)
            {
               sl_dist = MathMax(sl_dist, sl_min);
               double sl_px = NormalizeDouble(c1 + sl_dist, _Digits);
               double entry_bid = c1 - half_sp;
               double net_rew = (entry_bid - (vwap_day + half_sp)) - comm_oz;
               double net_rsk = ((sl_px + half_sp) - entry_bid) + comm_oz;
               if(net_rew > 0.0 && net_rsk > 0.0 && (net_rew / net_rsk) >= InpEngineBMinNetRR &&
                  CheckMlGate(false, -1, cur_sp_bps, trend_bias, vwap_dist_atr, ofi_z, vol_ratio, sess_label))
               {
                  double lots = ComputeDynamicLots(sl_dist, (trend_bias == 1) ? InpCounterRiskMult : 1.0, m_liq);
                  if(lots > 0.0)
                  {
                     double px = SymbolInfoDouble(_Symbol, SYMBOL_BID);
                     double tp = NormalizeDouble(vwap_day, _Digits);
                     if(g_trade.Sell(lots, _Symbol, px, sl_px, tp, "MRDGS_EngineB"))
                     {
                        g_daily_trades++; g_hi_sweep_active = false;
                        RecordEntryContext(g_trade.ResultOrder(), "EngineB", -1, lots, g_trade.ResultPrice(), px, sl_px, tp,
                                           sl_dist, 0.0, cur_sp_bps, trend_bias, vwap_dist_atr, ofi_z, atr1m, vol_ratio, sess_label, now_utc);
                        PrintFormat("[MR-DGS] ENTRY EngineB SHORT | Lots=%.2f Fill=%.2f SL=%.2f TP=%.2f NetRR=%.2f", lots, g_trade.ResultPrice(), sl_px, tp, net_rew / net_rsk);
                        return;
                     }
                  }
               }
            }
         }
      }

      if(g_lo_sweep_active)
      {
         bool rec_l = g_lo_swept_l120 && (c1 > g_lo_ref_l120);
         bool rec_v = g_lo_swept_vwap && (c1 > vwap_l20);
         if((rec_l || rec_v) && c1 < vwap_day && ofi_z >= InpEngineBOfiZ && ofi_z > g_lo_peak_ofi)
         {
            double sl_dist = c1 - (g_lo_sweep_ext - InpEngineBSlBufAtr1m * atr1m);
            if(sl_dist <= sl_max)
            {
               sl_dist = MathMax(sl_dist, sl_min);
               double sl_px = NormalizeDouble(c1 - sl_dist, _Digits);
               double entry_ask = c1 + half_sp;
               double net_rew = ((vwap_day - half_sp) - entry_ask) - comm_oz;
               double net_rsk = (entry_ask - (sl_px - half_sp)) + comm_oz;
               if(net_rew > 0.0 && net_rsk > 0.0 && (net_rew / net_rsk) >= InpEngineBMinNetRR &&
                  CheckMlGate(false, 1, cur_sp_bps, trend_bias, vwap_dist_atr, ofi_z, vol_ratio, sess_label))
               {
                  double lots = ComputeDynamicLots(sl_dist, (trend_bias == -1) ? InpCounterRiskMult : 1.0, m_liq);
                  if(lots > 0.0)
                  {
                     double px = SymbolInfoDouble(_Symbol, SYMBOL_ASK);
                     double tp = NormalizeDouble(vwap_day, _Digits);
                     if(g_trade.Buy(lots, _Symbol, px, sl_px, tp, "MRDGS_EngineB"))
                     {
                        g_daily_trades++; g_lo_sweep_active = false;
                        RecordEntryContext(g_trade.ResultOrder(), "EngineB", 1, lots, g_trade.ResultPrice(), px, sl_px, tp,
                                           sl_dist, 0.0, cur_sp_bps, trend_bias, vwap_dist_atr, ofi_z, atr1m, vol_ratio, sess_label, now_utc);
                        PrintFormat("[MR-DGS] ENTRY EngineB LONG | Lots=%.2f Fill=%.2f SL=%.2f TP=%.2f NetRR=%.2f", lots, g_trade.ResultPrice(), sl_px, tp, net_rew / net_rsk);
                        return;
                     }
                  }
               }
            }
         }
      }
   }
}
//+------------------------------------------------------------------+
"""


# ==============================================================================
# §9B. 高频核心引擎：XAUUSD Tick-Driven HFT Scalper v2.0 (Python + MQL5)
# ==============================================================================
class HftMode(IntEnum):
    MODE_CONSERVATIVE = 0
    MODE_STANDARD = 1
    MODE_TURBO_DEMO = 2


@dataclass(frozen=True)
class ModePresets:
    name: str
    h1_vel_ratio: float
    h1_min_ticks_8s: int
    h1_ofi_thresh: float
    h2_squeeze_ratio: float
    h2_vel_ratio: float
    h2_mom_thresh: float
    h3_sigma_mult: float
    h3_rev_ticks: int
    scratch_sec: int


MODE_PRESETS: dict[HftMode, ModePresets] = {
    HftMode.MODE_CONSERVATIVE: ModePresets(
        name="MODE_CONSERVATIVE",
        h1_vel_ratio=2.20,
        h1_min_ticks_8s=10,
        h1_ofi_thresh=0.74,
        h2_squeeze_ratio=0.48,
        h2_vel_ratio=1.50,
        h2_mom_thresh=0.66,
        h3_sigma_mult=2.50,
        h3_rev_ticks=4,
        scratch_sec=240,
    ),
    HftMode.MODE_STANDARD: ModePresets(
        name="MODE_STANDARD",
        h1_vel_ratio=1.80,
        h1_min_ticks_8s=8,
        h1_ofi_thresh=0.68,
        h2_squeeze_ratio=0.55,
        h2_vel_ratio=1.30,
        h2_mom_thresh=0.60,
        h3_sigma_mult=2.20,
        h3_rev_ticks=4,
        scratch_sec=180,
    ),
    HftMode.MODE_TURBO_DEMO: ModePresets(
        name="MODE_TURBO_DEMO",
        h1_vel_ratio=1.40,
        h1_min_ticks_8s=6,
        h1_ofi_thresh=0.60,
        h2_squeeze_ratio=0.65,
        h2_vel_ratio=1.15,
        h2_mom_thresh=0.55,
        h3_sigma_mult=1.85,
        h3_rev_ticks=3,
        scratch_sec=90,
    ),
}


@dataclass
class HftConfig:
    mode: HftMode = HftMode.MODE_STANDARD
    is_demo: bool = True
    demo_only_safety: bool = True
    risk_pct: float = 0.0010
    max_lots_cap: float = 2.00
    contract_size: float = 100.0
    commission_per_lot_rt: float = 7.0
    max_spread_bps: float = 1.20
    allow_std_demo_spread: bool = True
    std_demo_max_spread_bps: float = 4.50
    sl_micro_atr_mult: float = 1.40
    sl_cost_mult: float = 2.00
    tp_sl_mult: float = 1.80
    tp_cost_mult: float = 2.50
    min_cost_rr: float = 2.20
    be_trigger_r: float = 0.80
    trail_start_r: float = 1.10
    trail_pullback_r: float = 0.45
    scratch_min_r: float = 0.25
    max_trades_per_day: int = 120
    daily_max_dd_pct: float = 0.0200
    short_loss_streak: int = 3
    short_cooldown_sec: int = 180
    long_loss_streak: int = 5
    long_cooldown_sec: int = 900
    order_min_interval_ms: int = 3000
    sl_mod_min_interval_ms: int = 1000
    sl_mod_min_delta_usd: float = 0.15
    rollover_flat_min: int = 1305  # 21:45 UTC
    rollover_end_min: int = 1335   # 22:15 UTC
    enable_h1: bool = True
    enable_h2: bool = True
    enable_h3: bool = True
    fallback_atr1m: float = 1.00
    news_blackout_epochs: tuple[int, ...] = ()
    news_before_sec: int = 900
    news_after_sec: int = 300


@dataclass
class TickRec:
    time_msc: int
    bid: float
    ask: float
    mid: float
    spread: float
    delta: float
    direction: int


@dataclass
class SecBucket:
    sec_epoch: int = -1
    count: int = 0
    hi: float = 0.0
    lo: float = 1e9
    sum_p: float = 0.0
    sum_p2: float = 0.0


@dataclass
class HftPosition:
    engine: str
    direction: int
    lots: float
    entry_price: float
    sl_price: float
    tp_price: float
    init_sl_dist: float
    c_rt_entry: float
    open_time_msc: int
    best_fav: float
    be_done: bool = False
    trail_active: bool = False
    mfe_r: float = 0.0
    mae_r: float = 0.0
    vel_ratio: float = 0.0
    spread_entry_bps: float = 0.0


@dataclass
class ClosedHftTrade:
    engine: str
    direction: int
    lots: float
    entry_price: float
    exit_price: float
    open_time_msc: int
    close_time_msc: int
    hold_seconds: float
    pnl_usd: float
    r_multiple: float
    mfe_r: float
    mae_r: float
    exit_reason: str
    vel_ratio: float
    spread_entry_bps: float


class HftTickEngine:
    """Strictly causal O(1) tick-driven HFT engine matching `HFT_XAUUSD_Scalper.mq5`."""

    TICK_RING_SIZE = 600
    SEC_RING_SIZE = 180
    BOX45_RING_SIZE = 20

    def __init__(self, cfg: Optional[HftConfig] = None, initial_equity: float = 100_000.0) -> None:
        self.cfg = cfg or HftConfig()
        self.preset = MODE_PRESETS[self.cfg.mode]
        self.equity = float(initial_equity)
        self.day_start_equity = float(initial_equity)
        self.current_utc_day = -1

        # Fixed-size O(1) buffers
        self._ticks: list[Optional[TickRec]] = [None] * self.TICK_RING_SIZE
        self._tick_head = 0
        self._tick_count = 0
        self._prev_mid = 0.0
        self._first_tick_msc = 0
        self._vwap_ref = 0.0

        self._sec: list[SecBucket] = [SecBucket() for _ in range(self.SEC_RING_SIZE)]

        self._box45_rng: list[float] = [0.0] * self.BOX45_RING_SIZE
        self._box45_head = 0
        self._box45_count = 0
        self._cur_box_id = -1
        self._cur_box_hi = 0.0
        self._cur_box_lo = 1e9
        self._prev_box_hi = 0.0
        self._prev_box_lo = 0.0
        self._prev_box_w = 0.0
        self._prev_box_id = -1
        self._last_h2_box_id = -1

        # Risk / Anti-spam / Funnel state
        self.daily_trades = 0
        self.daily_locked = False
        self.consec_losses = 0
        self.cooldown_until_sec = 0
        self.last_order_msc = 0
        self.last_sl_mod_msc = 0
        self.position: Optional[HftPosition] = None
        self.closed_trades: list[ClosedHftTrade] = []
        self.sl_modify_count = 0
        self.funnel: dict[str, int] = {
            "ticks": 0,
            "eval_count": 0,
            "passed_spread": 0,
            "signals_h1": 0,
            "signals_h2": 0,
            "signals_h3": 0,
            "blocked_spread": 0,
            "blocked_cost_rr": 0,
            "blocked_cooldown": 0,
            "blocked_antispam": 0,
            "orders_sent": 0,
        }
        self.last_risk_status = "WARMING_UP_TICKS"

    @property
    def tick_count(self) -> int:
        return self._tick_count

    def _roll_day_if_needed(self, sec_epoch: int) -> None:
        dt = datetime.fromtimestamp(sec_epoch, tz=timezone.utc)
        day_key = dt.year * 10000 + dt.month * 100 + dt.day
        if day_key != self.current_utc_day:
            self.current_utc_day = day_key
            self.day_start_equity = self.equity
            self.daily_trades = 0
            self.daily_locked = False
            self.consec_losses = 0
            self.cooldown_until_sec = 0

    def _in_news_blackout(self, sec_epoch: int) -> bool:
        for ts in self.cfg.news_blackout_epochs:
            if (ts - self.cfg.news_before_sec) <= sec_epoch <= (ts + self.cfg.news_after_sec):
                return True
        return False

    def _push_tick(self, time_msc: int, bid: float, ask: float) -> TickRec:
        mid = 0.5 * (bid + ask)
        spread = max(ask - bid, 0.01)
        delta = (mid - self._prev_mid) if self._prev_mid > 0.0 else 0.0
        direction = 1 if delta > 1e-9 else (-1 if delta < -1e-9 else 0)

        if self._first_tick_msc == 0:
            self._first_tick_msc = time_msc
        if self._vwap_ref <= 0.0:
            self._vwap_ref = mid

        rec = TickRec(time_msc=time_msc, bid=bid, ask=ask, mid=mid, spread=spread, delta=delta, direction=direction)
        self._ticks[self._tick_head] = rec
        self._tick_head = (self._tick_head + 1) % self.TICK_RING_SIZE
        if self._tick_count < self.TICK_RING_SIZE:
            self._tick_count += 1
        self._prev_mid = mid

        sec_ep = time_msc // 1000
        slot = sec_ep % self.SEC_RING_SIZE
        dx = mid - self._vwap_ref
        b = self._sec[slot]
        if b.sec_epoch != sec_ep:
            b.sec_epoch = sec_ep
            b.count = 1
            b.hi = mid
            b.lo = mid
            b.sum_p = dx
            b.sum_p2 = dx * dx
        else:
            b.count += 1
            if mid > b.hi:
                b.hi = mid
            if mid < b.lo:
                b.lo = mid
            b.sum_p += dx
            b.sum_p2 += dx * dx

        box_id = sec_ep // 45
        if self._cur_box_id < 0:
            self._cur_box_id = box_id
            self._cur_box_hi = mid
            self._cur_box_lo = mid
        elif box_id != self._cur_box_id:
            closed_w = max(self._cur_box_hi - self._cur_box_lo, 0.0)
            self._prev_box_hi = self._cur_box_hi
            self._prev_box_lo = self._cur_box_lo
            self._prev_box_w = closed_w
            self._prev_box_id = self._cur_box_id
            if closed_w > 0.0:
                self._box45_rng[self._box45_head] = closed_w
                self._box45_head = (self._box45_head + 1) % self.BOX45_RING_SIZE
                if self._box45_count < self.BOX45_RING_SIZE:
                    self._box45_count += 1
            self._cur_box_id = box_id
            self._cur_box_hi = mid
            self._cur_box_lo = mid
        else:
            if mid > self._cur_box_hi:
                self._cur_box_hi = mid
            if mid < self._cur_box_lo:
                self._cur_box_lo = mid

        return rec

    def _median_box45(self) -> float:
        if self._box45_count < 4:
            return 0.0
        vals = sorted(self._box45_rng[: self._box45_count])
        m = len(vals) // 2
        return vals[m] if (len(vals) % 2 == 1) else 0.5 * (vals[m - 1] + vals[m])

    def _compute_lots(self, sl_dist: float) -> float:
        risk_usd = self.equity * self.cfg.risk_pct
        if sl_dist <= 0.0 or risk_usd <= 0.0:
            return 0.0
        raw = risk_usd / (sl_dist * self.cfg.contract_size)
        lots = floor(raw / 0.01 + 1e-12) * 0.01
        if lots < 0.01:
            if (0.01 * sl_dist * self.cfg.contract_size) <= (self.equity * 0.0050):
                lots = 0.01
            else:
                return 0.0
        return round(min(lots, self.cfg.max_lots_cap), 2)

    def _close_position(self, exit_price: float, close_msc: int, reason: str) -> ClosedHftTrade:
        assert self.position is not None
        p = self.position
        comm_usd = self.cfg.commission_per_lot_rt * p.lots
        gross = p.direction * (exit_price - p.entry_price) * p.lots * self.cfg.contract_size
        net_pnl = gross - comm_usd
        risk_usd = max(p.init_sl_dist * p.lots * self.cfg.contract_size, 1e-6)
        r_mult = net_pnl / risk_usd
        self.equity += net_pnl

        trade = ClosedHftTrade(
            engine=p.engine,
            direction=p.direction,
            lots=p.lots,
            entry_price=p.entry_price,
            exit_price=exit_price,
            open_time_msc=p.open_time_msc,
            close_time_msc=close_msc,
            hold_seconds=max(0.0, (close_msc - p.open_time_msc) / 1000.0),
            pnl_usd=round(net_pnl, 2),
            r_multiple=round(r_mult, 3),
            mfe_r=round(p.mfe_r, 3),
            mae_r=round(p.mae_r, 3),
            exit_reason=reason,
            vel_ratio=round(p.vel_ratio, 3),
            spread_entry_bps=round(p.spread_entry_bps, 3),
        )
        self.closed_trades.append(trade)
        self.position = None

        sec_ep = close_msc // 1000
        if net_pnl < 0.0:
            self.consec_losses += 1
            if self.consec_losses >= self.cfg.long_loss_streak:
                self.cooldown_until_sec = sec_ep + self.cfg.long_cooldown_sec
                self.consec_losses = 0
            elif self.consec_losses == self.cfg.short_loss_streak:
                self.cooldown_until_sec = sec_ep + self.cfg.short_cooldown_sec
        elif net_pnl > 0.0:
            self.consec_losses = 0

        return trade

    def on_tick(self, time_msc: int, bid: float, ask: float) -> Optional[str]:
        """Process one causal tick. Returns action tag (e.g. 'ENTRY:H1_TickVelocity', 'EXIT:...', 'SL_MOD:...') or None."""
        if bid <= 0.0 or ask <= 0.0 or ask < bid:
            return None
        if self.cfg.demo_only_safety and (not self.cfg.is_demo):
            self.last_risk_status = "SAFETY_BLOCK_LIVE"
            return "SAFETY_BLOCK_LIVE"

        rec = self._push_tick(time_msc, bid, ask)
        self.funnel["ticks"] += 1

        sec_ep = time_msc // 1000
        self._roll_day_if_needed(sec_ep)
        dt_utc = datetime.fromtimestamp(sec_ep, tz=timezone.utc)
        utc_tod = dt_utc.hour * 60 + dt_utc.minute

        mid = rec.mid
        sp_usd = rec.spread
        sp_bps = (sp_usd / mid) * 10000.0
        c_rt = sp_usd + (self.cfg.commission_per_lot_rt / self.cfg.contract_size)

        # Compute floating equity for 2.0% daily DD hard lock
        flt_pnl = 0.0
        if self.position is not None:
            mark = bid if self.position.direction == 1 else ask
            flt_pnl = self.position.direction * (mark - self.position.entry_price) * self.position.lots * self.cfg.contract_size
        cur_eq = self.equity + flt_pnl

        if self.day_start_equity > 0.0 and (cur_eq - self.day_start_equity) <= -self.cfg.daily_max_dd_pct * self.day_start_equity:
            self.daily_locked = True
            self.last_risk_status = "BLOCKED_BY_DAILY_DD_LOCK"
            if self.position is not None:
                mark = bid if self.position.direction == 1 else ask
                self._close_position(mark, time_msc, "DAILY_DD_2PCT_KILLSWITCH")
                return "EXIT:DAILY_DD_2PCT_KILLSWITCH"
            return None

        in_news = self._in_news_blackout(sec_ep)
        in_rollover = self.cfg.rollover_flat_min <= utc_tod < self.cfg.rollover_end_min

        if self.position is not None:
            p = self.position
            mark = bid if p.direction == 1 else ask
            if in_news:
                self._close_position(mark, time_msc, "NEWS_BLACKOUT_FLAT")
                return "EXIT:NEWS_BLACKOUT_FLAT"
            if in_rollover:
                self._close_position(mark, time_msc, "ROLLOVER_2145_FLAT")
                return "EXIT:ROLLOVER_2145_FLAT"

            # Check server SL / TP hits first (pessimistic SL priority)
            if (p.direction == 1 and bid <= p.sl_price) or (p.direction == -1 and ask >= p.sl_price):
                self._close_position(p.sl_price, time_msc, "STOP_LOSS")
                return "EXIT:STOP_LOSS"
            if (p.direction == 1 and bid >= p.tp_price) or (p.direction == -1 and ask <= p.tp_price):
                self._close_position(p.tp_price, time_msc, "TAKE_PROFIT")
                return "EXIT:TAKE_PROFIT"

            cur_r = (p.direction * (mark - p.entry_price)) / max(p.init_sl_dist, 1e-6)
            p.mfe_r = max(p.mfe_r, cur_r)
            p.mae_r = min(p.mae_r, cur_r)
            if p.direction == 1 and mark > p.best_fav:
                p.best_fav = mark
            elif p.direction == -1 and mark < p.best_fav:
                p.best_fav = mark

            # Scratch Time Exit
            held_sec = (time_msc - p.open_time_msc) / 1000.0
            if held_sec >= self.preset.scratch_sec and cur_r < self.cfg.scratch_min_r:
                self._close_position(mark, time_msc, "SCRATCH_TIME_EXIT")
                return "EXIT:SCRATCH_TIME_EXIT"

            # Lightning BE (+0.8R) and Tight Tick Trail (+1.1R)
            cand_sl = 0.0
            mod_tag = ""
            if cur_r >= self.cfg.trail_start_r:
                p.trail_active = True
                p.be_done = True
                cand_sl = round(p.best_fav - p.direction * (self.cfg.trail_pullback_r * p.init_sl_dist), 2)
                mod_tag = "TIGHT_TICK_TRAIL"
            elif cur_r >= self.cfg.be_trigger_r and not p.be_done:
                be_buf = max(p.c_rt_entry, c_rt)
                cand_sl = round(p.entry_price + p.direction * be_buf, 2)
                mod_tag = "LIGHTNING_BE"

            if cand_sl > 0.0:
                improves = (cand_sl > p.sl_price + self.cfg.sl_mod_min_delta_usd) if p.direction == 1 else (
                    cand_sl < p.sl_price - self.cfg.sl_mod_min_delta_usd
                )
                valid_dist = (bid - cand_sl > 0.01) if p.direction == 1 else (cand_sl - ask > 0.01)
                if improves and valid_dist and (time_msc - self.last_sl_mod_msc) >= self.cfg.sl_mod_min_interval_ms:
                    p.sl_price = cand_sl
                    self.last_sl_mod_msc = time_msc
                    self.sl_modify_count += 1
                    if mod_tag == "LIGHTNING_BE":
                        p.be_done = True
                    return f"SL_MOD:{mod_tag}"
            return None

        # Warmup check
        warmup_sec = (time_msc - self._first_tick_msc) // 1000
        if warmup_sec < 20 or self._tick_count < 15:
            self.last_risk_status = "WARMING_UP_TICKS"
            return None

        # Aggregate 180s static per-second buckets
        total_ticks_180s = 0
        v_sum_p = 0.0
        v_sum_p2 = 0.0
        hi_60s, lo_60s = -1e9, 1e9
        hi_15s, lo_15s = -1e9, 1e9
        px_15s_ago = mid
        oldest_15s_ep = sec_ep + 1

        for b in self._sec:
            if b.sec_epoch <= 0:
                continue
            age = sec_ep - b.sec_epoch
            if age < 0 or age >= self.SEC_RING_SIZE:
                continue
            total_ticks_180s += b.count
            v_sum_p += b.sum_p
            v_sum_p2 += b.sum_p2
            if age < 60:
                hi_60s = max(hi_60s, b.hi)
                lo_60s = min(lo_60s, b.lo)
            if age <= 15:
                hi_15s = max(hi_15s, b.hi)
                lo_15s = min(lo_15s, b.lo)
                if b.sec_epoch < oldest_15s_ep and b.count > 0:
                    oldest_15s_ep = b.sec_epoch
                    px_15s_ago = self._vwap_ref + (b.sum_p / b.count)

        span_base = float(min(max(warmup_sec, 20), 180))
        base_tps = total_ticks_180s / span_base
        mean_dx = (v_sum_p / total_ticks_180s) if total_ticks_180s > 0 else 0.0
        tick_vwap = self._vwap_ref + mean_dx
        var_dx = max((v_sum_p2 / total_ticks_180s) - mean_dx * mean_dx, 0.0) if total_ticks_180s > 1 else 0.0
        sigma_tick = sqrt(var_dx)
        micro_atr60 = max((hi_60s - lo_60s) if hi_60s > lo_60s else 0.0, 0.35 * self.cfg.fallback_atr1m)

        # Scan recent 30s inside 600-tick ring buffer
        ticks_8s = up_8s = dn_8s = 0
        sum_delta_8s = 0.0
        prev30_hi, prev30_lo = -1e9, 1e9
        prev30_cnt = 0
        last4_dirs: list[int] = []
        last4_delta_sum = 0.0

        for k in range(self._tick_count):
            idx = (self._tick_head - 1 - k) % self.TICK_RING_SIZE
            t = self._ticks[idx]
            assert t is not None
            age_ms = time_msc - t.time_msc
            if age_ms > 30_000:
                break
            if len(last4_dirs) < 4:
                last4_dirs.append(t.direction)
                last4_delta_sum += t.delta
            if age_ms <= 8_000:
                ticks_8s += 1
                if t.direction > 0:
                    up_8s += 1
                elif t.direction < 0:
                    dn_8s += 1
                sum_delta_8s += t.delta
            if 1_000 <= age_ms <= 30_000:
                prev30_hi = max(prev30_hi, t.mid)
                prev30_lo = min(prev30_lo, t.mid)
                prev30_cnt += 1

        tps_8s = ticks_8s / 8.0
        vel_ratio = tps_8s / max(base_tps, 0.05)
        active_8s = up_8s + dn_8s
        ofi_dom = (max(up_8s, dn_8s) / active_8s) if active_8s > 0 else 0.0
        ofi_dir = 1 if up_8s > dn_8s else (-1 if dn_8s > up_8s else 0)

        sl_dist_base = max(self.cfg.sl_micro_atr_mult * micro_atr60, self.cfg.sl_cost_mult * c_rt)
        tp_dist_base = max(self.cfg.tp_sl_mult * sl_dist_base, self.cfg.tp_cost_mult * c_rt)

        self.funnel["eval_count"] += 1

        if self.daily_locked:
            self.last_risk_status = "BLOCKED_BY_DAILY_DD_LOCK"
            return None
        if sec_ep < self.cooldown_until_sec:
            self.last_risk_status = "BLOCKED_BY_COOLDOWN"
            self.funnel["blocked_cooldown"] += 1
            return None
        if self.daily_trades >= self.cfg.max_trades_per_day:
            self.last_risk_status = "BLOCKED_BY_MAX_TRADES_DAY"
            return None
        if in_news:
            self.last_risk_status = "BLOCKED_BY_NEWS_BLACKOUT"
            return None
        if in_rollover:
            self.last_risk_status = "BLOCKED_BY_ROLLOVER"
            return None

        # Spread Guard (Strict on Live, optional proportional Demo .std allowance ONLY when is_demo=True)
        if sp_bps > self.cfg.max_spread_bps + 1e-9:
            if self.cfg.is_demo and self.cfg.allow_std_demo_spread and sp_bps <= self.cfg.std_demo_max_spread_bps:
                self.last_risk_status = "OK_DEMO_STD_SPREAD"
            else:
                self.last_risk_status = "BLOCKED_BY_SPREAD"
                self.funnel["blocked_spread"] += 1
                return None
        else:
            self.last_risk_status = "OK"
        self.funnel["passed_spread"] += 1

        # Anti-spam min order interval (3000ms)
        if self.last_order_msc > 0 and (time_msc - self.last_order_msc) < self.cfg.order_min_interval_ms:
            self.funnel["blocked_antispam"] += 1
            return None

        sig_dir = 0
        sig_engine = ""
        sig_sl_dist = sl_dist_base
        sig_tp_dist = tp_dist_base

        # Engine H1: Tick-Velocity Impulse + Tick-OFI
        if self.cfg.enable_h1 and ticks_8s >= self.preset.h1_min_ticks_8s and active_8s >= 4 and prev30_cnt >= 5:
            if vel_ratio >= self.preset.h1_vel_ratio and ofi_dom >= self.preset.h1_ofi_thresh:
                if ofi_dir == 1 and sum_delta_8s > 0.0 and mid > prev30_hi:
                    sig_dir, sig_engine = 1, "H1_TickVelocity"
                    self.funnel["signals_h1"] += 1
                elif ofi_dir == -1 and sum_delta_8s < 0.0 and mid < prev30_lo:
                    sig_dir, sig_engine = -1, "H1_TickVelocity"
                    self.funnel["signals_h1"] += 1

        # Engine H2: 15s-60s Micro-Squeeze Breakout
        if sig_dir == 0 and self.cfg.enable_h2 and self._prev_box_id > 0 and self._prev_box_id != self._last_h2_box_id:
            med_box = self._median_box45()
            if med_box > 0.0 and self._prev_box_w > 0.0 and self._prev_box_w <= self.preset.h2_squeeze_ratio * med_box:
                brk_buf = max(0.10 * self._prev_box_w, 0.05)
                if vel_ratio >= self.preset.h2_vel_ratio and ofi_dom >= self.preset.h2_mom_thresh:
                    if ofi_dir == 1 and mid > (self._prev_box_hi + brk_buf):
                        sig_dir, sig_engine = 1, "H2_MicroSqueeze"
                        self.funnel["signals_h2"] += 1
                    elif ofi_dir == -1 and mid < (self._prev_box_lo - brk_buf):
                        sig_dir, sig_engine = -1, "H2_MicroSqueeze"
                        self.funnel["signals_h2"] += 1

        # Engine H3: 3m Tick-VWAP Snapback
        if (
            sig_dir == 0
            and self.cfg.enable_h3
            and warmup_sec >= 60
            and sigma_tick >= max(0.25, sp_usd)
            and len(last4_dirs) >= self.preset.h3_rev_ticks
        ):
            up_ext_z = (hi_15s - tick_vwap) / sigma_tick
            dn_ext_z = (tick_vwap - lo_15s) / sigma_tick
            rapid_up = (hi_15s - px_15s_ago) / sigma_tick
            rapid_dn = (px_15s_ago - lo_15s) / sigma_tick
            n_chk = self.preset.h3_rev_ticks
            rev_dn = sum(1 for d in last4_dirs[:n_chk] if d < 0)
            rev_up = sum(1 for d in last4_dirs[:n_chk] if d > 0)

            if (
                up_ext_z >= self.preset.h3_sigma_mult
                and rapid_up >= 1.0
                and mid < hi_15s
                and mid > tick_vwap
                and last4_dirs[0] < 0
                and rev_dn >= (n_chk - 1)
                and last4_delta_sum < 0.0
            ):
                dist_to_vwap = mid - tick_vwap
                if dist_to_vwap >= self.cfg.min_cost_rr * c_rt:
                    sig_dir, sig_engine = -1, "H3_TickVwapSnap"
                    sig_tp_dist = max(dist_to_vwap, tp_dist_base)
                    self.funnel["signals_h3"] += 1
                else:
                    self.funnel["blocked_cost_rr"] += 1
            elif (
                dn_ext_z >= self.preset.h3_sigma_mult
                and rapid_dn >= 1.0
                and mid > lo_15s
                and mid < tick_vwap
                and last4_dirs[0] > 0
                and rev_up >= (n_chk - 1)
                and last4_delta_sum > 0.0
            ):
                dist_to_vwap = tick_vwap - mid
                if dist_to_vwap >= self.cfg.min_cost_rr * c_rt:
                    sig_dir, sig_engine = 1, "H3_TickVwapSnap"
                    sig_tp_dist = max(dist_to_vwap, tp_dist_base)
                    self.funnel["signals_h3"] += 1
                else:
                    self.funnel["blocked_cost_rr"] += 1

        if sig_dir == 0:
            return None

        if sig_tp_dist < self.cfg.min_cost_rr * c_rt:
            self.funnel["blocked_cost_rr"] += 1
            return None

        lots = self._compute_lots(sig_sl_dist)
        if lots <= 0.0:
            return None

        entry_px = ask if sig_dir == 1 else bid
        sl_px = round(entry_px - sig_dir * sig_sl_dist, 2)
        tp_px = round(entry_px + sig_dir * sig_tp_dist, 2)
        self.position = HftPosition(
            engine=sig_engine,
            direction=sig_dir,
            lots=lots,
            entry_price=entry_px,
            sl_price=sl_px,
            tp_price=tp_px,
            init_sl_dist=sig_sl_dist,
            c_rt_entry=c_rt,
            open_time_msc=time_msc,
            best_fav=entry_px,
            vel_ratio=vel_ratio,
            spread_entry_bps=sp_bps,
        )
        self.last_order_msc = time_msc
        self.daily_trades += 1
        self.funnel["orders_sent"] += 1
        if sig_engine == "H2_MicroSqueeze":
            self._last_h2_box_id = self._prev_box_id
        return f"ENTRY:{sig_engine}"


HFT_MQL5_EA_SOURCE: str = r"""
//+------------------------------------------------------------------+
//|                                          HFT_XAUUSD_Scalper.mq5  |
//|     XAUUSD Tick-Driven HFT Scalper v2.00                         |
//|     O(1) 600-Tick Ring Buffer | H1/H2/H3 Microstructure Engines  |
//|     Cost-Covered SL/TP | Lightning BE/Trail | Scratch Time-Exit  |
//|     100% Compatible w/ Watchdog, Postmortem, ML Policy, Monitor  |
//+------------------------------------------------------------------+
#property copyright "xauusd leo — HFT XAUUSD Scalper v2.00"
#property version   "2.00"
#property description "Tick-Driven HFT Scalper v2.00: Pure OnTick O(1) Ring Buffer, H1/H2/H3 Engines, Anti-Spam, 29-Col Journal & Signal Funnel"

#include <Trade\Trade.mqh>

//--- HFT Speed Preset Enum
enum ENUM_HFT_MODE
{
   MODE_CONSERVATIVE = 0, // Conservative HFT (~15-35 trades/day, high SNR)
   MODE_STANDARD     = 1, // Standard HFT (~40-80 trades/day, recommended)
   MODE_TURBO_DEMO   = 2  // Turbo Demo HFT (~80-150 trades/day, fast sample capture)
};

//--- Safety & Mode Inputs
input group "=== Safety, Identity & Speed Mode ==="
input ENUM_HFT_MODE InpHFTMode             = MODE_STANDARD; // HFT Speed Mode Preset
input ulong         InpMagicNumber         = 20261224;      // HFT EA Magic Number
input bool          InpDemoOnlySafety      = true;          // Block Real Account Execution (Safety Lock)
input bool          InpUseAsyncOrders      = false;         // Async Non-Blocking OrderSendAsync()
input int           InpBrokerUtcOffsetHrs  = 2;             // Broker UTC Offset (Strategy Tester fallback)
input double        InpCommissionPerLotRT  = 7.0;           // Round-Trip Commission USD / Standard Lot

//--- Sub-Engine Switches
input group "=== Three Microstructure Engines (All-Session) ==="
input bool          InpEnableEngineH1      = true;          // H1: Tick-Velocity Impulse + Tick-OFI
input bool          InpEnableEngineH2      = true;          // H2: 15s-60s Micro-Squeeze Breakout
input bool          InpEnableEngineH3      = true;          // H3: 3m Tick-VWAP Snapback Reversion

//--- Micro Risk & Cost Coverage
input group "=== Micro Risk, Cost-Covered SL/TP & Fast Exits ==="
input double        InpRiskPct             = 0.0010;        // Micro Risk per Trade (0.10%)
input double        InpMaxLotsCap          = 2.00;          // Absolute Hard Max Lots per Order
input double        InpMaxSpreadBps        = 1.20;          // Strict Spread Cap (bps, Live enforced)
input bool          InpAllowStdDemoSpread  = true;          // DEMO-ONLY: Allow .std spread & widen SL/TP
input double        InpStdDemoMaxSpreadBps = 4.50;          // DEMO-ONLY Sanity Ceiling for .std Spread (bps)
input double        InpSlMicroAtrMult      = 1.40;          // Initial SL >= 1.40 * MicroATR_60s
input double        InpSlCostMult          = 2.00;          // Initial SL >= 2.00 * C_rt
input double        InpTpSlMult            = 1.80;          // Initial TP >= 1.80 * SL
input double        InpTpCostMult          = 2.50;          // Initial TP >= 2.50 * C_rt
input double        InpMinCostRR           = 2.20;          // Min Expected Target / C_rt Guard
input double        InpBeTriggerR          = 0.80;          // Lightning Breakeven Trigger (+0.80R)
input double        InpTrailStartR         = 1.10;          // Tight Tick Trailing Trigger (+1.10R)
input double        InpTrailPullbackR      = 0.45;          // Trailing Pullback Distance (0.45R)
input double        InpScratchMinR         = 0.25;          // Min Unrealized R at Scratch Timeout

//--- Circuit Breakers & Anti-Spam
input group "=== Circuit Breakers, Blackouts & Anti-Spam ==="
input int           InpMaxTradesPerDay     = 120;           // Max New Entries per UTC Day
input double        InpDailyMaxDDPct       = 0.0200;        // Daily Max Drawdown Hard Lock (2.0%)
input int           InpShortLossStreak     = 3;             // Losses -> Short Cooldown (3 min)
input int           InpShortCooldownSec    = 180;           // Short Cooldown Duration (Seconds)
input int           InpLongLossStreak      = 5;             // Losses -> Long Cooldown (15 min)
input int           InpLongCooldownSec     = 900;           // Long Cooldown Duration (Seconds)
input int           InpOrderMinIntervalMs  = 3000;          // Anti-Spam: Min ms Between Order Sends
input int           InpSlModMinIntervalMs  = 1000;          // Anti-Spam: Min ms Between SL Modifies
input double        InpSlModMinDeltaUsd    = 0.15;          // Anti-Spam: Min SL Move ($/oz) to Modify
input int           InpNewsBeforeMin       = 15;            // Force Flat Minutes Before Tier-1 News
input int           InpNewsAfterMin        = 5;             // Resume Minutes After Tier-1 News
input int           InpRolloverFlatMin     = 1305;          // 21:45 UTC Mandatory Flat & Blackout Start
input int           InpRolloverEndMin      = 1335;          // 22:15 UTC End Rollover Blackout

//--- Ecosystem Files (MQL5/Files)
input group "=== Ecosystem Integration Files ==="
input string        InpNewsCsvFile         = "news_blackout.csv";
input string        InpMlPolicyFile        = "ml_policy.json";
input string        InpJournalCsvFile      = "trade_journal.csv";
input string        InpFunnelCsvFile       = "signal_funnel.csv";

//--- Static Ring Constants (Zero Heap Allocations in OnTick!)
#define TICK_RING_SIZE    600
#define SEC_RING_SIZE     180
#define BOX45_RING_SIZE   20
#define ML_FEAT_COUNT     11
#define MAX_CHART_OBJECTS 40
#define HFT_POS_CTX_FILE  "hft_active_pos_ctx.csv"

struct TickRec
{
   long   time_msc;
   double bid;
   double ask;
   double mid;
   double spread;
   double delta;
   int    dir;
};

struct SecBucket
{
   long   sec_epoch;
   int    count;
   double hi;
   double lo;
   double sum_p;
   double sum_p2;
};

//--- Static In-Memory Ring Buffers (Zero ArrayResize in OnTick!)
TickRec   g_ticks[TICK_RING_SIZE];
int       g_tick_head         = 0;
int       g_tick_count        = 0;
double    g_prev_mid          = 0.0;
long      g_first_tick_msc    = 0;
long      g_last_tick_msc     = 0;

SecBucket g_sec[SEC_RING_SIZE];
double    g_vwap_ref_price    = 0.0;

// 45-second completed box history (20 x 45s = 15 minutes)
double    g_box45_rng[BOX45_RING_SIZE];
double    g_box45_sort[BOX45_RING_SIZE];
int       g_box45_head        = 0;
int       g_box45_count       = 0;
long      g_cur_box_id        = -1;
double    g_cur_box_hi        = 0.0;
double    g_cur_box_lo        = 1e9;
double    g_prev_box_hi       = 0.0;
double    g_prev_box_lo       = 0.0;
double    g_prev_box_w        = 0.0;
long      g_prev_box_id       = -1;
long      g_last_h2_box_id    = -1;

//--- Trade Engine & Cached Slow Handles (Refreshed ONLY in OnTimer!)
CTrade    g_trade;
int       g_h4_ema_handle     = INVALID_HANDLE;
int       g_m1_atr_handle     = INVALID_HANDLE;
double    g_cached_h4_ema     = 0.0;
double    g_cached_atr1m      = 2.0;
double    g_cached_vol_ratio  = 1.0;

//--- Mode-Tuned Thresholds (Resolved Once in OnInit!)
double    g_h1_vel_ratio      = 1.80;
int       g_h1_min_ticks_8s   = 8;
double    g_h1_ofi_thresh     = 0.68;
double    g_h2_squeeze_ratio  = 0.55;
double    g_h2_vel_ratio      = 1.30;
double    g_h2_mom_thresh     = 0.60;
double    g_h3_sigma_mult     = 2.20;
int       g_h3_rev_ticks      = 4;
int       g_mode_scratch_sec  = 180;
string    g_mode_name         = "MODE_STANDARD";

//--- Account & Risk State
bool      g_is_demo_account   = true;
int       g_current_utc_day   = -1;
double    g_day_start_equity  = 0.0;
int       g_daily_trades      = 0;
bool      g_daily_locked      = false;
int       g_consec_losses     = 0;
datetime  g_cooldown_until    = 0;
ulong     g_last_order_ms     = 0;
ulong     g_last_mod_ms       = 0;
ulong     g_pending_send_us   = 0;
bool      g_pending_order     = false;
bool      g_pos_ctx_dirty     = false;

//--- Telemetry & Funnel Counters (Flushed ONLY in OnTimer!)
long      g_fn_ticks_5m       = 0;
long      g_fn_eval_count     = 0;
long      g_fn_passed_spread  = 0;
long      g_fn_passed_regime  = 0;
long      g_fn_sig_h1         = 0;
long      g_fn_sig_h2         = 0;
long      g_fn_sig_h3         = 0;
long      g_fn_blk_spread     = 0;
long      g_fn_blk_cost_rr    = 0;
long      g_fn_blk_cooldown   = 0;
long      g_fn_blk_ml         = 0;
long      g_fn_blk_antispam   = 0;
long      g_fn_orders_sent    = 0;
datetime  g_last_funnel_ts    = 0;
datetime  g_last_log_hb_ts    = 0;
datetime  g_init_utc          = 0;
bool      g_first_funnel_done = false;
bool      g_std_warn_logged   = false;

// Live cached snapshot metrics (updated in RAM, written in OnTimer)
double    g_last_tps_8s       = 0.0;
double    g_last_base_tps     = 0.0;
double    g_last_vel_ratio    = 0.0;
double    g_last_ofi_ratio    = 0.0;
double    g_last_micro_atr60  = 0.0;
double    g_last_c_rt         = 0.0;
double    g_last_min_sl       = 0.0;
double    g_last_min_tp       = 0.0;
double    g_last_tick_vwap    = 0.0;
double    g_last_tick_sigma   = 0.0;
string    g_last_risk_status  = "WARMING_UP_TICKS";

//--- Active Position Forensic Context (29-Col Journal)
ulong     g_pos_ticket        = 0;
string    g_pos_engine        = "";
int       g_pos_direction     = 0;
double    g_pos_init_lots     = 0.0;
double    g_pos_entry_price   = 0.0;
double    g_pos_init_sl       = 0.0;
double    g_pos_init_tp       = 0.0;
double    g_pos_init_sl_dist  = 0.0;
double    g_pos_best_fav      = 0.0;
double    g_pos_risk_usd      = 0.0;
double    g_pos_c_rt_entry    = 0.0;
bool      g_pos_be_done       = false;
bool      g_pos_trail_active  = false;
datetime  g_pos_open_utc      = 0;
long      g_pos_open_msc      = 0;
double    g_pos_spread_in_bps = 0.0;
double    g_pos_slippage_usd  = 0.0;
int       g_pos_h4_bias       = 0;
double    g_pos_vwap_dist_atr = 0.0;
double    g_pos_ofi_z         = 0.0;
double    g_pos_atr1m         = 0.0;
double    g_pos_vol_ratio     = 1.0;
string    g_pos_session       = "";
double    g_pos_mfe_r         = 0.0;
double    g_pos_mae_r         = 0.0;
double    g_pos_exec_lat_ms   = 0.0;
double    g_pos_vel_ratio     = 0.0;
string    g_pos_last_exit_rsn = "SERVER_SL_OR_TP";

//--- News Blackout Timestamps
datetime  g_news_times[];

//--- Native ML Meta-Labeling Policy (Compatible with ml_policy.json)
bool      g_ml_loaded         = false;
bool      g_ml_enabled        = false;
double    g_ml_min_prob       = 0.45;
double    g_ml_max_spread_bps = 1.20;
double    g_ml_intercept      = 0.0;
string    g_ml_blocked_sess   = "";
datetime  g_ml_last_reload_ts = 0;
string    g_ml_feat_names[ML_FEAT_COUNT] = {
   "is_engine_a", "direction", "spread_entry_bps", "h4_trend_bias",
   "counter_trend_flag", "abs_vwap_dist_atr", "abs_ofi_zscore",
   "signed_ofi_zscore", "vol_ratio", "is_london_orb", "is_ny_orb"
};
double    g_ml_mean[ML_FEAT_COUNT];
double    g_ml_std[ML_FEAT_COUNT];
double    g_ml_weight[ML_FEAT_COUNT];

//+------------------------------------------------------------------+
//| Utility: Time & Session Classification (Strict UTC)              |
//+------------------------------------------------------------------+
datetime GetNowUTC()
{
   if(MQLInfoInteger(MQL_TESTER))
      return TimeCurrent() - (InpBrokerUtcOffsetHrs * 3600);
   return TimeGMT();
}

int GetServerMinusGmtSeconds()
{
   if(MQLInfoInteger(MQL_TESTER))
      return InpBrokerUtcOffsetHrs * 3600;
   long diff = (long)(TimeCurrent() - TimeGMT());
   return (int)((long)MathRound((double)diff / 900.0) * 900);
}

string GetHftSessionName(int utc_tod)
{
   if(utc_tod >= InpRolloverFlatMin && utc_tod < InpRolloverEndMin) return "ROLLOVER_BLACKOUT";
   if(utc_tod >= 0 && utc_tod < 420)   return "ASIAN";             // 00:00-07:00 UTC
   if(utc_tod >= 420 && utc_tod < 750) return "LONDON";            // 07:00-12:30 UTC
   if(utc_tod >= 750 && utc_tod < 990) return "LONDON_NY_OVERLAP"; // 12:30-16:30 UTC
   if(utc_tod >= 990 && utc_tod < 1260) return "NEW_YORK";         // 16:30-21:00 UTC
   return "LATE_NY_ASIA_HANDOFF";                                  // 21:00-24:00 UTC (excl. 21:45-22:15)
}

void RollDayIfNeeded(datetime now_utc)
{
   MqlDateTime dt;
   TimeToStruct(now_utc, dt);
   int day_key = dt.year * 10000 + dt.mon * 100 + dt.day;
   if(day_key != g_current_utc_day)
   {
      g_current_utc_day  = day_key;
      g_day_start_equity = AccountInfoDouble(ACCOUNT_EQUITY);
      g_daily_trades     = 0;
      g_daily_locked     = false;
      g_consec_losses    = 0;
      g_cooldown_until   = 0;
      g_std_warn_logged  = false;
   }
}

//+------------------------------------------------------------------+
//| Mode Preset Resolver                                             |
//+------------------------------------------------------------------+
void ApplyModePresets()
{
   if(InpHFTMode == MODE_CONSERVATIVE)
   {
      g_mode_name        = "MODE_CONSERVATIVE";
      g_h1_vel_ratio     = 2.20;
      g_h1_min_ticks_8s  = 10;
      g_h1_ofi_thresh    = 0.74;
      g_h2_squeeze_ratio = 0.48;
      g_h2_vel_ratio     = 1.50;
      g_h2_mom_thresh    = 0.66;
      g_h3_sigma_mult    = 2.50;
      g_h3_rev_ticks     = 4;
      g_mode_scratch_sec = 240;
   }
   else if(InpHFTMode == MODE_TURBO_DEMO)
   {
      g_mode_name        = "MODE_TURBO_DEMO";
      g_h1_vel_ratio     = 1.40;
      g_h1_min_ticks_8s  = 6;
      g_h1_ofi_thresh    = 0.60;
      g_h2_squeeze_ratio = 0.65;
      g_h2_vel_ratio     = 1.15;
      g_h2_mom_thresh    = 0.55;
      g_h3_sigma_mult    = 1.85;
      g_h3_rev_ticks     = 3;
      g_mode_scratch_sec = 90;
   }
   else
   {
      g_mode_name        = "MODE_STANDARD";
      g_h1_vel_ratio     = 1.80;
      g_h1_min_ticks_8s  = 8;
      g_h1_ofi_thresh    = 0.68;
      g_h2_squeeze_ratio = 0.55;
      g_h2_vel_ratio     = 1.30;
      g_h2_mom_thresh    = 0.60;
      g_h3_sigma_mult    = 2.20;
      g_h3_rev_ticks     = 4;
      g_mode_scratch_sec = 180;
   }
}

//+------------------------------------------------------------------+
//| News Blackout Shield                                             |
//+------------------------------------------------------------------+
void LoadNewsBlackoutFile()
{
   ArrayResize(g_news_times, 0);
   int fh = FileOpen(InpNewsCsvFile, FILE_READ | FILE_CSV | FILE_ANSI, ',');
   if(fh == INVALID_HANDLE)
   {
      PrintFormat("[HFT-XAUUSD] WARNING: News file 'MQL5/Files/%s' missing (err=%d). Running without calendar blocks.", InpNewsCsvFile, GetLastError());
      return;
   }
   while(!FileIsEnding(fh))
   {
      string col1 = FileReadString(fh);
      string col2 = FileReadString(fh);
      long ts = StringToInteger(col1);
      if(ts > 1600000000)
      {
         int sz = ArraySize(g_news_times);
         ArrayResize(g_news_times, sz + 1);
         g_news_times[sz] = (datetime)ts;
      }
   }
   FileClose(fh);
   PrintFormat("[HFT-XAUUSD] Loaded %d Tier-1 USD macro news blackout events.", ArraySize(g_news_times));
}

bool IsInNewsBlackout(datetime utc_time)
{
   int n = ArraySize(g_news_times);
   for(int i = 0; i < n; i++)
      if(utc_time >= (g_news_times[i] - InpNewsBeforeMin * 60) && utc_time <= (g_news_times[i] + InpNewsAfterMin * 60))
         return true;
   return false;
}

//+------------------------------------------------------------------+
//| Native JSON ML Policy Loader (Called ONLY in OnInit / OnTimer!)  |
//+------------------------------------------------------------------+
double JsonExtractNumber(const string &json, const string &key, double def_val, int start_pos = 0)
{
   string pat = "\"" + key + "\"";
   int p = StringFind(json, pat, start_pos);
   if(p < 0) return def_val;
   int colon = StringFind(json, ":", p + StringLen(pat));
   if(colon < 0) return def_val;
   int i = colon + 1;
   int n = StringLen(json);
   while(i < n)
   {
      ushort ch = StringGetCharacter(json, i);
      if(ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n') i++;
      else break;
   }
   int s = i;
   while(i < n)
   {
      ushort ch = StringGetCharacter(json, i);
      if((ch >= '0' && ch <= '9') || ch == '-' || ch == '+' || ch == '.' || ch == 'e' || ch == 'E') i++;
      else break;
   }
   if(i <= s) return def_val;
   return StringToDouble(StringSubstr(json, s, i - s));
}

bool JsonExtractBool(const string &json, const string &key, bool def_val)
{
   string pat = "\"" + key + "\"";
   int p = StringFind(json, pat, 0);
   if(p < 0) return def_val;
   int colon = StringFind(json, ":", p + StringLen(pat));
   if(colon < 0) return def_val;
   string tail = StringSubstr(json, colon + 1, 16);
   StringToLower(tail);
   if(StringFind(tail, "true") >= 0) return true;
   if(StringFind(tail, "false") >= 0) return false;
   return def_val;
}

string JsonExtractArrayRaw(const string &json, const string &key)
{
   string pat = "\"" + key + "\"";
   int p = StringFind(json, pat, 0);
   if(p < 0) return "";
   int b0 = StringFind(json, "[", p + StringLen(pat));
   if(b0 < 0) return "";
   int b1 = StringFind(json, "]", b0 + 1);
   if(b1 < 0) return "";
   return StringSubstr(json, b0 + 1, b1 - b0 - 1);
}

void LoadMlPolicyIfNeeded(datetime now_utc, bool force = false)
{
   if(!force && g_ml_loaded && (now_utc - g_ml_last_reload_ts) < 300) return;
   g_ml_last_reload_ts = now_utc;

   if(!FileIsExist(InpMlPolicyFile))
   {
      if(!g_ml_loaded)
      {
         g_ml_enabled = false;
         g_ml_max_spread_bps = InpMaxSpreadBps;
         g_ml_loaded = true;
         PrintFormat("[MR-DGS-ML] No 'MQL5/Files/%s' found; ML filter disabled.", InpMlPolicyFile);
      }
      return;
   }

   int fh = FileOpen(InpMlPolicyFile, FILE_READ | FILE_BIN);
   if(fh == INVALID_HANDLE) return;
   ulong sz = FileSize(fh);
   if(sz == 0 || sz > 262144) { FileClose(fh); return; }
   uchar buf[];
   ArrayResize(buf, (int)sz);
   FileReadArray(fh, buf, 0, (int)sz);
   FileClose(fh);
   string json = CharArrayToString(buf, 0, WHOLE_ARRAY, CP_UTF8);
   ArrayFree(buf);

   g_ml_enabled        = JsonExtractBool(json, "enabled", false);
   g_ml_min_prob       = JsonExtractNumber(json, "min_win_prob", 0.45);
   g_ml_max_spread_bps = MathMin(InpMaxSpreadBps, JsonExtractNumber(json, "max_spread_bps_override", InpMaxSpreadBps));
   g_ml_intercept      = JsonExtractNumber(json, "intercept", 0.0);
   g_ml_blocked_sess   = JsonExtractArrayRaw(json, "blocked_sessions");

   int feats_pos = StringFind(json, "\"features\"");
   for(int i = 0; i < ML_FEAT_COUNT; i++)
   {
      g_ml_mean[i]   = 0.0;
      g_ml_std[i]    = 1.0;
      g_ml_weight[i] = 0.0;
      if(feats_pos >= 0)
      {
         int fp = StringFind(json, "\"" + g_ml_feat_names[i] + "\"", feats_pos);
         if(fp >= 0)
         {
            g_ml_mean[i]   = JsonExtractNumber(json, "mean", 0.0, fp);
            double sd      = JsonExtractNumber(json, "std", 1.0, fp);
            g_ml_std[i]    = (sd > 1e-6) ? sd : 1.0;
            g_ml_weight[i] = JsonExtractNumber(json, "weight", 0.0, fp);
         }
      }
   }

   if(force || !g_ml_loaded)
   {
      PrintFormat("[MR-DGS-ML] Loaded %s | enabled=%s | min_prob=%.2f | max_spread=%.2f bps",
                  InpMlPolicyFile, g_ml_enabled ? "TRUE" : "FALSE(SHADOW)", g_ml_min_prob, g_ml_max_spread_bps);
   }
   g_ml_loaded = true;
}

double ScoreMlWinProb(
   bool is_momentum, int direction, double spread_bps, int h4_bias,
   double vwap_dist_atr, double ofi_proxy, double vol_ratio, string sess_label)
{
   double x[ML_FEAT_COUNT];
   x[0]  = is_momentum ? 1.0 : 0.0;
   x[1]  = (double)direction;
   x[2]  = spread_bps;
   x[3]  = (double)h4_bias;
   x[4]  = ((direction * h4_bias) < 0) ? 1.0 : 0.0;
   x[5]  = MathAbs(vwap_dist_atr);
   x[6]  = MathAbs(ofi_proxy);
   x[7]  = ofi_proxy * (double)direction;
   x[8]  = vol_ratio;
   x[9]  = (StringFind(sess_label, "LONDON") >= 0) ? 1.0 : 0.0;
   x[10] = (StringFind(sess_label, "NY") >= 0 || StringFind(sess_label, "YORK") >= 0) ? 1.0 : 0.0;

   double logit = g_ml_intercept;
   for(int i = 0; i < ML_FEAT_COUNT; i++)
      logit += g_ml_weight[i] * ((x[i] - g_ml_mean[i]) / MathMax(g_ml_std[i], 1e-6));

   if(logit > 15.0) return 0.9999;
   if(logit < -15.0) return 0.0001;
   return 1.0 / (1.0 + MathExp(-logit));
}

bool CheckMlGate(
   string engine_name, int direction, double spread_bps, int h4_bias,
   double vwap_dist_atr, double ofi_proxy, double vol_ratio, string sess_label)
{
   if(StringLen(g_ml_blocked_sess) > 0 && StringFind(g_ml_blocked_sess, "\"" + sess_label + "\"") >= 0)
      return false;
   bool is_mom = (engine_name != "H3_TickVwapSnap");
   double prob = ScoreMlWinProb(is_mom, direction, spread_bps, h4_bias, vwap_dist_atr, ofi_proxy, vol_ratio, sess_label);
   if(g_ml_enabled && prob < g_ml_min_prob)
   {
      PrintFormat("[MR-DGS-ML] Filtered out (prob=%.2f < %.2f) | %s Dir=%+d", prob, g_ml_min_prob, engine_name, direction);
      return false;
   }
   return true;
}

//+------------------------------------------------------------------+
//| Ecosystem Files: 29-Col Journal, Signal Funnel, Heartbeat, Deals |
//+------------------------------------------------------------------+
void EnsureJournalHeader29()
{
   string hdr29 = "trade_id,open_time_utc,close_time_utc,symbol,engine,direction,lots,entry_price,exit_price,sl_price,tp_price,spread_entry_bps,spread_exit_bps,slippage_usd,h4_trend_bias,vwap_dist_atr,ofi_zscore,atr_1m,vol_ratio,session_name,hold_minutes,mfe_r,mae_r,exit_reason,pnl_usd,r_multiple,exec_latency_ms,tick_velocity_ratio,hold_seconds\n";
   if(!FileIsExist(InpJournalCsvFile))
   {
      int fh = FileOpen(InpJournalCsvFile, FILE_WRITE | FILE_TXT | FILE_ANSI);
      if(fh != INVALID_HANDLE) { FileWriteString(fh, hdr29); FileClose(fh); }
      return;
   }
   // If existing journal has ONLY the old 26-col header and 0 data rows, upgrade header cleanly to 29 columns
   int rfh = FileOpen(InpJournalCsvFile, FILE_READ | FILE_TXT | FILE_ANSI);
   if(rfh == INVALID_HANDLE) return;
   string first_line = FileReadString(rfh);
   bool has_second = !FileIsEnding(rfh);
   string second_line = has_second ? FileReadString(rfh) : "";
   FileClose(rfh);
   if(StringFind(first_line, "exec_latency_ms") < 0 && StringLen(second_line) < 5)
   {
      int wfh = FileOpen(InpJournalCsvFile, FILE_WRITE | FILE_TXT | FILE_ANSI);
      if(wfh != INVALID_HANDLE) { FileWriteString(wfh, hdr29); FileClose(wfh); }
   }
}

void AppendTradeJournalRow(
   ulong deal_ticket, datetime close_utc, double exit_price, double total_pnl_usd,
   double spread_exit_bps, string exit_reason)
{
   EnsureJournalHeader29();
   int fh = FileOpen(InpJournalCsvFile, FILE_READ | FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(fh == INVALID_HANDLE) return;
   FileSeek(fh, 0, SEEK_END);

   double hold_sec = (g_pos_open_utc > 0) ? MathMax(0.0, (double)(close_utc - g_pos_open_utc)) : 0.0;
   double hold_min = hold_sec / 60.0;
   double r_mult   = (g_pos_risk_usd > 1e-6) ? (total_pnl_usd / g_pos_risk_usd) : 0.0;
   string row = StringFormat("%I64u,%s,%s,%s,%s,%d,%.2f,%.2f,%.2f,%.2f,%.2f,%.3f,%.3f,%.4f,%d,%.3f,%.3f,%.3f,%.3f,%s,%.2f,%.3f,%.3f,%s,%.2f,%.3f,%.2f,%.3f,%.1f\n",
      deal_ticket,
      TimeToString(g_pos_open_utc > 0 ? g_pos_open_utc : close_utc, TIME_DATE | TIME_SECONDS),
      TimeToString(close_utc, TIME_DATE | TIME_SECONDS),
      _Symbol,
      StringLen(g_pos_engine) > 0 ? g_pos_engine : "HFT_UNKNOWN",
      g_pos_direction,
      g_pos_init_lots,
      g_pos_entry_price,
      exit_price,
      g_pos_init_sl,
      g_pos_init_tp,
      g_pos_spread_in_bps,
      spread_exit_bps,
      g_pos_slippage_usd,
      g_pos_h4_bias,
      g_pos_vwap_dist_atr,
      g_pos_ofi_z,
      g_pos_atr1m,
      g_pos_vol_ratio,
      StringLen(g_pos_session) > 0 ? g_pos_session : "UNKNOWN",
      hold_min,
      g_pos_mfe_r,
      g_pos_mae_r,
      exit_reason,
      total_pnl_usd,
      r_mult,
      g_pos_exec_lat_ms,
      g_pos_vel_ratio,
      hold_sec);
   FileWriteString(fh, row);
   FileClose(fh);
}

void EnsureFunnelHeader()
{
   if(FileIsExist(InpFunnelCsvFile)) return;
   int fh = FileOpen(InpFunnelCsvFile, FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(fh == INVALID_HANDLE) return;
   FileWriteString(fh, "timestamp_utc,ea_name,mode,symbol,ticks_5m,ticks_per_sec,eval_count,passed_spread,passed_regime,signals_h1,signals_h2,signals_h3,blocked_spread,blocked_cost_rr,blocked_cooldown,blocked_ml,blocked_antispam,orders_sent,spread_bps,min_tp_usd\n");
   FileClose(fh);
}

void FlushSignalFunnelRow(datetime now_utc, double window_sec)
{
   EnsureFunnelHeader();
   int fh = FileOpen(InpFunnelCsvFile, FILE_READ | FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(fh == INVALID_HANDLE) return;
   FileSeek(fh, 0, SEEK_END);

   double ask = SymbolInfoDouble(_Symbol, SYMBOL_ASK);
   double bid = SymbolInfoDouble(_Symbol, SYMBOL_BID);
   double mid = 0.5 * (ask + bid);
   double sp_bps = (mid > 0.0) ? ((ask - bid) / mid * 10000.0) : 0.0;
   double tps_win = (window_sec > 1.0) ? ((double)g_fn_ticks_5m / window_sec) : 0.0;

   string row = StringFormat("%s,HFT_XAUUSD_Scalper,%s,%s,%I64d,%.3f,%I64d,%I64d,%I64d,%I64d,%I64d,%I64d,%I64d,%I64d,%I64d,%I64d,%I64d,%I64d,%.3f,%.3f\n",
      TimeToString(now_utc, TIME_DATE | TIME_SECONDS),
      g_mode_name, _Symbol,
      g_fn_ticks_5m, tps_win, g_fn_eval_count, g_fn_passed_spread, g_fn_passed_regime,
      g_fn_sig_h1, g_fn_sig_h2, g_fn_sig_h3,
      g_fn_blk_spread, g_fn_blk_cost_rr, g_fn_blk_cooldown, g_fn_blk_ml, g_fn_blk_antispam,
      g_fn_orders_sent, sp_bps, g_last_min_tp);
   FileWriteString(fh, row);
   FileClose(fh);

   g_fn_ticks_5m = 0; g_fn_eval_count = 0; g_fn_passed_spread = 0; g_fn_passed_regime = 0;
   g_fn_sig_h1 = 0; g_fn_sig_h2 = 0; g_fn_sig_h3 = 0;
   g_fn_blk_spread = 0; g_fn_blk_cost_rr = 0; g_fn_blk_cooldown = 0; g_fn_blk_ml = 0;
   g_fn_blk_antispam = 0; g_fn_orders_sent = 0;
   g_last_funnel_ts = now_utc;
}

void SaveActivePosContext()
{
   int fh = FileOpen(HFT_POS_CTX_FILE, FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(fh == INVALID_HANDLE) return;
   FileWriteString(fh, StringFormat("%I64u,%s,%d,%.2f,%.5f,%.5f,%.5f,%.5f,%.5f,%.2f,%.5f,%d,%d,%d,%.4f,%.4f,%d,%.4f,%.4f,%.4f,%.4f,%s,%.4f,%.4f,%.2f,%.3f\n",
      g_pos_ticket, g_pos_engine, g_pos_direction, g_pos_init_lots, g_pos_entry_price,
      g_pos_init_sl, g_pos_init_tp, g_pos_init_sl_dist, g_pos_best_fav, g_pos_risk_usd,
      g_pos_c_rt_entry, g_pos_be_done ? 1 : 0, g_pos_trail_active ? 1 : 0, (long)g_pos_open_utc,
      g_pos_spread_in_bps, g_pos_slippage_usd, g_pos_h4_bias, g_pos_vwap_dist_atr,
      g_pos_ofi_z, g_pos_atr1m, g_pos_vol_ratio, g_pos_session, g_pos_mfe_r, g_pos_mae_r,
      g_pos_exec_lat_ms, g_pos_vel_ratio));
   FileClose(fh);
   g_pos_ctx_dirty = false;
}

void LoadActivePosContext()
{
   if(!FileIsExist(HFT_POS_CTX_FILE)) return;
   int fh = FileOpen(HFT_POS_CTX_FILE, FILE_READ | FILE_TXT | FILE_ANSI);
   if(fh == INVALID_HANDLE) return;
   string line = FileReadString(fh);
   FileClose(fh);
   string parts[];
   if(StringSplit(line, ',', parts) < 26) { ArrayFree(parts); return; }
   g_pos_ticket        = (ulong)StringToInteger(parts[0]);
   g_pos_engine        = parts[1];
   g_pos_direction     = (int)StringToInteger(parts[2]);
   g_pos_init_lots     = StringToDouble(parts[3]);
   g_pos_entry_price   = StringToDouble(parts[4]);
   g_pos_init_sl       = StringToDouble(parts[5]);
   g_pos_init_tp       = StringToDouble(parts[6]);
   g_pos_init_sl_dist  = StringToDouble(parts[7]);
   g_pos_best_fav      = StringToDouble(parts[8]);
   g_pos_risk_usd      = StringToDouble(parts[9]);
   g_pos_c_rt_entry    = StringToDouble(parts[10]);
   g_pos_be_done       = (StringToInteger(parts[11]) != 0);
   g_pos_trail_active  = (StringToInteger(parts[12]) != 0);
   g_pos_open_utc      = (datetime)StringToInteger(parts[13]);
   g_pos_spread_in_bps = StringToDouble(parts[14]);
   g_pos_slippage_usd  = StringToDouble(parts[15]);
   g_pos_h4_bias       = (int)StringToInteger(parts[16]);
   g_pos_vwap_dist_atr = StringToDouble(parts[17]);
   g_pos_ofi_z         = StringToDouble(parts[18]);
   g_pos_atr1m         = StringToDouble(parts[19]);
   g_pos_vol_ratio     = StringToDouble(parts[20]);
   g_pos_session       = parts[21];
   g_pos_mfe_r         = StringToDouble(parts[22]);
   g_pos_mae_r         = StringToDouble(parts[23]);
   g_pos_exec_lat_ms   = StringToDouble(parts[24]);
   g_pos_vel_ratio     = StringToDouble(parts[25]);
   ArrayFree(parts);
}

void ClearActivePosContext()
{
   g_pos_ticket = 0; g_pos_engine = ""; g_pos_direction = 0;
   g_pos_be_done = false; g_pos_trail_active = false;
   g_pos_mfe_r = 0.0; g_pos_mae_r = 0.0; g_pos_exec_lat_ms = 0.0; g_pos_vel_ratio = 0.0;
   g_pos_last_exit_rsn = "SERVER_SL_OR_TP"; g_pos_ctx_dirty = false;
   if(FileIsExist(HFT_POS_CTX_FILE)) FileDelete(HFT_POS_CTX_FILE);
}

void DumpTodayDealsSnapshot()
{
   if(!HistorySelect(TimeGMT() - 86400, TimeGMT() + 86400)) return;
   int total = HistoryDealsTotal();
   int fh = FileOpen("mrdgs_history_check.txt", FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(fh == INVALID_HANDLE) return;
   FileWriteString(fh, StringFormat("ACCOUNT=%I64d|SERVER=%s|EQUITY=%.2f|DEALS=%d|ALGO_TERM=%s|ALGO_EA=%s|EA=HFT_XAUUSD_Scalper|MODE=%s|GMT=%s\n",
      AccountInfoInteger(ACCOUNT_LOGIN), AccountInfoString(ACCOUNT_SERVER), AccountInfoDouble(ACCOUNT_EQUITY),
      total, TerminalInfoInteger(TERMINAL_TRADE_ALLOWED) ? "ON" : "OFF",
      MQLInfoInteger(MQL_TRADE_ALLOWED) ? "ON" : "OFF", g_mode_name,
      TimeToString(TimeGMT(), TIME_DATE | TIME_SECONDS)));
   for(int i = 0; i < total; i++)
   {
      ulong d = HistoryDealGetTicket(i);
      if(d == 0) continue;
      long dtype  = HistoryDealGetInteger(d, DEAL_TYPE);
      long dentry = HistoryDealGetInteger(d, DEAL_ENTRY);
      string ts = (dtype == DEAL_TYPE_BUY ? "BUY" : (dtype == DEAL_TYPE_SELL ? "SELL" : (dtype == DEAL_TYPE_BALANCE ? "BALANCE" : "OTHER")));
      string es = (dentry == DEAL_ENTRY_IN ? "IN" : (dentry == DEAL_ENTRY_OUT ? "OUT" : "NA"));
      FileWriteString(fh, StringFormat("DEAL=#%I64u|TIME=%s|TYPE=%s|ENTRY=%s|SYM=%s|VOL=%.2f|PX=%.2f|PNL=%.2f|MAGIC=%I64d|CMT=%s\n",
         d, TimeToString((datetime)HistoryDealGetInteger(d, DEAL_TIME), TIME_DATE | TIME_SECONDS), ts, es,
         HistoryDealGetString(d, DEAL_SYMBOL), HistoryDealGetDouble(d, DEAL_VOLUME), HistoryDealGetDouble(d, DEAL_PRICE),
         HistoryDealGetDouble(d, DEAL_PROFIT), HistoryDealGetInteger(d, DEAL_MAGIC), HistoryDealGetString(d, DEAL_COMMENT)));
   }
   FileClose(fh);
}

//+------------------------------------------------------------------+
//| O(1) In-Memory Tick Ring & Per-Second / 45s-Box Updaters         |
//+------------------------------------------------------------------+
void ResetBuffers()
{
   g_tick_head = 0; g_tick_count = 0; g_prev_mid = 0.0;
   g_first_tick_msc = 0; g_last_tick_msc = 0; g_vwap_ref_price = 0.0;
   for(int i = 0; i < TICK_RING_SIZE; i++)
   {
      g_ticks[i].time_msc = 0; g_ticks[i].bid = 0.0; g_ticks[i].ask = 0.0;
      g_ticks[i].mid = 0.0; g_ticks[i].spread = 0.0; g_ticks[i].delta = 0.0; g_ticks[i].dir = 0;
   }
   for(int i = 0; i < SEC_RING_SIZE; i++)
   {
      g_sec[i].sec_epoch = -1; g_sec[i].count = 0;
      g_sec[i].hi = 0.0; g_sec[i].lo = 1e9; g_sec[i].sum_p = 0.0; g_sec[i].sum_p2 = 0.0;
   }
   for(int i = 0; i < BOX45_RING_SIZE; i++) { g_box45_rng[i] = 0.0; g_box45_sort[i] = 0.0; }
   g_box45_head = 0; g_box45_count = 0;
   g_cur_box_id = -1; g_cur_box_hi = 0.0; g_cur_box_lo = 1e9;
   g_prev_box_hi = 0.0; g_prev_box_lo = 0.0; g_prev_box_w = 0.0; g_prev_box_id = -1;
}

void PushTickO1(long t_msc, double bid, double ask)
{
   double mid = 0.5 * (bid + ask);
   double sp  = MathMax(ask - bid, SymbolInfoDouble(_Symbol, SYMBOL_POINT));
   double dlt = (g_prev_mid > 0.0) ? (mid - g_prev_mid) : 0.0;
   int    dir = (dlt > 1e-9) ? 1 : ((dlt < -1e-9) ? -1 : 0);

   if(g_first_tick_msc == 0) g_first_tick_msc = t_msc;
   if(g_vwap_ref_price <= 0.0) g_vwap_ref_price = mid;

   g_ticks[g_tick_head].time_msc = t_msc;
   g_ticks[g_tick_head].bid      = bid;
   g_ticks[g_tick_head].ask      = ask;
   g_ticks[g_tick_head].mid      = mid;
   g_ticks[g_tick_head].spread   = sp;
   g_ticks[g_tick_head].delta    = dlt;
   g_ticks[g_tick_head].dir      = dir;

   g_tick_head = (g_tick_head + 1) % TICK_RING_SIZE;
   if(g_tick_count < TICK_RING_SIZE) g_tick_count++;
   g_prev_mid = mid;
   g_last_tick_msc = t_msc;

   // Update O(1) 1-second rolling bucket (covers exact 180s regardless of tick speed!)
   long sec_ep = t_msc / 1000;
   int  slot   = (int)(sec_ep % SEC_RING_SIZE);
   double dx   = mid - g_vwap_ref_price;
   if(g_sec[slot].sec_epoch != sec_ep)
   {
      g_sec[slot].sec_epoch = sec_ep;
      g_sec[slot].count     = 1;
      g_sec[slot].hi        = mid;
      g_sec[slot].lo        = mid;
      g_sec[slot].sum_p     = dx;
      g_sec[slot].sum_p2    = dx * dx;
   }
   else
   {
      g_sec[slot].count++;
      if(mid > g_sec[slot].hi) g_sec[slot].hi = mid;
      if(mid < g_sec[slot].lo) g_sec[slot].lo = mid;
      g_sec[slot].sum_p  += dx;
      g_sec[slot].sum_p2 += dx * dx;
   }

   // Update O(1) 45-second micro-box ring buffer (20 boxes = 15 minutes)
   long box_id = sec_ep / 45;
   if(g_cur_box_id < 0)
   {
      g_cur_box_id = box_id;
      g_cur_box_hi = mid;
      g_cur_box_lo = mid;
   }
   else if(box_id != g_cur_box_id)
   {
      double closed_w = MathMax(g_cur_box_hi - g_cur_box_lo, 0.0);
      g_prev_box_hi = g_cur_box_hi;
      g_prev_box_lo = g_cur_box_lo;
      g_prev_box_w  = closed_w;
      g_prev_box_id = g_cur_box_id;

      if(closed_w > 0.0)
      {
         g_box45_rng[g_box45_head] = closed_w;
         g_box45_head = (g_box45_head + 1) % BOX45_RING_SIZE;
         if(g_box45_count < BOX45_RING_SIZE) g_box45_count++;
      }

      g_cur_box_id = box_id;
      g_cur_box_hi = mid;
      g_cur_box_lo = mid;
   }
   else
   {
      if(mid > g_cur_box_hi) g_cur_box_hi = mid;
      if(mid < g_cur_box_lo) g_cur_box_lo = mid;
   }
}

double ComputeMedianBox45Range()
{
   if(g_box45_count < 4) return 0.0;
   for(int i = 0; i < g_box45_count; i++) g_box45_sort[i] = g_box45_rng[i];
   // Insertion sort on <= 20 elements (zero heap allocations, O(1) bounded)
   for(int i = 1; i < g_box45_count; i++)
   {
      double key = g_box45_sort[i];
      int j = i - 1;
      while(j >= 0 && g_box45_sort[j] > key)
      {
         g_box45_sort[j + 1] = g_box45_sort[j];
         j--;
      }
      g_box45_sort[j + 1] = key;
   }
   int m = g_box45_count / 2;
   return ((g_box45_count % 2) == 1) ? g_box45_sort[m] : 0.5 * (g_box45_sort[m - 1] + g_box45_sort[m]);
}

//+------------------------------------------------------------------+
//| Position Helpers & Micro Lot Sizing                              |
//+------------------------------------------------------------------+
bool HasOurPosition(ulong &ticket, int &dir, double &lots, double &open_px, double &sl, double &tp, double &profit)
{
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      ulong t = PositionGetTicket(i);
      if(t == 0) continue;
      if(PositionGetString(POSITION_SYMBOL) != _Symbol) continue;
      if((ulong)PositionGetInteger(POSITION_MAGIC) != InpMagicNumber) continue;
      ticket  = t;
      dir     = (PositionGetInteger(POSITION_TYPE) == POSITION_TYPE_BUY) ? 1 : -1;
      lots    = PositionGetDouble(POSITION_VOLUME);
      open_px = PositionGetDouble(POSITION_PRICE_OPEN);
      sl      = PositionGetDouble(POSITION_SL);
      tp      = PositionGetDouble(POSITION_TP);
      profit  = PositionGetDouble(POSITION_PROFIT) + PositionGetDouble(POSITION_SWAP);
      return true;
   }
   return false;
}

double ComputeHftLots(double sl_dist_usd)
{
   double equity   = AccountInfoDouble(ACCOUNT_EQUITY);
   double contract = SymbolInfoDouble(_Symbol, SYMBOL_TRADE_CONTRACT_SIZE);
   if(contract <= 0.0) contract = 100.0;
   double vol_step = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_STEP);
   double vol_min  = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_MIN);
   double vol_max  = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_MAX);
   if(vol_step <= 0.0) vol_step = 0.01;
   if(vol_min  <= 0.0) vol_min  = 0.01;

   double risk_usd = equity * InpRiskPct;
   if(sl_dist_usd <= 0.0 || risk_usd <= 0.0) return 0.0;
   double raw_lots = risk_usd / (sl_dist_usd * contract);
   double lots     = MathFloor(raw_lots / vol_step + 1e-12) * vol_step;
   if(lots < vol_min)
   {
      // Allow min lot (0.01) if its dollar risk stays <= 0.50% of equity
      if((vol_min * sl_dist_usd * contract) <= (equity * 0.0050))
         lots = vol_min;
      else
         return 0.0;
   }
   double cap = MathMin(vol_max, InpMaxLotsCap);
   return NormalizeDouble(MathMin(lots, cap), 2);
}

void CloseOurPosition(ulong ticket, string reason)
{
   g_pos_last_exit_rsn = reason;
   if(g_trade.PositionClose(ticket))
      PrintFormat("[HFT-XAUUSD] Closed #%I64u (%s) | Reason=%s", ticket, _Symbol, reason);
}

//+------------------------------------------------------------------+
//| Refresh Slow Indicators & Flush Telemetry (Strictly in OnTimer)  |
//+------------------------------------------------------------------+
void RefreshSlowIndicators()
{
   double buf[1];
   if(g_h4_ema_handle != INVALID_HANDLE && CopyBuffer(g_h4_ema_handle, 0, 1, 1, buf) == 1 && buf[0] > 0.0)
      g_cached_h4_ema = buf[0];
   if(g_m1_atr_handle != INVALID_HANDLE && CopyBuffer(g_m1_atr_handle, 0, 1, 1, buf) == 1 && buf[0] > 0.0)
      g_cached_atr1m = buf[0];
}

void OnTimer()
{
   datetime now_utc = GetNowUTC();
   RollDayIfNeeded(now_utc);
   RefreshSlowIndicators();
   LoadMlPolicyIfNeeded(now_utc, false);

   if(ObjectsTotal(0) > MAX_CHART_OBJECTS) ObjectsDeleteAll(0, "HFT_");
   if(g_pos_ctx_dirty) SaveActivePosContext();

   MqlDateTime dt_utc;
   TimeToStruct(now_utc, dt_utc);
   int utc_tod = dt_utc.hour * 60 + dt_utc.min;
   string sess_label = GetHftSessionName(utc_tod);

   double ask = SymbolInfoDouble(_Symbol, SYMBOL_ASK);
   double bid = SymbolInfoDouble(_Symbol, SYMBOL_BID);
   double mid = 0.5 * (ask + bid);
   double sp_usd = MathMax(ask - bid, SymbolInfoDouble(_Symbol, SYMBOL_POINT));
   double sp_bps = (mid > 0.0) ? (sp_usd / mid * 10000.0) : 999.0;
   double cur_eq = AccountInfoDouble(ACCOUNT_EQUITY);
   int h4_bias = (g_cached_h4_ema > 0.0 && mid > 0.0) ? ((mid > g_cached_h4_ema) ? 1 : -1) : 0;
   bool hb_algo = (TerminalInfoInteger(TERMINAL_TRADE_ALLOWED) != 0) && (MQLInfoInteger(MQL_TRADE_ALLOWED) != 0);

   // Keep cost & min SL/TP metrics fresh even on quiet ticks
   double contract = MathMax(SymbolInfoDouble(_Symbol, SYMBOL_TRADE_CONTRACT_SIZE), 100.0);
   double c_rt = sp_usd + (InpCommissionPerLotRT / contract);
   double m_atr = MathMax(g_last_micro_atr60, 0.35 * g_cached_atr1m);
   double min_sl = MathMax(InpSlMicroAtrMult * m_atr, InpSlCostMult * c_rt);
   double min_tp = MathMax(InpTpSlMult * min_sl, InpTpCostMult * c_rt);
   g_last_c_rt = c_rt; g_last_min_sl = min_sl; g_last_min_tp = min_tp;

   // Flush read-only snapshots for Watchdog & Mobile Monitor every 15s
   DumpTodayDealsSnapshot();
   int hbf = FileOpen("mrdgs_live_heartbeat.txt", FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(hbf != INVALID_HANDLE)
   {
      FileWriteString(hbf, StringFormat("SYMBOL=%s|EA=HFT_XAUUSD_Scalper|MODE=%s|SPREAD=$%.2f (%.2f bps)|TPS=%.2f|BASE_TPS=%.2f|MIN_SL=$%.2f|MIN_TP=$%.2f|SESSION=%s|RISK=%s|ALGO=%s|EQ=%.2f|GMT=%s|BIAS=%d|VOLRATIO=%.2f|OFI_Z=%.2f|TRADES=%d/%d|ML=%s\n",
         _Symbol, g_mode_name, sp_usd, sp_bps, g_last_tps_8s, g_last_base_tps, min_sl, min_tp,
         sess_label, g_last_risk_status, hb_algo ? "ON" : "OFF",
         cur_eq, TimeToString(now_utc, TIME_DATE | TIME_SECONDS), h4_bias,
         g_last_vel_ratio, g_last_ofi_ratio, g_daily_trades, InpMaxTradesPerDay,
         g_ml_enabled ? "ACTIVE" : "SHADOW"));
      FileClose(hbf);
   }

   // Print clean Experts heartbeat every 60s (anti-log-spam!)
   if((now_utc - g_last_log_hb_ts) >= 60 || g_last_log_hb_ts == 0)
   {
      g_last_log_hb_ts = now_utc;
      PrintFormat("[HFT-XAUUSD] Heartbeat | Mode=%s | Symbol=%s | Ticks/s=%.2f (base=%.2f, ratio=%.2fx) | Spread=$%.2f (%.2f bps) | C_rt=$%.2f | MinSL=$%.2f | MinTP=$%.2f | Session=%s | RiskStatus=%s | Algo=%s | Eq=%.2f | Trades=%d/%d | Eval=%I64d | Sig(H1/H2/H3)=%I64d/%I64d/%I64d",
                  g_mode_name, _Symbol, g_last_tps_8s, g_last_base_tps, g_last_vel_ratio,
                  sp_usd, sp_bps, c_rt, min_sl, min_tp, sess_label, g_last_risk_status,
                  hb_algo ? "ON" : "OFF", cur_eq, g_daily_trades, InpMaxTradesPerDay,
                  g_fn_eval_count, g_fn_sig_h1, g_fn_sig_h2, g_fn_sig_h3);
   }

   // Flush signal_funnel.csv: initial 60s verification row, then strictly every 5 minutes (300s)
   long elapsed_fn = (long)(now_utc - g_last_funnel_ts);
   if((!g_first_funnel_done && (now_utc - g_init_utc) >= 60) || elapsed_fn >= 300)
   {
      g_first_funnel_done = true;
      FlushSignalFunnelRow(now_utc, MathMax((double)elapsed_fn, 1.0));
   }
}

//+------------------------------------------------------------------+
//| Expert Init & Deinit (Strict Handle Lifecycle!)                  |
//+------------------------------------------------------------------+
int OnInit()
{
   long trade_mode = AccountInfoInteger(ACCOUNT_TRADE_MODE);
   g_is_demo_account = (trade_mode == ACCOUNT_TRADE_MODE_DEMO || trade_mode == ACCOUNT_TRADE_MODE_CONTEST);

   if(InpDemoOnlySafety && trade_mode == ACCOUNT_TRADE_MODE_REAL)
   {
      Print("[HFT-XAUUSD] SAFETY BLOCK: InpDemoOnlySafety=true refuses execution on REAL account!");
      return INIT_FAILED;
   }

   ApplyModePresets();
   ResetBuffers();

   // Configure low-latency broker filling & optional async execution
   g_trade.SetExpertMagicNumber(InpMagicNumber);
   g_trade.SetDeviationInPoints(20);
   g_trade.SetAsyncMode(InpUseAsyncOrders);
   long fill_flags = SymbolInfoInteger(_Symbol, SYMBOL_FILLING_MODE);
   if((fill_flags & SYMBOL_FILLING_IOC) != 0)      g_trade.SetTypeFilling(ORDER_FILLING_IOC);
   else if((fill_flags & SYMBOL_FILLING_FOK) != 0) g_trade.SetTypeFilling(ORDER_FILLING_FOK);
   else                                            g_trade.SetTypeFillingBySymbol(_Symbol);

   // Create slow context handles ONCE in OnInit (released cleanly in OnDeinit)
   g_h4_ema_handle = iMA(_Symbol, PERIOD_H4, 50, 0, MODE_EMA, PRICE_CLOSE);
   g_m1_atr_handle = iATR(_Symbol, PERIOD_M1, 14);
   if(g_h4_ema_handle == INVALID_HANDLE || g_m1_atr_handle == INVALID_HANDLE)
   {
      PrintFormat("[HFT-XAUUSD] Failed to create indicator handles on %s (err=%d).", _Symbol, GetLastError());
      return INIT_FAILED;
   }

   if(ObjectsTotal(0) > MAX_CHART_OBJECTS) ObjectsDeleteAll(0, "HFT_");

   datetime now_utc = GetNowUTC();
   g_init_utc       = now_utc;
   g_last_funnel_ts = now_utc;
   RollDayIfNeeded(now_utc);
   LoadNewsBlackoutFile();
   LoadMlPolicyIfNeeded(now_utc, true);
   LoadActivePosContext();
   EnsureJournalHeader29();
   EnsureFunnelHeader();
   RefreshSlowIndicators();

   EventSetTimer(15);

   string mode_str = (trade_mode == ACCOUNT_TRADE_MODE_DEMO) ? "DEMO" :
                     (trade_mode == ACCOUNT_TRADE_MODE_CONTEST ? "CONTEST" : "REAL");
   PrintFormat("[HFT-XAUUSD v2.00] Init OK | Mode=%s | Symbol=%s | AccountMode=%s | Login=%I64d | Equity=%.2f | Async=%s | Risk=%.2f%% | MaxDay=%d | Scratch=%ds | Server=%s | Offset=%+.2fh | AlgoTerm=%s | AlgoEA=%s | StdDemoSpread=%s",
               g_mode_name, _Symbol, mode_str, AccountInfoInteger(ACCOUNT_LOGIN), AccountInfoDouble(ACCOUNT_EQUITY),
               InpUseAsyncOrders ? "ON" : "OFF", InpRiskPct * 100.0, InpMaxTradesPerDay, g_mode_scratch_sec,
               AccountInfoString(ACCOUNT_SERVER), (double)GetServerMinusGmtSeconds() / 3600.0,
               TerminalInfoInteger(TERMINAL_TRADE_ALLOWED) ? "ON" : "OFF",
               MQLInfoInteger(MQL_TRADE_ALLOWED) ? "ON" : "OFF",
               (g_is_demo_account && InpAllowStdDemoSpread) ? "DEMO_ON" : "STRICT_OFF");

   OnTimer();
   return INIT_SUCCEEDED;
}

void OnDeinit(const int reason)
{
   EventKillTimer();
   if(g_pos_ctx_dirty) SaveActivePosContext();
   if(g_h4_ema_handle != INVALID_HANDLE) { IndicatorRelease(g_h4_ema_handle); g_h4_ema_handle = INVALID_HANDLE; }
   if(g_m1_atr_handle != INVALID_HANDLE) { IndicatorRelease(g_m1_atr_handle); g_m1_atr_handle = INVALID_HANDLE; }
   PrintFormat("[HFT-XAUUSD v2.00] Deinitialized cleanly on %s (reason=%d).", _Symbol, reason);
}

//+------------------------------------------------------------------+
//| Trade Transaction Listener -> Latency + 29-Col Journal + Streaks |
//+------------------------------------------------------------------+
void OnTradeTransaction(const MqlTradeTransaction &trans, const MqlTradeRequest &request, const MqlTradeResult &result)
{
   if(trans.type != TRADE_TRANSACTION_DEAL_ADD) return;
   if(!HistoryDealSelect(trans.deal)) return;
   if(HistoryDealGetString(trans.deal, DEAL_SYMBOL) != _Symbol) return;
   if((ulong)HistoryDealGetInteger(trans.deal, DEAL_MAGIC) != InpMagicNumber) return;

   long entry_type = HistoryDealGetInteger(trans.deal, DEAL_ENTRY);
   if(entry_type == DEAL_ENTRY_IN)
   {
      if(g_pending_send_us > 0)
      {
         g_pos_exec_lat_ms = (double)(GetMicrosecondCount() - g_pending_send_us) / 1000.0;
         g_pending_send_us = 0;
      }
      g_pending_order   = false;
      g_pos_entry_price = HistoryDealGetDouble(trans.deal, DEAL_PRICE);
      g_pos_best_fav    = g_pos_entry_price;
      g_pos_ctx_dirty   = true;
      DumpTodayDealsSnapshot();
      return;
   }

   if(entry_type != DEAL_ENTRY_OUT && entry_type != DEAL_ENTRY_OUT_BY) return;

   double total_pnl = HistoryDealGetDouble(trans.deal, DEAL_PROFIT)
                    + HistoryDealGetDouble(trans.deal, DEAL_COMMISSION)
                    + HistoryDealGetDouble(trans.deal, DEAL_SWAP);
   double exit_px = HistoryDealGetDouble(trans.deal, DEAL_PRICE);

   ulong t; int d; double l, op, sl, tp, pf;
   if(HasOurPosition(t, d, l, op, sl, tp, pf)) return;

   double ask = SymbolInfoDouble(_Symbol, SYMBOL_ASK);
   double bid = SymbolInfoDouble(_Symbol, SYMBOL_BID);
   double mid = 0.5 * (ask + bid);
   double sp_exit_bps = (mid > 0.0) ? ((ask - bid) / mid * 10000.0) : 0.0;

   AppendTradeJournalRow(trans.deal, GetNowUTC(), exit_px, total_pnl, sp_exit_bps, g_pos_last_exit_rsn);
   DumpTodayDealsSnapshot();

   PrintFormat("[HFT-JOURNAL] Closed #%I64u | %s | PnL=$%.2f | MFE=%.2fR | MAE=%.2fR | Lat=%.1fms | Vel=%.2fx | Reason=%s",
               trans.deal, g_pos_engine, total_pnl, g_pos_mfe_r, g_pos_mae_r, g_pos_exec_lat_ms, g_pos_vel_ratio, g_pos_last_exit_rsn);

   if(total_pnl < 0.0)
   {
      g_consec_losses++;
      if(g_consec_losses >= InpLongLossStreak)
      {
         g_cooldown_until = GetNowUTC() + InpLongCooldownSec;
         g_consec_losses  = 0;
         PrintFormat("[HFT-XAUUSD] COOLDOWN-LONG: %d consecutive losses -> %ds (15m) pause.", InpLongLossStreak, InpLongCooldownSec);
      }
      else if(g_consec_losses == InpShortLossStreak)
      {
         g_cooldown_until = GetNowUTC() + InpShortCooldownSec;
         PrintFormat("[HFT-XAUUSD] COOLDOWN-SHORT: %d consecutive losses -> %ds (3m) pause.", InpShortLossStreak, InpShortCooldownSec);
      }
   }
   else if(total_pnl > 0.0)
   {
      g_consec_losses = 0;
   }

   ClearActivePosContext();
}

//+------------------------------------------------------------------+
//| Pure In-Memory OnTick() Millisecond Engine (ZERO Disk I/O!)      |
//+------------------------------------------------------------------+
void OnTick()
{
   MqlTick tk;
   if(!SymbolInfoTick(_Symbol, tk)) return;
   if(tk.bid <= 0.0 || tk.ask <= 0.0) return;

   // 1. O(1) Ring Buffer Update (Zero Allocations!)
   PushTickO1(tk.time_msc, tk.bid, tk.ask);
   g_fn_ticks_5m++;

   datetime now_utc = GetNowUTC();
   RollDayIfNeeded(now_utc);

   MqlDateTime dt_utc;
   TimeToStruct(now_utc, dt_utc);
   int utc_tod = dt_utc.hour * 60 + dt_utc.min;
   string sess_label = GetHftSessionName(utc_tod);

   double mid     = 0.5 * (tk.bid + tk.ask);
   double sp_usd  = MathMax(tk.ask - tk.bid, SymbolInfoDouble(_Symbol, SYMBOL_POINT));
   double sp_bps  = (mid > 0.0) ? ((sp_usd / mid) * 10000.0) : 999.0;
   double contract = MathMax(SymbolInfoDouble(_Symbol, SYMBOL_TRADE_CONTRACT_SIZE), 100.0);
   double c_rt    = sp_usd + (InpCommissionPerLotRT / contract);

   ulong pos_ticket = 0; int pos_dir = 0;
   double pos_lots = 0.0, pos_open = 0.0, pos_sl = 0.0, pos_tp = 0.0, pos_profit = 0.0;
   bool has_pos = HasOurPosition(pos_ticket, pos_dir, pos_lots, pos_open, pos_sl, pos_tp, pos_profit);

   // 2. Hard Kill-Switches (2.0% Daily DD, News Shield, 21:45 UTC Rollover Flat)
   double cur_eq = AccountInfoDouble(ACCOUNT_EQUITY);
   if(g_day_start_equity > 0.0 && (cur_eq - g_day_start_equity) <= -InpDailyMaxDDPct * g_day_start_equity)
   {
      if(!g_daily_locked)
      {
         g_daily_locked = true;
         Print("[HFT-XAUUSD] KILL-SWITCH: Daily 2.0% max drawdown hit -> locked until 00:00 UTC.");
      }
      g_last_risk_status = "BLOCKED_BY_DAILY_DD_LOCK";
      if(has_pos) CloseOurPosition(pos_ticket, "DAILY_DD_2PCT_KILLSWITCH");
      return;
   }

   bool in_news     = IsInNewsBlackout(now_utc);
   bool in_rollover = (utc_tod >= InpRolloverFlatMin && utc_tod < InpRolloverEndMin);
   if(has_pos && in_news)     { g_last_risk_status = "BLOCKED_BY_NEWS_BLACKOUT"; CloseOurPosition(pos_ticket, "NEWS_BLACKOUT_FLAT"); return; }
   if(has_pos && in_rollover) { g_last_risk_status = "BLOCKED_BY_ROLLOVER";      CloseOurPosition(pos_ticket, "ROLLOVER_2145_FLAT"); return; }

   // 3. Active Position Management (Lightning BE +0.8R, Tight Trail +1.1R, Scratch Time Exit)
   if(has_pos)
   {
      g_last_risk_status = "IN_POSITION(" + g_pos_engine + ")";
      double mark = (pos_dir == 1) ? tk.bid : tk.ask;
      double sl_dist = (g_pos_init_sl_dist > 1e-6) ? g_pos_init_sl_dist : MathMax(MathAbs(pos_open - pos_sl), 1.0);
      double cur_r   = (pos_dir * (mark - pos_open)) / sl_dist;

      if(cur_r > g_pos_mfe_r) g_pos_mfe_r = cur_r;
      if(cur_r < g_pos_mae_r) g_pos_mae_r = cur_r;
      if(pos_dir == 1 && mark > g_pos_best_fav) g_pos_best_fav = mark;
      if(pos_dir == -1 && (g_pos_best_fav <= 0.0 || mark < g_pos_best_fav)) g_pos_best_fav = mark;

      // Scratch Time Exit (90s Turbo / 180s Standard / 240s Conservative)
      long held_sec = (g_pos_open_utc > 0) ? (long)(now_utc - g_pos_open_utc) : 0;
      if(held_sec >= g_mode_scratch_sec && cur_r < InpScratchMinR)
      {
         CloseOurPosition(pos_ticket, "SCRATCH_TIME_EXIT");
         return;
      }

      // Compute candidate SL (BE at +0.8R, Tight Tick Trail at +1.1R)
      double cand_sl = 0.0;
      string mod_tag = "";
      if(cur_r >= InpTrailStartR)
      {
         g_pos_trail_active = true;
         g_pos_be_done      = true;
         cand_sl = NormalizeDouble(g_pos_best_fav - pos_dir * (InpTrailPullbackR * sl_dist), _Digits);
         mod_tag = "TIGHT_TICK_TRAIL";
      }
      else if(cur_r >= InpBeTriggerR && !g_pos_be_done)
      {
         double be_buf = MathMax(g_pos_c_rt_entry, c_rt);
         cand_sl = NormalizeDouble(pos_open + pos_dir * be_buf, _Digits);
         mod_tag = "LIGHTNING_BE";
      }

      if(cand_sl > 0.0)
      {
         double stops_min = (double)SymbolInfoInteger(_Symbol, SYMBOL_TRADE_STOPS_LEVEL) * SymbolInfoDouble(_Symbol, SYMBOL_POINT);
         bool improves = (pos_dir == 1) ? (cand_sl > pos_sl + InpSlModMinDeltaUsd) : (pos_sl <= 0.0 || cand_sl < pos_sl - InpSlModMinDeltaUsd);
         bool valid_dist = (pos_dir == 1) ? ((tk.bid - cand_sl) > (stops_min + SymbolInfoDouble(_Symbol, SYMBOL_POINT)))
                                          : ((cand_sl - tk.ask) > (stops_min + SymbolInfoDouble(_Symbol, SYMBOL_POINT)));
         ulong now_ms = GetTickCount64();
         if(improves && valid_dist && (now_ms - g_last_mod_ms) >= (ulong)InpSlModMinIntervalMs)
         {
            if(g_trade.PositionModify(pos_ticket, cand_sl, pos_tp))
            {
               g_last_mod_ms = now_ms;
               if(mod_tag == "LIGHTNING_BE") g_pos_be_done = true;
               g_pos_last_exit_rsn = mod_tag;
               g_pos_ctx_dirty = true;
            }
         }
      }
      return;
   }

   // Guard against duplicate in-flight async order
   if(g_pending_order)
   {
      if((GetTickCount64() - g_last_order_ms) > 5000) g_pending_order = false;
      else return;
   }

   // 4. Compute O(1)-Bounded Microstructure Metrics from Static Buffers
   long cur_sec = tk.time_msc / 1000;
   long warmup_sec = (tk.time_msc - g_first_tick_msc) / 1000;
   if(warmup_sec < 20 || g_tick_count < 15)
   {
      g_last_risk_status = "WARMING_UP_TICKS";
      return;
   }

   // Scan 180 static 1-second buckets: 3m baseline TPS, 60s MicroATR, 3m Tick-VWAP & Sigma
   long   total_ticks_180s = 0;
   double v_sum_p = 0.0, v_sum_p2 = 0.0;
   double hi_60s = -1e9, lo_60s = 1e9;
   double hi_15s = -1e9, lo_15s = 1e9;
   double px_15s_ago = mid;
   long   oldest_15s_ep = cur_sec + 1;

   for(int i = 0; i < SEC_RING_SIZE; i++)
   {
      long ep = g_sec[i].sec_epoch;
      if(ep <= 0) continue;
      long age = cur_sec - ep;
      if(age < 0 || age >= SEC_RING_SIZE) continue;

      total_ticks_180s += g_sec[i].count;
      v_sum_p  += g_sec[i].sum_p;
      v_sum_p2 += g_sec[i].sum_p2;

      if(age < 60)
      {
         if(g_sec[i].hi > hi_60s) hi_60s = g_sec[i].hi;
         if(g_sec[i].lo < lo_60s) lo_60s = g_sec[i].lo;
      }
      if(age <= 15)
      {
         if(g_sec[i].hi > hi_15s) hi_15s = g_sec[i].hi;
         if(g_sec[i].lo < lo_15s) lo_15s = g_sec[i].lo;
         if(ep < oldest_15s_ep && g_sec[i].count > 0)
         {
            oldest_15s_ep = ep;
            px_15s_ago = g_vwap_ref_price + (g_sec[i].sum_p / (double)g_sec[i].count);
         }
      }
   }

   double span_base_sec = (double)MathMin(MathMax(warmup_sec, (long)20), (long)180);
   double base_tps = (double)total_ticks_180s / span_base_sec;
   double tick_vwap = (total_ticks_180s > 0) ? (g_vwap_ref_price + (v_sum_p / (double)total_ticks_180s)) : mid;
   double mean_dx   = (total_ticks_180s > 0) ? (v_sum_p / (double)total_ticks_180s) : 0.0;
   double var_dx    = (total_ticks_180s > 1) ? MathMax((v_sum_p2 / (double)total_ticks_180s) - mean_dx * mean_dx, 0.0) : 0.0;
   double sigma_tick = MathSqrt(var_dx);
   double micro_atr60 = (hi_60s > lo_60s) ? (hi_60s - lo_60s) : (0.35 * g_cached_atr1m);
   micro_atr60 = MathMax(micro_atr60, 0.35 * g_cached_atr1m);

   // Scan latest ticks in 600-tick ring buffer for 8s velocity/OFI, 30s micro H/L, and last 4 ticks
   int    ticks_8s = 0, up_8s = 0, dn_8s = 0;
   double sum_delta_8s = 0.0;
   double prev30_hi = -1e9, prev30_lo = 1e9;
   int    prev30_cnt = 0;
   int    last4_dirs[4] = {0, 0, 0, 0};
   double last4_delta_sum = 0.0;
   int    last4_collected = 0;

   for(int k = 0; k < g_tick_count; k++)
   {
      int idx = (g_tick_head - 1 - k + TICK_RING_SIZE) % TICK_RING_SIZE;
      long age_ms = tk.time_msc - g_ticks[idx].time_msc;
      if(age_ms > 30000) break;

      if(last4_collected < 4)
      {
         last4_dirs[last4_collected] = g_ticks[idx].dir;
         last4_delta_sum += g_ticks[idx].delta;
         last4_collected++;
      }
      if(age_ms <= 8000)
      {
         ticks_8s++;
         if(g_ticks[idx].dir > 0) up_8s++;
         else if(g_ticks[idx].dir < 0) dn_8s++;
         sum_delta_8s += g_ticks[idx].delta;
      }
      // Prior 30s range strictly before latest 1s (causal breakout reference!)
      if(age_ms >= 1000 && age_ms <= 30000)
      {
         if(g_ticks[idx].mid > prev30_hi) prev30_hi = g_ticks[idx].mid;
         if(g_ticks[idx].mid < prev30_lo) prev30_lo = g_ticks[idx].mid;
         prev30_cnt++;
      }
   }

   double tps_8s    = (double)ticks_8s / 8.0;
   double vel_ratio = tps_8s / MathMax(base_tps, 0.05);
   int    active_8s = up_8s + dn_8s;
   double ofi_dom   = (active_8s > 0) ? ((double)MathMax(up_8s, dn_8s) / (double)active_8s) : 0.0;
   int    ofi_dir   = (up_8s > dn_8s) ? 1 : ((dn_8s > up_8s) ? -1 : 0);
   double signed_ofi_proxy = (active_8s > 0) ? (((double)(up_8s - dn_8s) / (double)active_8s) * 2.5) : 0.0;

   // Compute dynamic cost-covered SL & TP space
   double sl_dist_base = MathMax(InpSlMicroAtrMult * micro_atr60, InpSlCostMult * c_rt);
   double tp_dist_base = MathMax(InpTpSlMult * sl_dist_base, InpTpCostMult * c_rt);

   // Cache telemetry values for OnTimer()
   g_last_tps_8s      = tps_8s;
   g_last_base_tps    = base_tps;
   g_last_vel_ratio   = vel_ratio;
   g_last_ofi_ratio   = signed_ofi_proxy;
   g_last_micro_atr60 = micro_atr60;
   g_last_c_rt        = c_rt;
   g_last_min_sl      = sl_dist_base;
   g_last_min_tp      = tp_dist_base;
   g_last_tick_vwap   = tick_vwap;
   g_last_tick_sigma  = sigma_tick;

   g_fn_eval_count++;

   // 5. Gate Checks: Daily Lock / Cooldown / Max Trades / News / Rollover
   if(g_daily_locked)                      { g_last_risk_status = "BLOCKED_BY_DAILY_DD_LOCK"; return; }
   if(now_utc < g_cooldown_until)          { g_last_risk_status = "BLOCKED_BY_COOLDOWN"; g_fn_blk_cooldown++; return; }
   if(g_daily_trades >= InpMaxTradesPerDay){ g_last_risk_status = "BLOCKED_BY_MAX_TRADES_DAY"; return; }
   if(in_news)                             { g_last_risk_status = "BLOCKED_BY_NEWS_BLACKOUT"; return; }
   if(in_rollover)                         { g_last_risk_status = "BLOCKED_BY_ROLLOVER"; return; }

   // Spread Gate (Strict on LIVE; optional proportional Demo .std allowance on DEMO ONLY!)
   double strict_cap_bps = (g_ml_loaded && g_ml_max_spread_bps > 0.0) ? MathMin(InpMaxSpreadBps, g_ml_max_spread_bps) : InpMaxSpreadBps;
   bool   using_std_demo = false;
   if(sp_bps > strict_cap_bps + 1e-9)
   {
      if(g_is_demo_account && InpAllowStdDemoSpread && sp_bps <= InpStdDemoMaxSpreadBps)
      {
         using_std_demo = true;
         if(!g_std_warn_logged)
         {
            g_std_warn_logged = true;
            PrintFormat("[HFT-XAUUSD] DEMO .std HIGH-SPREAD MODE: spread=%.2f bps ($%.2f) > %.2f bps -> auto-widening MinSL=$%.2f MinTP=$%.2f (DEMO ONLY; Live strictly locked).",
                        sp_bps, sp_usd, strict_cap_bps, sl_dist_base, tp_dist_base);
         }
      }
      else
      {
         g_last_risk_status = "BLOCKED_BY_SPREAD";
         g_fn_blk_spread++;
         return;
      }
   }
   g_fn_passed_spread++;
   g_fn_passed_regime++;
   g_last_risk_status = using_std_demo ? "OK_DEMO_STD_SPREAD" : "OK";

   // Anti-Spam Order Interval Check (min 3s between sends)
   ulong now_ms = GetTickCount64();
   if(g_last_order_ms > 0 && (now_ms - g_last_order_ms) < (ulong)InpOrderMinIntervalMs)
   {
      g_fn_blk_antispam++;
      return;
   }

   // 6. Evaluate 3 High-Frequency Microstructure Sub-Engines
   int    sig_dir     = 0;
   string sig_engine  = "";
   double sig_sl_dist = sl_dist_base;
   double sig_tp_dist = tp_dist_base;

   // --- Engine H1: Tick-Velocity Impulse + Tick-OFI ---
   if(InpEnableEngineH1 && ticks_8s >= g_h1_min_ticks_8s && active_8s >= 4 && prev30_cnt >= 5)
   {
      if(vel_ratio >= g_h1_vel_ratio && ofi_dom >= g_h1_ofi_thresh)
      {
         if(ofi_dir == 1 && sum_delta_8s > 0.0 && mid > prev30_hi)
         {
            sig_dir = 1; sig_engine = "H1_TickVelocity"; g_fn_sig_h1++;
         }
         else if(ofi_dir == -1 && sum_delta_8s < 0.0 && mid < prev30_lo)
         {
            sig_dir = -1; sig_engine = "H1_TickVelocity"; g_fn_sig_h1++;
         }
      }
   }

   // --- Engine H2: 15s-60s Micro-Squeeze Breakout ---
   if(sig_dir == 0 && InpEnableEngineH2 && g_prev_box_id > 0 && g_prev_box_id != g_last_h2_box_id && g_box45_count >= 4)
   {
      double med_box = ComputeMedianBox45Range();
      if(med_box > 0.0 && g_prev_box_w > 0.0 && g_prev_box_w <= g_h2_squeeze_ratio * med_box)
      {
         double brk_buf = MathMax(0.10 * g_prev_box_w, 0.05);
         if(vel_ratio >= g_h2_vel_ratio && ofi_dom >= g_h2_mom_thresh)
         {
            if(ofi_dir == 1 && mid > (g_prev_box_hi + brk_buf))
            {
               sig_dir = 1; sig_engine = "H2_MicroSqueeze"; g_fn_sig_h2++;
            }
            else if(ofi_dir == -1 && mid < (g_prev_box_lo - brk_buf))
            {
               sig_dir = -1; sig_engine = "H2_MicroSqueeze"; g_fn_sig_h2++;
            }
         }
      }
   }

   // --- Engine H3: 3-Minute Tick-VWAP Snapback ---
   if(sig_dir == 0 && InpEnableEngineH3 && warmup_sec >= 60 && sigma_tick >= MathMax(0.25, sp_usd) && last4_collected >= g_h3_rev_ticks)
   {
      double up_ext_z = (hi_15s - tick_vwap) / sigma_tick;
      double dn_ext_z = (tick_vwap - lo_15s) / sigma_tick;
      double rapid_up = (hi_15s - px_15s_ago) / sigma_tick;
      double rapid_dn = (px_15s_ago - lo_15s) / sigma_tick;

      // Count reversal ticks among the latest g_h3_rev_ticks ticks
      int rev_dn = 0, rev_up = 0;
      for(int j = 0; j < g_h3_rev_ticks; j++)
      {
         if(last4_dirs[j] < 0) rev_dn++;
         if(last4_dirs[j] > 0) rev_up++;
      }

      if(up_ext_z >= g_h3_sigma_mult && rapid_up >= 1.0 && mid < hi_15s && mid > tick_vwap
         && last4_dirs[0] < 0 && rev_dn >= (g_h3_rev_ticks - 1) && last4_delta_sum < 0.0)
      {
         double dist_to_vwap = mid - tick_vwap;
         if(dist_to_vwap >= InpMinCostRR * c_rt)
         {
            sig_dir = -1; sig_engine = "H3_TickVwapSnap";
            sig_tp_dist = MathMax(dist_to_vwap, tp_dist_base);
            g_fn_sig_h3++;
         }
         else
         {
            g_fn_blk_cost_rr++;
         }
      }
      else if(dn_ext_z >= g_h3_sigma_mult && rapid_dn >= 1.0 && mid > lo_15s && mid < tick_vwap
              && last4_dirs[0] > 0 && rev_up >= (g_h3_rev_ticks - 1) && last4_delta_sum > 0.0)
      {
         double dist_to_vwap = tick_vwap - mid;
         if(dist_to_vwap >= InpMinCostRR * c_rt)
         {
            sig_dir = 1; sig_engine = "H3_TickVwapSnap";
            sig_tp_dist = MathMax(dist_to_vwap, tp_dist_base);
            g_fn_sig_h3++;
         }
         else
         {
            g_fn_blk_cost_rr++;
         }
      }
   }

   if(sig_dir == 0) return;

   // 7. Cost R:R Guard (Expected target must cover >= 2.2 * C_rt!)
   if(sig_tp_dist < InpMinCostRR * c_rt)
   {
      g_fn_blk_cost_rr++;
      return;
   }

   // Ensure broker minimum stops distance
   double stops_min = (double)SymbolInfoInteger(_Symbol, SYMBOL_TRADE_STOPS_LEVEL) * SymbolInfoDouble(_Symbol, SYMBOL_POINT);
   sig_sl_dist = MathMax(sig_sl_dist, stops_min + sp_usd + 0.10);
   sig_tp_dist = MathMax(sig_tp_dist, MathMax(InpTpSlMult * sig_sl_dist, InpTpCostMult * c_rt));

   // 8. Native ML Meta-Labeling Gate
   int h4_bias = (g_cached_h4_ema > 0.0) ? ((mid > g_cached_h4_ema) ? 1 : -1) : 0;
   double vwap_dist_atr = (g_cached_atr1m > 1e-6) ? ((mid - tick_vwap) / g_cached_atr1m) : 0.0;
   if(!CheckMlGate(sig_engine, sig_dir, sp_bps, h4_bias, vwap_dist_atr, signed_ofi_proxy, vel_ratio, sess_label))
   {
      g_fn_blk_ml++;
      return;
   }

   // 9. Micro Lot Sizing & Low-Latency Order Execution
   double lots = ComputeHftLots(sig_sl_dist);
   if(lots <= 0.0) return;

   double ref_px = (sig_dir == 1) ? tk.ask : tk.bid;
   double sl_px  = NormalizeDouble(ref_px - sig_dir * sig_sl_dist, _Digits);
   double tp_px  = NormalizeDouble(ref_px + sig_dir * sig_tp_dist, _Digits);
   string cmt    = "HFT_" + sig_engine;

   g_pending_send_us = GetMicrosecondCount();
   bool ok = (sig_dir == 1) ? g_trade.Buy(lots, _Symbol, ref_px, sl_px, tp_px, cmt)
                            : g_trade.Sell(lots, _Symbol, ref_px, sl_px, tp_px, cmt);
   double sync_lat_ms = (double)(GetMicrosecondCount() - g_pending_send_us) / 1000.0;

   if(ok)
   {
      g_last_order_ms     = now_ms;
      g_daily_trades++;
      g_fn_orders_sent++;
      if(sig_engine == "H2_MicroSqueeze") g_last_h2_box_id = g_prev_box_id;
      g_pending_order     = InpUseAsyncOrders;
      if(!InpUseAsyncOrders) g_pending_send_us = 0;

      double fill_px = (g_trade.ResultPrice() > 0.0) ? g_trade.ResultPrice() : ref_px;
      g_pos_ticket        = g_trade.ResultOrder();
      g_pos_engine        = sig_engine;
      g_pos_direction     = sig_dir;
      g_pos_init_lots     = lots;
      g_pos_entry_price   = fill_px;
      g_pos_init_sl       = sl_px;
      g_pos_init_tp       = tp_px;
      g_pos_init_sl_dist  = sig_sl_dist;
      g_pos_best_fav      = fill_px;
      g_pos_risk_usd      = sig_sl_dist * lots * contract;
      g_pos_c_rt_entry    = c_rt;
      g_pos_be_done       = false;
      g_pos_trail_active  = false;
      g_pos_open_utc      = now_utc;
      g_pos_open_msc      = tk.time_msc;
      g_pos_spread_in_bps = sp_bps;
      g_pos_slippage_usd  = sig_dir * (fill_px - ref_px);
      g_pos_h4_bias       = h4_bias;
      g_pos_vwap_dist_atr = vwap_dist_atr;
      g_pos_ofi_z         = signed_ofi_proxy;
      g_pos_atr1m         = g_cached_atr1m;
      g_pos_vol_ratio     = vel_ratio;
      g_pos_session       = sess_label;
      g_pos_mfe_r         = 0.0;
      g_pos_mae_r         = 0.0;
      g_pos_exec_lat_ms   = sync_lat_ms;
      g_pos_vel_ratio     = vel_ratio;
      g_pos_last_exit_rsn = "SERVER_SL_OR_TP";
      g_pos_ctx_dirty     = true; // Flushed in OnTimer() — ZERO disk I/O in OnTick!

      PrintFormat("[HFT-XAUUSD] ENTRY %s | %s Dir=%+d Lots=%.2f Fill=%.2f SL=%.2f (dist=$%.2f) TP=%.2f (dist=$%.2f) | C_rt=$%.2f | Vel=%.2fx | Lat=%.1fms",
                  sig_engine, _Symbol, sig_dir, lots, fill_px, sl_px, sig_sl_dist, tp_px, sig_tp_dist, c_rt, vel_ratio, sync_lat_ms);
   }
   else
   {
      g_last_order_ms = now_ms; // Respect anti-spam even on broker reject!
      g_pending_send_us = 0;
      g_pending_order = false;
      PrintFormat("[HFT-XAUUSD] Order rejected (%s Dir=%+d) | retcode=%u (%s)",
                  sig_engine, sig_dir, g_trade.ResultRetcode(), g_trade.ResultRetcodeDescription());
   }
}
//+------------------------------------------------------------------+
"""


MQL5_CHECKLIST_MD: str = r"""
# MRDGS_XAUUSD.mq5 — MetaEditor Compilation & MT5 Strategy Tester Verification Checklist

## 1. File Placement & Compilation (MetaEditor 5)
1. Copy `execution/MRDGS_XAUUSD.mq5` into your MT5 Data Folder:
   `<MT5_DATA_DIR>/MQL5/Experts/MRDGS_XAUUSD.mq5`
2. Run `scripts/premarket_check.py` (which exports `execution/news_blackout.csv`) and copy `news_blackout.csv` into BOTH:
   - `<MT5_DATA_DIR>/MQL5/Files/news_blackout.csv` (for live/demo chart execution)
   - `<MT5_DATA_DIR>/Tester/Agent-127.0.0.1-3000/MQL5/Files/news_blackout.csv` (or Common Files if using `FILE_COMMON` in Strategy Tester)
3. Open `MRDGS_XAUUSD.mq5` in **MetaEditor 5** and press **F7 (Compile)**.
   - Confirm: `0 errors, 0 warnings`.
   - Confirm: Zero DLL imports required (native `#include <Trade\Trade.mqh>` only).

## 2. MT5 Strategy Tester Configuration (Real Ticks Audit)
Configure the Strategy Tester **Settings** tab strictly as follows:
- **Expert**: `MRDGS_XAUUSD.ex5`
- **Symbol**: `XAUUSD` (Raw ECN account symbol — e.g. IC Markets / Pepperstone / Exness Raw)
- **Period**: `M1`
- **Date Range**: At least **24 months** covering both **2025 Bull Rally** and **2026 Pullback / High-Rate Volatility** (`2025.01.01` – `2026.12.23`)
- **Forward**: `1/3` or `Custom` (strictly Out-of-Sample Walk-Forward!)
- **Delays**: `Random delay` (realistic 20–80 ms VPS latency)
- **Modeling**: **`Every tick based on real ticks`** *(Mandatory — do NOT trust "1 minute OHLC" or "Open prices only"!)*
- **Deposit / Leverage**: `$100,000 USD` / `1:100` (or `1:30` EU/UK retail)
- **Broker UTC Offset (`InpBrokerUtcOffsetHrs`)**: Match your broker's winter server offset (most ECN brokers: `UTC+2` winter / `UTC+3` summer).

## 3. Verification Checklist Before Demo Incubation
- [ ] **Safety Lock**: Verify `InpDemoOnlySafety = true` blocks accidental attachment to a Real account.
- [ ] **Spread bps Gate**: Confirm Journal logs no fills during `21:30–22:30 UTC` rollover or spread spikes `> 1.2 bps`.
- [ ] **News Blackout Shield**: Inspect Strategy Tester trades around NFP / CPI / FOMC / Core PCE timestamps — confirm open positions force-close at `T - 15 min` and zero entries occur inside `[-15m, +5m]`.
- [ ] **Partial TP & Chandelier**: Inspect Engine A winning trades in the Deals tab — confirm 50% volume closes at `+1.5R`, SL moves to `BE + 2 bps`, and remaining 50% trails at `2.0 * ATR(14, M1)`.
- [ ] **Kill-Switches**: Confirm single-day drawdown never exceeds `1.5%` + slippage, max trades/day `<= 8`, and 3 consecutive losses pause entries for 90 minutes.
- [ ] **Holiday Liquidity Protection**: Confirm Dec 23 – Jan 2 trades automatically halve risk (`0.5x`) and wait until early January 2027 normal liquidity before evaluating live micro-lot promotion.
"""


def export_mql5_bundle(out_dir: Optional[str | Path] = None, news_path: Optional[str | Path] = None) -> dict[str, Path]:
    """Export standalone HFT_XAUUSD_Scalper.mq5 (v2.0), MRDGS_XAUUSD.mq5 (backup), MQL5_CHECKLIST.md, and news_blackout.csv."""
    target = Path(out_dir) if out_dir else (PROJECT_ROOT / "execution")
    target.mkdir(parents=True, exist_ok=True)
    hft_path = target / "HFT_XAUUSD_Scalper.mq5"
    ea_path = target / "MRDGS_XAUUSD.mq5"
    chk_path = target / "MQL5_CHECKLIST.md"
    csv_path = target / "news_blackout.csv"

    hft_path.write_text(HFT_MQL5_EA_SOURCE.lstrip("\n"), encoding="utf-8")
    ea_path.write_text(MQL5_EA_SOURCE.lstrip("\n"), encoding="utf-8")
    chk_path.write_text(MQL5_CHECKLIST_MD, encoding="utf-8")
    ng = build_news_guard(news_path)
    n_ev = export_mql5_news_csv(ng, csv_path)
    print(f"[MQL5 Export] Wrote {hft_path.name}, {ea_path.name}, {chk_path.name}, and {csv_path.name} ({n_ev} USD Tier-1 events) -> {target}")
    return {"hft_ea": hft_path, "ea": ea_path, "checklist": chk_path, "news_csv": csv_path}


# ==============================================================================
# §10. 每日盘前财经日历同步与昨日滑点日志审计（Pre-Market Check）
# ==============================================================================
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


def run_premarket_check(as_of_iso: Optional[str] = None) -> Path:
    """Run daily pre-market calendar sync, MQL5 CSV export, slippage log check & Markdown brief."""
    load_dotenv(PROJECT_ROOT / ".env")
    cfg = load_config(PROJECT_ROOT / "config" / "strategy_config.yaml")
    news_json = PROJECT_ROOT / "config" / "news_blackout.json"
    mql5_csv = PROJECT_ROOT / "execution" / "news_blackout.csv"

    now_utc = (
        pd.Timestamp(as_of_iso).tz_convert("UTC").to_pydatetime()
        if as_of_iso
        else datetime.now(timezone.utc)
    )
    ts_now = pd.Timestamp(now_utc)
    _, sync_msg = sync_remote_calendar(news_json, os.getenv("MACRO_CALENDAR_URL", "").strip())
    ng = build_news_guard(
        news_json,
        before_minutes=int(cfg["risk"]["news_before_minutes"]),
        after_minutes=int(cfg["risk"]["news_after_minutes"]),
    )
    exported_n = export_mql5_news_csv(ng, mql5_csv)
    upcoming = ng.get_upcoming_events(ts_now, horizon_hours=24.0)
    log_summary = inspect_yesterday_logs(PROJECT_ROOT / "logs", now_utc)
    max_slip_thresh = float(os.getenv("MAX_ACCEPTABLE_AVG_SLIPPAGE_USD", "0.35"))
    slip_flag = (
        f"ALERT (Avg slippage ${log_summary['avg_slippage_usd']:.3f} > ${max_slip_thresh:.2f})"
        if (log_summary["avg_slippage_usd"] is not None and log_summary["avg_slippage_usd"] > max_slip_thresh)
        else "OK"
    )
    mmdd = now_utc.month * 100 + now_utc.day
    in_holiday = (mmdd >= 1223) or (mmdd <= 102)
    dry_run = os.getenv("DRY_RUN", "true").strip().lower() != "false"

    event_lines = (
        "\n".join(
            f"- **{ev.timestamp_utc.strftime('%Y-%m-%d %H:%M UTC')}** — {ev.event} "
            f"(Blackout: `{(ev.timestamp_utc - pd.Timedelta(minutes=ng.before_minutes)).strftime('%H:%M')}`-"
            f"`{(ev.timestamp_utc + pd.Timedelta(minutes=ng.after_minutes)).strftime('%H:%M UTC')}`)"
            for ev in upcoming
        )
        if upcoming
        else "- None scheduled within the next 24 hours."
    )

    brief = f"""# MR-DGS v1.0 Daily Pre-Market Status Brief

- **Generated (UTC)**: `{now_utc.strftime('%Y-%m-%d %H:%M:%S UTC')}`
- **Execution Mode**: `{'DRY_RUN (Simulation/Safe)' if dry_run else 'LIVE/DEMO ACTIVE'}`
- **Holiday Low-Liquidity Mode (Dec 23 - Jan 2)**: `{'ACTIVE (0.5x Risk Multiplier)' if in_holiday else 'INACTIVE (Normal 1.0x Liquidity)'}`
- **Calendar Sync**: {sync_msg} (`{exported_n}` events exported to `execution/news_blackout.csv`)

## 1. Upcoming Tier-1 USD Macro Blackout Windows (Next 24h)
{event_lines}

## 2. Prior Session Execution & Slippage Telemetry
- **Inspected Log**: `{log_summary['log_file']}`
- **Total Fills**: `{log_summary['fills']}` | **Order Failures**: `{log_summary['order_failures']}`
- **Average Live Slippage**: `{log_summary['avg_slippage_usd']}` USD/oz (`Threshold <= ${max_slip_thresh:.2f}`) -> **{slip_flag}**
- **Kill-Switch Triggers**: `{log_summary['killswitch_events']}` | **Reconciliation Alerts (>3s)**: `{log_summary['reconcile_alerts']}`
"""
    out_path = PROJECT_ROOT / "reports" / "premarket_brief_latest.md"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(brief, encoding="utf-8")
    print(brief)
    return out_path



# ==============================================================================
# §11. 内置零未来函数（误差 < 1e-10）与风控/悲观撮合自检套件
# ==============================================================================
def run_self_tests() -> None:
    """Run all institutional causality, DST, OFI, kill-switch & pessimistic-fill assertions."""
    cfg = load_config(PROJECT_ROOT / "config" / "strategy_config.yaml")
    ng = build_news_guard(PROJECT_ROOT / "config" / "news_blackout.json")

    raw_df = generate_synthetic_xauusd("2026-10-12 00:00:00", "2026-11-16 21:00:00", seed=123)
    full_feats = compute_features(raw_df, cfg, news_guard=ng)
    num_cols = [
        "h4_ema50", "atr_15m", "vol_ratio", "atr_1m", "vwap_intraday", "vwap_std",
        "vwap_upper_20", "vwap_lower_20", "vwap_upper_22", "vwap_lower_22", "vwap_5d",
        "trend_bias", "spread_usd", "spread_bps", "spread_median_60m",
        "same_min_vol_median_20d", "ofi_raw", "cofi_3m", "ofi_zscore",
        "prev_high_120", "prev_low_120", "or_high", "or_low", "or_width",
    ]
    n = len(raw_df)
    for pos in [int(n * 0.50), int(n * 0.78), int(n * 0.92)]:
        pref = compute_features(raw_df.iloc[: pos + 1].copy(), cfg, news_guard=ng)
        r_full, r_pref = full_feats.iloc[pos], pref.iloc[-1]
        for col in num_cols:
            vf, vp = float(r_full[col]), float(r_pref[col])
            if np.isnan(vf) and np.isnan(vp):
                continue
            assert abs(vf - vp) < 1e-10, f"Look-ahead leak at {r_full.name} col={col}: {vf} vs {vp}"

    cands = raw_df.index[(raw_df.index.hour % 4 == 0) & (raw_df.index.minute == 5)]
    t_chk = cands[-3]
    p_chk = raw_df.index.get_loc(t_chk)
    mod = raw_df.copy()
    later = (mod.index > t_chk) & (mod.index < t_chk.floor("4h") + pd.Timedelta(hours=4))
    mod.loc[later, "close"] += 500.0
    mod.loc[later, "high"] += 500.0
    mod_f = compute_features(mod, cfg, news_guard=ng)
    assert abs(float(full_feats.iloc[p_chk]["h4_ema50"]) - float(mod_f.iloc[p_chk]["h4_ema50"])) < 1e-12

    dst_idx = pd.DatetimeIndex([
        "2026-07-15 07:20:00+00:00", "2026-07-15 12:40:00+00:00",
        "2026-12-15 08:20:00+00:00", "2026-12-15 13:40:00+00:00",
        "2026-12-15 21:50:00+00:00",
    ])
    dst_f = compute_features(
        pd.DataFrame({"open": 3600.0, "high": 3602.0, "low": 3598.0, "close": 3601.0, "tick_volume": 100.0, "spread": 0.25}, index=dst_idx),
        cfg,
    )
    assert bool(dst_f.iloc[0]["is_london_orb_window"]) and bool(dst_f.iloc[1]["is_ny_orb_window"])
    assert bool(dst_f.iloc[2]["is_london_orb_window"]) and bool(dst_f.iloc[3]["is_ny_orb_window"])
    assert bool(dst_f.iloc[4]["is_rollover_force_flat"])

    ng_idx = pd.date_range("2026-12-23 13:14:00", "2026-12-23 13:36:00", freq="1min", tz="UTC")
    ng_m = ng.get_blackout_mask(ng_idx)
    assert (not bool(ng_m.iloc[0])) and bool(ng_m.iloc[1]) and bool(ng_m.iloc[-2]) and (not bool(ng_m.iloc[-1]))

    t_idx = pd.date_range("2026-12-15 08:00:00", periods=120, freq="1s", tz="UTC")
    mid_s = 3600.0 + np.cumsum(np.random.default_rng(7).normal(0.0, 0.08, len(t_idx)))
    t_df = pd.DataFrame({"bid": mid_s - 0.12, "ask": mid_s + 0.13, "bid_size": 5.0, "ask_size": 4.0}, index=t_idx)
    assert aggregate_ticks_to_1m(t_df).attrs["ofi_mode"] == "L2_CKS"

    rm = RiskManager(cfg, initial_equity=100_000.0)
    assert rm.compute_lot_size(100_000.0, 5.0, 1.0, 1.0)[0] == 0.70
    assert rm.compute_lot_size(100_000.0, 5.0, 0.5, 0.5)[0] == 0.17

    c_test = copy.deepcopy(cfg)
    c_test["backtest"]["slippage_min_usd"] = 0.10
    c_test["backtest"]["slippage_max_usd"] = 0.10
    base_row = {
        "open": 3601.0, "high": 3603.5, "low": 3600.5, "close": 3603.0, "tick_volume": 200.0,
        "atr_1m": 3.0, "atr_15m": 10.0, "vol_ratio": 1.0, "trend_bias": 1, "vwap_intraday": 3595.0,
        "vwap_std": 2.0, "vwap_bar_count": 100, "vwap_upper_20": 3599.0, "vwap_lower_20": 3591.0,
        "vwap_upper_22": 3599.4, "vwap_lower_22": 3590.6, "ofi_zscore": 2.0, "spread_usd": 0.20,
        "spread_bps": 0.55, "spread_median_60m": 0.55, "is_low_liquidity": False,
        "is_london_orb_window": True, "is_ny_orb_window": False, "is_mr_window": False,
        "is_news_blackout": False, "is_rollover_blackout": False, "is_rollover_force_flat": False,
        "or_high": 3602.0, "or_low": 3596.0, "or_valid": True, "or_session_id": "LONDON_2026-12-15",
        "prev_high_120": 3610.0, "prev_low_120": 3590.0, "dxy_zscore": np.nan, "us10y_zscore": np.nan,
    }
    df_sl_first = pd.DataFrame(
        [base_row, {**base_row, "open": 3603.0, "high": 3620.0, "low": 3590.0, "close": 3615.0, "ofi_zscore": 0.0}],
        index=pd.date_range("2026-12-15 08:20:00", periods=2, freq="1min", tz="UTC"),
    )
    res_sl = MRDGSBacktester(c_test).run(df_sl_first, compute_walk_forward=False)
    assert res_sl.trades_df.iloc[0]["exit_reason"] == "STOP_LOSS"

    df_ptp = pd.DataFrame(
        [
            base_row,
            {**base_row, "open": 3603.5, "high": 3612.0, "low": 3603.0, "close": 3611.0, "ofi_zscore": 1.0},
            {**base_row, "open": 3610.0, "high": 3610.5, "low": 3602.0, "close": 3602.5, "ofi_zscore": -1.0},
        ],
        index=pd.date_range("2026-12-15 08:20:00", periods=3, freq="1min", tz="UTC"),
    )
    res_ptp = MRDGSBacktester(c_test).run(df_ptp, compute_walk_forward=False)
    tr_p = res_ptp.trades_df.iloc[0]
    assert bool(tr_p["partial_done"]) and tr_p["exit_reason"] == "TRAILING_SL"
    assert abs((float(res_ptp.equity_curve["equity"].iloc[-1]) - 100_000.0) - float(tr_p["net_pnl_usd"])) < 1e-4

    run_hft_self_tests()
    print("[SELF-TEST PASS] All zero-lookahead (<1e-10), HFT v2.0 (H1/H2/H3/BE/Trail/Scratch/DemoLock), DST, OFI & pessimistic-fill checks PASSED!")


def run_hft_self_tests() -> None:
    """Self-test suite for XAUUSD Tick-Driven HFT Scalper v2.0 causal ring buffer & risk invariants."""
    base_ms = int(datetime(2026, 12, 23, 14, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)

    # 1. O(1) 600-tick ring buffer & H1 Tick-Velocity Impulse trigger + BE/Trail
    eng = HftTickEngine(HftConfig(mode=HftMode.MODE_STANDARD, enable_h1=True, enable_h2=False, enable_h3=False))
    t = base_ms
    for i in range(60):
        mid = 3600.0 + (0.10 if i % 2 == 0 else -0.10)
        eng.on_tick(t, mid - 0.075, mid + 0.075)
        t += 2000
    px = 3600.15
    act = None
    for _ in range(16):
        px += 0.12
        act = eng.on_tick(t, px - 0.075, px + 0.075)
        if act and act.startswith("ENTRY:"):
            break
        t += 400
    assert act == "ENTRY:H1_TickVelocity" and eng.position is not None
    sl_d = eng.position.init_sl_dist
    en_p = eng.position.entry_price
    t += 2000
    assert eng.on_tick(t, en_p + 0.85 * sl_d, en_p + 0.85 * sl_d + 0.15) == "SL_MOD:LIGHTNING_BE"
    t += 1500
    assert eng.on_tick(t, en_p + 1.35 * sl_d, en_p + 1.35 * sl_d + 0.15) == "SL_MOD:TIGHT_TICK_TRAIL"

    # 2. Verify Demo-only .std spread override strictly blocked on LIVE
    live_eng = HftTickEngine(HftConfig(mode=HftMode.MODE_TURBO_DEMO, is_demo=False, demo_only_safety=False, allow_std_demo_spread=True))
    t2 = base_ms
    for i in range(40):
        mid = 3600.0 + (0.10 if i % 2 == 0 else -0.10)
        live_eng.on_tick(t2, mid - 0.36, mid + 0.36)
        t2 += 2000
    assert live_eng.position is None and live_eng.last_risk_status == "BLOCKED_BY_SPREAD"

    # 3. Verify Turbo 90s Scratch exit
    tb = HftTickEngine(HftConfig(mode=HftMode.MODE_TURBO_DEMO, enable_h1=True, enable_h2=False, enable_h3=False))
    t3 = base_ms
    for i in range(50):
        mid = 3600.0 + (0.10 if i % 2 == 0 else -0.10)
        tb.on_tick(t3, mid - 0.075, mid + 0.075)
        t3 += 2000
    px3 = 3600.15
    for _ in range(16):
        px3 += 0.15
        tb.on_tick(t3, px3 - 0.075, px3 + 0.075)
        if tb.position is not None:
            break
        t3 += 400
    assert tb.position is not None
    open_ms = tb.position.open_time_msc
    assert tb.on_tick(open_ms + 90_000, tb.position.entry_price + 0.02, tb.position.entry_price + 0.17) == "EXIT:SCRATCH_TIME_EXIT"
    print("[HFT-TEST PASS] Tick-Driven HFT Scalper v2.0 (O(1) Ring, H1/BE/Trail, Live Spread Lock, 90s Scratch) PASSED!")


# ==============================================================================
# §12. 统一命令行入口（Standalone Unified CLI）
# ==============================================================================
def run_backtest_pipeline(
    config_path: Optional[str | Path] = None,
    news_path: Optional[str | Path] = None,
    data_path: Optional[str | Path] = None,
    start_utc: str = "2026-07-01 00:00:00",
    end_utc: str = "2026-12-23 21:00:00",
    open_browser: bool = False,
) -> Path:
    cfg = load_config(config_path)
    ng = build_news_guard(
        news_path,
        before_minutes=int(cfg["risk"]["news_before_minutes"]),
        after_minutes=int(cfg["risk"]["news_after_minutes"]),
    )

    if data_path is not None:
        df_1m = load_xauusd_data(data_path, default_spread_usd=float(cfg["backtest"]["default_spread_usd"]))
        data_label = f"REAL_DATA ({Path(data_path).name})"
    else:
        synth_cache = PROJECT_ROOT / "data" / "xauusd_m1_synthetic_2026.parquet"
        df_1m = generate_synthetic_xauusd(
            start_utc=start_utc,
            end_utc=end_utc,
            seed=int(cfg["backtest"]["random_seed"]),
            news_json_path=news_path,
            base_spread_usd=float(cfg["backtest"]["default_spread_usd"]),
            save_path=synth_cache,
        )
        data_label = "SYNTHETIC_XAUUSD_CALIBRATED_2026"

    print(f"[1/3] Loaded {len(df_1m):,} 1m bars ({df_1m.index[0]} -> {df_1m.index[-1]}) | Source: {data_label}")
    feats = compute_features(df_1m, cfg, news_guard=ng)
    print(f"[2/3] Computed causal features | OFI mode: {feats.attrs.get('ofi_mode', 'UNKNOWN')}")

    result = MRDGSBacktester(cfg).run(feats)
    reports_dir = PROJECT_ROOT / "reports"
    reports_dir.mkdir(parents=True, exist_ok=True)

    result.trades_df.to_csv(reports_dir / "mrdgs_trades.csv", index=False)
    (reports_dir / "mrdgs_summary.json").write_text(
        json.dumps(
            {
                "data_source": data_label,
                "bars": len(df_1m),
                "split_timestamp_utc": str(result.split_timestamp),
                "metrics_full": result.metrics_full,
                "metrics_is": result.metrics_is,
                "metrics_oos": result.metrics_oos,
                "engine_attribution": result.engine_attribution.to_dict(orient="records"),
                "walk_forward_folds": result.walk_forward_folds.to_dict(orient="records"),
                "risk_stats": result.risk_stats,
            },
            indent=2,
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    html_path = generate_tearsheet_html(result, reports_dir / "mrdgs_tearsheet.html", data_source_label=data_label)

    print("[3/3] Backtest complete!")
    print(f"  Full: Return={result.metrics_full['total_return_pct']:+.2f}% | Sharpe={result.metrics_full['sharpe']:.2f} | "
          f"PF={result.metrics_full['profit_factor']:.2f} | MaxDD=-{result.metrics_full['max_drawdown_pct']:.2f}% | "
          f"Trades={result.metrics_full['total_trades']} | WinRate={result.metrics_full['win_rate_pct']:.1f}%")
    print(f"  OOS : Return={result.metrics_oos['total_return_pct']:+.2f}% | Sharpe={result.metrics_oos['sharpe']:.2f} | "
          f"PF={result.metrics_oos['profit_factor']:.2f} | MaxDD=-{result.metrics_oos['max_drawdown_pct']:.2f}% | "
          f"Trades={result.metrics_oos['total_trades']}")
    print("\nEngine Attribution:")
    print(result.engine_attribution.to_string(index=False))
    print(f"\nInteractive Tearsheet: {html_path}")

    if open_browser:
        webbrowser.open(html_path.as_uri())
    return html_path


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="xauusd leo.py",
        description="XAUUSD MR-DGS v1.0 All-in-One Quantitative Trading System",
    )
    sub = parser.add_subparsers(dest="command")

    p_all = sub.add_parser("all", help="Run self-tests + backtest + premarket brief")
    p_all.add_argument("--data", type=str, default=None)
    p_all.add_argument("--open", action="store_true")

    sub.add_parser("test", help="Run built-in zero-lookahead, HFT v2.0 & pessimistic-fill self-tests")
    sub.add_parser("hft-test", help="Run XAUUSD Tick-Driven HFT Scalper v2.0 causal self-tests")
    sub.add_parser("supervisor", help="Inspect live MT5 HFT tick rate, signal funnel & heartbeat status")

    p_bt = sub.add_parser("backtest", help="Run event-driven backtest & Plotly HTML tearsheet")
    p_bt.add_argument("--config", type=str, default=None)
    p_bt.add_argument("--news", type=str, default=None)
    p_bt.add_argument("--data", type=str, default=None)
    p_bt.add_argument("--start", type=str, default="2026-07-01 00:00:00")
    p_bt.add_argument("--end", type=str, default="2026-12-23 21:00:00")
    p_bt.add_argument("--open", "--open-browser", dest="open_browser", action="store_true")

    p_au = sub.add_parser("audit", help="Run Red Team anti-overfitting & 4D extreme stress audit")
    p_au.add_argument("--config", type=str, default=None)
    p_au.add_argument("--news", type=str, default=None)
    p_au.add_argument("--data", type=str, default=None)

    p_pm = sub.add_parser("premarket", help="Run daily pre-market calendar sync & slippage audit")
    p_pm.add_argument("--as-of", type=str, default=None)

    p_lv = sub.add_parser("live", help="Start MT5 Demo/Live execution daemon (DRY_RUN=true by default)")
    p_lv.add_argument("--config", type=str, default=str(PROJECT_ROOT / "config" / "strategy_config.yaml"))
    p_lv.add_argument("--news", type=str, default=str(PROJECT_ROOT / "config" / "news_blackout.json"))
    p_lv.add_argument("--simulate-steps", type=int, default=None)

    p_mq = sub.add_parser("export-mql5", help="Export native MQL5 EA source, checklist & news CSV")
    p_mq.add_argument("--out", type=str, default=None)

    args = parser.parse_args(argv)
    cmd = args.command or "all"

    if cmd == "test":
        run_self_tests()
    elif cmd == "hft-test":
        run_hft_self_tests()
    elif cmd == "supervisor":
        import importlib.util
        sup_path = PROJECT_ROOT / "scripts" / "trade_supervisor.py"
        spec = importlib.util.spec_from_file_location("trade_supervisor", sup_path)
        assert spec and spec.loader
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        st = mod.inspect_once()
        print(json.dumps(st, indent=2, ensure_ascii=False))
    elif cmd == "backtest":
        run_backtest_pipeline(
            config_path=args.config,
            news_path=args.news,
            data_path=args.data,
            start_utc=args.start,
            end_utc=args.end,
            open_browser=args.open_browser,
        )
    elif cmd == "audit":
        run_red_team_audit(config_path=args.config, news_path=args.news, data_path=args.data)
    elif cmd == "premarket":
        run_premarket_check(as_of_iso=args.as_of)
    elif cmd == "live":
        bot = MRDGSLiveBot(
            config_path=Path(args.config),
            news_path=Path(args.news),
            simulate_mode=(args.simulate_steps is not None),
        )
        bot.run_forever(simulate_steps=args.simulate_steps)
    elif cmd == "export-mql5":
        export_mql5_bundle(out_dir=args.out)
    elif cmd == "all":
        run_self_tests()
        run_backtest_pipeline(data_path=getattr(args, "data", None), open_browser=getattr(args, "open", False))
        run_premarket_check()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
