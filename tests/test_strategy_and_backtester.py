"""Unit Tests for RiskManager Kill-Switches, Pessimistic Fill Priority, Partial Exits & Accounting."""

from __future__ import annotations

import copy
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.backtester import MRDGSBacktester
from src.data_loader import load_config
from src.risk_manager import RiskManager

CONFIG_PATH = PROJECT_ROOT / "config" / "strategy_config.yaml"


def test_dynamic_lot_sizing_and_multipliers():
    cfg = load_config(CONFIG_PATH)
    rm = RiskManager(cfg, initial_equity=100_000.0)
    # r = 0.0035 * 1.0 * 1.0 -> $350 risk; SL = $5.0/oz * 100 = $500/lot -> 0.70 lots
    lots, r = rm.compute_lot_size(100_000.0, sl_distance_usd=5.0, risk_mult_bias=1.0, risk_mult_liq=1.0)
    assert abs(r - 0.0035) < 1e-12
    assert lots == 0.70

    # Counter-trend (0.5) + Low-liquidity (0.5) -> r = 0.000875 -> $87.5 / $500 = 0.175 -> floor 0.17
    lots_scaled, r_scaled = rm.compute_lot_size(100_000.0, sl_distance_usd=5.0, risk_mult_bias=0.5, risk_mult_liq=0.5)
    assert abs(r_scaled - 0.000875) < 1e-12
    assert lots_scaled == 0.17


def test_kill_switches_daily_dd_and_consecutive_loss_cooldown():
    cfg = load_config(CONFIG_PATH)
    rm = RiskManager(cfg, initial_equity=100_000.0)
    t0 = pd.Timestamp("2026-12-15 08:30:00+00:00")

    # Simulate 3 consecutive small losses -> triggers 90-min cooldown
    for k in range(3):
        ts = t0 + pd.Timedelta(minutes=k * 10)
        rm.on_trade_opened(ts, 100_000.0)
        rm.on_trade_closed(ts + pd.Timedelta(minutes=5), -200.0, -200.0, 100_000.0 - (k + 1) * 200.0)

    dec_cool = rm.approve_entry(
        ts_utc=t0 + pd.Timedelta(minutes=40),
        equity=99_400.0,
        open_positions_count=0,
        sl_distance_usd=5.0,
        risk_mult_bias=1.0,
        risk_mult_liq=1.0,
        spread_bps=0.7,
        spread_median_60m=0.7,
        vol_ratio=1.0,
        is_news_blackout=False,
        is_rollover_blackout=False,
    )
    assert not dec_cool.approved and dec_cool.reason == "CONSECUTIVE_LOSS_COOLDOWN"

    # After 90m cooldown expires -> approved
    dec_ok = rm.approve_entry(
        ts_utc=t0 + pd.Timedelta(minutes=120),
        equity=99_400.0,
        open_positions_count=0,
        sl_distance_usd=5.0,
        risk_mult_bias=1.0,
        risk_mult_liq=1.0,
        spread_bps=0.7,
        spread_median_60m=0.7,
        vol_ratio=1.0,
        is_news_blackout=False,
        is_rollover_blackout=False,
    )
    assert dec_ok.approved

    # Hit 1.5% daily drawdown (-$1,500) -> force close & locked until next 00:00 UTC
    must_flat, reason = rm.check_force_close(
        ts_utc=t0 + pd.Timedelta(minutes=130),
        equity=99_400.0,
        unrealized_pnl=-950.0,  # -600 realized + -950 unrealized = -1550 <= -1500
        is_news_blackout=False,
        is_rollover_force_flat=False,
        has_open_position=True,
    )
    assert must_flat and reason == "DAILY_DD_KILLSWITCH"
    assert rm.daily_locked

    # Next UTC day 00:05 resets lock
    dec_next_day = rm.approve_entry(
        ts_utc=pd.Timestamp("2026-12-16 00:05:00+00:00"),
        equity=98_450.0,
        open_positions_count=0,
        sl_distance_usd=5.0,
        risk_mult_bias=1.0,
        risk_mult_liq=1.0,
        spread_bps=0.7,
        spread_median_60m=0.7,
        vol_ratio=1.0,
        is_news_blackout=False,
        is_rollover_blackout=False,
    )
    assert dec_next_day.approved


def _make_controlled_feature_df(rows: list[dict]) -> pd.DataFrame:
    idx = pd.date_range("2026-12-15 08:20:00", periods=len(rows), freq="1min", tz="UTC")
    defaults = {
        "open": 3600.0,
        "high": 3601.0,
        "low": 3599.0,
        "close": 3600.0,
        "tick_volume": 200.0,
        "atr_1m": 3.0,
        "atr_15m": 10.0,
        "vol_ratio": 1.0,
        "trend_bias": 1,
        "vwap_intraday": 3595.0,
        "vwap_std": 2.0,
        "vwap_bar_count": 100,
        "vwap_upper_20": 3599.0,
        "vwap_lower_20": 3591.0,
        "vwap_upper_22": 3599.4,
        "vwap_lower_22": 3590.6,
        "ofi_zscore": 0.0,
        "spread_usd": 0.20,
        "spread_bps": 0.55,
        "spread_median_60m": 0.55,
        "is_low_liquidity": False,
        "is_london_orb_window": True,
        "is_ny_orb_window": False,
        "is_mr_window": False,
        "is_news_blackout": False,
        "is_rollover_blackout": False,
        "is_rollover_force_flat": False,
        "or_high": 3602.0,
        "or_low": 3596.0,
        "or_valid": True,
        "or_session_id": "LONDON_2026-12-15",
        "prev_high_120": 3610.0,
        "prev_low_120": 3590.0,
        "dxy_zscore": np.nan,
        "us10y_zscore": np.nan,
    }
    records = [{**defaults, **r} for r in rows]
    return pd.DataFrame(records, index=idx)


def test_same_bar_sl_always_beats_tp_pessimistic():
    """When a single 1m bar touches BOTH SL and Partial TP, pessimistic engine MUST fill SL first."""
    cfg = copy.deepcopy(load_config(CONFIG_PATH))
    cfg["backtest"]["slippage_min_usd"] = 0.10
    cfg["backtest"]["slippage_max_usd"] = 0.10

    # Bar 0 triggers Engine A LONG breakout above 3602 + 0.15*3 = 3602.45 (close=3603, ofi_z=+2.0)
    # Entry Ask+slip = 3603 + 0.10 + 0.10 = 3603.20; SL dist = 1.6*3 = 4.80 -> SL=3598.40, PTP=3610.40
    # Bar 1 violently swings BOTH below SL (low=3590) AND above PTP (high=3620) -> MUST EXIT AT STOP_LOSS!
    df = _make_controlled_feature_df(
        [
            {"open": 3601.0, "high": 3603.5, "low": 3600.5, "close": 3603.0, "ofi_zscore": 2.0},
            {"open": 3603.0, "high": 3620.0, "low": 3590.0, "close": 3615.0, "ofi_zscore": 0.5},
            {"open": 3615.0, "high": 3616.0, "low": 3614.0, "close": 3615.0, "ofi_zscore": 0.0},
        ]
    )
    bt = MRDGSBacktester(cfg)
    res = bt.run(df, compute_walk_forward=False)
    assert len(res.trades_df) == 1
    tr = res.trades_df.iloc[0]
    assert tr["engine"] == "EngineA"
    assert tr["exit_reason"] == "STOP_LOSS"
    assert tr["net_pnl_usd"] < 0.0
    assert not bool(tr["partial_done"])


def test_partial_tp_be_move_and_exact_equity_conservation():
    """Verify 50% partial TP at 1.5R, BE+2bps SL move, proportional commission & exact equity tie-out."""
    cfg = copy.deepcopy(load_config(CONFIG_PATH))
    cfg["backtest"]["slippage_min_usd"] = 0.10
    cfg["backtest"]["slippage_max_usd"] = 0.10

    # Bar 0: Engine A LONG entry at ~3603.20, SL=3598.40, PTP=3610.40
    # Bar 1: Clean rally hits PTP (high=3612, low=3603) -> closes 50%, moves SL to BE+2bps (~3603.92)
    # Bar 2: Pulls back cleanly through BE+2bps (low=3602) -> remaining 50% exits at TRAILING_SL
    df = _make_controlled_feature_df(
        [
            {"open": 3601.0, "high": 3603.5, "low": 3600.5, "close": 3603.0, "ofi_zscore": 2.0},
            {"open": 3603.5, "high": 3612.0, "low": 3603.0, "close": 3611.0, "ofi_zscore": 1.0},
            {"open": 3610.0, "high": 3610.5, "low": 3602.0, "close": 3602.5, "ofi_zscore": -1.0},
            {"open": 3602.5, "high": 3603.0, "low": 3602.0, "close": 3602.5, "ofi_zscore": 0.0},
        ]
    )
    bt = MRDGSBacktester(cfg)
    res = bt.run(df, compute_walk_forward=False)
    assert len(res.trades_df) == 1
    tr = res.trades_df.iloc[0]
    assert bool(tr["partial_done"])
    assert tr["exit_reason"] == "TRAILING_SL"
    assert tr["net_pnl_usd"] > 0.0
    # Exact commission = $7.00 * initial_lots
    assert abs(tr["commission_usd"] - 7.0 * tr["initial_lots"]) < 1e-6
    # Exact equity conservation
    final_eq = float(res.equity_curve["equity"].iloc[-1])
    assert abs((final_eq - 100_000.0) - float(res.trades_df["net_pnl_usd"].sum())) < 1e-4
