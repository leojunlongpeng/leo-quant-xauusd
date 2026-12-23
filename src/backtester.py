"""Event-Driven Pessimistic Backtester, Walk-Forward Evaluator & Plotly HTML Tearsheet Generator.

Strictly enforces:
- Bid/Ask pessimistic fills (Long opens Ask / closes Bid; Short opens Bid / closes Ask)
- Explicit dynamic spread, $7/lot round-trip commission (split accurately on partial exits),
  and seeded random adverse slippage ($0.10-$0.25/oz)
- Same-bar worst-case SL-before-TP resolution
- Gap-through stop-loss fills
- Post-bar Chandelier trailing updates (takes effect on bar t+1, zero intrabar look-ahead)
- Exact cash/equity conservation: final_equity == initial_equity + sum(net_pnl)
"""

from __future__ import annotations

import copy
import math
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

import numpy as np
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots

from .risk_manager import RiskManager
from .strategy_mrdgs import MRDGSStrategy, TradeSignal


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

    # Peak/trough-preserving adaptive downsampling (<= 2,000 pts) + WebGL Scattergl to prevent browser crashes
    eq_df = result.equity_curve
    if len(eq_df) > 2000:
        bucket_n = max(2, int(math.ceil(len(eq_df) / 1000.0)))
        grp = np.arange(len(eq_df)) // bucket_n
        idx_hi = eq_df["equity"].groupby(grp).idxmax().to_numpy()
        idx_lo = eq_df["equity"].groupby(grp).idxmin().to_numpy()
        keep_idx = pd.DatetimeIndex(np.unique(np.concatenate([idx_hi, idx_lo, np.array([eq_df.index[0], eq_df.index[-1]])]))).sort_values()
        eq_plot = eq_df.loc[keep_idx]
    else:
        eq_plot = eq_df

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
        go.Scattergl(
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
        go.Scattergl(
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
