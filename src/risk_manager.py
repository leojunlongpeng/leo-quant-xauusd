"""Independent Account-Level Risk Manager & 5 Unbypassable Hard Kill-Switches (MR-DGS v1.0).

All entry orders in both backtesting and live execution MUST be approved by RiskManager.
Enforces:
  1. Dynamic volatility-normalized position sizing (0.35% base risk * m_bias * m_liq)
  2. Spread bps firewall: Spread_bps <= min(1.2, 1.6 * MedianSpread_60m)
  3. Volatility ratio firewall: 0.35 <= vol_ratio <= 2.80
  4. Daily max drawdown hard lock (1.5% -> force flat & lock until 00:00 UTC)
  5. Consecutive loss cooldown (3 consecutive losses -> 90-minute lockout)
  6. Daily max trade cap (8 trades / UTC day)
  7. Macro news blackout force flat & entry block ([-15m, +5m])
  8. Pre-rollover mandatory flat (no new entry >= 21:30 UTC, force flat >= 21:45 UTC)
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any, Optional

import numpy as np
import pandas as pd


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
