"""MR-DGS v1.0 Dual-Engine Core Strategy (Engine A: Session ORB-Momentum, Engine B: Liquidity Sweep Reversion).

Designed as a strictly causal, bar-by-bar state machine shared identically between
the event-driven backtester and the live MT5 execution daemon (zero train-serve skew).
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Any, Optional

import numpy as np
import pandas as pd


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
