"""Microstructure & Multi-Timeframe Causal Feature Engineering for MR-DGS v1.0.

ZERO LOOK-AHEAD GUARANTEE:
- Higher timeframes (H4 EMA50, 15m ATR14, 15m vol_ratio, 15m DXY/US10Y Z-Score) are
  computed strictly on COMPLETED higher-timeframe bars via `.shift(1)` before mapping
  onto 1m bars.
- Opening Range [L_OR, H_OR] is accumulated strictly forward during the 15-minute
  collection window and only published once the trade window opens.
- Same-minute-of-day liquidity baseline shifts by 1 day within each minute-of-day bucket.
- All timestamps are UTC internally; London and NY session clocks use Python `zoneinfo`
  for automatic GMT/BST and EST/EDT DST transitions.
"""

from __future__ import annotations

from typing import Any, Optional
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

from .news_guard import NewsGuard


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
