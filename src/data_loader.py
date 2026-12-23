"""XAUUSD 1-Minute & Tick Data Ingestion, Cleaning, MT5 Interface, and High-Fidelity Synthetic Generator.

Complies strictly with Zero Look-ahead Bias and UTC timestamp standardization.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Optional
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import yaml

from .news_guard import NewsGuard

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


def load_config(config_path: str | Path) -> dict[str, Any]:
    """Load YAML strategy configuration."""
    with Path(config_path).open("r", encoding="utf-8") as fh:
        return yaml.safe_load(fh)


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
    if news_json_path is not None and Path(news_json_path).exists():
        ng = NewsGuard.from_json(news_json_path, before_minutes=1, after_minutes=4)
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
