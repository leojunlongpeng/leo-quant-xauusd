#!/usr/bin/env python3
"""Run MR-DGS v1.0 Backtest on Real COMEX Gold Futures (GC=F) Market Data.

Uses the exact unmodified MRDGSStrategy, RiskManager, NewsGuard, and MRDGSBacktester
classes from `src/`. Higher-timeframe indicators (H4 EMA50, 15m ATR/vol_ratio, 5D VWAP)
are warmed up strictly causally from real longer-history GC=F 1h/5m bars (`.shift(1)`).
"""

from __future__ import annotations

import copy
import json
import sys
import webbrowser
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.backtester import MRDGSBacktester, generate_tearsheet_html
from src.data_loader import clean_ohlcv_1m, load_config
from src.features import _compute_wilder_atr, compute_features
from src.news_guard import NewsGuard


def _load_real_csv(path: Path, default_spread_usd: float = 0.25) -> pd.DataFrame:
    df = pd.read_csv(path).rename(columns={"timestamp_utc": "timestamp"})
    if "tick_volume" in df.columns:
        df["tick_volume"] = pd.to_numeric(df["tick_volume"], errors="coerce").fillna(0.0).clip(lower=1.0)
    return clean_ohlcv_1m(df, default_spread_usd=default_spread_usd)


def _attach_causal_htf_warmup(
    feats_df: pd.DataFrame,
    df_5m_hist: pd.DataFrame,
    df_1h_hist: pd.DataFrame,
    cfg: dict[str, Any],
) -> pd.DataFrame:
    """Backfill H4 EMA50, 15m ATR/vol_ratio, and 5D VWAP strictly from completed prior HTF bars."""
    out = feats_df.copy()
    macro_cfg = cfg["macro_gate"]
    eps = float(cfg["ofi"].get("epsilon", 1e-9))

    # 1. H4 EMA50 from 2.4-year real GC=F 1h data (strictly completed prior H4 bar via shift(1))
    h4 = (
        df_1h_hist[["open", "high", "low", "close"]]
        .resample("4h", label="left", closed="left")
        .agg({"open": "first", "high": "max", "low": "min", "close": "last"})
        .dropna(subset=["close"])
    )
    h4_ema_p = int(macro_cfg["h4_ema_period"])
    h4_ema_completed = h4["close"].ewm(span=h4_ema_p, adjust=False, min_periods=h4_ema_p).mean().shift(1)
    out["h4_ema50"] = h4_ema_completed.reindex(out.index.floor("4h")).to_numpy(dtype=float)

    # 2. 15m ATR14 & vol_ratio from real 10-week GC=F 5m data (strictly completed prior 15m bar)
    m15 = (
        df_5m_hist[["open", "high", "low", "close"]]
        .resample("15min", label="left", closed="left")
        .agg({"open": "first", "high": "max", "low": "min", "close": "last"})
        .dropna(subset=["close"])
    )
    atr15_p = int(macro_cfg["atr_15m_period"])
    atr15_sma_p = int(macro_cfg["atr_15m_sma_period"])
    atr15 = _compute_wilder_atr(m15["high"], m15["low"], m15["close"], atr15_p)
    atr15_sma = atr15.rolling(atr15_sma_p, min_periods=atr15_sma_p).mean()
    vr15 = atr15 / np.maximum(atr15_sma, eps)
    m15_buckets = out.index.floor("15min")
    out["atr_15m"] = atr15.shift(1).reindex(m15_buckets).to_numpy(dtype=float)
    out["vol_ratio"] = vr15.shift(1).reindex(m15_buckets).to_numpy(dtype=float)

    # 3. 5-Trading-Day Rolling VWAP from real 10-week GC=F 5m data (completed prior 5m bar)
    tp5 = (df_5m_hist["high"] + df_5m_hist["low"] + df_5m_hist["close"]) / 3.0
    v5 = np.maximum(df_5m_hist["tick_volume"].to_numpy(dtype=float), 1.0)
    v5_s = pd.Series(v5, index=df_5m_hist.index)
    tp0 = float(tp5.iloc[0])
    dx5 = tp5 - tp0
    win_5d = int(round(6900 / 5))  # 1,380 5m bars ~= 5 trading days
    min_5d = int(round(1380 / 5))  # 276 5m bars ~= 1 trading day
    roll_v = v5_s.rolling(win_5d, min_periods=min_5d).sum()
    roll_dxv = (dx5 * v5_s).rolling(win_5d, min_periods=min_5d).sum()
    vwap_5d_completed = (tp0 + roll_dxv / roll_v).shift(1)
    vwap_5d_mapped = vwap_5d_completed.reindex(out.index.floor("5min"), method="ffill").to_numpy(dtype=float)
    out["vwap_5d"] = vwap_5d_mapped

    # Recompute strictly causal macro trend bias B_t in {-1, 0, +1}
    close_a = out["close"].to_numpy(dtype=float)
    h4_a = out["h4_ema50"].to_numpy(dtype=float)
    v5d_a = out["vwap_5d"].to_numpy(dtype=float)
    valid = np.isfinite(h4_a) & np.isfinite(v5d_a)
    bias = np.zeros(len(out), dtype=np.int8)
    bias[valid & (close_a < h4_a) & (close_a < v5d_a)] = -1
    bias[valid & (close_a > h4_a) & (close_a > v5d_a)] = 1
    out["trend_bias"] = bias

    # Note: recompute `or_valid` with the warmed-up atr_15m!
    ea_cfg = cfg["engine_a"]
    w_min = float(ea_cfg["or_width_min_atr15m"])
    w_max = float(ea_cfg["or_width_max_atr15m"])
    or_w = out["or_width"].to_numpy(dtype=float)
    a15 = out["atr_15m"].to_numpy(dtype=float)
    out["or_valid"] = np.isfinite(or_w) & np.isfinite(a15) & (a15 > 0.0) & (or_w >= w_min * a15) & (or_w <= w_max * a15)
    return out


def _adapt_wall_clock_bars(cfg: dict[str, Any], bar_minutes: int) -> dict[str, Any]:
    """Scale bar-count windows to preserve identical real wall-clock lookbacks (NO strategy tuning!)."""
    c = copy.deepcopy(cfg)
    if bar_minutes == 1:
        return c
    c["ofi"]["cofi_window_bars"] = max(1, int(round(3 / bar_minutes)))
    c["ofi"]["zscore_window_bars"] = max(10, int(round(60 / bar_minutes)))
    c["macro_gate"]["spread_median_window_bars"] = max(10, int(round(60 / bar_minutes)))
    c["engine_b"]["high_low_lookback_bars"] = max(10, int(round(120 / bar_minutes)))
    c["engine_b"]["reclaim_max_bars"] = max(1, int(round(3 / bar_minutes)))
    c["engine_b"]["vwap_min_intraday_bars"] = max(3, int(round(30 / bar_minutes)))
    c["engine_b"]["cooldown_after_sweep_bars"] = max(1, int(round(5 / bar_minutes)))
    return c


def _run_suite(
    label: str,
    df_bars: pd.DataFrame,
    bar_minutes: int,
    df_5m_hist: pd.DataFrame,
    df_1h_hist: pd.DataFrame,
    base_cfg: dict[str, Any],
    ng: NewsGuard,
    spread_usd: float,
    initial_equity: float,
    save_tearsheet: bool = False,
) -> dict[str, Any]:
    cfg = _adapt_wall_clock_bars(base_cfg, bar_minutes)
    cfg["backtest"]["default_spread_usd"] = float(spread_usd)
    cfg["risk"]["initial_equity"] = float(initial_equity)

    df_run = df_bars.copy()
    df_run["spread"] = float(spread_usd)
    df_run["bid"] = df_run["close"] - 0.5 * spread_usd
    df_run["ask"] = df_run["close"] + 0.5 * spread_usd

    feats = compute_features(df_run, cfg, news_guard=ng)
    feats = _attach_causal_htf_warmup(feats, df_5m_hist, df_1h_hist, cfg)

    res = MRDGSBacktester(cfg).run(feats, initial_equity=initial_equity)
    if save_tearsheet:
        out_html = PROJECT_ROOT / "reports" / "mrdgs_real_tearsheet.html"
        generate_tearsheet_html(res, out_html, data_source_label=label)
        res.trades_df.to_csv(PROJECT_ROOT / "reports" / "mrdgs_real_trades.csv", index=False)

    return {
        "label": label,
        "bar_minutes": bar_minutes,
        "bars": len(df_bars),
        "start_utc": str(df_bars.index[0]),
        "end_utc": str(df_bars.index[-1]),
        "spread_usd": spread_usd,
        "initial_equity": initial_equity,
        "metrics_full": res.metrics_full,
        "metrics_is": res.metrics_is,
        "metrics_oos": res.metrics_oos,
        "engine_attribution": res.engine_attribution.to_dict(orient="records"),
        "risk_stats": res.risk_stats,
        "exit_reasons": (
            res.trades_df.groupby("exit_reason")["net_pnl_usd"].agg(["count", "sum"]).round(2).to_dict("index")
            if len(res.trades_df) > 0
            else {}
        ),
        "direction_split": (
            res.trades_df.groupby("direction")["net_pnl_usd"].agg(["count", "sum"]).round(2).to_dict("index")
            if len(res.trades_df) > 0
            else {}
        ),
        "or_valid_pct": round(float(feats["or_valid"].mean() * 100.0), 2),
        "bias_dist": {int(k): int(v) for k, v in feats["trend_bias"].value_counts().items()},
        "vol_ratio_ok_pct": round(
            float(((feats["vol_ratio"] >= cfg["macro_gate"]["vol_ratio_min"]) & (feats["vol_ratio"] <= cfg["macro_gate"]["vol_ratio_max"])).mean() * 100.0),
            2,
        ),
        "atr_1m_median": round(float(feats["atr_1m"].median()), 3) if feats["atr_1m"].notna().any() else None,
        "atr_15m_median": round(float(feats["atr_15m"].median()), 3) if feats["atr_15m"].notna().any() else None,
        "trades_df_sample": res.trades_df.head(5).to_dict(orient="records") if len(res.trades_df) > 0 else [],
    }


def main() -> int:
    base_cfg = load_config(PROJECT_ROOT / "config" / "strategy_config.yaml")
    ng = NewsGuard.from_json(
        PROJECT_ROOT / "config" / "news_blackout.json",
        before_minutes=int(base_cfg["risk"]["news_before_minutes"]),
        after_minutes=int(base_cfg["risk"]["news_after_minutes"]),
    )

    data_dir = PROJECT_ROOT / "data"
    df_1m = _load_real_csv(data_dir / "gcf_real_1m.csv", 0.25)
    df_2m = _load_real_csv(data_dir / "gcf_real_2m.csv", 0.25)
    df_5m = _load_real_csv(data_dir / "gcf_real_5m.csv", 0.25)
    df_1h = _load_real_csv(data_dir / "gcf_real_1h.csv", 0.25)

    # Note: Yahoo GC=F 1m/2m/5m has real prices; use exact 2026-10-14 -> 2026-12-23
    runs = [
        ("REAL GC=F 1m (Dec 16-23, $0.15 Raw Spread, $100k)", df_1m, 1, 0.15, 100_000.0, False),
        ("REAL GC=F 1m (Dec 16-23, $0.25 Base Spread, $100k)", df_1m, 1, 0.25, 100_000.0, False),
        ("REAL GC=F 2m (Nov 17-Dec 23, $0.15 Raw Spread, $100k)", df_2m, 2, 0.15, 100_000.0, True),
        ("REAL GC=F 2m (Nov 17-Dec 23, $0.25 Base Spread, $100k)", df_2m, 2, 0.25, 100_000.0, False),
        ("REAL GC=F 2m (Nov 17-Dec 23, $0.50 Std Spread, $100k)", df_2m, 2, 0.50, 100_000.0, False),
        ("REAL GC=F 5m (Oct 14-Dec 23, $0.15 Raw Spread, $100k)", df_5m, 5, 0.15, 100_000.0, False),
        ("REAL GC=F 5m (Oct 14-Dec 23, $0.25 Base Spread, $100k)", df_5m, 5, 0.25, 100_000.0, False),
        ("REAL GC=F 2m (Nov 17-Dec 23, $0.15 Raw Spread, $3k Demo)", df_2m, 2, 0.15, 3_000.0, False),
    ]

    results = []
    for label, df_b, bm, sp, eq, save_html in runs:
        out = _run_suite(label, df_b, bm, df_5m, df_1h, base_cfg, ng, sp, eq, save_tearsheet=save_html)
        results.append(out)
        mf = out["metrics_full"]
        mo = out["metrics_oos"]
        print(f"\n=== {label} ===")
        print(
            f"  Full ({out['bars']:,} bars): Ret={mf['total_return_pct']:+.2f}% (${mf['net_pnl_usd']:+,.2f}) | "
            f"Sharpe={mf['sharpe']:.2f} | PF={mf['profit_factor']:.2f} | MaxDD=-{mf['max_drawdown_pct']:.2f}% | "
            f"Trades={mf['total_trades']} | Win={mf['win_rate_pct']:.1f}% | AvgR={mf['avg_r_multiple']:+.2f}R | "
            f"AvgHold={mf['avg_holding_minutes']:.1f}m | Friction=${mf['total_friction_cost_usd']:,.0f}"
        )
        print(
            f"  OOS (last 30%)       : Ret={mo['total_return_pct']:+.2f}% | Sharpe={mo['sharpe']:.2f} | "
            f"PF={mo['profit_factor']:.2f} | MaxDD=-{mo['max_drawdown_pct']:.2f}% | Trades={mo['total_trades']} | Win={mo['win_rate_pct']:.1f}%"
        )
        for ea in out["engine_attribution"]:
            if ea["engine"] != "ALL":
                print(
                    f"    {ea['engine']}: {ea['trades']} trades | Win={ea['win_rate_pct']:.1f}% | PF={ea['profit_factor']:.2f} | "
                    f"Net=${ea['net_pnl_usd']:+,.2f} | AvgR={ea['avg_r']:+.2f}R"
                )
        if out["exit_reasons"]:
            print("    Exits:", out["exit_reasons"])
        if out["risk_stats"].get("reject_invalid_sl_or_lot", 0) or out["risk_stats"].get("reject_spread_gate", 0):
            print(
                f"    Risk blocks: spread={out['risk_stats']['reject_spread_gate']}, "
                f"lot<min={out['risk_stats']['reject_invalid_sl_or_lot']}, "
                f"cooldown={out['risk_stats']['reject_cooldown']}, "
                f"dd_lock={out['risk_stats']['reject_daily_dd_lock']}, "
                f"news_flat={out['risk_stats']['force_close_news']}"
            )

    summary_out = PROJECT_ROOT / "reports" / "mrdgs_real_summary.json"
    summary_out.write_text(json.dumps(results, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    print(f"\nSaved real-data summary JSON: {summary_out}")
    print(f"Saved interactive real-data tearsheet: {PROJECT_ROOT / 'reports' / 'mrdgs_real_tearsheet.html'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
