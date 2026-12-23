"""Forensic Loss Postmortem & Trade Feature Database Builder (Module 2 — MR-DGS v2.0).

Monitors `MQL5/Files/trade_journal.csv` (exact 26-column live journal emitted by MRDGS_XAUUSD.mq5)
and optionally fuses historical real-data backtest trades (`reports/mrdgs_real_trades.csv`) for
cold-start ML training and diagnostic review.

Classifies every losing trade (`pnl_usd < 0`) into 6 exact forensic root-cause categories:
  - SPREAD_OR_SLIPPAGE_KILL  : Entry/exit spread or slippage consumed >= 25% of expected risk
  - NOISE_STOP_HUNT          : SL hit tightly and price moved >= 1.5R favorably shortly after
  - FALSE_BREAKOUT_REVERSAL  : Minimal favorable excursion (mfe_r < 0.25) before sharp reversal
  - PROFIT_GIVEBACK          : Reached meaningful profit (mfe_r >= 1.0) yet closed negative
  - COUNTER_TREND_FIGHT      : Fought H4 primary trend bias (direction * h4_trend_bias < 0)
  - REGIME_OR_TIME_DECAY     : Low-liquidity / off-session / time-stop decay

Outputs:
  - `reports/loss_postmortem.md` (Traditional Chinese human-readable forensic summary)
  - `data/trade_features_db.parquet` (Cleaned standardized feature DB for Module 3 ML)
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

MT5_JOURNAL_DEFAULT = (
    Path.home()
    / "Library/Application Support/net.metaquotes.wine.metatrader5/drive_c/Program Files/MetaTrader 5/MQL5/Files/trade_journal.csv"
)

JOURNAL_COLUMNS = [
    "trade_id",
    "open_time_utc",
    "close_time_utc",
    "symbol",
    "engine",
    "direction",
    "lots",
    "entry_price",
    "exit_price",
    "sl_price",
    "tp_price",
    "spread_entry_bps",
    "spread_exit_bps",
    "slippage_usd",
    "h4_trend_bias",
    "vwap_dist_atr",
    "ofi_zscore",
    "atr_1m",
    "vol_ratio",
    "session_name",
    "hold_minutes",
    "mfe_r",
    "mae_r",
    "exit_reason",
    "pnl_usd",
    "r_multiple",
    "exec_latency_ms",
    "tick_velocity_ratio",
    "hold_seconds",
]

CAUSE_LABELS_ZH = {
    "SPREAD_OR_SLIPPAGE_KILL": "點差/滑點吞噬利潤（成本 >= 25% 風險）",
    "NOISE_STOP_HUNT": "止損過緊被噪音掃損（止損後反走 >= 1.5R）",
    "FALSE_BREAKOUT_REVERSAL": "假突破/無動能強反轉（MFE < 0.25R）",
    "PROFIT_GIVEBACK": "浮盈大幅回吐轉虧（MFE >= 1.0R 未鎖利）",
    "COUNTER_TREND_FIGHT": "逆 H4 主趨勢硬扛",
    "REGIME_OR_TIME_DECAY": "震盪低流動性 / 時間止損衰減",
}


def classify_loss_cause(row: pd.Series) -> tuple[str, str]:
    """Forensic single-trade root-cause classification."""
    pnl = float(row.get("pnl_usd", 0.0))
    if pnl >= 0.0:
        return "WIN_OR_BE", "獲利或打平"

    entry_px = max(float(row.get("entry_price", 3600.0)), 1.0)
    sl_px = float(row.get("sl_price", 0.0))
    sl_dist = abs(entry_px - sl_px) if sl_px > 0.0 else max(float(row.get("atr_1m", 3.0)) * 1.6, 2.0)
    sp_in_usd = entry_px * float(row.get("spread_entry_bps", 0.0)) / 10000.0
    sp_out_usd = entry_px * float(row.get("spread_exit_bps", 0.0)) / 10000.0
    slip_usd = abs(float(row.get("slippage_usd", 0.0)))
    friction_ratio = (0.5 * (sp_in_usd + sp_out_usd) + slip_usd) / max(sl_dist, 0.5)

    mfe_r = float(row.get("mfe_r", 0.0))
    mae_r = float(row.get("mae_r", 0.0))
    post_fav_r = float(row.get("post_stop_fav_r", 0.0))
    direction = int(row.get("direction", 0))
    bias = int(row.get("h4_trend_bias", 0))
    exit_reason = str(row.get("exit_reason", "")).upper()
    vol_ratio = float(row.get("vol_ratio", 1.0))

    if friction_ratio >= 0.25:
        return "SPREAD_OR_SLIPPAGE_KILL", f"交易摩擦佔風險 {friction_ratio * 100:.1f}% (>=25%)"
    if mfe_r >= 1.0:
        return "PROFIT_GIVEBACK", f"曾浮盈 +{mfe_r:.2f}R 但最終轉虧 ({float(row.get('r_multiple', 0.0)):+.2f}R)"
    if ("STOP" in exit_reason or "SL" in exit_reason) and (post_fav_r >= 1.5):
        return "NOISE_STOP_HUNT", f"掃損後行情朝原方向走出 +{post_fav_r:.2f}R (MAE={mae_r:.2f}R)"
    if direction != 0 and bias != 0 and (direction * bias) < 0:
        return "COUNTER_TREND_FIGHT", f"逆 H4 主勢做單 (Dir={direction:+d}, Bias={bias:+d})"
    if mfe_r < 0.25:
        return "FALSE_BREAKOUT_REVERSAL", f"開倉幾乎無浮盈即反轉 (MFE={mfe_r:.2f}R)"
    if "TIME" in exit_reason or "SCRATCH" in exit_reason or vol_ratio < 0.55:
        return "REGIME_OR_TIME_DECAY", f"低動能/時間止損衰減 (VolRatio={vol_ratio:.2f}, Exit={exit_reason})"
    return "REGIME_OR_TIME_DECAY", f"常規波動停損 (MFE={mfe_r:.2f}R, MAE={mae_r:.2f}R)"


def _enrich_backtest_trades(
    trades_csv: Path,
    bars_csv: Optional[Path] = None,
    bar_minutes: int = 5,
    h1_csv: Optional[Path] = None,
) -> pd.DataFrame:
    """Convert backtest `mrdgs_real_trades.csv` into standardized 26-column trade feature DB."""
    if not trades_csv.exists():
        return pd.DataFrame(columns=JOURNAL_COLUMNS)

    tr = pd.read_csv(trades_csv)
    if len(tr) == 0:
        return pd.DataFrame(columns=JOURNAL_COLUMNS)

    tr["entry_time"] = pd.to_datetime(tr["entry_time"], utc=True)
    tr["exit_time"] = pd.to_datetime(tr["exit_time"], utc=True)

    # Optionally join causal entry features + real MFE/MAE/post-stop excursion from real bars
    feats_df = None
    bars_df = None
    if bars_csv is not None and bars_csv.exists():
        from run_real_backtest import _adapt_wall_clock_bars, _attach_causal_htf_warmup, _load_real_csv
        from src.data_loader import load_config
        from src.features import compute_features
        from src.news_guard import NewsGuard

        cfg = _adapt_wall_clock_bars(load_config(PROJECT_ROOT / "config/strategy_config.yaml"), bar_minutes)
        ng = NewsGuard.from_json(PROJECT_ROOT / "config/news_blackout.json")
        bars_df = _load_real_csv(bars_csv, 0.15)
        bars_df["spread"] = 0.15
        bars_df["bid"] = bars_df["close"] - 0.075
        bars_df["ask"] = bars_df["close"] + 0.075
        feats_df = compute_features(bars_df, cfg, news_guard=ng)
        if h1_csv is not None and h1_csv.exists():
            h1_df = _load_real_csv(h1_csv, 0.15)
            feats_df = _attach_causal_htf_warmup(feats_df, bars_df, h1_df, cfg)

    rows = []
    for _, r in tr.iterrows():
        et = r["entry_time"]
        xt = r["exit_time"]
        entry_px = float(r["entry_price"])
        exit_px = float(r["exit_price"])
        lots = float(r["initial_lots"])
        direction = int(r["direction"])
        net_pnl = float(r["net_pnl_usd"])
        r_mult = float(r["r_multiple"])
        est_sl_dist = abs(net_pnl / max(abs(r_mult) * lots * 100.0, 1e-6)) if abs(r_mult) > 0.05 else max(entry_px * 0.0015, 3.0)
        sl_px = entry_px - direction * est_sl_dist

        # Defaults if bars unavailable
        ofi_z = 0.0
        atr_1m = max(est_sl_dist / 1.6, 1.5)
        vol_ratio = 1.0
        vwap_dist_atr = 0.0
        mfe_r = max(r_mult, 0.0)
        mae_r = min(r_mult, 0.0)
        post_stop_fav_r = 0.0
        sess_name = "LONDON_ORB" if "LONDON" in str(r["session_id"]) else (
            "NY_ORB" if "NY_COMEX" in str(r["session_id"]) else "MR_WINDOW"
        )
        bias = int(r.get("trend_bias_at_entry", 0))

        if feats_df is not None and et in feats_df.index:
            fr = feats_df.loc[et]
            ofi_z = float(fr["ofi_zscore"]) if np.isfinite(fr["ofi_zscore"]) else 0.0
            atr_1m = float(fr["atr_1m"]) if np.isfinite(fr["atr_1m"]) and fr["atr_1m"] > 0 else atr_1m
            vol_ratio = float(fr["vol_ratio"]) if np.isfinite(fr["vol_ratio"]) else 1.0
            if np.isfinite(fr["vwap_intraday"]) and atr_1m > 0:
                vwap_dist_atr = float((entry_px - fr["vwap_intraday"]) / atr_1m)
            bias = int(fr["trend_bias"])

            # Compute exact intra-trade MFE / MAE from real bar path
            seg = bars_df.loc[(bars_df.index >= et) & (bars_df.index <= xt)]
            if len(seg) > 0 and est_sl_dist > 0:
                if direction == 1:
                    mfe_r = max(0.0, float((seg["high"].max() - entry_px) / est_sl_dist))
                    mae_r = min(0.0, float((seg["low"].min() - entry_px) / est_sl_dist))
                else:
                    mfe_r = max(0.0, float((entry_px - seg["low"].min()) / est_sl_dist))
                    mae_r = min(0.0, float((entry_px - seg["high"].max()) / est_sl_dist))
            # Check post-stop 60m favorable run (for NOISE_STOP_HUNT forensics)
            if net_pnl < 0 and "STOP" in str(r["exit_reason"]).upper():
                post_seg = bars_df.loc[(bars_df.index > xt) & (bars_df.index <= xt + pd.Timedelta(minutes=60))]
                if len(post_seg) > 0 and est_sl_dist > 0:
                    if direction == 1:
                        post_stop_fav_r = max(0.0, float((post_seg["high"].max() - exit_px) / est_sl_dist))
                    else:
                        post_stop_fav_r = max(0.0, float((exit_px - post_seg["low"].min()) / est_sl_dist))

        sp_bps = (float(r.get("est_spread_cost_usd", 0.0)) / max(lots * 100.0 * entry_px, 1.0)) * 10000.0
        slip_oz = float(r.get("slippage_cost_usd", 0.0)) / max(lots * 100.0, 1.0)
        rows.append(
            {
                "trade_id": f"BT_{int(r['trade_id'])}",
                "open_time_utc": et.isoformat(),
                "close_time_utc": xt.isoformat(),
                "symbol": "GC=F",
                "engine": str(r["engine"]),
                "direction": direction,
                "lots": round(lots, 2),
                "entry_price": round(entry_px, 2),
                "exit_price": round(exit_px, 2),
                "sl_price": round(sl_px, 2),
                "tp_price": 0.0,
                "spread_entry_bps": round(sp_bps, 3),
                "spread_exit_bps": round(sp_bps, 3),
                "slippage_usd": round(slip_oz, 4),
                "h4_trend_bias": bias,
                "vwap_dist_atr": round(vwap_dist_atr, 3),
                "ofi_zscore": round(ofi_z, 3),
                "atr_1m": round(atr_1m, 3),
                "vol_ratio": round(vol_ratio, 3),
                "session_name": sess_name,
                "hold_minutes": round(float(r["holding_minutes"]), 2),
                "mfe_r": round(mfe_r, 3),
                "mae_r": round(mae_r, 3),
                "post_stop_fav_r": round(post_stop_fav_r, 3),
                "exit_reason": str(r["exit_reason"]),
                "pnl_usd": round(net_pnl, 2),
                "r_multiple": round(r_mult, 3),
                "exec_latency_ms": 0.0,
                "tick_velocity_ratio": 0.0,
                "hold_seconds": round(float(r["holding_minutes"]) * 60.0, 1),
                "source": "REAL_BACKTEST_COLDSTART",
                "sample_weight": 1.0,
            }
        )
    return pd.DataFrame(rows)


def load_trade_journal_live(journal_path: Path) -> pd.DataFrame:
    if not journal_path.exists() or journal_path.stat().st_size == 0:
        return pd.DataFrame(columns=JOURNAL_COLUMNS + ["post_stop_fav_r", "source", "sample_weight"])
    try:
        df = pd.read_csv(journal_path)
    except Exception:
        return pd.DataFrame(columns=JOURNAL_COLUMNS + ["post_stop_fav_r", "source", "sample_weight"])
    if len(df) == 0:
        return pd.DataFrame(columns=JOURNAL_COLUMNS + ["post_stop_fav_r", "source", "sample_weight"])
    df["post_stop_fav_r"] = 0.0
    df["source"] = "LIVE_DEMO_JOURNAL"
    df["sample_weight"] = 3.0  # Weight real Demo broker executions 3x vs cold-start backtest
    for col in ["direction", "h4_trend_bias"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0).astype(int)
    for col in [
        "lots", "entry_price", "exit_price", "sl_price", "tp_price",
        "spread_entry_bps", "spread_exit_bps", "slippage_usd",
        "vwap_dist_atr", "ofi_zscore", "atr_1m", "vol_ratio",
        "hold_minutes", "mfe_r", "mae_r", "pnl_usd", "r_multiple",
        "exec_latency_ms", "tick_velocity_ratio", "hold_seconds",
    ]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0.0)
        elif col == "hold_seconds":
            df[col] = pd.to_numeric(df.get("hold_minutes", 0.0), errors="coerce").fillna(0.0) * 60.0
        else:
            df[col] = 0.0
    return df


def run_postmortem(
    journal_path: Path = MT5_JOURNAL_DEFAULT,
    backtest_csv: Optional[Path] = None,
    bars_csv: Optional[Path] = None,
    h1_csv: Optional[Path] = None,
    bar_minutes: int = 5,
    output_md: Optional[Path] = None,
    output_parquet: Optional[Path] = None,
) -> dict[str, Any]:
    live_df = load_trade_journal_live(journal_path)
    bt_df = (
        _enrich_backtest_trades(backtest_csv, bars_csv=bars_csv, bar_minutes=bar_minutes, h1_csv=h1_csv)
        if backtest_csv is not None and backtest_csv.exists()
        else pd.DataFrame()
    )

    parts = [d for d in (bt_df, live_df) if len(d) > 0]
    if not parts:
        db = pd.DataFrame(columns=JOURNAL_COLUMNS + ["post_stop_fav_r", "source", "sample_weight", "loss_cause", "loss_detail", "is_win"])
    else:
        db = pd.concat(parts, ignore_index=True)
        db["open_ts"] = pd.to_datetime(db["open_time_utc"], utc=True, errors="coerce")
        db["close_ts"] = pd.to_datetime(db["close_time_utc"], utc=True, errors="coerce")
        db = db.sort_values("close_ts").reset_index(drop=True)
        causes = db.apply(classify_loss_cause, axis=1)
        db["loss_cause"] = [c[0] for c in causes]
        db["loss_detail"] = [c[1] for c in causes]
        db["is_win"] = (db["pnl_usd"] > 0.0).astype(int)
        db["entry_hour_utc"] = db["open_ts"].dt.hour.fillna(0).astype(int)
        db["counter_trend_flag"] = ((db["direction"] * db["h4_trend_bias"]) < 0).astype(int)

    out_pq = output_parquet or (PROJECT_ROOT / "data/trade_features_db.parquet")
    out_pq.parent.mkdir(parents=True, exist_ok=True)
    db.to_parquet(out_pq, index=False)

    losses = db[db["pnl_usd"] < 0.0].copy() if len(db) > 0 else pd.DataFrame()
    recent_20_losses = losses.tail(20) if len(losses) > 0 else pd.DataFrame()

    cause_counts = (
        recent_20_losses["loss_cause"].value_counts().to_dict()
        if len(recent_20_losses) > 0
        else {}
    )
    all_cause_counts = losses["loss_cause"].value_counts().to_dict() if len(losses) > 0 else {}

    worst_sessions = (
        db.groupby("session_name")["pnl_usd"].agg(["count", "sum", "mean"]).sort_values("sum").round(2).to_dict("index")
        if len(db) > 0
        else {}
    )
    worst_engines = (
        db.groupby("engine")["pnl_usd"].agg(["count", "sum", "mean"]).sort_values("sum").round(2).to_dict("index")
        if len(db) > 0
        else {}
    )

    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    top_cause_rows = "\n".join(
        f"| `{k}` | {CAUSE_LABELS_ZH.get(k, k)} | {v} | {all_cause_counts.get(k, 0)} |"
        for k, v in sorted(cause_counts.items(), key=lambda x: x[1], reverse=True)
    ) or "| — | 暫無虧損單 | 0 | 0 |"

    sess_rows = "\n".join(
        f"| `{k}` | {int(v['count'])} | `${v['sum']:+.2f}` | `${v['mean']:+.2f}` |"
        for k, v in worst_sessions.items()
    ) or "| — | 0 | $0.00 | $0.00 |"

    eng_rows = "\n".join(
        f"| `{k}` | {int(v['count'])} | `${v['sum']:+.2f}` | `${v['mean']:+.2f}` |"
        for k, v in worst_engines.items()
    ) or "| — | 0 | $0.00 | $0.00 |"

    diag_lines = []
    for _, r in recent_20_losses.tail(10).iterrows():
        diag_lines.append(
            f"- **`{r['trade_id']}`** ({r['source']} | `{r['engine']}` | `{r['session_name']}` | Dir `{int(r['direction']):+d}`): "
            f"**`${float(r['pnl_usd']):+.2f}` ({float(r['r_multiple']):+.2f}R)** → `{r['loss_cause']}`：{r['loss_detail']}"
        )
    diag_md = "\n".join(diag_lines) or "- 目前無虧損成交記錄。"

    md = f"""# MR-DGS v2.0 虧損單「法醫級」自動歸因診斷報告

- **生成時間**：`{now_str}`
- **樣本總覽**：共 `{len(db)}` 筆（其中 Live Demo 真實成交 **`{len(live_df)}`** 筆、真實回測冷啟動 **`{len(bt_df)}`** 筆）
- **虧損總筆數**：`{len(losses)}` 筆｜**整體勝率**：`{(db['is_win'].mean() * 100.0 if len(db) else 0.0):.1f}%`
- **特徵資料庫**：`data/trade_features_db.parquet`（已供 Module 3 ML Meta-Labeling 使用）

## 一、 近 20 筆虧損主因排行榜

| 歸因分類 | 中文說明 | 近 20 筆虧損 | 全樣本虧損 |
| :--- | :--- | :---: | :---: |
{top_cause_rows}

## 二、 最容易虧錢的時段與子引擎統計

### 按交易時段（Session）
| 時段 | 總筆數 | 淨盈虧 (USD) | 平均單筆 (USD) |
| :--- | :---: | :---: | :---: |
{sess_rows}

### 按子引擎（Engine）
| 引擎 | 總筆數 | 淨盈虧 (USD) | 平均單筆 (USD) |
| :--- | :---: | :---: | :---: |
{eng_rows}

## 三、 最新 10 筆虧損單逐筆法醫診斷

{diag_md}
"""
    out_m = output_md or (PROJECT_ROOT / "reports/loss_postmortem.md")
    out_m.parent.mkdir(parents=True, exist_ok=True)
    out_m.write_text(md, encoding="utf-8")

    summary = {
        "total_trades": int(len(db)),
        "live_trades": int(len(live_df)),
        "backtest_trades": int(len(bt_df)),
        "loss_trades": int(len(losses)),
        "recent_20_cause_counts": cause_counts,
        "all_cause_counts": all_cause_counts,
        "worst_sessions": worst_sessions,
        "worst_engines": worst_engines,
        "report_md": str(out_m),
        "features_parquet": str(out_pq),
    }
    print(f"[Postmortem] Analyzed {len(db)} trades (live={len(live_df)}, bt={len(bt_df)}, losses={len(losses)}) -> {out_m}")
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description="MR-DGS v2.0 Forensic Loss Postmortem Engine")
    parser.add_argument("--journal", type=str, default=str(MT5_JOURNAL_DEFAULT))
    parser.add_argument("--backtest-csv", type=str, default=str(PROJECT_ROOT / "reports/mrdgs_real_trades.csv"))
    parser.add_argument("--bars-csv", type=str, default=str(PROJECT_ROOT / "data/gcf_real_5m.csv"))
    parser.add_argument("--h1-csv", type=str, default=str(PROJECT_ROOT / "data/gcf_real_1h.csv"))
    parser.add_argument("--bar-minutes", type=int, default=5)
    args = parser.parse_args()

    run_postmortem(
        journal_path=Path(args.journal),
        backtest_csv=Path(args.backtest_csv) if args.backtest_csv else None,
        bars_csv=Path(args.bars_csv) if args.bars_csv else None,
        h1_csv=Path(args.h1_csv) if args.h1_csv else None,
        bar_minutes=args.bar_minutes,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
