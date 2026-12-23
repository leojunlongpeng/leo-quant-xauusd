#!/usr/bin/env python3
"""Run MR-DGS v1.0 Event-Driven Backtest, Walk-Forward Evaluation & Plotly Tearsheet.

Automatically loads real XAUUSD 1m data from `data/` if supplied via `--data`,
otherwise generates a high-fidelity late-2026 synthetic XAUUSD dataset for full-pipeline verification.
"""

from __future__ import annotations

import argparse
import json
import sys
import webbrowser
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.backtester import MRDGSBacktester, generate_tearsheet_html
from src.data_loader import generate_synthetic_xauusd, load_config, load_xauusd_data
from src.features import compute_features
from src.news_guard import NewsGuard


def main() -> int:
    parser = argparse.ArgumentParser(description="MR-DGS v1.0 XAUUSD Event-Driven Backtest Runner")
    parser.add_argument("--config", type=str, default=str(PROJECT_ROOT / "config" / "strategy_config.yaml"))
    parser.add_argument("--news", type=str, default=str(PROJECT_ROOT / "config" / "news_blackout.json"))
    parser.add_argument("--data", type=str, default=None, help="Path to real XAUUSD 1m CSV/Parquet in data/")
    parser.add_argument("--start", type=str, default="2026-07-01 00:00:00", help="Synthetic start UTC")
    parser.add_argument("--end", type=str, default="2026-12-23 21:00:00", help="Synthetic end UTC")
    parser.add_argument("--open-browser", action="store_true", help="Open HTML tearsheet in default browser")
    args = parser.parse_args()

    cfg = load_config(args.config)
    news_guard = NewsGuard.from_json(
        args.news,
        before_minutes=int(cfg["risk"]["news_before_minutes"]),
        after_minutes=int(cfg["risk"]["news_after_minutes"]),
    )

    if args.data is not None:
        df_1m = load_xauusd_data(args.data, default_spread_usd=float(cfg["backtest"]["default_spread_usd"]))
        data_label = f"REAL_DATA ({Path(args.data).name})"
    else:
        synth_cache = PROJECT_ROOT / "data" / "xauusd_m1_synthetic_2026.parquet"
        df_1m = generate_synthetic_xauusd(
            start_utc=args.start,
            end_utc=args.end,
            seed=int(cfg["backtest"]["random_seed"]),
            news_json_path=args.news,
            base_spread_usd=float(cfg["backtest"]["default_spread_usd"]),
            save_path=synth_cache,
        )
        data_label = "SYNTHETIC_XAUUSD_CALIBRATED_2026"

    print(f"[1/3] Loaded {len(df_1m):,} 1m bars ({df_1m.index[0]} -> {df_1m.index[-1]}) | Source: {data_label}")
    feats = compute_features(df_1m, cfg, news_guard=news_guard)
    print(f"[2/3] Computed causal features | OFI mode: {feats.attrs.get('ofi_mode', 'UNKNOWN')}")

    bt = MRDGSBacktester(cfg)
    result = bt.run(feats)

    # Save artifacts
    reports_dir = PROJECT_ROOT / "reports"
    reports_dir.mkdir(parents=True, exist_ok=True)
    trades_path = reports_dir / "mrdgs_trades.csv"
    summary_path = reports_dir / "mrdgs_summary.json"
    html_path = reports_dir / "mrdgs_tearsheet.html"

    result.trades_df.to_csv(trades_path, index=False)
    summary_payload = {
        "data_source": data_label,
        "bars": len(df_1m),
        "split_timestamp_utc": str(result.split_timestamp),
        "metrics_full": result.metrics_full,
        "metrics_is": result.metrics_is,
        "metrics_oos": result.metrics_oos,
        "engine_attribution": result.engine_attribution.to_dict(orient="records"),
        "walk_forward_folds": result.walk_forward_folds.to_dict(orient="records"),
        "risk_stats": result.risk_stats,
    }
    summary_path.write_text(json.dumps(summary_payload, indent=2, ensure_ascii=False), encoding="utf-8")
    generate_tearsheet_html(result, html_path, data_source_label=data_label)

    print("[3/3] Backtest complete! Summary:")
    print(f"  Full: Return={result.metrics_full['total_return_pct']:+.2f}% | Sharpe={result.metrics_full['sharpe']:.2f} | "
          f"PF={result.metrics_full['profit_factor']:.2f} | MaxDD=-{result.metrics_full['max_drawdown_pct']:.2f}% | "
          f"Trades={result.metrics_full['total_trades']} | WinRate={result.metrics_full['win_rate_pct']:.1f}%")
    print(f"  IS  : Return={result.metrics_is['total_return_pct']:+.2f}% | Sharpe={result.metrics_is['sharpe']:.2f} | "
          f"PF={result.metrics_is['profit_factor']:.2f} | Trades={result.metrics_is['total_trades']}")
    print(f"  OOS : Return={result.metrics_oos['total_return_pct']:+.2f}% | Sharpe={result.metrics_oos['sharpe']:.2f} | "
          f"PF={result.metrics_oos['profit_factor']:.2f} | MaxDD=-{result.metrics_oos['max_drawdown_pct']:.2f}% | "
          f"Trades={result.metrics_oos['total_trades']}")
    print("\nEngine Attribution:")
    print(result.engine_attribution.to_string(index=False))
    print(f"\nTearsheet saved to: {html_path}")

    if args.open_browser:
        webbrowser.open(html_path.as_uri())

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
