# XAUUSD Leo — Tick-Driven HFT Scalper v2.0 & MR-DGS Quantitative Trading System

Institutional-grade gold (`XAUUSD`) intraday quantitative trading stack featuring:

1. **Primary Engine — Tick-Driven HFT Scalper v2.0 (`execution/HFT_XAUUSD_Scalper.mq5`)**
   - Pure `OnTick()` millisecond O(1) static memory architecture (600-tick ring buffer + 180s per-second rolling buckets + 20×45s micro-box history; zero disk I/O or heap churn in `OnTick()`).
   - Three all-session microstructure engines (Asian / London / NY, excluding `21:45–22:15 UTC` rollover and Tier-1 USD macro news blackout):
     - **H1 (`H1_TickVelocity`)**: 8s tick-velocity burst vs 3m baseline + directional Tick-OFI consistency + 30s micro breakout.
     - **H2 (`H2_MicroSqueeze`)**: 45s compressed micro-box (`<= 55%` of 15m median) + momentum breakout.
     - **H3 (`H3_TickVwapSnap`)**: 3m Tick-VWAP rapid 15s spike (`>= 2.2σ`) + exhaustion/reversal tick snapback.
   - Micro-risk & lightning exits: `0.10%` risk/trade, cost-covered dynamic SL/TP ($C_{\text{rt}} = \text{Spread} + \text{Commission/oz}$), Demo-only `.std` spread scaling (Live strictly locked), `+0.8R` lightning breakeven, `+1.1R` tight tick trailing stop (`0.45R` pullback), `90s/180s/240s` Scratch time exit, broker anti-spam throttles (`>= 3s` order interval, `>= $0.15` & `>= 1s` SL modify), 3-loss/3m & 5-loss/15m cooldowns, and `2.0%` daily max drawdown hard lock.
   - Three switchable presets: `MODE_CONSERVATIVE`, `MODE_STANDARD` (default), `MODE_TURBO_DEMO`.

2. **Backup Engine — MR-DGS v2.0 (`execution/MRDGS_XAUUSD.mq5`)**
   - Macro-regime gated dual-engine M1 scalper (Session ORB + Liquidity Sweep VWAP Reversion) preserved intact as instant rollback.

3. **Closed-Loop Operations & Self-Evolution Ecosystem**
   - **Anti-Crash Watchdog** (`scripts/mt5_watchdog.py`): 15s liveness + heartbeat stall detection with 3-in-10m circuit breaker.
   - **Trade Activity Supervisor** (`scripts/trade_supervisor.py`): Audits 5-minute `signal_funnel.csv` drop-offs and tick rate.
   - **Forensic Loss Postmortem** (`src/loss_postmortem.py`): 29-column `trade_journal.csv` root-cause classification.
   - **Purged Walk-Forward ML Meta-Filter** (`src/ml_meta_filter.py`): Zero-lookahead Meta-Labeling exporting native `ml_policy.json`.
   - **4-Gate Champion vs Challenger Evolution** (`scripts/auto_evolve_pipeline.py`): Isolated Git branch, `pytest`, MetaEditor64 `0 errors`, frozen OOS backtest, Demo-only auto-promotion.
   - **Read-Only Mobile Order Monitor** (`scripts/mobile_monitor.py`): Token-protected lightweight order status page.
   - **Single-File IDE Bundle** (`xauusd_leo.py`): Full standalone all-in-one Python + embedded MQL5 distribution.

## Quick Start

```bash
# 1. Run full unit & anti-regression test suite (zero-lookahead + HFT v2.0 + risk invariants)
.venv/bin/pytest -v tests/

# 2. Or run standalone single-file self-tests
python3 xauusd_leo.py test

# 3. Compile & deploy HFT v2.0 to macOS Desktop MT5 Demo (Demo-only safety lock enforced)
./scripts/deploy_mt5_mac.sh --all 75

# Switch to Turbo Demo mode (90s scratch, ~80-150 trades/day):
MT5_HFT_MODE=MODE_TURBO_DEMO ./scripts/deploy_mt5_mac.sh --launch

# Rollback to MR-DGS backup engine:
MT5_EA_NAME=MRDGS_XAUUSD ./scripts/deploy_mt5_mac.sh --launch

# 4. Run Trade Activity Supervisor
.venv/bin/python scripts/trade_supervisor.py --once
```

## Safety Notice
- `.env` and `*.ini` are strictly gitignored. Never commit credentials or tokens.
- Both EAs enforce `InpDemoOnlySafety = true` by default and refuse execution on `ACCOUNT_TRADE_MODE_REAL`.
