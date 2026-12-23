
# MRDGS_XAUUSD.mq5 — MetaEditor Compilation & MT5 Strategy Tester Verification Checklist

## 1. File Placement & Compilation (MetaEditor 5)
1. Copy `execution/MRDGS_XAUUSD.mq5` into your MT5 Data Folder:
   `<MT5_DATA_DIR>/MQL5/Experts/MRDGS_XAUUSD.mq5`
2. Run `scripts/premarket_check.py` (which exports `execution/news_blackout.csv`) and copy `news_blackout.csv` into BOTH:
   - `<MT5_DATA_DIR>/MQL5/Files/news_blackout.csv` (for live/demo chart execution)
   - `<MT5_DATA_DIR>/Tester/Agent-127.0.0.1-3000/MQL5/Files/news_blackout.csv` (or Common Files if using `FILE_COMMON` in Strategy Tester)
3. Open `MRDGS_XAUUSD.mq5` in **MetaEditor 5** and press **F7 (Compile)**.
   - Confirm: `0 errors, 0 warnings`.
   - Confirm: Zero DLL imports required (native `#include <Trade\Trade.mqh>` only).

## 2. MT5 Strategy Tester Configuration (Real Ticks Audit)
Configure the Strategy Tester **Settings** tab strictly as follows:
- **Expert**: `MRDGS_XAUUSD.ex5`
- **Symbol**: `XAUUSD` (Raw ECN account symbol — e.g. IC Markets / Pepperstone / Exness Raw)
- **Period**: `M1`
- **Date Range**: At least **24 months** covering both **2025 Bull Rally** and **2026 Pullback / High-Rate Volatility** (`2025.01.01` – `2026.12.23`)
- **Forward**: `1/3` or `Custom` (strictly Out-of-Sample Walk-Forward!)
- **Delays**: `Random delay` (realistic 20–80 ms VPS latency)
- **Modeling**: **`Every tick based on real ticks`** *(Mandatory — do NOT trust "1 minute OHLC" or "Open prices only"!)*
- **Deposit / Leverage**: `$100,000 USD` / `1:100` (or `1:30` EU/UK retail)
- **Broker UTC Offset (`InpBrokerUtcOffsetHrs`)**: Match your broker's winter server offset (most ECN brokers: `UTC+2` winter / `UTC+3` summer).

## 3. Verification Checklist Before Demo Incubation
- [ ] **Safety Lock**: Verify `InpDemoOnlySafety = true` blocks accidental attachment to a Real account.
- [ ] **Spread bps Gate**: Confirm Journal logs no fills during `21:30–22:30 UTC` rollover or spread spikes `> 1.2 bps`.
- [ ] **News Blackout Shield**: Inspect Strategy Tester trades around NFP / CPI / FOMC / Core PCE timestamps — confirm open positions force-close at `T - 15 min` and zero entries occur inside `[-15m, +5m]`.
- [ ] **Partial TP & Chandelier**: Inspect Engine A winning trades in the Deals tab — confirm 50% volume closes at `+1.5R`, SL moves to `BE + 2 bps`, and remaining 50% trails at `2.0 * ATR(14, M1)`.
- [ ] **Kill-Switches**: Confirm single-day drawdown never exceeds `1.5%` + slippage, max trades/day `<= 8`, and 3 consecutive losses pause entries for 90 minutes.
- [ ] **Holiday Liquidity Protection**: Confirm Dec 23 – Jan 2 trades automatically halve risk (`0.5x`) and wait until early January 2027 normal liquidity before evaluating live micro-lot promotion.
