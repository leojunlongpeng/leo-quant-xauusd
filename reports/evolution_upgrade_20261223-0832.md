# 策略自我進化升級報告（2026-12-23 08:32 UTC）

- **分支**：`evolve/candidate-20261223-0832` → 已合併至 `main`（**僅限 Demo 自動升級，Live 實盤需人工點頭！**）
- **修改動機**：針對頭號虧損主因 NOISE_STOP_HUNT：將 Engine A 止損從 1.60×ATR 放寬至 1.85×ATR，同時將部分止盈提前至 1.30R 以減少掃損後踏空與回吐。

## 四關卡結果
- Gate 1 (`pytest`): PASS
- Gate 2 (`MetaEditor64`): PASS
- Gate 3 (`Frozen Real OOS`): PASS
- Gate 4 (`Champion vs Challenger`): PASS

| 指標 | 現任冠軍 (Champion) | 挑戰者 (Challenger) | 判定 |
| :--- | :---: | :---: | :---: |
| OOS Profit Factor | `2.161` | `2.205` | PASS |
| OOS Avg PnL (`$/oz`) | `$+2.0934` | `$+2.2980` | PASS |
| OOS Max Drawdown | `-0.841%` | `-0.704%` | PASS |
| Breakeven Spread | `$0.550` | `$0.550` | PASS |
| 全樣本 Return / PF | `+6.35%` / `1.53` | `+5.65%` / `1.50` | INFO |
