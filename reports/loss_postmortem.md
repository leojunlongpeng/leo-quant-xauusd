# MR-DGS v2.0 虧損單「法醫級」自動歸因診斷報告

- **生成時間**：`2026-12-23 11:54:32 UTC`
- **樣本總覽**：共 `110` 筆（其中 Live Demo 真實成交 **`0`** 筆、真實回測冷啟動 **`110`** 筆）
- **虧損總筆數**：`54` 筆｜**整體勝率**：`50.9%`
- **特徵資料庫**：`data/trade_features_db.parquet`（已供 Module 3 ML Meta-Labeling 使用）

## 一、 近 20 筆虧損主因排行榜

| 歸因分類 | 中文說明 | 近 20 筆虧損 | 全樣本虧損 |
| :--- | :--- | :---: | :---: |
| `NOISE_STOP_HUNT` | 止損過緊被噪音掃損（止損後反走 >= 1.5R） | 5 | 20 |
| `COUNTER_TREND_FIGHT` | 逆 H4 主趨勢硬扛 | 5 | 12 |
| `REGIME_OR_TIME_DECAY` | 震盪低流動性 / 時間止損衰減 | 5 | 7 |
| `PROFIT_GIVEBACK` | 浮盈大幅回吐轉虧（MFE >= 1.0R 未鎖利） | 3 | 5 |
| `FALSE_BREAKOUT_REVERSAL` | 假突破/無動能強反轉（MFE < 0.25R） | 2 | 10 |

## 二、 最容易虧錢的時段與子引擎統計

### 按交易時段（Session）
| 時段 | 總筆數 | 淨盈虧 (USD) | 平均單筆 (USD) |
| :--- | :---: | :---: | :---: |
| `LONDON_ORB` | 18 | `$+1383.38` | `$+76.85` |
| `NY_ORB` | 25 | `$+2366.69` | `$+94.67` |
| `MR_WINDOW` | 67 | `$+2597.78` | `$+38.77` |

### 按子引擎（Engine）
| 引擎 | 總筆數 | 淨盈虧 (USD) | 平均單筆 (USD) |
| :--- | :---: | :---: | :---: |
| `EngineB` | 67 | `$+2597.78` | `$+38.77` |
| `EngineA` | 43 | `$+3750.07` | `$+87.21` |

## 三、 最新 10 筆虧損單逐筆法醫診斷

- **`BT_89`** (REAL_BACKTEST_COLDSTART | `EngineB` | `MR_WINDOW` | Dir `+1`): **`$-57.36` (-0.32R)** → `COUNTER_TREND_FIGHT`：逆 H4 主勢做單 (Dir=+1, Bias=-1)
- **`BT_92`** (REAL_BACKTEST_COLDSTART | `EngineA` | `NY_ORB` | Dir `-1`): **`$-374.97` (-1.03R)** → `PROFIT_GIVEBACK`：曾浮盈 +1.09R 但最終轉虧 (-1.03R)
- **`BT_94`** (REAL_BACKTEST_COLDSTART | `EngineB` | `MR_WINDOW` | Dir `-1`): **`$-154.32` (-0.41R)** → `REGIME_OR_TIME_DECAY`：低動能/時間止損衰減 (VolRatio=0.83, Exit=TIME_STOP_B)
- **`BT_97`** (REAL_BACKTEST_COLDSTART | `EngineB` | `MR_WINDOW` | Dir `+1`): **`$-92.49` (-0.50R)** → `COUNTER_TREND_FIGHT`：逆 H4 主勢做單 (Dir=+1, Bias=-1)
- **`BT_98`** (REAL_BACKTEST_COLDSTART | `EngineA` | `NY_ORB` | Dir `-1`): **`$-368.59` (-1.02R)** → `PROFIT_GIVEBACK`：曾浮盈 +1.16R 但最終轉虧 (-1.02R)
- **`BT_101`** (REAL_BACKTEST_COLDSTART | `EngineB` | `MR_WINDOW` | Dir `+1`): **`$-125.65` (-0.68R)** → `COUNTER_TREND_FIGHT`：逆 H4 主勢做單 (Dir=+1, Bias=-1)
- **`BT_103`** (REAL_BACKTEST_COLDSTART | `EngineB` | `MR_WINDOW` | Dir `-1`): **`$-406.57` (-1.04R)** → `REGIME_OR_TIME_DECAY`：常規波動停損 (MFE=0.36R, MAE=-1.61R)
- **`BT_104`** (REAL_BACKTEST_COLDSTART | `EngineB` | `MR_WINDOW` | Dir `-1`): **`$-195.47` (-1.03R)** → `NOISE_STOP_HUNT`：掃損後行情朝原方向走出 +1.98R (MAE=-1.15R)
- **`BT_108`** (REAL_BACKTEST_COLDSTART | `EngineB` | `MR_WINDOW` | Dir `+1`): **`$-210.91` (-1.05R)** → `NOISE_STOP_HUNT`：掃損後行情朝原方向走出 +3.38R (MAE=-1.09R)
- **`BT_110`** (REAL_BACKTEST_COLDSTART | `EngineB` | `MR_WINDOW` | Dir `+1`): **`$-16.48` (-0.08R)** → `COUNTER_TREND_FIGHT`：逆 H4 主勢做單 (Dir=+1, Bias=-1)
