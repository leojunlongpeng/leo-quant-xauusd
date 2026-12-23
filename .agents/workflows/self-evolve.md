---
description: MR-DGS v2.0 自我進化閉環工作流（虧損法醫歸因 → Purged ML 元標籤 → 沙盒分支改代碼 → 冠軍挑戰者四關卡 → Demo 自動升級或回滾記憶）
---

# MR-DGS v2.0 自我進化閉環工作流（`/self-evolve`）

僅在 **`MQL5/Files/trade_journal.csv` 新增滿 20 筆平倉單** 或 **每週日休市** 執行（嚴禁虧 1 單就盲改代碼；**嚴禁自動覆蓋 Live 實盤帳號**）：

1. 執行虧損法醫自動歸因（更新 `reports/loss_postmortem.md` 與 `data/trade_features_db.parquet`）：
   ```bash
   "xauusd leo/.venv/bin/python" "xauusd leo/src/loss_postmortem.py"
   ```
2. 執行嚴格時間序列 Purged Walk-Forward Meta-Labeling 訓練（產出 `execution/ml_policy.json` 與 `reports/ml_meta_report.md`）：
   ```bash
   "xauusd leo/.venv/bin/python" "xauusd leo/src/ml_meta_filter.py"
   ```
3. 執行帶四關卡護欄的「冠軍 vs 挑戰者」自動進化閉環（自動建 `evolve/candidate-YYYYMMDD` 分支 → `pytest` → MetaEditor `0 errors` → 凍結真實 OOS 回測 → 四項硬指標全過才升級 **Demo**，否則自動回滾並寫入 `reports/evolution_memory.md`）：
   ```bash
   "xauusd leo/.venv/bin/python" "xauusd leo/scripts/auto_evolve_pipeline.py"
   ```
4. 確認 `scripts/mt5_watchdog.py` 與 Demo 帳號心跳正常：
   ```bash
   "xauusd leo/.venv/bin/python" "xauusd leo/scripts/mt5_watchdog.py" --once
   ```
5. 執行防偷懶督工巡檢（核對 `signal_funnel.csv` 高頻評估漏斗與 Tick 速率）：
   ```bash
   "xauusd leo/.venv/bin/python" "xauusd leo/scripts/trade_supervisor.py" --once
   ```
