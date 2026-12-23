---
description: MR-DGS v1.0 XAUUSD 每日盘前检查流（更新美元财经黑洞日历、审计昨日滑点日志并生成盘前简报）
---

# MR-DGS v1.0 每日盘前自动化工作流（Daily Pre-Market Check）

每天在 **伦敦开盘前 30 分钟（07:30 Europe/London / 冬令时 07:30 UTC）** 执行以下步骤：

1. 运行盘前检查与财经日历同步脚本（自动校验/拉取一级美元宏观事件更新 `config/news_blackout.json`、导出 MQL5 可读的 `execution/news_blackout.csv`、统计昨日日志滑点与熔断记录）：
   ```bash
   "xauusd leo/.venv/bin/python" "xauusd leo/scripts/premarket_check.py"
   ```
2. 审查生成的盘前状态简报 `xauusd leo/reports/premarket_brief_latest.md`，重点确认以下 4 项红线：
   - **今日一级美元数据黑洞窗口**：确认 NFP / CPI / Core PCE / FOMC / GDP / PPI / Retail Sales 前 15 分钟至后 5 分钟已被 `NewsGuard` 覆盖。
   - **昨日平均实盘滑点**：若 `Average Live Slippage > $0.35/oz`（超过 `MAX_ACCEPTABLE_AVG_SLIPPAGE_USD`），立即暂停自动下单并检查 VPS 延迟与券商流动性。
   - **对账与熔断告警**：确认昨日无未解决的 `>3s` 持仓对账偏差（`position_reconciliation_mismatch`）或连续亏损锁单残留。
   - **节假日低流动性模式**：若处于 `12月23日 – 1月2日` 圣诞/元旦窗口，必须维持 `DRY_RUN=true`（仅模拟观测点差熔断与新闻盾），严禁放开实盘资金。
3. 如使用原生低延迟 EA（`MRDGS_XAUUSD.mq5`），将最新生成的 `xauusd leo/execution/news_blackout.csv` 复制至 MT5 `MQL5/Files/news_blackout.csv`。
4. 启动或确认模拟盘守护进程处于健康心跳状态：
   ```bash
   "xauusd leo/.venv/bin/python" "xauusd leo.py" live --simulate-steps 5
   ```
