# xauusd leo — XAUUSD MR-DGS v1.0 宏观与微观结构日内量化系统

完整按照 `xauusd_antigravity.md`（Prompt 0 → Prompt 4）工程规范构建的现货黄金（XAUUSD）四层漏斗日内自动化量化系统：**MR-DGS v1.0（Macro-Regime Gated Dual-Engine Gold Scalper）**。

## 架构总览

| 目录 / 文件 | 职责 |
| :--- | :--- |
| `../xauusd leo.py` | 顶层统一命令行入口（`test` / `backtest` / `audit` / `premarket` / `live`） |
| `.agents/rules/xauusd-quant-rules.md` | Prompt 0：五项不可违反量化工程铁律（零未来函数、悲观撮合、bps/ATR归一化、Walk-Forward、风控隔离） |
| `config/strategy_config.yaml` | 全策略参数集中配置（零硬编码魔数） |
| `config/news_blackout.json` | Tier-1 美国宏观事件黑洞日历（NFP/CPI/Core PCE/FOMC/GDP/PPI/Retail Sales） |
| `src/data_loader.py` | CSV/Parquet 清洗、UTC 规范化、MT5 历史拉取接口、Tick L1/L2 OFI 聚合、高保真 2026 合成数据生成器 |
| `src/features.py` | `zoneinfo` 夏/冬令时会话标注、严格已完成 H4 EMA50 / 15m ATR / `vol_ratio`、日内 & 5日 VWAP、CKS(2014) OFI Z-Score |
| `src/news_guard.py` | 宏观新闻黑洞盾（事件前 15 分钟至后 5 分钟） |
| `src/risk_manager.py` | 独立账户级风控与五大硬熔断（动态手数、bps 点差防火墙、1.5% 单日回撤锁单、3 连亏 90m 冷却、单日 8 笔上限、21:45 UTC 强平） |
| `src/strategy_mrdgs.py` | 双正交交易引擎（Engine A: 伦敦/纽约 COMEX 会话 ORB 动量；Engine B: 流动性扫单 VWAP 回归） |
| `src/backtester.py` & `run_backtest.py` | Bid/Ask 悲观撮合事件驱动回测（同 Bar 先损后盈、$7/手佣金、随机滑点）、Walk-Forward 与 Plotly 交互式 HTML 体检报告 |
| `src/stress_audit.py` | 红队反过拟合审计与四维极限压力测试（点差敏感性/盈亏平衡点差、延迟与负滑点冲击、±20% 参数扰动、1,000 次 OOS 蒙特卡洛） |
| `execution/mt5_live_bot.py` | 生产级 Python MT5 模拟/实盘守护进程（默认 `DRY_RUN=true`、断线重连、>3s 对账告警、Idempotency Key、JSONL 日志、Telegram/飞书告警） |
| `execution/MRDGS_XAUUSD.mq5` | 无外部依赖的原生低延迟 MQL5 EA 源码 + `execution/MQL5_CHECKLIST.md` |
| `scripts/premarket_check.py` & `.agents/workflows/daily-premarket.md` | 每日盘前财经日历同步、MQL5 CSV 导出、昨日滑点日志审计与盘前状态简报 |

## 快速运行

```bash
# 1. 运行全套无未来函数与风控/撮合单元测试
python3 "xauusd leo.py" test

# 2. 运行事件驱动回测并生成交互式 HTML 体检报告 (reports/mrdgs_tearsheet.html)
python3 "xauusd leo.py" backtest
# 若已放入真实 XAUUSD 1m CSV/Parquet（推荐 >=2 年真实 ECN 数据）:
python3 "xauusd leo.py" backtest --data "data/xauusd_real_m1.parquet" --open

# 3. 运行红队反过拟合与四维极限压力测试 (reports/red_team_audit.md)
python3 "xauusd leo.py" audit

# 4. 运行每日盘前检查与财经黑洞导出
python3 "xauusd leo.py" premarket

# 5. 运行 MT5 守护进程本地 DRY_RUN 沙盒自检
python3 "xauusd leo.py" live --simulate-steps 30
```
