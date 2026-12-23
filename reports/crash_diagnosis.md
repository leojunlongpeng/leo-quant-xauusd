# 系統閃退診斷報告（Module 1 — Anti-Crash Forensics）

- **診斷時間**：2026-12-23
- **硬體環境**：MacBook Air（`Mac17,3` / Apple M5 / 16 GB 統一記憶體 / macOS 26.6.2）
- **MT5 運行環境**：MetaTrader 5 x64 build 6416 on Wine 11.7（Rosetta 2 x86_64 轉譯）

## 一、 抓取到的真實崩潰證據

1. **Google Chrome 閃退（`~/Library/Logs/DiagnosticReports/Google Chrome-2026-12-20-133310.ips`）**
   - **真正原因**：`EXC_CRASH / SIGABRT` + `DYLD Library missing` —— Chrome 在背景自動更新切換版本時，啟動克隆目錄缺失 `Google Chrome Framework 159.0.8154.108`，導致啟動即崩潰。
   - **關聯日誌**：另見 `Google Chrome Helper (Aperitif)_2026-12-20-140844.diag`。
2. **系統記憶體壓力與 Jetsam 強殺（`/Library/Logs/DiagnosticReports/JetsamEvent-2026-12-20-140439.ips`）**
   - **真正原因**：16 GB 統一記憶體壓縮池達到高水位（`compressorSize=191,570` pages ≈ 3.1 GB 壓縮頁，`compressions=34.3M`），觸發系統 Jetsam 殺進程（被殺進程：`knowledgeconstructiond`）。
   - **記憶體消耗前五名**：`FTNN`（1,144.5 MB）、`抖音 Helper (Renderer)`（1,008.0 MB）、`WeChat`（786.1 MB）、`Antigravity Helper (Renderer)`（714.6 MB）、`WindowServer`（706.7 MB）。
3. **MT5 / Wine 潛在卡頓與閃退隱患（實測未見 native `.ips` 崩潰，但發現 4 處高風險瓶頸）**
   - **重複圖表堆積**：此前多次 `[StartUp]` 啟動在 `Profiles/Charts/Default/` 累積了 10 張 `XAUUSD,M1` 圖表，同時維持 `MaxBars=100000`，極易吃光 Wine 轉譯記憶體並推高 CPU 至 104%。
   - **Apple M5 MoltenVK / OpenCL 負擔**：Wine 日誌顯示每次啟動都會初始化 `VK_MVK_moltenvk v37` 且 `common.ini` 預設 `EnableOpenCL=7`、`NewsEnable=1`、`PreloadCharts=1`。
   - **EA 每分鐘重複拷貝大陣列**：舊版 `MRDGS_XAUUSD.mq5` 每根 M1 收盤都執行 `CopyRates(6900)` 計算 `vwap_5d`（一天近千萬筆 struct 拷貝），容易在長時間運行下造成記憶體抖動。
   - **HTML 報告 SVG 渲染壓力**：`mrdgs_tearsheet.html` 原本使用 `go.Scatter`（SVG DOM），在超長分鐘級曲線下容易拖垮瀏覽器分頁；需切換為 WebGL `go.Scattergl` 並限制點數。

## 二、 已落地的底層加固措施

1. **`MRDGS_XAUUSD.mq5` (v2.00)**：
   - 所有指標句柄僅在 `OnInit()` 建立，並於 `OnDeinit()` 嚴格呼叫 `IndicatorRelease()` 釋放。
   - 將 `vwap_5d` 改為 **15 分鐘快取更新一次**（節省 >93% M1 陣列拷貝），所有動態陣列使用後立即 `ArrayFree()`。
   - 禁止在 `OnTick()` 刷寫日誌或無限制建立圖表物件（新增圖表物件上限檢查 `<= 50`）。
2. **`config/common.ini` 與 `scripts/deploy_mt5_mac.sh`**：
   - 自動設定 `MaxBars=10000`、`EnableOpenCL=0`、`NewsEnable=0`、`PreloadCharts=0`，並關閉 `Sounds`。
   - 每次啟動前自動清理多餘重複空白圖表（僅保留主圖表 `chart01` / `chart02`）。
3. **視覺化報告 `src/backtester.py`**：
   - 淨值與回撤曲線切換為 **WebGL `go.Scattergl`**，並對超過 2,000 點的時間序列做極值保留降採樣。
4. **24/7 防閃退看門狗 `scripts/mt5_watchdog.py`**：
   - 每 15 秒檢查 `terminal64.exe` 存活與 `mrdgs_live_heartbeat.txt` / `MQL5/logs/` 新鮮度（超過 180 秒無新心跳視為假死）。
   - 自動記錄崩潰現場、優雅清理殘留 Wine 進程並重啟；內建 **10 分鐘內連續閃退 > 3 次緊急熔斷**，發送日誌/Webhook 告警並停止無限重啟。
5. **額外使用建議**：長時間掛機交易時，建議關閉不需要的 `抖音` / 多餘瀏覽器分頁，為 MT5 Wine 與 Python 看門狗預留充裕記憶體。
