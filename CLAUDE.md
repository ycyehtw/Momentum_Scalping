# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## 專案概述

台灣證券交易所現股當沖自動交易程式（只做多）。行情來源為 Fugle（REST＋WebSocket trades/books），下單走中國信託 CTS API（COM 元件 `apiCTS.dll`，正式下單需 Windows、32-bit Python、pywin32 及安裝含交易 API 的致富王）。這是會動用真實資金的系統，交易、風控與對帳路徑的修改要特別謹慎。

`Momentum Scalping Chinese Instruction Manual` 是給人讀的買賣流程說明；`params_v*.md` 是參數說明。兩者都不是參數數值的來源，可調數值一律以程式中各 `*Parameters` 類別與 GUI 目前生效值為準。

## 檔名版本與動態載入（重要）

- 每個模組的檔名帶版本：`<prefix>_v<major>_<minor>.py`（例如 `trading_v3_9.py`）。模組 docstring 與註解仍以不帶版本的名稱稱呼（`trading.py`、`market.py`）。
- 模組之間**不**用一般 `import` 互相引用，而是由 loader 在同一資料夾掃描 `<prefix>_v*.py`，取版本最大者，找不到才退回 `<prefix>.py`（見 `gui_v5_5.py` 的 `resolve_latest_module_path`、`intraday_v2_1.py`／`trading_v3_9.py` 的 `_module_candidates`、`market_v1_6.py` 的 `load_api_gateway_module`）。載入後還會檢查必要成員是否存在。
- 可用環境變數強制指定模組：`INTRADAY_API_GATEWAY_MODULE`、`INTRADAY_MARKET_MODULE`、`MARKET_API_GATEWAY_MODULE`、`TRADING_API_GATEWAY_MODULE`、`TRADING_MARKET_MODULE`、`TRADING_SCANNER_MODULE`、`TRADING_INTRADAY_MODULE`。
- 參數說明同理：`params_v1_9.py` 的 `resolve_parameter_help_path` 選最新的 `params_v*.md`，退回 `params.md`。`load_parameter_help` 以 `## group.parameter`（例如 `## gui.result_expiry_seconds`）切出每筆說明，新增或改名參數時要維持這個標題格式。
- 影響：同資料夾若同時存在新舊版本，永遠載入最新版；改名或新增版本檔會直接改變系統實際執行的程式。跨模組改動時要確認被呼叫端公開的成員名稱沒變，否則 loader 會判定「缺少」而失敗。

## 常用指令

沒有測試框架、lint 設定或依賴清單。驗證方式是每個模組內建的 CLI（`--json` 可改以 JSON 輸出）：

```bash
python3 api_gateway_v2_7.py --self-test   # 完全離線自我測試；同樣適用 market／scanner／intraday／trading／runtime
python3 scanner_v2_8.py --diagnose        # 檢查公開介面與資料邊界；各核心模組皆有
python3 gui_v5_5.py --diagnose            # 檢查五個核心模組的動態載入與必要成員、參數說明區塊數，不抓市場資料
python3 gui_v5_5.py                       # 啟動 Tk GUI（--no-auto-load：不套用最近保存的參數）
python3 market_v1_6.py --probe            # 透過 APIGateway 實際抓市場資料（需網路與 Fugle 金鑰）
```

- 只想驗證單一模組時，執行該模組的 `--self-test`；輸出中 `ok: True` 且 exit code 為 0 才算通過。上述 `--self-test` 與 `gui --diagnose` 在 Linux 上可離線執行，不需要 CTS 或 Fugle。
- 修改後至少重跑被改模組及其下游模組的 `--self-test`，以及 `gui_v5_5.py --diagnose`。
- Fugle 金鑰從環境變數 `FUGLE_MARKETDATA_API_KEY` 讀取。GUI 參數保存在 `gui_parameters/`。

## 架構

資料由上往下單向流動，每個模組在 docstring 中明列「資料邊界」與「可重現核心」公式（相同輸入＋相同參數＝相同輸出），修改時不得破壞這個可重現性：

| 模組 | 職責 | 可重現核心 |
|---|---|---|
| `api_gateway` | Fugle 與 CTS 唯一的外部 I/O；MarketState、Atomic Snapshot、Replay；CTS 登入／下單／改單／刪單／查詢與回呼 | 相同事件序列 → 相同 MarketState |
| `market` | 大盤、廣度、類股強弱、Market Guard、`allow_long` | `Market_Result = f(Market_Data, Market_Parameters)` |
| `scanner` | 候選池評分（Momentum／Trend 分流資格）、`trade_ready` | `Candidate_List = f(Snapshots, Market_Context, Params, Day_Trade_Map)` |
| `intraday` | 由 Fugle trade events 建 1/3/5 分 K、VWAP、EMA5/EMA10，判定 Momentum／Trend 的 ENTRY／EXIT | `Signal_Result = f(Events, Market_Context, Candidate, Params, Position)` |
| `trading` | 最終下單許可、部位大小、送單前 Revalidation、成交後建倉與停損價、CTS 回報解析 | `Trade_Decision = f(Signal, Atomic_MarketState, Account, Params)` |
| `runtime` | 編排上述模組、背景 Worker、持倉／CTS 對帳、執行紀錄；不含策略公式與 Tk | — |
| `gui` | Tk 畫面、AUTO／MANUAL、接線；不持有 Runtime／Worker 實作 | — |
| `params` | 參數模型、驗證、保存／載入、中文說明整合 | — |

核心模組（market／scanner／intraday）不自行連線或抓行情，只吃呼叫端給的 Snapshot；外部連線只存在於 `api_gateway`。

### 跨模組不變條件

- **候選 ≠ 可買**：Scanner 可保留漲幅超過 8% 的股票；真正新建倉的當日漲幅上限 7% 只由 Trading 在送單前檢查。
- **BUY fail-closed**：任何必要資料缺失、狀態不明、行情失效都拒絕 BUY；送單前用最新 Atomic MarketState 再驗證一次。
- **SELL 優先於 BUY**，且不能被 BUY 專用的 stale quote／spread／chase gate 鎖死；SELL 改以持倉、可賣數量、未完成委託（防超賣）與合法價格來源為檢查重點。
- **策略歸屬（strategy ownership）**：持倉保留進場時的 Momentum／Trend 身分並依原策略退出；剛成交時不得用成交前的 K 棒判定立即賣出。持倉 EXIT（P0 路徑）不受 Candidate freshness 或候選池淘汰影響。
- **時間來源**：行情來源時間只能用 Fugle `event_time`／serial；`received_at`、`fetched_at` 只能作診斷，不能冒充來源時間。
- **CTS 回報**：timeout、例外、空白或解析失敗的庫存回覆不得視為零持倉（保留最後有效值並標示 stale）；`STATUS_UNKNOWN` 的委託在證明不存在前不得重送。
- 均線實際為 EMA5／EMA10；部分舊欄位名稱仍寫 EMA20。

### Runtime 執行緒規則（`runtime_v4_1.py` docstring）

GUI 主執行緒只建立物件不做外部工作；Gateway lazy initialization；CTS／Gateway 工作只能由指定 Worker 執行；`runtime.snapshot()` 必須是純記憶體讀取；GUI Snapshot Queue 不得形成 feedback loop 且每輪處理量有上限；Scanner 每輪只使用一次 APIGateway 公開 Atomic Snapshot；Runtime 不讀 APIGateway／MarketState 私有欄位。

## 慣例

- 程式註解、docstring、參數說明一律繁體中文。
- 每個模組 docstring 之後有一串 `# 中文重點更新：...` 的變更摘要註解，記錄該版本的修改重點；修改模組時依此格式補上一行。`gui_v5_5.py` 中的 `# ------重點說明不要跨過函式--我是分界線-----` 標示這類摘要不能跨入函式定義區。

## OpenWiki

This repository has documentation located in the /openwiki directory.

Start here:
- [OpenWiki quickstart](openwiki/quickstart.md)

OpenWiki includes repository overview, architecture notes, workflows, domain concepts, operations, integrations, testing guidance, and source maps.

When working in this repository, read the OpenWiki quickstart first, then follow its links to the relevant architecture, workflow, domain, operation, and testing notes.
