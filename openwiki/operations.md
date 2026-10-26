# 維運與驗證

## 執行環境

- **離線開發與驗證**：一般 Python 3 即可。各模組的 `--self-test` 與 `gui_v5_5.py --diagnose` 不需要 Fugle、CTS 或網路（2026-10-26 在 Linux、Python 3.14 上全部通過）。
- **正式交易**：CTS 需要 Windows、32-bit Python、pywin32，以及安裝含交易 API 的中國信託致富王，讓 `apiCTS.dll` COM 元件完成註冊（`api_gateway_v2_7.py` docstring「正式使用 CTS 前注意」）。Fugle WebSocket 使用 `fugle_marketdata` 套件的 `WebSocketClient`（約第 885 行，延遲 import）。repo 沒有依賴清單。
- **金鑰**：Fugle API 金鑰從環境變數 `FUGLE_MARKETDATA_API_KEY` 讀取（`FUGLE_MARKETDATA_API` 為備用名稱，`api_gateway_v2_7.py` 第 801 行）。CTS 密碼只用於登入呼叫，不寫入 replay、log 或參數檔。
- GUI 進入點在 `main()` 前呼叫 `multiprocessing.freeze_support()`（`gui_v5_5.py` 第 3223 行），以支援 Windows 多程序啟動；Scanner 評分會切成可序列化的批次，透過 `ResourceManager.compute_batches`（`runtime_v4_1.py` 第 473 行，呼叫端在 `scanner_v2_8.py` 第 1670 行）交給 `ProcessPoolExecutor` 計算。

## 驗證指令

repo 沒有測試框架，驗證全靠各模組內建的 CLI；以 `ok: True` 且 exit code 0 為準：

| 指令 | 內容 |
|---|---|
| `python3 <module>.py --self-test` | 完全離線自我測試，api_gateway／market／scanner／intraday／trading／runtime 皆有。會驗證可重現性（相同輸入得到相同輸出）以及該模組的關鍵不變條件 |
| `python3 <module>.py --diagnose` | 公開介面與資料邊界檢查 |
| `python3 gui_v5_5.py --diagnose` | 依動態載入規則載入五個核心模組，檢查必要成員、參數類別、參數說明區塊數與 Runtime Component |
| `python3 market_v1_6.py --probe [--api-mode LIVE\|OFFLINE] [--replay-dir api_replay] [--sector-map FILE]` | 透過 APIGateway 實際抓市場資料並計算 |

所有指令都可加 `--json`。自我測試在 repo 內執行會產生 `__pycache__/`，而 repo 沒有 `.gitignore`，提交前要確認沒有把它一起加進去。

**修改後的最低檢查**：重跑被改模組及其下游模組的 `--self-test`（下游順序：api_gateway → market → scanner → intraday → trading → runtime），再跑 `gui_v5_5.py --diagnose`，確認動態載入仍然成功。

## 參數

- 每個核心模組各有自己的參數 dataclass（`MarketParameters`、`ScannerParameters`、`IntradayParameters`、`TradingParameters`），各自在 `validate()` 檢查範圍。`params_v1_9.py` 的 `ParameterRegistry`／`ParameterBundle` 把它們與 GUI／帳戶、Fugle Stream 設定整合到 GUI 參數頁。
- 保存：`ConfigStore`（`params_v1_9.py` 第 1113 行）寫入 `gui_parameters/latest.json`，並在 `gui_parameters/history/` 保留歷史版本（`schema: 2`）。GUI 啟動時預設自動載入最近一次保存的設定，用 `--no-auto-load` 可略過。
- `build_parameter_fingerprints`（第 1075 行）把顯示參數、Stream 參數與核心參數分開計算 fingerprint，避免 GUI 重新整理影響事件計算的 fingerprint。
- 舊設定檔第一次載入時，會由參數模組做一次性移轉（例如舊限價設定轉為市價、Wave 參數由舊預設移轉）。這些移轉記錄在 `params_v1_9.py` 開頭的變更摘要中。

### 參數說明檔

`params_v*.md`（目前是 `params_v2_0.md`）由 `load_parameter_help` 解析：每個 `## <group>.<parameter>` 標題（例如 `## trading.max_entry_day_change_pct`）對應一筆說明，GUI 參數表顯示精簡重點，雙擊可看完整說明。新增參數時，要同時加說明區塊，否則 GUI 沒有中文說明。說明檔只解釋用途、單位、預設值與 0 值的意義，不是參數數值的來源。

## 執行紀錄

執行、交易、異常都寫進 `execution_logs/operations_<交易日>.jsonl`，CTS 異常另外落盤並輪替（見 [系統架構](architecture.md#落盤位置)）。GUI 執行紀錄頁會顯示固定的錯誤檔路徑；Tk、執行緒與原生崩潰的診斷資訊也寫進同一套紀錄。

## 慣例

- 程式註解、docstring、參數說明一律使用繁體中文。
- 每個模組 docstring 之後有一串 `# 中文重點更新：...` 註解，記錄這一版的修改重點。`gui_v5_5.py` 中的 `# ------重點說明不要跨過函式--我是分界線-----` 標示這類摘要的邊界。
- loader 把版本號當成數字元組比較，所以 `trading_v3_10.py` 會大於 `trading_v3_9.py`。新增版本檔就等於切換系統實際執行的模組；同一個資料夾裡版本較舊的檔案不會被載入。
