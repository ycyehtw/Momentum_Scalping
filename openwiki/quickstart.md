# Momentum Scalping 快速入門

台灣證券交易所現股當沖自動交易程式，只做多（`README.md`）。行情來自 Fugle（REST 快照＋WebSocket trades/books），下單、改單、撤單與帳務查詢走中國信託 CTS API（COM 元件 `apiCTS.dll`）。系統以 Tk GUI 操作，分 AUTO（自動 Momentum／Trend 策略）與 MANUAL（人工市價買賣）兩種模式，啟動預設為 MANUAL（`params_v2_0.md` 的 `gui.control_mode`）。

這是會動用真實資金的系統。修改交易、風控、對帳路徑前，先讀 [交易邏輯](trading-logic.md)。

## 檔案配置

repo 是扁平的單一資料夾，沒有套件結構、依賴清單或測試框架：

| 檔案 | 角色 |
|---|---|
| `api_gateway_v2_7.py` | Fugle／CTS 唯一的外部 I/O 閘道 |
| `market_v1_6.py` | 大盤、廣度、類股強弱、Market Guard |
| `scanner_v2_8.py` | 候選股評分 |
| `intraday_v2_1.py` | 盤中 K 棒、指標與 Momentum／Trend 進出場訊號 |
| `trading_v3_9.py` | 最終下單許可、部位、CTS 委託與成交後風控 |
| `runtime_v4_1.py` | 執行期編排、背景 Worker、對帳、執行紀錄 |
| `gui_v5_5.py` | Tk 主畫面與程式進入點 |
| `params_v1_9.py` | 參數模型、驗證、保存與 GUI 參數頁 |
| `params_v2_0.md` | GUI 顯示的參數中文說明（161 個 `##` 區塊） |
| `Momentum Scalping Chinese Instruction Manual` | 給人讀的買賣判斷流程說明（無副檔名） |

各模組的 docstring 寫有「檔案邊界／資料邊界」與「可重現核心」公式，是理解模組職責最可靠的起點。

## 檔名版本與動態載入

這是在這個 repo 工作最容易踩雷的地方：

- 檔名帶版本（`<prefix>_v<major>_<minor>.py`），但 docstring 與註解都以不帶版本的名稱（`trading.py`）稱呼模組。
- 模組之間不直接 `import`。GUI 的 `CoreModuleLoader`（`gui_v5_5.py` 約第 274–295 行的 `resolve_latest_module_path`）、`intraday_v2_1.py` 與 `trading_v3_9.py` 的 `_module_candidates`（約第 2147 行、第 3285 行附近）、`market_v1_6.py` 的 `load_api_gateway_module`（約第 935–970 行）都在同資料夾掃描 `<prefix>_v*.py`，取版本號最大者，沒有才退回 `<prefix>.py`，並檢查必要成員（例如 trading 必須有 `evaluate_trading_decision`、`execute_allowed_decision` 等）。
- 可用環境變數強制指定：`INTRADAY_API_GATEWAY_MODULE`、`INTRADAY_MARKET_MODULE`、`MARKET_API_GATEWAY_MODULE`、`TRADING_API_GATEWAY_MODULE`、`TRADING_MARKET_MODULE`、`TRADING_SCANNER_MODULE`、`TRADING_INTRADAY_MODULE`。
- 參數說明也一樣：`params_v1_9.py` 的 `resolve_parameter_help_path`（第 278 行）選版本最大的 `params_v*.md`。

後果：放進一個新版本檔，系統就會改跑那一版；改掉被 loader 檢查的公開成員名稱，載入會直接失敗。`python3 gui_v5_5.py --diagnose` 會列出每個模組實際載入的結果與缺少的成員。

另外，程式碼知識圖譜（codebase-memory）與靜態分析工具通常看不到這些動態載入的跨模組呼叫，查跨模組影響時要再用文字搜尋確認。

## 常用指令

```bash
python3 gui_v5_5.py                     # 啟動 GUI（--no-auto-load：不套用最近保存的參數）
python3 gui_v5_5.py --diagnose          # 檢查五個核心模組載入與參數說明，不抓市場資料
python3 trading_v3_9.py --self-test     # 各模組皆有完全離線自我測試；加 --json 改 JSON 輸出
python3 trading_v3_9.py --diagnose      # 各核心模組的公開介面與資料邊界檢查
python3 market_v1_6.py --probe          # 透過 APIGateway 實際抓市場資料（需網路與 Fugle 金鑰）
```

驗證方式與修改後該跑哪些檢查，見 [維運與驗證](operations.md)。

## 延伸閱讀

- [系統架構](architecture.md)：資料流、模組邊界、Runtime 背景 Worker、時間來源與落盤位置。
- [交易邏輯](trading-logic.md)：候選池與真正下單的差異、Momentum／Trend 進出場、Trading gate、BUY／SELL 送單前重新驗證、時間清倉與手動單。
- [維運與驗證](operations.md)：自我測試、參數保存與說明檔、執行環境、修改時的檢查清單。
