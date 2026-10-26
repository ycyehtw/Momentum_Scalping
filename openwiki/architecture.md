# 系統架構

## 資料流

```
Fugle REST/WebSocket ─┐                                   ┌─ CTS 回報（委託／成交／庫存）
                      ▼                                   ▼
               api_gateway（MarketState、CTSClient）◄────────────┐
                      │ Atomic Snapshot                          │ 送單／查詢
                      ▼                                          │
   market ──► scanner ──► intraday ──► trading ──────────────────┘
 （市場許可） （候選池）  （進出場訊號）（下單許可、部位、對帳解析）
                      ▲
          runtime（編排、Worker、持倉對帳、紀錄）◄──► gui（Tk、參數頁）
```

每個核心模組都宣告一條可重現公式，修改時必須維持「相同輸入＋相同參數＝相同輸出」：

| 模組 | 主要公開入口 | 可重現核心（見各檔 docstring） |
|---|---|---|
| `api_gateway` | `APIGateway`（約第 2759 行）、`MarketState`（第 386 行）、`CTSClient`（第 1979 行）、`ReplayStore`（第 259 行） | 相同 Fugle 初始化資料＋事件序列＋訂閱集合＝相同 MarketState；相同 CTS 回報序列＝相同委託／成交／持倉 |
| `market` | `get_market_context`（第 3017 行）、`resolve_strategy_market_context`（第 2282 行） | `Market_Result = f(Market_Data, Market_Parameters)` |
| `scanner` | `get_candidates`（第 1879 行） | `Candidate_List = f(Active_Universe, MarketState_Snapshot, Market_Context, Scanner_Parameters, Day_Trade_Map)` |
| `intraday` | `get_signal_context`（第 2334 行）、`calculate_signal_context`（第 1778 行） | `Signal_Result = f(Trade_Event_Sequence, Market_Context, Candidate, Intraday_Parameters, Position)` |
| `trading` | `evaluate_trading_decision`（第 2980 行）、`execute_allowed_decision`（第 3871 行） | `Trade_Decision = f(Signal_Context, Atomic_MarketState, Account_State, Trading_Parameters)`；`Position = f(CTS_Fill, Trading_Parameters)` |

## 模組邊界

- **外部 I/O 只在 `api_gateway`。** market／scanner／intraday 不建立連線、不抓行情，只處理呼叫端給的 Snapshot（各檔 docstring 的「資料邊界」）。`get_quote()`、`get_quotes()`、`get_market_state_snapshot()` 只讀記憶體，不發 HTTP（`api_gateway_v2_7.py` docstring 第 5 點）。
- **Trading 是唯一決定能否送單的地方。** Intraday 只產生訊號，不下單、不決定倉位（`intraday_v2_1.py` docstring）。
- **Runtime 不寫策略公式，也不碰 Tk；** GUI 不持有 Runtime／Worker 實作（`runtime_v4_1.py`、`gui_v5_5.py` docstring）。
- `api_gateway` 有 `LIVE`／`OFFLINE` 兩種模式（約第 790–802 行），非 LIVE 時 `ReplayStore` 會落盤，供重播驗證訊號可重現。

## 時間與資料新鮮度

- 行情來源時間只能用 Fugle `event_time`／serial。`received_at`、`fetched_at` 只能作接收或診斷資訊，不能冒充來源時間（`scanner_v2_8.py` docstring）。
- MarketState 的 generation 與 Quote Sequence 只由已接受的 Trade Event 推進；Books（五檔）獨立更新最佳買賣價，不產生成交事件（`api_gateway_v2_7.py` docstring 第 6–7 點）。
- Scanner 每輪只用一次 Atomic Snapshot，計算期間到達的新行情留到下一輪。候選快照、市場許可快照各自帶身分、來源時間、交易日與 TTL（`params_v2_0.md`「快照生命週期」）。
- REST 快照使用成功取得該批資料的 `snapshot_acquired_at`；快取或降級回退不重設時間，以免延長資料壽命。

## Runtime 與背景 Worker

`TradingSystemRuntime`（`runtime_v4_1.py` 第 2510 行）保存共享狀態，功能分給 `RuntimeJournalComponent`、`RuntimePositionComponent`、`RuntimeMarketScannerComponent`、`RuntimeIntradayComponent`、`RuntimeExecutionComponent`。`WorkerCoordinator`（第 4845 行）在 `start()` 只啟動三條 daemon 執行緒（約第 4873–4884 行）：

| 執行緒 | 迴圈 | 工作 |
|---|---|---|
| `MarketScannerWorker` | `_market_loop`（第 5076 行） | 每秒或收到通知時套用 Fugle 訂閱；處理市場／Scanner 掃描請求 |
| `TradingSystemWorker` | `_trading_loop`（第 5145 行） | 初始化 COM 與 Gateway；處理 GUI 指令、CTS 回呼、`run_trading_cycle`；無事件且 CTS 未連線時閒置等待 |
| `StreamHealthWorker` | `_stream_loop`（第 5013 行） | 每秒維護 WebSocket 健康；檢查持倉股票的行情活性，若價格觸及緊急停損或策略停損，把 SELL 訊號放進 `_rest_emergency_queue`，由下一輪 `run_trading_cycle` 優先處理 |

`run_trading_cycle` 的開頭依序處理：待套用的持倉設定 → REST 緊急賣出佇列（每輪最多 10 筆）→ CTS 回呼佇列（每輪最多 256 筆）。一般訊號由 `RuntimeIntradayComponent.process`（`runtime_v4_1.py` 第 1952 行）產生，排列順序是先持倉（P0，Position Monitor）、再候選（P1，Candidate Entry），見約第 1969–1975 行；P0／P1 的定義在 `intraday_v2_1.py` 第 2659–2660 行。

`runtime_v4_1.py` docstring 列出的執行緒規則必須遵守：GUI 主執行緒只建立物件、不做外部工作；Gateway lazy initialization；CTS／Gateway 工作只能在指定 Worker 執行；`runtime.snapshot()` 必須是純記憶體讀取；GUI Snapshot Queue 不得形成 feedback loop，且每輪處理量有上限；Runtime 不讀 APIGateway／MarketState 私有欄位。

## 落盤位置

都在程式所在資料夾下，未納入版本控制：

| 路徑 | 內容 | 來源 |
|---|---|---|
| `execution_logs/operations_<交易日>.jsonl` | 統一的執行、交易、異常紀錄（執行、報表、流程、錯誤四種路徑都指向同一檔） | `RuntimeJournalComponent`（`runtime_v4_1.py` 第 582、704–717 行） |
| `execution_logs/` 內的 CTS 異常 log | CTS 異常獨立落盤及輪替 | `CTSClient.configure_anomaly_log`（`api_gateway_v2_7.py` 第 2049、2788 行） |
| `gui_parameters/latest.json`、`gui_parameters/history/parameters_*.json` | 保存的參數 | `ConfigStore`（`params_v1_9.py` 第 1113 行） |
| `api_replay/` | APIGateway replay 資料 | `runtime_v4_1.py` 第 1574 行、`market_v1_6.py --replay-dir` |
