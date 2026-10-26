# 交易邏輯

本頁說明買賣判斷在程式中的實際位置。人讀版的完整說明在 `Momentum Scalping Chinese Instruction Manual`；它和 `params_v2_0.md` 都**不是**參數數值的來源，數值以各 `*Parameters` dataclass（`TradingParameters` 在 `trading_v3_9.py` 第 245 行、`IntradayParameters` 在 `intraday_v2_1.py` 第 167 行等）與 GUI 目前生效值為準。

## 三層責任：候選 ≠ 訊號 ≠ 下單

1. **Scanner** 只決定「值得持續監控」的候選池，可以保留當日漲幅 8% 以上的股票。
2. **Intraday** 判斷 Momentum／Trend 是否形成合法 ENTRY 或 EXIT。
3. **Trading** 才決定能不能真的送單，所有必要資料缺失、狀態不明一律拒絕 BUY（fail-closed）。

看到候選池裡有 8%、9% 的股票，不代表買進上限失效。要查的是那檔股票是否在 7% 以前形成合法 ENTRY，以及被哪個 Trading gate 擋下。

## 進場：Intraday 狀態機

`_dual_strategy`（`intraday_v2_1.py` 第 1450 行起，狀態轉換約在第 1600–1735 行）對同一批 K 棒平行跑兩條獨立狀態機：

- **Momentum**：有效突破後進入 `INITIAL_BREAKOUT`（量與振幅不足時則為 `PERSISTENT_MOMENTUM_START`），延續中為 `MOMENTUM_RUN`，尚未回踩且仍在 VWAP 上方的延續可產生 `MOMENTUM_CONTINUATION`。第一次 1 分鐘動能轉負時，若回檔量能夠小且仍在 VWAP 上方，進入 `FIRST_PULLBACK`，否則為 `MOMENTUM_DECAY`。之後帶量突破回踩高點則為 `REBREAK`（進場類型 `FIRST_PULLBACK_REBREAK`），停損上移到回踩低點下方；任何時候跌破停損，或回踩中跌破 VWAP，都會變成 `STRUCTURE_BROKEN`（約第 1640–1680 行）。
- **Trend**：上升結構成形時為 `TREND_CONFIRMED`（產生 `TREND_INITIAL_ENTRY`）。低點回測快速 EMA 或 VWAP 且回檔量小時進入 `PULLBACK`；之後收盤突破回踩高點、仍在 VWAP 上方且 EMA5 大於 EMA10 並向上，則為 `TREND_RESUME`（產生同名進場），下一根 K 棒轉為 `TREND_RUN`。任何時候跌破停損或 EMA5 跌破 EMA10，都會變成 `TREND_BROKEN`，結構重新成形後可回到 `TREND_CONFIRMED`（約第 1688–1731 行）。

均線是 EMA5／EMA10（`ema_slow_period: int = 10`，第 174 行），但輸出欄位仍叫 `ema20`（第 1734 行 `ema20=slow`），出場判斷也讀 `metrics["ema20"]`。改名前要搜尋所有讀取這個 key 的地方，包含 GUI 與 Runtime。

Position 持倉的 EXIT 走 P0 路徑，不依賴 Candidate List；即使股票已被候選池淘汰或候選資料過期，持倉仍會被評估出場（`intraday_v2_1.py` docstring 第 6 點）。

## 出場：成交後證據與出場階段

出場判斷（`intraday_v2_1.py` 約第 1935–2030 行）只使用**成交時間之後**的 K 棒與行情（`_post_entry_exit_range`、`_post_fill_evidence`，第 1323、1395 行），避免剛買進就因為買進前的舊條件被賣掉。判斷順序：

| 優先 | 階段 | 適用 | 條件概要 |
|---|---|---|---|
| 1 | `EMERGENCY_STOP` | 全部 | 成交後低點觸及緊急停損價 |
| 2 | `TIME_EXIT` | 全部 | 到達 `exit_time` 清倉時間 |
| 3 | `MOMENTUM_STRUCTURE_BREAK_FULL` | Momentum | 跌破策略停損或回踩低點；或出現 lower high＋lower low；或跌破 VWAP 且 1/3/5 分動能皆為負 |
| 4 | `MOMENTUM_DECAY_PARTIAL` | Momentum | 尚未減碼過，1/3 分動能皆為負，量能擴張不超過 `momentum_decay_volume_max`，振幅擴張小於 1；賣出比例為 `momentum_partial_exit_fraction` |
| 3 | `HIGHER_LOW_BREAK` | Trend | 跌破策略停損或最後有效 Higher Low |
| 4 | `EMA_TREND_BREAK` | Trend | EMA5 低於慢速 EMA 且成交後 EMA 轉空 |
| 5 | `MARKET_TREND_INVALIDATED` | Trend | 成交後市場許可轉為 PANIC／MARKET_WEAK 等 |
| 6 | `RS_FAILURE` | Trend | 相對強度跌破 `trend_rs_min` 且持續惡化 |
| — | `UNKNOWN_STRATEGY_STOP` | 無法辨識策略 | 跌破停損 |

自訂停利（`momentum_take_profit_pct`、`trend_take_profit_pct`，預設 0＝停用）以 CTS 實際成交均價計算報酬；只有在沒有其他全數出場、或只有部分減碼時才覆蓋，並改為全數賣出。持倉的 `strategy_type` 在買進時建立，出場依原策略判斷，Momentum 與 Trend 不共用出場邏輯。

## Trading gate（`evaluate_trading_decision`，第 2980 行）

BUY 的拒絕碼大致依序為：帳戶狀態不完整、無可執行訊號、價格無效、`MARKET_BLOCKED`、當沖資格不符或未知、`EXISTING_POSITION`、`DUPLICATE_OPEN_ORDER`、最大持倉數、每日交易次數、`DAILY_LOSS_LIMIT_REACHED`、`INSUFFICIENT_CASH`、缺少或無效的買賣價、`SPREAD_TOO_WIDE`、`SLIPPAGE_TOO_HIGH`、`CHASE_TOO_HIGH`、`EXECUTION_FRICTION_TOO_HIGH`、`MAX_BUY_PRICE_EXCEEDED`、`POSITION_SIZE_ZERO`。拒絕碼與中文原因的對照表是 `REJECTION_LABELS`（`trading_v3_9.py` 第 189 行）。

**當日漲幅上限**由 `_day_change_gate`（第 2150 行）負責，兩策略共用：用最新可執行價相對昨收計算，`change >= max_entry_day_change_pct`（預設 7.0，第 265 行；設 0 停用）就拒絕，拒絕碼為 `BUY_DAY_CHANGE_LIMIT`；缺少昨收時是 `BUY_DAY_REFERENCE_MISSING`。注意程式用 `>=`，剛好 7% 也會被拒絕，而說明書的寫法是「不得高於 7%」。

## 送單前重新驗證

- **BUY**：`revalidate_buy_before_order`（第 2337 行）用單一份凍結的 MarketState atomic snapshot 重驗，price／bid／ask／event_time／serial 必須都來自同一份；不呼叫 Scanner、不發 HTTP。另有 `_entry_momentum_revalidation`（第 2167 行）與 `_entry_wave_extension_revalidation`（第 2234 行）：最新可執行價相對 Wave anchor 延伸過高時，以 `BUY_REVALIDATION_WAVE_EXTENSION_TOO_HIGH` 拒絕。
- **SELL**：`revalidate_sell_before_order`（第 2607 行）一樣讀最新 MarketState，但**不因 stale／spread 阻擋既有風控 EXIT**。賣價來源由 `resolve_executable_sell_quote`（第 3672 行）依序嘗試 Atomic、REST、Gateway 與有效快取。SELL 的檢查重點改為：確實有持倉、可賣數量正確、沒有會造成超賣的未完成委託。

## 送單與成交

`execute_allowed_decision`（第 3871 行）負責實際送單，主要結果碼有 `BUY_REVALIDATION_REJECTED`、`CTS_HEALTH_NOT_READY`、`PRE_SUBMIT_REJECTED`、`STATUS_UNKNOWN`、`SUBMITTED`、`PARTIALLY_FILLED`、`FILLED`、`PENDING_RECONCILIATION` 等。

- 自動與手動的最終 BUY／SELL 都使用市價單（CTS 市價代碼 4、價格字串 0，`params_v2_0.md` 開頭說明）。
- 成交後由 `build_position_from_fill`（第 2003 行）用 CTS 實際成交均價建立 `entry_price` 與停損價，絕不以 Intraday 的 `signal_price` 當成本。
- `STATUS_UNKNOWN` 的委託會保留委託鎖與資金預留；在查單、查成交、查庫存證明原委託不存在之前，不得重送。
- CTS 庫存回覆若 timeout、例外、空白或解析失敗，保留最後有效庫存並標示 stale，只有明確成功且零筆才清空。

## 時間清倉與手動單

- `maintain_time_exit_orders`（第 3750 行）在清倉時間後撤銷未成交的系統買單、追蹤系統賣單，**不新增替代單**；狀態為 `STATUS_UNKNOWN`、送單中或撤單中的委託不處理。
- 手動單走 `evaluate_manual_decision`（第 3406 行）：不經策略、候選池或類股判斷，只做帳戶檢查後市價送單。手動 BUY 依資金比例與股數上限換算成整張，已有同股持倉時不重複建倉；手動 SELL 不得超過券商最新庫存，已有未結賣單時不能再送，未滿一張的零股只顯示不賣（`params_v2_0.md`）。

## 修改時注意

- 新增 BUY gate 時預設 fail-closed，並確認它**不會**套用到 SELL 路徑。
- 改出場條件時，維持「只用成交後證據」與「依原策略出場」兩個前提；`intraday_v2_1.py --self-test` 有斷言 `EMERGENCY_STOP` 與 `MOMENTUM_DECAY_PARTIAL` 的行為（約第 2616–2625 行）。
- 拒絕碼會顯示在 GUI 並寫入 `execution_logs`，GUI 依拒絕碼配對同一訊號的交易結果。改名時要一起更新 GUI 與對照表。
