# -*- coding: utf-8 -*-
"""
fubon_probe.py - 富邦新一代 API 行情唯讀探測工具

用途
----
在決定是否以富邦行情錄製「完整重播逐筆」資料之前，實測文件沒有寫清楚的限制：

Q1. WebSocket 訂閱數如何計算（頻道 × 股票各算一個？）、上限是否依帳號共用。
Q2. REST intraday/trades 的 limit 上限、每檔需要幾頁、收盤後資料保留多久、
    是否有缺 bid/ask/volume 的列，以及全市場補抓需要多久。
Q3. 盤中 books 每秒推送量與每日資料量。
Q4. Speed／Normal 模式可用頻道（SDK adapter 已禁止 Speed 訂閱 aggregates／candles，
    本工具只記錄實際使用的模式）。
另附：snapshot type 代碼、指數代號、分 K 與日 K 的 volume 單位、與 Fugle 逐筆是否一致。

檔案邊界
--------
1. 只呼叫行情 API（sdk.marketdata 之 REST 與 WebSocket），以及登入／登出。
2. 不碰下單、帳務、期權與任何委託回呼；不保存逐筆原始資料，只保存統計與少量樣本。
3. 身分證字號、密碼、API Key、憑證路徑與憑證密碼不寫入 stdout 或報告；
   登入結果只記錄帳號數量。
4. 遇到 429 立即停止該探測項目並寫入原因，不等待重試；WebSocket 只開一條連線、不自動重連。
5. 本工具不屬於 loader 掃描的核心模組前綴，不影響系統實際載入的程式。

執行環境
--------
正式探測需在已安裝 fubon_neo 的 .venv 執行（SDK 支援 Python 3.8–3.13）：
    .venv/bin/python fubon_probe_v1_0.py                              # 14:35 後：REST 項目（需含 14:30 盤後定價）
    .venv/bin/python fubon_probe_v1_0.py --probes snapshot --ws       # 盤中 09:00–13:30：只測 WebSocket
    .venv/bin/python fubon_probe_v1_0.py --probes snapshot,rest-trades   # 晚間及隔日盤前：測保留時間
    .venv/bin/python fubon_probe_v1_0.py --probes snapshot --ws --ws-symbols 0 --ws-indices IX0001 IX0043   # 盤中：只測指數頻道
盤中執行 REST 項目時 quote 與翻頁不同時間點，完整性比對無效。
憑證資訊由環境變數提供：FUBON_PERSONAL_ID、FUBON_CERT_PATH、FUBON_CERT_PASSWORD（選填），
以及 FUBON_API_KEY（選填）；建議不要設定 FUBON_PASSWORD，改由 getpass 詢問，避免密碼留在 shell 歷史。
FUGLE_MARKETDATA_API_KEY 存在時另做 Fugle 逐筆比對。

CLI
---
python fubon_probe.py --self-test      # 完全離線，不需 SDK
python fubon_probe.py --self-test --json
"""

# 中文重點更新：首版唯讀探測；REST 分頁以 quote.total 驗證完整性，WebSocket 單連線量測訂閱上限與推送量，報告去除憑證資訊。
# 中文重點更新：補抓估算改為在 Active Universe 與全市場排名各自等距取樣、以平均頁數外推；原本取前段樣本且其餘股票上限用樣本最小頁數，遇到低筆數樣本時上下限一起塌成每檔 1 頁而嚴重低估。
# 中文重點更新：WebSocket 可另外訂閱 indices 頻道（--ws-indices），確認 Speed 模式能否錄製盤中指數；指數先於股票訂閱，不受訂閱上限測試影響。

from __future__ import annotations

import argparse
import getpass
import json
import math
import os
import re
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import deque
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple


TAIPEI_TZ = timezone(timedelta(hours=8))
AFTER_HOURS_SERIAL = 99999999
# 盤後定價交易在 14:30 撮合；收盤集合競價（含延後收盤）都早於 14:00。
AFTER_HOURS_START_SECONDS = 14 * 3600
SESSION_START_SECONDS = 9 * 3600
SESSION_END_SECONDS = 13 * 3600 + 30 * 60
# 富邦文件上限的八成，保留給同帳號其他程式。
BUDGET_PER_MINUTE = {"intraday": 240, "snapshot": 240, "historical": 48, "fugle": 50}
LIMIT_CANDIDATES = (100, 500, 1000, 5000, 10000, 50000)
UNIVERSE_PATTERN = re.compile(r"[1-9]\d{3}")
DEFAULT_REPORT_DIR = "execution_logs"


class ProbeStop(Exception):
    """探測項目必須停止（429 或不可重試的錯誤）。"""

    def __init__(self, reason: str, *, status: Optional[int] = None, detail: str = "") -> None:
        super().__init__(f"{reason} status={status} {detail}".strip())
        self.reason = reason
        self.status = status
        self.detail = detail


# =============================================================================
# 共用工具
# =============================================================================


def _now() -> datetime:
    return datetime.now(TAIPEI_TZ)


def _to_int(value: Any) -> Optional[int]:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def seconds_of_day(epoch_us: int) -> int:
    moment = datetime.fromtimestamp(epoch_us / 1_000_000, TAIPEI_TZ)
    return moment.hour * 3600 + moment.minute * 60 + moment.second


def in_regular_session(moment: datetime) -> bool:
    local = moment.astimezone(TAIPEI_TZ)
    seconds = local.hour * 3600 + local.minute * 60 + local.second
    return local.weekday() < 5 and SESSION_START_SECONDS <= seconds <= SESSION_END_SECONDS


def is_after_hours(row: Mapping[str, Any]) -> bool:
    if _to_int(row.get("serial")) == AFTER_HOURS_SERIAL:
        return True
    stamp = _to_int(row.get("time"))
    return stamp is not None and seconds_of_day(stamp) >= AFTER_HOURS_START_SECONDS


class Scrubber:
    """把憑證字串從任何輸出中換掉；過短字串不處理，避免誤換一般內容。"""

    def __init__(self, secrets: Iterable[Optional[str]]) -> None:
        values = {str(item) for item in secrets if item and len(str(item)) >= 4}
        self._secrets = sorted(values, key=len, reverse=True)

    def text(self, value: Any) -> str:
        output = str(value)
        for secret in self._secrets:
            output = output.replace(secret, "***")
        return output

    def payload(self, value: Any) -> Any:
        """只替換字串；數字原樣保留，避免數字密碼把 serial 等數值改壞。"""
        if isinstance(value, str):
            return self.text(value)
        if isinstance(value, Mapping):
            return {self.text(key): self.payload(item) for key, item in value.items()}
        if isinstance(value, set):
            return [self.payload(item) for item in sorted(value, key=str)]
        if isinstance(value, (list, tuple)):
            return [self.payload(item) for item in value]
        if value is None or isinstance(value, (bool, int, float)):
            return value
        return self.text(value)


class RateBudget:
    """同一類別共用的滑動視窗配額；clock／sleep 可注入以便離線測試。"""

    def __init__(self, limits: Mapping[str, int], *, clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep, window: float = 60.0) -> None:
        self._limits = dict(limits)
        self._calls: Dict[str, deque] = {key: deque() for key in limits}
        self._clock = clock
        self._sleep = sleep
        self._window = window
        self.counts: Dict[str, int] = {key: 0 for key in limits}

    def acquire(self, bucket: str) -> None:
        calls = self._calls[bucket]
        while True:
            now = self._clock()
            while calls and now - calls[0] >= self._window:
                calls.popleft()
            if len(calls) < self._limits[bucket]:
                calls.append(now)
                self.counts[bucket] += 1
                return
            self._sleep(self._window - (now - calls[0]) + 0.01)


def call_with_timeout(function: Callable[[], Any], timeout: float) -> Any:
    """SDK 的 requests.get 沒有逾時，以 daemon 執行緒包住，逾時即放棄該呼叫。"""
    box: Dict[str, Any] = {}

    def run() -> None:
        try:
            box["value"] = function()
        except BaseException as exc:  # noqa: BLE001 - 原樣交回呼叫端判斷
            box["error"] = exc

    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    worker.join(timeout)
    if worker.is_alive():
        raise ProbeStop("TIMEOUT", detail=f"{timeout:.0f} 秒內未回應")
    if "error" in box:
        raise box["error"]
    return box.get("value")


class RestProbeClient:
    """把 REST 呼叫統一套上配額、逾時與 429 停止規則。"""

    def __init__(self, stock: Any, budget: RateBudget, *, timeout: float = 20.0) -> None:
        self._stock = stock
        self._budget = budget
        self._timeout = timeout

    def call(self, bucket: str, path: str, **params: Any) -> Any:
        group, method = path.split(".")
        function = getattr(getattr(self._stock, group), method)
        self._budget.acquire(bucket)
        try:
            return call_with_timeout(lambda: function(**params), self._timeout)
        except ProbeStop:
            raise
        except Exception as exc:  # noqa: BLE001 - SDK 例外型別依版本不同
            status = _to_int(getattr(exc, "status_code", None))
            detail = str(getattr(exc, "response_text", "") or exc)[:300]
            if status == 429:
                raise ProbeStop("RATE_LIMITED", status=status, detail=detail) from exc
            raise ProbeStop("HTTP_ERROR", status=status, detail=detail) from exc


def try_call(client: RestProbeClient, bucket: str, path: str, **params: Any) -> Tuple[Any, Optional[Dict[str, Any]]]:
    """回傳（資料, 錯誤）；429 仍往外丟，讓整個探測項目停止。"""
    try:
        return client.call(bucket, path, **params), None
    except ProbeStop as exc:
        if exc.reason == "RATE_LIMITED":
            raise
        return None, {"reason": exc.reason, "status": exc.status, "detail": exc.detail}


# =============================================================================
# 可離線驗證的純計算
# =============================================================================


def trade_key(row: Mapping[str, Any]) -> Tuple[Optional[int], Optional[int]]:
    return _to_int(row.get("serial")), _to_int(row.get("time"))


def page_trades(fetch: Callable[[int, int], List[Mapping[str, Any]]], page_size: int,
                max_pages: int, *, stop_on_short: bool = True) -> Dict[str, Any]:
    """依 offset 翻頁；以 serial+time 去重，伺服器忽略 offset 時立即停止。

    stop_on_short=False 用於單頁上限未知的來源：短頁不代表結束，翻到空頁為止。
    """
    rows: Dict[Tuple[Optional[int], Optional[int]], Mapping[str, Any]] = {}
    offset = 0
    pages = 0
    duplicates = 0
    previous_first = None
    stop_reason = "PAGE_CAP"
    while pages < max_pages:
        data = list(fetch(offset, page_size) or [])
        pages += 1
        if not data:
            stop_reason = "EMPTY_PAGE"
            break
        first = trade_key(data[0])
        if previous_first is not None and first == previous_first:
            stop_reason = "OFFSET_IGNORED"
            break
        previous_first = first
        for row in data:
            key = trade_key(row)
            if key in rows:
                duplicates += 1
            rows[key] = row
        if stop_on_short and len(data) < page_size:
            stop_reason = "SHORT_PAGE"
            break
        offset += len(data)
    return {"rows": list(rows.values()), "pages": pages, "duplicates": duplicates,
            "stop_reason": stop_reason}


def infer_max_limit(observations: Sequence[Mapping[str, Any]], total_transactions: Optional[int]) -> Dict[str, Any]:
    """由遞增 limit 的回傳筆數推論伺服器單頁上限。"""
    largest_ok = None
    for item in observations:
        requested, returned = item.get("limit"), item.get("returned")
        if item.get("error") or returned is None:
            continue
        if returned >= requested:
            largest_ok = requested
            continue
        if total_transactions is not None and returned >= total_transactions:
            return {"max_limit": None, "basis": "整檔逐筆少於 limit，無法判定上限", "largest_full_page": largest_ok}
        return {"max_limit": returned, "basis": f"要求 {requested} 只回 {returned}", "largest_full_page": largest_ok}
    return {"max_limit": None, "basis": "所有測試值都回滿", "largest_full_page": largest_ok}


def trade_stats(rows: Sequence[Mapping[str, Any]], quote_total: Optional[Mapping[str, Any]]) -> Dict[str, Any]:
    ordered = sorted(rows, key=lambda row: (_to_int(row.get("time")) or 0, _to_int(row.get("serial")) or 0))
    regular = [row for row in ordered if not is_after_hours(row)]
    serials = [_to_int(row.get("serial")) for row in regular]
    total_tx = _to_int((quote_total or {}).get("transaction"))
    total_volume = _to_int((quote_total or {}).get("tradeVolume"))
    size_all = sum(_to_int(row.get("size")) or 0 for row in ordered)
    size_regular = sum(_to_int(row.get("size")) or 0 for row in regular)
    return {
        "rows": len(ordered),
        "regular_rows": len(regular),
        "after_hours_rows": len(ordered) - len(regular),
        "missing_bid": sum(1 for row in ordered if row.get("bid") is None),
        "missing_ask": sum(1 for row in ordered if row.get("ask") is None),
        "missing_volume": sum(1 for row in ordered if row.get("volume") is None),
        "serial_increasing_with_time": all(a < b for a, b in zip(serials, serials[1:]) if a is not None and b is not None),
        "first_time": ordered[0].get("time") if ordered else None,
        "last_time": ordered[-1].get("time") if ordered else None,
        "quote_total_transaction": total_tx,
        "quote_total_trade_volume": total_volume,
        "transaction_match_all": total_tx == len(ordered) if total_tx is not None else None,
        "transaction_match_regular": total_tx == len(regular) if total_tx is not None else None,
        "size_sum_all": size_all,
        "size_sum_regular": size_regular,
        "volume_match_all": total_volume == size_all if total_volume is not None else None,
        "volume_match_regular": total_volume == size_regular if total_volume is not None else None,
    }


def spread_sample(ranked: Sequence[str], n: int) -> List[str]:
    """把排名切成 n 段，每段取中間那檔；排名本身依成交值排序，所以樣本涵蓋高、中、低流動性。"""
    if n <= 0:
        return []
    if n >= len(ranked):
        return list(ranked)
    return list(dict.fromkeys(ranked[int((index + 0.5) * len(ranked) / n)] for index in range(n)))


def estimate_backfill(sample_transactions: Sequence[int], universe_size: int, page_size: int,
                      per_minute: int) -> Dict[str, Any]:
    """樣本需為等距取樣（spread_sample），以樣本平均頁數乘以母體檔數外推。"""
    pages = [max(1, math.ceil(tx / page_size)) for tx in sample_transactions if tx is not None]
    if not pages or page_size <= 0 or per_minute <= 0:
        return {"available": False}
    mean_pages = sum(pages) / len(pages)
    # 每檔另加一次 quote 呼叫，用來核對 total.transaction。
    calls = math.ceil(mean_pages * universe_size) + universe_size
    return {
        "available": True,
        "sample_symbols": len(pages),
        "sample_pages": sum(pages),
        "pages_mean": round(mean_pages, 2),
        "pages_min": min(pages),
        "pages_max": max(pages),
        "universe_size": universe_size,
        "page_size": page_size,
        "calls": calls,
        "minutes": round(calls / per_minute, 1),
        "basis": f"等距取樣平均頁數 × 檔數，另加每檔 1 次 quote；以每分鐘 {per_minute} 次計，未含網路延遲",
    }


def volume_unit_ratios(minute_rows: Sequence[Mapping[str, Any]], daily_rows: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
    minute_sum: Dict[str, int] = {}
    minute_rows_per_day: Dict[str, int] = {}
    for row in minute_rows:
        day = str(row.get("date") or "")[:10]
        minute_sum[day] = minute_sum.get(day, 0) + (_to_int(row.get("volume")) or 0)
        minute_rows_per_day[day] = minute_rows_per_day.get(day, 0) + 1
    ratios = {}
    for row in daily_rows:
        day = str(row.get("date") or "")[:10]
        daily = _to_int(row.get("volume"))
        if day in minute_sum and minute_sum[day] and daily:
            ratios[day] = round(daily / minute_sum[day], 3)
    # 完整交易日約 270 根 1 分 K；筆數明顯偏少時比值不可信。
    return {"daily_over_minute_sum": ratios, "minute_rows_per_day": minute_rows_per_day,
            "consistent_with_1000": bool(ratios) and all(abs(value - 1000) / 1000 < 0.02 for value in ratios.values())}


def compare_trade_sets(fubon_rows: Sequence[Mapping[str, Any]], fugle_rows: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
    fubon = {_to_int(row.get("serial")): row for row in fubon_rows}
    fugle = {_to_int(row.get("serial")): row for row in fugle_rows}
    shared = sorted(set(fubon) & set(fugle), key=lambda item: item or 0)
    mismatched = []
    for serial in shared:
        a, b = fubon[serial], fugle[serial]
        diffs = [field for field in ("time", "price", "size", "volume", "bid", "ask") if a.get(field) != b.get(field)]
        if diffs:
            mismatched.append({"serial": serial, "fields": diffs})
    return {"fubon_rows": len(fubon), "fugle_rows": len(fugle), "shared_serials": len(shared),
            "only_fubon": len(set(fubon) - set(fugle)), "only_fugle": len(set(fugle) - set(fubon)),
            "mismatched_rows": len(mismatched), "mismatch_samples": mismatched[:5]}


def build_universe(snapshot_rows: Sequence[Mapping[str, Any]], limit: int) -> List[str]:
    rows = [row for row in snapshot_rows if UNIVERSE_PATTERN.fullmatch(str(row.get("symbol") or ""))]
    rows.sort(key=lambda row: (-(float(row.get("tradeValue") or 0)), -(float(row.get("tradeVolume") or 0)),
                               str(row.get("symbol"))))
    return [str(row["symbol"]) for row in rows[:limit]]


def _data_rows(payload: Any) -> List[Mapping[str, Any]]:
    rows = payload.get("data") if isinstance(payload, Mapping) else None
    return [row for row in rows if isinstance(row, Mapping)] if isinstance(rows, list) else []


# =============================================================================
# REST 探測項目
# =============================================================================


def probe_snapshot(client: RestProbeClient, context: Dict[str, Any], args: argparse.Namespace,
                   result: Dict[str, Any]) -> Dict[str, Any]:
    result.update({"answers": ["snapshot type 代碼", "Active Universe 來源"], "markets": {}})
    universe_rows: List[Mapping[str, Any]] = []
    for market in ("TSE", "OTC"):
        entry: Dict[str, Any] = {}
        result["markets"][market] = entry
        for type_code in ("ALLBUT0999", "ALLBUT099", "COMMONSTOCK"):
            payload, error = try_call(client, "snapshot", "snapshot.quotes", market=market, type=type_code)
            rows = _data_rows(payload)
            keys = sorted({key for row in rows for key in row})
            entry[type_code] = {"error": error, "rows": len(rows), "date": (payload or {}).get("date"),
                                "time": (payload or {}).get("time"), "row_keys": keys,
                                "trial_rows": sum(1 for row in rows if row.get("isTrial")),
                                "four_digit_rows": sum(1 for row in rows if UNIVERSE_PATTERN.fullmatch(str(row.get("symbol") or "")))}
            if type_code == "ALLBUT0999":
                universe_rows.extend(rows)
    context["market_ranking"] = build_universe(universe_rows, len(universe_rows))
    context["market_size"] = len(context["market_ranking"])
    universe = build_universe(universe_rows, args.universe_size)
    context["universe"] = universe
    # 樣本含指定股票，再補一檔中段流動性股票，觀察翻頁差異。
    if len(universe) > 1:
        context["sample_symbols"] = list(dict.fromkeys(list(args.symbols) + [universe[len(universe) // 2]]))
    result.update({"market_size": context["market_size"], "universe_size": len(universe),
                   "universe_head": universe[:10]})
    return result


def probe_reference(client: RestProbeClient, context: Dict[str, Any], args: argparse.Namespace,
                    result: Dict[str, Any]) -> Dict[str, Any]:
    result.update({"answers": ["當沖資格與注意／處置欄位", "指數代號"], "tickers": {}, "indices": {}})
    fields = ("date", "symbol", "name", "industry", "securityType", "referencePrice", "previousClose",
              "limitUpPrice", "limitDownPrice", "canDayTrade", "canBuyDayTrade", "isAttention",
              "isDisposition", "securityStatus", "boardLot")
    for symbol in context["sample_symbols"]:
        payload, error = try_call(client, "intraday", "intraday.ticker", symbol=symbol)
        result["tickers"][symbol] = {"error": error} if error else {key: (payload or {}).get(key) for key in fields}
    for exchange in ("TWSE", "TPEx"):
        payload, error = try_call(client, "intraday", "intraday.tickers", type="INDEX", exchange=exchange)
        rows = _data_rows(payload)
        matches = [row for row in rows if any(word in str(row.get("name") or "") for word in ("加權", "櫃買", "櫃檯"))]
        result["indices"][exchange] = {"error": error, "rows": len(rows), "name_matches": matches[:10]}
        if exchange == "TWSE":
            # 報酬指數名稱也含「加權」，優先取名稱完全相符者。
            exact = [row for row in matches if str(row.get("name") or "") == "發行量加權股價指數"]
            chosen = (exact or matches)[:1]
            if chosen:
                context["index_symbol"] = str(chosen[0].get("symbol"))
    return result


def _fetch_all_trades(client: RestProbeClient, symbol: str, page_size: int, max_pages: int) -> Dict[str, Any]:
    response_dates = set()

    def fetch(offset: int, limit: int) -> List[Mapping[str, Any]]:
        payload = client.call("intraday", "intraday.trades", symbol=symbol, offset=offset, limit=limit, sort="asc")
        if isinstance(payload, Mapping) and payload.get("date"):
            response_dates.add(str(payload["date"]))
        return _data_rows(payload)

    paged = page_trades(fetch, page_size, max_pages)
    paged["response_dates"] = sorted(response_dates)
    return paged


def probe_rest_trades(client: RestProbeClient, context: Dict[str, Any], args: argparse.Namespace,
                      result: Dict[str, Any]) -> Dict[str, Any]:
    result.update({"answers": ["Q2"], "today": _now().date().isoformat(),
                   "run_at": _now().isoformat(timespec="seconds"), "symbols": {}})
    heavy = context["sample_symbols"][0]
    observations: List[Dict[str, Any]] = []
    result["limit_probe"] = {"symbol": heavy, "observations": observations}
    for limit in LIMIT_CANDIDATES:
        payload, error = try_call(client, "intraday", "intraday.trades", symbol=heavy, offset=0, limit=limit, sort="asc")
        returned = len(_data_rows(payload)) if error is None else None
        observations.append({"limit": limit, "returned": returned, "error": error})
        if error is not None or (returned is not None and returned < limit):
            break
    quote, quote_error = try_call(client, "intraday", "intraday.quote", symbol=heavy)
    total = (quote or {}).get("total") if isinstance(quote, Mapping) else None
    inferred = infer_max_limit(observations, _to_int((total or {}).get("transaction")))
    page_size = inferred["max_limit"] or inferred["largest_full_page"] or LIMIT_CANDIDATES[0]
    result["limit_probe"].update({"inferred": inferred, "page_size_used": page_size})
    context["page_size"] = page_size
    for symbol in context["sample_symbols"]:
        entry: Dict[str, Any] = {}
        result["symbols"][symbol] = entry
        try:
            if symbol == heavy:
                symbol_quote, symbol_quote_error = quote, quote_error
            else:
                symbol_quote, symbol_quote_error = try_call(client, "intraday", "intraday.quote", symbol=symbol)
            # 先取 quote 再翻頁：盤中執行時兩者時間點不同，比對結果只在收盤後有效。
            quote_total = (symbol_quote or {}).get("total") if isinstance(symbol_quote, Mapping) else None
            entry.update({"quote_error": symbol_quote_error,
                          "quote_date": (symbol_quote or {}).get("date") if isinstance(symbol_quote, Mapping) else None})
            paged = _fetch_all_trades(client, symbol, page_size, args.page_cap)
            rows = paged.pop("rows")
            entry.update({**paged, "stats": trade_stats(rows, quote_total),
                          "samples": [rows[0], rows[-1]] if rows else []})
            if symbol == heavy:
                context["heavy_rows"] = rows
            trial, trial_error = try_call(client, "intraday", "intraday.trades", symbol=symbol, isTrial="true",
                                          limit=page_size)
            entry["trial_query"] = {"error": trial_error, "rows": len(_data_rows(trial))}
        except ProbeStop as exc:
            entry["stopped"] = {"reason": exc.reason, "status": exc.status, "detail": exc.detail}
            if exc.reason == "RATE_LIMITED":
                raise
    return result


def probe_backfill_estimate(client: RestProbeClient, context: Dict[str, Any], args: argparse.Namespace,
                            result: Dict[str, Any]) -> Dict[str, Any]:
    transactions: Dict[str, Optional[int]] = {}
    errors: Dict[str, Any] = {}
    result.update({"answers": ["Q2"], "errors": errors, "sample_transactions": transactions})
    page_size = context.get("page_size") or LIMIT_CANDIDATES[0]
    per_minute = BUDGET_PER_MINUTE["intraday"]
    for key, ranking in (("estimate_universe", context.get("universe") or []),
                         ("estimate_full_market", context.get("market_ranking") or [])):
        sample = spread_sample(ranking, args.estimate_n)
        for symbol in sample:
            if symbol in transactions or symbol in errors:
                continue
            payload, error = try_call(client, "intraday", "intraday.quote", symbol=symbol)
            if error:
                errors[symbol] = error
                continue
            transactions[symbol] = _to_int(((payload or {}).get("total") or {}).get("transaction"))
        values = [transactions[symbol] for symbol in sample if transactions.get(symbol) is not None]
        result[key] = estimate_backfill(values, len(ranking), page_size, per_minute)
    return result


def probe_historical(client: RestProbeClient, context: Dict[str, Any], args: argparse.Namespace,
                     result: Dict[str, Any]) -> Dict[str, Any]:
    symbol = context["sample_symbols"][0]
    today = _now().date()
    start, end = (today - timedelta(days=10)).isoformat(), (today - timedelta(days=1)).isoformat()
    result.update({"answers": ["分 K／日 K volume 單位", "分 K 起始日"], "symbol": symbol, "earliest": {}})
    daily, daily_error = try_call(client, "historical", "historical.candles", **{
        "symbol": symbol, "from": start, "to": end, "timeframe": "D", "fields": "open,high,low,close,volume", "sort": "asc"})
    daily_rows = _data_rows(daily)
    result["daily"] = {"range": [start, end], "error": daily_error, "rows": len(daily_rows)}
    # 只比對一個已收盤的完整交易日，避免多日分 K 回傳被截斷造成假的單位不符。
    check_day = str(daily_rows[-1].get("date") or "")[:10] if daily_rows else ""
    if check_day:
        minute, minute_error = try_call(client, "historical", "historical.candles", **{
            "symbol": symbol, "from": check_day, "to": check_day, "timeframe": "1",
            "fields": "open,high,low,close,volume", "sort": "asc"})
        result["minute"] = {"day": check_day, "error": minute_error, "rows": len(_data_rows(minute))}
        result["volume_units"] = volume_unit_ratios(_data_rows(minute), daily_rows)
    for day in ("2023-05-23", "2023-05-22"):
        payload, error = try_call(client, "historical", "historical.candles", **{
            "symbol": symbol, "from": day, "to": day, "timeframe": "1", "fields": "open,high,low,close,volume"})
        result["earliest"][day] = {"error": error, "rows": len(_data_rows(payload))}
    index_symbol = context.get("index_symbol")
    if index_symbol and check_day:
        payload, error = try_call(client, "historical", "historical.candles", **{
            "symbol": index_symbol, "from": check_day, "to": check_day, "timeframe": "1",
            "fields": "open,high,low,close,volume"})
        result["index_minute"] = {"symbol": index_symbol, "day": check_day, "error": error,
                                  "rows": len(_data_rows(payload))}
    return result


def probe_fugle_compare(client: RestProbeClient, context: Dict[str, Any], args: argparse.Namespace,
                        result: Dict[str, Any], budget: RateBudget) -> Dict[str, Any]:
    api_key = os.getenv("FUGLE_MARKETDATA_API_KEY") or os.getenv("FUGLE_MARKETDATA_API") or ""
    rows = context.get("heavy_rows")
    if not api_key:
        result["skipped"] = "未設定 FUGLE_MARKETDATA_API_KEY"
        return result
    if rows is None:
        result["skipped"] = "需要先執行 rest-trades"
        return result
    symbol = context["sample_symbols"][0]
    result.update({"answers": ["Fubon 與 Fugle serial／time 是否一致"], "symbol": symbol})

    def fetch(offset: int, limit: int) -> List[Mapping[str, Any]]:
        budget.acquire("fugle")
        query = urllib.parse.urlencode({"offset": offset, "limit": limit, "sort": "asc"})
        request = urllib.request.Request(
            f"https://api.fugle.tw/marketdata/v1.0/stock/intraday/trades/{symbol}?{query}",
            headers={"X-API-KEY": api_key})
        try:
            with urllib.request.urlopen(request, timeout=20) as response:
                return _data_rows(json.load(response))
        except urllib.error.HTTPError as exc:
            raise ProbeStop("RATE_LIMITED" if exc.code == 429 else "HTTP_ERROR", status=exc.code) from exc

    # Fugle 單頁上限未知，短頁不視為結束。
    paged = page_trades(fetch, context.get("page_size") or LIMIT_CANDIDATES[0], args.page_cap, stop_on_short=False)
    result.update({"fugle_pages": paged["pages"], "fugle_stop_reason": paged["stop_reason"],
                   "comparison": compare_trade_sets(rows, paged["rows"])})
    return result


# =============================================================================
# WebSocket 探測（單一連線、不自動重連）
# =============================================================================


class WsRecorder:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.acks = {"trades": 0, "books": 0, "indices": 0, "other": 0}
        self.errors: List[Dict[str, Any]] = []
        self.events: Dict[str, int] = {}
        self.window_started: Optional[float] = None
        self.data: Dict[str, Dict[str, Any]] = {}
        self.disconnects: List[Any] = []

    def on_message(self, raw: Any) -> None:
        try:
            message = json.loads(raw) if isinstance(raw, (str, bytes)) else raw
        except ValueError:
            return
        if not isinstance(message, Mapping):
            return
        event = str(message.get("event") or "")
        with self.lock:
            self.events[event] = self.events.get(event, 0) + 1
            if event == "subscribed":
                rows = message.get("data")
                for row in rows if isinstance(rows, list) else [rows]:
                    channel = str((row or {}).get("channel") or "other")
                    self.acks[channel if channel in self.acks else "other"] += 1
            elif event == "error":
                self.errors.append({"at": _now().isoformat(timespec="milliseconds"),
                                    "acks_before": dict(self.acks), "payload": message.get("data")})
            elif event == "data":
                channel = str(message.get("channel") or "unknown")
                body = message.get("data") if isinstance(message.get("data"), Mapping) else {}
                stats = self.data.setdefault(channel, {"messages": 0, "bytes": 0, "trial": 0, "window_messages": 0,
                                                       "window_bytes": 0, "symbols": {}, "keys": set(), "samples": []})
                size = len(raw) if isinstance(raw, (str, bytes)) else len(json.dumps(message))
                stats["messages"] += 1
                stats["bytes"] += size
                stats["trial"] += 1 if body.get("isTrial") else 0
                stats["keys"].update(body.keys())
                symbol = str(body.get("symbol") or "")
                stats["symbols"][symbol] = stats["symbols"].get(symbol, 0) + 1
                if self.window_started is not None:
                    stats["window_messages"] += 1
                    stats["window_bytes"] += size
                if len(stats["samples"]) < 2:
                    stats["samples"].append(body)

    def summary(self, window_seconds: float) -> Dict[str, Any]:
        with self.lock:
            channels = {}
            for channel, stats in self.data.items():
                per_symbol = sorted(stats["symbols"].values())
                rate = stats["window_bytes"] / window_seconds if window_seconds > 0 else None
                acked = self.acks.get(channel, 0)
                channels[channel] = {
                    "acked_symbols": acked,
                    "messages": stats["messages"], "bytes": stats["bytes"], "trial_messages": stats["trial"],
                    "window_messages": stats["window_messages"], "window_bytes": stats["window_bytes"],
                    "window_bytes_per_second": round(rate, 1) if rate is not None else None,
                    # 4.5 小時盤中，以該頻道實際確認的訂閱檔數等比放大；短視窗只能粗估。
                    "session_bytes_estimate_per_500_symbols": (round(rate * 16200 * 500 / acked)
                                                              if rate and acked else None),
                    "symbols_with_data": len(per_symbol),
                    "per_symbol_messages_median": per_symbol[len(per_symbol) // 2] if per_symbol else None,
                    "per_symbol_messages_max": per_symbol[-1] if per_symbol else None,
                    "data_keys": sorted(stats["keys"]), "samples": stats["samples"],
                }
            return {"acks": dict(self.acks), "events": dict(self.events), "errors": self.errors[:20],
                    "error_count": len(self.errors), "disconnects": self.disconnects, "channels": channels}


def ws_subscription_plan(symbols: Sequence[str], indices: Sequence[str], batch: int) -> List[Tuple[str, List[str]]]:
    """指數先訂閱，避免股票訂閱撞到上限後指數頻道沒有機會被測到。"""
    plan: List[Tuple[str, List[str]]] = [("indices", list(indices))] if indices else []
    for channel in ("trades", "books"):
        plan.extend((channel, list(symbols[index:index + batch])) for index in range(0, len(symbols), batch))
    return plan


def probe_ws(sdk: Any, mode: Any, context: Dict[str, Any], args: argparse.Namespace,
             result: Dict[str, Any]) -> Dict[str, Any]:
    started = _now()
    symbols = (context.get("universe") or [])[: args.ws_symbols]
    indices = list(args.ws_indices)
    result.update({"answers": ["Q1", "Q3", "Q4"], "mode": getattr(mode, "value", str(mode)),
                   "run_at": started.isoformat(timespec="seconds"),
                   "in_regular_session": in_regular_session(started),
                   "per_account_limit": "未測：單一連線無法判定是否與同帳號其他程式共用",
                   "requested_symbols": len(symbols), "requested_indices": indices,
                   "rate_basis": f"{args.ws_seconds:.0f} 秒視窗、成交值前 {len(symbols)} 檔放大成全日，只是粗估"})
    if not symbols and not indices:
        result["skipped"] = "需要先執行 snapshot 取得 Active Universe，或指定 --ws-indices"
        return result
    recorder = WsRecorder()
    stock = sdk.marketdata.websocket_client.stock
    stock.on("message", recorder.on_message)
    stock.on("disconnect", lambda *items: recorder.disconnects.append([str(item) for item in items]))
    try:
        call_with_timeout(stock.connect, 20)
        for channel, batch in ws_subscription_plan(symbols, indices, args.ws_batch):
            stock.subscribe({"channel": channel, "symbols": batch})
            time.sleep(0.5)
            if recorder.errors:
                break
        time.sleep(2.0)
        recorder.window_started = time.monotonic()
        time.sleep(args.ws_seconds)
        window = time.monotonic() - recorder.window_started
    finally:
        try:
            call_with_timeout(stock.disconnect, 10)
        except Exception as exc:  # noqa: BLE001 - 只記錄，不影響報告輸出
            result["disconnect_error"] = str(exc)
    acks_total = sum(recorder.acks.values())
    result.update(recorder.summary(window))
    result["window_seconds"] = round(window, 1)
    if indices:
        messages = result["channels"].get("indices", {}).get("messages", 0)
        # 確認數與資料兩者都要有，才算 Speed 模式可錄指數。
        result["indices_check"] = {"requested": len(indices), "acked": recorder.acks["indices"],
                                   "data_messages": messages,
                                   "ok": recorder.acks["indices"] == len(indices) and messages > 0}
    first_error = recorder.errors[0] if recorder.errors else None
    result["interpretation"] = (
        f"第一個 error 出現前已確認 {sum(first_error['acks_before'].values())} 個訂閱；"
        "若約為 300 且 trades＋books 合計，代表訂閱數按頻道×股票計算"
        if first_error else f"共確認 {acks_total} 個訂閱且無 error；上限高於此數或不按頻道×股票計算"
        if symbols else "只訂閱指數，未測訂閱上限")
    if not result["in_regular_session"]:
        result["rate_note"] = "非 09:00–13:30 盤中執行：推送量與資料量估計無效，只有訂閱上限結果可用"
    return result


# =============================================================================
# 登入與執行
# =============================================================================


def load_credentials() -> Dict[str, Optional[str]]:
    personal_id = os.getenv("FUBON_PERSONAL_ID") or ""
    cert_path = os.getenv("FUBON_CERT_PATH") or ""
    if not personal_id or not cert_path:
        raise SystemExit("缺少環境變數 FUBON_PERSONAL_ID 或 FUBON_CERT_PATH")
    api_key = os.getenv("FUBON_API_KEY") or None
    password = os.getenv("FUBON_PASSWORD") or None
    if not api_key and not password:
        if not sys.stdin.isatty():
            raise SystemExit("缺少 FUBON_API_KEY／FUBON_PASSWORD，且非互動終端機無法詢問密碼")
        password = getpass.getpass("富邦登入密碼：")
    return {"personal_id": personal_id, "cert_path": cert_path, "cert_password": os.getenv("FUBON_CERT_PASSWORD") or None,
            "api_key": api_key, "password": password}


def run_probes(args: argparse.Namespace) -> Tuple[Dict[str, Any], Scrubber, int]:
    try:
        from fubon_neo.sdk import FubonSDK, Mode
    except ImportError as exc:
        raise SystemExit(f"無法載入 fubon_neo（{exc}）；請改用 .venv/bin/python 執行，SDK 不支援 Python 3.14") from exc
    credentials = load_credentials()
    fugle_key = os.getenv("FUGLE_MARKETDATA_API_KEY") or os.getenv("FUGLE_MARKETDATA_API")
    scrubber = Scrubber([*credentials.values(), fugle_key])
    report: Dict[str, Any] = {"tool": Path(__file__).name, "started_at": _now().isoformat(timespec="seconds"),
                              "read_only": True, "probes": {}}
    sdk = FubonSDK()
    exit_code = 0
    try:
        if credentials["api_key"]:
            login = sdk.apikey_login(credentials["personal_id"], credentials["api_key"],
                                     credentials["cert_path"], credentials["cert_password"])
        else:
            login = sdk.login(credentials["personal_id"], credentials["password"],
                              credentials["cert_path"], credentials["cert_password"])
        if not getattr(login, "is_success", False):
            report["login"] = {"ok": False, "message": scrubber.text(getattr(login, "message", ""))}
            return report, scrubber, 2
        report["login"] = {"ok": True, "accounts": len(getattr(login, "data", None) or [])}
        mode = Mode.Speed
        sdk.init_realtime(mode)
        budget = RateBudget(BUDGET_PER_MINUTE)
        client = RestProbeClient(sdk.marketdata.rest_client.stock, budget)
        context: Dict[str, Any] = {"sample_symbols": list(args.symbols)}
        wanted = [item.strip() for item in args.probes.split(",") if item.strip()]
        if args.ws and "ws" not in wanted:
            wanted.append("ws")
        steps = {
            "snapshot": lambda result: probe_snapshot(client, context, args, result),
            "reference": lambda result: probe_reference(client, context, args, result),
            "rest-trades": lambda result: probe_rest_trades(client, context, args, result),
            "backfill-estimate": lambda result: probe_backfill_estimate(client, context, args, result),
            "historical": lambda result: probe_historical(client, context, args, result),
            "fugle-compare": lambda result: probe_fugle_compare(client, context, args, result, budget),
            "ws": lambda result: probe_ws(sdk, mode, context, args, result),
        }
        for name in wanted:
            if name not in steps:
                report["probes"][name] = {"skipped": "未知的探測項目"}
                exit_code = 1
                continue
            # 探測項目邊做邊寫入同一個 dict；中途停止時保留已取得的結果。
            result: Dict[str, Any] = {}
            report["probes"][name] = result
            try:
                steps[name](result)
            except ProbeStop as exc:
                result["stopped"] = {"reason": exc.reason, "status": exc.status, "detail": exc.detail}
                exit_code = 1
            except Exception as exc:  # noqa: BLE001 - 單項失敗不影響其他項目
                result["failed"] = f"{type(exc).__name__}: {exc}"
                exit_code = 1
        report["rest_calls"] = dict(budget.counts)
    except Exception as exc:  # noqa: BLE001 - 登入或行情初始化失敗，訊息去除憑證後寫入報告
        report["fatal"] = scrubber.text(f"{type(exc).__name__}: {exc}")
        exit_code = 2
    finally:
        try:
            sdk.logout()
        except Exception:  # noqa: BLE001 - 登出失敗不影響已取得的報告
            pass
        sdk.shutdown()
    report["finished_at"] = _now().isoformat(timespec="seconds")
    return report, scrubber, exit_code


def write_report(report: Mapping[str, Any], scrubber: Scrubber, out: Optional[str]) -> Path:
    path = Path(out) if out else Path(DEFAULT_REPORT_DIR) / f"fubon_probe_{_now():%Y%m%d_%H%M%S}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(scrubber.payload(report), ensure_ascii=False, indent=2), encoding="utf-8")
    return path


# =============================================================================
# 離線自我測試
# =============================================================================


def _fake_trades(count: int, *, start_serial: int = 1000) -> List[Dict[str, Any]]:
    base = int(datetime(2026, 11, 25, 9, 0, tzinfo=TAIPEI_TZ).timestamp() * 1_000_000)
    return [{"serial": start_serial + index * 7, "time": base + index * 1000, "price": 100.0, "size": 1,
             "volume": index + 1, "bid": 99.9, "ask": 100.0} for index in range(count)]


def run_self_test() -> Dict[str, Any]:
    checks = 0
    rows = _fake_trades(2350)

    def fetch(offset: int, limit: int) -> List[Mapping[str, Any]]:
        return rows[offset:offset + limit]

    paged = page_trades(fetch, 1000, 50)
    assert (paged["pages"], paged["stop_reason"], len(paged["rows"])) == (3, "SHORT_PAGE", 2350), paged
    checks += 1

    exact = page_trades(lambda offset, limit: rows[:2000][offset:offset + limit], 1000, 50)
    assert exact["stop_reason"] == "EMPTY_PAGE" and len(exact["rows"]) == 2000, exact["stop_reason"]
    checks += 1

    ignored = page_trades(lambda offset, limit: rows[:limit], 1000, 50)
    assert ignored["stop_reason"] == "OFFSET_IGNORED" and ignored["pages"] == 2 and len(ignored["rows"]) == 1000
    checks += 1

    # 第二頁起點往回一筆（第 999 筆重複），第三頁自 1999 起與第二頁不重疊。
    overlap = page_trades(lambda offset, limit: rows[max(0, offset - 1):max(0, offset - 1) + limit], 1000, 50)
    assert len(overlap["rows"]) == 2350 and overlap["duplicates"] == 1, overlap["duplicates"]
    checks += 1

    # 伺服器單頁上限 300 小於要求的 1000 時，未知上限模式必須翻到空頁才停止。
    server_capped = page_trades(lambda offset, limit: rows[offset:offset + min(limit, 300)], 1000, 50,
                                stop_on_short=False)
    assert server_capped["stop_reason"] == "EMPTY_PAGE" and len(server_capped["rows"]) == 2350
    checks += 1

    capped = page_trades(fetch, 100, 5)
    assert capped["stop_reason"] == "PAGE_CAP" and len(capped["rows"]) == 500
    checks += 1

    after_hours_time = int(datetime(2026, 11, 25, 14, 30, tzinfo=TAIPEI_TZ).timestamp() * 1_000_000)
    closing_time = int(datetime(2026, 11, 25, 13, 30, tzinfo=TAIPEI_TZ).timestamp() * 1_000_000)
    assert is_after_hours({"serial": AFTER_HOURS_SERIAL, "time": closing_time})
    assert is_after_hours({"serial": 5, "time": after_hours_time})
    assert not is_after_hours({"serial": 5, "time": closing_time})
    checks += 1

    day = rows[:10] + [{"serial": AFTER_HOURS_SERIAL, "time": after_hours_time, "price": 100.0, "size": 32}]
    stats = trade_stats(day, {"transaction": 10, "tradeVolume": 10})
    assert stats["after_hours_rows"] == 1 and stats["transaction_match_regular"] and not stats["transaction_match_all"]
    assert stats["volume_match_regular"] and stats["missing_volume"] == 1
    checks += 1

    observed = [{"limit": 100, "returned": 100}, {"limit": 500, "returned": 500}, {"limit": 1000, "returned": 500}]
    assert infer_max_limit(observed, 20000)["max_limit"] == 500
    assert infer_max_limit([{"limit": 100, "returned": 40}], 40)["max_limit"] is None
    checks += 1

    assert spread_sample(list("abcdefghij"), 5) == list("bdfhj")
    assert spread_sample(list("abc"), 5) == list("abc") and spread_sample(list("abc"), 0) == []
    estimate = estimate_backfill([10000, 3000, 900], universe_size=10, page_size=1000, per_minute=240)
    # 樣本 10+3+1 頁，平均 14/3 頁 × 10 檔 = 47 次，另加 10 次 quote。
    assert estimate["calls"] == 57 and (estimate["pages_min"], estimate["pages_max"]) == (1, 10), estimate
    # 11/25 實測的失敗型態：樣本混入一檔低筆數股票時，不得把其餘股票都當成 1 頁。
    skewed = estimate_backfill([50000, 131], universe_size=100, page_size=500, per_minute=240)
    assert skewed["calls"] == 5150, skewed
    checks += 1

    units = volume_unit_ratios([{"date": "2026-11-24T09:01:00+08:00", "volume": 3},
                                {"date": "2026-11-24T09:02:00+08:00", "volume": 2}],
                               [{"date": "2026-11-24", "volume": 5000}])
    assert units["consistent_with_1000"] and units["daily_over_minute_sum"] == {"2026-11-24": 1000.0}
    checks += 1

    other = [dict(row) for row in rows[:5]]
    other[2]["time"] += 1
    comparison = compare_trade_sets(rows[:6], other)
    assert comparison["shared_serials"] == 5 and comparison["only_fubon"] == 1 and comparison["mismatched_rows"] == 1
    checks += 1

    scrubber = Scrubber(["A123456789", "secret-pass", "/home/user/cert.pfx", None, "ab"])
    cleaned = scrubber.payload({"error": "login A123456789 failed with secret-pass", "path": "/home/user/cert.pfx",
                                "short": "ab ok"})
    assert "A123456789" not in json.dumps(cleaned) and "secret-pass" not in json.dumps(cleaned)
    assert cleaned["path"] == "***" and cleaned["short"] == "ab ok"
    checks += 1

    # 數字型憑證密碼只能從字串中移除，報告中的數值必須原樣保留。
    numeric = Scrubber(["1234"]).payload({"serial": 6612345, "keys": {"b", "a"}, "message": "cert 1234 rejected"})
    assert numeric == {"serial": 6612345, "keys": ["a", "b"], "message": "cert *** rejected"}, numeric
    checks += 1

    clock = [0.0]
    slept: List[float] = []
    budget = RateBudget({"intraday": 2}, clock=lambda: clock[0],
                        sleep=lambda seconds: (slept.append(seconds), clock.__setitem__(0, clock[0] + seconds)))
    for _ in range(3):
        budget.acquire("intraday")
    assert budget.counts["intraday"] == 3 and len(slept) == 1 and slept[0] >= 60
    checks += 1

    class _RateLimitedError(Exception):
        status_code = 429
        response_text = '{"statusCode":429,"message":"Rate limit exceeded"}'

    class _Group:
        def trades(self, **params: Any) -> Any:
            raise _RateLimitedError("429")

    class _Stock:
        intraday = _Group()

    client = RestProbeClient(_Stock(), RateBudget({"intraday": 10}))
    try:
        try_call(client, "intraday", "intraday.trades", symbol="2330")
        raise AssertionError("429 應停止探測項目")
    except ProbeStop as exc:
        assert exc.reason == "RATE_LIMITED" and exc.status == 429
    checks += 1

    recorder = WsRecorder()
    recorder.on_message(json.dumps({"event": "subscribed", "data": [{"channel": "trades", "symbol": "2330"},
                                                                    {"channel": "books", "symbol": "2330"}]}))
    recorder.on_message(json.dumps({"event": "error", "data": {"code": 1001, "message": "Subscription limit exceeded"}}))
    recorder.window_started = 0.0
    recorder.on_message(json.dumps({"event": "data", "channel": "books", "data": {"symbol": "2330", "isTrial": True}}))
    summary = recorder.summary(10.0)
    assert summary["errors"][0]["acks_before"] == {"trades": 1, "books": 1, "indices": 0, "other": 0}
    assert summary["channels"]["books"]["trial_messages"] == 1
    # 放大基準必須是該頻道實際確認的訂閱數（1 檔），不是要求的檔數。
    books = summary["channels"]["books"]
    assert books["acked_symbols"] == 1
    assert books["session_bytes_estimate_per_500_symbols"] == round(books["window_bytes"] / 10.0 * 16200 * 500)
    checks += 1

    # 指數必須排在第一個，否則股票訂閱撞到上限時就測不到指數頻道。
    plan = ws_subscription_plan(["a", "b", "c"], ["IX0001", "IX0043"], 2)
    assert plan == [("indices", ["IX0001", "IX0043"]), ("trades", ["a", "b"]), ("trades", ["c"]),
                    ("books", ["a", "b"]), ("books", ["c"])], plan
    assert ws_subscription_plan([], ["IX0001"], 20) == [("indices", ["IX0001"])]
    assert [channel for channel, _ in ws_subscription_plan(["a"], [], 20)] == ["trades", "books"]
    recorder = WsRecorder()
    recorder.on_message(json.dumps({"event": "subscribed", "data": {"channel": "indices", "symbol": "IX0001"}}))
    assert recorder.acks["indices"] == 1 and recorder.acks["other"] == 0
    checks += 1

    monday_open = datetime(2026, 11, 23, 9, 30, tzinfo=TAIPEI_TZ)
    assert in_regular_session(monday_open) and not in_regular_session(monday_open.replace(hour=14))
    assert not in_regular_session(datetime(2026, 11, 22, 10, 0, tzinfo=TAIPEI_TZ))
    checks += 1

    # 唯讀保證：本檔不得出現下單、帳務、期權或委託回呼的 SDK 入口。
    source = Path(__file__).read_text(encoding="utf-8")
    forbidden = ["sdk." + "stock", "sdk." + "accounting", "sdk." + "futopt", "set_" + "on_", "place_" + "order"]
    hits = [token for token in forbidden if token in source]
    assert not hits, hits
    checks += 1

    return {"ok": True, "checks": checks, "sdk_required": False, "network_calls": False,
            "read_only_guard": "原始碼不得出現下單、帳務、期權與委託回呼入口"}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="富邦行情唯讀探測（正式探測請用 .venv/bin/python 執行）")
    parser.add_argument("--self-test", action="store_true", help="執行完全離線自我測試（不需 SDK）")
    parser.add_argument("--json", action="store_true", help="以 JSON 顯示結果")
    parser.add_argument("--probes", default="snapshot,reference,rest-trades,backfill-estimate,historical,fugle-compare",
                        help="以逗號分隔的探測項目；snapshot 需先執行以取得 Active Universe")
    parser.add_argument("--ws", action="store_true", help="加測 WebSocket（請在 09:00–13:30 盤中執行）")
    parser.add_argument("--symbols", nargs="+", default=["2330"], help="REST 逐筆探測的股票（第一檔用於 limit 探測）")
    parser.add_argument("--universe-size", type=int, default=500, help="Active Universe 檔數，與 Scanner 預設一致")
    parser.add_argument("--estimate-n", type=int, default=30, help="補抓估算在 Active Universe 與全市場各自等距取樣的檔數")
    parser.add_argument("--page-cap", type=int, default=400, help="單檔翻頁上限")
    parser.add_argument("--ws-symbols", type=int, default=160, help="WebSocket trades 與 books 各訂閱檔數")
    parser.add_argument("--ws-indices", nargs="*", default=[], help="WebSocket 另外訂閱的指數代號（例如 IX0001 IX0043），先於股票訂閱")
    parser.add_argument("--ws-batch", type=int, default=20, help="WebSocket 每次訂閱的檔數")
    parser.add_argument("--ws-seconds", type=float, default=60.0, help="訂閱完成後的量測秒數")
    parser.add_argument("--out", help=f"報告路徑；預設寫入 {DEFAULT_REPORT_DIR}/fubon_probe_<時間>.json")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    if args.self_test:
        result = run_self_test()
        if args.json:
            print(json.dumps(result, ensure_ascii=False, indent=2))
        else:
            for key, value in result.items():
                print(f"{key}: {value}")
        return 0
    report, scrubber, exit_code = run_probes(args)
    path = write_report(report, scrubber, args.out)
    if args.json:
        print(path.read_text(encoding="utf-8"))
    else:
        print(f"report: {path}")
        print(f"login: {scrubber.text(report.get('login'))}")
        for name, value in report.get("probes", {}).items():
            status = next((key for key in ("stopped", "failed", "skipped") if key in value), "done")
            print(f"{name}: {status}")
    return exit_code


if __name__ == "__main__":
    code = main()
    sys.stdout.flush()
    # SDK 的 WebSocket 執行緒不是 daemon；shutdown 已在 run_probes 完成，直接結束避免卡住。
    os._exit(code)
